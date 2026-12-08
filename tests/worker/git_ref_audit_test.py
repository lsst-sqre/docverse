"""Tests for the ``git_ref_audit`` per-org worker function.

Seeds an org with a mix of GitHub-bound and non-GitHub projects, plus
literal-ref draft editions whose ``tracking_params['git_ref']`` does
or does not appear in the mocked GitHub matching-refs response, and
asserts the worker soft-deletes exactly the right editions, transitions
the ``queue_jobs`` row to the correct terminal status, and finalises
the parent ``git_ref_audit_runs`` row.
"""

from __future__ import annotations

import asyncio
from collections.abc import MutableMapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import httpx2
import pytest
import respx
import structlog
from pydantic import SecretStr
from safir.arq import JobMetadata, MockArqQueue
from safir.dependencies.db_session import db_session_dependency
from safir.metrics import MockEventPublisher
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs

from docverse.models import (
    BuildCreate,
    BuildStatus,
    EditionKind,
    GitRefAuditRunStatus,
    JobKind,
    OrganizationCreate,
    ProjectCreate,
    TrackingMode,
)
from docverse.models.projects import ProjectGitHubBindingCreate
from docverse.models.queue_enums import PublishStatus
from docverse_server.config import Configuration
from docverse_server.config import config as worker_config
from docverse_server.dbschema.build import SqlBuild
from docverse_server.dbschema.edition import SqlEdition
from docverse_server.dbschema.project import SqlProject
from docverse_server.dbschema.queue_job import SqlQueueJob
from docverse_server.domain.base32id import (
    generate_base32_id,
    validate_base32_id,
)
from docverse_server.domain.edition import DEFAULT_EDITION_SLUG, Edition
from docverse_server.domain.lifecycle import (
    DraftInactivityRule,
    LifecycleRuleSet,
    RefDeletedRule,
)
from docverse_server.domain.project import Project
from docverse_server.domain.queue import JobStatus
from docverse_server.metrics import (
    DocverseEvents,
    LifecycleAction,
    LifecycleActionTrigger,
    LifecycleReapAction,
    MetricsEditionKind,
    build_event_manager,
)
from docverse_server.services.default_branch import (
    DefaultBranchOutcome,
    DefaultBranchService,
)
from docverse_server.storage.build_store import BuildStore
from docverse_server.storage.edition_store import EditionStore
from docverse_server.storage.git_ref_audit_run_store import GitRefAuditRunStore
from docverse_server.storage.github import GITHUB_API_BASE_URL
from docverse_server.storage.keeper_sync import (
    KeeperSyncStateStore,
    ResourceType,
)
from docverse_server.storage.organization_store import OrganizationStore
from docverse_server.storage.project_store import ProjectStore
from docverse_server.storage.queue_job_store import QueueJobStore
from docverse_server.worker.functions.git_ref_audit import git_ref_audit
from docverse_server.worker.functions.project_github_resolve import (
    project_github_resolve,
)
from docverse_server.worker.queues import MAINTENANCE_QUEUE_NAME
from tests.support.arq_cancel import HangUntilCancelled, cancel_when_reached
from tests.support.arq_testing import (
    count_jobs_by_name,
    get_jobs_by_name,
    register_queue,
)
from tests.support.github_mock import GitHubMock
from tests.worker.conftest import make_worker_ctx


def _logger() -> structlog.stdlib.BoundLogger:
    return structlog.get_logger("docverse")  # type: ignore[no-any-return]


_REF_DELETED_RULES = LifecycleRuleSet(root=[RefDeletedRule()])


async def _seed_org(
    db_session: AsyncSession,
    *,
    slug: str = "gra-org",
    lifecycle_rules: LifecycleRuleSet | None = _REF_DELETED_RULES,
) -> tuple[int, str]:
    org_store = OrganizationStore(session=db_session, logger=_logger())
    org = await org_store.create(
        OrganizationCreate(
            slug=slug,
            title=f"GRA Org {slug}",
            base_domain=f"{slug}.example.com",
            lifecycle_rules=lifecycle_rules,
        )
    )
    return org.id, org.slug


async def _seed_github_project(
    db_session: AsyncSession,
    *,
    org_id: int,
    slug: str,
    owner: str,
    repo: str,
    installation_id: int | None = None,
    repo_id: int | None = None,
) -> int:
    """Seed a GitHub-bound project with optional captured GitHub ids.

    ``installation_id`` and ``repo_id`` stand in for what a completed
    ``project_github_resolve`` records; left out, the project is one the
    audit's id backfill (PRD #803) enqueues a resolve for.
    """
    project_store = ProjectStore(session=db_session, logger=_logger())
    project = await project_store.create(
        org_id=org_id,
        data=ProjectCreate(
            slug=slug,
            title=f"Project {slug}",
            github=ProjectGitHubBindingCreate(owner=owner, repo=repo),
        ),
        github_owner=owner,
        github_repo=repo,
    )
    if installation_id is not None:
        await db_session.execute(
            update(SqlProject)
            .where(SqlProject.id == project.id)
            .values(github_installation_id=installation_id)
        )
    if repo_id is not None:
        await db_session.execute(
            update(SqlProject)
            .where(SqlProject.id == project.id)
            .values(github_repo_id=repo_id)
        )
    return project.id


async def _seed_non_github_project(
    db_session: AsyncSession, *, org_id: int, slug: str
) -> int:
    project_store = ProjectStore(session=db_session, logger=_logger())
    project = await project_store.create(
        org_id=org_id,
        data=ProjectCreate(
            slug=slug,
            title=f"Project {slug}",
            source_url=f"https://gitlab.example.com/{slug}",
        ),
    )
    return project.id


async def _seed_draft_edition(
    db_session: AsyncSession,
    *,
    project_id: int,
    slug: str,
    git_ref: str,
    tracking_mode: TrackingMode = TrackingMode.git_ref,
    lifecycle_exempt: bool = False,
    date_updated: datetime | None = None,
) -> int:
    edition_store = EditionStore(session=db_session, logger=_logger())
    edition = await edition_store.create_internal(
        project_id=project_id,
        slug=slug,
        title=f"Edition {slug}",
        kind=EditionKind.draft,
        tracking_mode=tracking_mode,
        tracking_params={"git_ref": git_ref},
        lifecycle_exempt=lifecycle_exempt,
    )
    if date_updated is not None:
        # Bypass ``onupdate=func.now()`` so the backdated timestamp
        # survives — mirrors ``lifecycle_eval_test._seed_edition``.
        await db_session.execute(
            update(SqlEdition)
            .where(SqlEdition.id == edition.id)
            .values(date_updated=date_updated)
        )
    return edition.id


async def _seed_run_and_queue_job(
    db_session: AsyncSession, *, org_id: int, org_slug: str
) -> tuple[int, int]:
    run_store = GitRefAuditRunStore(session=db_session, logger=_logger())
    run = await run_store.create()
    await run_store.transition_status(
        run_id=run.id, new_status=GitRefAuditRunStatus.in_progress
    )
    row = SqlQueueJob(
        public_id=validate_base32_id(generate_base32_id()),
        kind=JobKind.git_ref_audit.value,
        status=JobStatus.queued.value,
        org_id=org_id,
        git_ref_audit_run_id=run.id,
        subject_label=org_slug,
    )
    db_session.add(row)
    await db_session.flush()
    return run.id, row.id


def _ref_entry(ref: str) -> dict[str, object]:
    return {
        "ref": ref,
        "node_id": f"node-{ref}",
        "url": f"https://api.github.com/{ref}",
        "object": {"sha": "deadbeef", "type": "commit"},
    }


def _seed_refs(
    router: respx.Router,
    *,
    owner: str,
    repo: str,
    branches: list[str] | None = None,
    tags: list[str] | None = None,
    default_branch: str | None = "main",
) -> None:
    """Seed the live ref set and ``GET /repos`` the audit reads per project.

    The repository read reports ``default_branch`` (PRD #721); pass
    ``None`` to leave it unseeded when a test seeds its own response.
    """
    branches = branches if branches is not None else []
    tags = tags if tags is not None else []
    if default_branch is not None:
        router.get(f"{GITHUB_API_BASE_URL}/repos/{owner}/{repo}").mock(
            return_value=httpx.Response(
                200,
                json={
                    "id": 1,
                    "name": repo,
                    "owner": {"login": owner, "id": 1},
                    "default_branch": default_branch,
                },
            )
        )
    router.get(
        f"{GITHUB_API_BASE_URL}/repos/{owner}/{repo}/git/matching-refs/heads"
    ).mock(
        return_value=httpx.Response(
            200, json=[_ref_entry(f"refs/heads/{n}") for n in branches]
        )
    )
    router.get(
        f"{GITHUB_API_BASE_URL}/repos/{owner}/{repo}/git/matching-refs/tags"
    ).mock(
        return_value=httpx.Response(
            200, json=[_ref_entry(f"refs/tags/{n}") for n in tags]
        )
    )


def _seed_refs_404(router: respx.Router, *, owner: str, repo: str) -> None:
    """Seed 404 on the heads endpoint to simulate inaccessible repos."""
    router.get(
        f"{GITHUB_API_BASE_URL}/repos/{owner}/{repo}/git/matching-refs/heads"
    ).mock(return_value=httpx.Response(404, json={"message": "Not Found"}))


def _seed_refs_500(router: respx.Router, *, owner: str, repo: str) -> None:
    """Seed 500 on the heads endpoint to simulate a transient fetch error."""
    router.get(
        f"{GITHUB_API_BASE_URL}/repos/{owner}/{repo}/git/matching-refs/heads"
    ).mock(return_value=httpx.Response(500, json={"message": "boom"}))


def _maintenance_queue() -> MockArqQueue:
    """Return a mock queue that also accepts the maintenance pool's jobs.

    Each pass enqueues ``project_github_resolve`` onto that pool for the
    projects missing their GitHub ids (PRD #803); a bare
    ``MockArqQueue`` would refuse every one of those enqueues.
    """
    arq_queue = MockArqQueue(default_queue_name=Configuration().arq_queue_name)
    register_queue(arq_queue, MAINTENANCE_QUEUE_NAME)
    return arq_queue


def _make_ctx(
    *,
    http_client: httpx2.AsyncClient,
    mock_github: GitHubMock,
    events: DocverseEvents | None = None,
) -> dict[str, object]:
    return make_worker_ctx(
        http_client=http_client,
        arq_queue=_maintenance_queue(),
        github_app_id=mock_github.app_id,
        github_app_private_key=SecretStr(mock_github.private_key_pem),
        github_webhook_secret=SecretStr("webhook-secret"),
        events=events,
    )


@pytest.mark.asyncio
async def test_git_ref_audit_soft_deletes_missing_refs_only(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """Editions whose tracked ref is absent from GitHub are soft-deleted.

    Seeds two GitHub-bound projects, each with an installation, and
    one non-GitHub project. For the first project, the mocked GitHub
    response carries one live branch (``main``) and one live tag
    (``v1.0``); the project has four draft editions — one matching
    the live branch (kept), one matching the live tag (kept), one
    tracking a deleted branch (soft-deleted), and one matching the
    deleted branch but ``lifecycle_exempt=True`` (kept). The second
    project has one draft tracking a branch missing from its mocked
    response (soft-deleted). The non-GitHub project's draft is never
    touched.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        installation_id = mock_github.seed_installation(
            "acme", "docs", installation_id=42, owner_id=111
        )
        proj_installed = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="acme-docs",
            owner="acme",
            repo="docs",
            installation_id=installation_id,
        )
        proj_public = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="acme-public",
            owner="acme",
            repo="public",
            installation_id=mock_github.seed_installation(
                "acme", "public", installation_id=43, owner_id=111
            ),
        )
        proj_non_github = await _seed_non_github_project(
            db_session, org_id=org_id, slug="gitlab-mirror"
        )

        kept_branch_id = await _seed_draft_edition(
            db_session,
            project_id=proj_installed,
            slug="kept-branch",
            git_ref="main",
        )
        kept_tag_id = await _seed_draft_edition(
            db_session,
            project_id=proj_installed,
            slug="kept-tag",
            git_ref="v1.0",
        )
        deleted_branch_id = await _seed_draft_edition(
            db_session,
            project_id=proj_installed,
            slug="deleted-branch",
            git_ref="tickets/DM-deleted",
        )
        exempt_deleted_id = await _seed_draft_edition(
            db_session,
            project_id=proj_installed,
            slug="exempt-deleted",
            git_ref="tickets/DM-also-deleted",
            lifecycle_exempt=True,
        )
        public_deleted_id = await _seed_draft_edition(
            db_session,
            project_id=proj_public,
            slug="public-deleted-branch",
            git_ref="tickets/DM-public-old",
        )
        non_github_draft_id = await _seed_draft_edition(
            db_session,
            project_id=proj_non_github,
            slug="non-github-draft",
            git_ref="develop",
        )

        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )

    _seed_refs(
        mock_github.router,
        owner="acme",
        repo="docs",
        branches=["main"],
        tags=["v1.0"],
    )
    _seed_refs(
        mock_github.router,
        owner="acme",
        repo="public",
        branches=["main"],
        tags=[],
    )

    async with httpx2.AsyncClient() as http_client:
        ctx = _make_ctx(http_client=http_client, mock_github=mock_github)
        result = await git_ref_audit(
            ctx,
            {
                "org_id": org_id,
                "org_slug": org_slug,
                "git_ref_audit_run_id": run_id,
                "queue_job_id": queue_job_id,
            },
        )

    assert result == "completed"

    async for session in db_session_dependency():
        async with session.begin():
            edition_store = EditionStore(session=session, logger=_logger())
            kept_branch = await edition_store.get_by_slug(
                project_id=proj_installed, slug="kept-branch"
            )
            assert kept_branch is not None
            assert kept_branch.id == kept_branch_id
            kept_tag = await edition_store.get_by_slug(
                project_id=proj_installed, slug="kept-tag"
            )
            assert kept_tag is not None
            assert kept_tag.id == kept_tag_id
            exempt = await edition_store.get_by_slug(
                project_id=proj_installed, slug="exempt-deleted"
            )
            assert exempt is not None
            assert exempt.id == exempt_deleted_id
            non_github = await edition_store.get_by_slug(
                project_id=proj_non_github, slug="non-github-draft"
            )
            assert non_github is not None
            assert non_github.id == non_github_draft_id

            for deleted_id in (deleted_branch_id, public_deleted_id):
                result_row = await session.execute(
                    select(SqlEdition.date_deleted).where(
                        SqlEdition.id == deleted_id
                    )
                )
                assert result_row.scalar_one() is not None

            queue_job_store = QueueJobStore(session=session, logger=_logger())
            qj = await queue_job_store.get(queue_job_id)
            assert qj is not None
            assert qj.status == JobStatus.completed

            run_store = GitRefAuditRunStore(session=session, logger=_logger())
            run = await run_store.get(run_id)
            assert run is not None
            assert run.status is GitRefAuditRunStatus.succeeded


@pytest.mark.asyncio
async def test_git_ref_audit_publishes_lifecycle_action(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """Each ref-deleted reap publishes ``lifecycle_action`` (trigger=audit).

    Seeds one GitHub-bound project with a draft tracking a live branch
    (kept) and a draft tracking a branch absent from GitHub (reaped),
    runs the worker with an initialized event manager, and asserts a
    single ``lifecycle_action`` event for the reaped edition carrying
    ``action=ref_deleted``, ``trigger=git_ref_audit``, and
    ``success=True``.
    """
    manager, events = await build_event_manager(Configuration())

    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-event-org")
        installation_id = mock_github.seed_installation(
            "acme", "evented", installation_id=71, owner_id=333
        )
        project_id = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="acme-evented",
            owner="acme",
            repo="evented",
            installation_id=installation_id,
        )
        await _seed_draft_edition(
            db_session,
            project_id=project_id,
            slug="kept-branch",
            git_ref="main",
        )
        await _seed_draft_edition(
            db_session,
            project_id=project_id,
            slug="deleted-branch",
            git_ref="tickets/DM-gone",
        )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )

    _seed_refs(
        mock_github.router,
        owner="acme",
        repo="evented",
        branches=["main"],
        tags=[],
    )

    async with httpx2.AsyncClient() as http_client:
        ctx = _make_ctx(
            http_client=http_client, mock_github=mock_github, events=events
        )
        result = await git_ref_audit(
            ctx,
            {
                "org_id": org_id,
                "org_slug": org_slug,
                "git_ref_audit_run_id": run_id,
                "queue_job_id": queue_job_id,
            },
        )

    assert result == "completed"

    publisher = events.lifecycle_action
    assert isinstance(publisher, MockEventPublisher)
    assert len(publisher.published) == 1
    event = publisher.published[0]
    assert event.organization == org_slug
    assert event.project == "acme-evented"
    assert event.action is LifecycleReapAction.ref_deleted
    assert event.trigger is LifecycleActionTrigger.git_ref_audit
    assert event.success is True
    await manager.aclose()


@pytest.mark.asyncio
async def test_git_ref_audit_isolates_per_project_fetch_failure(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """One project's failed fetch does not block the rest of the org.

    Seeds two GitHub-bound projects. The first project's matching-refs
    endpoint returns 500 (transient failure); the second's returns a
    normal response. The worker must skip the failing project (log,
    continue), soft-delete the second project's matched edition, and
    end the queue-job row in ``completed_with_errors`` so the parent
    run rolls to ``partial_failure``.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-isolate")
        flaky_installation_id = mock_github.seed_installation(
            "acme", "flaky", installation_id=51, owner_id=222
        )
        good_installation_id = mock_github.seed_installation(
            "acme", "healthy", installation_id=52, owner_id=222
        )
        proj_flaky = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="flaky-project",
            owner="acme",
            repo="flaky",
            installation_id=flaky_installation_id,
        )
        proj_good = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="good-project",
            owner="acme",
            repo="healthy",
            installation_id=good_installation_id,
        )
        await _seed_draft_edition(
            db_session,
            project_id=proj_flaky,
            slug="flaky-draft",
            git_ref="should-not-be-deleted",
        )
        good_deleted_id = await _seed_draft_edition(
            db_session,
            project_id=proj_good,
            slug="good-deleted-draft",
            git_ref="missing-branch",
        )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )

    _seed_refs_500(mock_github.router, owner="acme", repo="flaky")
    _seed_refs(
        mock_github.router,
        owner="acme",
        repo="healthy",
        branches=["main"],
        tags=[],
    )

    async with httpx2.AsyncClient() as http_client:
        ctx = _make_ctx(http_client=http_client, mock_github=mock_github)
        result = await git_ref_audit(
            ctx,
            {
                "org_id": org_id,
                "org_slug": org_slug,
                "git_ref_audit_run_id": run_id,
                "queue_job_id": queue_job_id,
            },
        )

    assert result == "completed_with_errors"

    async for session in db_session_dependency():
        async with session.begin():
            # Flaky project's draft is untouched — fetch failed, no
            # decisions ran against its editions.
            edition_store = EditionStore(session=session, logger=_logger())
            flaky_draft = await edition_store.get_by_slug(
                project_id=proj_flaky, slug="flaky-draft"
            )
            assert flaky_draft is not None
            # Good project's deleted-ref draft IS soft-deleted.
            result_row = await session.execute(
                select(SqlEdition.date_deleted).where(
                    SqlEdition.id == good_deleted_id
                )
            )
            assert result_row.scalar_one() is not None

            queue_job_store = QueueJobStore(session=session, logger=_logger())
            qj = await queue_job_store.get(queue_job_id)
            assert qj is not None
            assert qj.status == JobStatus.completed_with_errors

            run_store = GitRefAuditRunStore(session=session, logger=_logger())
            run = await run_store.get(run_id)
            assert run is not None
            assert run.status is GitRefAuditRunStatus.partial_failure


@pytest.mark.asyncio
async def test_git_ref_audit_404_is_per_pass_skip(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """A 404 from GitHub logs + skips the project for this pass.

    A project whose repository has started returning 404 to its
    installation's token (repo deleted, transferred out, App lost
    access). Acceptance criterion: "a 404 logs and skips for that
    pass". The 404 counts as a per-project failure so the queue-job
    rolls to ``completed_with_errors`` and the parent run to
    ``partial_failure``.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-404")
        proj = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="gone-project",
            owner="acme",
            repo="gone",
            installation_id=mock_github.seed_installation(
                "acme", "gone", installation_id=44, owner_id=111
            ),
        )
        edition_id = await _seed_draft_edition(
            db_session,
            project_id=proj,
            slug="orphan-draft",
            git_ref="develop",
        )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )

    _seed_refs_404(mock_github.router, owner="acme", repo="gone")

    async with httpx2.AsyncClient() as http_client:
        ctx = _make_ctx(http_client=http_client, mock_github=mock_github)
        result = await git_ref_audit(
            ctx,
            {
                "org_id": org_id,
                "org_slug": org_slug,
                "git_ref_audit_run_id": run_id,
                "queue_job_id": queue_job_id,
            },
        )

    assert result == "completed_with_errors"

    async for session in db_session_dependency():
        async with session.begin():
            edition_store = EditionStore(session=session, logger=_logger())
            still_there = await edition_store.get_by_slug(
                project_id=proj, slug="orphan-draft"
            )
            # Edition NOT soft-deleted: a 404 must not be confused
            # with "this ref is gone", because we have no evidence
            # of any live ref set at all. The matching-refs response
            # could be 404 for completely unrelated reasons.
            assert still_there is not None
            assert still_there.id == edition_id


@pytest.mark.asyncio
async def test_git_ref_audit_no_github_bound_projects_is_noop(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """An org whose every project is non-GitHub completes cleanly.

    Defensive path: the dispatcher pre-flight filters orgs with no
    GitHub-bound projects, but if the worker still runs (e.g. a
    GitHub binding was cleared between the snapshot and the job
    pickup), the per-org pass must complete cleanly with no
    soft-deletes and no per-project failures.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-no-gh")
        proj = await _seed_non_github_project(
            db_session, org_id=org_id, slug="non-gh-only"
        )
        edition_id = await _seed_draft_edition(
            db_session,
            project_id=proj,
            slug="non-gh-draft",
            git_ref="main",
        )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )

    async with httpx2.AsyncClient() as http_client:
        ctx = _make_ctx(http_client=http_client, mock_github=mock_github)
        result = await git_ref_audit(
            ctx,
            {
                "org_id": org_id,
                "org_slug": org_slug,
                "git_ref_audit_run_id": run_id,
                "queue_job_id": queue_job_id,
            },
        )

    assert result == "completed"

    async for session in db_session_dependency():
        async with session.begin():
            edition_store = EditionStore(session=session, logger=_logger())
            still_there = await edition_store.get_by_slug(
                project_id=proj, slug="non-gh-draft"
            )
            assert still_there is not None
            assert still_there.id == edition_id

            queue_job_store = QueueJobStore(session=session, logger=_logger())
            qj = await queue_job_store.get(queue_job_id)
            assert qj is not None
            assert qj.status == JobStatus.completed

            run_store = GitRefAuditRunStore(session=session, logger=_logger())
            run = await run_store.get(run_id)
            assert run is not None
            assert run.status is GitRefAuditRunStatus.succeeded


@pytest.mark.asyncio
async def test_git_ref_audit_no_ref_deleted_rule_no_deletions(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """An org without RefDeletedRule still completes but deletes nothing.

    The audit fetches refs even when the rule set carries no
    ``RefDeletedRule`` — the dispatcher's filter is "GitHub-bound
    projects", not "has the rule". The evaluator's other branches
    only consume context the audit deliberately leaves empty
    (``builds=[]``, ``edition_build_history=[]``), so no matches
    fire from this code path. The pass completes cleanly with no
    soft-deletes — the editions stay live until the hourly
    ``lifecycle_eval`` worker (which loads the full state) gets a
    chance to evaluate them.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(
            db_session, slug="gra-no-rule", lifecycle_rules=None
        )
        installation_id = mock_github.seed_installation(
            "acme", "no-rule", installation_id=61, owner_id=333
        )
        proj = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="no-rule-project",
            owner="acme",
            repo="no-rule",
            installation_id=installation_id,
        )
        edition_id = await _seed_draft_edition(
            db_session,
            project_id=proj,
            slug="deleted-ref-but-no-rule",
            git_ref="missing-branch",
        )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )

    _seed_refs(
        mock_github.router,
        owner="acme",
        repo="no-rule",
        branches=["main"],
        tags=[],
    )

    async with httpx2.AsyncClient() as http_client:
        ctx = _make_ctx(http_client=http_client, mock_github=mock_github)
        result = await git_ref_audit(
            ctx,
            {
                "org_id": org_id,
                "org_slug": org_slug,
                "git_ref_audit_run_id": run_id,
                "queue_job_id": queue_job_id,
            },
        )

    assert result == "completed"

    async for session in db_session_dependency():
        async with session.begin():
            edition_store = EditionStore(session=session, logger=_logger())
            still_there = await edition_store.get_by_slug(
                project_id=proj, slug="deleted-ref-but-no-rule"
            )
            assert still_there is not None
            assert still_there.id == edition_id


@pytest.mark.asyncio
async def test_git_ref_audit_missing_org_is_noop(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """A missing org id (race with delete) completes cleanly without changes.

    Defensive path: the dispatcher pre-flight snapshot includes the
    org, but it gets soft-deleted before the per-org worker picks up
    the job. The worker logs a warning and exits cleanly so the
    parent run can still finalise.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-missing")
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )

    async with httpx2.AsyncClient() as http_client:
        ctx = _make_ctx(http_client=http_client, mock_github=mock_github)
        result = await git_ref_audit(
            ctx,
            {
                "org_id": 99999,
                "org_slug": "no-such-org",
                "git_ref_audit_run_id": run_id,
                "queue_job_id": queue_job_id,
            },
        )

    assert result == "completed"

    async for session in db_session_dependency():
        async with session.begin():
            queue_job_store = QueueJobStore(session=session, logger=_logger())
            qj = await queue_job_store.get(queue_job_id)
            assert qj is not None
            assert qj.status == JobStatus.completed
            assert qj.subject_label == org_slug
            assert qj.org_id == org_id


@pytest.mark.asyncio
async def test_git_ref_audit_does_not_fire_draft_inactivity(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """An org with both rules: the audit only ref-deletes, never inactivates.

    Regression guard for the cross-firing bug: the daily ref audit owns
    only ``RefDeletedRule``. It filters the resolved rule set down to
    that kind before evaluation, so a co-configured
    ``DraftInactivityRule`` must never soft-delete an inactive draft from
    this code path — that is the hourly ``lifecycle_eval`` worker's job.

    Seeds one GitHub-bound project with two drafts: draft **A** tracks a
    branch (``main``) that is still live but is backdated 60 days past
    the 30-day inactivity threshold, and draft **B** tracks a branch
    that is absent from the live refs. Asserts A survives (proving
    ``DraftInactivityRule`` does not fire) while B is soft-deleted by
    ``RefDeletedRule``.
    """
    both_rules = LifecycleRuleSet(
        root=[RefDeletedRule(), DraftInactivityRule(max_days_inactive=30)]
    )
    async with db_session.begin():
        org_id, org_slug = await _seed_org(
            db_session, slug="gra-both-rules", lifecycle_rules=both_rules
        )
        installation_id = mock_github.seed_installation(
            "acme", "both", installation_id=71, owner_id=444
        )
        proj = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="both-rules-project",
            owner="acme",
            repo="both",
            installation_id=installation_id,
        )
        stale_live_ref_id = await _seed_draft_edition(
            db_session,
            project_id=proj,
            slug="stale-but-live-ref",
            git_ref="main",
            date_updated=datetime.now(tz=UTC) - timedelta(days=60),
        )
        deleted_ref_id = await _seed_draft_edition(
            db_session,
            project_id=proj,
            slug="deleted-ref",
            git_ref="tickets/DM-gone",
        )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )

    _seed_refs(
        mock_github.router,
        owner="acme",
        repo="both",
        branches=["main"],
        tags=[],
    )

    async with httpx2.AsyncClient() as http_client:
        ctx = _make_ctx(http_client=http_client, mock_github=mock_github)
        result = await git_ref_audit(
            ctx,
            {
                "org_id": org_id,
                "org_slug": org_slug,
                "git_ref_audit_run_id": run_id,
                "queue_job_id": queue_job_id,
            },
        )

    assert result == "completed"

    async for session in db_session_dependency():
        async with session.begin():
            edition_store = EditionStore(session=session, logger=_logger())
            # Draft A survives: DraftInactivityRule is not owned by the
            # ref audit, so its 60-day staleness is irrelevant here, and
            # its tracked ref is still live.
            survivor = await edition_store.get_by_slug(
                project_id=proj, slug="stale-but-live-ref"
            )
            assert survivor is not None
            assert survivor.id == stale_live_ref_id
            assert survivor.date_deleted is None

            # Draft B is soft-deleted by RefDeletedRule (its ref is gone).
            gone = await edition_store.get_by_slug(
                project_id=proj, slug="deleted-ref"
            )
            assert gone is None
            row = await session.execute(
                select(SqlEdition.date_deleted).where(
                    SqlEdition.id == deleted_ref_id
                )
            )
            assert row.scalar_one() is not None


@pytest.mark.asyncio
async def test_git_ref_audit_writes_lifecycle_delete_tombstone(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """Soft-delete via the worker stamps a ``lifecycle_delete`` tombstone.

    The note names the ``ref_deleted`` rule, the only one this worker
    evaluates.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-tomb")
        installation_id = mock_github.seed_installation(
            "acme", "tomb", installation_id=77, owner_id=333
        )
        proj = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="tomb-project",
            owner="acme",
            repo="tomb",
            installation_id=installation_id,
        )
        deleted_id = await _seed_draft_edition(
            db_session,
            project_id=proj,
            slug="dead-ref",
            git_ref="tickets/DM-dead",
        )
        state_store = KeeperSyncStateStore(
            session=db_session, logger=_logger()
        )
        await state_store.upsert(
            org_id=org_id,
            resource_type=ResourceType.edition,
            ltd_id=4242,
            ltd_slug="dead-ref",
            docverse_id=deleted_id,
        )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )

    _seed_refs(
        mock_github.router,
        owner="acme",
        repo="tomb",
        branches=["main"],
        tags=[],
    )

    async with httpx2.AsyncClient() as http_client:
        ctx = _make_ctx(http_client=http_client, mock_github=mock_github)
        result = await git_ref_audit(
            ctx,
            {
                "org_id": org_id,
                "org_slug": org_slug,
                "git_ref_audit_run_id": run_id,
                "queue_job_id": queue_job_id,
            },
        )

    assert result == "completed"

    async for session in db_session_dependency():
        async with session.begin():
            state_store = KeeperSyncStateStore(
                session=session, logger=_logger()
            )
            state = await state_store.get(
                org_id=org_id,
                resource_type=ResourceType.edition,
                ltd_id=4242,
                include_tombstoned=True,
            )
            assert state is not None
            assert state.date_tombstoned is not None
            assert state.tombstone_reason == "lifecycle_delete"
            assert state.tombstone_note == "ref_deleted"


async def _run_audit(
    *,
    mock_github: GitHubMock,
    org_id: int,
    org_slug: str,
    run_id: int,
    queue_job_id: int,
    events: DocverseEvents | None = None,
    arq_queue: MockArqQueue | None = None,
) -> str:
    """Run one ``git_ref_audit`` pass for the org with a fresh client."""
    async with httpx2.AsyncClient() as http_client:
        ctx = make_worker_ctx(
            http_client=http_client,
            arq_queue=arq_queue or _maintenance_queue(),
            github_app_id=mock_github.app_id,
            github_app_private_key=SecretStr(mock_github.private_key_pem),
            github_webhook_secret=SecretStr("webhook-secret"),
            events=events,
        )
        return await git_ref_audit(
            ctx,
            {
                "org_id": org_id,
                "org_slug": org_slug,
                "git_ref_audit_run_id": run_id,
                "queue_job_id": queue_job_id,
            },
        )


async def _load_project(project_id: int) -> Project:
    async for session in db_session_dependency():
        async with session.begin():
            project = await ProjectStore(
                session=session, logger=_logger()
            ).get_by_id(project_id)
        assert project is not None
        return project
    msg = "No database session available"
    raise RuntimeError(msg)


@pytest.mark.asyncio
async def test_git_ref_audit_fills_a_null_default_branch(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """A tick records the default branch GitHub reports (PRD #721).

    The column starts ``NULL`` — a project created before the column
    existed, or one no resolve has reached — and the audit's one
    ``GET /repos/{owner}/{repo}`` per project fills it. This is the
    backfill for every existing project.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-db-fill")
        installation_id = mock_github.seed_installation(
            "acme", "fill", installation_id=81, owner_id=555
        )
        project_id = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="fill-project",
            owner="acme",
            repo="fill",
            installation_id=installation_id,
        )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )
    assert (await _load_project(project_id)).github_default_branch is None

    _seed_refs(
        mock_github.router,
        owner="acme",
        repo="fill",
        branches=["master"],
        default_branch="master",
    )

    result = await _run_audit(
        mock_github=mock_github,
        org_id=org_id,
        org_slug=org_slug,
        run_id=run_id,
        queue_job_id=queue_job_id,
    )

    assert result == "completed"
    assert (await _load_project(project_id)).github_default_branch == "master"


_BUILD_BASE = datetime(2026, 1, 1, tzinfo=UTC)


async def _seed_main_edition(
    db_session: AsyncSession,
    *,
    project_id: int,
    git_ref: str,
    tracking_mode: TrackingMode = TrackingMode.git_ref,
) -> int:
    """Seed a project's ``__main`` edition tracking ``git_ref``."""
    edition = await EditionStore(
        session=db_session, logger=_logger()
    ).create_internal(
        project_id=project_id,
        slug=DEFAULT_EDITION_SLUG,
        title="Latest",
        kind=EditionKind.main,
        tracking_mode=tracking_mode,
        tracking_params=(
            {"git_ref": git_ref}
            if tracking_mode is TrackingMode.git_ref
            else None
        ),
    )
    return edition.id


async def _seed_completed_build(
    db_session: AsyncSession,
    *,
    project_id: int,
    project_slug: str,
    git_ref: str,
    days: int,
) -> int:
    """Seed a completed build on ``git_ref`` dated ``days`` in."""
    store = BuildStore(session=db_session, logger=_logger())
    build = await store.create(
        project_id=project_id,
        project_slug=project_slug,
        data=BuildCreate(git_ref=git_ref, content_hash="sha256:" + "d" * 64),
        uploader="testuser",
    )
    await store.transition_status(
        build_id=build.id, new_status=BuildStatus.processing
    )
    await store.transition_status(
        build_id=build.id, new_status=BuildStatus.completed
    )
    await db_session.execute(
        update(SqlBuild)
        .where(SqlBuild.id == build.id)
        .values(date_created=_BUILD_BASE + timedelta(days=days))
    )
    return build.id


async def _load_edition(edition_id: int) -> Edition | None:
    async for session in db_session_dependency():
        async with session.begin():
            return await EditionStore(
                session=session, logger=_logger()
            ).get_by_id(edition_id)
    msg = "No database session available"
    raise RuntimeError(msg)


@pytest.mark.asyncio
async def test_git_ref_audit_rewrites_main_tracking_a_gone_ref(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """A ``__main`` on a ref missing from the live set follows the default.

    The missed-webhook case: the repository renamed ``master`` to
    ``main``, so ``master`` is absent from the live branches, builds
    arrived on ``main``, and tracking auto-created a ``main`` draft. The
    tick rewrites ``__main`` onto ``main``, retires the draft, repoints
    ``__main`` at the newest ``main`` build (publish job queued), and
    announces it as a ``PATCH`` would: one ``edition_lifecycle``
    ``update`` event and one ``dashboard_build``. Every service line it
    logs carries ``trigger=audit``.
    """
    manager, events = await build_event_manager(Configuration())
    arq_queue = _maintenance_queue()
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-db-rewrite")
        installation_id = mock_github.seed_installation(
            "acme", "renamed", installation_id=82, owner_id=555
        )
        project_id = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="renamed-project",
            owner="acme",
            repo="renamed",
            installation_id=installation_id,
        )
        main_id = await _seed_main_edition(
            db_session, project_id=project_id, git_ref="master"
        )
        master_build = await _seed_completed_build(
            db_session,
            project_id=project_id,
            project_slug="renamed-project",
            git_ref="master",
            days=1,
        )
        await EditionStore(
            session=db_session, logger=_logger()
        ).set_current_build(edition_id=main_id, build_id=master_build)
        main_build = await _seed_completed_build(
            db_session,
            project_id=project_id,
            project_slug="renamed-project",
            git_ref="main",
            days=2,
        )
        draft_id = await _seed_draft_edition(
            db_session, project_id=project_id, slug="main", git_ref="main"
        )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )

    _seed_refs(
        mock_github.router,
        owner="acme",
        repo="renamed",
        branches=["main"],
        tags=["v1.0"],
        default_branch="main",
    )

    with capture_logs() as captured:
        result = await _run_audit(
            mock_github=mock_github,
            org_id=org_id,
            org_slug=org_slug,
            run_id=run_id,
            queue_job_id=queue_job_id,
            events=events,
            arq_queue=arq_queue,
        )

    assert result == "completed"
    assert (await _load_project(project_id)).github_default_branch == "main"
    main = await _load_edition(main_id)
    assert main is not None
    assert main.tracking_params == {"git_ref": "main"}
    assert main.current_build_id == main_build
    assert main.publish_status is PublishStatus.pending
    assert await _load_edition(draft_id) is None
    assert count_jobs_by_name(arq_queue, "publish_edition") == 1
    assert count_jobs_by_name(arq_queue, "dashboard_build") == 1
    publisher = events.edition_lifecycle
    assert isinstance(publisher, MockEventPublisher)
    [event] = publisher.published
    assert event.action is LifecycleAction.update
    assert event.edition_kind is MetricsEditionKind.main
    assert (event.organization, event.project) == (org_slug, "renamed-project")
    [rewrite_log] = [
        entry
        for entry in captured
        if entry["event"] == "Rewrote __main to track the default branch"
    ]
    assert rewrite_log["trigger"] == "audit"
    assert rewrite_log["main_rewritten_from"] == "master"
    await manager.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("main_mode", "main_ref"),
    [
        (TrackingMode.git_ref, "docs"),
        (TrackingMode.git_ref, "v1.0"),
        (TrackingMode.lsst_doc, ""),
    ],
    ids=["live-branch", "live-tag", "lsst-doc"],
)
async def test_git_ref_audit_leaves_main_on_a_live_ref(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
    main_mode: TrackingMode,
    main_ref: str,
) -> None:
    """A ``__main`` pinned to a live branch or tag, or in ``lsst_doc``, stays.

    The tick still records the default branch, but ``__main`` keeps its
    tracking and pointer, the ``main`` draft survives, and nothing is
    queued or announced.
    """
    manager, events = await build_event_manager(Configuration())
    arq_queue = _maintenance_queue()
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-db-pinned")
        installation_id = mock_github.seed_installation(
            "acme", "pinned", installation_id=83, owner_id=555
        )
        project_id = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="pinned-project",
            owner="acme",
            repo="pinned",
            installation_id=installation_id,
        )
        main_id = await _seed_main_edition(
            db_session,
            project_id=project_id,
            git_ref=main_ref,
            tracking_mode=main_mode,
        )
        await _seed_completed_build(
            db_session,
            project_id=project_id,
            project_slug="pinned-project",
            git_ref="main",
            days=2,
        )
        draft_id = await _seed_draft_edition(
            db_session, project_id=project_id, slug="main", git_ref="main"
        )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )

    _seed_refs(
        mock_github.router,
        owner="acme",
        repo="pinned",
        branches=["main", "docs"],
        tags=["v1.0"],
        default_branch="main",
    )

    result = await _run_audit(
        mock_github=mock_github,
        org_id=org_id,
        org_slug=org_slug,
        run_id=run_id,
        queue_job_id=queue_job_id,
        events=events,
        arq_queue=arq_queue,
    )

    assert result == "completed"
    assert (await _load_project(project_id)).github_default_branch == "main"
    main = await _load_edition(main_id)
    assert main is not None
    assert main.tracking_mode is main_mode
    if main_mode is TrackingMode.git_ref:
        assert main.tracking_params == {"git_ref": main_ref}
    assert main.current_build_id is None
    assert await _load_edition(draft_id) is not None
    assert count_jobs_by_name(arq_queue, "publish_edition") == 0
    assert count_jobs_by_name(arq_queue, "dashboard_build") == 0
    publisher = events.edition_lifecycle
    assert isinstance(publisher, MockEventPublisher)
    assert publisher.published == []
    await manager.aclose()


@pytest.mark.asyncio
async def test_git_ref_audit_isolates_a_repository_metadata_failure(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """One project's failed ``GET /repos`` does not stop the org's pass.

    The failing project keeps its ``NULL`` column until a later tick,
    but its ref set was fetched, so its ``ref_deleted`` reaping still
    runs; the healthy project's column is filled. The failure is logged
    and rolls the queue-job row to ``completed_with_errors`` like a
    ref-set failure.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-db-flaky")
        flaky_installation = mock_github.seed_installation(
            "acme", "meta-flaky", installation_id=84, owner_id=555
        )
        healthy_installation = mock_github.seed_installation(
            "acme", "meta-healthy", installation_id=85, owner_id=555
        )
        flaky_id = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="meta-flaky",
            owner="acme",
            repo="meta-flaky",
            installation_id=flaky_installation,
        )
        healthy_id = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="meta-healthy",
            owner="acme",
            repo="meta-healthy",
            installation_id=healthy_installation,
        )
        reaped_id = await _seed_draft_edition(
            db_session,
            project_id=flaky_id,
            slug="gone-branch",
            git_ref="tickets/DM-gone",
        )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )

    _seed_refs(
        mock_github.router,
        owner="acme",
        repo="meta-flaky",
        branches=["main"],
        default_branch=None,
    )
    mock_github.router.get(
        f"{GITHUB_API_BASE_URL}/repos/acme/meta-flaky"
    ).mock(return_value=httpx.Response(502, json={"message": "Bad Gateway"}))
    _seed_refs(
        mock_github.router,
        owner="acme",
        repo="meta-healthy",
        branches=["master"],
        default_branch="master",
    )

    with capture_logs() as captured:
        result = await _run_audit(
            mock_github=mock_github,
            org_id=org_id,
            org_slug=org_slug,
            run_id=run_id,
            queue_job_id=queue_job_id,
        )

    assert result == "completed_with_errors"
    assert (await _load_project(flaky_id)).github_default_branch is None
    assert (await _load_project(healthy_id)).github_default_branch == "master"
    assert await _load_edition(reaped_id) is None
    [failure_log] = [
        entry
        for entry in captured
        if entry["event"].startswith(
            "Git ref audit: GitHub repository metadata fetch failed"
        )
    ]
    assert failure_log["project"] == "meta-flaky"
    assert failure_log["error_type"] == "RepositoryRefFetchError"

    async for session in db_session_dependency():
        async with session.begin():
            qj = await QueueJobStore(session=session, logger=_logger()).get(
                queue_job_id
            )
            assert qj is not None
            assert qj.status == JobStatus.completed_with_errors
            run = await GitRefAuditRunStore(
                session=session, logger=_logger()
            ).get(run_id)
            assert run is not None
            assert run.status is GitRefAuditRunStatus.partial_failure


@pytest.mark.asyncio
async def test_git_ref_audit_summary_counts_default_branch_work(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """The per-org summary reports updates and rewrites, then zeros.

    The first tick fills one ``NULL`` column and rewrites one ``__main``
    (a second project's column only fills); a repeat tick against the
    same GitHub state finds nothing left to change.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-db-summary")
        for repo, installation_id in (("sum-a", 86), ("sum-b", 87)):
            mock_github.seed_installation(
                "acme", repo, installation_id=installation_id, owner_id=555
            )
        project_a = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="sum-a",
            owner="acme",
            repo="sum-a",
            installation_id=86,
        )
        await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="sum-b",
            owner="acme",
            repo="sum-b",
            installation_id=87,
        )
        await _seed_main_edition(
            db_session, project_id=project_a, git_ref="master"
        )

    for repo in ("sum-a", "sum-b"):
        _seed_refs(
            mock_github.router,
            owner="acme",
            repo=repo,
            branches=["main"],
            default_branch="main",
        )

    summaries = []
    for _tick in range(2):
        async with db_session.begin():
            run_id, queue_job_id = await _seed_run_and_queue_job(
                db_session, org_id=org_id, org_slug=org_slug
            )
        with capture_logs() as captured:
            result = await _run_audit(
                mock_github=mock_github,
                org_id=org_id,
                org_slug=org_slug,
                run_id=run_id,
                queue_job_id=queue_job_id,
            )
        assert result == "completed"
        [summary] = [
            entry
            for entry in captured
            if entry["event"] == "Git ref audit completed for org"
        ]
        summaries.append(
            (
                summary["default_branch_updates"],
                summary["main_rewrites"],
                summary["default_branch_errors"],
            )
        )

    assert summaries == [(2, 1, 0), (0, 0, 0)]


@dataclass(frozen=True, slots=True)
class _ConvergenceFailureOrg:
    """An org whose middle project's default-branch convergence fails.

    Three bound projects, ``conv-a`` / ``conv-b`` / ``conv-c`` in the
    audit's slug order, each renamed ``master`` → ``main``: ``__main``
    tracks ``master`` and serves a ``master`` build, a newer ``main``
    build and a ``main`` draft exist, and the live set holds only
    ``main``. ``conv-c`` also carries a draft on a deleted branch for
    the pass's ``ref_deleted`` reaping.
    """

    org_id: int
    org_slug: str
    run_id: int
    queue_job_id: int
    project_ids: dict[str, int]
    main_ids: dict[str, int]
    master_builds: dict[str, int]
    main_builds: dict[str, int]
    draft_ids: dict[str, int]
    gone_draft_id: int

    @property
    def failing_id(self) -> int:
        return self.project_ids["conv-b"]


async def _seed_convergence_failure_org(
    db_session: AsyncSession, mock_github: GitHubMock, *, org_slug: str
) -> _ConvergenceFailureOrg:
    project_ids: dict[str, int] = {}
    main_ids: dict[str, int] = {}
    master_builds: dict[str, int] = {}
    main_builds: dict[str, int] = {}
    draft_ids: dict[str, int] = {}
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug=org_slug)
        for offset, slug in enumerate(("conv-a", "conv-b", "conv-c")):
            installation_id = mock_github.seed_installation(
                "acme",
                f"{org_slug}-{slug}",
                installation_id=90 + offset,
                owner_id=555,
            )
            project_id = await _seed_github_project(
                db_session,
                org_id=org_id,
                slug=slug,
                owner="acme",
                repo=f"{org_slug}-{slug}",
                installation_id=installation_id,
            )
            project_ids[slug] = project_id
            main_ids[slug] = await _seed_main_edition(
                db_session, project_id=project_id, git_ref="master"
            )
            master_builds[slug] = await _seed_completed_build(
                db_session,
                project_id=project_id,
                project_slug=slug,
                git_ref="master",
                days=1,
            )
            await EditionStore(
                session=db_session, logger=_logger()
            ).set_current_build(
                edition_id=main_ids[slug], build_id=master_builds[slug]
            )
            main_builds[slug] = await _seed_completed_build(
                db_session,
                project_id=project_id,
                project_slug=slug,
                git_ref="main",
                days=2,
            )
            draft_ids[slug] = await _seed_draft_edition(
                db_session, project_id=project_id, slug="main", git_ref="main"
            )
            _seed_refs(
                mock_github.router,
                owner="acme",
                repo=f"{org_slug}-{slug}",
                branches=["main"],
                default_branch="main",
            )
        gone_draft_id = await _seed_draft_edition(
            db_session,
            project_id=project_ids["conv-c"],
            slug="gone-branch",
            git_ref="tickets/DM-gone",
        )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )
    return _ConvergenceFailureOrg(
        org_id=org_id,
        org_slug=org_slug,
        run_id=run_id,
        queue_job_id=queue_job_id,
        project_ids=project_ids,
        main_ids=main_ids,
        master_builds=master_builds,
        main_builds=main_builds,
        draft_ids=draft_ids,
        gone_draft_id=gone_draft_id,
    )


def _fail_convergence_after_apply(
    monkeypatch: pytest.MonkeyPatch, *, project_id: int
) -> None:
    """Make one project's convergence raise once the rule has run.

    The real rule runs first, so the failure lands after every write it
    makes — column, rewrite, draft retirement, repoint, and the deferred
    ``publish_edition`` — which is what the rollback has to undo.
    """
    apply = DefaultBranchService.apply

    async def _apply_then_fail(
        self: DefaultBranchService, *, project: Project, **kwargs: Any
    ) -> DefaultBranchOutcome:
        outcome = await apply(self, project=project, **kwargs)
        if project.id == project_id:
            msg = "convergence exploded"
            raise RuntimeError(msg)
        return outcome

    monkeypatch.setattr(DefaultBranchService, "apply", _apply_then_fail)


@pytest.mark.asyncio
async def test_git_ref_audit_isolates_a_default_branch_convergence_failure(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One project's failed convergence does not stop the org's pass.

    The projects either side of it still converge, the pass's
    ``ref_deleted`` reaping — which runs after convergence — still
    soft-deletes the deleted branch's draft, and the queue job ends
    ``completed_with_errors`` rather than ``failed``. The failure is
    logged and counted on the summary line.
    """
    seeded = await _seed_convergence_failure_org(
        db_session, mock_github, org_slug="gra-conv-isolate"
    )
    _fail_convergence_after_apply(monkeypatch, project_id=seeded.failing_id)

    with capture_logs() as captured:
        result = await _run_audit(
            mock_github=mock_github,
            org_id=seeded.org_id,
            org_slug=seeded.org_slug,
            run_id=seeded.run_id,
            queue_job_id=seeded.queue_job_id,
        )

    assert result == "completed_with_errors"
    for slug in ("conv-a", "conv-c"):
        project = await _load_project(seeded.project_ids[slug])
        assert project.github_default_branch == "main"
        main = await _load_edition(seeded.main_ids[slug])
        assert main is not None
        assert main.tracking_params == {"git_ref": "main"}
        assert main.current_build_id == seeded.main_builds[slug]
    assert await _load_edition(seeded.gone_draft_id) is None
    [failure_log] = [
        entry
        for entry in captured
        if entry["event"]
        == (
            "Git ref audit: default branch convergence failed, "
            "skipping project for this pass"
        )
    ]
    assert failure_log["log_level"] == "warning"
    assert failure_log["project"] == "conv-b"
    assert failure_log["error"] == "convergence exploded"
    assert failure_log["error_type"] == "RuntimeError"
    [summary] = [
        entry
        for entry in captured
        if entry["event"] == "Git ref audit completed for org"
    ]
    assert summary["had_failures"] is True
    assert summary["default_branch_updates"] == 2
    assert summary["main_rewrites"] == 2
    assert summary["default_branch_errors"] == 1

    async for session in db_session_dependency():
        async with session.begin():
            qj = await QueueJobStore(session=session, logger=_logger()).get(
                seeded.queue_job_id
            )
            assert qj is not None
            assert qj.status == JobStatus.completed_with_errors
            run = await GitRefAuditRunStore(
                session=session, logger=_logger()
            ).get(seeded.run_id)
            assert run is not None
            assert run.status is GitRefAuditRunStatus.partial_failure


@pytest.mark.asyncio
async def test_git_ref_audit_rolls_back_a_failed_convergence(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A project whose convergence fails keeps none of the rule's writes.

    The rule ran to completion before the failure, so each write it
    made — the column, the ``__main`` rewrite and repoint, the retired
    ``main`` draft — has to have been rolled back with the project's
    transaction, leaving it exactly as the next tick will find it.
    """
    seeded = await _seed_convergence_failure_org(
        db_session, mock_github, org_slug="gra-conv-rollback"
    )
    _fail_convergence_after_apply(monkeypatch, project_id=seeded.failing_id)

    result = await _run_audit(
        mock_github=mock_github,
        org_id=seeded.org_id,
        org_slug=seeded.org_slug,
        run_id=seeded.run_id,
        queue_job_id=seeded.queue_job_id,
    )

    assert result == "completed_with_errors"
    project = await _load_project(seeded.failing_id)
    assert project.github_default_branch is None
    main = await _load_edition(seeded.main_ids["conv-b"])
    assert main is not None
    assert main.tracking_params == {"git_ref": "master"}
    assert main.current_build_id == seeded.master_builds["conv-b"]
    assert main.publish_status is not PublishStatus.pending
    assert await _load_edition(seeded.draft_ids["conv-b"]) is not None


@pytest.mark.asyncio
async def test_git_ref_audit_drops_a_failed_convergence_publish_job(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The ``publish_edition`` a failed convergence deferred never reaches arq.

    The rule repointed the failing project's ``__main`` and deferred
    its publish before the failure rolled the job's row back. Only the
    two converged projects' publishes are handed to arq, each naming a
    row that exists.
    """
    arq_queue = _maintenance_queue()
    seeded = await _seed_convergence_failure_org(
        db_session, mock_github, org_slug="gra-conv-discard"
    )
    _fail_convergence_after_apply(monkeypatch, project_id=seeded.failing_id)

    result = await _run_audit(
        mock_github=mock_github,
        org_id=seeded.org_id,
        org_slug=seeded.org_slug,
        run_id=seeded.run_id,
        queue_job_id=seeded.queue_job_id,
        arq_queue=arq_queue,
    )

    assert result == "completed_with_errors"
    jobs = get_jobs_by_name(arq_queue, "publish_edition")
    assert len(jobs) == 2
    async for session in db_session_dependency():
        async with session.begin():
            store = QueueJobStore(session=session, logger=_logger())
            for job in jobs:
                row = await store.get(job.kwargs["payload"]["queue_job_id"])
                assert row is not None
                assert row.backend_job_id == job.id


@pytest.mark.asyncio
async def test_git_ref_audit_cancel_fails_the_row_and_finalises_the_run(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An arq cancel mid-audit fails the row and rolls up its run.

    The org's pass is cancelled while it loads the org's GitHub-bound
    projects, as a rolling deploy's SIGTERM would catch it. Its row must
    not sit ``in_progress`` until ``lifecycle_reaper``: it fails with a
    ``CancelledError`` payload read against the maintenance pool's
    timeout, and — being the run's only child — rolls the parent
    ``git_ref_audit_runs`` row to ``partial_failure`` exactly as the
    ``except Exception`` branch would, before the cancel re-raises.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-cancel")
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )
    hang = HangUntilCancelled()
    monkeypatch.setattr(ProjectStore, "list_github_bound_by_org", hang)

    async with httpx2.AsyncClient() as http_client:
        ctx = make_worker_ctx(http_client=http_client)
        task = asyncio.create_task(
            git_ref_audit(
                ctx,
                {
                    "org_id": org_id,
                    "org_slug": org_slug,
                    "git_ref_audit_run_id": run_id,
                    "queue_job_id": queue_job_id,
                },
            )
        )
        await cancel_when_reached(task, hang.reached)

    async for session in db_session_dependency():
        async with session.begin():
            qj = await QueueJobStore(session=session, logger=_logger()).get(
                queue_job_id
            )
            assert qj is not None
            assert qj.status == JobStatus.failed
            assert qj.errors is not None
            assert qj.errors["type"] == "CancelledError"
            assert qj.errors["reason"] == "worker_shutdown"
            assert qj.errors["timeout_seconds"] == (
                worker_config.maintenance_job_timeout_seconds
            )
            run = await GitRefAuditRunStore(
                session=session, logger=_logger()
            ).get(run_id)
            assert run is not None
            assert run.status == GitRefAuditRunStatus.partial_failure


def _audit_summary(
    captured: list[MutableMapping[str, Any]],
) -> MutableMapping[str, Any]:
    """Return the pass's one ``Git ref audit completed for org`` line."""
    [summary] = [
        entry
        for entry in captured
        if entry["event"] == "Git ref audit completed for org"
    ]
    return summary


def _resolved_project_ids(arq_queue: MockArqQueue) -> list[int]:
    """Return the project ids of the ``project_github_resolve`` jobs.

    Asserts each job went onto the maintenance pool with the plain
    ``{"project_id": ...}`` payload a create enqueues.
    """
    jobs = get_jobs_by_name(arq_queue, "project_github_resolve")
    assert {job.queue_name for job in jobs} <= {MAINTENANCE_QUEUE_NAME}
    assert all(set(job.kwargs["payload"]) == {"project_id"} for job in jobs)
    return sorted(job.kwargs["payload"]["project_id"] for job in jobs)


@pytest.mark.asyncio
async def test_git_ref_audit_enqueues_github_resolve_for_missing_ids(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """A pass resolves each bound project still missing its GitHub ids.

    1375 of 1376 prod synced projects lack ``github_repo_id`` (PRD
    #803): keeper-sync created them without a resolve, and the
    ``installation.created`` backfill only reached the projects that
    existed at install time. Each pass therefore enqueues one
    ``project_github_resolve`` onto the maintenance pool for every
    non-deleted bound project whose ``github_repo_id`` is ``NULL``, and
    counts them on its summary line. A project that already has its ids,
    one with no GitHub binding, and a soft-deleted one enqueue nothing.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-ids")
        missing = [
            await _seed_github_project(
                db_session, org_id=org_id, slug=slug, owner="acme", repo=slug
            )
            for slug in ("ids-a", "ids-b")
        ]
        await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="ids-known",
            owner="acme",
            repo="ids-known",
            installation_id=mock_github.seed_installation(
                "acme", "ids-known", installation_id=71, owner_id=555
            ),
            repo_id=7100,
        )
        await _seed_non_github_project(
            db_session, org_id=org_id, slug="ids-gitlab"
        )
        deleted_id = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="ids-deleted",
            owner="acme",
            repo="ids-deleted",
        )
        await db_session.execute(
            update(SqlProject)
            .where(SqlProject.id == deleted_id)
            .values(date_deleted=datetime.now(tz=UTC))
        )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )
    _seed_refs(mock_github.router, owner="acme", repo="ids-known")
    arq_queue = _maintenance_queue()

    with capture_logs() as captured:
        result = await _run_audit(
            mock_github=mock_github,
            org_id=org_id,
            org_slug=org_slug,
            run_id=run_id,
            queue_job_id=queue_job_id,
            arq_queue=arq_queue,
        )

    assert result == "completed"
    assert _resolved_project_ids(arq_queue) == sorted(missing)
    assert _audit_summary(captured)["github_resolves_enqueued"] == 2


async def _run_resolves(
    *, mock_github: GitHubMock, arq_queue: MockArqQueue
) -> list[str]:
    """Run every queued ``project_github_resolve`` job, as the pool would."""
    async with httpx2.AsyncClient() as http_client:
        ctx = _make_ctx(http_client=http_client, mock_github=mock_github)
        return sorted(
            [
                await project_github_resolve(ctx, job.kwargs["payload"])
                for job in get_jobs_by_name(
                    arq_queue, "project_github_resolve"
                )
            ]
        )


@pytest.mark.asyncio
async def test_git_ref_audit_id_backfill_is_idempotent(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """A repeat pass re-enqueues only the projects still missing ids.

    Both projects lack ids on the first pass. Their resolves then run:
    the App is installed on one repository, which records its ids, and
    not on the other, which ends ``not_installed`` with its ids still
    ``NULL``. The second pass enqueues nothing for the resolved project
    and enqueues the uninstalled one again.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-ids-again")
        installed_id = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="ids-installed",
            owner="acme",
            repo="ids-installed",
        )
        uninstalled_id = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="ids-uninstalled",
            owner="acme",
            repo="ids-uninstalled",
        )
    mock_github.seed_installation(
        "acme", "ids-installed", installation_id=72, owner_id=555
    )
    mock_github.seed_repo("acme", "ids-installed", repo_id=7200, owner_id=555)
    _seed_refs(
        mock_github.router,
        owner="acme",
        repo="ids-installed",
        default_branch=None,
    )
    mock_github.router.get(
        f"{GITHUB_API_BASE_URL}/repos/acme/ids-uninstalled/installation"
    ).mock(return_value=httpx.Response(404, json={"message": "Not Found"}))

    passes = []
    for _tick in range(2):
        async with db_session.begin():
            run_id, queue_job_id = await _seed_run_and_queue_job(
                db_session, org_id=org_id, org_slug=org_slug
            )
        arq_queue = _maintenance_queue()
        with capture_logs() as captured:
            result = await _run_audit(
                mock_github=mock_github,
                org_id=org_id,
                org_slug=org_slug,
                run_id=run_id,
                queue_job_id=queue_job_id,
                arq_queue=arq_queue,
            )
        assert result == "completed"
        passes.append(
            (
                _resolved_project_ids(arq_queue),
                _audit_summary(captured)["github_resolves_enqueued"],
                await _run_resolves(
                    mock_github=mock_github, arq_queue=arq_queue
                ),
            )
        )

    assert passes == [
        (
            sorted([installed_id, uninstalled_id]),
            2,
            ["completed", "not_installed"],
        ),
        ([uninstalled_id], 1, ["not_installed"]),
    ]
    assert (await _load_project(installed_id)).github_repo_id == 7200
    assert (await _load_project(uninstalled_id)).github_repo_id is None


@pytest.mark.asyncio
async def test_git_ref_audit_id_backfill_survives_an_enqueue_failure(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed resolve enqueue is logged and the pass carries on.

    The queue refuses the first project's resolve. That failure is
    logged with the project's id, the second project's resolve is still
    enqueued, and the pass's ref audit still runs to completion: the
    failing project's draft on a deleted branch is soft-deleted. Only
    the job that landed counts on the summary line, and the pass ends
    ``completed``, since the next pass enqueues the project again.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-ids-fail")
        # An installation id but no repository id: the pass reads the
        # project with its token, and the backfill, which keys on the
        # repository id, still enqueues its resolve.
        failing_id = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="ids-fail-a",
            owner="acme",
            repo="ids-fail-a",
            installation_id=mock_github.seed_installation(
                "acme", "ids-fail-a", installation_id=73, owner_id=555
            ),
        )
        queued_id = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="ids-fail-b",
            owner="acme",
            repo="ids-fail-b",
        )
        gone_draft_id = await _seed_draft_edition(
            db_session,
            project_id=failing_id,
            slug="gone-branch",
            git_ref="tickets/DM-gone",
        )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )
    _seed_refs(mock_github.router, owner="acme", repo="ids-fail-a")

    arq_queue = _maintenance_queue()
    real_enqueue = arq_queue.enqueue

    async def _enqueue(
        task_name: str, *args: Any, **kwargs: Any
    ) -> JobMetadata:
        if (
            task_name == "project_github_resolve"
            and kwargs["payload"]["project_id"] == failing_id
        ):
            msg = "maintenance queue unavailable"
            raise RuntimeError(msg)
        return await real_enqueue(task_name, *args, **kwargs)

    monkeypatch.setattr(arq_queue, "enqueue", _enqueue)

    with capture_logs() as captured:
        result = await _run_audit(
            mock_github=mock_github,
            org_id=org_id,
            org_slug=org_slug,
            run_id=run_id,
            queue_job_id=queue_job_id,
            arq_queue=arq_queue,
        )

    assert result == "completed"
    assert _resolved_project_ids(arq_queue) == [queued_id]
    [failure] = [
        entry
        for entry in captured
        if entry["event"] == "Failed to enqueue project_github_resolve"
    ]
    assert failure["project_id"] == failing_id
    assert failure["project"] == "ids-fail-a"
    assert await _load_edition(gone_draft_id) is None
    assert _audit_summary(captured)["github_resolves_enqueued"] == 1


_SKIP_LINE = (
    "Git ref audit: skipped projects without a GitHub App installation"
)
"""The per-org line naming the projects a pass skipped for want of a token."""


def _repo_calls(mock_github: GitHubMock, repo: str) -> list[httpx.Request]:
    """Return every request the pass sent about ``acme/{repo}``."""
    prefix = f"/repos/acme/{repo}"
    return [
        call.request
        for call in mock_github.router.calls
        if call.request.url.path == prefix
        or call.request.url.path.startswith(f"{prefix}/")
    ]


@pytest.mark.asyncio
async def test_git_ref_audit_skips_a_project_without_an_installation(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """A bound project with no installation id is never read (PRD #817).

    An anonymous read shares GitHub's 60-an-hour budget per source
    address with every pod behind the same NAT, so an organization with
    more than a few dozen such projects exhausts it every pass. The
    audit therefore sends no request at all for a tokenless project —
    neither its ref set nor its repository — and leaves its draft on a
    vanished branch alone, since it has no evidence the ref is gone.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-tokenless")
        project_id = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="tokenless",
            owner="acme",
            repo="tokenless",
        )
        draft_id = await _seed_draft_edition(
            db_session,
            project_id=project_id,
            slug="gone-branch",
            git_ref="tickets/DM-gone",
        )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )
    _seed_refs(
        mock_github.router,
        owner="acme",
        repo="tokenless",
        branches=["main"],
        default_branch="main",
    )

    await _run_audit(
        mock_github=mock_github,
        org_id=org_id,
        org_slug=org_slug,
        run_id=run_id,
        queue_job_id=queue_job_id,
    )

    assert _repo_calls(mock_github, "tokenless") == []
    assert await _load_edition(draft_id) is not None
    assert (await _load_project(project_id)).github_default_branch is None


def _seed_rate_limited(router: respx.Router, *, repo: str) -> None:
    """Answer every read of ``acme/{repo}`` with GitHub's 429 rate limit.

    What an anonymous read gets once the shared per-address budget is
    spent, so a pass that still read the repository would fail on it.
    """
    for path in ("", "/git/matching-refs/heads", "/git/matching-refs/tags"):
        router.get(f"{GITHUB_API_BASE_URL}/repos/acme/{repo}{path}").mock(
            return_value=httpx.Response(
                429, json={"message": "API rate limit exceeded"}
            )
        )


@pytest.mark.asyncio
async def test_git_ref_audit_tokenless_skip_is_not_a_failure(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """A pass whose only unread projects were tokenless ends clean.

    The skip is deliberate, not a failed read: the queue job ends
    ``completed`` and the run ``succeeded``, rather than the
    ``completed_with_errors`` / ``partial_failure`` the rate-limited
    anonymous reads used to leave every pass.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-tl-clean")
        await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="tl-clean",
            owner="acme",
            repo="tl-clean",
        )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )
    _seed_rate_limited(mock_github.router, repo="tl-clean")

    with capture_logs() as captured:
        result = await _run_audit(
            mock_github=mock_github,
            org_id=org_id,
            org_slug=org_slug,
            run_id=run_id,
            queue_job_id=queue_job_id,
        )

    assert result == "completed"
    assert _audit_summary(captured)["had_failures"] is False
    async for session in db_session_dependency():
        async with session.begin():
            qj = await QueueJobStore(session=session, logger=_logger()).get(
                queue_job_id
            )
            assert qj is not None
            assert qj.status == JobStatus.completed
            run = await GitRefAuditRunStore(
                session=session, logger=_logger()
            ).get(run_id)
            assert run is not None
            assert run.status is GitRefAuditRunStatus.succeeded


@pytest.mark.asyncio
async def test_git_ref_audit_reports_tokenless_projects_once_per_org(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """One info line per org names the skipped count and ten examples.

    Twelve tokenless projects are counted on the pass's summary line as
    ``projects_skipped_no_installation`` and named, the first ten by
    slug, on a single ``skipped projects`` line that carries the org —
    the organization that needs the App. No line above debug names a
    skipped project individually.
    """
    slugs = [f"tl-many-{index:02d}" for index in range(12)]
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-tl-many")
        for slug in slugs:
            await _seed_github_project(
                db_session, org_id=org_id, slug=slug, owner="acme", repo=slug
            )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )

    with capture_logs() as captured:
        await _run_audit(
            mock_github=mock_github,
            org_id=org_id,
            org_slug=org_slug,
            run_id=run_id,
            queue_job_id=queue_job_id,
        )

    assert _audit_summary(captured)["projects_skipped_no_installation"] == 12
    [skip_line] = [entry for entry in captured if entry["event"] == _SKIP_LINE]
    assert skip_line["log_level"] == "info"
    assert skip_line["org"] == org_slug
    assert skip_line["count"] == 12
    assert skip_line["examples"] == slugs[:10]
    assert not [
        entry
        for entry in captured
        if entry.get("project") in slugs and entry["log_level"] != "debug"
    ]


@pytest.mark.asyncio
async def test_git_ref_audit_omits_the_skip_line_without_tokenless_projects(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """An org whose every bound project has a token logs no skip line.

    The summary line still carries ``projects_skipped_no_installation``,
    as zero, so the field is there to chart whatever the pass did.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-tl-none")
        await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="tl-none",
            owner="acme",
            repo="tl-none",
            installation_id=mock_github.seed_installation(
                "acme", "tl-none", installation_id=88, owner_id=555
            ),
        )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )
    _seed_refs(mock_github.router, owner="acme", repo="tl-none")

    with capture_logs() as captured:
        await _run_audit(
            mock_github=mock_github,
            org_id=org_id,
            org_slug=org_slug,
            run_id=run_id,
            queue_job_id=queue_job_id,
        )

    assert _audit_summary(captured)["projects_skipped_no_installation"] == 0
    assert not [entry for entry in captured if entry["event"] == _SKIP_LINE]


@pytest.mark.asyncio
async def test_git_ref_audit_mixed_org_reads_only_tokened_projects(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """A tokenless neighbour changes nothing for a tokened project.

    The tokened project is read with its installation's token: its
    draft on a vanished branch is reaped and its ``NULL`` default branch
    filled, exactly as before. Its tokenless neighbour is never read,
    so its own draft and column stay as they were.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-tl-mixed")
        tokened_id = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="tl-mixed-app",
            owner="acme",
            repo="tl-mixed-app",
            installation_id=mock_github.seed_installation(
                "acme", "tl-mixed-app", installation_id=89, owner_id=555
            ),
        )
        tokenless_id = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="tl-mixed-bare",
            owner="acme",
            repo="tl-mixed-bare",
        )
        reaped_id = await _seed_draft_edition(
            db_session,
            project_id=tokened_id,
            slug="gone-branch",
            git_ref="tickets/DM-gone",
        )
        kept_id = await _seed_draft_edition(
            db_session,
            project_id=tokenless_id,
            slug="gone-branch",
            git_ref="tickets/DM-gone",
        )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )
    for repo in ("tl-mixed-app", "tl-mixed-bare"):
        _seed_refs(
            mock_github.router,
            owner="acme",
            repo=repo,
            branches=["master"],
            default_branch="master",
        )

    result = await _run_audit(
        mock_github=mock_github,
        org_id=org_id,
        org_slug=org_slug,
        run_id=run_id,
        queue_job_id=queue_job_id,
    )

    assert result == "completed"
    tokened_calls = _repo_calls(mock_github, "tl-mixed-app")
    assert {request.url.path for request in tokened_calls} == {
        "/repos/acme/tl-mixed-app",
        "/repos/acme/tl-mixed-app/git/matching-refs/heads",
        "/repos/acme/tl-mixed-app/git/matching-refs/tags",
    }
    assert all("authorization" in request.headers for request in tokened_calls)
    assert _repo_calls(mock_github, "tl-mixed-bare") == []
    assert await _load_edition(reaped_id) is None
    assert await _load_edition(kept_id) is not None
    assert (await _load_project(tokened_id)).github_default_branch == "master"
    assert (await _load_project(tokenless_id)).github_default_branch is None


@pytest.mark.asyncio
async def test_git_ref_audit_reads_a_project_once_it_gains_an_installation(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """The pass after a project records its installation id reads it.

    The first pass skips the tokenless project. Once its installation id
    is recorded — by its resolve, or an ``installation`` delivery — the
    next pass reads it with the token and reaps its draft on a vanished
    branch, with nothing else changed.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-tl-gains")
        project_id = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="tl-gains",
            owner="acme",
            repo="tl-gains",
        )
        draft_id = await _seed_draft_edition(
            db_session,
            project_id=project_id,
            slug="gone-branch",
            git_ref="tickets/DM-gone",
        )
    _seed_refs(mock_github.router, owner="acme", repo="tl-gains")

    skipped = []
    for tick in range(2):
        if tick == 1:
            async with db_session.begin():
                await db_session.execute(
                    update(SqlProject)
                    .where(SqlProject.id == project_id)
                    .values(
                        github_installation_id=mock_github.seed_installation(
                            "acme", "tl-gains", installation_id=90
                        )
                    )
                )
        async with db_session.begin():
            run_id, queue_job_id = await _seed_run_and_queue_job(
                db_session, org_id=org_id, org_slug=org_slug
            )
        with capture_logs() as captured:
            await _run_audit(
                mock_github=mock_github,
                org_id=org_id,
                org_slug=org_slug,
                run_id=run_id,
                queue_job_id=queue_job_id,
            )
        skipped.append(
            (
                _audit_summary(captured)["projects_skipped_no_installation"],
                len(_repo_calls(mock_github, "tl-gains")),
                await _load_edition(draft_id) is None,
            )
        )

    assert skipped == [(1, 0, False), (0, 3, True)]


_EMPTY_LINE = (
    "Git ref audit: GitHub repository is empty, skipping project for this pass"
)
"""The per-project line naming a project skipped for an empty repository."""


def _seed_empty_repository(router: respx.Router, *, repo: str) -> None:
    """Answer ``acme/{repo}`` as GitHub answers a repository with no commits.

    Its git-data ref endpoints answer ``409 Conflict`` ("Git Repository is
    empty"), while ``GET /repos`` still answers 200 with a default branch
    — seeded so that a pass which read it would be seen doing so.
    """
    _seed_refs(router, owner="acme", repo=repo, default_branch="main")
    base = f"{GITHUB_API_BASE_URL}/repos/acme/{repo}/git/matching-refs"
    for kind in ("heads", "tags"):
        router.get(f"{base}/{kind}").mock(
            return_value=httpx.Response(
                409, json={"message": "Git Repository is empty."}
            )
        )


@pytest.mark.asyncio
async def test_git_ref_audit_skips_an_empty_repository(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """A repository with no commits is skipped quietly (PRD #821).

    Its ref read answers 409, so the pass reads nothing more for it — not
    its default branch — and leaves its draft on a vanished branch and
    its default-branch column alone. One info line names the repository
    and its installation; no warning is logged for it.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-empty")
        project_id = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="empty",
            owner="acme",
            repo="empty",
            installation_id=mock_github.seed_installation(
                "acme", "empty", installation_id=91, owner_id=555
            ),
        )
        draft_id = await _seed_draft_edition(
            db_session,
            project_id=project_id,
            slug="gone-branch",
            git_ref="tickets/DM-gone",
        )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )
    _seed_empty_repository(mock_github.router, repo="empty")

    with capture_logs() as captured:
        await _run_audit(
            mock_github=mock_github,
            org_id=org_id,
            org_slug=org_slug,
            run_id=run_id,
            queue_job_id=queue_job_id,
        )

    assert {
        request.url.path for request in _repo_calls(mock_github, "empty")
    } == {"/repos/acme/empty/git/matching-refs/heads"}
    [empty_line] = [
        entry for entry in captured if entry["event"] == _EMPTY_LINE
    ]
    assert empty_line["log_level"] == "info"
    assert empty_line["owner"] == "acme"
    assert empty_line["repo"] == "empty"
    assert empty_line["installation_id"] == 91
    assert empty_line["project"] == "empty"
    assert not [entry for entry in captured if entry["log_level"] == "warning"]
    assert await _load_edition(draft_id) is not None
    assert (await _load_project(project_id)).github_default_branch is None


async def _load_run_statuses(
    *, queue_job_id: int, run_id: int
) -> tuple[JobStatus, GitRefAuditRunStatus]:
    """Return the pass's queue-job status and its parent run's status."""
    async for session in db_session_dependency():
        async with session.begin():
            qj = await QueueJobStore(session=session, logger=_logger()).get(
                queue_job_id
            )
            run = await GitRefAuditRunStore(
                session=session, logger=_logger()
            ).get(run_id)
        assert qj is not None
        assert run is not None
        return qj.status, run.status
    msg = "No database session available"
    raise RuntimeError(msg)


@pytest.mark.asyncio
async def test_git_ref_audit_empty_repository_skip_is_not_a_failure(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """A pass whose only unread projects are empty or tokenless ends clean.

    Neither skip is a failed read: the queue job ends ``completed`` and
    the run ``succeeded``, and the summary line counts each kind of skip
    on its own field.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-empty-ok")
        await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="empty-ok",
            owner="acme",
            repo="empty-ok",
            installation_id=mock_github.seed_installation(
                "acme", "empty-ok", installation_id=92, owner_id=555
            ),
        )
        await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="empty-ok-bare",
            owner="acme",
            repo="empty-ok-bare",
        )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )
    _seed_empty_repository(mock_github.router, repo="empty-ok")

    with capture_logs() as captured:
        result = await _run_audit(
            mock_github=mock_github,
            org_id=org_id,
            org_slug=org_slug,
            run_id=run_id,
            queue_job_id=queue_job_id,
        )

    assert result == "completed"
    summary = _audit_summary(captured)
    assert summary["had_failures"] is False
    assert summary["projects_skipped_empty_repository"] == 1
    assert summary["projects_skipped_no_installation"] == 1
    assert await _load_run_statuses(
        queue_job_id=queue_job_id, run_id=run_id
    ) == (JobStatus.completed, GitRefAuditRunStatus.succeeded)


@pytest.mark.asyncio
async def test_git_ref_audit_empty_repository_beside_a_failed_read(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """A genuine fetch failure elsewhere still makes the pass a partial one.

    The empty repository is skipped and counted; its neighbour's 500 is a
    failed read, so the queue job ends ``completed_with_errors`` and the
    run ``partial_failure``, as before.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-empty-500")
        for repo, installation_id in (("empty-500", 93), ("flaky-500", 94)):
            await _seed_github_project(
                db_session,
                org_id=org_id,
                slug=repo,
                owner="acme",
                repo=repo,
                installation_id=mock_github.seed_installation(
                    "acme", repo, installation_id=installation_id, owner_id=555
                ),
            )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )
    _seed_empty_repository(mock_github.router, repo="empty-500")
    _seed_refs_500(mock_github.router, owner="acme", repo="flaky-500")

    with capture_logs() as captured:
        result = await _run_audit(
            mock_github=mock_github,
            org_id=org_id,
            org_slug=org_slug,
            run_id=run_id,
            queue_job_id=queue_job_id,
        )

    assert result == "completed_with_errors"
    summary = _audit_summary(captured)
    assert summary["had_failures"] is True
    assert summary["projects_skipped_empty_repository"] == 1
    assert await _load_run_statuses(
        queue_job_id=queue_job_id, run_id=run_id
    ) == (
        JobStatus.completed_with_errors,
        GitRefAuditRunStatus.partial_failure,
    )


@pytest.mark.asyncio
async def test_git_ref_audit_audits_the_neighbours_of_an_empty_repository(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """An empty repository changes nothing for the rest of its org.

    The neighbouring project's draft on a vanished branch is reaped and
    its ``NULL`` default branch filled, exactly as in a pass without the
    empty repository.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-empty-mixed")
        await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="empty-mixed",
            owner="acme",
            repo="empty-mixed",
            installation_id=mock_github.seed_installation(
                "acme", "empty-mixed", installation_id=95, owner_id=555
            ),
        )
        healthy_id = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="healthy-mixed",
            owner="acme",
            repo="healthy-mixed",
            installation_id=mock_github.seed_installation(
                "acme", "healthy-mixed", installation_id=96, owner_id=555
            ),
        )
        reaped_id = await _seed_draft_edition(
            db_session,
            project_id=healthy_id,
            slug="gone-branch",
            git_ref="tickets/DM-gone",
        )
        run_id, queue_job_id = await _seed_run_and_queue_job(
            db_session, org_id=org_id, org_slug=org_slug
        )
    _seed_empty_repository(mock_github.router, repo="empty-mixed")
    _seed_refs(
        mock_github.router,
        owner="acme",
        repo="healthy-mixed",
        branches=["master"],
        default_branch="master",
    )

    result = await _run_audit(
        mock_github=mock_github,
        org_id=org_id,
        org_slug=org_slug,
        run_id=run_id,
        queue_job_id=queue_job_id,
    )

    assert result == "completed"
    assert await _load_edition(reaped_id) is None
    assert (await _load_project(healthy_id)).github_default_branch == "master"


@pytest.mark.asyncio
async def test_git_ref_audit_reads_an_empty_repository_after_its_first_commit(
    app: None,
    db_session: AsyncSession,
    mock_github: GitHubMock,
) -> None:
    """The pass after a repository's first push audits it as any other.

    The first pass skips the empty repository. Once its ref endpoints
    answer 200, the next pass reads it — reaping its draft on a vanished
    branch and filling its default branch — with nothing else changed.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session, slug="gra-empty-push")
        project_id = await _seed_github_project(
            db_session,
            org_id=org_id,
            slug="empty-push",
            owner="acme",
            repo="empty-push",
            installation_id=mock_github.seed_installation(
                "acme", "empty-push", installation_id=97, owner_id=555
            ),
        )
        draft_id = await _seed_draft_edition(
            db_session,
            project_id=project_id,
            slug="gone-branch",
            git_ref="tickets/DM-gone",
        )
    _seed_empty_repository(mock_github.router, repo="empty-push")

    passes = []
    for tick in range(2):
        if tick == 1:
            _seed_refs(
                mock_github.router,
                owner="acme",
                repo="empty-push",
                branches=["main"],
            )
        async with db_session.begin():
            run_id, queue_job_id = await _seed_run_and_queue_job(
                db_session, org_id=org_id, org_slug=org_slug
            )
        with capture_logs() as captured:
            result = await _run_audit(
                mock_github=mock_github,
                org_id=org_id,
                org_slug=org_slug,
                run_id=run_id,
                queue_job_id=queue_job_id,
            )
        passes.append(
            (
                result,
                _audit_summary(captured)["projects_skipped_empty_repository"],
                await _load_edition(draft_id) is None,
                (await _load_project(project_id)).github_default_branch,
            )
        )

    assert passes == [
        ("completed", 1, False, None),
        ("completed", 0, True, "main"),
    ]
