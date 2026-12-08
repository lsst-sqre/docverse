"""Integration tests for ``KeeperSyncService``.

Wires real ``ProjectService`` / ``BuildStore`` / ``EditionStore`` against
the alembic test DB, stubs LTD HTTP via ``respx``, and uses a real
:class:`BuildContentCopier` with an in-memory LTD source plus
:class:`MockObjectStore` so the destination assertions can verify both
state-store rows and copied object bytes.
"""

from __future__ import annotations

import asyncio
import io
import json
import tarfile
from collections.abc import (
    AsyncGenerator,
    Awaitable,
    Callable,
    MutableMapping,
    Sequence,
)
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import httpx2
import pytest
import pytest_asyncio
import respx
import sentry_sdk
import structlog
from botocore.exceptions import (
    ClientError,
    ConnectionClosedError,
    EndpointConnectionError,
    ReadTimeoutError,
)
from safir.dependencies.db_session import db_session_dependency
from safir.github import GitHubAppClientFactory
from sqlalchemy import func, literal_column, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from docverse.models import (
    BuildCreate,
    BuildStatus,
    EditionCreate,
    EditionKind,
    EditionKindSource,
    EditionUpdate,
    OrganizationCreate,
    ProjectCreate,
    TrackingMode,
)
from docverse_server.dbschema.build import SqlBuild
from docverse_server.dbschema.edition import SqlEdition
from docverse_server.dbschema.keeper_sync_state import SqlKeeperSyncState
from docverse_server.dbschema.organization import SqlOrganization
from docverse_server.dbschema.project import SqlProject
from docverse_server.domain.content_hash import PLACEHOLDER_CONTENT_HASH
from docverse_server.domain.edition import DEFAULT_EDITION_SLUG, Edition
from docverse_server.domain.edition_tracking import RevivedEdition
from docverse_server.domain.lifecycle import (
    BuildHistoryOrphanRule,
    DraftInactivityRule,
    LifecycleRuleSet,
    RefDeletedRule,
)
from docverse_server.domain.project import Project
from docverse_server.exceptions import (
    MAX_REPORTED_EDITION_SLUGS,
    InvalidBuildStateError,
    KeeperSyncSystemicFailureError,
)
from docverse_server.factory import Factory
from docverse_server.services.default_branch import DuplicateDraftRetirer
from docverse_server.services.keeper_sync import SliceBudget, SliceProgress
from docverse_server.services.keeper_sync import service as service_module
from docverse_server.services.keeper_sync.copier import (
    BuildContentCopier,
    CopyResult,
    CopyTally,
)
from docverse_server.services.keeper_sync.mappers import (
    TrackingDerivationSource,
    derive_edition_dates,
    map_edition_tracking,
)
from docverse_server.services.keeper_sync.scheduler import (
    should_refresh_other_edition,
)
from docverse_server.services.keeper_sync.service import (
    _AGGREGATES_BACKFILLED_BUILD_ID_KEY,
    DEFAULT_COPY_RETRY_DELAY_SECONDS,
    MAX_CONSECUTIVE_EDITION_FAILURES,
    BuildCopiedCallback,
    BuildCopyReport,
    BuildSyncOutcome,
    CopyCallable,
    EditionSyncOutcome,
    KeeperSyncContext,
    KeeperSyncService,
    ProjectCreatedCallback,
    ProjectSyncResult,
    TombstoneVerdict,
    _AggregateBackfill,
    _measure_ltd_lag_seconds,
    _now,
    _retryable_transport_error,
)
from docverse_server.services.keeper_sync_tombstone import (
    KeeperSyncTombstoneService,
)
from docverse_server.services.lock_service import LockKey, LockService
from docverse_server.services.project import ProjectService
from docverse_server.services.project_github_binding import (
    ProjectGitHubBindingResolver,
)
from docverse_server.storage.build_store import BuildStore
from docverse_server.storage.edition_store import EditionStore
from docverse_server.storage.github import (
    GITHUB_API_BASE_URL,
    GitHubAppClient,
    GitHubRefSetFetcher,
)
from docverse_server.storage.keeper_sync import (
    KeeperSyncState,
    KeeperSyncStateStore,
    ResourceType,
    TombstoneReason,
)
from docverse_server.storage.ltd import (
    LtdBuild,
    LtdClient,
    LtdEdition,
    LtdSourceAccessDeniedError,
    LtdSourceProtocol,
)
from docverse_server.storage.objectstore import MockObjectStore
from docverse_server.storage.organization_store import OrganizationStore
from docverse_server.storage.project_store import ProjectStore
from docverse_server.worker.functions.build_processing import _process_build
from tests.support.github_mock import DEFAULT_APP_NAME, GitHubMock
from tests.support.lock_service_spy import LockEvent, RecordingLockService
from tests.support.objectstore import ScriptedUploadStore
from tests.support.rowlocks import (
    LOCK_WAIT_TIMEOUT,
    backend_pid,
    wait_until_blocked_or_finished,
)

FIXTURES_DIR = (
    Path(__file__).parent.parent.parent / "storage" / "ltd" / "fixtures"
)
LTD_BASE = "https://keeper.lsst.codes"


def _load(name: str) -> dict[str, object]:
    payload: dict[str, object] = json.loads((FIXTURES_DIR / name).read_text())
    return payload


class _FakeLtdSource(LtdSourceProtocol):
    """In-memory LTD source for service-level integration tests.

    ``denied_prefixes`` reproduces LTD's oldest uploads: the keys are
    listable but every ``GetObject`` under the prefix answers
    ``AccessDenied`` (#516). ``listed_prefixes`` records every prefix the
    service asked about so a test can pin that a readable build prefix
    never causes the edition-prefix fallback to be consulted.
    """

    def __init__(
        self,
        objects: dict[str, bytes],
        *,
        denied_prefixes: frozenset[str] = frozenset(),
    ) -> None:
        self._objects = objects
        self._denied_prefixes = denied_prefixes
        self.listed_prefixes: list[str] = []

    async def list_keys(self, *, prefix: str) -> list[str]:
        self.listed_prefixes.append(prefix)
        return [k for k in self._objects if k.startswith(prefix)]

    async def download_object(self, *, key: str) -> bytes:
        if any(key.startswith(prefix) for prefix in self._denied_prefixes):
            raise LtdSourceAccessDeniedError(
                bucket="lsst-the-docs", key=key, operation="GetObject"
            )
        return self._objects[key]


@pytest_asyncio.fixture
async def http_client() -> AsyncGenerator[httpx2.AsyncClient]:
    async with httpx2.AsyncClient() as client:
        yield client


async def _seed_org(
    session: AsyncSession,
    *,
    slug: str = "ks-svc",
    lifecycle_rules: LifecycleRuleSet | None = None,
    slug_rewrite_rules: list[dict[str, object]] | None = None,
    edition_autocreation: dict[str, object] | None = None,
) -> int:
    logger = structlog.get_logger("test")
    store = OrganizationStore(session=session, logger=logger)
    org = await store.create(
        OrganizationCreate(
            slug=slug,
            title="ks-svc",
            base_domain=f"{slug}.example.com",
            lifecycle_rules=lifecycle_rules,
            slug_rewrite_rules=slug_rewrite_rules,
        )
    )
    # ``edition_autocreation`` is PATCH-only (not on OrganizationCreate),
    # so it goes on with a direct UPDATE — same shape the edition-tracking
    # tests use.
    if edition_autocreation is not None:
        await session.execute(
            update(SqlOrganization)
            .where(SqlOrganization.id == org.id)
            .values(edition_autocreation=edition_autocreation)
        )
    return org.id


def _build_service(
    session: AsyncSession,
    http_client: httpx2.AsyncClient,
    object_store: MockObjectStore,
    source_objects: dict[str, bytes],
    *,
    binding_resolver: ProjectGitHubBindingResolver | None = None,
    ref_set_fetcher: GitHubRefSetFetcher | None = None,
    tombstone_service: KeeperSyncTombstoneService | None = None,
    source: _FakeLtdSource | None = None,
    lock_service: LockService | None = None,
    after_manifest_hash: Callable[[str], None] | None = None,
    wrap_copy: Callable[[CopyCallable], CopyCallable] | None = None,
    copy_retry_delay_seconds: float | None = None,
    on_build_copied: BuildCopiedCallback | None = None,
    draft_retirer: DuplicateDraftRetirer | None = None,
    on_project_created: ProjectCreatedCallback | None = None,
) -> KeeperSyncService:
    """Construct a real ``KeeperSyncService`` against the test DB.

    Optional ``binding_resolver`` / ``ref_set_fetcher`` /
    ``tombstone_service`` wire the proactive-lifecycle path; tests
    that don't care about that path leave them unset and get the
    pre-PRD-#332 behavior (proactive pass is a no-op).

    ``source`` overrides the LTD source built from ``source_objects``,
    for tests that need to configure denied prefixes or inspect which
    prefixes the sync consulted.

    ``after_manifest_hash`` fires with the resolved prefix immediately
    after a successful manifest hash, i.e. inside the exact window
    ``sync_build`` leaves between deciding on a hash and copying the
    bytes. It is the seam the mid-resolution-republish tests use to
    mutate the LTD source at that instant.

    ``wrap_copy`` wraps the real copy callable before the service gets
    it — the seam the build-level copy-retry tests use to fail a copy
    (see :func:`_flaky_copy`). ``copy_retry_delay_seconds`` overrides
    the service's default wait before re-running a failed copy.
    ``on_build_copied`` receives one report per build copy (see
    :func:`_record_copy_reports`). ``draft_retirer`` retires the drafts
    duplicating a ``__main`` keeper-sync moves onto the default branch
    (see :func:`_build_draft_retirer`). ``on_project_created`` receives
    each project the sync creates, once its row has committed.
    """
    logger = structlog.get_logger("test")
    org_store = OrganizationStore(session=session, logger=logger)
    project_store = ProjectStore(session=session, logger=logger)
    edition_store = EditionStore(session=session, logger=logger)
    build_store = BuildStore(session=session, logger=logger)
    state_store = KeeperSyncStateStore(session=session, logger=logger)
    project_service = ProjectService(
        store=project_store,
        org_store=org_store,
        edition_store=edition_store,
        logger=logger,
    )
    ltd_client = LtdClient(
        http_client=http_client,
        base_url=LTD_BASE,
        logger=logger,
        base_backoff_seconds=0.0,
    )
    if source is None:
        source = _FakeLtdSource(source_objects)
    copier = BuildContentCopier(
        source=source, destination=object_store, logger=logger
    )

    async def copy_callable(
        source_prefix: str, dest_prefix: str, tally: CopyTally
    ) -> CopyResult:
        return await copier.copy_build(
            source_prefix=source_prefix, dest_prefix=dest_prefix, tally=tally
        )

    copy: CopyCallable = copy_callable
    if wrap_copy is not None:
        copy = wrap_copy(copy)

    async def manifest_callable(source_prefix: str) -> str:
        manifest_hash = await copier.compute_manifest_hash(
            source_prefix=source_prefix
        )
        if after_manifest_hash is not None:
            after_manifest_hash(source_prefix)
        return manifest_hash

    context = KeeperSyncContext(
        org_store=org_store,
        project_store=project_store,
        project_service=project_service,
        edition_store=edition_store,
        build_store=build_store,
        state_store=state_store,
    )
    return KeeperSyncService(
        session=session,
        context=context,
        ltd_client=ltd_client,
        copy_callable=copy,
        manifest_callable=manifest_callable,
        logger=logger,
        tombstone_service=tombstone_service,
        binding_resolver=binding_resolver,
        ref_set_fetcher=ref_set_fetcher,
        lock_service=lock_service,
        copy_retry_delay_seconds=(
            copy_retry_delay_seconds
            if copy_retry_delay_seconds is not None
            else DEFAULT_COPY_RETRY_DELAY_SECONDS
        ),
        on_build_copied=on_build_copied,
        draft_retirer=draft_retirer,
        on_project_created=on_project_created,
    )


@dataclass
class _RecordingUnpublisher:
    """Records ``unpublish`` calls in place of the CDN publisher."""

    calls: list[tuple[int, str, str]] = field(default_factory=list)

    async def unpublish(
        self, *, org_id: int, project_slug: str, edition_slug: str
    ) -> None:
        self.calls.append((org_id, project_slug, edition_slug))


def _build_draft_retirer(
    session: AsyncSession, unpublisher: _RecordingUnpublisher
) -> DuplicateDraftRetirer:
    """Build the production draft retirer around a recording unpublisher."""
    factory = Factory(
        session=session,
        logger=structlog.get_logger("test"),
        default_queue_name="docverse:queue",
    )
    return DuplicateDraftRetirer(
        edition_store=factory.create_edition_store(),
        edition_service=factory.create_edition_service(),
        publishing_service=unpublisher,  # type: ignore[arg-type]
    )


def _make_proactive_deps(
    *,
    session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_github: GitHubMock,
) -> tuple[
    ProjectGitHubBindingResolver,
    GitHubRefSetFetcher,
    KeeperSyncTombstoneService,
]:
    """Build the three proactive-lifecycle deps for a sync_project test.

    Mirrors the production factory wiring at the unit-test layer: the
    resolver, ref fetcher, and tombstone service are the same concrete
    classes the production ``Factory.create_keeper_sync_service`` would
    construct. Tests pass these straight into ``_build_service`` to
    exercise the proactive path.
    """
    logger = structlog.get_logger("test")
    project_store = ProjectStore(session=session, logger=logger)
    state_store = KeeperSyncStateStore(session=session, logger=logger)
    safir_factory = GitHubAppClientFactory(
        id=mock_github.app_id,
        key=mock_github.private_key_pem,
        name=DEFAULT_APP_NAME,
        http_client=http_client,
    )
    app_client = GitHubAppClient(
        factory=safir_factory,
        http_client=http_client,
        logger=logger,
    )
    resolver = ProjectGitHubBindingResolver(
        session=session,
        project_store=project_store,
        app_client=app_client,
        logger=logger,
    )
    fetcher = GitHubRefSetFetcher(http_client=http_client)
    tombstone_service = KeeperSyncTombstoneService(
        session=session, state_store=state_store, logger=logger
    )
    return resolver, fetcher, tombstone_service


def _ref_entry(ref: str) -> dict[str, object]:
    return {
        "ref": ref,
        "node_id": f"node-{ref}",
        "url": f"https://api.github.com/{ref}",
        "object": {"sha": "deadbeef", "type": "commit"},
    }


def _seed_github_refs(
    router: respx.Router,
    *,
    owner: str,
    repo: str,
    branches: list[str] | None = None,
    tags: list[str] | None = None,
) -> tuple[respx.Route, respx.Route]:
    """Seed the matching-refs endpoints for one repo; return the routes.

    Returning the routes lets the caller pin call counts on the
    heads/tags endpoints (the "fetched once per sync_project" assertion).
    """
    branches = branches if branches is not None else []
    tags = tags if tags is not None else []
    heads_route = router.get(
        f"{GITHUB_API_BASE_URL}/repos/{owner}/{repo}/git/matching-refs/heads"
    ).mock(
        return_value=httpx.Response(
            200, json=[_ref_entry(f"refs/heads/{n}") for n in branches]
        )
    )
    tags_route = router.get(
        f"{GITHUB_API_BASE_URL}/repos/{owner}/{repo}/git/matching-refs/tags"
    ).mock(
        return_value=httpx.Response(
            200, json=[_ref_entry(f"refs/tags/{n}") for n in tags]
        )
    )
    return heads_route, tags_route


def _seed_ltd(
    mock_discovery: respx.Router,
    *,
    editions_payload: list[dict] | None = None,  # type: ignore[type-arg]
    edition_main: dict | None = None,  # type: ignore[type-arg]
    build_payload: dict | None = None,  # type: ignore[type-arg]
) -> None:
    """Stub the canonical LTD endpoints for the pipelines product."""
    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200,
            json={
                "editions": [
                    f"{LTD_BASE}/editions/1",
                ]
            }
            if editions_payload is None
            else {"editions": [e["self_url"] for e in editions_payload]},
        )
    )
    edition_main_payload = (
        edition_main
        if edition_main is not None
        else _load("edition_main_git_refs.json")
    )
    mock_discovery.get(f"{LTD_BASE}/editions/1").mock(
        return_value=httpx.Response(200, json=edition_main_payload)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/42").mock(
        return_value=httpx.Response(
            200,
            json=build_payload
            if build_payload is not None
            else _load("build.json"),
        )
    )


def _make_client_tarball(files: dict[str, bytes]) -> bytes:
    """Build the gzipped tarball a client upload would stage.

    Members carry the ``./`` prefix that ``tar.add(source, arcname=".")``
    produces in the client's ``docverse._tar.create_tarball``, so the
    worker's key normalization is exercised rather than bypassed.
    """
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for name, data in files.items():
            info = tarfile.TarInfo(name=f"./{name}")
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


@pytest.mark.asyncio
async def test_sync_project_creates_project_edition_and_build(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """Brand-new project: project + ``__main`` edition + build all created."""
    async with db_session.begin():
        org_id = await _seed_org(db_session)

    _seed_ltd(mock_discovery)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>v1</html>",
        "pipelines/builds/42/assets/app.js": b"console.log(1)",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    build_store = BuildStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    state_store = KeeperSyncStateStore(
        session=db_session, logger=structlog.get_logger("test")
    )

    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        assert result.docverse_project_id == project.id

        # ``main`` LTD edition must update Docverse's auto-created
        # ``__main`` edition rather than create a duplicate.
        main_edition = await edition_store.get_by_slug(
            project_id=project.id, slug="__main"
        )
        assert main_edition is not None
        assert main_edition.kind == EditionKind.main
        assert main_edition.tracking_mode == TrackingMode.git_ref
        assert main_edition.tracking_params == {"git_ref": "main"}
        assert main_edition.current_build_id is not None

        build = await build_store.get_by_id(main_edition.current_build_id)
        assert build is not None
        assert build.status == BuildStatus.completed
        assert build.content_hash.startswith("sha256:")
        assert build.content_hash != "sha256:" + "0" * 64
        assert build.object_count == 2
        assert build.git_ref == "main"
        assert build.uploader == "keeper-sync"

        state = await state_store.get(
            org_id=org_id,
            resource_type=ResourceType.build,
            ltd_id=42,
        )
        assert state is not None
        assert state.docverse_id == build.id
        assert state.content_hash == build.content_hash

    # Build content landed in the destination object store.
    assert any(k.endswith("/index.html") for k in object_store.objects)
    assert any(k.endswith("/app.js") for k in object_store.objects)


@pytest.mark.asyncio
async def test_sync_project_reports_a_created_project_after_commit(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A project the sync creates reaches ``on_project_created`` committed.

    The factory wires the hook to enqueue ``project_github_resolve``
    (PRD #803), and that job reads the project from a session of its
    own. So the hook may only run once the creating transaction has
    committed: no transaction is open on the sync's session, and a
    second session already sees the row. The project it receives
    carries the GitHub binding parsed from LTD's ``doc_repo``.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)
    _seed_ltd(mock_discovery)

    created: list[Project] = []

    async def on_project_created(project: Project) -> None:
        assert not db_session.in_transaction()
        async with db_session_factory() as other, other.begin():
            row = await other.get(SqlProject, project.id)
        assert row is not None
        created.append(project)

    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {"pipelines/builds/42/index.html": b"<html>v1</html>"},
        on_project_created=on_project_created,
    )
    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert [project.id for project in created] == [result.docverse_project_id]
    assert (created[0].github_owner, created[0].github_repo) == (
        "lsst",
        "pipelines_lsst_io",
    )


@pytest.mark.asyncio
async def test_sync_project_does_not_report_an_existing_project(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A re-sync of a project the sync already created reports nothing.

    Only the creating visit hands the project to ``on_project_created``,
    so a project's ``project_github_resolve`` is enqueued once rather
    than on every tier-cron visit.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)
    _seed_ltd(mock_discovery)
    source_objects = {"pipelines/builds/42/index.html": b"<html>v1</html>"}
    object_store = MockObjectStore()
    await _build_service(
        db_session, http_client, object_store, source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")

    created: list[Project] = []

    async def on_project_created(project: Project) -> None:
        created.append(project)

    service = _build_service(
        db_session,
        http_client,
        object_store,
        source_objects,
        on_project_created=on_project_created,
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert created == []


@pytest.mark.asyncio
async def test_sync_project_continues_when_on_project_created_raises(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A raising ``on_project_created`` is reported, never fatal.

    The hook is a best-effort side channel — enqueueing the new
    project's GitHub resolve — so a failure in it is sent to Sentry and
    logged, and the sync goes on to import the project's editions.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)
    _seed_ltd(mock_discovery)

    async def on_project_created(project: Project) -> None:
        msg = "enqueue boom"
        raise RuntimeError(msg)

    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {"pipelines/builds/42/index.html": b"<html>v1</html>"},
        on_project_created=on_project_created,
    )
    with structlog.testing.capture_logs() as logs:
        result = await service.sync_project(
            org_id=org_id, ltd_slug="pipelines"
        )

    assert [o.docverse_slug for o in result.edition_outcomes] == ["__main"]
    assert result.edition_failures == ()
    assert [str(exc) for exc in captured] == ["enqueue boom"]
    failures = [
        entry
        for entry in logs
        if entry["event"] == "on_project_created callback raised; continuing"
    ]
    assert len(failures) == 1
    assert failures[0]["log_level"] == "error"
    assert failures[0]["project_id"] == result.docverse_project_id


@pytest.mark.asyncio
async def test_sync_short_circuits_when_state_matches_ltd(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A second sync run with unchanged LTD state must not copy content."""
    async with db_session.begin():
        org_id = await _seed_org(db_session)

    _seed_ltd(mock_discovery)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>v1</html>",
    }

    service = _build_service(
        db_session, http_client, object_store, source_objects
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    keys_after_first = set(object_store.objects.keys())
    assert keys_after_first

    # Second run with identical LTD state.
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )
    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    edition_outcomes = result.edition_outcomes
    assert any(
        o.build_outcome and o.build_outcome.short_circuited
        for o in edition_outcomes
    )

    # Object store unchanged: no re-copy.
    assert set(object_store.objects.keys()) == keys_after_first


@pytest.mark.asyncio
async def test_sync_does_not_short_circuit_when_state_missing_docverse_id(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """State with matching date but null docverse_id must not short-circuit.

    Guards the case where a placeholder state upsert succeeded but build
    creation crashed before the docverse build id was recorded.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)

    _seed_ltd(mock_discovery)

    edition_payload = _load("edition_main_git_refs.json")
    ltd_date_rebuilt = datetime.fromisoformat(
        str(edition_payload["date_rebuilt"])
    )

    state_store = KeeperSyncStateStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        await state_store.upsert(
            org_id=org_id,
            resource_type=ResourceType.build,
            ltd_id=42,
            ltd_slug="42",
            date_last_synced=_now(),
            date_rebuilt_seen=ltd_date_rebuilt,
        )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>v1</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )
    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    main_outcome = result.edition_outcomes[0]
    assert main_outcome.build_outcome is not None
    assert main_outcome.build_outcome.short_circuited is False
    assert main_outcome.build_outcome.docverse_build_id is not None

    async with db_session.begin():
        state = await state_store.get(
            org_id=org_id,
            resource_type=ResourceType.build,
            ltd_id=42,
        )
        assert state is not None
        assert (
            state.docverse_id == main_outcome.build_outcome.docverse_build_id
        )

    assert any(k.endswith("/index.html") for k in object_store.objects)


@pytest.mark.asyncio
async def test_resync_detects_new_build_via_date_rebuilt(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """Newer LTD ``date_rebuilt`` triggers a fresh build sync."""
    async with db_session.begin():
        org_id = await _seed_org(db_session)

    _seed_ltd(mock_discovery)
    object_store = MockObjectStore()
    source_objects_v1 = {
        "pipelines/builds/42/index.html": b"<html>v1</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects_v1
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    # LTD now reports a newer date_rebuilt and a different build URL.
    edition_v2 = _load("edition_main_git_refs.json")
    edition_v2["date_rebuilt"] = "2026-05-04T12:00:00.000000+00:00"
    edition_v2["build_url"] = f"{LTD_BASE}/builds/43"
    build_v2 = _load("build.json")
    build_v2["self_url"] = f"{LTD_BASE}/builds/43"
    build_v2["bucket_root_dir"] = "pipelines/builds/43"

    mock_discovery.reset()
    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200, json={"editions": [f"{LTD_BASE}/editions/1"]}
        )
    )
    mock_discovery.get(f"{LTD_BASE}/editions/1").mock(
        return_value=httpx.Response(200, json=edition_v2)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=build_v2)
    )

    source_objects_v2 = {
        "pipelines/builds/43/index.html": b"<html>v2</html>",
        "pipelines/builds/43/new.txt": b"new",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects_v2
    )
    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    main_outcome = result.edition_outcomes[0]
    assert main_outcome.build_outcome is not None
    assert main_outcome.build_outcome.short_circuited is False
    assert main_outcome.build_outcome.object_count == 2

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    build_store = BuildStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        edition = await edition_store.get_by_slug(
            project_id=project.id, slug="__main"
        )
        assert edition is not None
        assert edition.current_build_id is not None
        assert (
            edition.current_build_id
            == main_outcome.build_outcome.docverse_build_id
        )
        build = await build_store.get_by_id(edition.current_build_id)
        assert build is not None
        assert build.object_count == 2


@pytest.mark.asyncio
async def test_branch_edition_creates_new_draft_edition(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A non-main LTD edition becomes a Docverse ``draft`` edition."""
    async with db_session.begin():
        org_id = await _seed_org(db_session)

    branch_edition = _load("edition_branch_git_refs.json")
    branch_build = _load("build.json")
    branch_build["self_url"] = f"{LTD_BASE}/builds/43"
    branch_build["bucket_root_dir"] = "pipelines/builds/43"
    branch_edition["build_url"] = f"{LTD_BASE}/builds/43"

    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200, json={"editions": [f"{LTD_BASE}/editions/2"]}
        )
    )
    mock_discovery.get(f"{LTD_BASE}/editions/2").mock(
        return_value=httpx.Response(200, json=branch_edition)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=branch_build)
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>branch</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    assert len(result.edition_outcomes) == 1
    outcome = result.edition_outcomes[0]
    assert outcome.docverse_slug == "u-jsick-feature"

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        # New draft edition exists.
        draft = await edition_store.get_by_slug(
            project_id=project.id, slug="u-jsick-feature"
        )
        assert draft is not None
        assert draft.kind == EditionKind.draft
        assert draft.tracking_mode == TrackingMode.git_ref
        assert draft.tracking_params == {"git_ref": "u/jsick/feature"}
        # The auto-created __main edition is unchanged (still has no build).
        main = await edition_store.get_by_slug(
            project_id=project.id, slug="__main"
        )
        assert main is not None
        assert main.current_build_id is None


async def _read_edition_clock(
    session: AsyncSession, *, project_id: int, slug: str
) -> tuple[datetime, datetime]:
    """Read an edition's ``(date_created, date_updated)`` from the database.

    Column-level, so the identity map cannot answer with an entity
    loaded before the clock stamp's Core ``UPDATE``.
    """
    row = (
        await session.execute(
            select(SqlEdition.date_created, SqlEdition.date_updated).where(
                SqlEdition.project_id == project_id,
                SqlEdition.slug == slug,
            )
        )
    ).one()
    return row.date_created, row.date_updated


@pytest.mark.asyncio
async def test_fresh_import_stamps_the_edition_with_ltd_dates(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """An imported edition carries LTD's history, not the import moment.

    PRD #706: the version dashboard renders ``editions.date_updated``,
    and every migrated edition read "updated just now". The repoint
    onto the synced build bumps ``date_updated`` through the ORM
    ``onupdate`` in the same visit, so the stamp has to come after it
    to survive.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)

    _seed_ltd(mock_discovery)
    ltd_edition = LtdEdition.model_validate(
        _load("edition_main_git_refs.json")
    )
    assert ltd_edition.date_rebuilt is not None

    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {"pipelines/builds/42/index.html": b"<html>v1</html>"},
    )
    with structlog.testing.capture_logs() as logs:
        result = await service.sync_project(
            org_id=org_id, ltd_slug="pipelines"
        )

    assert len(result.edition_outcomes) == 1
    outcome = result.edition_outcomes[0]
    assert outcome.build_outcome is not None
    assert outcome.build_outcome.short_circuited is False
    assert outcome.dates_restamped is True
    assert result.docverse_project_id is not None
    async with db_session.begin():
        assert await _read_edition_clock(
            db_session,
            project_id=result.docverse_project_id,
            slug=DEFAULT_EDITION_SLUG,
        ) == (ltd_edition.date_created, ltd_edition.date_rebuilt)

    # One ``info`` line per restamped row, naming the edition and the
    # clock it replaced — the repoint's "now", not LTD's value.
    restamps = [
        log
        for log in logs
        if log["event"] == "Restamped edition dates from LTD"
    ]
    assert len(restamps) == 1
    assert restamps[0]["log_level"] == "info"
    assert restamps[0]["edition_id"] == outcome.docverse_edition_id
    assert restamps[0]["date_updated"] == ltd_edition.date_rebuilt.isoformat()
    assert datetime.fromisoformat(
        restamps[0]["previous_date_updated"]
    ) > datetime.fromisoformat(restamps[0]["date_updated"])


def _rebuild_ltd_main(
    mock_discovery: respx.Router,
    source_objects: dict[str, bytes],
    *,
    date_rebuilt: datetime | None,
) -> None:
    """Rebuild LTD's ``main`` edition onto a newly uploaded build, ``43``.

    LTD rebuilds an edition by pointing it at a new build, so the next
    sync sees a different LTD build, new content, and the edition's new
    ``date_rebuilt``. ``respx`` replaces a route with an identical
    pattern, so these win over :func:`_seed_ltd`'s. The content lands in
    ``source_objects``, the dict the service's LTD source reads from.
    """
    edition = _load("edition_main_git_refs.json")
    edition["build_url"] = f"{LTD_BASE}/builds/43"
    edition["date_rebuilt"] = (
        None if date_rebuilt is None else date_rebuilt.isoformat()
    )
    build = _load("build.json")
    build["self_url"] = f"{LTD_BASE}/builds/43"
    build["slug"] = "43"
    build["bucket_root_dir"] = "pipelines/builds/43"
    mock_discovery.get(f"{LTD_BASE}/editions/1").mock(
        return_value=httpx.Response(200, json=edition)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=build)
    )
    source_objects["pipelines/builds/43/index.html"] = b"<html>v2</html>"


@pytest.mark.asyncio
async def test_backfill_first_import_measures_no_ltd_lag(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A project's backfill imports its editions without a sync lag.

    The sync that creates the Docverse project imports every edition LTD
    already had, each created before the project was. LTD's
    ``date_rebuilt`` for such an edition is whenever LTD last rebuilt it
    — years ago, perhaps — so the time since it says how old the
    rebuild is, not how long Docverse took to follow it. Neither the
    outcome, which the worker forwards into the publish payload, nor
    the copy report carries it.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)
    _seed_ltd(mock_discovery)
    reports, on_build_copied = _record_copy_reports()
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {"pipelines/builds/42/index.html": b"<html>v1</html>"},
        on_build_copied=on_build_copied,
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    [outcome] = result.edition_outcomes
    assert outcome.build_outcome is not None
    assert outcome.build_outcome.short_circuited is False
    assert outcome.ltd_date_rebuilt is None
    assert [report.ltd_lag_seconds for report in reports] == [None]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rebuilt_ago",
    [timedelta(minutes=1), None],
    ids=["rebuilt", "never-rebuilt"],
)
async def test_rebuild_of_a_mirrored_edition_measures_ltd_lag(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    rebuilt_ago: timedelta | None,
) -> None:
    """A rebuild of an edition Docverse already mirrors reports its lag.

    LTD rebuilt ``main`` onto a new build after an earlier visit had
    imported it, so the time since LTD's ``date_rebuilt`` is how long
    Docverse took to follow. The outcome carries that ``date_rebuilt``
    for the worker to forward into the publish payload, and the copy
    report measures from it: at least ``duration_seconds``, and no more
    than the time since the rebuild once the sync has returned. An LTD
    edition that reports no ``date_rebuilt`` has nothing to measure
    from.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)
    _seed_ltd(mock_discovery)
    source_objects = {"pipelines/builds/42/index.html": b"<html>v1</html>"}
    reports, on_build_copied = _record_copy_reports()
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        source_objects,
        on_build_copied=on_build_copied,
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    date_rebuilt = (
        None if rebuilt_ago is None else datetime.now(tz=UTC) - rebuilt_ago
    )
    _rebuild_ltd_main(
        mock_discovery, source_objects, date_rebuilt=date_rebuilt
    )
    reports.clear()

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    finished = datetime.now(tz=UTC)

    [outcome] = result.edition_outcomes
    assert outcome.build_outcome is not None
    assert outcome.build_outcome.short_circuited is False
    assert outcome.ltd_date_rebuilt == date_rebuilt
    [report] = reports
    if date_rebuilt is None:
        assert report.ltd_lag_seconds is None
    else:
        assert report.ltd_lag_seconds is not None
        assert report.duration_seconds <= report.ltd_lag_seconds
        assert (
            report.ltd_lag_seconds <= (finished - date_rebuilt).total_seconds()
        )


@pytest.mark.asyncio
async def test_short_circuited_visit_measures_no_ltd_lag(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A visit whose build short-circuited reports no sync lag.

    LTD's ``date_rebuilt`` is unchanged, so the rebuild is one an earlier
    visit imported; the time since it keeps growing on every poll and
    measures nothing Docverse did.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)
    _seed_ltd(mock_discovery)
    reports, on_build_copied = _record_copy_reports()
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {"pipelines/builds/42/index.html": b"<html>v1</html>"},
        on_build_copied=on_build_copied,
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    reports.clear()

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    [outcome] = result.edition_outcomes
    assert outcome.build_outcome is not None
    assert outcome.build_outcome.short_circuited is True
    assert outcome.ltd_date_rebuilt is None
    assert reports == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "created_after_project",
    [timedelta(hours=1), -timedelta(days=1)],
    ids=["new-edition", "backfill"],
)
async def test_retried_first_import_measures_ltd_lag_as_a_first_import(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
    created_after_project: timedelta,
) -> None:
    """A first import that failed and is retried is still a first import.

    The failed visit recorded the edition's state row before its copy
    failed, so the row alone would pass the retry off as a rebuild of a
    mirrored edition. The edition never received a build, so the retry
    follows the first-import rule instead, on the outcome and on the
    copy report alike: it measures a lag for an edition LTD created
    after the project, and none for a backfill, however recent its
    ``date_rebuilt``.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-lag-retried-import")
    project_created = await _seed_mirrored_project(db_session, org_id=org_id)
    date_rebuilt = datetime.now(tz=UTC) - timedelta(minutes=1)
    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_branch_edition_payload(
            date_created=project_created + created_after_project,
            date_rebuilt=date_rebuilt,
        ),
    )
    reports, on_build_copied = _record_copy_reports()
    service = _build_service(
        db_session,
        http_client,
        ScriptedUploadStore(
            {
                "index.html": [
                    httpx2.ConnectTimeout("first"),
                    httpx2.ConnectTimeout("second"),
                ]
            }
        ),
        {"pipelines/builds/43/index.html": b"<html>branch</html>"},
        on_build_copied=on_build_copied,
    )
    _record_copy_retry_sleeps(monkeypatch, db_session)
    monkeypatch.setattr(sentry_sdk, "capture_exception", lambda _exc: None)
    with pytest.raises(KeeperSyncSystemicFailureError):
        await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    reports.clear()

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    [outcome] = result.edition_outcomes
    assert outcome.build_outcome is not None
    assert outcome.build_outcome.short_circuited is False
    [report] = reports
    if created_after_project < timedelta(0):
        assert outcome.ltd_date_rebuilt is None
        assert report.ltd_lag_seconds is None
    else:
        assert outcome.ltd_date_rebuilt == date_rebuilt
        assert report.ltd_lag_seconds is not None
        assert report.duration_seconds <= report.ltd_lag_seconds


#: How long :func:`_seed_mirrored_project` says Docverse has mirrored
#: ``pipelines``: wide enough that an LTD edition dated either side of
#: the project never lands on the wrong side through a skew between the
#: test's clock and the database's.
_MIRRORED_FOR = timedelta(days=1)


async def _seed_mirrored_project(
    session: AsyncSession, *, org_id: int
) -> datetime:
    """Create ``pipelines`` as a project Docverse has mirrored for a day.

    The project is created through :func:`_seed_project` (no ``__main``,
    so it pairs with :func:`_seed_ltd_one_edition`) and its
    ``date_created`` moved back by :data:`_MIRRORED_FOR`, so an LTD
    edition can be dated before the mirror began (a backfill) or after
    it (an edition LTD created while Docverse was mirroring the
    project). Returns that ``date_created``.
    """
    project_id = await _seed_project(session, org_id=org_id)
    date_created = datetime.now(tz=UTC) - _MIRRORED_FOR
    async with session.begin():
        await session.execute(
            update(SqlProject)
            .where(SqlProject.id == project_id)
            .values(date_created=date_created)
        )
    return date_created


def _branch_edition_payload(
    *,
    date_created: datetime,
    date_rebuilt: datetime | None,
    built: bool = True,
) -> dict[str, object]:
    """LTD's ``u/jsick/feature`` branch edition, dated by the caller.

    The edition is ``/editions/2`` on build ``43``, as
    :func:`_seed_ltd_one_edition` serves it. ``built=False`` gives the
    edition LTD registers before its first upload lands: no
    ``build_url`` yet.
    """
    edition = _load("edition_branch_git_refs.json")
    edition["date_created"] = date_created.isoformat()
    edition["date_rebuilt"] = (
        None if date_rebuilt is None else date_rebuilt.isoformat()
    )
    if not built:
        edition["build_url"] = None
    return edition


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("created_after_project", "rebuilt_ago"),
    [
        (timedelta(hours=1), timedelta(minutes=1)),
        (timedelta(hours=1), None),
        (-timedelta(days=1), timedelta(minutes=1)),
    ],
    ids=["new-edition", "new-edition-never-rebuilt", "backfill"],
)
async def test_first_import_measures_ltd_lag_for_editions_newer_than_project(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    created_after_project: timedelta,
    rebuilt_ago: timedelta | None,
) -> None:
    """A first import measures lag when LTD created the edition mid-mirror.

    An LTD edition created after the Docverse project was, and so while
    Docverse was already mirroring the project, is a new branch whose
    every rebuild Docverse could have followed: the time since its
    ``date_rebuilt`` is how long its first import took to arrive. One
    created before the project is a backfill, whose ``date_rebuilt``
    dates a rebuild from before the mirror began — however recent it is,
    it measures nothing Docverse did. An edition that reports no
    ``date_rebuilt`` has nothing to measure from.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)
    project_created = await _seed_mirrored_project(db_session, org_id=org_id)
    date_rebuilt = (
        None if rebuilt_ago is None else datetime.now(tz=UTC) - rebuilt_ago
    )
    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_branch_edition_payload(
            date_created=project_created + created_after_project,
            date_rebuilt=date_rebuilt,
        ),
    )
    reports, on_build_copied = _record_copy_reports()
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {"pipelines/builds/43/index.html": b"<html>branch</html>"},
        on_build_copied=on_build_copied,
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    finished = datetime.now(tz=UTC)

    [outcome] = result.edition_outcomes
    assert outcome.build_outcome is not None
    assert outcome.build_outcome.short_circuited is False
    [report] = reports
    if created_after_project < timedelta(0) or date_rebuilt is None:
        assert outcome.ltd_date_rebuilt is None
        assert report.ltd_lag_seconds is None
    else:
        assert outcome.ltd_date_rebuilt == date_rebuilt
        assert report.ltd_lag_seconds is not None
        assert report.duration_seconds <= report.ltd_lag_seconds
        assert (
            report.ltd_lag_seconds <= (finished - date_rebuilt).total_seconds()
        )


@pytest.mark.asyncio
async def test_first_build_of_edition_first_seen_build_less_measures_ltd_lag(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A new branch first seen before its upload landed measures its lag.

    LTD registers a branch's edition before the build upload finishes,
    so a visit can find it with no ``build_url`` (PRD #888, root cause
    1): that visit writes the edition and its state row and imports
    nothing. The next visit, once LTD has rebuilt the edition onto its
    first build, finds the state row but an edition with no build, so
    it is still the edition's first import — of an edition LTD created
    after the project, whose wait for that build is the lag to report.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)
    project_created = await _seed_mirrored_project(db_session, org_id=org_id)
    edition_created = project_created + timedelta(hours=1)
    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_branch_edition_payload(
            date_created=edition_created, date_rebuilt=None, built=False
        ),
    )
    reports, on_build_copied = _record_copy_reports()
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {"pipelines/builds/43/index.html": b"<html>branch</html>"},
        on_build_copied=on_build_copied,
    )
    first = await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    [build_less] = first.edition_outcomes
    assert build_less.build_outcome is None
    assert build_less.ltd_date_rebuilt is None
    assert reports == []

    date_rebuilt = datetime.now(tz=UTC) - timedelta(minutes=1)
    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_branch_edition_payload(
            date_created=edition_created, date_rebuilt=date_rebuilt
        ),
    )
    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    [outcome] = result.edition_outcomes
    assert outcome.build_outcome is not None
    assert outcome.build_outcome.short_circuited is False
    assert outcome.ltd_date_rebuilt == date_rebuilt
    [report] = reports
    assert report.ltd_lag_seconds is not None
    assert report.duration_seconds <= report.ltd_lag_seconds


@pytest.mark.asyncio
async def test_failed_clock_stamp_still_reports_the_edition(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stamp that raises costs the dates, not the edition's outcome.

    By the clock transaction the edition is imported and repointed, and
    its outcome is what the worker's ``on_edition_synced`` callback
    enqueues the publish from. Letting the stamp's error escape would
    report a live edition as failed and leave its CDN pointer
    unpublished; the next visit re-asserts the dates instead.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)
    _seed_ltd(mock_discovery)

    async def failing_stamp(*args: object, **kwargs: object) -> bool:
        raise RuntimeError("stamp exploded")

    monkeypatch.setattr(EditionStore, "set_sync_dates", failing_stamp)
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {"pipelines/builds/42/index.html": b"<html>v1</html>"},
    )
    with structlog.testing.capture_logs() as logs:
        result = await service.sync_project(
            org_id=org_id, ltd_slug="pipelines"
        )

    assert result.edition_failures == ()
    assert [o.dates_restamped for o in result.edition_outcomes] == [False]
    assert result.edition_outcomes[0].build_outcome is not None
    failures = [
        log
        for log in logs
        if log["event"]
        == "Edition clock stamp failed; edition sync still succeeded"
    ]
    assert len(failures) == 1
    assert failures[0]["log_level"] == "error"


@pytest.mark.asyncio
async def test_fresh_import_stamp_leaves_the_project_clock(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """The edition stamp never writes ``projects.date_updated``.

    Imports a branch edition into an existing project: its repoint is
    not ``__main``'s, so nothing in the visit is entitled to move the
    project clock that Ook's ``updated_since`` poll reads (PRD #634),
    and the pinned value must come through untouched.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)
        project = await ProjectStore(
            session=db_session, logger=structlog.get_logger("test")
        ).create(
            org_id=org_id,
            data=ProjectCreate(
                slug="pipelines",
                title="LSST Science Pipelines",
                source_url="https://example.com/lsst/pipelines",
            ),
        )
        pinned = datetime(2020, 1, 2, 3, 4, 5, tzinfo=UTC)
        await db_session.execute(
            update(SqlProject)
            .where(SqlProject.id == project.id)
            .values(date_updated=pinned)
        )

    branch_edition = _load("edition_branch_git_refs.json")
    branch_build = _load("build.json")
    branch_build["self_url"] = f"{LTD_BASE}/builds/43"
    branch_build["bucket_root_dir"] = "pipelines/builds/43"
    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200, json={"editions": [f"{LTD_BASE}/editions/2"]}
        )
    )
    mock_discovery.get(f"{LTD_BASE}/editions/2").mock(
        return_value=httpx.Response(200, json=branch_edition)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=branch_build)
    )
    ltd_edition = LtdEdition.model_validate(branch_edition)

    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {"pipelines/builds/43/index.html": b"<html>branch</html>"},
    )
    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert [o.dates_restamped for o in result.edition_outcomes] == [True]
    async with db_session.begin():
        assert await _read_edition_clock(
            db_session, project_id=project.id, slug="u-jsick-feature"
        ) == (ltd_edition.date_created, ltd_edition.date_rebuilt)
        project_clock = (
            await db_session.execute(
                select(SqlProject.date_updated).where(
                    SqlProject.id == project.id
                )
            )
        ).scalar_one()
    assert project_clock == pinned


async def _read_build_clock(
    session: AsyncSession, build_id: int
) -> tuple[datetime, datetime | None]:
    """Read a build's ``(date_created, date_completed)`` from the database.

    Column-level for the same reason as :func:`_read_edition_clock`.
    """
    row = (
        await session.execute(
            select(SqlBuild.date_created, SqlBuild.date_completed).where(
                SqlBuild.id == build_id
            )
        )
    ).one()
    return row.date_created, row.date_completed


@pytest.mark.asyncio
async def test_fresh_import_stamps_the_build_with_ltd_dates(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A synced build carries LTD's build date, not the import moment.

    PRD #706: both the ``date_created`` server default and the
    completion stamp ``_finalize_synced_build`` writes record the copy,
    so a migrated project's builds all read as built during the sync.
    LTD built the content once, at its build's ``date_created``, so
    that is the value of both columns.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)
    _seed_ltd(mock_discovery)
    ltd_build = LtdBuild.model_validate(_load("build.json"))

    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {"pipelines/builds/42/index.html": b"<html>v1</html>"},
    )
    with structlog.testing.capture_logs() as logs:
        result = await service.sync_project(
            org_id=org_id, ltd_slug="pipelines"
        )

    outcome = result.edition_outcomes[0]
    assert outcome.build_outcome is not None
    assert outcome.build_outcome.short_circuited is False
    build_id = outcome.build_outcome.docverse_build_id
    assert build_id is not None
    assert outcome.dates_restamped is True
    async with db_session.begin():
        assert await _read_build_clock(db_session, build_id) == (
            ltd_build.date_created,
            ltd_build.date_created,
        )

    # One ``info`` line for the build row, beside the edition's.
    restamps = [
        log for log in logs if log["event"] == "Restamped build dates from LTD"
    ]
    assert len(restamps) == 1
    assert restamps[0]["log_level"] == "info"
    assert restamps[0]["build_id"] == build_id
    assert restamps[0]["edition_id"] == outcome.docverse_edition_id
    assert restamps[0]["date_created"] == ltd_build.date_created.isoformat()
    assert datetime.fromisoformat(
        restamps[0]["previous_date_created"]
    ) > datetime.fromisoformat(restamps[0]["date_created"])


@pytest.mark.asyncio
async def test_short_circuited_visit_restamps_a_sync_time_build(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A "state matches LTD" visit still moves the build's clock to LTD's.

    This is the backfill path: a build imported before PRD #706 carries
    the copy's timestamps, and its LTD build never changes again, so the
    only visits it will ever get are short circuits. The date comes back
    from the LTD build ``sync_build`` already fetched before deciding
    to short-circuit — no second request — and the edition row, already
    on LTD's clock, is not what makes the visit report a restamp.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)
    _seed_ltd(mock_discovery)
    ltd_build = LtdBuild.model_validate(_load("build.json"))
    source_objects = {"pipelines/builds/42/index.html": b"<html>v1</html>"}
    first = await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")
    assert first.edition_outcomes[0].build_outcome is not None
    build_id = first.edition_outcomes[0].build_outcome.docverse_build_id
    assert build_id is not None

    # Put the build back on the clock a pre-PRD import left it with.
    sync_time = datetime(2026, 9, 20, 8, 0, tzinfo=UTC)
    async with db_session.begin():
        await db_session.execute(
            update(SqlBuild)
            .where(SqlBuild.id == build_id)
            .values(date_created=sync_time, date_completed=sync_time)
        )

    build_fetches: list[str] = []
    real_get_build_by_url = LtdClient.get_build_by_url

    async def counting_get_build_by_url(self: LtdClient, url: str) -> LtdBuild:
        build_fetches.append(url)
        return await real_get_build_by_url(self, url)

    monkeypatch.setattr(
        LtdClient, "get_build_by_url", counting_get_build_by_url
    )
    second = await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")

    outcome = second.edition_outcomes[0]
    assert outcome.build_outcome is not None
    assert outcome.build_outcome.short_circuited is True
    assert outcome.build_outcome.docverse_build_id == build_id
    assert outcome.dates_restamped is True
    assert build_fetches == [f"{LTD_BASE}/builds/42"]
    async with db_session.begin():
        assert await _read_build_clock(db_session, build_id) == (
            ltd_build.date_created,
            ltd_build.date_created,
        )


@pytest.mark.asyncio
async def test_short_circuited_visit_restamps_a_sync_time_edition(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A "state matches LTD" visit moves the edition's clock to LTD's too.

    The edition half of the backfill (PRD #706): an edition imported
    before the clock stamp existed carries the import moment in both
    ``date_created`` and ``date_updated``, and while LTD never rebuilds
    it every visit short-circuits in ``sync_build``. The clock
    transaction still runs on those visits, so the next tier cron or
    full org run rewrites the row without any backfill tool.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)
    _seed_ltd(mock_discovery)
    ltd_edition = LtdEdition.model_validate(
        _load("edition_main_git_refs.json")
    )
    source_objects = {"pipelines/builds/42/index.html": b"<html>v1</html>"}
    first = await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")
    project_id = first.docverse_project_id
    assert project_id is not None

    # Put the edition back on the clock a pre-PRD import left it with.
    sync_time = datetime(2026, 9, 20, 8, 0, tzinfo=UTC)
    async with db_session.begin():
        await db_session.execute(
            update(SqlEdition)
            .where(
                SqlEdition.project_id == project_id,
                SqlEdition.slug == DEFAULT_EDITION_SLUG,
            )
            .values(date_created=sync_time, date_updated=sync_time)
        )

    second = await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")

    outcome = second.edition_outcomes[0]
    assert outcome.build_outcome is not None
    assert outcome.build_outcome.short_circuited is True
    assert outcome.dates_restamped is True
    async with db_session.begin():
        assert await _read_edition_clock(
            db_session, project_id=project_id, slug=DEFAULT_EDITION_SLUG
        ) == (ltd_edition.date_created, ltd_edition.date_rebuilt)


async def _read_row_version(
    session: AsyncSession,
    model: type[SqlEdition | SqlBuild],
    row_id: int,
) -> str:
    """Read a row's ``xmin``: the transaction that wrote its version.

    PostgreSQL writes a new row version for every ``UPDATE`` that
    matches the row, so an unchanged ``xmin`` proves nothing wrote it —
    whether through the clock stamp or an ORM flush.
    """
    xmin: str = (
        await session.execute(
            select(literal_column("xmin::text"))
            .select_from(model)
            .where(model.id == row_id)
        )
    ).scalar_one()
    return xmin


@pytest.mark.asyncio
async def test_steady_state_visit_writes_no_clock(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A visit whose rows already carry LTD's clock writes nothing.

    Every visit re-asserts LTD's dates, so the stamp has to be free
    when there is nothing to fix: an unchanged project is polled by the
    tier crons indefinitely, and a row version per edition per poll
    would be pure churn (and ``dates_restamped`` would ask the worker
    for a dashboard rebuild every time). The first visit imports and
    stamps; the second finds both rows on LTD's clock and must write
    neither.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)
    _seed_ltd(mock_discovery)
    source_objects = {"pipelines/builds/42/index.html": b"<html>v1</html>"}
    first = await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")
    first_outcome = first.edition_outcomes[0]
    assert first_outcome.dates_restamped is True
    edition_id = first_outcome.docverse_edition_id
    assert edition_id is not None
    assert first_outcome.build_outcome is not None
    build_id = first_outcome.build_outcome.docverse_build_id
    assert build_id is not None
    async with db_session.begin():
        edition_version = await _read_row_version(
            db_session, SqlEdition, edition_id
        )
        build_version = await _read_row_version(db_session, SqlBuild, build_id)

    second = await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")

    outcome = second.edition_outcomes[0]
    assert outcome.build_outcome is not None
    assert outcome.build_outcome.short_circuited is True
    assert outcome.dates_restamped is False
    async with db_session.begin():
        assert (
            await _read_row_version(db_session, SqlEdition, edition_id)
            == edition_version
        )
        assert (
            await _read_row_version(db_session, SqlBuild, build_id)
            == build_version
        )


@pytest.mark.asyncio
async def test_native_repoint_keeps_the_edition_clock(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """An edition that moved on to a native build keeps its own clock.

    A project cut over to publishing directly to Docverse, but not yet
    dropped from keeper-sync scope: a native upload repoints the
    keeper-created ``__main``, while LTD, no longer published to, keeps
    reporting the build keeper-sync imported. The next visit
    short-circuits in ``sync_build`` ("state matches LTD") and leaves
    the native pointer alone, so the clock stamp has to leave the
    edition alone too — not drag ``date_updated`` back to LTD's frozen
    ``date_rebuilt`` on every poll.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)
    _seed_ltd(mock_discovery)
    ltd_edition = LtdEdition.model_validate(
        _load("edition_main_git_refs.json")
    )
    assert ltd_edition.date_rebuilt is not None
    source_objects = {"pipelines/builds/42/index.html": b"<html>v1</html>"}
    first = await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")
    project_id = first.docverse_project_id
    assert project_id is not None
    edition_id = first.edition_outcomes[0].docverse_edition_id
    assert edition_id is not None

    # The native upload's repoint moves ``date_updated`` to its own now.
    native_build_id = await _seed_native_release_build(
        db_session, project_id=project_id, git_ref="main"
    )
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        await edition_store.set_current_build(
            edition_id=edition_id,
            build_id=native_build_id,
            skip_date_guard=True,
        )
    async with db_session.begin():
        native_clock = await _read_edition_clock(
            db_session, project_id=project_id, slug=DEFAULT_EDITION_SLUG
        )
    assert native_clock[1] > ltd_edition.date_rebuilt

    second = await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")

    (outcome,) = second.edition_outcomes
    assert outcome.build_outcome is not None
    assert outcome.build_outcome.short_circuited is True
    assert outcome.build_outcome.docverse_build_id != native_build_id
    assert outcome.dates_restamped is False
    async with db_session.begin():
        edition = await edition_store.get_by_id(edition_id)
        assert edition is not None
        assert edition.current_build_id == native_build_id
        assert (
            await _read_edition_clock(
                db_session, project_id=project_id, slug=DEFAULT_EDITION_SLUG
            )
            == native_clock
        )


def test_restamped_edition_count_counts_restamped_outcomes() -> None:
    """The project's restamp count is per edition, not "did any move".

    It feeds the per-project summary log an operator reads to follow the
    PRD #706 backfill, so it must say how many editions moved onto
    LTD's clock.
    """

    def outcome(slug: str, *, dates_restamped: bool) -> EditionSyncOutcome:
        return EditionSyncOutcome(
            docverse_edition_id=None,
            docverse_slug=slug,
            docverse_project_id=1,
            docverse_project_slug="pipelines",
            build_outcome=None,
            short_circuited=False,
            dates_restamped=dates_restamped,
        )

    result = ProjectSyncResult(
        docverse_project_id=1,
        docverse_project_slug="pipelines",
        edition_outcomes=[
            outcome("__main", dates_restamped=True),
            outcome("v1-0", dates_restamped=False),
            outcome("v2-0", dates_restamped=True),
        ],
    )

    assert result.restamped_edition_count == 2


@pytest.mark.asyncio
async def test_shared_build_keeps_the_earliest_ltd_date(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """Two LTD builds of one content share one clock: the earlier one.

    ``sync_build`` converges an LTD build whose bytes a Docverse build
    already holds onto that build, so two LTD editions whose builds
    carry identical content (``main`` and a branch built from the same
    commit) end up on one Docverse row. Stamped verbatim, each visit
    would overwrite the other's date and every poll would report a
    restamp. The content existed from the earlier LTD build on, so that
    date holds and a repeat pass writes nothing.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)

    main_build = _load("build.json")
    branch_build = _load("build.json")
    branch_build["self_url"] = f"{LTD_BASE}/builds/43"
    branch_build["slug"] = "43"
    branch_build["bucket_root_dir"] = "pipelines/builds/43"
    branch_build["git_refs"] = ["u/jsick/feature"]
    branch_build["date_created"] = "2026-05-02T07:00:00.000000+00:00"
    main_date = LtdBuild.model_validate(main_build).date_created
    assert LtdBuild.model_validate(branch_build).date_created > main_date
    branch_edition = _load("edition_branch_git_refs.json")
    _seed_ltd(
        mock_discovery,
        editions_payload=[
            _load("edition_main_git_refs.json"),
            branch_edition,
        ],
    )
    mock_discovery.get(f"{LTD_BASE}/editions/2").mock(
        return_value=httpx.Response(200, json=branch_edition)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=branch_build)
    )
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>same</html>",
        "pipelines/builds/43/index.html": b"<html>same</html>",
    }

    first = await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")

    build_ids = {
        o.build_outcome.docverse_build_id
        for o in first.edition_outcomes
        if o.build_outcome is not None
    }
    assert len(first.edition_outcomes) == 2
    assert len(build_ids) == 1
    (build_id,) = build_ids
    assert build_id is not None
    async with db_session.begin():
        assert await _read_build_clock(db_session, build_id) == (
            main_date,
            main_date,
        )

    second = await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")

    assert [o.dates_restamped for o in second.edition_outcomes] == [
        False,
        False,
    ]
    async with db_session.begin():
        assert await _read_build_clock(db_session, build_id) == (
            main_date,
            main_date,
        )


#: How two LTD editions come to resolve to one Docverse edition row.
_SHARED_ROW_PAIRS = ("manual_pinned_to_same_ref", "case_only_slugs")


def _seed_ltd_shared_row_pair(
    mock_discovery: respx.Router, pair: str
) -> tuple[str, list[LtdEdition]]:
    """Stub LTD with two editions ``_ensure_edition`` maps to one row.

    ``manual_pinned_to_same_ref``: the ``u/jsick/feature`` branch edition
    plus a ``manual`` edition pinned to its build, which is adopted onto
    the branch edition's row through ``get_git_ref_tracking_edition``.
    ``case_only_slugs``: ``DM-12345`` and ``dm-12345`` tracking one
    ticket branch, which ``get_by_slug`` matches case-insensitively.

    Both editions of a pair serve LTD build 43 (content under
    ``pipelines/builds/43/``), and the second is earlier than the first
    in one clock column and later in the other, so only a per-column
    earliest is a clock both stamps leave alone. Returns the shared
    row's slug (the first edition's) and the two editions in visit
    order.
    """
    first = _load("edition_branch_git_refs.json")
    second = _load("edition_branch_git_refs.json")
    second["self_url"] = f"{LTD_BASE}/editions/3"
    second["surrogate_key"] = "ed3surrogate12345ed3surrogate1234"
    build = _load("build.json")
    build["self_url"] = f"{LTD_BASE}/builds/43"
    build["slug"] = "43"
    build["bucket_root_dir"] = "pipelines/builds/43"
    if pair == "manual_pinned_to_same_ref":
        build["git_refs"] = ["u/jsick/feature"]
        build["date_created"] = "2026-04-29T13:55:00.000000+00:00"
        second.update(
            slug="feature-pinned",
            title="Feature (pinned)",
            mode="manual",
            tracked_refs=None,
            date_created="2025-01-10T00:00:00.000000+00:00",
            date_rebuilt="2026-04-29T15:00:00.000000+00:00",
        )
    else:
        build["git_refs"] = ["tickets/DM-12345"]
        build["date_created"] = "2026-03-01T00:00:00.000000+00:00"
        first.update(
            slug="DM-12345",
            title="DM-12345",
            tracked_refs=["tickets/DM-12345"],
            date_created="2026-03-01T00:00:00.000000+00:00",
            date_rebuilt="2026-03-10T00:00:00.000000+00:00",
        )
        second.update(
            slug="dm-12345",
            title="dm-12345",
            tracked_refs=["tickets/DM-12345"],
            date_created="2026-03-05T00:00:00.000000+00:00",
            date_rebuilt="2026-03-08T00:00:00.000000+00:00",
        )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200, json={"editions": [first["self_url"], second["self_url"]]}
        )
    )
    for payload in (first, second, build):
        mock_discovery.get(str(payload["self_url"])).mock(
            return_value=httpx.Response(200, json=payload)
        )
    return str(first["slug"]), [
        LtdEdition.model_validate(first),
        LtdEdition.model_validate(second),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("pair", _SHARED_ROW_PAIRS)
async def test_ltd_editions_sharing_a_row_settle_on_the_earliest_clock(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    pair: str,
) -> None:
    """Two LTD editions on one Docverse row stamp it once, then rest.

    Each visit stamps the row with its own LTD edition's dates. Stamped
    verbatim, the pair would take turns overwriting each other: the
    clock would flip on every poll, every visit would report
    ``dates_restamped``, the project's ``restamped_edition_count`` would
    never reach zero, and the worker would re-render its dashboard on
    every tier-cron tick forever. Earlier-only, the first pass leaves
    the row on the earliest of the pair's dates, column by column, and
    the second writes nothing at all.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)
    slug, ltd_editions = _seed_ltd_shared_row_pair(mock_discovery, pair)
    source_objects = {"pipelines/builds/43/index.html": b"<html>43</html>"}

    first = await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")

    assert len(first.edition_outcomes) == 2
    edition_ids = {o.docverse_edition_id for o in first.edition_outcomes}
    assert len(edition_ids) == 1
    (edition_id,) = edition_ids
    assert edition_id is not None
    project_id = first.docverse_project_id
    assert project_id is not None
    dates = [derive_edition_dates(e) for e in ltd_editions]
    earliest = (min(c for c, _ in dates), min(u for _, u in dates))
    assert earliest not in dates
    async with db_session.begin():
        assert (
            await _read_edition_clock(
                db_session, project_id=project_id, slug=slug
            )
            == earliest
        )
        version = await _read_row_version(db_session, SqlEdition, edition_id)

    second = await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")

    assert [o.docverse_edition_id for o in second.edition_outcomes] == [
        edition_id,
        edition_id,
    ]
    assert [o.dates_restamped for o in second.edition_outcomes] == [
        False,
        False,
    ]
    assert second.restamped_edition_count == 0
    async with db_session.begin():
        assert (
            await _read_row_version(db_session, SqlEdition, edition_id)
            == version
        )
        assert (
            await _read_edition_clock(
                db_session, project_id=project_id, slug=slug
            )
            == earliest
        )


@pytest.mark.asyncio
async def test_rebuild_of_a_sharing_edition_moves_the_row_clock_forward(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """An LTD rebuild still dates a shared row, later than it settled.

    Earlier-only would freeze the clock if the stamp alone had to move
    it forward; it never has to. The rebuilding edition's import
    repoints the row onto the new build, which moves ``date_updated`` to
    now, and its stamp lowers that to the new ``date_rebuilt``. The
    other edition's stamp then finds the row on a build that is not its
    own and leaves it (#731), so the row follows the edition that
    rebuilt rather than snapping back to the pair's earliest date.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)
    slug, ltd_editions = _seed_ltd_shared_row_pair(
        mock_discovery, "manual_pinned_to_same_ref"
    )
    object_store = MockObjectStore()
    first = await _build_service(
        db_session,
        http_client,
        object_store,
        {"pipelines/builds/43/index.html": b"<html>43</html>"},
    ).sync_project(org_id=org_id, ltd_slug="pipelines")
    project_id = first.docverse_project_id
    assert project_id is not None
    async with db_session.begin():
        settled_created, settled_updated = await _read_edition_clock(
            db_session, project_id=project_id, slug=slug
        )

    # LTD rebuilds the branch edition onto new content in build 44; the
    # ``manual`` edition stays pinned to build 43.
    rebuilt = _load("edition_branch_git_refs.json")
    rebuilt["build_url"] = f"{LTD_BASE}/builds/44"
    rebuilt["date_rebuilt"] = "2026-05-06T10:00:00.000000+00:00"
    rebuilt_build = _load("build.json")
    rebuilt_build["self_url"] = f"{LTD_BASE}/builds/44"
    rebuilt_build["slug"] = "44"
    rebuilt_build["bucket_root_dir"] = "pipelines/builds/44"
    rebuilt_build["git_refs"] = ["u/jsick/feature"]
    rebuilt_build["date_created"] = "2026-05-06T09:55:00.000000+00:00"
    mock_discovery.get(f"{LTD_BASE}/editions/2").mock(
        return_value=httpx.Response(200, json=rebuilt)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/44").mock(
        return_value=httpx.Response(200, json=rebuilt_build)
    )
    rebuilt_date = LtdEdition.model_validate(rebuilt).date_rebuilt
    assert rebuilt_date is not None
    assert rebuilt_date > settled_updated

    second = await _build_service(
        db_session,
        http_client,
        object_store,
        {
            "pipelines/builds/43/index.html": b"<html>43</html>",
            "pipelines/builds/44/index.html": b"<html>44</html>",
        },
    ).sync_project(org_id=org_id, ltd_slug="pipelines")

    rebuilt_outcome, pinned_outcome = second.edition_outcomes
    assert rebuilt_outcome.build_outcome is not None
    assert rebuilt_outcome.build_outcome.short_circuited is False
    assert rebuilt_outcome.dates_restamped is True
    assert pinned_outcome.dates_restamped is False
    edition_id = rebuilt_outcome.docverse_edition_id
    assert edition_id is not None
    assert pinned_outcome.docverse_edition_id == edition_id
    async with db_session.begin():
        edition = await EditionStore(
            session=db_session, logger=structlog.get_logger("test")
        ).get_by_id(edition_id)
        assert edition is not None
        assert (
            edition.current_build_id
            == rebuilt_outcome.build_outcome.docverse_build_id
        )
        assert await _read_edition_clock(
            db_session, project_id=project_id, slug=slug
        ) == (settled_created, rebuilt_date)
    assert settled_created == min(e.date_created for e in ltd_editions)


async def _seed_native_ticket_edition(
    session: AsyncSession, *, org_id: int
) -> tuple[Project, Edition]:
    """Seed a natively auto-created edition on ``tickets/DM-54686``.

    Native auto-creation slugifies the branch to ``tickets-DM-54686``,
    which is not the ``DM-54686`` slug keeper-sync derives from LTD's
    edition for the same ref (PRD #409). Returns the project and the
    edition.
    """
    logger = structlog.get_logger("test")
    project = await ProjectStore(session=session, logger=logger).create(
        org_id=org_id,
        data=ProjectCreate(
            slug="pipelines",
            title="LSST Science Pipelines",
            source_url="https://example.com/lsst/pipelines",
        ),
    )
    edition = await EditionStore(session=session, logger=logger).create(
        project_id=project.id,
        data=EditionCreate(
            slug="tickets-DM-54686",
            title="DM-54686",
            kind=EditionKind.draft,
            tracking_mode=TrackingMode.git_ref,
            tracking_params={"git_ref": "tickets/DM-54686"},
        ),
    )
    return project, edition


def _seed_ltd_ticket_branch(
    mock_discovery: respx.Router,
) -> tuple[LtdEdition, LtdBuild]:
    """Stub LTD reporting ``tickets/DM-54686`` under its own slug.

    LTD's ``DM-54686`` edition (id 2) and its build 43, whose content
    lives under ``pipelines/builds/43/``. Returns the parsed edition and
    build so a test can compare against their dates.
    """
    branch_edition = _load("edition_branch_git_refs.json")
    branch_edition["slug"] = "DM-54686"
    branch_edition["title"] = "DM-54686"
    branch_edition["tracked_refs"] = ["tickets/DM-54686"]
    branch_edition["build_url"] = f"{LTD_BASE}/builds/43"
    branch_build = _load("build.json")
    branch_build["self_url"] = f"{LTD_BASE}/builds/43"
    branch_build["bucket_root_dir"] = "pipelines/builds/43"

    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200, json={"editions": [f"{LTD_BASE}/editions/2"]}
        )
    )
    mock_discovery.get(f"{LTD_BASE}/editions/2").mock(
        return_value=httpx.Response(200, json=branch_edition)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=branch_build)
    )
    return (
        LtdEdition.model_validate(branch_edition),
        LtdBuild.model_validate(branch_build),
    )


@pytest.mark.asyncio
async def test_keeper_sync_adopts_native_git_ref_edition(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """keeper-sync adopts a differently-slugged native edition on one ref.

    PRD #409: native auto-creation slugifies ``tickets/DM-54686`` to
    ``tickets-DM-54686`` while keeper-sync imports LTD's own ``DM-54686``
    slug. Both track the same ``git_ref``. After a ``get_by_slug`` miss,
    keeper-sync must consult the shared git_ref lookup, adopt the
    existing native edition (refresh its tracking, keep its slug), and
    create no second row; the ``keeper_sync_state`` for the imported
    edition points at the adopted edition's id.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )

    # A native auto-created edition already tracks ``tickets/DM-54686``
    # under the slugified slug, before keeper-sync ever runs.
    async with db_session.begin():
        project, native_edition = await _seed_native_ticket_edition(
            db_session, org_id=org_id
        )
    native_edition_id = native_edition.id

    # LTD reports the same branch under its own ``DM-54686`` slug.
    _seed_ltd_ticket_branch(mock_discovery)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>branch</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    # The adopted edition's id is returned even though the keeper slug
    # differs from the native one.
    assert len(result.edition_outcomes) == 1
    assert result.edition_outcomes[0].docverse_edition_id == native_edition_id

    state_store = KeeperSyncStateStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        # No second edition under the keeper-derived slug was created.
        keeper_slugged = await edition_store.get_by_slug(
            project_id=project.id, slug="DM-54686"
        )
        assert keeper_slugged is None

        # The native edition survives, keeps its slug, and its tracking
        # was refreshed to the imported git_ref.
        adopted = await edition_store.get_by_slug(
            project_id=project.id, slug="tickets-DM-54686"
        )
        assert adopted is not None
        assert adopted.id == native_edition_id
        assert adopted.tracking_mode == TrackingMode.git_ref
        assert adopted.tracking_params == {"git_ref": "tickets/DM-54686"}

        # Exactly one edition tracks the ref — no duplicate row.
        all_editions = await edition_store.list_all_by_project(project.id)
        on_ref = [
            e
            for e in all_editions
            if (e.tracking_params or {}).get("git_ref") == "tickets/DM-54686"
        ]
        assert len(on_ref) == 1

        # keeper_sync_state for the imported edition (ltd_id=2) points at
        # the adopted edition's id.
        state = await state_store.get(
            org_id=org_id,
            resource_type=ResourceType.edition,
            ltd_id=2,
        )
        assert state is not None
        assert state.docverse_id == native_edition_id


@pytest.mark.asyncio
async def test_adopted_git_ref_edition_is_stamped_with_ltd_dates(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """An edition adopted by ``git_ref`` takes LTD's clock like any other.

    The PRD #409 adoption path hands ``sync_edition`` a native row found
    by ref rather than by slug, and that row carries its own native
    creation time. Once keeper-sync keeps it in sync from LTD, its
    clock is LTD's (PRD #706) — the edition's dates and those of the
    build it now points at — exactly as for a slug-matched edition.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)
        project, native_edition = await _seed_native_ticket_edition(
            db_session, org_id=org_id
        )
    ltd_edition, ltd_build = _seed_ltd_ticket_branch(mock_discovery)
    assert ltd_edition.date_rebuilt is not None

    result = await _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {"pipelines/builds/43/index.html": b"<html>branch</html>"},
    ).sync_project(org_id=org_id, ltd_slug="pipelines")

    outcome = result.edition_outcomes[0]
    assert outcome.docverse_edition_id == native_edition.id
    assert outcome.dates_restamped is True
    assert outcome.build_outcome is not None
    build_id = outcome.build_outcome.docverse_build_id
    assert build_id is not None
    async with db_session.begin():
        assert await _read_edition_clock(
            db_session, project_id=project.id, slug="tickets-DM-54686"
        ) == (ltd_edition.date_created, ltd_edition.date_rebuilt)
        assert await _read_build_clock(db_session, build_id) == (
            ltd_build.date_created,
            ltd_build.date_created,
        )


@pytest.mark.asyncio
async def test_sync_build_refuses_half_uploaded_build(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """LTD build with ``uploaded=False`` must not be synced.

    ``sync_build`` raises and ``sync_project``'s per-edition boundary
    catches it rather than copying a half-uploaded build. This product
    has a single edition, so that failure is also the whole run: nothing
    was imported, which the end-of-run check reads as systemic and
    raises. The half-uploaded build's own error stays on the cause
    chain, and the destination store is untouched either way.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)

    half_uploaded_build = _load("build.json")
    half_uploaded_build["uploaded"] = False
    _seed_ltd(mock_discovery, build_payload=half_uploaded_build)

    object_store = MockObjectStore()
    service = _build_service(db_session, http_client, object_store, {})

    with pytest.raises(KeeperSyncSystemicFailureError) as exc_info:
        await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert exc_info.value.failed_ltd_edition_slugs == ["main"]
    cause = exc_info.value.__cause__
    assert isinstance(cause, RuntimeError)
    assert "uploaded=False" in str(cause)

    # Nothing was copied to the destination.
    assert not object_store.objects


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("ltd_mode", "expected_tracking_mode"),
    [
        ("lsst_doc", TrackingMode.lsst_doc),
        ("eups_major_release", TrackingMode.eups_major_release),
        ("eups_weekly_release", TrackingMode.eups_weekly_release),
        ("eups_daily_release", TrackingMode.eups_daily_release),
    ],
)
async def test_sync_edition_round_trips_version_modes(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    ltd_mode: str,
    expected_tracking_mode: TrackingMode,
) -> None:
    """Same-named LTD/Docverse version modes round-trip with no params.

    ``lsst_doc`` and the three ``eups_*_release`` modes use Docverse
    version parsers (no ``tracking_params`` needed), so the imported
    edition row carries an empty params dict and the recorded LTD mode
    survives in the state row's ``annotations``.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)

    edition_payload = _load("edition_main_git_refs.json")
    edition_payload["mode"] = ltd_mode
    _seed_ltd(mock_discovery, edition_main=edition_payload)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>v1</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    state_store = KeeperSyncStateStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        edition = await edition_store.get_by_slug(
            project_id=project.id, slug="__main"
        )
        assert edition is not None
        assert edition.tracking_mode == expected_tracking_mode
        assert edition.tracking_params == {}

        state = await state_store.get(
            org_id=org_id,
            resource_type=ResourceType.edition,
            ltd_id=1,
        )
        assert state is not None
        assert state.annotations is not None
        assert state.annotations["ltd_mode"] == ltd_mode


@pytest.mark.asyncio
async def test_sync_edition_imports_lsst_doc_branch_edition(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A branch-tracking ``lsst_doc`` edition imports as a draft.

    The LTD mode narrows but does not decide: this fixture tracks an
    ordinary ``u/jsick/feature`` branch. Trusting the mode alone gave it
    a ``release`` kind — the long CDN cache profile, the Releases bucket
    on the dashboard, and permanent exemption from lifecycle reaping —
    with no path back, since nothing ever demoted it.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)

    branch_edition = _load("edition_branch_lsst_doc.json")
    branch_build = _load("build.json")
    branch_build["self_url"] = f"{LTD_BASE}/builds/43"
    branch_build["bucket_root_dir"] = "pipelines/builds/43"
    branch_edition["build_url"] = f"{LTD_BASE}/builds/43"

    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200, json={"editions": [f"{LTD_BASE}/editions/2"]}
        )
    )
    mock_discovery.get(f"{LTD_BASE}/editions/2").mock(
        return_value=httpx.Response(200, json=branch_edition)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=branch_build)
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>branch</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )
    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        edition = await edition_store.get_by_slug(
            project_id=project.id, slug="u-jsick-feature"
        )
        assert edition is not None
        assert edition.kind == EditionKind.draft
        assert edition.kind_source == EditionKindSource.derived
        assert edition.tracking_mode == TrackingMode.lsst_doc
        assert edition.tracking_params == {}

    outcome = result.edition_outcomes[0]
    assert outcome.docverse_slug == "u-jsick-feature"


@pytest.mark.asyncio
async def test_sync_edition_imports_manual_as_pinned_git_ref(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """``manual`` LTD editions become ``git_ref`` pinned to the build's ref.

    Docverse has no ``manual`` tracking mode (PRD #275 "Out of scope"),
    so the importer collapses ``manual`` onto a pinned ``git_ref`` while
    preserving the original LTD ``manual`` label in
    ``keeper_sync_state.annotations`` for later reversibility.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)

    edition_payload = _load("edition_main_git_refs.json")
    edition_payload["mode"] = "manual"
    # LTD leaves ``tracked_refs`` null on a ``manual`` edition; both the
    # tracking pair and the synced build's git_ref come from the BUILD's
    # git_refs[0] (#682).
    edition_payload["tracked_refs"] = None
    build_payload = _load("build.json")
    build_payload["git_refs"] = ["v22_0_0", "main"]
    _seed_ltd(
        mock_discovery,
        edition_main=edition_payload,
        build_payload=build_payload,
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>v22</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    state_store = KeeperSyncStateStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    build_store = BuildStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        edition = await edition_store.get_by_slug(
            project_id=project.id, slug="__main"
        )
        assert edition is not None
        assert edition.tracking_mode == TrackingMode.git_ref
        # The build's first git_ref is pinned, NOT the edition's
        # tracked_refs (which manual editions need not maintain).
        assert edition.tracking_params == {"git_ref": "v22_0_0"}
        assert edition.current_build_id is not None
        build = await build_store.get_by_id(edition.current_build_id)
        assert build is not None
        assert build.git_ref == "v22_0_0"

        state = await state_store.get(
            org_id=org_id,
            resource_type=ResourceType.edition,
            ltd_id=1,
        )
        assert state is not None
        assert state.annotations is not None
        # Original LTD mode preserved for reversibility.
        assert state.annotations["ltd_mode"] == "manual"


@pytest.mark.asyncio
async def test_sync_edition_imports_lsst_doc_main_without_tracked_refs(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """An ``lsst_doc`` main edition with ``tracked_refs: null`` imports.

    The shape of every older LDM/DMTN-era product (#682, found on
    ``sqr-028`` in the first production wave): LTD's ``lsst_doc`` mode
    follows the newest semver tag with a ``main`` / ``master`` fallback
    and never fills ``tracked_refs``. The synced build takes its
    ``git_ref`` from the published build's ``git_refs`` instead, and
    the edition keeps ``lsst_doc`` tracking so post-cutover uploads
    follow the same rule rather than pinning to whichever ref happened
    to be published at sync time.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)

    build_payload = _load("build.json")
    build_payload["git_refs"] = ["master"]
    _seed_ltd(
        mock_discovery,
        edition_main=_load("edition_main_lsst_doc.json"),
        build_payload=build_payload,
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>sqr-028</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )
    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert result.edition_failures == ()
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    build_store = BuildStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        edition = await edition_store.get_by_slug(
            project_id=project.id, slug="__main"
        )
        assert edition is not None
        assert edition.tracking_mode == TrackingMode.lsst_doc
        assert edition.tracking_params == {}
        assert edition.current_build_id is not None

        build = await build_store.get_by_id(edition.current_build_id)
        assert build is not None
        assert build.status == BuildStatus.completed
        assert build.git_ref == "master"


@pytest.mark.asyncio
async def test_sync_build_reclaims_orphaned_pending_placeholder(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """Stale orphans get reclaimed before the next placeholder is created.

    Mimics a crashed prior run: a ``pending`` placeholder for the same
    ``(project_id, git_ref)`` exists, backdated past the reclaim
    window. The next sync must transition it to ``failed`` and still
    complete its own build normally.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)

    _seed_ltd(mock_discovery)
    object_store = MockObjectStore()
    source_objects_v1 = {
        "pipelines/builds/42/index.html": b"<html>v1</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects_v1
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    build_store = BuildStore(
        session=db_session, logger=structlog.get_logger("test")
    )

    # Mimic a crashed prior run: a placeholder build was created for
    # the same project/git_ref under the keeper-sync uploader, then
    # the worker died before the finalize transaction. We backdate
    # ``date_created`` so the default reclaim window catches it.
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        orphan = await build_store.create(
            project_id=project.id,
            project_slug=project.slug,
            data=BuildCreate(
                git_ref="main",
                content_hash="sha256:" + "0" * 64,
            ),
            uploader="keeper-sync",
        )
        await db_session.execute(
            update(SqlBuild)
            .where(SqlBuild.id == orphan.id)
            .values(date_created=_now() - timedelta(hours=2))
        )
    orphan_id = orphan.id

    # LTD now reports a fresh build → sync re-runs the active path,
    # which must reclaim the orphan before creating its placeholder.
    edition_v2 = _load("edition_main_git_refs.json")
    edition_v2["date_rebuilt"] = "2026-05-04T12:00:00.000000+00:00"
    edition_v2["build_url"] = f"{LTD_BASE}/builds/43"
    build_v2 = _load("build.json")
    build_v2["self_url"] = f"{LTD_BASE}/builds/43"
    build_v2["bucket_root_dir"] = "pipelines/builds/43"

    mock_discovery.reset()
    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200, json={"editions": [f"{LTD_BASE}/editions/1"]}
        )
    )
    mock_discovery.get(f"{LTD_BASE}/editions/1").mock(
        return_value=httpx.Response(200, json=edition_v2)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=build_v2)
    )

    source_objects_v2 = {
        "pipelines/builds/43/index.html": b"<html>v2</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects_v2
    )
    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    main_outcome = result.edition_outcomes[0]
    assert main_outcome.build_outcome is not None
    assert main_outcome.build_outcome.short_circuited is False
    new_build_id = main_outcome.build_outcome.docverse_build_id
    assert new_build_id is not None
    assert new_build_id != orphan_id

    async with db_session.begin():
        orphan_after = await build_store.get_by_id(orphan_id)
        assert orphan_after is not None
        assert orphan_after.status == BuildStatus.failed
        assert orphan_after.date_completed is not None

        new_build = await build_store.get_by_id(new_build_id)
        assert new_build is not None
        assert new_build.status == BuildStatus.completed


@pytest.mark.asyncio
async def test_sync_build_does_not_reclaim_recent_pending_placeholders(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """Recent placeholders stay ``pending`` — they may belong to a peer.

    A keeper-sync placeholder younger than the reclaim window must be
    left alone; otherwise two concurrent syncs of the same edition
    would cannibalize each other.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)

    _seed_ltd(mock_discovery)
    object_store = MockObjectStore()
    source_objects_v1 = {
        "pipelines/builds/42/index.html": b"<html>v1</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects_v1
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    build_store = BuildStore(
        session=db_session, logger=structlog.get_logger("test")
    )

    # A keeper-sync placeholder created moments ago — younger than the
    # default one-hour reclaim window.
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        recent_orphan = await build_store.create(
            project_id=project.id,
            project_slug=project.slug,
            data=BuildCreate(
                git_ref="main",
                content_hash="sha256:" + "0" * 64,
            ),
            uploader="keeper-sync",
        )

    edition_v2 = _load("edition_main_git_refs.json")
    edition_v2["date_rebuilt"] = "2026-05-04T12:00:00.000000+00:00"
    edition_v2["build_url"] = f"{LTD_BASE}/builds/43"
    build_v2 = _load("build.json")
    build_v2["self_url"] = f"{LTD_BASE}/builds/43"
    build_v2["bucket_root_dir"] = "pipelines/builds/43"

    mock_discovery.reset()
    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200, json={"editions": [f"{LTD_BASE}/editions/1"]}
        )
    )
    mock_discovery.get(f"{LTD_BASE}/editions/1").mock(
        return_value=httpx.Response(200, json=edition_v2)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=build_v2)
    )

    source_objects_v2 = {
        "pipelines/builds/43/index.html": b"<html>v2</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects_v2
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    async with db_session.begin():
        recent = await build_store.get_by_id(recent_orphan.id)
        assert recent is not None
        assert recent.status == BuildStatus.pending


@pytest.mark.asyncio
async def test_dual_upload_convergence_links_existing_build_and_skips_copy(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """Skip the copy and link state when content matches an existing build.

    Both builds here are copier-produced: the baseline comes from a
    first ``sync_project`` run, and the inbound one is LTD republishing
    byte-identical content under a new build prefix. That is the
    re-sync half of the convergence contract from PRD #275 user story
    12 — an unchanged rebuild must not fork a second Docverse row — and
    it pins the branch's bookkeeping rather than the agreement between
    independent producers, which
    ``test_client_upload_and_ltd_sync_converge_on_same_content`` covers
    with a worker-extracted baseline.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)

    _seed_ltd(mock_discovery)
    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>v1</html>",
        "pipelines/builds/42/assets/app.js": b"console.log(1)",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )
    first = await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    existing_build_id = first.edition_outcomes[
        0
    ].build_outcome.docverse_build_id  # type: ignore[union-attr]
    assert existing_build_id is not None
    keys_after_first = set(object_store.objects.keys())
    assert keys_after_first

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    build_store = BuildStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    state_store = KeeperSyncStateStore(
        session=db_session, logger=structlog.get_logger("test")
    )

    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None

    # Now LTD reports a *new* build (id 43) at a new bucket prefix, but
    # the source content under that prefix is byte-identical to what's
    # already in Docverse. The keeper-sync state has no row for ltd_id=43,
    # so the existing date-based short-circuit cannot fire.
    edition_v2 = _load("edition_main_git_refs.json")
    edition_v2["date_rebuilt"] = "2026-05-04T12:00:00.000000+00:00"
    edition_v2["build_url"] = f"{LTD_BASE}/builds/43"
    build_v2 = _load("build.json")
    build_v2["self_url"] = f"{LTD_BASE}/builds/43"
    build_v2["bucket_root_dir"] = "pipelines/builds/43"

    mock_discovery.reset()
    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200, json={"editions": [f"{LTD_BASE}/editions/1"]}
        )
    )
    mock_discovery.get(f"{LTD_BASE}/editions/1").mock(
        return_value=httpx.Response(200, json=edition_v2)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=build_v2)
    )

    # Same files under a different LTD bucket prefix → same manifest
    # hash (the manifest is over relative key + content).
    source_objects_v2 = {
        "pipelines/builds/43/index.html": b"<html>v1</html>",
        "pipelines/builds/43/assets/app.js": b"console.log(1)",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects_v2
    )
    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    main_outcome = result.edition_outcomes[0]
    assert main_outcome.build_outcome is not None
    assert main_outcome.build_outcome.short_circuited is True
    assert main_outcome.build_outcome.docverse_build_id == existing_build_id
    assert main_outcome.build_outcome.docverse_build_public_id is not None
    # Object store unchanged: convergence skipped the upload entirely.
    assert set(object_store.objects.keys()) == keys_after_first

    async with db_session.begin():
        # No new build row was created — only the original survives.
        builds = await build_store.list_by_project(project.id, limit=10)
        assert len(builds.entries) == 1
        assert builds.entries[0].id == existing_build_id

        # State for the new ltd_id points at the existing Docverse build.
        state = await state_store.get(
            org_id=org_id,
            resource_type=ResourceType.build,
            ltd_id=43,
        )
        assert state is not None
        assert state.docverse_id == existing_build_id
        assert state.content_hash is not None
        assert state.content_hash.startswith("sha256:")

        # Edition still points at the existing build. Its clock is LTD's
        # (PRD #706), but the stamp only moves it earlier (#732): a
        # byte-identical republish moves no pointer, so nothing moves
        # ``date_updated`` to now for the stamp to lower, and the edition
        # keeps the ``date_rebuilt`` its content first appeared at — not
        # the republish's, and not the convergence visit's own time.
        edition_after = await edition_store.get_by_slug(
            project_id=project.id, slug="__main"
        )
        assert edition_after is not None
        assert edition_after.current_build_id == existing_build_id
        assert edition_after.date_updated == datetime(
            2026, 4, 30, 18, 30, tzinfo=UTC
        )


@pytest.mark.asyncio
async def test_dual_upload_convergence_repoints_edition_when_pointer_differs(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """Convergence updates the edition pointer when it points elsewhere.

    The edition currently points at a different build (e.g. a stale
    keeper-sync row from an earlier resync). Discovering the matching-
    hash build means the sync must atomically re-point the edition to
    that build inside the same transaction that links the state row.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)

    _seed_ltd(mock_discovery)
    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>v1</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )
    first = await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    matching_build_id = first.edition_outcomes[
        0
    ].build_outcome.docverse_build_id  # type: ignore[union-attr]
    assert matching_build_id is not None

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    build_store = BuildStore(
        session=db_session, logger=structlog.get_logger("test")
    )

    # Create a second Docverse build with a different content hash, then
    # point the edition at it. Convergence should detect the matching-
    # hash build above and re-point back.
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        other_build = await build_store.create(
            project_id=project.id,
            project_slug=project.slug,
            data=BuildCreate(
                git_ref="main",
                content_hash="sha256:" + "1" * 64,
            ),
            uploader="direct-upload",
        )
        # Walk it through to ``completed`` so set_current_build's stale
        # guard sees a real ``date_created`` on the row.
        await build_store.transition_status(
            build_id=other_build.id, new_status=BuildStatus.processing
        )
        await build_store.transition_status(
            build_id=other_build.id, new_status=BuildStatus.completed
        )
        edition = await edition_store.get_by_slug(
            project_id=project.id, slug="__main"
        )
        assert edition is not None
        await edition_store.set_current_build(
            edition_id=edition.id,
            build_id=other_build.id,
            skip_date_guard=True,
        )

    # LTD now reports a new build (id 43) whose content matches build_42
    # (and thus the original Docverse build).
    edition_v2 = _load("edition_main_git_refs.json")
    edition_v2["date_rebuilt"] = "2026-05-04T12:00:00.000000+00:00"
    edition_v2["build_url"] = f"{LTD_BASE}/builds/43"
    build_v2 = _load("build.json")
    build_v2["self_url"] = f"{LTD_BASE}/builds/43"
    build_v2["bucket_root_dir"] = "pipelines/builds/43"

    mock_discovery.reset()
    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200, json={"editions": [f"{LTD_BASE}/editions/1"]}
        )
    )
    mock_discovery.get(f"{LTD_BASE}/editions/1").mock(
        return_value=httpx.Response(200, json=edition_v2)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=build_v2)
    )

    keys_before = set(object_store.objects.keys())
    source_objects_v2 = {
        "pipelines/builds/43/index.html": b"<html>v1</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects_v2
    )
    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    main_outcome = result.edition_outcomes[0]
    assert main_outcome.build_outcome is not None
    assert main_outcome.build_outcome.docverse_build_id == matching_build_id
    assert main_outcome.build_outcome.docverse_build_public_id is not None
    # Skipped the copy.
    assert set(object_store.objects.keys()) == keys_before

    async with db_session.begin():
        edition_after = await edition_store.get_by_slug(
            project_id=project.id, slug="__main"
        )
        assert edition_after is not None
        assert edition_after.current_build_id == matching_build_id


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "client_ships_caches",
    [False, True],
    ids=["current-client", "old-client"],
)
async def test_client_upload_and_ltd_sync_converge_on_same_content(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    *,
    client_ships_caches: bool,
) -> None:
    """Convergence fires between two genuinely independent producers.

    The baseline build is produced by the worker extraction path — a
    real client tarball unpacked by
    :func:`~docverse_server.worker.functions.build_processing._process_build`,
    which computes and stores the content identity at completion — and
    the inbound build by keeper-sync's copier over the same files in
    LTD's bucket. Neither producer ever sees the other's hash, so the
    match is evidence that the two implementations agree, which is
    exactly what PRD #569 set out to guarantee: while the client's
    gzip-stream digest was the stored identity, a direct upload could
    never match an inbound LTD build and every sync re-copied content
    Docverse already held.

    The LTD side carries the zero-byte directory markers LTD's uploader
    writes alongside a build's real files, because that — not a flat
    listing — is the layout of every Sphinx build in the bucket. Hashing
    them left the two producers permanently apart for any build with a
    subdirectory (#576).

    Both sides also carry Sphinx's build caches (``.doctrees/``,
    ``.buildinfo``), which each producer drops before hashing (PRD
    #853): the copier from LTD's listing, and the unpacker from the
    tarball of a client that predates the client-side filter
    (``old-client``). A ``current-client`` tarball never carries them.
    """
    logger = structlog.get_logger("test")
    content = {
        "index.html": b"<html>v1</html>",
        "assets/app.js": b"console.log(1)",
    }
    caches = {
        ".doctrees/environment.pickle": b"pickle",
        ".buildinfo": b"# Sphinx build info",
    }

    async with db_session.begin():
        org_id = await _seed_org(db_session)
        project_service = ProjectService(
            store=ProjectStore(session=db_session, logger=logger),
            org_store=OrganizationStore(session=db_session, logger=logger),
            edition_store=EditionStore(session=db_session, logger=logger),
            logger=logger,
        )
        # Created the way the API creates a project, and carrying the
        # LTD product slug so the sync adopts it rather than creating a
        # second one.
        _, project, _ = await project_service.create(
            org_slug="ks-svc",
            data=ProjectCreate(
                slug="pipelines",
                title="LSST Science Pipelines",
                source_url="https://example.com/lsst/pipelines_lsst_io",
            ),
        )

    object_store = MockObjectStore()
    build_store = BuildStore(session=db_session, logger=logger)

    # Producer 1: the client upload path. The build is created without
    # a content hash (the transport digest is deprecated and optional),
    # so the row holds the placeholder until the worker hashes what it
    # actually extracted.
    async with db_session.begin():
        uploaded = await build_store.create(
            project_id=project.id,
            project_slug=project.slug,
            data=BuildCreate(git_ref="main"),
            uploader="ci-bot",
        )
        assert uploaded.content_hash == PLACEHOLDER_CONTENT_HASH
        await build_store.transition_status(
            build_id=uploaded.id, new_status=BuildStatus.processing
        )
        staged = await build_store.get_by_id(uploaded.id)
        assert staged is not None

    await object_store.upload_object(
        key=staged.staging_key,
        data=_make_client_tarball(
            {**content, **caches} if client_ships_caches else content
        ),
        content_type="application/gzip",
    )
    async with db_session.begin():
        await _process_build(
            object_store=object_store,
            build=staged,
            build_store=build_store,
            org_slug="ks-svc",
            project_slug=project.slug,
            logger=logger,
        )

    async with db_session.begin():
        completed = await build_store.get_by_id(uploaded.id)
        assert completed is not None
        assert completed.status == BuildStatus.completed
        assert completed.content_hash != PLACEHOLDER_CONTENT_HASH
    keys_after_upload = set(object_store.objects.keys())
    assert keys_after_upload

    # Producer 2: keeper-sync's copier over the same files, published to
    # LTD under its own bucket prefix.
    _seed_ltd(mock_discovery)
    source_objects = {
        f"pipelines/builds/42/{name}": data for name, data in content.items()
    }
    # LTD's uploader writes a zero-byte "directory marker" object for
    # the build prefix and for every subdirectory under it, so this is
    # the layout every real synced build actually presents. A tarball
    # built from a directory cannot carry them — a file and a directory
    # cannot share a name — so hashing them is what kept the two
    # producers from ever converging on a build with subdirectories
    # (#576).
    source_objects["pipelines/builds/42/"] = b""
    source_objects["pipelines/builds/42/assets"] = b""
    # LTD also published Sphinx's build caches beside the HTML. The
    # copier drops them before hashing (PRD #853), as the unpacker does
    # for an old client's tarball, so they cannot hold the two producers
    # apart either.
    source_objects["pipelines/builds/42/.doctrees"] = b""
    source_objects.update(
        {f"pipelines/builds/42/{name}": data for name, data in caches.items()}
    )
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )
    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    main_outcome = result.edition_outcomes[0]
    assert main_outcome.build_outcome is not None
    # The copier's manifest hash matched the worker's, so the sync
    # short-circuited onto the uploaded build.
    assert main_outcome.build_outcome.content_hash == completed.content_hash
    assert main_outcome.build_outcome.short_circuited is True
    assert main_outcome.build_outcome.docverse_build_id == uploaded.id
    # Nothing was copied: the destination holds only what the worker
    # uploaded.
    assert set(object_store.objects.keys()) == keys_after_upload

    async with db_session.begin():
        # No second build row for the same content.
        builds = await build_store.list_by_project(project.id, limit=10)
        assert len(builds.entries) == 1
        assert builds.entries[0].id == uploaded.id

        state_store = KeeperSyncStateStore(session=db_session, logger=logger)
        state = await state_store.get(
            org_id=org_id,
            resource_type=ResourceType.build,
            ltd_id=42,
        )
        assert state is not None
        assert state.docverse_id == uploaded.id
        assert state.content_hash == completed.content_hash

        # The LTD edition serves the uploaded build directly.
        edition_store = EditionStore(session=db_session, logger=logger)
        edition = await edition_store.get_by_slug(
            project_id=project.id, slug="__main"
        )
        assert edition is not None
        assert edition.current_build_id == uploaded.id


@pytest.mark.asyncio
async def test_now_helper_returns_aware_datetime() -> None:
    """Sanity check: state-row timestamps must be timezone-aware."""
    value = _now()
    assert isinstance(value, datetime)
    assert value.tzinfo == UTC


@pytest.mark.asyncio
async def test_sync_project_invokes_on_edition_synced_per_outcome(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """The callback fires once per edition with the same outcome objects.

    Locks the contract worker code relies on: ``on_edition_synced``
    sees every successful ``sync_edition`` outcome before
    ``sync_project`` returns, and each outcome's
    ``docverse_project_id`` / ``docverse_project_slug`` is populated
    so the publish-enqueue closure has the project context the helper
    needs.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)

    main_edition_payload = _load("edition_main_git_refs.json")
    branch_edition_payload = _load("edition_branch_git_refs.json")
    branch_edition_payload["build_url"] = f"{LTD_BASE}/builds/43"
    branch_build_payload = _load("build.json")
    branch_build_payload["self_url"] = f"{LTD_BASE}/builds/43"
    branch_build_payload["bucket_root_dir"] = "pipelines/builds/43"

    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200,
            json={
                "editions": [
                    f"{LTD_BASE}/editions/1",
                    f"{LTD_BASE}/editions/2",
                ]
            },
        )
    )
    mock_discovery.get(f"{LTD_BASE}/editions/1").mock(
        return_value=httpx.Response(200, json=main_edition_payload)
    )
    mock_discovery.get(f"{LTD_BASE}/editions/2").mock(
        return_value=httpx.Response(200, json=branch_edition_payload)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/42").mock(
        return_value=httpx.Response(200, json=_load("build.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=branch_build_payload)
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>branch</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    seen: list[tuple[str, int, str]] = []

    async def on_edition_synced(outcome: object) -> None:
        # Cast for type checker convenience; the runtime object is an
        # EditionSyncOutcome.
        seen.append(
            (
                outcome.docverse_slug,  # type: ignore[attr-defined]
                outcome.docverse_project_id,  # type: ignore[attr-defined]
                outcome.docverse_project_slug,  # type: ignore[attr-defined]
            )
        )

    result = await service.sync_project(
        org_id=org_id,
        ltd_slug="pipelines",
        on_edition_synced=on_edition_synced,
    )

    assert len(seen) == 2
    callback_slugs = [s for s, _, _ in seen]
    assert "__main" in callback_slugs
    assert "u-jsick-feature" in callback_slugs
    for _, project_id, project_slug in seen:
        assert project_id == result.docverse_project_id
        assert project_slug == result.docverse_project_slug


@pytest.mark.asyncio
async def test_sync_project_continues_when_callback_raises(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A raising callback on edition N must not stop edition N+1's sync.

    The worker's tail-end self-heal pass picks up any edition the
    callback failed on, but only if ``sync_project`` keeps walking the
    edition list past the failure. Lock that contract here.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session)

    main_edition_payload = _load("edition_main_git_refs.json")
    branch_edition_payload = _load("edition_branch_git_refs.json")
    branch_edition_payload["build_url"] = f"{LTD_BASE}/builds/43"
    branch_build_payload = _load("build.json")
    branch_build_payload["self_url"] = f"{LTD_BASE}/builds/43"
    branch_build_payload["bucket_root_dir"] = "pipelines/builds/43"

    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200,
            json={
                "editions": [
                    f"{LTD_BASE}/editions/1",
                    f"{LTD_BASE}/editions/2",
                ]
            },
        )
    )
    mock_discovery.get(f"{LTD_BASE}/editions/1").mock(
        return_value=httpx.Response(200, json=main_edition_payload)
    )
    mock_discovery.get(f"{LTD_BASE}/editions/2").mock(
        return_value=httpx.Response(200, json=branch_edition_payload)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/42").mock(
        return_value=httpx.Response(200, json=_load("build.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=branch_build_payload)
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>branch</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    invocations: list[str] = []

    async def on_edition_synced(outcome: object) -> None:
        slug: str = outcome.docverse_slug  # type: ignore[attr-defined]
        invocations.append(slug)
        if slug == "__main":
            msg = "boom"
            raise RuntimeError(msg)

    result = await service.sync_project(
        org_id=org_id,
        ltd_slug="pipelines",
        on_edition_synced=on_edition_synced,
    )

    # Both editions were walked and both produced outcomes; the
    # callback ran for both even though the first raised.
    assert invocations == ["__main", "u-jsick-feature"]
    assert len(result.edition_outcomes) == 2
    outcome_slugs = [o.docverse_slug for o in result.edition_outcomes]
    assert "__main" in outcome_slugs
    assert "u-jsick-feature" in outcome_slugs


def _seed_three_editions(
    mock_discovery: respx.Router,
    *,
    middle_uploaded: bool = True,
    listed_order: Sequence[int] = (1, 2, 3),
) -> None:
    """Stub a pipelines product with three ``git_refs`` editions.

    Editions 1 / 2 / 3 map to LTD builds 42 / 43 / 44. ``middle_uploaded
    =False`` makes LTD report edition 2's build as half-uploaded, which
    is what makes ``sync_build`` raise for that edition and no other.
    ``listed_order`` is the order LTD's edition list names the three
    editions in; edition 1 is ``main``.
    """
    main_edition = _load("edition_main_git_refs.json")
    middle_edition = _load("edition_branch_git_refs.json")
    last_edition = _load("edition_branch_git_refs.json")
    last_edition["self_url"] = f"{LTD_BASE}/editions/3"
    last_edition["build_url"] = f"{LTD_BASE}/builds/44"
    last_edition["slug"] = "u-jsick-other"
    last_edition["title"] = "u/jsick/other"
    last_edition["tracked_refs"] = ["u/jsick/other"]

    middle_build = _load("build.json")
    middle_build["self_url"] = f"{LTD_BASE}/builds/43"
    middle_build["slug"] = "43"
    middle_build["bucket_root_dir"] = "pipelines/builds/43"
    middle_build["uploaded"] = middle_uploaded
    last_build = _load("build.json")
    last_build["self_url"] = f"{LTD_BASE}/builds/44"
    last_build["slug"] = "44"
    last_build["bucket_root_dir"] = "pipelines/builds/44"

    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200,
            json={
                "editions": [
                    f"{LTD_BASE}/editions/{ltd_id}" for ltd_id in listed_order
                ]
            },
        )
    )
    mock_discovery.get(f"{LTD_BASE}/editions/1").mock(
        return_value=httpx.Response(200, json=main_edition)
    )
    mock_discovery.get(f"{LTD_BASE}/editions/2").mock(
        return_value=httpx.Response(200, json=middle_edition)
    )
    mock_discovery.get(f"{LTD_BASE}/editions/3").mock(
        return_value=httpx.Response(200, json=last_edition)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/42").mock(
        return_value=httpx.Response(200, json=_load("build.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=middle_build)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/44").mock(
        return_value=httpx.Response(200, json=last_build)
    )


_THREE_EDITION_SOURCE_OBJECTS = {
    "pipelines/builds/42/index.html": b"<html>main</html>",
    "pipelines/builds/43/index.html": b"<html>middle</html>",
    "pipelines/builds/44/index.html": b"<html>last</html>",
}


def _seed_n_branch_editions(
    mock_discovery: respx.Router, *, count: int
) -> None:
    """Stub a ``pipelines`` product with *count* ``git_refs`` editions.

    Editions ``1..count`` each track their own branch and carry their
    own build. Used by the systemic-abort tests, which need more
    editions than the consecutive-failure threshold so the loop has
    somewhere to abort *before*.
    """
    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200,
            json={
                "editions": [
                    f"{LTD_BASE}/editions/{i}" for i in range(1, count + 1)
                ]
            },
        )
    )
    for i in range(1, count + 1):
        build_id = 200 + i
        payload = _load("edition_branch_git_refs.json")
        payload["self_url"] = f"{LTD_BASE}/editions/{i}"
        payload["slug"] = f"u-jsick-feat-{i}"
        payload["title"] = f"u/jsick/feat-{i}"
        payload["tracked_refs"] = [f"u/jsick/feat-{i}"]
        payload["build_url"] = f"{LTD_BASE}/builds/{build_id}"
        mock_discovery.get(f"{LTD_BASE}/editions/{i}").mock(
            return_value=httpx.Response(200, json=payload)
        )
        build_payload = _load("build.json")
        build_payload["self_url"] = f"{LTD_BASE}/builds/{build_id}"
        build_payload["slug"] = str(build_id)
        build_payload["bucket_root_dir"] = f"pipelines/builds/{build_id}"
        mock_discovery.get(f"{LTD_BASE}/builds/{build_id}").mock(
            return_value=httpx.Response(200, json=build_payload)
        )


@pytest.mark.asyncio
async def test_sync_project_aborts_after_consecutive_edition_failures(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A systemic outage aborts the loop instead of failing every edition.

    Per-edition isolation is right for a single unreadable LTD build and
    wrong for an LTD outage or a dead database: without an abort, every
    remaining edition is marked failed one by one, the loop finishes,
    and the project job (and its parent run) roll up green on a
    3-of-80 import. ``MAX_CONSECUTIVE_EDITION_FAILURES`` in a row is
    the systemic signal, and the raise is what fails the queue job.
    """
    total = MAX_CONSECUTIVE_EDITION_FAILURES + 3
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-systemic-abort")

    _seed_n_branch_editions(mock_discovery, count=total)
    service = _build_service(db_session, http_client, MockObjectStore(), {})

    attempted: list[int] = []

    async def _always_raises(
        *, ltd_edition: LtdEdition, **kwargs: object
    ) -> None:
        attempted.append(ltd_edition.ltd_id)
        msg = "LTD is down"
        raise RuntimeError(msg)

    monkeypatch.setattr(service, "sync_edition", _always_raises)

    with pytest.raises(KeeperSyncSystemicFailureError) as exc_info:
        await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    # The loop stopped at the threshold rather than walking every
    # remaining edition and reporting them all as isolated failures.
    assert len(attempted) == MAX_CONSECUTIVE_EDITION_FAILURES
    assert attempted == list(range(1, MAX_CONSECUTIVE_EDITION_FAILURES + 1))
    # The triggering error stays on the cause chain for Sentry and for
    # the ``queue_jobs.errors`` traceback the worker records.
    assert isinstance(exc_info.value.__cause__, RuntimeError)
    assert exc_info.value.ltd_slug == "pipelines"
    assert (
        exc_info.value.consecutive_failures == MAX_CONSECUTIVE_EDITION_FAILURES
    )
    # The message is bounded even though the run recorded 75 slugs: it
    # is copied into ``queue_jobs.errors`` and the Sentry issue title.
    rendered = str(exc_info.value)
    assert (
        f"+{MAX_CONSECUTIVE_EDITION_FAILURES - MAX_REPORTED_EDITION_SLUGS}"
        " more" in rendered
    )
    assert len(rendered) < 1000


@pytest.mark.asyncio
async def test_sync_project_success_resets_consecutive_failure_counter(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One success between failure runs keeps per-edition isolation alive.

    Scattered failures — the permanently-unreadable-build case the
    per-edition boundary exists for — must not accumulate into a false
    systemic abort. Fail up to one short of the threshold, succeed once,
    then fail that many again: the counter resets on the success, so the
    project completes with every failure isolated.

    The success in the middle carries a build outcome, because that is
    what "success" means to the breaker: the edition reached LTD. It is
    also what keeps the run off the end-of-loop total-failure abort.
    """
    run = MAX_CONSECUTIVE_EDITION_FAILURES - 1
    total = run * 2 + 1
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-systemic-reset")

    _seed_n_branch_editions(mock_discovery, count=total)
    service = _build_service(db_session, http_client, MockObjectStore(), {})

    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )

    async def _fails_except_middle(
        *, ltd_edition: LtdEdition, **kwargs: object
    ) -> EditionSyncOutcome:
        ltd_id = ltd_edition.ltd_id
        if ltd_id != run + 1:
            msg = "LTD is flaky"
            raise RuntimeError(msg)
        async with db_session.begin():
            project = await project_store.get_by_slug(
                org_id=org_id, slug="pipelines"
            )
        assert project is not None
        return EditionSyncOutcome(
            docverse_edition_id=None,
            docverse_slug=f"u-jsick-feat-{ltd_id}",
            docverse_project_id=project.id,
            docverse_project_slug=project.slug,
            build_outcome=BuildSyncOutcome(
                docverse_build_id=1,
                docverse_build_public_id="BUILD1",
                short_circuited=False,
                content_hash=None,
                object_count=None,
                total_size_bytes=None,
                ltd_date_created=datetime(2026, 4, 30, tzinfo=UTC),
            ),
            short_circuited=False,
        )

    monkeypatch.setattr(service, "sync_edition", _fails_except_middle)

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    # No abort: every edition was walked and the failures stayed
    # isolated on the result.
    assert len(result.edition_outcomes) == 1
    assert len(result.edition_failures) == total - 1


@pytest.mark.asyncio
async def test_sync_project_short_circuit_does_not_reset_failure_counter(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A tombstone short-circuit must not clear the systemic counter.

    The mirror image of the reset test above: the middle edition returns
    a short-circuited outcome instead of a genuine one. A short-circuit
    never contacts LTD — it is a pure ``keeper_sync_state`` read, which
    succeeds *especially* when LTD is down — so it carries no evidence
    that the outage ended and must leave ``consecutive_failures``
    exactly where it was. On documenteer, whose oldest history
    interleaves ``lifecycle_preemptive`` tombstones with its releases,
    resetting on short-circuits produced the alternating fail/reset
    pattern that defeated the breaker outright.
    """
    run = MAX_CONSECUTIVE_EDITION_FAILURES - 1
    total = MAX_CONSECUTIVE_EDITION_FAILURES + 3
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-systemic-tombstone")

    _seed_n_branch_editions(mock_discovery, count=total)
    service = _build_service(db_session, http_client, MockObjectStore(), {})

    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    attempted: list[int] = []

    async def _fails_around_a_short_circuit(
        *, ltd_edition: LtdEdition, **kwargs: object
    ) -> EditionSyncOutcome:
        ltd_id = ltd_edition.ltd_id
        attempted.append(ltd_id)
        if ltd_id != run + 1:
            msg = "LTD is down"
            raise RuntimeError(msg)
        async with db_session.begin():
            project = await project_store.get_by_slug(
                org_id=org_id, slug="pipelines"
            )
        assert project is not None
        return EditionSyncOutcome(
            docverse_edition_id=None,
            docverse_slug=f"u-jsick-feat-{ltd_id}",
            docverse_project_id=project.id,
            docverse_project_slug=project.slug,
            build_outcome=None,
            short_circuited=True,
        )

    monkeypatch.setattr(service, "sync_edition", _fails_around_a_short_circuit)

    with pytest.raises(KeeperSyncSystemicFailureError) as exc_info:
        await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    # The short-circuited edition was walked — it is not in
    # ``skip_ltd_ids`` — but left the counter alone, so the failure
    # right after it is the Nth in a row and aborts. Editions past it
    # were never attempted.
    assert attempted == list(range(1, MAX_CONSECUTIVE_EDITION_FAILURES + 2))
    assert (
        exc_info.value.consecutive_failures == MAX_CONSECUTIVE_EDITION_FAILURES
    )
    # The reported run spans the short-circuit: the slug list holds only
    # the genuinely-failed editions, and the short-circuited one is
    # absent without having broken the run.
    assert exc_info.value.failed_ltd_edition_slugs == [
        *(f"u-jsick-feat-{i}" for i in range(1, run + 1)),
        f"u-jsick-feat-{run + 2}",
    ]


@pytest.mark.asyncio
async def test_sync_project_proactive_skip_is_counter_neutral(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A proactively-skipped edition neither increments nor resets.

    Editions the proactive lifecycle pass tombstoned never reach
    ``sync_edition`` at all: the loop ``continue``s past them. Pin that
    they stay invisible to the breaker in both directions — the skip is
    not a success (it must not reset a failure run) and not a failure
    (it must not push the counter toward the threshold on its own).
    """
    run = MAX_CONSECUTIVE_EDITION_FAILURES - 1
    total = MAX_CONSECUTIVE_EDITION_FAILURES + 3
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-systemic-skip")

    _seed_n_branch_editions(mock_discovery, count=total)
    service = _build_service(db_session, http_client, MockObjectStore(), {})

    # Stub the pass rather than wiring the proactive deps: this test is
    # about the loop's counter accounting for a skipped id, not about
    # which editions the lifecycle evaluator picks.
    async def _skip_middle(**kwargs: object) -> set[int]:
        return {run + 1}

    monkeypatch.setattr(service, "_proactive_lifecycle_pass", _skip_middle)

    attempted: list[int] = []

    async def _always_raises(
        *, ltd_edition: LtdEdition, **kwargs: object
    ) -> None:
        attempted.append(ltd_edition.ltd_id)
        msg = "LTD is down"
        raise RuntimeError(msg)

    monkeypatch.setattr(service, "sync_edition", _always_raises)

    with pytest.raises(KeeperSyncSystemicFailureError) as exc_info:
        await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    # The skipped edition was never attempted, and the failures either
    # side of it still add up to one systemic run.
    assert run + 1 not in attempted
    assert attempted == [*range(1, run + 1), run + 2]
    assert (
        exc_info.value.consecutive_failures == MAX_CONSECUTIVE_EDITION_FAILURES
    )
    assert (
        len(exc_info.value.failed_ltd_edition_slugs)
        == MAX_CONSECUTIVE_EDITION_FAILURES
    )


@pytest.mark.asyncio
async def test_sync_project_buildless_edition_is_counter_neutral(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An LTD edition with no build must not clear the systemic counter.

    A build-less edition does database-only work: it never resolves an
    LTD build, never reads the LTD bucket, and returns a genuine
    (non-short-circuited) outcome. Like a tombstone short-circuit, it
    succeeds *especially* during an outage, so it carries no evidence
    that LTD or the object store recovered. Counting it as a success
    let any product whose edition list interleaves a build-less edition
    at least once per ``MAX_CONSECUTIVE_EDITION_FAILURES`` positions
    defeat the breaker outright — the same masking the tombstone
    exemption exists to prevent.
    """
    run = MAX_CONSECUTIVE_EDITION_FAILURES - 1
    total = MAX_CONSECUTIVE_EDITION_FAILURES + 3
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-systemic-buildless")

    _seed_n_branch_editions(mock_discovery, count=total)
    service = _build_service(db_session, http_client, MockObjectStore(), {})

    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    attempted: list[int] = []

    async def _fails_around_a_buildless_edition(
        *, ltd_edition: LtdEdition, **kwargs: object
    ) -> EditionSyncOutcome:
        ltd_id = ltd_edition.ltd_id
        attempted.append(ltd_id)
        if ltd_id != run + 1:
            msg = "LTD is down"
            raise RuntimeError(msg)
        async with db_session.begin():
            project = await project_store.get_by_slug(
                org_id=org_id, slug="pipelines"
            )
        assert project is not None
        # A real sync of a build-less LTD edition: the edition row and
        # its state row were written, but ``sync_build`` never ran, so
        # there is no build outcome and nothing touched LTD.
        return EditionSyncOutcome(
            docverse_edition_id=1,
            docverse_slug=f"u-jsick-feat-{ltd_id}",
            docverse_project_id=project.id,
            docverse_project_slug=project.slug,
            build_outcome=None,
            short_circuited=False,
        )

    monkeypatch.setattr(
        service, "sync_edition", _fails_around_a_buildless_edition
    )

    with pytest.raises(KeeperSyncSystemicFailureError) as exc_info:
        await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    # The build-less edition was walked but left the counter alone, so
    # the failure right after it is the Nth in a row and aborts.
    assert attempted == list(range(1, MAX_CONSECUTIVE_EDITION_FAILURES + 2))
    assert (
        exc_info.value.consecutive_failures == MAX_CONSECUTIVE_EDITION_FAILURES
    )
    # The build-less edition is absent from the reported run without
    # having broken it.
    assert exc_info.value.failed_ltd_edition_slugs == [
        *(f"u-jsick-feat-{i}" for i in range(1, run + 1)),
        f"u-jsick-feat-{run + 2}",
    ]


@pytest.mark.asyncio
async def test_sync_project_fails_when_every_attempted_edition_fails(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A total outage fails the run even below the breaker threshold.

    Per-edition isolation means the consecutive-failure breaker is the
    only path back to a failed job, and a typical migrated project has
    ~20 editions — far fewer than ``MAX_CONSECUTIVE_EDITION_FAILURES``.
    Expired object-store credentials or a dead database would therefore
    fail every edition and still roll the project up
    ``completed_with_errors`` / ``partial_failure`` with zero editions
    imported. A run where every attempted edition failed is systemic by
    construction, whatever the edition count.
    """
    total = 3
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-systemic-total")

    _seed_n_branch_editions(mock_discovery, count=total)
    service = _build_service(db_session, http_client, MockObjectStore(), {})

    attempted: list[int] = []

    async def _always_raises(
        *, ltd_edition: LtdEdition, **kwargs: object
    ) -> None:
        attempted.append(ltd_edition.ltd_id)
        msg = "The object store credentials expired"
        raise RuntimeError(msg)

    monkeypatch.setattr(service, "sync_edition", _always_raises)

    with pytest.raises(KeeperSyncSystemicFailureError) as exc_info:
        await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    # Nothing short-circuited the loop: every edition was attempted, and
    # the abort fires at the end of the run rather than mid-list.
    assert attempted == list(range(1, total + 1))
    # The last edition's exception stays on the cause chain for Sentry
    # and the ``queue_jobs.errors`` traceback.
    assert isinstance(exc_info.value.__cause__, RuntimeError)
    assert exc_info.value.ltd_slug == "pipelines"
    assert exc_info.value.consecutive_failures == total
    assert exc_info.value.failed_ltd_edition_slugs == [
        f"u-jsick-feat-{i}" for i in range(1, total + 1)
    ]


@pytest.mark.asyncio
async def test_sync_project_permanent_denials_alone_are_not_systemic(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A permanently-denied edition must not fail the whole project.

    The roundtable-dev shape this guard broke on: a migrated product
    whose history is mostly ``lifecycle_preemptive`` tombstones plus one
    edition whose LTD build is ``AccessDenied`` at both
    ``builds/<slug>/`` and ``v/<slug>/``. Tombstone short-circuits are
    neutral for ``contacted_ltd``, so the run reaches the end with
    ``ltd_successes == 0`` and one failure — and the end-of-run check
    read that as an outage, failing the job, firing Sentry, and handing
    the 5-minute tier cron a job it replays identically forever.

    A denial is permanent by construction (the object carries no
    public-read ACL and the anonymous principal has no credentials to
    acquire one), so it is exactly what the ``completed_with_errors`` /
    ``edition_failures`` partial-success path exists for.
    """
    tombstoned = 19
    total = tombstoned + 1
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-permanent-only")

    _seed_n_branch_editions(mock_discovery, count=total)
    service = _build_service(db_session, http_client, MockObjectStore(), {})

    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )

    async def _tombstones_then_a_denial(
        *, ltd_edition: LtdEdition, **kwargs: object
    ) -> EditionSyncOutcome:
        ltd_id = ltd_edition.ltd_id
        if ltd_id > tombstoned:
            raise LtdSourceAccessDeniedError(
                bucket="lsst-the-docs",
                key=f"pipelines/builds/{200 + ltd_id}/index.html",
                operation="GetObject",
            )
        async with db_session.begin():
            project = await project_store.get_by_slug(
                org_id=org_id, slug="pipelines"
            )
        assert project is not None
        return EditionSyncOutcome(
            docverse_edition_id=None,
            docverse_slug=f"u-jsick-feat-{ltd_id}",
            docverse_project_id=project.id,
            docverse_project_slug=project.slug,
            build_outcome=None,
            short_circuited=True,
        )

    monkeypatch.setattr(service, "sync_edition", _tombstones_then_a_denial)

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert len(result.edition_failures) == 1
    failure = result.edition_failures[0]
    assert failure.ltd_edition_slug == f"u-jsick-feat-{total}"
    assert failure.error_type == "LtdSourceAccessDeniedError"


@pytest.mark.asyncio
async def test_sync_project_unresolvable_git_ref_is_not_systemic(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """An edition with no derivable git ref is a permanent per-edition fault.

    The #682 shape, one step worse: an ``lsst_doc`` main edition with
    ``tracked_refs: null`` whose published build also reports no
    ``git_refs``. That is deterministic for the (edition, build) pair —
    a build's ``git_refs`` is fixed at upload — so failing the job
    would hand the tier cron a replay that fails identically forever,
    and the cause would be visible only in the job traceback. Reporting
    it under ``edition_failures`` puts the reason on the API.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-no-git-ref")

    build_payload = _load("build.json")
    build_payload["git_refs"] = None
    _seed_ltd(
        mock_discovery,
        edition_main=_load("edition_main_lsst_doc.json"),
        build_payload=build_payload,
    )
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {"pipelines/builds/42/index.html": b"<html>no ref</html>"},
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert result.edition_outcomes == []
    assert len(result.edition_failures) == 1
    failure = result.edition_failures[0]
    assert failure.ltd_edition_slug == "main"
    assert failure.error_type == "KeeperSyncGitRefUnresolvableError"
    assert "42" in failure.error_message


@pytest.mark.asyncio
async def test_sync_project_manual_edition_without_git_refs_is_not_systemic(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A ``manual`` edition whose build names no ref fails per-edition.

    The same permanent (edition, build) fault as the ``lsst_doc`` case
    above, surfacing one step earlier: ``manual`` needs the published
    build's ``git_refs`` to *map* its tracking pair, so it fails in
    ``map_edition_tracking`` before ``sync_build`` runs. For a product
    whose only edition has that shape, counting it as a systemic
    candidate would fail the job — and the tier cron's replay — forever.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-manual-no-git-ref")

    edition_payload = _load("edition_main_git_refs.json")
    edition_payload["mode"] = "manual"
    edition_payload["tracked_refs"] = None
    build_payload = _load("build.json")
    build_payload["git_refs"] = None
    _seed_ltd(
        mock_discovery,
        edition_main=edition_payload,
        build_payload=build_payload,
    )
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {"pipelines/builds/42/index.html": b"<html>no ref</html>"},
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert result.edition_outcomes == []
    assert len(result.edition_failures) == 1
    failure = result.edition_failures[0]
    assert failure.ltd_edition_slug == "main"
    assert failure.error_type == "KeeperSyncGitRefUnresolvableError"
    assert "manual" in failure.error_message
    assert "42" in failure.error_message


@pytest.mark.asyncio
async def test_sync_project_transport_failure_amid_denials_still_aborts(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Discounting permanent faults must not disarm the systemic check.

    Same zero-import run as the test above, but one of the failures is a
    transport error rather than a denial. A transport error *can* be an
    outage, so the run is still systemic and still fails the job — and
    the transport error, not the incidental denial next to it, is what
    lands on the cause chain for triage.
    """
    denied = 2
    total = denied + 1
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-mixed-systemic")

    _seed_n_branch_editions(mock_discovery, count=total)
    service = _build_service(db_session, http_client, MockObjectStore(), {})

    async def _denials_then_a_transport_error(
        *, ltd_edition: LtdEdition, **kwargs: object
    ) -> None:
        if ltd_edition.ltd_id > denied:
            raise httpx2.ConnectError("LTD is unreachable")
        raise LtdSourceAccessDeniedError(
            bucket="lsst-the-docs",
            key=f"pipelines/builds/{200 + ltd_edition.ltd_id}/index.html",
            operation="GetObject",
        )

    monkeypatch.setattr(
        service, "sync_edition", _denials_then_a_transport_error
    )

    with pytest.raises(KeeperSyncSystemicFailureError) as exc_info:
        await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert isinstance(exc_info.value.__cause__, httpx2.ConnectError)
    # The count is of everything that failed, not just the systemic
    # evidence — nothing was imported either way.
    assert exc_info.value.consecutive_failures == total


@pytest.mark.asyncio
async def test_sync_project_systemic_message_caps_the_slug_list(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The end-of-run raise names a bounded number of edition slugs.

    ``str(exc)`` lands verbatim in ``queue_jobs.errors['message']`` and
    in the Sentry issue title, so an all-failed documenteer run (279
    editions) must not write the whole slug list into either. The
    exception's attributes still carry every slug.
    """
    total = MAX_REPORTED_EDITION_SLUGS + 5
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-systemic-message")

    _seed_n_branch_editions(mock_discovery, count=total)
    service = _build_service(db_session, http_client, MockObjectStore(), {})

    async def _always_raises(
        *, ltd_edition: LtdEdition, **kwargs: object
    ) -> None:
        msg = "The object store credentials expired"
        raise RuntimeError(msg)

    monkeypatch.setattr(service, "sync_edition", _always_raises)

    with pytest.raises(KeeperSyncSystemicFailureError) as exc_info:
        await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    rendered = str(exc_info.value)
    assert f"u-jsick-feat-{MAX_REPORTED_EDITION_SLUGS}" in rendered
    assert f"u-jsick-feat-{MAX_REPORTED_EDITION_SLUGS + 1}" not in rendered
    assert "+5 more" in rendered
    assert len(rendered) < 1000
    # The exact count is preserved even though the list is not.
    assert f"all {total} attempted editions failed" in rendered
    assert len(exc_info.value.failed_ltd_edition_slugs) == total


@pytest.mark.asyncio
async def test_sync_project_isolates_a_failing_edition(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """One raising edition costs one edition, not the rest of the project.

    Three LTD editions where the middle one's build raises: the outer
    two still sync end-to-end and the result reports exactly one
    failure carrying the LTD edition's slug and id. Without the
    per-edition boundary the exception would abandon edition 3
    entirely — the roundtable-dev documenteer case, where LTD build 33
    is permanently unreadable and stalls 76 readable releases behind
    it.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-isolate")

    _seed_three_editions(mock_discovery, middle_uploaded=False)
    object_store = MockObjectStore()
    service = _build_service(
        db_session,
        http_client,
        object_store,
        dict(_THREE_EDITION_SOURCE_OBJECTS),
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    outcome_slugs = [o.docverse_slug for o in result.edition_outcomes]
    assert outcome_slugs == ["__main", "u-jsick-other"]
    assert len(result.edition_failures) == 1
    failure = result.edition_failures[0]
    assert failure.ltd_edition_slug == "u-jsick-feature"
    assert failure.ltd_edition_id == 2
    assert failure.error_type == "RuntimeError"
    assert "uploaded=False" in failure.error_message

    # The edition *after* the failure really was imported, not just
    # reported: its build content landed in the destination store.
    stored = {obj.data for obj in object_store.objects.values()}
    assert b"<html>main</html>" in stored
    assert b"<html>last</html>" in stored


@pytest.mark.asyncio
async def test_sync_project_captures_edition_failure_to_sentry(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each isolated per-edition failure is reported to Sentry.

    Swallowing the exception must not swallow the alert: the boundary
    reports every failure through ``sentry_sdk.capture_exception`` so
    an operator still sees the LTD build that could not be read.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-isolate-sentry")

    _seed_three_editions(mock_discovery, middle_uploaded=False)
    object_store = MockObjectStore()
    service = _build_service(
        db_session,
        http_client,
        object_store,
        dict(_THREE_EDITION_SOURCE_OBJECTS),
    )

    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert len(result.edition_failures) == 1
    assert len(captured) == 1
    assert isinstance(captured[0], RuntimeError)


@pytest.mark.asyncio
async def test_sync_project_reports_no_failures_when_all_editions_succeed(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """The all-green project is unchanged: every outcome, no failures."""
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-isolate-green")

    _seed_three_editions(mock_discovery)
    object_store = MockObjectStore()
    service = _build_service(
        db_session,
        http_client,
        object_store,
        dict(_THREE_EDITION_SOURCE_OBJECTS),
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert [o.docverse_slug for o in result.edition_outcomes] == [
        "__main",
        "u-jsick-feature",
        "u-jsick-other",
    ]
    assert result.edition_failures == ()


def _flaky_copy(
    failures: dict[str, list[BaseException]],
    calls: list[tuple[str, str]],
) -> Callable[[CopyCallable], CopyCallable]:
    """Wrap a copy callable so chosen build copies fail first.

    ``failures`` maps an LTD build prefix (no trailing slash) to the
    exceptions its next copies raise, one per call and in order; once
    a prefix's queue is empty its copies run for real. Every call is
    appended to ``calls`` as ``(source_prefix, dest_prefix)``.
    """

    def wrap(copy: CopyCallable) -> CopyCallable:
        async def flaky(
            source_prefix: str, dest_prefix: str, tally: CopyTally
        ) -> CopyResult:
            calls.append((source_prefix, dest_prefix))
            queued = failures.get(source_prefix.rstrip("/"))
            if queued:
                raise queued.pop(0)
            return await copy(source_prefix, dest_prefix, tally)

        return flaky

    return wrap


def _record_copy_retry_sleeps(
    monkeypatch: pytest.MonkeyPatch, session: AsyncSession
) -> list[tuple[float, bool]]:
    """Stub the service's copy-retry wait and record each one.

    Each entry is ``(delay, in_transaction)``: the second half pins that
    the wait never holds a database transaction open.
    """
    sleeps: list[tuple[float, bool]] = []

    async def _fake_sleep(delay: float) -> None:
        sleeps.append((delay, session.in_transaction()))

    monkeypatch.setattr(service_module, "_sleep", _fake_sleep)
    return sleeps


def _copy_retry_logs(
    logs: Sequence[MutableMapping[str, Any]],
) -> list[MutableMapping[str, Any]]:
    """Pick the build-level copy-retry warnings out of captured logs."""
    return [
        entry
        for entry in logs
        if entry["event"] == "Retrying build copy after transport error"
    ]


@pytest.mark.asyncio
async def test_sync_build_reruns_copy_once_after_transport_failure(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A copy that dies on an R2 connect timeout is re-run, and lands.

    The 2026-09-22 ``sqr-`` campaign lost 38 of 208 jobs to a ~40 s R2
    connect outage that outlasted every per-object retry. The copy is
    content-hashed and idempotent and holds no transaction, so
    ``sync_build`` waits the configured delay and runs it once more into
    the same placeholder build rather than failing the edition.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-copy-retry")

    _seed_ltd(mock_discovery)
    calls: list[tuple[str, str]] = []
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {"pipelines/builds/42/index.html": b"<html>v1</html>"},
        wrap_copy=_flaky_copy(
            {"pipelines/builds/42": [httpx2.ConnectTimeout("")]}, calls
        ),
        copy_retry_delay_seconds=7.0,
    )
    sleeps = _record_copy_retry_sleeps(monkeypatch, db_session)

    with structlog.testing.capture_logs() as logs:
        result = await service.sync_project(
            org_id=org_id, ltd_slug="pipelines"
        )

    assert result.edition_failures == ()
    outcome = result.edition_outcomes[0].build_outcome
    assert outcome is not None
    assert outcome.short_circuited is False
    assert outcome.object_count == 1
    # Both runs copied into the one placeholder build.
    assert len(calls) == 2
    assert calls[0] == calls[1]
    assert sleeps == [(7.0, False)]
    retries = _copy_retry_logs(logs)
    assert len(retries) == 1
    assert retries[0]["log_level"] == "warning"
    assert retries[0]["error_type"] == "ConnectTimeout"
    assert retries[0]["retry_delay"] == 7.0


@pytest.mark.asyncio
async def test_sync_build_propagates_second_copy_transport_failure(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The copy is re-run once, not until it succeeds.

    A second transport failure fails the edition exactly as a first one
    used to: ``sync_project``'s per-edition boundary records it and
    reports the *second* exception, unchained from the first, while the
    editions either side still sync.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-copy-retry-twice")

    _seed_three_editions(mock_discovery)
    first = httpx2.ConnectTimeout("first")
    second = httpx2.ConnectTimeout("second")
    calls: list[tuple[str, str]] = []
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        dict(_THREE_EDITION_SOURCE_OBJECTS),
        wrap_copy=_flaky_copy({"pipelines/builds/43": [first, second]}, calls),
        copy_retry_delay_seconds=7.0,
    )
    sleeps = _record_copy_retry_sleeps(monkeypatch, db_session)
    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    middle_calls = [c for c in calls if c[0].startswith("pipelines/builds/43")]
    assert len(middle_calls) == 2
    assert sleeps == [(7.0, False)]
    assert [o.docverse_slug for o in result.edition_outcomes] == [
        "__main",
        "u-jsick-other",
    ]
    assert len(result.edition_failures) == 1
    failure = result.edition_failures[0]
    assert failure.ltd_edition_slug == "u-jsick-feature"
    assert failure.error_type == "ConnectTimeout"
    assert len(captured) == 1
    assert captured[0] is second
    assert second.__context__ is None


@pytest.mark.asyncio
async def test_sync_build_does_not_rerun_copy_after_access_denied(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A non-transport copy failure fails the edition on the first try.

    An LTD ``AccessDenied`` is permanent, so re-running the copy would
    only spend the retry delay on a certain second failure.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-copy-retry-denied")

    _seed_three_editions(mock_discovery)
    calls: list[tuple[str, str]] = []
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        dict(_THREE_EDITION_SOURCE_OBJECTS),
        wrap_copy=_flaky_copy(
            {
                "pipelines/builds/43": [
                    LtdSourceAccessDeniedError(
                        bucket="lsst-the-docs",
                        key="pipelines/builds/43/index.html",
                        operation="GetObject",
                    )
                ]
            },
            calls,
        ),
        copy_retry_delay_seconds=7.0,
    )
    sleeps = _record_copy_retry_sleeps(monkeypatch, db_session)

    with structlog.testing.capture_logs() as logs:
        result = await service.sync_project(
            org_id=org_id, ltd_slug="pipelines"
        )

    middle_calls = [c for c in calls if c[0].startswith("pipelines/builds/43")]
    assert len(middle_calls) == 1
    assert sleeps == []
    assert _copy_retry_logs(logs) == []
    assert len(result.edition_failures) == 1
    assert result.edition_failures[0].error_type == (
        "LtdSourceAccessDeniedError"
    )


@pytest.mark.asyncio
async def test_sync_build_reruns_copy_when_transport_error_is_the_cause(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A transport error chained as a failure's cause is still retried.

    The copier re-raises a failing object's exception with its chain
    intact, so a wrapper raised ``from`` a connect timeout carries the
    same "try again later" signal as the timeout itself. The warning
    names the transport error, not the wrapper.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-copy-retry-cause")

    _seed_ltd(mock_discovery)
    wrapper = RuntimeError("upload failed")
    wrapper.__cause__ = httpx2.ConnectTimeout("")
    calls: list[tuple[str, str]] = []
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {"pipelines/builds/42/index.html": b"<html>v1</html>"},
        wrap_copy=_flaky_copy({"pipelines/builds/42": [wrapper]}, calls),
        copy_retry_delay_seconds=7.0,
    )
    sleeps = _record_copy_retry_sleeps(monkeypatch, db_session)

    with structlog.testing.capture_logs() as logs:
        result = await service.sync_project(
            org_id=org_id, ltd_slug="pipelines"
        )

    assert result.edition_failures == ()
    assert len(calls) == 2
    assert sleeps == [(7.0, False)]
    retries = _copy_retry_logs(logs)
    assert len(retries) == 1
    assert retries[0]["error_type"] == "ConnectTimeout"


_LTD_ENDPOINT = "https://lsst-the-docs.s3.amazonaws.com/"


class _FlakyDownloadLtdSource(_FakeLtdSource):
    """In-memory LTD source whose chosen downloads fail.

    ``outcomes`` maps a key to what its successive ``download_object``
    calls do, in order: an exception is raised, ``None`` returns the
    bytes. Once a key's queue is empty its downloads succeed. keeper-sync
    downloads every object once to hash the build's manifest before it
    copies, so a key's first entry is the hash, its second the copy's
    first pass, and its third the build-level re-run. Every call is
    appended to ``downloads``.
    """

    def __init__(
        self,
        objects: dict[str, bytes],
        *,
        outcomes: dict[str, list[BaseException | None]],
    ) -> None:
        super().__init__(objects)
        self._outcomes = outcomes
        self.downloads: list[str] = []

    async def download_object(self, *, key: str) -> bytes:
        self.downloads.append(key)
        queued = self._outcomes.get(key)
        if queued:
            outcome = queued.pop(0)
            if outcome is not None:
                raise outcome
        return await super().download_object(key=key)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        ReadTimeoutError(endpoint_url=_LTD_ENDPOINT),
        EndpointConnectionError(endpoint_url=_LTD_ENDPOINT),
        ConnectionClosedError(endpoint_url=_LTD_ENDPOINT),
    ],
    ids=lambda error: type(error).__name__,
)
async def test_sync_build_reruns_copy_after_ltd_download_transport_failure(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
) -> None:
    """A copy that loses the LTD bucket mid-download is re-run, and lands.

    Every copy reads LTD through aiobotocore as well as writing R2
    through HTTPX2, and a re-run is as safe on one end as the other. So a
    botocore transport error from the LTD download earns the same one
    re-run, after the same wait, as an R2 connect timeout does.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-copy-retry-ltd")

    _seed_ltd(mock_discovery)
    key = "pipelines/builds/42/index.html"
    source = _FlakyDownloadLtdSource(
        {key: b"<html>v1</html>"}, outcomes={key: [None, error]}
    )
    calls: list[tuple[str, str]] = []
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {},
        source=source,
        wrap_copy=_flaky_copy({}, calls),
        copy_retry_delay_seconds=7.0,
    )
    sleeps = _record_copy_retry_sleeps(monkeypatch, db_session)

    with structlog.testing.capture_logs() as logs:
        result = await service.sync_project(
            org_id=org_id, ltd_slug="pipelines"
        )

    assert result.edition_failures == ()
    outcome = result.edition_outcomes[0].build_outcome
    assert outcome is not None
    assert outcome.short_circuited is False
    assert outcome.object_count == 1
    # Hash, failed first pass, re-run.
    assert source.downloads == [key, key, key]
    assert len(calls) == 2
    assert calls[0] == calls[1]
    assert sleeps == [(7.0, False)]
    retries = _copy_retry_logs(logs)
    assert len(retries) == 1
    assert retries[0]["log_level"] == "warning"
    assert retries[0]["error_type"] == type(error).__name__
    assert retries[0]["error"] == repr(error)
    assert retries[0]["retry_delay"] == 7.0


def _slow_down() -> ClientError:
    """Build the error botocore raises for an S3 ``503 SlowDown``."""
    return ClientError(
        {
            "Error": {"Code": "SlowDown", "Message": "Please reduce"},
            "ResponseMetadata": {"HTTPStatusCode": 503},
        },
        "GetObject",
    )


@pytest.mark.asyncio
async def test_sync_build_does_not_rerun_copy_after_ltd_client_error(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """S3 throttling the LTD download fails the edition on the first try.

    A botocore ``ClientError`` is S3 answering, not S3 unreachable. Like
    an R2 upload that kept getting ``429``/``5xx``, it is left to the
    next sync rather than re-run, even though ``SlowDown`` is transient.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-copy-retry-slowdown")

    _seed_three_editions(mock_discovery)
    key = "pipelines/builds/43/index.html"
    throttled = _slow_down()
    source = _FlakyDownloadLtdSource(
        dict(_THREE_EDITION_SOURCE_OBJECTS), outcomes={key: [None, throttled]}
    )
    calls: list[tuple[str, str]] = []
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {},
        source=source,
        wrap_copy=_flaky_copy({}, calls),
        copy_retry_delay_seconds=7.0,
    )
    sleeps = _record_copy_retry_sleeps(monkeypatch, db_session)
    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)

    with structlog.testing.capture_logs() as logs:
        result = await service.sync_project(
            org_id=org_id, ltd_slug="pipelines"
        )

    middle_calls = [c for c in calls if c[0].startswith("pipelines/builds/43")]
    assert len(middle_calls) == 1
    assert source.downloads.count(key) == 2
    assert sleeps == []
    assert _copy_retry_logs(logs) == []
    assert [o.docverse_slug for o in result.edition_outcomes] == [
        "__main",
        "u-jsick-other",
    ]
    assert len(result.edition_failures) == 1
    assert result.edition_failures[0].error_type == "ClientError"
    assert captured == [throttled]


def test_retryable_transport_error_recognizes_a_botocore_transport_error() -> (
    None
):
    """An LTD download that timed out is as retryable as an R2 upload.

    Every copy reads the LTD bucket through aiobotocore as well as
    writing R2 through HTTPX2, so a botocore transport error is the
    source-side leaf the build-level retry has to recognize.
    """
    error = ReadTimeoutError(endpoint_url=_LTD_ENDPOINT)

    assert _retryable_transport_error(error) is error


def test_retryable_transport_error_follows_a_botocore_cause() -> None:
    """A wrapper raised ``from`` a botocore transport error is retryable."""
    cause = EndpointConnectionError(endpoint_url=_LTD_ENDPOINT)
    wrapper = RuntimeError("download failed")
    wrapper.__cause__ = cause

    assert _retryable_transport_error(wrapper) is cause


def test_retryable_transport_error_ignores_a_botocore_context() -> None:
    """A botocore error reached only through ``__context__`` is not retried.

    An exception raised while *handling* a dropped LTD connection says
    nothing about whether a re-run can succeed, so the implicit context
    link is not followed for botocore errors any more than for HTTPX2.
    """
    handled = ConnectionClosedError(endpoint_url=_LTD_ENDPOINT)
    raised = RuntimeError("bug in the error handler")
    raised.__context__ = handled

    assert raised.__cause__ is None
    assert _retryable_transport_error(raised) is None


def test_retryable_transport_error_ignores_a_botocore_client_error() -> None:
    """S3 answering with an error, even a throttle, is not transport."""
    assert _retryable_transport_error(_slow_down()) is None


def _record_copy_reports() -> tuple[
    list[BuildCopyReport], BuildCopiedCallback
]:
    """Return a list and an ``on_build_copied`` hook that appends to it."""
    reports: list[BuildCopyReport] = []

    async def _record(report: BuildCopyReport) -> None:
        reports.append(report)

    return reports, _record


def _forbidden() -> httpx2.HTTPStatusError:
    """Build the error ``raise_for_status`` gives for an R2 ``403``."""
    request = httpx2.Request("PUT", "https://r2.example/index.html")
    return httpx2.HTTPStatusError(
        "403 Forbidden",
        request=request,
        response=httpx2.Response(403, request=request),
    )


@pytest.mark.asyncio
async def test_sync_build_reports_the_copy_and_its_retried_objects(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A copied build is reported once, with the uploads that needed retries.

    The report is what the keeper-sync worker publishes as a
    ``BuildContentCopiedEvent``; an upload that landed on its second
    attempt shows in it even though the copy itself never failed.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-copy-report")

    _seed_ltd(mock_discovery)
    reports, on_build_copied = _record_copy_reports()
    body = b"<html>v1</html>"
    service = _build_service(
        db_session,
        http_client,
        ScriptedUploadStore({"index.html": [2]}),
        {"pipelines/builds/42/index.html": body},
        on_build_copied=on_build_copied,
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert len(reports) == 1
    report = reports[0]
    assert report.project_slug == "pipelines"
    assert report.object_count == 1
    assert report.total_size_bytes == len(body)
    assert report.peak_concurrent_copies == 1
    assert report.retried_object_count == 1
    assert report.exhausted_object_count == 0
    assert report.build_retry_used is False
    assert report.succeeded is True
    assert report.duration_seconds >= 0


@pytest.mark.asyncio
async def test_sync_build_reports_a_rerun_copy_as_one_copy(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A copy the build-level retry recovered is still one report.

    It says the retry was used and keeps the first pass's exhausted
    upload — that object is the outage the retry rode out. The copy is
    a rebuild of an edition Docverse already mirrors, so it measures a
    lag too, and the re-run falls inside it.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-copy-report-rerun")

    _seed_ltd(mock_discovery)
    source_objects = {"pipelines/builds/42/index.html": b"<html>v1</html>"}
    reports, on_build_copied = _record_copy_reports()
    service = _build_service(
        db_session,
        http_client,
        # The first import's upload lands; the rebuild's first pass fails.
        ScriptedUploadStore({"index.html": [1, httpx2.ConnectTimeout("")]}),
        source_objects,
        copy_retry_delay_seconds=7.0,
        on_build_copied=on_build_copied,
    )
    _record_copy_retry_sleeps(monkeypatch, db_session)
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    _rebuild_ltd_main(
        mock_discovery,
        source_objects,
        date_rebuilt=datetime.now(tz=UTC) - timedelta(minutes=1),
    )
    reports.clear()

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert result.edition_failures == ()
    assert len(reports) == 1
    report = reports[0]
    assert report.build_retry_used is True
    assert report.succeeded is True
    assert report.exhausted_object_count == 1
    assert report.object_count == 1
    # The re-run falls inside the lag, measured when the copy finally
    # ended rather than when its first pass failed.
    assert report.ltd_lag_seconds is not None
    assert report.ltd_lag_seconds >= report.duration_seconds


@pytest.mark.asyncio
async def test_sync_build_reports_a_copy_that_failed_both_passes(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A copy that outlasts the build-level retry is reported as failed.

    Each pass's exhausted upload is counted, and the report goes out
    before the failure reaches ``sync_edition``'s accounting — here the
    project's only edition, so the sync then fails as a whole. The copy
    is a rebuild of an edition Docverse already mirrors, so the report
    still measures how far behind LTD it gave up.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-copy-report-failed")

    _seed_ltd(mock_discovery)
    source_objects = {"pipelines/builds/42/index.html": b"<html>v1</html>"}
    reports, on_build_copied = _record_copy_reports()
    service = _build_service(
        db_session,
        http_client,
        ScriptedUploadStore(
            {
                # The first import's upload lands; both of the rebuild's
                # passes fail.
                "index.html": [
                    1,
                    httpx2.ConnectTimeout("first"),
                    httpx2.ConnectTimeout("second"),
                ]
            }
        ),
        source_objects,
        copy_retry_delay_seconds=7.0,
        on_build_copied=on_build_copied,
    )
    _record_copy_retry_sleeps(monkeypatch, db_session)
    monkeypatch.setattr(sentry_sdk, "capture_exception", lambda _exc: None)
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    _rebuild_ltd_main(
        mock_discovery,
        source_objects,
        date_rebuilt=datetime.now(tz=UTC) - timedelta(minutes=1),
    )
    reports.clear()

    with pytest.raises(KeeperSyncSystemicFailureError):
        await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert len(reports) == 1
    report = reports[0]
    assert report.succeeded is False
    assert report.build_retry_used is True
    assert report.exhausted_object_count == 2
    assert report.object_count == 0
    # A failed copy still says how far behind LTD it gave up.
    assert report.ltd_lag_seconds is not None
    assert report.ltd_lag_seconds >= report.duration_seconds


@pytest.mark.asyncio
async def test_sync_build_reports_a_copy_that_failed_without_a_rerun(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A non-transport copy failure is reported once, with no retry used.

    A ``403`` from R2 ends the copy on its first attempt, so nothing ran
    out of budget and the build-level retry never fired.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-copy-report-403")

    _seed_ltd(mock_discovery)
    reports, on_build_copied = _record_copy_reports()
    service = _build_service(
        db_session,
        http_client,
        ScriptedUploadStore({"index.html": [_forbidden()]}),
        {"pipelines/builds/42/index.html": b"<html>v1</html>"},
        on_build_copied=on_build_copied,
    )
    sleeps = _record_copy_retry_sleeps(monkeypatch, db_session)
    monkeypatch.setattr(sentry_sdk, "capture_exception", lambda _exc: None)

    with pytest.raises(KeeperSyncSystemicFailureError):
        await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert sleeps == []
    assert len(reports) == 1
    report = reports[0]
    assert report.succeeded is False
    assert report.build_retry_used is False
    assert report.exhausted_object_count == 0


@pytest.mark.asyncio
async def test_sync_build_reports_the_excluded_keys_it_left_behind(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """The report counts the cache keys the copy skipped (PRD #853).

    Sphinx's ``.doctrees/`` pickles and ``.buildinfo`` that LTD
    published beside the HTML never reach the destination, and the
    report says how many were left behind.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-copy-report-excluded")

    _seed_ltd(mock_discovery)
    reports, on_build_copied = _record_copy_reports()
    body = b"<html>v1</html>"
    object_store = MockObjectStore()
    service = _build_service(
        db_session,
        http_client,
        object_store,
        {
            "pipelines/builds/42/index.html": body,
            "pipelines/builds/42/.doctrees": b"",
            "pipelines/builds/42/.doctrees/environment.pickle": b"pickle",
            "pipelines/builds/42/.doctrees/index.doctree": b"doctree",
            "pipelines/builds/42/.buildinfo": b"# Sphinx build info",
        },
        on_build_copied=on_build_copied,
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert len(reports) == 1
    report = reports[0]
    assert report.excluded_object_count == 3
    assert report.object_count == 1
    assert report.total_size_bytes == len(body)
    assert [key.rsplit("/", 1)[-1] for key in object_store.objects] == [
        "index.html"
    ]


@pytest.mark.asyncio
async def test_sync_build_reports_no_excluded_count_before_listing(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A copy that failed before listing its source counts nothing.

    The excluded count is a fact about the listing, so a pass that never
    got one reports ``None`` rather than a zero it never measured.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-copy-report-unlisted")

    _seed_ltd(mock_discovery)
    reports, on_build_copied = _record_copy_reports()
    calls: list[tuple[str, str]] = []
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {"pipelines/builds/42/index.html": b"<html>v1</html>"},
        wrap_copy=_flaky_copy(
            {"pipelines/builds/42": [RuntimeError("before listing")]}, calls
        ),
        on_build_copied=on_build_copied,
    )
    monkeypatch.setattr(sentry_sdk, "capture_exception", lambda _exc: None)

    with pytest.raises(KeeperSyncSystemicFailureError):
        await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert len(reports) == 1
    assert reports[0].succeeded is False
    assert reports[0].excluded_object_count is None


@pytest.mark.asyncio
async def test_sync_build_isolates_a_raising_copy_report_hook(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A metrics hook that raises cannot fail the build it reports on.

    The report is a side channel: the copy already landed, so the hook's
    error goes to Sentry and the log, and the sync carries on.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-copy-report-raises")

    _seed_ltd(mock_discovery)
    hook_error = RuntimeError("metrics are down")

    async def _raising_hook(report: BuildCopyReport) -> None:
        raise hook_error

    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {"pipelines/builds/42/index.html": b"<html>v1</html>"},
        on_build_copied=_raising_hook,
    )
    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)

    with structlog.testing.capture_logs() as logs:
        result = await service.sync_project(
            org_id=org_id, ltd_slug="pipelines"
        )

    assert result.edition_failures == ()
    outcome = result.edition_outcomes[0].build_outcome
    assert outcome is not None
    assert outcome.short_circuited is False
    assert captured == [hook_error]
    assert any(
        entry["event"] == "on_build_copied callback raised; continuing"
        for entry in logs
    )


def test_measure_ltd_lag_seconds_reports_none_when_incomparable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An incomparable ``date_rebuilt`` costs the report only its lag.

    ``LtdEdition`` reads a naive LTD timestamp as UTC, so an LTD response
    cannot hand the copy one; the guard is for whatever else may supply
    ``ltd_date_rebuilt`` (a future caller, a fixture). The lag is a
    metrics-only calculation: its error goes to Sentry and the log, and
    the caller gets no lag rather than an exception.
    """
    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)
    naive = datetime.now(tz=UTC).replace(tzinfo=None)

    with structlog.testing.capture_logs() as logs:
        lag = _measure_ltd_lag_seconds(naive, logger=structlog.get_logger())

    assert lag is None
    assert [type(exc) for exc in captured] == [TypeError]
    assert any(
        entry["event"] == "Could not measure LTD sync lag; reporting none"
        and entry["log_level"] == "error"
        for entry in logs
    )


@pytest.mark.asyncio
async def test_failed_copy_report_error_cannot_replace_the_copy_error(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An error while reporting a failed copy leaves the copy's error in place.

    The failure report goes out while the copy's exception is being
    handled, so anything the report raised there would reach
    ``sync_edition``'s failure accounting in the copy's place. Here the
    lag measurement raises while the report is being built: the report
    is dropped with its error sent to Sentry and the log, and the copy's
    ``403`` is still what fails the edition.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-copy-report-broken")

    _seed_ltd(mock_discovery)
    source_objects = {"pipelines/builds/42/index.html": b"<html>v1</html>"}
    reports, on_build_copied = _record_copy_reports()
    forbidden = _forbidden()
    service = _build_service(
        db_session,
        http_client,
        # The first import's upload lands; the rebuild's is refused.
        ScriptedUploadStore({"index.html": [1, forbidden]}),
        source_objects,
        on_build_copied=on_build_copied,
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    _rebuild_ltd_main(
        mock_discovery,
        source_objects,
        date_rebuilt=datetime.now(tz=UTC) - timedelta(minutes=1),
    )
    reports.clear()
    report_error = RuntimeError("the clock is broken")

    def _broken_lag(
        ltd_date_rebuilt: datetime | None,
        *,
        logger: structlog.stdlib.BoundLogger,
    ) -> float | None:
        raise report_error

    monkeypatch.setattr(
        service_module, "_measure_ltd_lag_seconds", _broken_lag
    )
    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)

    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(KeeperSyncSystemicFailureError) as exc_info,
    ):
        await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert exc_info.value.__cause__ is forbidden
    assert reports == []
    assert report_error in captured
    assert any(
        entry["event"] == "on_build_copied callback raised; continuing"
        for entry in logs
    )


@pytest.mark.asyncio
async def test_sync_edition_short_circuits_when_tombstoned(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A ``manual_delete`` tombstone short-circuits ``sync_edition``.

    An operator's delete is a permanent veto (PRD #830): even after LTD
    rebuilds the edition, the build copy must not run, the build store
    must not be touched, and ``date_last_synced`` on the tombstoned
    state row must remain untouched (proves ``_ensure_edition`` / state
    ``upsert`` were skipped). Only a lifecycle tombstone is re-judged on
    a rebuild; see the "Lifecycle tombstone re-evaluation" tests.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-tomb-edition")

    _seed_ltd(mock_discovery)
    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>v1</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    # First sync imports the edition + build normally.
    first = await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    assert first.edition_outcomes
    # A genuine sync is not short-circuited — the flag is the signal
    # ``sync_project`` uses to decide whether the edition did any work.
    assert first.edition_outcomes[0].short_circuited is False
    keys_after_first = set(object_store.objects.keys())
    assert keys_after_first

    state_store = KeeperSyncStateStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    tombstone_service = KeeperSyncTombstoneService(
        session=db_session,
        state_store=state_store,
        logger=structlog.get_logger("test"),
    )

    # Tombstone the edition state row + snapshot ``date_last_synced``
    # so the post-sync assertion can prove the upsert was skipped.
    async with db_session.begin():
        await tombstone_service.record(
            org_id=org_id,
            resource_type=ResourceType.edition,
            ltd_id=1,
            reason=TombstoneReason.manual_delete,
        )
        state_before = await state_store.get(
            org_id=org_id,
            resource_type=ResourceType.edition,
            ltd_id=1,
            include_tombstoned=True,
        )
    assert state_before is not None
    assert state_before.date_tombstoned is not None
    date_last_synced_before = state_before.date_last_synced

    # LTD pretends a fresh build arrived — without the short-circuit
    # the sync would copy bucket content into Docverse.
    edition_v2 = _load("edition_main_git_refs.json")
    edition_v2["date_rebuilt"] = "2026-05-04T12:00:00.000000+00:00"
    edition_v2["build_url"] = f"{LTD_BASE}/builds/43"
    build_v2 = _load("build.json")
    build_v2["self_url"] = f"{LTD_BASE}/builds/43"
    build_v2["bucket_root_dir"] = "pipelines/builds/43"
    mock_discovery.reset()
    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200, json={"editions": [f"{LTD_BASE}/editions/1"]}
        )
    )
    mock_discovery.get(f"{LTD_BASE}/editions/1").mock(
        return_value=httpx.Response(200, json=edition_v2)
    )
    builds_43_route = mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=build_v2)
    )

    source_objects_v2 = {
        "pipelines/builds/43/index.html": b"<html>v2</html>",
    }
    # Wired with the tombstone service, so the visit *could* re-judge a
    # lifecycle tombstone; a manual one is never re-judged.
    service = _build_service(
        db_session,
        http_client,
        object_store,
        source_objects_v2,
        tombstone_service=tombstone_service,
    )
    with structlog.testing.capture_logs() as logs:
        result = await service.sync_project(
            org_id=org_id, ltd_slug="pipelines"
        )

    # The edition outcome is present but carries no build_outcome — the
    # short-circuit fired before ``sync_build`` had a chance to run.
    assert len(result.edition_outcomes) == 1
    outcome = result.edition_outcomes[0]
    assert outcome.docverse_slug == "__main"
    assert outcome.build_outcome is None
    # Flagged short-circuited so ``sync_project`` keeps it out of its
    # consecutive-failure accounting: nothing here proves LTD is up.
    assert outcome.short_circuited is True
    assert outcome.tombstone_verdict is None
    assert result.tombstones_cleared == 0
    assert result.tombstones_kept == 0
    assert not [
        log
        for log in logs
        if str(log["event"]).startswith("Lifecycle tombstone")
    ]

    # No new bytes landed in the destination object store, and the
    # build endpoint was never fetched — short-circuit fired before
    # any sync_build work could begin.
    assert set(object_store.objects.keys()) == keys_after_first
    assert builds_43_route.call_count == 0

    # The tombstoned state row is unchanged — no upsert ran inside
    # the short-circuited sync_edition.
    async with db_session.begin():
        state_after = await state_store.get(
            org_id=org_id,
            resource_type=ResourceType.edition,
            ltd_id=1,
            include_tombstoned=True,
        )
    assert state_after is not None
    assert state_after.date_tombstoned is not None
    assert state_after.date_last_synced == date_last_synced_before


@pytest.mark.asyncio
async def test_sync_project_short_circuits_when_tombstoned(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A tombstoned project state row short-circuits ``sync_project``.

    The LTD product fetch must not run and ``edition_outcomes`` must
    be empty.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-tomb-project")

    _seed_ltd(mock_discovery)
    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>v1</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    # First sync imports the project + writes the project state row.
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    state_store = KeeperSyncStateStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    tombstone_service = KeeperSyncTombstoneService(
        session=db_session,
        state_store=state_store,
        logger=structlog.get_logger("test"),
    )
    async with db_session.begin():
        await tombstone_service.record(
            org_id=org_id,
            resource_type=ResourceType.project,
            ltd_slug="pipelines",
            reason=TombstoneReason.manual_delete,
        )

    # Clear LTD call stats — the short-circuit must issue zero LTD
    # calls, so any post-tombstone delta would indicate the sync
    # still walked LTD. ``reset()`` keeps the routes registered so a
    # missed short-circuit still returns the stubbed responses (no
    # passthrough surprises) while the call counter remains pinnable.
    mock_discovery.reset()

    service = _build_service(
        db_session, http_client, object_store, source_objects
    )
    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert result.edition_outcomes == []
    assert mock_discovery.calls.call_count == 0


@pytest.mark.asyncio
async def test_sync_edition_does_not_crash_on_soft_deleted_tombstoned_row(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
) -> None:
    """A rebuilt ``lifecycle_delete`` draft is revived in place, no crash.

    ``uq_editions_project_lower_slug`` ignores ``date_deleted``, so a
    soft-deleted edition keeps its slug, and re-importing it used to
    raise "create_internal lost ON CONFLICT race" — which is why a
    tombstone once had to short-circuit every visit. A lifecycle
    tombstone is now judged again once LTD rebuilds the edition (PRD
    #830): a draft reaped by ``draft_inactivity`` and then rebuilt inside
    the inactivity window, on a branch that still exists, has its
    tombstone cleared and its soft-deleted row revived with the same id,
    pointed at the rebuilt build, in one visit.
    """
    now = datetime.now(tz=UTC)
    scenario = await _start_review_scenario(
        db_session,
        http_client,
        mock_discovery,
        mock_github,
        org_slug="ks-tomb-soft-deleted",
        first_draft=_review_draft_payload(
            date_rebuilt=now - timedelta(days=5)
        ),
        live_branches=["main", "u/jsick/feature"],
    )
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        imported = await edition_store.get_by_slug(
            project_id=scenario.project_id, slug=_REVIEW_DRAFT_SLUG
        )
        assert imported is not None
        assert await edition_store.soft_delete(
            org_id=scenario.org_id,
            project_id=scenario.project_id,
            slug=_REVIEW_DRAFT_SLUG,
            reason=TombstoneReason.lifecycle_delete,
            note="draft_inactivity",
        )
    reaped = await _draft_state(db_session, org_id=scenario.org_id)
    assert reaped.tombstone_reason == TombstoneReason.lifecycle_delete.value
    rebuilt_build = _rebuild_review_draft(
        mock_discovery, date_rebuilt=now - timedelta(days=1)
    )

    # Without the revive this raised "lost ON CONFLICT race".
    result = await scenario.service.sync_project(
        org_id=scenario.org_id, ltd_slug="pipelines"
    )

    assert result.edition_failures == ()
    outcome = _draft_outcome(result)
    assert outcome.tombstone_verdict is TombstoneVerdict.cleared
    assert outcome.restored is True
    assert outcome.docverse_edition_id == imported.id
    assert outcome.build_outcome is not None
    assert outcome.build_outcome.short_circuited is False
    assert outcome.build_outcome.docverse_build_id != imported.current_build_id
    assert rebuilt_build.called
    assert (result.tombstones_cleared, result.tombstones_kept) == (1, 0)
    async with db_session.begin():
        revived = await edition_store.get_by_slug(
            project_id=scenario.project_id, slug=_REVIEW_DRAFT_SLUG
        )
    assert revived is not None
    assert revived.id == imported.id
    assert revived.delete_reason is None
    assert revived.current_build_id == outcome.build_outcome.docverse_build_id
    state = await _draft_state(db_session, org_id=scenario.org_id)
    assert state.date_tombstoned is None
    assert state.tombstone_reason is None
    assert state.docverse_id == imported.id


# ---------------------------------------------------------------------------
# Proactive lifecycle evaluation (PRD #332 / DM-54914) — sync_project
# pre-filters LTD editions that ``draft_inactivity`` or ``ref_deleted``
# would immediately tombstone, so the migration does not spend bandwidth
# copying build assets the lifecycle pass would delete seconds later.
# ---------------------------------------------------------------------------


def _seed_two_editions_main_and_draft(
    mock_discovery: respx.Router,
    *,
    draft_payload: dict | None = None,  # type: ignore[type-arg]
    draft_build_payload: dict | None = None,  # type: ignore[type-arg]
) -> None:
    """Stub LTD's view of a project with main + one draft edition.

    Two edition resources at ``/editions/1`` (main, build 42) and
    ``/editions/2`` (the supplied draft, build 43). The draft's
    ``tracked_refs`` and ``date_rebuilt`` are driven by the caller via
    ``draft_payload`` so individual tests can express their scenario
    (ref present / ref deleted / stale / fresh) directly.
    """
    if draft_payload is None:
        draft_payload = _load("edition_branch_git_refs.json")
    if draft_build_payload is None:
        draft_build_payload = _load("build.json")
        draft_build_payload["self_url"] = f"{LTD_BASE}/builds/43"
        draft_build_payload["bucket_root_dir"] = "pipelines/builds/43"
    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200,
            json={
                "editions": [
                    f"{LTD_BASE}/editions/1",
                    f"{LTD_BASE}/editions/2",
                ]
            },
        )
    )
    mock_discovery.get(f"{LTD_BASE}/editions/1").mock(
        return_value=httpx.Response(
            200, json=_load("edition_main_git_refs.json")
        )
    )
    mock_discovery.get(f"{LTD_BASE}/builds/42").mock(
        return_value=httpx.Response(200, json=_load("build.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/editions/2").mock(
        return_value=httpx.Response(200, json=draft_payload)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=draft_build_payload)
    )


# The ``pipelines`` LTD product's ``doc_repo`` parses to
# (lsst, pipelines_lsst_io); every proactive test seeds GitHub refs for
# that coordinate. Keep the constant here so the wiring is obvious at
# the test call sites.
_LSST_OWNER = "lsst"
_LSST_REPO = "pipelines_lsst_io"


def _version_edition_payload(
    *, slug: str, git_ref: str, mode: str = "git_refs"
) -> dict:  # type: ignore[type-arg]
    """Build an LTD edition payload at ``/editions/2`` on a given ref."""
    payload = _load("edition_branch_git_refs.json")
    payload["slug"] = slug
    payload["title"] = slug
    payload["tracked_refs"] = [git_ref]
    payload["mode"] = mode
    return payload


@pytest.mark.asyncio
async def test_sync_imports_version_ref_edition_as_release(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A ``git_refs`` edition tracking ``15.2.1`` imports as a release.

    No slug-rewrite rules are configured, so the classification comes
    entirely from the built-in version heuristics reached through
    ``derive_edition_kind``.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-kind-release")

    _seed_two_editions_main_and_draft(
        mock_discovery,
        draft_payload=_version_edition_payload(
            slug="15.2.1", git_ref="15.2.1"
        ),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        edition = await edition_store.get_by_slug(
            project_id=project.id, slug="15.2.1"
        )
        assert edition is not None
        assert edition.kind == EditionKind.release
        assert edition.tracking_mode == TrackingMode.git_ref
        assert edition.tracking_params == {"git_ref": "15.2.1"}


@pytest.mark.asyncio
async def test_sync_kind_honors_org_slug_rewrite_rules(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """An org-configured rule beats the built-in version heuristic.

    Keeper-sync resolves the same project-over-org rule set the native
    upload path uses, so an operator who has deliberately re-tagged a
    grammar keeps that decision on imported editions too.
    """
    async with db_session.begin():
        org_id = await _seed_org(
            db_session,
            slug="ks-kind-rules",
            slug_rewrite_rules=[{"type": "semver", "edition_kind": "draft"}],
        )

    _seed_two_editions_main_and_draft(
        mock_discovery,
        draft_payload=_version_edition_payload(
            slug="15.2.1", git_ref="15.2.1"
        ),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        edition = await edition_store.get_by_slug(
            project_id=project.id, slug="15.2.1"
        )
        assert edition is not None
        assert edition.kind == EditionKind.draft


@pytest.mark.asyncio
async def test_sync_imports_ticket_branch_edition_as_draft(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """Ticket-branch editions keep importing as drafts.

    The version heuristics must not sweep up ordinary branches — these
    editions still need to age out under ``draft_inactivity``.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-kind-draft")

    _seed_two_editions_main_and_draft(mock_discovery)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>draft</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        edition = await edition_store.get_by_slug(
            project_id=project.id, slug="u-jsick-feature"
        )
        assert edition is not None
        assert edition.kind == EditionKind.draft


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("ltd_mode", "git_ref", "expected_kind", "expected_tracking_mode"),
    [
        ("lsst_doc", "v1.2", EditionKind.release, TrackingMode.lsst_doc),
        (
            "lsst_doc",
            "tickets/DM-1",
            EditionKind.draft,
            TrackingMode.lsst_doc,
        ),
        (
            "eups_daily_release",
            "d_2026_08_10",
            EditionKind.release,
            TrackingMode.eups_daily_release,
        ),
    ],
    ids=[
        "lsst-doc-version-release",
        "lsst-doc-branch-draft",
        "eups-daily-release",
    ],
)
async def test_sync_imports_version_mode_editions_by_mode(
    *,
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    ltd_mode: str,
    git_ref: str,
    expected_kind: EditionKind,
    expected_tracking_mode: TrackingMode,
) -> None:
    """The LTD mode narrows the grammar; the tracked ref confirms it.

    Docverse's tracking mode still comes straight from LTD's, but the
    *kind* does not: a ``lsst_doc`` edition on ``v1.2`` is a release and
    the same mode on a ticket branch is a draft. ``eups_daily_release``
    decides alone — it only ever matches a daily tag — and decides
    ``release``.
    """
    async with db_session.begin():
        org_id = await _seed_org(
            db_session,
            slug=f"ks-mode-{ltd_mode.replace('_', '-')}-{expected_kind.value}",
        )

    _seed_two_editions_main_and_draft(
        mock_discovery,
        draft_payload=_version_edition_payload(
            slug="current", git_ref=git_ref, mode=ltd_mode
        ),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>versioned</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        edition = await edition_store.get_by_slug(
            project_id=project.id, slug="current"
        )
        assert edition is not None
        assert edition.kind == expected_kind
        assert edition.tracking_mode == expected_tracking_mode


def _weekly_build_payload(git_ref: str) -> dict:  # type: ignore[type-arg]
    """Build LTD's ``/builds/43`` payload on an EUPS tag."""
    payload = _load("build.json")
    payload["self_url"] = f"{LTD_BASE}/builds/43"
    payload["bucket_root_dir"] = "pipelines/builds/43"
    payload["git_refs"] = [git_ref]
    return payload


@pytest.mark.asyncio
async def test_sync_imports_the_ltd_weekly_meta_edition_as_release(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """LTD pipelines' ``weekly`` edition imports as a release.

    The fixture mirrors the real edition: slug ``weekly``, mode
    ``eups_weekly_release``, ``tracked_refs: null``, on a ``w_*`` build.
    Its slug matches no version rule, so only the mode can certify it;
    before the mode pin it imported as a ``draft`` and aged out under
    ``draft_inactivity``.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-weekly-meta")

    _seed_two_editions_main_and_draft(
        mock_discovery,
        draft_payload=_load("edition_weekly_eups_weekly_release.json"),
        draft_build_payload=_weekly_build_payload("w_2026_45"),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>w_2026_45</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        edition = await edition_store.get_by_slug(
            project_id=project.id, slug="weekly"
        )
    assert edition is not None
    assert edition.kind == EditionKind.release
    assert edition.kind_source == EditionKindSource.derived
    assert edition.tracking_mode == TrackingMode.eups_weekly_release


# ---------------------------------------------------------------------------
# Promote-only kind refresh on re-sync (PRD #498 / DM-55772). Editions
# imported before the kind derivation was fixed carry ``draft``; every
# subsequent sync recomputes the derived kind and applies it as a
# ``draft`` -> ``release`` promotion only. Demotions never happen, and
# ``main`` / ``major`` / ``minor`` / ``alternate`` editions — including a
# kind an operator set by hand through the editions PATCH API — are never
# rewritten.
# ---------------------------------------------------------------------------


def _seed_ltd_one_edition(
    mock_discovery: respx.Router,
    *,
    edition_payload: dict,  # type: ignore[type-arg]
) -> None:
    """Stub LTD's view of ``pipelines`` with exactly one edition.

    Deliberately omits LTD's ``main`` edition so these tests can create
    the Docverse project through ``ProjectStore`` (no auto-created
    ``__main``) and still keep the assertions on the one edition under
    test.
    """
    build_payload = _load("build.json")
    build_payload["self_url"] = f"{LTD_BASE}/builds/43"
    build_payload["bucket_root_dir"] = "pipelines/builds/43"
    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200, json={"editions": [f"{LTD_BASE}/editions/2"]}
        )
    )
    mock_discovery.get(f"{LTD_BASE}/editions/2").mock(
        return_value=httpx.Response(200, json=edition_payload)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=build_payload)
    )


async def _seed_project_with_edition(
    session: AsyncSession,
    *,
    org_id: int,
    edition_slug: str,
    kind: EditionKind,
    git_ref: str,
) -> int:
    """Create ``pipelines`` plus one already-imported edition on a ref.

    Stands in for a project keeper-sync has already walked at least
    once: the edition row exists with whatever kind that earlier sync
    left behind. ``create_internal`` is the seeding path precisely
    because it is the one keeper-sync itself uses, so the row lands with
    ``kind_source == derived`` — the system's to reconverge. Returns the
    edition id so the caller can assert on the same row regardless of
    slug.
    """
    logger = structlog.get_logger("test")
    project_store = ProjectStore(session=session, logger=logger)
    edition_store = EditionStore(session=session, logger=logger)
    async with session.begin():
        project = await project_store.create(
            org_id=org_id,
            data=ProjectCreate(
                slug="pipelines",
                title="LSST Science Pipelines",
                source_url="https://example.com/lsst/pipelines",
            ),
        )
        edition = await edition_store.create_internal(
            project_id=project.id,
            slug=edition_slug,
            title=edition_slug,
            kind=kind,
            tracking_mode=TrackingMode.git_ref,
            tracking_params={"git_ref": git_ref},
        )
    return edition.id


@pytest.mark.asyncio
async def test_resync_promotes_draft_edition_to_release(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A keeper-managed ``draft`` on a version ref heals to ``release``.

    The healing case from PRD #498: safir's 15.x editions were imported
    as drafts before the derivation was mode/rule-driven. Re-syncing
    recomputes the kind and promotes them without any operator action.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-promote")

    edition_id = await _seed_project_with_edition(
        db_session,
        org_id=org_id,
        edition_slug="15.2.1",
        kind=EditionKind.draft,
        git_ref="15.2.1",
    )

    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug="15.2.1", git_ref="15.2.1"
        ),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        edition = await edition_store.get_by_id(edition_id)
    assert edition is not None
    assert edition.kind == EditionKind.release


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("slug", "ltd_mode", "git_ref"),
    [
        ("weekly", "eups_weekly_release", "w_2026_45"),
        ("daily", "eups_daily_release", "d_2026_11_04"),
    ],
)
async def test_resync_promotes_the_weekly_and_daily_meta_editions(
    *,
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    slug: str,
    ltd_mode: str,
    git_ref: str,
) -> None:
    """Prod's ``weekly`` / ``daily`` drafts heal to ``release`` on re-sync.

    Both were imported as ``derived`` drafts — ``daily`` by the old
    ``eups_daily_release`` -> ``draft`` pin, ``weekly`` by the rule
    chain's fallback — so the next poll converges them without any
    operator action.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug=f"ks-resync-{slug}-meta")
    logger = structlog.get_logger("test")
    async with db_session.begin():
        project = await ProjectStore(session=db_session, logger=logger).create(
            org_id=org_id,
            data=ProjectCreate(
                slug="pipelines",
                title="LSST Science Pipelines",
                source_url="https://example.com/lsst/pipelines",
            ),
        )
        seeded = await EditionStore(
            session=db_session, logger=logger
        ).create_internal(
            project_id=project.id,
            slug=slug,
            title=slug,
            kind=EditionKind.draft,
            tracking_mode=TrackingMode(ltd_mode),
        )

    edition_payload = _load("edition_weekly_eups_weekly_release.json")
    edition_payload["slug"] = slug
    edition_payload["mode"] = ltd_mode
    _seed_ltd_one_edition(mock_discovery, edition_payload=edition_payload)
    mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=_weekly_build_payload(git_ref))
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>meta</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    async with db_session.begin():
        edition = await EditionStore(
            session=db_session, logger=logger
        ).get_by_id(seeded.id)
    assert edition is not None
    assert edition.kind == EditionKind.release
    assert edition.kind_source == EditionKindSource.derived


@pytest.mark.asyncio
async def test_resync_heals_a_wrongly_imported_release_back_to_draft(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A ``release`` the old mode table produced heals back to ``draft``.

    Before the ref confirmation, every ``lsst_doc`` / ``eups_*`` edition
    imported as ``release`` whatever it tracked, so branch-tracking rows
    landed with a long CDN cache profile and permanent lifecycle
    exemption. Those rows are ``derived``, so the next poll converges
    them downhill rather than stranding them.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-heal-down")

    edition_id = await _seed_project_with_edition(
        db_session,
        org_id=org_id,
        edition_slug="u-jsick-feature",
        kind=EditionKind.release,
        git_ref="u/jsick/feature",
    )

    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug="u-jsick-feature", git_ref="u/jsick/feature"
        ),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>healed</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        edition = await edition_store.get_by_id(edition_id)
    assert edition is not None
    assert edition.kind == EditionKind.draft
    assert edition.kind_source == EditionKindSource.derived


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("existing_kind", "edition_slug", "git_ref"),
    [
        (EditionKind.major, "15", "15.2.1"),
        (EditionKind.minor, "15.2", "15.2.1"),
        (EditionKind.alternate, "15.2.1", "15.2.1"),
    ],
    ids=[
        "major-untouched",
        "minor-untouched",
        "alternate-untouched",
    ],
)
async def test_resync_kind_refresh_leaves_foreign_derivations_alone(
    *,
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    existing_kind: EditionKind,
    edition_slug: str,
    git_ref: str,
) -> None:
    """Aggregate and alternate kinds belong to another derivation.

    ``derive_edition_kind`` only ever answers ``main`` / ``release`` /
    ``draft``; ``major`` / ``minor`` come from the semver aggregate
    specs and ``alternate`` from the alternate branch of
    ``derive_edition_slug``. These cases derive ``release`` from a
    version ref, and must leave the rollup or variant exactly as it is.
    """
    async with db_session.begin():
        org_id = await _seed_org(
            db_session, slug=f"ks-hold-{existing_kind.value}"
        )

    edition_id = await _seed_project_with_edition(
        db_session,
        org_id=org_id,
        edition_slug=edition_slug,
        kind=existing_kind,
        git_ref=git_ref,
    )

    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug=edition_slug, git_ref=git_ref
        ),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>held</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        edition = await edition_store.get_by_id(edition_id)
    assert edition is not None
    assert edition.kind == existing_kind


@pytest.mark.asyncio
async def test_resync_kind_convergence_is_locked_and_logged(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The kind write holds ``EDITION_UPDATE`` and leaves an audit line.

    ``publish_edition`` reads ``edition.kind`` to pick the CDN cache
    profile, so a job that loaded the edition before an unlocked
    promotion committed would write the KV pointer with the stale
    ``short`` profile and skip the hostname purge — leaving the edge
    serving ``max-age=60`` for a release.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-heal-lock")

    edition_id = await _seed_project_with_edition(
        db_session,
        org_id=org_id,
        edition_slug="15.2.1",
        kind=EditionKind.draft,
        git_ref="15.2.1",
    )

    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug="15.2.1", git_ref="15.2.1"
        ),
    )

    trace: list[str] = []
    lock_service = RecordingLockService(
        session=db_session,
        logger=structlog.get_logger("test"),
        events=[],
        trace=trace,
    )
    original_update_kind = EditionStore.update_kind

    async def _traced_update_kind(
        self: EditionStore, *, edition_id: int, kind: EditionKind
    ) -> None:
        trace.append(f"update_kind:{edition_id}")
        await original_update_kind(self, edition_id=edition_id, kind=kind)

    monkeypatch.setattr(EditionStore, "update_kind", _traced_update_kind)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    service = _build_service(
        db_session,
        http_client,
        object_store,
        source_objects,
        lock_service=lock_service,
    )

    with structlog.testing.capture_logs() as logs:
        await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    monkeypatch.undo()
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        edition = await edition_store.get_by_id(edition_id)
    assert edition is not None
    assert edition.kind == EditionKind.release

    lock_key = LockKey.for_edition_update(
        org_id=org_id, project_id=edition.project_id, edition_id=edition_id
    )
    write = trace.index(f"update_kind:{edition_id}")
    assert any(
        entry == f"enter:{lock_key.lock_id}" for entry in trace[:write]
    ), "kind write ran with no EDITION_UPDATE lock held"
    assert any(
        entry == f"exit:{lock_key.lock_id}" for entry in trace[write + 1 :]
    ), "EDITION_UPDATE lock released before the kind write"

    events = [e for e in logs if e["event"] == "Converged edition kind"]
    assert len(events) == 1
    assert events[0]["edition_id"] == edition_id
    assert events[0]["previous_kind"] == "draft"
    assert events[0]["edition_kind"] == "release"
    assert events[0]["kind_trigger"] == "keeper_sync"


@pytest.mark.asyncio
async def test_resync_respects_manual_demotion_to_draft(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """An operator's ``release`` -> ``draft`` PATCH survives every poll.

    Convergence alone would undo the operator within minutes: the ref is
    still a version tag, so the derivation still says ``release``. The
    PATCH here goes through ``EditionStore.update``, the real
    editions-API write path, so ``kind_source`` is stamped ``declared``
    the way production stamps it — and a declared row is never
    converged.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-manual-demote")

    edition_id = await _seed_project_with_edition(
        db_session,
        org_id=org_id,
        edition_slug="15.2.1",
        kind=EditionKind.release,
        git_ref="15.2.1",
    )

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        seeded = await edition_store.get_by_id(edition_id)
        assert seeded is not None
        demoted = await edition_store.update(
            project_id=seeded.project_id,
            slug="15.2.1",
            data=EditionUpdate(kind=EditionKind.draft),
        )
    assert demoted is not None
    assert demoted.kind == EditionKind.draft

    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug="15.2.1", git_ref="15.2.1"
        ),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>demoted</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    async with db_session.begin():
        edition = await edition_store.get_by_id(edition_id)
    assert edition is not None
    assert edition.kind == EditionKind.draft


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("existing_kind", "expected_kind"),
    [
        (EditionKind.draft, EditionKind.release),
        (EditionKind.major, EditionKind.major),
    ],
    ids=["adopted-draft-promoted", "adopted-major-untouched"],
)
async def test_resync_kind_refresh_covers_adopted_editions(
    *,
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    existing_kind: EditionKind,
    expected_kind: EditionKind,
) -> None:
    """The refresh reaches editions adopted by ``git_ref`` too.

    PRD #409 adoption keeps a differently-slugged existing edition
    (``v15.2.1``) rather than inserting the keeper-derived ``15.2.1``.
    That edition is keeper-managed from then on, so the same promote-only
    refresh applies to it.
    """
    async with db_session.begin():
        org_id = await _seed_org(
            db_session, slug=f"ks-adopt-{existing_kind.value}"
        )

    edition_id = await _seed_project_with_edition(
        db_session,
        org_id=org_id,
        edition_slug="v15.2.1",
        kind=existing_kind,
        git_ref="15.2.1",
    )

    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug="15.2.1", git_ref="15.2.1"
        ),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>adopted</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        edition = await edition_store.get_by_id(edition_id)
        assert edition is not None
        keeper_slugged = await edition_store.get_by_slug(
            project_id=edition.project_id, slug="15.2.1"
        )
    assert edition.kind == expected_kind
    # Adoption, not a second row under the keeper-derived slug.
    assert keeper_slugged is None


@pytest.mark.asyncio
async def test_resync_realigns_edition_when_create_loses_slug_race(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A lost ``create_internal`` race still gets tracking + kind applied.

    ``_ensure_edition`` reads the slug, misses, and inserts — but the
    insert is ``ON CONFLICT DO NOTHING`` on
    ``uq_editions_project_lower_slug``, so a concurrent writer (the
    native ``track_build`` path handling an upload for the same ref)
    that landed the row in the SELECT/INSERT window makes
    ``create_internal`` return *that* row instead. It is an existing
    edition exactly like a ``get_by_slug`` hit, so it must get the same
    tracking realignment and promote-only kind refresh — PRD #498
    promises the kind recompute on *every* sync, and returning the
    concurrent winner verbatim would leave it stale until some later
    sync happened to take the slug-hit path.

    The race window is simulated by making the store's first
    ``get_by_slug`` for this slug miss while the row is really there;
    ``create_internal``'s own re-fetch then returns the winner.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-lost-race")

    # The concurrent winner: same slug, but a stale ref and the draft
    # kind LTD's version ref disagrees with.
    edition_id = await _seed_project_with_edition(
        db_session,
        org_id=org_id,
        edition_slug="15.2.1",
        kind=EditionKind.draft,
        git_ref="u/jsick/stale",
    )

    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug="15.2.1", git_ref="15.2.1"
        ),
    )

    original_get_by_slug = EditionStore.get_by_slug
    missed = {"fired": False}

    async def _miss_once(
        self: EditionStore, *, project_id: int, slug: str
    ) -> Edition | None:
        """Miss the first lookup of ``15.2.1`` — the pre-insert SELECT."""
        if slug == "15.2.1" and not missed["fired"]:
            missed["fired"] = True
            return None
        return await original_get_by_slug(
            self, project_id=project_id, slug=slug
        )

    monkeypatch.setattr(EditionStore, "get_by_slug", _miss_once)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert missed["fired"] is True
    # The sync reports the concurrently-inserted row, not a second one.
    outcome = result.edition_outcomes[0]
    assert outcome.docverse_edition_id == edition_id

    monkeypatch.undo()
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        edition = await edition_store.get_by_id(edition_id)
    assert edition is not None
    assert edition.kind == EditionKind.release
    assert edition.tracking_mode == TrackingMode.git_ref
    assert edition.tracking_params == {"git_ref": "15.2.1"}


@pytest.mark.asyncio
async def test_sync_fresh_edition_create_needs_no_kind_rewrite(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A genuinely fresh insert lands its params without a kind write.

    The lost-race fix applies the tracking/kind refresh after *every*
    ``create_internal``, which is only safe because both are no-ops on a
    row that was just inserted with exactly those params: the
    promote-only refresh sees ``(release, release)``, which is not a
    promotion, so ``update_kind`` is never issued.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-fresh-create")
    await _seed_project(db_session, org_id=org_id)

    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug="15.2.1", git_ref="15.2.1"
        ),
    )

    original_update_kind = EditionStore.update_kind
    kind_writes: list[EditionKind] = []

    async def _record_update_kind(
        self: EditionStore, *, edition_id: int, kind: EditionKind
    ) -> None:
        kind_writes.append(kind)
        await original_update_kind(self, edition_id=edition_id, kind=kind)

    monkeypatch.setattr(EditionStore, "update_kind", _record_update_kind)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert kind_writes == []

    monkeypatch.undo()
    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        edition = await edition_store.get_by_slug(
            project_id=project.id, slug="15.2.1"
        )
    assert edition is not None
    assert edition.kind == EditionKind.release
    assert edition.tracking_mode == TrackingMode.git_ref
    assert edition.tracking_params == {"git_ref": "15.2.1"}


# ---------------------------------------------------------------------------
# Semver aggregate backfill (PRD #498 / DM-55772). Syncing a stable-semver
# release edition creates/points the ``N`` / ``N.M`` aggregates the native
# upload path would have created, so migrated projects render the same
# dashboard groups. Gated on the resolved ``edition_autocreation`` config.
# ---------------------------------------------------------------------------


async def _seed_project(
    session: AsyncSession,
    *,
    org_id: int,
    edition_autocreation: dict[str, object] | None = None,
    slug_rewrite_rules: list[dict[str, object]] | None = None,
) -> int:
    """Create the ``pipelines`` project before sync ever walks it.

    Pairs with :func:`_seed_ltd_one_edition` (which omits LTD's ``main``
    edition), because ``ProjectStore.create`` does not auto-create the
    ``__main`` edition that ``ProjectService.create`` would.
    """
    logger = structlog.get_logger("test")
    project_store = ProjectStore(session=session, logger=logger)
    async with session.begin():
        project = await project_store.create(
            org_id=org_id,
            data=ProjectCreate(
                slug="pipelines",
                title="LSST Science Pipelines",
                source_url="https://example.com/lsst/pipelines",
            ),
        )
        # ``slug_rewrite_rules`` goes on with a direct UPDATE (it is
        # PATCH-only, not on ``ProjectCreate``); an explicit ``[]`` is a
        # meaningful value here, so the guard tests for ``None``.
        project_values: dict[str, object] = {}
        if edition_autocreation is not None:
            project_values["edition_autocreation"] = edition_autocreation
        if slug_rewrite_rules is not None:
            project_values["slug_rewrite_rules"] = slug_rewrite_rules
        if project_values:
            await session.execute(
                update(SqlProject)
                .where(SqlProject.id == project.id)
                .values(**project_values)
            )
    return project.id


@pytest.mark.asyncio
async def test_sync_kind_empty_project_rules_opt_out_of_org(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """An explicit empty project rule list opts out of the org's rules.

    The mirror of the native edition-tracking path: ``[]`` is a
    deliberate override, not "unset", so the org's ``semver`` kind
    override must not classify this project's editions and the built-in
    heuristic makes ``15.2.1`` a release.
    """
    async with db_session.begin():
        org_id = await _seed_org(
            db_session,
            slug="ks-kind-optout",
            slug_rewrite_rules=[{"type": "semver", "edition_kind": "draft"}],
        )
    await _seed_project(db_session, org_id=org_id, slug_rewrite_rules=[])

    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug="15.2.1", git_ref="15.2.1"
        ),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        edition = await edition_store.get_by_slug(
            project_id=project.id, slug="15.2.1"
        )
        assert edition is not None
        assert edition.kind == EditionKind.release


def _seed_ltd_two_releases(
    mock_discovery: respx.Router,
    *,
    first_ref: str,
    second_ref: str,
    second_date_rebuilt: str | None = None,
) -> None:
    """Stub ``pipelines`` with two semver release editions, in order.

    Edition 2 tracks ``first_ref`` (build 43) and edition 3 tracks
    ``second_ref`` (build 44); LTD lists them in that order. Whether
    dual-upload convergence collapses the two onto one Docverse build
    row is up to the source bytes the caller seeds for each build.
    ``second_date_rebuilt`` overrides edition 3's ``date_rebuilt``, which
    otherwise matches edition 2's.
    """
    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200,
            json={
                "editions": [
                    f"{LTD_BASE}/editions/2",
                    f"{LTD_BASE}/editions/3",
                ]
            },
        )
    )
    for ltd_id, build_id, ref in (
        (2, 43, first_ref),
        (3, 44, second_ref),
    ):
        edition_payload = _version_edition_payload(slug=ref, git_ref=ref)
        edition_payload["self_url"] = f"{LTD_BASE}/editions/{ltd_id}"
        edition_payload["build_url"] = f"{LTD_BASE}/builds/{build_id}"
        if ltd_id == 3 and second_date_rebuilt is not None:
            edition_payload["date_rebuilt"] = second_date_rebuilt
        build_payload = _load("build.json")
        build_payload["self_url"] = f"{LTD_BASE}/builds/{build_id}"
        build_payload["slug"] = str(build_id)
        build_payload["bucket_root_dir"] = f"pipelines/builds/{build_id}"
        mock_discovery.get(f"{LTD_BASE}/editions/{ltd_id}").mock(
            return_value=httpx.Response(200, json=edition_payload)
        )
        mock_discovery.get(f"{LTD_BASE}/builds/{build_id}").mock(
            return_value=httpx.Response(200, json=build_payload)
        )


@pytest.mark.asyncio
async def test_sync_backfills_semver_aggregate_editions(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """Syncing ``15.2.1`` creates ``15`` and ``15.2`` on the same build."""
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-agg-create")

    _seed_two_editions_main_and_draft(
        mock_discovery,
        draft_payload=_version_edition_payload(
            slug="15.2.1", git_ref="15.2.1"
        ),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        release = await edition_store.get_by_slug(
            project_id=project.id, slug="15.2.1"
        )
        major = await edition_store.get_by_slug(
            project_id=project.id, slug="15"
        )
        minor = await edition_store.get_by_slug(
            project_id=project.id, slug="15.2"
        )
    assert release is not None
    assert major is not None
    assert major.kind == EditionKind.major
    assert major.tracking_mode == TrackingMode.semver_major
    assert major.tracking_params == {"major_version": 15}
    assert major.current_build_id == release.current_build_id
    assert minor is not None
    assert minor.kind == EditionKind.minor
    assert minor.tracking_mode == TrackingMode.semver_minor
    assert minor.tracking_params == {"major_version": 15, "minor_version": 2}
    assert minor.current_build_id == release.current_build_id


@pytest.mark.asyncio
async def test_sync_aggregates_suppressed_by_project_config(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A project opting out imports the release with no aggregates."""
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-agg-off-proj")

    project_id = await _seed_project(
        db_session,
        org_id=org_id,
        edition_autocreation={"semver_aggregates": False},
    )

    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug="15.2.1", git_ref="15.2.1"
        ),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        editions = await edition_store.list_all_by_project(project_id)
    assert {e.slug for e in editions} == {"15.2.1"}


@pytest.mark.asyncio
async def test_sync_aggregates_suppressed_by_org_config(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """The org value applies when the project leaves its own null."""
    async with db_session.begin():
        org_id = await _seed_org(
            db_session,
            slug="ks-agg-off-org",
            edition_autocreation={"semver_aggregates": False},
        )

    project_id = await _seed_project(db_session, org_id=org_id)

    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug="15.2.1", git_ref="15.2.1"
        ),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        editions = await edition_store.list_all_by_project(project_id)
    assert {e.slug for e in editions} == {"15.2.1"}


@pytest.mark.asyncio
async def test_sync_advances_existing_aggregate_when_autocreation_off(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """``semver_aggregates=false`` stops creation, never advancement.

    Native parity: ``find_matching_editions`` carries no autocreation
    gate, so a natively built project's existing ``15`` keeps moving with
    every release after the knob is turned off — only the implicit
    creation of new ``N`` / ``N.M`` rows stops. A migrated project's
    ``/v/15`` pointer must not freeze where an identically configured
    native one moves.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-agg-advance-off")

    project_id = await _seed_project(
        db_session,
        org_id=org_id,
        edition_autocreation={"semver_aggregates": False},
    )
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    # The ``15`` aggregate predates the opt-out (auto-created while the
    # knob was still on, or made by hand); ``15.2`` deliberately does not
    # exist, so the same sync exercises both halves of the gate.
    async with db_session.begin():
        await edition_store.create_internal(
            project_id=project_id,
            slug="15",
            title="Latest 15.x",
            kind=EditionKind.major,
            tracking_mode=TrackingMode.semver_major,
            tracking_params={"major_version": 15},
        )

    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug="15.2.1", git_ref="15.2.1"
        ),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    async with db_session.begin():
        editions = await edition_store.list_all_by_project(project_id)
    by_slug = {e.slug: e for e in editions}
    assert set(by_slug) == {"15.2.1", "15"}
    assert by_slug["15.2.1"].current_build_id is not None
    assert by_slug["15"].current_build_id == by_slug["15.2.1"].current_build_id


@pytest.mark.asyncio
async def test_enabling_aggregates_backfills_on_the_next_sync(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """Re-enabling the knob heals the aggregates it had suppressed.

    A poll that ran with ``semver_aggregates=false`` reconciled nothing,
    so it must leave no convergence marker behind — the marker claims
    this build's ``N`` / ``N.M`` rows are already as they should be, and
    with creation disabled they are exactly not. Stamping it anyway
    pinned the skip in ``sync_edition`` to the same build id forever, so
    turning the knob back on only took effect if LTD happened to publish
    a new build for the edition.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-agg-reenable")

    project_id = await _seed_project(
        db_session,
        org_id=org_id,
        edition_autocreation={"semver_aggregates": False},
    )

    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug="15.2.1", git_ref="15.2.1"
        ),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        editions = await edition_store.list_all_by_project(project_id)
    assert {e.slug for e in editions} == {"15.2.1"}

    # The operator PATCHes the knob back on. LTD publishes nothing new,
    # so the next poll's ``sync_build`` short-circuits — the marker is
    # the only thing standing between the release and its aggregates.
    async with db_session.begin():
        await db_session.execute(
            update(SqlProject)
            .where(SqlProject.id == project_id)
            .values(edition_autocreation={"semver_aggregates": True})
        )

    service = _build_service(
        db_session, http_client, object_store, source_objects
    )
    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    outcome = result.edition_outcomes[0]
    assert outcome.build_outcome is not None
    assert outcome.build_outcome.short_circuited is True
    async with db_session.begin():
        editions = await edition_store.list_all_by_project(project_id)
    by_slug = {e.slug: e for e in editions}
    assert set(by_slug) == {"15.2.1", "15", "15.2"}
    release_build_id = by_slug["15.2.1"].current_build_id
    assert release_build_id is not None
    assert by_slug["15"].current_build_id == release_build_id
    assert by_slug["15.2"].current_build_id == release_build_id


@pytest.mark.asyncio
async def test_sync_aggregates_survive_slug_only_user_rule(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A slug-shaping user rule does not disable the backfill.

    The gate is the ref's semver grammar, not the derived kind, so an
    org whose ``prefix_strip`` rule shadows the built-in ``SemverRule``
    (leaving the imported edition a ``draft``) still gets its ``15`` /
    ``15.2`` rows — the same call the native upload path makes for the
    same ref. ``edition_autocreation.semver_aggregates`` remains the
    way to turn the backfill off.
    """
    async with db_session.begin():
        org_id = await _seed_org(
            db_session,
            slug="ks-agg-kind-rule",
            slug_rewrite_rules=[{"type": "prefix_strip", "prefix": "v"}],
        )

    project_id = await _seed_project(db_session, org_id=org_id)

    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug="15.2.1", git_ref="v15.2.1"
        ),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        editions = await edition_store.list_all_by_project(project_id)
    by_slug = {e.slug: e for e in editions}
    assert set(by_slug) == {"15.2.1", "15", "15.2"}
    assert by_slug["15.2.1"].kind == EditionKind.draft
    assert by_slug["15"].kind == EditionKind.major
    assert by_slug["15.2"].kind == EditionKind.minor


@pytest.mark.asyncio
async def test_sync_leaves_non_aggregate_edition_on_aggregate_slug(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """An operator's own ``15`` edition is never converted or repointed."""
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-agg-occupied")

    edition_id = await _seed_project_with_edition(
        db_session,
        org_id=org_id,
        edition_slug="15",
        kind=EditionKind.release,
        git_ref="v15",
    )

    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug="15.2.1", git_ref="15.2.1"
        ),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        occupant = await edition_store.get_by_id(edition_id)
    assert occupant is not None
    assert occupant.kind == EditionKind.release
    assert occupant.tracking_mode == TrackingMode.git_ref
    assert occupant.tracking_params == {"git_ref": "v15"}
    assert occupant.current_build_id is None


_AGGREGATE_SLUG_HELD = (
    "Semver aggregate slug held by a non-aggregate edition; leaving it"
    " untouched"
)
"""What the backfill logs when another edition holds an aggregate slug."""


async def _seed_project_with_deleted_15(
    session: AsyncSession,
    *,
    org_id: int,
    tracking_mode: TrackingMode,
    tracking_params: dict[str, Any],
    reason: TombstoneReason,
) -> int:
    """Create ``pipelines`` with a soft-deleted edition ``15``.

    ``15`` tracks *tracking_mode*: ``semver_major`` stands in for an
    aggregate an earlier backfill created, anything else for an
    operator's own edition on the slug. Returns the edition id.
    """
    logger = structlog.get_logger("test")
    project_store = ProjectStore(session=session, logger=logger)
    edition_store = EditionStore(session=session, logger=logger)
    async with session.begin():
        project = await project_store.create(
            org_id=org_id,
            data=ProjectCreate(
                slug="pipelines",
                title="LSST Science Pipelines",
                source_url="https://example.com/lsst/pipelines",
            ),
        )
        edition = await edition_store.create_internal(
            project_id=project.id,
            slug="15",
            title="15",
            kind=EditionKind.release,
            tracking_mode=tracking_mode,
            tracking_params=tracking_params,
        )
        assert await edition_store.soft_delete(
            org_id=org_id, project_id=project.id, slug="15", reason=reason
        )
    return edition.id


async def _read_edition_15(session: AsyncSession, edition_id: int) -> Any:
    """Read edition ``15``'s row fresh, deleted or not."""
    async with session.begin():
        return (
            await session.execute(
                select(SqlEdition)
                .where(SqlEdition.id == edition_id)
                .execution_options(populate_existing=True)
            )
        ).scalar_one()


async def _sync_release_15_2_1(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    *,
    org_id: int,
) -> ProjectSyncResult:
    """Sync ``pipelines`` with its one LTD release edition, ``15.2.1``."""
    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug="15.2.1", git_ref="15.2.1"
        ),
    )
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {"pipelines/builds/43/index.html": b"<html>release</html>"},
    )
    return await service.sync_project(org_id=org_id, ltd_slug="pipelines")


@pytest.mark.asyncio
async def test_sync_leaves_differently_tracked_deleted_edition_on_aggregate(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reaped edition on another tracking mode is not made an aggregate.

    The backfill settles the slug as native tracking does: the reaped
    ``15`` on git ref ``v15`` stays deleted with its tracking, the
    ``15`` aggregate is skipped and logged as for a live occupant, and
    nothing reaches Sentry — the ``15.2`` aggregate is created as usual.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-agg-deleted-held")
    edition_id = await _seed_project_with_deleted_15(
        db_session,
        org_id=org_id,
        tracking_mode=TrackingMode.git_ref,
        tracking_params={"git_ref": "v15"},
        reason=TombstoneReason.lifecycle_delete,
    )
    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)

    with structlog.testing.capture_logs() as logs:
        result = await _sync_release_15_2_1(
            db_session, http_client, mock_discovery, org_id=org_id
        )

    assert captured == []
    (outcome,) = result.edition_outcomes
    assert [a.docverse_slug for a in outcome.aggregate_outcomes] == ["15.2"]
    held = [entry for entry in logs if entry["event"] == _AGGREGATE_SLUG_HELD]
    assert len(held) == 1
    assert held[0]["edition_id"] == edition_id
    assert held[0]["edition_deleted"] is True
    row = await _read_edition_15(db_session, edition_id)
    assert row.date_deleted is not None
    assert row.delete_reason == TombstoneReason.lifecycle_delete.value
    assert row.tracking_mode is TrackingMode.git_ref
    assert row.tracking_params == {"git_ref": "v15"}
    assert row.current_build_id is None


@pytest.mark.asyncio
async def test_sync_revives_deleted_aggregate_on_its_tracking_mode(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A reaped ``semver_major`` ``15`` comes back for a ``15.x`` release.

    Revived in place, the same row the backfill once created is pointed
    at the release build and reported for publishing, and reported as
    revived for its ``restore`` event. The ``15.2`` aggregate the visit
    creates fresh is not a revive.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-agg-deleted-revive")
    edition_id = await _seed_project_with_deleted_15(
        db_session,
        org_id=org_id,
        tracking_mode=TrackingMode.semver_major,
        tracking_params={"major_version": 15},
        reason=TombstoneReason.lifecycle_delete,
    )

    result = await _sync_release_15_2_1(
        db_session, http_client, mock_discovery, org_id=org_id
    )

    (outcome,) = result.edition_outcomes
    aggregates = {a.docverse_slug: a for a in outcome.aggregate_outcomes}
    assert set(aggregates) == {"15", "15.2"}
    assert aggregates["15"].docverse_edition_id == edition_id
    row = await _read_edition_15(db_session, edition_id)
    assert row.date_deleted is None
    assert row.delete_reason is None
    assert row.tracking_mode is TrackingMode.semver_major
    assert row.current_build_id == aggregates["15"].docverse_build_id
    assert outcome.revived_aggregates == (
        RevivedEdition(edition_id=edition_id, slug="15", kind=row.kind),
    )


async def _retire_aggregate(
    session: AsyncSession,
    *,
    org_id: int,
    aggregate_slug: str,
    release_ltd_slug: str,
) -> Edition:
    """Soft-delete a backfilled aggregate and rewind its release's marker.

    The delete is a ``lifecycle_delete``, which the backfill revives.
    Dropping the release edition's ``aggregates_backfilled_build_id``
    marker makes its next visit run the backfill again on the
    short-circuited build it already holds. Returns the aggregate as it
    stood before the delete.
    """
    logger = structlog.get_logger("test")
    edition_store = EditionStore(session=session, logger=logger)
    project_store = ProjectStore(session=session, logger=logger)
    async with session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        aggregate = await edition_store.get_by_slug(
            project_id=project.id, slug=aggregate_slug
        )
        assert aggregate is not None
        assert await edition_store.soft_delete(
            org_id=org_id,
            project_id=project.id,
            slug=aggregate_slug,
            reason=TombstoneReason.lifecycle_delete,
        )
        state = (
            await session.execute(
                select(SqlKeeperSyncState).where(
                    SqlKeeperSyncState.org_id == org_id,
                    SqlKeeperSyncState.resource_type
                    == ResourceType.edition.value,
                    SqlKeeperSyncState.ltd_slug == release_ltd_slug,
                )
            )
        ).scalar_one()
        annotations = dict(state.annotations or {})
        del annotations[_AGGREGATES_BACKFILLED_BUILD_ID_KEY]
        state.annotations = annotations
    return aggregate


@pytest.mark.asyncio
async def test_sync_reports_revived_aggregate_already_on_the_build(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A revived aggregate whose pointer stays put is still reported.

    ``15`` was retired while pointing at the release build, so the
    revive leaves its pointer where it is and nothing moves. The delete
    took it off the CDN all the same, so the visit reports it as
    revived for the worker to announce and republish.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-agg-revive-steady")
    await _seed_project(db_session, org_id=org_id)
    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug="15.2.1", git_ref="15.2.1"
        ),
    )
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    first = await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")
    (first_outcome,) = first.edition_outcomes
    assert first_outcome.revived_aggregates == ()
    retired = await _retire_aggregate(
        db_session,
        org_id=org_id,
        aggregate_slug="15",
        release_ltd_slug="15.2.1",
    )

    second = await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")

    (outcome,) = second.edition_outcomes
    assert outcome.aggregate_outcomes == ()
    assert outcome.revived_aggregates == (
        RevivedEdition(
            edition_id=retired.id, slug="15", kind=EditionKind.major
        ),
    )
    row = await _read_edition_15(db_session, retired.id)
    assert row.date_deleted is None
    assert row.current_build_id == retired.current_build_id


@pytest.mark.asyncio
async def test_sync_reports_revived_aggregate_held_by_the_version_guard(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A revived aggregate on a newer release is reported, not moved.

    ``15`` was retired pointing at ``15.2.1``. The ``15.0.0`` visit
    revives it, the version guard keeps it on ``15.2.1``, and the visit
    reports it as revived though nothing moved.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-agg-revive-guard")
    await _seed_project(db_session, org_id=org_id)
    _seed_ltd_two_releases(
        mock_discovery, first_ref="15.2.1", second_ref="15.0.0"
    )
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>15.2.1</html>",
        "pipelines/builds/44/index.html": b"<html>15.0.0</html>",
    }
    await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")
    retired = await _retire_aggregate(
        db_session,
        org_id=org_id,
        aggregate_slug="15",
        release_ltd_slug="15.0.0",
    )

    result = await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")

    outcomes = {o.docverse_slug: o for o in result.edition_outcomes}
    assert outcomes["15.2.1"].revived_aggregates == ()
    assert outcomes["15.0.0"].aggregate_outcomes == ()
    assert outcomes["15.0.0"].revived_aggregates == (
        RevivedEdition(
            edition_id=retired.id, slug="15", kind=EditionKind.major
        ),
    )
    row = await _read_edition_15(db_session, retired.id)
    assert row.date_deleted is None
    assert row.current_build_id == retired.current_build_id


@pytest.mark.asyncio
async def test_sync_leaves_manually_deleted_aggregate_deleted(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An operator's delete of ``15`` reserves it from the backfill too.

    Even on the aggregate's own tracking mode, the manual delete stands:
    ``15`` stays deleted, the aggregate is skipped, and nothing reaches
    Sentry.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-agg-deleted-manual")
    edition_id = await _seed_project_with_deleted_15(
        db_session,
        org_id=org_id,
        tracking_mode=TrackingMode.semver_major,
        tracking_params={"major_version": 15},
        reason=TombstoneReason.manual_delete,
    )
    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)

    result = await _sync_release_15_2_1(
        db_session, http_client, mock_discovery, org_id=org_id
    )

    assert captured == []
    (outcome,) = result.edition_outcomes
    assert [a.docverse_slug for a in outcome.aggregate_outcomes] == ["15.2"]
    row = await _read_edition_15(db_session, edition_id)
    assert row.date_deleted is not None
    assert row.delete_reason == TombstoneReason.manual_delete.value
    assert row.current_build_id is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("edition_slug", "git_ref", "ltd_mode"),
    [
        ("15.2.1-rc.1", "15.2.1-rc.1", "git_refs"),
        ("v1.0", "v1.0", "lsst_doc"),
        ("w_2026_10", "w_2026_10", "git_refs"),
    ],
    ids=["semver-prerelease", "lsst-doc", "eups-weekly"],
)
async def test_sync_creates_no_aggregates_for_non_semver_releases(
    *,
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    edition_slug: str,
    git_ref: str,
    ltd_mode: str,
) -> None:
    """Only stable semver implies aggregates.

    A prerelease is not a release at all; lsstdoc and EUPS releases are,
    but their grammars have no ``N`` / ``N.M`` rollup — the PRD leaves
    EUPS aggregates out of scope.
    """
    async with db_session.begin():
        org_id = await _seed_org(
            db_session, slug=f"ks-no-agg-{ltd_mode.replace('_', '-')}"
        )

    project_id = await _seed_project(db_session, org_id=org_id)

    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug=edition_slug, git_ref=git_ref, mode=ltd_mode
        ),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>versioned</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        editions = await edition_store.list_all_by_project(project_id)
    assert {e.slug for e in editions} == {edition_slug}


@pytest.mark.asyncio
async def test_sync_aggregate_never_moves_backwards(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A later-listed older release must not pull ``15`` back.

    LTD lists editions in no version order, so the aggregate needs the
    same version guard the native tracking path applies.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-agg-guard")

    project_id = await _seed_project(db_session, org_id=org_id)

    _seed_ltd_two_releases(
        mock_discovery, first_ref="15.2.1", second_ref="15.0.0"
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>15.2.1</html>",
        "pipelines/builds/44/index.html": b"<html>15.0.0</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        newest = await edition_store.get_by_slug(
            project_id=project_id, slug="15.2.1"
        )
        major = await edition_store.get_by_slug(
            project_id=project_id, slug="15"
        )
    assert newest is not None
    assert major is not None
    assert major.current_build_id == newest.current_build_id


def _record_backfill_calls(
    service: KeeperSyncService,
    monkeypatch: pytest.MonkeyPatch,
) -> list[int]:
    """Replace the aggregate backfill with a recorder of its build ids.

    Asserting the returned list is empty pins that a poll did no
    aggregate work *at all* — not one transaction and not one per-spec
    ``get_by_slug`` — which is the property a migrated project with ~80
    release editions needs on every 5-minute tick.
    """
    calls: list[int] = []

    async def _recording_backfill(**kwargs: object) -> _AggregateBackfill:
        calls.append(int(kwargs["build_id"]))  # type: ignore[call-overload]
        return _AggregateBackfill()

    monkeypatch.setattr(
        service, "_backfill_semver_aggregates", _recording_backfill
    )
    return calls


@pytest.mark.asyncio
async def test_resync_skips_aggregate_backfill_when_nothing_changed(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A short-circuited re-sync of a healed edition does no backfill.

    ``sync_build`` hands back the previously-synced build id even when it
    short-circuits, so keying the backfill off "we have a build id" made
    every tick re-open a transaction and re-SELECT both aggregate slugs
    per release edition, only to conclude nothing moved.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-agg-steady")

    project_id = await _seed_project(db_session, org_id=org_id)

    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug="15.2.1", git_ref="15.2.1"
        ),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        editions = await edition_store.list_all_by_project(project_id)
    assert {e.slug for e in editions} == {"15.2.1", "15", "15.2"}

    # Second poll: LTD state is unchanged, so nothing needs backfilling.
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )
    calls = _record_backfill_calls(service, monkeypatch)
    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    outcome = result.edition_outcomes[0]
    assert outcome.build_outcome is not None
    assert outcome.build_outcome.short_circuited is True
    assert outcome.build_outcome.docverse_build_id is not None
    assert calls == []


@pytest.mark.asyncio
async def test_short_circuited_sync_heals_aggregates_exactly_once(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Editions imported before the backfill existed still heal.

    The one-time heal lands on a *short-circuited* sync — the content was
    imported by an older Docverse, so ``date_rebuilt`` never changes
    again — which is why the skip cannot simply key off
    ``short_circuited``. The first sync here stands in for that older
    Docverse by stubbing the backfill out entirely; the second must
    create the aggregates anyway, and the third must not go looking.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-agg-heal")

    project_id = await _seed_project(db_session, org_id=org_id)

    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug="15.2.1", git_ref="15.2.1"
        ),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }

    legacy = _build_service(
        db_session, http_client, object_store, source_objects
    )
    _record_backfill_calls(legacy, monkeypatch)
    await legacy.sync_project(org_id=org_id, ltd_slug="pipelines")

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        editions = await edition_store.list_all_by_project(project_id)
    assert {e.slug for e in editions} == {"15.2.1"}

    # Today's code, first poll after deploy: the build short-circuits but
    # the aggregates are still missing, so the heal runs.
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )
    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    outcome = result.edition_outcomes[0]
    assert outcome.build_outcome is not None
    assert outcome.build_outcome.short_circuited is True
    async with db_session.begin():
        editions = await edition_store.list_all_by_project(project_id)
    by_slug = {e.slug: e for e in editions}
    assert set(by_slug) == {"15.2.1", "15", "15.2"}
    release_build_id = by_slug["15.2.1"].current_build_id
    assert release_build_id is not None
    assert by_slug["15"].current_build_id == release_build_id
    assert by_slug["15.2"].current_build_id == release_build_id
    # The healed aggregates are reported, so the worker publishes them.
    assert {o.docverse_slug for o in outcome.aggregate_outcomes} == {
        "15",
        "15.2",
    }

    # Third poll: the heal is recorded, so it does not run again.
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )
    calls = _record_backfill_calls(service, monkeypatch)
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    assert calls == []


# ---------------------------------------------------------------------------
# Semver aggregate clock (PRD #706). The ``N`` / ``N.M`` aggregates have no
# LTD analogue, so the clock transaction gives each one serving a synced
# release's build that release's ``date_updated``; the aggregate keeps its
# own Docverse ``date_created``.
# ---------------------------------------------------------------------------


async def _seed_major_aggregate(
    session: AsyncSession,
    *,
    project_id: int,
    clock: datetime,
    build_id: int | None = None,
) -> int:
    """Create the ``15`` aggregate with both its dates pinned to *clock*.

    ``build_id`` points it at an existing build first, so the pinned
    clock is the last write the row saw either way.
    """
    edition_store = EditionStore(
        session=session, logger=structlog.get_logger("test")
    )
    async with session.begin():
        major = await edition_store.create_internal(
            project_id=project_id,
            slug="15",
            title="Latest 15.x",
            kind=EditionKind.major,
            tracking_mode=TrackingMode.semver_major,
            tracking_params={"major_version": 15},
        )
        if build_id is not None:
            await edition_store.set_current_build(
                edition_id=major.id, build_id=build_id, skip_date_guard=True
            )
        await session.execute(
            update(SqlEdition)
            .where(SqlEdition.id == major.id)
            .values(date_created=clock, date_updated=clock)
        )
    return major.id


@pytest.mark.asyncio
async def test_aggregates_take_the_release_date_they_are_pointed_at(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """``15`` / ``15.2`` read as updated when their release was.

    The backfill's repoint moves the aggregate's ``date_updated`` to now
    through the ORM ``onupdate``, which is how a migrated project's
    ``15`` came to read "updated just now" beside the ``15.2.1`` it
    mirrors. The clock transaction runs after it, and hands every
    aggregate on the release's build the release's stamped
    ``date_updated`` — but not its ``date_created``: the aggregate is a
    Docverse row with no LTD history of its own. ``15`` exists before
    the sync (its pinned ``date_created`` must survive); ``15.2`` is
    created by it.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-agg-clock")
    project_id = await _seed_project(db_session, org_id=org_id)
    pinned = datetime(2021, 3, 4, 5, 6, 7, tzinfo=UTC)
    major_id = await _seed_major_aggregate(
        db_session, project_id=project_id, clock=pinned
    )

    release_payload = _version_edition_payload(slug="15.2.1", git_ref="15.2.1")
    _seed_ltd_one_edition(mock_discovery, edition_payload=release_payload)
    ltd_release = LtdEdition.model_validate(release_payload)
    assert ltd_release.date_rebuilt is not None

    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {"pipelines/builds/43/index.html": b"<html>release</html>"},
    )
    with structlog.testing.capture_logs() as logs:
        result = await service.sync_project(
            org_id=org_id, ltd_slug="pipelines"
        )

    (outcome,) = result.edition_outcomes
    assert {a.docverse_slug for a in outcome.aggregate_outcomes} == {
        "15",
        "15.2",
    }
    assert outcome.dates_restamped is True
    async with db_session.begin():
        assert await _read_edition_clock(
            db_session, project_id=project_id, slug="15"
        ) == (pinned, ltd_release.date_rebuilt)
        minor_created, minor_updated = await _read_edition_clock(
            db_session, project_id=project_id, slug="15.2"
        )
    assert minor_updated == ltd_release.date_rebuilt
    assert minor_created != ltd_release.date_created

    # One ``info`` line per restamped aggregate, naming the release it
    # follows and the clock it replaced.
    restamps = [
        log
        for log in logs
        if log["event"] == "Restamped semver aggregate dates from LTD"
    ]
    assert {log["edition_slug"] for log in restamps} == {"15", "15.2"}
    major_log = next(log for log in restamps if log["edition_id"] == major_id)
    assert major_log["log_level"] == "info"
    assert major_log["release_edition_id"] == outcome.docverse_edition_id
    assert major_log["date_updated"] == ltd_release.date_rebuilt.isoformat()
    assert datetime.fromisoformat(
        major_log["previous_date_updated"]
    ) > datetime.fromisoformat(major_log["date_updated"])


@pytest.mark.asyncio
async def test_aggregate_on_another_build_keeps_its_clock(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """An aggregate serving a different build is not the release's to date.

    ``15`` already serves a newer native ``15.3.0`` upload, so the
    version guard keeps it there when ``15.2.1`` syncs. The release's
    clock describes ``15.2.1``'s content, not ``15``'s, and the row must
    not be written at all — its clock is pinned later than LTD's, so
    even an earlier-only stamp would have moved it.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-agg-clock-other")
    project_id = await _seed_project(db_session, org_id=org_id)
    native_build_id = await _seed_native_release_build(
        db_session, project_id=project_id, git_ref="15.3.0"
    )
    pinned = datetime(2026, 9, 20, 8, 0, tzinfo=UTC)
    major_id = await _seed_major_aggregate(
        db_session,
        project_id=project_id,
        clock=pinned,
        build_id=native_build_id,
    )
    async with db_session.begin():
        major_version = await _read_row_version(
            db_session, SqlEdition, major_id
        )

    release_payload = _version_edition_payload(slug="15.2.1", git_ref="15.2.1")
    _seed_ltd_one_edition(mock_discovery, edition_payload=release_payload)
    ltd_release = LtdEdition.model_validate(release_payload)
    assert ltd_release.date_rebuilt is not None
    assert ltd_release.date_rebuilt < pinned

    result = await _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {"pipelines/builds/43/index.html": b"<html>release</html>"},
    ).sync_project(org_id=org_id, ltd_slug="pipelines")

    (outcome,) = result.edition_outcomes
    assert {a.docverse_slug for a in outcome.aggregate_outcomes} == {"15.2"}
    async with db_session.begin():
        assert (
            await _read_row_version(db_session, SqlEdition, major_id)
            == major_version
        )
        assert await _read_edition_clock(
            db_session, project_id=project_id, slug="15"
        ) == (pinned, pinned)
        # ``15.2`` is on the release's build, and does follow it.
        _, minor_updated = await _read_edition_clock(
            db_session, project_id=project_id, slug="15.2"
        )
    assert minor_updated == ltd_release.date_rebuilt


@pytest.mark.asyncio
async def test_operator_edition_on_an_aggregate_slug_keeps_its_clock(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """An operator's own ``15`` is not an aggregate, whatever it serves.

    The backfill leaves such an edition alone, and so does the clock:
    even pointed at the release's very build, a ``git_ref`` edition on
    the ``15`` slug is the operator's row, not one keeper-sync dates.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-agg-clock-occupied")
    occupant_id = await _seed_project_with_edition(
        db_session,
        org_id=org_id,
        edition_slug="15",
        kind=EditionKind.release,
        git_ref="v15",
    )
    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug="15.2.1", git_ref="15.2.1"
        ),
    )
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    first = await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")
    (first_outcome,) = first.edition_outcomes
    assert first_outcome.build_outcome is not None
    release_build_id = first_outcome.build_outcome.docverse_build_id
    assert release_build_id is not None

    # The operator points their ``15`` at the release's build by hand.
    pinned = datetime(2026, 9, 20, 8, 0, tzinfo=UTC)
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        await edition_store.set_current_build(
            edition_id=occupant_id,
            build_id=release_build_id,
            skip_date_guard=True,
        )
        await db_session.execute(
            update(SqlEdition)
            .where(SqlEdition.id == occupant_id)
            .values(date_updated=pinned)
        )
    async with db_session.begin():
        occupant_version = await _read_row_version(
            db_session, SqlEdition, occupant_id
        )

    await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")

    async with db_session.begin():
        assert (
            await _read_row_version(db_session, SqlEdition, occupant_id)
            == occupant_version
        )


async def _read_aggregate_versions(
    session: AsyncSession, *, project_id: int
) -> dict[str, str]:
    """Read the ``xmin`` of the ``15`` and ``15.2`` aggregate rows."""
    versions: dict[str, str] = {}
    for slug in ("15", "15.2"):
        edition_id = (
            await session.execute(
                select(SqlEdition.id).where(
                    SqlEdition.project_id == project_id,
                    SqlEdition.slug == slug,
                )
            )
        ).scalar_one()
        versions[slug] = await _read_row_version(
            session, SqlEdition, edition_id
        )
    return versions


@pytest.mark.asyncio
async def test_repeat_visit_writes_no_aggregate_clock(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """Aggregates already on their release's clock are not rewritten.

    The aggregate stamp runs on every release visit, so in the steady
    state it has to cost a read and nothing more: no row version on
    either aggregate, and no ``dates_restamped`` to ask the worker for
    a dashboard rebuild on every poll.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-agg-clock-steady")
    project_id = await _seed_project(db_session, org_id=org_id)
    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug="15.2.1", git_ref="15.2.1"
        ),
    )
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    first = await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")
    assert [o.dates_restamped for o in first.edition_outcomes] == [True]
    async with db_session.begin():
        versions = await _read_aggregate_versions(
            db_session, project_id=project_id
        )
    assert set(versions) == {"15", "15.2"}

    second = await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")

    (outcome,) = second.edition_outcomes
    assert outcome.build_outcome is not None
    assert outcome.build_outcome.short_circuited is True
    assert outcome.dates_restamped is False
    async with db_session.begin():
        assert (
            await _read_aggregate_versions(db_session, project_id=project_id)
            == versions
        )


@pytest.mark.asyncio
async def test_drifted_aggregate_clock_is_restamped_without_the_backfill(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A visit that skips the backfill still re-dates its aggregates.

    The backfill only reports an aggregate on the visit that moved it,
    but an aggregate imported before PRD #706 carries its import time,
    and one a later Docverse-side write drifted carries that write's.
    Every later visit skips the backfill on its marker, so the
    aggregates' clock has to be re-asserted from the release's own
    visit — the full-org-run backfill depends on it.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-agg-clock-drift")
    project_id = await _seed_project(db_session, org_id=org_id)
    release_payload = _version_edition_payload(slug="15.2.1", git_ref="15.2.1")
    _seed_ltd_one_edition(mock_discovery, edition_payload=release_payload)
    ltd_release = LtdEdition.model_validate(release_payload)
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")

    # What a pre-PRD import (or a later Docverse-side write) leaves.
    drift_time = datetime(2026, 9, 20, 8, 0, tzinfo=UTC)
    async with db_session.begin():
        await db_session.execute(
            update(SqlEdition)
            .where(
                SqlEdition.project_id == project_id,
                SqlEdition.slug.in_(["15", "15.2"]),
            )
            .values(date_updated=drift_time)
        )

    service = _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    )
    calls = _record_backfill_calls(service, monkeypatch)
    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert calls == []
    assert [o.dates_restamped for o in result.edition_outcomes] == [True]
    async with db_session.begin():
        for slug in ("15", "15.2"):
            _, date_updated = await _read_edition_clock(
                db_session, project_id=project_id, slug=slug
            )
            assert date_updated == ltd_release.date_rebuilt


@pytest.mark.asyncio
async def test_native_repoint_leaves_the_imported_build_and_aggregates(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """The build and aggregates stamped with a release stand down with it.

    Once a native upload has moved the release edition off the build
    keeper-sync imported, that build is no longer what the edition
    serves, and neither it nor the ``15`` / ``15.2`` aggregates still on
    it are re-dated from the release's visit. Both are drifted later
    than LTD's dates here, where even the earlier-only build and
    aggregate stamps would otherwise have moved them.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-agg-clock-native")
    project_id = await _seed_project(db_session, org_id=org_id)
    release_payload = _version_edition_payload(slug="15.2.1", git_ref="15.2.1")
    _seed_ltd_one_edition(mock_discovery, edition_payload=release_payload)
    ltd_release = LtdEdition.model_validate(release_payload)
    assert ltd_release.date_rebuilt is not None
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    first = await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")
    (first_outcome,) = first.edition_outcomes
    release_id = first_outcome.docverse_edition_id
    assert release_id is not None
    assert first_outcome.build_outcome is not None
    keeper_build_id = first_outcome.build_outcome.docverse_build_id
    assert keeper_build_id is not None
    ltd_build_date = first_outcome.build_outcome.ltd_date_created

    native_build_id = await _seed_native_release_build(
        db_session, project_id=project_id, git_ref="15.2.1"
    )
    drift = datetime(2026, 9, 20, 8, 0, tzinfo=UTC)
    assert drift > max(ltd_release.date_rebuilt, ltd_build_date)
    async with db_session.begin():
        await EditionStore(
            session=db_session, logger=structlog.get_logger("test")
        ).set_current_build(
            edition_id=release_id,
            build_id=native_build_id,
            skip_date_guard=True,
        )
        await db_session.execute(
            update(SqlBuild)
            .where(SqlBuild.id == keeper_build_id)
            .values(date_created=drift, date_completed=drift)
        )
        await db_session.execute(
            update(SqlEdition)
            .where(
                SqlEdition.project_id == project_id,
                SqlEdition.slug.in_(["15", "15.2"]),
            )
            .values(date_updated=drift)
        )
    async with db_session.begin():
        build_version = await _read_row_version(
            db_session, SqlBuild, keeper_build_id
        )
        aggregate_versions = await _read_aggregate_versions(
            db_session, project_id=project_id
        )

    second = await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")

    (outcome,) = second.edition_outcomes
    assert outcome.build_outcome is not None
    assert outcome.build_outcome.short_circuited is True
    assert outcome.build_outcome.docverse_build_id == keeper_build_id
    assert outcome.dates_restamped is False
    async with db_session.begin():
        assert (
            await _read_row_version(db_session, SqlBuild, keeper_build_id)
            == build_version
        )
        assert (
            await _read_aggregate_versions(db_session, project_id=project_id)
            == aggregate_versions
        )


@pytest.mark.asyncio
async def test_aggregate_on_a_shared_build_keeps_the_earliest_release_date(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """Two releases converged onto one build do not fight over ``15.2``.

    ``15.2.0`` and ``15.2.1`` carry identical bytes, so ``sync_build``
    converges both onto one Docverse build and both visits find ``15``
    and ``15.2`` on "their" build. Stamped verbatim, each release would
    overwrite the other's date on every poll, and every poll would
    report a restamp. The aggregates keep the earlier release's date,
    like the shared build itself, and a repeat run writes nothing.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-agg-clock-shared")
    project_id = await _seed_project(db_session, org_id=org_id)
    later = "2026-06-01T12:00:00.000000+00:00"
    _seed_ltd_two_releases(
        mock_discovery,
        first_ref="15.2.0",
        second_ref="15.2.1",
        second_date_rebuilt=later,
    )
    earlier = LtdEdition.model_validate(
        _version_edition_payload(slug="15.2.0", git_ref="15.2.0")
    ).date_rebuilt
    assert earlier is not None
    assert earlier < datetime.fromisoformat(later)
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>same</html>",
        "pipelines/builds/44/index.html": b"<html>same</html>",
    }

    first = await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")

    assert (
        len(
            {
                o.build_outcome.docverse_build_id
                for o in first.edition_outcomes
                if o.build_outcome is not None
            }
        )
        == 1
    )
    async with db_session.begin():
        for slug in ("15", "15.2"):
            _, date_updated = await _read_edition_clock(
                db_session, project_id=project_id, slug=slug
            )
            assert date_updated == earlier

    second = await _build_service(
        db_session, http_client, MockObjectStore(), source_objects
    ).sync_project(org_id=org_id, ltd_slug="pipelines")

    assert [o.dates_restamped for o in second.edition_outcomes] == [
        False,
        False,
    ]


# ---------------------------------------------------------------------------
# Aggregate repointing under the EDITION_UPDATE advisory lock (#524). A
# project mid-migration publishes natively while keeper-sync still polls, so
# the aggregate's version-guard read and its pointer write have to be atomic
# against ``build_processing`` / ``publish_edition``, which take the same
# lock.
# ---------------------------------------------------------------------------


class _CompetingWriterLockService(LockService):
    """Lock service that lands a competing commit at acquire time.

    Stands in for the native ``build_processing`` path having won the
    race for an aggregate's ``EDITION_UPDATE`` lock: by the time
    keeper-sync gets inside the lock, the aggregate already points at a
    newer release. ``acquire`` deliberately does *not* delegate to the
    real :class:`LockService` — the double exists to control what is
    committed while the lock is notionally held, not to exercise
    Postgres advisory locks (``tests/services/locks_integration_test.py``
    covers those).
    """

    def __init__(
        self,
        session: AsyncSession,
        logger: structlog.stdlib.BoundLogger,
        on_acquire: Callable[[LockKey], Awaitable[None]],
    ) -> None:
        super().__init__(session=session, logger=logger)
        self._on_acquire = on_acquire
        self.acquired: list[LockKey] = []

    @asynccontextmanager
    async def acquire(self, lock_key: LockKey) -> AsyncGenerator[None]:
        self.acquired.append(lock_key)
        await self._on_acquire(lock_key)
        yield


async def _seed_native_release_build(
    session: AsyncSession, *, project_id: int, git_ref: str
) -> int:
    """Create a completed build on *git_ref*, as a native upload would."""
    logger = structlog.get_logger("test")
    build_store = BuildStore(session=session, logger=logger)
    async with session.begin():
        build = await build_store.create(
            project_id=project_id,
            project_slug="pipelines",
            data=BuildCreate(
                git_ref=git_ref,
                content_hash="sha256:" + "b" * 64,
            ),
            uploader="native",
        )
        await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.processing
        )
        await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.completed
        )
    return build.id


@pytest.mark.asyncio
async def test_sync_aggregate_rereads_pointer_under_edition_lock(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A native repoint landing before the lock is granted is not undone.

    Reproduces the mid-migration regression: keeper-sync reads ``15``,
    the native path publishes ``15.9.9`` onto it, and keeper-sync then
    writes its older ``15.0.0`` build over the top — dropping ``/v/15``
    back a release until the next one ships. The guard read has to
    happen *inside* the ``EDITION_UPDATE`` lock, and has to see the
    other writer's committed row rather than the copy this session
    already loaded.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-agg-lock")

    project_id = await _seed_project(db_session, org_id=org_id)
    native_build_id = await _seed_native_release_build(
        db_session, project_id=project_id, git_ref="15.9.9"
    )

    repointed: list[int] = []

    async def _repoint_major_aggregate(lock_key: LockKey) -> None:
        """Commit the native pointer move, once, from another session.

        Fires on the first acquisition that finds ``15`` on disk — the
        lock keeper-sync takes to decide that aggregate's pointer — and
        then disarms, so a later acquisition cannot paper over a
        keeper-sync write that should never have happened.
        """
        if repointed:
            return
        async for other in db_session_dependency():
            store = EditionStore(
                session=other, logger=structlog.get_logger("test")
            )
            async with other.begin():
                major = await store.get_by_slug(
                    project_id=project_id, slug="15"
                )
                if major is None:
                    continue
                await store.set_current_build(
                    edition_id=major.id,
                    build_id=native_build_id,
                    skip_date_guard=True,
                )
                repointed.append(major.id)

    _seed_ltd_one_edition(
        mock_discovery,
        edition_payload=_version_edition_payload(
            slug="15.0.0", git_ref="15.0.0"
        ),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    lock_service = _CompetingWriterLockService(
        db_session, structlog.get_logger("test"), _repoint_major_aggregate
    )
    service = _build_service(
        db_session,
        http_client,
        object_store,
        source_objects,
        lock_service=lock_service,
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        release = await edition_store.get_by_slug(
            project_id=project_id, slug="15.0.0"
        )
        major = await edition_store.get_by_slug(
            project_id=project_id, slug="15"
        )
        minor = await edition_store.get_by_slug(
            project_id=project_id, slug="15.0"
        )
    assert release is not None
    assert release.current_build_id is not None
    assert major is not None
    assert repointed == [major.id]
    # The native ``15.9.9`` pointer survives: the version guard ran on
    # the row as it stood inside the lock, not on the pre-lock read.
    assert major.current_build_id == native_build_id
    # The minor aggregate has no competing writer, so it still advances.
    assert minor is not None
    assert minor.current_build_id == release.current_build_id
    # The lock keyed on the aggregate really was taken.
    assert (
        LockKey.for_edition_update(
            org_id=org_id, project_id=project_id, edition_id=major.id
        )
        in lock_service.acquired
    )


_NO_INSTALLATION_MESSAGE = (
    "Keeper sync: project has no GitHub App installation, live refs"
    " unavailable for this pass"
)
"""The debug line ``_fetch_live_refs`` logs in place of a tokenless read."""


def _github_api_calls(mock_github: GitHubMock) -> list[httpx.Request]:
    """Return the requests the shared router saw for the GitHub API.

    The router also serves LTD and discovery, so the GitHub calls are
    picked out by host.
    """
    github_host = httpx2.URL(GITHUB_API_BASE_URL).host
    return [
        call.request
        for call in mock_github.router.calls
        if call.request.url.host == github_host
    ]


async def _record_installation(
    session: AsyncSession, *, project_id: int, installation_id: int
) -> None:
    """Record the ids a resolve would for the ``pipelines`` project."""
    project_store = ProjectStore(
        session=session, logger=structlog.get_logger("test")
    )
    async with session.begin():
        recorded = await project_store.update_github_metadata(
            project_id=project_id,
            expected_owner=_LSST_OWNER,
            expected_repo=_LSST_REPO,
            installation_id=installation_id,
            owner_id=1,
            repo_id=1,
        )
    assert recorded


def _record_installation_on_create(
    session: AsyncSession, mock_github: GitHubMock
) -> ProjectCreatedCallback:
    """Install the App on each project the sync creates, at once.

    Production's ``on_project_created`` enqueues the resolve that
    records a new project's installation id within minutes; this one
    records it before the sync carries on, so the creating visit already
    reads the live ref set with the installation's token. A project
    without an installation id is not read at all (PRD #817), so every
    test of the fetched-ref paths wires this in.
    """
    installation_id = mock_github.seed_installation(_LSST_OWNER, _LSST_REPO)

    async def record(project: Project) -> None:
        await _record_installation(
            session, project_id=project.id, installation_id=installation_id
        )

    return record


@pytest.mark.asyncio
async def test_proactive_ref_deleted_tombstones_and_skips_sync_edition(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
) -> None:
    """A draft tracking a missing GitHub branch is tombstoned pre-import.

    Seeds an org with ``RefDeletedRule`` configured, an LTD product
    whose ``doc_repo`` is a GitHub repo the App is installed on, and a
    draft edition tracking a branch that no longer exists on GitHub.
    The proactive evaluator must tombstone the draft
    ``lifecycle_preemptive``, skip its ``sync_edition`` call entirely
    (no Docverse edition row, no LTD build endpoint hit, no bytes in the
    destination store), and sync the main edition normally.
    """
    async with db_session.begin():
        org_id = await _seed_org(
            db_session,
            slug="ks-proactive-ref",
            lifecycle_rules=LifecycleRuleSet(root=[RefDeletedRule()]),
        )

    draft_payload = _load("edition_branch_git_refs.json")
    # Track a branch that the GitHub mock will NOT list as live.
    draft_payload["tracked_refs"] = ["tickets/DM-deleted"]
    _seed_two_editions_main_and_draft(
        mock_discovery, draft_payload=draft_payload
    )
    _seed_github_refs(
        mock_github.router,
        owner=_LSST_OWNER,
        repo=_LSST_REPO,
        branches=["main"],
        tags=[],
    )
    # Track the draft build endpoint so we can prove it was not fetched.
    draft_build_route = mock_discovery.get(f"{LTD_BASE}/builds/43")

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>draft</html>",
    }
    resolver, fetcher, tombstone_service = _make_proactive_deps(
        session=db_session,
        http_client=http_client,
        mock_github=mock_github,
    )
    service = _build_service(
        db_session,
        http_client,
        object_store,
        source_objects,
        binding_resolver=resolver,
        ref_set_fetcher=fetcher,
        tombstone_service=tombstone_service,
        on_project_created=_record_installation_on_create(
            db_session, mock_github
        ),
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    # Only the main edition produced an outcome — the draft was
    # tombstoned pre-import and skipped.
    assert len(result.edition_outcomes) == 1
    assert result.edition_outcomes[0].docverse_slug == "__main"

    # The draft's LTD build endpoint was never fetched.
    assert draft_build_route.call_count == 0

    # No draft edition row was created in Docverse.
    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    state_store = KeeperSyncStateStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        draft = await edition_store.get_by_slug(
            project_id=project.id, slug="u-jsick-feature"
        )
        assert draft is None

        # ...but the tombstone state row IS present.
        tombstone = await state_store.get(
            org_id=org_id,
            resource_type=ResourceType.edition,
            ltd_id=2,
            include_tombstoned=True,
        )
        assert tombstone is not None
        assert tombstone.date_tombstoned is not None
        assert tombstone.tombstone_reason == (
            TombstoneReason.lifecycle_preemptive.value
        )
        # The note names the rule that vetoed the import (PRD #830).
        assert tombstone.tombstone_note == "ref_deleted"
        # No Docverse row was created — the tombstone is a pure veto.
        assert tombstone.docverse_id is None

    # No draft bytes landed in the destination object store.
    assert not any(
        k.startswith("pipelines/builds/43") for k in object_store.objects
    )


@pytest.mark.asyncio
async def test_proactive_draft_inactivity_tombstones_and_skips(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
) -> None:
    """A draft past its inactivity threshold is tombstoned pre-import.

    ``draft_inactivity`` does not read ``live_refs`` — the rule fires
    purely on edition kind + age. This test seeds GitHub refs so the
    binding resolves cleanly, then backdates the LTD draft's
    ``date_rebuilt`` / ``date_created`` well past the configured
    inactivity threshold so the proactive evaluator tombstones it.
    """
    async with db_session.begin():
        org_id = await _seed_org(
            db_session,
            slug="ks-proactive-stale",
            lifecycle_rules=LifecycleRuleSet(
                root=[DraftInactivityRule(max_days_inactive=30)]
            ),
        )

    draft_payload = _load("edition_branch_git_refs.json")
    # Backdate ``date_rebuilt`` and ``date_created`` past the threshold.
    stale_date = (datetime.now(tz=UTC) - timedelta(days=60)).isoformat()
    draft_payload["date_rebuilt"] = stale_date
    draft_payload["date_created"] = stale_date
    _seed_two_editions_main_and_draft(
        mock_discovery, draft_payload=draft_payload
    )
    _seed_github_refs(
        mock_github.router,
        owner=_LSST_OWNER,
        repo=_LSST_REPO,
        branches=["main", "u/jsick/feature"],
        tags=[],
    )
    draft_build_route = mock_discovery.get(f"{LTD_BASE}/builds/43")

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>draft</html>",
    }
    resolver, fetcher, tombstone_service = _make_proactive_deps(
        session=db_session,
        http_client=http_client,
        mock_github=mock_github,
    )
    service = _build_service(
        db_session,
        http_client,
        object_store,
        source_objects,
        binding_resolver=resolver,
        ref_set_fetcher=fetcher,
        tombstone_service=tombstone_service,
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    # Only the main edition produced an outcome.
    assert len(result.edition_outcomes) == 1
    assert result.edition_outcomes[0].docverse_slug == "__main"
    assert draft_build_route.call_count == 0

    state_store = KeeperSyncStateStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        tombstone = await state_store.get(
            org_id=org_id,
            resource_type=ResourceType.edition,
            ltd_id=2,
            include_tombstoned=True,
        )
        assert tombstone is not None
        assert tombstone.tombstone_reason == (
            TombstoneReason.lifecycle_preemptive.value
        )
        assert tombstone.tombstone_note == "draft_inactivity"


@pytest.mark.asyncio
async def test_proactive_draft_inactivity_exempts_version_slugged_edition(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
) -> None:
    """A stale version-slugged LTD edition is imported, not tombstoned.

    This is the regression the PRD was written for: the transient
    edition the proactive pass evaluates used to be hardcoded
    ``draft``, so ``draft_inactivity`` tombstoned every old LTD release
    ``lifecycle_preemptive`` and it never imported. The transient now
    derives ``release`` from the tracked ref, and ``draft_inactivity``
    only matches drafts — so age is irrelevant here.
    """
    async with db_session.begin():
        org_id = await _seed_org(
            db_session,
            slug="ks-proactive-release",
            lifecycle_rules=LifecycleRuleSet(
                root=[DraftInactivityRule(max_days_inactive=30)]
            ),
        )

    release_payload = _version_edition_payload(slug="15.2.1", git_ref="15.2.1")
    # Far older than the inactivity threshold — under the old
    # derivation this alone was enough to tombstone the edition.
    stale_date = (datetime.now(tz=UTC) - timedelta(days=900)).isoformat()
    release_payload["date_rebuilt"] = stale_date
    release_payload["date_created"] = stale_date
    _seed_two_editions_main_and_draft(
        mock_discovery, draft_payload=release_payload
    )
    _seed_github_refs(
        mock_github.router,
        owner=_LSST_OWNER,
        repo=_LSST_REPO,
        branches=["main"],
        tags=["15.2.1"],
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    resolver, fetcher, tombstone_service = _make_proactive_deps(
        session=db_session,
        http_client=http_client,
        mock_github=mock_github,
    )
    service = _build_service(
        db_session,
        http_client,
        object_store,
        source_objects,
        binding_resolver=resolver,
        ref_set_fetcher=fetcher,
        tombstone_service=tombstone_service,
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    # Both editions synced — the release was never vetoed.
    assert len(result.edition_outcomes) == 2
    assert "15.2.1" in {o.docverse_slug for o in result.edition_outcomes}

    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    state_store = KeeperSyncStateStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        state = await state_store.get(
            org_id=org_id,
            resource_type=ResourceType.edition,
            ltd_id=2,
            include_tombstoned=True,
        )
        assert state is not None
        assert state.date_tombstoned is None

        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        edition = await edition_store.get_by_slug(
            project_id=project.id, slug="15.2.1"
        )
        assert edition is not None
        assert edition.kind == EditionKind.release


@pytest.mark.asyncio
async def test_proactive_keep_proceeds_through_sync_edition(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
) -> None:
    """A draft whose ref still exists is NOT tombstoned and syncs normally.

    ``RefDeletedRule`` is configured. GitHub lists the draft's branch
    as live, so the proactive evaluator returns KEEP and the regular
    ``sync_edition`` flow imports the edition + build.
    """
    async with db_session.begin():
        org_id = await _seed_org(
            db_session,
            slug="ks-proactive-keep",
            lifecycle_rules=LifecycleRuleSet(root=[RefDeletedRule()]),
        )

    draft_payload = _load("edition_branch_git_refs.json")
    draft_payload["tracked_refs"] = ["u/jsick/feature"]
    _seed_two_editions_main_and_draft(
        mock_discovery, draft_payload=draft_payload
    )
    _seed_github_refs(
        mock_github.router,
        owner=_LSST_OWNER,
        repo=_LSST_REPO,
        branches=["main", "u/jsick/feature"],
        tags=[],
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>draft</html>",
    }
    resolver, fetcher, tombstone_service = _make_proactive_deps(
        session=db_session,
        http_client=http_client,
        mock_github=mock_github,
    )
    service = _build_service(
        db_session,
        http_client,
        object_store,
        source_objects,
        binding_resolver=resolver,
        ref_set_fetcher=fetcher,
        tombstone_service=tombstone_service,
        on_project_created=_record_installation_on_create(
            db_session, mock_github
        ),
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    # Both editions produced outcomes — the draft was kept and synced.
    assert len(result.edition_outcomes) == 2
    outcome_slugs = {o.docverse_slug for o in result.edition_outcomes}
    assert "__main" in outcome_slugs
    assert "u-jsick-feature" in outcome_slugs

    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    state_store = KeeperSyncStateStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        draft = await edition_store.get_by_slug(
            project_id=project.id, slug="u-jsick-feature"
        )
        assert draft is not None
        # No tombstone for the kept edition.
        state = await state_store.get(
            org_id=org_id,
            resource_type=ResourceType.edition,
            ltd_id=2,
            include_tombstoned=True,
        )
        assert state is not None
        assert state.date_tombstoned is None


@pytest.mark.asyncio
async def test_proactive_build_history_orphan_never_fires(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
) -> None:
    """``build_history_orphan`` is excluded from the proactive filter.

    Even when configured on the org, the rule must NOT fire during
    ``sync_project`` — it matches against the Docverse build-history
    chain that does not exist until import, and is owned by the
    post-import ``lifecycle_eval`` pass. The draft edition syncs
    normally despite the rule being configured.
    """
    async with db_session.begin():
        org_id = await _seed_org(
            db_session,
            slug="ks-proactive-orphan",
            lifecycle_rules=LifecycleRuleSet(
                root=[BuildHistoryOrphanRule(min_position=1, min_age_days=0)]
            ),
        )

    draft_payload = _load("edition_branch_git_refs.json")
    _seed_two_editions_main_and_draft(
        mock_discovery, draft_payload=draft_payload
    )
    _seed_github_refs(
        mock_github.router,
        owner=_LSST_OWNER,
        repo=_LSST_REPO,
        branches=["main"],
        tags=[],
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>draft</html>",
    }
    resolver, fetcher, tombstone_service = _make_proactive_deps(
        session=db_session,
        http_client=http_client,
        mock_github=mock_github,
    )
    service = _build_service(
        db_session,
        http_client,
        object_store,
        source_objects,
        binding_resolver=resolver,
        ref_set_fetcher=fetcher,
        tombstone_service=tombstone_service,
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    # Both editions synced; no tombstone written.
    assert len(result.edition_outcomes) == 2
    state_store = KeeperSyncStateStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        draft_state = await state_store.get(
            org_id=org_id,
            resource_type=ResourceType.edition,
            ltd_id=2,
            include_tombstoned=True,
        )
        assert draft_state is not None
        assert draft_state.date_tombstoned is None


@pytest.mark.asyncio
async def test_proactive_fetch_failure_disables_ref_deleted_only(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
) -> None:
    """A 500 from GitHub falls through to KEEP; editions sync normally.

    The proactive evaluator's ``RepositoryRefFetchError`` handling
    leaves ``live_refs`` unset, which disables ``ref_deleted`` for
    this project pass. The draft tracking a ref that would otherwise
    look deleted is therefore kept (and synced); the regular
    ``git_ref_audit`` cron catches up later if needed. The failure is
    the installed project's one warning, naming its installation.
    """
    async with db_session.begin():
        org_id = await _seed_org(
            db_session,
            slug="ks-proactive-fetch-fail",
            lifecycle_rules=LifecycleRuleSet(root=[RefDeletedRule()]),
        )

    draft_payload = _load("edition_branch_git_refs.json")
    draft_payload["tracked_refs"] = ["tickets/DM-anything"]
    _seed_two_editions_main_and_draft(
        mock_discovery, draft_payload=draft_payload
    )
    # 500 on the heads endpoint → RepositoryRefFetchError → live_refs
    # stays unset → ref_deleted disabled.
    mock_github.router.get(
        f"{GITHUB_API_BASE_URL}/repos/{_LSST_OWNER}/{_LSST_REPO}"
        "/git/matching-refs/heads"
    ).mock(return_value=httpx.Response(500, json={"message": "boom"}))

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>draft</html>",
    }
    resolver, fetcher, tombstone_service = _make_proactive_deps(
        session=db_session,
        http_client=http_client,
        mock_github=mock_github,
    )
    service = _build_service(
        db_session,
        http_client,
        object_store,
        source_objects,
        binding_resolver=resolver,
        ref_set_fetcher=fetcher,
        tombstone_service=tombstone_service,
        on_project_created=_record_installation_on_create(
            db_session, mock_github
        ),
    )

    with structlog.testing.capture_logs() as logs:
        result = await service.sync_project(
            org_id=org_id, ltd_slug="pipelines"
        )

    # Both editions synced — fetch failure did not abort the pass.
    assert len(result.edition_outcomes) == 2
    assert [
        (log["log_level"], log["installation_id"], log["project"])
        for log in logs
        if log["event"]
        == (
            "Keeper sync: GitHub ref fetch failed, live refs unavailable"
            " for this pass"
        )
    ] == [("warning", mock_github.default_installation_id, "pipelines")]
    assert not [
        log for log in logs if log["event"] == _NO_INSTALLATION_MESSAGE
    ]
    state_store = KeeperSyncStateStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        draft_state = await state_store.get(
            org_id=org_id,
            resource_type=ResourceType.edition,
            ltd_id=2,
            include_tombstoned=True,
        )
        assert draft_state is not None
        assert draft_state.date_tombstoned is None


@pytest.mark.asyncio
async def test_proactive_no_binding_skips_fetch_and_syncs(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
) -> None:
    """A project with no GitHub binding skips the fetch entirely.

    Substitutes a non-GitHub ``doc_repo`` (parses to ``None`` via
    ``parse_github_url``) so the resolved binding is ``None``. The
    proactive evaluator must not call GitHub for that project; the
    ``ref_deleted`` rule simply does not fire and editions sync
    normally.
    """
    async with db_session.begin():
        org_id = await _seed_org(
            db_session,
            slug="ks-proactive-no-binding",
            lifecycle_rules=LifecycleRuleSet(root=[RefDeletedRule()]),
        )

    product_payload = _load("product_pipelines.json")
    product_payload["doc_repo"] = "https://gitlab.example.com/lsst/pipelines"
    draft_payload = _load("edition_branch_git_refs.json")
    draft_payload["tracked_refs"] = ["tickets/DM-anything"]
    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=product_payload)
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200,
            json={
                "editions": [
                    f"{LTD_BASE}/editions/1",
                    f"{LTD_BASE}/editions/2",
                ]
            },
        )
    )
    mock_discovery.get(f"{LTD_BASE}/editions/1").mock(
        return_value=httpx.Response(
            200, json=_load("edition_main_git_refs.json")
        )
    )
    mock_discovery.get(f"{LTD_BASE}/builds/42").mock(
        return_value=httpx.Response(200, json=_load("build.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/editions/2").mock(
        return_value=httpx.Response(200, json=draft_payload)
    )
    draft_build = _load("build.json")
    draft_build["self_url"] = f"{LTD_BASE}/builds/43"
    draft_build["bucket_root_dir"] = "pipelines/builds/43"
    mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=draft_build)
    )
    # Seed the GitHub refs endpoints so we can prove they were NOT
    # called by the proactive evaluator (the project has no GitHub
    # binding, so no resolve / fetch happens).
    heads_route, tags_route = _seed_github_refs(
        mock_github.router,
        owner=_LSST_OWNER,
        repo=_LSST_REPO,
        branches=["main"],
        tags=[],
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>draft</html>",
    }
    resolver, fetcher, tombstone_service = _make_proactive_deps(
        session=db_session,
        http_client=http_client,
        mock_github=mock_github,
    )
    service = _build_service(
        db_session,
        http_client,
        object_store,
        source_objects,
        binding_resolver=resolver,
        ref_set_fetcher=fetcher,
        tombstone_service=tombstone_service,
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert len(result.edition_outcomes) == 2
    # GitHub endpoints were never called.
    assert heads_route.call_count == 0
    assert tags_route.call_count == 0


@pytest.mark.asyncio
async def test_proactive_no_installation_skips_fetch_and_syncs(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
) -> None:
    """A bound project without an installation id is never read.

    The project is bound to a GitHub repository, but nothing has
    recorded its ``github_installation_id`` — the App is not installed
    there, or the resolve has not run yet — so there is no token to read
    with. An anonymous read would draw on the 60-an-hour budget every
    pod behind the NAT address shares (PRD #817), so the pre-fetch makes
    no GitHub request at all. ``ref_deleted`` stays inert, the draft
    tracking a ref GitHub no longer lists syncs, and the skip leaves one
    debug line rather than a ``GitHub ref fetch failed`` warning.
    """
    async with db_session.begin():
        org_id = await _seed_org(
            db_session,
            slug="ks-proactive-no-installation",
            lifecycle_rules=LifecycleRuleSet(root=[RefDeletedRule()]),
        )

    draft_payload = _load("edition_branch_git_refs.json")
    draft_payload["tracked_refs"] = ["tickets/DM-deleted"]
    _seed_two_editions_main_and_draft(
        mock_discovery, draft_payload=draft_payload
    )
    _seed_github_refs(
        mock_github.router,
        owner=_LSST_OWNER,
        repo=_LSST_REPO,
        branches=["main"],
    )

    resolver, fetcher, tombstone_service = _make_proactive_deps(
        session=db_session,
        http_client=http_client,
        mock_github=mock_github,
    )
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {
            "pipelines/builds/42/index.html": b"<html>main</html>",
            "pipelines/builds/43/index.html": b"<html>draft</html>",
        },
        binding_resolver=resolver,
        ref_set_fetcher=fetcher,
        tombstone_service=tombstone_service,
    )

    with structlog.testing.capture_logs() as logs:
        result = await service.sync_project(
            org_id=org_id, ltd_slug="pipelines"
        )

    assert _github_api_calls(mock_github) == []
    assert len(result.edition_outcomes) == 2
    skips = [log for log in logs if log["event"] == _NO_INSTALLATION_MESSAGE]
    assert [
        (
            log["log_level"],
            log["project"],
            log["project_id"],
            log["owner"],
            log["repo"],
        )
        for log in skips
    ] == [
        (
            "debug",
            "pipelines",
            result.docverse_project_id,
            _LSST_OWNER,
            _LSST_REPO,
        )
    ]
    assert not [
        log
        for log in logs
        if log["event"].startswith("Keeper sync: GitHub ref fetch failed")
    ]
    state_store = KeeperSyncStateStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        draft_state = await state_store.get(
            org_id=org_id,
            resource_type=ResourceType.edition,
            ltd_id=2,
            include_tombstoned=True,
        )
    assert draft_state is not None
    assert draft_state.date_tombstoned is None


_EMPTY_REPOSITORY_MESSAGE = (
    "Keeper sync: GitHub repository is empty, live refs unavailable for"
    " this pass"
)
"""The debug line ``_fetch_live_refs`` logs for an empty repository."""


def _seed_empty_github_repository(router: respx.Router) -> respx.Route:
    """Answer the ``pipelines`` repository's ref endpoints with 409.

    GitHub's answer on the git-data ref endpoints of a repository that
    has no commits yet ("Git Repository is empty", PRD #821). Returns the
    heads route, the one the fetcher reads first.
    """
    routes = [
        router.get(
            f"{GITHUB_API_BASE_URL}/repos/{_LSST_OWNER}/{_LSST_REPO}"
            f"/git/matching-refs/{ref_kind}"
        ).mock(
            return_value=httpx.Response(
                409, json={"message": "Git Repository is empty."}
            )
        )
        for ref_kind in ("heads", "tags")
    ]
    return routes[0]


@pytest.mark.asyncio
async def test_proactive_empty_repository_skips_quietly_and_syncs(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
) -> None:
    """A repository without commits leaves live refs unknown, quietly.

    GitHub answers the ref endpoints of a repository that has no commits
    yet with 409 (PRD #821). The visit goes exactly as after a failed
    fetch — ``ref_deleted`` stays inert and the draft tracking a ref
    GitHub does not list syncs — but the skip is one debug line, not a
    warning: an empty repository is a state of the repository, not a
    failed read.
    """
    async with db_session.begin():
        org_id = await _seed_org(
            db_session,
            slug="ks-proactive-empty-repo",
            lifecycle_rules=LifecycleRuleSet(root=[RefDeletedRule()]),
        )

    draft_payload = _load("edition_branch_git_refs.json")
    draft_payload["tracked_refs"] = ["tickets/DM-deleted"]
    _seed_two_editions_main_and_draft(
        mock_discovery, draft_payload=draft_payload
    )
    heads_route = _seed_empty_github_repository(mock_github.router)

    resolver, fetcher, tombstone_service = _make_proactive_deps(
        session=db_session,
        http_client=http_client,
        mock_github=mock_github,
    )
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {
            "pipelines/builds/42/index.html": b"<html>main</html>",
            "pipelines/builds/43/index.html": b"<html>draft</html>",
        },
        binding_resolver=resolver,
        ref_set_fetcher=fetcher,
        tombstone_service=tombstone_service,
        on_project_created=_record_installation_on_create(
            db_session, mock_github
        ),
    )

    with structlog.testing.capture_logs() as logs:
        result = await service.sync_project(
            org_id=org_id, ltd_slug="pipelines"
        )

    assert heads_route.call_count == 1
    assert len(result.edition_outcomes) == 2
    skips = [log for log in logs if log["event"] == _EMPTY_REPOSITORY_MESSAGE]
    assert [
        (
            log["log_level"],
            log["owner"],
            log["repo"],
            log["installation_id"],
            log["project_id"],
            log["project"],
        )
        for log in skips
    ] == [
        (
            "debug",
            _LSST_OWNER,
            _LSST_REPO,
            mock_github.default_installation_id,
            result.docverse_project_id,
            "pipelines",
        )
    ]
    assert not [log for log in logs if log["log_level"] == "warning"]
    state_store = KeeperSyncStateStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        draft_state = await state_store.get(
            org_id=org_id,
            resource_type=ResourceType.edition,
            ltd_id=2,
            include_tombstoned=True,
        )
    assert draft_state is not None
    assert draft_state.date_tombstoned is None


@pytest.mark.asyncio
async def test_proactive_fetch_resumes_once_the_installation_is_recorded(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
) -> None:
    """The sync after a resolve records the installation reads the refs.

    The first visit has no token and skips the fetch. Once the App is
    installed and the project's resolve records its installation id, the
    next visit reads the ref set with that installation's token — the
    skip needs no other intervention to undo.
    """
    async with db_session.begin():
        org_id = await _seed_org(
            db_session,
            slug="ks-proactive-installed-later",
            lifecycle_rules=LifecycleRuleSet(root=[RefDeletedRule()]),
        )
    _seed_two_editions_main_and_draft(mock_discovery)
    heads_route, tags_route = _seed_github_refs(
        mock_github.router,
        owner=_LSST_OWNER,
        repo=_LSST_REPO,
        branches=["main", "u/jsick/feature"],
    )
    resolver, fetcher, tombstone_service = _make_proactive_deps(
        session=db_session,
        http_client=http_client,
        mock_github=mock_github,
    )
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        {
            "pipelines/builds/42/index.html": b"<html>main</html>",
            "pipelines/builds/43/index.html": b"<html>draft</html>",
        },
        binding_resolver=resolver,
        ref_set_fetcher=fetcher,
        tombstone_service=tombstone_service,
    )
    first = await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    assert first.docverse_project_id is not None
    assert heads_route.call_count == 0
    installation_id = mock_github.seed_installation(
        _LSST_OWNER, _LSST_REPO, token="ghs_installed_later"
    )
    await _record_installation(
        db_session,
        project_id=first.docverse_project_id,
        installation_id=installation_id,
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert heads_route.call_count == 1
    assert tags_route.call_count == 1
    assert heads_route.calls.last.request.headers["authorization"] == (
        "Bearer ghs_installed_later"
    )


@pytest.mark.asyncio
async def test_proactive_ref_set_fetched_once_per_sync_project(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
) -> None:
    """The ref set is fetched exactly once even with many editions.

    Seeds five LTD editions (one main + four drafts); the GitHub
    matching-refs endpoints must each be hit exactly once across the
    whole ``sync_project`` invocation, demonstrating the per-project
    cache the PRD calls out for GitHub API budget reasons.
    """
    async with db_session.begin():
        org_id = await _seed_org(
            db_session,
            slug="ks-proactive-once",
            lifecycle_rules=LifecycleRuleSet(root=[RefDeletedRule()]),
        )

    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    edition_urls = [f"{LTD_BASE}/editions/{i}" for i in range(1, 6)]
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(200, json={"editions": edition_urls})
    )
    # main → /editions/1, /builds/42
    mock_discovery.get(f"{LTD_BASE}/editions/1").mock(
        return_value=httpx.Response(
            200, json=_load("edition_main_git_refs.json")
        )
    )
    mock_discovery.get(f"{LTD_BASE}/builds/42").mock(
        return_value=httpx.Response(200, json=_load("build.json"))
    )
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
    }
    # Four drafts, each on its own ref; all four refs are live so they
    # KEEP and proceed to sync_edition.
    for i, ref in enumerate(["feat-a", "feat-b", "feat-c", "feat-d"], start=2):
        draft_payload = _load("edition_branch_git_refs.json")
        draft_payload["self_url"] = f"{LTD_BASE}/editions/{i}"
        draft_payload["slug"] = f"u-jsick-{ref}"
        draft_payload["title"] = f"u/jsick/{ref}"
        draft_payload["tracked_refs"] = [ref]
        build_id = 100 + i
        draft_payload["build_url"] = f"{LTD_BASE}/builds/{build_id}"
        mock_discovery.get(f"{LTD_BASE}/editions/{i}").mock(
            return_value=httpx.Response(200, json=draft_payload)
        )
        draft_build = _load("build.json")
        draft_build["self_url"] = f"{LTD_BASE}/builds/{build_id}"
        draft_build["bucket_root_dir"] = f"pipelines/builds/{build_id}"
        mock_discovery.get(f"{LTD_BASE}/builds/{build_id}").mock(
            return_value=httpx.Response(200, json=draft_build)
        )
        source_objects[f"pipelines/builds/{build_id}/index.html"] = (
            f"<html>{ref}</html>".encode()
        )

    heads_route, tags_route = _seed_github_refs(
        mock_github.router,
        owner=_LSST_OWNER,
        repo=_LSST_REPO,
        branches=["main", "feat-a", "feat-b", "feat-c", "feat-d"],
        tags=[],
    )

    object_store = MockObjectStore()
    resolver, fetcher, tombstone_service = _make_proactive_deps(
        session=db_session,
        http_client=http_client,
        mock_github=mock_github,
    )
    service = _build_service(
        db_session,
        http_client,
        object_store,
        source_objects,
        binding_resolver=resolver,
        ref_set_fetcher=fetcher,
        tombstone_service=tombstone_service,
        on_project_created=_record_installation_on_create(
            db_session, mock_github
        ),
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    # All five editions synced.
    assert len(result.edition_outcomes) == 5
    # GitHub refs endpoints each hit exactly once.
    assert heads_route.call_count == 1
    assert tags_route.call_count == 1


def _seed_ltd_main_tracking_master(mock_discovery: respx.Router) -> LtdEdition:
    """Stub LTD's view of a project renamed from ``master`` to ``main``.

    LTD Keeper never learns of a default-branch rename, so its ``main``
    edition keeps naming ``master`` and serving the last ``master``
    build. Returns the LTD edition as the service parses it, for tests
    that drive :meth:`KeeperSyncService.sync_edition` directly.
    """
    edition_payload = _load("edition_main_git_refs.json")
    edition_payload["tracked_refs"] = ["master"]
    build_payload = _load("build.json")
    build_payload["git_refs"] = ["master"]
    _seed_ltd(
        mock_discovery,
        edition_main=edition_payload,
        build_payload=build_payload,
    )
    return LtdEdition.model_validate(edition_payload)


_RENAMED_SOURCE_OBJECTS = {
    "pipelines/builds/42/index.html": b"<html>master</html>",
}


async def _learn_default_branch(
    session: AsyncSession, *, org_id: int, value: str
) -> Project:
    """Record the ``pipelines`` project's default branch; return it fresh."""
    project_store = ProjectStore(
        session=session, logger=structlog.get_logger("test")
    )
    async with session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        await project_store.set_github_default_branch(
            project_id=project.id, value=value
        )
        learned = await project_store.get_by_id(project.id)
    assert learned is not None
    return learned


async def _read_main_edition(
    session: AsyncSession, *, project_id: int
) -> Edition:
    edition_store = EditionStore(
        session=session, logger=structlog.get_logger("test")
    )
    async with session.begin():
        main = await edition_store.get_by_slug(
            project_id=project_id, slug=DEFAULT_EDITION_SLUG
        )
    assert main is not None
    return main


@pytest.mark.asyncio
async def test_sync_edition_keeps_main_on_the_default_branch_after_a_rename(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A gone LTD ``master`` does not revert a converged ``__main``.

    The ``repository.edited`` webhook rewrites ``__main`` to ``main``,
    but LTD still says ``master``, and ``sync_edition`` realigns
    ``__main``'s tracking with LTD on every visit (PRD #721). With the
    project's default branch known and ``master`` absent from the live
    ref set, the visit tracks ``main`` — and so does every visit after.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-default-branch")
    ltd_main = _seed_ltd_main_tracking_master(mock_discovery)
    service = _build_service(
        db_session, http_client, MockObjectStore(), _RENAMED_SOURCE_OBJECTS
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    project = await _learn_default_branch(
        db_session, org_id=org_id, value="main"
    )

    for _ in range(2):
        await service.sync_edition(
            org_id=org_id,
            project=project,
            ltd_edition=ltd_main,
            live_refs=frozenset({"main"}),
        )
        main = await _read_main_edition(db_session, project_id=project.id)
        assert main.tracking_mode == TrackingMode.git_ref
        assert main.tracking_params == {"git_ref": "main"}


@pytest.mark.asyncio
async def test_sync_edition_annotates_what_ltd_tracks_after_a_rename(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """``annotations.ltd_tracked_refs`` keeps recording LTD's own ref.

    ``__main`` follows the default branch, but the state row is the
    record of what LTD said — ``master`` — for reversibility.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-default-branch-ann")
    ltd_main = _seed_ltd_main_tracking_master(mock_discovery)
    service = _build_service(
        db_session, http_client, MockObjectStore(), _RENAMED_SOURCE_OBJECTS
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    project = await _learn_default_branch(
        db_session, org_id=org_id, value="main"
    )

    await service.sync_edition(
        org_id=org_id,
        project=project,
        ltd_edition=ltd_main,
        live_refs=frozenset({"main"}),
    )

    state_store = KeeperSyncStateStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        state = await state_store.get(
            org_id=org_id,
            resource_type=ResourceType.edition,
            ltd_id=ltd_main.ltd_id,
        )
    assert state is not None
    assert state.annotations is not None
    assert state.annotations["ltd_tracked_refs"] == ["master"]


@pytest.mark.asyncio
async def test_sync_edition_without_live_refs_keeps_ltd_tracking(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """No live ref set is no evidence ``master`` is gone.

    A project whose ref fetch failed or is unconfigured keeps mirroring
    LTD, as it did before the default branch was ever recorded.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-default-branch-norefs")
    ltd_main = _seed_ltd_main_tracking_master(mock_discovery)
    service = _build_service(
        db_session, http_client, MockObjectStore(), _RENAMED_SOURCE_OBJECTS
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    project = await _learn_default_branch(
        db_session, org_id=org_id, value="main"
    )

    await service.sync_edition(
        org_id=org_id, project=project, ltd_edition=ltd_main, live_refs=None
    )

    main = await _read_main_edition(db_session, project_id=project.id)
    assert main.tracking_params == {"git_ref": "master"}


async def _rewrite_main_elsewhere(
    session: AsyncSession, *, project_id: int, git_ref: str
) -> None:
    """Stand in for another trigger rewriting ``__main``'s tracked ref.

    The ``repository.edited`` webhook, the resolve, and the audit all
    converge ``__main`` through ``DefaultBranchService``, which writes
    exactly this.
    """
    edition_store = EditionStore(
        session=session, logger=structlog.get_logger("test")
    )
    async with session.begin():
        main = await edition_store.get_by_slug(
            project_id=project_id, slug=DEFAULT_EDITION_SLUG
        )
        assert main is not None
        await edition_store.update_tracking(
            edition_id=main.id,
            tracking_mode=TrackingMode.git_ref,
            tracking_params={"git_ref": git_ref},
        )


@pytest.mark.parametrize(
    "live_refs",
    [
        pytest.param(None, id="live-refs-unavailable"),
        pytest.param(frozenset({"main", "master"}), id="old-branch-kept"),
    ],
)
@pytest.mark.asyncio
async def test_sync_edition_keeps_a_converged_main_on_the_default_branch(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    live_refs: frozenset[str] | None,
) -> None:
    """A ``__main`` another trigger converged is not reverted to LTD's ref.

    The webhook rewrote ``__main`` to ``main`` (the column is ``main``),
    but LTD still says ``master``. Neither a visit with no live ref set
    nor one where ``master`` was kept alive is evidence against what the
    webhook recorded, and the audit would never move ``__main`` back off
    a live ``master`` — so keeper-sync keeps it on ``main`` and says so.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-default-branch-conv")
    ltd_main = _seed_ltd_main_tracking_master(mock_discovery)
    service = _build_service(
        db_session, http_client, MockObjectStore(), _RENAMED_SOURCE_OBJECTS
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    project = await _learn_default_branch(
        db_session, org_id=org_id, value="main"
    )
    await _rewrite_main_elsewhere(
        db_session, project_id=project.id, git_ref="main"
    )

    with structlog.testing.capture_logs() as logs:
        await service.sync_edition(
            org_id=org_id,
            project=project,
            ltd_edition=ltd_main,
            live_refs=live_refs,
        )

    main = await _read_main_edition(db_session, project_id=project.id)
    assert main.tracking_mode == TrackingMode.git_ref
    assert main.tracking_params == {"git_ref": "main"}
    derivations = [
        log
        for log in logs
        if log["event"] == "Derived keeper-sync edition tracking and kind"
    ]
    assert [log["tracking_source"] for log in derivations] == ["converged"]


@pytest.mark.parametrize(
    ("live_refs", "source", "git_ref"),
    [
        pytest.param(
            frozenset({"main"}),
            TrackingDerivationSource.default_branch,
            "main",
            id="default_branch",
        ),
        pytest.param(
            frozenset({"main", "master"}),
            TrackingDerivationSource.ltd,
            "master",
            id="ltd",
        ),
    ],
)
@pytest.mark.asyncio
async def test_sync_edition_logs_the_source_of_the_tracking_it_writes(
    *,
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    live_refs: frozenset[str],
    source: TrackingDerivationSource,
    git_ref: str,
) -> None:
    """The derivation line's ``tracking_source`` is the derivation's own.

    ``sync_edition`` logs the source ``map_edition_tracking`` reported
    alongside the pair it wrote, rather than deriving it a second time,
    so the logged provenance and the ``git_ref`` written cannot drift.
    """
    async with db_session.begin():
        org_id = await _seed_org(
            db_session, slug=f"ks-tracking-source-{git_ref}"
        )
    ltd_main = _seed_ltd_main_tracking_master(mock_discovery)
    service = _build_service(
        db_session, http_client, MockObjectStore(), _RENAMED_SOURCE_OBJECTS
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    project = await _learn_default_branch(
        db_session, org_id=org_id, value="main"
    )
    before = await _read_main_edition(db_session, project_id=project.id)
    derivation = map_edition_tracking(
        ltd_main,
        default_branch=project.github_default_branch,
        live_refs=live_refs,
        current_tracking=(before.tracking_mode, before.tracking_params),
    )
    assert derivation.source is source

    with structlog.testing.capture_logs() as logs:
        await service.sync_edition(
            org_id=org_id,
            project=project,
            ltd_edition=ltd_main,
            live_refs=live_refs,
        )

    derivations = [
        log
        for log in logs
        if log["event"] == "Derived keeper-sync edition tracking and kind"
    ]
    assert [
        (log["tracking_source"], log["git_ref"]) for log in derivations
    ] == [(derivation.source.value, derivation.tracking_params["git_ref"])]
    main = await _read_main_edition(db_session, project_id=project.id)
    assert main.tracking_params == {"git_ref": git_ref}


_MAIN_DRAFT_LTD_ID = 900
"""LTD id of the synced ``main`` draft :func:`_seed_main_draft` seeds."""


async def _seed_main_draft(
    session: AsyncSession, *, org_id: int, project_id: int
) -> int:
    """Seed the ``main`` draft a rename leaves beside ``__main``.

    Builds on the new default branch match no ``__main`` still tracking
    ``master``, so tracking auto-creates this draft for them. It carries
    a ``keeper_sync_state`` row so a test can read the tombstone reason
    its retirement records.
    """
    logger = structlog.get_logger("test")
    edition_store = EditionStore(session=session, logger=logger)
    state_store = KeeperSyncStateStore(session=session, logger=logger)
    async with session.begin():
        draft = await edition_store.create(
            project_id=project_id,
            data=EditionCreate(
                slug="main",
                title="main",
                kind=EditionKind.draft,
                tracking_mode=TrackingMode.git_ref,
                tracking_params={"git_ref": "main"},
            ),
        )
        await state_store.upsert(
            org_id=org_id,
            resource_type=ResourceType.edition,
            ltd_id=_MAIN_DRAFT_LTD_ID,
            ltd_slug="main-draft",
            docverse_id=draft.id,
        )
    return draft.id


@pytest.mark.asyncio
async def test_sync_edition_moving_main_retires_the_duplicate_draft(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """Keeper-sync's own move onto the default branch retires the draft.

    With ``master`` gone from the live set, the visit itself moves
    ``__main`` from ``master`` to ``main`` (``default_branch``). The
    ``main`` draft would then match every push alongside ``__main``, so
    it is retired the way ``DefaultBranchService`` retires it after its
    own rewrite: soft-deleted as a lifecycle delete and unpublished.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-default-branch-retire")
    ltd_main = _seed_ltd_main_tracking_master(mock_discovery)
    unpublisher = _RecordingUnpublisher()
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        _RENAMED_SOURCE_OBJECTS,
        draft_retirer=_build_draft_retirer(db_session, unpublisher),
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    project = await _learn_default_branch(
        db_session, org_id=org_id, value="main"
    )
    draft_id = await _seed_main_draft(
        db_session, org_id=org_id, project_id=project.id
    )

    await service.sync_edition(
        org_id=org_id,
        project=project,
        ltd_edition=ltd_main,
        live_refs=frozenset({"main"}),
    )

    main = await _read_main_edition(db_session, project_id=project.id)
    assert main.tracking_params == {"git_ref": "main"}
    assert unpublisher.calls == [(org_id, "pipelines", "main")]
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    state_store = KeeperSyncStateStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        assert await edition_store.get_by_id(draft_id) is None
        state = await state_store.get(
            org_id=org_id,
            resource_type=ResourceType.edition,
            ltd_id=_MAIN_DRAFT_LTD_ID,
            include_tombstoned=True,
        )
    assert state is not None
    assert state.tombstone_reason == TombstoneReason.lifecycle_delete.value


def _trace_tracking_writes(
    monkeypatch: pytest.MonkeyPatch, trace: list[str]
) -> None:
    """Record each ``update_tracking`` call into *trace*.

    Interleaved with a :class:`RecordingLockService`'s ``enter:`` /
    ``exit:`` entries on the same list, so a test can tell which locks
    were held around a tracking write.
    """
    original = EditionStore.update_tracking

    async def _traced(
        self: EditionStore,
        *,
        edition_id: int,
        tracking_mode: TrackingMode,
        tracking_params: dict[str, Any],
    ) -> None:
        trace.append(f"update_tracking:{edition_id}")
        await original(
            self,
            edition_id=edition_id,
            tracking_mode=tracking_mode,
            tracking_params=tracking_params,
        )

    monkeypatch.setattr(EditionStore, "update_tracking", _traced)


@pytest.mark.asyncio
async def test_sync_edition_writes_main_tracking_under_its_lock(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A tracking write on ``__main`` holds the edition's ``EDITION_UPDATE``.

    The key ``DefaultBranchService`` holds for its rewrite, so a
    keeper-sync visit and the ``repository.edited`` webhook cannot
    interleave their writes of ``__main``'s tracked ref.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-default-branch-lock")
    ltd_main = _seed_ltd_main_tracking_master(mock_discovery)
    trace: list[str] = []
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        _RENAMED_SOURCE_OBJECTS,
        lock_service=RecordingLockService(
            session=db_session,
            logger=structlog.get_logger("test"),
            events=[],
            trace=trace,
        ),
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    project = await _learn_default_branch(
        db_session, org_id=org_id, value="main"
    )
    main = await _read_main_edition(db_session, project_id=project.id)
    trace.clear()
    _trace_tracking_writes(monkeypatch, trace)

    await service.sync_edition(
        org_id=org_id,
        project=project,
        ltd_edition=ltd_main,
        live_refs=frozenset({"main"}),
    )

    lock_id = LockKey.for_edition_update(
        org_id=org_id, project_id=project.id, edition_id=main.id
    ).lock_id
    write = trace.index(f"update_tracking:{main.id}")
    assert f"enter:{lock_id}" in trace[:write], (
        "__main tracking write ran with no EDITION_UPDATE lock held"
    )
    assert f"exit:{lock_id}" in trace[write + 1 :], (
        "EDITION_UPDATE lock released before the __main tracking write"
    )


@pytest.mark.asyncio
async def test_sync_edition_respects_a_rewrite_landing_while_it_waits(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """The tracking is re-derived from ``__main`` as the lock finds it.

    An operator pinned ``__main`` to ``docs``, so this visit sets out to
    realign it with LTD's ``master``. The webhook wins the race for the
    lock and converges ``__main`` on ``main``; inside the lock the visit
    sees that, and keeps ``main`` rather than overwrite it with the
    ``master`` it derived before the wait.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-default-branch-race")
    ltd_main = _seed_ltd_main_tracking_master(mock_discovery)
    await _build_service(
        db_session, http_client, MockObjectStore(), _RENAMED_SOURCE_OBJECTS
    ).sync_project(org_id=org_id, ltd_slug="pipelines")
    project = await _learn_default_branch(
        db_session, org_id=org_id, value="main"
    )
    await _rewrite_main_elsewhere(
        db_session, project_id=project.id, git_ref="docs"
    )

    async def webhook_wins(_key: LockKey) -> None:
        await _rewrite_main_elsewhere(
            db_session, project_id=project.id, git_ref="main"
        )

    lock_service = _CompetingWriterLockService(
        session=db_session,
        logger=structlog.get_logger("test"),
        on_acquire=webhook_wins,
    )
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        _RENAMED_SOURCE_OBJECTS,
        lock_service=lock_service,
    )

    await service.sync_edition(
        org_id=org_id, project=project, ltd_edition=ltd_main, live_refs=None
    )

    main = await _read_main_edition(db_session, project_id=project.id)
    assert main.tracking_params == {"git_ref": "main"}
    assert lock_service.acquired == [
        LockKey.for_edition_update(
            org_id=org_id, project_id=project.id, edition_id=main.id
        )
    ]


@pytest.mark.asyncio
async def test_sync_edition_leaves_matching_main_tracking_unwritten(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A visit whose derivation already matches writes nothing.

    ``__main`` tracks LTD's ``master`` after the first sync, and with no
    live ref set the next visit maps ``master`` again, so it has nothing
    to realign: no tracking write, and no lock taken to make one.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-default-branch-noop")
    ltd_main = _seed_ltd_main_tracking_master(mock_discovery)
    events: list[LockEvent] = []
    trace: list[str] = []
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        _RENAMED_SOURCE_OBJECTS,
        lock_service=RecordingLockService(
            session=db_session,
            logger=structlog.get_logger("test"),
            events=events,
            trace=trace,
        ),
    )
    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    assert result.docverse_project_id is not None
    main = await _read_main_edition(
        db_session, project_id=result.docverse_project_id
    )
    assert main.tracking_params == {"git_ref": "master"}
    events.clear()
    trace.clear()
    _trace_tracking_writes(monkeypatch, trace)
    project = await _learn_default_branch(
        db_session, org_id=org_id, value="main"
    )

    await service.sync_edition(
        org_id=org_id, project=project, ltd_edition=ltd_main, live_refs=None
    )

    assert f"update_tracking:{main.id}" not in trace
    main_key = LockKey.for_edition_update(
        org_id=org_id, project_id=project.id, edition_id=main.id
    )
    assert main_key not in {event.lock_key for event in events}


def _build_ref_aware_service(
    *,
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_github: GitHubMock,
) -> KeeperSyncService:
    """Build a service wired with the GitHub ref-fetch collaborators.

    The project it creates gets an installation id at once (see
    :func:`_record_installation_on_create`), so its ref set is read.
    """
    resolver, fetcher, tombstone_service = _make_proactive_deps(
        session=db_session,
        http_client=http_client,
        mock_github=mock_github,
    )
    return _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        _RENAMED_SOURCE_OBJECTS,
        binding_resolver=resolver,
        ref_set_fetcher=fetcher,
        tombstone_service=tombstone_service,
        on_project_created=_record_installation_on_create(
            db_session, mock_github
        ),
    )


@pytest.mark.parametrize(
    "lifecycle_rules",
    [
        pytest.param(None, id="no-lifecycle-rules"),
        pytest.param(
            LifecycleRuleSet(root=[RefDeletedRule()]), id="ref-deleted-rule"
        ),
    ],
)
@pytest.mark.asyncio
async def test_sync_project_converges_main_with_one_ref_fetch(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
    lifecycle_rules: LifecycleRuleSet | None,
) -> None:
    """``sync_project`` hands ``sync_edition`` the live ref set, once.

    With a ``ref_deleted`` rule the proactive lifecycle pass has already
    fetched the set, and ``__main``'s tracking reuses it. Without one
    the pass never fetches, so ``sync_project`` fetches it for LTD's
    ``main`` edition alone — otherwise a project with no lifecycle rules
    would revert the webhook's ``__main`` on every visit. Either way the
    renamed project converges on ``main`` for one GitHub round-trip.
    """
    async with db_session.begin():
        org_id = await _seed_org(
            db_session,
            slug="ks-default-branch-sync",
            lifecycle_rules=lifecycle_rules,
        )
    _seed_ltd_main_tracking_master(mock_discovery)
    heads_route, tags_route = _seed_github_refs(
        mock_github.router,
        owner=_LSST_OWNER,
        repo=_LSST_REPO,
        branches=["main"],
    )
    service = _build_ref_aware_service(
        db_session=db_session, http_client=http_client, mock_github=mock_github
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    project = await _learn_default_branch(
        db_session, org_id=org_id, value="main"
    )
    heads_before = heads_route.call_count
    tags_before = tags_route.call_count

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    main = await _read_main_edition(db_session, project_id=project.id)
    assert main.tracking_params == {"git_ref": "main"}
    assert heads_route.call_count - heads_before == 1
    assert tags_route.call_count - tags_before == 1


@pytest.mark.asyncio
async def test_sync_project_keeps_ltd_main_tracking_on_an_empty_repository(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
) -> None:
    """A 409 from the ref endpoints is no evidence LTD's ref is gone.

    ``GET /repos`` reports a default branch even for a repository with
    no commits yet, so the column can say ``main`` while LTD's ``main``
    edition tracks ``master``. The ref endpoints answer 409 (PRD #821),
    so the visit has no live ref set and ``__main`` keeps LTD's
    ``master``, exactly as after a failed fetch.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-default-branch-empty")
    _seed_ltd_main_tracking_master(mock_discovery)
    heads_route = _seed_empty_github_repository(mock_github.router)
    service = _build_ref_aware_service(
        db_session=db_session, http_client=http_client, mock_github=mock_github
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    project = await _learn_default_branch(
        db_session, org_id=org_id, value="main"
    )

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert heads_route.call_count == 1
    main = await _read_main_edition(db_session, project_id=project.id)
    assert main.tracking_params == {"git_ref": "master"}


@pytest.mark.asyncio
async def test_sync_project_skips_ref_fetch_before_default_branch_is_known(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
) -> None:
    """No lifecycle rules and a ``NULL`` column cost no GitHub call.

    The live ref set only matters to ``__main`` once the project's
    default branch is known and differs from LTD's ref, so a project
    that has not learned it syncs without touching GitHub, as before.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-default-branch-null")
    _seed_ltd_main_tracking_master(mock_discovery)
    heads_route, tags_route = _seed_github_refs(
        mock_github.router,
        owner=_LSST_OWNER,
        repo=_LSST_REPO,
        branches=["main"],
    )
    service = _build_ref_aware_service(
        db_session=db_session, http_client=http_client, mock_github=mock_github
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert result.edition_failures == ()
    assert result.docverse_project_id is not None
    main = await _read_main_edition(
        db_session, project_id=result.docverse_project_id
    )
    assert main.tracking_params == {"git_ref": "master"}
    assert heads_route.call_count == 0
    assert tags_route.call_count == 0


@pytest.mark.asyncio
async def test_sync_edition_isolates_aggregate_backfill_failure(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A raising aggregate backfill must not discard the edition sync.

    The backfill runs *after* ``sync_build`` has committed the build row
    and pointed the edition at it. Letting its exception escape would
    hand the whole edition to ``sync_project``'s per-edition boundary:
    no ``EditionSyncOutcome``, so ``on_edition_synced`` never enqueues
    the publish and the tail-end self-heal (which iterates only
    ``edition_outcomes``) cannot recover it — an edition whose content
    imported completely would be reported failed and never published.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-agg-isolate")

    _seed_two_editions_main_and_draft(
        mock_discovery,
        draft_payload=_version_edition_payload(
            slug="15.2.1", git_ref="15.2.1"
        ),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    service = _build_service(
        db_session, http_client, object_store, source_objects
    )

    # Fail per-aggregate rather than stubbing the whole backfill, so the
    # real semver guards still run: ``__main`` is not a release and never
    # reaches this, and only the ``15.2.1`` release edition's backfill
    # blows up — the shape of the transient DB error this boundary
    # exists to absorb.
    async def _raising_ensure_aggregate(**kwargs: object) -> None:
        msg = "aggregate backfill blew up"
        raise RuntimeError(msg)

    monkeypatch.setattr(
        service, "_ensure_aggregate_edition", _raising_ensure_aggregate
    )

    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)

    published: list[str] = []

    async def on_edition_synced(outcome: object) -> None:
        published.append(outcome.docverse_slug)  # type: ignore[attr-defined]

    result = await service.sync_project(
        org_id=org_id,
        ltd_slug="pipelines",
        on_edition_synced=on_edition_synced,
    )

    # The edition sync is *not* converted into a failure.
    assert result.edition_failures == ()
    outcomes = {o.docverse_slug: o for o in result.edition_outcomes}
    assert set(outcomes) == {"__main", "15.2.1"}
    release_outcome = outcomes["15.2.1"]
    assert release_outcome.build_outcome is not None
    assert release_outcome.build_outcome.docverse_build_id is not None
    # No aggregates moved, because the backfill never got that far.
    assert release_outcome.aggregate_outcomes == ()

    # The publish enqueue still fires for the successfully-synced edition.
    assert published == ["__main", "15.2.1"]

    # The failure is still visible to an operator via Sentry.
    assert len(captured) == 1
    assert isinstance(captured[0], RuntimeError)

    # The edition really did import: it points at its copied build.
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        release = await edition_store.get_by_slug(
            project_id=project.id, slug="15.2.1"
        )
    assert release is not None
    assert release.current_build_id is not None


async def _manifest_hash_of(source: _FakeLtdSource, *, prefix: str) -> str:
    """Hash ``prefix`` through a throwaway copier, uploading nothing."""
    copier = BuildContentCopier(
        source=source,
        destination=MockObjectStore(),
        logger=structlog.get_logger("test"),
    )
    return await copier.compute_manifest_hash(source_prefix=prefix)


@pytest.mark.asyncio
async def test_denied_build_prefix_recovers_from_edition_prefix(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """An ``AccessDenied`` build prefix syncs from ``<product>/v/<slug>/``.

    LTD's earliest build uploads carry no public-read object ACL, but the
    publish step's copy under the edition prefix does — that copy is what
    Fastly serves (#516). The recovered build must carry the *edition*
    prefix's manifest hash, because those are the bytes that were
    uploaded, and the state row must record where they came from.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-denied-recover")

    _seed_two_editions_main_and_draft(
        mock_discovery,
        draft_payload=_version_edition_payload(slug="0.3.0", git_ref="0.3.0"),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        # The un-ACL'd build upload: listable, never readable.
        "pipelines/builds/43/index.html": b"<html>denied</html>",
        # LTD's published copy of the same build, which is public.
        "pipelines/v/0.3.0/index.html": b"<html>release</html>",
        "pipelines/v/0.3.0/assets/app.js": b"console.log(1)",
    }
    source = _FakeLtdSource(
        source_objects, denied_prefixes=frozenset({"pipelines/builds/43/"})
    )
    service = _build_service(
        db_session, http_client, object_store, source_objects, source=source
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    assert result.edition_failures == ()

    edition_prefix_hash = await _manifest_hash_of(
        source, prefix="pipelines/v/0.3.0/"
    )

    logger = structlog.get_logger("test")
    project_store = ProjectStore(session=db_session, logger=logger)
    edition_store = EditionStore(session=db_session, logger=logger)
    build_store = BuildStore(session=db_session, logger=logger)
    state_store = KeeperSyncStateStore(session=db_session, logger=logger)

    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        release = await edition_store.get_by_slug(
            project_id=project.id, slug="0.3.0"
        )
        assert release is not None
        assert release.current_build_id is not None
        build = await build_store.get_by_id(release.current_build_id)
        assert build is not None
        assert build.status == BuildStatus.completed
        # Hash and copy read the same prefix: the stored hash is the
        # edition prefix's manifest, not the denied build prefix's.
        assert build.content_hash == edition_prefix_hash
        assert build.object_count == 2

        # Provenance: the bytes did not come from ``bucket_root_dir``.
        state = await state_store.get(
            org_id=org_id, resource_type=ResourceType.build, ltd_id=43
        )
        assert state is not None
        assert state.annotations is not None
        assert state.annotations["ltd_source_prefix"] == "pipelines/v/0.3.0/"
        assert state.annotations["ltd_source_prefix_origin"] == "edition"

    # The uploaded bytes are the edition prefix's, so the manifest hash
    # really does describe what landed in the destination.
    uploaded = {
        key: value
        for key, value in object_store.objects.items()
        if key.startswith(build.storage_prefix)
    }
    assert len(uploaded) == 2
    index_key = next(k for k in uploaded if k.endswith("/index.html"))
    assert uploaded[index_key].data == b"<html>release</html>"


@pytest.mark.asyncio
async def test_readable_build_prefix_never_consults_edition_prefix(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A readable build prefix is the only prefix a sync touches.

    The fallback is a recovery path, not a new default: projects whose
    build prefixes read fine must produce the same hash from the same
    prefix as before #516, with no extra bucket traffic.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-readable-build")

    _seed_two_editions_main_and_draft(
        mock_discovery,
        draft_payload=_version_edition_payload(slug="0.3.0", git_ref="0.3.0"),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>release</html>",
        # Present but irrelevant: nothing should read the published copy.
        "pipelines/v/0.3.0/index.html": b"<html>stale</html>",
    }
    source = _FakeLtdSource(source_objects)
    service = _build_service(
        db_session, http_client, object_store, source_objects, source=source
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    assert result.edition_failures == ()

    assert "pipelines/builds/43/" in source.listed_prefixes
    assert not [
        p for p in source.listed_prefixes if p.startswith("pipelines/v/")
    ]

    build_prefix_hash = await _manifest_hash_of(
        source, prefix="pipelines/builds/43/"
    )
    logger = structlog.get_logger("test")
    project_store = ProjectStore(session=db_session, logger=logger)
    edition_store = EditionStore(session=db_session, logger=logger)
    build_store = BuildStore(session=db_session, logger=logger)
    state_store = KeeperSyncStateStore(session=db_session, logger=logger)
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        release = await edition_store.get_by_slug(
            project_id=project.id, slug="0.3.0"
        )
        assert release is not None
        assert release.current_build_id is not None
        build = await build_store.get_by_id(release.current_build_id)
        assert build is not None
        assert build.content_hash == build_prefix_hash

        state = await state_store.get(
            org_id=org_id, resource_type=ResourceType.build, ltd_id=43
        )
        assert state is not None
        assert state.annotations is not None
        assert state.annotations["ltd_source_prefix"] == "pipelines/builds/43/"
        assert state.annotations["ltd_source_prefix_origin"] == "build"


@pytest.mark.asyncio
async def test_empty_build_prefix_does_not_trigger_edition_fallback(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """An empty build prefix is not a denial, so no fallback fires.

    The recovery path is scoped to ``AccessDenied`` specifically: a
    missing or empty build prefix keeps today's behavior (an empty
    manifest), rather than silently importing whatever the edition
    prefix happens to hold.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-empty-build")

    _seed_two_editions_main_and_draft(
        mock_discovery,
        draft_payload=_version_edition_payload(slug="0.3.0", git_ref="0.3.0"),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        # Nothing at all under pipelines/builds/43/.
        "pipelines/v/0.3.0/index.html": b"<html>published</html>",
    }
    source = _FakeLtdSource(source_objects)
    service = _build_service(
        db_session, http_client, object_store, source_objects, source=source
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    assert result.edition_failures == ()
    assert not [
        p for p in source.listed_prefixes if p.startswith("pipelines/v/")
    ]

    logger = structlog.get_logger("test")
    project_store = ProjectStore(session=db_session, logger=logger)
    edition_store = EditionStore(session=db_session, logger=logger)
    build_store = BuildStore(session=db_session, logger=logger)
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        release = await edition_store.get_by_slug(
            project_id=project.id, slug="0.3.0"
        )
        assert release is not None
        assert release.current_build_id is not None
        build = await build_store.get_by_id(release.current_build_id)
        assert build is not None
        assert build.object_count == 0


@pytest.mark.asyncio
async def test_main_edition_denial_does_not_try_the_edition_prefix(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """LTD serves the default edition from the product root, not ``v/``.

    So a denied ``main`` build has no published sibling to recover from
    and must keep failing its edition rather than importing some other
    prefix's content. ``main`` is this product's only edition, so the
    run imports nothing — but a denial is a permanent per-edition fault,
    not an outage, so it stays on the partial-success path instead of
    failing the job the tier cron would then replay identically forever.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-main-denied")

    _seed_ltd(mock_discovery)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>denied</html>",
        "pipelines/v/main/index.html": b"<html>not the main edition</html>",
    }
    source = _FakeLtdSource(
        source_objects, denied_prefixes=frozenset({"pipelines/builds/42/"})
    )
    service = _build_service(
        db_session, http_client, object_store, source_objects, source=source
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert len(result.edition_failures) == 1
    failure = result.edition_failures[0]
    assert failure.ltd_edition_slug == "main"
    assert failure.error_type == "LtdSourceAccessDeniedError"
    assert not [
        p for p in source.listed_prefixes if p.startswith("pipelines/v/")
    ]
    assert object_store.objects == {}


@pytest.mark.asyncio
async def test_denied_build_prefix_with_empty_edition_prefix_still_fails(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """An empty edition prefix is not a recovery; the denial stands.

    Importing a zero-object build would turn a loud, retryable
    ``AccessDenied`` into an edition that looks synced and serves 404s,
    so the fallback only counts when it actually finds content.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-empty-fallback")

    _seed_two_editions_main_and_draft(
        mock_discovery,
        draft_payload=_version_edition_payload(slug="0.3.0", git_ref="0.3.0"),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>denied</html>",
        # Nothing was ever published under pipelines/v/0.3.0/.
    }
    source = _FakeLtdSource(
        source_objects, denied_prefixes=frozenset({"pipelines/builds/43/"})
    )
    service = _build_service(
        db_session, http_client, object_store, source_objects, source=source
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert len(result.edition_failures) == 1
    failure = result.edition_failures[0]
    assert failure.ltd_edition_slug == "0.3.0"
    assert failure.error_type == "LtdSourceAccessDeniedError"
    # The fallback was attempted, and found nothing.
    assert "pipelines/v/0.3.0/" in source.listed_prefixes

    logger = structlog.get_logger("test")
    project_store = ProjectStore(session=db_session, logger=logger)
    edition_store = EditionStore(session=db_session, logger=logger)
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        release = await edition_store.get_by_slug(
            project_id=project.id, slug="0.3.0"
        )
    assert release is not None
    assert release.current_build_id is None


@pytest.mark.asyncio
async def test_denied_build_prefix_with_cache_only_edition_prefix_fails(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """An edition prefix holding only build caches recovers nothing.

    The copier drops excluded cache paths before hashing (PRD #853), so
    a ``v/`` prefix whose only keys are ``.doctrees/`` pickles and
    ``.buildinfo`` hashes as empty and the ``AccessDenied`` stands,
    rather than importing a build with no servable content.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-cache-only-fallback")

    _seed_two_editions_main_and_draft(
        mock_discovery,
        draft_payload=_version_edition_payload(slug="0.3.0", git_ref="0.3.0"),
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>denied</html>",
        "pipelines/v/0.3.0/.doctrees": b"",
        "pipelines/v/0.3.0/.doctrees/environment.pickle": b"pickle",
        "pipelines/v/0.3.0/.buildinfo": b"# Sphinx build info",
    }
    source = _FakeLtdSource(
        source_objects, denied_prefixes=frozenset({"pipelines/builds/43/"})
    )
    service = _build_service(
        db_session, http_client, object_store, source_objects, source=source
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert len(result.edition_failures) == 1
    failure = result.edition_failures[0]
    assert failure.ltd_edition_slug == "0.3.0"
    assert failure.error_type == "LtdSourceAccessDeniedError"
    # The fallback was attempted, and found only caches.
    assert "pipelines/v/0.3.0/" in source.listed_prefixes
    assert not [key for key in object_store.objects if "/.doctrees" in key]


_REPUBLISHED_EDITION_PREFIX = "pipelines/v/0.3.0/"


def _seed_republish_race(
    mock_discovery: respx.Router,
    *,
    no_date_rebuilt: bool = False,
) -> tuple[dict[str, bytes], _FakeLtdSource, Callable[[str], None]]:
    """Set up a denied build whose ``v/`` prefix republishes mid-sync.

    Returns the mutable source objects, the LTD source over them, and
    the ``after_manifest_hash`` hook that overwrites the edition prefix
    once — reproducing an LTD republish that lands between the hash
    keeper-sync resolved on and the copy that reads the bytes.

    ``no_date_rebuilt`` nulls the LTD edition's rebuild timestamp,
    reproducing LTD's oldest editions — the same population whose
    un-ACL'd build uploads force the ``v/`` fallback in the first place.
    """
    draft_payload = _version_edition_payload(slug="0.3.0", git_ref="0.3.0")
    if no_date_rebuilt:
        draft_payload["date_rebuilt"] = None
    _seed_two_editions_main_and_draft(
        mock_discovery, draft_payload=draft_payload
    )
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        # The un-ACL'd build upload that forces the ``v/`` fallback.
        "pipelines/builds/43/index.html": b"<html>denied</html>",
        f"{_REPUBLISHED_EDITION_PREFIX}index.html": b"<html>release v1</html>",
    }
    source = _FakeLtdSource(
        source_objects, denied_prefixes=frozenset({"pipelines/builds/43/"})
    )
    republished = False

    def republish(prefix: str) -> None:
        nonlocal republished
        if prefix != _REPUBLISHED_EDITION_PREFIX or republished:
            return
        republished = True
        source_objects[f"{_REPUBLISHED_EDITION_PREFIX}index.html"] = (
            b"<html>release v2</html>"
        )

    return source_objects, source, republish


@pytest.mark.asyncio
async def test_republish_between_hash_and_copy_clears_the_rebuilt_marker(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A mutated source prefix must not leave a converged-looking state.

    ``<product>/v/<slug>/`` is a live prefix LTD rewrites on every
    republish, so the hash keeper-sync resolves on and the bytes it
    later copies can come from two different publishes. When they do,
    the recorded hash must describe the *copied* bytes and the build's
    ``date_rebuilt_seen`` marker must not be written — writing it would
    claim LTD's current rebuild had been imported when what landed is a
    prefix state that no longer exists.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-republish-race")

    source_objects, source, republish = _seed_republish_race(mock_discovery)
    resolved_hash = await _manifest_hash_of(
        source, prefix=_REPUBLISHED_EDITION_PREFIX
    )

    object_store = MockObjectStore()
    service = _build_service(
        db_session,
        http_client,
        object_store,
        source_objects,
        source=source,
        after_manifest_hash=republish,
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    assert result.edition_failures == ()

    copied_hash = await _manifest_hash_of(
        source, prefix=_REPUBLISHED_EDITION_PREFIX
    )
    assert copied_hash != resolved_hash

    logger = structlog.get_logger("test")
    project_store = ProjectStore(session=db_session, logger=logger)
    edition_store = EditionStore(session=db_session, logger=logger)
    build_store = BuildStore(session=db_session, logger=logger)
    state_store = KeeperSyncStateStore(session=db_session, logger=logger)
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        release = await edition_store.get_by_slug(
            project_id=project.id, slug="0.3.0"
        )
        assert release is not None
        assert release.current_build_id is not None
        build = await build_store.get_by_id(release.current_build_id)
        assert build is not None
        # The bytes that landed are the republished ones, and that is
        # the hash both the build row and the state row carry.
        assert build.content_hash == copied_hash

        state = await state_store.get(
            org_id=org_id, resource_type=ResourceType.build, ltd_id=43
        )
        assert state is not None
        assert state.content_hash == copied_hash
        # No marker: the next poll re-resolves instead of concluding
        # LTD's current rebuild is already imported. The retraction is
        # recorded explicitly rather than left to the cleared column,
        # which an edition with no ``date_rebuilt`` cannot express.
        assert state.date_rebuilt_seen is None
        assert state.annotations is not None
        assert state.annotations["date_rebuilt_seen_retracted"] is True
        assert state.annotations["ltd_source_manifest_hash"] == resolved_hash


@pytest.mark.asyncio
async def test_republished_prefix_reconverges_on_the_next_sync(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """The retracted marker is what makes the following poll finish.

    Convergence, not just detection: once the prefix settles, the next
    sync re-resolves the edition (rather than short-circuiting on the
    marker), finds the hash it now reads already carried by the build
    the mutated run imported, and dedupes onto it — recording the
    rebuild marker without copying a single object again.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-republish-converge")

    source_objects, source, republish = _seed_republish_race(mock_discovery)
    object_store = MockObjectStore()
    service = _build_service(
        db_session,
        http_client,
        object_store,
        source_objects,
        source=source,
        after_manifest_hash=republish,
    )
    assert (
        await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    ).edition_failures == ()

    logger = structlog.get_logger("test")
    project_store = ProjectStore(session=db_session, logger=logger)
    edition_store = EditionStore(session=db_session, logger=logger)
    state_store = KeeperSyncStateStore(session=db_session, logger=logger)
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        release = await edition_store.get_by_slug(
            project_id=project.id, slug="0.3.0"
        )
        assert release is not None
    build_id_after_first = release.current_build_id
    assert build_id_after_first is not None
    objects_after_first = set(object_store.objects)
    prefixes_after_first = len(source.listed_prefixes)

    # Second poll, with the prefix now settled on the republished bytes.
    service = _build_service(
        db_session, http_client, object_store, source_objects, source=source
    )
    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    assert result.edition_failures == ()

    # It re-read the edition prefix instead of short-circuiting.
    assert (
        _REPUBLISHED_EDITION_PREFIX
        in source.listed_prefixes[prefixes_after_first:]
    )
    # ...and dedupe carried it: no object was copied a second time.
    assert set(object_store.objects) == objects_after_first

    async with db_session.begin():
        release = await edition_store.get_by_slug(
            project_id=project.id, slug="0.3.0"
        )
        assert release is not None
        assert release.current_build_id == build_id_after_first

        state = await state_store.get(
            org_id=org_id, resource_type=ResourceType.build, ltd_id=43
        )
        assert state is not None
        # The marker is back: this LTD rebuild really is imported now.
        assert state.date_rebuilt_seen is not None
        # And the forensic annotation is gone with the mutation it
        # described — annotations replace wholesale on a clean resolve.
        assert state.annotations is not None
        assert "ltd_source_manifest_hash" not in state.annotations


@pytest.mark.asyncio
async def test_republished_prefix_without_a_rebuilt_date_reconverges(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A retracted marker outranks LTD reporting no rebuild timestamp.

    ``LtdEdition.date_rebuilt`` is nullable, and the editions that
    report it null are the oldest uploads — precisely the ones whose
    un-ACL'd build prefixes send keeper-sync down the mutable ``v/``
    fallback. Comparing the retracted marker to LTD's timestamp on
    equality alone made ``None == None`` read as "already converged", so
    the poll after a mid-import republish short-circuited and the
    edition kept serving a prefix state that no longer exists. The
    retraction has to be distinguishable from a marker that matches.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-republish-nodate")

    source_objects, source, republish = _seed_republish_race(
        mock_discovery, no_date_rebuilt=True
    )
    object_store = MockObjectStore()
    service = _build_service(
        db_session,
        http_client,
        object_store,
        source_objects,
        source=source,
        after_manifest_hash=republish,
    )
    assert (
        await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    ).edition_failures == ()

    logger = structlog.get_logger("test")
    project_store = ProjectStore(session=db_session, logger=logger)
    edition_store = EditionStore(session=db_session, logger=logger)
    state_store = KeeperSyncStateStore(session=db_session, logger=logger)
    async with db_session.begin():
        project = await project_store.get_by_slug(
            org_id=org_id, slug="pipelines"
        )
        assert project is not None
        release = await edition_store.get_by_slug(
            project_id=project.id, slug="0.3.0"
        )
        assert release is not None
        state = await state_store.get(
            org_id=org_id, resource_type=ResourceType.build, ltd_id=43
        )
        assert state is not None
    build_id_after_first = release.current_build_id
    assert build_id_after_first is not None
    # Both the retracted marker and LTD's timestamp are null, so the
    # short-circuit cannot tell them apart on value alone.
    assert state.date_rebuilt_seen is None
    objects_after_first = set(object_store.objects)
    prefixes_after_first = len(source.listed_prefixes)

    # Second poll, with the prefix now settled on the republished bytes.
    service = _build_service(
        db_session, http_client, object_store, source_objects, source=source
    )
    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    assert result.edition_failures == ()

    # It re-read the edition prefix rather than short-circuiting on the
    # retracted marker...
    assert (
        _REPUBLISHED_EDITION_PREFIX
        in source.listed_prefixes[prefixes_after_first:]
    )
    # ...and dedupe carried it onto the build the mutated run imported.
    assert set(object_store.objects) == objects_after_first

    async with db_session.begin():
        release = await edition_store.get_by_slug(
            project_id=project.id, slug="0.3.0"
        )
        assert release is not None
        assert release.current_build_id == build_id_after_first

        state = await state_store.get(
            org_id=org_id, resource_type=ResourceType.build, ltd_id=43
        )
        assert state is not None
        assert state.annotations is not None
        # The retraction is spent: LTD still reports no rebuild
        # timestamp, but this resolution held, so the next poll is free
        # to short-circuit again.
        assert "date_rebuilt_seen_retracted" not in state.annotations
        assert "ltd_source_manifest_hash" not in state.annotations


@pytest.mark.asyncio
async def test_finalize_synced_build_does_not_deadlock_with_delete(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    http_client: httpx2.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A synced-build finalize and a project DELETE serialize.

    ``_finalize_synced_build`` is a composite writer: it stamps the
    placeholder build's hash, inventory and status — four locked writes
    on the ``builds`` row — and only then repoints the edition. Left to
    itself that transaction runs ``builds -> projects -> editions``,
    the reverse of the project soft-delete cascade, so a DELETE parked
    between its edition cascade and its build cascade would find the
    build row held by a finalize that was itself waiting for the
    project row the DELETE holds. PostgreSQL breaks that cycle by
    aborting one side, and ``keeper_sync_project`` runs with
    ``max_tries=1`` while ``delete_project`` simply 500s.

    Taking the project and edition rows at the head of the transaction
    turns the race into a wait, and the finalize — once it wakes —
    stands down on the build the cascade cancelled out from under it.
    """
    logger = structlog.get_logger("test")
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-deadlock")
        project_store = ProjectStore(session=db_session, logger=logger)
        edition_store = EditionStore(session=db_session, logger=logger)
        build_store = BuildStore(session=db_session, logger=logger)
        project = await project_store.create(
            org_id=org_id,
            data=ProjectCreate(
                slug="ks-deadlock-proj",
                title="Deadlock",
                source_url="https://example.com/example/repo",
            ),
        )
        edition = await edition_store.create_internal(
            project_id=project.id,
            slug=DEFAULT_EDITION_SLUG,
            title="Main",
            kind=EditionKind.main,
            tracking_mode=TrackingMode.git_ref,
            tracking_params={"git_ref": "main"},
        )
        build = await build_store.create(
            project_id=project.id,
            project_slug=project.slug,
            data=BuildCreate(
                git_ref="main",
                content_hash=PLACEHOLDER_CONTENT_HASH,
            ),
            uploader="keeper-sync",
        )

    # Park the DELETE between its edition cascade and its build
    # cascade: the only window in which it holds the project and
    # edition rows and still needs the build row.
    at_builds = asyncio.Event()
    release_builds = asyncio.Event()
    cascade_builds = BuildStore.soft_delete_all_by_project

    async def paused_cascade(
        self: BuildStore, *, project_id: int
    ) -> list[int]:
        at_builds.set()
        await release_builds.wait()
        return await cascade_builds(self, project_id=project_id)

    monkeypatch.setattr(
        BuildStore, "soft_delete_all_by_project", paused_cascade
    )

    copy_result = CopyResult(
        object_count=2,
        total_size_bytes=64,
        content_hash="sha256:" + "b" * 64,
        excluded_object_count=0,
    )
    finalize_error: list[BaseException | None] = []

    async with (
        db_session_factory() as delete_session,
        db_session_factory() as sync_session,
        db_session_factory() as probe,
    ):
        # Leaves the PID's transaction open on purpose: the finalize
        # below runs inside it, so the backend that blocks is the one
        # the probe is watching.
        sync_pid = await backend_pid(sync_session)

        async def run_delete() -> None:
            store = ProjectStore(session=delete_session, logger=logger)
            await store.soft_delete(
                org_id=org_id,
                slug="ks-deadlock-proj",
                reason=TombstoneReason.manual_delete,
            )
            await delete_session.commit()

        async def run_finalize() -> None:
            service = _build_service(
                sync_session, http_client, MockObjectStore(), {}
            )
            try:
                await service._finalize_synced_build(
                    build=build,
                    edition=edition,
                    copy_result=copy_result,
                    project_slug="ks-deadlock-proj",
                    org_slug="ks-deadlock",
                )
                await sync_session.commit()
            except BaseException as exc:
                finalize_error.append(exc)
            else:
                finalize_error.append(None)

        deleting = asyncio.ensure_future(run_delete())
        finalizing: asyncio.Task[None] | None = None
        parked = False
        try:
            await asyncio.wait_for(at_builds.wait(), timeout=LOCK_WAIT_TIMEOUT)
            finalizing = asyncio.ensure_future(run_finalize())
            parked = await wait_until_blocked_or_finished(
                probe, pid=sync_pid, task=finalizing
            )
            release_builds.set()
            await deleting
            await finalizing
        finally:
            release_builds.set()
            for task in (deleting, finalizing):
                if task is not None and not task.done():
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task
            await delete_session.rollback()
            await sync_session.rollback()

    # The finalize waited on the project row rather than sailing past
    # it holding the build the cascade needed next.
    assert parked
    # Neither side was aborted: the DELETE committed...
    async with db_session_factory() as reader:
        project_row = (
            await reader.execute(
                select(SqlProject).where(SqlProject.id == project.id)
            )
        ).scalar_one()
        assert project_row.date_deleted is not None
        build_row = (
            await reader.execute(
                select(SqlBuild).where(SqlBuild.id == build.id)
            )
        ).scalar_one()
        assert build_row.date_deleted is not None
        assert build_row.status == BuildStatus.cancelled
        assert build_row.content_hash == PLACEHOLDER_CONTENT_HASH
    # ...and the finalize lost the way a loser should: a deterministic
    # refusal to advance a build the DELETE had already cancelled, not
    # a deadlock abort.
    assert len(finalize_error) == 1
    assert isinstance(finalize_error[0], InvalidBuildStateError)


@dataclass
class _SliceClock:
    """A monotonic clock a slice-budget test moves by hand."""

    now: float = 1000.0

    def __call__(self) -> float:
        return self.now


def _spend_during_copy(
    clock: _SliceClock, seconds: float
) -> Callable[[CopyCallable], CopyCallable]:
    """Move *clock* on by *seconds* as each build copy starts.

    The time passes while the copy is in flight, so a budget that runs
    out here runs out mid-copy — the case the slice loop must ride out
    rather than interrupt.
    """

    def wrap(copy: CopyCallable) -> CopyCallable:
        async def spending(
            source_prefix: str, dest_prefix: str, tally: CopyTally
        ) -> CopyResult:
            clock.now += seconds
            return await copy(source_prefix, dest_prefix, tally)

        return spending

    return wrap


def _ltd_paths_called(router: respx.Router) -> list[str]:
    """Return the paths of every LTD API request *router* answered."""
    return [
        call.request.url.path
        for call in router.calls
        if call.request.url.host == httpx2.URL(LTD_BASE).host
    ]


@pytest.mark.asyncio
async def test_sync_project_slice_stops_between_editions_at_deadline(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """The slice budget ends the walk between editions, never mid-copy.

    The first edition's copy starts inside the budget and runs well past
    the deadline. It still finishes — its content lands and its outcome
    is reported — and the loop stops before the next edition, without
    so much as resolving that edition's LTD build.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-slice-deadline")

    _seed_three_editions(mock_discovery)
    clock = _SliceClock()
    object_store = MockObjectStore()
    service = _build_service(
        db_session,
        http_client,
        object_store,
        dict(_THREE_EDITION_SOURCE_OBJECTS),
        wrap_copy=_spend_during_copy(clock, 120),
    )

    result = await service.sync_project(
        org_id=org_id,
        ltd_slug="pipelines",
        budget=SliceBudget.starting_now(60, clock=clock),
    )

    assert result.stopped_at_budget
    assert [o.docverse_slug for o in result.edition_outcomes] == ["__main"]
    assert result.edition_failures == ()
    stored = {obj.data for obj in object_store.objects.values()}
    assert stored == {b"<html>main</html>"}
    called = _ltd_paths_called(mock_discovery)
    assert "/builds/43" not in called
    assert "/builds/44" not in called
    assert result.editions_total == 3
    assert result.editions_visited == 1
    assert result.editions_remaining == 2
    assert result.last_visited_ltd_edition_id == 1


@pytest.mark.asyncio
async def test_sync_project_slice_visits_main_first(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A sliced sync visits ``main`` first, whatever LTD's order.

    LTD lists editions newest-first, so ``main`` — usually a product's
    first edition — comes last. A sliced sync takes it out of turn so
    the first slice of a chain always publishes the default edition,
    then walks the rest in LTD's order.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-slice-main-first")

    _seed_three_editions(mock_discovery, listed_order=(3, 2, 1))
    clock = _SliceClock()
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        dict(_THREE_EDITION_SOURCE_OBJECTS),
    )

    result = await service.sync_project(
        org_id=org_id,
        ltd_slug="pipelines",
        budget=SliceBudget.starting_now(3600, clock=clock),
    )

    assert [o.docverse_slug for o in result.edition_outcomes] == [
        "__main",
        "u-jsick-other",
        "u-jsick-feature",
    ]
    assert not result.stopped_at_budget
    assert result.editions_total == 3
    assert result.editions_visited == 3
    assert result.last_visited_ltd_edition_id == 2


@pytest.mark.asyncio
async def test_sync_project_unbudgeted_walks_in_ltd_order(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """Without a budget the walk keeps LTD's order and reports it all.

    The unbudgeted call is the pre-slicing behaviour: no reordering, no
    early stop, and walk fields that say the whole list was visited.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-slice-unbudgeted")

    _seed_three_editions(mock_discovery, listed_order=(3, 2, 1))
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        dict(_THREE_EDITION_SOURCE_OBJECTS),
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert [o.docverse_slug for o in result.edition_outcomes] == [
        "u-jsick-other",
        "u-jsick-feature",
        "__main",
    ]
    assert not result.stopped_at_budget
    assert result.editions_total == 3
    assert result.editions_visited == 3
    assert result.last_visited_ltd_edition_id == 1


@pytest.mark.asyncio
async def test_sync_project_cursor_skips_without_contacting_ltd(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A resumed slice skips the visited editions without an LTD call.

    Re-walking an already-synced edition costs an edition fetch and a
    build fetch even when it short-circuits — around 6,000 calls a slice
    on ``pipelines``. Editions up to and including the cursor are
    skipped on the strength of the edition URL list alone, and are not
    counted as visited.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-slice-cursor")

    _seed_three_editions(mock_discovery)
    clock = _SliceClock()
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        dict(_THREE_EDITION_SOURCE_OBJECTS),
    )
    await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    mock_discovery.reset()

    result = await service.sync_project(
        org_id=org_id,
        ltd_slug="pipelines",
        budget=SliceBudget.starting_now(3600, clock=clock),
        resume_after_ltd_edition_id=2,
    )

    assert [o.docverse_slug for o in result.edition_outcomes] == [
        "u-jsick-other"
    ]
    called = _ltd_paths_called(mock_discovery)
    for skipped in ("/editions/1", "/editions/2", "/builds/42", "/builds/43"):
        assert skipped not in called
    assert "/editions/3" in called
    assert not result.stopped_at_budget
    assert result.editions_total == 3
    assert result.editions_visited == 1
    assert result.last_visited_ltd_edition_id == 3


@pytest.mark.asyncio
async def test_sync_project_cursor_on_main_resumes_with_every_other_edition(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A slice that stopped after ``main`` hands on the whole rest.

    The common first slice of a large product: ``main`` is visited out
    of turn from the end of LTD's list, its copy uses up the budget, and
    the cursor lands on it. The next slice walks every other edition in
    LTD's order and does not touch ``main`` again.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-slice-cursor-main")

    _seed_three_editions(mock_discovery, listed_order=(3, 2, 1))
    clock = _SliceClock()
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        dict(_THREE_EDITION_SOURCE_OBJECTS),
        wrap_copy=_spend_during_copy(clock, 120),
    )
    first = await service.sync_project(
        org_id=org_id,
        ltd_slug="pipelines",
        budget=SliceBudget.starting_now(60, clock=clock),
    )
    assert first.stopped_at_budget
    assert first.last_visited_ltd_edition_id == 1
    mock_discovery.reset()

    second = await service.sync_project(
        org_id=org_id,
        ltd_slug="pipelines",
        budget=SliceBudget.starting_now(3600, clock=clock),
        resume_after_ltd_edition_id=first.last_visited_ltd_edition_id,
    )

    assert [o.docverse_slug for o in second.edition_outcomes] == [
        "u-jsick-other",
        "u-jsick-feature",
    ]
    called = _ltd_paths_called(mock_discovery)
    assert "/editions/1" not in called
    assert "/builds/42" not in called
    assert not second.stopped_at_budget
    assert second.editions_total == 3
    assert second.editions_visited == 2
    assert second.last_visited_ltd_edition_id == 2


@pytest.mark.asyncio
async def test_sync_project_missing_cursor_walks_from_the_top(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A cursor LTD no longer lists restarts the walk from the top.

    The cursor's edition was deleted from LTD between slices, so there
    is no position to resume from; revisiting is safe because a synced
    edition short-circuits.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-slice-cursor-gone")

    _seed_three_editions(mock_discovery)
    clock = _SliceClock()
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        dict(_THREE_EDITION_SOURCE_OBJECTS),
    )

    result = await service.sync_project(
        org_id=org_id,
        ltd_slug="pipelines",
        budget=SliceBudget.starting_now(3600, clock=clock),
        resume_after_ltd_edition_id=999,
    )

    assert [o.docverse_slug for o in result.edition_outcomes] == [
        "__main",
        "u-jsick-feature",
        "u-jsick-other",
    ]
    assert not result.stopped_at_budget
    assert result.editions_total == 3
    assert result.editions_visited == 3
    assert result.last_visited_ltd_edition_id == 3


@pytest.mark.asyncio
async def test_sync_project_slice_with_no_progress_beyond_cursor(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A slice out of budget before its first edition reports no progress.

    Nothing past the cursor was attempted, so the slice reports
    ``stopped_at_budget`` with zero visits and no cursor of its own (the
    worker's cue not to continue), and the zero-import guard reads it
    as "nothing attempted" rather than raising for an outage.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-slice-no-progress")

    _seed_three_editions(mock_discovery)
    clock = _SliceClock()
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        dict(_THREE_EDITION_SOURCE_OBJECTS),
    )

    result = await service.sync_project(
        org_id=org_id,
        ltd_slug="pipelines",
        budget=SliceBudget.starting_now(0, clock=clock),
        resume_after_ltd_edition_id=1,
    )

    assert result.stopped_at_budget
    assert result.edition_outcomes == []
    assert result.edition_failures == ()
    assert result.editions_total == 3
    assert result.editions_visited == 0
    assert result.editions_remaining == 2
    assert result.last_visited_ltd_edition_id is None


@pytest.mark.asyncio
async def test_sync_project_cursor_visits_a_never_synced_main_first(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """With no ``main`` state row the cursor is placed in LTD's order.

    Nothing has recorded which edition is ``main``, so the editions
    after the cursor in LTD's own order are the ones left — and the
    never-synced ``main`` among them is still visited first.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-slice-main-unknown")

    _seed_three_editions(mock_discovery, listed_order=(2, 3, 1))
    clock = _SliceClock()
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        dict(_THREE_EDITION_SOURCE_OBJECTS),
    )

    result = await service.sync_project(
        org_id=org_id,
        ltd_slug="pipelines",
        budget=SliceBudget.starting_now(3600, clock=clock),
        resume_after_ltd_edition_id=2,
    )

    assert [o.docverse_slug for o in result.edition_outcomes] == [
        "__main",
        "u-jsick-other",
    ]
    assert "/editions/2" not in _ltd_paths_called(mock_discovery)
    assert result.editions_visited == 2
    assert result.last_visited_ltd_edition_id == 3


@pytest.mark.asyncio
async def test_sync_project_reports_live_slice_progress(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """The caller's ``SliceProgress`` follows the walk while it runs.

    The worker hands the cancellation helper this object, so a job
    cancelled part way records how far it got. Read from inside each
    edition's copy, it already counts the editions before that one, and
    once the walk ends it matches the result's walk fields.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-slice-live-progress")

    _seed_three_editions(mock_discovery)
    progress = SliceProgress()
    seen: list[tuple[int | None, int, int | None, int | None]] = []

    def _observe(copy: CopyCallable) -> CopyCallable:
        async def observing(
            source_prefix: str, dest_prefix: str, tally: CopyTally
        ) -> CopyResult:
            seen.append(
                (
                    progress.editions_total,
                    progress.editions_visited,
                    progress.editions_remaining,
                    progress.last_visited_ltd_edition_id,
                )
            )
            return await copy(source_prefix, dest_prefix, tally)

        return observing

    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        dict(_THREE_EDITION_SOURCE_OBJECTS),
        wrap_copy=_observe,
    )
    assert progress.editions_total is None
    assert progress.editions_remaining is None

    result = await service.sync_project(
        org_id=org_id,
        ltd_slug="pipelines",
        budget=SliceBudget.starting_now(3600, clock=_SliceClock()),
        progress=progress,
    )

    assert seen == [(3, 0, 3, None), (3, 1, 2, 1), (3, 2, 1, 2)]
    assert progress == SliceProgress(
        editions_total=3,
        editions_to_visit=3,
        editions_visited=3,
        last_visited_ltd_edition_id=3,
    )
    assert progress.editions_remaining == 0
    assert result.editions_remaining == 0
    assert result.editions_visited == progress.editions_visited


# ---------------------------------------------------------------------------
# Lifecycle tombstone re-evaluation (PRD #830 / DM-56771). A
# ``lifecycle_preemptive`` / ``lifecycle_delete`` tombstone is judged again
# when LTD rebuilds its edition: cleared — and the edition imported in the
# same visit — once no lifecycle rule matches it, kept (with the rebuild
# stamped so it is not judged again) while one still does. A
# ``manual_delete`` tombstone stays a permanent veto.
# ---------------------------------------------------------------------------

#: A rubin-like rule set: drafts retire after 90 idle days or once their
#: branch is gone.
_REVIEW_RULES = LifecycleRuleSet(
    root=[DraftInactivityRule(max_days_inactive=90), RefDeletedRule()]
)

#: The Docverse slug of LTD's ``u-jsick-feature`` draft (``/editions/2``).
_REVIEW_DRAFT_SLUG = "u-jsick-feature"

#: When LTD created the draft; long before any rebuild a test picks.
_REVIEW_DRAFT_CREATED = datetime(2024, 1, 1, tzinfo=UTC)

#: Bucket objects for every LTD build the re-evaluation tests point at:
#: ``main`` (42), the draft's first build (43) and its rebuild (44).
_REVIEW_SOURCE_OBJECTS = {
    "pipelines/builds/42/index.html": b"<html>main</html>",
    "pipelines/builds/43/index.html": b"<html>draft</html>",
    "pipelines/builds/44/index.html": b"<html>draft rebuilt</html>",
}


def _review_draft_payload(
    *,
    date_rebuilt: datetime,
    tracked_ref: str = "u/jsick/feature",
    build_id: int = 43,
) -> dict[str, object]:
    """Return LTD's draft edition, last rebuilt at *date_rebuilt*."""
    payload = _load("edition_branch_git_refs.json")
    payload["date_created"] = _REVIEW_DRAFT_CREATED.isoformat()
    payload["date_rebuilt"] = date_rebuilt.isoformat()
    payload["tracked_refs"] = [tracked_ref]
    payload["build_url"] = f"{LTD_BASE}/builds/{build_id}"
    return payload


def _rebuild_review_draft(
    mock_discovery: respx.Router,
    *,
    date_rebuilt: datetime,
    tracked_ref: str = "u/jsick/feature",
) -> respx.Route:
    """Rebuild LTD's draft onto build 44; return that build's route."""
    mock_discovery.get(f"{LTD_BASE}/editions/2").mock(
        return_value=httpx.Response(
            200,
            json=_review_draft_payload(
                date_rebuilt=date_rebuilt, tracked_ref=tracked_ref, build_id=44
            ),
        )
    )
    build = _load("build.json")
    build["self_url"] = f"{LTD_BASE}/builds/44"
    build["slug"] = "44"
    build["bucket_root_dir"] = "pipelines/builds/44"
    return mock_discovery.get(f"{LTD_BASE}/builds/44").mock(
        return_value=httpx.Response(200, json=build)
    )


@dataclass(frozen=True)
class _ReviewScenario:
    """A project synced once under :data:`_REVIEW_RULES`."""

    service: KeeperSyncService
    org_id: int
    project_id: int


async def _start_review_scenario(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
    *,
    org_slug: str,
    first_draft: dict[str, object],
    live_branches: Sequence[str],
) -> _ReviewScenario:
    """Sync ``pipelines`` once, its draft as LTD reports *first_draft*.

    The service is wired as production wires it — tombstone service,
    binding resolver, ref fetcher, and an App installation — and GitHub
    lists *live_branches*, so the first visit's proactive pass tombstones
    or imports the draft by the real rules.
    """
    async with db_session.begin():
        org_id = await _seed_org(
            db_session, slug=org_slug, lifecycle_rules=_REVIEW_RULES
        )
    _seed_two_editions_main_and_draft(
        mock_discovery, draft_payload=first_draft
    )
    _seed_github_refs(
        mock_github.router,
        owner=_LSST_OWNER,
        repo=_LSST_REPO,
        branches=list(live_branches),
    )
    resolver, fetcher, tombstone_service = _make_proactive_deps(
        session=db_session, http_client=http_client, mock_github=mock_github
    )
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        dict(_REVIEW_SOURCE_OBJECTS),
        binding_resolver=resolver,
        ref_set_fetcher=fetcher,
        tombstone_service=tombstone_service,
        on_project_created=_record_installation_on_create(
            db_session, mock_github
        ),
    )
    first = await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    assert first.docverse_project_id is not None
    return _ReviewScenario(
        service=service, org_id=org_id, project_id=first.docverse_project_id
    )


async def _draft_state(
    session: AsyncSession, *, org_id: int
) -> KeeperSyncState:
    """Read the draft's ``keeper_sync_state`` row, tombstoned or not."""
    state_store = KeeperSyncStateStore(
        session=session, logger=structlog.get_logger("test")
    )
    async with session.begin():
        state = await state_store.get(
            org_id=org_id,
            resource_type=ResourceType.edition,
            ltd_id=2,
            include_tombstoned=True,
        )
    assert state is not None
    return state


async def _backdate_tombstone(
    session: AsyncSession, *, state_id: int, date_tombstoned: datetime
) -> None:
    """Move a tombstone back in time, so LTD's next rebuild postdates it."""
    async with session.begin():
        await session.execute(
            update(SqlKeeperSyncState)
            .where(SqlKeeperSyncState.id == state_id)
            .values(date_tombstoned=date_tombstoned)
        )


def _draft_outcome(result: ProjectSyncResult) -> EditionSyncOutcome:
    """Return the draft's outcome from a ``sync_project`` result."""
    return next(
        outcome
        for outcome in result.edition_outcomes
        if outcome.docverse_slug == _REVIEW_DRAFT_SLUG
    )


def _review_logs(
    logs: Sequence[MutableMapping[str, Any]], event: str
) -> list[MutableMapping[str, Any]]:
    """Return the captured log entries for *event*."""
    return [log for log in logs if log["event"] == event]


@pytest.mark.asyncio
async def test_lifecycle_preemptive_tombstone_cleared_by_in_window_rebuild(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
) -> None:
    """A pre-import veto lifts once LTD rebuilds the draft in its window.

    The rdo-151 shape: the first import tombstones an idle draft
    ``lifecycle_preemptive``; its author pushes again and LTD rebuilds
    it. The next visit judges the rebuilt draft again, finds no rule
    matching it (rebuilt yesterday, branch alive), clears the tombstone
    and imports the edition and its build in the same visit.

    The veto fell before Docverse ever imported the draft, so clearing
    it revives no row and the import is a first one. The outcome is not
    ``restored``: nothing Docverse had deleted came back, so the worker
    announces no ``restore`` and publishes the draft only as the synced
    build it is.
    """
    now = datetime.now(tz=UTC)
    scenario = await _start_review_scenario(
        db_session,
        http_client,
        mock_discovery,
        mock_github,
        org_slug="ks-review-preemptive",
        first_draft=_review_draft_payload(
            date_rebuilt=now - timedelta(days=200)
        ),
        live_branches=["main", "u/jsick/feature"],
    )
    vetoed = await _draft_state(db_session, org_id=scenario.org_id)
    assert vetoed.tombstone_reason == (
        TombstoneReason.lifecycle_preemptive.value
    )
    assert vetoed.tombstone_note == "draft_inactivity"
    assert vetoed.docverse_id is None
    await _backdate_tombstone(
        db_session,
        state_id=vetoed.id,
        date_tombstoned=now - timedelta(days=10),
    )
    rebuilt_build = _rebuild_review_draft(
        mock_discovery, date_rebuilt=now - timedelta(days=1)
    )

    with structlog.testing.capture_logs() as logs:
        result = await scenario.service.sync_project(
            org_id=scenario.org_id, ltd_slug="pipelines"
        )

    outcome = _draft_outcome(result)
    assert outcome.tombstone_verdict is TombstoneVerdict.cleared
    assert outcome.restored is False
    assert outcome.edition_kind is EditionKind.draft
    assert outcome.short_circuited is False
    assert outcome.build_outcome is not None
    assert outcome.build_outcome.short_circuited is False
    assert rebuilt_build.called
    assert (result.tombstones_cleared, result.tombstones_kept) == (1, 0)
    assert [
        (log["ltd_edition_id"], log["tombstone_reason"])
        for log in _review_logs(logs, "Lifecycle tombstone cleared")
    ] == [(2, TombstoneReason.lifecycle_preemptive.value)]

    state = await _draft_state(db_session, org_id=scenario.org_id)
    assert state.date_tombstoned is None
    assert state.tombstone_reason is None
    assert state.tombstone_note is None
    assert state.docverse_id == outcome.docverse_edition_id
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        edition = await edition_store.get_by_slug(
            project_id=scenario.project_id, slug=_REVIEW_DRAFT_SLUG
        )
    assert edition is not None
    assert edition.id == outcome.docverse_edition_id
    assert edition.current_build_id == outcome.build_outcome.docverse_build_id


@pytest.mark.asyncio
async def test_rebuild_with_ref_still_deleted_keeps_tombstone(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
) -> None:
    """A trailing build on a deleted branch keeps its veto, judged once.

    The merged-and-deleted branch shape: LTD rebuilds the draft minutes
    after its branch is gone. Re-judged, the draft now matches
    ``ref_deleted``, so the tombstone stays, its note names the rule that
    matched this time, and LTD's rebuild is stamped on the row. The next
    visit with the same LTD payload short-circuits without judging it
    again.
    """
    now = datetime.now(tz=UTC)
    gone = "tickets/DM-gone"
    scenario = await _start_review_scenario(
        db_session,
        http_client,
        mock_discovery,
        mock_github,
        org_slug="ks-review-ref-gone",
        first_draft=_review_draft_payload(
            date_rebuilt=now - timedelta(days=200), tracked_ref=gone
        ),
        live_branches=["main"],
    )
    vetoed = await _draft_state(db_session, org_id=scenario.org_id)
    # Idle *and* gone: the rule set's first rule names the veto.
    assert vetoed.tombstone_note == "draft_inactivity"
    tombstoned_at = now - timedelta(days=10)
    await _backdate_tombstone(
        db_session, state_id=vetoed.id, date_tombstoned=tombstoned_at
    )
    rebuilt_at = now - timedelta(days=1)
    rebuilt_build = _rebuild_review_draft(
        mock_discovery, date_rebuilt=rebuilt_at, tracked_ref=gone
    )

    with structlog.testing.capture_logs() as logs:
        result = await scenario.service.sync_project(
            org_id=scenario.org_id, ltd_slug="pipelines"
        )

    outcome = _draft_outcome(result)
    assert outcome.tombstone_verdict is TombstoneVerdict.kept
    assert outcome.restored is False
    assert outcome.short_circuited is True
    assert outcome.build_outcome is None
    assert rebuilt_build.call_count == 0
    assert (result.tombstones_cleared, result.tombstones_kept) == (0, 1)
    assert [
        (log["ltd_edition_id"], log["rule_type"])
        for log in _review_logs(logs, "Lifecycle tombstone kept")
    ] == [(2, "ref_deleted")]
    kept = await _draft_state(db_session, org_id=scenario.org_id)
    assert kept.tombstone_reason == TombstoneReason.lifecycle_preemptive.value
    assert kept.tombstone_note == "ref_deleted"
    assert kept.date_tombstoned == tombstoned_at
    assert kept.date_rebuilt_seen == rebuilt_at
    assert kept.date_last_synced is not None
    assert kept.docverse_id is None

    with structlog.testing.capture_logs() as logs:
        again = await scenario.service.sync_project(
            org_id=scenario.org_id, ltd_slug="pipelines"
        )

    again_outcome = _draft_outcome(again)
    assert again_outcome.tombstone_verdict is None
    assert again_outcome.short_circuited is True
    assert (again.tombstones_cleared, again.tombstones_kept) == (0, 0)
    assert not [
        log
        for log in logs
        if str(log["event"]).startswith("Lifecycle tombstone")
    ]
    assert rebuilt_build.call_count == 0


@pytest.mark.asyncio
async def test_rebuild_still_past_inactivity_keeps_tombstone(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
) -> None:
    """A rebuild that leaves the draft idle past the window keeps the veto.

    LTD rebuilt the draft after its tombstone, but 150 days ago — still
    beyond the 90-day ``draft_inactivity`` window — so the rule matches
    again and the tombstone stays with ``draft_inactivity`` as its note.
    """
    now = datetime.now(tz=UTC)
    scenario = await _start_review_scenario(
        db_session,
        http_client,
        mock_discovery,
        mock_github,
        org_slug="ks-review-still-idle",
        first_draft=_review_draft_payload(
            date_rebuilt=now - timedelta(days=300)
        ),
        live_branches=["main", "u/jsick/feature"],
    )
    vetoed = await _draft_state(db_session, org_id=scenario.org_id)
    await _backdate_tombstone(
        db_session,
        state_id=vetoed.id,
        date_tombstoned=now - timedelta(days=250),
    )
    rebuilt_at = now - timedelta(days=150)
    _rebuild_review_draft(mock_discovery, date_rebuilt=rebuilt_at)

    result = await scenario.service.sync_project(
        org_id=scenario.org_id, ltd_slug="pipelines"
    )

    assert _draft_outcome(result).tombstone_verdict is TombstoneVerdict.kept
    assert (result.tombstones_cleared, result.tombstones_kept) == (0, 1)
    kept = await _draft_state(db_session, org_id=scenario.org_id)
    assert kept.date_tombstoned is not None
    assert kept.tombstone_note == "draft_inactivity"
    assert kept.date_rebuilt_seen == rebuilt_at


@pytest.mark.asyncio
async def test_unjudged_lifecycle_tombstone_ages_from_the_visit(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
) -> None:
    """A visit that finds no rebuild to judge stamps the tombstone's row.

    LTD has not rebuilt the vetoed draft since its tombstoning, so the
    visit short-circuits without judging it. It still stamps the row's
    ``date_last_synced``, so ``tier_other`` ages the tombstone from the
    visit that checked it, as it does a synced edition, rather than
    finding it stale — and re-syncing its project — on every poll.
    """
    now = datetime.now(tz=UTC)
    scenario = await _start_review_scenario(
        db_session,
        http_client,
        mock_discovery,
        mock_github,
        org_slug="ks-review-unjudged-stamp",
        first_draft=_review_draft_payload(
            date_rebuilt=now - timedelta(days=200)
        ),
        live_branches=["main", "u/jsick/feature"],
    )
    vetoed = await _draft_state(db_session, org_id=scenario.org_id)
    assert vetoed.tombstone_reason == (
        TombstoneReason.lifecycle_preemptive.value
    )
    long_ago = now - timedelta(days=30)
    async with db_session.begin():
        await db_session.execute(
            update(SqlKeeperSyncState)
            .where(SqlKeeperSyncState.id == vetoed.id)
            .values(date_tombstoned=long_ago, date_last_synced=long_ago)
        )
    assert should_refresh_other_edition(
        state=await _draft_state(db_session, org_id=scenario.org_id), now=now
    )

    result = await scenario.service.sync_project(
        org_id=scenario.org_id, ltd_slug="pipelines"
    )

    outcome = _draft_outcome(result)
    assert outcome.tombstone_verdict is None
    assert outcome.short_circuited is True
    assert (result.tombstones_cleared, result.tombstones_kept) == (0, 0)
    state = await _draft_state(db_session, org_id=scenario.org_id)
    assert state.date_tombstoned == long_ago
    assert state.tombstone_note == "draft_inactivity"
    assert state.date_rebuilt_seen == vetoed.date_rebuilt_seen
    assert state.date_last_synced is not None
    assert state.date_last_synced >= now
    assert not should_refresh_other_edition(
        state=state, now=datetime.now(tz=UTC)
    )


@pytest.mark.asyncio
async def test_live_refs_fetch_failure_keeps_lifecycle_tombstone(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
) -> None:
    """A failed ref read keeps the veto and leaves the rebuild unjudged.

    Without the live ref set, ``ref_deleted`` cannot be ruled out, so a
    rebuilt draft that would otherwise come back keeps its tombstone —
    and LTD's rebuild is *not* stamped, so the next visit judges it
    again. Once GitHub answers, that visit clears it.
    """
    now = datetime.now(tz=UTC)
    scenario = await _start_review_scenario(
        db_session,
        http_client,
        mock_discovery,
        mock_github,
        org_slug="ks-review-refs-fail",
        first_draft=_review_draft_payload(
            date_rebuilt=now - timedelta(days=200)
        ),
        live_branches=["main", "u/jsick/feature"],
    )
    vetoed = await _draft_state(db_session, org_id=scenario.org_id)
    await _backdate_tombstone(
        db_session,
        state_id=vetoed.id,
        date_tombstoned=now - timedelta(days=10),
    )
    _rebuild_review_draft(mock_discovery, date_rebuilt=now - timedelta(days=1))
    mock_github.router.get(
        f"{GITHUB_API_BASE_URL}/repos/{_LSST_OWNER}/{_LSST_REPO}"
        "/git/matching-refs/heads"
    ).mock(return_value=httpx.Response(500, json={"message": "boom"}))

    with structlog.testing.capture_logs() as logs:
        result = await scenario.service.sync_project(
            org_id=scenario.org_id, ltd_slug="pipelines"
        )

    outcome = _draft_outcome(result)
    assert outcome.tombstone_verdict is TombstoneVerdict.kept
    assert outcome.short_circuited is True
    assert (result.tombstones_cleared, result.tombstones_kept) == (0, 1)
    assert [
        log["ltd_edition_id"]
        for log in _review_logs(
            logs, "Lifecycle tombstone kept: live refs unavailable"
        )
    ] == [2]
    kept = await _draft_state(db_session, org_id=scenario.org_id)
    assert kept.date_tombstoned is not None
    assert kept.tombstone_note == "draft_inactivity"
    assert kept.date_rebuilt_seen is None

    _seed_github_refs(
        mock_github.router,
        owner=_LSST_OWNER,
        repo=_LSST_REPO,
        branches=["main", "u/jsick/feature"],
    )
    recovered = await scenario.service.sync_project(
        org_id=scenario.org_id, ltd_slug="pipelines"
    )

    recovered_outcome = _draft_outcome(recovered)
    assert recovered_outcome.tombstone_verdict is TombstoneVerdict.cleared
    assert recovered_outcome.build_outcome is not None
    state = await _draft_state(db_session, org_id=scenario.org_id)
    assert state.date_tombstoned is None


@pytest.mark.asyncio
async def test_rebuild_of_retired_main_duplicate_keeps_tombstone(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
) -> None:
    """A draft retired as ``__main``'s duplicate stays retired on rebuild.

    The ``DuplicateDraftRetirer`` tombstones a draft tracking the ref
    ``__main`` tracks, and LTD rebuilds that draft on every push to the
    branch. No lifecycle rule matches it — the branch is live and the
    draft was just rebuilt — but the reason it was retired still holds,
    so the tombstone is kept (with the rebuild stamped) rather than
    lifted to re-import a duplicate the retirer would not retire again.
    """
    now = datetime.now(tz=UTC)
    scenario = await _start_review_scenario(
        db_session,
        http_client,
        mock_discovery,
        mock_github,
        org_slug="ks-review-main-duplicate",
        first_draft=_review_draft_payload(
            date_rebuilt=now - timedelta(days=5), tracked_ref="main"
        ),
        live_branches=["main"],
    )
    main = await _read_main_edition(db_session, project_id=scenario.project_id)
    assert main.tracking_params == {"git_ref": "main"}
    project_store = ProjectStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        project = await project_store.get_by_id(scenario.project_id)
        assert project is not None
        retired = await _build_draft_retirer(
            db_session, _RecordingUnpublisher()
        ).retire(
            project=project, ref="main", logger=structlog.get_logger("test")
        )
        await db_session.commit()
    assert len(retired) == 1
    vetoed = await _draft_state(db_session, org_id=scenario.org_id)
    assert vetoed.tombstone_reason == TombstoneReason.lifecycle_delete.value
    await _backdate_tombstone(
        db_session,
        state_id=vetoed.id,
        date_tombstoned=now - timedelta(days=3),
    )
    rebuilt_at = now - timedelta(days=1)
    rebuilt_build = _rebuild_review_draft(
        mock_discovery, date_rebuilt=rebuilt_at, tracked_ref="main"
    )

    with structlog.testing.capture_logs() as logs:
        result = await scenario.service.sync_project(
            org_id=scenario.org_id, ltd_slug="pipelines"
        )

    outcome = _draft_outcome(result)
    assert outcome.tombstone_verdict is TombstoneVerdict.kept
    assert outcome.short_circuited is True
    assert outcome.restored is False
    assert rebuilt_build.call_count == 0
    assert (result.tombstones_cleared, result.tombstones_kept) == (0, 1)
    assert [
        (log["ltd_edition_id"], log["rule_type"])
        for log in _review_logs(logs, "Lifecycle tombstone kept")
    ] == [(2, "ref_deleted")]
    kept = await _draft_state(db_session, org_id=scenario.org_id)
    assert kept.tombstone_reason == TombstoneReason.lifecycle_delete.value
    assert kept.tombstone_note == "ref_deleted"
    assert kept.date_rebuilt_seen == rebuilt_at
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        assert (
            await edition_store.get_by_slug(
                project_id=scenario.project_id, slug=_REVIEW_DRAFT_SLUG
            )
            is None
        )


@pytest.mark.asyncio
async def test_ref_deleted_tombstone_cleared_without_github_binding(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
) -> None:
    """Without a GitHub binding, ``ref_deleted`` matches nothing.

    A project whose ``doc_repo`` is not on GitHub has no live ref set,
    which ``ref_deleted`` reads as "no evidence the ref is gone" here as
    everywhere else. A rebuilt draft inside its window is therefore
    cleared, and GitHub is never asked.
    """
    now = datetime.now(tz=UTC)
    async with db_session.begin():
        org_id = await _seed_org(
            db_session,
            slug="ks-review-no-binding",
            lifecycle_rules=_REVIEW_RULES,
        )
    _seed_two_editions_main_and_draft(
        mock_discovery,
        draft_payload=_review_draft_payload(
            date_rebuilt=now - timedelta(days=1), tracked_ref="tickets/DM-gone"
        ),
    )
    product_payload = _load("product_pipelines.json")
    product_payload["doc_repo"] = "https://gitlab.example.com/lsst/pipelines"
    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=product_payload)
    )
    heads_route, _ = _seed_github_refs(
        mock_github.router, owner=_LSST_OWNER, repo=_LSST_REPO, branches=[]
    )
    resolver, fetcher, tombstone_service = _make_proactive_deps(
        session=db_session, http_client=http_client, mock_github=mock_github
    )
    async with db_session.begin():
        vetoed = await tombstone_service.record(
            org_id=org_id,
            resource_type=ResourceType.edition,
            ltd_id=2,
            ltd_slug="u-jsick-feature",
            reason=TombstoneReason.lifecycle_preemptive,
            note="ref_deleted",
        )
    await _backdate_tombstone(
        db_session,
        state_id=vetoed.id,
        date_tombstoned=now - timedelta(days=10),
    )
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        dict(_REVIEW_SOURCE_OBJECTS),
        binding_resolver=resolver,
        ref_set_fetcher=fetcher,
        tombstone_service=tombstone_service,
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    outcome = _draft_outcome(result)
    assert outcome.tombstone_verdict is TombstoneVerdict.cleared
    assert outcome.build_outcome is not None
    assert heads_route.call_count == 0
    state = await _draft_state(db_session, org_id=org_id)
    assert state.date_tombstoned is None


async def _soft_delete_synced_draft(
    session: AsyncSession, *, project_id: int, delete_reason: str | None
) -> int:
    """Soft-delete the synced draft *without* tombstoning its state row.

    The shape of a delete from before tombstones existed (no reason, no
    tombstone), or of a native edition an LTD edition later maps onto.
    Returns the edition's id.
    """
    async with session.begin():
        result = await session.execute(
            update(SqlEdition)
            .where(
                SqlEdition.project_id == project_id,
                SqlEdition.slug == _REVIEW_DRAFT_SLUG,
            )
            .values(date_deleted=func.now(), delete_reason=delete_reason)
            .returning(SqlEdition.id)
        )
        return result.scalar_one()


@pytest.mark.asyncio
async def test_sync_revives_soft_deleted_edition_without_tombstone(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """``_ensure_edition`` revives a reaped row instead of crashing.

    An edition soft-deleted with no tombstone and no recorded reason
    used to make every visit raise "create_internal lost ON CONFLICT
    race". ``EditionStore.revive_or_create`` revives it in place, and
    the outcome says so, so the worker announces and republishes it even
    though LTD's build is unchanged.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-review-ensure-revive")
    _seed_two_editions_main_and_draft(mock_discovery)
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        dict(_REVIEW_SOURCE_OBJECTS),
    )
    first = await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    assert first.docverse_project_id is not None
    edition_id = await _soft_delete_synced_draft(
        db_session, project_id=first.docverse_project_id, delete_reason=None
    )

    result = await service.sync_project(org_id=org_id, ltd_slug="pipelines")

    assert result.edition_failures == ()
    outcome = _draft_outcome(result)
    assert outcome.restored is True
    assert outcome.tombstone_verdict is None
    assert outcome.docverse_edition_id == edition_id
    assert outcome.build_outcome is not None
    assert outcome.build_outcome.short_circuited is True
    assert (result.tombstones_cleared, result.tombstones_kept) == (0, 0)


@pytest.mark.asyncio
async def test_sync_skips_slug_reserved_by_manual_delete(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A slug an operator's delete reserves is skipped with a warning.

    With no tombstone to short-circuit on, the visit reaches
    ``_ensure_edition``, whose ``revive_or_create`` declines a
    ``manual_delete`` row. The edition stays deleted, nothing is
    imported, and the visit is neither an error nor a Sentry event.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug="ks-review-manual-slug")
    _seed_two_editions_main_and_draft(mock_discovery)
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        dict(_REVIEW_SOURCE_OBJECTS),
    )
    first = await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    assert first.docverse_project_id is not None
    await _soft_delete_synced_draft(
        db_session,
        project_id=first.docverse_project_id,
        delete_reason="manual_delete",
    )

    with structlog.testing.capture_logs() as logs:
        result = await service.sync_project(
            org_id=org_id, ltd_slug="pipelines"
        )

    assert result.edition_failures == ()
    outcome = _draft_outcome(result)
    assert outcome.docverse_edition_id is None
    assert outcome.short_circuited is True
    assert outcome.build_outcome is None
    assert outcome.restored is False
    assert [
        (log["log_level"], log["docverse_slug"])
        for log in _review_logs(
            logs,
            "Edition slug reserved by manual delete; LTD edition not imported",
        )
    ] == [("warning", _REVIEW_DRAFT_SLUG)]
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        assert (
            await edition_store.get_by_slug(
                project_id=first.docverse_project_id, slug=_REVIEW_DRAFT_SLUG
            )
            is None
        )


# ---------------------------------------------------------------------------
# A slug an operator's delete reserves is recorded as a veto (issue #841):
# the visit that meets it tombstones the LTD edition's state row
# ``manual_delete``, so neither tier cron sends the project back for it.
# ---------------------------------------------------------------------------


async def _state_rows_for_draft_slug(
    session: AsyncSession, *, org_id: int
) -> list[KeeperSyncState]:
    """Return every edition state row recorded for LTD's draft slug."""
    async with session.begin():
        result = await session.execute(
            select(SqlKeeperSyncState)
            .where(
                SqlKeeperSyncState.org_id == org_id,
                SqlKeeperSyncState.resource_type == ResourceType.edition.value,
                SqlKeeperSyncState.ltd_slug == _REVIEW_DRAFT_SLUG,
            )
            .order_by(SqlKeeperSyncState.ltd_id)
        )
        return [
            KeeperSyncState.model_validate(row)
            for row in result.scalars().all()
        ]


@dataclass(frozen=True)
class _ReservedSlugScenario:
    """A synced draft whose Docverse edition an operator then deleted."""

    service: KeeperSyncService
    org_id: int
    project_id: int
    edition_id: int
    synced_state: KeeperSyncState
    """The draft's state row as the first visit left it."""


async def _start_reserved_slug_scenario(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    *,
    org_slug: str,
) -> _ReservedSlugScenario:
    """Sync ``pipelines``, then delete its draft as ``manual_delete``.

    The delete leaves the draft's state row untombstoned, the shape a
    native edition an LTD edition later maps onto has (see
    :func:`_soft_delete_synced_draft`), so the next visit reaches
    ``_ensure_edition`` and meets the reserved slug.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug=org_slug)
    _seed_two_editions_main_and_draft(mock_discovery)
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        dict(_REVIEW_SOURCE_OBJECTS),
    )
    first = await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    assert first.docverse_project_id is not None
    synced_state = await _draft_state(db_session, org_id=org_id)
    edition_id = await _soft_delete_synced_draft(
        db_session,
        project_id=first.docverse_project_id,
        delete_reason="manual_delete",
    )
    return _ReservedSlugScenario(
        service=service,
        org_id=org_id,
        project_id=first.docverse_project_id,
        edition_id=edition_id,
        synced_state=synced_state,
    )


@pytest.mark.asyncio
async def test_sync_tombstones_state_row_of_slug_reserved_by_manual_delete(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """A visit vetoed by a reserved slug records the veto on its state row.

    The LTD draft's state row already exists, untombstoned. Without a
    veto on record, ``tier_other`` would keep sending the project back
    for a visit that imports nothing. The row is converted, in place,
    into a ``manual_delete`` tombstone that names the deleted edition
    and is stamped synced.
    """
    scenario = await _start_reserved_slug_scenario(
        db_session,
        http_client,
        mock_discovery,
        org_slug="ks-reserved-existing-row",
    )
    before = scenario.synced_state
    assert before.date_tombstoned is None
    assert before.date_last_synced is not None

    await scenario.service.sync_project(
        org_id=scenario.org_id, ltd_slug="pipelines"
    )

    [vetoed] = await _state_rows_for_draft_slug(
        db_session, org_id=scenario.org_id
    )
    assert vetoed.id == before.id
    assert vetoed.date_tombstoned is not None
    assert vetoed.tombstone_reason == TombstoneReason.manual_delete.value
    assert vetoed.tombstone_note is None
    assert vetoed.docverse_id == scenario.edition_id
    assert vetoed.date_last_synced is not None
    assert vetoed.date_last_synced > before.date_last_synced


@pytest.mark.asyncio
async def test_sync_warns_about_reserved_slug_once(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """Only the visit that records the veto warns about the reserved slug.

    Every later visit short-circuits on the ``manual_delete`` tombstone
    that visit wrote, exactly as on one an operator's delete stamped
    itself, at info level and before ``_ensure_edition`` runs.
    """
    scenario = await _start_reserved_slug_scenario(
        db_session,
        http_client,
        mock_discovery,
        org_slug="ks-reserved-warn-once",
    )
    reserved_event = (
        "Edition slug reserved by manual delete; LTD edition not imported"
    )

    with structlog.testing.capture_logs() as vetoing_logs:
        await scenario.service.sync_project(
            org_id=scenario.org_id, ltd_slug="pipelines"
        )
    with structlog.testing.capture_logs() as later_logs:
        later = await scenario.service.sync_project(
            org_id=scenario.org_id, ltd_slug="pipelines"
        )

    assert [
        (log["log_level"], log["ltd_edition_id"], log["edition_id"])
        for log in _review_logs(vetoing_logs, reserved_event)
    ] == [("warning", 2, scenario.edition_id)]
    assert _review_logs(later_logs, reserved_event) == []
    assert [
        (log["ltd_edition_id"], log["tombstone_reason"])
        for log in _review_logs(
            later_logs, "Sync short-circuited: edition tombstoned"
        )
    ] == [(2, TombstoneReason.manual_delete.value)]
    outcome = _draft_outcome(later)
    assert outcome.short_circuited is True
    assert outcome.tombstone_verdict is None
    assert outcome.build_outcome is None


def _recreate_ltd_draft(mock_discovery: respx.Router, *, ltd_id: int) -> None:
    """List LTD's draft again under a new LTD id, as a recreated edition.

    LTD deleted the ``u-jsick-feature`` edition and created it again, so
    the product now lists ``main`` and the draft's new id, which no
    ``keeper_sync_state`` row records.
    """
    payload = _load("edition_branch_git_refs.json")
    payload["self_url"] = f"{LTD_BASE}/editions/{ltd_id}"
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200,
            json={
                "editions": [
                    f"{LTD_BASE}/editions/1",
                    f"{LTD_BASE}/editions/{ltd_id}",
                ]
            },
        )
    )
    mock_discovery.get(f"{LTD_BASE}/editions/{ltd_id}").mock(
        return_value=httpx.Response(200, json=payload)
    )


async def _sync_recreated_draft_after_manual_delete(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    *,
    org_slug: str,
) -> tuple[int, int]:
    """Delete the synced draft by hand, recreate it on LTD, sync again.

    The operator's delete tombstones the draft's own LTD edition (id 2)
    as it always has; the recreated LTD edition (id 3) has no state row
    until the second visit meets its reserved slug. Returns the org id
    and the deleted edition's id.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, slug=org_slug)
    _seed_two_editions_main_and_draft(mock_discovery)
    service = _build_service(
        db_session,
        http_client,
        MockObjectStore(),
        dict(_REVIEW_SOURCE_OBJECTS),
    )
    first = await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    assert first.docverse_project_id is not None
    edition_id = (await _draft_state(db_session, org_id=org_id)).docverse_id
    assert edition_id is not None
    edition_store = EditionStore(
        session=db_session, logger=structlog.get_logger("test")
    )
    async with db_session.begin():
        assert await edition_store.soft_delete(
            org_id=org_id,
            project_id=first.docverse_project_id,
            slug=_REVIEW_DRAFT_SLUG,
            reason=TombstoneReason.manual_delete,
        )
    _recreate_ltd_draft(mock_discovery, ltd_id=3)

    await service.sync_project(org_id=org_id, ltd_slug="pipelines")
    return org_id, edition_id


@pytest.mark.asyncio
async def test_sync_tombstones_unseen_ltd_edition_of_reserved_slug(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """An LTD edition no visit has recorded gains a veto row of its own.

    The recreated LTD edition had no state row, which is what
    ``tier_discovery`` reads as an unseen edition worth a sync on every
    tick. The visit inserts one: a ``manual_delete`` tombstone naming
    the deleted edition, stamped synced. The original LTD edition's
    tombstone is left as the operator's delete wrote it.
    """
    org_id, edition_id = await _sync_recreated_draft_after_manual_delete(
        db_session,
        http_client,
        mock_discovery,
        org_slug="ks-reserved-unseen-row",
    )

    rows = await _state_rows_for_draft_slug(db_session, org_id=org_id)
    assert [
        (row.ltd_id, row.tombstone_reason, row.docverse_id) for row in rows
    ] == [
        (2, TombstoneReason.manual_delete.value, edition_id),
        (3, TombstoneReason.manual_delete.value, edition_id),
    ]
    assert rows[1].date_tombstoned is not None
    assert rows[1].date_last_synced is not None


@pytest.mark.asyncio
async def test_reserved_slug_veto_lists_under_the_deleted_edition(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
) -> None:
    """The admin tombstones listing names the edition that reserves the slug.

    The veto row carries the deleted edition's id, so its
    ``display_path`` is that edition's ``<project>/<edition>`` path, as
    the operator's own delete reads, and its LTD slug is the recreated
    LTD edition's.
    """
    org_id, _ = await _sync_recreated_draft_after_manual_delete(
        db_session,
        http_client,
        mock_discovery,
        org_slug="ks-reserved-listing",
    )
    logger = structlog.get_logger("test")
    tombstone_service = KeeperSyncTombstoneService(
        session=db_session,
        state_store=KeeperSyncStateStore(session=db_session, logger=logger),
        logger=logger,
    )

    async with db_session.begin():
        listing = await tombstone_service.list_for_org(
            org_id=org_id,
            cursor=None,
            limit=10,
            resource_type=ResourceType.edition,
        )

    [veto] = [entry for entry in listing.page.entries if entry.ltd_id == 3]
    assert veto.ltd_slug == _REVIEW_DRAFT_SLUG
    assert veto.tombstone_reason == TombstoneReason.manual_delete.value
    assert (
        listing.display_path_by_state_id[veto.id]
        == f"pipelines/{_REVIEW_DRAFT_SLUG}"
    )


async def _seed_manually_deleted_native_draft(
    session: AsyncSession, *, org_id: int, project_id: int
) -> int:
    """Create a native draft on LTD's draft slug and delete it by hand.

    A native edition has no ``keeper_sync_state`` row, so the delete
    records its ``manual_delete`` only as the edition's
    ``delete_reason``. Returns the edition's id.
    """
    edition_store = EditionStore(
        session=session, logger=structlog.get_logger("test")
    )
    async with session.begin():
        edition = await edition_store.create(
            project_id=project_id,
            data=EditionCreate(
                slug=_REVIEW_DRAFT_SLUG,
                title="u/jsick/feature",
                kind=EditionKind.draft,
                tracking_mode=TrackingMode.git_ref,
                tracking_params={"git_ref": "u/jsick/feature"},
            ),
        )
        assert await edition_store.soft_delete(
            org_id=org_id,
            project_id=project_id,
            slug=_REVIEW_DRAFT_SLUG,
            reason=TombstoneReason.manual_delete,
        )
    return edition.id


@pytest.mark.asyncio
async def test_cleared_preemptive_tombstone_on_reserved_slug_turns_manual(
    db_session: AsyncSession,
    http_client: httpx2.AsyncClient,
    mock_discovery: respx.Router,
    mock_github: GitHubMock,
) -> None:
    """A lifted pre-import veto that meets a reserved slug turns manual.

    LTD rebuilds the idle draft, so its ``lifecycle_preemptive``
    tombstone is judged again and cleared — but an operator has deleted
    the native edition holding its slug, so the visit imports nothing.
    Left cleared and never synced, the row would read stale to
    ``tier_other`` on every tick. The same row becomes the
    ``manual_delete`` tombstone instead, naming the native edition and
    stamped synced.
    """
    now = datetime.now(tz=UTC)
    scenario = await _start_review_scenario(
        db_session,
        http_client,
        mock_discovery,
        mock_github,
        org_slug="ks-reserved-preemptive",
        first_draft=_review_draft_payload(
            date_rebuilt=now - timedelta(days=200)
        ),
        live_branches=["main", "u/jsick/feature"],
    )
    vetoed = await _draft_state(db_session, org_id=scenario.org_id)
    assert vetoed.tombstone_reason == (
        TombstoneReason.lifecycle_preemptive.value
    )
    native_id = await _seed_manually_deleted_native_draft(
        db_session, org_id=scenario.org_id, project_id=scenario.project_id
    )
    await _backdate_tombstone(
        db_session,
        state_id=vetoed.id,
        date_tombstoned=now - timedelta(days=10),
    )
    _rebuild_review_draft(mock_discovery, date_rebuilt=now - timedelta(days=1))

    result = await scenario.service.sync_project(
        org_id=scenario.org_id, ltd_slug="pipelines"
    )

    outcome = _draft_outcome(result)
    assert outcome.tombstone_verdict is TombstoneVerdict.cleared
    assert outcome.short_circuited is True
    assert outcome.restored is False
    [state] = await _state_rows_for_draft_slug(
        db_session, org_id=scenario.org_id
    )
    assert state.id == vetoed.id
    assert state.tombstone_reason == TombstoneReason.manual_delete.value
    assert state.tombstone_note is None
    assert state.docverse_id == native_id
    assert state.date_last_synced is not None
    assert not should_refresh_other_edition(state=state, now=_now())
