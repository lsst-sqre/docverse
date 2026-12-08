"""Tests for the ``keeper_sync_project`` worker function.

Wires the real ``KeeperSyncService`` against the alembic-managed test DB,
stubs LTD HTTP via ``respx``, and patches ``Factory.create_ltd_s3_source``
+ ``Factory.create_objectstore_for_org`` so the source/destination side
of :class:`BuildContentCopier` runs against in-memory doubles. This
covers the worker's contract — service is invoked, queue job tracks
its lifecycle, and ``_maybe_finalise_run`` runs in both the happy and
failing paths — without depending on real S3 or R2.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable, Mapping, MutableMapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from importlib.metadata import version as pkg_version
from pathlib import Path
from types import TracebackType
from typing import Any, Self

import httpx
import httpx2
import pytest
import respx
import sentry_sdk
import structlog
from safir.arq import JobMetadata, MockArqQueue
from safir.dependencies.db_session import db_session_dependency
from safir.metrics import MockEventPublisher
from safir.testing.sentry import (
    TestTransport,
    capture_events_fixture,
    sentry_init_fixture,
)
from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs

from docverse.models import (
    BuildStatus,
    EditionCreate,
    EditionKind,
    JobKind,
    KeeperSyncConfig,
    KeeperSyncRunStatus,
    OrganizationCreate,
    ProjectCreate,
    TrackingMode,
)
from docverse.models.queue_enums import PublishStatus
from docverse_server.config import Configuration
from docverse_server.config import config as worker_config
from docverse_server.dbschema.edition import SqlEdition
from docverse_server.dbschema.edition_build_history import (
    SqlEditionBuildHistory,
)
from docverse_server.dbschema.keeper_sync_run import SqlKeeperSyncRun
from docverse_server.dbschema.keeper_sync_state import SqlKeeperSyncState
from docverse_server.dbschema.organization import SqlOrganization
from docverse_server.dbschema.project import SqlProject
from docverse_server.dbschema.queue_job import SqlQueueJob
from docverse_server.domain.base32id import (
    generate_base32_id,
    serialize_base32_id,
    validate_base32_id,
)
from docverse_server.domain.dashboard_context import DashboardContext
from docverse_server.domain.edition import Edition
from docverse_server.domain.edition_build_history import EditionBuildHistory
from docverse_server.domain.keeper_sync_run import KeeperSyncRunActivity
from docverse_server.domain.queue import JobStatus, QueueJob
from docverse_server.exceptions import KeeperSyncSystemicFailureError
from docverse_server.factory import Factory
from docverse_server.metrics import (
    BuildContentCopiedEvent,
    DocverseEvents,
    LifecycleAction,
    MetricsEditionKind,
    build_event_manager,
)
from docverse_server.sentry import initialize_sentry
from docverse_server.services.dashboard.enqueue import (
    DashboardBuildEnqueuer,
    try_enqueue_dashboard_build_by_id,
)
from docverse_server.services.dashboard.publisher import DashboardPublisher
from docverse_server.services.keeper_sync import SliceBudget
from docverse_server.services.keeper_sync import service as service_module
from docverse_server.services.keeper_sync_run import KEEPER_SYNC_QUEUE_NAME
from docverse_server.services.keeper_sync_tombstone import (
    KeeperSyncTombstoneService,
)
from docverse_server.services.lock_service import LockClass, LockKey
from docverse_server.storage.build_store import BuildStore
from docverse_server.storage.edition_build_history_store import (
    EditionBuildHistoryStore,
)
from docverse_server.storage.edition_store import EditionStore
from docverse_server.storage.keeper_sync import (
    KeeperSyncStateStore,
    ResourceType,
    TombstoneReason,
)
from docverse_server.storage.keeper_sync_run_store import KeeperSyncRunStore
from docverse_server.storage.ltd import (
    LtdEdition,
    LtdNotFoundError,
    LtdSourceAccessDeniedError,
)
from docverse_server.storage.objectstore import MockObjectStore
from docverse_server.storage.organization_store import OrganizationStore
from docverse_server.storage.project_store import ProjectStore
from docverse_server.storage.queue_job_store import QueueJobStore
from docverse_server.worker.functions import (
    keeper_sync as keeper_sync_worker_module,
)
from docverse_server.worker.functions.dashboard_build import dashboard_build
from docverse_server.worker.functions.keeper_sync import (
    keeper_sync_project,
    keeper_sync_tier_discovery,
)
from docverse_server.worker.functions.publish_edition import publish_edition
from docverse_server.worker.queues import MAINTENANCE_QUEUE_NAME
from tests.support.arq_cancel import HangUntilCancelled, cancel_when_reached
from tests.support.arq_testing import get_jobs_by_name, register_queue
from tests.support.lock_service_spy import install_recording_lock_service
from tests.support.objectstore import ScriptedUploadStore
from tests.support.queue_dispatch import make_dispatcher
from tests.worker.conftest import make_worker_ctx

LTD_BASE = "https://keeper.lsst.codes"
FIXTURES_DIR = Path(__file__).parent.parent / "storage" / "ltd" / "fixtures"


def _logger() -> structlog.stdlib.BoundLogger:
    return structlog.get_logger("docverse")  # type: ignore[no-any-return]


def _load(name: str) -> dict[str, Any]:
    return json.loads((FIXTURES_DIR / name).read_text())  # type: ignore[no-any-return]


class _FakeLtdSource:
    """In-memory ``LtdSourceProtocol`` backing for worker integration tests.

    ``denied_prefixes`` reproduces LTD's oldest uploads: the keys under
    the prefix are listable but every ``GetObject`` answers
    ``AccessDenied``, because those objects were written without a
    public-read ACL and this source is anonymous.

    ``on_download`` runs as each ``GetObject`` starts, denied or not —
    the seam the slice tests use to spend a budget while a build is
    being read.
    """

    def __init__(
        self,
        objects: dict[str, bytes],
        *,
        denied_prefixes: frozenset[str] = frozenset(),
        on_download: Callable[[], None] | None = None,
    ) -> None:
        self._objects = objects
        self._denied_prefixes = denied_prefixes
        self._on_download = on_download

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        return None

    async def list_keys(self, *, prefix: str) -> list[str]:
        return [k for k in self._objects if k.startswith(prefix)]

    async def download_object(self, *, key: str) -> bytes:
        if self._on_download is not None:
            self._on_download()
        if any(key.startswith(prefix) for prefix in self._denied_prefixes):
            raise LtdSourceAccessDeniedError(
                bucket="lsst-the-docs", key=key, operation="GetObject"
            )
        return self._objects[key]


def _patch_factory_io(
    monkeypatch: pytest.MonkeyPatch,
    *,
    object_store: MockObjectStore,
    source_objects: dict[str, bytes],
    denied_prefixes: frozenset[str] = frozenset(),
    on_download: Callable[[], None] | None = None,
) -> None:
    """Route the factory's S3/objectstore wiring through in-memory doubles."""

    async def _create_objectstore_for_org(
        self: Factory, *, org_id: int, service_label: str, **options: object
    ) -> MockObjectStore:
        return object_store

    def _create_ltd_s3_source(
        self: Factory, *, bucket: str = "lsst-the-docs"
    ) -> _FakeLtdSource:
        return _FakeLtdSource(
            source_objects,
            denied_prefixes=denied_prefixes,
            on_download=on_download,
        )

    monkeypatch.setattr(
        Factory, "create_objectstore_for_org", _create_objectstore_for_org
    )
    monkeypatch.setattr(Factory, "create_ltd_s3_source", _create_ltd_s3_source)


async def _seed_org(
    db_session: AsyncSession,
    *,
    publishing_store_label: str | None = "mock-store",
) -> tuple[int, str]:
    logger = _logger()
    org_store = OrganizationStore(session=db_session, logger=logger)
    org = await org_store.create(
        OrganizationCreate(
            slug="ks-worker",
            title="KS Worker",
            base_domain="ks-worker.example.com",
        )
    )
    await org_store.update_keeper_sync_config(
        slug=org.slug,
        config=KeeperSyncConfig(
            enabled=True,
            project_slugs=["pipelines"],
        ),
    )
    if publishing_store_label is not None:
        await db_session.execute(
            update(SqlOrganization)
            .where(SqlOrganization.id == org.id)
            .values(publishing_store_label=publishing_store_label)
        )
        await db_session.flush()
    return org.id, org.slug


async def _seed_run(db_session: AsyncSession, *, org_id: int) -> int:
    row = SqlKeeperSyncRun(
        public_id=validate_base32_id(generate_base32_id()),
        org_id=org_id,
        kind="backfill",
        status="in_progress",
    )
    db_session.add(row)
    await db_session.flush()
    await db_session.refresh(row)
    return row.id


async def _seed_project_queue_job(
    db_session: AsyncSession,
    *,
    org_id: int,
    run_id: int,
    backend_job_id: str = "test-arq-project-1",
) -> int:
    queue_job_store = QueueJobStore(session=db_session, logger=_logger())
    queue_job = await queue_job_store.create(
        kind=JobKind.keeper_sync_project,
        org_id=org_id,
        keeper_sync_run_id=run_id,
        backend_job_id=backend_job_id,
    )
    return queue_job.id


def _seed_ltd(mock_discovery: respx.Router) -> None:
    """Stub the canonical LTD endpoints for the ``pipelines`` product."""
    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200, json={"editions": [f"{LTD_BASE}/editions/1"]}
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


@pytest.mark.asyncio
async def test_keeper_sync_project_runs_service_and_enqueues_publish(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Happy path: project + edition + build, publish_edition enqueued.

    The keeper_sync_project worker must drive the synced edition's
    finalized build through the same publish path as a normal client
    upload. Asserts:

    * Project / edition / build / state rows landed (the v1 sync
      contract).
    * The edition's ``publish_status`` is ``pending`` and a matching
      ``EditionBuildHistory`` row exists with ``publish_status=pending``.
    * A ``publish_edition`` ``QueueJob`` row was created carrying
      ``keeper_sync_run_id`` so it rolls into the parent run's progress.
    * A ``publish_edition`` arq job was enqueued on the *regular* queue
      (``docverse:queue``), not the dedicated ``docverse:sync-queue``,
      so the existing publish-edition worker pool picks it up.
    * The parent run remains ``in_progress`` because the publish child
      is still queued — finalisation cascades through the publish_edition
      worker once it completes.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        queue_job_id = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )

    _seed_ltd(mock_discovery)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>v1</html>",
        "pipelines/builds/42/assets/app.js": b"console.log(1)",
    }
    _patch_factory_io(
        monkeypatch,
        object_store=object_store,
        source_objects=source_objects,
    )

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    result = await keeper_sync_project(
        ctx,
        {
            "org_id": org_id,
            "org_slug": org_slug,
            "run_id": run_id,
            "queue_job_id": queue_job_id,
            "ltd_slug": "pipelines",
            "ltd_base_url": LTD_BASE,
        },
    )
    await ctx["http_client"].aclose()
    assert result == "completed"

    publish_jobs = get_jobs_by_name(
        mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    assert len(publish_jobs) == 1
    publish_payload = publish_jobs[0].kwargs["payload"]
    assert publish_payload["edition_slug"] == "__main"
    assert publish_payload["project_slug"] == "pipelines"
    assert publish_payload["org_id"] == org_id
    # A backfill's first import measures no sync lag: the edition predates
    # the project, so LTD's ``date_rebuilt`` dates a rebuild that happened
    # before Docverse mirrored it.
    assert "ltd_date_rebuilt" not in publish_payload

    async for session in db_session_dependency():
        async with session.begin():
            project_store = ProjectStore(session=session, logger=_logger())
            project = await project_store.get_by_slug(
                org_id=org_id, slug="pipelines"
            )
            assert project is not None

            edition_store = EditionStore(session=session, logger=_logger())
            main_edition = await edition_store.get_by_slug(
                project_id=project.id, slug="__main"
            )
            assert main_edition is not None
            assert main_edition.current_build_id is not None
            assert main_edition.publish_status == PublishStatus.pending

            build_store = BuildStore(session=session, logger=_logger())
            build = await build_store.get_by_id(main_edition.current_build_id)
            assert build is not None
            assert build.status == BuildStatus.completed
            assert build.uploader == "keeper-sync"

            history_store = EditionBuildHistoryStore(
                session=session, logger=_logger()
            )
            history = await history_store.get_by_edition_and_build(
                edition_id=main_edition.id, build_id=build.id
            )
            assert history is not None
            assert history.publish_status == PublishStatus.pending

            state_store = KeeperSyncStateStore(
                session=session, logger=_logger()
            )
            project_state = await state_store.get(
                org_id=org_id,
                resource_type=ResourceType.project,
                ltd_slug="pipelines",
            )
            assert project_state is not None
            assert project_state.docverse_id == project.id
            build_state = await state_store.get(
                org_id=org_id,
                resource_type=ResourceType.build,
                ltd_id=42,
            )
            assert build_state is not None
            assert build_state.docverse_id == build.id

            queue_job_store = QueueJobStore(session=session, logger=_logger())
            qj = await queue_job_store.get(queue_job_id)
            assert qj is not None
            # Zero edition failures stays plain ``completed`` — the
            # ``completed_with_errors`` status is reserved for a genuine
            # partial import, so a clean run is never ambiguous.
            assert qj.status == JobStatus.completed

            publish_qj = await queue_job_store.get_by_backend_job_id(
                publish_jobs[0].id
            )
            assert publish_qj is not None
            assert publish_qj.kind == JobKind.publish_edition
            assert publish_qj.keeper_sync_run_id == run_id
            assert publish_qj.edition_id == main_edition.id
            assert publish_qj.build_id == build.id
            assert publish_qj.org_id == org_id
            assert publish_qj.project_id == project.id

            run_store = KeeperSyncRunStore(session=session, logger=_logger())
            run = await run_store.get(run_id)
            assert run is not None
            # Publish child is still queued, so the run waits for it.
            assert run.status == KeeperSyncRunStatus.in_progress

    # Build content actually landed in the destination object store.
    assert any(k.endswith("/index.html") for k in object_store.objects)
    assert any(k.endswith("/app.js") for k in object_store.objects)


@dataclass
class _NewProjectSync:
    """One ``keeper_sync_project`` job that created its project."""

    result: str
    mock_arq: MockArqQueue
    project_id: int
    logs: list[MutableMapping[str, Any]]


async def _sync_new_project(
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
    *,
    doc_repo: str | None = None,
    fail_resolve_enqueue: bool = False,
) -> _NewProjectSync:
    """Run one ``keeper_sync_project`` job that creates its project.

    ``doc_repo`` replaces the LTD product's own (a github.com URL), and
    ``fail_resolve_enqueue`` makes the mock queue raise for
    ``project_github_resolve`` while it accepts every other job — the
    forced enqueue failure. The maintenance queue is registered, so an
    enqueue onto it lands unless forced to fail.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        queue_job_id = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )
    _seed_ltd(mock_discovery)
    if doc_repo is not None:
        product = _load("product_pipelines.json")
        product["doc_repo"] = doc_repo
        mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
            return_value=httpx.Response(200, json=product)
        )
    _patch_factory_io(
        monkeypatch,
        object_store=MockObjectStore(),
        source_objects={"pipelines/builds/42/index.html": b"<html>v1</html>"},
    )

    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    register_queue(mock_arq, MAINTENANCE_QUEUE_NAME)
    if fail_resolve_enqueue:
        real_enqueue = mock_arq.enqueue

        async def _enqueue(
            task_name: str, *args: Any, **kwargs: Any
        ) -> JobMetadata:
            if task_name == "project_github_resolve":
                msg = "maintenance queue unavailable"
                raise RuntimeError(msg)
            return await real_enqueue(task_name, *args, **kwargs)

        monkeypatch.setattr(mock_arq, "enqueue", _enqueue)

    ctx = make_worker_ctx(http_client=httpx2.AsyncClient(), arq_queue=mock_arq)
    with capture_logs() as logs:
        result = await keeper_sync_project(
            ctx,
            {
                "org_id": org_id,
                "org_slug": org_slug,
                "run_id": run_id,
                "queue_job_id": queue_job_id,
                "ltd_slug": "pipelines",
                "ltd_base_url": LTD_BASE,
            },
        )
    await ctx["http_client"].aclose()
    return _NewProjectSync(
        result=result,
        mock_arq=mock_arq,
        project_id=await _project_id_for(org_id=org_id),
        logs=logs,
    )


@pytest.mark.asyncio
async def test_keeper_sync_project_enqueues_github_resolve_for_new_project(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A project created for a github.com ``doc_repo`` gets its ids resolved.

    Keeper-sync creates the project as the REST create handler does, so
    it enqueues the same one ``project_github_resolve`` job onto the
    maintenance pool (PRD #803), and the project learns its
    installation, owner and repository ids and default branch within
    minutes instead of waiting on the daily audit.
    """
    sync = await _sync_new_project(db_session, mock_discovery, monkeypatch)

    assert sync.result == "completed"
    resolves = get_jobs_by_name(sync.mock_arq, "project_github_resolve")
    assert [job.queue_name for job in resolves] == [MAINTENANCE_QUEUE_NAME]
    assert resolves[0].kwargs["payload"] == {"project_id": sync.project_id}


@pytest.mark.asyncio
async def test_keeper_sync_project_skips_github_resolve_for_non_github_repo(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A project created for a non-GitHub ``doc_repo`` enqueues no resolve.

    Its repository goes into ``source_url`` and the project has no
    GitHub binding, so a resolve could only ever answer ``skipped``.
    """
    sync = await _sync_new_project(
        db_session,
        mock_discovery,
        monkeypatch,
        doc_repo="https://gitlab.com/lsst/pipelines_lsst_io",
    )

    assert sync.result == "completed"
    assert get_jobs_by_name(sync.mock_arq, "project_github_resolve") == []


@pytest.mark.asyncio
async def test_keeper_sync_project_completes_when_github_resolve_enqueue_fails(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A resolve enqueue that fails is logged; the project still syncs.

    The resolve is opportunistic — the daily audit is its backstop — so
    a queue failure costs only the enqueue: the job imports the
    project's editions, hands their publishes to the queue, and
    finishes ``completed``.
    """
    sync = await _sync_new_project(
        db_session, mock_discovery, monkeypatch, fail_resolve_enqueue=True
    )

    assert sync.result == "completed"
    assert get_jobs_by_name(sync.mock_arq, "project_github_resolve") == []
    assert len(get_jobs_by_name(sync.mock_arq, "publish_edition")) == 1
    failures = [
        entry
        for entry in sync.logs
        if entry["event"] == "Failed to enqueue project_github_resolve"
    ]
    assert len(failures) == 1
    assert failures[0]["log_level"] == "error"
    assert failures[0]["project_id"] == sync.project_id


@pytest.mark.asyncio
async def test_keeper_sync_project_publishes_adopted_edition_under_native_slug(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An adopted edition's publish carries the persisted native slug.

    PRD #409: a native edition already tracks ``tickets/DM-54686`` under
    the slugified ``tickets-DM-54686`` slug; keeper-sync imports LTD's own
    ``DM-54686`` slug on the same ref and adopts the native edition. The
    enqueued ``publish_edition`` job must carry the *persisted* slug
    (``tickets-DM-54686``) — both publish paths resolve the edition via
    ``get_by_slug``, so the keeper-derived ``DM-54686`` would miss the row
    and the freshly-synced build would fail to publish.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        queue_job_id = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )
        # A native auto-created edition already tracks the branch ref under
        # the slugified slug, before keeper-sync ever runs.
        project_store = ProjectStore(session=db_session, logger=_logger())
        seed_project = await project_store.create(
            org_id=org_id,
            data=ProjectCreate(
                slug="pipelines",
                title="LSST Science Pipelines",
                source_url="https://example.com/lsst/pipelines",
            ),
        )
        edition_store = EditionStore(session=db_session, logger=_logger())
        native_edition = await edition_store.create(
            project_id=seed_project.id,
            data=EditionCreate(
                slug="tickets-DM-54686",
                title="DM-54686",
                kind=EditionKind.draft,
                tracking_mode=TrackingMode.git_ref,
                tracking_params={"git_ref": "tickets/DM-54686"},
            ),
        )
    native_edition_id = native_edition.id

    # LTD reports the same branch under its own ``DM-54686`` slug.
    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200, json={"editions": [f"{LTD_BASE}/editions/2"]}
        )
    )
    branch_edition = _load("edition_branch_git_refs.json")
    branch_edition["slug"] = "DM-54686"
    branch_edition["title"] = "DM-54686"
    branch_edition["tracked_refs"] = ["tickets/DM-54686"]
    branch_edition["build_url"] = f"{LTD_BASE}/builds/43"
    mock_discovery.get(f"{LTD_BASE}/editions/2").mock(
        return_value=httpx.Response(200, json=branch_edition)
    )
    branch_build = _load("build.json")
    branch_build["self_url"] = f"{LTD_BASE}/builds/43"
    branch_build["bucket_root_dir"] = "pipelines/builds/43"
    mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=branch_build)
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/43/index.html": b"<html>branch</html>",
    }
    _patch_factory_io(
        monkeypatch,
        object_store=object_store,
        source_objects=source_objects,
    )

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    result = await keeper_sync_project(
        ctx,
        {
            "org_id": org_id,
            "org_slug": org_slug,
            "run_id": run_id,
            "queue_job_id": queue_job_id,
            "ltd_slug": "pipelines",
            "ltd_base_url": LTD_BASE,
        },
    )
    await ctx["http_client"].aclose()
    assert result == "completed"

    publish_jobs = get_jobs_by_name(
        mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    assert len(publish_jobs) == 1
    publish_payload = publish_jobs[0].kwargs["payload"]
    # The publish job must carry the persisted native slug so
    # ``publish_edition``'s ``get_by_slug`` resolves the adopted edition;
    # the keeper-derived ``DM-54686`` slug would miss the row entirely.
    assert publish_payload["edition_slug"] == "tickets-DM-54686"
    assert publish_payload["edition_id"] == native_edition_id

    async for session in db_session_dependency():
        async with session.begin():
            project_store = ProjectStore(session=session, logger=_logger())
            project = await project_store.get_by_slug(
                org_id=org_id, slug="pipelines"
            )
            assert project is not None

            edition_store = EditionStore(session=session, logger=_logger())
            # The adopted edition got the synced build and a pending publish.
            adopted = await edition_store.get_by_slug(
                project_id=project.id, slug="tickets-DM-54686"
            )
            assert adopted is not None
            assert adopted.id == native_edition_id
            assert adopted.current_build_id is not None
            assert adopted.publish_status == PublishStatus.pending

            # No second row was created under the keeper-derived slug.
            keeper_slugged = await edition_store.get_by_slug(
                project_id=project.id, slug="DM-54686"
            )
            assert keeper_slugged is None


@pytest.mark.asyncio
async def test_keeper_sync_project_short_circuit_skips_publish_enqueue(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A short-circuited sync (LTD ``date_rebuilt`` unchanged) skips publish.

    Runs ``keeper_sync_project`` twice for the same product. The first
    pass populates everything (project / edition / build / state rows
    and a ``publish_edition`` arq job). The second pass observes the
    ``keeper_sync_state`` row's ``date_rebuilt_seen`` matches LTD's
    ``date_rebuilt`` and short-circuits inside ``KeeperSyncService.
    sync_build``. It must NOT enqueue a redundant ``publish_edition``
    arq job — re-publishing on every reconciliation tick would burn
    KV writes without any state change.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        first_qj = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )

    _seed_ltd(mock_discovery)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>v1</html>",
    }
    _patch_factory_io(
        monkeypatch,
        object_store=object_store,
        source_objects=source_objects,
    )

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    payload: dict[str, Any] = {
        "org_id": org_id,
        "org_slug": org_slug,
        "run_id": run_id,
        "queue_job_id": first_qj,
        "ltd_slug": "pipelines",
        "ltd_base_url": LTD_BASE,
    }

    first_result = await keeper_sync_project(ctx, payload)
    assert first_result == "completed"
    publish_after_first = get_jobs_by_name(
        mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    assert len(publish_after_first) == 1

    # Second pass on the same LTD state — must short-circuit.
    async with db_session.begin():
        second_qj = await _seed_project_queue_job(
            db_session,
            org_id=org_id,
            run_id=run_id,
            backend_job_id="test-arq-project-2",
        )
    payload["queue_job_id"] = second_qj
    second_result = await keeper_sync_project(ctx, payload)
    await ctx["http_client"].aclose()
    assert second_result == "completed"

    publish_after_second = get_jobs_by_name(
        mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    # Still exactly one publish job — the second pass short-circuited.
    assert len(publish_after_second) == 1


async def _drift_edition_clocks(*, org_id: int) -> None:
    """Move every ``pipelines`` edition's ``date_updated`` to now.

    Stands in for whatever leaves a synced row off LTD's clock between
    visits: an import from before PRD #706, a kind convergence, an
    operator's ``PATCH``. The next visit then has a clock to restamp.
    """
    project_id = await _project_id_for(org_id=org_id)
    async for session in db_session_dependency():
        async with session.begin():
            await session.execute(
                update(SqlEdition)
                .where(SqlEdition.project_id == project_id)
                .values(date_updated=func.now())
            )
        return


@pytest.mark.asyncio
async def test_keeper_sync_project_summary_log_counts_restamped_editions(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The project's terminal log line reports how many clocks moved.

    ``restamped_edition_count`` is the operator's read on the PRD #706
    backfill: a full org run over already-synced projects reports a
    non-zero count, and a repeat run reports zero once every edition
    carries LTD's clock.

    Four passes over one unchanged LTD ``main``. The first imports and
    stamps it. Its publish enqueue flips ``publish_status`` without
    moving the clock, so the second pass finds nothing to fix. A drift
    then stands in for a row imported before the stamp existed: the
    third pass re-asserts LTD's dates, and the fourth is clean again.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)

    _seed_ltd(mock_discovery)
    _patch_factory_io(
        monkeypatch,
        object_store=MockObjectStore(),
        source_objects={"pipelines/builds/42/index.html": b"<html>v1</html>"},
    )

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    async def summary_restamped_counts(backend_job_id: str) -> list[int]:
        async with db_session.begin():
            queue_job_id = await _seed_project_queue_job(
                db_session,
                org_id=org_id,
                run_id=run_id,
                backend_job_id=backend_job_id,
            )
        with capture_logs() as logs:
            result = await keeper_sync_project(
                ctx,
                {
                    "org_id": org_id,
                    "org_slug": org_slug,
                    "run_id": run_id,
                    "queue_job_id": queue_job_id,
                    "ltd_slug": "pipelines",
                    "ltd_base_url": LTD_BASE,
                },
            )
        assert result == "completed"
        return [
            event["restamped_edition_count"]
            for event in logs
            if event["event"] == "Keeper-sync project completed"
        ]

    assert await summary_restamped_counts("test-arq-project-1") == [1]
    assert await summary_restamped_counts("test-arq-project-2") == [0]
    await _drift_edition_clocks(org_id=org_id)
    assert await summary_restamped_counts("test-arq-project-3") == [1]
    assert await summary_restamped_counts("test-arq-project-4") == [0]
    await ctx["http_client"].aclose()


@pytest.mark.asyncio
async def test_keeper_sync_project_self_heals_unpublished_short_circuit(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Short-circuited sync re-publishes an edition that was never published.

    Simulates the staging shape from the first sync runs that landed
    before the publish-enqueue path existed: an edition has its
    ``current_build_id`` set, the build is ``completed``, and a
    ``keeper_sync_state`` row matches LTD's ``date_rebuilt`` — but no
    publish was ever enqueued against this build, so neither the
    edition's ``publish_status`` nor an ``edition_build_history`` row for
    the pair exists. On the next sync run the build sync still
    short-circuits (no LTD-side change), but the worker must observe
    the unpublished edition and enqueue a catch-up
    ``publish_edition`` job so KV + dashboard come into sync.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        first_qj = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )

    _seed_ltd(mock_discovery)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>v1</html>",
    }
    _patch_factory_io(
        monkeypatch,
        object_store=object_store,
        source_objects=source_objects,
    )

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    payload: dict[str, Any] = {
        "org_id": org_id,
        "org_slug": org_slug,
        "run_id": run_id,
        "queue_job_id": first_qj,
        "ltd_slug": "pipelines",
        "ltd_base_url": LTD_BASE,
    }

    first_result = await keeper_sync_project(ctx, payload)
    assert first_result == "completed"
    publish_after_first = get_jobs_by_name(
        mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    assert len(publish_after_first) == 1

    # Erase every trace of the publish to mimic data that landed before
    # the publish-enqueue path existed.
    await _clear_publish_traces(org_id=org_id, edition_slug="__main")

    async with db_session.begin():
        second_qj = await _seed_project_queue_job(
            db_session,
            org_id=org_id,
            run_id=run_id,
            backend_job_id="test-arq-project-2",
        )
    payload["queue_job_id"] = second_qj
    second_result = await keeper_sync_project(ctx, payload)
    await ctx["http_client"].aclose()
    assert second_result == "completed"

    publish_after_second = get_jobs_by_name(
        mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    # The second pass short-circuited but observed the unpublished edition,
    # so a catch-up publish was enqueued.
    assert len(publish_after_second) == 2

    second_payload = publish_after_second[1].kwargs["payload"]
    assert second_payload["edition_slug"] == "__main"
    assert second_payload["project_slug"] == "pipelines"
    assert second_payload["org_id"] == org_id
    # A self-heal republishes a rebuild imported on an earlier visit, so
    # the time since LTD's rebuild is no sync lag and is not reported.
    assert "ltd_date_rebuilt" not in second_payload

    async for session in db_session_dependency():
        async with session.begin():
            edition_store = EditionStore(session=session, logger=_logger())
            project_store = ProjectStore(session=session, logger=_logger())
            project = await project_store.get_by_slug(
                org_id=org_id, slug="pipelines"
            )
            assert project is not None
            edition = await edition_store.get_by_slug(
                project_id=project.id, slug="__main"
            )
            assert edition is not None
            assert edition.publish_status == PublishStatus.pending

            queue_job_store = QueueJobStore(session=session, logger=_logger())
            self_heal_qj = await queue_job_store.get_by_backend_job_id(
                publish_after_second[1].id
            )
            assert self_heal_qj is not None
            assert self_heal_qj.kind == JobKind.publish_edition
            assert self_heal_qj.keeper_sync_run_id == run_id


@pytest.mark.asyncio
async def test_keeper_sync_project_failure_marks_queue_job_and_finalises_run(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """LTD 404 → exception bubbles, queue job ``failed``, run finalised."""
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        queue_job_id = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )

    # Product endpoint returns 404 — the LTD client will raise after
    # exhausting its bounded retry, and the worker must surface the
    # exception while still flipping the queue-job + run status rows.
    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(404)
    )

    object_store = MockObjectStore()
    _patch_factory_io(
        monkeypatch, object_store=object_store, source_objects={}
    )

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    with pytest.raises(LtdNotFoundError):
        await keeper_sync_project(
            ctx,
            {
                "org_id": org_id,
                "org_slug": org_slug,
                "run_id": run_id,
                "queue_job_id": queue_job_id,
                "ltd_slug": "pipelines",
                "ltd_base_url": LTD_BASE,
            },
        )
    await ctx["http_client"].aclose()

    async for session in db_session_dependency():
        async with session.begin():
            queue_job_store = QueueJobStore(session=session, logger=_logger())
            qj = await queue_job_store.get(queue_job_id)
            assert qj is not None
            assert qj.status == JobStatus.failed
            assert qj.errors is not None
            assert qj.errors.get("message")

            run_store = KeeperSyncRunStore(session=session, logger=_logger())
            run = await run_store.get(run_id)
            assert run is not None
            # Single child failed → run finalises as partial_failure.
            assert run.status == KeeperSyncRunStatus.partial_failure

    # Nothing was copied to the destination on the failure path.
    assert object_store.objects == {}


@pytest.mark.asyncio
async def test_keeper_sync_project_skips_reaped_queue_job(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A run child a reaper already failed is skipped, not raised on.

    The late-delivery guard from PRD #538. LTD is deliberately left
    unstubbed: if the guard let the job body run, the sync would raise
    instead of returning cleanly.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        queue_job_id = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )
        # Stand in for the abandoned sweep having failed this child
        # (and rolled the run up) before arq delivered it.
        queue_job_store = QueueJobStore(session=db_session, logger=_logger())
        await queue_job_store.fail(
            queue_job_id,
            errors={
                "message": "Abandoned keeper_sync_project",
                "type": "AbandonedQueueJob",
            },
        )

    object_store = MockObjectStore()
    _patch_factory_io(
        monkeypatch, object_store=object_store, source_objects={}
    )

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    with capture_logs() as captured:
        result = await keeper_sync_project(
            ctx,
            {
                "org_id": org_id,
                "org_slug": org_slug,
                "run_id": run_id,
                "queue_job_id": queue_job_id,
                "ltd_slug": "pipelines",
                "ltd_base_url": LTD_BASE,
            },
        )
    await ctx["http_client"].aclose()

    assert result == "skipped"
    warnings = [
        event
        for event in captured
        if event.get("log_level") == "warning"
        and event.get("queue_job_status") == JobStatus.failed.value
    ]
    assert len(warnings) == 1
    assert warnings[0]["queue_job_kind"] == JobKind.keeper_sync_project.value

    # No job body ran: nothing copied, the reaped row untouched, and the
    # parent run left exactly as the reaper left it.
    assert object_store.objects == {}
    async for session in db_session_dependency():
        async with session.begin():
            store = QueueJobStore(session=session, logger=_logger())
            qj = await store.get(queue_job_id)
            assert qj is not None
            assert qj.status == JobStatus.failed
            assert qj.date_started is None

            run_store = KeeperSyncRunStore(session=session, logger=_logger())
            run = await run_store.get(run_id)
            assert run is not None
            assert run.status == KeeperSyncRunStatus.in_progress


@pytest.mark.asyncio
async def test_keeper_sync_project_publishes_run_completed(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Finalising a run publishes one ``keeper_sync_run_completed`` event."""
    _manager, events = await build_event_manager(Configuration())

    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        queue_job_id = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )

    # LTD 404 → the run's single attributed child fails, so the run
    # finalises as partial_failure (success=False).
    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(404)
    )
    object_store = MockObjectStore()
    _patch_factory_io(
        monkeypatch, object_store=object_store, source_objects={}
    )

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(
        http_client=http_client, arq_queue=mock_arq, events=events
    )

    with pytest.raises(LtdNotFoundError):
        await keeper_sync_project(
            ctx,
            {
                "org_id": org_id,
                "org_slug": org_slug,
                "run_id": run_id,
                "queue_job_id": queue_job_id,
                "ltd_slug": "pipelines",
                "ltd_base_url": LTD_BASE,
            },
        )
    await ctx["http_client"].aclose()

    publisher = events.keeper_sync_run_completed
    assert isinstance(publisher, MockEventPublisher)
    assert len(publisher.published) == 1
    event = publisher.published[0]
    assert event.organization == org_slug
    # A keeper-sync run is org-scoped, so the event carries no project.
    assert event.project is None
    assert event.success is False
    assert event.total_count == 1
    assert event.succeeded_count == 0
    assert event.failed_count == 1
    assert event.elapsed >= timedelta(0)


async def _prepare_copy_metrics_sync(
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
    *,
    object_store: MockObjectStore,
    source_objects: dict[str, bytes] | None = None,
) -> tuple[dict[str, Any], dict[str, Any], DocverseEvents]:
    """Set up one ``keeper_sync_project`` run with metrics recording on.

    Seeds the single-edition ``pipelines`` product, routes the copier's
    destination to ``object_store``, and stubs the build-level copy
    retry's 30 s wait. ``source_objects`` replaces the LTD bucket's
    default one-page build. Returns the worker ctx, the job payload, and
    the events whose ``build_content_copied`` publisher the test reads.
    """
    _manager, events = await build_event_manager(Configuration())
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        queue_job_id = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )
    _seed_ltd(mock_discovery)
    _patch_factory_io(
        monkeypatch,
        object_store=object_store,
        source_objects=source_objects
        or {"pipelines/builds/42/index.html": b"<html>v1</html>"},
    )

    async def _no_wait(delay: float) -> None:
        return None

    monkeypatch.setattr(service_module, "_sleep", _no_wait)
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(), arq_queue=mock_arq, events=events
    )
    payload = {
        "org_id": org_id,
        "org_slug": org_slug,
        "run_id": run_id,
        "queue_job_id": queue_job_id,
        "ltd_slug": "pipelines",
        "ltd_base_url": LTD_BASE,
    }
    return ctx, payload, events


def _copied_events(events: DocverseEvents) -> list[BuildContentCopiedEvent]:
    """Return what the ``build_content_copied`` publisher recorded."""
    publisher = events.build_content_copied
    assert isinstance(publisher, MockEventPublisher)
    return list(publisher.published)


def _assert_copy_lag(
    event: BuildContentCopiedEvent, *, date_rebuilt: datetime
) -> None:
    """Assert ``event`` reports the copy's lag behind an LTD rebuild.

    The lag runs from LTD's ``date_rebuilt`` to the copy's end, so it
    covers at least the copy itself and at most the time since that
    rebuild.
    """
    assert event.ltd_lag_seconds is not None
    since_rebuilt = datetime.now(tz=UTC) - date_rebuilt
    assert event.duration_seconds <= event.ltd_lag_seconds
    assert event.ltd_lag_seconds <= since_rebuilt.total_seconds()


@pytest.mark.asyncio
async def test_keeper_sync_project_publishes_build_content_copied(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A copied build publishes one event naming the uploads it retried.

    The upload that landed on its second attempt never failed the copy,
    so this event is the only place a dashboard can see it.
    """
    ctx, payload, events = await _prepare_copy_metrics_sync(
        db_session,
        mock_discovery,
        monkeypatch,
        object_store=ScriptedUploadStore({"index.html": [2]}),
    )

    result = await keeper_sync_project(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"
    published = _copied_events(events)
    assert len(published) == 1
    event = published[0]
    assert event.organization == payload["org_slug"]
    assert event.project == "pipelines"
    assert event.ltd_slug == "pipelines"
    assert event.object_count == 1
    assert event.total_size_bytes == len(b"<html>v1</html>")
    assert event.peak_concurrent_copies == 1
    assert event.retried_object_count == 1
    assert event.exhausted_object_count == 0
    assert event.build_retry_used is False
    assert event.succeeded is True
    assert event.duration_seconds >= 0
    # The copy is ``main``'s first import, a backfill of an edition older
    # than the project, which measures no sync lag.
    assert event.ltd_lag_seconds is None


@pytest.mark.asyncio
async def test_keeper_sync_project_reports_excluded_cache_keys(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The event counts the cache keys the copy left in LTD (PRD #853)."""
    ctx, payload, events = await _prepare_copy_metrics_sync(
        db_session,
        mock_discovery,
        monkeypatch,
        object_store=MockObjectStore(),
        source_objects={
            "pipelines/builds/42/index.html": b"<html>v1</html>",
            "pipelines/builds/42/.doctrees/environment.pickle": b"pickle",
            "pipelines/builds/42/.buildinfo": b"# Sphinx build info",
        },
    )

    result = await keeper_sync_project(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"
    published = _copied_events(events)
    assert len(published) == 1
    assert published[0].excluded_object_count == 2
    assert published[0].object_count == 1


@pytest.mark.asyncio
async def test_keeper_sync_project_reports_a_rerun_copy_once(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A copy the build-level retry recovered publishes one event, not two."""
    ctx, payload, events = await _prepare_copy_metrics_sync(
        db_session,
        mock_discovery,
        monkeypatch,
        object_store=ScriptedUploadStore(
            {"index.html": [httpx2.ConnectTimeout("")]}
        ),
    )

    result = await keeper_sync_project(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"
    published = _copied_events(events)
    assert len(published) == 1
    assert published[0].build_retry_used is True
    assert published[0].succeeded is True
    assert published[0].exhausted_object_count == 1


@pytest.mark.asyncio
async def test_keeper_sync_project_reports_a_copy_that_failed_twice(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A copy that fails both passes still publishes its one event.

    The failure goes on to fail the job — the project's only edition
    imported nothing — but the event is already out, saying which
    uploads ran out of attempts.
    """
    ctx, payload, events = await _prepare_copy_metrics_sync(
        db_session,
        mock_discovery,
        monkeypatch,
        object_store=ScriptedUploadStore(
            {
                "index.html": [
                    httpx2.ConnectTimeout("first"),
                    httpx2.ConnectTimeout("second"),
                ]
            }
        ),
    )

    with pytest.raises(KeeperSyncSystemicFailureError):
        await keeper_sync_project(ctx, payload)
    await ctx["http_client"].aclose()

    published = _copied_events(events)
    assert len(published) == 1
    assert published[0].succeeded is False
    assert published[0].build_retry_used is True
    assert published[0].exhausted_object_count >= 1


@pytest.mark.asyncio
async def test_keeper_sync_project_failure_captures_to_sentry(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The worker's explicit ``capture_exception`` reaches Sentry on failure.

    Locks the worker-side analogue of the FastAPI exception handler from
    PRD #338 (user stories 2, 3, 23, 24): when ``keeper_sync_project``
    catches an exception in its outer ``except`` block, transitions the
    queue-job to ``failed``, and re-raises, the explicit
    ``sentry_sdk.capture_exception(exc)`` produces exactly one Sentry
    envelope tagged with the worker-keeper-sync component and the
    package ``release``. The structured-log breadcrumb
    (``logger.exception``) and the queue-job ``failed`` transition both
    stay intact — Sentry is additive, never a replacement.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        queue_job_id = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )

    # Force the LTD product fetch to 404 so ``LtdNotFoundError`` propagates
    # out of ``KeeperSyncService.sync_project`` and hits the worker's
    # outer ``except``.
    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(404)
    )
    object_store = MockObjectStore()
    _patch_factory_io(
        monkeypatch, object_store=object_store, source_objects={}
    )

    # Sentry test transport + DSN gating must be in place *before*
    # ``initialize_sentry`` runs — otherwise the wrapper's
    # ``should_enable_sentry`` early-return leaves the SDK uninitialised
    # and the explicit capture never reaches a transport.
    monkeypatch.setenv("SENTRY_DSN", "https://test@example.com/1")
    monkeypatch.setenv("SENTRY_ENVIRONMENT", "test")
    real_init = sentry_sdk.init

    def _init_with_test_transport(*args: Any, **kwargs: Any) -> Any:
        kwargs.setdefault("transport", TestTransport())
        return real_init(*args, **kwargs)

    monkeypatch.setattr(sentry_sdk, "init", _init_with_test_transport)

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    with sentry_init_fixture():
        initialize_sentry(component="worker-keeper-sync")
        captured = capture_events_fixture(monkeypatch)()

        with pytest.raises(LtdNotFoundError):
            await keeper_sync_project(
                ctx,
                {
                    "org_id": org_id,
                    "org_slug": org_slug,
                    "run_id": run_id,
                    "queue_job_id": queue_job_id,
                    "ltd_slug": "pipelines",
                    "ltd_base_url": LTD_BASE,
                },
            )

        assert len(captured.errors) == 1
        event = captured.errors[0]
        assert event["release"] == pkg_version("docverse-server")
        assert event["tags"]["service"] == "docverse"
        assert event["tags"]["component"] == "worker-keeper-sync"
        exc_values = event["exception"]["values"]
        assert any(exc["type"] == "LtdNotFoundError" for exc in exc_values)
    await ctx["http_client"].aclose()

    # The failure transitions the queue-job + run row are still in place
    # — Sentry is additive to the existing finalisation contract.
    async for session in db_session_dependency():
        async with session.begin():
            queue_job_store = QueueJobStore(session=session, logger=_logger())
            qj = await queue_job_store.get(queue_job_id)
            assert qj is not None
            assert qj.status == JobStatus.failed
            run_store = KeeperSyncRunStore(session=session, logger=_logger())
            run = await run_store.get(run_id)
            assert run is not None
            assert run.status == KeeperSyncRunStatus.partial_failure


@pytest.mark.asyncio
async def test_keeper_sync_project_objectstore_failure_leaves_no_open_txn(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Objectstore resolution raising mid-copy leaks no open transaction.

    Drives the failure deeper than the LTD-404 path: the service has
    started copying and invokes the factory's copier closure, which
    calls ``create_objectstore_for_org``. We make that raise *after* the
    factory has entered the autobegun transaction region. The service's
    per-edition boundary absorbs it and the loop reaches its end — but
    this product has exactly one edition, so *every* attempted edition
    failed and the end-of-run check turns that into a
    ``KeeperSyncSystemicFailureError``: a run that imported nothing is
    an outage, not a partial success, on a project of any size. Marking
    the job ``failed`` still needs a session clean enough to open the
    worker's except-branch transaction; a leaked transaction reproduces
    the original bug (``InvalidRequestError: A transaction is already
    begun on this Session``).
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        queue_job_id = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )

    _seed_ltd(mock_discovery)

    async def _create_objectstore_for_org_raises(
        self: Factory, *, org_id: int, service_label: str, **options: object
    ) -> MockObjectStore:
        msg = f"Service {service_label!r} not found"
        raise RuntimeError(msg)

    def _create_ltd_s3_source(
        self: Factory, *, bucket: str = "lsst-the-docs"
    ) -> _FakeLtdSource:
        return _FakeLtdSource({})

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _create_objectstore_for_org_raises,
    )
    monkeypatch.setattr(Factory, "create_ltd_s3_source", _create_ltd_s3_source)

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    with pytest.raises(KeeperSyncSystemicFailureError):
        await keeper_sync_project(
            ctx,
            {
                "org_id": org_id,
                "org_slug": org_slug,
                "run_id": run_id,
                "queue_job_id": queue_job_id,
                "ltd_slug": "pipelines",
                "ltd_base_url": LTD_BASE,
            },
        )
    await ctx["http_client"].aclose()

    async for session in db_session_dependency():
        async with session.begin():
            queue_job_store = QueueJobStore(session=session, logger=_logger())
            qj = await queue_job_store.get(queue_job_id)
            assert qj is not None
            assert qj.status == JobStatus.failed
            assert qj.errors is not None
            assert qj.errors["type"] == "KeeperSyncSystemicFailureError"
            # The edition's own error is chained onto the systemic
            # abort, so the underlying fault stays triageable from the
            # recorded traceback.
            assert "Service 'mock-store' not found" in qj.errors["traceback"]

            # The project's only edition failed, so the job is the run's
            # only child. ``aggregate_activity`` buckets the failed job
            # into ``failed_count``, so the run rolls up
            # ``partial_failure`` — the errors reach the run status
            # without inventing a new one.
            run_store = KeeperSyncRunStore(session=session, logger=_logger())
            run = await run_store.get(run_id)
            assert run is not None
            assert run.status == KeeperSyncRunStatus.partial_failure


@pytest.mark.asyncio
async def test_keeper_sync_project_missing_publishing_store_label(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No ``publishing_store_label`` → worker fails fast with clear error."""
    async with db_session.begin():
        org_id, org_slug = await _seed_org(
            db_session, publishing_store_label=None
        )
        run_id = await _seed_run(db_session, org_id=org_id)
        queue_job_id = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )

    object_store = MockObjectStore()
    _patch_factory_io(
        monkeypatch, object_store=object_store, source_objects={}
    )

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    with pytest.raises(RuntimeError, match="publishing_store_label"):
        await keeper_sync_project(
            ctx,
            {
                "org_id": org_id,
                "org_slug": org_slug,
                "run_id": run_id,
                "queue_job_id": queue_job_id,
                "ltd_slug": "pipelines",
                "ltd_base_url": LTD_BASE,
            },
        )
    await ctx["http_client"].aclose()

    async for session in db_session_dependency():
        async with session.begin():
            queue_job_store = QueueJobStore(session=session, logger=_logger())
            qj = await queue_job_store.get(queue_job_id)
            assert qj is not None
            assert qj.status == JobStatus.failed
            assert qj.errors is not None
            assert "publishing_store_label" in qj.errors["message"]

            run_store = KeeperSyncRunStore(session=session, logger=_logger())
            run = await run_store.get(run_id)
            assert run is not None
            assert run.status == KeeperSyncRunStatus.partial_failure

    # Nothing copied since the worker bailed before constructing the service.
    assert object_store.objects == {}


def _seed_two_edition_ltd(mock_discovery: respx.Router) -> None:
    """Stub LTD with the main edition + one ticket-branch edition."""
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
    mock_discovery.get(f"{LTD_BASE}/editions/2").mock(
        return_value=httpx.Response(200, json=branch_edition)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/42").mock(
        return_value=httpx.Response(200, json=_load("build.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=branch_build)
    )


@pytest.mark.asyncio
async def test_keeper_sync_project_publishes_each_edition_per_iteration(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Full-success multi-edition: per-edition callback fires N times.

    Locks the new contract: every freshly-synced edition gets a
    publish_edition enqueued via the on_edition_synced callback. The
    tail-end self-heal pass observes ``publish_status=pending`` on
    every edition and enqueues nothing extra — guarding against
    double-publish.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        queue_job_id = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )

    _seed_two_edition_ltd(mock_discovery)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>branch</html>",
    }
    _patch_factory_io(
        monkeypatch,
        object_store=object_store,
        source_objects=source_objects,
    )

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    result = await keeper_sync_project(
        ctx,
        {
            "org_id": org_id,
            "org_slug": org_slug,
            "run_id": run_id,
            "queue_job_id": queue_job_id,
            "ltd_slug": "pipelines",
            "ltd_base_url": LTD_BASE,
        },
    )
    await ctx["http_client"].aclose()
    assert result == "completed"

    publish_jobs = get_jobs_by_name(
        mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    # Exactly N=2 publish_edition jobs, one per edition; self-heal
    # found nothing to do at the tail end.
    assert len(publish_jobs) == 2
    publish_slugs = sorted(
        job.kwargs["payload"]["edition_slug"] for job in publish_jobs
    )
    assert publish_slugs == ["__main", "u-jsick-feature"]

    async for session in db_session_dependency():
        async with session.begin():
            project_store = ProjectStore(session=session, logger=_logger())
            project = await project_store.get_by_slug(
                org_id=org_id, slug="pipelines"
            )
            assert project is not None
            edition_store = EditionStore(session=session, logger=_logger())
            for slug in ("__main", "u-jsick-feature"):
                edition = await edition_store.get_by_slug(
                    project_id=project.id, slug=slug
                )
                assert edition is not None
                assert edition.publish_status == PublishStatus.pending

            queue_job_store = QueueJobStore(session=session, logger=_logger())
            for arq_job in publish_jobs:
                qj = await queue_job_store.get_by_backend_job_id(arq_job.id)
                assert qj is not None
                assert qj.kind == JobKind.publish_edition
                assert qj.keeper_sync_run_id == run_id


async def _run_two_edition_sync(
    ctx: dict[str, Any],
    db_session: AsyncSession,
    *,
    org_id: int,
    org_slug: str,
    run_id: int,
    backend_job_id: str,
) -> tuple[str, list[MutableMapping[str, Any]]]:
    """Run one ``keeper_sync_project`` job; return its result and logs."""
    async with db_session.begin():
        queue_job_id = await _seed_project_queue_job(
            db_session,
            org_id=org_id,
            run_id=run_id,
            backend_job_id=backend_job_id,
        )
    with capture_logs() as logs:
        result = await keeper_sync_project(
            ctx,
            {
                "org_id": org_id,
                "org_slug": org_slug,
                "run_id": run_id,
                "queue_job_id": queue_job_id,
                "ltd_slug": "pipelines",
                "ltd_base_url": LTD_BASE,
            },
        )
    return result, logs


def _spy_restored_republish(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Record the slug of each edition the restored republish is run for.

    Wraps the worker's ``_enqueue_publish_for_restored_edition``, which
    still runs, so a test can tell whether the callback took the
    restored-edition path at all.
    """
    calls: list[str] = []
    original = keeper_sync_worker_module._enqueue_publish_for_restored_edition

    async def _spy(**kwargs: Any) -> bool:
        calls.append(kwargs["outcome"].docverse_slug)
        return await original(**kwargs)

    monkeypatch.setattr(
        keeper_sync_worker_module,
        "_enqueue_publish_for_restored_edition",
        _spy,
    )
    return calls


@pytest.mark.asyncio
async def test_keeper_sync_project_first_import_after_preemptive_veto(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cleared pre-import veto is counted, but is not a restore.

    The draft was vetoed ``lifecycle_preemptive`` before LTD last
    rebuilt it, and no lifecycle rule applies any more, so the sync
    clears the tombstone and imports the draft (PRD #830). Docverse
    never held the draft, so nothing came back: the job publishes it
    like any fresh import, through the synced build alone, announces no
    ``edition_lifecycle`` ``restore``, and never takes the
    restored-edition republish path. Its completion log line still
    counts the cleared tombstone.
    """
    _manager, events = await build_event_manager(Configuration())
    restored_republishes = _spy_restored_republish(monkeypatch)
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        tombstone_service = KeeperSyncTombstoneService(
            session=db_session,
            state_store=KeeperSyncStateStore(
                session=db_session, logger=_logger()
            ),
            logger=_logger(),
        )
        vetoed = await tombstone_service.record(
            org_id=org_id,
            resource_type=ResourceType.edition,
            ltd_id=2,
            ltd_slug="u-jsick-feature",
            reason=TombstoneReason.lifecycle_preemptive,
            note="draft_inactivity",
        )
        # Vetoed before LTD's last rebuild of the draft (2026-04-29).
        await db_session.execute(
            update(SqlKeeperSyncState)
            .where(SqlKeeperSyncState.id == vetoed.id)
            .values(date_tombstoned=datetime(2026, 4, 1, tzinfo=UTC))
        )
    _seed_two_edition_ltd(mock_discovery)
    _patch_factory_io(
        monkeypatch,
        object_store=MockObjectStore(),
        source_objects={
            "pipelines/builds/42/index.html": b"<html>main</html>",
            "pipelines/builds/43/index.html": b"<html>branch</html>",
        },
    )
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(), arq_queue=mock_arq, events=events
    )

    result, logs = await _run_two_edition_sync(
        ctx,
        db_session,
        org_id=org_id,
        org_slug=org_slug,
        run_id=run_id,
        backend_job_id="test-arq-restore-1",
    )
    await ctx["http_client"].aclose()

    assert result == "completed"
    publisher = events.edition_lifecycle
    assert isinstance(publisher, MockEventPublisher)
    assert publisher.published == []
    assert restored_republishes == []
    publish_slugs = sorted(
        job.kwargs["payload"]["edition_slug"]
        for job in get_jobs_by_name(
            mock_arq, "publish_edition", queue_name="docverse:queue"
        )
    )
    assert publish_slugs == ["__main", "u-jsick-feature"]
    assert [
        (log["tombstones_cleared"], log["tombstones_kept"])
        for log in logs
        if log["event"] == "Keeper-sync project completed"
    ] == [(1, 0)]


@pytest.mark.asyncio
async def test_keeper_sync_project_restores_a_cleared_lifecycle_delete(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A tombstone clear that revives the edition's row is a restore.

    A lifecycle reap retired the imported draft, soft-deleting its row
    and tombstoning it ``lifecycle_delete``, before LTD last rebuilt it.
    With no lifecycle rule matching any more, the sync clears the
    tombstone, which revives the row in place (PRD #830). The job
    announces one ``edition_lifecycle`` ``restore`` for it and, since
    ``sync_build`` short-circuits on the LTD build Docverse already
    holds, republishes it through the restored-edition path: the reap
    took it off the CDN.
    """
    _manager, events = await build_event_manager(Configuration())
    restored_republishes = _spy_restored_republish(monkeypatch)
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
    _seed_two_edition_ltd(mock_discovery)
    _patch_factory_io(
        monkeypatch,
        object_store=MockObjectStore(),
        source_objects={
            "pipelines/builds/42/index.html": b"<html>main</html>",
            "pipelines/builds/43/index.html": b"<html>branch</html>",
        },
    )
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(), arq_queue=mock_arq, events=events
    )
    first, _ = await _run_two_edition_sync(
        ctx,
        db_session,
        org_id=org_id,
        org_slug=org_slug,
        run_id=run_id,
        backend_job_id="test-arq-reaped-1",
    )
    assert first == "completed"
    project_id = await _project_id_for(org_id=org_id)
    async with db_session.begin():
        edition_store = EditionStore(session=db_session, logger=_logger())
        edition = await edition_store.get_by_slug(
            project_id=project_id, slug="u-jsick-feature"
        )
        assert edition is not None
        # The first job's publish settled before the reap.
        await db_session.execute(
            update(SqlEditionBuildHistory)
            .where(SqlEditionBuildHistory.edition_id == edition.id)
            .values(publish_status=PublishStatus.published)
        )
        assert await edition_store.soft_delete(
            org_id=org_id,
            project_id=project_id,
            slug="u-jsick-feature",
            reason=TombstoneReason.lifecycle_delete,
            note="draft_inactivity",
        )
        # The reap predates LTD's last rebuild of the draft
        # (2026-04-29), which converged on the build Docverse holds.
        await db_session.execute(
            update(SqlKeeperSyncState)
            .where(
                SqlKeeperSyncState.org_id == org_id,
                SqlKeeperSyncState.resource_type == ResourceType.edition.value,
                SqlKeeperSyncState.docverse_id == edition.id,
            )
            .values(
                date_tombstoned=datetime(2026, 4, 1, tzinfo=UTC),
                date_rebuilt_seen=datetime(2026, 4, 1, tzinfo=UTC),
            )
        )

    second, logs = await _run_two_edition_sync(
        ctx,
        db_session,
        org_id=org_id,
        org_slug=org_slug,
        run_id=run_id,
        backend_job_id="test-arq-reaped-2",
    )
    await ctx["http_client"].aclose()

    assert second == "completed"
    publisher = events.edition_lifecycle
    assert isinstance(publisher, MockEventPublisher)
    assert [
        (event.organization, event.project, event.action, event.edition_kind)
        for event in publisher.published
    ] == [
        (
            org_slug,
            "pipelines",
            LifecycleAction.restore,
            MetricsEditionKind.draft,
        )
    ]
    assert restored_republishes == ["u-jsick-feature"]
    publish_slugs = sorted(
        job.kwargs["payload"]["edition_slug"]
        for job in get_jobs_by_name(
            mock_arq, "publish_edition", queue_name="docverse:queue"
        )
    )
    # Both editions from the first job, and the restored draft again.
    assert publish_slugs == ["__main", "u-jsick-feature", "u-jsick-feature"]
    assert [
        (log["tombstones_cleared"], log["tombstones_kept"])
        for log in logs
        if log["event"] == "Keeper-sync project completed"
    ] == [(1, 0)]


@pytest.mark.asyncio
async def test_keeper_sync_project_republishes_a_revived_edition(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A revived edition is republished even though its build is unchanged.

    The draft was soft-deleted with no tombstone and no recorded
    reason, as before tombstones existed, and LTD has not rebuilt it.
    The second job's ``_ensure_edition`` revives the row in place, and
    although ``sync_build`` short-circuits on the unchanged LTD build —
    whose earlier publish is on record — the job publishes the edition
    again, since its delete took it off the CDN, and announces the
    restore.
    """
    _manager, events = await build_event_manager(Configuration())
    restored_republishes = _spy_restored_republish(monkeypatch)
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
    _seed_two_edition_ltd(mock_discovery)
    _patch_factory_io(
        monkeypatch,
        object_store=MockObjectStore(),
        source_objects={
            "pipelines/builds/42/index.html": b"<html>main</html>",
            "pipelines/builds/43/index.html": b"<html>branch</html>",
        },
    )
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(), arq_queue=mock_arq, events=events
    )
    first, _ = await _run_two_edition_sync(
        ctx,
        db_session,
        org_id=org_id,
        org_slug=org_slug,
        run_id=run_id,
        backend_job_id="test-arq-revive-1",
    )
    # A first import restores nothing.
    assert restored_republishes == []
    assert first == "completed"
    project_id = await _project_id_for(org_id=org_id)
    async with db_session.begin():
        edition_id = (
            await db_session.execute(
                update(SqlEdition)
                .where(
                    SqlEdition.project_id == project_id,
                    SqlEdition.slug == "u-jsick-feature",
                )
                .values(date_deleted=func.now(), delete_reason=None)
                .returning(SqlEdition.id)
            )
        ).scalar_one()
        # The first job's publish settled before the delete.
        await db_session.execute(
            update(SqlEditionBuildHistory)
            .where(SqlEditionBuildHistory.edition_id == edition_id)
            .values(publish_status=PublishStatus.published)
        )

    second, _ = await _run_two_edition_sync(
        ctx,
        db_session,
        org_id=org_id,
        org_slug=org_slug,
        run_id=run_id,
        backend_job_id="test-arq-revive-2",
    )
    await ctx["http_client"].aclose()

    assert second == "completed"
    publish_slugs = sorted(
        job.kwargs["payload"]["edition_slug"]
        for job in get_jobs_by_name(
            mock_arq, "publish_edition", queue_name="docverse:queue"
        )
    )
    # Both editions from the first job, and the revived draft again.
    assert publish_slugs == ["__main", "u-jsick-feature", "u-jsick-feature"]
    assert restored_republishes == ["u-jsick-feature"]
    publisher = events.edition_lifecycle
    assert isinstance(publisher, MockEventPublisher)
    assert [
        (event.action, event.edition_kind) for event in publisher.published
    ] == [(LifecycleAction.restore, MetricsEditionKind.draft)]


@pytest.mark.asyncio
async def test_keeper_sync_project_does_not_republish_a_purged_build(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A restored edition whose build was purged comes back unpublished.

    A lifecycle reap retired the draft, and the purgatory sweep then
    reclaimed its build while it was retired. LTD's rebuild clears the
    tombstone and revives the edition (PRD #830), but ``sync_build``
    short-circuits on the LTD build Docverse already holds — the purged
    one — so the restored-edition republish is the only publish left to
    try. It must not be enqueued: the job would fail copying objects
    that are gone, into Sentry and the reaper. The skip is logged with
    the same fields the admin restore logs.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
    _seed_two_edition_ltd(mock_discovery)
    _patch_factory_io(
        monkeypatch,
        object_store=MockObjectStore(),
        source_objects={
            "pipelines/builds/42/index.html": b"<html>main</html>",
            "pipelines/builds/43/index.html": b"<html>branch</html>",
        },
    )
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=httpx2.AsyncClient(), arq_queue=mock_arq)
    first, _ = await _run_two_edition_sync(
        ctx,
        db_session,
        org_id=org_id,
        org_slug=org_slug,
        run_id=run_id,
        backend_job_id="test-arq-purged-1",
    )
    assert first == "completed"
    project_id = await _project_id_for(org_id=org_id)
    async with db_session.begin():
        edition_store = EditionStore(session=db_session, logger=_logger())
        edition = await edition_store.get_by_slug(
            project_id=project_id, slug="u-jsick-feature"
        )
        assert edition is not None
        assert edition.current_build_id is not None
        build_id = edition.current_build_id
        # The first job's publish settled before the reap.
        await db_session.execute(
            update(SqlEditionBuildHistory)
            .where(SqlEditionBuildHistory.edition_id == edition.id)
            .values(publish_status=PublishStatus.published)
        )
        assert await edition_store.soft_delete(
            org_id=org_id,
            project_id=project_id,
            slug="u-jsick-feature",
            reason=TombstoneReason.lifecycle_delete,
            note="draft_inactivity",
        )
        # The reap predates LTD's last rebuild of the draft
        # (2026-04-29), which converged on the build Docverse holds.
        await db_session.execute(
            update(SqlKeeperSyncState)
            .where(
                SqlKeeperSyncState.org_id == org_id,
                SqlKeeperSyncState.resource_type == ResourceType.edition.value,
                SqlKeeperSyncState.docverse_id == edition.id,
            )
            .values(
                date_tombstoned=datetime(2026, 4, 1, tzinfo=UTC),
                date_rebuilt_seen=datetime(2026, 4, 1, tzinfo=UTC),
            )
        )
        build_store = BuildStore(session=db_session, logger=_logger())
        assert await build_store.soft_delete(build_id=build_id)
        assert await build_store.mark_purged(build_id=build_id) is not None

    with sentry_init_fixture() as init:
        init(environment="test")
        sentry_events = capture_events_fixture(monkeypatch)()
        second, logs = await _run_two_edition_sync(
            ctx,
            db_session,
            org_id=org_id,
            org_slug=org_slug,
            run_id=run_id,
            backend_job_id="test-arq-purged-2",
        )
    await ctx["http_client"].aclose()

    assert second == "completed"
    assert sentry_events.errors == []
    publish_slugs = sorted(
        job.kwargs["payload"]["edition_slug"]
        for job in get_jobs_by_name(
            mock_arq, "publish_edition", queue_name="docverse:queue"
        )
    )
    # Only the first job's publishes: nothing for the purged build.
    assert publish_slugs == ["__main", "u-jsick-feature"]
    assert [
        (log["tombstones_cleared"], log["tombstones_kept"])
        for log in logs
        if log["event"] == "Keeper-sync project completed"
    ] == [(1, 0)]
    assert [
        (
            log["log_level"],
            log["edition_id"],
            log["edition_slug"],
            log["build_id"],
            log["build_deleted"],
            log["build_purged"],
        )
        for log in logs
        if log["event"]
        == (
            "Restored edition without republishing; its current build is"
            " not live"
        )
    ] == [("warning", edition.id, "u-jsick-feature", build_id, True, True)]
    async with db_session.begin():
        revived = await EditionStore(
            session=db_session, logger=_logger()
        ).get_by_id(edition.id)
        assert revived is not None
        assert revived.date_deleted is None
        state = await KeeperSyncStateStore(
            session=db_session, logger=_logger()
        ).get(
            org_id=org_id,
            resource_type=ResourceType.edition,
            ltd_id=2,
            include_tombstoned=True,
        )
        assert state is not None
        assert state.date_tombstoned is None


def _seed_release_edition_ltd(mock_discovery: respx.Router) -> None:
    """Stub LTD with the main edition + one ``15.2.1`` release edition."""
    release_edition = _load("edition_branch_git_refs.json")
    release_edition["slug"] = "15.2.1"
    release_edition["title"] = "15.2.1"
    release_edition["tracked_refs"] = ["15.2.1"]
    release_build = _load("build.json")
    release_build["self_url"] = f"{LTD_BASE}/builds/43"
    release_build["bucket_root_dir"] = "pipelines/builds/43"
    release_edition["build_url"] = f"{LTD_BASE}/builds/43"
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
    mock_discovery.get(f"{LTD_BASE}/editions/2").mock(
        return_value=httpx.Response(200, json=release_edition)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/42").mock(
        return_value=httpx.Response(200, json=_load("build.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=release_build)
    )


@pytest.mark.asyncio
async def test_keeper_sync_project_publishes_backfilled_aggregates(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The ``15`` / ``15.2`` aggregates get published, not just created.

    The dashboard lists any edition with a current build, so an
    aggregate keeper-sync creates but never publishes would render as a
    link to a 404.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        queue_job_id = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )

    _seed_release_edition_ltd(mock_discovery)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    _patch_factory_io(
        monkeypatch,
        object_store=object_store,
        source_objects=source_objects,
    )

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    result = await keeper_sync_project(
        ctx,
        {
            "org_id": org_id,
            "org_slug": org_slug,
            "run_id": run_id,
            "queue_job_id": queue_job_id,
            "ltd_slug": "pipelines",
            "ltd_base_url": LTD_BASE,
        },
    )
    await ctx["http_client"].aclose()
    assert result == "completed"

    publish_jobs = get_jobs_by_name(
        mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    publish_slugs = sorted(
        job.kwargs["payload"]["edition_slug"] for job in publish_jobs
    )
    assert publish_slugs == ["15", "15.2", "15.2.1", "__main"]
    # A backfill's first import measures no sync lag, and the aggregates
    # it moved report the release's (absent) lag.
    assert [
        job.kwargs["payload"]["edition_slug"]
        for job in publish_jobs
        if "ltd_date_rebuilt" in job.kwargs["payload"]
    ] == []

    async for session in db_session_dependency():
        async with session.begin():
            project_store = ProjectStore(session=session, logger=_logger())
            project = await project_store.get_by_slug(
                org_id=org_id, slug="pipelines"
            )
            assert project is not None
            edition_store = EditionStore(session=session, logger=_logger())
            for slug in ("15", "15.2"):
                aggregate = await edition_store.get_by_slug(
                    project_id=project.id, slug=slug
                )
                assert aggregate is not None
                assert aggregate.publish_status == PublishStatus.pending


@pytest.mark.asyncio
async def test_keeper_sync_project_locks_every_edition_pointer_write(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every pointer this worker moves is written under its own lock.

    The factory has to hand ``KeeperSyncService`` a real ``LockService``,
    because a project mid-migration publishes natively — through
    ``build_processing`` and ``publish_edition``, both of which take
    ``EDITION_UPDATE`` on the same key — while keeper-sync still polls.

    Also pins the *shape* of the holds, which is what keeps keeper-sync
    out of a deadlock with those workers: keeper-sync takes only
    ``EDITION_UPDATE`` (never ``BUILD_PROCESSING``, so there is no
    ordering to invert against the native path's outer-to-inner
    nesting), and it releases each hold before taking the next, so no
    two editions are ever held at once.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        queue_job_id = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )

    _seed_release_edition_ltd(mock_discovery)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    _patch_factory_io(
        monkeypatch,
        object_store=object_store,
        source_objects=source_objects,
    )
    events = install_recording_lock_service(monkeypatch)

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    result = await keeper_sync_project(
        ctx,
        {
            "org_id": org_id,
            "org_slug": org_slug,
            "run_id": run_id,
            "queue_job_id": queue_job_id,
            "ltd_slug": "pipelines",
            "ltd_base_url": LTD_BASE,
        },
    )
    await ctx["http_client"].aclose()
    assert result == "completed"

    project_id = 0
    edition_ids: dict[str, int] = {}
    async for session in db_session_dependency():
        async with session.begin():
            project_store = ProjectStore(session=session, logger=_logger())
            project = await project_store.get_by_slug(
                org_id=org_id, slug="pipelines"
            )
            assert project is not None
            project_id = project.id
            edition_store = EditionStore(session=session, logger=_logger())
            for slug in ("15.2.1", "15", "15.2"):
                edition = await edition_store.get_by_slug(
                    project_id=project_id, slug=slug
                )
                assert edition is not None
                edition_ids[slug] = edition.id

    def _key(slug: str) -> LockKey:
        return LockKey.for_edition_update(
            org_id=org_id,
            project_id=project_id,
            edition_id=edition_ids[slug],
        )

    # Only EDITION_UPDATE: keeper-sync never nests under BUILD_PROCESSING.
    assert {e.lock_key.lock_class for e in events} == {
        LockClass.EDITION_UPDATE
    }
    enters = [e.lock_key for e in events if e.event == "enter"]
    # The imported release and both backfilled aggregates were each
    # repointed under their own key.
    assert set(enters) >= {_key("15.2.1"), _key("15"), _key("15.2")}
    # Aggregates in ``semver_aggregate_specs`` order: major, then minor.
    assert enters.index(_key("15")) < enters.index(_key("15.2"))
    # Strictly serial: each hold is released before the next is taken.
    assert [e.event for e in events] == ["enter", "exit"] * len(enters)


@pytest.mark.asyncio
async def test_keeper_sync_project_dedups_dashboard_build_cascade(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """N-edition keeper-sync produces exactly one ``dashboard_build`` row.

    The cascade in ``publish_edition`` calls
    ``try_enqueue_dashboard_build_by_id`` after every successful publish.
    Without dedup, an N-edition keeper-sync project would produce N
    ``dashboard_build`` rows for the same project — one per publish
    cascade. The per-project gate keyed on ``(org_id, project_id)``
    collapses the burst to one. This test runs the real
    ``keeper_sync_project`` worker against a 2-edition fixture and then
    drives the cascade by calling ``try_enqueue_dashboard_build_by_id``
    once per publish_edition arq job that the worker enqueued — the
    same call ``publish_edition`` makes at the end of its success path.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        queue_job_id = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )

    _seed_two_edition_ltd(mock_discovery)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>branch</html>",
    }
    _patch_factory_io(
        monkeypatch,
        object_store=object_store,
        source_objects=source_objects,
    )

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    result = await keeper_sync_project(
        ctx,
        {
            "org_id": org_id,
            "org_slug": org_slug,
            "run_id": run_id,
            "queue_job_id": queue_job_id,
            "ltd_slug": "pipelines",
            "ltd_base_url": LTD_BASE,
        },
    )
    await ctx["http_client"].aclose()
    assert result == "completed"

    publish_jobs = get_jobs_by_name(
        mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    assert len(publish_jobs) == 2

    # Simulate the per-publish cascade: every publish_edition success
    # path runs ``try_enqueue_dashboard_build_by_id`` once. The dedup
    # gate at the service level collapses the burst of N attempts into
    # exactly one ``dashboard_build`` row.
    async for session in db_session_dependency():
        async with session.begin():
            project_store = ProjectStore(session=session, logger=_logger())
            project = await project_store.get_by_slug(
                org_id=org_id, slug="pipelines"
            )
            assert project is not None
            project_id = project.id

        enqueuer = DashboardBuildEnqueuer(
            org_store=OrganizationStore(session=session, logger=_logger()),
            project_store=ProjectStore(session=session, logger=_logger()),
            dispatcher=make_dispatcher(
                session,
                arq_queue=mock_arq,
                default_queue_name="docverse:queue",
            ),
            queue_job_store=QueueJobStore(session=session, logger=_logger()),
            logger=_logger(),
        )

        for _ in range(len(publish_jobs)):
            async with session.begin():
                await enqueuer.enqueue_for_project(
                    org_id=org_id, project_id=project_id
                )
                await session.commit()

        async with session.begin():
            rows = await session.execute(
                select(SqlQueueJob).where(
                    SqlQueueJob.kind == JobKind.dashboard_build.value,
                    SqlQueueJob.org_id == org_id,
                    SqlQueueJob.project_id == project_id,
                )
            )
            dashboard_rows = list(rows.scalars().all())

    assert len(dashboard_rows) == 1


@pytest.mark.asyncio
async def test_keeper_sync_project_partial_failure_publishes_succeeded_only(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Partial-failure mid-sync: editions that succeeded still publish.

    Edition 1 (``__main``, build 42) syncs cleanly and the per-edition
    callback enqueues a publish. Edition 2 (the branch edition, build
    43) raises mid-``sync_edition`` because its LTD build reports
    ``uploaded=False``. The service's per-edition boundary absorbs that
    failure, so the job reaches its end rather than failing outright (a
    permanently-broken LTD build must not abort the project's whole
    import) — but it finishes ``completed_with_errors``, not plain
    ``completed``, so a partial import is never indistinguishable from
    a clean one. The ``queue_jobs`` row's ``progress`` carries the
    per-edition detail. Locks two contracts at once: the editions that
    already succeeded end up fully published rather than stranded on
    ``publish_status IS NULL`` (the issue #320 regression), and the
    failure is visible in both the status and the job record.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        queue_job_id = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )

    # Build 42 succeeds; build 43 reports uploaded=False so sync_edition
    # raises RuntimeError mid-iteration.
    branch_edition = _load("edition_branch_git_refs.json")
    branch_edition["build_url"] = f"{LTD_BASE}/builds/43"
    half_uploaded = _load("build.json")
    half_uploaded["self_url"] = f"{LTD_BASE}/builds/43"
    half_uploaded["bucket_root_dir"] = "pipelines/builds/43"
    half_uploaded["uploaded"] = False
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
    mock_discovery.get(f"{LTD_BASE}/editions/2").mock(
        return_value=httpx.Response(200, json=branch_edition)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/42").mock(
        return_value=httpx.Response(200, json=_load("build.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/builds/43").mock(
        return_value=httpx.Response(200, json=half_uploaded)
    )

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
    }
    _patch_factory_io(
        monkeypatch,
        object_store=object_store,
        source_objects=source_objects,
    )

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    with capture_logs() as captured:
        result = await keeper_sync_project(
            ctx,
            {
                "org_id": org_id,
                "org_slug": org_slug,
                "run_id": run_id,
                "queue_job_id": queue_job_id,
                "ltd_slug": "pipelines",
                "ltd_base_url": LTD_BASE,
            },
        )
    await ctx["http_client"].aclose()
    assert result == "completed_with_errors"

    # The partial run's summary line still reports the clock stamps:
    # only ``__main`` produced an outcome, and its import was stamped.
    summaries = [
        event
        for event in captured
        if event["event"]
        == "Keeper-sync project completed with edition failures"
    ]
    assert len(summaries) == 1
    assert summaries[0]["log_level"] == "warning"
    assert summaries[0]["restamped_edition_count"] == 1

    publish_jobs = get_jobs_by_name(
        mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    # Exactly M-1 = 1 publish_edition arq job: the per-edition
    # callback fired for the first edition; the second edition's
    # failure was isolated and skipped.
    assert len(publish_jobs) == 1
    assert publish_jobs[0].kwargs["payload"]["edition_slug"] == "__main"

    async for session in db_session_dependency():
        async with session.begin():
            project_store = ProjectStore(session=session, logger=_logger())
            project = await project_store.get_by_slug(
                org_id=org_id, slug="pipelines"
            )
            assert project is not None
            edition_store = EditionStore(session=session, logger=_logger())
            main_edition = await edition_store.get_by_slug(
                project_id=project.id, slug="__main"
            )
            assert main_edition is not None
            assert main_edition.publish_status == PublishStatus.pending

            # The branch edition's row exists (the ensure-edition
            # transaction committed before sync_build raised) but its
            # publish_status is still NULL because the callback never
            # ran for it.
            branch = await edition_store.get_by_slug(
                project_id=project.id, slug="u-jsick-feature"
            )
            assert branch is not None
            assert branch.publish_status is None

            queue_job_store = QueueJobStore(session=session, logger=_logger())
            qj = await queue_job_store.get(queue_job_id)
            assert qj is not None
            assert qj.status == JobStatus.completed_with_errors
            assert qj.progress is not None
            assert qj.progress["edition_failure_count"] == 1
            recorded = qj.progress["edition_failures"]
            assert len(recorded) == 1
            assert recorded[0]["ltd_edition_slug"] == "u-jsick-feature"
            assert recorded[0]["error_type"] == "RuntimeError"
            assert "uploaded=False" in recorded[0]["error_message"]

            publish_qj = await queue_job_store.get_by_backend_job_id(
                publish_jobs[0].id
            )
            assert publish_qj is not None
            assert publish_qj.kind == JobKind.publish_edition
            assert publish_qj.keeper_sync_run_id == run_id
            assert publish_qj.edition_id == main_edition.id

            # The isolated per-edition failure does not paint the run
            # red: the publish child is still pending, so the run stays
            # in_progress rather than finalising to partial_failure.
            run_store = KeeperSyncRunStore(session=session, logger=_logger())
            run = await run_store.get(run_id)
            assert run is not None
            assert run.status == KeeperSyncRunStatus.in_progress


@pytest.mark.asyncio
async def test_keeper_sync_project_permanent_denial_completes_with_errors(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A zero-import run of permanent faults completes rather than fails.

    The roundtable-dev shape behind this fix: every other edition is a
    ``lifecycle_preemptive`` tombstone (neutral for ``contacted_ltd``)
    and the one edition that reaches LTD is denied at both
    ``builds/<slug>/`` and ``v/<slug>/``. Nothing is imported, so the
    end-of-run systemic check used to fail the job — and the 5-minute
    tier cron then replayed an identically-failing job forever while
    Sentry fired each time.

    A denial is permanent by construction, so the run belongs on the
    partial-success path: the job finishes ``completed_with_errors``
    with the edition named in ``progress``, and the parent run rolls up
    off that rather than off a raised exception.

    This product's only edition is ``main``, which LTD serves from the
    product root — there is no ``v/`` sibling to recover from — so the
    denial survives the edition-prefix fallback.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        queue_job_id = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )

    _seed_ltd(mock_discovery)

    object_store = MockObjectStore()
    _patch_factory_io(
        monkeypatch,
        object_store=object_store,
        source_objects={
            "pipelines/builds/42/index.html": b"<html>denied</html>"
        },
        denied_prefixes=frozenset({"pipelines/builds/42/"}),
    )

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    result = await keeper_sync_project(
        ctx,
        {
            "org_id": org_id,
            "org_slug": org_slug,
            "run_id": run_id,
            "queue_job_id": queue_job_id,
            "ltd_slug": "pipelines",
            "ltd_base_url": LTD_BASE,
        },
    )
    await ctx["http_client"].aclose()
    assert result == "completed_with_errors"

    # Nothing was imported, so nothing was published either.
    assert not get_jobs_by_name(
        mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    assert object_store.objects == {}

    async for session in db_session_dependency():
        async with session.begin():
            queue_job_store = QueueJobStore(session=session, logger=_logger())
            qj = await queue_job_store.get(queue_job_id)
            assert qj is not None
            assert qj.status == JobStatus.completed_with_errors
            assert qj.errors is None
            assert qj.progress is not None
            assert qj.progress["edition_failure_count"] == 1
            recorded = qj.progress["edition_failures"]
            assert recorded[0]["ltd_edition_slug"] == "main"
            assert recorded[0]["error_type"] == "LtdSourceAccessDeniedError"


@pytest.mark.asyncio
async def test_keeper_sync_project_self_heals_all_short_circuited_editions(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Re-run with N short-circuits + N unpublished builds → N self-heals.

    Locks the tail-end self-heal pass: when every edition's build
    short-circuits but no edition's current build has a publish on
    record (e.g. their builds pre-date the publish enqueue path), the
    second pass enqueues N publishes via
    :func:`_self_heal_unpublished_editions` since the per-edition
    callback skips short-circuited builds.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        first_qj = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )

    _seed_two_edition_ltd(mock_discovery)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>branch</html>",
    }
    _patch_factory_io(
        monkeypatch,
        object_store=object_store,
        source_objects=source_objects,
    )

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    payload: dict[str, Any] = {
        "org_id": org_id,
        "org_slug": org_slug,
        "run_id": run_id,
        "queue_job_id": first_qj,
        "ltd_slug": "pipelines",
        "ltd_base_url": LTD_BASE,
    }
    first_result = await keeper_sync_project(ctx, payload)
    assert first_result == "completed"
    publish_after_first = get_jobs_by_name(
        mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    assert len(publish_after_first) == 2

    # Erase the publish traces on both editions so a re-run that
    # short-circuits has work to do at the tail end.
    for slug in ("__main", "u-jsick-feature"):
        await _clear_publish_traces(org_id=org_id, edition_slug=slug)

    async with db_session.begin():
        second_qj = await _seed_project_queue_job(
            db_session,
            org_id=org_id,
            run_id=run_id,
            backend_job_id="test-arq-project-2",
        )
    payload["queue_job_id"] = second_qj
    second_result = await keeper_sync_project(ctx, payload)
    await ctx["http_client"].aclose()
    assert second_result == "completed"

    publish_after_second = get_jobs_by_name(
        mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    # Two more publishes — one per short-circuited edition — enqueued
    # by the tail-end self-heal pass.
    assert len(publish_after_second) == 4
    self_heal_slugs = sorted(
        job.kwargs["payload"]["edition_slug"]
        for job in publish_after_second[2:]
    )
    assert self_heal_slugs == ["__main", "u-jsick-feature"]

    async for session in db_session_dependency():
        async with session.begin():
            project_store = ProjectStore(session=session, logger=_logger())
            project = await project_store.get_by_slug(
                org_id=org_id, slug="pipelines"
            )
            assert project is not None
            edition_store = EditionStore(session=session, logger=_logger())
            for slug in ("__main", "u-jsick-feature"):
                edition = await edition_store.get_by_slug(
                    project_id=project.id, slug=slug
                )
                assert edition is not None
                assert edition.publish_status == PublishStatus.pending


async def _clear_publish_traces(
    *, org_id: int, edition_slug: str
) -> tuple[int, int]:
    """Erase every trace that a publish was enqueued for one edition.

    Simulates the lost-enqueue shapes described on
    ``_self_heal_unpublished_aggregates``: the aggregate row still points
    at the release build, but the edition's ``publish_status``, its
    ``edition_build_history`` row for that build, and the
    ``publish_edition`` queue job all never happened. Returns the
    ``(project_id, edition_id)`` pair for follow-up assertions.
    """
    async for session in db_session_dependency():
        async with session.begin():
            project_store = ProjectStore(session=session, logger=_logger())
            project = await project_store.get_by_slug(
                org_id=org_id, slug="pipelines"
            )
            assert project is not None
            edition_store = EditionStore(session=session, logger=_logger())
            edition = await edition_store.get_by_slug(
                project_id=project.id, slug=edition_slug
            )
            assert edition is not None
            await session.execute(
                update(SqlEdition)
                .where(SqlEdition.id == edition.id)
                .values(publish_status=None)
            )
            await session.execute(
                delete(SqlEditionBuildHistory).where(
                    SqlEditionBuildHistory.edition_id == edition.id
                )
            )
            await session.execute(
                delete(SqlQueueJob).where(
                    SqlQueueJob.edition_id == edition.id,
                    SqlQueueJob.kind == JobKind.publish_edition.value,
                )
            )
            return project.id, edition.id
    msg = "No database session available"
    raise RuntimeError(msg)


@pytest.mark.asyncio
async def test_keeper_sync_project_self_heals_unpublished_aggregate(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A semver aggregate whose publish enqueue was lost is re-enqueued.

    The ``15`` / ``15.2`` aggregates are enqueued exactly once, from the
    ``on_edition_synced`` callback, and ``sync_project`` deliberately
    swallows callback failures — so a failed enqueue (or a worker death
    between the backfill's commit and the enqueue) leaves the aggregate
    pointing at the release build with no KV pointer ever written. A
    re-sync of the unchanged edition skips the backfill entirely (its
    ``aggregates_backfilled_build_id`` marker already names this build),
    so nothing re-enqueues it via the outcome path; the tail-end
    self-heal pass must recover it from persistent state instead.

    The recovery run has to carry a signal that an aggregate could have
    moved, or the pass is gated off (see
    ``_run_may_have_moved_aggregates``) — here LTD rebuilds ``main`` onto
    a new build, which is both the cheapest such signal and the shape a
    real project hits, since the tiers keep polling a project whose
    ``main`` moves long after its releases have frozen. The rebuilt
    edition is deliberately *not* the release one: a fresh release build
    would re-run the backfill and re-enqueue the aggregates through the
    outcome path, which is the path this test is proving unnecessary.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        first_qj = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )

    _seed_release_edition_ltd(mock_discovery)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    _patch_factory_io(
        monkeypatch,
        object_store=object_store,
        source_objects=source_objects,
    )

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    payload: dict[str, Any] = {
        "org_id": org_id,
        "org_slug": org_slug,
        "run_id": run_id,
        "queue_job_id": first_qj,
        "ltd_slug": "pipelines",
        "ltd_base_url": LTD_BASE,
    }
    assert await keeper_sync_project(ctx, payload) == "completed"

    # Rewind the ``15.2`` aggregate to the lost-enqueue shape.
    project_id, aggregate_id = await _clear_publish_traces(
        org_id=org_id, edition_slug="15.2"
    )
    # ``main`` rebuilds, so the recovery run is not an idle poll.
    _repoint_ltd_main_edition(mock_discovery, build_slug="44")
    source_objects["pipelines/builds/44/index.html"] = b"<html>main v2</html>"
    publish_before = get_jobs_by_name(
        mock_arq, "publish_edition", queue_name="docverse:queue"
    )

    async with db_session.begin():
        second_qj = await _seed_project_queue_job(
            db_session,
            org_id=org_id,
            run_id=run_id,
            backend_job_id="test-arq-project-2",
        )
    payload["queue_job_id"] = second_qj
    assert await keeper_sync_project(ctx, payload) == "completed"
    await ctx["http_client"].aclose()

    publish_after = get_jobs_by_name(
        mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    healed = publish_after[len(publish_before) :]
    healed_slugs = [job.kwargs["payload"]["edition_slug"] for job in healed]
    # ``__main`` is the rebuilt edition's own publish, enqueued by the
    # per-edition callback; ``15.2`` is the aggregate the tail-end pass
    # recovered.
    assert healed_slugs == ["__main", "15.2"]
    aggregate_job = healed[1]
    # The healed aggregate's release was imported on an earlier visit.
    assert "ltd_date_rebuilt" not in aggregate_job.kwargs["payload"]

    async for session in db_session_dependency():
        async with session.begin():
            edition_store = EditionStore(session=session, logger=_logger())
            aggregate = await edition_store.get_by_slug(
                project_id=project_id, slug="15.2"
            )
            assert aggregate is not None
            assert aggregate.id == aggregate_id
            assert aggregate.publish_status == PublishStatus.pending

            queue_job_store = QueueJobStore(session=session, logger=_logger())
            healed_qj = await queue_job_store.get_by_backend_job_id(
                aggregate_job.id
            )
            assert healed_qj is not None
            assert healed_qj.kind == JobKind.publish_edition
            assert healed_qj.keeper_sync_run_id == run_id


@pytest.mark.asyncio
async def test_keeper_sync_project_self_heal_skips_published_aggregates(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Aggregates with a publish already in flight are not re-enqueued.

    The first sync leaves ``15`` / ``15.2`` with a ``pending``
    ``edition_build_history`` row for the build they point at. The
    aggregate self-heal must read that as "the publish for this pair was
    already enqueued" and leave the pair alone, so a steady-state
    re-sync does not enqueue a duplicate ``publish_edition`` on every
    reconciliation tick.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        first_qj = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )

    _seed_release_edition_ltd(mock_discovery)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    _patch_factory_io(
        monkeypatch,
        object_store=object_store,
        source_objects=source_objects,
    )

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    payload: dict[str, Any] = {
        "org_id": org_id,
        "org_slug": org_slug,
        "run_id": run_id,
        "queue_job_id": first_qj,
        "ltd_slug": "pipelines",
        "ltd_base_url": LTD_BASE,
    }
    assert await keeper_sync_project(ctx, payload) == "completed"
    publish_after_first = get_jobs_by_name(
        mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    assert sorted(
        job.kwargs["payload"]["edition_slug"] for job in publish_after_first
    ) == ["15", "15.2", "15.2.1", "__main"]

    async with db_session.begin():
        second_qj = await _seed_project_queue_job(
            db_session,
            org_id=org_id,
            run_id=run_id,
            backend_job_id="test-arq-project-2",
        )
    payload["queue_job_id"] = second_qj
    assert await keeper_sync_project(ctx, payload) == "completed"
    await ctx["http_client"].aclose()

    publish_after_second = get_jobs_by_name(
        mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    assert len(publish_after_second) == len(publish_after_first)


async def _project_id_for(*, org_id: int) -> int:
    """Return the Docverse id of the org's synced ``pipelines`` project."""
    async for session in db_session_dependency():
        async with session.begin():
            project_store = ProjectStore(session=session, logger=_logger())
            project = await project_store.get_by_slug(
                org_id=org_id, slug="pipelines"
            )
            assert project is not None
            return project.id
    msg = "No database session available"
    raise RuntimeError(msg)


def _spy_aggregate_scan(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """Record every project-wide edition scan the worker performs.

    ``EditionStore.list_all_by_project`` has exactly one caller on the
    ``keeper_sync_project`` path — the aggregate self-heal pass — so the
    returned list is a direct measure of how often that pass ran.
    """
    project_scans: list[int] = []
    original_scan = EditionStore.list_all_by_project

    async def _scan(self: EditionStore, project_id: int) -> list[Edition]:
        project_scans.append(project_id)
        return await original_scan(self, project_id)

    monkeypatch.setattr(EditionStore, "list_all_by_project", _scan)
    return project_scans


@pytest.mark.asyncio
async def test_keeper_sync_project_skips_aggregate_self_heal_when_idle(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A steady-state re-sync does not scan the project for aggregates.

    Nothing in a run where every edition short-circuited and no
    aggregate outcome was emitted can have moved an aggregate, so the
    self-heal pass must not pay a full-project edition scan (plus a
    history lookup per aggregate) on every five-minute poll, forever,
    for every synced project.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        first_qj = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )

    _seed_release_edition_ltd(mock_discovery)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    _patch_factory_io(
        monkeypatch,
        object_store=object_store,
        source_objects=source_objects,
    )

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    payload: dict[str, Any] = {
        "org_id": org_id,
        "org_slug": org_slug,
        "run_id": run_id,
        "queue_job_id": first_qj,
        "ltd_slug": "pipelines",
        "ltd_base_url": LTD_BASE,
    }
    assert await keeper_sync_project(ctx, payload) == "completed"

    # Spy only over the second, steady-state run.
    project_scans = _spy_aggregate_scan(monkeypatch)

    async with db_session.begin():
        second_qj = await _seed_project_queue_job(
            db_session,
            org_id=org_id,
            run_id=run_id,
            backend_job_id="test-arq-project-2",
        )
    payload["queue_job_id"] = second_qj
    assert await keeper_sync_project(ctx, payload) == "completed"
    await ctx["http_client"].aclose()

    assert project_scans == []


@pytest.mark.asyncio
async def test_keeper_sync_project_scans_aggregates_after_a_build_moved(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A run that imported a fresh build still scans for aggregates.

    The mirror of
    ``test_keeper_sync_project_skips_aggregate_self_heal_when_idle``:
    identical setup, except LTD rebuilds ``main`` before the second
    sync. A non-short-circuited build is the signal that the backfill
    could have run — including the paths where it committed an aggregate
    and then lost its outcome — so the pass must not be gated off.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        first_qj = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )

    _seed_release_edition_ltd(mock_discovery)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    _patch_factory_io(
        monkeypatch,
        object_store=object_store,
        source_objects=source_objects,
    )

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    payload: dict[str, Any] = {
        "org_id": org_id,
        "org_slug": org_slug,
        "run_id": run_id,
        "queue_job_id": first_qj,
        "ltd_slug": "pipelines",
        "ltd_base_url": LTD_BASE,
    }
    assert await keeper_sync_project(ctx, payload) == "completed"

    project_id = await _project_id_for(org_id=org_id)

    _repoint_ltd_main_edition(mock_discovery, build_slug="44")
    source_objects["pipelines/builds/44/index.html"] = b"<html>main v2</html>"

    # Spy only over the second run.
    project_scans = _spy_aggregate_scan(monkeypatch)

    async with db_session.begin():
        second_qj = await _seed_project_queue_job(
            db_session,
            org_id=org_id,
            run_id=run_id,
            backend_job_id="test-arq-project-2",
        )
    payload["queue_job_id"] = second_qj
    assert await keeper_sync_project(ctx, payload) == "completed"
    await ctx["http_client"].aclose()

    assert project_scans == [project_id]


async def _current_build_pairs(
    *, project_id: int, slugs: Sequence[str]
) -> list[tuple[int, int]]:
    """Return each named edition's ``(edition_id, current_build_id)``."""
    async for session in db_session_dependency():
        async with session.begin():
            edition_store = EditionStore(session=session, logger=_logger())
            pairs: list[tuple[int, int]] = []
            for slug in slugs:
                edition = await edition_store.get_by_slug(
                    project_id=project_id, slug=slug
                )
                assert edition is not None
                assert edition.current_build_id is not None
                pairs.append((edition.id, edition.current_build_id))
            return pairs
    msg = "No database session available"
    raise RuntimeError(msg)


def _spy_history_lookups(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[list[list[tuple[int, int]]], list[tuple[int, int]]]:
    """Record batched and per-pair ``edition_build_history`` lookups.

    Returns ``(batched, single)``: the pair list handed to every
    ``list_by_edition_build_pairs`` call, and the pair every
    ``get_by_edition_and_build`` call asked about.
    """
    batched: list[list[tuple[int, int]]] = []
    single: list[tuple[int, int]] = []
    original_batched = EditionBuildHistoryStore.list_by_edition_build_pairs
    original_single = EditionBuildHistoryStore.get_by_edition_and_build

    async def _batched(
        self: EditionBuildHistoryStore, pairs: Sequence[tuple[int, int]]
    ) -> list[EditionBuildHistory]:
        batched.append(list(pairs))
        return await original_batched(self, pairs)

    async def _single(
        self: EditionBuildHistoryStore, *, edition_id: int, build_id: int
    ) -> EditionBuildHistory | None:
        single.append((edition_id, build_id))
        return await original_single(
            self, edition_id=edition_id, build_id=build_id
        )

    monkeypatch.setattr(
        EditionBuildHistoryStore, "list_by_edition_build_pairs", _batched
    )
    monkeypatch.setattr(
        EditionBuildHistoryStore, "get_by_edition_and_build", _single
    )
    return batched, single


@pytest.mark.asyncio
async def test_keeper_sync_project_batches_aggregate_history_lookups(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The aggregate pass reads every history row in one query.

    A migrated project carries an ``N`` / ``N.M`` row per release
    series, and resolving each one's publish state through
    ``get_by_edition_and_build`` cost a BEGIN/SELECT/COMMIT apiece. One
    ``IN`` query over the whole pair set replaces them.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        first_qj = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )

    _seed_release_edition_ltd(mock_discovery)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>release</html>",
    }
    _patch_factory_io(
        monkeypatch,
        object_store=object_store,
        source_objects=source_objects,
    )

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    payload: dict[str, Any] = {
        "org_id": org_id,
        "org_slug": org_slug,
        "run_id": run_id,
        "queue_job_id": first_qj,
        "ltd_slug": "pipelines",
        "ltd_base_url": LTD_BASE,
    }
    assert await keeper_sync_project(ctx, payload) == "completed"

    project_id = await _project_id_for(org_id=org_id)
    aggregate_pairs = await _current_build_pairs(
        project_id=project_id, slugs=("15", "15.2")
    )

    # Rebuild ``main`` so the second run opens the aggregate gate.
    _repoint_ltd_main_edition(mock_discovery, build_slug="44")
    source_objects["pipelines/builds/44/index.html"] = b"<html>main v2</html>"

    batched, single = _spy_history_lookups(monkeypatch)

    async with db_session.begin():
        second_qj = await _seed_project_queue_job(
            db_session,
            org_id=org_id,
            run_id=run_id,
            backend_job_id="test-arq-project-2",
        )
    payload["queue_job_id"] = second_qj
    assert await keeper_sync_project(ctx, payload) == "completed"
    await ctx["http_client"].aclose()

    assert len(batched) == 1
    assert sorted(batched[0]) == sorted(aggregate_pairs)
    # No aggregate fell back to the per-pair lookup (the LTD leg still
    # uses it for its own short-circuited editions).
    assert not set(aggregate_pairs) & set(single)


def _repoint_ltd_main_edition(
    mock_discovery: respx.Router, *, build_slug: str = "43"
) -> None:
    """Advance LTD's ``main`` edition onto a second, newer build.

    Replaces the ``/editions/1`` and ``/builds/<build_slug>`` routes
    seeded by :func:`_seed_ltd` so a follow-up sync sees a fresh
    ``date_rebuilt`` pointing at that LTD build. ``respx`` replaces
    routes with an identical pattern, so the later ``.mock()`` wins.

    ``build_slug`` defaults to the next build after :func:`_seed_ltd`'s
    single ``42``; fixtures that already use ``43`` for a second edition
    (:func:`_seed_release_edition_ltd`) pass a free slug instead.
    """
    edition = _load("edition_main_git_refs.json")
    edition["build_url"] = f"{LTD_BASE}/builds/{build_slug}"
    edition["date_rebuilt"] = "2026-05-02T18:30:00.000000+00:00"
    build = _load("build.json")
    build["self_url"] = f"{LTD_BASE}/builds/{build_slug}"
    build["slug"] = build_slug
    build["bucket_root_dir"] = f"pipelines/builds/{build_slug}"
    build["date_created"] = "2026-05-02T18:25:00.000000+00:00"
    build["published_url"] = f"https://pipelines.lsst.io/builds/{build_slug}"
    mock_discovery.get(f"{LTD_BASE}/editions/1").mock(
        return_value=httpx.Response(200, json=edition)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/{build_slug}").mock(
        return_value=httpx.Response(200, json=build)
    )


async def _lose_repoint_publish_enqueue(
    *, org_id: int, edition_slug: str, surviving_status: PublishStatus
) -> tuple[int, int, int]:
    """Erase the publish traces for an edition's *current* build only.

    The LTD-leg counterpart to :func:`_clear_publish_traces`: rather than
    the pre-enqueue-era shape (no publish ever ran for this edition), this
    models the repoint shape. The edition was published against an
    earlier build — so its edition-level ``publish_status`` is still set,
    a single slot ``set_current_build`` never clears — and then advanced
    onto a new build whose publish enqueue was lost, leaving the new
    ``(edition, build)`` pair with no ``edition_build_history`` row and no
    ``publish_edition`` queue job. The earlier build's history row is left
    intact, exactly as a real repoint leaves it.

    Returns ``(project_id, edition_id, current_build_id)``.
    """
    async for session in db_session_dependency():
        async with session.begin():
            project_store = ProjectStore(session=session, logger=_logger())
            project = await project_store.get_by_slug(
                org_id=org_id, slug="pipelines"
            )
            assert project is not None
            edition_store = EditionStore(session=session, logger=_logger())
            edition = await edition_store.get_by_slug(
                project_id=project.id, slug=edition_slug
            )
            assert edition is not None
            assert edition.current_build_id is not None
            build_id = edition.current_build_id
            await session.execute(
                update(SqlEdition)
                .where(SqlEdition.id == edition.id)
                .values(publish_status=surviving_status.value)
            )
            await session.execute(
                delete(SqlEditionBuildHistory).where(
                    SqlEditionBuildHistory.edition_id == edition.id,
                    SqlEditionBuildHistory.build_id == build_id,
                )
            )
            await session.execute(
                delete(SqlQueueJob).where(
                    SqlQueueJob.edition_id == edition.id,
                    SqlQueueJob.build_id == build_id,
                    SqlQueueJob.kind == JobKind.publish_edition.value,
                )
            )
            return project.id, edition.id, build_id
    msg = "No database session available"
    raise RuntimeError(msg)


@pytest.mark.asyncio
async def test_keeper_sync_project_self_heals_repointed_edition(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A repointed LTD edition whose publish enqueue was lost is healed.

    The edition-level ``publish_status`` is a single slot that survives a
    repoint — ``set_current_build`` never clears it — so an edition that
    published for build ``42`` and then advanced onto build ``43`` with a
    lost enqueue still reads ``published``. Deciding "unpublished" from
    that column leaves the new build unpublished forever, because the
    LTD leg is the only path that can publish a short-circuited build.
    The self-heal must therefore decide per ``(edition, current_build)``
    pair via the ``edition_build_history`` row.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        first_qj = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )

    _seed_ltd(mock_discovery)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>v1</html>",
    }
    _patch_factory_io(
        monkeypatch,
        object_store=object_store,
        source_objects=source_objects,
    )

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    payload: dict[str, Any] = {
        "org_id": org_id,
        "org_slug": org_slug,
        "run_id": run_id,
        "queue_job_id": first_qj,
        "ltd_slug": "pipelines",
        "ltd_base_url": LTD_BASE,
    }
    assert await keeper_sync_project(ctx, payload) == "completed"

    # LTD rebuilds ``main`` onto a second build with different content,
    # so the second pass imports a new Docverse build and repoints.
    _repoint_ltd_main_edition(mock_discovery)
    source_objects["pipelines/builds/43/index.html"] = b"<html>v2</html>"
    async with db_session.begin():
        second_qj = await _seed_project_queue_job(
            db_session,
            org_id=org_id,
            run_id=run_id,
            backend_job_id="test-arq-project-2",
        )
    payload["queue_job_id"] = second_qj
    assert await keeper_sync_project(ctx, payload) == "completed"

    # Rewind the repoint to the lost-enqueue shape: the edition still
    # reads ``published`` from build 42's publish, but the new pair has
    # no history row and no queue job.
    (
        project_id,
        edition_id,
        repointed_build_id,
    ) = await _lose_repoint_publish_enqueue(
        org_id=org_id,
        edition_slug="__main",
        surviving_status=PublishStatus.published,
    )
    publish_before = get_jobs_by_name(
        mock_arq, "publish_edition", queue_name="docverse:queue"
    )

    async with db_session.begin():
        third_qj = await _seed_project_queue_job(
            db_session,
            org_id=org_id,
            run_id=run_id,
            backend_job_id="test-arq-project-3",
        )
    payload["queue_job_id"] = third_qj
    assert await keeper_sync_project(ctx, payload) == "completed"
    await ctx["http_client"].aclose()

    publish_after = get_jobs_by_name(
        mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    healed = publish_after[len(publish_before) :]
    assert [job.kwargs["payload"]["edition_slug"] for job in healed] == [
        "__main"
    ]
    assert healed[0].kwargs["payload"]["build_id"] == repointed_build_id

    async for session in db_session_dependency():
        async with session.begin():
            edition_store = EditionStore(session=session, logger=_logger())
            edition = await edition_store.get_by_slug(
                project_id=project_id, slug="__main"
            )
            assert edition is not None
            assert edition.id == edition_id
            assert edition.publish_status == PublishStatus.pending

            history_store = EditionBuildHistoryStore(
                session=session, logger=_logger()
            )
            history = await history_store.get_by_edition_and_build(
                edition_id=edition_id, build_id=repointed_build_id
            )
            assert history is not None
            assert history.publish_status == PublishStatus.pending

            queue_job_store = QueueJobStore(session=session, logger=_logger())
            healed_qj = await queue_job_store.get_by_backend_job_id(
                healed[0].id
            )
            assert healed_qj is not None
            assert healed_qj.kind == JobKind.publish_edition
            assert healed_qj.keeper_sync_run_id == run_id


async def _settle_publish(
    *, org_id: int, edition_slug: str, status: PublishStatus
) -> None:
    """Drive one edition's current-build publish to a terminal status.

    Stands in for the ``publish_edition`` worker's write-back: it sets
    both the edition-level ``publish_status`` and the
    ``edition_build_history`` row for the edition's current build, which
    is the shape a steady-state re-sync finds.
    """
    async for session in db_session_dependency():
        async with session.begin():
            project_store = ProjectStore(session=session, logger=_logger())
            project = await project_store.get_by_slug(
                org_id=org_id, slug="pipelines"
            )
            assert project is not None
            edition_store = EditionStore(session=session, logger=_logger())
            edition = await edition_store.get_by_slug(
                project_id=project.id, slug=edition_slug
            )
            assert edition is not None
            assert edition.current_build_id is not None
            await session.execute(
                update(SqlEdition)
                .where(SqlEdition.id == edition.id)
                .values(publish_status=status.value)
            )
            await session.execute(
                update(SqlEditionBuildHistory)
                .where(
                    SqlEditionBuildHistory.edition_id == edition.id,
                    SqlEditionBuildHistory.build_id
                    == edition.current_build_id,
                )
                .values(publish_status=status.value)
            )
            return
    msg = "No database session available"
    raise RuntimeError(msg)


@pytest.mark.parametrize(
    "settled_status", [PublishStatus.published, PublishStatus.failed]
)
@pytest.mark.asyncio
async def test_keeper_sync_project_self_heal_skips_settled_editions(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
    settled_status: PublishStatus,
) -> None:
    """A terminal publish for the current pair is not re-enqueued.

    The per-pair rule has to carry the dedup the edition-level column
    used to supply: once the ``(edition, current_build)`` pair carries a
    ``published`` or ``failed`` publish, a steady-state re-sync must
    leave it alone rather than burn a KV write on every reconciliation
    tick. (``pending`` — a publish still in flight — is covered by
    ``test_keeper_sync_project_short_circuit_skips_publish_enqueue``.)
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        first_qj = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )

    _seed_ltd(mock_discovery)

    object_store = MockObjectStore()
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>v1</html>",
    }
    _patch_factory_io(
        monkeypatch,
        object_store=object_store,
        source_objects=source_objects,
    )

    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)

    payload: dict[str, Any] = {
        "org_id": org_id,
        "org_slug": org_slug,
        "run_id": run_id,
        "queue_job_id": first_qj,
        "ltd_slug": "pipelines",
        "ltd_base_url": LTD_BASE,
    }
    assert await keeper_sync_project(ctx, payload) == "completed"
    publish_after_first = get_jobs_by_name(
        mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    assert len(publish_after_first) == 1

    await _settle_publish(
        org_id=org_id, edition_slug="__main", status=settled_status
    )

    async with db_session.begin():
        second_qj = await _seed_project_queue_job(
            db_session,
            org_id=org_id,
            run_id=run_id,
            backend_job_id="test-arq-project-2",
        )
    payload["queue_job_id"] = second_qj
    assert await keeper_sync_project(ctx, payload) == "completed"
    await ctx["http_client"].aclose()

    publish_after_second = get_jobs_by_name(
        mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    assert len(publish_after_second) == len(publish_after_first)


@dataclass
class _RestampSync:
    """One seeded ``pipelines`` product driven through repeated syncs.

    Each :meth:`run_pass` is a fresh ``keeper_sync_project`` job against
    the same, unchanged LTD state, so every pass after the first
    short-circuits its builds and can only move dates (PRD #706) —
    unless the test rebuilds an LTD edition between passes, putting the
    new build's content into :attr:`source_objects`.
    """

    ctx: dict[str, Any]
    mock_arq: MockArqQueue
    org_id: int
    org_slug: str
    run_id: int
    source_objects: dict[str, bytes]
    """The LTD bucket the copier reads, keyed like LTD's object keys."""

    async def run_pass(
        self, db_session: AsyncSession, *, backend_job_id: str
    ) -> list[MutableMapping[str, Any]]:
        """Run one completed job and return the log lines it emitted."""
        async with db_session.begin():
            queue_job_id = await _seed_project_queue_job(
                db_session,
                org_id=self.org_id,
                run_id=self.run_id,
                backend_job_id=backend_job_id,
            )
        with capture_logs() as logs:
            result = await keeper_sync_project(
                self.ctx,
                {
                    "org_id": self.org_id,
                    "org_slug": self.org_slug,
                    "run_id": self.run_id,
                    "queue_job_id": queue_job_id,
                    "ltd_slug": "pipelines",
                    "ltd_base_url": LTD_BASE,
                },
            )
        assert result == "completed"
        return logs


async def _prepare_restamp_sync(
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
    *,
    seed_ltd: Callable[[respx.Router], None] = _seed_ltd,
    events: DocverseEvents | None = None,
) -> _RestampSync:
    """Seed the ``pipelines`` product for a multi-pass restamp test.

    ``seed_ltd`` stubs the LTD side: the single ``main`` by default, or
    one of the two-edition fixtures (builds 42 and 43) when one job has
    to carry more than one restamp outcome. ``events`` records the
    metrics the jobs publish, for a test that reads them back.
    """
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
    seed_ltd(mock_discovery)
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>main</html>",
        "pipelines/builds/43/index.html": b"<html>branch</html>",
    }
    _patch_factory_io(
        monkeypatch,
        object_store=MockObjectStore(),
        source_objects=source_objects,
    )
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(), arq_queue=mock_arq, events=events
    )
    return _RestampSync(
        ctx=ctx,
        mock_arq=mock_arq,
        org_id=org_id,
        org_slug=org_slug,
        run_id=run_id,
        source_objects=source_objects,
    )


def _restamped_count(logs: Sequence[Mapping[str, Any]]) -> int:
    """Read ``restamped_edition_count`` off the job's summary log line."""
    [count] = [
        event["restamped_edition_count"]
        for event in logs
        if event["event"] == "Keeper-sync project completed"
    ]
    return int(count)


def _spy_dashboard_enqueues(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """Record every project the keeper-sync worker asks to re-render.

    Wraps the worker module's ``try_enqueue_dashboard_build_by_id`` and
    still delegates to it, so the ``dashboard_build`` rows and arq jobs
    land as they would in production. The returned list counts the
    *calls*, which the enqueuer's own active-job dedup would otherwise
    hide.
    """
    calls: list[int] = []

    async def _spy(
        *,
        factory: Factory,
        session: AsyncSession,
        logger: structlog.stdlib.BoundLogger,
        org_id: int,
        project_id: int,
    ) -> None:
        calls.append(project_id)
        await try_enqueue_dashboard_build_by_id(
            factory=factory,
            session=session,
            logger=logger,
            org_id=org_id,
            project_id=project_id,
        )

    monkeypatch.setattr(
        keeper_sync_worker_module, "try_enqueue_dashboard_build_by_id", _spy
    )
    return calls


async def _dashboard_build_project_ids(*, org_id: int) -> list[int | None]:
    """Return the project id of every ``dashboard_build`` row in the org."""
    async for session in db_session_dependency():
        async with session.begin():
            rows = await session.execute(
                select(SqlQueueJob.project_id).where(
                    SqlQueueJob.kind == JobKind.dashboard_build.value,
                    SqlQueueJob.org_id == org_id,
                )
            )
            return list(rows.scalars().all())
    msg = "No database session available"
    raise RuntimeError(msg)


@pytest.mark.asyncio
async def test_keeper_sync_project_restamp_only_job_enqueues_one_dashboard(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A job that only moves dates re-renders the project's dashboard once.

    The dashboard is rendered at publish time, so a visit that restamps
    a short-circuited edition without publishing it would leave ``/v/``
    showing the dates it was rendered with. Two LTD editions are
    imported, then both clocks drift back to now, so the second job
    restamps both and publishes neither. That job asks for exactly one
    ``dashboard_build`` for the project, not one per restamped edition.
    """
    harness = await _prepare_restamp_sync(
        db_session,
        mock_discovery,
        monkeypatch,
        seed_ltd=_seed_two_edition_ltd,
    )
    dashboard_calls = _spy_dashboard_enqueues(monkeypatch)
    await harness.run_pass(db_session, backend_job_id="test-arq-project-1")
    publishes_after_first = get_jobs_by_name(
        harness.mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    assert len(publishes_after_first) == 2
    await _drift_edition_clocks(org_id=harness.org_id)

    logs = await harness.run_pass(
        db_session, backend_job_id="test-arq-project-2"
    )
    await harness.ctx["http_client"].aclose()

    assert _restamped_count(logs) == 2
    publishes_after_second = get_jobs_by_name(
        harness.mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    assert len(publishes_after_second) == len(publishes_after_first)
    project_id = await _project_id_for(org_id=harness.org_id)
    assert dashboard_calls == [project_id]
    assert await _dashboard_build_project_ids(org_id=harness.org_id) == [
        project_id
    ]
    assert len(get_jobs_by_name(harness.mock_arq, "dashboard_build")) == 1


@pytest.mark.asyncio
async def test_keeper_sync_project_published_restamp_skips_dashboard(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A restamped edition that is also published leaves the dashboard be.

    A fresh import stamps LTD's clock onto the new rows, so its outcome
    reports ``dates_restamped``, but it also enqueues the edition's
    publish, whose success path cascades a ``dashboard_build`` of its
    own. Keeper-sync must not ask for a second one.
    """
    harness = await _prepare_restamp_sync(
        db_session, mock_discovery, monkeypatch
    )
    dashboard_calls = _spy_dashboard_enqueues(monkeypatch)

    logs = await harness.run_pass(
        db_session, backend_job_id="test-arq-project-1"
    )
    await harness.ctx["http_client"].aclose()

    assert _restamped_count(logs) == 1
    publishes = get_jobs_by_name(
        harness.mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    assert len(publishes) == 1
    assert dashboard_calls == []
    assert await _dashboard_build_project_ids(org_id=harness.org_id) == []


def _spy_dashboard_contexts(
    monkeypatch: pytest.MonkeyPatch,
) -> list[DashboardContext]:
    """Record the context of every dashboard the worker renders.

    Wraps ``DashboardPublisher.build_context`` and still delegates to
    it, so the render proceeds as in production; the returned list
    holds exactly what each render's template was given.
    """
    contexts: list[DashboardContext] = []
    original = DashboardPublisher.build_context

    async def _build_context(
        self: DashboardPublisher,
        *,
        org_id: int,
        project_id: int,
        rendered_at: datetime | None = None,
    ) -> DashboardContext:
        context = await original(
            self,
            org_id=org_id,
            project_id=project_id,
            rendered_at=rendered_at,
        )
        contexts.append(context)
        return context

    monkeypatch.setattr(DashboardPublisher, "build_context", _build_context)
    return contexts


@pytest.mark.asyncio
async def test_keeper_sync_project_fresh_import_publish_keeps_ltd_clock(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A fresh import's own publish renders the dashboard on LTD's clock.

    The import visit stamps LTD's dates last and enqueues the edition's
    publish, which flips ``publish_status`` on its way to ``published``
    and then cascades the ``dashboard_build`` that renders ``/v/``. The
    flips move no content, so they must not move the clock either: the
    first render shows LTD's ``date_rebuilt``, not "updated just now",
    and the project's next visit finds nothing to restamp.
    """
    harness = await _prepare_restamp_sync(
        db_session, mock_discovery, monkeypatch
    )
    ltd_main = LtdEdition.model_validate(_load("edition_main_git_refs.json"))
    assert ltd_main.date_rebuilt is not None
    rendered = _spy_dashboard_contexts(monkeypatch)

    await harness.run_pass(db_session, backend_job_id="test-arq-project-1")
    [publish_job] = get_jobs_by_name(
        harness.mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    publish_result = await publish_edition(
        harness.ctx, publish_job.kwargs["payload"]
    )

    assert publish_result == "completed"
    assert await _edition_clocks(org_id=harness.org_id) == {
        "__main": ltd_main.date_rebuilt
    }

    [dashboard_job] = get_jobs_by_name(harness.mock_arq, "dashboard_build")
    dashboard_result = await dashboard_build(
        harness.ctx, dashboard_job.kwargs["payload"]
    )

    assert dashboard_result == "completed"
    [context] = rendered
    assert context.editions.main is not None
    assert context.editions.main.date_updated == ltd_main.date_rebuilt

    logs = await harness.run_pass(
        db_session, backend_job_id="test-arq-project-2"
    )
    await harness.ctx["http_client"].aclose()

    assert _restamped_count(logs) == 0


@pytest.mark.asyncio
async def test_keeper_sync_project_unrestamped_job_skips_dashboard(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A steady-state job that moves no clock asks for no dashboard.

    The first job imports ``main``; a drift moves its clock back to now,
    and the second job re-asserts LTD's (and asks for the one render).
    After that, every row already carries LTD's dates, so the third
    job's outcome reports ``dates_restamped=False`` and must not
    re-render the dashboard on every reconciliation tick.
    """
    harness = await _prepare_restamp_sync(
        db_session, mock_discovery, monkeypatch
    )
    dashboard_calls = _spy_dashboard_enqueues(monkeypatch)
    await harness.run_pass(db_session, backend_job_id="test-arq-project-1")
    await _drift_edition_clocks(org_id=harness.org_id)
    await harness.run_pass(db_session, backend_job_id="test-arq-project-2")
    assert len(dashboard_calls) == 1
    dashboard_calls.clear()

    logs = await harness.run_pass(
        db_session, backend_job_id="test-arq-project-3"
    )
    await harness.ctx["http_client"].aclose()

    assert _restamped_count(logs) == 0
    assert dashboard_calls == []


@pytest.mark.asyncio
async def test_keeper_sync_project_dashboard_enqueue_error_completes_job(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A dashboard enqueue that raises is logged; the job still completes.

    The refresh is best-effort: by the time it runs, the job's editions
    have synced and their clocks are committed, so an enqueue failure
    must not turn the job ``failed``. It is logged at error level like a
    raising publish-enqueue callback.
    """
    harness = await _prepare_restamp_sync(
        db_session, mock_discovery, monkeypatch
    )
    await harness.run_pass(db_session, backend_job_id="test-arq-project-1")
    await _drift_edition_clocks(org_id=harness.org_id)

    async def _raise(**kwargs: Any) -> None:
        msg = "dashboard enqueue exploded"
        raise RuntimeError(msg)

    monkeypatch.setattr(
        keeper_sync_worker_module, "try_enqueue_dashboard_build_by_id", _raise
    )
    logs = await harness.run_pass(
        db_session, backend_job_id="test-arq-project-2"
    )
    await harness.ctx["http_client"].aclose()

    assert _restamped_count(logs) == 1
    errors = [
        event
        for event in logs
        if event["event"]
        == "Dashboard enqueue for restamped editions raised; continuing"
    ]
    assert len(errors) == 1
    assert errors[0]["log_level"] == "error"
    assert errors[0]["project_id"] == await _project_id_for(
        org_id=harness.org_id
    )


async def _edition_clocks(*, org_id: int) -> dict[str, datetime]:
    """Return each ``pipelines`` edition's committed ``date_updated``."""
    async for session in db_session_dependency():
        async with session.begin():
            rows = await session.execute(
                select(SqlEdition.slug, SqlEdition.date_updated)
                .join(SqlProject, SqlProject.id == SqlEdition.project_id)
                .where(
                    SqlProject.org_id == org_id,
                    SqlProject.slug == "pipelines",
                )
            )
            return dict(rows.all())
    msg = "No database session available"
    raise RuntimeError(msg)


@pytest.mark.asyncio
async def test_keeper_sync_project_requests_dashboard_after_every_restamp(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The render is requested only once every edition's clock is final.

    ``dashboard_build`` runs on the main worker, not the sync queue, so
    a render requested at the first restamp-only edition could finish
    while the job is still restamping the rest. With one request per
    job, nothing would re-render afterwards. The spy snapshots every
    edition's committed ``date_updated`` at the moment of the request;
    the snapshot must already match the rows the job leaves behind.
    """
    harness = await _prepare_restamp_sync(
        db_session,
        mock_discovery,
        monkeypatch,
        seed_ltd=_seed_two_edition_ltd,
    )
    await harness.run_pass(db_session, backend_job_id="test-arq-project-1")
    await _drift_edition_clocks(org_id=harness.org_id)
    clocks_at_request: list[dict[str, datetime]] = []

    async def _snapshot(**kwargs: Any) -> None:
        clocks_at_request.append(await _edition_clocks(org_id=harness.org_id))

    monkeypatch.setattr(
        keeper_sync_worker_module,
        "try_enqueue_dashboard_build_by_id",
        _snapshot,
    )
    before = await _edition_clocks(org_id=harness.org_id)
    logs = await harness.run_pass(
        db_session, backend_job_id="test-arq-project-2"
    )
    await harness.ctx["http_client"].aclose()

    assert _restamped_count(logs) == 2
    after = await _edition_clocks(org_id=harness.org_id)
    assert set(after) == {"__main", "u-jsick-feature"}
    assert all(after[slug] != before[slug] for slug in after)
    assert clocks_at_request == [after]


async def _rewind_aggregate_backfill(
    *, org_id: int, aggregate_slug: str, release_ltd_slug: str
) -> None:
    """Make the release's next visit move one of its aggregates again.

    Clears the aggregate's pointer and drops the release edition's
    ``aggregates_backfilled_build_id`` marker, so the next visit re-runs
    the backfill on a short-circuited build and publishes the aggregate
    it moves back onto the release — the re-sync shape
    ``_enqueue_publish_for_aggregates`` documents.
    """
    project_id = await _project_id_for(org_id=org_id)
    async for session in db_session_dependency():
        async with session.begin():
            await session.execute(
                update(SqlEdition)
                .where(
                    SqlEdition.project_id == project_id,
                    SqlEdition.slug == aggregate_slug,
                )
                .values(current_build_id=None)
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
            assert "aggregates_backfilled_build_id" in annotations
            del annotations["aggregates_backfilled_build_id"]
            state.annotations = annotations
        return


@pytest.mark.asyncio
async def test_keeper_sync_project_aggregate_publish_skips_dashboard(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A restamp that publishes a semver aggregate leaves the dashboard be.

    The release's own build short-circuits, so the edition itself is not
    republished, but the visit moves the ``15.2`` aggregate back onto the
    release and publishes it. That aggregate's publish cascades a
    ``dashboard_build`` the same way an edition's does, so the restamp
    the same visit reports must not ask for another.
    """
    harness = await _prepare_restamp_sync(
        db_session,
        mock_discovery,
        monkeypatch,
        seed_ltd=_seed_release_edition_ltd,
    )
    dashboard_calls = _spy_dashboard_enqueues(monkeypatch)
    await harness.run_pass(db_session, backend_job_id="test-arq-project-1")
    steady = await harness.run_pass(
        db_session, backend_job_id="test-arq-project-2"
    )
    assert _restamped_count(steady) == 0
    await _rewind_aggregate_backfill(
        org_id=harness.org_id,
        aggregate_slug="15.2",
        release_ltd_slug="15.2.1",
    )
    dashboard_calls.clear()
    publishes_before = get_jobs_by_name(
        harness.mock_arq, "publish_edition", queue_name="docverse:queue"
    )

    logs = await harness.run_pass(
        db_session, backend_job_id="test-arq-project-3"
    )
    await harness.ctx["http_client"].aclose()

    assert _restamped_count(logs) == 1
    publishes_after = get_jobs_by_name(
        harness.mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    republished = [
        job.kwargs["payload"]["edition_slug"]
        for job in publishes_after[len(publishes_before) :]
    ]
    assert republished == ["15.2"]
    assert dashboard_calls == []


async def _retire_aggregate(
    *, org_id: int, aggregate_slug: str, release_ltd_slug: str
) -> None:
    """Soft-delete a published aggregate so the next visit revives it.

    The aggregate's publish settles first, as it would have before the
    delete took it off the CDN. The release edition's
    ``aggregates_backfilled_build_id`` marker is dropped, if a rewind
    has not already, so the next visit re-runs the backfill on the
    short-circuited build it holds.
    """
    project_id = await _project_id_for(org_id=org_id)
    async for session in db_session_dependency():
        async with session.begin():
            edition_store = EditionStore(session=session, logger=_logger())
            aggregate = await edition_store.get_by_slug(
                project_id=project_id, slug=aggregate_slug
            )
            assert aggregate is not None
            await session.execute(
                update(SqlEditionBuildHistory)
                .where(SqlEditionBuildHistory.edition_id == aggregate.id)
                .values(publish_status=PublishStatus.published)
            )
            assert await edition_store.soft_delete(
                org_id=org_id,
                project_id=project_id,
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
            annotations.pop("aggregates_backfilled_build_id", None)
            state.annotations = annotations
        return


@pytest.mark.asyncio
@pytest.mark.parametrize("pointer_moves", [False, True])
async def test_keeper_sync_project_restores_a_revived_aggregate(
    *,
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
    pointer_moves: bool,
) -> None:
    """A semver aggregate the backfill revives is announced and published.

    ``15`` was deleted after its publish settled, and the release's next
    visit revives it. The job announces one ``edition_lifecycle``
    ``restore`` for it and publishes it exactly once: through the
    aggregate publish when the revive moved its pointer back onto the
    release, and through the restored-edition guard when the pointer
    was already there, where the aggregate self-heal would read the
    publish from before the delete as settled.
    """
    _manager, events = await build_event_manager(Configuration())
    harness = await _prepare_restamp_sync(
        db_session,
        mock_discovery,
        monkeypatch,
        seed_ltd=_seed_release_edition_ltd,
        events=events,
    )
    await harness.run_pass(db_session, backend_job_id="test-arq-project-1")
    if pointer_moves:
        await _rewind_aggregate_backfill(
            org_id=harness.org_id,
            aggregate_slug="15",
            release_ltd_slug="15.2.1",
        )
    await _retire_aggregate(
        org_id=harness.org_id,
        aggregate_slug="15",
        release_ltd_slug="15.2.1",
    )
    publishes_before = get_jobs_by_name(
        harness.mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    publisher = events.edition_lifecycle
    assert isinstance(publisher, MockEventPublisher)
    publisher.published.clear()

    logs = await harness.run_pass(
        db_session, backend_job_id="test-arq-project-2"
    )
    await harness.ctx["http_client"].aclose()

    publishes_after = get_jobs_by_name(
        harness.mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    republished = [
        job.kwargs["payload"]["edition_slug"]
        for job in publishes_after[len(publishes_before) :]
    ]
    assert republished == ["15"]
    assert [
        (event.project, event.action, event.edition_kind)
        for event in publisher.published
    ] == [("pipelines", LifecycleAction.restore, MetricsEditionKind.major)]
    assert [
        log["phase"]
        for log in logs
        if log["event"] == "Enqueued publish_edition for synced build"
    ] == ["semver_aggregate" if pointer_moves else "restored_aggregate"]


@pytest.mark.asyncio
async def test_keeper_sync_project_short_circuited_aggregate_reports_no_lag(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An aggregate moved by an unchanged release names no LTD rebuild.

    The release's build short-circuited, so LTD's ``date_rebuilt`` is a
    rebuild an earlier visit imported. Carrying it into the aggregate's
    publish would report the time since that old rebuild as sync lag,
    the same reason keeper-sync's self-heal publishes report none.
    """
    harness = await _prepare_restamp_sync(
        db_session,
        mock_discovery,
        monkeypatch,
        seed_ltd=_seed_release_edition_ltd,
    )
    await harness.run_pass(db_session, backend_job_id="test-arq-project-1")
    await _rewind_aggregate_backfill(
        org_id=harness.org_id,
        aggregate_slug="15.2",
        release_ltd_slug="15.2.1",
    )
    publishes_before = get_jobs_by_name(
        harness.mock_arq, "publish_edition", queue_name="docverse:queue"
    )

    await harness.run_pass(db_session, backend_job_id="test-arq-project-2")
    await harness.ctx["http_client"].aclose()

    republished = get_jobs_by_name(
        harness.mock_arq, "publish_edition", queue_name="docverse:queue"
    )[len(publishes_before) :]
    assert [job.kwargs["payload"]["edition_slug"] for job in republished] == [
        "15.2"
    ]
    assert "ltd_date_rebuilt" not in republished[0].kwargs["payload"]


@pytest.mark.asyncio
async def test_keeper_sync_project_reports_ltd_lag_for_a_rebuilt_edition(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A rebuild of an edition Docverse already mirrors reports its lag.

    The first job imports ``main`` for the first time, so neither its
    publish nor its ``build_content_copied`` event names a rebuild. LTD
    then rebuilds ``main`` onto a new build: the second job's publish
    payload carries that rebuild's ``date_rebuilt``, which
    ``edition_published`` measures ``ltd_lag`` from, and its copy event
    measures ``ltd_lag_seconds`` from the same timestamp.
    """
    _manager, events = await build_event_manager(Configuration())
    harness = await _prepare_restamp_sync(
        db_session, mock_discovery, monkeypatch, events=events
    )
    await harness.run_pass(db_session, backend_job_id="test-arq-project-1")
    _repoint_ltd_main_edition(mock_discovery, build_slug="44")
    harness.source_objects["pipelines/builds/44/index.html"] = (
        b"<html>main v2</html>"
    )

    await harness.run_pass(db_session, backend_job_id="test-arq-project-2")
    await harness.ctx["http_client"].aclose()

    first, second = (
        job.kwargs["payload"]
        for job in get_jobs_by_name(
            harness.mock_arq, "publish_edition", queue_name="docverse:queue"
        )
    )
    assert "ltd_date_rebuilt" not in first
    assert second["edition_slug"] == "__main"
    assert second["ltd_date_rebuilt"] == "2026-05-02T18:30:00+00:00"
    first_copy, second_copy = _copied_events(events)
    assert first_copy.ltd_lag_seconds is None
    _assert_copy_lag(
        second_copy, date_rebuilt=datetime(2026, 5, 2, 18, 30, tzinfo=UTC)
    )


def _rebuild_ltd_release_edition(
    mock_discovery: respx.Router, source_objects: dict[str, bytes]
) -> None:
    """Rebuild :func:`_seed_release_edition_ltd`'s ``15.2.1`` onto build 44.

    The release republished onto a newly uploaded build with new
    content, as LTD does for any rebuild; ``respx`` replaces the
    ``/editions/2`` route seeded before.
    """
    release_edition = _load("edition_branch_git_refs.json")
    release_edition["slug"] = "15.2.1"
    release_edition["title"] = "15.2.1"
    release_edition["tracked_refs"] = ["15.2.1"]
    release_edition["build_url"] = f"{LTD_BASE}/builds/44"
    release_edition["date_rebuilt"] = "2026-05-03T09:00:00.000000+00:00"
    release_build = _load("build.json")
    release_build["self_url"] = f"{LTD_BASE}/builds/44"
    release_build["slug"] = "44"
    release_build["bucket_root_dir"] = "pipelines/builds/44"
    release_build["git_refs"] = ["15.2.1"]
    mock_discovery.get(f"{LTD_BASE}/editions/2").mock(
        return_value=httpx.Response(200, json=release_edition)
    )
    mock_discovery.get(f"{LTD_BASE}/builds/44").mock(
        return_value=httpx.Response(200, json=release_build)
    )
    source_objects["pipelines/builds/44/index.html"] = b"<html>15.2.1</html>"


@pytest.mark.asyncio
async def test_keeper_sync_project_rebuilt_release_reports_lag_on_aggregates(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The aggregates a rebuilt release moves report the release's lag.

    ``15`` and ``15.2`` advance onto the release's new build because LTD
    rebuilt ``15.2.1``, so their publishes carry the release's
    ``date_rebuilt`` just as the release's own does.
    """
    harness = await _prepare_restamp_sync(
        db_session,
        mock_discovery,
        monkeypatch,
        seed_ltd=_seed_release_edition_ltd,
    )
    await harness.run_pass(db_session, backend_job_id="test-arq-project-1")
    _rebuild_ltd_release_edition(mock_discovery, harness.source_objects)
    publishes_before = get_jobs_by_name(
        harness.mock_arq, "publish_edition", queue_name="docverse:queue"
    )

    await harness.run_pass(db_session, backend_job_id="test-arq-project-2")
    await harness.ctx["http_client"].aclose()

    republished = get_jobs_by_name(
        harness.mock_arq, "publish_edition", queue_name="docverse:queue"
    )[len(publishes_before) :]
    rebuilt_by_slug = {
        job.kwargs["payload"]["edition_slug"]: job.kwargs["payload"].get(
            "ltd_date_rebuilt"
        )
        for job in republished
    }
    assert rebuilt_by_slug == {
        "15.2.1": "2026-05-03T09:00:00+00:00",
        "15.2": "2026-05-03T09:00:00+00:00",
        "15": "2026-05-03T09:00:00+00:00",
    }


def _hang_route(route: respx.Route) -> asyncio.Event:
    """Make ``route`` hang until its caller is cancelled.

    Returns an event set once the request arrives, so a test can cancel
    ``keeper_sync_project`` exactly while it is awaiting LTD — the way
    arq's timeout or a worker shutdown catches a job mid-sync.
    """
    hang = HangUntilCancelled()
    route.mock(side_effect=hang)
    return hang.reached


async def _cancel_when_reached(
    task: asyncio.Task[str],
    reached: asyncio.Event,
    *,
    started_ago: timedelta | None = None,
    queue_job_id: int | None = None,
) -> None:
    """Cancel ``task`` once it reaches the hanging route.

    ``started_ago`` backdates the job's ``date_started`` first, putting
    the cancel past the pool timeout without waiting for it.
    """

    async def _backdate() -> None:
        if started_ago is None:
            return
        assert queue_job_id is not None
        async for session in db_session_dependency():
            async with session.begin():
                await session.execute(
                    update(SqlQueueJob)
                    .where(SqlQueueJob.id == queue_job_id)
                    .values(date_started=func.now() - started_ago)
                )

    await cancel_when_reached(task, reached, before_cancel=_backdate)


@pytest.mark.parametrize(
    ("started_ago", "expected_reason"),
    [
        pytest.param(None, "worker_shutdown", id="worker_shutdown"),
        pytest.param(
            timedelta(seconds=worker_config.keeper_sync_job_timeout_seconds)
            + timedelta(minutes=1),
            "job_timeout",
            id="job_timeout",
        ),
    ],
)
@pytest.mark.asyncio
async def test_keeper_sync_project_cancel_fails_row_and_finalises_run(
    *,
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
    started_ago: timedelta | None,
    expected_reason: str,
) -> None:
    """An arq cancel mid-sync fails the row and finalises its run (#699).

    The job is cancelled while ``sync_project`` awaits LTD for the main
    edition's build, as arq's timeout or a rolling deploy's SIGTERM
    would catch it. The row must not be left ``in_progress`` for the
    reaper: it fails with a ``CancelledError`` payload whose ``reason``
    follows the elapsed time, records how far the sync got, rolls the
    parent run (whose only child it is) up to ``partial_failure`` with
    ``keeper_sync_run_completed`` published, and the cancel re-raises
    so arq records the job as failed.
    """
    _manager, events = await build_event_manager(Configuration())
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = await _seed_run(db_session, org_id=org_id)
        queue_job_id = await _seed_project_queue_job(
            db_session, org_id=org_id, run_id=run_id
        )
    _seed_ltd(mock_discovery)
    reached = _hang_route(mock_discovery.get(f"{LTD_BASE}/builds/42"))
    _patch_factory_io(
        monkeypatch, object_store=MockObjectStore(), source_objects={}
    )
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(), arq_queue=mock_arq, events=events
    )

    task = asyncio.create_task(
        keeper_sync_project(
            ctx,
            {
                "org_id": org_id,
                "org_slug": org_slug,
                "run_id": run_id,
                "queue_job_id": queue_job_id,
                "ltd_slug": "pipelines",
                "ltd_base_url": LTD_BASE,
            },
        )
    )
    await _cancel_when_reached(
        task, reached, started_ago=started_ago, queue_job_id=queue_job_id
    )
    await ctx["http_client"].aclose()

    async for session in db_session_dependency():
        async with session.begin():
            queue_job_store = QueueJobStore(session=session, logger=_logger())
            qj = await queue_job_store.get(queue_job_id)
            assert qj is not None
            assert qj.status == JobStatus.failed
            assert qj.errors is not None
            assert qj.errors["type"] == "CancelledError"
            assert qj.errors["reason"] == expected_reason
            assert qj.errors["timeout_seconds"] == (
                worker_config.keeper_sync_job_timeout_seconds
            )
            # Cancelled on the main edition's build: the walk is planned
            # but no edition has been dealt with yet.
            assert qj.progress == {
                "slice_index": 0,
                "editions_total": 1,
                "editions_visited": 0,
                "editions_remaining": 1,
                "last_visited_ltd_edition_id": None,
            }
            run_store = KeeperSyncRunStore(session=session, logger=_logger())
            run = await run_store.get(run_id)
            assert run is not None
            assert run.status == KeeperSyncRunStatus.partial_failure

    publisher = events.keeper_sync_run_completed
    assert isinstance(publisher, MockEventPublisher)
    assert len(publisher.published) == 1
    event = publisher.published[0]
    assert event.organization == org_slug
    assert event.success is False
    assert event.failed_count == 1


@pytest.mark.asyncio
async def test_keeper_sync_project_cancelled_tier_cron_job_touches_no_run(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cancelled tier-cron job fails its row and leaves every run alone.

    Tier crons enqueue ``keeper_sync_project`` with no ``run_id``, so
    the cancel path has no run to roll up — an in-flight run of the same
    org must not be finalised on its behalf. The job is cancelled on the
    second edition's build, after the main edition synced, so the row's
    progress records the one edition the sync got through.
    """
    _manager, events = await build_event_manager(Configuration())
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        unrelated_run_id = await _seed_run(db_session, org_id=org_id)
        queue_job = await QueueJobStore(
            session=db_session, logger=_logger()
        ).create(
            kind=JobKind.keeper_sync_project,
            org_id=org_id,
            backend_job_id="test-arq-tier-project",
        )
    _seed_two_edition_ltd(mock_discovery)
    reached = _hang_route(mock_discovery.get(f"{LTD_BASE}/builds/43"))
    _patch_factory_io(
        monkeypatch,
        object_store=MockObjectStore(),
        source_objects={
            "pipelines/builds/42/index.html": b"<html>main</html>"
        },
    )
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(), arq_queue=mock_arq, events=events
    )

    task = asyncio.create_task(
        keeper_sync_project(
            ctx,
            {
                "org_id": org_id,
                "org_slug": org_slug,
                "queue_job_id": queue_job.id,
                "ltd_slug": "pipelines",
                "ltd_base_url": LTD_BASE,
            },
        )
    )
    await _cancel_when_reached(task, reached)
    await ctx["http_client"].aclose()

    async for session in db_session_dependency():
        async with session.begin():
            queue_job_store = QueueJobStore(session=session, logger=_logger())
            qj = await queue_job_store.get(queue_job.id)
            assert qj is not None
            assert qj.status == JobStatus.failed
            assert qj.errors is not None
            assert qj.errors["reason"] == "worker_shutdown"
            assert qj.progress == {
                "slice_index": 0,
                "editions_total": 2,
                "editions_visited": 1,
                "editions_remaining": 1,
                "last_visited_ltd_edition_id": 1,
            }
            run_store = KeeperSyncRunStore(session=session, logger=_logger())
            unrelated_run = await run_store.get(unrelated_run_id)
            assert unrelated_run is not None
            assert unrelated_run.status == KeeperSyncRunStatus.in_progress

    publisher = events.keeper_sync_run_completed
    assert isinstance(publisher, MockEventPublisher)
    assert publisher.published == []


# ---------------------------------------------------------------------------
# Sliced syncs: a project walked across a chain of jobs (PRD #765)
# ---------------------------------------------------------------------------


@dataclass
class _SliceClock:
    """The monotonic clock the slice tests move by hand."""

    now: float = 1000.0

    def __call__(self) -> float:
        return self.now

    def spend_budget(self) -> None:
        """Move past the deadline of any slice budget started so far."""
        self.now += worker_config.keeper_sync_slice_budget_seconds


def _slice_by_clock(monkeypatch: pytest.MonkeyPatch) -> _SliceClock:
    """Read every job's slice budget against a hand-moved clock.

    Paired with ``on_download=clock.spend_budget``, each build read
    spends a whole budget, so a slice syncs exactly one edition and stops
    before the next — the shape of a project whose editions each take
    longer to copy than a slice allows.
    """
    clock = _SliceClock()

    def _budget() -> SliceBudget:
        return SliceBudget.starting_now(
            worker_config.keeper_sync_slice_budget_seconds, clock=clock
        )

    monkeypatch.setattr(
        keeper_sync_worker_module, "_start_slice_budget", _budget
    )
    return clock


_SLICED_BRANCH_BUILD_OFFSET = 50
"""LTD build id of branch edition ``n`` is ``n`` plus this."""


def _seed_sliced_ltd(
    mock_discovery: respx.Router, *, edition_count: int
) -> dict[str, bytes]:
    """Stub a ``pipelines`` product with ``main`` plus branch editions.

    Edition 1 is ``main`` (build 42); editions ``2..edition_count`` each
    track their own ``u/jsick/featureN`` branch and build ``50 + N``.
    LTD lists them newest-first, as it does in production, so a sliced
    walk visits ``main`` and then ``edition_count`` down to 2. Returns
    the LTD bucket objects every build's copy reads.
    """
    mock_discovery.get(f"{LTD_BASE}/products/pipelines").mock(
        return_value=httpx.Response(200, json=_load("product_pipelines.json"))
    )
    mock_discovery.get(f"{LTD_BASE}/products/pipelines/editions/").mock(
        return_value=httpx.Response(
            200,
            json={
                "editions": [
                    f"{LTD_BASE}/editions/{ltd_id}"
                    for ltd_id in range(edition_count, 0, -1)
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
    source_objects = {"pipelines/builds/42/index.html": b"<html>main</html>"}
    for ltd_id in range(2, edition_count + 1):
        build_id = _SLICED_BRANCH_BUILD_OFFSET + ltd_id
        edition = _load("edition_branch_git_refs.json")
        edition["self_url"] = f"{LTD_BASE}/editions/{ltd_id}"
        edition["build_url"] = f"{LTD_BASE}/builds/{build_id}"
        edition["slug"] = f"u-jsick-feature{ltd_id}"
        edition["title"] = f"u/jsick/feature{ltd_id}"
        edition["tracked_refs"] = [f"u/jsick/feature{ltd_id}"]
        build = _load("build.json")
        build["self_url"] = f"{LTD_BASE}/builds/{build_id}"
        build["slug"] = str(build_id)
        build["bucket_root_dir"] = f"pipelines/builds/{build_id}"
        build["git_refs"] = [f"u/jsick/feature{ltd_id}"]
        mock_discovery.get(f"{LTD_BASE}/editions/{ltd_id}").mock(
            return_value=httpx.Response(200, json=edition)
        )
        mock_discovery.get(f"{LTD_BASE}/builds/{build_id}").mock(
            return_value=httpx.Response(200, json=build)
        )
        source_objects[f"pipelines/builds/{build_id}/index.html"] = (
            f"<html>feature{ltd_id}</html>".encode()
        )
    return source_objects


@dataclass
class _SliceChain:
    """A ``pipelines`` product synced as a chain of one-edition slices."""

    ctx: dict[str, Any]
    mock_arq: MockArqQueue
    events: DocverseEvents
    org_id: int
    org_slug: str
    run_id: int | None
    first_payload: dict[str, Any]
    """The payload of the chain's first job, as its creator enqueued it."""

    def continuation_payloads(self) -> list[dict[str, Any]]:
        """Return the payloads of the continuations enqueued so far."""
        return [
            job.kwargs["payload"]
            for job in get_jobs_by_name(
                self.mock_arq,
                "keeper_sync_project",
                queue_name=KEEPER_SYNC_QUEUE_NAME,
            )
        ]

    def run_completed_count(self) -> int:
        """Count the ``keeper_sync_run_completed`` events published."""
        publisher = self.events.keeper_sync_run_completed
        assert isinstance(publisher, MockEventPublisher)
        return len(publisher.published)


async def _prepare_slice_chain(
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
    *,
    edition_count: int,
    with_run: bool,
    denied_ltd_ids: frozenset[int] = frozenset(),
) -> _SliceChain:
    """Seed a project whose sync takes one slice per edition.

    The chain's first ``queue_jobs`` row is seeded as its creator leaves
    it: claimed for ``pipelines`` (``subject_label``) and, when
    ``with_run`` is set, attributed to a fresh run, as a discovery
    fan-out does; otherwise unattributed, as a tier cron or ``POST
    …/refresh`` leaves it. ``denied_ltd_ids`` names branch editions whose
    LTD build answers ``AccessDenied`` — a permanent per-edition failure.
    """
    _manager, events = await build_event_manager(Configuration())
    async with db_session.begin():
        org_id, org_slug = await _seed_org(db_session)
        run_id = (
            await _seed_run(db_session, org_id=org_id) if with_run else None
        )
        first = await QueueJobStore(
            session=db_session, logger=_logger()
        ).create(
            kind=JobKind.keeper_sync_project,
            org_id=org_id,
            keeper_sync_run_id=run_id,
            subject_label="pipelines",
            backend_job_id="test-arq-slice-0",
        )
    clock = _slice_by_clock(monkeypatch)
    _patch_factory_io(
        monkeypatch,
        object_store=MockObjectStore(),
        source_objects=_seed_sliced_ltd(
            mock_discovery, edition_count=edition_count
        ),
        denied_prefixes=frozenset(
            f"pipelines/builds/{_SLICED_BRANCH_BUILD_OFFSET + ltd_id}/"
            for ltd_id in denied_ltd_ids
        ),
        on_download=clock.spend_budget,
    )
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(), arq_queue=mock_arq, events=events
    )
    first_payload: dict[str, Any] = {
        "org_id": org_id,
        "org_slug": org_slug,
        "queue_job_id": first.id,
        "ltd_slug": "pipelines",
        "ltd_base_url": LTD_BASE,
    }
    if run_id is not None:
        first_payload["run_id"] = run_id
    return _SliceChain(
        ctx=ctx,
        mock_arq=mock_arq,
        events=events,
        org_id=org_id,
        org_slug=org_slug,
        run_id=run_id,
        first_payload=first_payload,
    )


async def _get_queue_job(queue_job_id: int) -> QueueJob:
    """Read one ``queue_jobs`` row back from a fresh session."""
    async for session in db_session_dependency():
        async with session.begin():
            job = await QueueJobStore(session=session, logger=_logger()).get(
                queue_job_id
            )
        assert job is not None
        return job
    msg = "No database session available"
    raise RuntimeError(msg)


@pytest.mark.asyncio
async def test_keeper_sync_project_tier_slice_continues_without_a_run(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A tier-cron slice out of budget hands the rest to a new job.

    The first slice syncs ``main`` and stops before the branch edition.
    Its row completes with its position and the continuation's public id
    on ``progress``, and a continuation row — still unattributed, like
    the tier-cron job it follows, and holding the project's slot — is
    enqueued with the cursor and the next slice index. Running that job
    finishes the walk and ends the chain without enqueueing another.
    """
    chain = await _prepare_slice_chain(
        db_session,
        mock_discovery,
        monkeypatch,
        edition_count=2,
        with_run=False,
    )

    with capture_logs() as logs:
        result = await keeper_sync_project(chain.ctx, chain.first_payload)

    assert result == "completed"
    [continuation_payload] = chain.continuation_payloads()
    assert "run_id" not in continuation_payload
    assert continuation_payload["resume_after_ltd_edition_id"] == 1
    assert continuation_payload["slice_index"] == 1
    assert continuation_payload["ltd_slug"] == "pipelines"
    assert continuation_payload["ltd_base_url"] == LTD_BASE
    continuation = await _get_queue_job(continuation_payload["queue_job_id"])
    continuation_job_id = serialize_base32_id(continuation.public_id)
    assert continuation_payload["queue_job_public_id"] == continuation_job_id
    assert continuation.status == JobStatus.queued
    assert continuation.keeper_sync_run_id is None
    assert continuation.subject_label == "pipelines"
    [enqueued] = get_jobs_by_name(
        chain.mock_arq,
        "keeper_sync_project",
        queue_name=KEEPER_SYNC_QUEUE_NAME,
    )
    assert continuation.backend_job_id == enqueued.id

    first = await _get_queue_job(chain.first_payload["queue_job_id"])
    assert first.status == JobStatus.completed
    assert first.progress == {
        "slice_index": 0,
        "editions_total": 2,
        "editions_visited": 1,
        "editions_remaining": 1,
        "last_visited_ltd_edition_id": 1,
        "continued": True,
        "continuation_job_id": continuation_job_id,
    }
    [handoff_log] = [
        log
        for log in logs
        if log["event"]
        == "Keeper-sync slice budget reached; continuing in a new job"
    ]
    assert handoff_log["slice_index"] == 0
    assert handoff_log["editions_visited"] == 1
    assert handoff_log["editions_remaining"] == 1
    assert handoff_log["continuation_job_id"] == continuation_job_id

    with capture_logs() as logs:
        result = await keeper_sync_project(chain.ctx, continuation_payload)
    await chain.ctx["http_client"].aclose()

    assert result == "completed"
    assert len(chain.continuation_payloads()) == 1
    last = await _get_queue_job(continuation.id)
    assert last.status == JobStatus.completed
    assert last.progress == {
        "slice_index": 1,
        "editions_total": 2,
        "editions_visited": 1,
        "editions_remaining": 0,
        "last_visited_ltd_edition_id": 2,
        "continued": False,
    }
    [completion_log] = [
        log for log in logs if log["event"] == "Keeper-sync project completed"
    ]
    assert completion_log["slice_index"] == 1


async def _drain_publishes(chain: _SliceChain, *, done: set[str]) -> None:
    """Run every ``publish_edition`` job not yet in ``done``, as arq would.

    Each publish is a child of the run, so it rolls the run up as it
    completes; draining them between slices leaves the chain's own
    continuation as the only thing that can hold the run open.
    """
    for job in get_jobs_by_name(
        chain.mock_arq, "publish_edition", queue_name="docverse:queue"
    ):
        if job.id in done:
            continue
        done.add(job.id)
        assert await publish_edition(chain.ctx, job.kwargs["payload"]) == (
            "completed"
        )


async def _run_snapshot(
    run_id: int,
) -> tuple[KeeperSyncRunStatus, KeeperSyncRunActivity, int]:
    """Read a run's status, its counters, and its keeper-sync job count."""
    async for session in db_session_dependency():
        async with session.begin():
            run_store = KeeperSyncRunStore(session=session, logger=_logger())
            run = await run_store.get(run_id)
            assert run is not None
            activity = await run_store.aggregate_activity(run_id=run_id)
            project_jobs = (
                await session.execute(
                    select(func.count(SqlQueueJob.id)).where(
                        SqlQueueJob.keeper_sync_run_id == run_id,
                        SqlQueueJob.kind == JobKind.keeper_sync_project.value,
                    )
                )
            ).scalar_one()
        return run.status, activity, project_jobs
    msg = "No database session available"
    raise RuntimeError(msg)


@pytest.mark.asyncio
async def test_keeper_sync_project_run_converges_over_a_chain_of_slices(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A five-edition project converges over five one-edition slices.

    Each slice before the last completes with ``continued: true`` and the
    next job's id, and its continuation joins the run in the transaction
    that completes it: the run's keeper-sync job count grows by one per
    slice and, with every publish child already drained, its pending
    count never reaches zero until the chain ends. The last slice ends
    the chain, its publish finalises the run ``succeeded``, and the
    run-completed event fires exactly once.
    """
    chain = await _prepare_slice_chain(
        db_session,
        mock_discovery,
        monkeypatch,
        edition_count=5,
        with_run=True,
    )
    assert chain.run_id is not None
    published: set[str] = set()
    payload = chain.first_payload
    visit_order = [1, 5, 4, 3, 2]

    for slice_index, ltd_id in enumerate(visit_order):
        assert payload.get("slice_index", 0) == slice_index
        result = await keeper_sync_project(chain.ctx, payload)
        assert result == "completed"
        row = await _get_queue_job(payload["queue_job_id"])
        assert row.status == JobStatus.completed
        assert row.keeper_sync_run_id == chain.run_id
        assert row.progress is not None
        assert row.progress["slice_index"] == slice_index
        assert row.progress["editions_total"] == 5
        assert row.progress["editions_visited"] == 1
        assert row.progress["last_visited_ltd_edition_id"] == ltd_id
        await _drain_publishes(chain, done=published)
        status, activity, project_jobs = await _run_snapshot(chain.run_id)
        if slice_index == len(visit_order) - 1:
            break
        assert row.progress["continued"] is True
        assert row.progress["editions_remaining"] == 4 - slice_index
        payload = chain.continuation_payloads()[-1]
        continuation = await _get_queue_job(payload["queue_job_id"])
        assert row.progress["continuation_job_id"] == serialize_base32_id(
            continuation.public_id
        )
        assert continuation.keeper_sync_run_id == chain.run_id
        assert project_jobs == slice_index + 2
        assert activity.pending_count == 1
        assert activity.total_count == project_jobs + len(published)
        assert status == KeeperSyncRunStatus.in_progress
        assert chain.run_completed_count() == 0
    await chain.ctx["http_client"].aclose()

    assert row.progress is not None
    assert row.progress["continued"] is False
    assert "continuation_job_id" not in row.progress
    assert row.progress["editions_remaining"] == 0
    assert len(chain.continuation_payloads()) == 4
    assert project_jobs == 5
    assert activity.pending_count == 0
    assert activity.total_count == 10
    assert activity.succeeded_count == 10
    assert status == KeeperSyncRunStatus.succeeded
    assert chain.run_completed_count() == 1

    async for session in db_session_dependency():
        async with session.begin():
            project = await ProjectStore(
                session=session, logger=_logger()
            ).get_by_slug(org_id=chain.org_id, slug="pipelines")
            assert project is not None
            slugs = await session.execute(
                select(SqlEdition.slug).where(
                    SqlEdition.project_id == project.id
                )
            )
            assert set(slugs.scalars()) == {
                "__main",
                "u-jsick-feature2",
                "u-jsick-feature3",
                "u-jsick-feature4",
                "u-jsick-feature5",
            }


@pytest.mark.asyncio
async def test_keeper_sync_project_chain_keeps_the_project_slot_taken(
    app: None,
    client: httpx2.AsyncClient,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Between two slices the project's active-job slot stays taken.

    The continuation claims the slot in the transaction that frees it, so
    a tier cron ticking mid-chain — here ``tier_discovery``, which wants
    the project for its never-synced branch edition — finds an active job
    and skips the slug, and ``POST …/refresh`` answers 409, instead of
    either racing a second sync through the same editions.
    """
    chain = await _prepare_slice_chain(
        db_session,
        mock_discovery,
        monkeypatch,
        edition_count=2,
        with_run=True,
    )
    assert await keeper_sync_project(chain.ctx, chain.first_payload) == (
        "completed"
    )
    [continuation_payload] = chain.continuation_payloads()
    mock_discovery.get(f"{LTD_BASE}/products/").mock(
        return_value=httpx.Response(
            200, json={"products": [f"{LTD_BASE}/products/pipelines/"]}
        )
    )

    with capture_logs() as logs:
        assert await keeper_sync_tier_discovery(chain.ctx) == "completed"
    await chain.ctx["http_client"].aclose()

    skips = [
        log
        for log in logs
        if log["event"] == "Skipping keeper_sync_project enqueue: "
        "an active job for this project already exists"
    ]
    assert [log["tier"] for log in skips] == ["discovery"]
    assert chain.continuation_payloads() == [continuation_payload]

    response = await client.post(
        f"/docverse/orgs/{chain.org_slug}/keeper-sync/projects/pipelines"
        "/refresh",
        headers={"X-Auth-Request-User": "superadmin"},
    )
    assert response.status_code == 409
    continuation = await _get_queue_job(continuation_payload["queue_job_id"])
    assert continuation.status == JobStatus.queued


@pytest.mark.asyncio
async def test_keeper_sync_project_slice_with_edition_failure_continues(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A slice that isolated an edition failure still hands off.

    The second slice's only edition is permanently denied: the slice
    completes ``completed_with_errors`` with the failure on its
    ``progress``, yet the walk moved past that edition, so it continues
    like any other slice. The last slice syncs the remaining edition,
    and the run — one of whose children finished with errors — rolls up
    ``partial_failure``.
    """
    chain = await _prepare_slice_chain(
        db_session,
        mock_discovery,
        monkeypatch,
        edition_count=3,
        with_run=True,
        denied_ltd_ids=frozenset({3}),
    )
    assert chain.run_id is not None
    published: set[str] = set()
    assert await keeper_sync_project(chain.ctx, chain.first_payload) == (
        "completed"
    )
    await _drain_publishes(chain, done=published)
    [denied_payload] = chain.continuation_payloads()

    result = await keeper_sync_project(chain.ctx, denied_payload)

    assert result == "completed_with_errors"
    denied = await _get_queue_job(denied_payload["queue_job_id"])
    assert denied.status == JobStatus.completed_with_errors
    assert denied.progress is not None
    assert denied.progress["continued"] is True
    assert denied.progress["last_visited_ltd_edition_id"] == 3
    assert denied.progress["edition_failure_count"] == 1
    [failure] = denied.progress["edition_failures"]
    assert failure["ltd_edition_id"] == 3
    assert failure["error_type"] == "LtdSourceAccessDeniedError"
    last_payload = chain.continuation_payloads()[-1]
    assert last_payload["resume_after_ltd_edition_id"] == 3
    assert last_payload["slice_index"] == 2
    status, _activity, _project_jobs = await _run_snapshot(chain.run_id)
    assert status == KeeperSyncRunStatus.in_progress

    assert await keeper_sync_project(chain.ctx, last_payload) == "completed"
    await _drain_publishes(chain, done=published)
    await chain.ctx["http_client"].aclose()

    status, activity, project_jobs = await _run_snapshot(chain.run_id)
    assert project_jobs == 3
    assert activity.failed_count == 1
    assert activity.pending_count == 0
    assert status == KeeperSyncRunStatus.partial_failure
    assert chain.run_completed_count() == 1


@pytest.mark.asyncio
async def test_keeper_sync_project_no_progress_slice_ends_the_chain(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A slice out of budget before its first edition does not continue.

    Re-enqueueing it would only stop at the same place, so the no-progress
    guard completes the row with errors, records why on its
    ``progress``, warns, and enqueues nothing; the run, whose only child
    this was, rolls up ``partial_failure``.
    """
    chain = await _prepare_slice_chain(
        db_session,
        mock_discovery,
        monkeypatch,
        edition_count=2,
        with_run=True,
    )
    assert chain.run_id is not None
    exhausted = SliceBudget(deadline=0.0, clock=lambda: 1.0)
    monkeypatch.setattr(
        keeper_sync_worker_module, "_start_slice_budget", lambda: exhausted
    )

    with capture_logs() as logs:
        result = await keeper_sync_project(chain.ctx, chain.first_payload)
    await chain.ctx["http_client"].aclose()

    assert result == "completed_with_errors"
    assert chain.continuation_payloads() == []
    assert not get_jobs_by_name(
        chain.mock_arq, "publish_edition", queue_name="docverse:queue"
    )
    row = await _get_queue_job(chain.first_payload["queue_job_id"])
    assert row.status == JobStatus.completed_with_errors
    assert row.progress == {
        "slice_index": 0,
        "editions_total": 2,
        "editions_visited": 0,
        "editions_remaining": 2,
        "last_visited_ltd_edition_id": None,
        "continued": False,
        "reason": "no_progress",
    }
    [warning] = [
        log
        for log in logs
        if log["event"]
        == "Keeper-sync slice made no progress within its budget;"
        " not continuing"
    ]
    assert warning["log_level"] == "warning"
    assert warning["slice_index"] == 0
    assert warning["editions_remaining"] == 2
    status, _activity, project_jobs = await _run_snapshot(chain.run_id)
    assert project_jobs == 1
    assert status == KeeperSyncRunStatus.partial_failure
    assert chain.run_completed_count() == 1


@pytest.mark.asyncio
async def test_keeper_sync_project_cancel_mid_handoff_fails_the_continuation(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cancel between a slice's commit and its enqueue fails the orphan.

    The slice has completed its row and created the continuation's, but
    arq has not taken the continuation's job when a rolling deploy's
    SIGTERM lands. Left alone, that ``queued`` row with no backend id
    would hold both the project's slot and — as the run's last pending
    child — the run itself until a sweep found it. Instead it fails at
    once with a ``CancelledError`` payload naming ``keeper_sync_project``,
    and the run, with nothing left to wait on, rolls up
    ``partial_failure`` and publishes its completion.
    """
    chain = await _prepare_slice_chain(
        db_session,
        mock_discovery,
        monkeypatch,
        edition_count=2,
        with_run=True,
    )
    assert chain.run_id is not None
    hang = HangUntilCancelled()
    enqueue = chain.mock_arq.enqueue

    async def _hang_on_continuation(
        task_name: str, *args: Any, **kwargs: Any
    ) -> JobMetadata:
        if task_name == "keeper_sync_project":
            await hang()
        return await enqueue(task_name, *args, **kwargs)

    monkeypatch.setattr(chain.mock_arq, "enqueue", _hang_on_continuation)
    published: set[str] = set()

    async def _drain() -> None:
        await _drain_publishes(chain, done=published)

    task = asyncio.create_task(
        keeper_sync_project(chain.ctx, chain.first_payload)
    )
    await cancel_when_reached(task, hang.reached, before_cancel=_drain)
    await chain.ctx["http_client"].aclose()

    first = await _get_queue_job(chain.first_payload["queue_job_id"])
    assert first.status == JobStatus.completed
    assert first.progress is not None
    assert first.progress["continued"] is True
    async for session in db_session_dependency():
        async with session.begin():
            continuation_row = (
                await session.execute(
                    select(SqlQueueJob).where(
                        SqlQueueJob.kind == JobKind.keeper_sync_project.value,
                        SqlQueueJob.id != first.id,
                    )
                )
            ).scalar_one()
            assert continuation_row.status == JobStatus.failed.value
            assert continuation_row.errors is not None
            assert continuation_row.errors["type"] == "CancelledError"
            assert continuation_row.errors["reason"] == "worker_shutdown"
            assert continuation_row.errors["job_function"] == (
                "keeper_sync_project"
            )
            assert continuation_row.errors["timeout_seconds"] == (
                worker_config.keeper_sync_job_timeout_seconds
            )
            assert first.progress["continuation_job_id"] == (
                serialize_base32_id(continuation_row.public_id)
            )
            assert not await QueueJobStore(
                session=session, logger=_logger()
            ).has_active_for_subject(
                org_id=chain.org_id,
                kind=JobKind.keeper_sync_project,
                subject_label="pipelines",
            )
    status, activity, _project_jobs = await _run_snapshot(chain.run_id)
    assert activity.pending_count == 0
    assert status == KeeperSyncRunStatus.partial_failure
    assert chain.run_completed_count() == 1


@pytest.mark.asyncio
async def test_keeper_sync_project_cancelled_continuation_records_its_slice(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A continuation cancelled mid-slice records where in the chain it was.

    Cancelled on the second slice's only edition, the row's ``progress``
    carries that slice's index and its own walk — the editions left after
    the cursor, not the product's whole list — read live from the
    service, since a cancelled ``sync_project`` returns nothing.
    """
    chain = await _prepare_slice_chain(
        db_session,
        mock_discovery,
        monkeypatch,
        edition_count=2,
        with_run=False,
    )
    assert await keeper_sync_project(chain.ctx, chain.first_payload) == (
        "completed"
    )
    [continuation_payload] = chain.continuation_payloads()
    reached = _hang_route(
        mock_discovery.get(
            f"{LTD_BASE}/builds/{_SLICED_BRANCH_BUILD_OFFSET + 2}"
        )
    )

    task = asyncio.create_task(
        keeper_sync_project(chain.ctx, continuation_payload)
    )
    await _cancel_when_reached(task, reached)
    await chain.ctx["http_client"].aclose()

    cancelled = await _get_queue_job(continuation_payload["queue_job_id"])
    assert cancelled.status == JobStatus.failed
    assert cancelled.progress == {
        "slice_index": 1,
        "editions_total": 2,
        "editions_visited": 0,
        "editions_remaining": 1,
        "last_visited_ltd_edition_id": None,
    }


def test_keeper_sync_project_slice_budget_follows_config(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each job's budget is ``keeper_sync_slice_budget_seconds`` from now."""
    monkeypatch.setattr(worker_config, "keeper_sync_slice_budget_seconds", 120)

    budget = keeper_sync_worker_module._start_slice_budget()

    assert 119 < budget.remaining() <= 120
    assert not budget.exhausted()
