"""Integration tests for the build_processing worker function."""

from __future__ import annotations

import asyncio
import hashlib
import importlib
import io
import tarfile
import tempfile
import time
from collections.abc import AsyncGenerator, Awaitable, Callable, MutableMapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import TracebackType
from typing import IO, Any

import httpx2
import pytest
import respx
import sentry_sdk
import structlog
from rubin.repertoire import DiscoveryClient, register_mock_discovery
from safir.arq import MockArqQueue
from safir.dependencies.db_session import db_session_dependency
from safir.metrics import MockEventPublisher
from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from docverse.models import (
    BuildCreate,
    BuildStatus,
    EditionCreate,
    EditionKind,
    OrganizationCreate,
    ProjectCreate,
    TrackingMode,
)
from docverse.models.queue_enums import PublishStatus
from docverse_server.config import Configuration
from docverse_server.config import config as runtime_config
from docverse_server.dbschema.build import SqlBuild
from docverse_server.dbschema.organization import SqlOrganization
from docverse_server.dbschema.project import SqlProject
from docverse_server.dbschema.queue_job import SqlQueueJob
from docverse_server.domain.api_urls import edition_url, job_url
from docverse_server.domain.base32id import serialize_base32_id
from docverse_server.domain.build import Build
from docverse_server.domain.content_hash import (
    EMPTY_MANIFEST_HASH,
    hash_manifest_pairs,
)
from docverse_server.domain.queue import JobKind, JobStatus, QueueJob
from docverse_server.exceptions import InvalidBuildStateError
from docverse_server.factory import Factory
from docverse_server.metrics import (
    DocverseEvents,
    LifecycleAction,
    MetricsEditionKind,
    build_event_manager,
)
from docverse_server.services.build import BuildService
from docverse_server.services.edition_tracking import EditionTrackingService
from docverse_server.services.lock_service import (
    LockClass,
    LockKey,
    LockService,
)
from docverse_server.storage.build_store import BuildStore
from docverse_server.storage.edition_build_history_store import (
    EditionBuildHistoryStore,
)
from docverse_server.storage.edition_store import EditionStore
from docverse_server.storage.keeper_sync import TombstoneReason
from docverse_server.storage.objectstore import MockObjectStore, S3ObjectStore
from docverse_server.storage.organization_store import OrganizationStore
from docverse_server.storage.project_store import ProjectStore
from docverse_server.storage.queue_backend import ArqQueueBackend
from docverse_server.storage.queue_job_store import QueueJobStore
from docverse_server.worker.functions.build_processing import build_processing
from docverse_server.worker.functions.build_processing_reaper import (
    build_processing_reaper,
)
from tests.support.arq_cancel import HangUntilCancelled, cancel_when_reached
from tests.support.arq_testing import (
    count_jobs_by_name,
    get_jobs_by_name,
    queue_names,
)
from tests.support.lock_service_spy import install_recording_lock_service
from tests.support.objectstore import seed_minio_service
from tests.support.rowlocks import backend_pid, wait_until_blocked_or_finished
from tests.worker.conftest import make_worker_ctx

_HASH = "sha256:" + "a" * 64

_config = Configuration()

#: Docverse API base URL registered for the ``docverse`` internal service
#: in ``tests/data/discovery.json`` (the autouse ``mock_discovery``
#: fixture). HATEOAS links in build_processing progress hang off it.
_DISCOVERY_BASE = "https://example.test/docverse/api"

_BUILD_PROCESSING_MODULE = importlib.import_module(
    "docverse_server.worker.functions.build_processing"
)
"""The build_processing worker's module.

``docverse_server.worker.functions`` re-exports the function under the
module's own name, so attribute access reaches the function instead.
"""


def _logger() -> structlog.stdlib.BoundLogger:
    return structlog.get_logger("docverse")  # type: ignore[no-any-return]


def _make_tarball(files: dict[str, bytes]) -> bytes:
    """Create a gzipped tarball from a dict of filename -> content."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for name, data in files.items():
            info = tarfile.TarInfo(name=name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


async def _setup_org_and_project(
    db_session: AsyncSession,
) -> tuple[Any, Any]:
    """Create an org and project for testing."""
    logger = _logger()
    org_store = OrganizationStore(session=db_session, logger=logger)
    proj_store = ProjectStore(session=db_session, logger=logger)

    org = await org_store.create(
        OrganizationCreate(
            slug="worker-test-org",
            title="Worker Test Org",
            base_domain="worker-test.example.com",
        )
    )
    # Set publishing_store_label so the worker can resolve an object store
    await db_session.execute(
        update(SqlOrganization)
        .where(SqlOrganization.id == org.id)
        .values(publishing_store_label="mock-store")
    )
    await db_session.flush()
    project = await proj_store.create(
        org_id=org.id,
        data=ProjectCreate(
            slug="worker-test-proj",
            title="Worker Test Project",
            source_url="https://example.com/example/repo",
        ),
    )
    return org, project


async def _create_build_in_processing(
    db_session: AsyncSession,
    project_id: int,
    *,
    git_ref: str = "main",
    alternate_name: str | None = None,
) -> Any:
    """Create a build and transition it to processing status."""
    logger = _logger()
    build_store = BuildStore(session=db_session, logger=logger)

    build = await build_store.create(
        project_id=project_id,
        data=BuildCreate(
            git_ref=git_ref,
            alternate_name=alternate_name,
            content_hash=_HASH,
        ),
        uploader="testuser",
        project_slug="worker-test-proj",
    )
    await build_store.transition_status(
        build_id=build.id, new_status=BuildStatus.processing
    )
    # Re-fetch to get updated state
    refreshed = await build_store.get_by_id(build.id)
    assert refreshed is not None
    return refreshed


def _mock_create_objectstore(
    mock_store: MockObjectStore,
) -> Any:
    """Return a patched create_objectstore_for_org that returns
    the given mock store.

    Accepts and ignores the upload-transport keywords
    ``create_build_upload_objectstore_for_org`` passes through.
    """

    async def _create(
        self: Factory,
        *,
        org_id: int,
        service_label: str,
        **kwargs: object,
    ) -> MockObjectStore:
        return mock_store

    return _create


class _RecordingMockObjectStore(MockObjectStore):
    """``MockObjectStore`` that timestamps every mutating call.

    Tests use this to verify that worker-issued object-store ops happen
    *after* an advisory-lock acquisition, by comparing the recorded
    timestamps against the lock-event timestamps.
    """

    def __init__(self, op_timestamps: list[float]) -> None:
        super().__init__()
        self._op_timestamps = op_timestamps

    async def upload_object(
        self, *, key: str, data: bytes, content_type: str
    ) -> int:
        self._op_timestamps.append(time.monotonic())
        return await super().upload_object(
            key=key, data=data, content_type=content_type
        )

    async def download_object(self, *, key: str) -> bytes:
        self._op_timestamps.append(time.monotonic())
        return await super().download_object(key=key)

    async def delete_object(self, *, key: str) -> None:
        self._op_timestamps.append(time.monotonic())
        await super().delete_object(key=key)


@pytest.mark.asyncio
async def test_build_processing_updates_edition(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Build processing auto-creates and updates an edition."""
    logger = _logger()
    mock_store = MockObjectStore()

    # Set up org, project, build, and queue job
    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-job-1",
        )

    # Stage a tarball in the mock object store
    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-job-1",
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"

    # Verify build, edition, and queue job state
    async for session in db_session_dependency():
        async with session.begin():
            build_store = BuildStore(session=session, logger=_logger())
            updated_build = await build_store.get_by_id(build.id)
            assert updated_build is not None
            assert updated_build.status == BuildStatus.completed
            assert updated_build.object_count == 1

            # Verify an edition was auto-created
            edition_store = EditionStore(session=session, logger=_logger())
            edition = await edition_store.get_by_slug(
                project_id=project.id, slug="main"
            )
            assert edition is not None
            assert edition.current_build_id == build.id

            # Verify queue job completed without errors
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get_by_backend_job_id("test-arq-job-1")
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.phase == "complete"
            assert job.progress is not None
            assert job.progress["object_count"] == 1
            assert len(job.progress["editions_updated"]) == 1
            assert job.progress["editions_updated"][0]["slug"] == "main"
            assert job.progress["editions_updated"][0]["action"] == "created"


@pytest.mark.asyncio
async def test_build_processing_stores_manifest_content_hash(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The completed row carries the server-computed manifest hash.

    The client's tarball digest (``_HASH`` on the pending row) is a
    transport check over gzip bytes and cannot match the copier's
    per-file manifest hash, so a completed build has to be re-stamped
    with the identity the server derives from the extracted files. The
    tarball is written with ``./``-prefixed member names, the layout the
    client's ``arcname="."`` produces, so this also exercises the
    normalization end to end.
    """
    logger = _logger()
    mock_store = MockObjectStore()

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-content-hash",
        )

    files = {
        "./index.html": b"<html>hello</html>",
        "./_static/app.css": b"body { margin: 0; }",
    }
    expected_hash = hash_manifest_pairs(
        (name, hashlib.sha256(data).hexdigest())
        for name, data in files.items()
    )
    await mock_store.upload_object(
        key=build.staging_key,
        data=_make_tarball(files),
        content_type="application/gzip",
    )

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-content-hash",
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    with capture_logs() as captured:
        result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()
    assert result == "completed"

    async for session in db_session_dependency():
        async with session.begin():
            build_store = BuildStore(session=session, logger=_logger())
            updated_build = await build_store.get_by_id(build.id)
            assert updated_build is not None
            assert updated_build.status == BuildStatus.completed
            assert updated_build.content_hash == expected_hash
            assert updated_build.content_hash != _HASH

    # The hash is reported alongside the counts it was derived from, so
    # a triager reading the upload log can match a build to its content
    # without a database lookup.
    uploads = [
        event for event in captured if event["event"] == "Upload complete"
    ]
    assert len(uploads) == 1
    assert uploads[0]["content_hash"] == expected_hash


@pytest.mark.asyncio
async def test_build_processing_empty_tarball_stores_empty_manifest_hash(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A tarball with no files completes with ``EMPTY_MANIFEST_HASH``.

    Keeper-sync's copier already reports that constant for an empty
    source prefix, so agreeing here keeps the convergence property
    honest for empty content instead of leaving two builds that hold
    nothing looking like different content.
    """
    logger = _logger()
    mock_store = MockObjectStore()

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-empty-tarball",
        )

    await mock_store.upload_object(
        key=build.staging_key,
        data=_make_tarball({}),
        content_type="application/gzip",
    )

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-empty-tarball",
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()
    assert result == "completed"

    async for session in db_session_dependency():
        async with session.begin():
            build_store = BuildStore(session=session, logger=_logger())
            updated_build = await build_store.get_by_id(build.id)
            assert updated_build is not None
            assert updated_build.status == BuildStatus.completed
            assert updated_build.object_count == 0
            assert updated_build.content_hash == EMPTY_MANIFEST_HASH


@pytest.mark.asyncio
async def test_build_processing_publishes_build_processed(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A processed build emits one ``build_processed`` metric event."""
    logger = _logger()
    mock_store = MockObjectStore()
    _manager, events = await build_event_manager(Configuration())

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-metrics",
        )

    file_body = b"<html>hello</html>"
    tarball = _make_tarball({"index.html": file_body})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-metrics",
        events=events,
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()
    assert result == "completed"

    publisher = events.build_processed
    assert isinstance(publisher, MockEventPublisher)
    assert len(publisher.published) == 1
    event = publisher.published[0]
    assert event.organization == org.slug
    assert event.project == project.slug
    assert event.success is True
    assert event.object_count == 1
    assert event.total_size_bytes == len(file_body)
    assert event.editions_updated == 1
    assert event.editions_skipped == 0
    assert event.stale_skipped is False
    assert event.elapsed >= timedelta(0)
    # Nothing in the tarball was an excluded cache path (PRD #853).
    assert event.excluded_object_count == 0
    assert event.excluded_bytes == 0


#: The files of a Sphinx output tree that Docverse serves, as an old
#: client tarballs them: ``./``-prefixed, the layout ``arcname="."``
#: produces. ``sub/`` is a nested sub-site.
_SURVIVING_MEMBERS = {
    "./index.html": b"<html>hello</html>",
    "./_static/app.css": b"body { margin: 0; }",
    "./sub/index.html": b"<html>sub-site</html>",
}

#: The build caches an old client still put in the same tarball, which a
#: current client leaves out (PRD #853): Sphinx's ``.doctrees/`` pickles
#: and ``.buildinfo`` at the top level, and a nested sub-site's own
#: ``.doctrees/``.
_EXCLUDED_MEMBERS = {
    "./.doctrees/environment.pickle": b"pickle" * 64,
    "./.doctrees/index.doctree": b"doctree",
    "./.buildinfo": b"# Sphinx build info",
    "./sub/.doctrees/x": b"nested",
}


async def _process_staged_tarball(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    *,
    files: dict[str, bytes],
    job_id: str,
    events: DocverseEvents | None = None,
    store: MockObjectStore | None = None,
) -> tuple[Build, MockObjectStore, list[MutableMapping[str, Any]]]:
    """Stage ``files`` as a build's tarball and run ``build_processing``.

    Asserts the job completes, then returns the build row as the worker
    left it, the object store it wrote to (``store`` when given, a fresh
    ``MockObjectStore`` otherwise), and the log events captured while it
    ran.
    """
    logger = _logger()
    mock_store = store if store is not None else MockObjectStore()

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id=job_id,
        )

    await mock_store.upload_object(
        key=build.staging_key,
        data=_make_tarball(files),
        content_type="application/gzip",
    )
    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id=job_id,
        events=events,
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    with capture_logs() as captured:
        result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()
    assert result == "completed"

    async for session in db_session_dependency():
        async with session.begin():
            build_store = BuildStore(session=session, logger=_logger())
            processed = await build_store.get_by_id(build.id)
    assert processed is not None
    return processed, mock_store, captured


@pytest.mark.asyncio
async def test_build_processing_uploads_only_surviving_members(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Excluded cache members of an old client's tarball are not uploaded.

    The unpacker is the backstop for clients that predate the tarball
    filter (PRD #853): whatever the tarball carries, the build's prefix
    holds only what Docverse serves, nested sub-site caches included.
    """
    build, mock_store, _ = await _process_staged_tarball(
        db_session,
        monkeypatch,
        files={**_SURVIVING_MEMBERS, **_EXCLUDED_MEMBERS},
        job_id="test-arq-excluded-upload",
    )

    assert build.status == BuildStatus.completed
    # The staging tarball is gone too, so the store holds exactly the
    # surviving files under the build's prefix.
    assert set(mock_store.objects) == {
        f"{build.storage_prefix}{name.removeprefix('./')}"
        for name in _SURVIVING_MEMBERS
    }


@pytest.mark.asyncio
async def test_build_processing_inventory_counts_survivors_only(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The build's inventory leaves excluded members out of both counts.

    ``object_count`` and ``total_size_bytes`` describe what the build's
    prefix holds, which is what the inventory census and the project's
    ``total_build_bytes`` add up, so skipped caches must not inflate
    them.
    """
    build, _, _ = await _process_staged_tarball(
        db_session,
        monkeypatch,
        files={**_SURVIVING_MEMBERS, **_EXCLUDED_MEMBERS},
        job_id="test-arq-excluded-inventory",
    )

    assert build.object_count == len(_SURVIVING_MEMBERS)
    assert build.total_size_bytes == sum(
        len(data) for data in _SURVIVING_MEMBERS.values()
    )


@pytest.mark.asyncio
async def test_build_processing_hashes_survivors_only(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The manifest hash covers the surviving members only.

    So an old client's tarball and a current client's (which never
    carries the caches) of the same tree hash alike, and both converge
    with a keeper-synced copy, whose copier drops the same paths.
    """
    build, _, _ = await _process_staged_tarball(
        db_session,
        monkeypatch,
        files={**_SURVIVING_MEMBERS, **_EXCLUDED_MEMBERS},
        job_id="test-arq-excluded-hash",
    )

    assert build.content_hash == hash_manifest_pairs(
        (name.removeprefix("./"), hashlib.sha256(data).hexdigest())
        for name, data in _SURVIVING_MEMBERS.items()
    )


@pytest.mark.asyncio
async def test_build_processing_excluded_only_tarball_completes_empty(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A tarball holding nothing but caches completes as an empty build.

    The same outcome as a tarball with no files at all: a zero-object
    ``completed`` build carrying ``EMPTY_MANIFEST_HASH`` and the
    existing warning, rather than a failure.
    """
    build, mock_store, captured = await _process_staged_tarball(
        db_session,
        monkeypatch,
        files=_EXCLUDED_MEMBERS,
        job_id="test-arq-excluded-only",
    )

    assert build.status == BuildStatus.completed
    assert build.object_count == 0
    assert build.total_size_bytes == 0
    assert build.content_hash == EMPTY_MANIFEST_HASH
    assert mock_store.objects == {}
    warnings = [
        event
        for event in captured
        if event["event"] == "Tarball contained no extractable files"
    ]
    assert len(warnings) == 1
    assert warnings[0]["log_level"] == "warning"


@pytest.mark.asyncio
async def test_build_processing_reports_excluded_members(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The upload log line and ``build_processed`` count what was skipped.

    Both carry the number of excluded members and their bytes (the tar
    headers' sizes, since they are never read), so an operator can see
    which builds still arrive from a client that ships its caches.
    """
    _manager, events = await build_event_manager(Configuration())
    excluded_bytes = sum(len(data) for data in _EXCLUDED_MEMBERS.values())

    _, _, captured = await _process_staged_tarball(
        db_session,
        monkeypatch,
        files={**_SURVIVING_MEMBERS, **_EXCLUDED_MEMBERS},
        job_id="test-arq-excluded-report",
        events=events,
    )

    uploads = [
        event for event in captured if event["event"] == "Upload complete"
    ]
    assert len(uploads) == 1
    assert uploads[0]["excluded_object_count"] == len(_EXCLUDED_MEMBERS)
    assert uploads[0]["excluded_bytes"] == excluded_bytes

    publisher = events.build_processed
    assert isinstance(publisher, MockEventPublisher)
    assert len(publisher.published) == 1
    event = publisher.published[0]
    assert event.object_count == len(_SURVIVING_MEMBERS)
    assert event.excluded_object_count == len(_EXCLUDED_MEMBERS)
    assert event.excluded_bytes == excluded_bytes


@pytest.mark.asyncio
async def test_build_processing_uploads_on_the_copy_transport(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Build processing PUTs over the copy client, one limiter slot each.

    A pipelines daily's first 50 presigned PUTs all timed out connecting
    to R2 over the shared client (#877). The job now uploads through the
    store the keeper-sync copier uses: every PUT goes over the worker's
    copy client and holds a slot of its process-wide upload limiter, so
    a single-slot limiter holds the whole build to one PUT at a time even
    though the job alone would run them all together. The org resolves a
    real ``S3ObjectStore``; only its aiobotocore download and delete of
    the staging tarball are served from memory.
    """
    logger = _logger()
    job_id = "test-arq-copy-transport"
    files = {
        "index.html": b"<html>index</html>",
        "a/page.html": b"<html>a</html>",
        "b/page.html": b"<html>b</html>",
    }
    puts: list[str] = []
    in_flight = 0
    peak = 0

    async def handler(request: httpx2.Request) -> httpx2.Response:
        nonlocal in_flight, peak
        if request.method == "PUT":
            puts.append(request.url.path)
            in_flight += 1
            peak = max(peak, in_flight)
            await asyncio.sleep(0.01)
            in_flight -= 1
        return httpx2.Response(200)

    copy_http_client = httpx2.AsyncClient(
        transport=httpx2.MockTransport(handler)
    )
    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        copy_http_client=copy_http_client,
        keeper_sync_upload_limiter=asyncio.Semaphore(1),
        job_id=job_id,
    )
    factory = ctx["factory_builder"](session=db_session, logger=logger)
    org_id = await seed_minio_service(db_session, factory)
    async with db_session.begin():
        await db_session.execute(
            update(SqlOrganization)
            .where(SqlOrganization.id == org_id)
            .values(publishing_store_label="minio")
        )
        org = await OrganizationStore(
            session=db_session, logger=logger
        ).get_by_id(org_id)
        assert org is not None
        project = await ProjectStore(session=db_session, logger=logger).create(
            org_id=org_id,
            data=ProjectCreate(
                slug="worker-test-proj",
                title="Worker Test Project",
                source_url="https://example.com/example/repo",
            ),
        )
        build = await _create_build_in_processing(db_session, project.id)
        await QueueJobStore(session=db_session, logger=logger).create(
            kind=JobKind.build_processing,
            org_id=org_id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id=job_id,
        )

    staged = {build.staging_key: _make_tarball(files)}

    async def _download(
        self: S3ObjectStore, *, key: str, fileobj: IO[bytes]
    ) -> int:
        return fileobj.write(staged[key])

    async def _delete(self: S3ObjectStore, *, key: str) -> None:
        del staged[key]

    monkeypatch.setattr(S3ObjectStore, "download_object_to_file", _download)
    monkeypatch.setattr(S3ObjectStore, "delete_object", _delete)
    payload: dict[str, Any] = {
        "org_id": org_id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()
    await copy_http_client.aclose()

    assert result == "completed"
    assert sorted(puts) == sorted(
        f"/docs/{build.storage_prefix}{name}" for name in files
    )
    assert peak == 1


class _PeakTrackingStore(MockObjectStore):
    """``MockObjectStore`` that records its most concurrent uploads.

    Each upload stays in flight across a real ``await``, so uploads the
    caller did not hold back pile up in :attr:`peak`. Like the
    aiobotocore fallback, it takes no slot of the worker's upload
    limiter, so only the caller's own fan-out bounds it.
    """

    def __init__(self) -> None:
        super().__init__()
        self._in_flight = 0
        self.peak = 0

    async def upload_object(
        self, *, key: str, data: bytes, content_type: str
    ) -> int:
        """Store the object, counting it in flight while it is."""
        self._in_flight += 1
        self.peak = max(self.peak, self._in_flight)
        try:
            await asyncio.sleep(0.01)
            return await super().upload_object(
                key=key, data=data, content_type=content_type
            )
        finally:
            self._in_flight -= 1


@pytest.mark.asyncio
async def test_build_processing_fans_out_to_the_upload_cap(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The job's own upload fan-out is ``keeper_sync_upload_concurrency``.

    The limiter only bounds presigned PUTs, so the job keeps a bound of
    its own for a store that does not take a slot, the aiobotocore
    fallback among them. It is the shared cap rather than a private one,
    so no store this job writes to sees more uploads at once than a
    worker's presigned PUTs are allowed.
    """
    monkeypatch.setattr(runtime_config, "keeper_sync_upload_concurrency", 2)
    store = _PeakTrackingStore()

    build, _, _ = await _process_staged_tarball(
        db_session,
        monkeypatch,
        files={f"page-{index}.html": b"<html></html>" for index in range(6)},
        job_id="test-arq-upload-fan-out",
        store=store,
    )

    assert build.object_count == 6
    assert store.peak == 2


class _MemberWindow:
    """Counts tarball members whose bytes are in memory at once.

    A member enters the window when the worker opens it out of the
    tarball (:func:`_count_member_reads`) and leaves once its upload has
    landed (:class:`_WindowedStore`): between the two its bytes are
    live in the worker, whether queued for an upload slot or in flight.
    """

    def __init__(self) -> None:
        self.live = 0
        self.peak = 0
        self.opened = 0

    def enter(self) -> None:
        """Count one member's bytes as read out of the tarball."""
        self.opened += 1
        self.live += 1
        self.peak = max(self.peak, self.live)

    def leave(self) -> None:
        """Count one member's bytes as uploaded and dropped."""
        self.live -= 1


def _count_member_reads(
    monkeypatch: pytest.MonkeyPatch, window: _MemberWindow
) -> None:
    """Enter every member the worker opens out of a tarball in ``window``."""
    extractfile = tarfile.TarFile.extractfile

    def _extractfile(
        self: tarfile.TarFile, member: str | tarfile.TarInfo
    ) -> IO[bytes] | None:
        window.enter()
        return extractfile(self, member)

    monkeypatch.setattr(tarfile.TarFile, "extractfile", _extractfile)


class _WindowedStore(MockObjectStore):
    """``MockObjectStore`` that drops each uploaded member from a window.

    Every upload stays in flight across a real ``await``, so a worker
    that reads ahead of its uploads has time to. The test's own staging
    upload, under ``__staging/``, is not a member and is not counted.
    """

    def __init__(self, window: _MemberWindow) -> None:
        super().__init__()
        self._window = window

    async def upload_object(
        self, *, key: str, data: bytes, content_type: str
    ) -> int:
        """Store the object, then let its member leave the window."""
        if key.startswith("__staging/"):
            return await super().upload_object(
                key=key, data=data, content_type=content_type
            )
        await asyncio.sleep(0.001)
        attempts = await super().upload_object(
            key=key, data=data, content_type=content_type
        )
        self._window.leave()
        return attempts


@pytest.mark.asyncio
async def test_build_processing_holds_one_upload_window_of_members(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """At most ``keeper_sync_upload_concurrency`` members are in memory.

    A pipelines weekly (8,598 files, 390 MB) OOM-killed the worker at
    1Gi because the job read every member into memory before its first
    upload began (#878). The worker now takes an upload slot before it
    reads a member's bytes and uploads each member as soon as it is
    read, so a tarball many times the window never has more than the
    window's worth of members live at once — and the build's inventory
    and manifest hash come out exactly as when every member was read up
    front.
    """
    cap = 3
    monkeypatch.setattr(runtime_config, "keeper_sync_upload_concurrency", cap)
    files = {
        f"./dir-{index % 4}/page-{index:02d}.html": (
            f"<html>{index}</html>".encode() * (index + 1)
        )
        for index in range(cap * 8)
    }
    window = _MemberWindow()
    _count_member_reads(monkeypatch, window)

    build, store, _ = await _process_staged_tarball(
        db_session,
        monkeypatch,
        files=files,
        job_id="test-arq-upload-window",
        store=_WindowedStore(window),
    )

    assert build.status == BuildStatus.completed
    assert build.object_count == len(files)
    assert build.total_size_bytes == sum(len(data) for data in files.values())
    assert build.content_hash == hash_manifest_pairs(
        (name, hashlib.sha256(data).hexdigest())
        for name, data in files.items()
    )
    assert {
        key.removeprefix(build.storage_prefix): stored.data
        for key, stored in store.objects.items()
    } == {name.removeprefix("./"): data for name, data in files.items()}
    assert window.opened == len(files)
    assert window.live == 0
    assert window.peak == cap


def _record_temporary_files(
    monkeypatch: pytest.MonkeyPatch, directory: Path
) -> list[IO[bytes]]:
    """Put :mod:`tempfile`'s files in ``directory`` and record them.

    Returns the list every ``tempfile.TemporaryFile`` the worker opens
    from here on is appended to, still open or not.
    """
    monkeypatch.setattr(tempfile, "tempdir", str(directory))
    opened: list[IO[bytes]] = []
    temporary_file = tempfile.TemporaryFile

    def _recording_temporary_file(*args: Any, **kwargs: Any) -> IO[bytes]:
        file: IO[bytes] = temporary_file(*args, **kwargs)
        opened.append(file)
        return file

    monkeypatch.setattr(tempfile, "TemporaryFile", _recording_temporary_file)
    return opened


class _SpoolWatchingStore(MockObjectStore):
    """``MockObjectStore`` that checks the spooled tarball mid-upload.

    Each member upload records whether every temporary file the worker
    opened is still open, then lands, fails or hangs until cancelled,
    per ``outcome``. The test's own staging upload passes straight
    through.
    """

    def __init__(self, opened: list[IO[bytes]], outcome: str) -> None:
        super().__init__()
        self._opened = opened
        self._outcome = outcome
        self.spool_open_during_upload: list[bool] = []
        self.hang = HangUntilCancelled()

    async def upload_object(
        self, *, key: str, data: bytes, content_type: str
    ) -> int:
        """Note the spool's state, then land, fail or hang."""
        if not key.startswith("__staging/"):
            self.spool_open_during_upload.append(
                bool(self._opened)
                and not any(file.closed for file in self._opened)
            )
            if self._outcome == "failed":
                msg = "Object store went away"
                raise RuntimeError(msg)
            if self._outcome == "cancelled":
                await self.hang()
        return await super().upload_object(
            key=key, data=data, content_type=content_type
        )


@pytest.mark.parametrize("outcome", ["completed", "failed", "cancelled"])
@pytest.mark.asyncio
async def test_build_processing_removes_the_spooled_tarball(
    *,
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    outcome: str,
) -> None:
    """The tarball's temporary file goes, however the job ends (#878).

    The staging tarball is spooled to a temporary file in the worker's
    ephemeral storage rather than held in memory, so a file left behind
    by a failed or cancelled job would fill the pod's disk instead. The
    file is open while members upload and closed — which removes it —
    once the job has completed, failed on an upload error, or been
    cancelled mid-upload as arq's timeout would.
    """
    job_id = f"test-arq-spool-{outcome}"
    opened = _record_temporary_files(monkeypatch, tmp_path)
    store = _SpoolWatchingStore(opened, outcome)
    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(db_session, project.id)
        await QueueJobStore(session=db_session, logger=_logger()).create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id=job_id,
        )
    await store.upload_object(
        key=build.staging_key,
        data=_make_tarball({"index.html": b"<html>spooled</html>"}),
        content_type="application/gzip",
    )
    monkeypatch.setattr(
        Factory, "create_objectstore_for_org", _mock_create_objectstore(store)
    )
    ctx = make_worker_ctx(http_client=httpx2.AsyncClient(), job_id=job_id)
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    task = asyncio.create_task(build_processing(ctx, payload))
    if outcome == "cancelled":
        await cancel_when_reached(task, store.hang.reached)
    else:
        assert await task == outcome
    await ctx["http_client"].aclose()

    assert store.spool_open_during_upload == [True]
    assert len(opened) == 1
    assert opened[0].closed
    assert list(tmp_path.iterdir()) == []


class _FirstUploadFailsStore(MockObjectStore):
    """``MockObjectStore`` whose first member upload fails.

    Every later member upload hangs until it is cancelled, and counts
    the cancellation, so a test can tell an upload torn down with the
    job from one orphaned to run on after it. The test's own staging
    upload passes straight through.
    """

    def __init__(self) -> None:
        super().__init__()
        self.attempted: list[str] = []
        self.cancelled = 0

    async def upload_object(
        self, *, key: str, data: bytes, content_type: str
    ) -> int:
        """Fail the first member, hang every later one until cancelled."""
        if key.startswith("__staging/"):
            return await super().upload_object(
                key=key, data=data, content_type=content_type
            )
        self.attempted.append(key)
        if len(self.attempted) == 1:
            # Long enough for the rest of the window to start uploading.
            await asyncio.sleep(0.01)
            msg = "Object store went away"
            raise RuntimeError(msg)
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.cancelled += 1
            raise
        msg = "unreachable: the upload hangs until it is cancelled"
        raise AssertionError(msg)


@pytest.mark.asyncio
async def test_build_processing_upload_error_stops_the_unpack(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The first failed upload stops the unpack and its other uploads.

    ``asyncio.gather`` raised the first error but left every other
    upload running, orphaned, after the job had already failed. Now the
    worker reads no further into the tarball, cancels the uploads still
    in flight, and reports the store's own error rather than an
    exception group, so Sentry sees the fault itself.
    """
    cap = 2
    monkeypatch.setattr(runtime_config, "keeper_sync_upload_concurrency", cap)
    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)
    job_id = "test-arq-upload-stops"
    store = _FirstUploadFailsStore()
    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(db_session, project.id)
        await QueueJobStore(session=db_session, logger=_logger()).create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id=job_id,
        )
    files = {f"page-{index:02d}.html": b"<html></html>" for index in range(20)}
    await store.upload_object(
        key=build.staging_key,
        data=_make_tarball(files),
        content_type="application/gzip",
    )
    monkeypatch.setattr(
        Factory, "create_objectstore_for_org", _mock_create_objectstore(store)
    )
    ctx = make_worker_ctx(http_client=httpx2.AsyncClient(), job_id=job_id)
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "failed"
    assert len(captured) == 1
    assert isinstance(captured[0], RuntimeError)
    assert str(captured[0]) == "Object store went away"
    assert 1 < len(store.attempted) <= cap
    assert store.cancelled == len(store.attempted) - 1


@pytest.mark.asyncio
async def test_build_processing_uses_stored_storage_prefix(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Build processing uploads files under build.storage_prefix."""
    logger = _logger()
    mock_store = MockObjectStore()

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-prefix",
        )

    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-prefix",
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()
    assert result == "completed"

    # Verify the uploaded key uses storage_prefix from the build
    expected_key = f"{build.storage_prefix}index.html"
    assert expected_key in mock_store.objects


@pytest.mark.asyncio
async def test_build_processing_edition_failure_no_build_fail(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Edition tracking failure gives completed_with_errors,
    not failed.
    """
    logger = _logger()
    mock_store = MockObjectStore()

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-job-2",
        )

    # Stage a tarball
    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    # Monkeypatch edition tracking to raise an exception
    async def _broken_track(
        self: EditionTrackingService,
        build: Any,
    ) -> None:
        msg = "Simulated edition tracking failure"
        raise RuntimeError(msg)

    monkeypatch.setattr(EditionTrackingService, "track_build", _broken_track)

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-job-2",
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    # Build still completes successfully
    assert result == "completed"

    async for session in db_session_dependency():
        async with session.begin():
            build_store = BuildStore(session=session, logger=_logger())
            updated_build = await build_store.get_by_id(build.id)
            assert updated_build is not None
            assert updated_build.status == BuildStatus.completed

            # Queue job should be completed_with_errors
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get_by_backend_job_id("test-arq-job-2")
            assert job is not None
            assert job.status == JobStatus.completed_with_errors
            assert job.progress is not None
            assert job.progress.get("edition_tracking_error") is True


@pytest.mark.asyncio
async def test_build_processing_enqueues_publish_edition(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Build processing spawns a publish_edition child job per updated edition.

    Asserts the enqueued arq job payload, the child QueueJob row, the parent
    progress ``publish_jobs`` mapping, and ``publish_status = "pending"`` on
    the affected edition and history entry.
    """
    logger = _logger()
    mock_store = MockObjectStore()
    mock_arq = MockArqQueue(default_queue_name=_config.arq_queue_name)

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-publish-1",
        )

    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        arq_queue=mock_arq,
        job_id="test-arq-publish-1",
    )
    build_public_id = serialize_base32_id(build.public_id)
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": build_public_id,
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()
    assert result == "completed"

    # Inspect enqueued arq jobs for publish_edition. They must land under
    # the configured queue name (not arq's default "arq:queue"), so that
    # the worker listening on ``config.arq_queue_name`` actually picks
    # them up.
    assert "arq:queue" not in queue_names(mock_arq)
    publish_arq_jobs = get_jobs_by_name(
        mock_arq, "publish_edition", queue_name=_config.arq_queue_name
    )
    assert len(publish_arq_jobs) == 1
    assert publish_arq_jobs[0].queue_name == _config.arq_queue_name
    pj_payload = publish_arq_jobs[0].kwargs["payload"]
    assert pj_payload["org_id"] == org.id
    assert pj_payload["project_slug"] == project.slug
    assert pj_payload["edition_slug"] == "main"
    assert pj_payload["build_id"] == build.id
    assert pj_payload["build_public_id"] == build_public_id
    assert "edition_id" in pj_payload
    assert "queue_job_id" in pj_payload
    # A client upload has no LTD rebuild behind it, so no ``ltd_lag``.
    assert "ltd_date_rebuilt" not in pj_payload

    async for session in db_session_dependency():
        async with session.begin():
            edition_store = EditionStore(session=session, logger=_logger())
            edition = await edition_store.get_by_slug(
                project_id=project.id, slug="main"
            )
            assert edition is not None
            assert edition.publish_status == PublishStatus.pending
            assert pj_payload["edition_id"] == edition.id

            history_store = EditionBuildHistoryStore(
                session=session, logger=_logger()
            )
            history = await history_store.get_by_edition_and_build(
                edition_id=edition.id, build_id=build.id
            )
            assert history is not None
            assert history.publish_status == PublishStatus.pending

            qjs = QueueJobStore(session=session, logger=_logger())
            child = await qjs.get(pj_payload["queue_job_id"])
            assert child is not None
            assert child.kind == JobKind.publish_edition
            assert child.edition_id == edition.id
            assert child.build_id == build.id
            assert child.org_id == org.id
            assert child.project_id == project.id
            assert child.backend_job_id == publish_arq_jobs[0].id

            parent = await qjs.get_by_backend_job_id("test-arq-publish-1")
            assert parent is not None
            assert parent.progress is not None
            publish_jobs_progress = parent.progress.get("publish_jobs")
            assert publish_jobs_progress is not None
            assert len(publish_jobs_progress) == 1
            entry = publish_jobs_progress[0]
            assert entry["edition_slug"] == "main"
            assert entry["publish_queue_job_public_id"] == serialize_base32_id(
                child.public_id
            )


@pytest.mark.asyncio
async def test_build_processing_embeds_hateoas_urls(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Progress entries carry HATEOAS ``edition_url`` / ``job_url``.

    The autouse ``mock_discovery`` fixture registers the ``docverse``
    internal service, so the worker resolves the API base from Repertoire
    and embeds an absolute edition link on each ``editions_updated`` entry
    and an absolute job link on each ``publish_jobs`` entry.
    """
    logger = _logger()
    mock_store = MockObjectStore()

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-hateoas",
        )

    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-hateoas",
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()
    assert result == "completed"

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            parent = await qjs.get_by_backend_job_id("test-arq-hateoas")
            assert parent is not None
            assert parent.progress is not None

            updated = parent.progress["editions_updated"][0]
            assert updated["slug"] == "main"
            assert updated["edition_url"] == edition_url(
                _DISCOVERY_BASE,
                org=org.slug,
                project=project.slug,
                edition="main",
            )

            entry = parent.progress["publish_jobs"][0]
            child_public_id = entry["publish_queue_job_public_id"]
            assert entry["job_url"] == job_url(
                _DISCOVERY_BASE, org=org.slug, job=child_public_id
            )


@pytest.mark.asyncio
async def test_build_processing_omits_urls_when_docverse_unregistered(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    mock_discovery: respx.Router,
) -> None:
    """No Docverse Repertoire registration => URL fields omitted, no fail.

    The build still completes and the existing slug/ID fields remain; only
    the HATEOAS ``edition_url`` / ``job_url`` links are dropped.
    """
    # Re-register discovery with no internal ``docverse`` service so the
    # worker's ``url_for_internal("docverse")`` resolves to ``None``.
    mock_discovery.reset()
    register_mock_discovery(mock_discovery, {"services": {"internal": {}}})

    logger = _logger()
    mock_store = MockObjectStore()

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-nourl",
        )

    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-nourl",
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()
    assert result == "completed"

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            parent = await qjs.get_by_backend_job_id("test-arq-nourl")
            assert parent is not None
            assert parent.status == JobStatus.completed
            assert parent.progress is not None

            updated = parent.progress["editions_updated"][0]
            assert updated["slug"] == "main"
            assert "edition_url" not in updated

            entry = parent.progress["publish_jobs"][0]
            assert "publish_queue_job_public_id" in entry
            assert "job_url" not in entry


@pytest.mark.asyncio
async def test_build_processing_skips_url_resolution_when_no_updates(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No updated editions => no Repertoire discovery call; build completes.

    A project ignore rule suppresses edition tracking for the build's git
    ref, so ``tracking_result.updated`` is empty. ``_finalize_success`` must
    not resolve the Docverse API base URL in that case — sparing the
    discovery round-trip and the "unregistered" warning when there is no
    edition link to embed — while the build still completes.
    """
    logger = _logger()
    mock_store = MockObjectStore()

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        # Ignore the build's git ref so edition tracking yields no updates.
        await db_session.execute(
            update(SqlProject)
            .where(SqlProject.id == project.id)
            .values(slug_rewrite_rules=[{"type": "ignore", "glob": "main"}])
        )
        await db_session.flush()
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-noupdate",
        )

    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    # Spy on Repertoire discovery: resolving the Docverse API base must not
    # happen when there are no updated editions to link.
    discovery_services: list[str] = []
    real_url_for_internal = DiscoveryClient.url_for_internal

    async def _spy_url_for_internal(
        self: DiscoveryClient,
        service: str,
        *,
        version: str | None = None,
    ) -> str | None:
        discovery_services.append(service)
        return await real_url_for_internal(self, service, version=version)

    monkeypatch.setattr(
        DiscoveryClient, "url_for_internal", _spy_url_for_internal
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-noupdate",
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()
    assert result == "completed"

    # No Docverse discovery lookup happened: nothing was updated, so no
    # HATEOAS link needed resolving (and no "unregistered" warning fired).
    assert "docverse" not in discovery_services

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            parent = await qjs.get_by_backend_job_id("test-arq-noupdate")
            assert parent is not None
            assert parent.status == JobStatus.completed
            assert parent.progress is not None
            # Tracking ran and succeeded but matched nothing to update.
            assert parent.progress.get("editions_updated") == []


@pytest.mark.asyncio
async def test_build_processing_skips_stale_build(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A superseded build skips before any object-store interaction.

    Two builds exist for the same ``(project, git_ref)``. The older
    build is dispatched after the newer one. The stale-build guard
    inside the BUILD_PROCESSING lock detects that the incoming
    ``build_id`` is not the max for the ``(project_id, git_ref)``
    pair, marks the parent ``QueueJob`` ``completed`` with
    ``progress["stale_skipped"] = True`` and the latest id, and
    returns without invoking any uploads or touching edition state.

    This is the *started*-then-stale skip: the row was picked up
    normally, so it keeps reporting a stale-skipped success metric (the
    contrast case for the reaped skip below).
    """
    logger = _logger()
    mock_store = MockObjectStore()
    _manager, events = await build_event_manager(Configuration())

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        older_build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        newer_build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        # Pre-create the edition with no current_build so we can later
        # assert the pointer was never moved by the stale dispatch.
        edition_store = EditionStore(session=db_session, logger=logger)
        await edition_store.create(
            project_id=project.id,
            data=EditionCreate(
                slug="main",
                title="Main",
                kind=EditionKind.draft,
                tracking_mode=TrackingMode.git_ref,
                tracking_params={"git_ref": "main"},
            ),
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=older_build.id,
            backend_job_id="test-arq-stale",
        )

    # Intentionally do NOT stage a tarball: the stale-build guard
    # must short-circuit before any download or upload is attempted.

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-stale",
        events=events,
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": older_build.id,
        "build_public_id": serialize_base32_id(older_build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"

    # The run is reported as a stale-skipped success.
    publisher = events.build_processed
    assert isinstance(publisher, MockEventPublisher)
    assert len(publisher.published) == 1
    assert publisher.published[0].success is True
    assert publisher.published[0].stale_skipped is True
    # Nothing was unpacked, so there is no exclusion count either.
    assert publisher.published[0].excluded_object_count is None
    assert publisher.published[0].excluded_bytes is None

    # No uploads or downloads occurred — the mock store stayed empty.
    assert mock_store.objects == {}

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get_by_backend_job_id("test-arq-stale")
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.progress is not None
            assert job.progress.get("stale_skipped") is True
            assert job.progress.get("latest_build_id") == newer_build.id

            # The pre-created edition's pointer must be untouched.
            edition_store = EditionStore(session=session, logger=_logger())
            edition = await edition_store.get_by_slug(
                project_id=project.id, slug="main"
            )
            assert edition is not None
            assert edition.current_build_id is None

            # The stale-skip path transitions the build in the same
            # transaction that completes its queue job, so the row lands
            # on the terminal ``superseded`` rather than being stranded
            # in ``processing`` with no worker on it (#575).
            build_store = BuildStore(session=session, logger=_logger())
            refreshed_older = await build_store.get_by_id(older_build.id)
            assert refreshed_older is not None
            assert refreshed_older.status == BuildStatus.superseded
            assert refreshed_older.date_completed is not None


#: Backend job ids :func:`_stage_two_builds_on_main` queues its builds on.
_OLDER_JOB = "test-arq-scope-older"
_NEWER_JOB = "test-arq-scope-newer"


async def _stage_two_builds_on_main(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    *,
    older_alternate: str | None,
    newer_alternate: str | None,
) -> tuple[Any, Any, Build, Build]:
    """Stage an older and a newer processing build on ``main``.

    Each build gets its own queued job (``_OLDER_JOB`` and
    ``_NEWER_JOB``) and a staged one-page tarball in a shared mock
    store, so either can be run with :func:`_run_build_job` in any
    order. Returns the org, the project, and the two builds.
    """
    mock_store = MockObjectStore()
    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        older = await _create_build_in_processing(
            db_session, project.id, alternate_name=older_alternate
        )
        newer = await _create_build_in_processing(
            db_session, project.id, alternate_name=newer_alternate
        )
        queue_job_store = QueueJobStore(session=db_session, logger=_logger())
        for build, job_id in ((older, _OLDER_JOB), (newer, _NEWER_JOB)):
            await queue_job_store.create(
                kind=JobKind.build_processing,
                org_id=org.id,
                project_id=project.id,
                build_id=build.id,
                backend_job_id=job_id,
            )

    for build in (older, newer):
        await mock_store.upload_object(
            key=build.staging_key,
            data=_make_tarball({"index.html": b"<html>hello</html>"}),
            content_type="application/gzip",
        )
    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )
    return org, project, older, newer


async def _process_build_job(
    *, org: Any, project: Any, build: Build, job_id: str
) -> str:
    """Run ``build_processing`` for ``build`` on its queued job.

    Returns the arq result. Captures no logs, so concurrent runs can
    share the global structlog configuration.
    """
    ctx = make_worker_ctx(http_client=httpx2.AsyncClient(), job_id=job_id)
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }
    try:
        return await build_processing(ctx, payload)
    finally:
        await ctx["http_client"].aclose()


async def _run_build_job(
    *, org: Any, project: Any, build: Build, job_id: str
) -> tuple[str, list[MutableMapping[str, Any]]]:
    """Run ``build_processing`` for ``build`` on its queued job.

    Returns the arq result and the log events captured while it ran.
    """
    with capture_logs() as captured:
        result = await _process_build_job(
            org=org, project=project, build=build, job_id=job_id
        )
    return result, captured


@pytest.mark.parametrize(
    ("older_alternate", "newer_alternate"),
    [
        ("usdf-dev", "idf-int"),
        (None, "idf-int"),
        ("usdf-dev", None),
    ],
)
@pytest.mark.asyncio
async def test_build_processing_other_alternate_name_does_not_supersede(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    older_alternate: str | None,
    newer_alternate: str | None,
) -> None:
    """Builds of one ref under different alternate names both publish.

    Each alternate name — and the absence of one — is its own
    supersession scope, because each is tracked by its own ``git_ref``
    or ``alternate_git_ref`` edition. The older build is run first,
    while the newer one in the other scope is already on the ref: the
    ref-wide guard took that newer id as a supersession and retired the
    older build unpublished, which is how six of rsp.lsst.io's eight
    parallel environment uploads ended ``superseded``. Now both
    complete, and each edition points at the build of its own scope.
    """
    org, project, older, newer = await _stage_two_builds_on_main(
        db_session,
        monkeypatch,
        older_alternate=older_alternate,
        newer_alternate=newer_alternate,
    )

    for build, job_id in ((older, _OLDER_JOB), (newer, _NEWER_JOB)):
        result, _ = await _run_build_job(
            org=org, project=project, build=build, job_id=job_id
        )
        assert result == "completed"

    async for session in db_session_dependency():
        async with session.begin():
            build_store = BuildStore(session=session, logger=_logger())
            edition_store = EditionStore(session=session, logger=_logger())
            for build, alternate in (
                (older, older_alternate),
                (newer, newer_alternate),
            ):
                processed = await build_store.get_by_id(build.id)
                assert processed is not None
                assert processed.status == BuildStatus.completed
                slug = "main" if alternate is None else f"{alternate}--main"
                edition = await edition_store.get_by_slug(
                    project_id=project.id, slug=slug
                )
                assert edition is not None
                assert edition.current_build_id == build.id
        break


@pytest.mark.asyncio
async def test_build_processing_same_alternate_name_supersedes(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An older build is still stale behind a newer one of its own scope.

    Scoping supersession by alternate name narrows it; it does not turn
    it off. Two builds of ``main`` under the same alternate name are in
    one scope, so the older one, run after the newer exists, is retired
    as ``superseded`` with ``stale_skipped`` progress and publishes
    nothing.
    """
    org, project, older, newer = await _stage_two_builds_on_main(
        db_session,
        monkeypatch,
        older_alternate="usdf-dev",
        newer_alternate="usdf-dev",
    )

    result, _ = await _run_build_job(
        org=org, project=project, build=older, job_id=_OLDER_JOB
    )
    assert result == "completed"

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get_by_backend_job_id(_OLDER_JOB)
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.progress is not None
            assert job.progress.get("stale_skipped") is True
            assert job.progress.get("latest_build_id") == newer.id

            build_store = BuildStore(session=session, logger=_logger())
            skipped = await build_store.get_by_id(older.id)
            assert skipped is not None
            assert skipped.status == BuildStatus.superseded

            edition_store = EditionStore(session=session, logger=_logger())
            edition = await edition_store.get_by_slug(
                project_id=project.id, slug="usdf-dev--main"
            )
            assert edition is None
        break


@pytest.mark.asyncio
async def test_build_processing_stale_skip_logs_alternate_name(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The stale-skip log line names the scope the build was skipped in.

    With supersession scoped by alternate name, the ref alone no longer
    says which newer build took over, so an operator reading the log
    needs the alternate name to tell the variants of one ref apart.
    """
    org, project, older, _newer = await _stage_two_builds_on_main(
        db_session,
        monkeypatch,
        older_alternate="usdf-dev",
        newer_alternate="usdf-dev",
    )

    _, captured = await _run_build_job(
        org=org, project=project, build=older, job_id=_OLDER_JOB
    )

    skips = [
        event for event in captured if event["event"] == "Stale build skipped"
    ]
    assert len(skips) == 1
    assert skips[0]["alternate_name"] == "usdf-dev"


@pytest.mark.parametrize("alternate_name", [None, "usdf-dev"])
@pytest.mark.asyncio
async def test_build_processing_locks_the_build_alternate_name_scope(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    alternate_name: str | None,
) -> None:
    """The job takes the BUILD_PROCESSING key of its build's own scope.

    A build with an alternate name locks ``(project, git_ref,
    alternate_name)``, the scope the stale guard decides supersession
    in. A build with no alternate name takes the key it always took, so
    old and new workers still contend on one lock for it during a
    rolling deploy. The build under test is the newer of two on
    ``main``; the older one, under another alternate name, is never run.
    """
    org, project, _older, newer = await _stage_two_builds_on_main(
        db_session,
        monkeypatch,
        older_alternate="idf-int",
        newer_alternate=alternate_name,
    )
    events = install_recording_lock_service(monkeypatch)

    result = await _process_build_job(
        org=org, project=project, build=newer, job_id=_NEWER_JOB
    )
    assert result == "completed"

    bp_enters = [
        e
        for e in events
        if e.event == "enter"
        and e.lock_key.lock_class == LockClass.BUILD_PROCESSING
    ]
    assert len(bp_enters) == 1
    assert bp_enters[0].lock_key == LockKey.for_build_processing(
        org.id, project.id, "main", alternate_name=alternate_name
    )
    if alternate_name is None:
        assert bp_enters[0].lock_key.label == (
            f"build_processing(org={org.id},project={project.id},ref=main)"
        )


@pytest.mark.parametrize(
    ("older_alternate", "newer_alternate"),
    [
        ("usdf-dev", "idf-int"),
        (None, "idf-int"),
        ("usdf-dev", None),
    ],
)
@pytest.mark.asyncio
async def test_build_processing_other_alternate_names_run_in_parallel(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    older_alternate: str | None,
    newer_alternate: str | None,
) -> None:
    """Builds of one ref in different scopes do not wait on each other.

    The older build's job is parked inside its BUILD_PROCESSING lock,
    at the stale guard; the newer build's job, under another alternate
    name (or none), must run to completion while it is parked. With
    the ref-wide lock it queued behind the older job instead, so
    rsp.lsst.io's eight environment builds of ``main`` processed one at
    a time. Once released, the older job completes too.
    """
    org, project, older, newer = await _stage_two_builds_on_main(
        db_session,
        monkeypatch,
        older_alternate=older_alternate,
        newer_alternate=newer_alternate,
    )

    older_holds_lock = asyncio.Event()
    release_older = asyncio.Event()
    original_guard = _BUILD_PROCESSING_MODULE._guard_stale_build

    async def parked_guard(**kwargs: Any) -> Any:
        if kwargs["build_id"] == older.id:
            older_holds_lock.set()
            await release_older.wait()
        return await original_guard(**kwargs)

    monkeypatch.setattr(
        _BUILD_PROCESSING_MODULE, "_guard_stale_build", parked_guard
    )

    older_job = asyncio.create_task(
        _process_build_job(
            org=org, project=project, build=older, job_id=_OLDER_JOB
        )
    )
    try:
        await asyncio.wait_for(older_holds_lock.wait(), timeout=10.0)
        newer_job = asyncio.create_task(
            _process_build_job(
                org=org, project=project, build=newer, job_id=_NEWER_JOB
            )
        )
        done, _ = await asyncio.wait({newer_job}, timeout=15.0)
    finally:
        release_older.set()
    newer_ran_while_older_held_lock = newer_job in done
    older_result, newer_result = await asyncio.gather(older_job, newer_job)

    assert newer_ran_while_older_held_lock
    assert older_result == "completed"
    assert newer_result == "completed"

    async for session in db_session_dependency():
        async with session.begin():
            build_store = BuildStore(session=session, logger=_logger())
            for build in (older, newer):
                processed = await build_store.get_by_id(build.id)
                assert processed is not None
                assert processed.status == BuildStatus.completed
        break


def _retire_between_guard_and_skip(
    monkeypatch: pytest.MonkeyPatch,
    *,
    build_id: int,
    status: BuildStatus,
) -> None:
    """Retire a build in the window the stale guard leaves open.

    The guard's re-read is deliberately unlocked, and its transaction
    commits before ``_mark_stale_skipped`` opens the one that writes the
    skip — so anything retiring the build in between is invisible to the
    verdict but plainly visible to the write it gates. Hooking the last
    read of that transaction, the latest-live-id lookup, drops an
    independently committed retirement into exactly that window.
    """
    original = BuildStore.get_latest_build_id_for_ref

    async def patched(
        self: BuildStore,
        *,
        project_id: int,
        git_ref: str,
        alternate_name: str | None,
    ) -> int | None:
        latest = await original(
            self,
            project_id=project_id,
            git_ref=git_ref,
            alternate_name=alternate_name,
        )
        await _retire_build(build_id, status)
        return latest

    monkeypatch.setattr(BuildStore, "get_latest_build_id_for_ref", patched)


@pytest.mark.parametrize(
    ("retired_status", "expected_flags"),
    [
        (BuildStatus.cancelled, {"deleted_skipped": True}),
        (BuildStatus.failed, {}),
    ],
)
@pytest.mark.asyncio
async def test_build_processing_stale_build_retired_before_skip(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    retired_status: BuildStatus,
    expected_flags: dict[str, Any],
) -> None:
    """A build retired under the stale guard closes out instead of raising.

    The guard's verdict and the skip that acts on it are in different
    transactions, so a ``DELETE`` or a lifecycle reap (``cancelled``) or
    the stranded-build sweep (``failed``) can commit a terminal status
    in between. The strict ``supersede`` then asked for an edge the row
    no longer had: ``InvalidBuildStateError`` rolled back the very
    transaction that completes the queue job, escaped as a Sentry event,
    and arq retried — and for the lifecycle cancel, which stamps no
    ``date_deleted``, every retry re-entered the same guard and raised
    again until the retries ran out, leaving the job ``queued`` (#590).

    Now the skip stands down: the retirement stands, the job completes
    carrying the status that was found, and no exception escapes.
    """
    logger = _logger()
    mock_store = MockObjectStore()
    _manager, events = await build_event_manager(Configuration())
    job_id = f"test-arq-stale-retired-{retired_status.value}"

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        older_build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=older_build.id,
            backend_job_id=job_id,
        )

    _retire_between_guard_and_skip(
        monkeypatch, build_id=older_build.id, status=retired_status
    )
    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id=job_id,
        events=events,
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": older_build.id,
        "build_public_id": serialize_base32_id(older_build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    # No exception escaped, and the run still reports a deliberate skip.
    assert result == "completed"
    publisher = events.build_processed
    assert isinstance(publisher, MockEventPublisher)
    assert len(publisher.published) == 1
    assert publisher.published[0].success is True
    assert publisher.published[0].stale_skipped is True

    # The guard short-circuits before any object-store interaction.
    assert mock_store.objects == {}

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get_by_backend_job_id(job_id)
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.progress is not None
            # The retired-build progress, not the stale-skip progress:
            # the build was not superseded, so claiming it was would
            # misreport what happened to it. ``cancelled`` keeps the
            # ``deleted_skipped`` flag the DELETE path established;
            # ``failed`` is told apart by ``retired_status`` alone.
            assert job.progress.get("retired_status") == retired_status.value
            assert {
                key: job.progress[key]
                for key in ("deleted_skipped", "stale_skipped")
                if key in job.progress
            } == expected_flags

            # Whoever retired the build wins; the skip leaves it alone.
            build_store = BuildStore(session=session, logger=_logger())
            refreshed = await build_store.get_by_id(older_build.id)
            assert refreshed is not None
            assert refreshed.status == retired_status
            assert refreshed.date_deleted is None
        break


@pytest.mark.asyncio
async def test_build_processing_deleted_superseder_publishes(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A soft-deleted newer build no longer orphans its ref (#575).

    The reproduction from #575: build A is created, build B is created
    for the same ``(project, git_ref)``, B is deleted before either is
    processed, and only then is A uploaded and signalled. While the
    supersession lookup counted deleted rows, A saw B's higher id, skipped
    itself, and the ref was left with no live build at all — nothing would
    ever publish it. With the lookup restricted to live rows, A observes
    itself as the latest build for the ref and processes normally.
    """
    logger = _logger()
    mock_store = MockObjectStore()

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build_a = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        build_store = BuildStore(session=db_session, logger=logger)
        build_b = await build_store.create(
            project_id=project.id,
            data=BuildCreate(git_ref="main", content_hash=_HASH),
            uploader="testuser",
            project_slug=project.slug,
        )
        # B is the newer build by id — the supersession marker that used
        # to strand A — and is deleted before anything processes it.
        assert build_b.id > build_a.id
        assert await build_store.soft_delete(build_id=build_b.id) is True
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build_a.id,
            backend_job_id="test-arq-deleted-superseder",
        )

    page = b"<html>hello</html>"
    tarball = _make_tarball({"index.html": page})
    await mock_store.upload_object(
        key=build_a.staging_key,
        data=tarball,
        content_type="application/gzip",
    )

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-deleted-superseder",
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build_a.id,
        "build_public_id": serialize_base32_id(build_a.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"

    # The build's files really landed in the serving store: the skip
    # path would have left the mock store holding only the staged
    # tarball it was primed with.
    assert f"{build_a.storage_prefix}index.html" in mock_store.objects

    async for session in db_session_dependency():
        async with session.begin():
            build_store = BuildStore(session=session, logger=_logger())
            processed = await build_store.get_by_id(build_a.id)
            assert processed is not None
            assert processed.status == BuildStatus.completed
            assert processed.object_count == 1
            # A real manifest hash, not the client's transport digest.
            expected_hash = hash_manifest_pairs(
                [("index.html", hashlib.sha256(page).hexdigest())]
            )
            assert processed.content_hash == expected_hash

            edition_store = EditionStore(session=session, logger=_logger())
            edition = await edition_store.get_by_slug(
                project_id=project.id, slug="main"
            )
            assert edition is not None
            assert edition.current_build_id == build_a.id


@pytest.mark.asyncio
async def test_build_processing_skips_deleted_build(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A build deleted before its job ran is cancelled, not processed.

    The build was uploaded and signalled ``uploaded``, then deleted
    before the worker picked the job up. Inside the BUILD_PROCESSING
    lock the guard re-reads the row, sees ``date_deleted``, and retires
    the build instead of running it: nothing is downloaded, unpacked or
    uploaded, the queue job completes carrying ``deleted_skipped``, and
    the build lands on the terminal ``cancelled`` rather than being
    stranded in ``processing`` with no worker on it (#575).
    """
    logger = _logger()
    mock_store = MockObjectStore()
    _manager, events = await build_event_manager(Configuration())

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        # Pre-create the edition with no current_build so we can later
        # assert the pointer was never moved by the deleted dispatch.
        edition_store = EditionStore(session=db_session, logger=logger)
        await edition_store.create(
            project_id=project.id,
            data=EditionCreate(
                slug="main",
                title="Main",
                kind=EditionKind.draft,
                tracking_mode=TrackingMode.git_ref,
                tracking_params={"git_ref": "main"},
            ),
        )
        # Delete the row at the store level so it is still ``processing``:
        # the shape a DELETE that raced the worker leaves behind, and the
        # shape rows deleted before #580 already have.
        build_store = BuildStore(session=db_session, logger=logger)
        assert await build_store.soft_delete(build_id=build.id) is True
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-deleted",
        )

    # Intentionally do NOT stage a tarball: the deleted-self guard must
    # short-circuit before any download or upload is attempted.

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-deleted",
        events=events,
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"

    # The deleted skip reuses the stale-skip metric shape: the run did
    # no work, but it ended deliberately rather than in error.
    publisher = events.build_processed
    assert isinstance(publisher, MockEventPublisher)
    assert len(publisher.published) == 1
    assert publisher.published[0].success is True
    assert publisher.published[0].stale_skipped is True

    # No uploads or downloads occurred — the mock store stayed empty.
    assert mock_store.objects == {}

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get_by_backend_job_id("test-arq-deleted")
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.progress is not None
            assert job.progress.get("deleted_skipped") is True
            assert job.progress.get("stale_skipped") is None

            build_store = BuildStore(session=session, logger=_logger())
            refreshed = await build_store.get_by_id(build.id)
            assert refreshed is not None
            assert refreshed.status == BuildStatus.cancelled
            assert refreshed.date_completed is not None

            # The pre-created edition's pointer must be untouched.
            edition_store = EditionStore(session=session, logger=_logger())
            edition = await edition_store.get_by_slug(
                project_id=project.id, slug="main"
            )
            assert edition is not None
            assert edition.current_build_id is None


@pytest.mark.asyncio
async def test_build_processing_deleted_build_already_cancelled(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A DELETE that already cancelled the row is a no-op for the guard.

    ``BuildService.soft_delete`` cancels a non-terminal build as it
    deletes it (#580), so by the time the worker's guard runs the row is
    usually *already* ``cancelled``. Re-cancelling a terminal row would
    normally raise ``InvalidBuildStateError``; the guard's cancel is
    idempotent for exactly this ordering, so the job still completes.
    """
    logger = _logger()
    mock_store = MockObjectStore()

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        # DELETE got there first: the row is cancelled *and* deleted.
        build_store = BuildStore(session=db_session, logger=logger)
        await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.cancelled
        )
        assert await build_store.soft_delete(build_id=build.id) is True
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-deleted-cancelled",
        )

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-deleted-cancelled",
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"
    assert mock_store.objects == {}

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get_by_backend_job_id("test-arq-deleted-cancelled")
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.progress is not None
            assert job.progress.get("deleted_skipped") is True

            build_store = BuildStore(session=session, logger=_logger())
            refreshed = await build_store.get_by_id(build.id)
            assert refreshed is not None
            assert refreshed.status == BuildStatus.cancelled


class _DroppingLockService(LockService):
    """``LockService`` that deletes a build row as it grants the lock.

    ``build_processing`` reads the build once before it can compute the
    BUILD_PROCESSING lock key, then re-reads it inside the pre-work
    guard. A purge — or an operator clearing rows — can land in exactly
    that window, and dropping the row from the acquire call reproduces
    it deterministically. Only the first acquire fires, so the nested
    EDITION_UPDATE locks a healthy run takes are unaffected.
    """

    def __init__(
        self,
        session: AsyncSession,
        logger: structlog.stdlib.BoundLogger,
        build_id: int,
        fired: list[LockKey],
    ) -> None:
        super().__init__(session=session, logger=logger)
        self._build_id = build_id
        self._fired = fired

    @asynccontextmanager
    async def acquire(self, lock_key: LockKey) -> AsyncGenerator[None]:
        """Acquire ``lock_key``, dropping the build on the first entry."""
        async with super().acquire(lock_key):
            if not self._fired:
                self._fired.append(lock_key)
                await _drop_build_row(self._build_id)
            yield


def _install_dropping_lock_service(
    monkeypatch: pytest.MonkeyPatch, build_id: int
) -> list[LockKey]:
    """Patch the factory to drop ``build_id`` on the first lock acquire."""
    fired: list[LockKey] = []

    def _create(self: Factory) -> _DroppingLockService:
        return _DroppingLockService(
            session=self._session,
            logger=self._logger,
            build_id=build_id,
            fired=fired,
        )

    monkeypatch.setattr(Factory, "create_lock_service", _create)
    return fired


@pytest.mark.asyncio
async def test_build_processing_build_row_vanished_before_work(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A row that vanishes before the guard costs no storage work.

    The pre-work guard re-reads the build precisely so writes that
    landed after the pre-lock read are seen, and a missing row is one of
    them. Reading it as "not deleted, and the newest live build for its
    ref" — which is what ``get_latest_build_id_for_ref`` returns for an
    emptied ref — sent the whole tarball down, unpacked it and uploaded
    it before the mid-upload guard noticed. The guard closes the job out
    on the spot instead.
    """
    logger = _logger()
    _manager, events = await build_event_manager(Configuration())

    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-vanished-before-work",
        )

    op_timestamps: list[float] = []
    mock_store = _RecordingMockObjectStore(op_timestamps)
    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )
    fired = _install_dropping_lock_service(monkeypatch, build.id)

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-vanished-before-work",
        events=events,
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert fired  # the row really did vanish inside the lock
    assert result == "completed"
    # Nothing to fail: the row is gone, not broken.
    assert captured == []
    # No download, no upload, no delete: the guard ran before any of it.
    assert op_timestamps == []

    publisher = events.build_processed
    assert isinstance(publisher, MockEventPublisher)
    assert len(publisher.published) == 1
    assert publisher.published[0].success is True
    assert publisher.published[0].stale_skipped is True

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get_by_backend_job_id(
                "test-arq-vanished-before-work"
            )
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.progress is not None
            assert job.progress["retired_status"] == "missing"
            assert "disappeared" in job.progress["message"]

            build_store = BuildStore(session=session, logger=_logger())
            assert await build_store.get_by_id(build.id) is None
        break


async def _cancel_and_soft_delete(build_id: int) -> None:
    """Cancel and soft-delete a build on its own committed session.

    The state a DELETE leaves behind — ``BuildService.soft_delete``
    cancels an unfinished row before stamping ``date_deleted`` —
    committed independently of whatever transaction the caller is
    inside, which is what makes it visible to a worker mid-run.
    """
    async for session in db_session_dependency():
        async with session.begin():
            store = BuildStore(session=session, logger=_logger())
            await store.transition_status(
                build_id=build_id, new_status=BuildStatus.cancelled
            )
            assert await store.soft_delete(build_id=build_id) is True
        break


class _RetiringMockObjectStore(MockObjectStore):
    """``MockObjectStore`` that runs a callback during the first upload.

    Stands in for anything that retires a build while the worker is
    streaming its files out — a DELETE cancelling it, the stranded-build
    sweep failing it, a supersession, a purge. None of them takes the
    BUILD_PROCESSING lock, so nothing stops them; the worker keeps
    uploading and only finds out when it goes to write the terminal
    transition. Whatever the callback commits lands in exactly that
    window. Interception starts at :meth:`arm`, so the test can stage
    its own tarball through the same store first.

    With ``fail_after`` the armed upload also raises once the callback
    has committed, driving the worker's error path over an
    already-terminal row.
    """

    def __init__(
        self,
        on_upload: Callable[[], Awaitable[None]],
        *,
        fail_after: bool = False,
    ) -> None:
        super().__init__()
        self._on_upload = on_upload
        self._fail_after = fail_after
        self._armed = False

    def arm(self) -> None:
        """Run the callback on the next upload."""
        self._armed = True

    async def upload_object(
        self, *, key: str, data: bytes, content_type: str
    ) -> int:
        if not self._armed:
            return await super().upload_object(
                key=key, data=data, content_type=content_type
            )
        self._armed = False
        await self._on_upload()
        attempts = await super().upload_object(
            key=key, data=data, content_type=content_type
        )
        if self._fail_after:
            msg = "Object store went away"
            raise RuntimeError(msg)
        return attempts


@pytest.mark.asyncio
async def test_build_processing_build_deleted_mid_upload(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A DELETE landing mid-upload retires the job instead of stranding it.

    The deleted-self guard only runs before the uploads start, so a
    DELETE that lands after it leaves the worker holding a row that is
    already ``cancelled``. Completing it would both publish a build the
    operator asked us to drop and raise ``InvalidBuildStateError`` inside
    the transaction that still has to close the queue job out, leaving
    the job ``in_progress`` until the silent reaper (#575). Instead the
    worker re-reads the row before writing anything terminal, skips the
    completion and edition tracking, and completes the job carrying
    ``deleted_skipped``.
    """
    logger = _logger()
    _manager, events = await build_event_manager(Configuration())

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        # Pre-create the edition with no current_build so we can assert
        # the pointer was never moved onto the cancelled build.
        edition_store = EditionStore(session=db_session, logger=logger)
        await edition_store.create(
            project_id=project.id,
            data=EditionCreate(
                slug="main",
                title="Main",
                kind=EditionKind.draft,
                tracking_mode=TrackingMode.git_ref,
                tracking_params={"git_ref": "main"},
            ),
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-deleted-mid-upload",
        )

    mock_store = _RetiringMockObjectStore(
        lambda: _cancel_and_soft_delete(build.id)
    )
    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )
    mock_store.arm()

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-deleted-mid-upload",
        events=events,
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"

    # The same metric shape as the pre-work deleted skip: deliberate,
    # not a failure.
    publisher = events.build_processed
    assert isinstance(publisher, MockEventPublisher)
    assert len(publisher.published) == 1
    assert publisher.published[0].success is True
    assert publisher.published[0].stale_skipped is True

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get_by_backend_job_id(
                "test-arq-deleted-mid-upload"
            )
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.progress is not None
            assert job.progress.get("deleted_skipped") is True

            build_store = BuildStore(session=session, logger=_logger())
            refreshed = await build_store.get_by_id(build.id)
            assert refreshed is not None
            # The DELETE's status stands, and the inventory a completion
            # would have written never landed.
            assert refreshed.status == BuildStatus.cancelled
            assert refreshed.date_deleted is not None
            assert refreshed.object_count is None

            # The edition pointer was never moved onto the dead build.
            edition_store = EditionStore(session=session, logger=_logger())
            edition = await edition_store.get_by_slug(
                project_id=project.id, slug="main"
            )
            assert edition is not None
            assert edition.current_build_id is None
        break


async def _retire_build(build_id: int, status: BuildStatus) -> None:
    """Transition a build to a terminal status on its own committed session.

    Stands in for whoever else can retire a row while the worker is
    uploading for it — the stranded-build sweep's ``failed``, or a
    supersession. The write commits independently of the worker's
    transaction, which is what makes it visible to the mid-upload
    re-read.
    """
    async for session in db_session_dependency():
        async with session.begin():
            store = BuildStore(session=session, logger=_logger())
            await store.transition_status(build_id=build_id, new_status=status)
        break


@pytest.mark.asyncio
async def test_build_processing_build_failed_mid_upload(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A build failed mid-upload is closed out quietly, not as a crash.

    The stranded-build sweep retires a build left in ``processing`` to
    ``failed``, and it can do that while a long upload is still running.
    The row is then terminal, so completing it would raise
    ``InvalidBuildStateError`` out of the worker's own transaction and
    the error path would report a deliberate retirement as a crash — a
    Sentry event and a failed queue job (review of PR #583, finding f2).
    The mid-upload guard skips on any status but ``processing``, so this
    closes out through the same quiet path a DELETE takes.
    """
    logger = _logger()
    _manager, events = await build_event_manager(Configuration())

    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-failed-mid-upload",
        )

    async def _fail_build() -> None:
        await _retire_build(build.id, BuildStatus.failed)

    mock_store = _RetiringMockObjectStore(_fail_build)
    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )
    mock_store.arm()

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-failed-mid-upload",
        events=events,
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"
    # A deliberate retirement is not a crash to report.
    assert captured == []

    publisher = events.build_processed
    assert isinstance(publisher, MockEventPublisher)
    assert len(publisher.published) == 1
    assert publisher.published[0].success is True
    assert publisher.published[0].stale_skipped is True

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get_by_backend_job_id("test-arq-failed-mid-upload")
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.progress is not None
            # The payload names the status that was actually found.
            assert job.progress.get("retired_status") == "failed"
            assert "failed" in job.progress["message"]
            # Only a DELETE reports the deleted-skip contract.
            assert job.progress.get("deleted_skipped") is None

            build_store = BuildStore(session=session, logger=_logger())
            refreshed = await build_store.get_by_id(build.id)
            assert refreshed is not None
            # The sweep's verdict stands, and no inventory was written.
            assert refreshed.status == BuildStatus.failed
            assert refreshed.object_count is None
        break


async def _reap_job_and_fail_build(job_id: int, build_id: int) -> None:
    """Run both reaps of a stranded build on their own committed session.

    The order the sweeps actually land in: the silent reaper fails the
    queue job, and only then does the stranded-build sweep — which
    matches builds with no ``queued`` or ``in_progress`` job left — fail
    the build. The worker is mid-upload throughout, so it finds both
    rows already terminal when it comes back.
    """
    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            await qjs.fail(
                job_id,
                errors={
                    "message": "Reaped by build_processing_reaper",
                    "type": "SilentWorker",
                },
            )
            store = BuildStore(session=session, logger=_logger())
            await store.transition_status(
                build_id=build_id, new_status=BuildStatus.failed
            )
        break


@pytest.mark.asyncio
async def test_build_processing_reaped_job_and_build_mid_upload(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A close-out over an already-reaped queue job writes nothing.

    The stranded-build sweep only fails a build once no live job is left
    for it, so by the time it retires a build the silent reaper has
    already failed that build's ``queue_jobs`` row. Completing the job
    from the close-out would raise ``InvalidJobStateError`` — the second
    half of review finding f2 — so the close-out leaves a job it no
    longer owns exactly as the reaper left it.
    """
    logger = _logger()
    _manager, events = await build_event_manager(Configuration())

    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        job = await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-reaped-mid-upload",
        )

    async def _reap() -> None:
        await _reap_job_and_fail_build(job.id, build.id)

    mock_store = _RetiringMockObjectStore(_reap)
    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )
    mock_store.arm()

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-reaped-mid-upload",
        events=events,
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    # The bug this covers surfaced as InvalidJobStateError out of the
    # close-out, so simply returning is most of the assertion.
    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"
    assert captured == []

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            reaped = await qjs.get_by_backend_job_id(
                "test-arq-reaped-mid-upload"
            )
            assert reaped is not None
            # The reaper's verdict, and its postmortem trail, stand.
            assert reaped.status == JobStatus.failed
            assert reaped.errors is not None
            assert reaped.errors["type"] == "SilentWorker"
            assert reaped.progress is not None
            assert "retired_status" not in reaped.progress

            build_store = BuildStore(session=session, logger=_logger())
            refreshed = await build_store.get_by_id(build.id)
            assert refreshed is not None
            assert refreshed.status == BuildStatus.failed
            assert refreshed.object_count is None
        break


@pytest.mark.asyncio
async def test_build_processing_build_superseded_mid_upload(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A supersession landing mid-upload retires the run quietly too.

    ``processing -> superseded`` is a legal transition, so a build can be
    retired as superseded after its worker started uploading. Nothing
    about that is a failure: the build simply will not be published, and
    the run closes out through the same path as any other mid-upload
    retirement, naming the status it found.
    """
    logger = _logger()
    _manager, events = await build_event_manager(Configuration())

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-superseded-mid-upload",
        )

    async def _supersede() -> None:
        await _retire_build(build.id, BuildStatus.superseded)

    mock_store = _RetiringMockObjectStore(_supersede)
    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )
    mock_store.arm()

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-superseded-mid-upload",
        events=events,
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get_by_backend_job_id(
                "test-arq-superseded-mid-upload"
            )
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.progress is not None
            assert job.progress.get("retired_status") == "superseded"
            assert "superseded" in job.progress["message"]

            build_store = BuildStore(session=session, logger=_logger())
            refreshed = await build_store.get_by_id(build.id)
            assert refreshed is not None
            assert refreshed.status == BuildStatus.superseded
            assert refreshed.object_count is None
        break


async def _drop_build_row(build_id: int) -> None:
    """Delete a build row outright on its own committed session.

    The row the worker is uploading for can also simply cease to exist —
    a purge, or an operator clearing test data. The guard has to answer
    "is this still mine to finish?" for a missing row too, rather than
    read ``None.status``.
    """
    async for session in db_session_dependency():
        async with session.begin():
            await session.execute(
                delete(SqlBuild).where(SqlBuild.id == build_id)
            )
        break


@pytest.mark.asyncio
async def test_build_processing_build_row_vanished_mid_upload(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A build row deleted mid-upload closes the job out, not crashes it.

    ``transition_status`` on a missing row raises, and the error path
    would then report the disappearance as a build failure. There is
    nothing to fail: the row is gone, so the run records that it found
    no build and completes its job.
    """
    logger = _logger()
    _manager, events = await build_event_manager(Configuration())

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-vanished-mid-upload",
        )

    async def _drop() -> None:
        await _drop_build_row(build.id)

    mock_store = _RetiringMockObjectStore(_drop)
    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )
    mock_store.arm()

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-vanished-mid-upload",
        events=events,
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get_by_backend_job_id(
                "test-arq-vanished-mid-upload"
            )
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.progress is not None
            # No *build* status to name — the row is gone — so the
            # close-out names the vanishing itself. Writing ``None``
            # here made the outcome unrepresentable: the client model's
            # drop-``None`` serializer stripped the key back out.
            assert job.progress["retired_status"] == "missing"
            assert "disappeared" in job.progress["message"]

            build_store = BuildStore(session=session, logger=_logger())
            assert await build_store.get_by_id(build.id) is None
        break


async def _soft_delete_only(build_id: int) -> None:
    """Stamp ``date_deleted`` on a build without touching its status.

    Reproduces one half of review finding f1: the DELETE's UPDATE won the
    row lock while the build was still ``processing``, so the worker's
    later ``completed`` UPDATE overwrote the ``cancelled`` it had
    written. What survives is a row that is both ``completed`` and
    soft-deleted, which ``BuildStore.get_by_id`` happily returns.
    """
    async for session in db_session_dependency():
        async with session.begin():
            store = BuildStore(session=session, logger=_logger())
            assert await store.soft_delete(build_id=build_id) is True
        break


async def _force_status(build_id: int, status: BuildStatus) -> None:
    """Write a status straight onto a build row, bypassing the guard.

    The other ordering of the same race: the DELETE read the row while it
    was still ``processing``, validated ``processing -> cancelled``, and
    wrote ``cancelled`` over the ``completed`` the worker had just
    committed. ``BuildStore.transition_status`` refuses that transition
    from ``completed``, so the test writes the row directly. Closing the
    read-then-write window itself is the sibling f1b task; this task only
    stops the consequence.
    """
    async for session in db_session_dependency():
        async with session.begin():
            await session.execute(
                update(SqlBuild)
                .where(SqlBuild.id == build_id)
                .values(status=status)
            )
        break


@pytest.mark.asyncio
async def test_build_processing_pending_row_mid_upload_raises(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A ``pending`` row found mid-upload is a bug, and is reported as one.

    No retirement path writes ``pending`` onto a build the worker is
    uploading for: ``processing`` is only ever left for a terminal
    status. A row that is ``pending`` here means something enqueued this
    build out of band, or a transition went backwards — and closing the
    job out quietly would file that under "deliberately retired",
    leaving no Sentry event and a ``builds`` row stuck ``pending``
    forever (``fail_stranded_processing`` sweeps only ``processing``).
    The guard therefore raises, and the worker's error path fails both
    rows.
    """
    logger = _logger()
    _manager, events = await build_event_manager(Configuration())

    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-pending-mid-upload",
        )

    async def _rewind() -> None:
        await _force_status(build.id, BuildStatus.pending)

    mock_store = _RetiringMockObjectStore(_rewind)
    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )
    mock_store.arm()

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-pending-mid-upload",
        events=events,
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "failed"
    assert len(captured) == 1
    assert isinstance(captured[0], InvalidBuildStateError)
    assert captured[0].current_state == BuildStatus.pending.value

    publisher = events.build_processed
    assert isinstance(publisher, MockEventPublisher)
    assert len(publisher.published) == 1
    assert publisher.published[0].success is False
    assert publisher.published[0].stale_skipped is False
    # A failed run reports no exclusion count, like its object count.
    assert publisher.published[0].excluded_object_count is None
    assert publisher.published[0].excluded_bytes is None

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get_by_backend_job_id(
                "test-arq-pending-mid-upload"
            )
            assert job is not None
            assert job.status == JobStatus.failed

            build_store = BuildStore(session=session, logger=_logger())
            refreshed = await build_store.get_by_id(build.id)
            assert refreshed is not None
            # The error path retires the row it could not finish, so it
            # is not left stranded outside every reaper's reach.
            assert refreshed.status == BuildStatus.failed
            assert refreshed.object_count is None
        break


@pytest.mark.asyncio
async def test_build_processing_completed_row_mid_upload_raises(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A ``completed`` row found mid-upload is a bug, and is reported as one.

    ``completed`` is not a retirement — it is *this* worker's own
    verdict, written by nobody else. Finding it already on the row means
    two deliveries processed the same build concurrently, and a quiet
    close-out would hide that duplicate work behind a success-shaped
    job. The guard raises so the error path files a Sentry event.
    """
    logger = _logger()
    _manager, events = await build_event_manager(Configuration())

    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-completed-mid-upload",
        )

    async def _complete() -> None:
        await _force_status(build.id, BuildStatus.completed)

    mock_store = _RetiringMockObjectStore(_complete)
    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )
    mock_store.arm()

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-completed-mid-upload",
        events=events,
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "failed"
    assert len(captured) == 1
    assert isinstance(captured[0], InvalidBuildStateError)
    assert captured[0].current_state == BuildStatus.completed.value

    publisher = events.build_processed
    assert isinstance(publisher, MockEventPublisher)
    assert len(publisher.published) == 1
    assert publisher.published[0].success is False

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get_by_backend_job_id(
                "test-arq-completed-mid-upload"
            )
            assert job is not None
            assert job.status == JobStatus.failed

            build_store = BuildStore(session=session, logger=_logger())
            refreshed = await build_store.get_by_id(build.id)
            assert refreshed is not None
            # Terminal already, so the error path leaves it alone.
            assert refreshed.status == BuildStatus.completed
            assert refreshed.object_count is None
        break


@pytest.mark.asyncio
async def test_build_processing_soft_deleted_row_mid_upload_closes_out(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A soft-delete alone retires the build, and the close-out cancels it.

    ``BuildStore.get_for_update`` does not filter ``date_deleted``, so a
    row soft-deleted without the paired cancel — the ordering
    ``BuildStore.soft_delete`` produces on its own — still reads
    ``processing`` here. Publishing it would move edition pointers onto a
    build the operator deleted and would delete the staging tarball that
    is its only chance of being restored. The guard therefore tests
    ``date_deleted`` as well as the status, and the close-out then
    finishes the delete: a row left ``processing`` + ``date_deleted``
    is the one shape no sweep reaches (review of PR #583, finding f1).
    """
    logger = _logger()
    _manager, events = await build_event_manager(Configuration())

    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        edition_store = EditionStore(session=db_session, logger=logger)
        await edition_store.create(
            project_id=project.id,
            data=EditionCreate(
                slug="main",
                title="Main",
                kind=EditionKind.draft,
                tracking_mode=TrackingMode.git_ref,
                tracking_params={"git_ref": "main"},
            ),
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-soft-deleted-mid-upload",
        )

    async def _delete() -> None:
        await _soft_delete_only(build.id)

    mock_store = _RetiringMockObjectStore(_delete)
    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )
    mock_store.arm()

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-soft-deleted-mid-upload",
        events=events,
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"
    assert captured == []

    publisher = events.build_processed
    assert isinstance(publisher, MockEventPublisher)
    assert len(publisher.published) == 1
    assert publisher.published[0].success is True
    assert publisher.published[0].stale_skipped is True

    # The tarball is the deleted build's only route back, so it is left
    # where it is for the nightly purgatory_cleanup sweep to reclaim,
    # once the org's purgatory_retention has elapsed.
    assert build.staging_key in mock_store.objects

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get_by_backend_job_id(
                "test-arq-soft-deleted-mid-upload"
            )
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.progress is not None
            assert job.progress.get("deleted_skipped") is True
            assert "deleted" in job.progress["message"]
            # Names the status the close-out wrote, not the stale
            # ``processing`` the re-read found.
            assert job.progress["retired_status"] == "cancelled"

            build_store = BuildStore(session=session, logger=_logger())
            refreshed = await build_store.get_by_id(build.id)
            assert refreshed is not None
            assert refreshed.date_deleted is not None
            # The close-out finishes the delete the bare soft-delete
            # left half-done: the row is cancelled, not left
            # ``processing`` for no sweep to reach, and no inventory
            # landed.
            assert refreshed.status == BuildStatus.cancelled
            assert refreshed.object_count is None

            # The edition pointer was never moved onto the deleted build.
            edition_store = EditionStore(session=session, logger=_logger())
            edition = await edition_store.get_by_slug(
                project_id=project.id, slug="main"
            )
            assert edition is not None
            assert edition.current_build_id is None
        break


@pytest.mark.asyncio
async def test_build_processing_deleted_completed_row_mid_upload_closes_out(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``date_deleted`` outranks the surprising-status raise.

    The sibling of the ``completed``-raises case: the same status that
    is a bug on a live row is not one on a deleted one, because a DELETE
    is an operator saying "stop" no matter what the status column says.
    Pins the guard's ordering — ``date_deleted`` is tested before the
    status is judged — so a deleted build never produces a Sentry event
    for a decision somebody made on purpose.
    """
    logger = _logger()
    _manager, events = await build_event_manager(Configuration())

    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-deleted-completed-mid-upload",
        )

    async def _complete_and_delete() -> None:
        await _force_status(build.id, BuildStatus.completed)
        await _soft_delete_only(build.id)

    mock_store = _RetiringMockObjectStore(_complete_and_delete)
    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )
    mock_store.arm()

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-deleted-completed-mid-upload",
        events=events,
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"
    assert captured == []

    publisher = events.build_processed
    assert isinstance(publisher, MockEventPublisher)
    assert len(publisher.published) == 1
    assert publisher.published[0].success is True
    assert publisher.published[0].stale_skipped is True

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get_by_backend_job_id(
                "test-arq-deleted-completed-mid-upload"
            )
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.progress is not None
            # The status found is still named; the reason is the delete.
            assert job.progress.get("retired_status") == "completed"
            assert job.progress.get("deleted_skipped") is True
        break


class _PostCompletionMockObjectStore(MockObjectStore):
    """``MockObjectStore`` that fires a callback once the worker releases it.

    ``_process_build`` runs inside ``async with object_store,
    session.begin()``, and the inner context manager exits first, so the
    session has already committed the build's ``completed`` transition by
    the time this store's ``__aexit__`` runs — and ``_track_editions``
    re-reads the build only afterwards. Awaiting the injected callback
    here therefore lands a competing committed write in exactly the
    window review finding f1 describes.
    """

    def __init__(self, on_release: Callable[[], Awaitable[None]]) -> None:
        super().__init__()
        self._on_release = on_release

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await super().__aexit__(exc_type, exc_val, exc_tb)
        await self._on_release()


@pytest.mark.asyncio
async def test_build_processing_skips_tracking_for_deleted_build(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A DELETE landing after completion keeps the edition pointer put.

    ``BuildStore.transition_status`` is a plain read-then-write, so a
    DELETE racing the worker can leave a row that is both ``completed``
    and soft-deleted. ``_track_editions`` re-reads through
    ``get_by_id``, which does not filter ``date_deleted``, so without a
    guard it would move the edition onto a build the operator asked us to
    drop and enqueue a ``publish_edition`` job for it. Tracking must skip
    instead, while the queue job still completes normally.
    """
    logger = _logger()
    mock_arq = MockArqQueue(default_queue_name=_config.arq_queue_name)

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        # Pre-create the edition with no current_build so the assertion
        # below distinguishes "never moved" from "moved and moved back".
        edition_store = EditionStore(session=db_session, logger=logger)
        await edition_store.create(
            project_id=project.id,
            data=EditionCreate(
                slug="main",
                title="Main",
                kind=EditionKind.draft,
                tracking_mode=TrackingMode.git_ref,
                tracking_params={"git_ref": "main"},
            ),
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-deleted-after-completion",
        )

    build_id = build.id

    async def _delete_after_completion() -> None:
        await _soft_delete_only(build_id)

    mock_store = _PostCompletionMockObjectStore(_delete_after_completion)
    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        arq_queue=mock_arq,
        job_id="test-arq-deleted-after-completion",
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    with capture_logs() as captured:
        result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"

    skips = [
        event
        for event in captured
        if event["event"] == "Skipping edition tracking for a retired build"
    ]
    assert len(skips) == 1
    assert skips[0]["build_id"] == build.id
    assert skips[0]["build_status"] == BuildStatus.completed.value
    assert skips[0]["deleted"] is True

    # Nothing to publish: the build will never be served.
    assert (
        count_jobs_by_name(
            mock_arq, "publish_edition", queue_name=_config.arq_queue_name
        )
        == 0
    )

    async for session in db_session_dependency():
        async with session.begin():
            # The edition pointer was never moved onto the dead build.
            edition_store = EditionStore(session=session, logger=_logger())
            edition = await edition_store.get_by_slug(
                project_id=project.id, slug="main"
            )
            assert edition is not None
            assert edition.current_build_id is None

            # The job still closes out cleanly — the skip is not an error.
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get_by_backend_job_id(
                "test-arq-deleted-after-completion"
            )
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.progress is not None
            assert job.progress.get("editions_updated") == []
            assert job.progress.get("edition_tracking_error") is None
        break


@pytest.mark.asyncio
async def test_build_processing_skips_tracking_for_non_completed_build(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A status overwritten out from under the worker also stops tracking.

    The mirror ordering of review finding f1: the racing DELETE's UPDATE
    lands *after* the worker's, leaving the row ``cancelled`` with no
    ``date_deleted`` yet visible. ``_track_editions`` must refuse to
    publish anything but a ``completed`` build, so the status check
    guards this case on its own.
    """
    logger = _logger()
    mock_arq = MockArqQueue(default_queue_name=_config.arq_queue_name)

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        edition_store = EditionStore(session=db_session, logger=logger)
        await edition_store.create(
            project_id=project.id,
            data=EditionCreate(
                slug="main",
                title="Main",
                kind=EditionKind.draft,
                tracking_mode=TrackingMode.git_ref,
                tracking_params={"git_ref": "main"},
            ),
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-cancelled-after-completion",
        )

    build_id = build.id

    async def _cancel_after_completion() -> None:
        await _force_status(build_id, BuildStatus.cancelled)

    mock_store = _PostCompletionMockObjectStore(_cancel_after_completion)
    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        arq_queue=mock_arq,
        job_id="test-arq-cancelled-after-completion",
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    with capture_logs() as captured:
        result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"

    skips = [
        event
        for event in captured
        if event["event"] == "Skipping edition tracking for a retired build"
    ]
    assert len(skips) == 1
    assert skips[0]["build_id"] == build.id
    assert skips[0]["build_status"] == BuildStatus.cancelled.value
    assert skips[0]["deleted"] is False

    assert (
        count_jobs_by_name(
            mock_arq, "publish_edition", queue_name=_config.arq_queue_name
        )
        == 0
    )

    async for session in db_session_dependency():
        async with session.begin():
            edition_store = EditionStore(session=session, logger=_logger())
            edition = await edition_store.get_by_slug(
                project_id=project.id, slug="main"
            )
            assert edition is not None
            assert edition.current_build_id is None

            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get_by_backend_job_id(
                "test-arq-cancelled-after-completion"
            )
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.progress is not None
            assert job.progress.get("editions_updated") == []
            assert job.progress.get("edition_tracking_error") is None
        break


@pytest.mark.asyncio
async def test_build_processing_failure_after_delete_still_fails_job(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An upload error over an already-cancelled row still closes the job.

    The residual race the mid-upload guard cannot close: the DELETE
    commits and *then* the upload blows up, so the error path runs
    against a row that has already gone terminal. Failing the build
    there is not a legal transition, and letting that raise would abort
    the same transaction that marks the queue job failed — stranding the
    job ``in_progress``. The worker leaves the ``cancelled`` status
    alone and fails the job regardless.
    """
    logger = _logger()

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-deleted-then-failed",
        )

    mock_store = _RetiringMockObjectStore(
        lambda: _cancel_and_soft_delete(build.id), fail_after=True
    )
    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )
    mock_store.arm()

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-deleted-then-failed",
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "failed"

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get_by_backend_job_id(
                "test-arq-deleted-then-failed"
            )
            assert job is not None
            # The job is closed out rather than left in_progress for the
            # silent reaper to find eight hours later.
            assert job.status == JobStatus.failed

            build_store = BuildStore(session=session, logger=_logger())
            refreshed = await build_store.get_by_id(build.id)
            assert refreshed is not None
            assert refreshed.status == BuildStatus.cancelled
        break


async def _reap_job_only(job_id: int) -> None:
    """Fail a queue job on its own session, as the silent reaper does.

    The silent sweep is the half of the reaper that runs first and needs
    nothing but an idle ``in_progress`` row: it releases the
    ``queue_jobs`` row while the worker is still mid-upload, and the
    stranded-build sweep that would also retire the build only matches
    once that release has committed. The window between the two is what
    this stages.
    """
    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            await qjs.fail(
                job_id,
                errors={
                    "message": "Reaped by build_processing_reaper",
                    "type": "SilentWorker",
                },
            )
        break


@pytest.mark.asyncio
async def test_build_processing_failure_after_reap_still_closes_out(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An upload error over an already-reaped job closes out cleanly.

    The silent reaper fails the ``queue_jobs`` row while the worker is
    uploading, and then the upload blows up. The strict
    ``QueueJobStore.fail`` would raise ``InvalidJobStateError`` from
    inside the ``except`` handler — masking the upload error, rolling
    back the close-out, and dropping the ``build_processed`` metric —
    so the error path fails the job idempotently instead, and leaves the
    reaper's verdict and postmortem trail exactly as it found them.
    """
    logger = _logger()
    _manager, events = await build_event_manager(Configuration())

    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        job = await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-reaped-then-failed",
        )

    mock_store = _RetiringMockObjectStore(
        lambda: _reap_job_only(job.id), fail_after=True
    )
    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )
    mock_store.arm()

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-reaped-then-failed",
        events=events,
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "failed"

    # The upload error is what reaches Sentry — not an
    # InvalidJobStateError raised while closing the run out.
    assert len(captured) == 1
    assert isinstance(captured[0], RuntimeError)
    assert str(captured[0]) == "Object store went away"

    # The close-out transaction committed rather than rolling back, so
    # the failure metric was emitted.
    publisher = events.build_processed
    assert isinstance(publisher, MockEventPublisher)
    assert len(publisher.published) == 1
    assert publisher.published[0].success is False
    assert publisher.published[0].stale_skipped is False

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            reaped = await qjs.get_by_backend_job_id(
                "test-arq-reaped-then-failed"
            )
            assert reaped is not None
            # The reaper's verdict, and its postmortem trail, stand.
            assert reaped.status == JobStatus.failed
            assert reaped.errors is not None
            assert reaped.errors["type"] == "SilentWorker"

            build_store = BuildStore(session=session, logger=_logger())
            refreshed = await build_store.get_by_id(build.id)
            assert refreshed is not None
            # The build was still live, so the worker did fail it.
            assert refreshed.status == BuildStatus.failed
        break


async def _no_retirement() -> None:
    """Retire nothing: the upload simply fails on a live build and job."""


@pytest.mark.asyncio
async def test_build_processing_failure_fails_the_job_before_the_build(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The error path writes ``queue_jobs`` before it locks ``builds``.

    The reaper's first transaction fails jobs in ``fail_silent_jobs`` and
    only then takes ``builds FOR UPDATE`` in
    ``fail_stranded_processing``, and every other worker path on this
    branch does the same. An error path that locked the build first
    would be a lock-order inversion against both, which PostgreSQL
    resolves by aborting one side of the deadlock.
    """
    logger = _logger()
    order: list[str] = []
    real_fail_if_active = QueueJobStore.fail_if_active
    real_fail_if_unfinished = BuildService.fail_if_unfinished

    async def spy_fail_if_active(
        self: QueueJobStore,
        job_id: int,
        *,
        errors: dict[str, Any] | None = None,
    ) -> QueueJob | None:
        order.append("queue_job")
        return await real_fail_if_active(self, job_id, errors=errors)

    async def spy_fail_if_unfinished(
        self: BuildService,
        *,
        build_id: int,
        org_slug: str | None = None,
        project_slug: str | None = None,
    ) -> Build | None:
        order.append("build")
        return await real_fail_if_unfinished(
            self,
            build_id=build_id,
            org_slug=org_slug,
            project_slug=project_slug,
        )

    monkeypatch.setattr(QueueJobStore, "fail_if_active", spy_fail_if_active)
    monkeypatch.setattr(
        BuildService, "fail_if_unfinished", spy_fail_if_unfinished
    )

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-failure-lock-order",
        )

    mock_store = _RetiringMockObjectStore(_no_retirement, fail_after=True)
    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )
    mock_store.arm()

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-failure-lock-order",
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "failed"
    assert order == ["queue_job", "build"]


@pytest.mark.asyncio
async def test_build_processing_deleted_reaped_build_reports_no_success(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reaped delivery for a deleted build writes nothing at all.

    The pickup guard runs before the cancel, exactly as it does on the
    stale path: a row the abandoned sweep already failed is in nobody's
    hands, so this delivery has no build to retire and no metric to
    emit. It reports ``"skipped"`` and leaves the build alone.
    """
    logger = _logger()
    mock_store = MockObjectStore()
    _manager, events = await build_event_manager(Configuration())

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        build_store = BuildStore(session=db_session, logger=logger)
        assert await build_store.soft_delete(build_id=build.id) is True
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        queue_job = await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-deleted-reaped",
        )
        # Stand in for the reaper's abandoned sweep having failed the row
        # between enqueue and this (late) delivery.
        await queue_job_store.fail(
            queue_job.id,
            errors={
                "message": "Abandoned build_processing",
                "type": "AbandonedQueueJob",
            },
        )

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-deleted-reaped",
        events=events,
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
        "queue_job_id": queue_job.id,
        "queue_job_public_id": serialize_base32_id(queue_job.public_id),
    }

    with capture_logs() as captured:
        result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "skipped"
    assert not [
        event
        for event in captured
        if event["event"] == "Deleted build skipped"
    ]

    # No outcome to report: the reaped row emits no build_processed event.
    publisher = events.build_processed
    assert isinstance(publisher, MockEventPublisher)
    assert publisher.published == []

    assert mock_store.objects == {}
    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get(queue_job.id)
            assert job is not None
            assert job.status == JobStatus.failed
            assert job.date_started is None
            assert job.progress is None

            # The build keeps the status the reaped delivery found it in:
            # a delivery that did nothing must not retire the row either.
            build_store = BuildStore(session=session, logger=_logger())
            refreshed = await build_store.get_by_id(build.id)
            assert refreshed is not None
            assert refreshed.status == BuildStatus.processing


@pytest.mark.asyncio
async def test_build_processing_stale_reaped_build_reports_no_success(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reaped row that is *also* stale skips instead of succeeding.

    Task #551: the stale branch used to report ``"completed"`` and a
    ``build_processed(success=True, stale_skipped=True)`` event
    unconditionally, even when the pickup guard refused the row — so a
    job the abandoned sweep had already failed still emitted a success
    for work nobody did. The reaped delivery now matches its sibling
    pickup path: ``"skipped"``, no metric, terminal row untouched.
    """
    logger = _logger()
    mock_store = MockObjectStore()
    _manager, events = await build_event_manager(Configuration())

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        older_build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        queue_job = await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=older_build.id,
            backend_job_id="test-arq-stale-reaped",
        )
        # Stand in for the reaper's abandoned sweep having failed the row
        # between enqueue and this (late) delivery.
        await queue_job_store.fail(
            queue_job.id,
            errors={
                "message": "Abandoned build_processing",
                "type": "AbandonedQueueJob",
            },
        )

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-stale-reaped",
        events=events,
    )
    queue_job_public_id = serialize_base32_id(queue_job.public_id)
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": older_build.id,
        "build_public_id": serialize_base32_id(older_build.public_id),
        "queue_job_id": queue_job.id,
        "queue_job_public_id": queue_job_public_id,
    }

    with capture_logs() as captured:
        result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "skipped"

    # The pickup guard's skip warning is the only thing logged about
    # this delivery; nothing claimed the build was stale-skipped.
    warnings = [
        event
        for event in captured
        if event.get("log_level") == "warning"
        and event.get("queue_job_status") == JobStatus.failed.value
    ]
    assert len(warnings) == 1
    assert warnings[0]["queue_job_id"] == queue_job_public_id
    assert not [
        event for event in captured if event["event"] == "Stale build skipped"
    ]

    # No outcome to report: the reaped row emits no build_processed event.
    publisher = events.build_processed
    assert isinstance(publisher, MockEventPublisher)
    assert publisher.published == []

    # No uploads, and the terminal row keeps its reaped bookkeeping.
    assert mock_store.objects == {}
    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get(queue_job.id)
            assert job is not None
            assert job.status == JobStatus.failed
            assert job.date_started is None
            assert job.phase is None
            assert job.progress is None


@pytest.mark.asyncio
async def test_build_processing_publish_enqueue_failure_leaves_db_consistent(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Phase-A DB writes commit per-pair before phase B raises.

    Two editions track ``main``. The first ``publish_edition`` arq enqueue
    raises while running Phase B for edition 1, after that pair's Phase A
    has already committed. Because the publish enqueue helper splits
    Phase A (DB writes) from Phase B (arq enqueue) per ``(edition, build)``
    pair and the helper raises Phase B failures up the loop, edition 1
    has its full Phase-A footprint (``publish_status=pending`` on both
    edition + history, child ``QueueJob`` row present, ``backend_job_id``
    still NULL) and edition 2 is entirely untouched until the next
    reconciliation pass picks it up. This is the failure shape a future
    reconciliation loop has to handle.
    """
    logger = _logger()
    mock_store = MockObjectStore()
    mock_arq = MockArqQueue(default_queue_name=_config.arq_queue_name)

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        edition_store = EditionStore(session=db_session, logger=logger)
        await edition_store.create(
            project_id=project.id,
            data=EditionCreate(
                slug="main",
                title="Main",
                kind=EditionKind.release,
                tracking_mode=TrackingMode.git_ref,
                tracking_params={"git_ref": "main"},
            ),
        )
        await edition_store.create(
            project_id=project.id,
            data=EditionCreate(
                slug="latest",
                title="Latest",
                kind=EditionKind.draft,
                tracking_mode=TrackingMode.git_ref,
                tracking_params={"git_ref": "main"},
            ),
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-publish-fail",
        )

    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    async def failing_enqueue(
        self: ArqQueueBackend,
        job_type: str,
        payload: dict[str, Any],
        *,
        queue_name: str | None = None,
    ) -> str:
        msg = "Simulated arq enqueue failure"
        raise RuntimeError(msg)

    monkeypatch.setattr(ArqQueueBackend, "enqueue", failing_enqueue)

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        arq_queue=mock_arq,
        job_id="test-arq-publish-fail",
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    with pytest.raises(RuntimeError, match="Simulated arq enqueue failure"):
        await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    # No arq publish_edition jobs were successfully enqueued.
    assert (
        count_jobs_by_name(
            mock_arq, "publish_edition", queue_name=_config.arq_queue_name
        )
        == 0
    )

    # The first iteration's Phase A commits before its Phase B raises, so
    # exactly one of the two editions has its publish-pending footprint
    # (and exactly one child QueueJob row) committed. The second edition
    # was never reached by the loop.
    async for session in db_session_dependency():
        async with session.begin():
            edition_store = EditionStore(session=session, logger=_logger())
            history_store = EditionBuildHistoryStore(
                session=session, logger=_logger()
            )

            statuses: list[PublishStatus | None] = []
            history_statuses: list[PublishStatus | None] = []
            for slug in ("main", "latest"):
                edition = await edition_store.get_by_slug(
                    project_id=project.id, slug=slug
                )
                assert edition is not None
                statuses.append(edition.publish_status)

                history = await history_store.get_by_edition_and_build(
                    edition_id=edition.id, build_id=build.id
                )
                history_statuses.append(
                    history.publish_status if history is not None else None
                )

            pending_editions = [
                s for s in statuses if s == PublishStatus.pending
            ]
            assert len(pending_editions) == 1
            pending_histories = [
                s for s in history_statuses if s == PublishStatus.pending
            ]
            assert len(pending_histories) == 1

            child_rows = (
                (
                    await session.execute(
                        select(SqlQueueJob).where(
                            SqlQueueJob.build_id == build.id,
                            SqlQueueJob.kind == JobKind.publish_edition.value,
                        )
                    )
                )
                .scalars()
                .all()
            )
            assert len(child_rows) == 1
            assert child_rows[0].backend_job_id is None


@pytest.mark.asyncio
async def test_build_processing_acquires_build_lock_before_object_store(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """build_processing acquires BUILD_PROCESSING before any obj-store op.

    Verifies the worker wires the lock to the correct key — the
    integration tests in ``tests/services/locks_integration_test.py``
    already prove the mechanism works, but they do not pin which key
    each worker uses. A spy ``LockService`` records every acquire
    timestamp; a spy ``MockObjectStore`` records every mutating call's
    timestamp. The first BUILD_PROCESSING acquire must precede every
    worker-issued upload/download/delete.
    """
    logger = _logger()
    op_timestamps: list[float] = []
    mock_store = _RecordingMockObjectStore(op_timestamps=op_timestamps)

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-lock-bp",
        )

    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )
    # Discard the staging-upload bookkeeping so only worker-issued ops
    # are compared against the lock-event timestamps.
    op_timestamps.clear()

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )
    events = install_recording_lock_service(monkeypatch)

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-lock-bp",
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()
    assert result == "completed"

    expected = LockKey.for_build_processing(
        org_id=org.id, project_id=project.id, git_ref="main"
    )
    bp_enters = [
        e
        for e in events
        if e.event == "enter"
        and e.lock_key.lock_class == LockClass.BUILD_PROCESSING
    ]
    assert len(bp_enters) == 1
    assert bp_enters[0].lock_key == expected

    assert op_timestamps, "expected at least one worker object-store call"
    bp_enter_ts = bp_enters[0].timestamp
    assert all(ts > bp_enter_ts for ts in op_timestamps)


@pytest.mark.asyncio
async def test_build_processing_nested_lock_sequence(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """EDITION_UPDATE acquisitions nest inside the BUILD_PROCESSING block.

    The ``main`` git_ref auto-creates a ``main`` edition and updates its
    pointer via ``EditionTrackingService.set_current_build``, which
    acquires an EDITION_UPDATE lock. The recorded event sequence must
    be ``BUILD_PROCESSING.enter -> EDITION_UPDATE.enter ->
    EDITION_UPDATE.exit -> BUILD_PROCESSING.exit`` so the per-edition
    pointer cannot diverge from the build-level state mid-flight.
    """
    logger = _logger()
    mock_store = MockObjectStore()

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-lock-nested",
        )

    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )

    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )
    events = install_recording_lock_service(monkeypatch)

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-lock-nested",
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()
    assert result == "completed"

    # Outer brackets: the BUILD_PROCESSING enter must be the very first
    # recorded event and its exit the very last.
    expected_bp = LockKey.for_build_processing(
        org_id=org.id, project_id=project.id, git_ref="main"
    )
    assert len(events) >= 4
    assert events[0].event == "enter"
    assert events[0].lock_key == expected_bp
    assert events[-1].event == "exit"
    assert events[-1].lock_key == expected_bp

    # At least one EDITION_UPDATE acquire/release pair is fully nested
    # inside the BUILD_PROCESSING block. Each pair's enter precedes its
    # exit, and both indices fall strictly between the outer brackets.
    inner = events[1:-1]
    eu_enter_idx = [
        i
        for i, e in enumerate(inner)
        if e.event == "enter"
        and e.lock_key.lock_class == LockClass.EDITION_UPDATE
    ]
    eu_exit_idx = [
        i
        for i, e in enumerate(inner)
        if e.event == "exit"
        and e.lock_key.lock_class == LockClass.EDITION_UPDATE
    ]
    assert len(eu_enter_idx) >= 1
    assert len(eu_enter_idx) == len(eu_exit_idx)
    for enter_i, exit_i in zip(eu_enter_idx, eu_exit_idx, strict=True):
        assert enter_i < exit_i
        assert inner[enter_i].lock_key == inner[exit_i].lock_key

    # No BUILD_PROCESSING events fire inside the outer brackets — the
    # outer lock is taken once and released once.
    inner_bp = [
        e for e in inner if e.lock_key.lock_class == LockClass.BUILD_PROCESSING
    ]
    assert inner_bp == []


@pytest.mark.asyncio
async def test_build_processing_drives_row_not_yet_stamped(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The delivery-time row shape — queued, no ``backend_job_id`` — is driven.

    Since task #550 the arq enqueue happens *after* the ``queue_jobs``
    row commits, so at the moment a worker is handed the job the row
    exists but has not been stamped with its ``backend_job_id`` yet.
    Resolving the row from ``payload["queue_job_id"]`` is what keeps the
    worker from falling through its "no row at all" tolerance, processing
    the build anyway, and leaving a forever-``queued`` row behind.
    """
    logger = _logger()
    mock_store = MockObjectStore()

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        queue_job = await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
        )
    assert queue_job.backend_job_id is None

    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )
    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    # ``job_id`` is the arq id the dispatcher is about to stamp on the
    # row; no row carries it yet, so a backend_job_id lookup would miss.
    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-arq-unstamped",
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
        "queue_job_id": queue_job.id,
        "queue_job_public_id": serialize_base32_id(queue_job.public_id),
    }

    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get(queue_job.id)
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.phase == "complete"


@pytest.mark.asyncio
async def test_worker_delivery_racing_the_commit_cannot_be_reaped(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A delivery that beats the request still leaves a terminal row.

    Drives the whole race rather than narrowing it: the worker runs from
    *inside* ``QueueBackend.enqueue``, the earliest instant arq could
    hand the job to anyone. Because the enqueue is deferred until after
    the request transaction commits, that worker sees both the build and
    its ``queue_jobs`` row and drives the row to ``completed``.

    A pre-fix enqueue — issued before the row was written and from
    inside the uncommitted transaction — left the worker with nothing to
    find, so the row stayed ``queued`` with a ``backend_job_id`` and the
    reaper's abandoned sweep eventually stamped a *succeeded* build's job
    ``AbandonedQueueJob``. The final reaper tick here, run against a
    backend with no record of the job, is that regression guard.
    """
    logger = _logger()
    mock_store = MockObjectStore()
    mock_arq = MockArqQueue(default_queue_name=_config.arq_queue_name)

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build_store = BuildStore(session=db_session, logger=logger)
        build = await build_store.create(
            project_id=project.id,
            data=BuildCreate(git_ref="main", content_hash=_HASH),
            uploader="testuser",
            project_slug=project.slug,
        )

    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )
    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    delivered: list[str] = []
    original_enqueue = ArqQueueBackend.enqueue

    async def enqueue_and_deliver(
        self: ArqQueueBackend,
        job_type: str,
        payload: dict[str, Any],
        *,
        queue_name: str | None = None,
    ) -> Any:
        enqueued = await original_enqueue(
            self, job_type, payload, queue_name=queue_name
        )
        if job_type == "build_processing":
            worker_client = httpx2.AsyncClient()
            worker_ctx = make_worker_ctx(
                http_client=worker_client, job_id=enqueued.id
            )
            try:
                delivered.append(await build_processing(worker_ctx, payload))
            finally:
                await worker_client.aclose()
        return enqueued

    monkeypatch.setattr(ArqQueueBackend, "enqueue", enqueue_and_deliver)

    factory = Factory(
        session=db_session,
        logger=logger,
        arq_queue=mock_arq,
        default_queue_name=_config.arq_queue_name,
    )
    # Stand in for the PATCH handler: the service body runs inside the
    # request transaction, the handler commits, and only then does the
    # dispatcher hand anything to arq.
    async with db_session.begin():
        service = factory.create_build_service()
        _, queue_job = await service.signal_upload_complete(
            org_slug=org.slug,
            project_slug=project.slug,
            build_id=serialize_base32_id(build.public_id),
        )
        await db_session.commit()
    await factory.queue_dispatcher.dispatch()

    assert delivered == ["completed"]

    # Age the row well past the build_processing threshold so only its
    # terminal status keeps the abandoned sweep off it.
    async for session in db_session_dependency():
        async with session.begin():
            await session.execute(
                update(SqlQueueJob)
                .where(SqlQueueJob.id == queue_job.id)
                .values(date_created=datetime.now(tz=UTC) - timedelta(days=1))
            )
        break

    # A reaper whose backend has no record of the arq job at all — the
    # exact condition the abandoned sweep fails a queued row on.
    reaper_client = httpx2.AsyncClient()
    reaper_ctx = make_worker_ctx(http_client=reaper_client)
    try:
        assert await build_processing_reaper(reaper_ctx) == "completed"
    finally:
        await reaper_client.aclose()

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get(queue_job.id)
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.errors is None


@pytest.mark.asyncio
async def test_build_processing_holds_the_build_across_its_completion(
    app: None,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A DELETE arriving after the guard waits for the completion.

    The worker's mid-upload guard and the completion it protects are two
    statements in one transaction. While the guard read was unlocked, a
    DELETE could commit its ``cancelled`` in between: the guard saw
    ``processing`` and let the worker through, and the completion then
    raised ``InvalidBuildStateError`` inside the very transaction that
    still had to close the queue job out — the #575 failure mode, from
    the other direction (review of PR #583, finding f1).

    Reading the row ``FOR UPDATE`` closes that window. The DELETE parks
    on the lock until the worker commits, then makes its own decision on
    what the worker actually wrote: the build keeps ``completed``, the
    queue job is completed rather than failed, and no ``cancelled`` is
    lost under a later ``completed``.

    The DELETE is driven for real, on its own committed session, from a
    hook between the guard and the completion — the exact window under
    test.
    """
    logger = _logger()
    _manager, events = await build_event_manager(Configuration())

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-delete-after-guard",
        )

    mock_store = MockObjectStore()
    tarball = _make_tarball({"index.html": b"<html>hello</html>"})
    await mock_store.upload_object(
        key=build.staging_key,
        data=tarball,
        content_type="application/gzip",
    )
    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    original_update_inventory = BuildStore.update_inventory
    parked: bool | None = None

    async with (
        db_session_factory() as delete_session,
        db_session_factory() as probe,
    ):
        delete_pid = await backend_pid(delete_session)

        async def run_delete() -> None:
            store = BuildStore(session=delete_session, logger=_logger())
            existing = await store.get_for_update(build_id=build.id)
            assert existing is not None
            if existing.status in (
                BuildStatus.pending,
                BuildStatus.processing,
            ):
                await store.transition_status(
                    build_id=build.id, new_status=BuildStatus.cancelled
                )
            assert await store.soft_delete(build_id=build.id) is True
            await delete_session.commit()

        deleting: asyncio.Future[None] | None = None

        async def racing_update_inventory(
            self: BuildStore, **kwargs: Any
        ) -> Any:
            nonlocal deleting, parked
            if deleting is None:
                deleting = asyncio.ensure_future(run_delete())
                parked = await wait_until_blocked_or_finished(
                    probe, pid=delete_pid, task=deleting
                )
            return await original_update_inventory(self, **kwargs)

        monkeypatch.setattr(
            BuildStore, "update_inventory", racing_update_inventory
        )

        ctx = make_worker_ctx(
            http_client=httpx2.AsyncClient(),
            job_id="test-arq-delete-after-guard",
            events=events,
        )
        payload: dict[str, Any] = {
            "org_id": org.id,
            "org_slug": org.slug,
            "project_slug": project.slug,
            "build_id": build.id,
            "build_public_id": serialize_base32_id(build.public_id),
        }
        try:
            result = await build_processing(ctx, payload)
        finally:
            await ctx["http_client"].aclose()
            if deleting is not None:
                await deleting
            await delete_session.rollback()

    # The DELETE really did have to wait for the worker's lock.
    assert parked is True
    assert result == "completed"

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get_by_backend_job_id(
                "test-arq-delete-after-guard"
            )
            assert job is not None
            # Not ``failed``: nothing raised inside the completion.
            assert job.status == JobStatus.completed

            store = BuildStore(session=session, logger=_logger())
            refreshed = await store.get_by_id(build.id)
            assert refreshed is not None
            assert refreshed.status == BuildStatus.completed
            assert refreshed.object_count == 1
            # The DELETE still took effect; it just did not rewrite the
            # status the worker had already earned.
            assert refreshed.date_deleted is not None
        break


@pytest.mark.asyncio
async def test_staging_delete_runs_after_the_completion_commits(
    app: None,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The staging tarball is dropped outside the builds row lock.

    Deleting the object inside the transaction that completes the build
    holds the ``builds`` row lock across a network call to the object
    store — botocore's default timeouts are 60 s apiece — and every
    ``SELECT ... FOR UPDATE`` reader added by PRD #577 now parks behind
    it: a DELETE request, the stranded-build sweep, a racing worker's
    mid-upload guard. The delete is bookkeeping about an object nobody
    reads again, so it belongs after the commit.

    Asserted from a *separate* session: the completed row is only
    visible to it once this worker's transaction has committed.
    """
    logger = _logger()
    observed: list[BuildStatus | None] = []

    class _ProbingObjectStore(MockObjectStore):
        """Reads the build's committed status as the tarball is deleted."""

        async def delete_object(self, *, key: str) -> None:
            async with db_session_factory() as reader:
                store = BuildStore(session=reader, logger=logger)
                row = await store.get_by_id(build.id)
                observed.append(row.status if row is not None else None)
            await super().delete_object(key=key)

    mock_store = _ProbingObjectStore()

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(db_session, project.id)
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-staging-delete",
        )

    await mock_store.upload_object(
        key=build.staging_key,
        data=_make_tarball({"index.html": b"<html>hi</html>"}),
        content_type="application/gzip",
    )
    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-staging-delete",
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }
    result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"
    assert observed == [BuildStatus.completed]
    assert build.staging_key not in mock_store.objects


@pytest.mark.asyncio
async def test_failed_staging_delete_still_completes_the_build(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A staging-delete failure is logged and does not fail the job.

    The tarball is dead weight the moment the build is completed, and
    the delete now runs after the transaction that says so has
    committed. An object store that refuses it must not turn a finished
    build into a failed one — nor into a retry, which would re-upload
    the whole tree.
    """
    logger = _logger()

    class _RefusingObjectStore(MockObjectStore):
        async def delete_object(self, *, key: str) -> None:
            msg = f"object store refused to delete {key}"
            raise RuntimeError(msg)

    mock_store = _RefusingObjectStore()

    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(db_session, project.id)
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-staging-delete-fails",
        )

    await mock_store.upload_object(
        key=build.staging_key,
        data=_make_tarball({"index.html": b"<html>hi</html>"}),
        content_type="application/gzip",
    )
    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-staging-delete-fails",
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }
    with capture_logs() as logs:
        result = await build_processing(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"
    assert any(
        entry["event"] == "Failed to delete staging tarball" for entry in logs
    )

    async for session in db_session_dependency():
        async with session.begin():
            store = BuildStore(session=session, logger=logger)
            row = await store.get_by_id(build.id)
            assert row is not None
            assert row.status == BuildStatus.completed
            qjs = QueueJobStore(session=session, logger=logger)
            job = await qjs.get_by_backend_job_id("test-staging-delete-fails")
            assert job is not None
            assert job.status == JobStatus.completed


_CONFIGURED_BUILD_TIMEOUT_SECONDS = 1200
"""A ``build_processing_job_timeout_seconds`` other than arq's 300 s.

The cancel tests run under it so the payload's ``timeout_seconds`` can
only match if the job read the setting, not arq's default.
"""


@pytest.mark.parametrize(
    ("started_ago", "expected_reason"),
    [
        pytest.param(None, "worker_shutdown", id="worker_shutdown"),
        pytest.param(
            timedelta(seconds=_CONFIGURED_BUILD_TIMEOUT_SECONDS)
            + timedelta(minutes=1),
            "job_timeout",
            id="job_timeout",
        ),
    ],
)
@pytest.mark.asyncio
async def test_build_processing_cancel_fails_the_job_and_the_build(
    *,
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    started_ago: timedelta | None,
    expected_reason: str,
) -> None:
    """An arq cancel mid-unpack fails the job and its build at once.

    The job is cancelled while it downloads the staging tarball, as its
    arq timeout or a rolling deploy's SIGTERM would catch a large
    upload. Neither row may be left for the reaper — the job
    ``in_progress``, the build ``processing`` — up to eight hours: the
    job fails with a ``CancelledError`` payload whose ``reason`` and
    ``timeout_seconds`` are read against the configured
    ``build_processing_job_timeout_seconds`` arq enforces on it, and the
    build fails with it, the two writes the ``except`` branch makes for
    an error.
    """
    monkeypatch.setattr(
        runtime_config,
        "build_processing_job_timeout_seconds",
        _CONFIGURED_BUILD_TIMEOUT_SECONDS,
    )
    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="main"
        )
        await QueueJobStore(session=db_session, logger=_logger()).create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id="test-arq-build-cancel",
        )
    mock_store = MockObjectStore()
    hang = HangUntilCancelled()
    monkeypatch.setattr(mock_store, "download_object", hang)
    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )
    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(), job_id="test-arq-build-cancel"
    )
    payload: dict[str, Any] = {
        "org_id": org.id,
        "org_slug": org.slug,
        "project_slug": project.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
    }

    async def _backdate() -> None:
        if started_ago is None:
            return
        async for session in db_session_dependency():
            async with session.begin():
                await session.execute(
                    update(SqlQueueJob)
                    .where(
                        SqlQueueJob.backend_job_id == "test-arq-build-cancel"
                    )
                    .values(date_started=func.now() - started_ago)
                )

    task = asyncio.create_task(build_processing(ctx, payload))
    await cancel_when_reached(task, hang.reached, before_cancel=_backdate)
    await ctx["http_client"].aclose()

    async for session in db_session_dependency():
        async with session.begin():
            job = await QueueJobStore(
                session=session, logger=_logger()
            ).get_by_backend_job_id("test-arq-build-cancel")
            assert job is not None
            assert job.status == JobStatus.failed
            assert job.errors is not None
            assert job.errors["type"] == "CancelledError"
            assert job.errors["reason"] == expected_reason
            assert job.errors["timeout_seconds"] == (
                _CONFIGURED_BUILD_TIMEOUT_SECONDS
            )
            refreshed = await BuildStore(
                session=session, logger=_logger()
            ).get_by_id(build.id)
            assert refreshed is not None
            assert refreshed.status == BuildStatus.failed
        break


# ── Reviving lifecycle-deleted editions (PRD #830) ─────────────────────────


async def _stage_build_for_deleted_edition(
    db_session: AsyncSession,
    mock_store: MockObjectStore,
    *,
    reason: TombstoneReason,
    backend_job_id: str,
) -> tuple[Any, Any, Build, int]:
    """Soft-delete a ``feature-x`` draft and stage a new build for its ref.

    Returns the org, the project, the staged ``processing`` build, and
    the deleted edition's id.
    """
    logger = _logger()
    async with db_session.begin():
        org, project = await _setup_org_and_project(db_session)
        edition_store = EditionStore(session=db_session, logger=logger)
        edition = await edition_store.create_internal(
            project_id=project.id,
            slug="feature-x",
            title="feature-x",
            kind=EditionKind.draft,
            tracking_mode=TrackingMode.git_ref,
            tracking_params={"git_ref": "feature/x"},
        )
        assert await edition_store.soft_delete(
            org_id=org.id,
            project_id=project.id,
            slug="feature-x",
            reason=reason,
        )
        build = await _create_build_in_processing(
            db_session, project.id, git_ref="feature/x"
        )
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.create(
            kind=JobKind.build_processing,
            org_id=org.id,
            project_id=project.id,
            build_id=build.id,
            backend_job_id=backend_job_id,
        )

    await mock_store.upload_object(
        key=build.staging_key,
        data=_make_tarball({"index.html": b"<html>back</html>"}),
        content_type="application/gzip",
    )
    return org, project, build, edition.id


@pytest.mark.asyncio
async def test_build_processing_revives_lifecycle_deleted_edition(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A build for a reaped draft's ref revives and republishes it.

    The edition comes back with its id and is treated like a newly
    created one: a ``publish_edition`` job for the new build, a
    ``dashboard_build`` for the project, and one ``edition_lifecycle``
    ``restore`` event. Nothing reaches Sentry.
    """
    mock_store = MockObjectStore()
    mock_arq = MockArqQueue(default_queue_name=_config.arq_queue_name)
    _manager, events = await build_event_manager(Configuration())
    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)
    org, project, build, edition_id = await _stage_build_for_deleted_edition(
        db_session,
        mock_store,
        reason=TombstoneReason.lifecycle_delete,
        backend_job_id="test-arq-revive",
    )
    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        arq_queue=mock_arq,
        job_id="test-arq-revive",
        events=events,
    )
    result = await build_processing(
        ctx,
        {
            "org_id": org.id,
            "org_slug": org.slug,
            "project_slug": project.slug,
            "build_id": build.id,
            "build_public_id": serialize_base32_id(build.public_id),
        },
    )
    await ctx["http_client"].aclose()

    assert result == "completed"
    assert captured == []
    publish_jobs = get_jobs_by_name(
        mock_arq, "publish_edition", queue_name=_config.arq_queue_name
    )
    assert [job.kwargs["payload"]["edition_id"] for job in publish_jobs] == [
        edition_id
    ]
    assert publish_jobs[0].kwargs["payload"]["build_id"] == build.id
    assert (
        count_jobs_by_name(
            mock_arq, "dashboard_build", queue_name=_config.arq_queue_name
        )
        == 1
    )

    publisher = events.edition_lifecycle
    assert isinstance(publisher, MockEventPublisher)
    assert len(publisher.published) == 1
    event = publisher.published[0]
    assert event.organization == org.slug
    assert event.project == project.slug
    assert event.action is LifecycleAction.restore
    assert event.edition_kind is MetricsEditionKind.draft

    async for session in db_session_dependency():
        async with session.begin():
            edition_store = EditionStore(session=session, logger=_logger())
            edition = await edition_store.get_by_id(edition_id)
            assert edition is not None
            assert edition.current_build_id == build.id
            assert edition.publish_status == PublishStatus.pending
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get_by_backend_job_id("test-arq-revive")
            assert job is not None
            assert job.status == JobStatus.completed


@pytest.mark.asyncio
async def test_build_processing_skips_manually_deleted_edition_quietly(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A build for an operator-deleted slug completes, tracking nothing.

    The build is stored and the job completes without errors; the
    edition stays deleted, nothing is published or announced, and —
    unlike the ``lost ON CONFLICT race`` this replaces — nothing is
    captured to Sentry.
    """
    mock_store = MockObjectStore()
    mock_arq = MockArqQueue(default_queue_name=_config.arq_queue_name)
    _manager, events = await build_event_manager(Configuration())
    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)
    org, project, build, edition_id = await _stage_build_for_deleted_edition(
        db_session,
        mock_store,
        reason=TombstoneReason.manual_delete,
        backend_job_id="test-arq-manual",
    )
    monkeypatch.setattr(
        Factory,
        "create_objectstore_for_org",
        _mock_create_objectstore(mock_store),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        arq_queue=mock_arq,
        job_id="test-arq-manual",
        events=events,
    )
    with capture_logs() as logs:
        result = await build_processing(
            ctx,
            {
                "org_id": org.id,
                "org_slug": org.slug,
                "project_slug": project.slug,
                "build_id": build.id,
                "build_public_id": serialize_base32_id(build.public_id),
            },
        )
    await ctx["http_client"].aclose()

    assert result == "completed"
    assert captured == []
    assert any(
        entry["event"]
        == "Edition slug reserved by manual delete; edition not recreated"
        and entry["log_level"] == "warning"
        for entry in logs
    )
    assert count_jobs_by_name(mock_arq, "publish_edition") == 0
    assert count_jobs_by_name(mock_arq, "dashboard_build") == 0
    publisher = events.edition_lifecycle
    assert isinstance(publisher, MockEventPublisher)
    assert publisher.published == []

    async for session in db_session_dependency():
        async with session.begin():
            build_store = BuildStore(session=session, logger=_logger())
            stored = await build_store.get_by_id(build.id)
            assert stored is not None
            assert stored.status == BuildStatus.completed
            edition_store = EditionStore(session=session, logger=_logger())
            assert await edition_store.get_by_id(edition_id) is None
            qjs = QueueJobStore(session=session, logger=_logger())
            job = await qjs.get_by_backend_job_id("test-arq-manual")
            assert job is not None
            assert job.status == JobStatus.completed
