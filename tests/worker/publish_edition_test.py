"""Integration tests for the publish_edition worker function."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import TracebackType
from typing import Any, Self

import httpx2
import pytest
import structlog
from safir.arq import MockArqQueue
from safir.dependencies.db_session import db_session_dependency
from safir.metrics import MockEventPublisher
from safir.testing.sentry import capture_events_fixture, sentry_init_fixture
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.testing import capture_logs

from docverse.models import (
    BuildCreate,
    BuildStatus,
    EditionCreate,
    EditionKind,
    KeeperSyncRunStatus,
    OrganizationCreate,
    ProjectCreate,
    TrackingMode,
)
from docverse.models.queue_enums import PublishStatus
from docverse_server.config import Configuration
from docverse_server.config import config as worker_config
from docverse_server.dbschema.build import SqlBuild
from docverse_server.dbschema.keeper_sync_run import SqlKeeperSyncRun
from docverse_server.dbschema.organization import SqlOrganization
from docverse_server.dbschema.queue_job import SqlQueueJob
from docverse_server.domain.base32id import (
    generate_base32_id,
    serialize_base32_id,
    validate_base32_id,
)
from docverse_server.domain.build import Build
from docverse_server.domain.cache_profile import CacheProfile
from docverse_server.domain.edition import Edition
from docverse_server.domain.edition_build_history import EditionBuildHistory
from docverse_server.domain.edition_pointer import (
    EditionPointer,
    edition_pointer_key,
)
from docverse_server.domain.organization import Organization
from docverse_server.domain.project import Project
from docverse_server.domain.queue import JobKind, JobStatus, QueueJob
from docverse_server.factory import Factory
from docverse_server.metrics import (
    EditionPublishedEvent,
    EditionPublishTrigger,
    MetricsEditionKind,
    build_event_manager,
)
from docverse_server.services.lock_service import LockClass, LockKey
from docverse_server.storage.build_store import BuildStore
from docverse_server.storage.edition_build_history_store import (
    EditionBuildHistoryStore,
)
from docverse_server.storage.edition_store import EditionStore
from docverse_server.storage.editionpublisher import (
    EditionPublisher,
    MockEditionPublisher,
)
from docverse_server.storage.keeper_sync.state_store import TombstoneReason
from docverse_server.storage.keeper_sync_run_store import KeeperSyncRunStore
from docverse_server.storage.organization_store import OrganizationStore
from docverse_server.storage.project_store import ProjectStore
from docverse_server.storage.queue_job_store import QueueJobStore
from docverse_server.worker.functions.publish_edition import publish_edition
from tests.support.arq_cancel import HangUntilCancelled, cancel_when_reached
from tests.support.arq_testing import get_jobs_by_name
from tests.support.lock_service_spy import install_recording_lock_service
from tests.worker.conftest import make_worker_ctx

_HASH = "sha256:" + "a" * 64


class _FailingPublisher:
    """An EditionPublisher whose ``publish`` raises."""

    def __init__(self, exc: Exception) -> None:
        self._exc = exc

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        pass

    async def publish(
        self,
        *,
        project_slug: str,
        edition_slug: str,
        build_public_id: str,
        object_key_prefix: str,
        cache_profile: CacheProfile,
    ) -> None:
        _ = (
            project_slug,
            edition_slug,
            build_public_id,
            object_key_prefix,
            cache_profile,
        )
        raise self._exc

    async def unpublish(
        self,
        *,
        project_slug: str,
        edition_slug: str,
    ) -> None:
        _ = (project_slug, edition_slug)
        raise self._exc

    async def get_pointers(
        self, keys: Sequence[str]
    ) -> Mapping[str, EditionPointer | None]:
        _ = keys
        raise self._exc


@dataclass(slots=True)
class _PurgeObservation:
    """Database state observed at the moment the CDN purge ran."""

    in_transaction: bool
    """Whether the worker's session had an open transaction."""

    publish_status: PublishStatus | None
    """The edition's ``publish_status`` as visible to another session."""

    job_status: JobStatus | None
    """The publish ``queue_jobs`` status as visible to another session."""

    timestamp: float
    """``time.monotonic()`` when the purge was reached."""


class _ProbingCdnCachePurger:
    """A ``CdnCachePurger`` that snapshots database state when it purges.

    The publish burst that motivates deferring the purge (a keeper-sync
    backfill) only exhausts the engine pool when each waiter holds a
    connection while the coalescer serializes and the purger backs off,
    so the load-bearing assertion is that the worker's session is *not*
    in a transaction by the time the purger is reached.
    """

    def __init__(
        self,
        *,
        session: AsyncSession,
        edition_id: int,
        queue_job_id: int,
        observations: list[_PurgeObservation],
    ) -> None:
        self._session = session
        self._edition_id = edition_id
        self._queue_job_id = queue_job_id
        self._observations = observations

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        pass

    async def purge_hostname(self, hostname: str) -> None:
        _ = hostname
        in_transaction = self._session.in_transaction()
        publish_status: PublishStatus | None = None
        job_status: JobStatus | None = None
        # A second session sees only committed rows, so reading the
        # edition here proves the publish transaction already landed.
        async for probe_session in db_session_dependency():
            async with probe_session.begin():
                store = EditionStore(session=probe_session, logger=_logger())
                edition = await store.get_by_id(self._edition_id)
                publish_status = (
                    edition.publish_status if edition is not None else None
                )
                jobs = QueueJobStore(session=probe_session, logger=_logger())
                job = await jobs.get(self._queue_job_id)
                job_status = job.status if job is not None else None
        self._observations.append(
            _PurgeObservation(
                in_transaction=in_transaction,
                publish_status=publish_status,
                job_status=job_status,
                timestamp=time.monotonic(),
            )
        )


def _logger() -> structlog.stdlib.BoundLogger:
    return structlog.get_logger("docverse")  # type: ignore[no-any-return]


def _mock_create_cdn_cache_purger(
    *,
    edition_id: int,
    queue_job_id: int,
    observations: list[_PurgeObservation],
) -> Any:
    """Return a patched ``create_cdn_cache_purger_for_org``."""

    async def _create(
        self: Factory,
        *,
        org_id: int,
        service_label: str,
    ) -> Any:
        _ = (org_id, service_label)
        # Mimic the real helper's database access: resolving an org's
        # CDN credentials reads the database, so resolving the purger
        # outside an explicit ``session.begin()`` block would autobegin
        # a transaction and break the worker's next one — the same
        # failure production would see.
        await self._session.execute(select(1))
        return _ProbingCdnCachePurger(
            session=self._session,
            edition_id=edition_id,
            queue_job_id=queue_job_id,
            observations=observations,
        )

    return _create


def _mock_create_edition_publisher(
    publisher: EditionPublisher,
) -> Any:
    """Return a patched ``create_edition_publisher_for_org`` that
    returns the given publisher.
    """

    async def _create(
        self: Factory,
        *,
        org_id: int,
        service_label: str,
    ) -> EditionPublisher:
        _ = (self, org_id, service_label)
        return publisher

    return _create


async def _setup_publish_scenario(
    db_session: AsyncSession,
    *,
    org_slug: str,
    cdn_service_label: str | None,
    backend_job_id: str,
    keeper_sync_run_id: int | None = None,
) -> tuple[
    Organization,
    Project,
    Edition,
    Build,
    EditionBuildHistory,
    QueueJob,
]:
    """Create org, project, edition, build, history entry, and queue job.

    When ``keeper_sync_run_id`` is supplied the publish ``QueueJob`` is
    attributed to that keeper-sync run (mirroring the backfill path), so
    completing the publish drives the run terminal.
    """
    logger = _logger()
    org_store = OrganizationStore(session=db_session, logger=logger)
    proj_store = ProjectStore(session=db_session, logger=logger)
    edition_store = EditionStore(session=db_session, logger=logger)
    history_store = EditionBuildHistoryStore(session=db_session, logger=logger)
    build_store = BuildStore(session=db_session, logger=logger)
    queue_job_store = QueueJobStore(session=db_session, logger=logger)

    org = await org_store.create(
        OrganizationCreate(
            slug=org_slug,
            title="Publish Org",
            base_domain=f"{org_slug}.example.com",
        )
    )
    if cdn_service_label is not None:
        await db_session.execute(
            update(SqlOrganization)
            .where(SqlOrganization.id == org.id)
            .values(cdn_service_label=cdn_service_label)
        )
        await db_session.flush()
    project = await proj_store.create(
        org_id=org.id,
        data=ProjectCreate(
            slug="pub-proj",
            title="Publish Project",
            source_url="https://example.com/example/repo",
        ),
    )
    edition = await edition_store.create(
        project_id=project.id,
        data=EditionCreate(
            slug="main",
            title="Latest",
            kind=EditionKind.release,
            tracking_mode=TrackingMode.git_ref,
            tracking_params={"git_ref": "main"},
        ),
    )
    build = await build_store.create(
        project_id=project.id,
        data=BuildCreate(git_ref="main", content_hash=_HASH),
        uploader="testuser",
        project_slug=project.slug,
    )
    await build_store.transition_status(
        build_id=build.id, new_status=BuildStatus.processing
    )
    await build_store.transition_status(
        build_id=build.id, new_status=BuildStatus.completed
    )
    refreshed_build = await build_store.get_by_id(build.id)
    assert refreshed_build is not None
    # Every producer repoints the edition before it enqueues, so the
    # job's build is the one the edition points at when the job runs.
    pointed_edition = (
        await edition_store.set_current_build(
            edition_id=edition.id, build_id=refreshed_build.id
        )
    ).edition
    assert pointed_edition is not None
    history_entry = await history_store.record(
        edition_id=edition.id, build_id=refreshed_build.id
    )
    queue_job = await queue_job_store.create(
        kind=JobKind.publish_edition,
        org_id=org.id,
        project_id=project.id,
        build_id=refreshed_build.id,
        edition_id=edition.id,
        backend_job_id=backend_job_id,
        keeper_sync_run_id=keeper_sync_run_id,
    )
    return (
        org,
        project,
        pointed_edition,
        refreshed_build,
        history_entry,
        queue_job,
    )


async def _add_completed_build(
    db_session: AsyncSession, *, project: Project, git_ref: str
) -> Build:
    """Create another completed build for ``project``."""
    build_store = BuildStore(session=db_session, logger=_logger())
    build = await build_store.create(
        project_id=project.id,
        data=BuildCreate(git_ref=git_ref, content_hash=_HASH),
        uploader="testuser",
        project_slug=project.slug,
    )
    for status in (BuildStatus.processing, BuildStatus.completed):
        await build_store.transition_status(
            build_id=build.id, new_status=status
        )
    refreshed = await build_store.get_by_id(build.id)
    assert refreshed is not None
    return refreshed


async def _roll_edition_and_queue_publish(
    db_session: AsyncSession,
    *,
    org: Organization,
    project: Project,
    edition: Edition,
    build: Build,
    backend_job_id: str,
) -> tuple[EditionBuildHistory, QueueJob]:
    """Repoint ``edition`` at ``build`` and queue its publish.

    The rows an API rollback leaves behind before its ``publish_edition``
    job is delivered: the pointer moved, a fresh ``pending`` history row
    at position 1, and a queued ``QueueJob`` for the pair. The job's
    payload is the caller's to build, with ``history_id`` naming the
    returned row.
    """
    logger = _logger()
    edition_store = EditionStore(session=db_session, logger=logger)
    history_store = EditionBuildHistoryStore(session=db_session, logger=logger)
    queue_job_store = QueueJobStore(session=db_session, logger=logger)
    repointed = (
        await edition_store.set_current_build(
            edition_id=edition.id, build_id=build.id, skip_date_guard=True
        )
    ).edition
    assert repointed is not None
    await edition_store.set_publish_status(
        edition_id=edition.id, status=PublishStatus.pending
    )
    history_entry = await history_store.record(
        edition_id=edition.id, build_id=build.id
    )
    await history_store.set_publish_status(
        history_id=history_entry.id, status=PublishStatus.pending
    )
    queue_job = await queue_job_store.create(
        kind=JobKind.publish_edition,
        org_id=org.id,
        project_id=project.id,
        build_id=build.id,
        edition_id=edition.id,
        backend_job_id=backend_job_id,
    )
    return history_entry, queue_job


def _make_payload(
    *,
    org: Organization,
    project: Project,
    edition: Edition,
    build: Build,
    queue_job: QueueJob,
    trigger: str | None = None,
    history_id: int | None = None,
    ltd_date_rebuilt: str | None = None,
) -> dict[str, Any]:
    """Build a ``publish_edition`` payload.

    ``history_id`` is omitted when not given, which is the shape of a
    payload minted before the key existed — the fallback the worker
    still has to honour for jobs queued across the deploy. So is
    ``ltd_date_rebuilt``, which only a fresh keeper-sync visit sets.
    """
    payload: dict[str, Any] = {
        "org_id": org.id,
        "project_slug": project.slug,
        "edition_id": edition.id,
        "edition_slug": edition.slug,
        "build_id": build.id,
        "build_public_id": serialize_base32_id(build.public_id),
        "queue_job_id": queue_job.id,
        "queue_job_public_id": serialize_base32_id(queue_job.public_id),
    }
    if history_id is not None:
        payload["history_id"] = history_id
    if trigger is not None:
        payload["trigger"] = trigger
    if ltd_date_rebuilt is not None:
        payload["ltd_date_rebuilt"] = ltd_date_rebuilt
    return payload


async def _seed_keeper_sync_run(
    db_session: AsyncSession, *, org_id: int
) -> int:
    """Seed an ``in_progress`` keeper-sync run to attribute a publish to."""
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


@pytest.mark.asyncio
async def test_publish_edition_success_lifecycle(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Success path: pending → publishing → published with publisher call."""
    logger = _logger()
    mock_publisher = MockEditionPublisher()

    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            history_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="pub-success-org",
            cdn_service_label="cdn-prod",
            backend_job_id="test-publish-arq-1",
        )

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(mock_publisher),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-publish-arq-1",
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
    )
    queue_job_public_id = serialize_base32_id(queue_job.public_id)

    with capture_logs() as captured:
        result = await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"
    # Log records bind ``queue_job_id`` to the base32 public ID, never the
    # integer database id.
    bound_ids = {
        event.get("queue_job_id")
        for event in captured
        if "queue_job_id" in event
    }
    assert bound_ids == {queue_job_public_id}
    assert queue_job.id not in bound_ids
    assert len(mock_publisher.calls) == 1
    call = mock_publisher.calls[0]
    assert call.project_slug == project.slug
    assert call.edition_slug == edition.slug
    assert call.build_public_id == serialize_base32_id(build.public_id)
    assert call.object_key_prefix == build.storage_prefix

    async for session in db_session_dependency():
        async with session.begin():
            ed_store = EditionStore(session=session, logger=logger)
            refreshed_ed = await ed_store.get_by_slug(
                project_id=project.id, slug=edition.slug
            )
            assert refreshed_ed is not None
            assert refreshed_ed.publish_status == PublishStatus.published

            hist_store = EditionBuildHistoryStore(
                session=session, logger=logger
            )
            entries = await hist_store.list_by_edition(edition.id)
            assert entries
            assert entries[0].publish_status == PublishStatus.published

            qjs = QueueJobStore(session=session, logger=logger)
            job = await qjs.get(queue_job.id)
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.phase == "publishing"
            assert job.date_started is not None
            assert job.date_completed is not None
            _ = history_entry


@pytest.mark.asyncio
async def test_publish_edition_marks_the_most_recent_history_row(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A duplicated pair's position-1 row is the one that ends published.

    ``EditionService.rollback`` records a fresh history row for a pair
    the edition already served, so the publish it enqueues runs against
    two rows for the same ``(edition, build)``. The reconciliation
    planner reads the position-1 row, so the publish has to mark that
    one: marking the older row would leave the newest reading
    ``pending`` and every reconcile tick re-driving a publish that had
    already happened.
    """
    logger = _logger()
    mock_publisher = MockEditionPublisher()

    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            older_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="pub-rollback-org",
            cdn_service_label="cdn-prod",
            backend_job_id="test-publish-arq-rollback",
        )
        history_store = EditionBuildHistoryStore(
            session=db_session, logger=logger
        )
        # The pair as an earlier publish left it...
        await history_store.set_publish_status(
            history_id=older_entry.id, status=PublishStatus.published
        )
        # ...and the row ``rollback`` inserts when it repoints the
        # edition back at that same build.
        newer_entry = await history_store.record(
            edition_id=edition.id, build_id=build.id
        )
        await history_store.set_publish_status(
            history_id=newer_entry.id, status=PublishStatus.pending
        )

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(mock_publisher),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-publish-arq-rollback",
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
        trigger=EditionPublishTrigger.rollback.value,
    )

    result = await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"
    async for session in db_session_dependency():
        async with session.begin():
            entries = await EditionBuildHistoryStore(
                session=session, logger=logger
            ).list_by_edition(edition.id)
    assert [entry.position for entry in entries] == [1, 2]
    assert entries[0].id == newer_entry.id
    assert entries[0].publish_status == PublishStatus.published


@pytest.mark.asyncio
async def test_publish_edition_publishes_edition_published(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A successful publish emits one ``edition_published`` metric event."""
    mock_publisher = MockEditionPublisher()
    _manager, events = await build_event_manager(Configuration())

    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            _history_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="pub-metrics-org",
            cdn_service_label="cdn-prod",
            backend_job_id="test-publish-arq-metrics",
        )

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(mock_publisher),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-publish-arq-metrics",
        events=events,
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
    )

    result = await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()
    assert result == "completed"

    publisher = events.edition_published
    assert isinstance(publisher, MockEventPublisher)
    assert len(publisher.published) == 1
    event = publisher.published[0]
    assert event.organization == org.slug
    assert event.project == project.slug
    # The scenario edition is ``EditionKind.release``; the worker maps it
    # to the dedicated metrics enum.
    assert event.edition_kind == MetricsEditionKind.release
    # No keeper_sync_run_id on the queue job => a build-driven publish.
    assert event.trigger == EditionPublishTrigger.build
    assert event.elapsed >= timedelta(0)
    # The build fan-out's payload names no LTD rebuild to measure from.
    assert event.ltd_lag is None


async def _publish_capturing_edition_published(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    *,
    org_slug: str,
    ltd_date_rebuilt: datetime,
) -> tuple[EditionPublishedEvent, datetime, datetime]:
    """Publish a job whose payload carries ``ltd_date_rebuilt``.

    Returns the one ``edition_published`` event recorded, bracketed by
    the wall-clock times read just before and just after the job ran:
    the lag the worker computes at its success terminal has to fall
    between ``before - ltd_date_rebuilt`` and ``after - ltd_date_rebuilt``.
    """
    _manager, events = await build_event_manager(Configuration())
    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            _history_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug=org_slug,
            cdn_service_label="cdn-prod",
            backend_job_id=f"test-publish-arq-{org_slug}",
        )
    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(MockEditionPublisher()),
    )
    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id=f"test-publish-arq-{org_slug}",
        events=events,
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
        ltd_date_rebuilt=ltd_date_rebuilt.isoformat(),
    )

    before = datetime.now(tz=UTC)
    result = await publish_edition(ctx, payload)
    after = datetime.now(tz=UTC)
    await ctx["http_client"].aclose()
    assert result == "completed"

    publisher = events.edition_published
    assert isinstance(publisher, MockEventPublisher)
    assert len(publisher.published) == 1
    return publisher.published[0], before, after


@pytest.mark.asyncio
async def test_publish_edition_reports_ltd_lag_from_payload(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A payload naming LTD's rebuild reports the lag to the success.

    Keeper-sync puts the ``date_rebuilt`` it imported into the payload
    so the dashboard can chart how long an LTD rebuild takes to reach
    the CDN; the worker measures it at the publish's success terminal.
    """
    rebuilt = datetime.now(tz=UTC) - timedelta(minutes=90)

    event, before, after = await _publish_capturing_edition_published(
        db_session,
        monkeypatch,
        org_slug="pub-lag-org",
        ltd_date_rebuilt=rebuilt,
    )

    assert event.ltd_lag is not None
    assert before - rebuilt <= event.ltd_lag <= after - rebuilt


@pytest.mark.asyncio
async def test_publish_edition_reports_negative_ltd_lag_unclamped(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An LTD clock ahead of Docverse's shows up as a negative lag.

    Clamping to zero would hide the skew between the two services'
    clocks behind what looks like an instant publish.
    """
    rebuilt = datetime.now(tz=UTC) + timedelta(minutes=10)

    event, before, after = await _publish_capturing_edition_published(
        db_session,
        monkeypatch,
        org_slug="pub-skew-org",
        ltd_date_rebuilt=rebuilt,
    )

    assert event.ltd_lag is not None
    assert event.ltd_lag < timedelta(0)
    assert before - rebuilt <= event.ltd_lag <= after - rebuilt


@pytest.mark.asyncio
async def test_publish_edition_rollback_trigger(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A rollback-driven publish reports ``trigger=rollback``.

    The rollback handler enqueues ``publish_edition`` with no
    ``keeper_sync_run_id`` but tags its payload ``trigger=rollback``
    (SQR-112 D7), so the ``edition_published`` metric must distinguish it
    from the ordinary build fan-out.
    """
    mock_publisher = MockEditionPublisher()
    _manager, events = await build_event_manager(Configuration())

    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            _history_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="pub-rollback-org",
            cdn_service_label="cdn-prod",
            backend_job_id="test-publish-arq-rollback",
        )

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(mock_publisher),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-publish-arq-rollback",
        events=events,
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
        trigger=EditionPublishTrigger.rollback.value,
    )

    result = await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()
    assert result == "completed"

    publisher = events.edition_published
    assert isinstance(publisher, MockEventPublisher)
    assert len(publisher.published) == 1
    assert publisher.published[0].trigger == EditionPublishTrigger.rollback
    # A rollback repoints onto an old build; nothing was rebuilt in LTD.
    assert publisher.published[0].ltd_lag is None


@pytest.mark.asyncio
async def test_publish_edition_finalises_keeper_sync_run_succeeded(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A run's last publish completing emits ``success=True`` run-completed.

    Attributes the publish job to a keeper-sync run as its only child, so
    completing the publish drives the run to ``succeeded`` and the worker
    publishes one ``keeper_sync_run_completed`` with ``success=True`` —
    covering the ``publish_edition`` finaliser wiring and the clean
    success branch (the keeper_sync_project test only covers
    ``partial_failure``).
    """
    mock_publisher = MockEditionPublisher()
    _manager, events = await build_event_manager(Configuration())

    async with db_session.begin():
        org_store = OrganizationStore(session=db_session, logger=_logger())
        org_seed = await org_store.create(
            OrganizationCreate(
                slug="pub-run-org",
                title="Run Org",
                base_domain="pub-run-org.example.com",
            )
        )
        run_id = await _seed_keeper_sync_run(db_session, org_id=org_seed.id)

    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            _history_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="pub-run-attrib-org",
            cdn_service_label="cdn-prod",
            backend_job_id="test-publish-arq-run",
            keeper_sync_run_id=run_id,
        )

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(mock_publisher),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-publish-arq-run",
        events=events,
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
    )

    result = await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()
    assert result == "completed"

    publisher = events.keeper_sync_run_completed
    assert isinstance(publisher, MockEventPublisher)
    assert len(publisher.published) == 1
    event = publisher.published[0]
    # A keeper-sync run is org-scoped, so it carries no project.
    assert event.project is None
    assert event.success is True
    assert event.total_count == 1
    assert event.succeeded_count == 1
    assert event.failed_count == 0
    assert event.elapsed >= timedelta(0)

    # The run row itself reached the terminal succeeded status.
    async for session in db_session_dependency():
        async with session.begin():
            run_store = KeeperSyncRunStore(session=session, logger=_logger())
            run = await run_store.get(run_id)
            assert run is not None
            assert run.status == KeeperSyncRunStatus.succeeded


@pytest.mark.asyncio
async def test_publish_edition_failure_lifecycle(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Failure path: publish_status=failed + queue_job failed with errors."""
    logger = _logger()
    boom = RuntimeError("publisher exploded")
    failing_publisher = _FailingPublisher(boom)

    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            _history_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="pub-fail-org",
            cdn_service_label="cdn-prod",
            backend_job_id="test-publish-arq-fail",
        )

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(failing_publisher),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-publish-arq-fail",
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
    )

    result = await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "failed"

    async for session in db_session_dependency():
        async with session.begin():
            ed_store = EditionStore(session=session, logger=logger)
            refreshed_ed = await ed_store.get_by_slug(
                project_id=project.id, slug=edition.slug
            )
            assert refreshed_ed is not None
            assert refreshed_ed.publish_status == PublishStatus.failed

            hist_store = EditionBuildHistoryStore(
                session=session, logger=logger
            )
            entries = await hist_store.list_by_edition(edition.id)
            assert entries
            assert entries[0].publish_status == PublishStatus.failed

            qjs = QueueJobStore(session=session, logger=logger)
            job = await qjs.get(queue_job.id)
            assert job is not None
            assert job.status == JobStatus.failed
            assert job.errors is not None
            assert "publisher exploded" in job.errors.get("message", "")
            assert job.errors.get("type") == "RuntimeError"


@pytest.mark.asyncio
async def test_publish_edition_no_cdn_shortcut(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Org without cdn_service_label marks published without a publisher."""
    logger = _logger()

    async def _provider_raises(
        self: Factory,
        *,
        org_id: int,
        service_label: str,
    ) -> Any:
        _ = (self, org_id, service_label)
        msg = "publisher provider must not be called"
        raise AssertionError(msg)

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _provider_raises,
    )

    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            _history_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="no-cdn-worker-org",
            cdn_service_label=None,
            backend_job_id="test-publish-arq-nocdn",
        )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-publish-arq-nocdn",
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
    )

    result = await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"

    async for session in db_session_dependency():
        async with session.begin():
            ed_store = EditionStore(session=session, logger=logger)
            refreshed_ed = await ed_store.get_by_slug(
                project_id=project.id, slug=edition.slug
            )
            assert refreshed_ed is not None
            assert refreshed_ed.publish_status == PublishStatus.published

            hist_store = EditionBuildHistoryStore(
                session=session, logger=logger
            )
            entries = await hist_store.list_by_edition(edition.id)
            assert entries
            assert entries[0].publish_status == PublishStatus.published

            qjs = QueueJobStore(session=session, logger=logger)
            job = await qjs.get(queue_job.id)
            assert job is not None
            assert job.status == JobStatus.completed


_config = Configuration()


@pytest.mark.asyncio
async def test_publish_edition_success_enqueues_dashboard_build(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Success finalize enqueues exactly one dashboard_build QueueJob."""
    mock_publisher = MockEditionPublisher()

    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            _history_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="pub-dash-org",
            cdn_service_label="cdn-prod",
            backend_job_id="test-publish-arq-dash",
        )

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(mock_publisher),
    )

    mock_arq = MockArqQueue(default_queue_name=_config.arq_queue_name)
    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        arq_queue=mock_arq,
        job_id="test-publish-arq-dash",
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
    )

    result = await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"

    async for session in db_session_dependency():
        async with session.begin():
            dash_rows = await session.execute(
                select(SqlQueueJob).where(
                    SqlQueueJob.kind == JobKind.dashboard_build.value
                )
            )
            rows = list(dash_rows.scalars().all())
            assert len(rows) == 1
            assert rows[0].org_id == org.id
            assert rows[0].project_id == project.id

    dashboard_jobs = get_jobs_by_name(mock_arq, "dashboard_build")
    assert len(dashboard_jobs) == 1
    dash_payload = dashboard_jobs[0].kwargs["payload"]
    assert dash_payload["org_id"] == org.id
    assert dash_payload["project_id"] == project.id
    assert dash_payload["project_slug"] == project.slug


@pytest.mark.asyncio
async def test_publish_edition_failure_does_not_enqueue_dashboard(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed publish_edition does not enqueue a dashboard_build."""
    failing_publisher = _FailingPublisher(RuntimeError("publisher exploded"))

    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            _history_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="pub-dash-fail-org",
            cdn_service_label="cdn-prod",
            backend_job_id="test-publish-arq-dash-fail",
        )

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(failing_publisher),
    )

    mock_arq = MockArqQueue(default_queue_name=_config.arq_queue_name)
    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        arq_queue=mock_arq,
        job_id="test-publish-arq-dash-fail",
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
    )

    result = await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "failed"

    async for session in db_session_dependency():
        async with session.begin():
            dash_rows = await session.execute(
                select(SqlQueueJob).where(
                    SqlQueueJob.kind == JobKind.dashboard_build.value
                )
            )
            assert list(dash_rows.scalars().all()) == []

    assert get_jobs_by_name(mock_arq, "dashboard_build") == []


class _RecordingMockEditionPublisher(MockEditionPublisher):
    """``MockEditionPublisher`` that timestamps each ``publish`` call."""

    def __init__(self, publish_timestamps: list[float]) -> None:
        super().__init__()
        self._publish_timestamps = publish_timestamps

    async def publish(
        self,
        *,
        project_slug: str,
        edition_slug: str,
        build_public_id: str,
        object_key_prefix: str,
        cache_profile: CacheProfile,
    ) -> None:
        self._publish_timestamps.append(time.monotonic())
        await super().publish(
            project_slug=project_slug,
            edition_slug=edition_slug,
            build_public_id=build_public_id,
            object_key_prefix=object_key_prefix,
            cache_profile=cache_profile,
        )


@pytest.mark.asyncio
async def test_publish_edition_acquires_edition_update_lock(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """publish_edition takes EDITION_UPDATE before invoking the publisher.

    Verifies the worker wires the lock to the correct
    ``LockKey.for_edition_update`` for the resolved
    ``(org_id, project_id, edition_id)`` tuple, and that the spy
    publisher's ``publish`` call (the externally observable CDN
    mutation) happens strictly after the EDITION_UPDATE acquire.
    """
    publish_timestamps: list[float] = []
    mock_publisher = _RecordingMockEditionPublisher(
        publish_timestamps=publish_timestamps
    )

    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            _history_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="pub-lock-org",
            cdn_service_label="cdn-prod",
            backend_job_id="test-publish-arq-lock",
        )

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(mock_publisher),
    )
    events = install_recording_lock_service(monkeypatch)

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-publish-arq-lock",
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
    )

    result = await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()
    assert result == "completed"

    expected = LockKey.for_edition_update(
        org_id=org.id, project_id=project.id, edition_id=edition.id
    )
    eu_enters = [
        e
        for e in events
        if e.event == "enter"
        and e.lock_key.lock_class == LockClass.EDITION_UPDATE
    ]
    assert len(eu_enters) == 1
    assert eu_enters[0].lock_key == expected

    assert publish_timestamps, "expected publisher.publish to be called"
    eu_enter_ts = eu_enters[0].timestamp
    assert all(ts > eu_enter_ts for ts in publish_timestamps)


async def _run_publish_with_purge_probe(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    *,
    org_slug: str,
    backend_job_id: str,
) -> list[_PurgeObservation]:
    """Run one ``publish_edition`` job against a probing CDN purger."""
    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            _history_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug=org_slug,
            cdn_service_label="cdn-prod",
            backend_job_id=backend_job_id,
        )

    observations: list[_PurgeObservation] = []
    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(MockEditionPublisher()),
    )
    monkeypatch.setattr(
        Factory,
        "create_cdn_cache_purger_for_org",
        _mock_create_cdn_cache_purger(
            edition_id=edition.id,
            queue_job_id=queue_job.id,
            observations=observations,
        ),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id=backend_job_id,
        cdn_purge_enabled=True,
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
    )

    result = await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()
    assert result == "completed"
    assert observations, "expected the purger to be reached"
    return observations


@pytest.mark.asyncio
async def test_publish_edition_purges_with_no_open_transaction(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The CDN purge is awaited with no database transaction open.

    The purge queues behind the process-wide per-hostname coalescer and
    can then sit in the purger's own retry backoff for tens of seconds.
    Holding an idle-in-transaction connection across that wait is what
    exhausts the async engine pool during a same-hostname publish burst.
    """
    observations = await _run_publish_with_purge_probe(
        db_session,
        monkeypatch,
        org_slug="pub-purge-txn-org",
        backend_job_id="test-publish-arq-purge-txn",
    )

    assert [o.in_transaction for o in observations] == [False]


@pytest.mark.asyncio
async def test_publish_edition_commits_publish_state_before_purging(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The edition reaches ``published`` before the purge is attempted."""
    observations = await _run_publish_with_purge_probe(
        db_session,
        monkeypatch,
        org_slug="pub-purge-commit-org",
        backend_job_id="test-publish-arq-purge-commit",
    )

    assert [o.publish_status for o in observations] == [
        PublishStatus.published
    ]


@pytest.mark.asyncio
async def test_publish_edition_purges_after_releasing_edition_lock(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The EDITION_UPDATE advisory lock is released before the purge runs.

    ``LockService.acquire`` pins a dedicated ``engine.connect()`` for the
    whole block, and keeper-sync takes the *same* key in ``sync_build``
    and ``_ensure_aggregate_edition``. A publish parked in the purger's
    rate-limit backoff (up to four attempts x a 10 s clamped
    ``Retry-After``) therefore used to block the sync worker's next
    import of that edition while holding a pool connection it does not
    need — the purge touches no database at all.
    """
    events = install_recording_lock_service(monkeypatch)

    observations = await _run_publish_with_purge_probe(
        db_session,
        monkeypatch,
        org_slug="pub-purge-lock-org",
        backend_job_id="test-publish-arq-purge-lock",
    )

    edition_lock_exits = [
        e
        for e in events
        if e.event == "exit"
        and e.lock_key.lock_class == LockClass.EDITION_UPDATE
    ]
    assert len(edition_lock_exits) == 1
    assert observations[0].timestamp > edition_lock_exits[0].timestamp


@pytest.mark.asyncio
async def test_publish_edition_completes_queue_job_before_purging(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The queue job is already terminal when the purge is attempted.

    The purge is the one step that can sleep for tens of seconds, so it
    is also the step arq's per-job timeout is most likely to cancel.
    Committing the completion first means the cancellation can only cost
    the (best-effort) purge, never strand a committed publish as
    ``in_progress`` until the reaper fails it hours later.
    """
    observations = await _run_publish_with_purge_probe(
        db_session,
        monkeypatch,
        org_slug="pub-purge-job-org",
        backend_job_id="test-publish-arq-purge-job",
    )

    assert [o.job_status for o in observations] == [JobStatus.completed]


class _CancellingCdnCachePurger:
    """A ``CdnCachePurger`` whose purge is cancelled mid-flight.

    Stands in for arq's per-job timeout firing while the purger sleeps
    out a Cloudflare 429 backoff. ``CancelledError`` is a
    ``BaseException``, so it escapes ``purge_cdn_cache``'s best-effort
    ``except Exception``.
    """

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        pass

    async def purge_hostname(self, hostname: str) -> None:
        _ = hostname
        raise asyncio.CancelledError


@pytest.mark.asyncio
async def test_publish_edition_survives_cancellation_during_purge(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A publish cancelled during its purge still reports terminal state.

    Regression for the ``publish_edition`` timeout budget: a job that
    committed its publish and was then cancelled inside the purge must
    leave the ``queue_jobs`` row terminal, not ``in_progress`` for the
    reaper to fail up to four hours later.
    """
    logger = _logger()

    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            _history_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="pub-purge-cancel-org",
            cdn_service_label="cdn-prod",
            backend_job_id="test-publish-arq-purge-cancel",
        )

    async def _create_purger(
        self: Factory,
        *,
        org_id: int,
        service_label: str,
    ) -> Any:
        _ = (self, org_id, service_label)
        return _CancellingCdnCachePurger()

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(MockEditionPublisher()),
    )
    monkeypatch.setattr(
        Factory, "create_cdn_cache_purger_for_org", _create_purger
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-publish-arq-purge-cancel",
        cdn_purge_enabled=True,
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
    )

    with pytest.raises(asyncio.CancelledError):
        await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=logger)
            job = await qjs.get(queue_job.id)
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.date_completed is not None

            ed_store = EditionStore(session=session, logger=logger)
            refreshed_ed = await ed_store.get_by_id(edition.id)
            assert refreshed_ed is not None
            assert refreshed_ed.publish_status == PublishStatus.published


@pytest.mark.asyncio
async def test_publish_edition_skips_purge_by_default(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With purging off (the default), a long-profile publish never
    resolves a purger and still completes.

    This is the state production ships in: the Worker does not edge-cache
    edition responses yet, so the purge would only spend Cloudflare's
    purge rate limit (docverse#683). The flag travels from
    ``WorkerFactoryBuilder`` through ``Factory`` to the publishing
    service, so this exercises the whole wiring rather than the service
    alone.
    """
    logger = _logger()

    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            _history_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="pub-purge-off-org",
            cdn_service_label="cdn-prod",
            backend_job_id="test-publish-arq-purge-off",
        )

    async def _create_purger(
        self: Factory,
        *,
        org_id: int,
        service_label: str,
    ) -> Any:
        _ = (self, org_id, service_label)
        msg = "purger must not be resolved while purging is disabled"
        raise AssertionError(msg)

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(MockEditionPublisher()),
    )
    monkeypatch.setattr(
        Factory, "create_cdn_cache_purger_for_org", _create_purger
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-publish-arq-purge-off",
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
    )

    with capture_logs() as logs:
        result = await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()
    assert result == "completed"
    assert not [e for e in logs if e["event"] == "CDN cache purge failed"]
    assert not [e for e in logs if e["event"] == "Purged CDN cache"]

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=logger)
            job = await qjs.get(queue_job.id)
            assert job is not None
            assert job.status == JobStatus.completed

            ed_store = EditionStore(session=session, logger=logger)
            refreshed_ed = await ed_store.get_by_id(edition.id)
            assert refreshed_ed is not None
            assert refreshed_ed.publish_status == PublishStatus.published


@pytest.mark.asyncio
async def test_publish_edition_reaped_row_with_deleted_edition_skips(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reaped row whose edition is gone skips instead of raising.

    Task #551: the reap/deliver race the late-delivery guard absorbs and
    the ``lifecycle_eval`` soft-delete arrive together. The abandoned
    sweep fails the ``queue_jobs`` row, ``lifecycle_eval`` soft-deletes
    the edition it pointed at, and arq only then delivers the job.
    Because ``EditionStore.get_by_slug`` filters ``date_deleted IS
    NULL``, resolving the job's resources before the guard raised
    ``NotFoundError`` into Sentry for a race the guard exists to
    swallow. The guard now runs first, so the delivery is a logged skip
    with no exception and no Sentry event.
    """
    logger = _logger()
    mock_publisher = MockEditionPublisher()

    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            _history_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="pub-reaped-org",
            cdn_service_label="cdn-prod",
            backend_job_id="test-publish-arq-reaped",
        )
        # The abandoned sweep failed the row between enqueue and this
        # (late) delivery...
        queue_job_store = QueueJobStore(session=db_session, logger=logger)
        await queue_job_store.fail(
            queue_job.id,
            errors={
                "message": "Abandoned publish_edition",
                "type": "AbandonedQueueJob",
            },
        )
        # ...and lifecycle_eval then soft-deleted the edition it named.
        edition_store = EditionStore(session=db_session, logger=logger)
        deleted = await edition_store.soft_delete(
            org_id=org.id,
            project_id=project.id,
            slug=edition.slug,
            reason=TombstoneReason.lifecycle_delete,
        )
        assert deleted is True

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(mock_publisher),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-publish-arq-reaped",
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
    )
    queue_job_public_id = serialize_base32_id(queue_job.public_id)

    with sentry_init_fixture() as init:
        init(environment="test")
        sentry_events = capture_events_fixture(monkeypatch)()
        with capture_logs() as captured:
            result = await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "skipped"

    warnings = [
        event
        for event in captured
        if event.get("log_level") == "warning"
        and event.get("queue_job_status") == JobStatus.failed.value
    ]
    assert len(warnings) == 1
    assert warnings[0]["queue_job_id"] == queue_job_public_id
    assert warnings[0]["queue_job_kind"] == JobKind.publish_edition.value

    # A reaped row is expected fallout, so the skip stays log-only.
    assert sentry_events.errors == []

    # Nothing published, and the terminal row is untouched.
    assert mock_publisher.calls == []
    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=logger)
            job = await qjs.get(queue_job.id)
            assert job is not None
            assert job.status == JobStatus.failed
            assert job.date_started is None
            assert job.phase is None


@pytest.mark.asyncio
async def test_publish_edition_deleted_build_skips(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A build deleted between tracking and publish writes no pointer.

    PRD #596 "Pointer race": tracking commits the edition pointer and
    enqueues the publish, and a DELETE can land in the window before the
    worker picks the job up. Publishing anyway would put a KV pointer at
    a ``storage_prefix`` the ``purgatory_cleanup`` sweep is entitled to
    reclaim, so the re-read inside the ``EDITION_UPDATE`` lock retires
    the job instead: ``completed`` carrying ``deleted_skipped``, with
    nothing published and the history entry left where tracking put it.
    """
    logger = _logger()
    mock_publisher = MockEditionPublisher()

    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            history_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="pub-deleted-build-org",
            cdn_service_label="cdn-prod",
            backend_job_id="test-publish-arq-deleted-build",
        )
        build_store = BuildStore(session=db_session, logger=logger)
        assert await build_store.soft_delete(build_id=build.id) is True

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(mock_publisher),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-publish-arq-deleted-build",
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
    )

    result = await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"
    assert mock_publisher.calls == []

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=logger)
            job = await qjs.get(queue_job.id)
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.progress is not None
            assert job.progress["deleted_skipped"] is True
            assert (
                job.progress["message"]
                == "Build was deleted before publishing"
            )

            hist_store = EditionBuildHistoryStore(
                session=session, logger=logger
            )
            entries = await hist_store.list_by_edition(edition.id)
            assert len(entries) == 1
            assert entries[0].id == history_entry.id
            # Untouched: ``_mark_publishing`` never ran, so the entry
            # still carries exactly what tracking recorded.
            assert entries[0].publish_status == history_entry.publish_status


@pytest.mark.parametrize(
    ("gone", "message"),
    [
        ("edition", "Edition was deleted before publishing"),
        ("edition_id", "Edition was deleted before publishing"),
        ("project", "Project was deleted before publishing"),
    ],
)
@pytest.mark.asyncio
async def test_publish_edition_deleted_target_skips(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    gone: str,
    message: str,
) -> None:
    """A job whose edition or project was deleted retires as a skip.

    Issue #886: a delete landing between the enqueue and the pickup —
    most often the ``ref_deleted`` webhook for a branch removed as its
    pull request merged — left ``publish_edition`` unable to resolve the
    edition its payload named. It raised ``NotFoundError`` into Sentry
    and left the queue row ``in_progress`` for ``publish_edition_reaper``
    to fail four hours later. The job now completes carrying
    ``deleted_skipped``, like a job for a deleted build.

    ``edition_id`` is the slug-reuse arm: the slug resolves, but to a
    different row than the one the job was enqueued for.
    """
    logger = _logger()
    mock_publisher = MockEditionPublisher()

    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            history_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug=f"pub-gone-{gone.replace('_', '-')}-org",
            cdn_service_label="cdn-prod",
            backend_job_id=f"test-publish-arq-gone-{gone}",
        )
        if gone == "edition":
            assert await EditionStore(
                session=db_session, logger=logger
            ).soft_delete(
                org_id=org.id,
                project_id=project.id,
                slug=edition.slug,
                reason=TombstoneReason.lifecycle_delete,
            )
        elif gone == "project":
            assert await ProjectStore(
                session=db_session, logger=logger
            ).soft_delete(
                org_id=org.id,
                slug=project.slug,
                reason=TombstoneReason.manual_delete,
            )

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(mock_publisher),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id=f"test-publish-arq-gone-{gone}",
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
    )
    if gone == "edition_id":
        payload["edition_id"] = edition.id + 1_000_000

    with sentry_init_fixture() as init:
        init(environment="test")
        sentry_events = capture_events_fixture(monkeypatch)()
        result = await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"
    assert mock_publisher.calls == []
    assert sentry_events.errors == []

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=logger)
            job = await qjs.get(queue_job.id)
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.progress is not None
            assert job.progress["deleted_skipped"] is True
            assert job.progress["message"] == message

            # The history row is left exactly where the enqueue put it.
            hist_store = EditionBuildHistoryStore(
                session=session, logger=logger
            )
            entries = await hist_store.list_by_edition(edition.id)
            assert [entry.id for entry in entries] == [history_entry.id]
            assert entries[0].publish_status == history_entry.publish_status


@pytest.mark.asyncio
@pytest.mark.parametrize("deleted", [True, False])
async def test_publish_edition_purged_build_skips(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    *,
    deleted: bool,
) -> None:
    """A build whose content was reclaimed is never published.

    A publish enqueued for a build the ``purgatory_cleanup`` sweep then
    reclaimed — a restored edition still pointing at it, say (PRD #830)
    — would copy objects that no longer exist. The pickup guard retires
    the job instead: ``completed`` carrying ``purged_skipped``, nothing
    published, no Sentry event. ``date_purged`` is checked in its own
    right, so the job is refused even on a row whose ``date_deleted``
    is somehow clear.
    """
    logger = _logger()
    mock_publisher = MockEditionPublisher()

    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            history_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="pub-purged-build-org",
            cdn_service_label="cdn-prod",
            backend_job_id="test-publish-arq-purged-build",
        )
        build_store = BuildStore(session=db_session, logger=logger)
        if deleted:
            assert await build_store.soft_delete(build_id=build.id) is True
            assert await build_store.mark_purged(build_id=build.id) is not None
        else:
            await db_session.execute(
                update(SqlBuild)
                .where(SqlBuild.id == build.id)
                .values(date_purged=func.now())
            )

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(mock_publisher),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-publish-arq-purged-build",
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
    )

    with sentry_init_fixture() as init:
        init(environment="test")
        sentry_events = capture_events_fixture(monkeypatch)()
        result = await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"
    assert mock_publisher.calls == []
    assert sentry_events.errors == []

    async for session in db_session_dependency():
        async with session.begin():
            qjs = QueueJobStore(session=session, logger=logger)
            job = await qjs.get(queue_job.id)
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.progress is not None
            assert job.progress["purged_skipped"] is True
            assert (
                job.progress["message"] == "Build was purged before publishing"
            )

            hist_store = EditionBuildHistoryStore(
                session=session, logger=logger
            )
            entries = await hist_store.list_by_edition(edition.id)
            assert [entry.id for entry in entries] == [history_entry.id]
            assert entries[0].publish_status == history_entry.publish_status


@pytest.mark.asyncio
async def test_publish_edition_skips_superseded_history_row(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A late job for an older duplicate row leaves the newer one alone.

    Edition E is published at build A, rolled back to B, then rolled
    forward to A again while E's first publish job still sits on a
    backed-up default pool. The pair now has two rows, and the newest
    one has published. Resolving the *pair* would hand that late job the
    newer row: it would set an already-``published`` row back to
    ``publishing``, and write ``failed`` over it if the CDN refused —
    after which ``_republish_reason`` answers ``failed_left_alone`` and
    a genuine pointer loss on E is never re-driven. The job therefore
    resolves the row it was enqueued for, sees it superseded, and
    retires without touching a row or the edge (task #630).
    """
    logger = _logger()
    mock_publisher = MockEditionPublisher()

    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            older_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="pub-superseded-org",
            cdn_service_label="cdn-prod",
            backend_job_id="test-publish-arq-superseded",
        )
        history_store = EditionBuildHistoryStore(
            session=db_session, logger=logger
        )
        edition_store = EditionStore(session=db_session, logger=logger)
        # The row this job was enqueued for, as its enqueue left it.
        await history_store.set_publish_status(
            history_id=older_entry.id, status=PublishStatus.pending
        )
        # The rollback away and back, and the publish that followed it.
        newer_entry = await history_store.record(
            edition_id=edition.id, build_id=build.id
        )
        await history_store.set_publish_status(
            history_id=newer_entry.id, status=PublishStatus.published
        )
        await edition_store.set_publish_status(
            edition_id=edition.id, status=PublishStatus.published
        )

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(mock_publisher),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-publish-arq-superseded",
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
        history_id=older_entry.id,
    )

    result = await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"
    # The edge is untouched: no pointer write, no unpublish.
    assert mock_publisher.calls == []

    async for session in db_session_dependency():
        async with session.begin():
            hist_store = EditionBuildHistoryStore(
                session=session, logger=logger
            )
            entries = await hist_store.list_by_edition(edition.id)
            by_id = {entry.id: entry for entry in entries}
            assert by_id[newer_entry.id].position == 1
            assert by_id[newer_entry.id].publish_status == (
                PublishStatus.published
            )
            assert by_id[older_entry.id].publish_status == (
                PublishStatus.pending
            )

            ed_store = EditionStore(session=session, logger=logger)
            refreshed_ed = await ed_store.get_by_id(edition.id)
            assert refreshed_ed is not None
            assert refreshed_ed.publish_status == PublishStatus.published

            qjs = QueueJobStore(session=session, logger=logger)
            job = await qjs.get(queue_job.id)
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.progress is not None
            assert job.progress["superseded_skipped"] is True


@pytest.mark.asyncio
async def test_publish_edition_skips_published_history_row(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A row that already reached ``published`` is never re-driven.

    Every producer sets its row ``pending`` in the transaction that
    creates the publish ``QueueJob``, so a row found terminal by the
    time the job runs was carried there by some other writer. Publishing
    again would walk it back through ``publishing`` for no gain and risk
    stamping ``failed`` on a healthy edition.
    """
    logger = _logger()
    mock_publisher = MockEditionPublisher()

    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            history_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="pub-published-row-org",
            cdn_service_label="cdn-prod",
            backend_job_id="test-publish-arq-published-row",
        )
        history_store = EditionBuildHistoryStore(
            session=db_session, logger=logger
        )
        await history_store.set_publish_status(
            history_id=history_entry.id, status=PublishStatus.published
        )

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(mock_publisher),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-publish-arq-published-row",
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
        history_id=history_entry.id,
    )

    result = await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"
    assert mock_publisher.calls == []

    async for session in db_session_dependency():
        async with session.begin():
            hist_store = EditionBuildHistoryStore(
                session=session, logger=logger
            )
            entries = await hist_store.list_by_edition(edition.id)
            assert len(entries) == 1
            assert entries[0].publish_status == PublishStatus.published

            qjs = QueueJobStore(session=session, logger=logger)
            job = await qjs.get(queue_job.id)
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.progress is not None
            assert job.progress["superseded_skipped"] is True


@pytest.mark.asyncio
async def test_publish_edition_skips_build_the_edition_left(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A job for a build the edition has since moved off publishes nothing.

    Edition E is pointed at build A and its publish queued, then rolled
    to build B before that job is delivered. The job's row is still the
    newest row for the pair ``(E, A)`` and is still ``pending``, so
    neither history-row guard refuses it — but publishing it would name
    A at the edge while ``editions.current_build_id`` says B. The job
    compares the pointer to its build and retires without touching a
    row or the edge, as the reconcile loop's Phase A does for a stale
    plan (finding 1 of the PR #621 QA).
    """
    logger = _logger()
    mock_publisher = MockEditionPublisher()

    async with db_session.begin():
        (
            org,
            project,
            edition,
            build_a,
            row_a,
            job_a,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="pub-repointed-org",
            cdn_service_label="cdn-prod",
            backend_job_id="test-publish-arq-repointed-a",
        )
        history_store = EditionBuildHistoryStore(
            session=db_session, logger=logger
        )
        await history_store.set_publish_status(
            history_id=row_a.id, status=PublishStatus.pending
        )
        build_b = await _add_completed_build(
            db_session, project=project, git_ref="b"
        )
        row_b, _ = await _roll_edition_and_queue_publish(
            db_session,
            org=org,
            project=project,
            edition=edition,
            build=build_b,
            backend_job_id="test-publish-arq-repointed-b",
        )

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(mock_publisher),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-publish-arq-repointed-a",
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build_a,
        queue_job=job_a,
        history_id=row_a.id,
    )

    result = await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"
    # The edge is untouched: no pointer write, no unpublish.
    assert mock_publisher.calls == []
    assert mock_publisher.pointers == {}

    async for session in db_session_dependency():
        async with session.begin():
            ed_store = EditionStore(session=session, logger=logger)
            refreshed_ed = await ed_store.get_by_id(edition.id)
            assert refreshed_ed is not None
            assert refreshed_ed.current_build_id == build_b.id
            assert refreshed_ed.publish_status == PublishStatus.pending

            hist_store = EditionBuildHistoryStore(
                session=session, logger=logger
            )
            entries = await hist_store.list_by_edition(edition.id)
            by_id = {entry.id: entry for entry in entries}
            assert by_id[row_b.id].position == 1
            assert by_id[row_b.id].publish_status == PublishStatus.pending
            assert by_id[row_a.id].publish_status == PublishStatus.pending

            qjs = QueueJobStore(session=session, logger=logger)
            job = await qjs.get(job_a.id)
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.progress is not None
            assert job.progress["superseded_skipped"] is True
            assert job.progress["message"] == (
                "Edition no longer points at this build"
            )


@pytest.mark.asyncio
async def test_publish_edition_rollback_race_leaves_edge_on_current_build(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Three backed-up rollback jobs delivered out of order settle on A.

    The shape seen on roundtable-dev: with the default pool stopped,
    rollbacks A → B → A queued three ``publish_edition`` jobs, and on
    restart the ``EDITION_UPDATE`` lock serialized them by pickup order
    — last A, then B, then first A. Without a pointer guard the B job
    published second, because its row is the newest for ``(E, B)`` and
    still ``pending``, and the edge named B against a database that
    said A. With it, only the job whose build the edition points at
    publishes; the other two retire ``superseded_skipped``.
    """
    logger = _logger()
    mock_publisher = MockEditionPublisher()

    async with db_session.begin():
        (
            org,
            project,
            edition,
            build_a,
            row_a_first,
            job_a_first,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="pub-rollback-race-org",
            cdn_service_label="cdn-prod",
            backend_job_id="test-publish-arq-race-a-first",
        )
        history_store = EditionBuildHistoryStore(
            session=db_session, logger=logger
        )
        await history_store.set_publish_status(
            history_id=row_a_first.id, status=PublishStatus.pending
        )
        build_b = await _add_completed_build(
            db_session, project=project, git_ref="b"
        )
        row_b, job_b = await _roll_edition_and_queue_publish(
            db_session,
            org=org,
            project=project,
            edition=edition,
            build=build_b,
            backend_job_id="test-publish-arq-race-b",
        )
        row_a_last, job_a_last = await _roll_edition_and_queue_publish(
            db_session,
            org=org,
            project=project,
            edition=edition,
            build=build_a,
            backend_job_id="test-publish-arq-race-a-last",
        )

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(mock_publisher),
    )

    deliveries = [
        ("test-publish-arq-race-a-last", build_a, job_a_last, row_a_last),
        ("test-publish-arq-race-b", build_b, job_b, row_b),
        ("test-publish-arq-race-a-first", build_a, job_a_first, row_a_first),
    ]
    results = []
    for arq_job_id, build, queue_job, row in deliveries:
        ctx = make_worker_ctx(
            http_client=httpx2.AsyncClient(), job_id=arq_job_id
        )
        payload = _make_payload(
            org=org,
            project=project,
            edition=edition,
            build=build,
            queue_job=queue_job,
            history_id=row.id,
        )
        results.append(await publish_edition(ctx, payload))
        await ctx["http_client"].aclose()

    assert results == ["completed", "completed", "completed"]
    # Exactly one publish, and the edge names A afterwards.
    assert [call.build_public_id for call in mock_publisher.calls] == [
        serialize_base32_id(build_a.public_id)
    ]
    pointer = mock_publisher.pointers[
        edition_pointer_key(project.slug, edition.slug)
    ]
    assert pointer.build_public_id == serialize_base32_id(build_a.public_id)

    async for session in db_session_dependency():
        async with session.begin():
            ed_store = EditionStore(session=session, logger=logger)
            refreshed_ed = await ed_store.get_by_id(edition.id)
            assert refreshed_ed is not None
            assert refreshed_ed.current_build_id == build_a.id
            assert refreshed_ed.publish_status == PublishStatus.published

            hist_store = EditionBuildHistoryStore(
                session=session, logger=logger
            )
            entries = await hist_store.list_by_edition(edition.id)
            by_id = {entry.id: entry for entry in entries}
            assert by_id[row_a_last.id].position == 1
            assert by_id[row_a_last.id].publish_status == (
                PublishStatus.published
            )
            assert by_id[row_b.id].publish_status == PublishStatus.pending
            assert by_id[row_a_first.id].publish_status == (
                PublishStatus.pending
            )

            qjs = QueueJobStore(session=session, logger=logger)
            for skipped_job in (job_b, job_a_first):
                job = await qjs.get(skipped_job.id)
                assert job is not None
                assert job.status == JobStatus.completed
                assert job.progress is not None
                assert job.progress["superseded_skipped"] is True
            published_job = await qjs.get(job_a_last.id)
            assert published_job is not None
            assert published_job.status == JobStatus.completed
            assert published_job.progress is not None
            assert "superseded_skipped" not in published_job.progress


@pytest.mark.asyncio
async def test_publish_edition_legacy_payload_without_history_id(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A payload minted before ``history_id`` still publishes.

    Jobs enqueued before this change and still queued at deploy time
    name no row, so the worker falls back to the pair lookup exactly as
    it always did.
    """
    logger = _logger()
    mock_publisher = MockEditionPublisher()

    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            history_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="pub-legacy-payload-org",
            cdn_service_label="cdn-prod",
            backend_job_id="test-publish-arq-legacy-payload",
        )

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(mock_publisher),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-publish-arq-legacy-payload",
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
    )
    assert "history_id" not in payload

    result = await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"
    assert len(mock_publisher.calls) == 1

    async for session in db_session_dependency():
        async with session.begin():
            hist_store = EditionBuildHistoryStore(
                session=session, logger=logger
            )
            entries = await hist_store.list_by_edition(edition.id)
            assert [entry.id for entry in entries] == [history_entry.id]
            assert entries[0].publish_status == PublishStatus.published

            qjs = QueueJobStore(session=session, logger=logger)
            job = await qjs.get(queue_job.id)
            assert job is not None
            assert job.status == JobStatus.completed


@pytest.mark.asyncio
async def test_publish_edition_legacy_payload_skips_build_the_edition_left(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The pointer guard covers a payload that names no history row.

    A legacy payload resolves the pair's newest row, so the history-row
    guards can never refuse it; the pointer guard still can, and must,
    since a job queued across the deploy can be just as stale.
    """
    logger = _logger()
    mock_publisher = MockEditionPublisher()

    async with db_session.begin():
        (
            org,
            project,
            edition,
            build_a,
            row_a,
            job_a,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="pub-legacy-repointed-org",
            cdn_service_label="cdn-prod",
            backend_job_id="test-publish-arq-legacy-repointed-a",
        )
        history_store = EditionBuildHistoryStore(
            session=db_session, logger=logger
        )
        await history_store.set_publish_status(
            history_id=row_a.id, status=PublishStatus.pending
        )
        build_b = await _add_completed_build(
            db_session, project=project, git_ref="b"
        )
        row_b, _ = await _roll_edition_and_queue_publish(
            db_session,
            org=org,
            project=project,
            edition=edition,
            build=build_b,
            backend_job_id="test-publish-arq-legacy-repointed-b",
        )

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(mock_publisher),
    )

    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-publish-arq-legacy-repointed-a",
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build_a,
        queue_job=job_a,
    )
    assert "history_id" not in payload

    result = await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()

    assert result == "completed"
    assert mock_publisher.calls == []
    assert mock_publisher.pointers == {}

    async for session in db_session_dependency():
        async with session.begin():
            ed_store = EditionStore(session=session, logger=logger)
            refreshed_ed = await ed_store.get_by_id(edition.id)
            assert refreshed_ed is not None
            assert refreshed_ed.current_build_id == build_b.id

            hist_store = EditionBuildHistoryStore(
                session=session, logger=logger
            )
            entries = await hist_store.list_by_edition(edition.id)
            by_id = {entry.id: entry for entry in entries}
            assert by_id[row_b.id].publish_status == PublishStatus.pending
            assert by_id[row_a.id].publish_status == PublishStatus.pending

            qjs = QueueJobStore(session=session, logger=logger)
            job = await qjs.get(job_a.id)
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.progress is not None
            assert job.progress["superseded_skipped"] is True


class _HangingPublisher(_FailingPublisher):
    """An EditionPublisher whose ``publish`` hangs until it is cancelled.

    Stands in for a publish arq cancels mid-flight — its per-job timeout,
    or a rolling deploy's SIGTERM — while the edge write is in progress.
    """

    def __init__(self) -> None:
        super().__init__(RuntimeError("unused"))
        self.hang = HangUntilCancelled()

    async def publish(
        self,
        *,
        project_slug: str,
        edition_slug: str,
        build_public_id: str,
        object_key_prefix: str,
        cache_profile: CacheProfile,
    ) -> None:
        await self.hang(
            project_slug,
            edition_slug,
            build_public_id,
            object_key_prefix,
            cache_profile,
        )


@pytest.mark.parametrize(
    ("started_ago", "expected_reason"),
    [
        pytest.param(None, "worker_shutdown", id="worker_shutdown"),
        pytest.param(
            timedelta(
                seconds=worker_config.publish_edition_job_timeout_seconds
            )
            + timedelta(minutes=1),
            "job_timeout",
            id="job_timeout",
        ),
    ],
)
@pytest.mark.asyncio
async def test_publish_edition_cancel_fails_row_and_finalises_run(
    *,
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    started_ago: timedelta | None,
    expected_reason: str,
) -> None:
    """An arq cancel mid-publish fails the row and finalises its run.

    The publish is a keeper-sync run's only child, cancelled while the
    edge write is in flight. Its row must not sit ``in_progress`` until
    ``publish_edition_reaper``: it fails with a ``CancelledError``
    payload whose ``reason`` follows the elapsed time against the
    default pool's ``publish_edition_job_timeout_seconds``, the run
    rolls up to ``partial_failure`` with ``keeper_sync_run_completed``
    published, and the cancel re-raises so arq records the job failed.
    """
    publisher = _HangingPublisher()
    _manager, events = await build_event_manager(Configuration())
    async with db_session.begin():
        org_store = OrganizationStore(session=db_session, logger=_logger())
        run_org = await org_store.create(
            OrganizationCreate(
                slug="pub-cancel-run-org",
                title="Run Org",
                base_domain="pub-cancel-run-org.example.com",
            )
        )
        run_id = await _seed_keeper_sync_run(db_session, org_id=run_org.id)
    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            _history_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="pub-cancel-org",
            cdn_service_label="cdn-prod",
            backend_job_id="test-publish-arq-cancel",
            keeper_sync_run_id=run_id,
        )
    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(publisher),
    )
    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-publish-arq-cancel",
        events=events,
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
    )

    async def _backdate() -> None:
        if started_ago is None:
            return
        async for session in db_session_dependency():
            async with session.begin():
                await session.execute(
                    update(SqlQueueJob)
                    .where(SqlQueueJob.id == queue_job.id)
                    .values(date_started=func.now() - started_ago)
                )

    task = asyncio.create_task(publish_edition(ctx, payload))
    await cancel_when_reached(
        task, publisher.hang.reached, before_cancel=_backdate
    )
    await ctx["http_client"].aclose()

    async for session in db_session_dependency():
        async with session.begin():
            job = await QueueJobStore(session=session, logger=_logger()).get(
                queue_job.id
            )
            assert job is not None
            assert job.status == JobStatus.failed
            assert job.errors is not None
            assert job.errors["type"] == "CancelledError"
            assert job.errors["reason"] == expected_reason
            assert job.errors["timeout_seconds"] == (
                worker_config.publish_edition_job_timeout_seconds
            )
            run = await KeeperSyncRunStore(
                session=session, logger=_logger()
            ).get(run_id)
            assert run is not None
            assert run.status == KeeperSyncRunStatus.partial_failure

    run_completed = events.keeper_sync_run_completed
    assert isinstance(run_completed, MockEventPublisher)
    assert len(run_completed.published) == 1
    event = run_completed.published[0]
    assert event.success is False
    assert event.failed_count == 1


@pytest.mark.asyncio
async def test_publish_edition_cancel_during_purge_keeps_completed_run(
    app: None,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cancel after the row completed leaves the publish and its run be.

    ``publish_edition`` completes its row — and so finalises a run whose
    last child it is — *before* the best-effort CDN purge, precisely so a
    cancel during the purge costs only the purge. Recording that cancel
    must not then fail the completed row, move the ``succeeded`` run, or
    publish a second ``keeper_sync_run_completed``.
    """
    _manager, events = await build_event_manager(Configuration())
    async with db_session.begin():
        org_store = OrganizationStore(session=db_session, logger=_logger())
        run_org = await org_store.create(
            OrganizationCreate(
                slug="pub-purge-run-org",
                title="Run Org",
                base_domain="pub-purge-run-org.example.com",
            )
        )
        run_id = await _seed_keeper_sync_run(db_session, org_id=run_org.id)
    async with db_session.begin():
        (
            org,
            project,
            edition,
            build,
            _history_entry,
            queue_job,
        ) = await _setup_publish_scenario(
            db_session,
            org_slug="pub-purge-run-cancel-org",
            cdn_service_label="cdn-prod",
            backend_job_id="test-publish-arq-purge-run-cancel",
            keeper_sync_run_id=run_id,
        )

    async def _create_purger(
        self: Factory,
        *,
        org_id: int,
        service_label: str,
    ) -> Any:
        _ = (self, org_id, service_label)
        return _CancellingCdnCachePurger()

    monkeypatch.setattr(
        Factory,
        "create_edition_publisher_for_org",
        _mock_create_edition_publisher(MockEditionPublisher()),
    )
    monkeypatch.setattr(
        Factory, "create_cdn_cache_purger_for_org", _create_purger
    )
    ctx = make_worker_ctx(
        http_client=httpx2.AsyncClient(),
        job_id="test-publish-arq-purge-run-cancel",
        cdn_purge_enabled=True,
        events=events,
    )
    payload = _make_payload(
        org=org,
        project=project,
        edition=edition,
        build=build,
        queue_job=queue_job,
    )

    with capture_logs() as logs, pytest.raises(asyncio.CancelledError):
        await publish_edition(ctx, payload)
    await ctx["http_client"].aclose()

    assert not [log for log in logs if log["event"] == "Queue job cancelled"]
    async for session in db_session_dependency():
        async with session.begin():
            job = await QueueJobStore(session=session, logger=_logger()).get(
                queue_job.id
            )
            assert job is not None
            assert job.status == JobStatus.completed
            assert job.errors is None
            run = await KeeperSyncRunStore(
                session=session, logger=_logger()
            ).get(run_id)
            assert run is not None
            assert run.status == KeeperSyncRunStatus.succeeded

    run_completed = events.keeper_sync_run_completed
    assert isinstance(run_completed, MockEventPublisher)
    assert len(run_completed.published) == 1
    assert run_completed.published[0].success is True
