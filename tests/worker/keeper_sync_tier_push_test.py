"""Integration tests for ``tier_main``'s check of pushed refs (PRD #803).

A GitHub ``push`` stamps the pushed ref onto an LTD-synced project's
``keeper_sync_state`` row (the ``github_pushed_refs`` annotation). On
each pass, ``keeper_sync_tier_main`` visits every stamped ref: it finds
the Docverse edition tracking the ref, fetches that edition from LTD,
and enqueues the project's ``keeper_sync_project`` when LTD has rebuilt
it, or when the ref has no edition yet and LTD lists one keeper-sync has
not seen that tracks the ref. These tests seed the stamp directly, run
one tick against the ``respx`` LTD mock, and assert on the enqueued jobs,
the stamps left, and the enqueues recorded beside them
(``github_pushed_refs_enqueued``), which decide whether a ref whose
window has passed ends ``completed`` or ``expired``.

Unless a test says otherwise, the seeded project is *dormant*: its LTD
``main`` rebuilt a month ago and every tier polled it an hour ago, so
only a push inside the window puts it on the fast path. A live stamp
therefore wakes ``tier_main``'s own ``main``-edition check too, which
fetches the unchanged ``main`` edition (``/editions/1``) before the push
check makes its calls; the push also wakes ``tier_discovery`` and
``tier_other``, which otherwise skip the project.
"""

from __future__ import annotations

import asyncio
import importlib
import json
from collections.abc import Callable, Coroutine
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import httpx2
import pytest
import respx
import sentry_sdk
import structlog
from safir.arq import MockArqQueue
from safir.dependencies.db_session import db_session_dependency
from safir.metrics import MockEventPublisher
from sqlalchemy import text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from docverse.models import (
    EditionKind,
    JobKind,
    KeeperSyncConfig,
    OrganizationCreate,
    ProjectCreate,
    TrackingMode,
)
from docverse_server.config import config
from docverse_server.dbschema.keeper_sync_state import SqlKeeperSyncState
from docverse_server.metrics import (
    DocverseEvents,
    KeeperSyncPushCheckEvent,
    KeeperSyncPushCheckOutcome,
)
from docverse_server.services.keeper_sync.push_hints import (
    ANNOTATION_GITHUB_PUSHED_REFS,
    ANNOTATION_GITHUB_PUSHED_REFS_ENQUEUED,
    stamp_pushed_ref,
)
from docverse_server.services.keeper_sync.scheduler import (
    ANNOTATION_DATE_DISCOVERY_LAST_POLLED,
    ANNOTATION_DATE_MAIN_LAST_POLLED,
    ANNOTATION_DATE_OTHER_LAST_POLLED,
)
from docverse_server.services.keeper_sync_run import KEEPER_SYNC_QUEUE_NAME
from docverse_server.services.keeper_sync_tombstone import (
    KeeperSyncTombstoneService,
)
from docverse_server.storage.edition_store import EditionStore
from docverse_server.storage.keeper_sync import (
    KeeperSyncStateStore,
    ResourceType,
    TombstoneReason,
)
from docverse_server.storage.ltd import LtdClientError
from docverse_server.storage.organization_store import OrganizationStore
from docverse_server.storage.project_store import ProjectStore
from docverse_server.storage.queue_job_store import QueueJobStore
from docverse_server.worker.functions.keeper_sync import (
    keeper_sync_tier_discovery,
    keeper_sync_tier_main,
    keeper_sync_tier_other,
)
from tests.support.arq_testing import get_jobs_by_name, register_queue
from tests.worker.conftest import make_worker_ctx

LTD_BASE = "https://keeper.lsst.codes"

_SLUG = "sqr-112"
"""The seeded project's slug, which is also its LTD product slug."""

_MAIN_LTD_ID = 1
"""LTD id of the seeded project's ``main`` edition."""

_MAIN_PATH = f"/editions/{_MAIN_LTD_ID}"
"""LTD path of the ``main`` edition ``tier_main``'s own check fetches."""

_SYNCED_AT = datetime(2026, 10, 1, 12, 0, tzinfo=UTC)
"""When the seeded editions were last synced, and the rebuild they saw."""


def _logger() -> structlog.stdlib.BoundLogger:
    return structlog.get_logger("docverse")  # type: ignore[no-any-return]


def _now() -> datetime:
    return datetime.now(tz=UTC)


async def _seed_org(session: AsyncSession, slug: str) -> int:
    """Create an org syncing every LTD product, and return its id."""
    store = OrganizationStore(session=session, logger=_logger())
    org = await store.create(
        OrganizationCreate(
            slug=slug, title=f"Org {slug}", base_domain=f"{slug}.example.com"
        )
    )
    await store.update_keeper_sync_config(
        slug=org.slug,
        config=KeeperSyncConfig(enabled=True, project_slugs="*"),
    )
    return org.id


async def _seed_pushed_project(
    session: AsyncSession,
    *,
    org_id: int,
    pushed_refs: dict[str, datetime],
    dormant: bool = True,
) -> int:
    """Create a synced project stamped with ``pushed_refs``.

    Returns the Docverse project id. The project's ``__main`` edition is
    synced as LTD's ``main`` edition, ``_MAIN_LTD_ID``, last rebuilt
    ``_SYNCED_AT`` (see :func:`_stub_ltd`). A ``dormant`` project's LTD
    ``main`` rebuilt a month ago and every tier polled it an hour ago,
    so each tier skips it unless a push holds it inside the window;
    otherwise its ``main`` rebuilt a day ago and every tier polls it.
    """
    project = await ProjectStore(session=session, logger=_logger()).create(
        org_id=org_id,
        data=ProjectCreate(
            slug=_SLUG,
            title=_SLUG,
            source_url=f"https://example.com/lsst-sqre/{_SLUG}",
        ),
    )
    now = _now()
    await KeeperSyncStateStore(session=session, logger=_logger()).upsert(
        org_id=org_id,
        resource_type=ResourceType.project,
        ltd_slug=_SLUG,
        docverse_id=project.id,
        date_last_synced=_SYNCED_AT,
        date_rebuilt_seen=(
            now - timedelta(days=30) if dormant else now - timedelta(days=1)
        ),
        annotations={
            "main_edition_url": f"{LTD_BASE}/editions/{_MAIN_LTD_ID}",
            **dict.fromkeys(
                (
                    ANNOTATION_DATE_MAIN_LAST_POLLED,
                    ANNOTATION_DATE_DISCOVERY_LAST_POLLED,
                    ANNOTATION_DATE_OTHER_LAST_POLLED,
                ),
                (now - timedelta(hours=1)).isoformat(),
            ),
            ANNOTATION_GITHUB_PUSHED_REFS: {
                ref: pushed_at.isoformat()
                for ref, pushed_at in pushed_refs.items()
            },
        },
    )
    await _seed_synced_edition(
        session,
        org_id=org_id,
        project_id=project.id,
        slug="__main",
        git_ref="main",
        ltd_id=_MAIN_LTD_ID,
        kind=EditionKind.main,
    )
    return project.id


async def _seed_synced_edition(
    session: AsyncSession,
    *,
    org_id: int,
    project_id: int,
    slug: str,
    git_ref: str,
    ltd_id: int,
    kind: EditionKind = EditionKind.draft,
    date_rebuilt_seen: datetime = _SYNCED_AT,
) -> None:
    """Create a Docverse edition tracking ``git_ref`` and its state row."""
    edition = await EditionStore(
        session=session, logger=_logger()
    ).create_internal(
        project_id=project_id,
        slug=slug,
        title=slug,
        kind=kind,
        tracking_mode=TrackingMode.git_ref,
        tracking_params={"git_ref": git_ref},
    )
    await KeeperSyncStateStore(session=session, logger=_logger()).upsert(
        org_id=org_id,
        resource_type=ResourceType.edition,
        ltd_id=ltd_id,
        ltd_slug="main" if slug == "__main" else slug,
        docverse_id=edition.id,
        date_last_synced=_SYNCED_AT,
        date_rebuilt_seen=date_rebuilt_seen,
    )


def _stub_ltd(mock: respx.Router) -> None:
    """Stub LTD's product listing and the project's unchanged ``main``.

    A test that needs ``main`` to answer otherwise stubs
    ``/editions/1`` again; respx replaces a route with the same pattern.
    """
    _stub_edition(
        mock,
        ltd_id=_MAIN_LTD_ID,
        slug="main",
        tracked_ref="main",
        date_rebuilt=_SYNCED_AT,
    )
    mock.get(f"{LTD_BASE}/products/").mock(
        return_value=httpx.Response(
            200,
            content=json.dumps(
                {"products": [f"{LTD_BASE}/products/{_SLUG}/"]}
            ).encode(),
            headers={"content-type": "application/json"},
        )
    )


def _stub_edition(
    mock: respx.Router,
    *,
    ltd_id: int,
    slug: str,
    tracked_ref: str,
    date_rebuilt: datetime | None,
    built: bool = True,
) -> respx.Route:
    """Stub LTD's edition ``ltd_id``.

    An edition that is not ``built`` has no ``build_url``: LTD created it
    when the CI registered its first build, before the upload landed.
    """
    payload: dict[str, Any] = {
        "self_url": f"{LTD_BASE}/editions/{ltd_id}",
        "product_url": f"{LTD_BASE}/products/{_SLUG}",
        "build_url": (f"{LTD_BASE}/builds/{ltd_id * 100}" if built else None),
        "published_url": f"https://{_SLUG}.lsst.io/v/{slug}/",
        "slug": slug,
        "title": slug,
        "date_created": "2026-01-01T00:00:00+00:00",
        "date_rebuilt": (
            date_rebuilt.isoformat() if date_rebuilt is not None else None
        ),
        "date_ended": None,
        "tracked_refs": [tracked_ref],
        "mode": "git_refs",
        "pending_rebuild": False,
    }
    return mock.get(f"{LTD_BASE}/editions/{ltd_id}").mock(
        return_value=httpx.Response(200, json=payload)
    )


def _stub_listing(mock: respx.Router, ltd_ids: list[int]) -> respx.Route:
    return mock.get(f"{LTD_BASE}/products/{_SLUG}/editions/").mock(
        return_value=httpx.Response(
            200,
            json={"editions": [f"{LTD_BASE}/editions/{i}" for i in ltd_ids]},
        )
    )


def _ltd_paths(mock: respx.Router) -> list[str]:
    """Every LTD path the tick requested, except the product listing."""
    return [
        call.request.url.path
        for call in mock.calls
        if str(call.request.url).startswith(LTD_BASE)
        and call.request.url.path != "/products/"
    ]


async def _run_tier_main(events: DocverseEvents | None = None) -> list[Any]:
    """Run one ``tier_main`` tick; return its ``keeper_sync_project`` jobs.

    Pass ``events`` to record the tick's metrics events; left out, the
    worker publishes none.
    """
    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(
        http_client=http_client, arq_queue=mock_arq, events=events
    )
    try:
        assert await keeper_sync_tier_main(ctx) == "completed"
    finally:
        await http_client.aclose()
    return get_jobs_by_name(
        mock_arq, "keeper_sync_project", queue_name=KEEPER_SYNC_QUEUE_NAME
    )


async def _project_annotations(org_id: int) -> dict[str, Any]:
    """Return the project state row's annotations as stored."""
    async for session in db_session_dependency():
        async with session.begin():
            state = await KeeperSyncStateStore(
                session=session, logger=_logger()
            ).get(
                org_id=org_id,
                resource_type=ResourceType.project,
                ltd_slug=_SLUG,
            )
        assert state is not None
        assert state.annotations is not None
        return state.annotations
    msg = "No database session available"
    raise RuntimeError(msg)


async def _stamps(org_id: int) -> dict[str, str]:
    """Return the project's ``github_pushed_refs`` map as stored."""
    stamps: dict[str, str] = (await _project_annotations(org_id))[
        ANNOTATION_GITHUB_PUSHED_REFS
    ]
    return stamps


async def _enqueues(org_id: int) -> dict[str, dict[str, str | None]] | None:
    """Return the project's ``github_pushed_refs_enqueued`` map as stored.

    ``None`` when the row carries no such key: nothing has written it.
    """
    enqueues: dict[str, dict[str, str | None]] | None = (
        await _project_annotations(org_id)
    ).get(ANNOTATION_GITHUB_PUSHED_REFS_ENQUEUED)
    return enqueues


async def _let_window_pass(org_id: int) -> None:
    """Age the project's push stamps and enqueues by a window and a minute.

    Stands in for the hour a real window takes to pass: every push and
    every recorded enqueue moves back together, so their order is kept,
    and the next tick finds each stamp now on the row past its window.
    """
    await _advance_clock(
        org_id, by=timedelta(seconds=config.keeper_sync_push_window_seconds)
    )
    await _advance_clock(org_id, by=timedelta(minutes=1))


async def _advance_clock(org_id: int, *, by: timedelta) -> None:
    """Age the project's push stamps and recorded enqueues by ``by``.

    Stands in for ``by`` of wall-clock time passing between two ticks:
    every push and every enqueue moves back together, so their order is
    kept. The LTD rebuild an enqueue was for is LTD's time, compared
    only with LTD's, so it is left as it is.
    """
    async for session in db_session_dependency():
        async with session.begin():
            store = KeeperSyncStateStore(session=session, logger=_logger())
            state = await store.get(
                org_id=org_id,
                resource_type=ResourceType.project,
                ltd_slug=_SLUG,
                for_update=True,
            )
            assert state is not None
            assert state.annotations is not None
            annotations = dict(state.annotations)
            if ANNOTATION_GITHUB_PUSHED_REFS in annotations:
                annotations[ANNOTATION_GITHUB_PUSHED_REFS] = {
                    ref: (datetime.fromisoformat(at) - by).isoformat()
                    for ref, at in annotations[
                        ANNOTATION_GITHUB_PUSHED_REFS
                    ].items()
                }
            if ANNOTATION_GITHUB_PUSHED_REFS_ENQUEUED in annotations:
                annotations[ANNOTATION_GITHUB_PUSHED_REFS_ENQUEUED] = {
                    ref: {
                        **entry,
                        "date_enqueued": (
                            datetime.fromisoformat(entry["date_enqueued"]) - by
                        ).isoformat(),
                    }
                    for ref, entry in annotations[
                        ANNOTATION_GITHUB_PUSHED_REFS_ENQUEUED
                    ].items()
                }
            await store.upsert(
                org_id=org_id,
                resource_type=ResourceType.project,
                ltd_slug=_SLUG,
                annotations=annotations,
            )


async def _stamp_push(org_id: int, *, ref: str, at: datetime) -> None:
    """Stamp a push to ``ref`` at ``at``, as the push processor does."""
    async for session in db_session_dependency():
        async with session.begin():
            store = KeeperSyncStateStore(session=session, logger=_logger())
            state = await store.get(
                org_id=org_id,
                resource_type=ResourceType.project,
                ltd_slug=_SLUG,
                for_update=True,
            )
            assert state is not None
            await store.upsert(
                org_id=org_id,
                resource_type=ResourceType.project,
                ltd_slug=_SLUG,
                annotations=stamp_pushed_ref(state, ref=ref, now=at),
            )


async def _tick(
    events: DocverseEvents,
) -> tuple[list[Any], dict[str, KeeperSyncPushCheckEvent]]:
    """Run one ``tier_main`` tick; return its jobs and its push checks.

    The push checks are the ``keeper_sync_push_check`` events this tick
    published, keyed by ref, leaving out those of earlier ticks.
    """
    publisher = events.keeper_sync_push_check
    assert isinstance(publisher, MockEventPublisher)
    earlier = len(publisher.published)
    jobs = await _run_tier_main(events=events)
    checks = {
        event.github_ref: event
        for event in publisher.published[earlier:]
        if isinstance(event, KeeperSyncPushCheckEvent)
    }
    return jobs, checks


async def _sync_ltd_edition(org_id: int, *, ltd_id: int) -> None:
    """Import LTD's edition ``ltd_id`` as the enqueued project sync does.

    Runs the worker factory's real
    :meth:`~docverse_server.services.keeper_sync.service.KeeperSyncService.sync_edition`
    on the edition. For a build-less edition that is database-only work:
    the sync writes the Docverse edition and its state row, recording
    LTD's ``date_rebuilt`` as the rebuild it saw, and stops before
    resolving any build.
    """
    http_client = httpx2.AsyncClient()
    ctx = make_worker_ctx(http_client=http_client)
    try:
        async for session in db_session_dependency():
            factory = ctx["factory_builder"](session=session, logger=_logger())
            async with session.begin():
                project = await factory.create_project_store().get_by_slug(
                    org_id=org_id, slug=_SLUG
                )
            assert project is not None
            ltd_edition = await factory.create_ltd_client(
                base_url=LTD_BASE
            ).get_edition(ltd_id)
            service = factory.create_keeper_sync_service(
                org_id=org_id, service_label="keeper-sync-tier-push-test"
            )
            outcome = await service.sync_edition(
                org_id=org_id, project=project, ltd_edition=ltd_edition
            )
            assert outcome.build_outcome is None
    finally:
        await http_client.aclose()


async def _record_synced_rebuild(
    org_id: int, *, ltd_id: int, ltd_slug: str, date_rebuilt: datetime
) -> None:
    """Record on an edition's state row the rebuild a sync copied.

    What the enqueued project sync writes once it has copied the build
    LTD rebuilt the edition with: the rebuild it saw, and when it synced.
    """
    async for session in db_session_dependency():
        async with session.begin():
            await KeeperSyncStateStore(
                session=session, logger=_logger()
            ).upsert(
                org_id=org_id,
                resource_type=ResourceType.edition,
                ltd_id=ltd_id,
                ltd_slug=ltd_slug,
                date_last_synced=_now(),
                date_rebuilt_seen=date_rebuilt,
            )


async def _finish_project_sync(org_id: int) -> None:
    """Run the enqueued ``keeper_sync_project`` job's row to completion.

    Frees the project's active-job slot, as the job's own run does, so
    the next tick's enqueue is not skipped.
    """
    async for session in db_session_dependency():
        async with session.begin():
            store = QueueJobStore(session=session, logger=_logger())
            job = await store.get_active_for_subject(
                org_id=org_id,
                kind=JobKind.keeper_sync_project,
                subject_label=_SLUG,
            )
            assert job is not None
            assert await store.start_if_queued(job.id) is not None
            await store.complete(job.id)


@pytest.mark.asyncio
async def test_buildless_new_edition_is_watched_until_its_rebuild(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    mock_events: DocverseEvents,
) -> None:
    """A new branch's build-less edition and its rebuild both enqueue.

    rubin/dp2's ``adair-patch-2026-11-13`` (PRD #888): LTD creates a
    pushed branch's edition when the CI registers its build, minutes
    before the upload lands, and stamps its ``date_rebuilt`` with that
    creation time. The check finds the edition unseen and enqueues
    (``new_edition``), and the sync writes the edition and its state row
    with no build to copy. The ref keeps its stamp, so the next tick
    finds its edition tracked and as synced (``unchanged``); once LTD
    rebuilds it on the upload, the tick after reads ``rebuilt`` and
    enqueues the project's sync again, all inside the push's window.
    """
    pushed_at = _now() - timedelta(minutes=10)
    created_at = pushed_at + timedelta(minutes=3)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-buildless")
        await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs={"tickets/DM-2": pushed_at}
        )
    _stub_ltd(mock_discovery)
    _stub_listing(mock_discovery, [3, _MAIN_LTD_ID])
    _stub_edition(
        mock_discovery,
        ltd_id=3,
        slug="tickets-DM-2",
        tracked_ref="tickets/DM-2",
        date_rebuilt=created_at,
        built=False,
    )

    jobs, checks = await _tick(mock_events)

    assert len(jobs) == 1
    assert checks["tickets/DM-2"].outcome is (
        KeeperSyncPushCheckOutcome.new_edition
    )
    assert checks["tickets/DM-2"].enqueued is True
    assert await _stamps(org_id) == {"tickets/DM-2": pushed_at.isoformat()}
    assert ((await _enqueues(org_id)) or {})["tickets/DM-2"][
        "date_rebuilt"
    ] is None

    await _sync_ltd_edition(org_id, ltd_id=3)
    await _finish_project_sync(org_id)
    mock_discovery.reset()

    jobs, checks = await _tick(mock_events)

    assert jobs == []
    assert checks["tickets/DM-2"].outcome is (
        KeeperSyncPushCheckOutcome.unchanged
    )
    assert checks["tickets/DM-2"].enqueued is False
    assert _ltd_paths(mock_discovery) == [_MAIN_PATH, "/editions/3"]
    assert await _stamps(org_id) == {"tickets/DM-2": pushed_at.isoformat()}

    uploaded_at = _now()
    _stub_edition(
        mock_discovery,
        ltd_id=3,
        slug="tickets-DM-2",
        tracked_ref="tickets/DM-2",
        date_rebuilt=uploaded_at,
    )
    before = _now()

    jobs, checks = await _tick(mock_events)

    assert len(jobs) == 1
    rebuilt = checks["tickets/DM-2"]
    assert rebuilt.outcome is KeeperSyncPushCheckOutcome.rebuilt
    assert rebuilt.enqueued is True
    assert rebuilt.push_lag is not None
    assert before - pushed_at <= rebuilt.push_lag <= _now() - pushed_at
    assert await _stamps(org_id) == {"tickets/DM-2": pushed_at.isoformat()}
    recorded = ((await _enqueues(org_id)) or {})["tickets/DM-2"]
    assert recorded["date_rebuilt"] is not None
    assert datetime.fromisoformat(recorded["date_rebuilt"]) == uploaded_at


@pytest.mark.asyncio
async def test_repeated_pushes_enqueue_again_on_the_last_rebuild(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    mock_events: DocverseEvents,
) -> None:
    """A rebuild for an early push does not end the watch on a later one.

    rubin/dp2's ``tickets/DM-56325`` (PRD #888): three pushes to one
    branch minutes apart, each starting a CI run, the stamp holding the
    latest. The first run's upload lands first: the check reads
    ``rebuilt`` and enqueues the project's sync, and the ref keeps its
    stamp. Once that sync has recorded the rebuild, the ref reads
    ``unchanged`` until the last run's upload rebuilds the edition again
    inside the window, and the tick after enqueues the sync a second
    time. Both enqueues measure their lag from the latest push. Once the
    window has passed, the ref ends as one ``completed`` visit.
    """
    first = _now() - timedelta(minutes=12)
    latest = _now() - timedelta(minutes=8)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-repeated")
        project_id = await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs={}
        )
        await _seed_synced_edition(
            db_session,
            org_id=org_id,
            project_id=project_id,
            slug="tickets-DM-1",
            git_ref="tickets/DM-1",
            ltd_id=2,
        )
    for pushed_at in (first, first + timedelta(minutes=2), latest):
        await _stamp_push(org_id, ref="tickets/DM-1", at=pushed_at)
    early_rebuild = _now() - timedelta(minutes=4)
    _stub_ltd(mock_discovery)
    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="tickets-DM-1",
        tracked_ref="tickets/DM-1",
        date_rebuilt=early_rebuild,
    )
    before = _now()

    jobs, checks = await _tick(mock_events)

    assert len(jobs) == 1
    early = checks["tickets/DM-1"]
    assert early.outcome is KeeperSyncPushCheckOutcome.rebuilt
    assert early.enqueued is True
    assert early.push_lag is not None
    assert before - latest <= early.push_lag <= _now() - latest
    assert await _stamps(org_id) == {"tickets/DM-1": latest.isoformat()}

    await _record_synced_rebuild(
        org_id, ltd_id=2, ltd_slug="tickets-DM-1", date_rebuilt=early_rebuild
    )
    await _finish_project_sync(org_id)

    jobs, checks = await _tick(mock_events)

    assert jobs == []
    assert checks["tickets/DM-1"].outcome is (
        KeeperSyncPushCheckOutcome.unchanged
    )
    assert await _stamps(org_id) == {"tickets/DM-1": latest.isoformat()}

    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="tickets-DM-1",
        tracked_ref="tickets/DM-1",
        date_rebuilt=_now(),
    )
    before = _now()

    jobs, checks = await _tick(mock_events)

    assert len(jobs) == 1
    late = checks["tickets/DM-1"]
    assert late.outcome is KeeperSyncPushCheckOutcome.rebuilt
    assert late.enqueued is True
    assert late.push_lag is not None
    assert before - latest <= late.push_lag <= _now() - latest
    assert await _stamps(org_id) == {"tickets/DM-1": latest.isoformat()}

    await _finish_project_sync(org_id)
    await _let_window_pass(org_id)

    jobs, checks = await _tick(mock_events)

    assert jobs == []
    assert set(checks) == {"tickets/DM-1"}
    assert checks["tickets/DM-1"].outcome is (
        KeeperSyncPushCheckOutcome.completed
    )
    assert await _stamps(org_id) == {}
    assert await _enqueues(org_id) == {}


@pytest.mark.asyncio
async def test_synced_ref_completes_once_its_window_closes(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    mock_events: DocverseEvents,
) -> None:
    """A ref that enqueued in its window ends as one ``completed`` event.

    The first tick enqueues the ref's sync and records the enqueue. Once
    the window has passed, the next tick prunes the ref from both maps
    with no LTD call and reports it ``completed``, not ``expired``: the
    push did produce a sync. The tick after has nothing left to report.
    """
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-completed")
        project_id = await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs={"tickets/DM-1": pushed_at}
        )
        await _seed_synced_edition(
            db_session,
            org_id=org_id,
            project_id=project_id,
            slug="tickets-DM-1",
            git_ref="tickets/DM-1",
            ltd_id=2,
        )
    _stub_ltd(mock_discovery)
    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="tickets-DM-1",
        tracked_ref="tickets/DM-1",
        date_rebuilt=_now() - timedelta(minutes=1),
    )

    jobs, checks = await _tick(mock_events)

    assert len(jobs) == 1
    assert checks["tickets/DM-1"].outcome is (
        KeeperSyncPushCheckOutcome.rebuilt
    )
    assert set(await _enqueues(org_id) or {}) == {"tickets/DM-1"}

    await _finish_project_sync(org_id)
    await _let_window_pass(org_id)
    mock_discovery.reset()

    jobs, checks = await _tick(mock_events)

    assert jobs == []
    assert _ltd_paths(mock_discovery) == []
    assert set(checks) == {"tickets/DM-1"}
    completed = checks["tickets/DM-1"]
    assert completed.outcome is KeeperSyncPushCheckOutcome.completed
    assert completed.enqueued is False
    assert completed.push_lag is None
    assert await _stamps(org_id) == {}
    assert await _enqueues(org_id) == {}

    jobs, checks = await _tick(mock_events)

    assert jobs == []
    assert checks == {}


@pytest.mark.asyncio
async def test_unsynced_ref_expires_once_its_window_closes(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    mock_events: DocverseEvents,
) -> None:
    """A push whose CI never uploads ends as one ``expired`` event.

    Every tick of the window finds the ref's edition as last synced, so
    nothing is enqueued or recorded; once the window has passed the ref
    is pruned and reported ``expired``, and never again.
    """
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-expires-once")
        project_id = await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs={"tickets/DM-1": pushed_at}
        )
        await _seed_synced_edition(
            db_session,
            org_id=org_id,
            project_id=project_id,
            slug="tickets-DM-1",
            git_ref="tickets/DM-1",
            ltd_id=2,
        )
    _stub_ltd(mock_discovery)
    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="tickets-DM-1",
        tracked_ref="tickets/DM-1",
        date_rebuilt=_SYNCED_AT,
    )

    jobs, checks = await _tick(mock_events)

    assert jobs == []
    assert checks["tickets/DM-1"].outcome is (
        KeeperSyncPushCheckOutcome.unchanged
    )
    assert await _enqueues(org_id) is None

    await _let_window_pass(org_id)

    jobs, checks = await _tick(mock_events)

    assert jobs == []
    assert set(checks) == {"tickets/DM-1"}
    expired = checks["tickets/DM-1"]
    assert expired.outcome is KeeperSyncPushCheckOutcome.expired
    assert expired.enqueued is False
    assert expired.push_lag is None
    assert await _stamps(org_id) == {}
    assert await _enqueues(org_id) == {}

    jobs, checks = await _tick(mock_events)

    assert jobs == []
    assert checks == {}


@pytest.mark.asyncio
async def test_pruned_enqueue_does_not_complete_a_later_push(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    mock_events: DocverseEvents,
) -> None:
    """A later push to a ref starts with no enqueue on record.

    The first push's rebuild is synced and its window ends
    ``completed``, pruning the ref's enqueue with its stamp. A second
    push to the same ref whose CI never uploads then ends ``expired``:
    the first push's sync does not count for it.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-later-push")
        project_id = await _seed_pushed_project(
            db_session,
            org_id=org_id,
            pushed_refs={"tickets/DM-1": _now() - timedelta(minutes=10)},
        )
        await _seed_synced_edition(
            db_session,
            org_id=org_id,
            project_id=project_id,
            slug="tickets-DM-1",
            git_ref="tickets/DM-1",
            ltd_id=2,
        )
    rebuilt_at = _now() - timedelta(minutes=1)
    _stub_ltd(mock_discovery)
    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="tickets-DM-1",
        tracked_ref="tickets/DM-1",
        date_rebuilt=rebuilt_at,
    )

    jobs, checks = await _tick(mock_events)

    assert len(jobs) == 1
    assert checks["tickets/DM-1"].enqueued is True
    await _record_synced_rebuild(
        org_id, ltd_id=2, ltd_slug="tickets-DM-1", date_rebuilt=rebuilt_at
    )
    await _finish_project_sync(org_id)
    await _let_window_pass(org_id)

    jobs, checks = await _tick(mock_events)

    assert checks["tickets/DM-1"].outcome is (
        KeeperSyncPushCheckOutcome.completed
    )
    assert await _enqueues(org_id) == {}

    await _stamp_push(org_id, ref="tickets/DM-1", at=_now())

    jobs, checks = await _tick(mock_events)

    assert jobs == []
    assert checks["tickets/DM-1"].outcome is (
        KeeperSyncPushCheckOutcome.unchanged
    )

    await _let_window_pass(org_id)

    jobs, checks = await _tick(mock_events)

    assert jobs == []
    assert set(checks) == {"tickets/DM-1"}
    assert checks["tickets/DM-1"].outcome is (
        KeeperSyncPushCheckOutcome.expired
    )
    assert await _stamps(org_id) == {}
    assert await _enqueues(org_id) == {}


@pytest.mark.asyncio
async def test_unrecorded_rebuild_is_enqueued_once_per_backoff(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    mock_events: DocverseEvents,
) -> None:
    """A sync that never records the rebuild re-runs once per backoff.

    Each enqueued sync completes without recording LTD's rebuild on the
    edition's state row, as one does when a lifecycle tombstone's review
    cannot read the repository's live refs from GitHub, or when the
    build copy keeps failing, so the ref reads ``rebuilt`` on every tick
    of its window. The tick that first sees the rebuild enqueues the
    project's sync. The ticks inside the 15-minute backoff report
    ``rebuilt`` with ``enqueued`` false and no lag and leave the
    recorded enqueue as it was; the first tick after it enqueues again.
    Five-minute ticks over the one-hour window enqueue four times, not
    twelve, and the window still closes ``completed``.
    """
    pushed_at = _now() - timedelta(minutes=1)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-backoff")
        project_id = await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs={"tickets/DM-1": pushed_at}
        )
        await _seed_synced_edition(
            db_session,
            org_id=org_id,
            project_id=project_id,
            slug="tickets-DM-1",
            git_ref="tickets/DM-1",
            ltd_id=2,
        )
    _stub_ltd(mock_discovery)
    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="tickets-DM-1",
        tracked_ref="tickets/DM-1",
        date_rebuilt=_now() - timedelta(seconds=30),
    )
    tick_interval = timedelta(minutes=5)
    window = timedelta(seconds=config.keeper_sync_push_window_seconds)
    enqueued_on: list[int] = []

    for tick in range(window // tick_interval):
        recorded = ((await _enqueues(org_id)) or {}).get("tickets/DM-1")
        jobs, checks = await _tick(mock_events)
        check = checks["tickets/DM-1"]
        assert check.outcome is KeeperSyncPushCheckOutcome.rebuilt
        if jobs:
            enqueued_on.append(tick)
            assert check.enqueued is True
            assert check.push_lag is not None
            await _finish_project_sync(org_id)
        else:
            assert check.enqueued is False
            assert check.push_lag is None
            assert (await _enqueues(org_id) or {})["tickets/DM-1"] == recorded
        await _advance_clock(org_id, by=tick_interval)

    assert enqueued_on == [0, 3, 6, 9]

    jobs, checks = await _tick(mock_events)

    assert jobs == []
    assert set(checks) == {"tickets/DM-1"}
    assert checks["tickets/DM-1"].outcome is (
        KeeperSyncPushCheckOutcome.completed
    )
    assert await _stamps(org_id) == {}
    assert await _enqueues(org_id) == {}


@pytest.mark.asyncio
async def test_new_rebuild_inside_the_backoff_enqueues_at_once(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    mock_events: DocverseEvents,
) -> None:
    """A second LTD rebuild of the ref is not held to the first's backoff.

    The first rebuild's sync completes without recording it, so the next
    tick reads ``rebuilt`` for that same rebuild and is held back. LTD
    then rebuilds the edition again, for a later CI run; the tick after,
    well inside the backoff, enqueues the project's sync for the new
    rebuild and records it.
    """
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-backoff-rebuild")
        project_id = await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs={"tickets/DM-1": pushed_at}
        )
        await _seed_synced_edition(
            db_session,
            org_id=org_id,
            project_id=project_id,
            slug="tickets-DM-1",
            git_ref="tickets/DM-1",
            ltd_id=2,
        )
    _stub_ltd(mock_discovery)
    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="tickets-DM-1",
        tracked_ref="tickets/DM-1",
        date_rebuilt=_now() - timedelta(minutes=2),
    )

    jobs, checks = await _tick(mock_events)

    assert len(jobs) == 1
    assert checks["tickets/DM-1"].enqueued is True
    await _finish_project_sync(org_id)
    await _advance_clock(org_id, by=timedelta(minutes=5))

    jobs, checks = await _tick(mock_events)

    assert jobs == []
    assert checks["tickets/DM-1"].outcome is (
        KeeperSyncPushCheckOutcome.rebuilt
    )
    assert checks["tickets/DM-1"].enqueued is False

    second_rebuild = _now()
    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="tickets-DM-1",
        tracked_ref="tickets/DM-1",
        date_rebuilt=second_rebuild,
    )

    jobs, checks = await _tick(mock_events)

    assert len(jobs) == 1
    assert checks["tickets/DM-1"].outcome is (
        KeeperSyncPushCheckOutcome.rebuilt
    )
    assert checks["tickets/DM-1"].enqueued is True
    recorded = ((await _enqueues(org_id)) or {})["tickets/DM-1"]
    assert recorded["date_rebuilt"] is not None
    assert datetime.fromisoformat(recorded["date_rebuilt"]) == second_rebuild


@pytest.mark.asyncio
async def test_held_back_ref_records_nothing_when_its_project_syncs(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    mock_events: DocverseEvents,
) -> None:
    """A held-back ref keeps its record when the project syncs anyway.

    The ref's first rebuild enqueues the project's sync, which completes
    without recording it. On the next tick LTD's ``main`` has rebuilt,
    so the ``main`` check enqueues the project's sync; the ref reads
    ``rebuilt`` for the rebuild its last enqueue was for and is held
    back. It reports ``enqueued`` false with no lag, its log line says
    it was held back, and its recorded enqueue stays as it was, so its
    backoff still runs from that enqueue.
    """
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-backoff-main")
        project_id = await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs={"tickets/DM-1": pushed_at}
        )
        await _seed_synced_edition(
            db_session,
            org_id=org_id,
            project_id=project_id,
            slug="tickets-DM-1",
            git_ref="tickets/DM-1",
            ltd_id=2,
        )
    _stub_ltd(mock_discovery)
    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="tickets-DM-1",
        tracked_ref="tickets/DM-1",
        date_rebuilt=_now() - timedelta(minutes=2),
    )

    jobs, _ = await _tick(mock_events)

    assert len(jobs) == 1
    await _finish_project_sync(org_id)
    recorded = ((await _enqueues(org_id)) or {})["tickets/DM-1"]
    _stub_edition(
        mock_discovery,
        ltd_id=_MAIN_LTD_ID,
        slug="main",
        tracked_ref="main",
        date_rebuilt=_now(),
    )

    with capture_logs() as captured:
        jobs, checks = await _tick(mock_events)

    assert len(jobs) == 1
    held = checks["tickets/DM-1"]
    assert held.outcome is KeeperSyncPushCheckOutcome.rebuilt
    assert held.enqueued is False
    assert held.push_lag is None
    assert ((await _enqueues(org_id)) or {})["tickets/DM-1"] == recorded
    visits = [
        entry
        for entry in captured
        if entry["event"] == "Tier-main: checked pushed ref"
    ]
    assert len(visits) == 1
    assert visits[0]["enqueued"] is False
    assert visits[0]["held_back"] is True


@pytest.mark.asyncio
async def test_rebuilt_pushed_ref_enqueues_and_keeps_its_stamp(
    app: None, db_session: AsyncSession, mock_discovery: respx.Router
) -> None:
    """LTD rebuilt the pushed branch's edition: one sync, stamp kept.

    The project's ``main`` is unchanged, so the sync comes from the push
    check alone, through one ``GET /editions/<id>`` of the edition the
    ref's Docverse edition maps to. The ref stays stamped for the rest
    of its window, so a later rebuild of it is caught too.
    """
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-rebuilt")
        project_id = await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs={"tickets/DM-1": pushed_at}
        )
        await _seed_synced_edition(
            db_session,
            org_id=org_id,
            project_id=project_id,
            slug="tickets-DM-1",
            git_ref="tickets/DM-1",
            ltd_id=2,
        )
    _stub_ltd(mock_discovery)
    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="tickets-DM-1",
        tracked_ref="tickets/DM-1",
        date_rebuilt=_now() - timedelta(minutes=1),
    )

    jobs = await _run_tier_main()

    assert len(jobs) == 1
    assert jobs[0].kwargs["payload"]["ltd_slug"] == _SLUG
    assert "run_id" not in jobs[0].kwargs["payload"]
    assert _ltd_paths(mock_discovery) == [_MAIN_PATH, "/editions/2"]
    assert await _stamps(org_id) == {"tickets/DM-1": pushed_at.isoformat()}


@pytest.mark.asyncio
async def test_enqueue_is_recorded_beside_the_stamp(
    app: None, db_session: AsyncSession, mock_discovery: respx.Router
) -> None:
    """A visit that enqueues the ref's sync records when, and for what.

    The enqueue lands in ``github_pushed_refs_enqueued``, keyed like the
    stamp, with the LTD rebuild the visit found; a ref whose visit
    enqueued nothing gets no entry.
    """
    pushed_at = _now() - timedelta(minutes=10)
    rebuilt_at = _now() - timedelta(minutes=1)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-enqueue-record")
        project_id = await _seed_pushed_project(
            db_session,
            org_id=org_id,
            pushed_refs={"tickets/DM-1": pushed_at, "tickets/DM-3": pushed_at},
        )
        for ref, ltd_id in (("tickets/DM-1", 2), ("tickets/DM-3", 4)):
            await _seed_synced_edition(
                db_session,
                org_id=org_id,
                project_id=project_id,
                slug=ref.replace("/", "-"),
                git_ref=ref,
                ltd_id=ltd_id,
            )
    _stub_ltd(mock_discovery)
    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="tickets-DM-1",
        tracked_ref="tickets/DM-1",
        date_rebuilt=rebuilt_at,
    )
    _stub_edition(
        mock_discovery,
        ltd_id=4,
        slug="tickets-DM-3",
        tracked_ref="tickets/DM-3",
        date_rebuilt=_SYNCED_AT,
    )
    before = _now()

    jobs = await _run_tier_main()

    assert len(jobs) == 1
    enqueues = await _enqueues(org_id)
    assert enqueues is not None
    assert set(enqueues) == {"tickets/DM-1"}
    entry = enqueues["tickets/DM-1"]
    assert set(entry) == {"date_enqueued", "date_rebuilt"}
    assert entry["date_enqueued"] is not None
    assert before <= datetime.fromisoformat(entry["date_enqueued"]) <= _now()
    assert entry["date_rebuilt"] is not None
    assert datetime.fromisoformat(entry["date_rebuilt"]) == rebuilt_at
    assert await _stamps(org_id) == {
        "tickets/DM-1": pushed_at.isoformat(),
        "tickets/DM-3": pushed_at.isoformat(),
    }


@pytest.mark.asyncio
async def test_pushed_ref_without_edition_enqueues_on_unseen_ltd_edition(
    app: None, db_session: AsyncSession, mock_discovery: respx.Router
) -> None:
    """No edition tracks the ref yet, and LTD lists one not seen: sync.

    The fallback lists the project's edition URLs, reads their ids, and
    fetches the one edition keeper-sync has no state row for, which
    tracks the pushed ref. The ref keeps its stamp.
    """
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-new")
        await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs={"tickets/DM-2": pushed_at}
        )
    _stub_ltd(mock_discovery)
    _stub_listing(mock_discovery, [3, _MAIN_LTD_ID])
    _stub_edition(
        mock_discovery,
        ltd_id=3,
        slug="tickets-DM-2",
        tracked_ref="tickets/DM-2",
        date_rebuilt=_now() - timedelta(minutes=1),
    )

    jobs = await _run_tier_main()

    assert len(jobs) == 1
    assert _ltd_paths(mock_discovery) == [
        _MAIN_PATH,
        f"/products/{_SLUG}/editions/",
        "/editions/3",
    ]
    assert await _stamps(org_id) == {"tickets/DM-2": pushed_at.isoformat()}


@pytest.mark.asyncio
async def test_unseen_edition_of_another_ref_keeps_the_stamp(
    app: None, db_session: AsyncSession, mock_discovery: respx.Router
) -> None:
    """LTD's unseen edition tracks some other ref: no sync, stamp kept.

    A dormant project can carry an edition keeper-sync has not synced
    yet, from a branch the push did not touch. Syncing it would not
    bring in the pushed branch's edition, which LTD has not created yet,
    so the ref keeps its stamp and the tick after that edition appears
    catches it.
    """
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-other-unseen")
        await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs={"tickets/DM-2": pushed_at}
        )
    _stub_ltd(mock_discovery)
    _stub_listing(mock_discovery, [3, _MAIN_LTD_ID])
    _stub_edition(
        mock_discovery,
        ltd_id=3,
        slug="tickets-DM-9",
        tracked_ref="tickets/DM-9",
        date_rebuilt=_now() - timedelta(days=2),
    )

    jobs = await _run_tier_main()

    assert jobs == []
    assert await _stamps(org_id) == {"tickets/DM-2": pushed_at.isoformat()}


@pytest.mark.asyncio
async def test_unseen_editions_are_fetched_once_for_the_project(
    app: None, db_session: AsyncSession, mock_discovery: respx.Router
) -> None:
    """Two pushed refs share one listing and one fetch of each unseen edition.

    Only the ref whose edition LTD has created is a ``new_edition``; the
    other ref's CI has not uploaded yet, so it is ``not_found``. Both
    keep their stamps.
    """
    stamps = {
        "tickets/DM-2": _now() - timedelta(minutes=10),
        "tickets/DM-5": _now() - timedelta(minutes=5),
    }
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-shared-unseen")
        await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs=stamps
        )
    _stub_ltd(mock_discovery)
    _stub_listing(mock_discovery, [3, _MAIN_LTD_ID])
    _stub_edition(
        mock_discovery,
        ltd_id=3,
        slug="tickets-DM-2",
        tracked_ref="tickets/DM-2",
        date_rebuilt=_now() - timedelta(minutes=1),
    )

    with capture_logs() as captured:
        jobs = await _run_tier_main()

    assert len(jobs) == 1
    assert _ltd_paths(mock_discovery) == [
        _MAIN_PATH,
        f"/products/{_SLUG}/editions/",
        "/editions/3",
    ]
    assert {
        entry["github_ref"]: entry["outcome"]
        for entry in captured
        if entry["event"] == "Tier-main: checked pushed ref"
    } == {"tickets/DM-2": "new_edition", "tickets/DM-5": "not_found"}
    assert await _stamps(org_id) == {
        ref: pushed_at.isoformat() for ref, pushed_at in stamps.items()
    }


@pytest.mark.asyncio
async def test_unseen_edition_fetches_are_capped_newest_first(
    app: None, db_session: AsyncSession, mock_discovery: respx.Router
) -> None:
    """Only the newest unseen editions are fetched, bounding the LTD calls.

    LTD lists five editions keeper-sync has not seen; the three with the
    highest LTD ids, the most recently created, are fetched, and the
    pushed ref's edition is the newest.
    """
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-capped-unseen")
        await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs={"tickets/DM-2": pushed_at}
        )
    _stub_ltd(mock_discovery)
    _stub_listing(mock_discovery, [3, 4, 5, 6, 7, _MAIN_LTD_ID])
    for ltd_id in (3, 4, 5, 6):
        _stub_edition(
            mock_discovery,
            ltd_id=ltd_id,
            slug=f"tickets-DM-{ltd_id}0",
            tracked_ref=f"tickets/DM-{ltd_id}0",
            date_rebuilt=_now() - timedelta(days=2),
        )
    _stub_edition(
        mock_discovery,
        ltd_id=7,
        slug="tickets-DM-2",
        tracked_ref="tickets/DM-2",
        date_rebuilt=_now() - timedelta(minutes=1),
    )

    jobs = await _run_tier_main()

    assert len(jobs) == 1
    assert _ltd_paths(mock_discovery) == [
        _MAIN_PATH,
        f"/products/{_SLUG}/editions/",
        "/editions/7",
        "/editions/6",
        "/editions/5",
    ]
    assert await _stamps(org_id) == {"tickets/DM-2": pushed_at.isoformat()}


@pytest.mark.asyncio
async def test_pushed_ref_without_edition_or_unseen_edition_keeps_stamp(
    app: None, db_session: AsyncSession, mock_discovery: respx.Router
) -> None:
    """LTD has not created the ref's edition yet: no sync, stamp kept."""
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-not-found")
        await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs={"tickets/DM-2": pushed_at}
        )
    _stub_ltd(mock_discovery)
    _stub_listing(mock_discovery, [_MAIN_LTD_ID])

    jobs = await _run_tier_main()

    assert jobs == []
    assert await _stamps(org_id) == {"tickets/DM-2": pushed_at.isoformat()}


@pytest.mark.asyncio
async def test_unchanged_pushed_ref_keeps_its_stamp(
    app: None, db_session: AsyncSession, mock_discovery: respx.Router
) -> None:
    """LTD has not rebuilt the ref's edition yet: no sync, stamp kept."""
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-unchanged")
        project_id = await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs={"tickets/DM-1": pushed_at}
        )
        await _seed_synced_edition(
            db_session,
            org_id=org_id,
            project_id=project_id,
            slug="tickets-DM-1",
            git_ref="tickets/DM-1",
            ltd_id=2,
        )
    _stub_ltd(mock_discovery)
    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="tickets-DM-1",
        tracked_ref="tickets/DM-1",
        date_rebuilt=_SYNCED_AT,
    )

    jobs = await _run_tier_main()

    assert jobs == []
    assert _ltd_paths(mock_discovery) == [_MAIN_PATH, "/editions/2"]
    assert await _stamps(org_id) == {"tickets/DM-1": pushed_at.isoformat()}


@pytest.mark.asyncio
async def test_expired_pushed_ref_is_pruned_without_ltd_call(
    app: None, db_session: AsyncSession, mock_discovery: respx.Router
) -> None:
    """A ref past its window is pruned: no LTD call, no sync."""
    live_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-expired")
        project_id = await _seed_pushed_project(
            db_session,
            org_id=org_id,
            pushed_refs={
                "tickets/DM-1": _now() - timedelta(hours=2),
                "tickets/DM-3": live_at,
            },
        )
        await _seed_synced_edition(
            db_session,
            org_id=org_id,
            project_id=project_id,
            slug="tickets-DM-3",
            git_ref="tickets/DM-3",
            ltd_id=4,
        )
    _stub_ltd(mock_discovery)
    _stub_edition(
        mock_discovery,
        ltd_id=4,
        slug="tickets-DM-3",
        tracked_ref="tickets/DM-3",
        date_rebuilt=_SYNCED_AT,
    )

    jobs = await _run_tier_main()

    assert jobs == []
    assert _ltd_paths(mock_discovery) == [_MAIN_PATH, "/editions/4"]
    assert await _stamps(org_id) == {"tickets/DM-3": live_at.isoformat()}


@pytest.mark.asyncio
async def test_ltd_error_keeps_the_stamp_and_reports_to_sentry(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An LTD failure keeps the stamp for the next tick and goes to Sentry.

    The failure stops the project's visit: its other live ref is left
    unchecked for the next tick rather than spending another LTD call.
    """
    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)
    first_at = _now() - timedelta(minutes=20)
    second_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-error")
        project_id = await _seed_pushed_project(
            db_session,
            org_id=org_id,
            pushed_refs={"tickets/DM-1": first_at, "tickets/DM-3": second_at},
        )
        for ref, ltd_id in (("tickets/DM-1", 2), ("tickets/DM-3", 4)):
            await _seed_synced_edition(
                db_session,
                org_id=org_id,
                project_id=project_id,
                slug=ref.replace("/", "-"),
                git_ref=ref,
                ltd_id=ltd_id,
            )
    _stub_ltd(mock_discovery)
    # 403 is not retried, so the failure surfaces without backoff.
    mock_discovery.get(f"{LTD_BASE}/editions/2").mock(
        return_value=httpx.Response(403)
    )

    jobs = await _run_tier_main()

    assert jobs == []
    assert len(captured) == 1
    assert isinstance(captured[0], LtdClientError)
    assert _ltd_paths(mock_discovery) == [_MAIN_PATH, "/editions/2"]
    assert await _stamps(org_id) == {
        "tickets/DM-1": first_at.isoformat(),
        "tickets/DM-3": second_at.isoformat(),
    }


@pytest.mark.asyncio
async def test_main_check_ltd_failure_defers_the_pushed_refs(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When LTD fails the ``main`` check, the pushed refs wait a tick.

    The ``main`` check's failure has already ridden out the LTD client's
    retries; the project's refs keep their stamps and cost no call.
    """
    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-main-down")
        project_id = await _seed_pushed_project(
            db_session,
            org_id=org_id,
            pushed_refs={"tickets/DM-1": pushed_at},
            dormant=False,
        )
        await _seed_synced_edition(
            db_session,
            org_id=org_id,
            project_id=project_id,
            slug="tickets-DM-1",
            git_ref="tickets/DM-1",
            ltd_id=2,
        )
    _stub_ltd(mock_discovery)
    mock_discovery.get(f"{LTD_BASE}/editions/{_MAIN_LTD_ID}").mock(
        return_value=httpx.Response(403)
    )

    jobs = await _run_tier_main()

    assert jobs == []
    assert len(captured) == 1
    assert _ltd_paths(mock_discovery) == [_MAIN_PATH]
    assert await _stamps(org_id) == {"tickets/DM-1": pushed_at.isoformat()}


@pytest.mark.asyncio
async def test_hot_path_off_leaves_tier_main_as_it_was(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With the hot path off, stamps are neither checked nor settled.

    The project is hot, so ``tier_main``'s ``main`` check runs and makes
    its one LTD call; a rebuilt pushed ref and an expired one cost
    nothing, enqueue nothing, and stay on the row as they were.
    """
    monkeypatch.setattr(config, "keeper_sync_push_hot_path_enabled", False)
    stamps = {
        "tickets/DM-1": _now() - timedelta(minutes=10),
        "old": _now() - timedelta(hours=3),
    }
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-off")
        project_id = await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs=stamps, dormant=False
        )
        await _seed_synced_edition(
            db_session,
            org_id=org_id,
            project_id=project_id,
            slug="tickets-DM-1",
            git_ref="tickets/DM-1",
            ltd_id=2,
        )
    _stub_ltd(mock_discovery)
    _stub_edition(
        mock_discovery,
        ltd_id=_MAIN_LTD_ID,
        slug="main",
        tracked_ref="main",
        date_rebuilt=_SYNCED_AT,
    )
    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="tickets-DM-1",
        tracked_ref="tickets/DM-1",
        date_rebuilt=_now(),
    )

    jobs = await _run_tier_main()

    assert jobs == []
    assert _ltd_paths(mock_discovery) == [_MAIN_PATH]
    assert await _stamps(org_id) == {
        ref: pushed_at.isoformat() for ref, pushed_at in stamps.items()
    }
    assert await _enqueues(org_id) is None


@pytest.mark.asyncio
async def test_active_job_skips_the_enqueue_and_keeps_the_stamp(
    app: None, db_session: AsyncSession, mock_discovery: respx.Router
) -> None:
    """A sync already queued for the project holds its slot.

    The push check's enqueue goes through the same per-project mutex as
    every tier's, so no second job is created, and the ref keeps its
    stamp to be checked again once that job has run.
    """
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-mutex")
        project_id = await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs={"tickets/DM-1": pushed_at}
        )
        await _seed_synced_edition(
            db_session,
            org_id=org_id,
            project_id=project_id,
            slug="tickets-DM-1",
            git_ref="tickets/DM-1",
            ltd_id=2,
        )
        await QueueJobStore(session=db_session, logger=_logger()).create(
            kind=JobKind.keeper_sync_project,
            org_id=org_id,
            keeper_sync_run_id=None,
            subject_label=_SLUG,
            backend_job_id="arq-job-prior",
        )
    _stub_ltd(mock_discovery)
    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="tickets-DM-1",
        tracked_ref="tickets/DM-1",
        date_rebuilt=_now() - timedelta(minutes=1),
    )

    jobs = await _run_tier_main()

    assert jobs == []
    assert await _stamps(org_id) == {"tickets/DM-1": pushed_at.isoformat()}


@pytest.mark.asyncio
async def test_rebuilt_tag_release_edition_enqueues(
    app: None, db_session: AsyncSession, mock_discovery: respx.Router
) -> None:
    """A tag push is checked against the release edition tracking it."""
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-tag")
        project_id = await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs={"v1.2.0": pushed_at}
        )
        await _seed_synced_edition(
            db_session,
            org_id=org_id,
            project_id=project_id,
            slug="v1.2.0",
            git_ref="v1.2.0",
            ltd_id=5,
            kind=EditionKind.release,
        )
    _stub_ltd(mock_discovery)
    _stub_edition(
        mock_discovery,
        ltd_id=5,
        slug="v1.2.0",
        tracked_ref="v1.2.0",
        date_rebuilt=_now() - timedelta(minutes=1),
    )

    jobs = await _run_tier_main()

    assert len(jobs) == 1
    assert _ltd_paths(mock_discovery) == [_MAIN_PATH, "/editions/5"]
    assert await _stamps(org_id) == {"v1.2.0": pushed_at.isoformat()}


@pytest.mark.asyncio
async def test_pushed_main_shares_the_main_check(
    app: None, db_session: AsyncSession, mock_discovery: respx.Router
) -> None:
    """A push to ``main`` on a hot project rides ``tier_main``'s own check.

    The ``main`` check fetches LTD's ``main`` edition and finds it
    rebuilt; the pushed ref resolves to the same edition, reuses that
    fetch, and shares the project's one enqueue. It keeps its stamp.
    """
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-main")
        await _seed_pushed_project(
            db_session,
            org_id=org_id,
            pushed_refs={"main": pushed_at},
            dormant=False,
        )
    _stub_ltd(mock_discovery)
    _stub_edition(
        mock_discovery,
        ltd_id=_MAIN_LTD_ID,
        slug="main",
        tracked_ref="main",
        date_rebuilt=_now() - timedelta(minutes=1),
    )

    jobs = await _run_tier_main()

    assert len(jobs) == 1
    assert _ltd_paths(mock_discovery) == [_MAIN_PATH]
    assert await _stamps(org_id) == {"main": pushed_at.isoformat()}


@pytest.mark.asyncio
async def test_push_during_the_visit_keeps_its_newer_stamp(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A ref pushed again while the tick ran keeps its newer stamp.

    The new push lands between the visit's read of the stamps and the
    settling write, as a webhook can at any time. That write prunes the
    project's expired ref from a fresh read of the row, so it neither
    drops the newer push nor writes back the stamp the visit read.
    """
    module = importlib.import_module(
        "docverse_server.worker.functions.keeper_sync"
    )
    real_enqueue = module._enqueue_tier_project_sync
    pushed_again = _now()

    async def enqueue_then_push(**kwargs: Any) -> bool:
        enqueued = await real_enqueue(**kwargs)
        await _stamp_push(
            kwargs["org_id"], ref="tickets/DM-1", at=pushed_again
        )
        return bool(enqueued)

    monkeypatch.setattr(
        module, "_enqueue_tier_project_sync", enqueue_then_push
    )
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-again")
        project_id = await _seed_pushed_project(
            db_session,
            org_id=org_id,
            pushed_refs={
                "tickets/DM-1": _now() - timedelta(minutes=10),
                "old": _now() - timedelta(hours=2),
            },
        )
        await _seed_synced_edition(
            db_session,
            org_id=org_id,
            project_id=project_id,
            slug="tickets-DM-1",
            git_ref="tickets/DM-1",
            ltd_id=2,
        )
    _stub_ltd(mock_discovery)
    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="tickets-DM-1",
        tracked_ref="tickets/DM-1",
        date_rebuilt=_now() - timedelta(minutes=1),
    )

    jobs = await _run_tier_main()

    assert len(jobs) == 1
    assert await _stamps(org_id) == {"tickets/DM-1": pushed_again.isoformat()}


@pytest.mark.asyncio
async def test_edition_gone_from_ltd_falls_back_to_the_listing(
    app: None, db_session: AsyncSession, mock_discovery: respx.Router
) -> None:
    """LTD lost the ref's synced edition: the listing check decides.

    A branch deleted and pushed again gets a new LTD edition; the old
    one answers 404, and the listing shows the new id unseen, tracking
    the ref.
    """
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-gone")
        project_id = await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs={"tickets/DM-1": pushed_at}
        )
        await _seed_synced_edition(
            db_session,
            org_id=org_id,
            project_id=project_id,
            slug="tickets-DM-1",
            git_ref="tickets/DM-1",
            ltd_id=2,
        )
    _stub_ltd(mock_discovery)
    mock_discovery.get(f"{LTD_BASE}/editions/2").mock(
        return_value=httpx.Response(404)
    )
    _stub_listing(mock_discovery, [6])
    _stub_edition(
        mock_discovery,
        ltd_id=6,
        slug="tickets-DM-1",
        tracked_ref="tickets/DM-1",
        date_rebuilt=_now() - timedelta(minutes=1),
    )

    jobs = await _run_tier_main()

    assert len(jobs) == 1
    assert _ltd_paths(mock_discovery) == [
        _MAIN_PATH,
        "/editions/2",
        f"/products/{_SLUG}/editions/",
        "/editions/6",
    ]
    assert await _stamps(org_id) == {"tickets/DM-1": pushed_at.isoformat()}


_TOMBSTONED_AT = _now() - timedelta(days=2)
"""When the lifecycle tombstone tests' editions were tombstoned."""


async def _seed_preemptive_tombstone(
    session: AsyncSession, *, org_id: int, ltd_id: int, ltd_slug: str
) -> None:
    """Tombstone an LTD edition keeper-sync never imported.

    The proactive lifecycle pass's veto (``lifecycle_preemptive``): a
    state row with no Docverse edition and no sync, tombstoned
    ``_TOMBSTONED_AT``.
    """
    state = await KeeperSyncTombstoneService(
        session=session,
        state_store=KeeperSyncStateStore(session=session, logger=_logger()),
        logger=_logger(),
    ).record(
        org_id=org_id,
        resource_type=ResourceType.edition,
        ltd_id=ltd_id,
        ltd_slug=ltd_slug,
        reason=TombstoneReason.lifecycle_preemptive,
        note="draft_inactivity",
    )
    await session.execute(
        update(SqlKeeperSyncState)
        .where(SqlKeeperSyncState.id == state.id)
        .values(date_tombstoned=_TOMBSTONED_AT)
    )


async def _push_outcomes() -> dict[str, str]:
    """Run one ``tier_main`` tick; return each visited ref's outcome."""
    with capture_logs() as captured:
        await _run_tier_main()
    return {
        entry["github_ref"]: entry["outcome"]
        for entry in captured
        if entry["event"] == "Tier-main: checked pushed ref"
    }


@pytest.mark.asyncio
async def test_push_to_rebuilt_preemptive_tombstone_enqueues(
    app: None, db_session: AsyncSession, mock_discovery: respx.Router
) -> None:
    """A rebuilt edition vetoed before import reads ``rebuilt`` (PRD #830).

    rdo-151's case: the draft ``DM-53614`` was tombstoned
    ``lifecycle_preemptive`` at import, then its author pushed again and
    LTD rebuilt it. No Docverse edition tracks the ref, so the check
    finds the tombstone among the project's listed editions by the slug
    LTD gives the ref's edition, confirms the ref against the fetched
    edition, and compares its rebuild with the veto. The sync it
    enqueues is what judges the tombstone again.
    """
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-tomb-pre")
        await _seed_pushed_project(
            db_session,
            org_id=org_id,
            pushed_refs={"tickets/DM-53614": pushed_at},
        )
        await _seed_preemptive_tombstone(
            db_session, org_id=org_id, ltd_id=2, ltd_slug="DM-53614"
        )
    _stub_ltd(mock_discovery)
    _stub_listing(mock_discovery, [2, _MAIN_LTD_ID])
    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="DM-53614",
        tracked_ref="tickets/DM-53614",
        date_rebuilt=_now() - timedelta(minutes=1),
    )

    assert await _push_outcomes() == {"tickets/DM-53614": "rebuilt"}
    assert _ltd_paths(mock_discovery) == [
        _MAIN_PATH,
        f"/products/{_SLUG}/editions/",
        "/editions/2",
    ]
    assert await _stamps(org_id) == {"tickets/DM-53614": pushed_at.isoformat()}


@pytest.mark.asyncio
async def test_push_check_prefers_the_newest_preemptive_tombstone_on_a_slug(
    app: None, db_session: AsyncSession, mock_discovery: respx.Router
) -> None:
    """Several tombstones on the ref's slug are tried newest first.

    LTD recreated the ref's edition under the same slug, so two
    ``lifecycle_preemptive`` rows name it. The older edition is gone
    from LTD; the newer one was rebuilt. The check tries the highest LTD
    id first and reads ``rebuilt`` from it, rather than settling on
    whichever row it met first and reading ``not_found``.
    """
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-tomb-pre-twice")
        await _seed_pushed_project(
            db_session,
            org_id=org_id,
            pushed_refs={"tickets/DM-53614": pushed_at},
        )
        for ltd_id in (2, 3):
            await _seed_preemptive_tombstone(
                db_session, org_id=org_id, ltd_id=ltd_id, ltd_slug="DM-53614"
            )
    _stub_ltd(mock_discovery)
    _stub_listing(mock_discovery, [2, 3, _MAIN_LTD_ID])
    mock_discovery.get(f"{LTD_BASE}/editions/2").mock(
        return_value=httpx.Response(404)
    )
    _stub_edition(
        mock_discovery,
        ltd_id=3,
        slug="DM-53614",
        tracked_ref="tickets/DM-53614",
        date_rebuilt=_now() - timedelta(minutes=1),
    )

    assert await _push_outcomes() == {"tickets/DM-53614": "rebuilt"}
    assert _ltd_paths(mock_discovery) == [
        _MAIN_PATH,
        f"/products/{_SLUG}/editions/",
        "/editions/3",
    ]
    assert await _stamps(org_id) == {"tickets/DM-53614": pushed_at.isoformat()}


@pytest.mark.asyncio
async def test_push_to_unrebuilt_preemptive_tombstone_is_unchanged(
    app: None, db_session: AsyncSession, mock_discovery: respx.Router
) -> None:
    """A tombstoned edition LTD has not rebuilt since its veto waits.

    The push's CI has not uploaded yet: LTD's last rebuild predates the
    tombstone, so the ref reads ``unchanged`` and keeps its stamp, as a
    synced edition's would.
    """
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-tomb-pre-same")
        await _seed_pushed_project(
            db_session,
            org_id=org_id,
            pushed_refs={"tickets/DM-53614": pushed_at},
        )
        await _seed_preemptive_tombstone(
            db_session, org_id=org_id, ltd_id=2, ltd_slug="DM-53614"
        )
    _stub_ltd(mock_discovery)
    _stub_listing(mock_discovery, [2, _MAIN_LTD_ID])
    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="DM-53614",
        tracked_ref="tickets/DM-53614",
        date_rebuilt=_TOMBSTONED_AT - timedelta(days=165),
    )

    assert await _push_outcomes() == {"tickets/DM-53614": "unchanged"}
    assert await _stamps(org_id) == {"tickets/DM-53614": pushed_at.isoformat()}


@pytest.mark.asyncio
async def test_push_to_rebuilt_lifecycle_deleted_edition_enqueues(
    app: None, db_session: AsyncSession, mock_discovery: respx.Router
) -> None:
    """A rebuilt edition a lifecycle rule reaped reads ``rebuilt``.

    The reaped edition is soft-deleted, not gone: the check still finds
    it as the ref's Docverse edition, through its tombstoned state row,
    with no listing, and compares LTD's rebuild with the one the row
    last saw.
    """
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-tomb-reaped")
        project_id = await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs={"tickets/DM-1": pushed_at}
        )
        await _seed_synced_edition(
            db_session,
            org_id=org_id,
            project_id=project_id,
            slug="DM-1",
            git_ref="tickets/DM-1",
            ltd_id=2,
        )
        await EditionStore(session=db_session, logger=_logger()).soft_delete(
            org_id=org_id,
            project_id=project_id,
            slug="DM-1",
            reason=TombstoneReason.lifecycle_delete,
            note="draft_inactivity",
        )
    _stub_ltd(mock_discovery)
    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="DM-1",
        tracked_ref="tickets/DM-1",
        date_rebuilt=_now() - timedelta(minutes=1),
    )

    assert await _push_outcomes() == {"tickets/DM-1": "rebuilt"}
    assert _ltd_paths(mock_discovery) == [_MAIN_PATH, "/editions/2"]
    assert await _stamps(org_id) == {"tickets/DM-1": pushed_at.isoformat()}


@pytest.mark.asyncio
async def test_push_to_manually_deleted_edition_is_not_found(
    app: None, db_session: AsyncSession, mock_discovery: respx.Router
) -> None:
    """An operator's delete stays out of the check, rebuilt or not.

    A ``manual_delete`` is a permanent veto no rebuild lifts, so the
    edition is not the ref's: the listing check finds its tombstoned row
    seen, and the ref reads ``not_found`` and keeps its stamp.
    """
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-tomb-manual")
        project_id = await _seed_pushed_project(
            db_session,
            org_id=org_id,
            pushed_refs={"tickets/DM-1": pushed_at},
        )
        await _seed_synced_edition(
            db_session,
            org_id=org_id,
            project_id=project_id,
            slug="DM-1",
            git_ref="tickets/DM-1",
            ltd_id=2,
        )
        await EditionStore(session=db_session, logger=_logger()).soft_delete(
            org_id=org_id,
            project_id=project_id,
            slug="DM-1",
            reason=TombstoneReason.manual_delete,
        )
    _stub_ltd(mock_discovery)
    _stub_listing(mock_discovery, [2, _MAIN_LTD_ID])
    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="DM-1",
        tracked_ref="tickets/DM-1",
        date_rebuilt=_now() - timedelta(minutes=1),
    )

    assert await _push_outcomes() == {"tickets/DM-1": "not_found"}
    assert await _stamps(org_id) == {"tickets/DM-1": pushed_at.isoformat()}


@pytest.mark.asyncio
async def test_visit_and_enqueue_are_logged(
    app: None, db_session: AsyncSession, mock_discovery: respx.Router
) -> None:
    """Each visited ref logs its outcome; an enqueue logs the push lag."""
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-logs")
        project_id = await _seed_pushed_project(
            db_session,
            org_id=org_id,
            pushed_refs={
                "tickets/DM-1": pushed_at,
                "old": _now() - timedelta(hours=2),
            },
        )
        await _seed_synced_edition(
            db_session,
            org_id=org_id,
            project_id=project_id,
            slug="tickets-DM-1",
            git_ref="tickets/DM-1",
            ltd_id=2,
        )
    _stub_ltd(mock_discovery)
    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="tickets-DM-1",
        tracked_ref="tickets/DM-1",
        date_rebuilt=_now() - timedelta(minutes=1),
    )

    with capture_logs() as captured:
        await _run_tier_main()

    visits = {
        entry["github_ref"]: entry
        for entry in captured
        if entry["event"] == "Tier-main: checked pushed ref"
    }
    assert set(visits) == {"tickets/DM-1", "old"}
    assert visits["old"]["outcome"] == "expired"
    assert visits["old"]["enqueued"] is False
    assert visits["old"]["held_back"] is False
    assert visits["tickets/DM-1"]["outcome"] == "rebuilt"
    assert visits["tickets/DM-1"]["enqueued"] is True
    assert visits["tickets/DM-1"]["held_back"] is False
    assert visits["tickets/DM-1"]["org"] == "ks-push-logs"
    assert visits["tickets/DM-1"]["project"] == _SLUG
    assert visits["tickets/DM-1"]["pushed_at"] == pushed_at.isoformat()
    enqueues = [
        entry
        for entry in captured
        if entry["event"] == "Tier-main: enqueued project sync for pushed ref"
    ]
    assert len(enqueues) == 1
    assert enqueues[0]["github_ref"] == "tickets/DM-1"
    assert enqueues[0]["outcome"] == "rebuilt"
    assert enqueues[0]["push_lag_seconds"] >= 600


async def _wait_until_a_backend_blocks(
    maker: async_sessionmaker[AsyncSession], *, timeout: float = 10.0
) -> None:
    """Block until some backend in this test's database waits on a lock.

    Test databases are per xdist worker and a worker runs its tests
    serially, so the only backends this sees are the test's own.
    """
    query = text(
        "SELECT count(*) FROM pg_stat_activity"
        " WHERE datname = current_database()"
        " AND cardinality(pg_blocking_pids(pid)) > 0"
    )
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        async with maker() as session:
            blocked = (await session.execute(query)).scalar_one()
        if blocked:
            return
        if loop.time() >= deadline:
            msg = "the tier pass never blocked on the project row lock"
            raise AssertionError(msg)
        await asyncio.sleep(0.02)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "tier_cron",
    [
        keeper_sync_tier_main,
        keeper_sync_tier_discovery,
        keeper_sync_tier_other,
    ],
)
async def test_tier_poll_stamp_keeps_a_concurrent_push(
    app: None,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    mock_discovery: respx.Router,
    tier_cron: Callable[[dict[str, Any]], Coroutine[Any, Any, str]],
) -> None:
    """A push stamped while a tier records its poll is not overwritten.

    Each tier rewrites the project row's annotations to record its poll.
    A push delivery holding the row's lock stamps a ref mid-pass; the
    tier waits for it and merges the stamp in, rather than writing back
    the annotations it read before the push.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-race")
        await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs={}, dormant=False
        )
    _stub_ltd(mock_discovery)
    _stub_listing(mock_discovery, [_MAIN_LTD_ID])
    _stub_edition(
        mock_discovery,
        ltd_id=_MAIN_LTD_ID,
        slug="main",
        tracked_ref="main",
        date_rebuilt=_SYNCED_AT,
    )
    pushed_at = _now()

    store = KeeperSyncStateStore(session=db_session, logger=_logger())
    async with db_session.begin():
        locked = await store.get(
            org_id=org_id,
            resource_type=ResourceType.project,
            ltd_slug=_SLUG,
            for_update=True,
        )
        assert locked is not None
        assert locked.annotations is not None
        http_client = httpx2.AsyncClient()
        mock_arq = MockArqQueue(default_queue_name="docverse:queue")
        register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
        ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)
        tick = asyncio.create_task(tier_cron(ctx))
        try:
            await _wait_until_a_backend_blocks(db_session_factory)
            await store.upsert(
                org_id=org_id,
                resource_type=ResourceType.project,
                ltd_slug=_SLUG,
                annotations={
                    **locked.annotations,
                    ANNOTATION_GITHUB_PUSHED_REFS: {
                        "tickets/DM-1": pushed_at.isoformat()
                    },
                },
            )
        except BaseException:
            tick.cancel()
            raise
    try:
        assert await tick == "completed"
    finally:
        await http_client.aclose()

    assert await _stamps(org_id) == {"tickets/DM-1": pushed_at.isoformat()}


async def _run_tier(
    tier_cron: Callable[[dict[str, Any]], Coroutine[Any, Any, str]],
) -> None:
    """Run one tick of ``tier_cron`` against the respx LTD mock."""
    http_client = httpx2.AsyncClient()
    mock_arq = MockArqQueue(default_queue_name="docverse:queue")
    register_queue(mock_arq, KEEPER_SYNC_QUEUE_NAME)
    ctx = make_worker_ctx(http_client=http_client, arq_queue=mock_arq)
    try:
        assert await tier_cron(ctx) == "completed"
    finally:
        await http_client.aclose()


_SLOW_TIERS = [
    pytest.param(keeper_sync_tier_discovery, id="discovery"),
    pytest.param(keeper_sync_tier_other, id="other"),
]
"""The tiers a dormant project leaves to their daily gate until pushed."""


@pytest.mark.asyncio
@pytest.mark.parametrize("tier_cron", _SLOW_TIERS)
@pytest.mark.parametrize(
    ("pushed_ago", "visited"),
    [
        pytest.param(None, False, id="before-push"),
        pytest.param(timedelta(minutes=10), True, id="inside-window"),
        pytest.param(timedelta(hours=2), False, id="after-window"),
    ],
)
async def test_push_wakes_a_dormant_project_on_the_slower_tiers(
    *,
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    tier_cron: Callable[[dict[str, Any]], Coroutine[Any, Any, str]],
    pushed_ago: timedelta | None,
    visited: bool,
) -> None:
    """Discovery and ``tier_other`` visit a pushed project on their cadence.

    The project is dormant and both tiers polled it an hour ago, so their
    daily gate skips it. A push inside the window makes it hot: the tier
    lists its LTD editions this tick. Once the window has passed, the
    stamp left on the row counts for nothing and the gate skips it again.
    """
    pushed_refs = (
        {"tickets/DM-1": _now() - pushed_ago} if pushed_ago is not None else {}
    )
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-slow-tiers")
        await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs=pushed_refs
        )
    _stub_ltd(mock_discovery)
    _stub_listing(mock_discovery, [_MAIN_LTD_ID])

    await _run_tier(tier_cron)

    expected = [f"/products/{_SLUG}/editions/"] if visited else []
    assert _ltd_paths(mock_discovery) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "tier_cron",
    [
        pytest.param(keeper_sync_tier_main, id="main"),
        *_SLOW_TIERS,
    ],
)
async def test_hot_path_off_leaves_a_pushed_dormant_project_dormant(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
    tier_cron: Callable[[dict[str, Any]], Coroutine[Any, Any, str]],
) -> None:
    """With the hot path off, a live stamp wakes no tier.

    Every tier gates the project on its dormancy alone, so none of them
    calls LTD for it this tick, and the stamp stays as it was.
    """
    monkeypatch.setattr(config, "keeper_sync_push_hot_path_enabled", False)
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-off-dormant")
        await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs={"main": pushed_at}
        )
    _stub_ltd(mock_discovery)
    _stub_listing(mock_discovery, [_MAIN_LTD_ID])

    await _run_tier(tier_cron)

    assert _ltd_paths(mock_discovery) == []
    assert await _stamps(org_id) == {"main": pushed_at.isoformat()}


@pytest.mark.asyncio
async def test_push_wakes_the_main_check_of_a_dormant_project(
    app: None, db_session: AsyncSession, mock_discovery: respx.Router
) -> None:
    """A push to a dormant project's ``main`` rides ``tier_main``'s check.

    The push makes the project hot, so the ``main`` check fetches LTD's
    ``main`` edition, finds it rebuilt and records the rebuild on the
    project row, which keeps the project hot once the window closes. The
    pushed ref reuses that fetch, shares the one enqueue, and keeps its
    stamp.
    """
    rebuilt_at = _now() - timedelta(minutes=1)
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-main-dormant")
        await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs={"main": pushed_at}
        )
    _stub_ltd(mock_discovery)
    _stub_edition(
        mock_discovery,
        ltd_id=_MAIN_LTD_ID,
        slug="main",
        tracked_ref="main",
        date_rebuilt=rebuilt_at,
    )

    jobs = await _run_tier_main()

    assert len(jobs) == 1
    assert _ltd_paths(mock_discovery) == [_MAIN_PATH]
    assert await _stamps(org_id) == {"main": pushed_at.isoformat()}
    async for session in db_session_dependency():
        async with session.begin():
            state = await KeeperSyncStateStore(
                session=session, logger=_logger()
            ).get(
                org_id=org_id,
                resource_type=ResourceType.project,
                ltd_slug=_SLUG,
            )
        assert state is not None
        assert state.date_rebuilt_seen == rebuilt_at


@pytest.mark.asyncio
async def test_expired_stamps_leave_a_dormant_project_unpolled(
    app: None, db_session: AsyncSession, mock_discovery: respx.Router
) -> None:
    """Once every push has left the window, ``tier_main`` is dormant again.

    The ``main`` check's daily gate skips the project, so the tick makes
    no LTD call; it still prunes the expired stamp.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-all-expired")
        await _seed_pushed_project(
            db_session,
            org_id=org_id,
            pushed_refs={"tickets/DM-1": _now() - timedelta(hours=2)},
        )
    _stub_ltd(mock_discovery)

    jobs = await _run_tier_main()

    assert jobs == []
    assert _ltd_paths(mock_discovery) == []
    assert await _stamps(org_id) == {}


# ---------------------------------------------------------------------------
# The keeper_sync_push_check event (#809)
# ---------------------------------------------------------------------------


def _push_checks(
    events: DocverseEvents,
) -> dict[str, KeeperSyncPushCheckEvent]:
    """Return the tick's ``keeper_sync_push_check`` events, keyed by ref.

    Asserts that no ref was reported twice: each visit publishes one.
    """
    publisher = events.keeper_sync_push_check
    assert isinstance(publisher, MockEventPublisher)
    published = [
        event
        for event in publisher.published
        if isinstance(event, KeeperSyncPushCheckEvent)
    ]
    by_ref = {event.github_ref: event for event in published}
    assert len(by_ref) == len(published), "a ref was reported twice"
    return by_ref


@pytest.mark.asyncio
async def test_each_visited_ref_publishes_one_push_check(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    mock_events: DocverseEvents,
) -> None:
    """Every stamped ref a tick visits is one event, tagged by outcome.

    The rebuilt ref enqueued the project's sync, so it carries the time
    from its push to that enqueue; the unchanged ref and the expired one
    enqueued nothing and carry no lag.
    """
    rebuilt_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-event")
        project_id = await _seed_pushed_project(
            db_session,
            org_id=org_id,
            pushed_refs={
                "tickets/DM-1": rebuilt_at,
                "tickets/DM-3": _now() - timedelta(minutes=5),
                "old": _now() - timedelta(hours=2),
            },
        )
        for ref, ltd_id in (("tickets/DM-1", 2), ("tickets/DM-3", 4)):
            await _seed_synced_edition(
                db_session,
                org_id=org_id,
                project_id=project_id,
                slug=ref.replace("/", "-"),
                git_ref=ref,
                ltd_id=ltd_id,
            )
    _stub_ltd(mock_discovery)
    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="tickets-DM-1",
        tracked_ref="tickets/DM-1",
        date_rebuilt=_now() - timedelta(minutes=1),
    )
    _stub_edition(
        mock_discovery,
        ltd_id=4,
        slug="tickets-DM-3",
        tracked_ref="tickets/DM-3",
        date_rebuilt=_SYNCED_AT,
    )
    before = _now()

    jobs = await _run_tier_main(events=mock_events)

    assert len(jobs) == 1
    checks = _push_checks(mock_events)
    assert set(checks) == {"tickets/DM-1", "tickets/DM-3", "old"}
    for check in checks.values():
        assert check.organization == "ks-push-event"
        assert check.project == _SLUG
    rebuilt = checks["tickets/DM-1"]
    assert rebuilt.outcome is KeeperSyncPushCheckOutcome.rebuilt
    assert rebuilt.enqueued is True
    assert rebuilt.push_lag is not None
    assert before - rebuilt_at <= rebuilt.push_lag <= _now() - rebuilt_at
    unchanged = checks["tickets/DM-3"]
    assert unchanged.outcome is KeeperSyncPushCheckOutcome.unchanged
    assert unchanged.enqueued is False
    assert unchanged.push_lag is None
    expired = checks["old"]
    assert expired.outcome is KeeperSyncPushCheckOutcome.expired
    assert expired.enqueued is False
    assert expired.push_lag is None


@pytest.mark.asyncio
async def test_new_edition_push_check_carries_the_lag(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    mock_events: DocverseEvents,
) -> None:
    """A ref whose first LTD edition is caught reports a positive lag."""
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-event-new")
        await _seed_pushed_project(
            db_session, org_id=org_id, pushed_refs={"tickets/DM-2": pushed_at}
        )
    _stub_ltd(mock_discovery)
    _stub_listing(mock_discovery, [3, _MAIN_LTD_ID])
    _stub_edition(
        mock_discovery,
        ltd_id=3,
        slug="tickets-DM-2",
        tracked_ref="tickets/DM-2",
        date_rebuilt=_now() - timedelta(minutes=1),
    )

    jobs = await _run_tier_main(events=mock_events)

    assert len(jobs) == 1
    check = _push_checks(mock_events)["tickets/DM-2"]
    assert check.outcome is KeeperSyncPushCheckOutcome.new_edition
    assert check.enqueued is True
    assert check.push_lag is not None
    assert check.push_lag >= timedelta(minutes=10)


@pytest.mark.asyncio
async def test_skipped_enqueue_reports_rebuilt_without_a_lag(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    mock_events: DocverseEvents,
) -> None:
    """A rebuilt ref whose project already holds a sync is not enqueued.

    The event still says what LTD showed, but ``enqueued`` is false and
    there is no enqueue to measure a lag to; the ref keeps its stamp.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-event-mutex")
        project_id = await _seed_pushed_project(
            db_session,
            org_id=org_id,
            pushed_refs={"tickets/DM-1": _now() - timedelta(minutes=10)},
        )
        await _seed_synced_edition(
            db_session,
            org_id=org_id,
            project_id=project_id,
            slug="tickets-DM-1",
            git_ref="tickets/DM-1",
            ltd_id=2,
        )
        await QueueJobStore(session=db_session, logger=_logger()).create(
            kind=JobKind.keeper_sync_project,
            org_id=org_id,
            keeper_sync_run_id=None,
            subject_label=_SLUG,
            backend_job_id="arq-job-prior",
        )
    _stub_ltd(mock_discovery)
    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="tickets-DM-1",
        tracked_ref="tickets/DM-1",
        date_rebuilt=_now() - timedelta(minutes=1),
    )

    jobs = await _run_tier_main(events=mock_events)

    assert jobs == []
    check = _push_checks(mock_events)["tickets/DM-1"]
    assert check.outcome is KeeperSyncPushCheckOutcome.rebuilt
    assert check.enqueued is False
    assert check.push_lag is None


@pytest.mark.asyncio
async def test_ltd_error_reports_only_the_ref_it_visited(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    mock_events: DocverseEvents,
) -> None:
    """An LTD failure is one ``error``; the refs it left unvisited are none.

    The failure stops the project's visit, so the ref after it waits for
    the next tick without being reported as checked.
    """
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-event-error")
        project_id = await _seed_pushed_project(
            db_session,
            org_id=org_id,
            pushed_refs={
                "tickets/DM-1": _now() - timedelta(minutes=20),
                "tickets/DM-3": _now() - timedelta(minutes=10),
            },
        )
        for ref, ltd_id in (("tickets/DM-1", 2), ("tickets/DM-3", 4)):
            await _seed_synced_edition(
                db_session,
                org_id=org_id,
                project_id=project_id,
                slug=ref.replace("/", "-"),
                git_ref=ref,
                ltd_id=ltd_id,
            )
    _stub_ltd(mock_discovery)
    # 403 is not retried, so the failure surfaces without backoff.
    mock_discovery.get(f"{LTD_BASE}/editions/2").mock(
        return_value=httpx.Response(403)
    )

    await _run_tier_main(events=mock_events)

    checks = _push_checks(mock_events)
    assert set(checks) == {"tickets/DM-1"}
    assert checks["tickets/DM-1"].outcome is KeeperSyncPushCheckOutcome.error
    assert checks["tickets/DM-1"].push_lag is None


@pytest.mark.asyncio
async def test_hot_path_off_publishes_no_push_check(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    mock_events: DocverseEvents,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With the hot path off, ``tier_main`` visits no stamp to report."""
    monkeypatch.setattr(config, "keeper_sync_push_hot_path_enabled", False)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-event-off")
        await _seed_pushed_project(
            db_session,
            org_id=org_id,
            pushed_refs={
                "tickets/DM-1": _now() - timedelta(minutes=10),
                "old": _now() - timedelta(hours=2),
            },
            dormant=False,
        )
    _stub_ltd(mock_discovery)
    _stub_listing(mock_discovery, [_MAIN_LTD_ID])

    await _run_tier_main(events=mock_events)

    assert _push_checks(mock_events) == {}


@pytest.mark.asyncio
async def test_failed_publish_leaves_the_tick_to_finish(
    app: None,
    db_session: AsyncSession,
    mock_discovery: respx.Router,
    mock_events: DocverseEvents,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A metrics failure is logged and sent to Sentry, nothing more.

    The publish comes after the enqueue and the settled stamps, so the
    sync still runs and the expired ref is still pruned. Each visited
    ref's failed publish is reported on its own.
    """
    captured: list[BaseException] = []
    monkeypatch.setattr(sentry_sdk, "capture_exception", captured.append)

    async def fail(payload: KeeperSyncPushCheckEvent) -> None:
        msg = "metrics backend down"
        raise RuntimeError(msg)

    monkeypatch.setattr(mock_events.keeper_sync_push_check, "publish", fail)
    pushed_at = _now() - timedelta(minutes=10)
    async with db_session.begin():
        org_id = await _seed_org(db_session, "ks-push-event-fail")
        project_id = await _seed_pushed_project(
            db_session,
            org_id=org_id,
            pushed_refs={
                "tickets/DM-1": pushed_at,
                "old": _now() - timedelta(hours=2),
            },
        )
        await _seed_synced_edition(
            db_session,
            org_id=org_id,
            project_id=project_id,
            slug="tickets-DM-1",
            git_ref="tickets/DM-1",
            ltd_id=2,
        )
    _stub_ltd(mock_discovery)
    _stub_edition(
        mock_discovery,
        ltd_id=2,
        slug="tickets-DM-1",
        tracked_ref="tickets/DM-1",
        date_rebuilt=_now() - timedelta(minutes=1),
    )

    with capture_logs() as logs:
        jobs = await _run_tier_main(events=mock_events)

    assert len(jobs) == 1
    assert await _stamps(org_id) == {"tickets/DM-1": pushed_at.isoformat()}
    assert len(captured) == 2
    assert all(isinstance(exc, RuntimeError) for exc in captured)
    failures = [
        entry
        for entry in logs
        if entry["event"] == "Tier-main: failed to publish pushed ref check"
    ]
    assert {entry["github_ref"] for entry in failures} == {
        "tickets/DM-1",
        "old",
    }
    assert all(entry["log_level"] == "error" for entry in failures)
