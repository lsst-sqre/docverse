"""Tests for BuildStore."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from contextlib import suppress
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest
import structlog
from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from docverse.models import (
    BuildCreate,
    BuildStatus,
    JobKind,
    JobStatus,
    OrganizationCreate,
    ProjectCreate,
)
from docverse_server.dbschema.build import SqlBuild
from docverse_server.dbschema.project import SqlProject
from docverse_server.dbschema.queue_job import SqlQueueJob
from docverse_server.domain.base32id import (
    generate_base32_id,
    serialize_base32_id,
    validate_base32_id,
)
from docverse_server.domain.build import Build
from docverse_server.domain.content_hash import PLACEHOLDER_CONTENT_HASH
from docverse_server.exceptions import InvalidBuildStateError
from docverse_server.storage.build_store import _VALID_TRANSITIONS, BuildStore
from docverse_server.storage.organization_store import OrganizationStore
from docverse_server.storage.project_store import ProjectStore
from tests.support.rowlocks import backend_pid, wait_until_blocked_on_lock


@pytest.fixture
def build_store(
    db_session: AsyncSession,
) -> BuildStore:
    logger = structlog.get_logger("docverse")
    return BuildStore(session=db_session, logger=logger)


async def _create_org_and_project(
    db_session: AsyncSession,
) -> tuple[int, int]:
    logger = structlog.get_logger("docverse")
    org_store = OrganizationStore(session=db_session, logger=logger)
    proj_store = ProjectStore(session=db_session, logger=logger)
    org = await org_store.create(
        OrganizationCreate(
            slug="build-org",
            title="Build Org",
            base_domain="build.example.com",
        )
    )
    project = await proj_store.create(
        org_id=org.id,
        data=ProjectCreate(
            slug="build-proj",
            title="Build Project",
            source_url="https://example.com/example/repo",
        ),
    )
    return org.id, project.id


def _build_data() -> BuildCreate:
    return BuildCreate(
        git_ref="main",
        content_hash="sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789",
    )


@pytest.mark.asyncio
async def test_create_build(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        await db_session.commit()
    assert build.status == BuildStatus.pending
    assert build.public_id > 0
    assert build.staging_key.startswith("__staging/")
    assert build.uploader == "testuser"
    assert build.git_ref == "main"


@pytest.mark.asyncio
async def test_create_build_defaults_content_hash_to_placeholder(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """An omitted client digest becomes the placeholder, not NULL.

    ``BuildCreate.content_hash`` is optional and deprecated, but
    ``builds.content_hash`` is ``NOT NULL`` — so the store, which is the
    one place a pending row is built, supplies the placeholder rather
    than letting the insert fail. The real identity lands later, when
    the worker transitions the build to ``completed``.
    """
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=BuildCreate(git_ref="main"),
            uploader="testuser",
        )
        await db_session.commit()
    assert build.content_hash == PLACEHOLDER_CONTENT_HASH


@pytest.mark.asyncio
async def test_create_build_keeps_supplied_content_hash(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """A digest an old client did send is stored verbatim while pending."""
    data = _build_data()
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=data,
            uploader="testuser",
        )
        await db_session.commit()
    assert build.content_hash == data.content_hash


@pytest.mark.asyncio
async def test_create_build_sets_storage_prefix(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """storage_prefix is computed as {project_slug}/__builds/{base32_id}/."""
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        await db_session.commit()

    base32_id = serialize_base32_id(build.public_id)
    expected = f"build-proj/__builds/{base32_id}/"
    assert build.storage_prefix == expected


@pytest.mark.asyncio
async def test_transition_pending_to_processing(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        processing = await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.processing
        )
        await db_session.commit()
    assert processing.status == BuildStatus.processing
    assert processing.date_uploaded is not None


@pytest.mark.asyncio
async def test_transition_processing_to_completed(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.processing
        )
        completed = await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.completed
        )
        await db_session.commit()
    assert completed.status == BuildStatus.completed
    assert completed.date_completed is not None


@pytest.mark.asyncio
async def test_transition_to_completed_writes_content_hash(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """Completing a build adopts the server-computed content identity.

    The build-processing worker hands the manifest hash it computed
    during extraction to the very call that marks the build complete, so
    no reader can observe a ``completed`` row still carrying the
    client's tarball digest.
    """
    manifest_hash = "sha256:" + "b" * 64
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        assert build.content_hash != manifest_hash
        await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.processing
        )
        completed = await build_store.transition_status(
            build_id=build.id,
            new_status=BuildStatus.completed,
            content_hash=manifest_hash,
        )
        await db_session.commit()
    assert completed.status == BuildStatus.completed
    assert completed.content_hash == manifest_hash


@pytest.mark.asyncio
async def test_transition_to_completed_without_hash_keeps_stored_value(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """Omitting ``content_hash`` leaves the stored hash alone.

    Keeper-sync completes its builds without the argument — the copier
    already wrote the manifest hash through ``update_content_hash``
    while the row was pending — so the completing transition must not
    clobber what is already there.
    """
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.processing
        )
        completed = await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.completed
        )
        await db_session.commit()
    assert completed.content_hash == build.content_hash


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "target",
    [BuildStatus.processing, BuildStatus.failed],
)
async def test_transition_rejects_content_hash_off_completed(
    db_session: AsyncSession,
    build_store: BuildStore,
    target: BuildStatus,
) -> None:
    """Only the completing transition may carry a content hash.

    ``completed`` is the one status at which the content is known and
    final; accepting a hash alongside ``processing`` or ``failed`` would
    stamp an identity onto content that is still arriving or never
    landed at all, so the combination is refused as caller misuse.
    """
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        if target is BuildStatus.failed:
            await build_store.transition_status(
                build_id=build.id, new_status=BuildStatus.processing
            )
        with pytest.raises(ValueError, match="content_hash"):
            await build_store.transition_status(
                build_id=build.id,
                new_status=target,
                content_hash="sha256:" + "c" * 64,
            )
        await db_session.commit()

    async with db_session.begin():
        unchanged = await build_store.get_by_id(build.id)
        assert unchanged is not None
        assert unchanged.content_hash == build.content_hash


@pytest.mark.asyncio
async def test_transition_processing_to_failed(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.processing
        )
        failed = await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.failed
        )
        await db_session.commit()
    assert failed.status == BuildStatus.failed
    assert failed.date_completed is not None


@pytest.mark.asyncio
async def test_invalid_transition_raises(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        # Cannot go directly from pending to completed
        with pytest.raises(InvalidBuildStateError):
            await build_store.transition_status(
                build_id=build.id, new_status=BuildStatus.completed
            )
        await db_session.commit()


@pytest.mark.asyncio
async def test_transition_pending_to_cancelled(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """A build deleted before it was ever uploaded can be cancelled.

    ``cancelled`` is terminal, so it gets ``date_completed`` exactly as
    ``completed`` and ``failed`` do: the row stops being something a
    worker might still be holding.
    """
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        cancelled = await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.cancelled
        )
        await db_session.commit()
    assert cancelled.status == BuildStatus.cancelled
    assert cancelled.date_completed is not None


@pytest.mark.asyncio
async def test_transition_processing_to_superseded(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """The stale-skip path's transition, with its completion stamp."""
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.processing
        )
        superseded = await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.superseded
        )
        await db_session.commit()
    assert superseded.status == BuildStatus.superseded
    assert superseded.date_completed is not None


@pytest.mark.asyncio
async def test_transition_processing_to_cancelled(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """A build deleted mid-processing lands on ``cancelled``."""
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.processing
        )
        cancelled = await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.cancelled
        )
        await db_session.commit()
    assert cancelled.status == BuildStatus.cancelled
    assert cancelled.date_completed is not None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "terminal", [BuildStatus.superseded, BuildStatus.cancelled]
)
async def test_new_terminal_statuses_reject_further_transitions(
    db_session: AsyncSession,
    build_store: BuildStore,
    terminal: BuildStatus,
) -> None:
    """Neither new status is a waypoint: nothing follows it.

    This is what lets a caller read ``superseded``/``cancelled`` as
    "this build will never be published" without also checking whether
    some later path might still revive the row.
    """
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.processing
        )
        await build_store.transition_status(
            build_id=build.id, new_status=terminal
        )
        await db_session.commit()

    async with db_session.begin():
        for target in BuildStatus:
            with pytest.raises(InvalidBuildStateError):
                await build_store.transition_status(
                    build_id=build.id, new_status=target
                )


@pytest.mark.asyncio
async def test_list_by_project(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="user1",
        )
        await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=BuildCreate(
                git_ref="v1.0",
                content_hash="sha256:1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef",
            ),
            uploader="user2",
        )
        result = await build_store.list_by_project(project_id, limit=25)
        await db_session.commit()
    assert len(result.entries) == 2


@pytest.mark.asyncio
async def test_get_by_public_id(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        found = await build_store.get_by_public_id(
            project_id=project_id, public_id=build.public_id
        )
        await db_session.commit()
    assert found is not None
    assert found.id == build.id


@pytest.mark.asyncio
async def test_soft_delete_build(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        deleted = await build_store.soft_delete(build_id=build.id)
        assert deleted is True
        found = await build_store.get_by_public_id(
            project_id=project_id, public_id=build.public_id
        )
        await db_session.commit()
    assert found is None


@pytest.mark.asyncio
async def test_soft_delete_all_by_project_cancels_unfinished(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """The bulk variant retires the unfinished builds it deletes.

    Mirrors ``BuildService.soft_delete_by_id``'s pairing: a ``pending``
    or ``processing`` row is cancelled on its way out, while one that
    already earned a terminal status keeps it.
    """
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        pending = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        finished = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        await build_store.transition_status(
            build_id=finished.id, new_status=BuildStatus.processing
        )
        await build_store.transition_status(
            build_id=finished.id, new_status=BuildStatus.completed
        )
        deleted_ids = await build_store.soft_delete_all_by_project(
            project_id=project_id
        )
        await db_session.commit()

    assert set(deleted_ids) == {pending.id, finished.id}

    async with db_session.begin():
        rows = (
            (
                await db_session.execute(
                    select(SqlBuild).where(SqlBuild.project_id == project_id)
                )
            )
            .scalars()
            .all()
        )
        by_id = {row.id: row for row in rows}
        await db_session.commit()
    assert by_id[pending.id].status == BuildStatus.cancelled
    assert by_id[pending.id].date_completed is not None
    assert by_id[finished.id].status == BuildStatus.completed


@pytest.mark.asyncio
async def test_get_deleted_by_public_id_sees_only_deleted_rows(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """The deleted-aware lookup is the exact complement of the live one.

    ``get_by_public_id`` filters ``date_deleted IS NULL``, which is what
    keeps a deleted build unaddressable by an ordinary request. Restore
    has to address precisely the rows that lookup hides, so it needs the
    complement rather than a lookup that sees both: one that saw live
    rows too would let a restore report success against a build nobody
    ever deleted, and the endpoint's 404-on-a-live-build contract would
    have nothing behind it.
    """
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        while_live = await build_store.get_deleted_by_public_id(
            project_id=project_id, public_id=build.public_id
        )
        assert await build_store.soft_delete(build_id=build.id) is True
        once_deleted = await build_store.get_deleted_by_public_id(
            project_id=project_id, public_id=build.public_id
        )
        await db_session.commit()

    assert while_live is None
    assert once_deleted is not None
    assert once_deleted.id == build.id
    assert once_deleted.date_deleted is not None


@pytest.mark.asyncio
async def test_restore_clears_date_deleted(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """A soft-deleted, unpurged build comes back as a live row.

    The restored build has to be visible to the live lookup again, since
    that is what every ordinary read — the build listing, a rollback's
    target resolution — goes through.
    """
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        await build_store.soft_delete(build_id=build.id)
        restored = await build_store.restore(build_id=build.id)
        live = await build_store.get_by_public_id(
            project_id=project_id, public_id=build.public_id
        )
        await db_session.commit()

    assert restored is not None
    assert restored.date_deleted is None
    assert live is not None
    assert live.id == build.id


@pytest.mark.asyncio
async def test_restore_keeps_the_status_the_build_earned(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """Restore un-deletes a row; it does not un-cancel it.

    ``soft_delete_by_id`` cancels an unfinished build on its way out, and
    nothing about a restore says the tarball is still on the store or
    that a worker will pick the build up again. Reviving the row to
    ``pending`` would put a build back in front of the stranded-build
    sweep with no queue job behind it.
    """
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.cancelled
        )
        await build_store.soft_delete(build_id=build.id)
        restored = await build_store.restore(build_id=build.id)
        await db_session.commit()

    assert restored is not None
    assert restored.status == BuildStatus.cancelled


@pytest.mark.asyncio
async def test_restore_stands_down_on_a_purged_build(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """A stamped ``date_purged`` makes the row permanently deleted.

    ``date_purged`` says the object-store content is gone, so clearing
    ``date_deleted`` would publish a build whose tree no longer exists.
    The row stays deleted and the caller is told nothing was restored.
    """
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        await build_store.soft_delete(build_id=build.id)
        await db_session.execute(
            update(SqlBuild)
            .where(SqlBuild.id == build.id)
            .values(date_purged=func.now())
        )
        refused = await build_store.restore(build_id=build.id)
        still_deleted = await build_store.get_deleted_by_public_id(
            project_id=project_id, public_id=build.public_id
        )
        await db_session.commit()

    assert refused is None
    assert still_deleted is not None
    assert still_deleted.date_deleted is not None


async def _org_id_of_project(db_session: AsyncSession, project_id: int) -> int:
    """Return the ``org_id`` of a project row."""
    result = await db_session.execute(
        select(SqlProject.org_id).where(SqlProject.id == project_id)
    )
    return result.scalar_one()


async def _create_project_in_new_org(
    db_session: AsyncSession,
    *,
    org_slug: str,
    project_slug: str,
    purgatory_retention: int = 2592000,
) -> int:
    """Create a second organization with one project, returning its id."""
    logger = structlog.get_logger("docverse")
    org_store = OrganizationStore(session=db_session, logger=logger)
    proj_store = ProjectStore(session=db_session, logger=logger)
    org = await org_store.create(
        OrganizationCreate(
            slug=org_slug,
            title=org_slug,
            base_domain=f"{org_slug}.example.com",
            purgatory_retention=purgatory_retention,
        )
    )
    project = await proj_store.create(
        org_id=org.id,
        data=ProjectCreate(
            slug=project_slug,
            title=project_slug,
            source_url="https://example.com/example/repo",
        ),
    )
    return project.id


async def _soft_deleted_build(
    db_session: AsyncSession,
    build_store: BuildStore,
    *,
    project_id: int,
    deleted_at: datetime,
    project_slug: str = "build-proj",
) -> Build:
    """Create a build and backdate its ``date_deleted`` to a fixed instant.

    The purgatory queries compare ``date_deleted`` against a retention
    cutoff, so every test here needs deletions at chosen distances from
    ``now`` rather than the ``func.now()`` that :meth:`soft_delete`
    stamps. Writing the column directly is the only way to place a row
    on either side of a boundary without sleeping.
    """
    build = await build_store.create(
        project_id=project_id,
        project_slug=project_slug,
        data=_build_data(),
        uploader="testuser",
    )
    await db_session.execute(
        update(SqlBuild)
        .where(SqlBuild.id == build.id)
        .values(date_deleted=deleted_at)
    )
    return build


@pytest.mark.asyncio
async def test_list_purgeable_leaves_builds_inside_the_retention_window(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """Only builds deleted before the cutoff are the sweep's work.

    The cutoff is ``now - org.purgatory_retention``, and everything at
    or after it is still inside the window in which a build is promised
    to be restorable. Returning such a row would have the sweep reclaim
    content the restore endpoint is still offering.
    """
    now = datetime.now(tz=UTC)
    async with db_session.begin():
        org_id, project_id = await _create_org_and_project(db_session)
        expired = await _soft_deleted_build(
            db_session,
            build_store,
            project_id=project_id,
            deleted_at=now - timedelta(days=40),
        )
        await _soft_deleted_build(
            db_session,
            build_store,
            project_id=project_id,
            deleted_at=now - timedelta(days=1),
        )
        purgeable = await build_store.list_purgeable(
            org_id=org_id, cutoff=now - timedelta(days=30), limit=10
        )
        await db_session.commit()

    assert [build.id for build in purgeable] == [expired.id]


@pytest.mark.asyncio
async def test_list_purgeable_takes_the_oldest_deletions_first(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """Ordering is what makes the per-job cap resumable.

    A tick that stops at the cap has to leave the remainder for the next
    one, so the work list must be a queue with a stable front rather
    than whatever order the planner happens to return. Oldest deletion
    first also means the bytes that have been waiting longest — and the
    rows furthest past the restore promise — go first.
    """
    now = datetime.now(tz=UTC)
    async with db_session.begin():
        org_id, project_id = await _create_org_and_project(db_session)
        middle = await _soft_deleted_build(
            db_session,
            build_store,
            project_id=project_id,
            deleted_at=now - timedelta(days=60),
        )
        oldest = await _soft_deleted_build(
            db_session,
            build_store,
            project_id=project_id,
            deleted_at=now - timedelta(days=90),
        )
        newest = await _soft_deleted_build(
            db_session,
            build_store,
            project_id=project_id,
            deleted_at=now - timedelta(days=40),
        )
        purgeable = await build_store.list_purgeable(
            org_id=org_id, cutoff=now - timedelta(days=30), limit=10
        )
        await db_session.commit()

    assert [build.id for build in purgeable] == [
        oldest.id,
        middle.id,
        newest.id,
    ]


@pytest.mark.asyncio
async def test_list_purgeable_stops_at_the_limit(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """The cap bounds one job's work, and it takes it off the front.

    ``purgatory_cleanup_max_builds_per_job`` exists so a single org with
    a huge backlog cannot hold the maintenance pool for hours. The rows
    the cap leaves behind must be the newest deletions, since those are
    the ones the next tick can afford to wait for.
    """
    now = datetime.now(tz=UTC)
    async with db_session.begin():
        org_id, project_id = await _create_org_and_project(db_session)
        first = await _soft_deleted_build(
            db_session,
            build_store,
            project_id=project_id,
            deleted_at=now - timedelta(days=90),
        )
        second = await _soft_deleted_build(
            db_session,
            build_store,
            project_id=project_id,
            deleted_at=now - timedelta(days=60),
        )
        await _soft_deleted_build(
            db_session,
            build_store,
            project_id=project_id,
            deleted_at=now - timedelta(days=40),
        )
        capped = await build_store.list_purgeable(
            org_id=org_id, cutoff=now - timedelta(days=30), limit=2
        )
        await db_session.commit()

    assert [build.id for build in capped] == [first.id, second.id]


@pytest.mark.asyncio
async def test_list_purgeable_skips_builds_already_reclaimed(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """``date_purged`` retires a row from the work list for good.

    The stamp says the tree and tarball are gone, so a second pass would
    spend a listing and a delete on an empty prefix every tick, forever.
    It is also what makes a crashed job resumable: the rows it got
    through do not come back.
    """
    now = datetime.now(tz=UTC)
    async with db_session.begin():
        org_id, project_id = await _create_org_and_project(db_session)
        purged = await _soft_deleted_build(
            db_session,
            build_store,
            project_id=project_id,
            deleted_at=now - timedelta(days=90),
        )
        await db_session.execute(
            update(SqlBuild)
            .where(SqlBuild.id == purged.id)
            .values(date_purged=func.now())
        )
        still_pending = await _soft_deleted_build(
            db_session,
            build_store,
            project_id=project_id,
            deleted_at=now - timedelta(days=60),
        )
        purgeable = await build_store.list_purgeable(
            org_id=org_id, cutoff=now - timedelta(days=30), limit=10
        )
        await db_session.commit()

    assert [build.id for build in purgeable] == [still_pending.id]


@pytest.mark.asyncio
async def test_list_purgeable_reaches_builds_of_a_deleted_project(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """A deleted project's builds are the point of the cascade.

    ``ProjectStore.soft_delete`` stamps ``date_deleted`` on the
    project's builds precisely so their storage ages into purgatory. If
    this query filtered deleted projects out, that cascade would pin the
    bytes forever instead of releasing them, which is the leak the sweep
    exists to close.
    """
    now = datetime.now(tz=UTC)
    async with db_session.begin():
        org_id, project_id = await _create_org_and_project(db_session)
        orphan = await _soft_deleted_build(
            db_session,
            build_store,
            project_id=project_id,
            deleted_at=now - timedelta(days=90),
        )
        await db_session.execute(
            update(SqlProject)
            .where(SqlProject.id == project_id)
            .values(date_deleted=func.now())
        )
        purgeable = await build_store.list_purgeable(
            org_id=org_id, cutoff=now - timedelta(days=30), limit=10
        )
        await db_session.commit()

    assert [build.id for build in purgeable] == [orphan.id]


@pytest.mark.asyncio
async def test_list_purgeable_stays_inside_one_organization(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """Retention is an org setting, so a work list never spans orgs.

    The sweep runs one job per org against that org's own cutoff.
    Reaching a neighbour's build would reclaim it against the wrong
    retention — and against a job whose progress counters and metrics
    are attributed to somebody else entirely.
    """
    now = datetime.now(tz=UTC)
    async with db_session.begin():
        org_id, project_id = await _create_org_and_project(db_session)
        mine = await _soft_deleted_build(
            db_session,
            build_store,
            project_id=project_id,
            deleted_at=now - timedelta(days=90),
        )
        other_project_id = await _create_project_in_new_org(
            db_session, org_slug="other-org", project_slug="other-proj"
        )
        await _soft_deleted_build(
            db_session,
            build_store,
            project_id=other_project_id,
            project_slug="other-proj",
            deleted_at=now - timedelta(days=90),
        )
        purgeable = await build_store.list_purgeable(
            org_id=org_id, cutoff=now - timedelta(days=30), limit=10
        )
        await db_session.commit()

    assert [build.id for build in purgeable] == [mine.id]


@pytest.mark.asyncio
async def test_mark_purged_stamps_a_reclaimed_build_once(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """The stamp lands, and the row leaves the work list with it.

    ``mark_purged`` is what the sweep runs after the objects are gone.
    Returning the id is the caller's proof that it stamped this run —
    the worker counts a build as purged on that answer, so it has to be
    the same thing the work list stops returning.
    """
    now = datetime.now(tz=UTC)
    async with db_session.begin():
        org_id, project_id = await _create_org_and_project(db_session)
        build = await _soft_deleted_build(
            db_session,
            build_store,
            project_id=project_id,
            deleted_at=now - timedelta(days=90),
        )
        stamped = await build_store.mark_purged(build_id=build.id)
        remaining = await build_store.list_purgeable(
            org_id=org_id, cutoff=now - timedelta(days=30), limit=10
        )
        await db_session.commit()

    assert stamped == build.id
    assert remaining == []


@pytest.mark.asyncio
async def test_mark_purged_records_when_the_objects_went(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """``date_purged`` carries a real timestamp, not just a flag.

    Operators read the column to answer "when did this build's content
    go away", and the restore endpoint's 409 is only defensible if the
    row can say when the promise expired.
    """
    now = datetime.now(tz=UTC)
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await _soft_deleted_build(
            db_session,
            build_store,
            project_id=project_id,
            deleted_at=now - timedelta(days=90),
        )
        await build_store.mark_purged(build_id=build.id)
        purged = await build_store.get_deleted_by_public_id(
            project_id=project_id, public_id=build.public_id
        )
        await db_session.commit()

    assert purged is not None
    assert purged.date_purged is not None
    assert purged.date_deleted is not None


@pytest.mark.asyncio
async def test_mark_purged_stands_down_on_a_live_build(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """A restore that lands between the reclaim and the stamp wins.

    The guard is the mirror of ``restore``'s ``date_purged`` check: one
    of the two writes gets there first and the other sees the row it
    left. Zero rows here means the objects are gone from a build that is
    live again — an error the worker has to report, not a stamp it may
    quietly apply over somebody's restore.
    """
    now = datetime.now(tz=UTC)
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await _soft_deleted_build(
            db_session,
            build_store,
            project_id=project_id,
            deleted_at=now - timedelta(days=90),
        )
        restored = await build_store.restore(build_id=build.id)
        refused = await build_store.mark_purged(build_id=build.id)
        await db_session.commit()

    assert restored is not None
    assert refused is None


@pytest.mark.asyncio
async def test_mark_purged_stands_down_on_an_already_stamped_build(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """A second stamp is refused rather than moving the timestamp.

    Two ticks can only overlap on a build if something went wrong, but
    if they do, the recorded instant must stay the one at which the
    content actually went — an idempotent re-stamp would quietly move
    the audit trail forward every time.
    """
    now = datetime.now(tz=UTC)
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await _soft_deleted_build(
            db_session,
            build_store,
            project_id=project_id,
            deleted_at=now - timedelta(days=90),
        )
        first = await build_store.mark_purged(build_id=build.id)
        second = await build_store.mark_purged(build_id=build.id)
        await db_session.commit()

    assert first == build.id
    assert second is None


@pytest.mark.asyncio
async def test_purgeable_org_ids_read_each_organizations_own_retention(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """The pre-flight cutoff is per org, not one cutoff for all of them.

    ``purgatory_retention`` is an organization column, so two builds
    deleted the same day can be out of retention in one org and well
    inside it in another. The dispatcher creates a job per org from this
    answer; a shared cutoff would either burn a queue slot on an org
    whose builds are all still restorable, or skip an org whose short
    retention has already expired.
    """
    now = datetime.now(tz=UTC)
    async with db_session.begin():
        expired_project_id = await _create_project_in_new_org(
            db_session,
            org_slug="short-retention-org",
            project_slug="short-proj",
            purgatory_retention=int(timedelta(days=5).total_seconds()),
        )
        patient_project_id = await _create_project_in_new_org(
            db_session,
            org_slug="long-retention-org",
            project_slug="long-proj",
            purgatory_retention=int(timedelta(days=90).total_seconds()),
        )
        expired_org_id = await _org_id_of_project(
            db_session, expired_project_id
        )
        patient_org_id = await _org_id_of_project(
            db_session, patient_project_id
        )
        for project_id, slug in (
            (expired_project_id, "short-proj"),
            (patient_project_id, "long-proj"),
        ):
            await _soft_deleted_build(
                db_session,
                build_store,
                project_id=project_id,
                project_slug=slug,
                deleted_at=now - timedelta(days=10),
            )
        in_scope = await build_store.list_org_ids_with_purgeable_builds(
            now=now
        )
        await db_session.commit()

    assert expired_org_id in in_scope
    assert patient_org_id not in in_scope


@pytest.mark.asyncio
async def test_purgeable_org_ids_ignore_organizations_with_no_work(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """An org whose only deleted build is already reclaimed is out.

    The pre-flight's whole job is keeping the dispatcher from queueing
    per-org jobs that would plan an empty work list — the run costs a
    ``queue_jobs`` row, a mutex slot and an operator's attention, all
    for a no-op.
    """
    now = datetime.now(tz=UTC)
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        org_id = await _org_id_of_project(db_session, project_id)
        purged = await _soft_deleted_build(
            db_session,
            build_store,
            project_id=project_id,
            deleted_at=now - timedelta(days=90),
        )
        await build_store.mark_purged(build_id=purged.id)
        in_scope = await build_store.list_org_ids_with_purgeable_builds(
            now=now
        )
        await db_session.commit()

    assert org_id not in in_scope


@pytest.mark.asyncio
async def test_update_content_hash_rejects_non_pending(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """update_content_hash must refuse builds past the pending stage."""
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.processing
        )
        with pytest.raises(InvalidBuildStateError):
            await build_store.update_content_hash(
                build_id=build.id, content_hash="sha256:" + "0" * 64
            )
        await db_session.commit()


@pytest.mark.asyncio
async def test_update_content_hash_not_found_omits_target_state_tag(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """The not-found path is not a transition.

    It must not tag ``build_target_state``. The org / project / edition
    slugs the caller threaded down should still surface for triage.
    """
    with pytest.raises(InvalidBuildStateError) as exc_info:
        await build_store.update_content_hash(
            build_id=999_999,
            content_hash="sha256:" + "0" * 64,
            org_slug="build-org",
            project_slug="build-proj",
            edition_slug="main",
        )
    info = exc_info.value.to_sentry()
    assert "build_target_state" not in info.tags
    assert "build_current_state" not in info.tags
    assert info.tags["org_slug"] == "build-org"
    assert info.tags["project_slug"] == "build-proj"
    transition = info.contexts["build_transition"]
    assert transition["edition_slug"] == "main"
    assert transition["org_slug"] == "build-org"
    assert transition["project_slug"] == "build-proj"


@pytest.mark.asyncio
async def test_update_inventory(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        updated = await build_store.update_inventory(
            build_id=build.id, object_count=42, total_size_bytes=1024000
        )
        await db_session.commit()
    assert updated.object_count == 42
    assert updated.total_size_bytes == 1024000


@pytest.mark.asyncio
async def test_get_latest_build_id_for_ref(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """Returns the max *live* build id for a (project, git_ref) pair.

    A second build on the same ref supersedes the first; a build on a
    different ref does not influence the answer; an unknown ref or
    project returns ``None``. Soft-deleted rows do not count: deleting
    the newest build hands the ref back to the newest live one, and a
    ref whose only build is deleted has no latest id at all.
    """
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)

        first_main = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=BuildCreate(
                git_ref="main",
                content_hash="sha256:" + "1" * 64,
            ),
            uploader="testuser",
        )
        second_main = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=BuildCreate(
                git_ref="main",
                content_hash="sha256:" + "2" * 64,
            ),
            uploader="testuser",
        )
        other_ref = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=BuildCreate(
                git_ref="release/v1",
                content_hash="sha256:" + "3" * 64,
            ),
            uploader="testuser",
        )
        await db_session.commit()

    async with db_session.begin():
        latest_main = await build_store.get_latest_build_id_for_ref(
            project_id=project_id, git_ref="main", alternate_name=None
        )
        assert latest_main == second_main.id
        assert latest_main != first_main.id

        latest_release = await build_store.get_latest_build_id_for_ref(
            project_id=project_id, git_ref="release/v1", alternate_name=None
        )
        assert latest_release == other_ref.id

        missing_ref = await build_store.get_latest_build_id_for_ref(
            project_id=project_id,
            git_ref="does-not-exist",
            alternate_name=None,
        )
        assert missing_ref is None

        missing_project = await build_store.get_latest_build_id_for_ref(
            project_id=project_id + 9999, git_ref="main", alternate_name=None
        )
        assert missing_project is None

    async with db_session.begin():
        assert await build_store.soft_delete(build_id=second_main.id) is True
        assert await build_store.soft_delete(build_id=other_ref.id) is True
        await db_session.commit()

    async with db_session.begin():
        # A tombstone is not a supersession marker (#575): with the
        # newest row deleted, the newest live build owns the ref again
        # instead of being stranded behind a build nobody will publish.
        after_delete = await build_store.get_latest_build_id_for_ref(
            project_id=project_id, git_ref="main", alternate_name=None
        )
        assert after_delete == first_main.id

        # A ref whose only build is deleted has no latest build at all.
        emptied_ref = await build_store.get_latest_build_id_for_ref(
            project_id=project_id, git_ref="release/v1", alternate_name=None
        )
        assert emptied_ref is None


async def _ref_build(
    build_store: BuildStore,
    *,
    project_id: int,
    alternate_name: str | None,
) -> Build:
    """Create a build on ``main`` under ``alternate_name``."""
    return await build_store.create(
        project_id=project_id,
        project_slug="build-proj",
        data=BuildCreate(
            git_ref="main",
            alternate_name=alternate_name,
            content_hash="sha256:" + "a" * 64,
        ),
        uploader="testuser",
    )


@pytest.mark.asyncio
async def test_get_latest_build_id_for_ref_scopes_by_alternate_name(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """Each alternate name on a ref is its own supersession scope.

    One ref can carry several deployment variants (rsp.lsst.io publishes
    one per environment from ``main``), and a build in one variant must
    not read as superseded by a newer build in another. The builds are
    created interleaved so every scope has a newer build from some other
    scope after it: each lookup still answers with its own scope's
    build. A build with no alternate name is a scope of its own, not a
    wildcard, and an alternate name with no builds has no latest id.
    """
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        usdf = await _ref_build(
            build_store, project_id=project_id, alternate_name="usdf-dev"
        )
        plain = await _ref_build(
            build_store, project_id=project_id, alternate_name=None
        )
        idf = await _ref_build(
            build_store, project_id=project_id, alternate_name="idf-int"
        )
        await db_session.commit()

    async def latest(alternate_name: str | None) -> int | None:
        return await build_store.get_latest_build_id_for_ref(
            project_id=project_id,
            git_ref="main",
            alternate_name=alternate_name,
        )

    async with db_session.begin():
        assert await latest("usdf-dev") == usdf.id
        assert await latest(None) == plain.id
        assert await latest("idf-int") == idf.id
        assert await latest("unused") is None


@pytest.mark.asyncio
async def test_get_latest_build_id_for_ref_within_alternate_name(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """Within one alternate name, supersession works as it does for none.

    The newer of two builds with the same alternate name is the latest.
    Soft-deleting a build in another scope leaves that answer alone,
    and soft-deleting the newer build hands the scope back to the older
    one rather than stranding it (#575).
    """
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        older = await _ref_build(
            build_store, project_id=project_id, alternate_name="usdf-dev"
        )
        newer = await _ref_build(
            build_store, project_id=project_id, alternate_name="usdf-dev"
        )
        other = await _ref_build(
            build_store, project_id=project_id, alternate_name="idf-int"
        )
        await db_session.commit()

    async def latest() -> int | None:
        return await build_store.get_latest_build_id_for_ref(
            project_id=project_id, git_ref="main", alternate_name="usdf-dev"
        )

    async with db_session.begin():
        assert await latest() == newer.id

    async with db_session.begin():
        assert await build_store.soft_delete(build_id=other.id) is True
        await db_session.commit()

    async with db_session.begin():
        assert await latest() == newer.id

    async with db_session.begin():
        assert await build_store.soft_delete(build_id=newer.id) is True
        await db_session.commit()

    async with db_session.begin():
        assert await latest() == older.id


async def _dated_build(
    db_session: AsyncSession,
    build_store: BuildStore,
    *,
    project_id: int,
    git_ref: str,
    date_created: datetime,
    status: BuildStatus = BuildStatus.completed,
    alternate_name: str | None = None,
) -> Build:
    """Create a build on ``git_ref``, step it to ``status``, and date it."""
    build = await build_store.create(
        project_id=project_id,
        project_slug="build-proj",
        data=BuildCreate(
            git_ref=git_ref,
            alternate_name=alternate_name,
            content_hash="sha256:" + "a" * 64,
        ),
        uploader="testuser",
    )
    if status is not BuildStatus.pending:
        await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.processing
        )
    if status not in (BuildStatus.pending, BuildStatus.processing):
        await build_store.transition_status(
            build_id=build.id, new_status=status
        )
    await db_session.execute(
        update(SqlBuild)
        .where(SqlBuild.id == build.id)
        .values(date_created=date_created)
    )
    return build


@pytest.mark.asyncio
async def test_get_latest_completed_for_ref(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """Returns the newest live, completed, unscoped build on a ref.

    "Newest" is by ``date_created``, the column the stale-build guard
    compares, so a build created later but dated earlier (keeper-sync
    stamps LTD's dates) does not win. A newer build that is still
    processing, a soft-deleted one, one on another ref, and one scoped
    to an alternate deployment are all passed over.
    """
    base = datetime(2026, 1, 1, tzinfo=UTC)
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        newest = await _dated_build(
            db_session,
            build_store,
            project_id=project_id,
            git_ref="main",
            date_created=base + timedelta(days=3),
        )
        await _dated_build(
            db_session,
            build_store,
            project_id=project_id,
            git_ref="main",
            date_created=base + timedelta(days=1),
        )
        await _dated_build(
            db_session,
            build_store,
            project_id=project_id,
            git_ref="main",
            date_created=base + timedelta(days=5),
            status=BuildStatus.processing,
        )
        deleted = await _dated_build(
            db_session,
            build_store,
            project_id=project_id,
            git_ref="main",
            date_created=base + timedelta(days=6),
        )
        await build_store.soft_delete(build_id=deleted.id)
        await _dated_build(
            db_session,
            build_store,
            project_id=project_id,
            git_ref="main",
            date_created=base + timedelta(days=7),
            alternate_name="usdf-dev",
        )
        await _dated_build(
            db_session,
            build_store,
            project_id=project_id,
            git_ref="master",
            date_created=base + timedelta(days=8),
        )
        await db_session.commit()

    async with db_session.begin():
        latest = await build_store.get_latest_completed_for_ref(
            project_id=project_id, git_ref="main"
        )
        assert latest is not None
        assert latest.id == newest.id

        assert (
            await build_store.get_latest_completed_for_ref(
                project_id=project_id, git_ref="does-not-exist"
            )
            is None
        )


@pytest.mark.asyncio
async def test_public_ids_sort_in_creation_order(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """Two builds created in succession sort by public_id in creation order.

    A short real-time gap guarantees the two mints land in distinct
    milliseconds so the time-ordered high bits establish the ordering
    independent of the random low bits.
    """
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        first = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        await asyncio.sleep(0.005)
        second = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        await db_session.commit()

    assert second.public_id > first.public_id


@pytest.mark.asyncio
async def test_create_retries_on_public_id_collision(
    db_session: AsyncSession,
    build_store: BuildStore,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A colliding public_id is re-minted with no error and no merged rows."""
    collision_id = 424242
    fresh_id = 999999

    def _fake_ids() -> Iterator[int]:
        yield from (collision_id, fresh_id)

    ids = _fake_ids()

    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        # Patched only now: the org and project inserts above mint their
        # own public IDs through the same helper, and would otherwise
        # drain the two-value fixture before the build under test runs.
        monkeypatch.setattr(
            "docverse_server.storage._public_id.generate_resource_id",
            lambda: next(ids),
        )
        # Pre-insert a build occupying ``collision_id`` and flush it into the
        # outer transaction so the retried insert races a persistent row.
        existing = SqlBuild(
            public_id=collision_id,
            project_id=project_id,
            git_ref="pre-existing",
            content_hash="sha256:0",
            status=BuildStatus.pending,
            staging_key="__staging/pre.tar.gz",
            storage_prefix="build-proj/__builds/pre/",
            uploader="pre",
        )
        db_session.add(existing)
        await db_session.flush()

        created = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        await db_session.commit()

    # The retry minted the fresh id, leaving the pre-existing row untouched.
    assert created.public_id == fresh_id

    async with db_session.begin():
        total = await db_session.scalar(
            select(func.count()).select_from(SqlBuild)
        )
        preserved = await db_session.scalar(
            select(SqlBuild.git_ref).where(SqlBuild.public_id == collision_id)
        )
    assert total == 2
    assert preserved == "pre-existing"


async def _create_processing_build(
    db_session: AsyncSession,
    build_store: BuildStore,
    *,
    project_id: int,
    git_ref: str,
    uploaded_hours_ago: float,
) -> Build:
    """Create a ``processing`` build whose ``date_uploaded`` is back-dated.

    ``transition_status`` always stamps ``date_uploaded`` with the
    current time, so the age the stranded sweep filters on is written
    afterwards by direct UPDATE.
    """
    build = await build_store.create(
        project_id=project_id,
        project_slug="build-proj",
        data=BuildCreate(git_ref=git_ref, content_hash="sha256:" + "a" * 64),
        uploader="testuser",
    )
    await build_store.transition_status(
        build_id=build.id, new_status=BuildStatus.processing
    )
    await db_session.execute(
        update(SqlBuild)
        .where(SqlBuild.id == build.id)
        .values(
            date_uploaded=(
                datetime.now(tz=UTC) - timedelta(hours=uploaded_hours_ago)
            )
        )
    )
    return build


async def _seed_queue_job(
    db_session: AsyncSession,
    *,
    org_id: int,
    build_id: int,
    status: JobStatus,
) -> None:
    """Attach one ``build_processing`` queue job row to a build."""
    row = SqlQueueJob(
        public_id=validate_base32_id(generate_base32_id()),
        kind=JobKind.build_processing.value,
        status=status.value,
        org_id=org_id,
        build_id=build_id,
    )
    db_session.add(row)
    await db_session.flush()


@pytest.mark.asyncio
async def test_fail_stranded_processing(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """Only threshold-old ``processing`` rows with no live job are swept.

    The invariant ``processing`` is supposed to carry is "a worker is
    on it". A row that no ``queued``/``in_progress`` queue job vouches
    for any more has lost its worker, so the reaper's sweep retires it
    to ``failed``. Rows a live job still covers, rows younger than the
    cutoff, soft-deleted rows and rows that never left ``pending`` are
    none of the sweep's business.
    """
    async with db_session.begin():
        org_id, project_id = await _create_org_and_project(db_session)
        stranded = await _create_processing_build(
            db_session,
            build_store,
            project_id=project_id,
            git_ref="stranded",
            uploaded_hours_ago=24,
        )
        # A terminal job is no vouch either: the silent sweep failing a
        # job is exactly how a build becomes strandable.
        job_failed = await _create_processing_build(
            db_session,
            build_store,
            project_id=project_id,
            git_ref="job-failed",
            uploaded_hours_ago=24,
        )
        await _seed_queue_job(
            db_session,
            org_id=org_id,
            build_id=job_failed.id,
            status=JobStatus.failed,
        )
        in_progress = await _create_processing_build(
            db_session,
            build_store,
            project_id=project_id,
            git_ref="in-progress",
            uploaded_hours_ago=24,
        )
        await _seed_queue_job(
            db_session,
            org_id=org_id,
            build_id=in_progress.id,
            status=JobStatus.in_progress,
        )
        queued = await _create_processing_build(
            db_session,
            build_store,
            project_id=project_id,
            git_ref="queued",
            uploaded_hours_ago=24,
        )
        await _seed_queue_job(
            db_session,
            org_id=org_id,
            build_id=queued.id,
            status=JobStatus.queued,
        )
        fresh = await _create_processing_build(
            db_session,
            build_store,
            project_id=project_id,
            git_ref="fresh",
            uploaded_hours_ago=0,
        )
        deleted = await _create_processing_build(
            db_session,
            build_store,
            project_id=project_id,
            git_ref="deleted",
            uploaded_hours_ago=24,
        )
        assert await build_store.soft_delete(build_id=deleted.id) is True
        pending = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=BuildCreate(
                git_ref="pending", content_hash="sha256:" + "b" * 64
            ),
            uploader="testuser",
        )
        await db_session.commit()

    async with db_session.begin():
        reaped = await build_store.fail_stranded_processing(
            idle_after=timedelta(hours=8)
        )
        await db_session.commit()

    assert {build.id for build in reaped} == {stranded.id, job_failed.id}
    assert all(build.status == BuildStatus.failed for build in reaped)
    assert all(build.date_completed is not None for build in reaped)

    async with db_session.begin():
        for spared in (in_progress, queued, fresh, deleted):
            row = await build_store.get_by_id(spared.id)
            assert row is not None
            assert row.status == BuildStatus.processing
            assert row.date_completed is None
        pending_row = await build_store.get_by_id(pending.id)
        assert pending_row is not None
        assert pending_row.status == BuildStatus.pending


@pytest.mark.asyncio
async def test_fail_stranded_processing_skips_row_retired_mid_sweep(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    build_store: BuildStore,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A candidate retired after the select is skipped, not raised over.

    The sweep picks its candidates in one statement and then transitions
    them one at a time, so a DELETE-cancel committing in that window
    leaves a row whose transition is no longer legal. The sweep shares
    the reaper's first transaction with the silent and orphan queue-job
    sweeps, so letting ``InvalidBuildStateError`` escape would roll all
    three back and fail the whole tick over one build somebody else had
    already retired.

    The race is driven for real: the first row's transition cancels the
    second on an independently-committed session, so the second
    iteration hits the genuine exception rather than a stubbed one.
    """
    async with db_session.begin():
        _org_id, project_id = await _create_org_and_project(db_session)
        first = await _create_processing_build(
            db_session,
            build_store,
            project_id=project_id,
            git_ref="first",
            uploaded_hours_ago=24,
        )
        second = await _create_processing_build(
            db_session,
            build_store,
            project_id=project_id,
            git_ref="second",
            uploaded_hours_ago=24,
        )
        await db_session.commit()

    original = BuildStore.transition_status
    raced = False

    async def racing_transition(
        self: BuildStore, **kwargs: Any
    ) -> Build | None:
        nonlocal raced
        if not raced:
            raced = True
            async with db_session_factory() as other, other.begin():
                other_store = BuildStore(
                    session=other, logger=structlog.get_logger("docverse")
                )
                await other_store.transition_status(
                    build_id=second.id, new_status=BuildStatus.cancelled
                )
        # Annotated rather than returned straight through: the overloads
        # on ``transition_status`` make a ``**kwargs`` call resolve to
        # ``Any``, and this is the real return type of the strict form.
        transitioned: Build | None = await original(self, **kwargs)
        return transitioned

    monkeypatch.setattr(BuildStore, "transition_status", racing_transition)

    async with db_session.begin():
        reaped = await build_store.fail_stranded_processing(
            idle_after=timedelta(hours=8)
        )
        await db_session.commit()

    assert raced is True
    assert [build.id for build in reaped] == [first.id]
    assert reaped[0].status == BuildStatus.failed

    async with db_session.begin():
        row = await build_store.get_by_id(second.id)
        assert row is not None
        # The cancel that won the race stands; the sweep left it alone.
        assert row.status == BuildStatus.cancelled


@pytest.mark.asyncio
async def test_fail_stranded_processing_cutoff_uses_the_database_clock(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """The cutoff is derived from ``now()``, not from the caller's clock.

    The sweep shares the reaper's first transaction with three
    queue-job sweeps that all take their cutoff from
    ``select(func.now())``; a cutoff the worker computed from its own
    ``datetime.now()`` would disagree with theirs at the boundary
    whenever the two clocks are skewed. Pinned here by the one case
    where the clock source is observable without skew: with
    ``idle_after=0`` a row stamped by the sweeping transaction's own
    ``now()`` sits exactly *at* a database-derived cutoff, and the
    strict ``<`` spares it — while a genuinely older row in the same
    call is still reaped, so the sweep is demonstrably live.
    """
    async with db_session.begin():
        _org_id, project_id = await _create_org_and_project(db_session)
        at_cutoff = await _create_processing_build(
            db_session,
            build_store,
            project_id=project_id,
            git_ref="at-cutoff",
            uploaded_hours_ago=0,
        )
        older = await _create_processing_build(
            db_session,
            build_store,
            project_id=project_id,
            git_ref="older",
            uploaded_hours_ago=1,
        )
        await db_session.commit()

    async with db_session.begin():
        # Stamp one row with the sweeping transaction's own clock, which
        # is the very instant a database-derived cutoff will read.
        await db_session.execute(
            update(SqlBuild)
            .where(SqlBuild.id == at_cutoff.id)
            .values(date_uploaded=func.now())
        )
        reaped = await build_store.fail_stranded_processing(
            idle_after=timedelta(0)
        )
        await db_session.commit()

    assert [build.id for build in reaped] == [older.id]

    async with db_session.begin():
        row = await build_store.get_by_id(at_cutoff.id)
        assert row is not None
        assert row.status == BuildStatus.processing


async def _seed_processing_build(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> Build:
    """Commit one ``processing`` build for the racing tests to fight over."""
    async with db_session.begin():
        _org_id, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="testuser",
        )
        build = await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.processing
        )
        await db_session.commit()
    return build


@pytest.mark.asyncio
async def test_transition_status_cannot_overwrite_a_committed_terminal(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    build_store: BuildStore,
) -> None:
    """A loser of the terminal-write race raises rather than overwriting.

    Two transactions reach the same ``processing`` build: a worker
    completing it and a DELETE cancelling it. Both used to read the
    status on their own snapshot and then write, so under PostgreSQL's
    READ COMMITTED default each could pass ``_VALID_TRANSITIONS`` against
    the same pre-race ``processing`` and the second UPDATE would land on
    top of the first transaction's terminal status — losing it silently
    (review of PR #583, finding f1).

    The check and the write are one atomic step now, so the second
    transaction blocks on the row lock, re-reads the status the winner
    committed, and raises :exc:`InvalidBuildStateError` naming it.
    """
    build = await _seed_processing_build(db_session, build_store)
    logger = structlog.get_logger("docverse")

    async with (
        db_session_factory() as worker_session,
        db_session_factory() as delete_session,
        db_session_factory() as probe,
    ):
        delete_pid = await backend_pid(delete_session)
        worker_store = BuildStore(session=worker_session, logger=logger)
        delete_store = BuildStore(session=delete_session, logger=logger)

        # The worker completes the build but has not committed, so it
        # holds the row and nothing else can see the new status yet.
        await worker_store.transition_status(
            build_id=build.id, new_status=BuildStatus.completed
        )

        cancelling = asyncio.ensure_future(
            delete_store.transition_status(
                build_id=build.id, new_status=BuildStatus.cancelled
            )
        )
        try:
            await wait_until_blocked_on_lock(probe, pid=delete_pid)
            await worker_session.commit()
            with pytest.raises(InvalidBuildStateError) as excinfo:
                await cancelling
        finally:
            if not cancelling.done():
                cancelling.cancel()
            # Retrieve the outcome either way, so a task that finished
            # cannot leave an unretrieved exception behind.
            with suppress(asyncio.CancelledError, InvalidBuildStateError):
                await cancelling
            await delete_session.rollback()

    assert excinfo.value.current_state == BuildStatus.completed.value
    assert excinfo.value.target_state == BuildStatus.cancelled.value
    assert excinfo.value.build_public_id == serialize_base32_id(
        build.public_id
    )

    async with db_session_factory() as reader:
        row = await reader.get(SqlBuild, build.id)
        assert row is not None
        assert row.status == BuildStatus.completed
        assert row.date_completed is not None


def test_transition_table_covers_exactly_the_unfinished_statuses() -> None:
    """Every status with outbound edges is one ``BuildStatus`` calls live.

    The transition table lists edges per starting status and cannot be
    derived from the partition — the two live statuses lead to different
    places. Its *keys*, though, are the partition, and the two drifting
    apart is a silent bug in both directions: a terminal status that
    grew an edge could be transitioned out of after
    ``date_completed`` was stamped, and a live status left out of the
    table would reject every transition, stranding the build with no
    path forward.
    """
    assert set(_VALID_TRANSITIONS) == {
        status for status in BuildStatus if status.is_unfinished
    }


async def _read_build_clock(
    db_session: AsyncSession, build_id: int
) -> tuple[datetime, datetime | None]:
    """Read ``(date_created, date_completed)`` straight from the database.

    Column-level, so the identity map cannot answer with an entity
    loaded before ``set_sync_dates``'s Core ``UPDATE``.
    """
    row = (
        await db_session.execute(
            select(SqlBuild.date_created, SqlBuild.date_completed).where(
                SqlBuild.id == build_id
            )
        )
    ).one()
    return row.date_created, row.date_completed


async def _create_completed_build(
    db_session: AsyncSession, build_store: BuildStore
) -> int:
    """Commit a completed build and return its id."""
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await build_store.create(
            project_id=project_id,
            project_slug="build-proj",
            data=_build_data(),
            uploader="keeper-sync",
        )
        await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.processing
        )
        await build_store.transition_status(
            build_id=build.id, new_status=BuildStatus.completed
        )
        await db_session.commit()
    return build.id


@pytest.mark.asyncio
async def test_set_sync_dates_writes_the_given_values(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """Keeper-sync's build clock stamp lands verbatim (PRD #706).

    A synced build's ``date_created`` / ``date_completed`` come from
    LTD's build rather than the import, whatever offset LTD reported
    them in — ``timestamptz`` stores the same instant.
    """
    build_id = await _create_completed_build(db_session, build_store)
    pacific = timezone(timedelta(hours=-8))
    created = datetime(2017, 6, 1, 9, 30, tzinfo=pacific)
    completed = datetime(2017, 6, 1, 9, 30, 12, 345678, tzinfo=UTC)

    async with db_session.begin():
        changed = await build_store.set_sync_dates(
            build_id, date_created=created, date_completed=completed
        )
        await db_session.commit()
    assert changed is True

    async with db_session.begin():
        assert await _read_build_clock(db_session, build_id) == (
            created,
            completed,
        )


async def _read_build_xmin(db_session: AsyncSession, build_id: int) -> str:
    """Read the row's ``xmin``: the transaction that wrote its version.

    PostgreSQL writes a new row version for every ``UPDATE`` that
    matches a row, even one that sets each column to the value it
    already holds, so an unchanged ``xmin`` proves no write happened.
    """
    xmin: str = (
        await db_session.execute(
            text("SELECT xmin::text FROM builds WHERE id = :id"),
            {"id": build_id},
        )
    ).scalar_one()
    return xmin


@pytest.mark.asyncio
async def test_set_sync_dates_matching_row_is_not_written(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """A re-stamp with the values the row holds writes nothing.

    Keeper-sync re-asserts LTD's build date on every visit, so the
    steady state must cost a non-matching compare, not a rewritten row.
    """
    build_id = await _create_completed_build(db_session, build_store)
    stamped = datetime(2018, 2, 3, 4, 5, 6, tzinfo=UTC)
    async with db_session.begin():
        await build_store.set_sync_dates(
            build_id, date_created=stamped, date_completed=stamped
        )
        await db_session.commit()

    async with db_session.begin():
        before = await _read_build_xmin(db_session, build_id)
        await db_session.commit()

    async with db_session.begin():
        changed = await build_store.set_sync_dates(
            build_id, date_created=stamped, date_completed=stamped
        )
        await db_session.commit()
    assert changed is False

    async with db_session.begin():
        assert await _read_build_xmin(db_session, build_id) == before
        assert await _read_build_clock(db_session, build_id) == (
            stamped,
            stamped,
        )


async def _build_with(
    db_session: AsyncSession,
    build_store: BuildStore,
    *,
    project_id: int,
    git_ref: str,
    status: BuildStatus,
    deleted: bool = False,
    annotations: dict[str, Any] | None = None,
) -> Build:
    """Create a build and force its status, deletion and annotations."""
    build = await build_store.create(
        project_id=project_id,
        project_slug="build-proj",
        data=BuildCreate(git_ref=git_ref),
        uploader="testuser",
    )
    values: dict[str, Any] = {"status": status}
    if deleted:
        values["date_deleted"] = func.now()
    if annotations is not None:
        values["annotations"] = annotations
    await db_session.execute(
        update(SqlBuild).where(SqlBuild.id == build.id).values(**values)
    )
    return build


@pytest.mark.asyncio
async def test_list_scrub_candidates_takes_completed_live_unscrubbed_builds(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """The excluded-path scrub walks a project's finished, live builds.

    A build still in flight has no settled tree to scrub, a failed or
    retired one serves nothing, and a soft-deleted one is purgatory's to
    reclaim whole. A build already stamped ``excluded_paths_scrubbed``
    has been through a real scrub, so a re-run after a partial failure
    only revisits the rest. Other annotations do not count as a stamp.
    """
    async with db_session.begin():
        org_id, project_id = await _create_org_and_project(db_session)
        other_project = await ProjectStore(
            session=db_session, logger=structlog.get_logger("docverse")
        ).create(
            org_id=org_id,
            data=ProjectCreate(
                slug="other-proj",
                title="Other Project",
                source_url="https://example.com/example/other",
            ),
        )
        plain = await _build_with(
            db_session,
            build_store,
            project_id=project_id,
            git_ref="plain",
            status=BuildStatus.completed,
        )
        annotated = await _build_with(
            db_session,
            build_store,
            project_id=project_id,
            git_ref="annotated",
            status=BuildStatus.completed,
            annotations={"commit_sha": "abc123"},
        )
        for status in (
            BuildStatus.pending,
            BuildStatus.processing,
            BuildStatus.failed,
            BuildStatus.superseded,
            BuildStatus.cancelled,
        ):
            await _build_with(
                db_session,
                build_store,
                project_id=project_id,
                git_ref=f"not-{status.value}",
                status=status,
            )
        await _build_with(
            db_session,
            build_store,
            project_id=project_id,
            git_ref="deleted",
            status=BuildStatus.completed,
            deleted=True,
        )
        await _build_with(
            db_session,
            build_store,
            project_id=project_id,
            git_ref="scrubbed",
            status=BuildStatus.completed,
            annotations={
                "excluded_paths_scrubbed": {"date": "2026-11-02T00:00:00Z"}
            },
        )
        await _build_with(
            db_session,
            build_store,
            project_id=other_project.id,
            git_ref="elsewhere",
            status=BuildStatus.completed,
        )
        candidates = await build_store.list_scrub_candidates(
            project_id=project_id
        )
        await db_session.commit()

    assert [build.id for build in candidates] == [plain.id, annotated.id]


async def _completed_with_inventory(
    db_session: AsyncSession,
    build_store: BuildStore,
    *,
    project_id: int,
    object_count: int | None,
    total_size_bytes: int | None,
    status: BuildStatus = BuildStatus.completed,
    deleted: bool = False,
) -> Build:
    """Create a build in ``status`` carrying a given inventory."""
    build = await _build_with(
        db_session,
        build_store,
        project_id=project_id,
        git_ref="main",
        status=status,
        deleted=deleted,
    )
    await db_session.execute(
        update(SqlBuild)
        .where(SqlBuild.id == build.id)
        .values(object_count=object_count, total_size_bytes=total_size_bytes)
    )
    return build


@pytest.mark.asyncio
async def test_correct_inventory_writes_the_measured_counts(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """A completed build's counters become the counts it is given.

    The write is absolute, not a decrement: a build whose recorded
    inventory had drifted above what its prefix holds ends up with the
    measured counts, and ``content_hash`` is left as it was ingested.
    """
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await _completed_with_inventory(
            db_session,
            build_store,
            project_id=project_id,
            object_count=10,
            total_size_bytes=5000,
        )
        updated = await build_store.correct_inventory(
            build_id=build.id, object_count=7, total_size_bytes=3993
        )
        await db_session.commit()

    assert updated.object_count == 7
    assert updated.total_size_bytes == 3993
    assert updated.content_hash == build.content_hash


@pytest.mark.asyncio
async def test_correct_inventory_records_unrecorded_counts(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """A counter that was never recorded gets the measured value."""
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await _completed_with_inventory(
            db_session,
            build_store,
            project_id=project_id,
            object_count=None,
            total_size_bytes=None,
        )
        updated = await build_store.correct_inventory(
            build_id=build.id, object_count=2, total_size_bytes=30
        )
        await db_session.commit()

    assert updated.object_count == 2
    assert updated.total_size_bytes == 30


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "deleted"),
    [
        (BuildStatus.processing, False),
        (BuildStatus.failed, False),
        (BuildStatus.completed, True),
    ],
)
async def test_correct_inventory_refuses_builds_that_are_not_serving(
    db_session: AsyncSession,
    build_store: BuildStore,
    status: BuildStatus,
    deleted: bool,  # noqa: FBT001
) -> None:
    """Only a live, completed build's inventory is corrected."""
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        build = await _completed_with_inventory(
            db_session,
            build_store,
            project_id=project_id,
            object_count=10,
            total_size_bytes=5000,
            status=status,
            deleted=deleted,
        )
        with pytest.raises(InvalidBuildStateError):
            await build_store.correct_inventory(
                build_id=build.id, object_count=7, total_size_bytes=3993
            )
        unchanged = await build_store.get_by_id(build.id)
        await db_session.commit()

    assert unchanged is not None
    assert unchanged.object_count == 10
    assert unchanged.total_size_bytes == 5000


@pytest.mark.asyncio
async def test_set_annotation_merges_one_key(
    db_session: AsyncSession,
    build_store: BuildStore,
) -> None:
    """A stamp joins the build's annotations without disturbing the rest.

    A build with no annotations at all gets a mapping holding just the
    stamp; writing the key again replaces its value.
    """
    async with db_session.begin():
        _, project_id = await _create_org_and_project(db_session)
        annotated = await _build_with(
            db_session,
            build_store,
            project_id=project_id,
            git_ref="annotated",
            status=BuildStatus.completed,
            annotations={"commit_sha": "abc123"},
        )
        bare = await _build_with(
            db_session,
            build_store,
            project_id=project_id,
            git_ref="bare",
            status=BuildStatus.completed,
        )
        await build_store.set_annotation(
            build_id=annotated.id, key="stamp", value={"n": 1}
        )
        await build_store.set_annotation(
            build_id=annotated.id, key="stamp", value={"n": 2}
        )
        await build_store.set_annotation(
            build_id=bare.id, key="stamp", value={"n": 3}
        )
        await db_session.commit()

    async with db_session.begin():
        rows = {
            row.id: row.annotations
            for row in (
                await db_session.execute(
                    select(SqlBuild).where(
                        SqlBuild.id.in_([annotated.id, bare.id])
                    )
                )
            ).scalars()
        }

    assert rows == {
        annotated.id: {"commit_sha": "abc123", "stamp": {"n": 2}},
        bare.id: {"stamp": {"n": 3}},
    }
