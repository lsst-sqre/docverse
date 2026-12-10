"""Database operations for the builds table."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any, overload

import structlog
from safir.database import CountedPaginatedList, CountedPaginatedQueryRunner
from sqlalchemy import Interval, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import func

from docverse.models import BuildCreate, BuildStatus, JobStatus
from docverse_server.dbschema.build import SqlBuild
from docverse_server.dbschema.organization import SqlOrganization
from docverse_server.dbschema.project import SqlProject
from docverse_server.dbschema.queue_job import SqlQueueJob
from docverse_server.domain.base32id import serialize_base32_id
from docverse_server.domain.build import Build
from docverse_server.domain.content_hash import PLACEHOLDER_CONTENT_HASH
from docverse_server.domain.excluded_path_scrub import SCRUBBED_ANNOTATION
from docverse_server.exceptions import InvalidBuildStateError
from docverse_server.storage._public_id import (
    insert_with_time_ordered_public_id,
)
from docverse_server.storage.pagination import BuildDateCreatedCursor

# Valid status transitions, keyed by the status a build is leaving. The
# keys are exactly the statuses ``BuildStatus.is_unfinished`` calls live
# — the edges themselves cannot be derived, since the two live statuses
# lead to different places, but which statuses *have* edges is the same
# partition the service's retirement helpers and the worker branch on
# (pinned by ``tests/storage/build_store_test.py``). Everything absent
# is terminal and rejects any further transition, which is what lets a
# reader treat it as a final answer about the build.
# The statuses a build can still leave under its own power: it is
# waiting for a worker, or a worker has it. Everything else is terminal
# and keeps the status it earned, which is why every path that retires a
# build — :meth:`BuildService.cancel_if_unfinished` and its siblings
# one-row-at-a-time, :meth:`BuildStore.soft_delete_all_by_project` in
# bulk — restricts its write to these. Only these would otherwise leave
# a retired build claiming to be waiting for, or held by, a worker.
#
# Derived from :class:`~docverse.models.BuildStatus`, which owns the one
# definition of the partition, rather than listed again here.
UNFINISHED_STATUSES: frozenset[BuildStatus] = frozenset(
    status for status in BuildStatus if status.is_unfinished
)

_VALID_TRANSITIONS: dict[BuildStatus, set[BuildStatus]] = {
    BuildStatus.pending: {
        BuildStatus.processing,
        BuildStatus.failed,
        BuildStatus.cancelled,
    },
    BuildStatus.processing: {
        BuildStatus.completed,
        BuildStatus.failed,
        BuildStatus.superseded,
        BuildStatus.cancelled,
    },
}


class BuildStore:
    """Direct database operations for builds."""

    def __init__(
        self,
        session: AsyncSession,
        logger: structlog.stdlib.BoundLogger,
    ) -> None:
        self._session = session
        self._logger = logger

    async def create(
        self,
        *,
        project_id: int,
        project_slug: str,
        data: BuildCreate,
        uploader: str,
    ) -> Build:
        """Insert a new build row with status=pending.

        The ``public_id`` is a time-ordered Crockford Base32 resource ID
        minted at insert time. Because that ID is embedded in ``staging_key``
        and ``storage_prefix``, the object-store keys are recomputed for each
        mint attempt inside :func:`insert_with_time_ordered_public_id`, which
        re-mints on the (rare) same-millisecond ``public_id`` collision.

        A ``data.content_hash`` of ``None`` — the client omitted the
        deprecated transport digest — becomes
        :data:`~docverse_server.domain.content_hash.PLACEHOLDER_CONTENT_HASH`,
        because the column is ``NOT NULL`` and the build's real content
        identity is not known until the worker has hashed the extracted
        content. The substitution lives here, at the one place a pending
        row is constructed, rather than in a caller: a service that
        forgot it would trip the ``NOT NULL`` constraint at flush time
        instead of writing a well-formed placeholder.
        """

        def _make_row(public_id: int) -> SqlBuild:
            base32_str = serialize_base32_id(public_id)
            return SqlBuild(
                public_id=public_id,
                project_id=project_id,
                git_ref=data.git_ref,
                alternate_name=data.alternate_name,
                content_hash=(
                    data.content_hash
                    if data.content_hash is not None
                    else PLACEHOLDER_CONTENT_HASH
                ),
                status=BuildStatus.pending,
                staging_key=f"__staging/{base32_str}.tar.gz",
                storage_prefix=f"{project_slug}/__builds/{base32_str}/",
                uploader=uploader,
                annotations=(
                    data.annotations.model_dump(mode="json", exclude_none=True)
                    if data.annotations is not None
                    else None
                ),
            )

        row = await insert_with_time_ordered_public_id(
            self._session, _make_row
        )
        await self._session.refresh(row)
        return Build.model_validate(row)

    async def get_by_id(self, build_id: int) -> Build | None:
        """Fetch a build by internal ID.

        An unlocked snapshot read. A caller that decides *what to write*
        from what it reads — "is this build still unfinished?" — wants
        :meth:`get_for_update` instead, so its decision and its write
        cannot straddle somebody else's commit.
        """
        result = await self._session.execute(
            select(SqlBuild).where(SqlBuild.id == build_id)
        )
        row = result.scalar_one_or_none()
        if row is None:
            return None
        return Build.model_validate(row)

    async def _load_locked(self, build_id: int) -> SqlBuild | None:
        """Read a build row under a ``SELECT ... FOR UPDATE`` row lock.

        Every caller that reaches for this decides what to write from
        what it reads, and those two statements are not otherwise
        atomic. Under PostgreSQL's READ COMMITTED default a DELETE
        cancelling a build and a worker completing it could each pass
        their own status check against the same pre-race ``processing``
        snapshot, and the second UPDATE would then land on top of the
        first transaction's terminal status — losing it silently, and
        leaving a row that had already been cancelled claiming to be
        ``completed`` (review of PR #583, finding f1).

        Locking the row makes the loser block until the winner commits
        and then re-read what the winner actually wrote, so it can raise
        or stand down on the current status rather than a stale one. The
        lock is held to the end of the caller's transaction, which is
        what carries the guarantee across the read/write pair.

        ``populate_existing`` keeps that guarantee from resting on the
        identity map. Sessions are created with
        ``expire_on_commit=False``, so an instance this session loaded
        in an earlier transaction — the worker's pre-lock metadata read,
        say — would be returned with its old attributes rather than the
        locked row's. In practice the stores convert every row to a
        domain object and drop the ORM instance immediately, so the
        identity map (which holds only weak references) is usually empty
        by the time anyone asks again; relying on that is relying on
        garbage-collection timing for a correctness property. This asks
        for the locked row's values outright.
        """
        result = await self._session.execute(
            select(SqlBuild)
            .where(SqlBuild.id == build_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return result.scalar_one_or_none()

    async def get_for_update(self, *, build_id: int) -> Build | None:
        """Fetch a build by internal ID, locking the row until commit.

        The read half of a read-then-write on a build's status: it
        returns the row as it stands *and* holds it, so the status the
        caller branches on cannot change under it before it writes. Use
        it wherever a decision is made from a build's status or
        ``date_deleted`` and acted on in the same transaction; use
        :meth:`get_by_id` for a plain look.

        Returns
        -------
        Build or None
            The locked build, or ``None`` if no such row exists (in
            which case nothing is locked).
        """
        row = await self._load_locked(build_id)
        if row is None:
            return None
        return Build.model_validate(row)

    async def get_by_public_id(
        self, *, project_id: int, public_id: int
    ) -> Build | None:
        """Fetch a build by project_id and public_id."""
        result = await self._session.execute(
            select(SqlBuild).where(
                SqlBuild.project_id == project_id,
                SqlBuild.public_id == public_id,
                SqlBuild.date_deleted.is_(None),
            )
        )
        row = result.scalar_one_or_none()
        if row is None:
            return None
        return Build.model_validate(row)

    async def get_deleted_by_public_id(
        self, *, project_id: int, public_id: int
    ) -> Build | None:
        """Fetch a *soft-deleted* build by project_id and public_id.

        The exact complement of :meth:`get_by_public_id`, which filters
        ``date_deleted IS NULL`` and so cannot address the rows a
        restore exists to revive. Keeping the two lookups disjoint is
        what gives the restore endpoint its "404 on a live build"
        contract: a lookup that saw both would let a restore report
        success against a build nobody ever deleted.

        A purged build is still returned — ``date_purged`` does not
        clear ``date_deleted`` — so the caller can tell "no such deleted
        build" (404) from "its content is gone" (409) rather than
        collapsing both into a miss.
        """
        result = await self._session.execute(
            select(SqlBuild).where(
                SqlBuild.project_id == project_id,
                SqlBuild.public_id == public_id,
                SqlBuild.date_deleted.is_not(None),
            )
        )
        row = result.scalar_one_or_none()
        if row is None:
            return None
        return Build.model_validate(row)

    async def restore(self, *, build_id: int) -> Build | None:
        """Clear ``date_deleted`` unless the build's content is gone.

        The inverse of :meth:`soft_delete`, and deliberately narrower:
        ``date_purged`` records that the ``purgatory_cleanup`` sweep
        reclaimed the build's tree and tarball, so reviving such a row
        would publish a build whose objects no longer exist. That row
        stays deleted for good and this returns ``None``.

        ``date_purged`` is the single authority on the answer, and it is
        read under the row lock the write needs, so a sweep stamping the
        column cannot land between the decision and the update: the
        loser of that race blocks and then re-reads what the winner
        wrote. The sweep's own :meth:`mark_purged` guard is the mirror
        of this one, which is what makes a restore racing a reclaim come
        out one way or the other rather than both.

        Status is untouched. ``soft_delete_by_id`` cancels an unfinished
        build on its way out, and nothing about a restore says the
        tarball is still staged or that a worker will pick the build up
        again; reviving the row to ``pending`` would put it back in
        front of the stranded-build sweep with no queue job behind it.

        Restoring an already-live row is a no-op that returns it, so a
        client retrying a restore it never saw the response to gets the
        same answer rather than a spurious refusal.

        Returns
        -------
        Build or None
            The live build, or ``None`` when the row has been purged or
            no longer exists.
        """
        row = await self._load_locked(build_id)
        if row is None or row.date_purged is not None:
            return None
        if row.date_deleted is not None:
            row.date_deleted = None
            await self._session.flush()
            await self._session.refresh(row)
        return Build.model_validate(row)

    async def list_all_by_project_ids(
        self, project_ids: list[int]
    ) -> list[Build]:
        """List every non-deleted build across the given projects.

        Single-query batch over multiple projects, ordered by
        ``(project_id, id)`` for stable iteration. Used by the
        ``lifecycle_eval`` per-org worker to load every project's
        builds in one round-trip rather than N. Passing an empty
        ``project_ids`` returns ``[]`` without hitting the database.
        """
        if not project_ids:
            return []
        result = await self._session.execute(
            select(SqlBuild)
            .where(
                SqlBuild.project_id.in_(project_ids),
                SqlBuild.date_deleted.is_(None),
            )
            .order_by(SqlBuild.project_id, SqlBuild.id)
        )
        return [Build.model_validate(row) for row in result.scalars().all()]

    async def list_pending_older_than(
        self,
        *,
        project_id: int,
        git_ref: str,
        uploader: str,
        older_than: datetime,
    ) -> list[Build]:
        """Return stale ``pending`` builds matching the given filters.

        Filters by ``(project_id, git_ref, uploader)`` and returns rows
        whose ``date_created`` is strictly before ``older_than``. The
        keeper-sync engine uses this to find placeholder builds left
        behind by a run that crashed between placeholder creation and
        finalize, so they can be transitioned to ``failed`` before a
        retry creates a fresh placeholder. Soft-deleted rows are
        excluded.
        """
        result = await self._session.execute(
            select(SqlBuild).where(
                SqlBuild.project_id == project_id,
                SqlBuild.git_ref == git_ref,
                SqlBuild.uploader == uploader,
                SqlBuild.status == BuildStatus.pending,
                SqlBuild.date_created < older_than,
                SqlBuild.date_deleted.is_(None),
            )
        )
        return [Build.model_validate(row) for row in result.scalars().all()]

    async def get_completed_by_content_hash(
        self, *, project_id: int, content_hash: str
    ) -> Build | None:
        """Return the oldest non-deleted ``completed`` build with this hash.

        Used by the keeper-sync engine for dual-upload convergence:
        when an inbound LTD build's content hash matches a build that
        already exists in Docverse for the same project, the sync links
        its state row to that build instead of re-copying the same
        content into a fresh row.

        The match reaches across producers because both write the same
        server-computed manifest hash (see
        :mod:`docverse_server.domain.content_hash`): keeper-sync's
        copier as it copies, and the build-processing worker as it
        extracts a client-uploaded tarball. A build that arrived by
        direct Docverse upload is therefore a real candidate here.
        Until the worker computed that hash (DM-55762) such rows held
        the client's gzipped-tarball digest instead, so in practice
        only copier-produced builds could ever match.

        Restricting to ``completed`` is what makes the comparison
        sound rather than merely tidy: a row carries its true content
        identity only once the worker stamps it at completion, and
        before that it holds the placeholder or the deprecated
        transport digest. Soft-deleted rows are excluded as well, so
        the row linked to is canonical and stable.
        """
        result = await self._session.execute(
            select(SqlBuild)
            .where(
                SqlBuild.project_id == project_id,
                SqlBuild.content_hash == content_hash,
                SqlBuild.status == BuildStatus.completed,
                SqlBuild.date_deleted.is_(None),
            )
            .order_by(SqlBuild.date_created.asc(), SqlBuild.id.asc())
            .limit(1)
        )
        row = result.scalar_one_or_none()
        if row is None:
            return None
        return Build.model_validate(row)

    async def get_latest_build_id_for_ref(
        self, *, project_id: int, git_ref: str, alternate_name: str | None
    ) -> int | None:
        """Return the max live build id in one supersession scope.

        The scope is ``(project_id, git_ref, alternate_name)``. Used by
        the ``build_processing`` stale-build guard: a job whose build id
        is less than the latest live id in its own scope has been
        superseded and must skip its expensive work. Soft-deleted rows
        are excluded, so "latest" means the latest build that can still
        be published.

        ``alternate_name`` is matched null-safely (``IS NOT DISTINCT
        FROM``): a build with no alternate name is compared only with
        other builds with no alternate name, and a build with alternate
        name ``X`` only with other builds named ``X``. One ref can carry
        several deployment variants — rsp.lsst.io publishes one edition
        per environment from ``main`` — and each variant is tracked by
        its own ``git_ref`` or ``alternate_git_ref`` edition, so a newer
        build of one variant must not retire a build of another. Matching
        on the ref alone did exactly that: parallel uploads of eight
        variants left six ``superseded`` and never published.

        Version-tracking editions (``semver_*``, ``eups_*``,
        ``lsst_doc``) still match a build on its git ref alone, so builds
        of one release tag under different alternate names can reach the
        same such edition; as equal versions are accepted, the last build
        to take the ``EDITION_UPDATE`` lock wins it.

        Counting deleted rows (the original f9ab830 rule) was meant to
        stop a deletion mid-processing from making a superseded build
        look current, but it stranded the ref instead: deleting a newer
        build that had never been processed left the older one skipping
        against a tombstone, with no live build for the ref at all and
        nothing left to publish it (#575). A deleted build's own job is
        stopped at its source instead: ``build_processing``'s
        deleted-self guard (PRD #577) reads ``date_deleted`` before
        asking for the latest id and cancels the build rather than
        running it, so nothing processes "against" a deletion and this
        lookup has no reason to keep counting tombstones.
        """
        result = await self._session.execute(
            select(func.max(SqlBuild.id)).where(
                SqlBuild.project_id == project_id,
                SqlBuild.git_ref == git_ref,
                SqlBuild.alternate_name.is_not_distinct_from(alternate_name),
                SqlBuild.date_deleted.is_(None),
            )
        )
        return result.scalar_one_or_none()

    async def get_latest_completed_for_ref(
        self, *, project_id: int, git_ref: str
    ) -> Build | None:
        """Return the newest build a ``git_ref`` edition could serve now.

        The default-branch convergence (PRD #721) uses this to repoint
        ``__main`` the moment its tracked ref is rewritten, rather than
        leaving it on the old branch's content until the next push.
        That makes the candidate set narrower than
        :meth:`get_latest_build_id_for_ref`'s, which answers the
        supersession question and so counts a build still in flight:

        - Only ``completed`` builds, since nothing else has content in
          the object store an edition could point at.
        - Only builds with no ``alternate_name``, since a plain
          ``git_ref`` edition never matches a deployment-scoped build
          (``EditionStore._edition_matches``).
        - Soft-deleted rows excluded, as there.

        "Newest" is by ``date_created`` (then ``id``), the column the
        stale-build guard in
        :meth:`~docverse_server.storage.edition_store.EditionStore.set_current_build`
        compares, rather than by ``id``: keeper-sync re-stamps an
        imported build's ``date_created`` from LTD, so insertion order
        is not date order on a migrated project.
        """
        result = await self._session.execute(
            select(SqlBuild)
            .where(
                SqlBuild.project_id == project_id,
                SqlBuild.git_ref == git_ref,
                SqlBuild.alternate_name.is_(None),
                SqlBuild.status == BuildStatus.completed,
                SqlBuild.date_deleted.is_(None),
            )
            .order_by(SqlBuild.date_created.desc(), SqlBuild.id.desc())
            .limit(1)
        )
        row = result.scalar_one_or_none()
        if row is None:
            return None
        return Build.model_validate(row)

    async def list_by_project(
        self,
        project_id: int,
        *,
        cursor: BuildDateCreatedCursor | None = None,
        limit: int,
        status: BuildStatus | None = None,
    ) -> CountedPaginatedList[Build, BuildDateCreatedCursor]:
        """List non-deleted builds for a project with pagination."""
        stmt = select(SqlBuild).where(
            SqlBuild.project_id == project_id,
            SqlBuild.date_deleted.is_(None),
        )
        if status is not None:
            stmt = stmt.where(SqlBuild.status == status)
        runner = CountedPaginatedQueryRunner(
            entry_type=Build, cursor_type=BuildDateCreatedCursor
        )
        return await runner.query_object(
            self._session, stmt, cursor=cursor, limit=limit
        )

    @overload
    async def transition_status(
        self,
        *,
        build_id: int,
        new_status: BuildStatus,
        content_hash: str | None = None,
        only_from: None = None,
        org_slug: str | None = None,
        project_slug: str | None = None,
        edition_slug: str | None = None,
    ) -> Build: ...

    @overload
    async def transition_status(
        self,
        *,
        build_id: int,
        new_status: BuildStatus,
        content_hash: str | None = None,
        only_from: frozenset[BuildStatus],
        org_slug: str | None = None,
        project_slug: str | None = None,
        edition_slug: str | None = None,
    ) -> Build | None: ...

    async def transition_status(
        self,
        *,
        build_id: int,
        new_status: BuildStatus,
        content_hash: str | None = None,
        only_from: frozenset[BuildStatus] | None = None,
        org_slug: str | None = None,
        project_slug: str | None = None,
        edition_slug: str | None = None,
    ) -> Build | None:
        """Transition a build to a new status.

        Validates the transition is allowed. Sets ``date_uploaded`` on
        transition to ``processing`` and ``date_completed`` on entry to
        any terminal status — ``completed``, ``failed``, ``superseded``
        or ``cancelled``. The two never-published terminals are stamped
        for the same reason the other two are: the row is finished with,
        and a reader asking "when did a worker stop holding this?" needs
        an answer whether or not the build was published.

        ``content_hash`` is the server-computed content identity (see
        :mod:`docverse_server.domain.content_hash`) and may only
        accompany the transition to ``completed``: that is the first
        moment the content is both fully known and final. Writing it
        here rather than in a follow-up update means a row can never be
        observed as ``completed`` while still holding the pending
        hash — the client's transport digest, or the placeholder — which
        is what makes the content-hash lookup in
        :meth:`get_completed_by_content_hash` trustworthy. Omit it to
        leave whatever hash the row already carries in place, as
        keeper-sync does after its copier has written one.

        ``org_slug`` / ``project_slug`` / ``edition_slug`` are optional
        API-facing identifiers carried into :class:`InvalidBuildStateError`
        so a Sentry triager sees slugs rather than internal row ids.

        ``only_from`` turns the transition into a best-effort one: the
        locked read this method already takes decides whether the write
        happens at all, and a row outside the set — or gone — is left as
        it stands and reported with ``None`` rather than an exception.
        That is what the service's retirement helpers
        (:meth:`~docverse_server.services.build.BuildService.cancel_if_unfinished`
        and its siblings) need, and doing it here rather than in a
        caller's own pre-read is the difference between one
        ``SELECT ... FOR UPDATE`` on the row and two: the decision and
        the write are the same statement pair, so the lock is held for
        the shortest window that still makes them atomic. Omit it for
        the strict paths, which want :exc:`InvalidBuildStateError` and a
        Sentry event when the row is not where they think it is.

        Returns
        -------
        Build or None
            The transitioned build. ``None`` only when ``only_from`` was
            given and the row was outside it, or had vanished.

        Raises
        ------
        InvalidBuildStateError
            If the transition is not valid; or, when ``only_from`` is
            not given, if the build is not found. ``only_from`` only
            turns the not-found and outside-the-set cases into a
            ``None`` — a row inside the set whose edge to
            ``new_status`` is missing still raises, which is what
            ``supersede_if_unfinished`` relies on for
            ``pending -> superseded``.
        ValueError
            If ``content_hash`` is passed with a target other than
            ``completed``.
        """
        # Caller misuse rather than a state problem, so it is checked
        # before any row is read and does not raise the Slack-routed
        # InvalidBuildStateError: no operator action can fix it.
        if content_hash is not None and new_status != BuildStatus.completed:
            msg = (
                f"content_hash may only be written on the transition to "
                f"{BuildStatus.completed.value!r}, not "
                f"{new_status.value!r}"
            )
            raise ValueError(msg)

        # Locked read: the transition check below and the write that
        # follows it have to be one atomic step, or two transactions
        # racing to a terminal status can both pass the check and then
        # overwrite each other. See :meth:`_load_locked`.
        row = await self._load_locked(build_id)
        if row is None:
            if only_from is not None:
                self._logger.info(
                    "Build row is gone; leaving its transition unwritten",
                    build_id=build_id,
                    target_status=new_status.value,
                )
                return None
            raise InvalidBuildStateError(
                target_state=new_status.value,
                org_slug=org_slug,
                project_slug=project_slug,
                edition_slug=edition_slug,
                message=f"Build id={build_id} not found",
            )

        current = BuildStatus(row.status)
        build_public_id = serialize_base32_id(row.public_id)
        if only_from is not None and current not in only_from:
            self._logger.info(
                "Build is outside this transition's starting statuses; "
                "leaving its status as it stands",
                build_id=build_id,
                build=build_public_id,
                status=current.value,
                target_status=new_status.value,
            )
            return None
        allowed = _VALID_TRANSITIONS.get(current, set())
        if new_status not in allowed:
            raise InvalidBuildStateError(
                current_state=current.value,
                target_state=new_status.value,
                build_public_id=build_public_id,
                org_slug=org_slug,
                project_slug=project_slug,
                edition_slug=edition_slug,
            )

        row.status = new_status
        now = datetime.now(tz=UTC)

        if new_status == BuildStatus.processing:
            row.date_uploaded = now
        elif new_status.is_terminal:
            row.date_completed = now

        if content_hash is not None:
            row.content_hash = content_hash

        # No ``refresh`` afterwards: ``_load_locked`` asked for the
        # row's values outright, every column written above was written
        # from Python, and nothing on ``builds`` has a server-side
        # ``onupdate``, so a re-read would return exactly what is
        # already loaded — a third statement inside the row lock for no
        # new information.
        await self._session.flush()
        return Build.model_validate(row)

    async def fail_stranded_processing(
        self, *, idle_after: timedelta
    ) -> list[Build]:
        """Fail ``processing`` builds no live queue job is working on.

        ``processing`` is supposed to mean "a worker is on it". A row
        left in that status with no ``queued`` or ``in_progress``
        ``queue_jobs`` row naming it has lost its worker and will never
        move on its own, so the ``build_processing`` reaper retires it
        here. Selects rows that are ``processing``, not soft-deleted,
        and whose ``date_uploaded`` is strictly before
        ``now - idle_after``, then transitions each to ``failed`` —
        which stamps ``date_completed`` like any other terminal entry.

        Always ``failed``, never ``superseded``: the sweep deliberately
        does not read ``queue_jobs.progress`` to reconstruct why the
        build stopped. A row it can see is one today's code stranded
        without recording an outcome, and guessing at intent from a job
        that may not even exist any more would make the status less
        trustworthy, not more. Operators re-upload; the reaper only
        clears the false "in flight" reading.

        The liveness test is deliberately not scoped to
        ``kind='build_processing'``: any live job naming the build is
        reason enough to leave it alone.

        Parameters
        ----------
        idle_after
            How long a build may sit ``processing`` before the sweep
            claims it. The cutoff is ``now - idle_after``, with ``now``
            read from the database via ``func.now()`` rather than the
            worker's clock — the three queue-job sweeps this one shares
            a transaction with derive their cutoffs the same way, so
            using one clock for all four keeps them from disagreeing at
            the boundary under skew. Rows uploaded at or after the
            cutoff are still within the reaper's patience window and are
            left alone, as are rows with no ``date_uploaded`` at all
            (the ``NULL`` comparison is never true).

        A row whose status changes between the candidate select and its
        transition — a DELETE-cancel committing in that window, say — is
        skipped rather than allowed to raise. The sweep shares the
        reaper's first transaction with the silent and orphan queue-job
        sweeps, so an :exc:`InvalidBuildStateError` escaping here would
        roll all three back and fail the whole tick over one build that
        somebody else had already retired. The skip is the right answer
        on its own terms too: the row is no longer stranded.

        Returns
        -------
        list of Build
            The builds this sweep transitioned to ``failed``, in id
            order. Empty when nothing was stranded.
        """
        now = (await self._session.execute(select(func.now()))).scalar_one()
        cutoff = now - idle_after
        live_job = select(SqlQueueJob.id).where(
            SqlQueueJob.build_id == SqlBuild.id,
            SqlQueueJob.status.in_(
                (JobStatus.queued.value, JobStatus.in_progress.value)
            ),
        )
        result = await self._session.execute(
            select(SqlBuild.id)
            .where(
                SqlBuild.status == BuildStatus.processing,
                SqlBuild.date_deleted.is_(None),
                SqlBuild.date_uploaded < cutoff,
                ~live_job.exists(),
            )
            .order_by(SqlBuild.id)
        )
        failed: list[Build] = []
        for build_id in result.scalars().all():
            try:
                failed.append(
                    await self.transition_status(
                        build_id=build_id, new_status=BuildStatus.failed
                    )
                )
            except InvalidBuildStateError:
                self._logger.info(
                    "Stranded build changed status during the sweep; "
                    "leaving it alone",
                    build_id=build_id,
                )
        return failed

    async def update_inventory(
        self,
        *,
        build_id: int,
        object_count: int,
        total_size_bytes: int,
        org_slug: str | None = None,
        project_slug: str | None = None,
        edition_slug: str | None = None,
    ) -> Build:
        """Update the inventory counts for a build."""
        result = await self._session.execute(
            select(SqlBuild).where(SqlBuild.id == build_id)
        )
        row = result.scalar_one_or_none()
        if row is None:
            raise InvalidBuildStateError(
                org_slug=org_slug,
                project_slug=project_slug,
                edition_slug=edition_slug,
                message=f"Build id={build_id} not found",
            )
        row.object_count = object_count
        row.total_size_bytes = total_size_bytes
        await self._session.flush()
        await self._session.refresh(row)
        return Build.model_validate(row)

    async def correct_inventory(
        self,
        *,
        build_id: int,
        object_count: int,
        total_size_bytes: int,
    ) -> Build:
        """Replace a completed build's inventory with measured counts.

        The excluded-path scrub's inventory correction: once it has
        deleted a live build's cache objects, the build's
        ``object_count`` and ``total_size_bytes`` must stop counting
        them, or the inventory census goes on reporting bytes the store
        no longer holds. The scrub passes what its listing of the
        build's prefix held less what it deleted, so the write is
        absolute rather than a decrement: objects an earlier, interrupted
        scrub deleted without recording are no longer listed and so come
        off too, and a counter that was never recorded (``NULL``) gets
        the measured value. Unlike :meth:`update_inventory`, which writes
        the counts a fresh build was unpacked with, this corrects the
        counts of a build that is already serving, so it is refused for
        any build that is not ``completed`` and live.

        ``content_hash`` is deliberately left alone: it records the
        build's identity as ingested, and keeper-sync's state
        short-circuit, not the hash, is what keeps a scrubbed build from
        being copied again.

        The row is read under ``SELECT ... FOR UPDATE``, so the status
        check and the write cannot straddle a concurrent soft delete.

        Parameters
        ----------
        build_id
            The build to correct.
        object_count
            Number of objects the build's prefix now holds.
        total_size_bytes
            Combined size of those objects.

        Returns
        -------
        Build
            The build with its corrected inventory.

        Raises
        ------
        InvalidBuildStateError
            If the build is not found, is not ``completed``, or is
            soft-deleted.
        """
        row = await self._load_locked(build_id)
        if row is None:
            raise InvalidBuildStateError(
                message=f"Build id={build_id} not found"
            )
        public_id = serialize_base32_id(row.public_id)
        if row.status != BuildStatus.completed:
            current = BuildStatus(row.status)
            raise InvalidBuildStateError(
                current_state=current.value,
                target_state=BuildStatus.completed.value,
                build_public_id=public_id,
                message=(
                    f"Cannot correct the inventory of build {public_id}: "
                    f"status is {current.value!r}, expected "
                    f"{BuildStatus.completed.value!r}"
                ),
            )
        if row.date_deleted is not None:
            raise InvalidBuildStateError(
                build_public_id=public_id,
                message=(
                    f"Cannot correct the inventory of build {public_id}: "
                    "it is deleted"
                ),
            )
        row.object_count = object_count
        row.total_size_bytes = total_size_bytes
        await self._session.flush()
        await self._session.refresh(row)
        return Build.model_validate(row)

    async def set_annotation(
        self, *, build_id: int, key: str, value: Any
    ) -> Build:
        """Set one key of a build's ``annotations``, keeping the others.

        The server's way of leaving a record on a build, such as the
        excluded-path scrub's
        :data:`~docverse_server.domain.excluded_path_scrub.SCRUBBED_ANNOTATION`
        stamp. The uploader's provenance keys stay as they are; a build
        with no annotations gets a mapping holding just ``key``, and an
        existing ``key`` is replaced.

        The merge is a read-modify-write, so the row is read under
        ``SELECT ... FOR UPDATE``: two writers stamping different keys
        at once each see the other's key rather than overwriting it.

        Parameters
        ----------
        build_id
            The build to annotate.
        key
            Annotation key to set.
        value
            JSON-serializable value for the key.

        Returns
        -------
        Build
            The build with its updated annotations.

        Raises
        ------
        InvalidBuildStateError
            If the build is not found.
        """
        row = await self._load_locked(build_id)
        if row is None:
            raise InvalidBuildStateError(
                message=f"Build id={build_id} not found"
            )
        row.annotations = {**(row.annotations or {}), key: value}
        await self._session.flush()
        await self._session.refresh(row)
        return Build.model_validate(row)

    async def update_content_hash(
        self,
        *,
        build_id: int,
        content_hash: str,
        org_slug: str | None = None,
        project_slug: str | None = None,
        edition_slug: str | None = None,
    ) -> Build:
        """Overwrite the content hash on a build row.

        Used by the keeper-sync engine: the synced build is created
        with a placeholder hash before the bucket-to-bucket copy runs,
        then this method writes the deterministic manifest hash the
        copier produces. The regular upload-signalling path never
        needs this — the client supplies the hash up front.

        Only permitted while the build is ``pending``; once it has
        moved to ``processing`` or beyond, the hash is part of the
        committed build identity and must not change.

        Raises
        ------
        InvalidBuildStateError
            If the build is not found or is not in ``pending`` status.
        """
        result = await self._session.execute(
            select(SqlBuild).where(SqlBuild.id == build_id)
        )
        row = result.scalar_one_or_none()
        if row is None:
            raise InvalidBuildStateError(
                org_slug=org_slug,
                project_slug=project_slug,
                edition_slug=edition_slug,
                message=f"Build id={build_id} not found",
            )
        if row.status != BuildStatus.pending:
            current = BuildStatus(row.status)
            raise InvalidBuildStateError(
                current_state=current.value,
                target_state=BuildStatus.pending.value,
                build_public_id=serialize_base32_id(row.public_id),
                org_slug=org_slug,
                project_slug=project_slug,
                edition_slug=edition_slug,
                message=(
                    f"Cannot update content hash on build "
                    f"{serialize_base32_id(row.public_id)}: "
                    f"status is {current.value!r}, expected "
                    f"{BuildStatus.pending.value!r}"
                ),
            )
        row.content_hash = content_hash
        await self._session.flush()
        await self._session.refresh(row)
        return Build.model_validate(row)

    async def set_sync_dates(
        self,
        build_id: int,
        *,
        date_created: datetime,
        date_completed: datetime,
    ) -> bool:
        """Stamp a build's clock with explicit values (PRD #706).

        Keeper-sync's way of making a synced build carry LTD's build
        date instead of the moment Docverse imported it: the
        ``date_created`` server default and the completion stamp
        :meth:`transition_status` writes both record the import. The
        values are written verbatim; deciding *which* value a build
        should carry is the caller's job.

        ``IS DISTINCT FROM`` in the ``WHERE`` makes the stamp a
        compare-and-set, like
        :meth:`~docverse_server.storage.edition_store.EditionStore.set_sync_dates`:
        a row that already carries both values matches nothing, so a
        steady-state sync visit writes no row version. Unlike the
        edition stamp, this one writes any value, later ones included;
        the caller's earlier-only rule for a build shared by several
        LTD builds is applied before the call.

        Parameters
        ----------
        build_id
            The build to stamp.
        date_created
            The value for ``date_created``; timezone-aware.
        date_completed
            The value for ``date_completed``; timezone-aware.

        Returns
        -------
        bool
            ``True`` if the row changed, ``False`` if it already
            carried both values or does not exist.
        """
        result = await self._session.execute(
            update(SqlBuild)
            .where(
                SqlBuild.id == build_id,
                or_(
                    SqlBuild.date_created.is_distinct_from(date_created),
                    SqlBuild.date_completed.is_distinct_from(date_completed),
                ),
            )
            .values(date_created=date_created, date_completed=date_completed)
            .returning(SqlBuild.id)
        )
        return result.scalar_one_or_none() is not None

    async def soft_delete(self, *, build_id: int) -> bool:
        """Soft-delete a build by setting date_deleted.

        Returns
        -------
        bool
            True if the build was soft-deleted, False if not found.
        """
        result = await self._session.execute(
            select(SqlBuild).where(
                SqlBuild.id == build_id,
                SqlBuild.date_deleted.is_(None),
            )
        )
        row = result.scalar_one_or_none()
        if row is None:
            return False
        row.date_deleted = func.now()
        await self._session.flush()
        return True

    async def list_scrub_candidates(self, *, project_id: int) -> list[Build]:
        """List the builds an excluded-path scrub of a project examines.

        A build qualifies when it is ``completed`` (anything earlier has
        no settled tree, anything else serves nothing), not soft-deleted
        (purgatory reclaims those whole), and not yet stamped with the
        :data:`~docverse_server.domain.excluded_path_scrub.SCRUBBED_ANNOTATION`
        annotation a real scrub leaves on each build it finishes, so a
        re-run after a partial failure only revisits the rest. A null
        ``annotations`` column (SQL or JSON ``null``) is unstamped.

        Parameters
        ----------
        project_id
            Project whose builds to list.

        Returns
        -------
        list of Build
            Eligible builds, oldest (lowest ``id``) first, so a scrub
            walks a project in the order its builds were created.
        """
        result = await self._session.execute(
            select(SqlBuild)
            .where(
                SqlBuild.project_id == project_id,
                SqlBuild.status == BuildStatus.completed,
                SqlBuild.date_deleted.is_(None),
                or_(
                    SqlBuild.annotations.is_(None),
                    ~SqlBuild.annotations.has_key(SCRUBBED_ANNOTATION),
                ),
            )
            .order_by(SqlBuild.id)
        )
        return [Build.model_validate(row) for row in result.scalars().all()]

    async def list_purgeable(
        self, *, org_id: int, cutoff: datetime, limit: int
    ) -> list[Build]:
        """List an organization's builds whose objects are reclaimable.

        The ``purgatory_cleanup`` sweep's work list. A build qualifies
        when it is soft-deleted (``date_deleted IS NOT NULL``), has not
        been reclaimed yet (``date_purged IS NULL``), and was deleted
        strictly before ``cutoff`` — which the caller computes as
        ``now - org.purgatory_retention``, so a build deleted exactly at
        the boundary is still inside the window the restore endpoint
        promises. Exactly the predicate ``idx_builds_purgatory`` is
        partial on, plus the org scope.

        Soft-deleted *projects* are deliberately not filtered out. The
        project soft-delete cascade stamps ``date_deleted`` on every one
        of the project's builds, and those rows are precisely how a
        deleted project's storage ages into purgatory instead of staying
        pinned to the store forever. The org join reaches them the same
        way it reaches a live project's builds.

        Ordered by ``date_deleted`` ascending — oldest deletion first —
        so a capped tick reclaims the bytes that have been waiting
        longest and the next tick resumes where this one stopped. The
        ``id`` tiebreak keeps rows the project cascade deleted in one
        transaction (and so sharing a timestamp to the microsecond) in a
        stable order across ticks, which is what makes "the cap took the
        first N" mean the same thing twice.

        Parameters
        ----------
        org_id
            Organization whose builds to consider. The sweep runs one
            job per org and retention is an org-level setting, so a work
            list never spans orgs.
        cutoff
            Deletion instant before which a build is out of retention.
        limit
            Maximum rows to return: the per-job cap.

        Returns
        -------
        list of Build
            Eligible builds, oldest ``date_deleted`` first.
        """
        result = await self._session.execute(
            select(SqlBuild)
            .join(SqlProject, SqlProject.id == SqlBuild.project_id)
            .where(
                SqlProject.org_id == org_id,
                SqlBuild.date_deleted.is_not(None),
                SqlBuild.date_purged.is_(None),
                SqlBuild.date_deleted < cutoff,
            )
            .order_by(SqlBuild.date_deleted, SqlBuild.id)
            .limit(limit)
        )
        return [Build.model_validate(row) for row in result.scalars().all()]

    async def mark_purged(self, *, build_id: int) -> int | None:
        """Record that a build's object-store content has been reclaimed.

        The write that closes one build's purge, run in its own short
        transaction after :meth:`ObjectStore.delete_prefix` and the
        tarball delete have both returned. Nothing else on the row
        moves: status, ``date_deleted`` and the build's
        ``edition_build_history`` entries all stay as they were, so an
        operator can still see what the build was and when it was
        deleted.

        Conditional on the row still being deleted and unstamped, in the
        same statement that does the update rather than in a read the
        caller made earlier. The window that matters is the one between
        planning and the stamp: a restore committing in it clears
        ``date_deleted`` on a build whose objects this job has already
        removed. Losing that race must be visible, so this reports zero
        rows rather than stamping ``date_purged`` on a live build — the
        worker turns the ``None`` into an error-level log naming the
        build, because the row is now live with nothing behind it.
        :meth:`restore` carries the mirror of this guard, which is what
        makes the pair resolve one way or the other rather than both.

        Refusing an already-stamped row keeps the recorded instant the
        one at which the content actually went, rather than letting a
        second pass walk the audit trail forward.

        Returns
        -------
        int or None
            The build's internal id when this call stamped it, or
            ``None`` when the row was restored, already stamped, or gone
            — in every case, when this call did not do the stamping.
        """
        result = await self._session.execute(
            update(SqlBuild)
            .where(
                SqlBuild.id == build_id,
                SqlBuild.date_deleted.is_not(None),
                SqlBuild.date_purged.is_(None),
            )
            .values(date_purged=func.now())
            .returning(SqlBuild.id)
        )
        return result.scalar_one_or_none()

    async def list_org_ids_with_purgeable_builds(
        self, *, now: datetime
    ) -> set[int]:
        """Return every ``org_id`` holding a build past its retention.

        The ``purgatory_cleanup`` dispatcher's pre-flight: it creates
        one per-org job for each id in this set and nothing for the
        rest, so an org whose deleted builds are all still inside its
        window — or already reclaimed — costs no ``queue_jobs`` row, no
        mutex slot, and no operator attention.

        The cutoff is computed per row rather than once for the whole
        query, because ``purgatory_retention`` lives on
        ``organizations``: the same deletion instant can be expired for
        an org running a one-day window and well inside the promise for
        one running ninety. Asking the database to add each org's own
        retention to each build's ``date_deleted`` is what keeps this
        answer identical to the one
        :meth:`list_purgeable` will give the per-org job when it runs
        with that org's cutoff.

        Parameters
        ----------
        now
            The instant to judge retention against, passed in rather
            than read from the database so the dispatcher's whole tick
            — this pre-flight and the per-org cutoffs it hands the jobs
            — shares one clock.

        Returns
        -------
        set of int
            Organization ids with at least one eligible build.
        """
        purgeable_at = SqlBuild.date_deleted + func.make_interval(
            0,
            0,
            0,
            0,
            0,
            0,
            SqlOrganization.purgatory_retention,
            type_=Interval,
        )
        result = await self._session.execute(
            select(SqlProject.org_id)
            .select_from(SqlBuild)
            .join(SqlProject, SqlProject.id == SqlBuild.project_id)
            .join(SqlOrganization, SqlOrganization.id == SqlProject.org_id)
            .where(
                SqlBuild.date_deleted.is_not(None),
                SqlBuild.date_purged.is_(None),
                purgeable_at < now,
            )
            .distinct()
        )
        return set(result.scalars().all())

    async def soft_delete_all_by_project(
        self, *, project_id: int
    ) -> list[int]:
        """Soft-delete every live build of a project, retiring them.

        The bulk arm of :meth:`soft_delete`, called by
        :meth:`docverse_server.storage.project_store.ProjectStore.soft_delete`
        so a deleted project's build content ages into purgatory instead
        of being pinned to the store forever.

        Keeps the "deleted implies finished" pairing
        :meth:`docverse_server.services.build.BuildService.soft_delete_by_id`
        owns for a single build: the ``pending`` and ``processing`` rows
        are cancelled — stamping ``date_completed`` exactly as
        :meth:`transition_status` does on entry to a terminal status —
        before the same call stamps ``date_deleted`` on every live row,
        so no reader ever sees a deleted build still claiming a worker
        is on it. A build that already reached ``completed``, ``failed``
        or ``superseded`` keeps the status it earned.

        Two statements rather than one so the cancel is scoped to the
        unfinished rows while the delete covers all of them; both run in
        the caller's transaction, so ``func.now()`` is the same instant
        on every row it touches and on the project row the caller is
        stamping. A build already soft-deleted by hand is excluded by
        the ``date_deleted IS NULL`` predicate and keeps its earlier
        timestamp, which is what lets the tombstone revive tell a
        cascade sibling from an individually deleted row.

        Returns
        -------
        list of int
            The internal ids of the builds this call soft-deleted, in no
            particular order. Empty when the project had no live builds.
        """
        await self._session.execute(
            update(SqlBuild)
            .where(
                SqlBuild.project_id == project_id,
                SqlBuild.date_deleted.is_(None),
                SqlBuild.status.in_(UNFINISHED_STATUSES),
            )
            .values(
                status=BuildStatus.cancelled,
                date_completed=func.now(),
            )
        )
        result = await self._session.execute(
            update(SqlBuild)
            .where(
                SqlBuild.project_id == project_id,
                SqlBuild.date_deleted.is_(None),
            )
            .values(date_deleted=func.now())
            .returning(SqlBuild.id)
        )
        return [row[0] for row in result.all()]
