"""Database operations for the projects table."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any

import structlog
from safir.database import (
    CountedPaginatedList,
    CountedPaginatedQueryRunner,
    PaginationCursor,
)
from sqlalchemy import (
    REAL,
    ColumnElement,
    Numeric,
    Row,
    cast,
    extract,
    or_,
    select,
    update,
)
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import expression, func

from docverse.models import ProjectCreate, ProjectUpdate
from docverse_server.dbschema.keeper_sync_state import SqlKeeperSyncState
from docverse_server.dbschema.project import SqlProject
from docverse_server.domain.project import Project, ProjectListingWatermark
from docverse_server.storage._public_id import (
    insert_with_time_ordered_public_id,
)
from docverse_server.storage.build_store import BuildStore
from docverse_server.storage.edition_store import EditionStore
from docverse_server.storage.keeper_sync import ResourceType, TombstoneReason
from docverse_server.storage.pagination import ProjectSearchCursor

_TRGM_SIMILARITY_THRESHOLD = 0.1
"""Minimum trigram similarity score for fuzzy search results."""

_MICROSECONDS_PER_SECOND = 1_000_000
"""Scale factor turning ``extract(epoch ...)`` seconds into microseconds.

``timestamptz`` stores microseconds, so this is the largest factor that
still renders every stored clock as an exact integer.
"""


class ProjectStore:
    """Direct database operations for projects."""

    def __init__(
        self,
        session: AsyncSession,
        logger: structlog.stdlib.BoundLogger,
    ) -> None:
        self._session = session
        self._logger = logger
        # Owned rather than injected so every existing construction site
        # — the factory, the workers, the tests — keeps working while
        # :meth:`soft_delete` still cascades through the edition and
        # build chokepoints instead of writing their tables itself. Both
        # share this store's session, so the cascade stays one
        # transaction; neither imports this module, so there is no cycle.
        self._edition_store = EditionStore(session=session, logger=logger)
        self._build_store = BuildStore(session=session, logger=logger)

    async def create(
        self,
        *,
        org_id: int,
        data: ProjectCreate,
        github_owner: str | None = None,
        github_repo: str | None = None,
    ) -> Project:
        """Insert a new project row.

        ``github_owner`` and ``github_repo`` are passed in by the caller
        (``ProjectService``) after resolving the ``github`` sub-object
        from the request payload. The validator guarantees a
        GitHub-bound project sends no ``source_url``, so the column is
        persisted NULL for those rows.

        The ``public_id`` is a time-ordered Crockford Base32 resource ID
        minted at insert time and re-minted on the (rare)
        same-millisecond collision. Unlike a build's, it is embedded in
        no object-store key, so nothing else has to be recomputed per
        attempt.
        """
        lifecycle_rules = None
        if data.lifecycle_rules is not None:
            lifecycle_rules = data.lifecycle_rules.model_dump(mode="json")

        def _make_row(public_id: int) -> SqlProject:
            return SqlProject(
                public_id=public_id,
                slug=data.slug,
                title=data.title,
                org_id=org_id,
                source_url=data.source_url,
                github_owner=github_owner,
                github_repo=github_repo,
                lifecycle_rules=lifecycle_rules,
            )

        row = await insert_with_time_ordered_public_id(
            self._session, _make_row
        )
        await self._session.refresh(row)
        return Project.model_validate(row)

    async def get_by_id(self, project_id: int) -> Project | None:
        """Fetch a project by internal ID."""
        result = await self._session.execute(
            select(SqlProject).where(
                SqlProject.id == project_id,
                SqlProject.date_deleted.is_(None),
            )
        )
        row = result.scalar_one_or_none()
        if row is None:
            return None
        return Project.model_validate(row)

    async def get_by_slug(
        self, *, org_id: int, slug: str, include_deleted: bool = False
    ) -> Project | None:
        """Fetch a project by org_id and slug.

        Parameters
        ----------
        include_deleted
            When ``True``, a soft-deleted project resolves instead of
            reading as missing. The lookup stays unambiguous because
            ``uq_projects_org_slug`` ignores ``date_deleted``: a slug is
            never reused once its project is gone, so widening the
            filter can only ever surface the one row that already owned
            the slug.
        """
        stmt = select(SqlProject).where(
            SqlProject.org_id == org_id,
            SqlProject.slug == slug,
        )
        if not include_deleted:
            stmt = stmt.where(SqlProject.date_deleted.is_(None))
        result = await self._session.execute(stmt)
        row = result.scalar_one_or_none()
        if row is None:
            return None
        return Project.model_validate(row)

    async def list_by_ids(self, project_ids: list[int]) -> list[Project]:
        """Return non-deleted projects with ids in ``project_ids``.

        Used by callers that already have a small set of project ids
        (e.g. a paginated keeper-sync state-row window) and want to
        resolve them to projects in a single round-trip instead of N
        per-id ``get_by_id`` calls. Passing an empty list returns
        ``[]`` without hitting the database.
        """
        if not project_ids:
            return []
        result = await self._session.execute(
            select(SqlProject).where(
                SqlProject.id.in_(project_ids),
                SqlProject.date_deleted.is_(None),
            )
        )
        return [Project.model_validate(row) for row in result.scalars().all()]

    async def list_slugs_by_ids(
        self, project_ids: list[int]
    ) -> dict[int, str]:
        """Map project ids to slugs, deleted projects included.

        The labelling counterpart to :meth:`list_by_ids`. Callers that
        act on a project want the live row and nothing else; callers
        that only need to *name* one — the ``purgatory_cleanup`` sweep
        tagging each reap with the build's project slug — need the name
        whether or not the project still exists. The project soft-delete
        cascade is what carries a build into purgatory in the first
        place, so filtering deleted projects out here would blank the
        label on the sweep's most common reap.

        Passing an empty list returns ``{}`` without hitting the
        database, which is the ordinary case: most ticks purge nothing.

        Parameters
        ----------
        project_ids
            Internal ids to resolve. Ids with no row are simply absent
            from the result rather than raising.

        Returns
        -------
        dict
            Slug by project id, for every id that matched a row.
        """
        if not project_ids:
            return {}
        result = await self._session.execute(
            select(SqlProject.id, SqlProject.slug).where(
                SqlProject.id.in_(project_ids)
            )
        )
        return {row.id: row.slug for row in result}

    async def list_org_ids_with_lifecycle_rules(self) -> set[int]:
        """Return every ``org_id`` that owns a project with lifecycle rules.

        The ``lifecycle_eval_dispatcher`` pre-flight uses the union of
        this set with orgs whose own ``lifecycle_rules`` column is
        non-null to decide which orgs are in-scope for the tick.
        Soft-deleted projects are excluded so an org whose only
        rule-bearing project has been deleted is correctly classified
        as "no rules anywhere" — otherwise the dispatcher would burn a
        queue slot on a per-org pass that the evaluator would short-
        circuit anyway.
        """
        stmt = select(SqlProject.org_id).where(
            SqlProject.lifecycle_rules.is_not(None),
            SqlProject.date_deleted.is_(None),
        )
        result = await self._session.execute(stmt)
        return set(result.scalars().all())

    async def list_org_ids_with_github_bound_projects(self) -> set[int]:
        """Return every ``org_id`` that owns a GitHub-bound project.

        The ``git_ref_audit_discovery`` pre-flight uses this set
        directly: an org is in-scope iff it owns at least one
        non-deleted project whose ``github_owner`` and ``github_repo``
        are both populated. Orgs whose every project points at a
        non-GitHub ``source_url`` get no audit job at all — the audit
        has nothing to do for them and a queued no-op would only
        muddy operator queue-inspection.
        """
        stmt = select(SqlProject.org_id).where(
            SqlProject.github_owner.is_not(None),
            SqlProject.github_repo.is_not(None),
            SqlProject.date_deleted.is_(None),
        )
        result = await self._session.execute(stmt)
        return set(result.scalars().all())

    async def list_github_bound_by_org(self, org_id: int) -> list[Project]:
        """List every non-deleted GitHub-bound project for an organization.

        Used by the ``git_ref_audit`` per-org worker to find every
        project whose ``(github_owner, github_repo)`` is populated, so
        the per-project audit pass can resolve the binding and fetch
        the live ref set. Non-GitHub projects (``source_url`` pointing
        at GitLab / Codeberg / on-prem, or no source URL at all) are
        excluded — the ``ref_deleted`` rule does not apply to them
        and including them would generate spurious skip-logged lines
        in the per-org pass. Ordered by slug ascending for stable
        iteration and operator-readable logs.
        """
        result = await self._session.execute(
            select(SqlProject)
            .where(
                SqlProject.org_id == org_id,
                SqlProject.github_owner.is_not(None),
                SqlProject.github_repo.is_not(None),
                SqlProject.date_deleted.is_(None),
            )
            .order_by(SqlProject.slug.asc())
        )
        return [Project.model_validate(row) for row in result.scalars().all()]

    async def list_all_by_org(self, org_id: int) -> list[Project]:
        """List every non-deleted project for an organization.

        Used by bulk operations (e.g. org-wide dashboard rebuild) where
        every project is processed in a single request and pagination
        would only complicate the caller. Ordered by slug ascending for
        stable iteration.
        """
        result = await self._session.execute(
            select(SqlProject)
            .where(
                SqlProject.org_id == org_id,
                SqlProject.date_deleted.is_(None),
            )
            .order_by(SqlProject.slug.asc())
        )
        return [Project.model_validate(row) for row in result.scalars().all()]

    async def list_by_org(
        self,
        org_id: int,
        *,
        cursor_type: type[PaginationCursor[Project]],
        cursor: PaginationCursor[Project] | None = None,
        limit: int,
        updated_since: datetime | None = None,
        include_deleted: bool = False,
    ) -> CountedPaginatedList[Project, PaginationCursor[Project]]:
        """List an organization's projects with pagination.

        Parameters
        ----------
        updated_since
            When given, keep only projects whose ``date_updated`` is at
            or after this timezone-aware instant. The comparison is
            inclusive so a poller can hand back the newest timestamp it
            saw and be certain it skips nothing written in that same
            microsecond; the cost is re-seeing the boundary row.
        include_deleted
            When ``True``, soft-deleted projects are listed alongside
            live ones and counted in the total. A poller that mirrors
            the listing needs the deletion to show up as a row it can
            act on, not as a project that silently stops appearing.
        """
        stmt = select(SqlProject).where(SqlProject.org_id == org_id)
        if not include_deleted:
            stmt = stmt.where(SqlProject.date_deleted.is_(None))
        if updated_since is not None:
            stmt = stmt.where(SqlProject.date_updated >= updated_since)
        runner = CountedPaginatedQueryRunner(
            entry_type=Project, cursor_type=cursor_type
        )
        return await runner.query_object(
            self._session, stmt, cursor=cursor, limit=limit
        )

    async def get_org_watermark(self, org_id: int) -> ProjectListingWatermark:
        """Return the conditional-GET aggregate over an org's projects.

        This is the moving part of the ``ETag`` for
        ``GET /orgs/{org}/projects``. Soft-deleted projects count in
        both aggregates: a delete is the one mutation whose row leaves
        the default listing, so a watermark that skipped deleted rows
        would stand still through exactly the change a poller most
        needs to notice.

        Two aggregates rather than one maximum, because the maximum is
        not monotonic. Every mutation stamps ``date_updated`` with
        ``now()``, which in PostgreSQL is the *transaction start* time,
        and commit order is not start order: a writer that began before
        a poller's read but committed after it lands a clock below the
        maximum the poller stored. ``project_count`` catches a row that
        appeared or disappeared and ``clock_sum`` catches a clock that
        moved anywhere at all, so the pair changes on every insert,
        update, and soft delete regardless of commit order. See
        :class:`~docverse_server.domain.project.ProjectListingWatermark`.

        The statement is one aggregate over ``projects`` with no join,
        so PostgreSQL can answer it from the
        ``idx_projects_org_date_updated`` index alone. An org that owns
        no projects reports ``(0, 0)``; the endpoint's tag also hashes
        the org's public id, so two empty orgs still validate apart.

        Parameters
        ----------
        org_id
            Internal id of the organization.

        Returns
        -------
        ProjectListingWatermark
            The row count and the sum of every row's clock in
            microseconds.
        """
        stmt = select(
            func.count(),
            func.coalesce(
                func.sum(
                    # Cast per row so the sum is exact NUMERIC
                    # arithmetic: a float sum of present-day
                    # microsecond counts loses the low digits that are
                    # the whole point, and a bigint sum overflows after
                    # a few thousand rows.
                    cast(
                        extract("epoch", SqlProject.date_updated)
                        * _MICROSECONDS_PER_SECOND,
                        Numeric(),
                    )
                ),
                0,
            ),
        ).where(SqlProject.org_id == org_id)
        count, clock_sum = (await self._session.execute(stmt)).one()
        return ProjectListingWatermark(
            project_count=count, clock_sum=int(clock_sum)
        )

    async def search_by_org(
        self,
        org_id: int,
        *,
        query: str,
        limit: int,
        cursor: ProjectSearchCursor | None = None,
        updated_since: datetime | None = None,
        include_deleted: bool = False,
    ) -> CountedPaginatedList[Project, PaginationCursor[Project]]:
        """Search an org's projects by trigram similarity on slug/title.

        ``updated_since`` and ``include_deleted`` narrow (or widen) the
        candidate set exactly as they do on :meth:`list_by_org` — the
        clock bound inclusive, the deleted rows counted in the total —
        so a poller that also filters by a search term sees the same
        rows the unfiltered listing would have handed it.
        """
        relevance = func.greatest(
            func.similarity(SqlProject.slug, query),
            func.similarity(SqlProject.title, query),
        ).label("relevance")

        clauses = [
            SqlProject.org_id == org_id,
            relevance > _TRGM_SIMILARITY_THRESHOLD,
        ]
        if not include_deleted:
            clauses.append(SqlProject.date_deleted.is_(None))
        if updated_since is not None:
            clauses.append(SqlProject.date_updated >= updated_since)
        base_filter = expression.and_(*clauses)

        # Count total matches (no cursor so count is stable across pages)
        count_stmt = (
            select(func.count()).select_from(SqlProject).where(base_filter)
        )
        count_result = await self._session.execute(count_stmt)
        total = count_result.scalar_one()

        # Build fetch query with compound keyset cursor
        keyset, ordering = self._search_keyset(relevance, cursor)
        fetch_stmt = select(SqlProject, relevance).where(base_filter)
        if keyset is not None:
            fetch_stmt = fetch_stmt.where(keyset)
        fetch_stmt = fetch_stmt.order_by(*ordering).limit(limit + 1)
        result = await self._session.execute(fetch_stmt)
        rows = list(result.all())

        has_more = len(rows) > limit
        rows = rows[:limit]

        if cursor is not None and cursor.previous:
            rows = list(reversed(rows))

        entries = [Project.model_validate(row.SqlProject) for row in rows]
        next_cursor, prev_cursor = self._search_page_cursors(
            rows, cursor=cursor, has_more=has_more
        )

        return CountedPaginatedList[Project, PaginationCursor[Project]](
            entries=entries,
            count=total,
            next_cursor=next_cursor,
            prev_cursor=prev_cursor,
        )

    @staticmethod
    def _search_keyset(
        relevance: ColumnElement[Any],
        cursor: ProjectSearchCursor | None,
    ) -> tuple[ColumnElement[bool] | None, tuple[ColumnElement[Any], ...]]:
        """Derive the keyset predicate and ordering for a search page.

        Returns ``(predicate, ordering)``; the predicate is ``None`` on
        the first page, which has no cursor to seek past.

        ``cursor.score`` is cast to REAL (float4) to match the precision
        of PostgreSQL's ``similarity()`` return type, so a float8 literal
        never compares unequal to the float4 value the previous page
        actually emitted.
        """
        forward_order = (relevance.desc(), SqlProject.id.desc())
        if cursor is None:
            return None, forward_order
        score = cast(cursor.score, REAL)
        if not cursor.previous:
            # Forward pagination: rows after the cursor.
            return (
                expression.or_(
                    relevance < score,
                    expression.and_(
                        relevance == score, SqlProject.id < cursor.id
                    ),
                ),
                forward_order,
            )
        # Backward pagination: rows before the cursor, scanned in
        # reverse so the limit takes the ones nearest the cursor. The
        # caller flips the page back into relevance order.
        return (
            expression.or_(
                relevance > score,
                expression.and_(relevance == score, SqlProject.id > cursor.id),
            ),
            (relevance.asc(), SqlProject.id.asc()),
        )

    @staticmethod
    def _search_page_cursors(
        rows: Sequence[Row[SqlProject, Any]],
        *,
        cursor: ProjectSearchCursor | None,
        has_more: bool,
    ) -> tuple[ProjectSearchCursor | None, ProjectSearchCursor | None]:
        """Derive ``(next, prev)`` cursors for a fetched search page.

        ``rows`` is the trimmed page already flipped back into relevance
        order, so ``rows[0]`` is always the most relevant row on it and
        ``rows[-1]`` the least. Which end anchors which cursor therefore
        does not depend on the traversal direction — only on whether the
        scan overran the limit (there is a further page *ahead* of the
        direction travelled) and on whether this page had a cursor at
        all (a page reached without one is the first page, so there is
        nothing behind it).
        """
        if not rows:
            return None, None
        ahead = ProjectSearchCursor(
            score=float(rows[-1].relevance),
            id=rows[-1].SqlProject.id,
            previous=False,
        )
        behind = ProjectSearchCursor(
            score=float(rows[0].relevance),
            id=rows[0].SqlProject.id,
            previous=True,
        )
        if cursor is not None and cursor.previous:
            return ahead, (behind if has_more else None)
        return (
            ahead if has_more else None,
            behind if cursor is not None else None,
        )

    async def update(
        self,
        *,
        org_id: int,
        slug: str,
        data: ProjectUpdate,
        extra_updates: dict[str, Any] | None = None,
    ) -> Project | None:
        """Update a project by org_id and slug.

        ``extra_updates`` carries server-derived column updates (e.g.
        the resolved ``github_owner``/``github_repo`` pair plus the
        ``github_*_id`` clears that accompany a binding change) that
        the service computed from the ``github`` sub-object on the
        request body. The ``github`` field is removed from the model
        dump because it has no direct column mapping.
        """
        result = await self._session.execute(
            select(SqlProject).where(
                SqlProject.org_id == org_id,
                SqlProject.slug == slug,
                SqlProject.date_deleted.is_(None),
            )
        )
        row = result.scalar_one_or_none()
        if row is None:
            return None
        updates = data.model_dump(mode="json", exclude_unset=True)
        updates.pop("github", None)
        if extra_updates:
            updates.update(extra_updates)
        for key, value in updates.items():
            setattr(row, key, value)
        await self._session.flush()
        await self._session.refresh(row)
        return Project.model_validate(row)

    async def list_by_github_repo(
        self,
        *,
        repo_id: int | None,
        owner: str,
        repo: str,
    ) -> list[Project]:
        """Find non-deleted projects matching a GitHub repo.

        Used by :class:`docverse_server.services.ref_deleted_processor
        .RefDeletedWebhookProcessor` (and any future webhook routing
        keyed on a repository, not a binding) to walk every project
        that backs the delivered ``(owner, repo, repository.id)``.
        Mirrors the dashboard binding store's
        ``list_by_repo_id_and_ref`` + ``list_unsynced_by_repo_ref``
        pair: the numeric id path is the rename-robust primary, and
        the name path covers pre-resolve projects whose
        ``github_repo_id`` column is still NULL.

        Two queries unioned and deduplicated by project id:
        - When ``repo_id`` is supplied (the webhook payload's
          ``repository.id`` was populated), select projects with that
          ``github_repo_id``. Rename-robust: a transferred or renamed
          repo keeps its numeric id, so the row still matches even
          when display names diverge.
        - Always also select projects whose
          ``(lower(github_owner), lower(github_repo))`` matches **and**
          whose ``github_repo_id`` is NULL. Restricting the name path
          to NULL-id rows defends against a different repo coming to
          live at an old display name: any already-resolved project
          would have a stable id that the id path covers, while a
          coincidentally-same-named row sitting at a different numeric
          id stays out.

        Multiple projects may match (one repo shared across slugs);
        callers iterate the returned list.
        """
        seen: set[int] = set()
        results: list[Project] = []
        if repo_id is not None:
            by_id = await self._session.execute(
                select(SqlProject).where(
                    SqlProject.github_repo_id == repo_id,
                    SqlProject.date_deleted.is_(None),
                )
            )
            for row in by_id.scalars().all():
                if row.id in seen:
                    continue
                seen.add(row.id)
                results.append(Project.model_validate(row))
        by_name = await self._session.execute(
            select(SqlProject).where(
                func.lower(SqlProject.github_owner) == owner.lower(),
                func.lower(SqlProject.github_repo) == repo.lower(),
                SqlProject.github_repo_id.is_(None),
                SqlProject.date_deleted.is_(None),
            )
        )
        for row in by_name.scalars().all():
            if row.id in seen:
                continue
            seen.add(row.id)
            results.append(Project.model_validate(row))
        return results

    async def rename_repo_by_repo_id(
        self,
        *,
        github_repo_id: int,
        new_repo: str,
    ) -> list[int]:
        """Rewrite ``github_repo`` on projects backing a renamed repo.

        Used by :class:`docverse_server.services.dashboard_templates
        .RenameEventProcessor` to mirror the dashboard binding's
        ``rename_repo_by_repo_id`` for projects on the same repo. Only
        the structured ``github_repo`` column flips; the
        operator-visible source URL is derived from the binding
        (:attr:`docverse_server.domain.project.Project.effective_source_url`),
        so it follows automatically without a stored value to rewrite.

        A rename changes ``source_url`` on the wire, so the project's
        clock moves with it. The ``IS DISTINCT FROM`` predicate is what
        keeps that honest the other way: a redelivered
        ``repository.renamed``, or one naming the repo the row already
        holds, matches no row rather than rewriting the same string and
        retiring every ETag on the repo. Both halves of the rule live
        on ``date_updated`` in
        :class:`~docverse_server.dbschema.project.SqlProject`; the
        dashboard binding store's own ``rename_repo_by_repo_id`` pins
        its clock instead, because that row feeds no public listing.

        Returns the list of updated project ids — empty when the rename
        was already applied.
        """
        stmt = (
            update(SqlProject)
            .where(
                SqlProject.github_repo_id == github_repo_id,
                SqlProject.date_deleted.is_(None),
                SqlProject.github_repo.is_distinct_from(new_repo),
            )
            .values(github_repo=new_repo)
            .returning(SqlProject.id)
        )
        result = await self._session.execute(stmt)
        await self._session.flush()
        return [row[0] for row in result.all()]

    async def transfer_repo_by_repo_id(
        self,
        *,
        github_repo_id: int,
        new_owner: str,
        new_owner_id: int,
        new_repo: str,
    ) -> list[int]:
        """Flip owner + owner_id + repo on projects backing a transfer.

        Mirrors :meth:`docverse_server.storage.dashboard_templates.github
        .DashboardGitHubTemplateBindingStore.transfer_repo_by_repo_id`:
        a ``repository.transferred`` event keeps ``repository.id``
        stable but moves the repo to a new owner namespace, so the
        binding has to switch its owner-side identity to keep matching
        push events from the new namespace. Only the structured columns
        flip; the operator-visible source URL is derived from the
        binding, so it follows automatically.

        The ``IS DISTINCT FROM`` predicate keeps a replayed transfer —
        one whose three columns already hold the payload's values —
        from rewriting them and moving the project's clock anyway. See
        ``rename_repo_by_repo_id`` for the full rationale.

        Returns the list of updated project ids — empty when the
        transfer was already applied.
        """
        stmt = (
            update(SqlProject)
            .where(
                SqlProject.github_repo_id == github_repo_id,
                SqlProject.date_deleted.is_(None),
                or_(
                    SqlProject.github_owner.is_distinct_from(new_owner),
                    SqlProject.github_owner_id.is_distinct_from(new_owner_id),
                    SqlProject.github_repo.is_distinct_from(new_repo),
                ),
            )
            .values(
                github_owner=new_owner,
                github_owner_id=new_owner_id,
                github_repo=new_repo,
            )
            .returning(SqlProject.id)
        )
        result = await self._session.execute(stmt)
        await self._session.flush()
        return [row[0] for row in result.all()]

    async def apply_installation_scope(
        self,
        *,
        installation_id: int,
        owner: str,
        owner_id: int,
        repo: str,
        repo_id: int,
    ) -> list[int]:
        """Backfill the three github_*_id columns from a webhook payload.

        Used by :class:`docverse_server.services.dashboard_templates
        .InstallationEventProcessor` to capture
        ``(github_installation_id, github_owner_id, github_repo_id)``
        whenever GitHub announces that ``owner/repo`` is now in scope
        of an installation. The match is case-insensitive on
        ``(github_owner, github_repo)`` so a project registered as
        ``Acme/Docs`` still matches a payload that delivers
        ``acme/docs``.

        The ``IS DISTINCT FROM`` predicate makes a redelivery free:
        GitHub replays ``installation.created`` at will, and an
        installation listing 40 already-scoped repos would otherwise
        rewrite 40 rows with the values they already hold, advancing 40
        project clocks and retiring every cached ETag in the org at
        once. See ``rename_repo_by_repo_id``.

        Returns the list of project ids that were updated, so the
        caller can log a count (``projects_updated=N``) without a
        separate round-trip. A redelivery that changed nothing returns
        an empty list.
        """
        stmt = (
            update(SqlProject)
            .where(
                func.lower(SqlProject.github_owner) == owner.lower(),
                func.lower(SqlProject.github_repo) == repo.lower(),
                SqlProject.date_deleted.is_(None),
                or_(
                    SqlProject.github_installation_id.is_distinct_from(
                        installation_id
                    ),
                    SqlProject.github_owner_id.is_distinct_from(owner_id),
                    SqlProject.github_repo_id.is_distinct_from(repo_id),
                ),
            )
            .values(
                github_installation_id=installation_id,
                github_owner_id=owner_id,
                github_repo_id=repo_id,
            )
            .returning(SqlProject.id)
        )
        result = await self._session.execute(stmt)
        await self._session.flush()
        return [row[0] for row in result.all()]

    async def update_github_metadata(
        self,
        *,
        project_id: int,
        expected_owner: str,
        expected_repo: str,
        installation_id: int,
        owner_id: int,
        repo_id: int,
    ) -> bool:
        """Persist the three opportunistic github_*_id columns.

        Used by :func:`docverse_server.worker.functions.project_github_resolve`
        after a successful GitHub round-trip. The
        ``expected_owner``/``expected_repo`` guard short-circuits when
        the binding has flipped between enqueue and the worker run
        (e.g. a PATCH rewrote ``github`` to a different repo, which
        cleared the three id columns and re-enqueued resolution). In
        that case the stale numeric ids would clobber the new
        binding's columns — better to lose this update than to write
        ids that disagree with ``github_owner`` / ``github_repo``.

        Resolving the installation flips the binding's
        ``installation_status`` (and its ``app_url``) on the project
        GET, so a resolve that lands new ids moves the project's clock.
        The ``IS DISTINCT FROM`` predicate covers the other case: a
        re-resolve finding the three ids it already stored would
        otherwise move the clock for a body no poller can tell apart
        from the one it holds. See ``rename_repo_by_repo_id``.

        Returns ``True`` when the row now carries these ids — whether
        this call wrote them or found them already in place — and
        ``False`` when the guard matched no row (project deleted, or
        binding changed). The second query runs only on the no-write
        path, where it separates "already resolved" from "guard
        missed"; the update path answers in one round-trip.
        """
        guard = (
            SqlProject.id == project_id,
            SqlProject.github_owner == expected_owner,
            SqlProject.github_repo == expected_repo,
            SqlProject.date_deleted.is_(None),
        )
        stmt = (
            update(SqlProject)
            .where(
                *guard,
                or_(
                    SqlProject.github_installation_id.is_distinct_from(
                        installation_id
                    ),
                    SqlProject.github_owner_id.is_distinct_from(owner_id),
                    SqlProject.github_repo_id.is_distinct_from(repo_id),
                ),
            )
            .values(
                github_installation_id=installation_id,
                github_owner_id=owner_id,
                github_repo_id=repo_id,
            )
            .returning(SqlProject.id)
        )
        result = await self._session.execute(stmt)
        await self._session.flush()
        if result.first() is not None:
            return True
        # Nothing was written. The distinct predicate is the only thing
        # the UPDATE added to ``guard``, so a row that still satisfies
        # ``guard`` is one whose ids already equal the ones we were
        # asked to persist — a success with no clock to move. No row at
        # all means the guard missed.
        unchanged = await self._session.execute(
            select(SqlProject.id).where(*guard)
        )
        return unchanged.first() is not None

    async def set_github_default_branch(
        self, *, project_id: int, value: str
    ) -> bool:
        """Record the repository's default branch as GitHub reports it.

        The column is what lets ``__main`` follow a default-branch
        rename (PRD #721), and it surfaces on the project GET as
        ``github.default_branch`` — so a write that changes it moves the
        project's clock through ``date_updated``'s ``onupdate``.

        Every caller re-reads the branch on each visit (the resolve
        worker, and later the webhook and the daily audit), so most
        writes are no-ops. The ``IS DISTINCT FROM`` predicate keeps
        those from reaching the row at all: an unchanged value leaves
        ``date_updated`` alone, and no poller is told about a change
        that did not happen. See ``rename_repo_by_repo_id``.

        Parameters
        ----------
        project_id
            Internal id of the project to update.
        value
            The default branch GitHub reported for the repository.

        Returns
        -------
        bool
            `True` when the stored value changed; `False` when it
            already matched or the project is missing or deleted.
        """
        stmt = (
            update(SqlProject)
            .where(
                SqlProject.id == project_id,
                SqlProject.date_deleted.is_(None),
                SqlProject.github_default_branch.is_distinct_from(value),
            )
            .values(github_default_branch=value)
            .returning(SqlProject.id)
        )
        result = await self._session.execute(stmt)
        await self._session.flush()
        return result.first() is not None

    async def soft_delete(
        self, *, org_id: int, slug: str, reason: TombstoneReason
    ) -> bool:
        """Soft-delete a project, cascading to its editions and builds.

        The physical chokepoint for centralized project soft-delete
        (PRD #332): in the same flush that stamps ``date_deleted``,
        this records the tombstone fields on the matching
        ``keeper_sync_state`` row (located by
        ``(org_id, resource_type='project', docverse_id=<project.id>)``).
        The tombstone write is a no-op when no state row exists for
        this project (e.g. a manually-created project never imported
        from LTD).

        The project's live editions and builds are stamped in the same
        transaction, each through its own store's bulk chokepoint
        (:meth:`~docverse_server.storage.edition_store.EditionStore.soft_delete_all_by_project`
        and
        :meth:`~docverse_server.storage.build_store.BuildStore.soft_delete_all_by_project`),
        so the editions carry the same tombstone reason a per-edition
        delete would write and an unfinished build is cancelled on its
        way out. ``func.now()`` is transaction-stable in PostgreSQL, so
        all three tables land on one timestamp — which is what the
        keeper-sync tombstone revive keys on to tell a cascade sibling
        from a row an operator deleted on its own earlier.

        Without the cascade a deleted project's builds would sit in the
        object store forever: the ``purgatory_cleanup`` sweep skips a
        build any live edition still points at, and the project's own
        editions stayed live. Rows already soft-deleted keep their
        earlier timestamps.

        Project, then editions, then builds is also the tree's one lock
        order, documented in
        :mod:`docverse_server.storage.edition_store`. This is the
        writer that ends up holding all three, so it is the one every
        other multi-row writer has to agree with: a repoint racing this
        cascade takes the same rows the same way round, and the two
        composite writers that surround a repoint with other writes —
        ``KeeperSyncService._finalize_synced_build`` and
        ``EditionTrackingService.track_build`` — open with
        :meth:`~docverse_server.storage.edition_store.EditionStore.lock_for_repoint`
        so the agreement holds for their whole transaction rather than
        for one call inside it. One of the two waits instead of both
        aborting.

        The handler's post-commit CDN unpublish is unaffected: it
        iterates the edition slugs
        :meth:`~docverse_server.services.project.ProjectService.soft_delete`
        captured before this call.

        Returns
        -------
        bool
            True if the project was soft-deleted, False if not found.
        """
        result = await self._session.execute(
            select(SqlProject).where(
                SqlProject.org_id == org_id,
                SqlProject.slug == slug,
                SqlProject.date_deleted.is_(None),
            )
        )
        row = result.scalar_one_or_none()
        if row is None:
            return False
        row.date_deleted = func.now()
        await self._session.execute(
            update(SqlKeeperSyncState)
            .where(
                SqlKeeperSyncState.org_id == org_id,
                SqlKeeperSyncState.resource_type == ResourceType.project.value,
                SqlKeeperSyncState.docverse_id == row.id,
            )
            .values(
                date_tombstoned=func.now(),
                tombstone_reason=reason.value,
                tombstone_note=None,
            )
        )
        edition_ids = await self._edition_store.soft_delete_all_by_project(
            org_id=org_id, project_id=row.id, reason=reason
        )
        build_ids = await self._build_store.soft_delete_all_by_project(
            project_id=row.id
        )
        await self._session.flush()
        self._logger.info(
            "Cascaded project soft-delete to its editions and builds",
            project_id=row.id,
            org_id=org_id,
            editions_deleted=len(edition_ids),
            builds_deleted=len(build_ids),
        )
        return True
