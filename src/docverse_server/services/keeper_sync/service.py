"""High-level orchestration for one LTD product / edition / build slice.

The :class:`KeeperSyncService` is the tracer-bullet entry point that
walks one project end-to-end: it fetches LTD's view of the resource
through :class:`docverse_server.storage.ltd.LtdClient`, looks up or
creates the matching Docverse rows by delegating to the existing
``ProjectService`` / ``BuildStore`` / ``EditionStore``, and copies the
build content into Docverse R2 via :class:`BuildContentCopier`. The
:class:`KeeperSyncStateStore` row is the idempotency key: a re-run
with unchanged LTD state short-circuits.

Every LTD edition mode is importable.
:func:`docverse_server.services.keeper_sync.mappers.map_edition_tracking`
maps the mode onto Docverse's tracking pair, and
:func:`docverse_server.services.keeper_sync.mappers.derive_synced_build_git_ref`
names the synced build's git ref from the edition's ``tracked_refs`` or,
for the modes that leave it null, the published build's ``git_refs``.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from time import monotonic
from typing import Any

import sentry_sdk
import structlog
from sqlalchemy.ext.asyncio import AsyncSession

from docverse.models import (
    BuildCreate,
    BuildStatus,
    EditionAutocreationConfig,
    EditionKind,
    EditionKindSource,
    ProjectCreate,
    ProjectGitHubBindingCreate,
    TrackingMode,
)
from docverse.models.editions import DefaultEditionConfig
from docverse.models.projects import parse_github_url
from docverse_server.domain.base32id import serialize_base32_id
from docverse_server.domain.build import Build
from docverse_server.domain.content_hash import (
    EMPTY_MANIFEST_HASH,
    PLACEHOLDER_CONTENT_HASH,
)
from docverse_server.domain.edition import (
    DEFAULT_EDITION_SLUG,
    Edition,
    EnsuredEdition,
    ReservedSlug,
    SlugReservation,
)
from docverse_server.domain.edition_autocreation import (
    DEFAULT_EDITION_AUTOCREATION,
    resolve_edition_autocreation,
)
from docverse_server.domain.edition_tracking import RevivedEdition
from docverse_server.domain.lifecycle import (
    REF_DELETED_RULE_TYPE,
    DraftInactivityRule,
    RefDeletedRule,
)
from docverse_server.domain.organization import Organization
from docverse_server.domain.project import FALLBACK_DEFAULT_BRANCH, Project
from docverse_server.domain.semver_aggregate import (
    SemverAggregateSpec,
    semver_aggregate_specs,
)
from docverse_server.domain.slug import (
    AnySlugRewriteRule,
    resolve_slug_rewrite_rules,
)
from docverse_server.domain.version import (
    SemverVersion,
    accepts_version_advance,
    parse_stable_semver,
)
from docverse_server.exceptions import (
    MAX_REPORTED_EDITION_SLUGS,
    KeeperSyncGitRefUnresolvableError,
    KeeperSyncInvariantError,
    KeeperSyncSystemicFailureError,
    NotFoundError,
    format_ltd_edition_slugs,
)
from docverse_server.services.default_branch import DuplicateDraftRetirer
from docverse_server.services.keeper_sync_tombstone import (
    KeeperSyncTombstoneService,
)
from docverse_server.services.lifecycle.evaluator import (
    LifecycleEvaluationContext,
    evaluate_lifecycle,
    filter_rule_set,
    resolve_rule_set,
)
from docverse_server.services.lock_service import LockKey, LockService
from docverse_server.services.project import ProjectService
from docverse_server.services.project_github_binding import (
    ProjectGitHubBindingResolver,
)
from docverse_server.storage._http_retry import RETRYABLE_TRANSPORT_ERRORS
from docverse_server.storage.build_store import BuildStore
from docverse_server.storage.edition_store import EditionStore
from docverse_server.storage.github import (
    EmptyRepositoryError,
    GitHubRefSetFetcher,
    RepositoryNotAccessibleError,
    RepositoryRefFetchError,
)
from docverse_server.storage.keeper_sync import (
    KeeperSyncState,
    KeeperSyncStateStore,
    ResourceType,
    TombstoneReason,
)
from docverse_server.storage.ltd import (
    RETRYABLE_SOURCE_TRANSPORT_ERRORS,
    LtdBuild,
    LtdClient,
    LtdEdition,
    LtdEditionMode,
    LtdProduct,
    LtdSourceAccessDeniedError,
    parse_ltd_id,
)
from docverse_server.storage.organization_store import OrganizationStore
from docverse_server.storage.project_store import ProjectStore

from .budget import SliceBudget, SliceProgress
from .copier import CopyResult, CopyTally
from .mappers import (
    EditionKindDerivation,
    TrackingDerivation,
    TrackingDerivationSource,
    derive_edition_dates,
    derive_edition_kind,
    derive_edition_slug,
    derive_edition_source_prefix,
    derive_synced_build_git_ref,
    is_ltd_main,
    map_edition_tracking,
    tracking_reads_live_refs,
)

__all__ = [
    "DEFAULT_COPY_RETRY_DELAY_SECONDS",
    "DEFAULT_ORPHAN_RECLAIM_MAX_AGE",
    "MAX_CONSECUTIVE_EDITION_FAILURES",
    "AggregateEditionOutcome",
    "BuildCopiedCallback",
    "BuildCopyReport",
    "BuildSyncOutcome",
    "CopyCallable",
    "EditionSyncFailure",
    "EditionSyncOutcome",
    "KeeperSyncContext",
    "KeeperSyncService",
    "ManifestCallable",
    "ProjectCreatedCallback",
    "ProjectSyncResult",
    "TombstoneVerdict",
]

#: Default age threshold for treating a ``pending`` keeper-sync
#: placeholder build as orphaned. The placeholder is created in the
#: same flow that immediately copies bucket contents and finalizes the
#: build; the whole cycle should complete in well under this. Anything
#: older is assumed to be from a worker that crashed between the
#: placeholder commit and the finalize commit.
DEFAULT_ORPHAN_RECLAIM_MAX_AGE = timedelta(hours=1)

#: Default wait, in seconds, before :meth:`KeeperSyncService.sync_build`
#: re-runs a build copy that failed on a transport error. It is the
#: service's fallback for direct construction; the worker threads
#: ``Config.keeper_sync_copy_retry_delay_seconds`` (same default)
#: through ``Factory.create_keeper_sync_service``.
#:
#: Thirty seconds is sized against the R2 connect outage that failed 38
#: of 208 ``sqr-`` jobs on 2026-09-22 (about 40 s). An R2 failure only
#: gets here after one object has already spent its whole per-object
#: budget (about 65 s at the keeper-sync defaults), so the wait plus the
#: re-run's own budget covers an outage well past the observed one. An
#: LTD download has no such budget, so for the source side this wait is
#: most of what a copy rides out.
DEFAULT_COPY_RETRY_DELAY_SECONDS = 30.0

#: Number of *consecutive* per-edition failures that ``sync_project``
#: treats as a systemic outage rather than a run of independent
#: per-edition faults.
#:
#: The per-edition failure boundary exists for the isolated case — LTD's
#: oldest uploads carry no public-read object ACL, so one permanently
#: unreadable build must not strand the releases behind it. That same
#: isolation is actively harmful when the fault is shared: a mid-run LTD
#: outage or a database failure marks every remaining edition failed one
#: by one, the loop finishes, and the run rolls up ``completed`` on what
#: was really a 3-of-80 import.
#:
#: The threshold is derived from the largest *contiguous* run of
#: permanent per-edition faults LTD actually produces. Measured on
#: roundtable-dev 2026-08-12: documenteer's build slugs 1-204 deny
#: anonymous ``GetObject`` and 205+ read, 60 of its editions point at
#: builds inside that block, and LTD lists editions oldest-first — so
#: those 60 arrive back-to-back. (Only 19 failed the 2026-08-12 run
#: because the other 41 were ``lifecycle_preemptive`` tombstones that
#: short-circuited; after the PRD's manual tombstone purge and resync
#: all 60 reach ``sync_edition``.) The un-ACL'd uploads are therefore
#: strictly contiguous, not "scattered through a product's history" as
#: this constant was originally justified — a premise that went
#: unchallenged only because a tombstone short-circuit used to reset the
#: counter, which kept the guard from ever firing.
#:
#: Seventy-five sits above that 60-edition block with headroom for a
#: slightly deeper one on another product, and still aborts inside the
#: first ~27% of documenteer's 279 editions, so a genuine outage costs
#: 75 attempts rather than a whole product's edition list. The bias
#: toward a high threshold follows the asymmetry of the two errors: a
#: false abort is permanent and total — documenteer would stop at
#: edition 60-something of 279 on every poll, forever, and none of the
#: readable editions behind the denial block would ever import —
#: whereas a missed abort is loud and recoverable, since the run
#: finishes ``completed_with_errors`` with an exact
#: ``edition_failure_count`` and ``aggregate_activity`` rolls the parent
#: run up ``partial_failure``.
#:
#: The edition-prefix fallback (#516) now recovers that whole
#: contiguous block from ``<product>/v/<edition-slug>/``, so those
#: denials should stop reaching this counter at all — a denial only
#: survives to become an edition failure when the published copy is
#: missing or denied too. The threshold is deliberately *not* lowered on
#: the strength of that reasoning alone: a roundtable-dev resync has to
#: confirm the 19 documenteer failures actually drop to zero first, and
#: the asymmetry above still says to err high. Lowering it is separate
#: work.
#:
#: The end-of-run half of the systemic signal *does* now discount
#: denials by error type rather than by count — see
#: :data:`_PERMANENT_EDITION_FAILURE_TYPES`, which deliberately leaves
#: this counter alone so an outage beginning inside a denial block still
#: aborts within the threshold.
MAX_CONSECUTIVE_EDITION_FAILURES = 75

#: Per-edition failure types that are *permanent* by construction, and
#: so carry no evidence of a systemic fault.
#:
#: ``sync_project``'s end-of-run check reads "failures, and nothing
#: imported" as an outage. That inference only holds for failures whose
#: cause could be shared: a project can legitimately import nothing
#: because its only non-tombstoned edition is permanently broken, and
#: the ``completed_with_errors`` / ``edition_failures`` partial-success
#: path is built for exactly that. On roundtable-dev, a migrated product
#: with 19 ``lifecycle_preemptive`` tombstones and one edition denied at
#: both ``builds/<slug>/`` and ``v/<slug>/`` failed its job on every
#: 5-minute tier tick, forever, because tombstone short-circuits are
#: neutral for ``contacted_ltd`` and left ``ltd_successes == 0``.
#:
#: Both members are permanent by construction rather than by
#: observation, and LTD Keeper is read-only source material, so nothing
#: about a replay can change either answer:
#:
#: * :class:`~docverse_server.storage.ltd.LtdSourceAccessDeniedError` —
#:   LTD's oldest uploads carry no public-read object ACL and
#:   :class:`~docverse_server.storage.ltd.LtdS3Source` is deliberately
#:   anonymous with no credentials to fall back on.
#: * :class:`~docverse_server.exceptions.KeeperSyncGitRefUnresolvableError`
#:   — neither the edition's ``tracked_refs`` nor its published build's
#:   ``git_refs`` names a ref (#682), or a ``manual`` edition's
#:   published build names none to pin its tracking pair to. A build's
#:   ``git_refs`` is fixed at upload, and a republish onto a different
#:   build moves the edition's ``date_rebuilt`` and is re-attempted as a
#:   different sync anyway.
#:
#: Every other per-edition fault in this path arrives as a bare
#: ``RuntimeError`` or a transport error and cannot be distinguished by
#: type, which is why the tuple is not larger: membership has to be
#: earned by that "cannot be transient" argument, not by a hunch that a
#: given failure looks per-edition.
#:
#: Deliberately *not* applied to the consecutive-failure breaker. That
#: guard's threshold is already sized above the largest contiguous run
#: of denials LTD produces (see
#: :data:`MAX_CONSECUTIVE_EDITION_FAILURES`), and exempting denials from
#: the count as well would let a genuine outage that begins inside a
#: denial block walk further than the threshold allows.
_PERMANENT_EDITION_FAILURE_TYPES: tuple[type[BaseException], ...] = (
    LtdSourceAccessDeniedError,
    KeeperSyncGitRefUnresolvableError,
)

#: Type alias for the ``(source_prefix, dest_prefix, tally) ->
#: CopyResult`` callable the service consumes. Tests inject a fake; the
#: production factory wires it onto a real :class:`BuildContentCopier`,
#: passing the :class:`CopyTally` through to ``copy_build`` so the
#: service can read a pass's counts even when it raises.
CopyCallable = Callable[[str, str, CopyTally], Awaitable[CopyResult]]

#: Type alias for the ``(source_prefix) -> manifest_hash`` callable
#: used for dual-upload convergence: the service computes the inbound
#: LTD manifest hash via this callable, then short-circuits the upload
#: when an existing Docverse build for the project already carries it.
ManifestCallable = Callable[[str], Awaitable[str]]

#: Username recorded as the build's uploader for synced builds.
_SYNC_UPLOADER = "keeper-sync"

#: ``keeper_sync_state.annotations`` key on an *edition* row: the
#: Docverse build id whose semver aggregates
#: :meth:`KeeperSyncService._backfill_semver_aggregates` has already
#: reconciled. Written inside that method's own transaction, so it is
#: committed with the aggregate rows it describes and a raising backfill
#: leaves no marker behind to retry against.
#:
#: The marker is what makes the backfill free in steady state.
#: ``sync_build`` hands back the previously-synced build id even when it
#: short-circuits, so "we have a build id" is true on every 5-minute
#: poll of an unchanged project — a migrated project with ~80 release
#: editions paid ~80 transactions and ~240 SELECTs per tick to conclude
#: nothing had moved. Comparing the marker to the build the edition
#: actually points at now skips all of it, while still running the
#: one-time heal for editions imported before the backfill existed:
#: those have no marker, and their heal necessarily lands on a
#: short-circuited sync (their content was imported long ago), which is
#: why the skip cannot key off ``short_circuited`` instead.
#:
#: Only a pass that actually reconciled something writes it — see
#: :meth:`KeeperSyncService._backfill_semver_aggregates`. A pass held
#: back by ``edition_autocreation.semver_aggregates`` leaves the row
#: unmarked so re-enabling the knob heals on the very next poll.
_AGGREGATES_BACKFILLED_BUILD_ID_KEY = "aggregates_backfilled_build_id"

#: ``keeper_sync_state.annotations`` key on a *build* row: ``True`` while
#: the row's ``date_rebuilt_seen`` stands retracted, i.e. ``sync_build``
#: imported a ``v/`` prefix that mutated between the hash it resolved on
#: and the bytes it copied, and cleared the marker so the next poll
#: re-resolves rather than short-circuiting.
#:
#: The flag exists because ``date_rebuilt_seen`` alone cannot say it.
#: ``LtdEdition.date_rebuilt`` is nullable, and null is the norm for
#: LTD's oldest editions — the very population whose un-ACL'd build
#: prefixes force the mutable ``v/`` fallback. For those, a retracted
#: ``NULL`` marker compares equal to LTD's ``NULL`` timestamp, so the
#: short-circuit read "already converged" and the retraction it was
#: handed never took effect. This flag is what separates "no marker,
#: re-resolve" from "the marker matches"; it is written in the same
#: upsert that clears the column, and disappears on the next clean
#: resolve because ``annotations`` replaces wholesale.
_DATE_REBUILT_RETRACTED_KEY = "date_rebuilt_seen_retracted"


@dataclass(frozen=True)
class BuildCopyReport:
    """One build-content copy, as ``on_build_copied`` receives it.

    :meth:`KeeperSyncService.sync_build` hands one to the service's
    ``on_build_copied`` hook after every copy, whether it succeeded or
    failed, and the keeper-sync worker publishes it as a
    ``BuildContentCopiedEvent``. A copy the build-level retry re-ran is
    still one copy and one report: the transport counts are summed over
    both passes, and the object counts are the last pass's.
    """

    project_slug: str
    """Slug of the Docverse project the build belongs to."""

    object_count: int
    """Objects the last pass stored (all of them on success)."""

    total_size_bytes: int
    """Bytes the last pass stored."""

    duration_seconds: float
    """Seconds from the first pass's start to the last's end, wait included."""

    peak_concurrent_copies: int
    """Most objects in flight at once, over both passes."""

    retried_object_count: int
    """Objects stored only after an upload retry, over both passes."""

    exhausted_object_count: int
    """Objects whose upload ran out of its retry budget, over both passes."""

    excluded_object_count: int | None
    """Content keys the last pass left behind as excluded cache paths.

    Counted from the last pass's listing of the LTD prefix, like
    ``object_count``; ``None`` when that pass failed before the listing
    completed. See :attr:`CopyResult.excluded_object_count`.
    """

    build_retry_used: bool
    """Whether the copy was re-run after a transport error."""

    succeeded: bool
    """Whether the copy, after any re-run, stored every object."""

    ltd_lag_seconds: float | None
    """Seconds from LTD's ``date_rebuilt`` for the edition to the copy's end.

    Measured when the copy finished, successfully or not, so a
    build-level re-run falls inside it. Only a rebuild of an edition
    Docverse already mirrors, or the first import of an edition LTD
    created after the Docverse project, measures one (see
    :func:`_measures_sync_lag`): ``None`` on the first import of an
    edition older than the project (a backfill), and when LTD reports
    no ``date_rebuilt``. Not clamped: a rebuild stamped ahead of
    Docverse's clock gives a negative value.
    """


#: Type alias for the ``on_build_copied`` hook: awaited with one
#: :class:`BuildCopyReport` per build copy. The keeper-sync worker's
#: hook publishes it as a metrics event.
BuildCopiedCallback = Callable[[BuildCopyReport], Awaitable[None]]

#: Type alias for the ``on_project_created`` hook: awaited with each
#: Docverse project a sync creates, once the transaction that created
#: it has committed. ``Factory.create_keeper_sync_service`` wires it to
#: enqueue ``project_github_resolve`` for the new project.
ProjectCreatedCallback = Callable[[Project], Awaitable[None]]


@dataclass(frozen=True)
class BuildSyncOutcome:
    """What ``sync_build`` did with one LTD build.

    ``docverse_build_public_id`` carries the public Base32 form of the
    Docverse build's id so the keeper-sync worker can pass it into the
    publish-enqueue helper without re-loading the build row.
    """

    docverse_build_id: int | None
    """The Docverse build LTD's build maps to.

    Set on every path out of ``sync_build`` — a fresh copy, a
    convergence onto an existing build, and the "state matches LTD"
    short circuit, which reads it off the ``keeper_sync_state`` row.
    """

    docverse_build_public_id: str | None
    """``None`` when the call short-circuited (state matched LTD)."""

    short_circuited: bool
    content_hash: str | None
    object_count: int | None
    total_size_bytes: int | None

    ltd_date_created: datetime
    """LTD's ``date_created`` for the build: when LTD built the content.

    The value :meth:`KeeperSyncService.sync_edition`'s clock transaction
    stamps onto the Docverse build (PRD #706). ``sync_build`` fetches
    the LTD build on every path, the short circuit included, so carrying
    the date back here is what keeps the stamp from costing a second
    LTD request.
    """


@dataclass(frozen=True)
class _ResolvedBuildSource:
    """The LTD bucket prefix one build sync actually reads, plus its hash.

    Both the manifest hash and the copy must read the *same* prefix or
    the ``content_hash`` recorded on the build would not describe the
    bytes that were uploaded. Bundling the two together makes that
    impossible to get wrong: the prefix is resolved once, and the hash
    that comes back is the hash *of that prefix*.

    The same prefix is not the same *instant*, though. ``sync_build``
    was written against ``<product>/builds/<slug>/``, which LTD writes
    once and never rewrites, so "hash now, copy later" was safe by
    construction. The ``v/`` fallback (#516) reads
    ``<product>/v/<edition-slug>/``, a live prefix LTD overwrites on
    every republish of that edition, and the hash and the copy are two
    separate passes over the bucket. A republish landing between them
    leaves :attr:`manifest_hash` describing bytes that are already gone.

    That opens two windows, handled differently:

    * **Copy path** — no existing build carries :attr:`manifest_hash`,
      so the bytes are imported. ``sync_build`` compares the copier's
      hash against :attr:`manifest_hash` afterwards and treats a
      difference as the mutation it is: the *copied* hash is what the
      build and state rows record, and the build's ``date_rebuilt_seen``
      marker is retracted — cleared *and* flagged, see
      :data:`_DATE_REBUILT_RETRACTED_KEY` — so the next poll
      re-resolves instead of
      short-circuiting on a resolution that never held. The re-resolve
      then dedupes onto this very build if the prefix has settled on
      what we copied, so a settled prefix converges without another
      copy.
    * **Dedupe-repoint path** — an existing build already carries
      :attr:`manifest_hash`, so nothing is copied and there is no
      second read to compare against. Detecting the mutation would mean
      hashing the prefix again, a second full download of exactly the
      content the dedupe exists to avoid transferring, so this window is
      **accepted rather than mitigated**. The blast radius is bounded:
      the edition is repointed at a real, complete Docverse build whose
      content is what LTD served moments earlier, never at a phantom or
      a half-import. Convergence comes from LTD, which advances the
      edition's ``date_rebuilt`` on every republish — the poll after the
      republish therefore sees a marker that no longer matches and
      re-syncs the edition onto the new content.
    """

    prefix: str
    """The resolved LTD prefix, always terminated by ``/``."""

    manifest_hash: str
    """Manifest hash of :attr:`prefix`'s contents."""

    from_edition_prefix: bool
    """``True`` when the build prefix denied and ``v/`` recovered it."""

    @property
    def annotations(self) -> dict[str, Any]:
        """Provenance to record on the build's ``keeper_sync_state`` row.

        A build recovered from the edition prefix carries a
        ``bucket_root_dir`` whose bytes came from somewhere else, so
        "where did this content come from" has to be answerable after
        the fact — from the database, not just from a log line that has
        since rotated away.
        """
        return {
            "ltd_source_prefix": self.prefix,
            "ltd_source_prefix_origin": (
                "edition" if self.from_edition_prefix else "build"
            ),
        }


@dataclass(frozen=True)
class _EditionStateKey:
    """One edition's ``keeper_sync_state`` row, as an updatable handle.

    Bundles the row's idempotency key with the annotations
    ``sync_edition`` most recently wrote to it, so a later write in the
    same sync can add a key without dropping the others — the store's
    ``annotations`` argument replaces the column wholesale.
    """

    org_id: int
    ltd_id: int
    ltd_slug: str
    annotations: dict[str, Any]


@dataclass
class _LiveRefsCache:
    """A project's live GitHub ref set, fetched at most once per sync.

    Three consumers in one :meth:`KeeperSyncService.sync_project` read
    the set: the proactive lifecycle pass (``ref_deleted``), ``__main``'s
    default-branch tracking (PRD #721), and the re-evaluation of a
    rebuilt edition's lifecycle tombstone (PRD #830). Whichever asks
    first pays the GitHub round-trip; the others reuse the answer —
    including a ``None`` from a failed or unconfigured fetch, which is
    not retried.
    """

    fetched: bool = False
    """Whether a fetch was attempted (or skipped as unconfigured)."""

    refs: frozenset[str] | None = None
    """The live ref names, or ``None`` when none are known."""

    failed: bool = False
    """Whether the fetch was attempted and GitHub's answer failed.

    Tells a failed read apart from the other ways :attr:`refs` ends up
    ``None`` — no binding, no installation, an inaccessible or empty
    repository — which all mean "no evidence a ref is gone". A failure
    is no evidence either way, so the tombstone re-evaluation keeps a
    veto it cannot judge rather than lifting it (see
    :meth:`KeeperSyncService._review_lifecycle_tombstone`).
    """


def _carries_tracking(
    edition: Edition,
    *,
    tracking_mode: TrackingMode,
    tracking_params: dict[str, Any],
) -> bool:
    """Whether *edition* already carries a tracking pair.

    A stored ``NULL`` ``tracking_params`` reads as ``{}``, the params the
    mapper gives every mode that carries none, so an ``lsst_doc`` edition
    created with ``NULL`` is not rewritten on every visit.
    """
    return (
        edition.tracking_mode == tracking_mode
        and (edition.tracking_params or {}) == tracking_params
    )


def _carries_derivation(
    edition: Edition, tracking: TrackingDerivation
) -> bool:
    """Whether *edition* already carries a derivation's tracking pair."""
    return _carries_tracking(
        edition,
        tracking_mode=tracking.tracking_mode,
        tracking_params=tracking.tracking_params,
    )


def _derive_tracking(
    ltd_edition: LtdEdition,
    *,
    ltd_build: LtdBuild | None,
    default_branch: str | None,
    live_refs: frozenset[str] | None,
    current: Edition | None,
) -> TrackingDerivation:
    """Map an LTD edition's tracking, recording which arm produced it.

    *current* is the Docverse edition the pair is for, as it stands
    now; only ``__main``'s is ever consulted (see
    :class:`~docverse_server.services.keeper_sync.mappers.TrackingDerivationSource`).
    """
    return map_edition_tracking(
        ltd_edition,
        build=ltd_build,
        default_branch=default_branch,
        live_refs=live_refs,
        current_tracking=(
            None
            if current is None
            else (current.tracking_mode, current.tracking_params)
        ),
    )


#: Kinds a *different* derivation owns, which the per-LTD-edition
#: derivation must therefore never overwrite. ``derive_edition_kind``
#: only ever answers ``main``/``release``/``draft``; the semver aggregate
#: specs own ``major`` / ``minor`` and ``derive_edition_slug``'s
#: alternate branch owns ``alternate``. An LTD edition slugged like an
#: aggregate (``15``) can land on such a row through ``get_by_slug``, and
#: converging it would flatten the rollup — or, for ``main``, attempt a
#: write ``ck_editions_main_slug_kind`` rejects outright.
_FOREIGN_DERIVED_KINDS = frozenset(
    {
        EditionKind.main,
        EditionKind.major,
        EditionKind.minor,
        EditionKind.alternate,
    }
)


def _kind_needs_convergence(edition: Edition, derived: EditionKind) -> bool:
    """Report whether the heal should rewrite *edition*'s ``kind``.

    ``declared`` rows carry an operator's decision and are never
    rewritten; a ``derived`` row is rewritten whenever this derivation
    disagrees with it, in either direction — unless the row's current
    kind belongs to another derivation entirely
    (:data:`_FOREIGN_DERIVED_KINDS`).
    """
    return (
        edition.kind_source is EditionKindSource.derived
        and edition.kind not in _FOREIGN_DERIVED_KINDS
        and edition.kind is not derived
    )


def _aggregates_backfilled_build_id(
    state: KeeperSyncState | None,
) -> int | None:
    """Read the recorded aggregate-convergence build id off a state row.

    Returns ``None`` for a row that has never been backfilled — an
    edition imported before the backfill existed, which is exactly the
    population the one-time heal has to reach — and for an annotation
    that is not an ``int``, so a hand-edited row degrades into "run the
    backfill again" rather than a type error mid-sync.
    """
    if state is None or not state.annotations:
        return None
    value = state.annotations.get(_AGGREGATES_BACKFILLED_BUILD_ID_KEY)
    return value if isinstance(value, int) else None


def _date_rebuilt_marker_retracted(state: KeeperSyncState) -> bool:
    """Report whether *state*'s rebuild marker stands retracted.

    A truthy :data:`_DATE_REBUILT_RETRACTED_KEY` annotation means the
    row's ``date_rebuilt_seen`` was cleared on purpose and the build's
    content came from an LTD prefix state that no longer exists, so the
    edition owes one full re-resolve no matter what the column now holds
    — including the ``NULL`` that would otherwise compare equal to an
    LTD edition reporting no ``date_rebuilt`` at all.
    """
    return bool(
        state.annotations
        and state.annotations.get(_DATE_REBUILT_RETRACTED_KEY)
    )


def _measures_sync_lag(
    edition_state: KeeperSyncState | None,
    edition: Edition,
    *,
    ltd_edition: LtdEdition,
    project: Project,
) -> bool:
    """Report whether importing LTD's build now measures a sync lag.

    ``now - date_rebuilt`` is how long Docverse took to follow LTD's
    rebuild only when Docverse was already mirroring the project when
    LTD rebuilt the edition. Two cases qualify, both judged on what this
    visit read before writing anything:

    **A rebuild of an edition Docverse already mirrors.** Both halves of
    "already mirrors" must hold:

    * *An edition state row from an earlier visit.* It is keyed on the
      LTD edition id, which survives rebuilds. The *build* row does
      not: LTD rebuilds an edition by pointing it at a newly uploaded
      build, so every rebuild brings a build id no row has seen yet.
    * *A current build on the Docverse edition.* A first import whose
      copy failed still wrote the state row, as does a visit to an
      edition LTD registered before its first upload landed; neither
      repointed the edition, so it has no build yet and the next
      import is still the edition's first.

    **A first import of an edition LTD created mid-mirror** (PRD #888):
    no state row, or a state row without a current build — a retry of a
    failed first copy, or the first build of an edition first seen
    build-less. An adopted native edition's first keeper-sync import
    has no state row either, so it is judged here too, whatever build
    it already serves. It measures a lag only when the LTD edition's
    ``date_created`` is later than the Docverse project's: LTD created
    the edition while Docverse was mirroring the project, so its
    ``date_rebuilt`` is a rebuild Docverse could have followed, and the
    wait for a new branch's first build is part of the lag. An edition
    created before the project's mirror began is a backfill whose
    ``date_rebuilt`` is whenever LTD last rebuilt it — years ago,
    perhaps — and measures nothing Docverse did.

    **Known limitation: a gap in mirroring.** The project's
    ``date_created`` stands for the start of an unbroken mirror, and
    keeper-sync never moves it, so this cannot see a later stretch when
    Docverse was not following the project: a project tombstoned and
    later restored, one that left the sync scope and came back, an
    organization whose keeper-sync was paused, or a
    ``lifecycle_preemptive`` tombstone an operator cleared without a new
    LTD rebuild (its state row has no current build, so it falls through
    to the date comparison). An edition LTD created after the project but
    first imported only after such a gap still measures a lag, and when
    LTD last rebuilt it during the gap the lag spans the gap: an
    unclamped outlier of days or weeks in the ``ltd_lag`` and
    ``ltd_lag_seconds`` percentiles. No guard filters these out;
    ``docs/metrics.md`` documents the limitation.

    Whether LTD reports a ``date_rebuilt`` at all is the caller's to
    read: this decides only whether one would measure a lag.

    Takes *edition* as ``sync_edition`` holds it before ``sync_build``
    runs, when ``current_build_id`` is still the pre-visit pointer.
    """
    if edition_state is not None and edition.current_build_id is not None:
        return True
    return ltd_edition.date_created > project.date_created


class TombstoneVerdict(StrEnum):
    """How a visit's re-evaluation settled an edition's lifecycle tombstone.

    :meth:`KeeperSyncService.sync_edition` judges a ``lifecycle_preemptive``
    or ``lifecycle_delete`` tombstone again once LTD has rebuilt the
    edition since the row last saw it (PRD #830). A tombstone the visit
    does not judge — a ``manual_delete`` veto, or no rebuild since —
    has no verdict.
    """

    cleared = "cleared"
    """No lifecycle rule matches the rebuilt edition any more.

    The tombstone was cleared (a ``lifecycle_delete`` edition's
    soft-deleted row revived with it) and the visit went on to import
    the edition.
    """

    kept = "kept"
    """The tombstone stands: a rule still matches the rebuilt edition,
    or the live ref set it would be judged against could not be read."""


@dataclass(frozen=True)
class _TombstoneReview:
    """What :meth:`KeeperSyncService._review_lifecycle_tombstone` decided."""

    verdict: TombstoneVerdict | None = None
    """How the tombstone was settled, as the outcome reports it.

    ``None`` when the visit did not judge it: a ``manual_delete`` veto,
    a lifecycle tombstone LTD has not rebuilt since, or a service built
    without a tombstone service.
    """

    revived_docverse_row: bool = False
    """Whether clearing the tombstone revived a soft-deleted edition row.

    Only a :attr:`TombstoneVerdict.cleared` review can set it, and only
    for a ``lifecycle_delete`` tombstone whose edition Docverse had
    imported (:attr:`ClearedTombstone.revived_docverse_row
    <docverse_server.services.keeper_sync_tombstone.ClearedTombstone.revived_docverse_row>`).
    A cleared ``lifecycle_preemptive`` tombstone vetoed the LTD edition
    before it was ever imported, so there is no row to revive and the
    visit's import is a first one, not a restore.
    """


_UNJUDGED = _TombstoneReview()
"""The review of a tombstone the visit did not judge, or of no tombstone."""


@dataclass(frozen=True)
class AggregateEditionOutcome:
    """One semver aggregate edition the backfill created or advanced.

    Emitted only when the pass actually moved a row — a freshly created
    ``N`` / ``N.M`` edition, or an existing aggregate whose pointer
    advanced onto this build. The steady state (aggregate already on the
    build, or held back by the version guard) emits nothing, so the
    worker's publish fan-out stays a no-op on repeat polls. An aggregate
    the pass revived from a soft-delete is reported in
    :attr:`EditionSyncOutcome.revived_aggregates` whether or not it also
    moved.
    """

    docverse_edition_id: int
    docverse_slug: str
    docverse_build_id: int
    docverse_build_public_id: str


@dataclass(frozen=True)
class _AggregateReconciled:
    """What one :meth:`KeeperSyncService._ensure_aggregate_edition` did."""

    moved: AggregateEditionOutcome | None = None
    """The aggregate's pointer move onto the build, when there was one."""

    revived: RevivedEdition | None = None
    """The aggregate, when the locate step revived it from a soft-delete."""


_AGGREGATE_UNTOUCHED = _AggregateReconciled()
"""An aggregate the backfill neither moved nor revived."""


@dataclass(frozen=True)
class _AggregateBackfill:
    """What :meth:`KeeperSyncService._backfill_semver_aggregates` did.

    The edition's :attr:`EditionSyncOutcome.aggregate_outcomes` and
    :attr:`EditionSyncOutcome.revived_aggregates`.
    """

    moved: tuple[AggregateEditionOutcome, ...] = ()
    revived: tuple[RevivedEdition, ...] = ()


@dataclass(frozen=True)
class EditionSyncOutcome:
    """What ``sync_edition`` did with one LTD edition.

    ``docverse_project_id`` / ``docverse_project_slug`` are carried on
    every outcome so per-edition consumers (e.g. the worker's
    ``on_edition_synced`` publish-enqueue callback) have the project
    context the publish helper needs without re-querying the project
    store from the closure.

    ``docverse_edition_id`` is ``None`` when the call short-circuited
    on a tombstoned ``keeper_sync_state`` row whose ``docverse_id`` is
    also ``None`` (the ``lifecycle_preemptive`` case writes such rows
    for LTD editions that were never imported), and when the edition's
    slug is reserved by an operator's delete (see :attr:`short_circuited`).
    """

    docverse_edition_id: int | None
    docverse_slug: str
    docverse_project_id: int
    docverse_project_slug: str
    build_outcome: BuildSyncOutcome | None
    short_circuited: bool
    """``True`` when the call returned without importing anything.

    Set by the tombstone short-circuit, which returns before
    ``_ensure_edition`` on the strength of a ``keeper_sync_state`` read
    (and, for a rebuilt lifecycle tombstone the re-evaluation keeps,
    the live ref set the sync already holds), and when
    ``_ensure_edition`` finds the edition's slug reserved by an
    operator's ``manual_delete``. ``sync_project`` reads this to keep
    such a return out of its consecutive-failure accounting: a database
    read succeeds *especially* when LTD is down, so treating it as
    evidence of a healthy edition reset the systemic-failure counter
    mid-outage.

    Deliberately explicit rather than inferred from ``build_outcome is
    None``, which is also true of a legitimately build-less edition that
    really was synced.
    """

    aggregate_outcomes: tuple[AggregateEditionOutcome, ...] = ()
    """Semver aggregates this edition's release build created or moved.

    Empty on every path that did not run the backfill (no build, a
    tombstone short-circuit, a non-semver ref, aggregates switched off)
    and in the steady state where the aggregates already point at the
    build.
    """

    revived_aggregates: tuple[RevivedEdition, ...] = ()
    """Semver aggregates the backfill brought back from a soft-delete.

    A soft-deleted ``N`` / ``N.M`` on the aggregate's own tracking mode,
    deleted by a lifecycle rule or with no recorded reason, is revived
    in place when this edition's release build needs it, as native
    edition tracking revives one (PRD #830). The delete took it off the
    CDN, so the worker announces one ``edition_lifecycle`` ``restore``
    event for each and republishes the ones whose pointer did not move
    onto the build — already there, or held back by the version guard —
    at their current build, when it is still live. A revived aggregate
    whose pointer did move is in :attr:`aggregate_outcomes` too, and
    publishes from there.
    """

    dates_restamped: bool = False
    """``True`` when the visit rewrote a clock to LTD's.

    Set by the final clock transaction of
    :meth:`KeeperSyncService.sync_edition` (PRD #706) when it changed the
    edition's row, its current build's, or one of the semver aggregates
    (``15``, ``15.2``) serving that build. ``False`` when every row
    already carried LTD's dates, on a tombstone short-circuit, and when
    the stamp itself failed — the next visit re-asserts the values
    either way.
    """

    ltd_date_rebuilt: datetime | None = None
    """LTD's ``date_rebuilt`` for the edition, when this visit measured lag.

    Set only when the visit imported a fresh build (``build_outcome``
    not short-circuited) for an edition Docverse already mirrored, or
    as the first import of an edition LTD created after the Docverse
    project (PRD #888) — see :func:`_measures_sync_lag` — so the time
    since it is how long LTD's rebuild took to reach Docverse. The
    worker forwards it as-is into the ``publish_edition`` payloads it
    enqueues from this outcome, the edition's own and those of the
    semver aggregates its release moved, and the ``edition_published``
    event reports ``ltd_lag`` from it (PRD #713); the copy's
    ``BuildCopyReport.ltd_lag_seconds`` is measured from the same value.

    ``None`` on the first import of an edition created before the
    project (a backfill), whose ``date_rebuilt`` dates a rebuild from
    before Docverse mirrored it (years old, perhaps); on a
    short-circuited build, whose rebuild an earlier visit imported; on
    a tombstone short-circuit or a build-less edition; and when LTD
    reports no ``date_rebuilt``. This field is the single decision:
    consumers forward it without re-deriving freshness.
    """

    tombstone_verdict: TombstoneVerdict | None = None
    """How this visit settled the edition's lifecycle tombstone, if at all.

    ``None`` unless the visit re-evaluated a ``lifecycle_*`` tombstone
    on a rebuilt LTD edition (PRD #830).
    :attr:`ProjectSyncResult.tombstones_cleared` and
    :attr:`ProjectSyncResult.tombstones_kept` count it.
    """

    restored: bool = False
    """``True`` when this visit brought back an edition a lifecycle rule
    had retired (PRD #830).

    Set when clearing the visit's lifecycle tombstone revived the
    edition's soft-deleted row, and when ``_ensure_edition`` revived a
    soft-deleted row holding the edition's slug. Such an edition is new
    again to every reader that skips deleted rows, and the reap that
    retired it unpublished it, so the worker publishes one
    ``edition_lifecycle`` ``restore`` event for it and republishes it
    even when its build short-circuited.

    A cleared tombstone alone does not set it. A ``lifecycle_preemptive``
    tombstone vetoed the LTD edition before Docverse imported it, so
    clearing one revives nothing: the visit creates the edition for the
    first time, and :attr:`tombstone_verdict` still reads
    :attr:`TombstoneVerdict.cleared` for the tombstone counts.
    """

    edition_kind: EditionKind | None = None
    """The synced edition's kind; ``None`` when nothing was imported.

    What the worker's ``restore`` event reports for a :attr:`restored`
    edition.
    """

    @property
    def contacted_ltd(self) -> bool:
        """``True`` when this edition's sync actually reached LTD.

        The systemic-failure accounting in :meth:`sync_project` keys off
        this rather than "did the call return without raising". Only work
        that went out to LTD — resolving the build, hashing its bucket
        prefix, copying its objects — is evidence that an outage has
        ended; anything the service could have done with LTD and the
        object store both dark is not.

        Two returns are therefore *neutral* for the breaker rather than
        successful. A tombstone short-circuit returns off a
        ``keeper_sync_state`` read (:attr:`short_circuited`) — and, when
        it judges a rebuilt lifecycle tombstone again, the LTD payload
        already in hand and the sync's live ref set. A build-less
        LTD edition — one whose ``build_url`` is ``None`` — writes its
        edition and state rows and stops, so ``sync_build`` never runs
        and :attr:`build_outcome` stays ``None``. Both succeed
        *especially* during an outage, and treating either as evidence of
        health let a product that interleaves them through its edition
        list defeat the breaker with an alternating fail/reset pattern.

        A short-circuited ``build_outcome`` still counts: ``sync_build``
        short-circuits only *after* resolving the LTD build, which is a
        live LTD round trip.
        """
        return not self.short_circuited and self.build_outcome is not None


@dataclass(frozen=True)
class EditionSyncFailure:
    """One LTD edition whose :meth:`sync_edition` call raised.

    Carries the LTD-side identity rather than the Docverse-side one:
    a failure can fire before the edition has a Docverse row at all
    (an ``AccessDenied`` on the LTD build's objects leaves the edition
    created but the build missing), so the LTD slug/id is the only
    identifier guaranteed to exist. ``error_message`` is ``str(exc)``,
    kept short enough to live in a ``queue_jobs.progress`` JSONB blob;
    the full traceback goes to Sentry and the structured log.
    """

    ltd_edition_id: int
    ltd_edition_slug: str
    error_type: str
    error_message: str


@dataclass(frozen=True)
class ProjectSyncResult:
    """What ``sync_project`` did with one LTD product.

    ``docverse_project_id`` is ``None`` only when the call
    short-circuited on a tombstoned ``keeper_sync_state`` project row
    whose ``docverse_id`` was never populated — practically a
    defensive shape; the only production path that writes a project
    tombstone is the manual-delete chokepoint, which always carries a
    Docverse project id.

    ``edition_failures`` is empty on a clean sync; a non-empty tuple
    means the run was *partial* — those LTD editions raised and were
    skipped, every other edition still synced.

    The five walk fields describe how far this call got through LTD's
    edition list, which is what a keeper-sync job sliced by a
    :class:`~docverse_server.services.keeper_sync.budget.SliceBudget`
    continues from. An unsliced call walks the whole list, so it reports
    every edition visited and ``stopped_at_budget`` false. The
    tombstone short-circuit fetches nothing from LTD and reports zeroes.
    """

    docverse_project_id: int | None
    docverse_project_slug: str
    edition_outcomes: list[EditionSyncOutcome]
    edition_failures: tuple[EditionSyncFailure, ...] = ()

    editions_total: int = 0
    """How many editions LTD lists for the product."""

    editions_visited: int = 0
    """How many editions this call walked past.

    Every edition the loop dealt with counts — synced, failed, or
    skipped as a proactive lifecycle tombstone — because each moves the
    resume cursor on. Editions skipped for sitting at or before
    ``resume_after_ltd_edition_id`` do not: an earlier slice visited
    them.
    """

    editions_remaining: int = 0
    """How many editions this call's walk left unvisited.

    Non-zero only when :attr:`stopped_at_budget` is set: these are the
    editions the next slice of the chain picks up.
    """

    stopped_at_budget: bool = False
    """``True`` when the slice budget ran out with editions left to visit.

    The signal to continue in a new job from
    :attr:`last_visited_ltd_edition_id`. ``False`` whenever the walk
    reached the end of the list, including on every unbudgeted call.
    """

    last_visited_ltd_edition_id: int | None = None
    """LTD id of the last edition this call visited, ``None`` if none.

    The cursor the next slice resumes after.
    """

    @property
    def restamped_edition_count(self) -> int:
        """How many editions this sync moved onto LTD's clock (PRD #706).

        Counts the outcomes whose :attr:`EditionSyncOutcome.dates_restamped`
        is set. Because every visit re-asserts LTD's dates, this is the
        operator's read on the backfill: a full org run over projects
        imported before the clock stamp reports non-zero, and a repeat
        run reports zero once every edition carries LTD's clock. A
        freshly imported edition counts on its import visit only: the
        publish that visit enqueues leaves ``date_updated`` alone (see
        :meth:`EditionStore.set_publish_status`), so the next visit
        finds nothing to restamp.
        """
        return sum(
            1 for outcome in self.edition_outcomes if outcome.dates_restamped
        )

    @property
    def tombstones_cleared(self) -> int:
        """How many lifecycle tombstones this sync lifted (PRD #830).

        Counts the outcomes whose :attr:`EditionSyncOutcome.tombstone_verdict`
        is :attr:`TombstoneVerdict.cleared`: editions LTD rebuilt that no
        lifecycle rule matches any more, imported again by this sync.
        """
        return sum(
            1
            for outcome in self.edition_outcomes
            if outcome.tombstone_verdict is TombstoneVerdict.cleared
        )

    @property
    def tombstones_kept(self) -> int:
        """How many rebuilt editions' lifecycle tombstones this sync upheld.

        Counts the outcomes whose :attr:`EditionSyncOutcome.tombstone_verdict`
        is :attr:`TombstoneVerdict.kept`. A tombstone upheld on a rule
        match is stamped with the rebuild it judged, so the same rebuild
        is not counted again by the next sync; one upheld because the
        live ref set could not be read is.
        """
        return sum(
            1
            for outcome in self.edition_outcomes
            if outcome.tombstone_verdict is TombstoneVerdict.kept
        )


@dataclass(frozen=True)
class _EditionWalk:
    """The LTD editions one :meth:`KeeperSyncService.sync_project` walks."""

    editions: list[LtdEdition]
    """The editions to visit, in visiting order."""

    editions_total: int
    """How many editions LTD lists, including any a cursor skipped."""


@dataclass
class _EditionWalkTally:
    """What :meth:`KeeperSyncService.sync_project`'s edition loop has seen.

    One per call, so every count here — the consecutive-failure breaker
    and the end-of-run zero-import guard included — is per slice.
    """

    outcomes: list[EditionSyncOutcome] = field(default_factory=list)
    failures: list[EditionSyncFailure] = field(default_factory=list)
    consecutive_failures: int = 0
    ltd_successes: int = 0
    systemic_candidates: int = 0
    """Failures whose type leaves an outage possible.

    See :data:`_PERMANENT_EDITION_FAILURE_TYPES` for why a permanent
    fault is excluded from the end-of-run systemic signal, and why the
    last of *these*, not the last failure outright, is what the abort
    chains from.
    """

    last_systemic_candidate: Exception | None = None
    walk: SliceProgress = field(default_factory=SliceProgress)
    """The walk's position, shared with the caller when it passed one."""

    stopped_at_budget: bool = False

    def record_failure(
        self, *, ltd_edition: LtdEdition, exc: Exception
    ) -> None:
        """Count one edition whose sync raised."""
        if not isinstance(exc, _PERMANENT_EDITION_FAILURE_TYPES):
            self.systemic_candidates += 1
            self.last_systemic_candidate = exc
        self.failures.append(
            EditionSyncFailure(
                ltd_edition_id=ltd_edition.ltd_id,
                ltd_edition_slug=ltd_edition.slug,
                error_type=type(exc).__name__,
                error_message=str(exc),
            )
        )
        self.consecutive_failures += 1

    def record_outcome(self, outcome: EditionSyncOutcome) -> None:
        """Count one edition whose sync returned.

        Only an edition that actually reached LTD counts as evidence
        that the fault was per-edition rather than systemic — see
        :attr:`EditionSyncOutcome.contacted_ltd` for why tombstone
        short-circuits and build-less editions are neutral here, exactly
        as a proactively skipped edition is.
        """
        if outcome.contacted_ltd:
            self.consecutive_failures = 0
            self.ltd_successes += 1
        self.outcomes.append(outcome)

    def record_visit(self, ltd_edition: LtdEdition) -> None:
        """Move the resume cursor past an edition the loop dealt with."""
        self.walk.record_visit(ltd_edition.ltd_id)


@dataclass(frozen=True)
class KeeperSyncContext:
    """Bundle of stores and services that ``KeeperSyncService`` reads.

    Grouping the persistence plumbing here keeps the service constructor
    readable: callers pass one ``context`` instead of six individual
    stores, and tests can build a context once and reuse it.
    """

    org_store: OrganizationStore
    project_store: ProjectStore
    project_service: ProjectService
    edition_store: EditionStore
    build_store: BuildStore
    state_store: KeeperSyncStateStore


class KeeperSyncService:
    """Orchestrate sync for one LTD product / edition / build path."""

    def __init__(
        self,
        *,
        session: AsyncSession,
        context: KeeperSyncContext,
        ltd_client: LtdClient,
        copy_callable: CopyCallable,
        manifest_callable: ManifestCallable,
        logger: structlog.stdlib.BoundLogger,
        orphan_reclaim_max_age: timedelta = DEFAULT_ORPHAN_RECLAIM_MAX_AGE,
        tombstone_service: KeeperSyncTombstoneService | None = None,
        binding_resolver: ProjectGitHubBindingResolver | None = None,
        ref_set_fetcher: GitHubRefSetFetcher | None = None,
        lock_service: LockService | None = None,
        copy_retry_delay_seconds: float = DEFAULT_COPY_RETRY_DELAY_SECONDS,
        on_build_copied: BuildCopiedCallback | None = None,
        draft_retirer: DuplicateDraftRetirer | None = None,
        on_project_created: ProjectCreatedCallback | None = None,
    ) -> None:
        self._session = session
        self._org_store = context.org_store
        self._project_store = context.project_store
        self._project_service = context.project_service
        self._edition_store = context.edition_store
        self._build_store = context.build_store
        self._state_store = context.state_store
        self._ltd_client = ltd_client
        self._copy_callable = copy_callable
        self._manifest_callable = manifest_callable
        self._logger = logger
        self._orphan_reclaim_max_age = orphan_reclaim_max_age
        self._tombstone_service = tombstone_service
        self._binding_resolver = binding_resolver
        self._ref_set_fetcher = ref_set_fetcher
        self._lock_service = lock_service
        self._copy_retry_delay_seconds = copy_retry_delay_seconds
        self._on_build_copied = on_build_copied
        self._draft_retirer = draft_retirer
        self._on_project_created = on_project_created

    @property
    def copy_retry_delay_seconds(self) -> float:
        """Wait before re-running a build copy after a transport failure."""
        return self._copy_retry_delay_seconds

    @asynccontextmanager
    async def _edition_update_lock(
        self, *, org_id: int, project_id: int, edition_id: int
    ) -> AsyncGenerator[None]:
        """Hold the ``EDITION_UPDATE`` lock for one edition, if wired.

        The same key the native path takes in
        ``EditionTrackingService._set_current_build_locked`` and in the
        ``publish_edition`` worker, so a project mid-migration — cut
        over to publishing natively but not yet excluded from
        keeper-sync scope, so keeper-sync still polls it — cannot
        interleave two pointer writes on one edition. The lock covers
        the pointer only. The edition's clock is kept apart by rule
        instead: once a native build has replaced the one keeper-sync
        imported, :meth:`_stamp_ltd_clock` stops stamping the edition,
        and LTD's dates no longer apply to it.

        Acquisition follows the DM-54693 convention established by
        ``build_processing`` and ``publish_edition``: resolve the key
        with a read in its own committed transaction, then acquire with
        **no** transaction open. Waiting on ``pg_advisory_lock`` while
        holding row locks would let a native writer that already holds
        the advisory lock block on those rows — a cycle Postgres'
        deadlock detector cannot see, because advisory-lock waits are
        not in its graph.

        Keeper-sync never takes ``BUILD_PROCESSING``, and never nests
        one ``EDITION_UPDATE`` hold inside another (aggregates are
        locked one at a time, in :func:`semver_aggregate_specs` order),
        so there is no ordering to invert against the native path's
        ``BUILD_PROCESSING`` → ``EDITION_UPDATE`` nesting.

        ``lock_service`` is ``None`` on direct unit-test constructions,
        which run unwrapped exactly as ``EditionTrackingService`` does.
        """
        if self._lock_service is None:
            yield
            return
        lock_key = LockKey.for_edition_update(
            org_id=org_id, project_id=project_id, edition_id=edition_id
        )
        async with self._lock_service.acquire(lock_key):
            yield

    async def sync_project(
        self,
        *,
        org_id: int,
        ltd_slug: str,
        on_edition_synced: (
            Callable[[EditionSyncOutcome], Awaitable[None]] | None
        ) = None,
        budget: SliceBudget | None = None,
        resume_after_ltd_edition_id: int | None = None,
        progress: SliceProgress | None = None,
    ) -> ProjectSyncResult:
        """Sync one LTD product (and all its editions) into Docverse.

        Each edition has its own failure boundary: an exception out of
        :meth:`sync_edition` is captured to Sentry, logged with the LTD
        edition's slug/id, recorded on the returned
        :attr:`ProjectSyncResult.edition_failures`, and the loop moves
        on. One unreadable LTD build therefore costs one edition rather
        than every edition behind it in the list — LTD's oldest uploads
        carry no public-read ACL, so a single permanently-``AccessDenied``
        build used to strand the whole project's release history.
        ``edition_failures`` is the partial-success signal (bounded retry
        of transient copy errors is deliberately out of scope here); the
        worker records it on the job's ``progress`` and finishes the job
        ``completed_with_errors``.

        That isolation is bounded by
        :data:`MAX_CONSECUTIVE_EDITION_FAILURES`. A run of that many
        *consecutive* failures is read as a systemic fault — a mid-run
        LTD outage, a dead database — rather than a run of independent
        per-edition ones, and raises
        :exc:`~docverse_server.exceptions.KeeperSyncSystemicFailureError`
        (chained from the last edition's exception) instead of walking
        the remaining editions. Without the abort, a systemic fault
        would mark every remaining edition failed one at a time and
        still let the run roll up green over a 3-of-80 import.

        Only an edition that *reached LTD* resets the counter (see
        :attr:`EditionSyncOutcome.contacted_ltd`), so scattered isolated
        failures keep their per-edition boundary while editions the loop
        did no LTD work for stay invisible to the breaker: an edition in
        ``skip_ltd_ids`` never reaches :meth:`sync_edition`, one whose
        ``keeper_sync_state`` tombstone stands returns a
        ``short_circuited`` outcome without an LTD request, and a
        build-less LTD edition writes its rows without ever resolving a
        build. None of them contacts LTD, so none is evidence that an
        outage has ended.

        The breaker alone cannot catch a whole-infrastructure outage on a
        *small* project: a migrated product typically carries ~20
        editions, so expired object-store credentials or a dead database
        would fail every one of them and still finish under the
        threshold, rolling up ``completed_with_errors`` /
        ``partial_failure`` with nothing imported. A run that ends with
        failures and *no* LTD-contacting outcome therefore raises the
        same :exc:`~docverse_server.exceptions.KeeperSyncSystemicFailureError`
        from the end of the loop, whatever the edition count. Editions
        that succeeded before the failure started keep the run on the
        partial-success path, so the mixed case is unaffected.

        That end-of-run signal is read by failure *type*, not by count:
        a failure in :data:`_PERMANENT_EDITION_FAILURE_TYPES` cannot be
        the outage the check is looking for, so a run whose only
        failures are permanent stays on the partial-success path however
        little it imported. Otherwise the shape the per-edition boundary
        exists for — a product whose surviving edition is permanently
        denied, everything else tombstoned — failed its job on every
        tier tick forever. The abort chains from the last failure that
        *was* a candidate, so the triggering fault on the ``__cause__``
        chain is the systemic evidence rather than an incidental denial
        beside it.

        ``on_edition_synced`` runs once per :meth:`sync_edition` return,
        before the next iteration begins. Callbacks fire after each
        edition's ``session.begin()`` blocks have committed, so they
        may open their own transactions safely. Exceptions raised by
        the callback are caught and logged so a single failure does not
        stop the rest of the project sync; the tail-end self-heal pass
        in the worker picks up any edition the callback failed to act
        on. The default ``None`` preserves all non-worker call sites.

        ``budget`` and ``resume_after_ltd_edition_id`` slice the walk
        for a project too large for one job. The budget's deadline is
        checked before each edition, never during one, so a copy that
        starts inside the budget always finishes; once the deadline has
        passed the loop stops and reports
        :attr:`ProjectSyncResult.stopped_at_budget`, and the next slice
        passes :attr:`ProjectSyncResult.last_visited_ltd_edition_id`
        back as ``resume_after_ltd_edition_id``. A sliced walk visits
        ``main`` first, whatever LTD's order, so the first slice of a
        chain publishes the default edition, and a resumed one skips
        every edition up to and including the cursor without an LTD
        call (see :meth:`_plan_edition_walk`). The consecutive-failure
        breaker and the end-of-run guard both count per slice. With both
        left at ``None`` the call walks the whole list in LTD's order,
        exactly as an unsliced sync always has.

        ``progress``, when given, is kept current as the walk goes (see
        :class:`~docverse_server.services.keeper_sync.budget.SliceProgress`),
        so the caller can read how far the call got even if it never
        returns — the keeper-sync worker records it on a job arq
        cancels mid-slice. It ends up holding the same walk fields the
        result reports.

        Short-circuits before the LTD product fetch when the project's
        ``keeper_sync_state`` row is tombstoned: the operator has
        deleted the project on the Docverse side and the migration
        must not re-import it. Returns a result with empty
        ``edition_outcomes`` so worker post-sync passes (e.g. the
        self-heal pass) iterate nothing.
        """
        async with self._session.begin():
            project_state = await self._state_store.get(
                org_id=org_id,
                resource_type=ResourceType.project,
                ltd_slug=ltd_slug,
                include_tombstoned=True,
            )
        if project_state is not None and project_state.date_tombstoned:
            self._logger.info(
                "Sync short-circuited: project tombstoned",
                ltd_slug=ltd_slug,
                tombstone_reason=project_state.tombstone_reason,
            )
            return ProjectSyncResult(
                docverse_project_id=project_state.docverse_id,
                docverse_project_slug=ltd_slug,
                edition_outcomes=[],
            )

        ltd_product = await self._ltd_client.get_product(ltd_slug)
        async with self._session.begin():
            org, project, created = await self._ensure_project(
                org_id=org_id, ltd_product=ltd_product
            )
        if created:
            await self._report_project_created(project)
        # Resolved once per project and threaded through both kind
        # derivation call sites (the proactive pass and sync_edition)
        # so the rule set is parsed a single time per sync.
        rewrite_rules = _resolve_rewrite_rules(org=org, project=project)
        # Same story for the autocreation config: project-over-org, one
        # resolution per sync, threaded into every sync_edition call.
        autocreation = resolve_edition_autocreation(
            project=project.edition_autocreation,
            org=org.edition_autocreation,
        )
        walk = await self._plan_edition_walk(
            org_id=org.id,
            ltd_slug=ltd_slug,
            sliced=(
                budget is not None or resume_after_ltd_edition_id is not None
            ),
            resume_after_ltd_edition_id=resume_after_ltd_edition_id,
        )
        ltd_editions = walk.editions
        live_refs = _LiveRefsCache()
        skip_ltd_ids = await self._proactive_lifecycle_pass(
            org=org,
            project=project,
            ltd_editions=ltd_editions,
            rewrite_rules=rewrite_rules,
            live_refs=live_refs,
        )
        tracking_live_refs = await self._tracking_live_refs(
            project=project, ltd_editions=ltd_editions, cache=live_refs
        )
        tally = _EditionWalkTally(
            walk=progress if progress is not None else SliceProgress()
        )
        tally.walk.start_walk(
            editions_total=walk.editions_total,
            editions_to_visit=len(ltd_editions),
        )
        for ltd_edition in ltd_editions:
            # Between editions only: an edition that starts inside the
            # budget always finishes, however long its copy runs.
            if budget is not None and budget.exhausted():
                tally.stopped_at_budget = True
                break
            if ltd_edition.ltd_id not in skip_ltd_ids:
                await self._visit_edition(
                    org=org,
                    project=project,
                    ltd_slug=ltd_slug,
                    ltd_edition=ltd_edition,
                    rewrite_rules=rewrite_rules,
                    autocreation=autocreation,
                    live_refs=tracking_live_refs,
                    live_refs_cache=live_refs,
                    tally=tally,
                    on_edition_synced=on_edition_synced,
                )
            tally.record_visit(ltd_edition)
        if tally.stopped_at_budget:
            self._logger.info(
                "Project sync stopped at its slice budget",
                editions_total=walk.editions_total,
                editions_visited=tally.walk.editions_visited,
                editions_remaining=tally.walk.editions_remaining,
                last_visited_ltd_edition_id=(
                    tally.walk.last_visited_ltd_edition_id
                ),
                project_id=project.id,
                project=project.slug,
                ltd_slug=ltd_slug,
            )
        self._guard_zero_import_run(
            project=project, ltd_slug=ltd_slug, tally=tally
        )
        return ProjectSyncResult(
            docverse_project_id=project.id,
            docverse_project_slug=project.slug,
            edition_outcomes=tally.outcomes,
            edition_failures=tuple(tally.failures),
            editions_total=walk.editions_total,
            editions_visited=tally.walk.editions_visited,
            editions_remaining=len(ltd_editions) - tally.walk.editions_visited,
            stopped_at_budget=tally.stopped_at_budget,
            last_visited_ltd_edition_id=tally.walk.last_visited_ltd_edition_id,
        )

    async def _plan_edition_walk(
        self,
        *,
        org_id: int,
        ltd_slug: str,
        sliced: bool,
        resume_after_ltd_edition_id: int | None,
    ) -> _EditionWalk:
        """Fetch the LTD editions this call walks, in the order it walks.

        Without a cursor that is the whole list. An unsliced call keeps
        LTD's order exactly; a sliced one moves ``main`` to the front
        (see :func:`_main_first`).

        With a cursor, only LTD's edition URL list is fetched up front:
        the editions up to and including the cursor in walk order are
        dropped on the strength of their URLs alone, and only the rest
        are fetched — a skipped edition costs no LTD call at all. See
        :meth:`_urls_after_cursor` for how the cursor is placed.
        """
        if resume_after_ltd_edition_id is None:
            ltd_editions = await self._ltd_client.list_editions_for_product(
                ltd_slug
            )
            return _EditionWalk(
                editions=_main_first(ltd_editions) if sliced else ltd_editions,
                editions_total=len(ltd_editions),
            )
        edition_urls = await self._ltd_client.list_edition_urls_for_product(
            ltd_slug
        )
        resume_urls = await self._urls_after_cursor(
            org_id=org_id,
            ltd_slug=ltd_slug,
            edition_urls=edition_urls,
            cursor=resume_after_ltd_edition_id,
        )
        ltd_editions = [
            await self._ltd_client.get_edition_by_url(url)
            for url in resume_urls
        ]
        return _EditionWalk(
            editions=_main_first(ltd_editions),
            editions_total=len(edition_urls),
        )

    async def _urls_after_cursor(
        self,
        *,
        org_id: int,
        ltd_slug: str,
        edition_urls: Sequence[str],
        cursor: int,
    ) -> list[str]:
        """Return the edition URLs a resumed walk visits, in LTD order.

        The walk order is ``main`` first, then LTD's order, so the
        cursor's position depends on which edition is ``main`` — and an
        edition URL does not say. The ``keeper_sync_state`` row an
        earlier visit wrote does, so ``main`` is placed from the
        database (:meth:`_known_main_ltd_id`) rather than LTD. Once
        placed, it sits before every cursor and is never revisited; a
        cursor on ``main`` itself leaves every other edition to walk.

        Two cases fall outside that:

        * A cursor LTD no longer lists (the edition was deleted) gives
          no position to resume from, so the walk starts from the top.
        * With no ``main`` state row — the edition has never been
          synced, or has no ``main`` at all — the cursor is placed in
          LTD's own order, and a ``main`` found after it is visited
          (first) like any edition never synced.

        Editions LTD adds at the tail of its list after the cursor are
        reached. Changes to editions before the cursor are not this
        walk's job; the tier crons pick those up.
        """
        url_by_id = {parse_ltd_id(url): url for url in edition_urls}
        if cursor not in url_by_id:
            self._logger.info(
                "Resume cursor is no longer in LTD's edition list;"
                " walking from the top",
                resume_after_ltd_edition_id=cursor,
                ltd_slug=ltd_slug,
            )
            return list(edition_urls)
        ltd_ids = list(url_by_id)
        main_ltd_id = await self._known_main_ltd_id(
            org_id=org_id, ltd_ids=ltd_ids
        )
        if main_ltd_id is not None:
            ltd_ids = [main_ltd_id] + [
                ltd_id for ltd_id in ltd_ids if ltd_id != main_ltd_id
            ]
        resume_ids = ltd_ids[ltd_ids.index(cursor) + 1 :]
        return [url_by_id[ltd_id] for ltd_id in resume_ids]

    async def _known_main_ltd_id(
        self, *, org_id: int, ltd_ids: Sequence[int]
    ) -> int | None:
        """Return the LTD id of ``main`` among *ltd_ids*, if ever synced.

        Read from the ``keeper_sync_state`` edition rows, which record
        each LTD edition's slug from the visit that wrote them, so it
        costs one query rather than an LTD fetch. Tombstoned rows count:
        a tombstone keeps the slug.
        """
        async with self._session.begin():
            state_rows = await self._state_store.list_for_org(
                org_id=org_id,
                resource_type=ResourceType.edition,
                ltd_ids=ltd_ids,
                include_tombstoned=True,
            )
        return next(
            (row.ltd_id for row in state_rows if is_ltd_main(row.ltd_slug)),
            None,
        )

    async def _visit_edition(
        self,
        *,
        org: Organization,
        project: Project,
        ltd_slug: str,
        ltd_edition: LtdEdition,
        rewrite_rules: Sequence[AnySlugRewriteRule],
        autocreation: EditionAutocreationConfig,
        live_refs: frozenset[str] | None,
        live_refs_cache: _LiveRefsCache,
        tally: _EditionWalkTally,
        on_edition_synced: (
            Callable[[EditionSyncOutcome], Awaitable[None]] | None
        ),
    ) -> None:
        """Sync one edition inside its failure boundary, onto *tally*.

        A raising :meth:`sync_edition` is captured, logged, and recorded
        as an isolated failure, unless it completes a run of
        :data:`MAX_CONSECUTIVE_EDITION_FAILURES`, which raises
        :exc:`~docverse_server.exceptions.KeeperSyncSystemicFailureError`
        out of :meth:`sync_project`. A returned outcome is recorded and
        handed to ``on_edition_synced``, whose own failures are logged
        and swallowed.
        """
        try:
            outcome = await self.sync_edition(
                org_id=org.id,
                org_slug=org.slug,
                project=project,
                ltd_edition=ltd_edition,
                rewrite_rules=rewrite_rules,
                autocreation=autocreation,
                live_refs=live_refs,
                live_refs_cache=live_refs_cache,
            )
        except Exception as exc:
            sentry_sdk.capture_exception(exc)
            self._logger.exception(
                "Edition sync failed; skipping edition and continuing",
                ltd_edition_id=ltd_edition.ltd_id,
                ltd_edition_slug=ltd_edition.slug,
                project_id=project.id,
                project=project.slug,
            )
            tally.record_failure(ltd_edition=ltd_edition, exc=exc)
            consecutive_failures = tally.consecutive_failures
            if consecutive_failures >= MAX_CONSECUTIVE_EDITION_FAILURES:
                recent = [
                    failure.ltd_edition_slug
                    for failure in tally.failures[-consecutive_failures:]
                ]
                self._logger.exception(
                    "Aborting project sync: consecutive edition failures"
                    " indicate a systemic outage",
                    consecutive_failures=consecutive_failures,
                    failed_ltd_edition_slugs=recent[
                        :MAX_REPORTED_EDITION_SLUGS
                    ],
                    project_id=project.id,
                    project=project.slug,
                    ltd_slug=ltd_slug,
                )
                raise KeeperSyncSystemicFailureError(
                    ltd_slug=ltd_slug,
                    consecutive_failures=consecutive_failures,
                    failed_ltd_edition_slugs=recent,
                ) from exc
            return
        tally.record_outcome(outcome)
        if on_edition_synced is None:
            return
        try:
            await on_edition_synced(outcome)
        except Exception as exc:
            sentry_sdk.capture_exception(exc)
            self._logger.exception(
                "on_edition_synced callback raised; continuing",
                docverse_slug=outcome.docverse_slug,
            )

    def _guard_zero_import_run(
        self,
        *,
        project: Project,
        ltd_slug: str,
        tally: _EditionWalkTally,
    ) -> None:
        """Fail a run that imported nothing, unless every fault is permanent.

        The end-of-loop half of the systemic signal (the mid-list half
        is the consecutive-failure breaker): a project that finished its
        edition list with failures and no LTD-contacting outcome
        imported nothing, which the consecutive breaker cannot catch on
        a project smaller than its threshold.

        ``tally.systemic_candidates`` counts only failures whose type
        leaves an outage possible — see
        :data:`_PERMANENT_EDITION_FAILURE_TYPES`. Zero of them means the
        run is *degraded*, not systemic: replaying it would fail exactly
        the same way, so raising here would hand the tier cron a job it
        re-fails every five minutes forever instead of the
        ``completed_with_errors`` / ``edition_failures`` partial-success
        path built for a permanently unreadable edition.

        The tally is one slice's, so a sliced sync applies the guard per
        slice. A slice that stopped at its budget before attempting any
        edition — nothing but resume-cursor skips behind it — has no
        failures, and reads as "nothing attempted" rather than as an
        outage.
        """
        failures = tally.failures
        if not failures or tally.ltd_successes > 0:
            return
        systemic_candidates = tally.systemic_candidates
        failed_slugs = [failure.ltd_edition_slug for failure in failures]
        reported_slugs = failed_slugs[:MAX_REPORTED_EDITION_SLUGS]
        if systemic_candidates == 0:
            self._logger.warning(
                "Project sync imported nothing; every failure is a"
                " permanent per-edition fault",
                edition_failure_count=len(failures),
                failed_ltd_edition_slugs=reported_slugs,
                project_id=project.id,
                project=project.slug,
                ltd_slug=ltd_slug,
            )
            return
        self._logger.error(
            "Failing project sync: every attempted edition failed",
            edition_failure_count=len(failures),
            systemic_candidate_count=systemic_candidates,
            failed_ltd_edition_slugs=reported_slugs,
            project_id=project.id,
            project=project.slug,
            ltd_slug=ltd_slug,
        )
        raise KeeperSyncSystemicFailureError(
            ltd_slug=ltd_slug,
            consecutive_failures=len(failures),
            failed_ltd_edition_slugs=failed_slugs,
            message=(
                f"Aborting keeper sync for LTD product {ltd_slug}: all"
                f" {len(failures)} attempted editions failed (editions:"
                f" {format_ltd_edition_slugs(failed_slugs)}), so nothing"
                " was imported — a systemic outage rather than"
                " per-edition faults"
            ),
        ) from tally.last_systemic_candidate

    async def _proactive_lifecycle_pass(
        self,
        *,
        org: Organization,
        project: Project,
        ltd_editions: list[LtdEdition],
        live_refs: _LiveRefsCache,
        rewrite_rules: Sequence[AnySlugRewriteRule] = (),
    ) -> set[int]:
        """Tombstone LTD editions a lifecycle rule would delete on import.

        Runs once per :meth:`sync_project` invocation, between the LTD
        editions list and the per-edition fan-out. For every LTD edition
        that has no Docverse row and no existing tombstone, builds a
        transient domain :class:`Edition` and runs
        :func:`evaluate_lifecycle` filtered to ``draft_inactivity`` and
        ``ref_deleted``; ``build_history_orphan`` is excluded because it
        matches against the Docverse build-history chain that only
        exists post-import (the post-import ``lifecycle_eval`` pass owns
        it).

        Returns the set of LTD edition ids the caller must skip — those
        are tombstoned ``lifecycle_preemptive`` and never reach
        ``sync_edition``. An empty set means "nothing tombstoned
        proactively; iterate every LTD edition normally." An edition
        tombstoned on an earlier visit is not judged here: it reaches
        ``sync_edition``, which judges a lifecycle tombstone again once
        LTD has rebuilt the edition (PRD #830).

        The proactive pass is a no-op when any of ``tombstone_service``,
        ``binding_resolver``, or ``ref_set_fetcher`` is unconfigured —
        the production factory wires all three; tests that exercise
        only the non-proactive paths can omit them.

        The per-project GitHub ref pre-fetch happens here (once,
        outside any open write transaction, into the caller's
        *live_refs* cache) and is shared across every edition — and
        with ``__main``'s default-branch tracking, which reads the same
        cache. A ``RepositoryNotAccessibleError``,
        ``EmptyRepositoryError``, or ``RepositoryRefFetchError`` is
        caught, logged, and downgrades the pass — ``ref_deleted`` cannot
        match without ``live_refs``, so those projects fall through to
        KEEP and the regular ``git_ref_audit`` cron catches up on its own
        schedule. A project without an installation token is downgraded
        the same way, but without a GitHub request (see
        :meth:`_fetch_live_refs`).
        """
        if (
            self._tombstone_service is None
            or self._binding_resolver is None
            or self._ref_set_fetcher is None
        ):
            return set()
        if not ltd_editions:
            return set()
        rule_set = filter_rule_set(
            resolve_rule_set(
                org_rules=org.lifecycle_rules,
                project_rules=project.lifecycle_rules,
            ),
            include=(DraftInactivityRule, RefDeletedRule),
        )
        if not rule_set.root:
            return set()

        # Pre-load state rows for this project's LTD editions in one
        # round-trip. We need both ``date_tombstoned`` (skip already-
        # vetoed editions so we do not overwrite the recorded reason;
        # ``sync_edition`` re-judges them on a rebuild)
        # and ``docverse_id`` (skip already-imported editions — the
        # regular ``lifecycle_eval`` pass owns those, and the transient
        # built from LTD metadata could not see ``lifecycle_exempt`` or
        # other Docverse-side state).
        ltd_ids = [e.ltd_id for e in ltd_editions]
        async with self._session.begin():
            state_rows = await self._state_store.list_for_org(
                org_id=org.id,
                resource_type=ResourceType.edition,
                ltd_ids=ltd_ids,
                include_tombstoned=True,
            )
        state_by_ltd_id = {
            row.ltd_id: row for row in state_rows if row.ltd_id is not None
        }

        refs = await self._live_refs(project=project, cache=live_refs)
        now = _now()
        skip_ltd_ids: set[int] = set()
        for ltd_edition in ltd_editions:
            state = state_by_ltd_id.get(ltd_edition.ltd_id)
            if state is not None and (
                state.date_tombstoned is not None
                or state.docverse_id is not None
            ):
                continue
            transient = _transient_edition_from_ltd(
                ltd_edition=ltd_edition,
                project_id=project.id,
                rewrite_rules=rewrite_rules,
            )
            if transient is None:
                continue
            decision = evaluate_lifecycle(
                rule_set=rule_set,
                context=LifecycleEvaluationContext(
                    editions=[transient],
                    builds=[],
                    edition_build_history=[],
                    now=now,
                    live_refs=refs,
                ),
            )
            matched_rule = decision.edition_matches.get(transient.id)
            if matched_rule is None:
                continue
            async with self._session.begin():
                await self._tombstone_service.record(
                    org_id=org.id,
                    resource_type=ResourceType.edition,
                    ltd_id=ltd_edition.ltd_id,
                    ltd_slug=ltd_edition.slug,
                    reason=TombstoneReason.lifecycle_preemptive,
                    note=matched_rule,
                )
            self._logger.info(
                "Proactive lifecycle delete: tombstoning LTD edition",
                ltd_edition_id=ltd_edition.ltd_id,
                ltd_edition_slug=ltd_edition.slug,
                rule_type=matched_rule,
                org_id=org.id,
                project_id=project.id,
                project=project.slug,
            )
            skip_ltd_ids.add(ltd_edition.ltd_id)
        return skip_ltd_ids

    async def _tracking_live_refs(
        self,
        *,
        project: Project,
        ltd_editions: Sequence[LtdEdition],
        cache: _LiveRefsCache,
    ) -> frozenset[str] | None:
        """Return the live ref set the editions' tracking should read.

        LTD's ``main`` edition follows the project's default branch once
        its own ref is gone (PRD #721), which only the live ref set can
        tell. The proactive lifecycle pass has usually fetched it
        already; a project with no lifecycle rules has not, and pays the
        round-trip here only when LTD's ref differs from a known default
        branch — see
        :func:`~docverse_server.services.keeper_sync.mappers.tracking_reads_live_refs`.
        """
        if cache.fetched or not any(
            tracking_reads_live_refs(
                ltd_edition, default_branch=project.github_default_branch
            )
            for ltd_edition in ltd_editions
        ):
            return cache.refs
        return await self._live_refs(project=project, cache=cache)

    async def _live_refs(
        self, *, project: Project, cache: _LiveRefsCache
    ) -> frozenset[str] | None:
        """Return the project's live ref set, fetching it on first use.

        ``None`` when the GitHub collaborators are unconfigured, and
        otherwise whatever :meth:`_fetch_live_refs` answers. The answer
        is cached either way — a failed read flagged on
        :attr:`_LiveRefsCache.failed` — so one sync costs at most one
        GitHub round-trip. Like :meth:`_fetch_live_refs`, must not be
        called inside ``session.begin()``.
        """
        if not cache.fetched:
            cache.fetched = True
            if (
                self._binding_resolver is not None
                and self._ref_set_fetcher is not None
            ):
                await self._fetch_live_refs(project=project, cache=cache)
        return cache.refs

    async def _fetch_live_refs(
        self, *, project: Project, cache: _LiveRefsCache
    ) -> None:
        """Resolve binding + fetch the project's live ref set into *cache*.

        Leaves ``cache.refs`` ``None`` when the project has no GitHub
        binding (the ``ref_deleted`` rule simply does not fire) or when
        the GitHub round-trip fails — both are accepted "rule disabled,
        KEEP wins" outcomes for the lifecycle passes. Only the failed
        round-trip (:class:`RepositoryRefFetchError`) also sets
        ``cache.failed``: the lifecycle tombstone re-evaluation reads it
        to keep a veto it cannot judge instead of lifting it.
        ``draft_inactivity`` is unaffected because it does not read
        ``live_refs``, and ``__main`` keeps LTD's tracked ref because a
        missing set is no evidence that ref is gone. Otherwise, how the
        round-trip ended sets only the log line: a repository GitHub
        will not show (404) is an info line, a failed read a warning.

        A repository with no commits yet, whose ref endpoints GitHub
        answers with 409 (:class:`EmptyRepositoryError`, PRD #821), also
        leaves ``None``, with only a debug line: it is a state of the
        repository rather than a failed read, so it is caught ahead of
        :class:`RepositoryRefFetchError` and writes no warning. Nothing
        is recorded for it; the first sync after its first push reads
        its ref set with no other change.

        A binding without an installation token (no
        ``github_installation_id`` recorded yet) also leaves ``None``,
        before any GitHub request and with only a debug line (PRD #817).
        Reading it anonymously would draw on GitHub's unauthenticated
        budget of 60 requests an hour per source address, which every
        pod behind the same Cloud NAT address shares, and fail as a
        403/429 warning once that budget is spent. The project's ref set
        is read from the first sync after its resolve records an
        installation id, as ``git_ref_audit`` does.

        ``ProjectGitHubBindingResolver.resolve`` owns its own short
        read transaction and mints the GitHub installation token
        *after* that transaction has closed; the caller must therefore
        **not** wrap this method in ``session.begin()``. Mirrors
        :func:`git_ref_audit._fetch_refs_per_project`.
        """
        if self._binding_resolver is None or self._ref_set_fetcher is None:
            msg = (
                "_fetch_live_refs requires binding_resolver and "
                "ref_set_fetcher to be configured; caller must "
                "short-circuit when they are None"
            )
            raise KeeperSyncInvariantError(msg)
        binding = await self._binding_resolver.resolve(project.id)
        if binding is None:
            return
        if binding.auth is None:
            self._logger.debug(
                "Keeper sync: project has no GitHub App installation, live"
                " refs unavailable for this pass",
                owner=binding.owner,
                repo=binding.repo,
                project_id=project.id,
                project=project.slug,
            )
            return
        try:
            ref_set = await self._ref_set_fetcher.fetch(
                owner=binding.owner,
                repo=binding.repo,
                auth=binding.auth,
                logger=self._logger,
            )
        except RepositoryNotAccessibleError as exc:
            self._logger.info(
                "Keeper sync: GitHub repository not accessible, live"
                " refs unavailable for this pass",
                owner=exc.owner,
                repo=exc.repo,
                installation_id=binding.installation_id,
                project_id=project.id,
                project=project.slug,
            )
            return
        except EmptyRepositoryError as exc:
            self._logger.debug(
                "Keeper sync: GitHub repository is empty, live refs"
                " unavailable for this pass",
                owner=exc.owner,
                repo=exc.repo,
                installation_id=binding.installation_id,
                project_id=project.id,
                project=project.slug,
            )
            return
        except RepositoryRefFetchError as exc:
            self._logger.warning(
                "Keeper sync: GitHub ref fetch failed, live refs"
                " unavailable for this pass",
                owner=exc.owner,
                repo=exc.repo,
                installation_id=binding.installation_id,
                project_id=project.id,
                project=project.slug,
                error=str(exc),
            )
            cache.failed = True
            return
        cache.refs = ref_set.all

    async def _report_project_created(self, project: Project) -> None:
        """Hand ``on_project_created`` a project this sync created, if wired.

        Called once the transaction that created the project has
        committed, so the hook may open transactions of its own and any
        job it enqueues finds the row. Like ``on_build_copied``, the hook
        is a side channel that may not decide the sync's fate: whatever
        it raises is sent to Sentry and logged, and the sync carries on
        to the project's editions.
        """
        if self._on_project_created is None:
            return
        try:
            await self._on_project_created(project)
        except Exception as exc:
            sentry_sdk.capture_exception(exc)
            self._logger.exception(
                "on_project_created callback raised; continuing",
                project_id=project.id,
                project=project.slug,
            )

    async def _ensure_project(
        self, *, org_id: int, ltd_product: LtdProduct
    ) -> tuple[Organization, Project, bool]:
        """Return ``(org, project, created)``, creating the project if missing.

        ``created`` is `True` only when this call created the project.
        """
        org = await self._org_store.get_by_id(org_id)
        if org is None:
            msg = f"Organization id={org_id} not found"
            raise NotFoundError(msg)
        existing = await self._project_store.get_by_slug(
            org_id=org_id, slug=ltd_product.slug
        )
        if existing is None:
            # LTD ``doc_repo`` is almost always a github.com URL; route
            # it into the structured ``github`` binding (the single
            # source of truth) and leave ``source_url`` for the rare
            # non-GitHub repo. The ProjectCreate validator rejects a
            # github.com ``source_url`` outright, so this split is
            # mandatory, not cosmetic.
            doc_repo = str(ltd_product.doc_repo)
            parsed = parse_github_url(doc_repo)
            if parsed is not None:
                owner, repo = parsed
                github = ProjectGitHubBindingCreate(owner=owner, repo=repo)
                source_url = None
            else:
                github = None
                source_url = doc_repo
            org, project, _ = await self._project_service.create(
                org_slug=org.slug,
                data=ProjectCreate(
                    slug=ltd_product.slug,
                    title=ltd_product.title,
                    source_url=source_url,
                    github=github,
                    default_edition=DefaultEditionConfig(
                        tracking_mode=TrackingMode.git_ref,
                        tracking_params={"git_ref": FALLBACK_DEFAULT_BRANCH},
                    ),
                ),
            )
        else:
            project = existing
        await self._state_store.upsert(
            org_id=org_id,
            resource_type=ResourceType.project,
            ltd_slug=ltd_product.slug,
            docverse_id=project.id,
            date_last_synced=_now(),
        )
        return org, project, existing is None

    async def sync_edition(
        self,
        *,
        org_id: int,
        project: Project,
        ltd_edition: LtdEdition,
        org_slug: str | None = None,
        rewrite_rules: Sequence[AnySlugRewriteRule] = (),
        autocreation: EditionAutocreationConfig | None = None,
        live_refs: frozenset[str] | None = None,
        live_refs_cache: _LiveRefsCache | None = None,
    ) -> EditionSyncOutcome:
        """Sync one LTD edition (and its current build) into Docverse.

        ``rewrite_rules`` are the project's resolved slug-rewrite rules,
        consulted when deriving the edition's kind for ``git_refs`` /
        ``manual`` editions. The empty default still picks up the
        built-in version heuristics.

        ``live_refs`` is the repository's live ref set when
        :meth:`sync_project` fetched one. With the project's
        ``github_default_branch``, it lets LTD's ``main`` edition follow
        a default-branch rename LTD never heard of (PRD #721) — see
        :class:`~docverse_server.services.keeper_sync.mappers.TrackingDerivationSource`.
        ``None`` is no evidence either way: a ``__main`` another trigger
        already converged on the default branch stays there, and every
        other edition maps exactly as LTD reports it. ``__main``'s
        tracking is written under its ``EDITION_UPDATE`` lock — see
        :meth:`_converge_main_tracking`.

        ``autocreation`` is the project's resolved edition-autocreation
        config, which gates the semver aggregate backfill;
        :meth:`sync_project` resolves it project-over-org once per
        project and passes it in. ``None`` falls back to the built-in
        defaults for the direct callers that do not resolve it.

        Short-circuits *before* ``_ensure_edition`` runs when the
        edition's ``keeper_sync_state`` row is tombstoned, unless the
        tombstone is a lifecycle one that LTD's rebuild of the edition
        has overtaken: :meth:`_review_lifecycle_tombstone` judges such a
        tombstone again (PRD #830), and when no lifecycle rule matches
        the rebuilt edition any more it clears the tombstone — reviving
        a ``lifecycle_delete`` edition's soft-deleted row — and this
        visit goes on to import the edition. ``live_refs_cache`` is the
        sync's cache of the project's live ref set that judgement reads
        (:meth:`sync_project` passes its own); a direct caller without
        one gets a cache seeded from ``live_refs`` when given, and
        otherwise fetched on demand. A lifecycle tombstone LTD has not
        rebuilt since is not judged, but its row's ``date_last_synced``
        is stamped so ``tier_other`` ages it from this visit (see
        :meth:`_stamp_unjudged_tombstone`). A ``manual_delete``
        tombstone is never judged again: an operator's delete is a
        permanent veto.

        A soft-deleted row still holding the edition's slug — the
        canonical Docverse uniqueness index ignores ``date_deleted`` —
        is settled by :meth:`EditionStore.revive_or_create
        <docverse_server.storage.edition_store.EditionStore.revive_or_create>`
        inside ``_ensure_edition``: revived in place when a lifecycle
        rule (or nothing on record) deleted it, and left deleted when an
        operator did, in which case the visit imports nothing, records
        the operator's veto as a ``manual_delete`` tombstone on the LTD
        edition's state row (see :meth:`_record_edition`), and logs a
        warning that later visits, short-circuited on that tombstone,
        do not repeat. Either way the slug clash no longer raises "lost
        ON CONFLICT race".
        """
        async with self._session.begin():
            edition_state = await self._state_store.get(
                org_id=org_id,
                resource_type=ResourceType.edition,
                ltd_id=ltd_edition.ltd_id,
                include_tombstoned=True,
            )
        review = _UNJUDGED
        if edition_state is not None and edition_state.date_tombstoned:
            review = await self._review_lifecycle_tombstone(
                org_id=org_id,
                project=project,
                ltd_edition=ltd_edition,
                state=edition_state,
                rewrite_rules=rewrite_rules,
                live_refs_cache=(
                    live_refs_cache
                    if live_refs_cache is not None
                    else _LiveRefsCache(
                        fetched=live_refs is not None, refs=live_refs
                    )
                ),
            )
            if review.verdict is not TombstoneVerdict.cleared:
                self._logger.info(
                    "Sync short-circuited: edition tombstoned",
                    ltd_edition_id=ltd_edition.ltd_id,
                    ltd_edition_slug=ltd_edition.slug,
                    tombstone_reason=edition_state.tombstone_reason,
                )
                return EditionSyncOutcome(
                    docverse_edition_id=edition_state.docverse_id,
                    docverse_slug=derive_edition_slug(ltd_edition.slug),
                    docverse_project_id=project.id,
                    docverse_project_slug=project.slug,
                    build_outcome=None,
                    short_circuited=True,
                    tombstone_verdict=review.verdict,
                )

        # ``manual`` editions need the published build's git_refs to
        # synthesize a Docverse ``git_ref`` tracking pair. Other modes
        # ignore the build for mapping; we skip the extra fetch when we
        # can.
        ltd_build_for_mapping: LtdBuild | None = None
        if (
            ltd_edition.mode == LtdEditionMode.manual
            and ltd_edition.build_url is not None
        ):
            ltd_build_for_mapping = await self._ltd_client.get_build_by_url(
                str(ltd_edition.build_url)
            )

        docverse_slug = derive_edition_slug(ltd_edition.slug)
        if docverse_slug == DEFAULT_EDITION_SLUG:
            # Written here, under the edition's lock, rather than by
            # ``_ensure_edition`` inside the transaction below: this
            # service takes an advisory lock only with no transaction
            # open (see ``_edition_update_lock``).
            tracking = await self._converge_main_tracking(
                org_id=org_id,
                project=project,
                ltd_edition=ltd_edition,
                ltd_build=ltd_build_for_mapping,
                live_refs=live_refs,
            )
        else:
            tracking = _derive_tracking(
                ltd_edition,
                ltd_build=ltd_build_for_mapping,
                default_branch=project.github_default_branch,
                live_refs=live_refs,
                current=None,
            )
        kind_derivation = derive_edition_kind(
            ltd_edition,
            git_ref=tracking.tracking_params.get("git_ref"),
            rules=rewrite_rules,
        )
        self._logger.debug(
            "Derived keeper-sync edition tracking and kind",
            ltd_edition_id=ltd_edition.ltd_id,
            ltd_edition_slug=ltd_edition.slug,
            ltd_mode=ltd_edition.mode,
            ltd_tracked_refs=ltd_edition.tracked_refs,
            tracking_mode=tracking.tracking_mode.value,
            git_ref=tracking.tracking_params.get("git_ref"),
            tracking_source=tracking.source.value,
            default_branch=project.github_default_branch,
            edition_kind=kind_derivation.kind.value,
            kind_source=kind_derivation.source.value,
            kind_detail=kind_derivation.detail,
            docverse_slug=docverse_slug,
            project_id=project.id,
        )

        # ``annotations`` replaces wholesale on upsert, so the aggregate
        # convergence marker has to be carried forward here or every
        # sync would erase it and re-run the backfill it records.
        annotations: dict[str, Any] = {
            "ltd_mode": ltd_edition.mode,
            "ltd_tracked_refs": ltd_edition.tracked_refs,
        }
        backfilled_build_id = _aggregates_backfilled_build_id(edition_state)
        if backfilled_build_id is not None:
            annotations[_AGGREGATES_BACKFILLED_BUILD_ID_KEY] = (
                backfilled_build_id
            )

        ensured = await self._record_edition(
            state_key=_EditionStateKey(
                org_id=org_id,
                ltd_id=ltd_edition.ltd_id,
                ltd_slug=ltd_edition.slug,
                annotations=annotations,
            ),
            project_id=project.id,
            ltd_edition=ltd_edition,
            docverse_slug=docverse_slug,
            kind_derivation=kind_derivation,
            tracking=tracking,
        )
        if isinstance(ensured, ReservedSlug):
            # Not a failure: the operator's delete is the veto, and the
            # native path skips a build for this slug the same way.
            # ``_record_edition`` recorded it as a ``manual_delete``
            # tombstone, so this is the edition's one warning: every
            # later visit short-circuits on that tombstone instead.
            self._logger.warning(
                "Edition slug reserved by manual delete; LTD edition not"
                " imported",
                ltd_edition_id=ltd_edition.ltd_id,
                ltd_edition_slug=ltd_edition.slug,
                docverse_slug=docverse_slug,
                edition_id=ensured.edition.id,
                project_id=project.id,
                project=project.slug,
            )
            return EditionSyncOutcome(
                docverse_edition_id=None,
                docverse_slug=docverse_slug,
                docverse_project_id=project.id,
                docverse_project_slug=project.slug,
                build_outcome=None,
                short_circuited=True,
                tombstone_verdict=review.verdict,
            )
        edition = ensured.edition
        # Outside the transaction above: the kind convergence write takes
        # the edition's advisory lock, and this service acquires those
        # with no transaction open (see ``_edition_update_lock``).
        edition = await self._refresh_kind(
            org_id=org_id,
            edition=edition,
            kind_derivation=kind_derivation,
        )

        # Decided once, here, while ``edition`` still carries its
        # pre-visit build: both lag fields read it, the copy report's
        # through ``sync_build`` and the outcome's below.
        ltd_lag_since = (
            ltd_edition.date_rebuilt
            if _measures_sync_lag(
                edition_state,
                edition,
                ltd_edition=ltd_edition,
                project=project,
            )
            else None
        )
        build_outcome: BuildSyncOutcome | None = None
        backfill = _AggregateBackfill()
        if ltd_edition.build_url is not None:
            build_outcome = await self.sync_build(
                org_id=org_id,
                org_slug=org_slug,
                project=project,
                edition=edition,
                ltd_edition=ltd_edition,
                ltd_build=ltd_build_for_mapping,
                ltd_lag_since=ltd_lag_since,
            )
            if (
                build_outcome.docverse_build_id is not None
                # Steady state: the aggregates were already reconciled
                # against this very build, so there is nothing to look
                # at. See ``_AGGREGATES_BACKFILLED_BUILD_ID_KEY`` — this
                # is the check that keeps an unchanged 80-release
                # project from paying 80 transactions per poll, and it
                # compares build ids rather than reading
                # ``short_circuited`` so both the one-time heal and
                # ``sync_build``'s converged-on-an-existing-build path
                # (short-circuited, yet a *different* build id) still
                # run.
                and backfilled_build_id != build_outcome.docverse_build_id
            ):
                # The backfill runs after ``sync_build`` has committed the
                # build row and repointed the edition, so the edition's
                # import is already durable by the time we get here.
                # Letting a backfill error escape would hand the whole
                # edition to ``sync_project``'s per-edition boundary:
                # no outcome is emitted, so ``on_edition_synced`` never
                # enqueues the publish and the tail-end self-heal (which
                # iterates only ``edition_outcomes``) cannot recover it —
                # a fully-imported edition would be reported failed and
                # its CDN pointer never published this run. Swallow it
                # here instead, exactly as the ``on_edition_synced``
                # callback's failures are swallowed in ``sync_project``:
                # the aggregates are a derived nicety, and the next poll
                # re-runs the backfill for this build anyway.
                try:
                    backfill = await self._backfill_semver_aggregates(
                        project_id=project.id,
                        git_ref=tracking.tracking_params.get("git_ref"),
                        build_id=build_outcome.docverse_build_id,
                        autocreation=(
                            autocreation or DEFAULT_EDITION_AUTOCREATION
                        ),
                        state_key=_EditionStateKey(
                            org_id=org_id,
                            ltd_id=ltd_edition.ltd_id,
                            ltd_slug=ltd_edition.slug,
                            annotations=annotations,
                        ),
                    )
                except Exception as exc:
                    sentry_sdk.capture_exception(exc)
                    self._logger.exception(
                        "Semver aggregate backfill failed; edition sync"
                        " still succeeded",
                        ltd_edition_id=ltd_edition.ltd_id,
                        ltd_edition_slug=ltd_edition.slug,
                        docverse_slug=edition.slug,
                        project_id=project.id,
                        project=project.slug,
                    )

        # Last: the kind convergence and ``sync_build``'s repoint both
        # write this edition's row through the ORM, whose ``onupdate``
        # moves ``date_updated`` back to now, and the aggregate backfill
        # does the same to ``15`` / ``15.2``, so a stamp any earlier in
        # the visit would not survive them. See :meth:`_stamp_ltd_clock`.
        dates_restamped = await self._stamp_ltd_clock(
            edition=edition,
            ltd_edition=ltd_edition,
            build_outcome=build_outcome,
            git_ref=tracking.tracking_params.get("git_ref"),
        )

        return EditionSyncOutcome(
            docverse_edition_id=edition.id,
            # Report the *persisted* edition's slug, not the keeper-derived
            # ``docverse_slug``. When ``_ensure_edition`` adopts a
            # differently-slugged native edition on the same git_ref (PRD
            # #409: native ``tickets-DM-54686`` vs keeper ``DM-54686``), the
            # two disagree. Both publish paths key off
            # ``outcome.docverse_slug`` via ``get_by_slug``
            # (publish_edition / _resolve_self_heal_target), so reporting the
            # keeper slug would miss the row — the build would fail to
            # publish (NotFoundError) or be silently skipped.
            docverse_slug=edition.slug,
            docverse_project_id=project.id,
            docverse_project_slug=project.slug,
            build_outcome=build_outcome,
            short_circuited=False,
            aggregate_outcomes=backfill.moved,
            revived_aggregates=backfill.revived,
            dates_restamped=dates_restamped,
            tombstone_verdict=review.verdict,
            # Only a revived row is a restore: clearing a
            # ``lifecycle_preemptive`` veto revives nothing, so the import
            # is the edition's first.
            restored=review.revived_docverse_row or ensured.revived,
            edition_kind=edition.kind,
            # A short-circuited build imported nothing this visit, so
            # there is no lag to report however known the edition is.
            ltd_date_rebuilt=(
                ltd_lag_since
                if build_outcome is not None
                and not build_outcome.short_circuited
                else None
            ),
        )

    async def _review_lifecycle_tombstone(
        self,
        *,
        org_id: int,
        project: Project,
        ltd_edition: LtdEdition,
        state: KeeperSyncState,
        rewrite_rules: Sequence[AnySlugRewriteRule],
        live_refs_cache: _LiveRefsCache,
    ) -> _TombstoneReview:
        """Judge a rebuilt edition's lifecycle tombstone again (PRD #830).

        Lifecycle rules retire an edition for its age or its deleted
        ref, and both can change: the author pushes again, LTD rebuilds
        the edition. Tombstones once vetoed every later visit whatever
        their reason, so a rebuilt draft never came back. Here a
        ``lifecycle_preemptive`` or ``lifecycle_delete`` tombstone is
        judged again — but only once LTD's rebuild (``date_rebuilt`` as
        :func:`~docverse_server.services.keeper_sync.mappers.derive_edition_dates`
        reads it) is later than the row's ``date_rebuilt_seen``, or its
        ``date_tombstoned`` when the row never saw one. Without a newer
        rebuild, or for a ``manual_delete`` veto, this returns a review
        with no verdict (:data:`_UNJUDGED`) and the caller
        short-circuits as before; a lifecycle tombstone left unjudged
        for want of a rebuild still has its row's ``date_last_synced``
        stamped (:meth:`_stamp_unjudged_tombstone`). It returns the same
        on a service built without a tombstone service, as the proactive
        pass does nothing there either.

        The judgement is the proactive pass's own: the transient
        edition :func:`_transient_edition_from_ltd` builds from the LTD
        payload already in hand, evaluated against the project's
        resolved ``draft_inactivity`` / ``ref_deleted`` rules and the
        sync's cached live ref set. No LTD request is made on any path.
        Each verdict below is returned as the review's
        :attr:`_TombstoneReview.verdict`:

        - **No rule matches** — the tombstone is cleared through
          :meth:`KeeperSyncTombstoneService.clear`, which revives a
          ``lifecycle_delete`` edition's soft-deleted row in the same
          transaction, and the caller imports the edition in this same
          visit. Returns :attr:`TombstoneVerdict.cleared`, with
          :attr:`_TombstoneReview.revived_docverse_row` saying whether
          the clear revived a row — never for a ``lifecycle_preemptive``
          tombstone, whose edition was vetoed before Docverse imported
          it. An LTD edition the transient cannot be built for
          (``manual`` mode, which needs its build to map) is cleared the
          same way, as the proactive pass lets it import: the
          post-import passes judge it then.
        - **A rule still matches** — the tombstone stands. The row is
          stamped with the rebuild it was judged on and when, so it is
          not judged again until LTD rebuilds the edition once more, and
          its ``tombstone_note`` names the rule that matched this time.
          This is what keeps a trailing LTD build of a merged-and-deleted
          branch vetoed. Returns :attr:`TombstoneVerdict.kept`.
        - **The edition duplicates ``__main``** — a ``draft`` tracking,
          in plain ``git_ref`` mode, the ref ``__main`` tracks. No rule
          matches it, since its branch is live and LTD rebuilds it on
          every push, but this is the draft the
          :class:`~docverse_server.services.default_branch.DuplicateDraftRetirer`
          retires once ``__main`` moves onto that ref, and lifting its
          tombstone would re-import a duplicate the retirer does not
          visit again. The tombstone stands as it does on a rule match,
          its note ``ref_deleted`` as the retirer records it (see
          :meth:`_duplicates_main`). Returns
          :attr:`TombstoneVerdict.kept`.
        - **The live ref set could not be read** (and ``ref_deleted`` is
          among the rules) — the tombstone stands unjudged: a failed read
          is no evidence the ref is live. Nothing is stamped, so the next
          visit judges it again. Returns :attr:`TombstoneVerdict.kept`.
          A project with no GitHub binding (or no App installation) is
          different: its ref set is ``None``, under which ``ref_deleted``
          matches nothing, exactly as it does everywhere else.

        Must not be called inside ``session.begin()``: the live ref set
        may be fetched here (see :meth:`_live_refs`).
        """
        if self._tombstone_service is None:
            return _UNJUDGED
        if not state.is_lifecycle_tombstone:
            return _UNJUDGED
        _, ltd_rebuilt = derive_edition_dates(ltd_edition)
        baseline = state.date_rebuilt_seen or state.date_tombstoned
        if baseline is not None and ltd_rebuilt <= baseline:
            await self._stamp_unjudged_tombstone(
                org_id=org_id, ltd_edition=ltd_edition, state=state
            )
            return _UNJUDGED

        log_fields: dict[str, Any] = {
            "ltd_edition_id": ltd_edition.ltd_id,
            "ltd_edition_slug": ltd_edition.slug,
            "tombstone_reason": state.tombstone_reason,
            "ltd_date_rebuilt": ltd_rebuilt,
            "project_id": project.id,
            "project": project.slug,
        }
        async with self._session.begin():
            org = await self._org_store.get_by_id(org_id)
        if org is None:
            msg = f"Organization id={org_id} not found"
            raise NotFoundError(msg)
        rule_set = filter_rule_set(
            resolve_rule_set(
                org_rules=org.lifecycle_rules,
                project_rules=project.lifecycle_rules,
            ),
            include=(DraftInactivityRule, RefDeletedRule),
        )
        live_refs: frozenset[str] | None = None
        if any(isinstance(rule, RefDeletedRule) for rule in rule_set.root):
            live_refs = await self._live_refs(
                project=project, cache=live_refs_cache
            )
            if live_refs_cache.failed:
                self._logger.info(
                    "Lifecycle tombstone kept: live refs unavailable",
                    **log_fields,
                )
                return _TombstoneReview(verdict=TombstoneVerdict.kept)

        transient = _transient_edition_from_ltd(
            ltd_edition=ltd_edition,
            project_id=project.id,
            rewrite_rules=rewrite_rules,
        )
        matched_rule: str | None = None
        if transient is not None:
            decision = evaluate_lifecycle(
                rule_set=rule_set,
                context=LifecycleEvaluationContext(
                    editions=[transient],
                    builds=[],
                    edition_build_history=[],
                    now=_now(),
                    live_refs=live_refs,
                ),
            )
            matched_rule = decision.edition_matches.get(transient.id)
            if matched_rule is None and await self._duplicates_main(
                project=project, edition=transient
            ):
                # The ``DuplicateDraftRetirer``'s veto still holds: it
                # records ``ref_deleted`` for a retirement, so a kept
                # duplicate reads the same.
                matched_rule = REF_DELETED_RULE_TYPE

        if matched_rule is not None:
            async with self._session.begin():
                await self._tombstone_service.keep(
                    state_id=state.id,
                    note=matched_rule,
                    date_rebuilt_seen=ltd_rebuilt,
                    date_last_synced=_now(),
                )
            self._logger.info(
                "Lifecycle tombstone kept",
                rule_type=matched_rule,
                **log_fields,
            )
            return _TombstoneReview(verdict=TombstoneVerdict.kept)

        async with self._session.begin():
            cleared = await self._tombstone_service.clear(
                public_id=state.public_id, org_id=org_id
            )
        self._logger.info(
            "Lifecycle tombstone cleared",
            revived_docverse_row=cleared.revived_docverse_row,
            **log_fields,
        )
        return _TombstoneReview(
            verdict=TombstoneVerdict.cleared,
            revived_docverse_row=cleared.revived_docverse_row,
        )

    async def _stamp_unjudged_tombstone(
        self,
        *,
        org_id: int,
        ltd_edition: LtdEdition,
        state: KeeperSyncState,
    ) -> None:
        """Stamp a lifecycle tombstone this visit checked but left unjudged.

        :meth:`_review_lifecycle_tombstone` judges a lifecycle tombstone
        only on an LTD rebuild newer than the one it last saw; without
        one the visit short-circuits. It still checked the edition, so
        the row's ``date_last_synced`` moves to now and ``tier_other``
        ages the tombstone from this visit, as it does a synced edition
        and a tombstone the review kept
        (:func:`~docverse_server.services.keeper_sync.scheduler.should_refresh_other_edition`).
        Left alone, the row would read stale on every poll, and a
        project whose only non-``main`` editions are such tombstones
        would be re-synced on every one. Stamped, it comes due on a
        synced edition's cadence instead, which at the 10-minute
        ``TIER_OTHER_REFRESH_THRESHOLD`` is still nearly every hourly
        poll of a hot project. Only ``date_last_synced`` is
        written: the tombstone, its note, and the rebuild baseline the
        review compares against stay as recorded.
        """
        async with self._session.begin():
            await self._state_store.upsert(
                org_id=org_id,
                resource_type=ResourceType.edition,
                ltd_id=ltd_edition.ltd_id,
                ltd_slug=state.ltd_slug,
                date_last_synced=_now(),
            )

    async def _duplicates_main(
        self, *, project: Project, edition: Edition
    ) -> bool:
        """Whether *edition* is a ``draft`` duplicating ``__main``.

        The candidate set of
        :meth:`DuplicateDraftRetirer.retire
        <docverse_server.services.default_branch.DuplicateDraftRetirer.retire>`:
        a non-exempt ``draft`` tracking, in plain ``git_ref`` mode, the
        ref ``__main`` tracks in that mode, so it would match every
        push alongside ``__main``. A project whose ``__main`` tracks
        anything else (or that has none) has no such duplicate.
        """
        if (
            edition.slug == DEFAULT_EDITION_SLUG
            or edition.kind is not EditionKind.draft
            or edition.lifecycle_exempt
            or edition.tracking_mode is not TrackingMode.git_ref
        ):
            return False
        git_ref = (edition.tracking_params or {}).get("git_ref")
        if git_ref is None:
            return False
        async with self._session.begin():
            main = await self._edition_store.get_by_slug(
                project_id=project.id, slug=DEFAULT_EDITION_SLUG
            )
        return (
            main is not None
            and main.tracking_mode is TrackingMode.git_ref
            and (main.tracking_params or {}).get("git_ref") == git_ref
        )

    async def _stamp_ltd_clock(
        self,
        *,
        edition: Edition,
        ltd_edition: LtdEdition,
        build_outcome: BuildSyncOutcome | None,
        git_ref: str | None,
    ) -> bool:
        """Stamp a synced edition's rows with LTD's timestamps (PRD #706).

        Keeper-sync owns the clock of the rows it keeps in sync: the
        edition's ``date_created`` / ``date_updated`` are LTD's, from
        :func:`~docverse_server.services.keeper_sync.mappers.derive_edition_dates`,
        not the moment of import, and so is the clock of the Docverse
        build ``sync_build`` mapped the edition's LTD build to — see
        :meth:`_stamp_build_clock`. A release's semver aggregates
        (``15``, ``15.2``) have no LTD row of their own, so the ones
        serving its build follow its ``date_updated`` — see
        :meth:`_stamp_aggregate_clocks`; *git_ref* is the edition's
        tracked ref, which names them. This is the visit's final
        transaction, because every earlier edition write moves
        ``date_updated`` to now through the ORM ``onupdate`` — see
        :meth:`EditionStore.set_sync_dates`. The edition rows are
        stamped before the build, per the lock order
        :mod:`docverse_server.storage.edition_store` documents, and the
        aggregates before their release: the slug order in which
        ``track_build`` takes the same rows for a native upload of the
        release's tag.

        Keeper-sync owns the clock only of an edition still serving the
        build it imported. When the edition row's ``current_build_id``
        is not the Docverse build *build_outcome* mapped this LTD
        edition to, the edition has moved on to a native build: a
        project cut over to publishing directly to Docverse but still in
        keeper-sync scope, whose frozen LTD edition makes ``sync_build``
        short-circuit on "state matches LTD" and leave the native
        pointer alone. That edition keeps its own clock, so nothing is
        written — build and aggregates included — and the stamp reports
        ``False``. This is what makes the cutover assumption (a repo
        publishes to LTD or to Docverse, never both) safe however late
        the project is excluded from keeper-sync scope. The comparison
        reads the row fresh inside the stamp's transaction, not
        *edition*, which was loaded before ``sync_build`` ran and misses
        its repoint, and any native one since. A build-less LTD edition
        (*build_outcome* ``None``) has no build to compare and is
        stamped as before.

        The edition stamp only ever moves the row's clock *earlier* —
        see :meth:`EditionStore.set_sync_dates`. Several LTD editions
        can resolve to one row in :meth:`_ensure_edition` (a
        ``git_refs`` edition and a ``manual`` one pinned to a build of
        the same ref; two LTD slugs that differ only in case), and
        stamped verbatim they would overwrite each other on every poll,
        so the project would report restamps, and re-render its
        dashboard, forever. Earlier-only, the row settles on the
        earliest of their dates, column by column. The two rules
        compose: when one of those editions rebuilds, ``sync_build``
        repoints the row, which moves ``date_updated`` to now, and its
        stamp lowers that to the new ``date_rebuilt``; the others no
        longer serve the row's build, so the guard above skips their
        stamps and the row follows the edition that rebuilt.

        Each stamp is a compare-and-set, so a visit whose rows already
        match writes nothing and reports ``False``. An edition
        soft-deleted mid-visit is left alone, build and aggregates
        included.

        A failure is logged and reported as ``False`` rather than
        raised, for the same reason the aggregate backfill's is: the
        edition is already imported and repointed by now, and an
        exception here would cost it the outcome that enqueues its
        publish. The next visit re-asserts the dates anyway.

        Returns
        -------
        bool
            Whether the edition row, its build's row, or one of its
            aggregates' rows changed.
        """
        date_created, date_updated = derive_edition_dates(ltd_edition)
        restamped_build: Build | None = None
        restamped_aggregates: list[Edition] = []
        try:
            async with self._session.begin():
                current = await self._edition_store.get_by_id(edition.id)
                if current is None:
                    return False
                if (
                    build_outcome is not None
                    and current.current_build_id
                    != build_outcome.docverse_build_id
                ):
                    self._logger.debug(
                        "Edition moved off its LTD build; leaving its clock",
                        edition_id=edition.id,
                        edition_slug=current.slug,
                        project_id=current.project_id,
                        ltd_edition_id=ltd_edition.ltd_id,
                        current_build_id=current.current_build_id,
                        ltd_build_docverse_id=(
                            build_outcome.docverse_build_id
                        ),
                    )
                    return False
                if build_outcome is not None:
                    restamped_aggregates = await self._stamp_aggregate_clocks(
                        project_id=current.project_id,
                        git_ref=git_ref,
                        build_id=build_outcome.docverse_build_id,
                        date_updated=date_updated,
                    )
                restamped = await self._edition_store.set_sync_dates(
                    edition.id,
                    date_created=date_created,
                    date_updated=date_updated,
                )
                if build_outcome is not None:
                    restamped_build = await self._stamp_build_clock(
                        build_outcome
                    )
        except Exception as exc:
            sentry_sdk.capture_exception(exc)
            self._logger.exception(
                "Edition clock stamp failed; edition sync still succeeded",
                edition_id=edition.id,
                edition_slug=edition.slug,
                project_id=edition.project_id,
                ltd_edition_id=ltd_edition.ltd_id,
            )
            return False
        if restamped:
            self._logger.info(
                "Restamped edition dates from LTD",
                edition_id=edition.id,
                edition_slug=current.slug,
                project_id=current.project_id,
                ltd_edition_id=ltd_edition.ltd_id,
                previous_date_updated=current.date_updated.isoformat(),
                # What the earlier-only stamp wrote, which is not LTD's
                # value when the row was already earlier.
                date_updated=min(
                    current.date_updated, date_updated
                ).isoformat(),
            )
        if restamped_build is not None and build_outcome is not None:
            self._logger.info(
                "Restamped build dates from LTD",
                build_id=restamped_build.id,
                edition_id=edition.id,
                project_id=current.project_id,
                ltd_edition_id=ltd_edition.ltd_id,
                previous_date_created=restamped_build.date_created.isoformat(),
                previous_date_completed=(
                    restamped_build.date_completed.isoformat()
                    if restamped_build.date_completed is not None
                    else None
                ),
                date_created=build_outcome.ltd_date_created.isoformat(),
            )
        for aggregate in restamped_aggregates:
            self._logger.info(
                "Restamped semver aggregate dates from LTD",
                edition_id=aggregate.id,
                edition_slug=aggregate.slug,
                release_edition_id=edition.id,
                project_id=current.project_id,
                ltd_edition_id=ltd_edition.ltd_id,
                build_id=aggregate.current_build_id,
                previous_date_updated=aggregate.date_updated.isoformat(),
                date_updated=date_updated.isoformat(),
            )
        return (
            restamped
            or restamped_build is not None
            or bool(restamped_aggregates)
        )

    async def _stamp_aggregate_clocks(
        self,
        *,
        project_id: int,
        git_ref: str | None,
        build_id: int | None,
        date_updated: datetime,
    ) -> list[Edition]:
        """Give a release's aggregates on its build the release's clock.

        Runs inside :meth:`_stamp_ltd_clock`'s transaction. The ``N`` /
        ``N.M`` editions :meth:`_backfill_semver_aggregates` maintains
        are Docverse-only, so each one whose ``current_build_id`` is
        this release's build takes the release's stamped
        ``date_updated``; its ``date_created`` is its own and is written
        back unchanged. An aggregate on any other build — an older or
        newer release's, a native upload's — is not this release's to
        date, and an operator's own edition on an aggregate's slug is
        not an aggregate.

        The aggregates are looked up by the slugs *git_ref* implies on
        every visit, not taken from the backfill's outcomes, which only
        exist on the visit that moved the pointer. An aggregate imported
        before PRD #706 carries its import time, and one a later
        Docverse-side write drifted carries that write's, yet every
        later visit skips the backfill on its marker, so neither would
        ever be re-dated from the outcomes. One ``SELECT`` of at most
        two named slugs per release visit re-asserts the clock for both.

        The stamp only ever moves an aggregate's ``date_updated``
        *earlier* — the rule :meth:`EditionStore.set_sync_dates` applies
        to every edition row, checked here against the row just read so
        that an aggregate already at or before the release's date costs
        no statement. Two releases in one series whose content converged
        onto one build both find the aggregate on "their" build, and
        stamping each verbatim would make them overwrite each other on
        every poll. Every write the stamp exists to undo — the import, a
        repoint — moves the clock to now, later than any LTD date, so
        the earlier-only rule still corrects each one.

        Returns
        -------
        list of Edition
            The aggregates the stamp changed, as they were before it,
            for the caller's log lines.
        """
        if build_id is None:
            return []
        version = parse_stable_semver(git_ref)
        if version is None:
            return []
        modes = {
            spec.slug: spec.tracking_mode
            for spec in semver_aggregate_specs(version)
        }
        if not modes:
            return []
        aggregates = await self._edition_store.list_by_slugs_on_build(
            project_id=project_id, slugs=list(modes), build_id=build_id
        )
        restamped: list[Edition] = []
        for aggregate in aggregates:
            if (
                aggregate.tracking_mode is not modes.get(aggregate.slug)
                or aggregate.date_updated <= date_updated
            ):
                continue
            if await self._edition_store.set_sync_dates(
                aggregate.id,
                date_created=aggregate.date_created,
                date_updated=date_updated,
            ):
                restamped.append(aggregate)
        return restamped

    async def _stamp_build_clock(
        self, build_outcome: BuildSyncOutcome
    ) -> Build | None:
        """Stamp the Docverse build behind *build_outcome* with LTD's date.

        Runs inside :meth:`_stamp_ltd_clock`'s transaction. Both
        ``date_created`` and ``date_completed`` take the LTD build's
        ``date_created``: LTD built and published the content at that
        moment, and the Docverse row's own values only record the copy.

        The stamp only ever moves a build's clock *earlier*. One Docverse
        build can stand for several LTD builds: ``sync_build`` converges
        any LTD build whose bytes a completed build already holds onto
        that build (``main`` and a tag built from one commit, say). Were
        each visit to write its own LTD build's date, the editions
        sharing the row would overwrite each other on every poll. The
        content existed from the earliest of those LTD builds on, so a
        row already dated at or before this LTD build is left alone —
        which also keeps the upload time of a native build that LTD's
        copy of the same content converged onto.

        Returns
        -------
        Build or None
            The build as it was *before* the stamp when the stamp
            changed it, for the caller's log line; ``None`` when the
            row already matched, already carries an earlier date, or
            does not exist.
        """
        build_id = build_outcome.docverse_build_id
        if build_id is None:
            return None
        build = await self._build_store.get_by_id(build_id)
        if (
            build is None
            or build.date_created < build_outcome.ltd_date_created
        ):
            return None
        changed = await self._build_store.set_sync_dates(
            build_id,
            date_created=build_outcome.ltd_date_created,
            date_completed=build_outcome.ltd_date_created,
        )
        return build if changed else None

    async def _backfill_semver_aggregates(
        self,
        *,
        project_id: int,
        git_ref: str | None,
        build_id: int,
        autocreation: EditionAutocreationConfig,
        state_key: _EditionStateKey,
    ) -> _AggregateBackfill:
        """Create/point the ``N`` / ``N.M`` aggregates for a release.

        The migration counterpart of
        ``EditionTrackingService._auto_create_version_editions``: without
        it, an imported project's dashboard would list bare release
        editions where a natively built one groups them under ``15`` and
        ``15.2``. Both paths build their rows from
        :func:`~docverse_server.domain.semver_aggregate.semver_aggregate_specs`
        so they cannot drift.

        The gate is the ref's own semver grammar
        (:func:`~docverse_server.domain.version.parse_stable_semver`) —
        neither the persisted kind nor the rule-derived one. The
        persisted kind would couple the aggregates to unrelated manual
        PATCHes of a single edition; the derived kind would let any
        user rule that merely reshapes a slug shadow the built-in
        ``SemverRule`` and silently switch the backfill off, since user
        rules match first. The native path gates on the same
        classification, so a migrated project keeps rendering the same
        dashboard groups as a natively built one, and
        ``edition_autocreation.semver_aggregates`` stays the explicit
        opt-out on both.

        ``autocreation`` is an *autocreation* gate, matching the config's
        name and the native path exactly: it decides only whether a
        missing ``N`` / ``N.M`` row may be created. An aggregate that
        already exists is advanced regardless, because the native
        counterpart of this method — ``find_matching_editions`` in
        ``track_build`` — has no knob or kind gate at all and keeps
        moving those rows. Suppressing advancement here would freeze a
        migrated project's ``/v/15`` where an identically configured
        native project's still moves.

        ``state_key`` identifies the edition's ``keeper_sync_state`` row,
        onto which this method stamps
        :data:`_AGGREGATES_BACKFILLED_BUILD_ID_KEY` once every spec has
        been reconciled, so a raising backfill leaves the marker unwritten
        and retries on the next poll. Callers compare that marker to the
        build id before calling at all, which is what makes a steady-state
        poll free; refs with no aggregates to reconcile return before any
        transaction opens and are therefore left unmarked, since
        re-deciding that costs nothing but a parse.

        The marker is a claim that this build's ``N`` / ``N.M`` rows are
        as they should be, so a pass that reconciled *nothing* — creation
        disabled and no existing aggregate moved — must not write one. It
        would otherwise pin the caller's skip to this build id for good,
        and an operator turning ``semver_aggregates`` back on would see no
        aggregates until LTD happened to publish a new build for the
        edition. Leaving it unwritten costs such a project one cheap
        re-decision (a parse plus a ``get_by_slug`` per spec) per poll,
        which is the price of the knob staying live.

        Each spec is reconciled in its own transaction rather than one
        transaction spanning the loop, because
        :meth:`_ensure_aggregate_edition` has to take that aggregate's
        advisory lock with no transaction open — see
        :meth:`_edition_update_lock`. The marker is what makes that safe:
        the per-aggregate writes are individually idempotent, so a crash
        part-way through simply replays the whole (short) spec list next
        poll.

        Returns one outcome per aggregate this call actually moved, for
        the worker to publish (see :class:`AggregateEditionOutcome`),
        and each aggregate it revived from a soft-delete, for the worker
        to announce and republish (see
        :attr:`EditionSyncOutcome.revived_aggregates`).
        """
        version = parse_stable_semver(git_ref)
        if version is None:
            return _AggregateBackfill()
        specs = semver_aggregate_specs(version)
        if not specs:
            return _AggregateBackfill()
        async with self._session.begin():
            build = await self._build_store.get_by_id(build_id)
        if build is None:
            return _AggregateBackfill()
        outcomes: list[AggregateEditionOutcome] = []
        revived: list[RevivedEdition] = []
        for spec in specs:
            reconciled = await self._ensure_aggregate_edition(
                org_id=state_key.org_id,
                project_id=project_id,
                spec=spec,
                build=build,
                version=version,
                allow_create=autocreation.semver_aggregates,
            )
            if reconciled.moved is not None:
                outcomes.append(reconciled.moved)
            if reconciled.revived is not None:
                revived.append(reconciled.revived)
        if autocreation.semver_aggregates or outcomes:
            async with self._session.begin():
                await self._state_store.upsert(
                    org_id=state_key.org_id,
                    resource_type=ResourceType.edition,
                    ltd_id=state_key.ltd_id,
                    ltd_slug=state_key.ltd_slug,
                    annotations={
                        **state_key.annotations,
                        _AGGREGATES_BACKFILLED_BUILD_ID_KEY: build_id,
                    },
                )
        return _AggregateBackfill(
            moved=tuple(outcomes), revived=tuple(revived)
        )

    async def _ensure_aggregate_edition(
        self,
        *,
        org_id: int,
        project_id: int,
        spec: SemverAggregateSpec,
        build: Build,
        version: SemverVersion,
        allow_create: bool,
    ) -> _AggregateReconciled:
        """Ensure one aggregate exists and points at *build*.

        ``allow_create`` carries
        ``edition_autocreation.semver_aggregates``: ``False`` skips a
        missing row rather than creating it, but leaves an existing one
        free to advance — see :meth:`_backfill_semver_aggregates` for
        why the knob is creation-only.

        Runs as locate-or-create, then decide-and-write under this
        edition's ``EDITION_UPDATE`` lock. The split matters: the
        version guard is a read-check-write, and a project mid-migration
        has a second writer — the native ``build_processing`` path,
        which takes the same lock around its own pointer update. Without
        the lock keeper-sync could read ``15``'s ``current_build_git_ref``,
        watch the native path publish a newer release onto it, and then
        write its older build over the top, dropping ``/v/15`` back a
        release until the next one shipped. So the guard re-reads the
        row inside the lock: the locate step's ``Edition`` is a snapshot
        from before the wait, and acting on it would be the same
        unguarded read-check-write the lock is here to close.

        Returns :data:`_AGGREGATE_UNTOUCHED` — leaving the row untouched
        — when the slug is occupied by an edition that is not this
        aggregate (an operator's own ``15``, or a natively created one
        on a different tracking mode, live or soft-deleted — see
        :meth:`_locate_aggregate_edition`). Otherwise
        :attr:`_AggregateReconciled.moved` reports a pointer move onto
        *build*, absent when the version guard rejects an older release
        or the pointer is already where it should be, and
        :attr:`_AggregateReconciled.revived` the aggregate when the
        locate step revived it from a soft-delete, moved or not: the
        delete took it off the CDN, so it is owed a republish and a
        ``restore`` event even when its pointer stays put.
        """
        async with self._session.begin():
            located = await self._locate_aggregate_edition(
                project_id=project_id,
                spec=spec,
                build_id=build.id,
                allow_create=allow_create,
            )
        if located is None:
            return _AGGREGATE_UNTOUCHED
        edition = located.edition
        revived = (
            RevivedEdition(
                edition_id=edition.id, slug=edition.slug, kind=edition.kind
            )
            if located.revived
            else None
        )
        # Steady state on an unchanged project: the pointer is already
        # where this build wants it, so decline before paying for a lock.
        # Only ever declines, so a stale read here costs a poll at worst
        # — the authoritative check runs under the lock below.
        if edition.current_build_id == build.id:
            return _AggregateReconciled(revived=revived)
        moved = await self._repoint_aggregate(
            org_id=org_id,
            project_id=project_id,
            spec=spec,
            edition_id=edition.id,
            build=build,
            version=version,
        )
        return _AggregateReconciled(moved=moved, revived=revived)

    async def _repoint_aggregate(
        self,
        *,
        org_id: int,
        project_id: int,
        spec: SemverAggregateSpec,
        edition_id: int,
        build: Build,
        version: SemverVersion,
    ) -> AggregateEditionOutcome | None:
        """Point the located aggregate at *build*, under its lock.

        The decide-and-write step of :meth:`_ensure_aggregate_edition`,
        which explains why it re-reads the row inside the
        ``EDITION_UPDATE`` lock. Returns ``None`` when the row was
        soft-deleted or retracked since the locate step, when the
        version guard rejects an older release, or when the pointer is
        already where it should be.
        """
        async with self._edition_update_lock(
            org_id=org_id, project_id=project_id, edition_id=edition_id
        ):
            async with self._session.begin():
                current = await self._edition_store.get_by_id(edition_id)
                if current is None:
                    # Soft-deleted between the locate and the lock.
                    return None
                # Also catches ``revive_or_create`` losing its ON
                # CONFLICT race to a concurrent writer that inserted (or
                # revived) a differently-tracked row.
                if current.tracking_mode != spec.tracking_mode:
                    self._log_aggregate_slug_held(
                        edition=current, project_id=project_id, deleted=False
                    )
                    return None
                if not _aggregate_accepts(current, version):
                    return None
                if current.current_build_id == build.id:
                    return None
                repoint = await self._edition_store.set_current_build(
                    edition_id=current.id,
                    build_id=build.id,
                    skip_date_guard=True,
                    project_id=current.project_id,
                    is_default=current.is_default,
                )
                updated = repoint.edition
                if updated is None:
                    return None
        self._logger.info(
            "Pointed semver aggregate at synced release build",
            project_id=project_id,
            edition_id=updated.id,
            edition_slug=updated.slug,
            build_id=build.id,
        )
        return AggregateEditionOutcome(
            docverse_edition_id=updated.id,
            docverse_slug=updated.slug,
            docverse_build_id=build.id,
            docverse_build_public_id=serialize_base32_id(build.public_id),
        )

    async def _locate_aggregate_edition(
        self,
        *,
        project_id: int,
        spec: SemverAggregateSpec,
        build_id: int,
        allow_create: bool,
    ) -> EnsuredEdition | None:
        """Find the live edition holding *spec*'s slug, or make one.

        The locate-or-create step of :meth:`_ensure_aggregate_edition`,
        run inside the caller's transaction. A live row on the slug is
        returned whatever it tracks; the caller's locked re-read judges
        it. A missing row is created only when *allow_create*, through
        :meth:`~docverse_server.storage.edition_store.EditionStore.revive_or_create`
        with ``match_tracking_mode``, as native tracking's
        ``_auto_create_version_editions`` does, so a soft-deleted
        edition still holding the slug is settled the same way on both
        paths: revived in place when a lifecycle rule (or nothing on
        record) deleted it *and* it already tracks this aggregate's
        mode; otherwise left deleted, and ``None`` returned so the
        aggregate is skipped — an edition on another tracking mode
        exactly as a live one is, an operator's delete because only the
        admin restore lifts it. The returned
        :attr:`~docverse_server.domain.edition.EnsuredEdition.revived`
        says whether this call brought the row back.
        """
        edition = await self._edition_store.get_by_slug(
            project_id=project_id, slug=spec.slug
        )
        if edition is not None:
            return EnsuredEdition(edition=edition, revived=False)
        if not allow_create:
            self._logger.debug(
                "Semver aggregate not created: autocreation disabled",
                project_id=project_id,
                edition_slug=spec.slug,
                build_id=build_id,
            )
            return None
        ensured = await self._edition_store.revive_or_create(
            project_id=project_id,
            slug=spec.slug,
            title=spec.title,
            kind=spec.kind,
            tracking_mode=spec.tracking_mode,
            tracking_params=spec.tracking_params,
            match_tracking_mode=True,
        )
        if isinstance(ensured, ReservedSlug):
            self._log_aggregate_slug_reserved(
                reserved=ensured, project_id=project_id
            )
            return None
        if not ensured.revived:
            self._logger.info(
                "Auto-created semver aggregate edition for synced release",
                project_id=project_id,
                edition_id=ensured.edition.id,
                edition_slug=ensured.edition.slug,
                edition_kind=spec.kind.value,
                tracking_mode=spec.tracking_mode.value,
            )
        return ensured

    def _log_aggregate_slug_held(
        self, *, edition: Edition, project_id: int, deleted: bool
    ) -> None:
        """Say that *edition*, not an aggregate, holds an aggregate slug.

        *deleted* tells a soft-deleted holder, which stays deleted, from
        a live one, which stays as it is; either way the backfill leaves
        the aggregate alone. Native tracking logs the same line.
        """
        self._logger.info(
            "Semver aggregate slug held by a non-aggregate edition; leaving"
            " it untouched",
            project_id=project_id,
            edition_id=edition.id,
            edition_slug=edition.slug,
            edition_kind=edition.kind.value,
            tracking_mode=edition.tracking_mode.value,
            edition_deleted=deleted,
        )

    def _log_aggregate_slug_reserved(
        self, *, reserved: ReservedSlug, project_id: int
    ) -> None:
        """Say why a soft-deleted edition keeps an aggregate's slug."""
        if reserved.reason is SlugReservation.tracking_mismatch:
            self._log_aggregate_slug_held(
                edition=reserved.edition, project_id=project_id, deleted=True
            )
            return
        self._logger.warning(
            "Semver aggregate slug reserved by manual delete; aggregate"
            " not backfilled",
            project_id=project_id,
            edition_id=reserved.edition.id,
            edition_slug=reserved.edition.slug,
        )

    async def _record_edition(
        self,
        *,
        state_key: _EditionStateKey,
        project_id: int,
        ltd_edition: LtdEdition,
        docverse_slug: str,
        kind_derivation: EditionKindDerivation,
        tracking: TrackingDerivation,
    ) -> EnsuredEdition | ReservedSlug:
        """Ensure the edition's row and record it on its state row.

        One transaction: :meth:`_ensure_edition`, then the edition's
        ``keeper_sync_state`` upsert pointing at the row it settled on,
        stamped with this visit's sync time and LTD's ``date_rebuilt``.

        When an operator's delete reserves the slug, the
        :class:`~docverse_server.domain.edition.ReservedSlug` comes back
        and the state row records the veto instead: a ``manual_delete``
        tombstone naming the deleted edition, stamped with this visit's
        sync time, written onto the LTD edition's row whether or not one
        exists yet (a row whose lifecycle tombstone this visit just
        cleared is converted in place). Without it the LTD edition would
        read as unseen to ``tier_discovery``, and a cleared lifecycle
        row as stale to ``tier_other``, so both crons would send the
        project back for a visit that imports nothing, on every tick.
        With it, every later visit short-circuits on the tombstone, as
        it does on one an operator's delete stamped itself, until the
        edition's restore or a clear of the tombstone lifts it.
        """
        async with self._session.begin():
            ensured = await self._ensure_edition(
                project_id=project_id,
                docverse_slug=docverse_slug,
                kind_derivation=kind_derivation,
                title=ltd_edition.title,
                tracking_mode=tracking.tracking_mode,
                tracking_params=tracking.tracking_params,
            )
            if isinstance(ensured, ReservedSlug):
                await self._state_store.tombstone(
                    org_id=state_key.org_id,
                    resource_type=ResourceType.edition,
                    reason=TombstoneReason.manual_delete,
                    ltd_id=state_key.ltd_id,
                    ltd_slug=state_key.ltd_slug,
                    docverse_id=ensured.edition.id,
                    date_last_synced=_now(),
                )
                return ensured
            await self._state_store.upsert(
                org_id=state_key.org_id,
                resource_type=ResourceType.edition,
                ltd_id=state_key.ltd_id,
                ltd_slug=state_key.ltd_slug,
                docverse_id=ensured.edition.id,
                date_last_synced=_now(),
                date_rebuilt_seen=ltd_edition.date_rebuilt,
                annotations=state_key.annotations,
            )
        return ensured

    async def _ensure_edition(
        self,
        *,
        project_id: int,
        docverse_slug: str,
        kind_derivation: EditionKindDerivation,
        title: str,
        tracking_mode: TrackingMode,
        tracking_params: dict[str, Any],
    ) -> EnsuredEdition | ReservedSlug:
        """Look up or create an edition and realign its tracking columns.

        ``__main`` is looked up only: its tracking has already been
        realigned, under its lock, by :meth:`_converge_main_tracking`.

        ``kind_derivation`` seeds a newly created edition's kind
        outright. Existing rows — matched by slug, adopted by
        ``git_ref``, or handed back by a ``revive_or_create`` that lost
        its ``ON CONFLICT`` race — keep whatever kind they carry here;
        the caller converges them through :meth:`_refresh_kind` once
        this transaction has closed, because that write has to take the
        edition's advisory lock and acquiring one while holding row
        locks is the deadlock shape ``_edition_update_lock`` documents.

        Creation goes through
        :meth:`~docverse_server.storage.edition_store.EditionStore.revive_or_create`,
        the primitive native edition tracking shares (PRD #830), so a
        soft-deleted row still holding the slug is settled the same way
        on both paths: revived in place when a lifecycle rule (or nothing
        on record) deleted it, reported through
        :attr:`EnsuredEdition.revived`; declined when an operator did,
        in which case this returns the store's
        :class:`~docverse_server.domain.edition.ReservedSlug` and the
        caller imports nothing.
        """
        edition = await self._edition_store.get_by_slug(
            project_id=project_id, slug=docverse_slug
        )
        if docverse_slug == DEFAULT_EDITION_SLUG:
            if edition is None:
                msg = (
                    f"Default edition {DEFAULT_EDITION_SLUG!r} missing for "
                    f"project_id={project_id}; project creation should have"
                    " auto-created it"
                )
                raise RuntimeError(msg)
            return EnsuredEdition(edition=edition, revived=False)
        revived = False
        if edition is None:
            # PRD #409: native auto-creation and keeper-sync derive an
            # edition's slug from a branch differently, so the same
            # ``git_ref`` can be slugged two ways (native
            # ``tickets-DM-54686`` vs keeper-sync ``DM-54686``). After a
            # slug miss, consult the shared git_ref lookup: if a
            # differently-slugged edition already tracks this ref, adopt
            # it — refresh its tracking and keep its slug — rather than
            # insert a duplicate row on the same ref.
            if tracking_mode == TrackingMode.git_ref:
                adopted = (
                    await self._edition_store.get_git_ref_tracking_edition(
                        project_id=project_id,
                        git_ref=tracking_params["git_ref"],
                    )
                )
                if adopted is not None:
                    await self._refresh_tracking(
                        edition=adopted,
                        tracking_mode=tracking_mode,
                        tracking_params=tracking_params,
                    )
                    self._logger.info(
                        "Adopted existing git_ref edition for keeper-sync"
                        " import",
                        project_id=project_id,
                        git_ref=tracking_params["git_ref"],
                        adopted_slug=adopted.slug,
                        keeper_slug=docverse_slug,
                        edition_id=adopted.id,
                    )
                    return EnsuredEdition(edition=adopted, revived=False)
            ensured = await self._edition_store.revive_or_create(
                project_id=project_id,
                slug=docverse_slug,
                title=title,
                kind=kind_derivation.kind,
                tracking_mode=tracking_mode,
                tracking_params=tracking_params,
            )
            if isinstance(ensured, ReservedSlug):
                return ensured
            edition = ensured.edition
            revived = ensured.revived
        # Applied on every path. ``revive_or_create`` is race-tolerant: a
        # concurrent writer (e.g. the native ``track_build`` path handling
        # an upload for the same ref) that inserted this
        # ``(project, lower(slug))`` between our SELECT and INSERT wins the
        # ``ON CONFLICT DO NOTHING``, and we get *its* row back — an
        # existing edition exactly like a ``get_by_slug`` hit, whose
        # tracking columns still need realigning with LTD. The store
        # returns the winner with no "did I insert?" signal, so the
        # refresh runs unconditionally; on a genuinely fresh or revived
        # row it is a no-op, since that row already carries these
        # params. The caller's ``_refresh_kind`` covers the winner's kind
        # the same way, and is likewise a no-op on a fresh row.
        await self._refresh_tracking(
            edition=edition,
            tracking_mode=tracking_mode,
            tracking_params=tracking_params,
        )
        return EnsuredEdition(edition=edition, revived=revived)

    async def _refresh_tracking(
        self,
        *,
        edition: Edition,
        tracking_mode: TrackingMode,
        tracking_params: dict[str, Any],
    ) -> None:
        """Realign an existing edition's tracking columns with LTD.

        Writes nothing when the edition already carries the pair.
        """
        if _carries_tracking(
            edition,
            tracking_mode=tracking_mode,
            tracking_params=tracking_params,
        ):
            return
        await self._edition_store.update_tracking(
            edition_id=edition.id,
            tracking_mode=tracking_mode,
            tracking_params=tracking_params,
        )

    async def _converge_main_tracking(
        self,
        *,
        org_id: int,
        project: Project,
        ltd_edition: LtdEdition,
        ltd_build: LtdBuild | None,
        live_refs: frozenset[str] | None,
    ) -> TrackingDerivation:
        """Derive ``__main``'s tracking from LTD and write it, locked.

        ``__main``'s tracking has four writers: this visit and the
        webhook, resolve, and audit triggers of
        :class:`~docverse_server.services.default_branch.DefaultBranchService`.
        The derivation reads ``__main`` as it stands, so a ``__main``
        another trigger already moved onto the recorded default branch
        stays there (``converged``) instead of reverting to LTD's stale
        ref.

        Shaped like :meth:`_refresh_kind`: a lock-free pre-check, then
        the write under the edition's ``EDITION_UPDATE`` lock — the key
        ``DefaultBranchService`` holds for its rewrite — with the row
        re-read and the tracking re-derived inside it, so a trigger
        that converged ``__main`` while this visit waited is respected
        rather than overwritten. A visit whose derivation already
        matches writes nothing and takes no lock.

        When the write moves ``__main`` onto the default branch
        (``default_branch``), the ``draft`` editions tracking that
        branch are retired in the same transaction, as
        ``DefaultBranchService`` does after its own rewrite — see
        :class:`~docverse_server.services.default_branch.DuplicateDraftRetirer`.
        Direct unit-test constructions without a retirer skip that step.

        Returns the derived tracking, which is ``__main``'s tracking
        after the call. A project with no ``__main`` gets the derivation
        back unwritten, and :meth:`_ensure_edition` reports it.
        """
        default_branch = project.github_default_branch
        async with self._session.begin():
            main = await self._edition_store.get_by_slug(
                project_id=project.id, slug=DEFAULT_EDITION_SLUG
            )
        tracking = _derive_tracking(
            ltd_edition,
            ltd_build=ltd_build,
            default_branch=default_branch,
            live_refs=live_refs,
            current=main,
        )
        if main is None or _carries_derivation(main, tracking):
            return tracking
        async with (
            self._edition_update_lock(
                org_id=org_id, project_id=project.id, edition_id=main.id
            ),
            self._session.begin(),
        ):
            current = await self._edition_store.get_by_id(main.id)
            if current is None:
                return tracking
            tracking = _derive_tracking(
                ltd_edition,
                ltd_build=ltd_build,
                default_branch=default_branch,
                live_refs=live_refs,
                current=current,
            )
            if _carries_derivation(current, tracking):
                return tracking
            await self._edition_store.update_tracking(
                edition_id=current.id,
                tracking_mode=tracking.tracking_mode,
                tracking_params=tracking.tracking_params,
            )
            drafts_retired: tuple[int, ...] = ()
            if (
                tracking.source is TrackingDerivationSource.default_branch
                and self._draft_retirer is not None
            ):
                drafts_retired = await self._draft_retirer.retire(
                    project=project,
                    ref=tracking.tracking_params["git_ref"],
                    logger=self._logger.bind(
                        trigger="keeper_sync",
                        project_id=project.id,
                        project_slug=project.slug,
                    ),
                )
        self._logger.info(
            "Realigned keeper-synced __main tracking",
            project_id=project.id,
            edition_id=current.id,
            previous_tracking_mode=current.tracking_mode.value,
            previous_git_ref=(current.tracking_params or {}).get("git_ref"),
            tracking_mode=tracking.tracking_mode.value,
            git_ref=tracking.tracking_params.get("git_ref"),
            tracking_source=tracking.source.value,
            default_branch=default_branch,
            drafts_retired=len(drafts_retired),
        )
        return tracking

    async def _refresh_kind(
        self,
        *,
        org_id: int,
        edition: Edition,
        kind_derivation: EditionKindDerivation,
    ) -> Edition:
        """Converge an existing edition's kind on a fresh derivation.

        The gate is provenance, not a transition allow-list: a row whose
        ``kind_source`` is ``derived`` belongs to Docverse and is
        rewritten to whatever LTD's mode and the rule chain say *now* —
        demotions included, so a ``release`` that a wrong mode mapping
        once produced heals back to ``draft`` on the next poll. A
        ``declared`` row is an operator's decision and is never touched.

        The write runs under the edition's ``EDITION_UPDATE`` lock and
        re-reads the row inside it, matching the aggregate path: a
        ``publish_edition`` job that loaded the edition before an
        unlocked kind change committed would pick the stale CDN cache
        profile and skip the hostname purge, leaving the edge serving
        ``max-age=60`` for a release.

        Returns the edition with the converged kind applied so the
        caller reports the row's post-sync state rather than the stale
        read.
        """
        if not _kind_needs_convergence(edition, kind_derivation.kind):
            return edition
        async with (
            self._edition_update_lock(
                org_id=org_id,
                project_id=edition.project_id,
                edition_id=edition.id,
            ),
            self._session.begin(),
        ):
            current = await self._edition_store.get_by_id(edition.id)
            if current is None:
                # Soft-deleted between the pre-check and the lock.
                return edition
            if not _kind_needs_convergence(current, kind_derivation.kind):
                return current
            await self._edition_store.update_kind(
                edition_id=current.id, kind=kind_derivation.kind
            )
            previous_kind = current.kind
        self._logger.info(
            "Converged edition kind",
            project_id=edition.project_id,
            edition_id=edition.id,
            edition_slug=edition.slug,
            previous_kind=previous_kind.value,
            edition_kind=kind_derivation.kind.value,
            kind_trigger="keeper_sync",
            kind_derivation_source=kind_derivation.source.value,
            kind_detail=kind_derivation.detail,
        )
        return edition.model_copy(update={"kind": kind_derivation.kind})

    async def sync_build(
        self,
        *,
        org_id: int,
        project: Project,
        edition: Edition,
        ltd_edition: LtdEdition,
        ltd_build: LtdBuild | None = None,
        org_slug: str | None = None,
        ltd_lag_since: datetime | None = None,
    ) -> BuildSyncOutcome:
        """Sync the LTD edition's current build into Docverse.

        Short-circuits when ``keeper_sync_state`` already records a
        Docverse build whose ``date_rebuilt_seen`` matches LTD's and
        has not been retracted (:data:`_DATE_REBUILT_RETRACTED_KEY`).

        ``ltd_build`` may be passed in by callers that already fetched
        the build (e.g. ``sync_edition`` does so for ``manual`` editions
        to derive the tracking pair). Skipping the refetch saves a round
        trip to LTD.

        ``ltd_lag_since`` is the LTD ``date_rebuilt`` a copy's
        :class:`BuildCopyReport` measures ``ltd_lag_seconds`` from, or
        ``None`` for no lag. ``sync_edition`` sets it only for a rebuild
        of an edition Docverse already mirrors or the first import of an
        edition LTD created after the project (see
        :func:`_measures_sync_lag`), so this method never decides it.

        The bucket prefix the content is read from is resolved once, by
        :meth:`_resolve_build_source`, and that one prefix feeds both the
        manifest hash and the copy — see that method for the
        ``AccessDenied`` recovery it performs.
        """
        if ltd_edition.build_url is None:
            msg = "sync_build requires an edition with build_url set"
            raise ValueError(msg)
        if ltd_build is None:
            ltd_build = await self._ltd_client.get_build_by_url(
                str(ltd_edition.build_url)
            )
        if not ltd_build.uploaded:
            msg = (
                f"LTD build id={ltd_build.ltd_id} for edition"
                f" {ltd_edition.slug!r} reports uploaded=False; refusing"
                " to sync a half-uploaded build"
            )
            raise RuntimeError(msg)

        async with self._session.begin():
            existing_state = await self._state_store.get(
                org_id=org_id,
                resource_type=ResourceType.build,
                ltd_id=ltd_build.ltd_id,
            )

        if existing_state is not None and (
            existing_state.date_rebuilt_seen == ltd_edition.date_rebuilt
            and existing_state.docverse_id is not None
            # A retracted marker is not a matching one, however the two
            # columns happen to compare — see
            # :data:`_DATE_REBUILT_RETRACTED_KEY`.
            and not _date_rebuilt_marker_retracted(existing_state)
        ):
            async with self._session.begin():
                await self._state_store.upsert(
                    org_id=org_id,
                    resource_type=ResourceType.build,
                    ltd_id=ltd_build.ltd_id,
                    ltd_slug=ltd_build.slug,
                    date_last_synced=_now(),
                )
            self._logger.info(
                "Sync short-circuited: state matches LTD",
                ltd_build_id=ltd_build.ltd_id,
                edition_slug=edition.slug,
            )
            return BuildSyncOutcome(
                docverse_build_id=existing_state.docverse_id,
                docverse_build_public_id=None,
                short_circuited=True,
                content_hash=existing_state.content_hash,
                object_count=None,
                total_size_bytes=None,
                ltd_date_created=ltd_build.date_created,
            )

        source = await self._resolve_build_source(
            ltd_build=ltd_build, ltd_edition=ltd_edition, project=project
        )
        manifest_hash = source.manifest_hash
        # Both remaining transactions may repoint this edition, so both
        # run under its EDITION_UPDATE lock — see the audit note on
        # :meth:`_finalize_synced_build`.
        async with (
            self._edition_update_lock(
                org_id=org_id, project_id=project.id, edition_id=edition.id
            ),
            self._session.begin(),
        ):
            existing_build = (
                await self._build_store.get_completed_by_content_hash(
                    project_id=project.id, content_hash=manifest_hash
                )
            )
            if existing_build is not None:
                if edition.current_build_id != existing_build.id:
                    # Convergence intentionally targets the oldest
                    # completed build with this content hash so the
                    # canonical row is stable; bypass the date guard
                    # because re-pointing the edition backwards to that
                    # row is the de-duplicating choice when the user-
                    # visible content is identical.
                    await self._edition_store.set_current_build(
                        edition_id=edition.id,
                        build_id=existing_build.id,
                        skip_date_guard=True,
                        project_id=edition.project_id,
                        is_default=edition.is_default,
                    )
                await self._state_store.upsert(
                    org_id=org_id,
                    resource_type=ResourceType.build,
                    ltd_id=ltd_build.ltd_id,
                    ltd_slug=ltd_build.slug,
                    docverse_id=existing_build.id,
                    date_last_synced=_now(),
                    date_rebuilt_seen=ltd_edition.date_rebuilt,
                    content_hash=manifest_hash,
                    annotations=source.annotations,
                )
        if existing_build is not None:
            self._logger.info(
                "Sync converged on existing Docverse build",
                ltd_build_id=ltd_build.ltd_id,
                docverse_build_public_id=serialize_base32_id(
                    existing_build.public_id
                ),
                edition_slug=edition.slug,
                content_hash=manifest_hash,
            )
            return BuildSyncOutcome(
                docverse_build_id=existing_build.id,
                docverse_build_public_id=serialize_base32_id(
                    existing_build.public_id
                ),
                short_circuited=True,
                content_hash=manifest_hash,
                object_count=None,
                total_size_bytes=None,
                ltd_date_created=ltd_build.date_created,
            )

        git_ref = derive_synced_build_git_ref(ltd_edition, ltd_build)
        async with self._session.begin():
            await self._reclaim_orphan_placeholders(
                project_id=project.id,
                project_slug=project.slug,
                org_slug=org_slug,
                edition_slug=edition.slug,
                git_ref=git_ref,
            )
            new_build = await self._create_synced_build(
                project=project, git_ref=git_ref
            )

        copy_result = await self._copy_build_content(
            source_prefix=source.prefix,
            dest_prefix=new_build.storage_prefix,
            project_slug=project.slug,
            ltd_date_rebuilt=ltd_lag_since,
            logger=self._logger.bind(
                ltd_build_id=ltd_build.ltd_id,
                edition_slug=edition.slug,
                project=project.slug,
                docverse_build_public_id=serialize_base32_id(
                    new_build.public_id
                ),
                ltd_source_prefix=source.prefix,
            ),
        )

        # The hash the dedupe/convergence decision above was made on and
        # the bytes just copied are two reads of the same prefix at two
        # different times. For a build prefix that is a distinction
        # without a difference (LTD never rewrites one), but the ``v/``
        # fallback reads a prefix LTD overwrites on every republish, so
        # the two can disagree — see :class:`_ResolvedBuildSource`. The
        # check is unconditional because a build-prefix disagreement
        # would be a copier bug worth the same alarm, and because
        # comparing two strings we already hold is free.
        source_mutated = copy_result.content_hash != source.manifest_hash
        annotations = source.annotations
        if source_mutated:
            # The hash that is no longer true of anything is still the
            # hash the resolution branched on, so keep it on the row:
            # a log line naming it will have rotated away long before
            # anyone asks why this build exists.
            annotations = {
                **annotations,
                "ltd_source_manifest_hash": source.manifest_hash,
                # Retracting the marker below is only half the signal:
                # an LTD edition with no ``date_rebuilt`` would make the
                # cleared column compare equal to LTD's ``NULL`` and
                # short-circuit anyway. This says the clear happened.
                _DATE_REBUILT_RETRACTED_KEY: True,
            }
            self._logger.warning(
                "LTD source prefix changed between hash and copy; importing"
                " the copied bytes and forcing a re-sync",
                ltd_build_id=ltd_build.ltd_id,
                ltd_edition_slug=ltd_edition.slug,
                edition_slug=edition.slug,
                project=project.slug,
                ltd_source_prefix=source.prefix,
                ltd_source_prefix_origin=annotations[
                    "ltd_source_prefix_origin"
                ],
                resolved_manifest_hash=source.manifest_hash,
                content_hash=copy_result.content_hash,
            )

        async with (
            self._edition_update_lock(
                org_id=org_id, project_id=project.id, edition_id=edition.id
            ),
            self._session.begin(),
        ):
            await self._finalize_synced_build(
                build=new_build,
                edition=edition,
                project_slug=project.slug,
                org_slug=org_slug,
                copy_result=copy_result,
            )
            await self._state_store.upsert(
                org_id=org_id,
                resource_type=ResourceType.build,
                ltd_id=ltd_build.ltd_id,
                ltd_slug=ltd_build.slug,
                docverse_id=new_build.id,
                date_last_synced=_now(),
                # Recording LTD's ``date_rebuilt`` claims "this LTD
                # rebuild is imported". After a mutation we imported a
                # prefix state that no longer exists, so the marker is
                # retracted (not merely left alone — a stale row could
                # already carry a matching one) and the next poll
                # re-resolves the edition rather than short-circuiting.
                # The retraction is carried by the annotation written
                # above as well as by this clear, because clearing to
                # ``NULL`` says nothing on an edition LTD reports with a
                # null ``date_rebuilt``.
                date_rebuilt_seen=(
                    None if source_mutated else ltd_edition.date_rebuilt
                ),
                clear_date_rebuilt_seen=source_mutated,
                content_hash=copy_result.content_hash,
                annotations=annotations,
            )

        self._logger.info(
            "Synced LTD build into Docverse",
            ltd_build_id=ltd_build.ltd_id,
            docverse_build_public_id=serialize_base32_id(new_build.public_id),
            edition_slug=edition.slug,
            content_hash=copy_result.content_hash,
            ltd_source_prefix=source.prefix,
            ltd_source_prefix_origin=source.annotations[
                "ltd_source_prefix_origin"
            ],
        )
        return BuildSyncOutcome(
            docverse_build_id=new_build.id,
            docverse_build_public_id=serialize_base32_id(new_build.public_id),
            short_circuited=False,
            content_hash=copy_result.content_hash,
            object_count=copy_result.object_count,
            total_size_bytes=copy_result.total_size_bytes,
            ltd_date_created=ltd_build.date_created,
        )

    async def _copy_build_content(
        self,
        *,
        source_prefix: str,
        dest_prefix: str,
        project_slug: str,
        ltd_date_rebuilt: datetime | None,
        logger: structlog.stdlib.BoundLogger,
    ) -> CopyResult:
        """Copy one build's content and report the copy to the hook.

        Runs :meth:`_copy_with_build_retry` and then hands
        ``on_build_copied`` one :class:`BuildCopyReport` for it — after a
        success and after a failure alike, so the metrics event the
        worker publishes also covers the copies that went wrong. The
        failure still propagates unchanged once the report is out. A
        cancelled copy (the arq job timing out) is not reported: it
        neither landed nor failed on its own account.

        ``ltd_date_rebuilt`` is the LTD edition's ``date_rebuilt``, which
        the report measures its ``ltd_lag_seconds`` from, or ``None`` when
        this import measures no lag (``sync_build``'s ``ltd_lag_since``).
        """
        started = monotonic()
        passes: list[CopyTally] = []
        try:
            result = await self._copy_with_build_retry(
                source_prefix=source_prefix,
                dest_prefix=dest_prefix,
                passes=passes,
                logger=logger,
            )
        except Exception:
            await self._report_build_copy(
                project_slug=project_slug,
                passes=passes,
                started=started,
                ltd_date_rebuilt=ltd_date_rebuilt,
                succeeded=False,
                logger=logger,
            )
            # A bare ``raise`` re-raises the copy's own exception as it
            # stands — the report above does not become its context.
            raise
        await self._report_build_copy(
            project_slug=project_slug,
            passes=passes,
            started=started,
            ltd_date_rebuilt=ltd_date_rebuilt,
            succeeded=True,
            logger=logger,
        )
        return result

    async def _copy_with_build_retry(
        self,
        *,
        source_prefix: str,
        dest_prefix: str,
        passes: list[CopyTally],
        logger: structlog.stdlib.BoundLogger,
    ) -> CopyResult:
        """Copy one build's content, re-running once after a transport error.

        The build-level backstop for an outage on either end of the copy
        (PRD #685). An R2 connect outage that outlasts one object's whole
        upload budget, or an LTD S3 timeout or dropped connection during
        a download (which has no per-object budget, only botocore's own
        retries), fails the copy with that object's transport error; this
        waits
        ``copy_retry_delay_seconds`` and runs the copy exactly once more
        into the same ``dest_prefix``. That is safe because a copy is
        content-hashed and idempotent — objects that already landed are
        rewritten with the same bytes — and because :meth:`sync_build`
        calls this between its transactions, so the wait holds no
        database transaction or advisory lock.

        Only a failure :func:`_retryable_transport_error` recognizes — an
        HTTPX2 transport error from the R2 upload or a botocore transport
        error from the LTD download — is re-run. Anything else — an LTD
        ``AccessDenied``, a botocore ``ClientError`` (even a ``SlowDown``
        throttle), an ``httpx2.HTTPStatusError`` from an upload that kept
        getting a bad status — and a second failure of any kind propagate
        unchanged, so :meth:`sync_edition`'s per-edition failure
        accounting and the orphan-placeholder reclaim see exactly what
        they did before.

        Each pass's :class:`CopyTally` is appended to ``passes`` before
        the pass starts, so the caller can report on every pass that ran
        whether this returns or raises.
        """
        first = CopyTally()
        passes.append(first)
        try:
            return await self._copy_callable(source_prefix, dest_prefix, first)
        except Exception as exc:
            transport_error = _retryable_transport_error(exc)
            if transport_error is None:
                raise
            logger.warning(
                "Retrying build copy after transport error",
                error=repr(transport_error),
                error_type=type(transport_error).__name__,
                retry_delay=self._copy_retry_delay_seconds,
                dest_prefix=dest_prefix,
            )
        # Outside the ``except`` block on purpose: a second failure then
        # propagates as itself, without the first chained on as its
        # ``__context__``.
        await _sleep(self._copy_retry_delay_seconds)
        second = CopyTally()
        passes.append(second)
        return await self._copy_callable(source_prefix, dest_prefix, second)

    async def _report_build_copy(
        self,
        *,
        project_slug: str,
        passes: Sequence[CopyTally],
        started: float,
        ltd_date_rebuilt: datetime | None,
        succeeded: bool,
        logger: structlog.stdlib.BoundLogger,
    ) -> None:
        """Hand ``on_build_copied`` the report for one build copy, if wired.

        The report is a side channel, so it may not decide the copy's
        fate: whatever building it or running the hook raises is sent to
        Sentry and logged, and the copy's own result or exception carries
        on as if it had not run — the same isolation ``sync_project``
        gives ``on_edition_synced``. A lag that cannot be measured costs
        only the lag (see :func:`_measure_ltd_lag_seconds`); the report
        still goes out.

        Called as the copy ends, so this is where both clocks stop:
        ``duration_seconds`` on the monotonic clock from ``started``, and
        ``ltd_lag_seconds`` on the wall clock from ``ltd_date_rebuilt``,
        the only clock LTD's timestamp can be compared against.
        """
        if self._on_build_copied is None:
            return
        duration_seconds = monotonic() - started
        try:
            last = passes[-1]
            report = BuildCopyReport(
                project_slug=project_slug,
                object_count=last.object_count,
                total_size_bytes=last.total_size_bytes,
                duration_seconds=duration_seconds,
                peak_concurrent_copies=max(
                    tally.peak_concurrent_copies for tally in passes
                ),
                retried_object_count=sum(
                    tally.retried_object_count for tally in passes
                ),
                exhausted_object_count=sum(
                    tally.exhausted_object_count for tally in passes
                ),
                excluded_object_count=last.excluded_object_count,
                build_retry_used=len(passes) > 1,
                succeeded=succeeded,
                ltd_lag_seconds=_measure_ltd_lag_seconds(
                    ltd_date_rebuilt, logger=logger
                ),
            )
            await self._on_build_copied(report)
        except Exception as exc:
            sentry_sdk.capture_exception(exc)
            logger.exception("on_build_copied callback raised; continuing")

    async def _resolve_build_source(
        self,
        *,
        ltd_build: LtdBuild,
        ltd_edition: LtdEdition,
        project: Project,
    ) -> _ResolvedBuildSource:
        """Pick the LTD prefix this build's content is readable from.

        ``LtdBuild.bucket_root_dir`` — ``<product>/builds/<build-slug>/``
        — is the primary source and stays the source everywhere it
        works, so already-synced projects re-hash to exactly the same
        value and nothing is re-copied.

        LTD's earliest uploads, though, wrote those build objects with no
        public-read ACL, and :class:`~docverse_server.storage.ltd.LtdS3Source`
        is deliberately anonymous, so every ``GetObject`` under the
        prefix answers ``AccessDenied`` (#516). LTD's publish step also
        copied the same bytes to the edition prefix,
        ``<product>/v/<edition-slug>/``, and *that* copy is public —
        it is what Fastly serves. Measured on documenteer 2026-08-12:
        1,863 objects across the 19 denied editions, 100% readable from
        the edition prefix, object counts matching the build prefixes
        exactly.

        So a denial — and *only* a denial — falls back to the edition
        prefix. An empty or missing build prefix hashes to the empty
        manifest as before rather than silently importing whatever the
        edition prefix holds, and the default edition has no ``v/``
        sibling to fall back to at all (LTD serves it from the product
        root), which :func:`derive_edition_source_prefix` enforces.

        A fallback that finds nothing — denied again, or an edition
        prefix with no keys under it — re-raises the denial, leaving the
        edition to ``sync_project``'s per-edition failure boundary
        exactly as before this recovery path existed.
        """
        build_prefix = _ensure_trailing_slash(ltd_build.bucket_root_dir)
        try:
            manifest_hash = await self._manifest_callable(build_prefix)
        except LtdSourceAccessDeniedError:
            edition_prefix = derive_edition_source_prefix(
                bucket_root_dir=ltd_build.bucket_root_dir,
                ltd_edition_slug=ltd_edition.slug,
            )
            if edition_prefix is None:
                raise
            self._logger.info(
                "LTD build prefix is unreadable; retrying from the"
                " edition prefix",
                ltd_build_id=ltd_build.ltd_id,
                ltd_edition_slug=ltd_edition.slug,
                ltd_build_prefix=build_prefix,
                ltd_edition_prefix=edition_prefix,
                project=project.slug,
            )
            manifest_hash = await self._manifest_callable(edition_prefix)
            if manifest_hash == EMPTY_MANIFEST_HASH:
                # Nothing was published under the edition prefix either.
                # Importing the empty manifest would finalize a
                # zero-object build and leave the edition serving 404s
                # while the sync reported success, so the denial stands
                # and the edition stays retryable.
                self._logger.warning(
                    "LTD edition prefix is empty; cannot recover the"
                    " unreadable build",
                    ltd_build_id=ltd_build.ltd_id,
                    ltd_edition_slug=ltd_edition.slug,
                    ltd_build_prefix=build_prefix,
                    ltd_edition_prefix=edition_prefix,
                    project=project.slug,
                )
                raise
            self._logger.info(
                "Recovered LTD build content from the edition prefix",
                ltd_build_id=ltd_build.ltd_id,
                ltd_edition_slug=ltd_edition.slug,
                ltd_build_prefix=build_prefix,
                ltd_edition_prefix=edition_prefix,
                content_hash=manifest_hash,
                project=project.slug,
            )
            return _ResolvedBuildSource(
                prefix=edition_prefix,
                manifest_hash=manifest_hash,
                from_edition_prefix=True,
            )
        return _ResolvedBuildSource(
            prefix=build_prefix,
            manifest_hash=manifest_hash,
            from_edition_prefix=False,
        )

    async def _reclaim_orphan_placeholders(
        self,
        *,
        project_id: int,
        git_ref: str,
        project_slug: str | None = None,
        org_slug: str | None = None,
        edition_slug: str | None = None,
    ) -> None:
        """Fail stale ``pending`` placeholders left by a crashed prior run.

        ``sync_build`` writes the placeholder build row in one
        transaction, copies bucket content outside the database, then
        finalizes the build in a second transaction. A worker that
        crashes between those two commits leaves a ``pending`` build
        row behind that will never advance. Without reclaim, every
        retry simply adds another orphan. This finds prior orphans for
        the same ``(project_id, git_ref)`` that were created with the
        keeper-sync uploader more than
        ``self._orphan_reclaim_max_age`` ago and transitions them to
        ``failed`` so they stop showing up in the project's build
        list.
        """
        cutoff = _now() - self._orphan_reclaim_max_age
        orphans = await self._build_store.list_pending_older_than(
            project_id=project_id,
            git_ref=git_ref,
            uploader=_SYNC_UPLOADER,
            older_than=cutoff,
        )
        if not orphans:
            return
        reclaimed_ids: list[int] = []
        for orphan in orphans:
            await self._build_store.transition_status(
                build_id=orphan.id,
                new_status=BuildStatus.failed,
                org_slug=org_slug,
                project_slug=project_slug,
                edition_slug=edition_slug,
            )
            reclaimed_ids.append(orphan.id)
        self._logger.warning(
            "Reclaimed orphaned keeper-sync placeholder builds",
            reclaimed_build_ids=reclaimed_ids,
            project_id=project_id,
            git_ref=git_ref,
        )

    async def _create_synced_build(
        self, *, project: Project, git_ref: str
    ) -> Build:
        """Insert a placeholder build row that the copier can write into."""
        return await self._build_store.create(
            project_id=project.id,
            project_slug=project.slug,
            data=BuildCreate(
                git_ref=git_ref,
                content_hash=PLACEHOLDER_CONTENT_HASH,
            ),
            uploader=_SYNC_UPLOADER,
        )

    async def _finalize_synced_build(
        self,
        *,
        build: Build,
        edition: Edition,
        copy_result: CopyResult,
        project_slug: str | None = None,
        org_slug: str | None = None,
    ) -> None:
        """Mark the build complete and atomically point the edition at it.

        Runs inside a single ``session.begin()`` so a crash between the
        build-side update and the edition-side update cannot leave the
        edition pointing at a build that does not exist or vice versa.

        The caller holds this edition's ``EDITION_UPDATE`` lock across
        that transaction. Unlike the aggregate path, there is no
        read-check-write here to make atomic — the pointer move is
        unconditional (``skip_date_guard=True``), so the lock changes no
        ordering: whichever writer goes second still wins, and correcting
        *that* would need a version guard on the concrete edition, which
        is a separate question from this one. What the lock does buy is
        mutual exclusion with ``publish_edition``, which holds the same
        key while it reads the edition's build and pushes the CDN
        pointer: without it a keeper-sync repoint could land mid-publish
        and leave the CDN serving one build while the row records
        another as published.

        This is a **composite writer** in the sense
        :mod:`docverse_server.storage.edition_store` documents: four
        locked writes on the ``builds`` row stand between the start of
        the transaction and the repoint at the end of it. Left to
        itself the transaction would therefore run ``builds ->
        projects -> editions``, the reverse of the project soft-delete
        cascade, and a DELETE landing on this project mid-sync would
        deadlock against it — with nowhere to retry on either side.
        :meth:`~docverse_server.storage.edition_store.EditionStore.lock_for_repoint`
        moves the whole wait to the head of the transaction instead; the
        ``set_current_build`` below then re-locks rows already held,
        which costs nothing.
        """
        await self._edition_store.lock_for_repoint(
            edition_id=edition.id,
            project_id=edition.project_id,
            is_default=edition.is_default,
        )
        await self._build_store.update_content_hash(
            build_id=build.id,
            content_hash=copy_result.content_hash,
            org_slug=org_slug,
            project_slug=project_slug,
            edition_slug=edition.slug,
        )
        await self._build_store.update_inventory(
            build_id=build.id,
            object_count=copy_result.object_count,
            total_size_bytes=copy_result.total_size_bytes,
            org_slug=org_slug,
            project_slug=project_slug,
            edition_slug=edition.slug,
        )
        await self._build_store.transition_status(
            build_id=build.id,
            new_status=BuildStatus.processing,
            org_slug=org_slug,
            project_slug=project_slug,
            edition_slug=edition.slug,
        )
        await self._build_store.transition_status(
            build_id=build.id,
            new_status=BuildStatus.completed,
            org_slug=org_slug,
            project_slug=project_slug,
            edition_slug=edition.slug,
        )
        await self._edition_store.set_current_build(
            edition_id=edition.id,
            build_id=build.id,
            skip_date_guard=True,
            project_id=edition.project_id,
            is_default=edition.is_default,
        )


def _now() -> datetime:
    return datetime.now(tz=UTC)


def _measure_ltd_lag_seconds(
    ltd_date_rebuilt: datetime | None,
    *,
    logger: structlog.stdlib.BoundLogger,
) -> float | None:
    """Measure a build copy's ``ltd_lag_seconds``, or give ``None``.

    ``None`` when there is no ``ltd_date_rebuilt`` to measure from, and
    also when it cannot be compared against Docverse's clock. An LTD
    response cannot hand the service a naive timestamp
    (:class:`~docverse_server.storage.ltd.LtdEdition` reads one as UTC),
    but the lag is a metrics-only calculation, so a ``TypeError`` from
    any other source of the value is sent to Sentry and logged rather
    than raised: it costs the report its lag, never the copy its outcome.
    """
    if ltd_date_rebuilt is None:
        return None
    try:
        return (_now() - ltd_date_rebuilt).total_seconds()
    except TypeError as exc:
        sentry_sdk.capture_exception(exc)
        logger.exception(
            "Could not measure LTD sync lag; reporting none",
            ltd_date_rebuilt=ltd_date_rebuilt.isoformat(),
        )
        return None


async def _sleep(delay: float) -> None:
    """Wait before re-running a failed build copy.

    A seam over :func:`asyncio.sleep` so tests can stub the build-level
    copy retry's wait without stubbing every other sleep in the process.
    """
    await asyncio.sleep(delay)


#: Transport failures on either end of a build copy: the HTTPX2 errors of
#: the R2 presigned upload and the botocore errors of the LTD download.
_RETRYABLE_COPY_TRANSPORT_ERRORS: tuple[type[BaseException], ...] = (
    *RETRYABLE_TRANSPORT_ERRORS,
    *RETRYABLE_SOURCE_TRANSPORT_ERRORS,
)


def _retryable_transport_error(exc: BaseException) -> BaseException | None:
    """Return the transport error behind a failed build copy, if any.

    Checks ``exc`` and then each explicit ``__cause__`` beneath it, and
    returns the first one that is a transport failure on either end of
    the copy: an R2 upload's
    :data:`~docverse_server.storage._http_retry.RETRYABLE_TRANSPORT_ERRORS`
    or an LTD download's
    :data:`~docverse_server.storage.ltd.RETRYABLE_SOURCE_TRANSPORT_ERRORS`.
    The copier re-raises the first failing object's own exception with
    its chain intact, so the transport error is normally ``exc`` itself;
    walking the causes also recognizes one a caller wrapped with
    ``raise ... from``. Implicit ``__context__`` links are not followed:
    an exception merely raised while handling a transport error says
    nothing about whether a re-run can succeed.
    """
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        if isinstance(current, _RETRYABLE_COPY_TRANSPORT_ERRORS):
            return current
        seen.add(id(current))
        current = current.__cause__
    return None


def _main_first(ltd_editions: Sequence[LtdEdition]) -> list[LtdEdition]:
    """Return *ltd_editions* with LTD's ``main`` edition moved to the front.

    The walk order of a sliced :meth:`KeeperSyncService.sync_project`.
    LTD lists a product's editions newest-first, which puts ``main`` —
    usually the first edition created — last, so a chain of slices
    would otherwise publish the default edition only in its final
    slice. Every other edition keeps LTD's relative order.
    """
    main = [e for e in ltd_editions if is_ltd_main(e.slug)]
    rest = [e for e in ltd_editions if not is_ltd_main(e.slug)]
    return main + rest


def _ensure_trailing_slash(prefix: str) -> str:
    return prefix if prefix.endswith("/") else f"{prefix}/"


def _aggregate_accepts(edition: Edition, candidate: SemverVersion) -> bool:
    """Report whether *candidate* may advance an aggregate's pointer.

    LTD hands editions back in no particular version order, so without a
    guard a project with 81 releases would leave ``15`` pointing at
    whichever ``15.x.y`` happened to sync last.

    The policy itself lives in
    :func:`~docverse_server.domain.version.accepts_version_advance`,
    shared with the version-mode arm of
    ``EditionTrackingService._should_update`` so a change to one cannot
    drift migrated aggregate pointers away from natively built ones.
    Callers reach here only once ``edition.tracking_mode`` has been
    confirmed to equal the aggregate spec's, so the mode is always a
    semver one.
    """
    return accepts_version_advance(
        candidate=candidate,
        current_build_id=edition.current_build_id,
        current_build_git_ref=edition.current_build_git_ref,
        mode=edition.tracking_mode,
    )


def _resolve_rewrite_rules(
    *, org: Organization, project: Project
) -> list[AnySlugRewriteRule]:
    """Resolve the project's effective slug-rewrite rules.

    Mirrors :class:`~docverse_server.services.edition_tracking.EditionTrackingService`:
    a project's rule list, when set, entirely replaces the org's — there
    is no merging (SQR-112 inheritance rule). "Set" means not ``None``,
    so an explicit ``[]`` opts the project out of the org's rules.
    """  # noqa: E501
    return resolve_slug_rewrite_rules(
        project=project.slug_rewrite_rules,
        org=org.slug_rewrite_rules,
    )


def _transient_edition_from_ltd(
    *,
    ltd_edition: LtdEdition,
    project_id: int,
    rewrite_rules: Sequence[AnySlugRewriteRule] = (),
) -> Edition | None:
    """Build a transient ``Edition`` from an LTD edition for proactive eval.

    The proactive lifecycle pass evaluates :func:`evaluate_lifecycle`
    against editions that may not have a Docverse row yet, so we
    synthesise a domain :class:`Edition` from the LTD edition's
    metadata. Only ``draft_inactivity`` and ``ref_deleted`` participate
    in the proactive pass, so the transient only needs the fields
    those two predicates read: ``kind``, ``tracking_mode``,
    ``tracking_params``, ``lifecycle_exempt``, ``date_deleted``, and
    ``date_updated``.

    ``kind`` in particular must come from the same mode-first
    derivation :meth:`KeeperSyncService.sync_edition` uses, or the
    proactive pass would evaluate a release-to-be as a ``draft`` and
    tombstone it ``lifecycle_preemptive`` before it is ever imported.

    Returns ``None`` when the LTD edition's mode requires the
    currently-published build to map (``manual``) — the proactive
    evaluator deliberately does not fetch builds (defeats the
    bandwidth-saving point). Those editions fall through to
    ``sync_edition`` and the regular ``lifecycle_eval`` pass handles
    them post-import. The dates come from :func:`derive_edition_dates`,
    the same mapping :meth:`KeeperSyncService.sync_edition` stamps onto
    the imported row, so ``draft_inactivity`` judges an edition on the
    same clock before and after its import.
    """
    try:
        tracking = map_edition_tracking(ltd_edition, build=None)
    except ValueError:
        return None
    date_created, date_updated = derive_edition_dates(ltd_edition)
    return Edition(
        id=ltd_edition.ltd_id,
        slug=derive_edition_slug(ltd_edition.slug),
        title=ltd_edition.title,
        project_id=project_id,
        kind=derive_edition_kind(
            ltd_edition,
            git_ref=tracking.tracking_params.get("git_ref"),
            rules=rewrite_rules,
        ).kind,
        tracking_mode=tracking.tracking_mode,
        tracking_params=tracking.tracking_params or None,
        lifecycle_exempt=False,
        date_created=date_created,
        date_updated=date_updated,
        date_deleted=None,
    )
