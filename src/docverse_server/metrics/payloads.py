"""Sasquatch metrics event payloads for Docverse.

Almost every payload derives from :class:`DocverseEventBase`, which
carries the two dimensions every Docverse metric is sliced by —
``organization`` and ``project``. The exceptions are
:class:`ApiRequestEvent`, which usually addresses no organization and
so carries both as optional fields of its own, and
:class:`GitHubWebhookReceivedEvent`, which is never resolved to one and
carries neither. Payloads are
deliberately **scalar-only** (the Avro/InfluxDB backing store rejects
nested structures; see
:meth:`safir.metrics.EventPayload.validate_structure`), and durations are
expressed as :class:`datetime.timedelta`.
"""

from __future__ import annotations

from datetime import timedelta

from pydantic import field_validator
from safir.metrics import EventPayload

from .enums import (
    ConditionalGetEndpoint,
    ConditionalGetOutcome,
    ConditionalGetPrecondition,
    EditionPublishTrigger,
    HttpMethod,
    HttpStatusClass,
    KeeperSyncPushCheckOutcome,
    LifecycleAction,
    LifecycleActionTrigger,
    LifecycleReapAction,
    MembershipChangeAction,
    MetricsEditionKind,
    MetricsOrgRole,
    MetricsPrincipalType,
    WebhookOutcome,
)

__all__ = [
    "ApiRequestEvent",
    "BuildContentCopiedEvent",
    "BuildProcessedEvent",
    "BuildUploadedEvent",
    "ConditionalGetEvent",
    "DashboardBuiltEvent",
    "DocverseEventBase",
    "EditionLifecycleEvent",
    "EditionPublishedEvent",
    "EditionReconcileCompletedEvent",
    "ExcludedPathScrubCompletedEvent",
    "GitHubWebhookReceivedEvent",
    "KeeperSyncPushCheckEvent",
    "KeeperSyncRunCompletedEvent",
    "LifecycleActionEvent",
    "MembershipChangedEvent",
    "ProjectLifecycleEvent",
    "PurgatoryCleanupCompletedEvent",
    "ResourceInventoryEvent",
]


class DocverseEventBase(EventPayload):
    """Common dimensions shared by every Docverse metrics event.

    Every Docverse metric is analysed per organization, and almost all
    of them per project; carrying both on a shared base keeps the slice
    dimensions consistent across the catalog. ``project`` is ``None`` for
    org-scoped events (e.g. a future ``resource_inventory`` org row).
    """

    organization: str
    """Slug of the organization the event belongs to."""

    project: str | None
    """Slug of the project, or ``None`` for org-scoped events."""


class BuildUploadedEvent(DocverseEventBase):
    """A client signalled that a build's upload is complete.

    Emitted from the ``PATCH .../builds/{build}`` handler when the build
    transitions ``pending -> processing``. The provenance fields are
    copied from the build's annotations (``None`` where the uploader did
    not annotate them) and give SQuaRE adoption/source signal.
    """

    uploader: str
    """Principal (user or bot) that uploaded the build."""

    commit_sha: str | None
    """Git commit SHA the build was produced from, if annotated."""

    github_repository: str | None
    """``owner/repo`` that produced the build, if annotated."""

    github_run_id: str | None
    """GitHub Actions run ID, if annotated."""

    github_actor: str | None
    """GitHub user or app that triggered the run, if annotated."""

    ci_platform: str | None
    """CI platform that produced the build, if annotated."""


class BuildProcessedEvent(DocverseEventBase):
    """A build finished processing in the ``build_processing`` worker.

    Covers all three terminal outcomes: a successful unpack+upload, a
    failed one (``success=False``), and a stale build that was skipped
    because a newer build for the same
    ``(project, git_ref, alternate_name)`` superseded it
    (``stale_skipped=True``). Builds of one ref under different
    alternate names, or one with an alternate name and one without, do
    not supersede each other.
    """

    success: bool
    """Whether processing completed without error."""

    object_count: int | None
    """Number of objects uploaded, or ``None`` when nothing was uploaded."""

    total_size_bytes: int | None
    """Total uploaded size in bytes, or ``None`` when nothing was uploaded."""

    editions_updated: int
    """Number of editions repointed at this build."""

    editions_skipped: int
    """Number of tracking editions left unchanged."""

    stale_skipped: bool
    """Whether this build was skipped as superseded by a newer build."""

    elapsed: timedelta
    """Wall-clock time the worker spent on this build."""

    excluded_object_count: int | None
    """Tarball members skipped as excluded cache paths.

    Regular-file members whose path
    ``docverse.excluded_paths.is_excluded_path`` matches, such as
    Sphinx's ``.doctrees/`` pickles and ``.buildinfo``, which a client
    from before PRD #853 still puts in its tarball. They are neither
    uploaded nor counted in :attr:`object_count`. ``None`` when nothing
    was unpacked, like :attr:`object_count`.
    """

    excluded_bytes: int | None
    """Bytes of the excluded members, from their tar headers.

    ``None`` when nothing was unpacked, like :attr:`total_size_bytes`.
    """


class DashboardBuiltEvent(DocverseEventBase):
    """A dashboard finished building in the ``dashboard_build`` worker.

    Covers both terminal outcomes: a successful render+upload and a
    failed one (``success=False``). The object counters are ``None`` on
    the failure path, where nothing was uploaded.
    """

    success: bool
    """Whether the dashboard build completed without error."""

    object_count: int | None
    """Number of dashboard artifacts uploaded, or ``None`` on failure."""

    total_size_bytes: int | None
    """Total uploaded dashboard size in bytes, or ``None`` on failure."""

    elapsed: timedelta
    """Wall-clock time the worker spent on this dashboard build."""


class EditionPublishedEvent(DocverseEventBase):
    """An edition's current build finished publishing to the CDN.

    Emitted from the ``publish_edition`` worker's success terminal.
    """

    edition_kind: MetricsEditionKind
    """Kind of the published edition."""

    trigger: EditionPublishTrigger
    """What flow drove this publish (build fan-out vs. keeper-sync)."""

    elapsed: timedelta
    """Wall-clock time the worker spent on this publish."""

    ltd_lag: timedelta | None
    """How long LTD's rebuild of this edition took to reach the CDN.

    The publish's success time minus the ``date_rebuilt`` LTD Keeper
    reported for the edition, set only when a keeper-sync visit imported
    that rebuild and enqueued this publish, for an edition Docverse
    already mirrored or one LTD created after the Docverse project (a
    new branch's first import, including the wait for its first build).
    A semver aggregate (``15``, ``15.2``) the same visit moved reports
    its release's lag, because that release's rebuild is what moved it.
    A build-level copy retry happens inside the window and counts
    toward it.

    ``None`` whenever there is no LTD rebuild to measure from: the first
    import of an edition created before the Docverse project (a
    backfill), whose ``date_rebuilt`` predates Docverse mirroring it;
    the build fan-out, rollback, and reconcile publishes;
    keeper-sync's self-heal of an edition whose publish was lost;
    publish jobs enqueued before this field existed; and LTD editions
    that report no ``date_rebuilt``. Never clamped: clock skew between
    LTD and Docverse shows up as a negative value rather than hiding as
    zero.
    """


class EditionReconcileCompletedEvent(DocverseEventBase):
    """One organization's ``edition_reconcile`` tick finished.

    Emitted by the per-org loop once, after its ``queue_jobs`` row's
    terminal transition. Like the ``purgatory_cleanup`` sweep it keeps
    no run table, so this event is the durable record that the
    reconciler ran and what it found. The loop is dispatched per
    organization and one tick spans every project in it, so the event is
    org-scoped and ``project`` is always ``None``; a repair's
    project-scoped detail arrives as the ``edition_published`` event the
    re-driven publish itself emits, tagged ``trigger=reconcile``.

    Published for **every** tick, including the ones that found nothing.
    That is the point of it: a loop whose value is the claim "the edge
    still agrees with the database" has to say so on the ticks where
    nothing happened, or a silent reconciler and a dead one look the
    same on a dashboard.

    The counters are per-tick deltas over the editions this org owns.
    ``republished`` next to ``edition_published``'s ``reconcile``
    trigger is how much of an environment's publish traffic is the
    system healing itself; ``capped`` above zero on consecutive ticks is
    an organization drifting faster than one tick's cap can repair.
    """

    editions_scanned: int
    """Editions the tick considered, every bucket included."""

    pointers_read: int
    """Keys the org's edge answered the read-back with.

    Zero whenever ``cdn_checked`` is ``False``, which is the pair of
    fields that keeps "no edge to read" apart from "an edge serving
    nothing" — the second being a whole organization's worth of drift.
    """

    republished: int
    """Publishes the tick put back on the queue."""

    unpublished: int
    """Stranded CDN keys the tick deleted."""

    in_flight_skipped: int
    """Pairs a live ``publish_edition`` job still held.

    Both halves of that gate: the pairs the plan's snapshot already saw
    a job for, and the pairs that acquired one before the enqueue ran.
    """

    superseded_skipped: int
    """Planned republishes the edition had moved off before the enqueue.

    Repoints that landed after the plan was made. A steady trickle is an
    organization whose editions move faster than one tick takes to walk
    them — a reason to lower the per-job cap, not a failure.
    """

    deleted_skipped: int
    """Planned republishes whose edition was deleted before the enqueue.

    Soft-deletes that landed after the plan was made, most often the
    delete webhook for a branch removed as its pull request merged. Not
    a failure: the tick stood down instead of publishing a tombstone.
    """

    failed_left_alone: int
    """Pairs reading ``failed``; reported for operators, never re-driven."""

    unexpected_pointers: int
    """Keys for editions with no build to publish; reported, not acted on."""

    capped: int
    """Actions the per-job cap left for the next tick."""

    cdn_checked: bool
    """Whether the tick read the organization's edge back at all."""

    elapsed: timedelta
    """Wall-clock time the loop spent on this organization."""


class ProjectLifecycleEvent(DocverseEventBase):
    """A project was created, updated, or deleted via the projects handler.

    Consolidates the project management verbs into one event keyed by
    ``action`` (SQR-112 D4). Published from the FastAPI projects handler
    after the operation's final commit.
    """

    action: LifecycleAction
    """Which management operation occurred (create/update/delete)."""


class EditionLifecycleEvent(DocverseEventBase):
    """An edition was created, updated, deleted, rolled back, or restored.

    Consolidates the edition management verbs into one event keyed by
    ``action`` (SQR-112 D4). Published from the FastAPI editions handler
    after the operation's final commit — ``restore`` included, for the
    admin ``POST .../editions/{edition}/restore`` — and with ``restore``
    from the ``build_processing`` worker for each edition a build revived
    from a lifecycle soft-delete and from the ``keeper_sync_project``
    worker for each edition a sync brought back (PRD #830).
    """

    action: LifecycleAction
    """Which operation occurred (create/update/delete/rollback/restore)."""

    edition_kind: MetricsEditionKind
    """Kind of the edition the operation acted on."""


class KeeperSyncRunCompletedEvent(DocverseEventBase):
    """An LTD-keeper backfill run reached a terminal status.

    Emitted when
    :func:`docverse_server.services.keeper_sync_finalisation.maybe_finalise_run`
    actually rolls a ``keeper_sync_runs`` row to a terminal status (from
    any of the worker paths that finalise a run: ``keeper_sync_project``,
    ``publish_edition``, or the keeper-sync reaper). A keeper-sync run
    spans many projects, so it is org-scoped and ``project`` is always
    ``None``. ``success`` is ``True`` only when every attributed child
    job completed cleanly (run status ``succeeded``); a run with any
    failed child finalises ``partial_failure`` and reports
    ``success=False``.
    """

    success: bool
    """Whether the run finalised with no failed child jobs."""

    total_count: int
    """Total number of queue jobs attributed to the run."""

    succeeded_count: int
    """Number of attributed jobs that completed cleanly."""

    failed_count: int
    """Number of attributed jobs that failed (or soft-failed)."""

    elapsed: timedelta
    """Wall-clock time from the run starting to its terminal transition."""


class KeeperSyncPushCheckEvent(DocverseEventBase):
    """``tier_main`` visited one ref a GitHub push stamped on a project.

    A ``push`` stamps the pushed ref onto each LTD-synced project bound
    to the repository, and every five-minute ``keeper_sync_tier_main``
    tick visits each stamped ref until its window passes (PRD #803),
    including after a visit that enqueued the ref's sync (PRD #888), so
    a ref LTD rebuilds more than once in its window is caught each time.
    One event per ref per visit, published once the visit's stamps are
    settled, so the stream counts how often a push is caught
    (``rebuilt``, ``new_edition``) and how its window ends, with
    ``tier_main`` having enqueued the ref's sync (``completed``) or not
    (``expired``), and ``push_lag`` times how long a contributor's push
    takes to reach a sync. The closing outcomes report what ``tier_main``
    did, not whether a given upload was synced: see
    :func:`~docverse_server.services.keeper_sync.push_hints.closed_window_outcome`.

    ``project`` is the project's slug, which is also its LTD product
    slug. Never ``None``: the hot path is per project.
    """

    github_ref: str
    """The pushed branch or tag, normalized (``main``, not
    ``refs/heads/main``).

    A field, never a tag: branch names are minted per ticket, so as a
    tag they would grow a series per branch ever pushed.
    """

    outcome: KeeperSyncPushCheckOutcome
    """What the visit found."""

    enqueued: bool
    """Whether the visit enqueued the project's sync for this ref.

    ``True`` only for ``rebuilt`` and ``new_edition``, and not even then
    when a sync for the project already held its slot, or when the
    ref's last enqueue was for the same LTD rebuild less than
    :data:`~docverse_server.services.keeper_sync.push_hints.PUSHED_REF_REENQUEUE_BACKOFF`
    before; the ref then keeps its stamp and is checked again next
    tick. Always ``False`` on ``completed``, which reports a window
    closing, not an enqueue.
    """

    push_lag: timedelta | None
    """Time from the ref's latest push to the enqueue of the project's sync.

    The push time is when Docverse processed the ref's latest ``push``
    delivery, and the enqueue is the one this visit made, so the lag
    spans the repository's CI run, its upload to LTD, and the wait for
    the next ``tier_main`` tick. A ref that enqueues more than once in
    its window measures each enqueue from its latest push. Set exactly
    when ``enqueued`` is, and ``None`` for every other visit.
    """


class BuildContentCopiedEvent(DocverseEventBase):
    """A keeper-sync worker finished copying one build's content into R2.

    Emitted once per build-content copy — after the copy succeeds, and
    after it fails — by the ``keeper_sync_project`` worker. A copy that
    fails on a transport error and is re-run by the build-level retry
    (``KeeperSyncService.sync_build``) is still *one* copy, so it emits
    one event, with ``build_retry_used`` set and the object counters
    summed over both passes. The event is project-scoped: ``project`` is
    the Docverse project slug the build belongs to, and ``ltd_slug`` the
    LTD product it was copied from, which differ when the organization
    rewrites slugs.

    It exists to plot transport health over a sync campaign (PRD #685).
    ``retried_object_count`` rising across a campaign is R2 getting
    flaky while the per-object budget still absorbs it;
    ``exhausted_object_count`` above zero is an object that outlasted
    that whole budget, which on a copy with ``succeeded=True`` the
    build-level retry recovered and on one with ``succeeded=False``
    failed the edition.
    """

    ltd_slug: str
    """Slug of the LTD product the build was copied from."""

    object_count: int
    """Objects stored by the copy's last pass.

    The build's whole object count on success; on failure, the objects
    that pass stored before it stopped.
    """

    total_size_bytes: int
    """Bytes stored by the copy's last pass, counted as ``object_count``."""

    duration_seconds: float
    """Wall-clock seconds from the first pass starting to the last ending.

    Includes the build-level retry's wait when it ran. A float named in
    seconds, rather than the ``timedelta`` the other events carry, so it
    reads in the same unit as the ``elapsed_seconds`` on the upload
    retry log lines it is compared against.
    """

    peak_concurrent_copies: int
    """Most objects in flight at once, over both passes."""

    retried_object_count: int
    """Objects stored only after at least one upload retry.

    Summed over both passes; an object that exhausted its budget is
    counted in ``exhausted_object_count`` instead.
    """

    exhausted_object_count: int
    """Objects whose upload ran out of its retry budget, over both passes.

    Only failures a retry could have fixed count: a connect timeout or
    dropped connection, or a retryable status (``429``/``5xx``), that
    lasted every attempt. A ``403`` or a failed LTD download is not an
    exhausted upload.
    """

    build_retry_used: bool
    """Whether the build-level retry re-ran the copy after it failed."""

    succeeded: bool
    """Whether the copy, after any build-level retry, stored every object."""

    ltd_lag_seconds: float | None
    """Seconds from LTD's rebuild of the edition to this copy's end.

    The copy's completion time minus the ``date_rebuilt`` LTD Keeper
    reported for the edition the build was synced for, taken when the
    copy ended, whether it succeeded or failed; a build-level retry
    happens inside the window and counts toward it. It is the copy half
    of ``edition_published``'s ``ltd_lag``: subtracting it from that lag
    leaves the queue wait and the CDN publish. A float in seconds, like
    ``duration_seconds``, so the two read in the same unit.

    ``None`` on the first import of an edition created before the
    Docverse project (a backfill), whose ``date_rebuilt`` predates
    Docverse mirroring it, and when LTD reports no ``date_rebuilt`` for
    the edition. Never clamped: clock skew between
    LTD and Docverse shows up as a negative value rather than hiding as
    zero.
    """

    excluded_object_count: int | None
    """LTD keys the copy's last pass left behind as excluded cache paths.

    Keys under the build's LTD prefix whose relative path
    ``docverse.excluded_paths.is_excluded_path`` matches, such as
    Sphinx's ``.doctrees/`` pickles and ``.buildinfo`` (PRD #853). They
    are never downloaded, so this is a key count with no byte total:
    LTD's listing carries no sizes. Directory markers are not counted.
    ``None`` when the last pass failed before it had listed the prefix.
    """


class LifecycleActionEvent(DocverseEventBase):
    """A maintenance worker retired a resource.

    Emitted once per reap by the ``lifecycle_eval``, ``git_ref_audit``
    and ``purgatory_cleanup`` workers (SQR-112 D7). ``action`` records
    what drove the reap and ``trigger`` records which worker performed
    it; both are dedicated metrics enums selected at the emission site.

    The first two workers soft-delete rows; ``purgatory_cleanup`` reaps
    the other end of the same lifecycle, permanently reclaiming a
    long-deleted build's object-store content. One event type spans both
    so a consumer can follow a resource from the rule that retired it
    through to the sweep that freed its bytes, rather than joining two
    schemas to answer that.

    The event is project-scoped — every reaped row belongs to a known
    project, so ``project`` is always set, including when that project
    has itself been soft-deleted (the cascade is exactly how a deleted
    project's builds reach the sweep). ``success`` is ``True`` because a
    reap is published only once its commit is durable: the soft-delete
    transaction for the reapers, the ``date_purged`` stamp for the
    sweep. It is carried for schema uniformity with the other flow
    events (SQR-112 D3) and leaves room for a future soft-failure reap
    path.
    """

    action: LifecycleReapAction
    """What drove the reap: a lifecycle rule, or retention elapsing."""

    trigger: LifecycleActionTrigger
    """Which worker performed the reap."""

    success: bool
    """Whether the reap committed successfully (always ``True`` today)."""


class PurgatoryCleanupCompletedEvent(DocverseEventBase):
    """One organization's ``purgatory_cleanup`` tick finished.

    Emitted by the per-org sweep once, after its final commit. The job
    keeps no run table — the only other trace a tick leaves is its
    ``queue_jobs`` row, which retention will eventually take — so this
    event is the durable record that the sweep ran and what it took
    back. Retention is an organization setting and one tick spans every
    project in the org, so the event is org-scoped and ``project`` is
    always ``None``; the per-build detail arrives as one
    ``lifecycle_action`` per purged build, which is project-scoped.

    The counters are per-tick deltas, not gauges: summing
    ``bytes_reclaimed`` over a window is how much storage the sweep gave
    back in that window. The standing footprint it has yet to reclaim is
    the ``resource_inventory`` gauge's ``purgatory_bytes``, and the two
    are meant to be read against each other.

    A tick that could not run at all — the organization vanished, no
    staging store is configured, its credential will not decrypt —
    publishes nothing and fails its queue row instead. Reporting it here
    would put a tick that reclaimed nothing *because it never started*
    next to one that reclaimed nothing because there was nothing to do.
    """

    success: bool
    """Whether every build the tick attempted was reclaimed."""

    builds_purged: int
    """Builds whose content went and whose row the tick stamped."""

    builds_failed: int
    """Builds the tick attempted and could not complete."""

    builds_skipped_referenced: int
    """Builds held back because a live edition still serves them."""

    objects_deleted: int
    """Objects removed from under the purged builds' prefixes."""

    bytes_reclaimed: int
    """Summed ``total_size_bytes`` of the builds this tick purged."""

    capped: bool
    """Whether the per-job cap, not the backlog, ended the work list."""

    elapsed: timedelta
    """Wall-clock time the sweep spent on this organization."""


class ExcludedPathScrubCompletedEvent(DocverseEventBase):
    """One project's ``excluded_path_scrub`` job finished (PRD #853).

    Emitted by the scrub worker once, after the queue row's terminal
    commit, with the same counters the job's ``progress`` report ends
    on. The report is the per-build detail but lives on a
    ``queue_jobs`` row that retention eventually takes, so this event is
    the durable record that a scrub ran and what it found or removed.
    The scrub endpoint is per project, so the event is project-scoped.

    ``dry_run`` says how to read the ``*_removed`` counters: in a dry
    run they are what the scrub *would* remove and nothing was deleted;
    in a real run they are what was actually deleted, which a skipped or
    failed build can make smaller than what was found. Summing
    ``bytes_removed`` over the real runs is how much storage the scrub
    has given back; the ``resource_inventory`` gauge's
    ``total_build_bytes`` drops by the same amount at the next census.

    A scrub that could not run at all — the organization vanished or has
    no object store — publishes nothing and fails its queue row instead,
    as ``purgatory_cleanup_completed`` does. So does a scrub cancelled
    by arq's timeout or a worker shutdown: its row keeps the report so
    far, and a new request resumes from the builds it did not stamp.
    """

    dry_run: bool
    """Whether the scrub only reported what it would remove."""

    builds_examined: int
    """Builds whose prefix the scrub listed, affected or not."""

    builds_affected: int
    """Builds found holding at least one excluded path."""

    objects_removed: int
    """Excluded objects deleted (in a dry run, that would be deleted)."""

    bytes_removed: int
    """Combined size of ``objects_removed``."""

    builds_failed: int
    """Builds the scrub could not examine or finish."""

    builds_skipped: int
    """Affected builds a real run left alone because they were retired
    or scrubbed by another run after this one listed them."""

    elapsed: timedelta
    """Wall-clock time the scrub spent on the project."""


class ResourceInventoryEvent(DocverseEventBase):
    """A daily census snapshot of active resources (SQR-112 D8).

    Emitted by the ``inventory_census`` worker once per org (org-scoped,
    ``project=None``, ``project_count`` set) and once per non-deleted
    project (project-scoped, ``project`` set, ``project_count=None``).
    Every field is a self-contained absolute-count gauge queried
    downstream with ``last()``: soft-deleted projects/editions/builds are
    excluded and ``total_build_bytes`` is the summed footprint of exactly
    the active builds counted by ``build_count``.

    The two ``purgatory_*`` gauges are the exception to that exclusion,
    and they count the complement rather than a subset: a build is in
    ``build_count``/``total_build_bytes`` while it is live and in
    ``purgatory_build_count``/``purgatory_bytes`` once it is soft-deleted
    but not yet purged, never in both. They make the reap-pending
    footprint visible — storage the ``purgatory_cleanup`` sweep still
    owes back to the bucket — and fall to zero as that sweep runs.
    """

    project_count: int | None
    """Active projects in the org; ``None`` on a project-scoped row."""

    edition_count: int
    """Active editions in scope (org-wide on an org row, else the project)."""

    build_count: int
    """Active builds in scope (org-wide on an org row, else the project)."""

    total_build_bytes: int
    """Summed ``total_size_bytes`` of the active builds in scope."""

    purgatory_build_count: int
    """Soft-deleted, not-yet-purged builds in scope."""

    purgatory_bytes: int
    """Summed ``total_size_bytes`` of the purgatory builds in scope."""


class MembershipChangedEvent(DocverseEventBase):
    """An organization member was added or removed.

    Emitted from the members handler: ``post_member`` (``action=add``)
    and ``delete_member`` (``action=remove``), each published after the
    operation's commit. Membership is org-scoped, so ``project`` is
    always ``None``; the principal's role and identity are carried as
    dedicated metrics enums mapped from the API at the emission site.
    """

    action: MembershipChangeAction
    """Whether the member was added or removed."""

    role: MetricsOrgRole
    """Role the membership grants (or granted, for a removal)."""

    principal_type: MetricsPrincipalType
    """Whether the principal is a user or a group."""

    principal: str
    """Username or group name the membership applies to."""


class ConditionalGetEvent(DocverseEventBase):
    """A read endpoint evaluated a request's HTTP preconditions.

    Emitted only when the request actually carried a precondition
    header, so the event stream counts *conditional* traffic rather
    than all traffic: the ratio of ``not_modified`` to ``modified``
    within it is the cache hit rate, and a poller whose ratio collapses
    is one whose validators stopped matching.

    ``project`` is ``None`` for the org-scoped endpoints (the project
    listing and the organization itself) and carries the project slug
    for the single-project endpoint.
    """

    endpoint: ConditionalGetEndpoint
    """Which read endpoint evaluated the preconditions."""

    outcome: ConditionalGetOutcome
    """Whether the request was answered 304 or with a full body."""

    precondition: ConditionalGetPrecondition
    """Which header decided; never ``None``, as an unconditional
    request emits no event at all."""


class ApiRequestEvent(EventPayload):
    """The API answered one HTTP request.

    Emitted once per response by
    :class:`~docverse_server.middleware.api_request.ApiRequestMiddleware`,
    so the stream counts request volume and latency by route and status
    class. ``/`` and ``/health`` are not recorded: they sit outside the
    Gafaelfawr ingress and are answered to Kubernetes probes, whose
    polling would otherwise drown the API's own traffic.

    Unlike every other Docverse event it derives from
    :class:`~safir.metrics.EventPayload` directly rather than
    :class:`DocverseEventBase`: most routes (``/orgs``, the admin
    routes, the GitHub webhook) address no organization, so both
    dimensions are optional here instead of the base loosening its
    required ``organization`` for the whole catalog.

    The event never carries the concrete request path, the caller's
    username, or any other per-request identifier; ``route`` is the
    template the request matched, which keeps the tag's cardinality
    bounded by the size of the API.
    """

    method: str
    """The request's HTTP method: an :class:`HttpMethod` value.

    One of RFC 9110's nine methods, upper-case (``GET``, ``HEAD``,
    ``POST``, ``PUT``, ``DELETE``, ``CONNECT``, ``OPTIONS``, ``TRACE``,
    ``PATCH``), or the sentinel ``OTHER`` for any other token the request
    line carried. The ASGI server accepts any token there, so recording
    it verbatim would let a scanner mint a tag value per request; the
    validator below keeps the vocabulary closed, which is what keeps this
    tag's cardinality at ten. Carried as an Avro string rather than an
    Avro enum, so a method added to the vocabulary later is a new value
    rather than a change to the registered schema.
    """

    route: str | None
    """The matched route template, without the application path prefix.

    For example ``/orgs/{org}/projects/{project}`` for a request to
    ``/docverse/orgs/rubin/projects/sqr-000``. ``None`` when no route
    template matched the request: an unknown path (then a ``404``), or
    one of the documentation pages FastAPI serves itself, whose routes
    record no template.
    """

    status_code: int
    """The HTTP status code the response started with."""

    status_class: str
    """The class of ``status_code``: a :class:`HttpStatusClass` value.

    One of ``1xx`` through ``5xx``. Carried as an Avro string rather than
    an Avro enum because enum symbols may not begin with a digit; the
    validator below keeps the vocabulary closed, which is what keeps this
    tag's cardinality at five.
    """

    duration: timedelta
    """Time from the request reaching the API to its response starting.

    Measured on the monotonic clock up to the ``http.response.start``
    message, so it is the latency until the status line is sent and
    excludes streaming the body.
    """

    authenticated: bool
    """Whether the request arrived through Gafaelfawr as a known user.

    ``True`` when the ingress set ``X-Auth-Request-User``; ``False`` for
    anonymous traffic such as GitHub webhook deliveries.
    """

    organization: str | None
    """Slug of the organization the route addressed, if any."""

    project: str | None
    """Slug of the project the route addressed, if any."""

    @field_validator("method")
    @classmethod
    def _validate_method(cls, value: str) -> str:
        """Refuse a value that is not an :class:`HttpMethod`.

        The emitter maps a non-standard token to ``OTHER`` with
        :meth:`HttpMethod.from_request_method`; a raw token reaching the
        payload is a bug in the emitter, not a new tag value.
        """
        return HttpMethod(value).value

    @field_validator("status_class")
    @classmethod
    def _validate_status_class(cls, value: str) -> str:
        """Refuse a value that is not an :class:`HttpStatusClass`."""
        return HttpStatusClass(value).value


class GitHubWebhookReceivedEvent(EventPayload):
    """The API received one GitHub webhook delivery.

    Emitted once per delivery by ``POST {path_prefix}/webhooks/github``,
    whatever became of it, so the stream counts deliveries by event type
    and :class:`WebhookOutcome` and times how long the handler took over
    each one. It complements ``api_request``, which records the same
    request by route and status but cannot tell a ``ping`` from a
    ``push``, nor a delivery Docverse acted on from one it ignored.

    Like :class:`ApiRequestEvent` it derives from
    :class:`~safir.metrics.EventPayload` directly rather than
    :class:`DocverseEventBase`: a delivery is recorded before it is
    resolved to any organization, and an unsigned or unconfigured one
    never can be. Unlike :class:`ApiRequestEvent` it carries no
    ``organization`` or ``project`` at all, since no delivery is
    resolved to one; an emission that does resolve them can add both as
    nullable fields, a backward-compatible schema change.

    The event never carries the delivery ID or any other per-delivery
    identifier.
    """

    event_type: str | None
    """GitHub's ``X-GitHub-Event`` header, such as ``push`` or ``ping``.

    ``None`` when the header is missing, and whenever the delivery is
    not verified as coming from GitHub (``not_configured`` and
    ``invalid_signature``): the header is caller-supplied and becomes an
    InfluxDB tag, so only a signed delivery may name a value, which keeps
    the tag to GitHub's own vocabulary of event types.
    """

    outcome: WebhookOutcome
    """What became of the delivery."""

    jobs_enqueued: int
    """How many background jobs the delivery's callbacks enqueued.

    The ``dashboard_sync`` jobs a ``push`` enqueues, the
    ``dashboard_build`` jobs a ``delete`` enqueues for the projects whose
    editions it retired, or the ``publish_edition`` and
    ``dashboard_build`` jobs a ``repository.edited`` default-branch
    change enqueues for the projects whose ``__main`` it moved; zero for
    every other event type, and for a delivery that was not dispatched.
    On ``error`` it counts the jobs enqueued before the failure.
    """

    elapsed: timedelta
    """Time from the handler receiving the delivery to its outcome."""

    github_repository: str | None
    """The ``repository.full_name`` of a signed payload (``owner/repo``).

    ``None`` for events that name no repository (``ping``,
    ``installation``) and for a delivery whose signature did not verify,
    whose payload is not trusted.
    """

    projects_stamped: int | None
    """How many LTD-synced projects a ``push`` stamped for keeper-sync.

    The projects whose ``keeper_sync_state`` row the delivery's
    keeper-sync step stamped with the pushed ref, putting them on the
    tier crons' fast path (PRD #803); zero for a push that matched no
    eligible project, or arrived with the hot path switched off.
    ``None`` for every other event type, for a delivery that was not
    dispatched, and for a push whose keeper-sync step failed or never
    ran — the step's failure does not fail the delivery, so a ``push``
    recorded ``dispatched`` with no count is how that failure shows.
    """
