"""arq worker configuration for Docverse.

Launch with: ``arq docverse_server.worker.main.WorkerSettings``
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import timedelta
from importlib.metadata import version
from typing import Any

import httpx2
import structlog
from aiobotocore.session import AioSession, get_session
from arq import cron, func
from pydantic import SecretStr
from rubin.repertoire import DiscoveryClient
from safir.arq import ArqQueue, RedisArqQueue
from safir.database import create_database_engine, is_database_current
from safir.dependencies.db_session import db_session_dependency
from safir.logging import configure_logging
from safir.metrics.arq import (
    ARQ_EVENTS_CONTEXT_KEY,
    initialize_arq_metrics,
    make_on_job_start,
    publish_queue_stats,
)
from sqlalchemy.ext.asyncio import AsyncSession

from docverse_server.config import (
    KEEPER_SYNC_REAPER_MARGIN_SECONDS,
    Configuration,
)
from docverse_server.database import get_current_revision
from docverse_server.diagnostics.memory import (
    start_memory_sampler,
    stop_memory_sampler,
)
from docverse_server.factory import Factory
from docverse_server.metrics import build_event_manager
from docverse_server.sentry import (
    DocverseSentryComponent,
    initialize_sentry,
    instrument_arq_task,
)
from docverse_server.services.cdn_purge_coalescer import CdnPurgeCoalescer
from docverse_server.services.credential_encryptor import CredentialEncryptor
from docverse_server.services.keeper_sync.scheduler import (
    TIER_DISCOVERY_CRON_INTERVAL,
    TIER_MAIN_CRON_INTERVAL,
    TIER_OTHER_CRON_INTERVAL,
    Tier,
    tier_cron_timeout,
)
from docverse_server.storage.github import validate_github_app
from docverse_server.storage.ltd import LtdS3Source
from docverse_server.storage.objectstore import ObjectStoreCache

from .functions import (
    build_processing,
    build_processing_reaper,
    dashboard_build,
    dashboard_build_reaper,
    dashboard_sync,
    dashboard_sync_reaper,
    edition_reconcile,
    edition_reconcile_dispatcher,
    edition_reconcile_reaper,
    excluded_path_scrub,
    excluded_path_scrub_reaper,
    git_ref_audit,
    git_ref_audit_discovery,
    inventory_census,
    keeper_sync_project,
    keeper_sync_reaper,
    keeper_sync_run_discovery,
    keeper_sync_tier_discovery,
    keeper_sync_tier_main,
    keeper_sync_tier_other,
    lifecycle_eval,
    lifecycle_eval_dispatcher,
    lifecycle_reaper,
    ping,
    project_github_resolve,
    publish_edition,
    publish_edition_reaper,
    purgatory_cleanup,
    purgatory_cleanup_dispatcher,
    purgatory_cleanup_reaper,
)
from .functions.build_processing import probe_staging_spool
from .functions.project_github_resolve import PROJECT_GITHUB_RESOLVE_MAX_TRIES
from .queues import KEEPER_SYNC_QUEUE_NAME, MAINTENANCE_QUEUE_NAME

config = Configuration()


_SECONDS_PER_HOUR = 3600


def _cron_minutes_for_tier_interval(interval: timedelta) -> set[int]:
    """Wall-clock minute set for ``cron(...)`` from a tier-cron interval.

    Tier cron intervals are anchored on UTC midnight, divide one hour
    cleanly, and are at most one hour, so the arq ``minute={...}``
    argument is exactly the set of within-the-hour boundaries. Keeps
    the cron declarations and the cadence constants in
    :mod:`docverse_server.services.keeper_sync.scheduler` in lockstep — change
    the constant and the cron schedule follows.
    """
    seconds = int(interval.total_seconds())
    if (
        seconds <= 0
        or seconds % 60 != 0
        or seconds > _SECONDS_PER_HOUR
        or _SECONDS_PER_HOUR % seconds != 0
    ):
        msg = (
            f"Tier cron interval must be a positive divisor of one hour"
            f" in whole minutes, got {interval!r}"
        )
        raise ValueError(msg)
    minutes = seconds // 60
    return set(range(0, 60, minutes))


DB_CONNECTIONS_PER_JOB = 2
"""Peak database connections one concurrent worker job checks out.

Every job runs on an ``AsyncSession``, which holds one pooled
connection for the length of each ``session.begin()`` block. A job that
also takes a Postgres advisory lock holds a **second**, dedicated
connection for the whole
:meth:`docverse_server.services.lock_service.LockService.acquire` block —
that dedication is what keeps the lock from leaking onto a pooled
connection a sibling session picks up (see the method's docstring).

Three job kinds pair the two: ``publish_edition``, and keeper-sync's
``sync_build`` and ``_ensure_aggregate_edition``. So a pool running
``max_jobs`` of them concurrently needs twice ``max_jobs`` connections
before any job blocks, and the arithmetic is per pool because each
worker process owns its own engine.
"""

DB_POOL_HEADROOM = 5
"""Spare connections above the per-job budget, used as ``max_overflow``.

Cron-driven work runs *alongside* the ``max_jobs`` budget rather than
inside it: the tier polls, the reaper backstops, and the
queue-stats gauge all open sessions of their own. This surge allowance
keeps them off the critical path of the concurrent jobs, and gives a
job whose session and lock connections briefly overlap a third slot to
land in rather than blocking for ``pool_timeout``.
"""


@dataclass(frozen=True, slots=True)
class WorkerDbPoolSizing:
    """Explicit SQLAlchemy engine pool sizing for one arq worker pool."""

    pool_size: int
    """Connections kept open for the pool's steady-state concurrency."""

    max_overflow: int
    """Additional connections allowed above :attr:`pool_size`."""


def worker_db_pool_sizing(max_jobs: int) -> WorkerDbPoolSizing:
    """Derive a worker's engine pool sizing from its job concurrency.

    SQLAlchemy's defaults (``pool_size=5``, ``max_overflow=10``) are
    sized for a request-per-connection web app, not for a pool of
    ``max_jobs`` long-running jobs that each hold a lock connection and
    a session connection at once. At the stock ``max_jobs = 10`` those
    defaults leave five slots for ten session checkouts: the losers wait
    out ``pool_timeout`` and then raise, and in keeper-sync each such
    raise is laundered by ``sync_project``'s per-edition
    ``except Exception`` into an edition failure that can trip the
    systemic-abort or consecutive-failure breakers.

    Every worker therefore states its sizing explicitly, derived from
    the concurrency it declares: :data:`DB_CONNECTIONS_PER_JOB` slots
    per concurrent job, plus :data:`DB_POOL_HEADROOM` for cron and
    reaper work.
    """
    return WorkerDbPoolSizing(
        pool_size=max_jobs * DB_CONNECTIONS_PER_JOB + DB_POOL_HEADROOM,
        max_overflow=DB_POOL_HEADROOM,
    )


async def initialize_worker_db_pool(*, max_jobs: int) -> None:
    """Initialize this worker process's session dependency and engine.

    Split out of :func:`_startup` so the pool sizing a worker actually
    ships with is reachable without standing up Redis, Alembic, and the
    metrics event manager.
    """
    sizing = worker_db_pool_sizing(max_jobs)
    await db_session_dependency.initialize(
        config.database_url,
        config.database_password,
        pool_size=sizing.pool_size,
        max_overflow=sizing.max_overflow,
        pool_pre_ping=True,
    )


COPY_HTTP_TIMEOUT = httpx2.Timeout(
    connect=10.0, read=60.0, write=60.0, pool=30.0
)
"""Timeouts of the HTTP client that carries build-content copies.

The copy client PUTs every object a keeper-sync ``BuildContentCopier``
writes to R2 through a presigned URL, every file ``build_processing``
unpacks into the object store (#877), and every artifact
``dashboard_build`` renders (#863), and nothing else. Each timeout is
wider than the shared client's flat 5 s for its own reason:

- ``connect`` (10 s) gives each upload attempt room to reach R2 through
  a connect stall rather than failing it outright. It is also the per
  attempt term of the ride-out that
  ``Config.keeper_sync_upload_max_attempts`` documents: six attempts
  ride out about 15.5 s of backoff plus 5 x 10 s of connect timeouts.
- ``read`` and ``write`` (60 s) cover streaming one whole object body
  up and waiting for R2 to acknowledge it; a large build asset can take
  longer than 5 s to send on a busy pod.
- ``pool`` (30 s) is how long an upload waits for a free connection.
  The worker's upload limiter holds PUTs to
  ``Config.keeper_sync_upload_concurrency``, below the pool's size (see
  :func:`copy_http_limits`), so that wait should not happen; if it
  does, a long wait is better than failing an attempt that never
  reached R2.

These are constants rather than configuration: they bound transport
behaviour an operator has no reason to tune, while the retry budget
that sits on top of them is configurable. Every timeout raises a
subclass of ``httpx2.TimeoutException``, which the presigned upload's
retry loop treats as a retryable transport error.
"""

COPY_HTTP_CONNECTION_HEADROOM = 10
"""Copy-client connections allowed above one per capped upload.

:func:`copy_http_limits` budgets one connection for every presigned PUT
that ``Config.keeper_sync_upload_concurrency`` lets through at once
across the worker process, so no upload waits on the pool at the cap.
The headroom above that budget keeps a brief overlap, such as a
connection being torn down after a failed attempt while its retry opens
a replacement, from queueing an upload behind the pool.
"""

COPY_HTTP_KEEPALIVE_EXPIRY_SECONDS = 60.0
"""Seconds an idle copy-client connection stays open for reuse.

HTTPX2's default of 5 s closed connections in the gaps between builds,
so each build re-dialed R2. A minute keeps the pool warm across those
gaps and across the jobs of a backfill wave; a quiet worker still lets
its connections go.
"""


def copy_http_limits(*, upload_concurrency: int) -> httpx2.Limits:
    """Derive the copy client's connection pool from the upload cap.

    Every connection the pool may open is also kept alive. httpcore2
    closes an idle connection whenever the pool holds more connections
    in total than ``max_keepalive_connections``, so a smaller keepalive
    limit tears a connection down after almost every PUT of a burst and
    the next object re-dials TCP and TLS. On 2026-09-24 that churn
    exhausted the sync worker node's Cloud NAT ports, each closed
    connection pinning one for the 120 s TIME_WAIT, and new connects to
    R2 timed out (PRD #698).

    Parameters
    ----------
    upload_concurrency
        Concurrent presigned PUTs across the worker process
        (``Config.keeper_sync_upload_concurrency``).

    Returns
    -------
    httpx2.Limits
        One connection per capped upload plus
        :data:`COPY_HTTP_CONNECTION_HEADROOM`, all of them kept alive for
        :data:`COPY_HTTP_KEEPALIVE_EXPIRY_SECONDS`.
    """
    max_connections = upload_concurrency + COPY_HTTP_CONNECTION_HEADROOM
    return httpx2.Limits(
        max_connections=max_connections,
        max_keepalive_connections=max_connections,
        keepalive_expiry=COPY_HTTP_KEEPALIVE_EXPIRY_SECONDS,
    )


def create_copy_http_client(*, upload_concurrency: int) -> httpx2.AsyncClient:
    """Build the worker's dedicated HTTP client for build-content copies.

    Presigned PUTs of build content, whether a keeper-sync copy, a
    ``build_processing`` unpack or a ``dashboard_build`` render, go over
    this client so that an upload
    burst neither queues behind nor starves the discovery,
    GitHub, Cloudflare KV and purge calls on the shared client, or the
    LTD API calls on :func:`create_ltd_http_client`'s. The shared
    client keeps HTTPX2's defaults; Cloudflare KV calls set their own
    per-request timeout on it (see
    `~docverse_server.storage.editionpublisher.CLOUDFLARE_KV_HTTP_TIMEOUT`).
    The caller owns its lifetime: :func:`shutdown` closes it.

    Parameters
    ----------
    upload_concurrency
        Concurrent presigned PUTs across the worker process
        (``Config.keeper_sync_upload_concurrency``).
    """
    return httpx2.AsyncClient(
        timeout=COPY_HTTP_TIMEOUT,
        limits=copy_http_limits(upload_concurrency=upload_concurrency),
    )


LTD_HTTP_MAX_CONNECTIONS = 16
"""Most connections a worker process holds open to LTD Keeper at once.

``LtdClient.list_editions_for_product`` keeps up to eight edition GETs
in flight per call, but that bound is per call, not per process: over
the shared client's 100-connection pool, the three keeper-sync tier
crons plus up to ``keeper_sync_max_jobs`` sync jobs could hold about a
hundred concurrent GETs, and open about a hundred fresh connections,
against the one LTD Keeper deployment. On roundtable-prod on 2026-10-08
every hourly ``tier_other`` tick then logged hundreds of LTD
``ConnectTimeout`` retries and failed a few ``keeper_sync_project`` jobs
outright (#801). Sixteen lets two edition listings run at full fan-out
while every other LTD call queues for a connection (see
:data:`LTD_HTTP_TIMEOUT`). A constant rather than configuration, like
the per-call fan-out: it bounds the load on LTD, not on Docverse.
"""

LTD_HTTP_KEEPALIVE_EXPIRY_SECONDS = 60.0
"""Seconds an idle LTD-client connection stays open for reuse.

Reused connections matter as much as the cap: the 2026-10-08 failures
were connect timeouts, so the fewer handshakes a burst of edition GETs
makes, the fewer can time out. A minute keeps the pool warm across the
gaps between a tick's jobs, where HTTPX2's default of 5 s would re-dial
LTD for each one; a quiet worker still lets its connections go.
"""

LTD_HTTP_TIMEOUT = httpx2.Timeout(5.0, pool=None)
"""Timeouts of the HTTP client that carries LTD Keeper API calls.

``connect``, ``read`` and ``write`` keep the shared client's 5 s, so an
LTD call that reaches a connection behaves exactly as before. ``pool``
is ``None``: a GET past :data:`LTD_HTTP_MAX_CONNECTIONS` waits for a
free connection instead of raising ``httpx2.PoolTimeout``, which
``LtdClient``'s retry loop would otherwise spend an attempt on. Every
LTD GET reads its whole response, so connections return to the pool
promptly, and the calling arq job's own timeout bounds the wait.
"""


def ltd_http_limits() -> httpx2.Limits:
    """Return the LTD client's connection pool limits.

    Every connection the pool may open is also kept alive, for the
    reason :func:`copy_http_limits` gives: httpcore2 closes an idle
    connection whenever the pool holds more connections in total than
    ``max_keepalive_connections``, so a smaller keepalive limit would
    re-dial LTD after almost every GET of a burst.

    Returns
    -------
    httpx2.Limits
        :data:`LTD_HTTP_MAX_CONNECTIONS` connections, all of them kept
        alive for :data:`LTD_HTTP_KEEPALIVE_EXPIRY_SECONDS`.
    """
    return httpx2.Limits(
        max_connections=LTD_HTTP_MAX_CONNECTIONS,
        max_keepalive_connections=LTD_HTTP_MAX_CONNECTIONS,
        keepalive_expiry=LTD_HTTP_KEEPALIVE_EXPIRY_SECONDS,
    )


def create_ltd_http_client() -> httpx2.AsyncClient:
    """Build the worker's dedicated HTTP client for LTD Keeper API calls.

    Every ``LtdClient`` a worker job or tier cron builds goes over this
    client, so the process's concurrent LTD GETs are capped at
    :data:`LTD_HTTP_MAX_CONNECTIONS` however many jobs list editions at
    once, and an LTD burst neither queues behind nor starves the
    discovery, GitHub, Cloudflare KV and purge calls on the shared
    client, which keeps HTTPX2's defaults (Cloudflare KV calls set their
    own per-request timeout on it; see
    `~docverse_server.storage.editionpublisher.CLOUDFLARE_KV_HTTP_TIMEOUT`).
    The caller owns its lifetime: :func:`shutdown` closes it.
    """
    return httpx2.AsyncClient(
        timeout=LTD_HTTP_TIMEOUT, limits=ltd_http_limits()
    )


def initialize_worker_http_clients(
    ctx: dict[str, Any],
) -> tuple[httpx2.AsyncClient, httpx2.AsyncClient, httpx2.AsyncClient]:
    """Open this worker process's three HTTP clients and record them in ctx.

    ``ctx["http_client"]`` is the shared client, at HTTPX2's defaults,
    carrying run discovery, GitHub, Cloudflare KV and CDN purges (KV
    calls override its 5 s timeout per request; see
    `~docverse_server.storage.editionpublisher.CLOUDFLARE_KV_HTTP_TIMEOUT`).
    ``ctx["copy_http_client"]`` is the build-copy client from
    :func:`create_copy_http_client`, sized from
    ``keeper_sync_upload_concurrency`` whichever pool is starting, and
    ``ctx["ltd_http_client"]`` the connection-capped LTD Keeper client
    from :func:`create_ltd_http_client`. Every pool opens all three,
    since the pools share :func:`_startup`, but only keeper-sync jobs
    and crons copy or call LTD, and ``build_processing`` and
    ``dashboard_build`` on the default pool are the only other jobs that
    upload over the copy client.
    Neither dedicated client opens a connection until one of those
    uses it.

    Split out of :func:`_startup`, like :func:`initialize_worker_db_pool`,
    so the clients a worker actually ships with are reachable without
    standing up Redis, Alembic and the metrics event manager.
    :func:`shutdown` closes all three.

    Returns
    -------
    tuple of (httpx2.AsyncClient, httpx2.AsyncClient, httpx2.AsyncClient)
        The shared client, the copy client and the LTD client.
    """
    http_client = httpx2.AsyncClient()
    copy_http_client = create_copy_http_client(
        upload_concurrency=config.keeper_sync_upload_concurrency
    )
    ltd_http_client = create_ltd_http_client()
    ctx["http_client"] = http_client
    ctx["copy_http_client"] = copy_http_client
    ctx["ltd_http_client"] = ltd_http_client
    return http_client, copy_http_client, ltd_http_client


async def initialize_worker_ltd_s3_source(
    ctx: dict[str, Any],
    *,
    session: AioSession,
    logger: structlog.stdlib.BoundLogger,
) -> LtdS3Source:
    """Open this worker process's LTD source and record it in ctx.

    Every keeper-sync copier in the process reads the public
    ``lsst-the-docs`` bucket through this one open source, so LTD
    downloads reuse its connections across builds, manifest hashes and
    jobs instead of opening a client, and dialling S3 afresh, per copier.
    Each connection a per-copier client closed pinned a Cloud NAT port
    for the 120 s TIME_WAIT, drawing on the same port budget as the
    uploads to R2 (PRD #698).

    The client's pool is sized from ``keeper_sync_upload_concurrency``
    rather than botocore's default of ten, which would throttle the
    copiers' downloads far below the upload cap; beyond the pool a
    download queues for a connection rather than failing. Like the copy
    client it is opened whichever pool is starting, and opens no
    connection until a copy uses it. ``ctx["ltd_s3_source"]`` records it
    and :func:`shutdown` closes it.

    ``session`` is the process's one aiobotocore session, the one the
    worker's destination stores open their clients from too, so the
    source's client costs no service-model parse of its own (PRD #753).
    """
    source = LtdS3Source(
        max_pool_connections=config.keeper_sync_upload_concurrency,
        session=session,
        logger=logger,
    )
    await source.open()
    ctx["ltd_s3_source"] = source
    return source


def initialize_worker_objectstore_cache(
    ctx: dict[str, Any],
    *,
    logger: structlog.stdlib.BoundLogger,
) -> ObjectStoreCache:
    """Create this worker process's object-store client cache.

    Every job's factory resolves its org object stores through this one
    cache, so the process holds one open destination client per org,
    service and upload flavour rather than opening one per build copy,
    manifest hash and job. Each client built an aiohttp connector and an
    ``ssl.SSLContext`` loaded with the full CA store, and left about
    2.7 MB of RSS behind that tracemalloc never saw (#751).
    ``ctx["objectstore_cache"]`` records it and :func:`shutdown` closes
    every client it holds. Like the copy client and the LTD source,
    every pool creates one, and it opens nothing until a job uses a
    store.
    """
    cache = ObjectStoreCache(logger=logger)
    ctx["objectstore_cache"] = cache
    return cache


async def start_worker_memory_sampler(
    ctx: dict[str, Any],
    *,
    settings: Configuration,
    component: DocverseSentryComponent,
    logger: structlog.stdlib.BoundLogger,
) -> None:
    """Start this worker process's memory sampler, if configured.

    ``settings.memory_diagnostics_enabled`` gates it (PRD #753). A
    running sampler is recorded as ``ctx["memory_sampler"]``, which
    :func:`shutdown` stops; with diagnostics off, or if the sampler
    fails to start, the key is left unset and startup carries on.
    ``component`` is the pool's Sentry label, so each pool's samples can
    be told apart in the logs.
    """
    sampler = await start_memory_sampler(
        settings, component=component, logger=logger
    )
    if sampler is not None:
        ctx["memory_sampler"] = sampler


def log_keeper_sync_time_ladder(
    settings: Configuration, *, logger: structlog.stdlib.BoundLogger
) -> None:
    """Log the keeper-sync budget, timeout and reaper threshold in force.

    The three read as one ladder (slice budget < job timeout < reaper
    threshold, PRD #765), and the sync pool is where all three apply:
    its jobs spend the budget, arq enforces the timeout on them, and
    ``keeper_sync_reaper`` runs on its cron. When
    :class:`~docverse_server.config.Configuration` capped an explicit
    reaper threshold at the timeout plus
    :data:`~docverse_server.config.KEEPER_SYNC_REAPER_MARGIN_SECONDS`,
    one warning names the requested and effective values, so an
    operator whose deployment value no longer applies learns it from
    the pod log rather than from a reaper firing sooner than expected.
    """
    logger.info(
        "Keeper-sync time ladder",
        slice_budget_seconds=settings.keeper_sync_slice_budget_seconds,
        job_timeout_seconds=settings.keeper_sync_job_timeout_seconds,
        reaper_threshold_seconds=(
            settings.keeper_sync_reaper_threshold_seconds
        ),
    )
    requested = settings.keeper_sync_reaper_threshold_requested_seconds
    if requested is not None:
        logger.warning(
            "Keeper-sync reaper threshold capped at the job timeout plus"
            " margin",
            requested_seconds=requested,
            effective_seconds=settings.keeper_sync_reaper_threshold_seconds,
            job_timeout_seconds=settings.keeper_sync_job_timeout_seconds,
            margin_seconds=KEEPER_SYNC_REAPER_MARGIN_SECONDS,
        )


_QUEUE_STATS_CRON_MINUTES = set(range(0, 60, 5))
"""Five-minute cadence for the ``arq_queue_stats`` gauge.

Queue depth is a Sasquatch product-analytics gauge (SQR-112),
deliberately distinct from operational telemetry, so a five-minute
resolution is ample; the coarser cadence also limits the per-tick Redis
pool that Safir's :func:`safir.metrics.arq.publish_queue_stats` opens.
"""


async def publish_queue_stats_cron(
    ctx: dict[Any, Any], *args: Any, **kwargs: Any
) -> None:
    """Publish this pool's queue-depth ``arq_queue_stats`` gauge (SQR-112).

    Registered as a per-pool cron on every ``WorkerSettings``. The pool's
    queue name, Redis settings, and the generic arq publishers are all
    read from the job ``ctx`` that :func:`_startup` populated, so one
    coroutine serves all three pools and each publishes stats for the
    queue its own worker process serves.
    """
    await publish_queue_stats(
        ctx["queue_name"],
        ctx["redis_settings"],
        ctx[ARQ_EVENTS_CONTEXT_KEY],
    )


class WorkerFactoryBuilder:
    """Build per-job :class:`Factory` instances inside the arq worker.

    Captures the worker's process-lifetime dependencies once and exposes
    a ``__call__(session, logger)`` that mints a fresh
    :class:`docverse_server.factory.Factory` for the duration of one arq job.
    Mirrors the request-side pattern in
    :class:`safir.dependencies.context.ContextDependency`, where the
    process-lifetime deps are captured once and a per-request
    ``RequestContext`` is built around them.
    """

    def __init__(
        self,
        *,
        encryptor: CredentialEncryptor,
        http_client: httpx2.AsyncClient,
        copy_http_client: httpx2.AsyncClient | None = None,
        ltd_http_client: httpx2.AsyncClient | None = None,
        arq_queue: ArqQueue,
        discovery: DiscoveryClient,
        github_app_id: int | None,
        github_app_private_key: SecretStr | None,
        github_webhook_secret: SecretStr | None,
        purge_coalescer: CdnPurgeCoalescer | None = None,
        cdn_purge_enabled: bool = False,
        default_queue_name: str,
        keeper_sync_copy_concurrency: int,
        keeper_sync_upload_max_attempts: int,
        keeper_sync_upload_max_backoff_seconds: float,
        keeper_sync_copy_retry_delay_seconds: float,
        keeper_sync_upload_limiter: asyncio.Semaphore,
        ltd_s3_source: LtdS3Source | None = None,
        aiobotocore_session: AioSession | None = None,
        objectstore_cache: ObjectStoreCache | None = None,
    ) -> None:
        # Process-lifetime, like ``http_client``: keeper-sync enqueues one
        # ``publish_edition`` job per synced edition, so folding a publish
        # burst's redundant per-project CDN purges needs state that spans
        # jobs rather than living inside one.
        self._purge_coalescer = purge_coalescer or CdnPurgeCoalescer()
        self._cdn_purge_enabled = cdn_purge_enabled
        self._encryptor = encryptor
        self._http_client = http_client
        # Process-lifetime like ``http_client``, and owned by
        # ``shutdown`` the same way. Optional so test ctxs that never
        # copy build content need not build one; a per-job factory then
        # copies over ``http_client`` instead.
        self._copy_http_client = copy_http_client
        # Process-lifetime and owned by ``shutdown``, like
        # ``copy_http_client``, and optional for the same reason: test
        # ctxs need not build one, and their per-job factories then call
        # LTD over ``http_client``. Shared so the connection cap holds
        # across every job and tier cron in the process (#801).
        self._ltd_http_client = ltd_http_client
        self._arq_queue = arq_queue
        self._discovery = discovery
        self._github_app_id = github_app_id
        self._github_app_private_key = github_app_private_key
        self._github_webhook_secret = github_webhook_secret
        self._github_app_validated = True
        self._default_queue_name = default_queue_name
        # Required rather than defaulted: the worker is the only process
        # that copies build content, so a silent fallback here is
        # precisely the invisible memory bound #517 removes.
        self._keeper_sync_copy_concurrency = keeper_sync_copy_concurrency
        # Required for the same reason: a silent fallback to the shared
        # retry budget is exactly the four-attempt budget an R2 connect
        # outage outlasted (PRD #685).
        self._keeper_sync_upload_max_attempts = keeper_sync_upload_max_attempts
        self._keeper_sync_upload_max_backoff_seconds = (
            keeper_sync_upload_max_backoff_seconds
        )
        # Required for the same reason: the build-level copy retry is the
        # backstop behind that per-object budget (PRD #685).
        self._keeper_sync_copy_retry_delay_seconds = (
            keeper_sync_copy_retry_delay_seconds
        )
        # Required for the same reason, and process-lifetime like
        # ``purge_coalescer``: the cap on presigned PUTs (and so on the
        # copy client's connections to R2) only holds if every concurrent
        # ``keeper_sync_project`` job's copier, and every
        # ``build_processing`` and ``dashboard_build`` job's store,
        # shares this one semaphore.
        # A per-job limiter would multiply the cap by ``max_jobs``.
        self._keeper_sync_upload_limiter = keeper_sync_upload_limiter
        # Process-lifetime and owned by ``shutdown``, like
        # ``copy_http_client``, and optional for the same reason: test
        # ctxs that never download from LTD need not open one, and their
        # per-job factories then open a source per copier instead.
        self._ltd_s3_source = ltd_s3_source
        # Process-lifetime like ``ltd_s3_source``, which is opened from
        # it, and optional for the same reason: test ctxs need not create
        # one, and their per-job factories' stores then create a session
        # each. Nothing to close: a session holds no connections, only
        # the clients opened from it do.
        self._aiobotocore_session = aiobotocore_session
        # Process-lifetime and owned by ``shutdown``, like
        # ``ltd_s3_source``, and optional for the same reason: test ctxs
        # need not create one, and their per-job factories' stores then
        # open and close a client each. Shared so that every job's copies
        # and stores for one org borrow the same open client (#751).
        self._objectstore_cache = objectstore_cache

    @property
    def objectstore_cache(self) -> ObjectStoreCache | None:
        """Process-lifetime cache of open org object stores, if any."""
        return self._objectstore_cache

    @property
    def github_app_enabled(self) -> bool:
        """Whether all three GitHub App secrets are set on this builder."""
        return (
            self._github_app_id is not None
            and self._github_app_private_key is not None
            and self._github_webhook_secret is not None
        )

    @property
    def github_app_id(self) -> int | None:
        """Configured GitHub App numeric ID, or ``None``."""
        return self._github_app_id

    def set_github_app_validated(self, *, value: bool) -> None:
        """Record the outcome of the worker's startup-time validation.

        Mirrors
        :meth:`docverse_server.dependencies.context.ContextDependency.set_github_app_validated`
        so a single shared validator helper can flip either state
        holder via the same call.
        """
        self._github_app_validated = value

    def __call__(
        self,
        *,
        session: AsyncSession,
        logger: structlog.stdlib.BoundLogger,
    ) -> Factory:
        """Build a :class:`Factory` for one arq job."""
        return Factory(
            session=session,
            logger=logger,
            credential_encryptor=self._encryptor,
            http_client=self._http_client,
            copy_http_client=self._copy_http_client,
            ltd_http_client=self._ltd_http_client,
            arq_queue=self._arq_queue,
            discovery=self._discovery,
            github_app_id=self._github_app_id,
            github_app_private_key=self._github_app_private_key,
            github_webhook_secret=self._github_webhook_secret,
            github_app_validated=self._github_app_validated,
            purge_coalescer=self._purge_coalescer,
            cdn_purge_enabled=self._cdn_purge_enabled,
            default_queue_name=self._default_queue_name,
            keeper_sync_copy_concurrency=self._keeper_sync_copy_concurrency,
            keeper_sync_upload_max_attempts=self._keeper_sync_upload_max_attempts,
            keeper_sync_upload_max_backoff_seconds=(
                self._keeper_sync_upload_max_backoff_seconds
            ),
            keeper_sync_copy_retry_delay_seconds=(
                self._keeper_sync_copy_retry_delay_seconds
            ),
            keeper_sync_upload_limiter=self._keeper_sync_upload_limiter,
            ltd_s3_source=self._ltd_s3_source,
            aiobotocore_session=self._aiobotocore_session,
            objectstore_cache=self._objectstore_cache,
        )


async def _startup(
    ctx: dict[str, Any],
    *,
    component: DocverseSentryComponent,
    queue_name: str,
    max_jobs: int,
) -> None:
    """Initialize resources for the arq worker process.

    ``component`` distinguishes the three queues on Sentry: all worker
    settings share this body, so the per-startup wrappers below pick the
    right tag. ``max_jobs`` travels with it because the database pool is
    sized per pool from the concurrency that pool declares — see
    :func:`worker_db_pool_sizing`.
    """
    initialize_sentry(component=component)
    configure_logging(
        profile=config.log_profile,
        log_level=config.log_level,
        name="docverse_server.worker",
    )
    logger = structlog.get_logger("docverse_server.worker")

    engine = create_database_engine(
        config.database_url, config.database_password
    )
    if not await is_database_current(
        engine, logger, config.alembic_config_path
    ):
        msg = "Database schema is not current."
        raise RuntimeError(msg)
    db_revision = await get_current_revision(engine)
    await engine.dispose()
    logger.info(
        "Docverse worker startup",
        app_version=version("docverse-server"),
        db_revision=db_revision,
        queue_name=queue_name,
    )
    # Started before the pools, clients and LTD source below so that,
    # with tracemalloc on, their allocations are traced too.
    await start_worker_memory_sampler(
        ctx, settings=config, component=component, logger=logger
    )

    await initialize_worker_db_pool(max_jobs=max_jobs)

    retired_key = (
        config.credential_encryption_key_retired.get_secret_value()
        if config.credential_encryption_key_retired
        else None
    )
    encryptor = CredentialEncryptor(
        current_key=config.credential_encryption_key.get_secret_value(),
        retired_key=retired_key,
    )

    http_client, copy_http_client, ltd_http_client = (
        initialize_worker_http_clients(ctx)
    )
    # One per worker process, like the LTD source opened from it: every
    # S3 client the process opens — the LTD source's and each build
    # copy's destination store's — comes from this session, so botocore
    # parses the S3 service model and endpoint ruleset once per process
    # rather than once per copy (PRD #753). A session holds no
    # connections, so ``shutdown`` has nothing of its own to close.
    aiobotocore_session = get_session()
    ltd_s3_source = await initialize_worker_ltd_s3_source(
        ctx, session=aiobotocore_session, logger=logger
    )
    objectstore_cache = initialize_worker_objectstore_cache(ctx, logger=logger)
    discovery = DiscoveryClient(
        http_client,
        base_url=str(config.repertoire_base_url),
        logger=logger,
    )

    if config.arq_redis_settings is None:
        msg = "arq_redis_settings must be configured for the worker"
        raise RuntimeError(msg)
    arq_queue = await RedisArqQueue.initialize(
        config.arq_redis_settings,
        default_queue_name=config.arq_queue_name,
    )

    # ``arq_queue``, the three HTTP clients, the LTD source and the object
    # store cache stay in ctx because ``shutdown`` owns their teardown.
    # The factory builder captures them by reference, so worker functions
    # never need to look them up directly.
    ctx["arq_queue"] = arq_queue
    factory_builder = WorkerFactoryBuilder(
        encryptor=encryptor,
        http_client=http_client,
        copy_http_client=copy_http_client,
        ltd_http_client=ltd_http_client,
        arq_queue=arq_queue,
        discovery=discovery,
        github_app_id=config.github_app_id,
        github_app_private_key=config.github_app_private_key,
        github_webhook_secret=config.github_webhook_secret,
        purge_coalescer=CdnPurgeCoalescer(
            min_interval=config.cdn_purge_min_interval_seconds
        ),
        cdn_purge_enabled=config.cdn_purge_enabled,
        default_queue_name=config.arq_queue_name,
        keeper_sync_copy_concurrency=config.keeper_sync_copy_concurrency,
        keeper_sync_upload_max_attempts=config.keeper_sync_upload_max_attempts,
        keeper_sync_upload_max_backoff_seconds=(
            config.keeper_sync_upload_max_backoff_seconds
        ),
        keeper_sync_copy_retry_delay_seconds=(
            config.keeper_sync_copy_retry_delay_seconds
        ),
        # One per worker process, created here like the purge coalescer
        # and captured by the builder so every job shares it. Sized to
        # ``keeper_sync_upload_concurrency``, which sits below the copy
        # client's ``max_connections`` so a PUT waiting on a slot never
        # waits on the pool as well.
        keeper_sync_upload_limiter=asyncio.Semaphore(
            config.keeper_sync_upload_concurrency
        ),
        ltd_s3_source=ltd_s3_source,
        aiobotocore_session=aiobotocore_session,
        objectstore_cache=objectstore_cache,
    )
    await validate_github_app(
        state=factory_builder,
        app_id=config.github_app_id,
        private_key=config.github_app_private_key,
        app_name="lsst-sqre/docverse",
        http_client=http_client,
        logger=logger,
    )
    ctx["factory_builder"] = factory_builder

    # The metrics event manager is process-lifetime like the factory
    # builder; ``shutdown`` owns ``event_manager`` teardown. Worker
    # functions publish through ``ctx["events"]``.
    event_manager, events = await build_event_manager(config, logger=logger)
    ctx["event_manager"] = event_manager
    ctx["events"] = events

    # Generic Safir arq-queue metrics (SQR-112): ``arq_job_run`` for every
    # job (via ``make_on_job_start`` on each WorkerSettings) and
    # ``arq_queue_stats`` per pool (via the ``publish_queue_stats_cron``
    # cron). ``initialize_arq_metrics`` populates
    # ``ctx[ARQ_EVENTS_CONTEXT_KEY]``; the stats cron also reads this
    # pool's ``queue_name`` and the ``redis_settings`` (validated non-None
    # above) back from ``ctx``.
    await initialize_arq_metrics(event_manager, ctx)
    ctx["queue_name"] = queue_name
    ctx["redis_settings"] = config.arq_redis_settings

    logger.info("Worker startup complete")


async def startup_default(ctx: dict[str, Any]) -> None:
    """on_startup for the default Docverse arq queue.

    ``build_processing`` runs only on this pool, so only this pool
    probes the temporary directory its jobs spool staging tarballs to
    (:func:`probe_staging_spool`). A worker that cannot write one fails
    here, before it takes a job, rather than failing every upload it is
    handed. The probe runs after :func:`_startup` so its failure is
    logged and reported like any other startup error; arq still runs
    :func:`shutdown` to release what ``_startup`` opened.
    """
    await _startup(
        ctx,
        component="worker",
        queue_name=config.arq_queue_name,
        max_jobs=config.arq_max_jobs,
    )
    structlog.get_logger("docverse_server.worker").info(
        "Staging spool directory", directory=probe_staging_spool()
    )


async def startup_keeper_sync(ctx: dict[str, Any]) -> None:
    """on_startup for the dedicated keeper-sync arq queue."""
    await _startup(
        ctx,
        component="worker-keeper-sync",
        queue_name=KEEPER_SYNC_QUEUE_NAME,
        max_jobs=config.keeper_sync_max_jobs,
    )
    log_keeper_sync_time_ladder(
        config, logger=structlog.get_logger("docverse_server.worker")
    )


async def startup_maintenance(ctx: dict[str, Any]) -> None:
    """on_startup for the dedicated maintenance arq queue."""
    await _startup(
        ctx,
        component="worker-maintenance",
        queue_name=MAINTENANCE_QUEUE_NAME,
        max_jobs=config.maintenance_max_jobs,
    )


async def shutdown(ctx: dict[str, Any]) -> None:
    """Clean up resources for the arq worker process."""
    logger = structlog.get_logger("docverse_server.worker")
    # First, so the sampler stops even if a later close fails, or if
    # startup failed before the resources closed below were opened.
    memory_sampler = ctx.pop("memory_sampler", None)
    if memory_sampler is not None:
        await stop_memory_sampler(memory_sampler, logger=logger)
    arq_queue = ctx.get("arq_queue")
    if arq_queue is not None:
        # Private-attribute access until safir adds a public shutdown API;
        # see https://github.com/lsst-sqre/safir/issues/522
        await arq_queue._pool.aclose()  # noqa: SLF001
    event_manager = ctx.get("event_manager")
    if event_manager is not None:
        await event_manager.aclose()
    # arq runs ``shutdown`` after the jobs stop, so no job still holds
    # one of the cached clients; closing them before the HTTP clients
    # keeps the teardown in the reverse of the order a store uses them.
    objectstore_cache = ctx.get("objectstore_cache")
    if objectstore_cache is not None:
        await objectstore_cache.aclose()
    await ctx["http_client"].aclose()
    await ctx["copy_http_client"].aclose()
    await ctx["ltd_http_client"].aclose()
    ltd_s3_source = ctx.get("ltd_s3_source")
    if ltd_s3_source is not None:
        await ltd_s3_source.close()
    await db_session_dependency.aclose()
    logger.info("Worker shutdown complete")


class WorkerSettings:
    """arq WorkerSettings for the default Docverse queue.

    ``max_jobs`` is declared rather than left to arq's implicit
    default so the pool's concurrency is visible to operators and
    movable from the environment. The value is arq's own default, so
    this changes controllability, not behaviour. It is also this pool's
    database-pool input: ``startup_default`` sizes the engine from it
    via :func:`worker_db_pool_sizing`, budgeting
    :data:`DB_CONNECTIONS_PER_JOB` connections per concurrent job —
    ``publish_edition`` holds an ``EDITION_UPDATE`` lock connection
    alongside its session — plus :data:`DB_POOL_HEADROOM` for the
    queue-stats cron.
    """

    max_jobs = config.arq_max_jobs
    functions = [
        # ``build_processing`` runs as long as unpacking a build into
        # the object store takes, which grows with the build: a large
        # documentation site of thousands of files is what it has to be
        # sized for. So it carries an explicit, operator-movable budget
        # instead of arq's implicit 300 s default, which stays its stock
        # value (PRD #864); its reaper threshold is validated to clear
        # it (``Configuration._check_build_processing_reaper_threshold``).
        # ``max_tries`` is left unset for the reason given for
        # ``publish_edition`` below.
        func(
            instrument_arq_task(build_processing),
            timeout=config.build_processing_job_timeout_seconds,
        ),
        # ``dashboard_build`` runs as long as uploading one metadata file
        # per edition takes, which grows with the project: ``ts-xml``'s
        # 1,200 editions ran past arq's implicit 300 s default on every
        # rebuild (#863). It carries an explicit, operator-movable
        # budget for the same reason as ``build_processing``, and its
        # reaper threshold is validated to clear it
        # (``Configuration._check_dashboard_build_reaper_threshold``).
        # ``max_tries`` is left unset for the reason given for
        # ``publish_edition`` below.
        func(
            instrument_arq_task(dashboard_build),
            timeout=config.dashboard_build_job_timeout_seconds,
        ),
        instrument_arq_task(dashboard_sync),
        instrument_arq_task(ping),
        # ``publish_edition`` is the only default-pool job that
        # deliberately waits — on the ``EDITION_UPDATE`` advisory lock,
        # the per-hostname purge coalescer, and the purger's rate-limit
        # backoff — so it carries an explicit, operator-movable budget
        # instead of arq's implicit 300 s default (the sibling
        # ``KeeperSyncWorkerSettings`` and ``MaintenanceWorkerSettings``
        # do the same for their own long-running jobs). ``max_tries``
        # is deliberately left unset: the job handles its own failures
        # (``except Exception`` -> ``queue_job_store.fail()`` ->
        # ``return "failed"``), so it never needed the single-attempt
        # policy the other two pools use to surface failures promptly,
        # and pinning one here would change retry behaviour that this
        # timeout is not meant to touch.
        func(
            instrument_arq_task(publish_edition),
            timeout=config.publish_edition_job_timeout_seconds,
        ),
    ]
    # Generic arq-queue metrics (SQR-112): publish ``arq_job_run`` for
    # every job and an ``arq_queue_stats`` gauge for this pool's queue.
    cron_jobs = [
        cron(
            instrument_arq_task(publish_queue_stats_cron),
            minute=_QUEUE_STATS_CRON_MINUTES,
        ),
    ]
    redis_settings = config.arq_redis_settings
    queue_name = config.arq_queue_name
    on_startup = startup_default
    on_job_start = make_on_job_start(config.arq_queue_name)
    on_shutdown = shutdown


class KeeperSyncWorkerSettings:
    """arq WorkerSettings for the dedicated LTD-sync queue.

    Bound to ``docverse:sync-queue`` (see :data:`KEEPER_SYNC_QUEUE_NAME`)
    so a noisy backfill cannot starve ``build_processing`` and
    ``publish_edition`` jobs on the default queue. Both classes share
    the same ``startup`` / ``shutdown`` hooks and therefore the same
    ``WorkerFactoryBuilder``, so all worker code paths see one
    consistent dependency graph regardless of which queue the job
    came in on.

    The keeper-sync functions are wrapped with :func:`arq.func` so the
    queue carries a per-job ``timeout`` (sourced from
    ``Config.keeper_sync_job_timeout_seconds``) and ``max_tries=1``
    instead of arq's 5-attempt default. A failure must surface
    promptly so the existing per-function ``except Exception`` block
    can route to ``queue_job_store.fail()`` and the parent
    ``keeper_sync_runs`` row finalises via ``_maybe_finalise_run``.
    The cron-driven :func:`keeper_sync_reaper` is the second backstop
    — it covers the case where arq itself loses a job (e.g. an
    OOM-killed worker pod) and no timeout ever fires.

    ``max_jobs`` is declared here rather than left to arq's implicit
    default because it is half of this pool's memory bound: each
    concurrent ``keeper_sync_project`` job runs its own
    ``BuildContentCopier`` pool, so peak resident size scales with
    ``keeper_sync_max_jobs`` x ``keeper_sync_copy_concurrency`` x the
    largest object under a build prefix. Both factors are now
    env-driven, so the pod's memory limit and the concurrency that
    limit is sized against can move together. That product sizes no
    connection pool: ``keeper_sync_upload_concurrency`` caps the
    presigned PUTs of every concurrent job and sizes both build-copy
    pools, the copy client (:func:`copy_http_limits`) and the shared
    LTD source (:func:`initialize_worker_ltd_s3_source`), so raising
    ``max_jobs`` adds buffered bodies, not connections from the node.

    ``max_jobs`` is equally this pool's *database*-pool input.
    ``startup_keeper_sync`` sizes the engine from it via
    :func:`worker_db_pool_sizing`: ``sync_build`` and
    ``_ensure_aggregate_edition`` each hold an ``EDITION_UPDATE`` lock
    connection *and* a session connection, so the pool budgets
    :data:`DB_CONNECTIONS_PER_JOB` connections per concurrent job plus
    :data:`DB_POOL_HEADROOM` for the tier crons, the reaper, and the
    queue-stats gauge. SQLAlchemy's stock 5 + 10 left ten such jobs
    fighting over five session slots, and every loser surfaced as a
    ``sync_project`` edition failure feeding the systemic-abort breaker.
    """

    max_jobs = config.keeper_sync_max_jobs
    functions = [
        func(
            instrument_arq_task(keeper_sync_run_discovery),
            timeout=config.keeper_sync_job_timeout_seconds,
            max_tries=1,
        ),
        func(
            instrument_arq_task(keeper_sync_project),
            timeout=config.keeper_sync_job_timeout_seconds,
            max_tries=1,
        ),
        instrument_arq_task(keeper_sync_reaper),
        # A tier pass enqueued by name runs under the same timeout as its
        # cron job, which arq registers separately.
        func(
            instrument_arq_task(keeper_sync_tier_main),
            timeout=tier_cron_timeout(Tier.main),
        ),
        func(
            instrument_arq_task(keeper_sync_tier_discovery),
            timeout=tier_cron_timeout(Tier.discovery),
        ),
        func(
            instrument_arq_task(keeper_sync_tier_other),
            timeout=tier_cron_timeout(Tier.other),
        ),
    ]
    # Tier-cron cadences come from the constants in
    # ``services/keeper_sync/scheduler.py`` so the planner's next-tick
    # math (``explain_tier_status``) and the cron's actual firing
    # schedule cannot drift. Each tier's ``timeout`` derives from the
    # same interval (``tier_cron_timeout``), at most the interval and
    # never below arq's 300 s default, so a large scope's pass is not cut
    # off at that default and no tier gets less time than it had.
    cron_jobs = [
        cron(
            instrument_arq_task(keeper_sync_reaper),
            minute={0, 30},
        ),
        # Tier 1 — keeps the user-visible ``main`` edition fresh per
        # user story 10's SLO.
        cron(
            instrument_arq_task(keeper_sync_tier_main),
            minute=_cron_minutes_for_tier_interval(TIER_MAIN_CRON_INTERVAL),
            timeout=tier_cron_timeout(Tier.main),
        ),
        # Tier 2 — discovers LTD resources without a
        # ``keeper_sync_state`` row.
        cron(
            instrument_arq_task(keeper_sync_tier_discovery),
            minute=_cron_minutes_for_tier_interval(
                TIER_DISCOVERY_CRON_INTERVAL
            ),
            timeout=tier_cron_timeout(Tier.discovery),
        ),
        # Tier 3 — catches non-``main`` editions whose state has aged
        # past the threshold.
        cron(
            instrument_arq_task(keeper_sync_tier_other),
            minute=_cron_minutes_for_tier_interval(TIER_OTHER_CRON_INTERVAL),
            timeout=tier_cron_timeout(Tier.other),
        ),
        # Generic arq-queue metrics (SQR-112): per-pool ``arq_queue_stats``
        # gauge for the keeper-sync queue.
        cron(
            instrument_arq_task(publish_queue_stats_cron),
            minute=_QUEUE_STATS_CRON_MINUTES,
        ),
    ]
    redis_settings = config.arq_redis_settings
    queue_name = KEEPER_SYNC_QUEUE_NAME
    on_startup = startup_keeper_sync
    on_job_start = make_on_job_start(KEEPER_SYNC_QUEUE_NAME)
    on_shutdown = shutdown


class MaintenanceWorkerSettings:
    """arq WorkerSettings for the dedicated maintenance queue.

    Bound to ``docverse:maintenance-queue`` (see
    :data:`MAINTENANCE_QUEUE_NAME`) so a slow maintenance pass cannot
    starve the default queue's ``build_processing`` and
    ``publish_edition`` jobs or the keeper-sync queue's
    ``keeper_sync_project`` jobs. This is the third pool alongside the
    default and keeper-sync pools — a catch-all for non-publishing
    periodic work rather than lifecycle evaluation alone; this class
    is the binding.

    Four dispatcher/per-org pairs live on this single pool: the hourly
    ``lifecycle_eval``, the daily ``git_ref_audit``, the daily
    ``purgatory_cleanup`` sweep (PRD #596), and the half-hourly
    ``edition_reconcile`` loop (PRD #612). PRD #346 explicitly says the
    audit "shares the same fan-out, per-org mutex, and reaper patterns
    as lifecycle_eval and never competes with build processing or
    keeper-sync for worker capacity", and the same reasoning admits the
    other two: both are per-org and mutex-guarded, the sweep's long
    object-store reclamation runs are exactly the work that must not
    contend with publishing, and the reconciler must not contend with
    the publishing flow it exists to re-drive. Their cadences are light
    enough that a further pool would be over-segmented.

    Every one of those functions is wrapped with :func:`arq.func` so the
    dedicated queue inherits a per-job ``timeout`` (sourced from
    ``Config.maintenance_job_timeout_seconds``) and a
    single-attempt policy. A failure must surface promptly so the
    per-org worker's ``except Exception`` block can route to
    ``queue_job_store.fail()`` and the parent run finalises via the
    matching finaliser — arq's default 5-attempt retry would
    otherwise delay finalisation and obscure the underlying error in
    logs. The cron-driven ``lifecycle_reaper`` is the second
    backstop for the case where arq itself loses a job and no
    timeout ever fires; it runs every 30 minutes and sweeps **both**
    ``kind='lifecycle_eval'`` and ``kind='git_ref_audit'`` rows in a
    single transaction.

    The pool also hosts cross-subsystem reaper backstops for the
    default-pool kinds: ``dashboard_build_reaper``,
    ``publish_edition_reaper``, ``build_processing_reaper``, and
    ``dashboard_sync_reaper`` run here (PRD #367) so reaper sweeps
    never compete with build processing or user-triggered dashboard
    rebuilds for worker capacity. ``purgatory_cleanup_reaper`` and
    ``edition_reconcile_reaper`` join them on the same run-less shim
    (PRD #596, PRD #612), backstopping two kinds this pool also runs.
    Both wedge the same way: the stuck row holds that organization's
    per-org mutex, so every following tick skips the org — and with it
    the nightly reclamation of its expired builds' object-store content,
    or the half-hourly repair of its drifted editions.
    ``excluded_path_scrub_reaper`` (PRD #853) backstops the
    admin-triggered per-project scrub the same way; its stuck row is
    what the scrub endpoint would hand back to every later request for
    that project. The maintenance name reflects that the pool is the
    shared home for this non-publishing periodic work, no longer scoped
    to lifecycle evaluation alone.

    The opportunistic ``project_github_resolve`` job (PRD #346) also
    runs here: PRD #419 moves it off the default publishing pool because
    its installation-id resolution is not time-sensitive and should not
    contend with the live publishing flow. It is the one event-driven
    (rather than cron-driven) function on the pool, and the one that
    inverts the pool's ``max_tries=1`` convention: having no cron behind
    it, it defers itself with :class:`arq.Retry` on a transient GitHub
    failure and so declares the matching multi-attempt budget. It still
    carries no ``func`` timeout, as on the default pool.

    ``max_jobs`` is declared rather than left to arq's implicit
    default so the pool's concurrency is visible to operators and
    movable from the environment. The value is arq's own default, so
    this changes controllability, not behaviour. ``startup_maintenance``
    also sizes this pool's database engine from it via
    :func:`worker_db_pool_sizing`, on the same
    :data:`DB_CONNECTIONS_PER_JOB` + :data:`DB_POOL_HEADROOM`
    derivation the other two pools use — uniform sizing matters here
    because this pool hosts the cross-subsystem reaper crons, which run
    alongside the per-org jobs rather than inside their budget.
    """

    max_jobs = config.maintenance_max_jobs
    functions = [
        func(
            instrument_arq_task(lifecycle_eval_dispatcher),
            timeout=config.maintenance_job_timeout_seconds,
            max_tries=1,
        ),
        func(
            instrument_arq_task(lifecycle_eval),
            timeout=config.maintenance_job_timeout_seconds,
            max_tries=1,
        ),
        func(
            instrument_arq_task(git_ref_audit_discovery),
            timeout=config.maintenance_job_timeout_seconds,
            max_tries=1,
        ),
        func(
            instrument_arq_task(git_ref_audit),
            timeout=config.maintenance_job_timeout_seconds,
            max_tries=1,
        ),
        # The daily ``inventory_census`` cron (SQR-112 D8) publishes the
        # ``resource_inventory`` gauge. Wrapped like the dispatchers with
        # the maintenance per-job ``timeout`` and ``max_tries=1``: the
        # census is the pool's primary cron work (not a backstop), and a
        # single attempt avoids arq's default retry republishing the
        # gauge — duplicates are harmless under ``last()`` but pointless.
        func(
            instrument_arq_task(inventory_census),
            timeout=config.maintenance_job_timeout_seconds,
            max_tries=1,
        ),
        # The daily ``purgatory_cleanup`` sweep (PRD #596), dispatcher
        # and per-org body. Wrapped like the other dispatchers with the
        # maintenance per-job ``timeout`` — the cap keeps one org's run
        # well inside it, and the timeout is the first backstop if a
        # store hangs — and with ``max_tries=1`` because the sweep
        # deletes object-store content: a retry would re-run a partly
        # finished reclamation, double-counting the tally and
        # republishing the completion event for no gain. Recovery is
        # the next nightly tick, which resumes from the oldest
        # unstamped build.
        func(
            instrument_arq_task(purgatory_cleanup_dispatcher),
            timeout=config.maintenance_job_timeout_seconds,
            max_tries=1,
        ),
        func(
            instrument_arq_task(purgatory_cleanup),
            timeout=config.maintenance_job_timeout_seconds,
            max_tries=1,
        ),
        # The ``edition_reconcile`` loop (PRD #612), dispatcher and
        # per-org body. Both carry the maintenance per-job ``timeout``
        # and ``max_tries=1``.
        #
        # For the per-org pass that is because the plan lives in the
        # database, not in the job: a retry would re-plan the org and
        # re-enqueue every action the first attempt already applied.
        # For the dispatcher it is because a retried fan-out would find
        # every org's mutex held by the rows its own first attempt
        # committed, so each retry would step over the whole estate and
        # report a tick that reconciled nothing. Either way recovery is
        # the next tick, at most 30 minutes away, which re-plans from
        # current state and finds the already-driven pairs holding live
        # publish jobs.
        func(
            instrument_arq_task(edition_reconcile_dispatcher),
            timeout=config.maintenance_job_timeout_seconds,
            max_tries=1,
        ),
        func(
            instrument_arq_task(edition_reconcile),
            timeout=config.maintenance_job_timeout_seconds,
            max_tries=1,
        ),
        # The admin-triggered, per-project ``excluded_path_scrub`` (PRD
        # #853). Its object-store listings are exactly the long,
        # non-publishing work this pool exists to keep off the default
        # one. ``max_tries=1`` because a retry would re-walk builds the
        # first attempt already reported on; recovery is the operator
        # re-posting the request, and a real scrub's stamps leave a
        # re-run only the builds it did not get through.
        func(
            instrument_arq_task(excluded_path_scrub),
            timeout=config.maintenance_job_timeout_seconds,
            max_tries=1,
        ),
        instrument_arq_task(lifecycle_reaper),
        instrument_arq_task(dashboard_build_reaper),
        instrument_arq_task(publish_edition_reaper),
        instrument_arq_task(build_processing_reaper),
        instrument_arq_task(dashboard_sync_reaper),
        instrument_arq_task(purgatory_cleanup_reaper),
        instrument_arq_task(edition_reconcile_reaper),
        instrument_arq_task(excluded_path_scrub_reaper),
        # ``project_github_resolve`` is the opportunistic GitHub-id
        # resolve (PRD #346). PRD #419 moves it off the default
        # publishing pool onto this maintenance pool: its work is not
        # time-sensitive and must not contend with the live publishing
        # flow.
        #
        # Alone among Docverse's worker functions it uses ``arq.Retry``,
        # so ``max_tries`` is pinned here rather than left to arq's
        # implicit 5. Every other job on this pool owns its recovery —
        # a failed tick is re-planned by the next cron, minutes away —
        # and therefore asks for a single attempt. This one has no cron
        # behind it: it runs only when a project's GitHub binding is
        # created or changed, and task #651 (rightly) stopped an
        # unrelated PATCH from re-enqueueing it. A GitHub outage during
        # that one chance used to leave the ids NULL for good, with the
        # API reporting ``not_installed`` for a repo the App is
        # installed on, until an operator re-PATCHed the binding. So
        # the function defers itself on a transient error instead, and
        # the budget it enforces internally
        # (``PROJECT_GITHUB_RESOLVE_MAX_TRIES``) is the budget declared
        # here — two independently-enforced ceilings that must not
        # drift. No ``timeout`` is added, so the job keeps arq's own
        # default — two small GitHub GETs want nothing like the pool's
        # hour-long per-job budget, and inheriting one is the current
        # behaviour this change is not meant to touch.
        func(
            instrument_arq_task(project_github_resolve),
            max_tries=PROJECT_GITHUB_RESOLVE_MAX_TRIES,
        ),
    ]
    cron_jobs = [
        cron(
            instrument_arq_task(lifecycle_eval_dispatcher),
            minute={0},
        ),
        # Daily ``git_ref_audit`` discovery tick at UTC 05:17. Five in
        # the morning UTC sits well outside North-American daytime
        # peak when most release builds are running, and minute 17
        # deliberately avoids the lifecycle_eval dispatcher's hourly
        # ``minute={0}`` tick and the lifecycle reaper's
        # ``minute={0, 30}`` ticks so the audit's fan-out does not
        # contend with them on the shared lifecycle worker pool. The
        # other reapers on this pool are staggered onto their own
        # minute slots (see below) for the same reason.
        cron(
            instrument_arq_task(git_ref_audit_discovery),
            hour={5},
            minute={17},
        ),
        # Daily ``inventory_census`` tick (SQR-112 D8) at the
        # config-driven UTC ``inventory_census_cron_hour`` /
        # ``inventory_census_cron_minute`` (04:47 by default). The hour
        # sits in the quiet pre-dawn UTC window ahead of the
        # ``git_ref_audit`` tick, and the minute is staggered off every
        # maintenance-pool reaper slot and the five-minute queue-stats
        # cadence so the census never co-fires with another cron on a
        # horizontally scaled pool — the same contention-avoidance
        # precedent as ``git_ref_audit_discovery`` at minute 17.
        cron(
            instrument_arq_task(inventory_census),
            hour={config.inventory_census_cron_hour},
            minute={config.inventory_census_cron_minute},
        ),
        # Daily ``purgatory_cleanup`` dispatcher tick (PRD #596) at the
        # config-driven UTC ``purgatory_cleanup_cron_hour`` /
        # ``purgatory_cleanup_cron_minute`` (03:23 by default). The hour
        # sits in the same quiet pre-dawn UTC window and deliberately
        # ahead of the ``inventory_census`` tick, so the census reports
        # a reap-pending footprint the sweep has already reclaimed
        # rather than a day-old figure. The minute is staggered off
        # every maintenance-pool reaper slot, off the census minute, and
        # off the five-minute queue-stats cadence so the sweep's fan-out
        # never co-fires with another cron on a horizontally scaled pool
        # — the same contention-avoidance precedent as
        # ``git_ref_audit_discovery`` at minute 17 and the census at 47.
        cron(
            instrument_arq_task(purgatory_cleanup_dispatcher),
            hour={config.purgatory_cleanup_cron_hour},
            minute={config.purgatory_cleanup_cron_minute},
        ),
        # ``edition_reconcile_dispatcher`` (PRD #612) fans out one
        # reconciliation pass per org twice an hour. Half-hourly rather
        # than daily like the purgatory sweep because the drift it
        # repairs is user-visible — an edition serving nothing, or
        # serving a build two releases old — so worst-case
        # time-to-repair is what the cadence buys; and unconditionally
        # rather than behind a pre-flight because drift is by definition
        # state nobody has compared against the edge yet, so a query
        # naming the drifted orgs would have to do the per-org job's own
        # work. The ``{9, 39}`` slot is one of the two minute pairs left
        # free by the reapers below (``{15, 45}`` goes to this loop's
        # own reaper), keeping the fan-out off every other
        # cron's minute on a horizontally scaled pool — the same
        # contention-avoidance precedent as
        # ``git_ref_audit_discovery`` at minute 17.
        cron(
            instrument_arq_task(edition_reconcile_dispatcher),
            minute={9, 39},
        ),
        cron(
            instrument_arq_task(lifecycle_reaper),
            minute={0, 30},
        ),
        # ``dashboard_build_reaper`` runs every 15 minutes because
        # ``dashboard_build`` is the only main-pool kind whose
        # wedge is user-visible (the 409 on ``POST
        # /dashboard/rebuild``); the tighter cadence keeps worst-case
        # wall-clock recovery time under ~45 minutes from the moment
        # a worker silently dies. The slots are offset off the
        # canonical quarter-hours so this reaper never co-fires with
        # the other reapers on the lifecycle pool — see the
        # ``git_ref_audit_discovery`` comment above for the same
        # precedent on contention avoidance.
        cron(
            instrument_arq_task(dashboard_build_reaper),
            minute={3, 18, 33, 48},
        ),
        # ``publish_edition_reaper`` runs on a 30-minute cadence
        # staggered off the lifecycle reaper's ``minute={0, 30}``
        # slot so the two reapers never query ``queue_jobs`` at the
        # same instant on a horizontally scaled lifecycle pool — the
        # same precedent that puts ``git_ref_audit_discovery`` on
        # minute 17. A stuck ``publish_edition`` is not directly
        # user-visible (no 409), so the tighter cadence the
        # ``dashboard_build`` reaper uses is not warranted.
        cron(
            instrument_arq_task(publish_edition_reaper),
            minute={6, 36},
        ),
        # ``build_processing_reaper`` runs on a 30-minute cadence
        # staggered off the lifecycle reaper's ``minute={0, 30}``
        # slot so the two reapers never query ``queue_jobs`` at the
        # same instant on a horizontally scaled lifecycle pool — the
        # same precedent that puts ``git_ref_audit_discovery`` on
        # minute 17. A stuck ``build_processing`` is invisible to
        # operators today (no user-facing surface), so the tighter
        # dashboard_build cadence is not warranted. The 8-hour
        # threshold is intentionally generous so a real multi-hour
        # upload of a very large build is never falsely reaped by
        # this cron backstop.
        cron(
            instrument_arq_task(build_processing_reaper),
            minute={12, 42},
        ),
        # ``dashboard_sync_reaper`` runs on a 30-minute cadence
        # staggered off the lifecycle reaper's ``minute={0, 30}``
        # slot so the two reapers never query ``queue_jobs`` at the
        # same instant on a horizontally scaled lifecycle pool — the
        # same precedent that puts ``git_ref_audit_discovery`` on
        # minute 17. A stuck ``dashboard_sync`` is invisible to
        # operators today (no user-facing surface), so the tighter
        # dashboard_build cadence is not warranted. The 6-hour
        # threshold gives an operator-triggered GitHub fetch + fanout
        # room to legitimately complete.
        cron(
            instrument_arq_task(dashboard_sync_reaper),
            minute={24, 54},
        ),
        # ``purgatory_cleanup_reaper`` runs on the same 30-minute
        # cadence as its run-less siblings, on its own pair of offset
        # minutes. The pool's whole minute allocation, so a new cron can
        # be placed without re-deriving it: ``{0, 30}`` the lifecycle
        # reaper, ``{3, 18, 33, 48}`` the dashboard_build reaper,
        # ``{6, 36}`` publish_edition, ``{9, 39}`` the
        # edition_reconcile dispatcher, ``{12, 42}`` build_processing,
        # ``{15, 45}`` the edition_reconcile reaper, ``{21, 51}``
        # here, ``{24, 54}`` dashboard_sync, ``{27, 57}`` the
        # excluded_path_scrub reaper, plus
        # the three daily ticks at 05:17, 04:47 and 03:23 — so nothing
        # on this pool queries ``queue_jobs`` at the same instant on a
        # horizontally scaled deployment, the same precedent that puts
        # ``git_ref_audit_discovery`` on minute 17.
        # A wedged ``purgatory_cleanup`` row is invisible to operators,
        # so the tighter dashboard_build cadence is not warranted; what
        # it does hold hostage is the per-org mutex, and with it that
        # organization's whole nightly sweep, which is why the backstop
        # runs twice an hour rather than once a day alongside the
        # dispatcher it covers. The 6-hour threshold gives a genuine
        # multi-hundred-build reclamation room to finish.
        cron(
            instrument_arq_task(purgatory_cleanup_reaper),
            minute={21, 51},
        ),
        # ``edition_reconcile_reaper`` takes ``{15, 45}`` — six minutes
        # behind the dispatcher it backstops so a tick's own fan-out is
        # never what the sweep is looking at.
        # It shares those minutes with the five-minute
        # ``arq_queue_stats`` cron below, which is deliberate and the
        # same overlap the lifecycle reaper already lives with on
        # ``{0, 30}``: queue-depth stats touch only Redis and Kafka, so
        # they never compete for the Postgres connection-pool slots the
        # stagger exists to protect.
        # Same 30-minute cadence as its run-less siblings, but a much
        # tighter threshold (1 h, not 6): this is the only one of them
        # whose loop also runs twice an hour, so a wedged row holding
        # the per-org mutex costs that organization twelve
        # reconciliation passes before a sibling-sized window would
        # fire. Nothing in flight is lost to the tighter setting — the
        # publishes a pass enqueues run on the default pool under their
        # own queue rows, so failing the reconcile row cancels no repair
        # already under way.
        cron(
            instrument_arq_task(edition_reconcile_reaper),
            minute={15, 45},
        ),
        # ``excluded_path_scrub_reaper`` (PRD #853) runs on the same
        # 30-minute cadence as its run-less siblings, on ``{27, 57}``:
        # the pair after dashboard_sync's in the pool's three-minute
        # grid, and — neither minute being a multiple of five — off the
        # queue-stats cadence as well. The scrub is admin-triggered, so
        # a wedged row is not a nightly tick lost but the operator's
        # next request: the endpoint hands back a project's queued or
        # in-progress scrub rather than queueing another, so until the
        # row is reaped the project cannot be scrubbed again. The
        # 6-hour threshold mirrors purgatory_cleanup's, the other long
        # object-store job on this pool; arq's per-job timeout cancels
        # a healthy scrub long before it.
        cron(
            instrument_arq_task(excluded_path_scrub_reaper),
            minute={27, 57},
        ),
        # Generic arq-queue metrics (SQR-112): per-pool ``arq_queue_stats``
        # gauge for the maintenance queue. Queue-depth stats only touch
        # Redis and Kafka, so the five-minute cadence is free to overlap
        # the Postgres-bound reaper slots above without contention.
        cron(
            instrument_arq_task(publish_queue_stats_cron),
            minute=_QUEUE_STATS_CRON_MINUTES,
        ),
    ]
    redis_settings = config.arq_redis_settings
    queue_name = MAINTENANCE_QUEUE_NAME
    on_startup = startup_maintenance
    on_job_start = make_on_job_start(MAINTENANCE_QUEUE_NAME)
    on_shutdown = shutdown
