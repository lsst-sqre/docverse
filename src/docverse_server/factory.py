"""Factory for creating Docverse service objects."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from typing import Any

import httpx2
import structlog
from aiobotocore.session import AioSession
from pydantic import SecretStr
from rubin.repertoire import DiscoveryClient
from safir.arq import ArqQueue
from safir.github import GitHubAppClientFactory
from sqlalchemy.ext.asyncio import AsyncSession

from .config import config
from .domain.project import Project
from .services.authorization import AuthorizationService
from .services.build import BuildService
from .services.cdn_purge_coalescer import CdnPurgeCoalescer
from .services.credential import CredentialService
from .services.credential_encryptor import CredentialEncryptor
from .services.dashboard.enqueue import DashboardBuildEnqueuer
from .services.dashboard.publisher import DashboardPublisher
from .services.dashboard_templates import (
    DashboardRebuildFanout,
    DashboardSyncEnqueuer,
    DashboardTemplateBindingService,
    DashboardTemplateSyncer,
    InstallationEventProcessor,
    PushEventProcessor,
    RenameEventProcessor,
    TemplateResolver,
)
from .services.default_branch import (
    DefaultBranchService,
    DuplicateDraftRetirer,
)
from .services.default_branch_processor import DefaultBranchEventProcessor
from .services.edition import EditionService
from .services.edition_publishing import EditionPublishingService
from .services.edition_reconcile import EditionReconcileService
from .services.edition_tracking import (
    EditionTrackingDeps,
    EditionTrackingService,
)
from .services.excluded_path_scrub import ExcludedPathScrubService
from .services.infrastructure import InfrastructureService
from .services.inventory_census import InventoryCensusService
from .services.keeper_sync import (
    DEFAULT_COPY_CONCURRENCY,
    DEFAULT_COPY_RETRY_DELAY_SECONDS,
    BuildContentCopier,
    BuildCopiedCallback,
    CopyResult,
    CopyTally,
    KeeperSyncContext,
    KeeperSyncService,
)
from .services.keeper_sync_config import KeeperSyncConfigService
from .services.keeper_sync_project import KeeperSyncProjectService
from .services.keeper_sync_push_processor import KeeperSyncPushProcessor
from .services.keeper_sync_run import KeeperSyncRunService
from .services.keeper_sync_scope_preview import KeeperSyncScopePreviewService
from .services.keeper_sync_tombstone import KeeperSyncTombstoneService
from .services.lock_service import LockService
from .services.organization import OrganizationService
from .services.project import ProjectService
from .services.project_github_binding import ProjectGitHubBindingResolver
from .services.project_github_resolve_enqueue import (
    try_enqueue_project_github_resolve_by_id,
)
from .services.purgatory import PurgatoryService
from .services.queue_dispatch import QueueDispatcher
from .services.ref_deleted_processor import RefDeletedWebhookProcessor
from .storage._http_retry import DEFAULT_MAX_ATTEMPTS, MAX_BACKOFF_SECONDS
from .storage.build_store import BuildStore
from .storage.cdncachepurger import CdnCachePurger, create_cdn_cache_purger
from .storage.dashboard_templates.github import (
    DashboardGitHubTemplateBindingStore,
    DashboardGitHubTemplateStore,
)
from .storage.edition_build_history_store import EditionBuildHistoryStore
from .storage.edition_store import EditionStore
from .storage.editionpublisher import (
    EditionPublisher,
    create_edition_publisher,
)
from .storage.git_ref_audit_run_store import GitRefAuditRunStore
from .storage.github import (
    GitHubAppClient,
    GitHubAppNotConfiguredError,
    GitHubRefSetFetcher,
)
from .storage.inventory_census_store import InventoryCensusStore
from .storage.keeper_sync import KeeperSyncStateStore
from .storage.keeper_sync_run_store import KeeperSyncRunStore
from .storage.lifecycle_eval_run_store import LifecycleEvalRunStore
from .storage.ltd import (
    LtdClient,
    LtdProductsClient,
    LtdS3Source,
    LtdSourceProtocol,
)
from .storage.membership_store import OrgMembershipStore
from .storage.objectstore import (
    ObjectStore,
    ObjectStoreCache,
    ObjectStoreKey,
    create_objectstore,
)
from .storage.organization_credential_store import OrganizationCredentialStore
from .storage.organization_service_store import OrganizationServiceStore
from .storage.organization_store import OrganizationStore
from .storage.project_store import ProjectStore
from .storage.queue_backend import (
    ArqQueueBackend,
    NullQueueBackend,
    QueueBackend,
)
from .storage.queue_job_store import QueueJobStore
from .storage.user_info_store import UserInfoStore
from .worker.queues import POOL_QUEUE_NAMES


@dataclass(frozen=True)
class WebhookDispatch:
    """Bundle of objects the GitHub webhook handler needs per delivery.

    The HMAC secret verifies ``x-hub-signature-256``; one processor per
    registered event type handles the work. Created fresh per request
    inside :meth:`Factory.create_webhook_dispatch` so each delivery
    binds to the request's own DB session and logger.
    """

    webhook_secret: str
    push: PushEventProcessor
    rename: RenameEventProcessor
    installation: InstallationEventProcessor
    ref_deleted: RefDeletedWebhookProcessor
    default_branch: DefaultBranchEventProcessor
    keeper_sync_push: KeeperSyncPushProcessor


class Factory:
    """Build Docverse service objects."""

    def __init__(
        self,
        *,
        session: AsyncSession,
        logger: structlog.stdlib.BoundLogger,
        credential_encryptor: CredentialEncryptor | None = None,
        superadmin_usernames: list[str] | None = None,
        http_client: httpx2.AsyncClient | None = None,
        copy_http_client: httpx2.AsyncClient | None = None,
        ltd_http_client: httpx2.AsyncClient | None = None,
        arq_queue: ArqQueue | None = None,
        discovery: DiscoveryClient | None = None,
        github_app_id: int | None = None,
        github_app_private_key: SecretStr | None = None,
        github_webhook_secret: SecretStr | None = None,
        github_app_name: str = "lsst-sqre/docverse",
        github_app_validated: bool = True,
        purge_coalescer: CdnPurgeCoalescer | None = None,
        cdn_purge_enabled: bool = False,
        default_queue_name: str,
        keeper_sync_copy_concurrency: int = DEFAULT_COPY_CONCURRENCY,
        keeper_sync_upload_max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        keeper_sync_upload_max_backoff_seconds: float = MAX_BACKOFF_SECONDS,
        keeper_sync_copy_retry_delay_seconds: float = (
            DEFAULT_COPY_RETRY_DELAY_SECONDS
        ),
        keeper_sync_upload_limiter: asyncio.Semaphore | None = None,
        ltd_s3_source: LtdSourceProtocol | None = None,
        aiobotocore_session: AioSession | None = None,
        objectstore_cache: ObjectStoreCache | None = None,
    ) -> None:
        # A Factory is per-job / per-request, so an instance created here
        # coalesces nothing beyond the single publish this Factory drives
        # — i.e. the pre-coalescing behaviour. Production wiring injects
        # the process-lifetime instance held by
        # ``WorkerFactoryBuilder``; the local fallback keeps directly
        # constructed factories (tests, one-off scripts) working without
        # sharing coalescing state between them.
        self._purge_coalescer = purge_coalescer or CdnPurgeCoalescer()
        # Defaults to off like ``Configuration.cdn_purge_enabled``, so a
        # directly constructed Factory behaves as a deployed one does.
        self._cdn_purge_enabled = cdn_purge_enabled
        self._session = session
        self._logger = logger
        self._credential_encryptor = credential_encryptor
        self._superadmin_usernames = superadmin_usernames or []
        self._http_client = http_client
        # The client a keeper-sync copier's destination store and the
        # build-upload store (``create_build_upload_objectstore_for_org``)
        # PUT presigned uploads over, and no other store or client this
        # factory builds. Falls back to the shared client so directly
        # constructed factories (tests, scripts) behave exactly as
        # before; the arq worker threads its dedicated copy client
        # (``worker.main.create_copy_http_client``) through
        # ``WorkerFactoryBuilder``.
        self._copy_http_client = (
            copy_http_client if copy_http_client is not None else http_client
        )
        # The client every ``LtdClient`` this factory builds GETs LTD
        # Keeper over, and no other client this factory builds. Falls back
        # to the shared client so the API process and directly constructed
        # factories (tests, scripts) behave exactly as before; the arq
        # worker threads its connection-capped LTD client
        # (``worker.main.create_ltd_http_client``) through
        # ``WorkerFactoryBuilder`` so its jobs and tier crons cannot hold
        # a hundred connections to LTD at once (#801).
        self._ltd_http_client = (
            ltd_http_client if ltd_http_client is not None else http_client
        )
        self._arq_queue = arq_queue
        self._discovery = discovery
        self._github_app_id = github_app_id
        self._github_app_private_key = github_app_private_key
        self._github_webhook_secret = github_webhook_secret
        self._github_app_name = github_app_name
        self._github_app_validated = github_app_validated
        self._default_queue_name = default_queue_name
        # Defaults to the copier's own fallback so directly constructed
        # factories (tests, scripts) behave exactly as before; the arq
        # worker — the only process that actually copies build content —
        # threads ``Config.keeper_sync_copy_concurrency`` through
        # ``WorkerFactoryBuilder``.
        self._keeper_sync_copy_concurrency = keeper_sync_copy_concurrency
        # The presigned-upload budget of the store a keeper-sync copier
        # writes through, and of no other store this factory builds.
        # Defaults to the shared ``_http_retry`` budget so directly
        # constructed factories behave exactly as before; the arq worker
        # threads ``Config.keeper_sync_upload_max_attempts`` and
        # ``Config.keeper_sync_upload_max_backoff_seconds`` through
        # ``WorkerFactoryBuilder``.
        self._keeper_sync_upload_max_attempts = keeper_sync_upload_max_attempts
        self._keeper_sync_upload_max_backoff_seconds = (
            keeper_sync_upload_max_backoff_seconds
        )
        # How long a keeper-sync service waits before re-running a build
        # copy that failed on a transport error. Defaults to the
        # service's own fallback; the arq worker threads
        # ``Config.keeper_sync_copy_retry_delay_seconds`` through
        # ``WorkerFactoryBuilder``.
        self._keeper_sync_copy_retry_delay_seconds = (
            keeper_sync_copy_retry_delay_seconds
        )
        # The semaphore a keeper-sync copier's destination store and the
        # build-upload store hold around each presigned PUT, and no other
        # store this factory builds. ``None`` (no bound) keeps directly
        # constructed factories (tests, scripts) behaving exactly as
        # before; the arq worker threads its one process-wide semaphore,
        # sized by ``Config.keeper_sync_upload_concurrency``, through
        # ``WorkerFactoryBuilder`` so every concurrent job's copies and
        # build uploads share the same cap.
        self._keeper_sync_upload_limiter = keeper_sync_upload_limiter
        # The open LTD source every keeper-sync copier this factory builds
        # reads from, and which none of them closes: its owner opened it
        # and closes it. ``None`` keeps directly constructed factories
        # (tests, scripts) opening and closing a source per copier as
        # before; the arq worker threads its one process-wide source,
        # sized by ``Config.keeper_sync_upload_concurrency``, through
        # ``WorkerFactoryBuilder`` so LTD downloads reuse its connections
        # across builds and jobs.
        self._ltd_s3_source = ltd_s3_source
        # The aiobotocore session every S3 client this factory's stores
        # and LTD sources open is created from. A session parses
        # botocore's S3 service model and endpoint ruleset on first use,
        # and the keeper-sync copier builds a destination store per build
        # copy and manifest hash, so a session per store churned that
        # work, and its garbage, thousands of times per backfill (PRD
        # #753). ``None`` keeps directly constructed factories (tests,
        # scripts) building a session per store as before; the API
        # lifespan and the arq worker's ``_startup`` each create one per
        # process and thread it through ``ContextDependency`` and
        # ``WorkerFactoryBuilder``.
        self._aiobotocore_session = aiobotocore_session
        # The process-lifetime cache every org object store this factory
        # resolves borrows its open client from. Opening a store built an
        # aiobotocore client, with its own aiohttp connector and CA-loaded
        # SSL context, per build copy, manifest hash and job, and each one
        # left RSS behind that tracemalloc never saw (#751). ``None`` keeps
        # the API's per-request factories and directly constructed ones
        # (tests, scripts) opening and closing a client per store as
        # before; the arq worker's ``_startup`` creates one per process
        # and threads it through ``WorkerFactoryBuilder``.
        self._objectstore_cache = objectstore_cache
        # Created lazily and then shared: a service defers an enqueue on
        # it and the caller that owns the commit dispatches from the same
        # instance, so the pending list has to survive between the two.
        self._queue_dispatcher: QueueDispatcher | None = None

    def set_logger(self, logger: structlog.stdlib.BoundLogger) -> None:
        """Set the logger for the factory."""
        self._logger = logger

    @property
    def discovery(self) -> DiscoveryClient | None:
        """Repertoire discovery client, or ``None`` when not configured."""
        return self._discovery

    @property
    def purge_coalescer(self) -> CdnPurgeCoalescer:
        """CDN purge coalescer backing this factory's publishing service."""
        return self._purge_coalescer

    @property
    def copy_http_client(self) -> httpx2.AsyncClient | None:
        """Client the copier's destination and build-upload store PUT over.

        The worker's dedicated copy client when one was given, otherwise
        the shared client (``None`` when neither was).
        """
        return self._copy_http_client

    @property
    def ltd_http_client(self) -> httpx2.AsyncClient | None:
        """Client every :class:`LtdClient` this factory builds GETs over.

        The worker's connection-capped LTD client when one was given,
        otherwise the shared client (``None`` when neither was).
        """
        return self._ltd_http_client

    @property
    def keeper_sync_copy_concurrency(self) -> int:
        """Fan-out bound handed to every copier this factory builds."""
        return self._keeper_sync_copy_concurrency

    @property
    def keeper_sync_upload_max_attempts(self) -> int:
        """Presigned-upload attempts for a keeper-sync copier's store."""
        return self._keeper_sync_upload_max_attempts

    @property
    def keeper_sync_upload_max_backoff_seconds(self) -> float:
        """Presigned-upload wait ceiling for a keeper-sync copier's store."""
        return self._keeper_sync_upload_max_backoff_seconds

    @property
    def keeper_sync_copy_retry_delay_seconds(self) -> float:
        """Wait before a keeper-sync service re-runs a failed build copy."""
        return self._keeper_sync_copy_retry_delay_seconds

    @property
    def keeper_sync_upload_limiter(self) -> asyncio.Semaphore | None:
        """Semaphore bounding build-content stores' in-flight PUTs.

        Held by a keeper-sync copier's destination and by the
        build-upload store. The worker's process-wide limiter when one
        was given, otherwise ``None`` (uploads unbounded).
        """
        return self._keeper_sync_upload_limiter

    @property
    def ltd_s3_source(self) -> LtdSourceProtocol | None:
        """Open LTD source shared by every keeper-sync copier, if any.

        The worker's process-wide source when one was given, otherwise
        ``None`` (each copier opens and closes a source of its own).
        """
        return self._ltd_s3_source

    @property
    def aiobotocore_session(self) -> AioSession | None:
        """Process-lifetime aiobotocore session shared by S3 clients, if any.

        The API's or worker's one session when one was given, otherwise
        ``None`` (each store and LTD source creates a session of its
        own).
        """
        return self._aiobotocore_session

    @property
    def objectstore_cache(self) -> ObjectStoreCache | None:
        """Process-lifetime cache of open org object stores, if any.

        The worker's one cache when one was given, otherwise ``None``
        (each store opens and closes a client of its own).
        """
        return self._objectstore_cache

    @property
    def queue_dispatcher(self) -> QueueDispatcher:
        """Deferred queue dispatcher shared across this factory.

        One instance per factory — i.e. per request or per worker job —
        so a service that defers an enqueue and the caller that
        dispatches it after committing share the same pending list. See
        :mod:`docverse_server.services.queue_dispatch` for why the
        enqueue has to wait for the commit.
        """
        if self._queue_dispatcher is None:
            self._queue_dispatcher = QueueDispatcher(
                session=self._session,
                queue_backend=self.create_queue_backend(),
                queue_job_store=self.create_queue_job_store(),
                logger=self._logger,
            )
        return self._queue_dispatcher

    def create_queue_backend(self) -> QueueBackend:
        """Create a :class:`QueueBackend` for enqueuing jobs."""
        if self._arq_queue is None:
            return NullQueueBackend()
        return ArqQueueBackend(
            arq_queue=self._arq_queue,
            default_queue_name=self._default_queue_name,
            additional_queue_names=POOL_QUEUE_NAMES,
        )

    def create_org_store(self) -> OrganizationStore:
        """Create an :class:`OrganizationStore`."""
        return OrganizationStore(session=self._session, logger=self._logger)

    def create_project_store(self) -> ProjectStore:
        """Create a :class:`ProjectStore`."""
        return ProjectStore(session=self._session, logger=self._logger)

    def create_build_store(self) -> BuildStore:
        """Create a :class:`BuildStore`."""
        return BuildStore(session=self._session, logger=self._logger)

    def create_edition_store(self) -> EditionStore:
        """Create an :class:`EditionStore`."""
        return EditionStore(session=self._session, logger=self._logger)

    def create_organization_service(self) -> OrganizationService:
        """Create an OrganizationService."""
        store = self.create_org_store()
        return OrganizationService(
            store=store,
            service_store=self.create_service_store(),
            logger=self._logger,
        )

    def create_keeper_sync_config_service(self) -> KeeperSyncConfigService:
        """Create a KeeperSyncConfigService."""
        return KeeperSyncConfigService(
            org_store=self.create_org_store(),
            logger=self._logger,
        )

    def create_keeper_sync_run_store(self) -> KeeperSyncRunStore:
        """Create a :class:`KeeperSyncRunStore`."""
        return KeeperSyncRunStore(session=self._session, logger=self._logger)

    def create_lifecycle_eval_run_store(self) -> LifecycleEvalRunStore:
        """Create a :class:`LifecycleEvalRunStore`."""
        return LifecycleEvalRunStore(
            session=self._session, logger=self._logger
        )

    def create_git_ref_audit_run_store(self) -> GitRefAuditRunStore:
        """Create a :class:`GitRefAuditRunStore`."""
        return GitRefAuditRunStore(session=self._session, logger=self._logger)

    def create_inventory_census_store(self) -> InventoryCensusStore:
        """Create an :class:`InventoryCensusStore`."""
        return InventoryCensusStore(session=self._session, logger=self._logger)

    def create_inventory_census_service(self) -> InventoryCensusService:
        """Create an :class:`InventoryCensusService`."""
        return InventoryCensusService(
            store=self.create_inventory_census_store(),
            logger=self._logger,
        )

    def create_github_ref_set_fetcher(self) -> GitHubRefSetFetcher:
        """Create a :class:`GitHubRefSetFetcher`.

        Used by the daily ``git_ref_audit`` worker (PRD #346), by
        the proactive ``sync_project`` pre-fetch (PRD #332), and by
        ``project_github_resolve`` when it first learns a project's
        default branch (PRD #721). Every caller paginates
        ``git/matching-refs/{heads,tags}`` against the shared
        ``httpx2.AsyncClient`` and attaches installation auth per
        request, so the fetcher is built once per worker tick and
        shared across per-project fan-out.

        Raises
        ------
        RuntimeError
            If no shared ``httpx2.AsyncClient`` is configured.
        """
        if self._http_client is None:
            msg = "HTTP client is required to build a GitHubRefSetFetcher"
            raise RuntimeError(msg)
        return GitHubRefSetFetcher(http_client=self._http_client)

    def create_keeper_sync_run_service(self) -> KeeperSyncRunService:
        """Create a :class:`KeeperSyncRunService`."""
        return KeeperSyncRunService(
            org_store=self.create_org_store(),
            run_store=self.create_keeper_sync_run_store(),
            dispatcher=self.queue_dispatcher,
            queue_job_store=self.create_queue_job_store(),
            logger=self._logger,
        )

    def create_keeper_sync_project_service(
        self,
    ) -> KeeperSyncProjectService:
        """Create a :class:`KeeperSyncProjectService`.

        The push window is read from the process configuration on every
        call, as the tier crons read it on every pass, so the cohorts the
        service reports follow the same switch.
        """
        return KeeperSyncProjectService(
            org_store=self.create_org_store(),
            project_store=self.create_project_store(),
            edition_store=self.create_edition_store(),
            state_store=self.create_keeper_sync_state_store(),
            ltd_client_factory=self.create_ltd_client,
            logger=self._logger,
            push_window=config.keeper_sync_push_window,
        )

    def create_keeper_sync_scope_preview_service(
        self,
    ) -> KeeperSyncScopePreviewService:
        """Create a :class:`KeeperSyncScopePreviewService`."""
        return KeeperSyncScopePreviewService(
            org_store=self.create_org_store(),
            config_service=self.create_keeper_sync_config_service(),
            state_store=self.create_keeper_sync_state_store(),
            products_client_factory=self.create_ltd_products_client,
            logger=self._logger,
        )

    def create_ltd_products_client(
        self, *, base_url: str
    ) -> LtdProductsClient:
        """Create a :class:`LtdProductsClient`.

        Raises
        ------
        RuntimeError
            If the shared HTTP client is not configured.
        """
        if self._http_client is None:
            msg = "HTTP client is required to build an LtdProductsClient"
            raise RuntimeError(msg)
        return LtdProductsClient(
            http_client=self._http_client,
            base_url=base_url,
            logger=self._logger,
        )

    def create_project_service(self) -> ProjectService:
        """Create a ProjectService."""
        store = self.create_project_store()
        org_store = self.create_org_store()
        edition_store = self.create_edition_store()
        return ProjectService(
            store=store,
            org_store=org_store,
            edition_store=edition_store,
            logger=self._logger,
        )

    def create_build_service(self) -> BuildService:
        """Create a BuildService."""
        store = self.create_build_store()
        org_store = self.create_org_store()
        project_store = self.create_project_store()
        queue_job_store = QueueJobStore(
            session=self._session, logger=self._logger
        )
        return BuildService(
            store=store,
            org_store=org_store,
            project_store=project_store,
            edition_store=self.create_edition_store(),
            dispatcher=self.queue_dispatcher,
            queue_job_store=queue_job_store,
            logger=self._logger,
        )

    def create_edition_reconcile_service(self) -> EditionReconcileService:
        """Create an :class:`EditionReconcileService`.

        Built once per ``edition_reconcile`` per-org job. The service
        manages its own short transactions (see
        :meth:`EditionReconcileService.reconcile_org`), so it takes the
        session as well as the stores.
        """
        return EditionReconcileService(
            session=self._session,
            edition_store=self.create_edition_store(),
            history_store=self.create_edition_build_history_store(),
            queue_job_store=self.create_queue_job_store(),
            queue_backend=self.create_queue_backend(),
            publisher_provider=self.create_edition_publisher_for_org,
            publishing_service=self.create_edition_publishing_service(),
            logger=self._logger,
        )

    def create_excluded_path_scrub_service(self) -> ExcludedPathScrubService:
        """Create an :class:`ExcludedPathScrubService`.

        Built by the scrub endpoint, whose enqueue defers onto this
        factory's shared dispatcher, and once per ``excluded_path_scrub``
        job, which uses the per-build scan, delete and inventory write.
        """
        return ExcludedPathScrubService(
            project_store=self.create_project_store(),
            build_store=self.create_build_store(),
            queue_job_store=self.create_queue_job_store(),
            dispatcher=self.queue_dispatcher,
            logger=self._logger,
        )

    def create_purgatory_service(self) -> PurgatoryService:
        """Create a :class:`PurgatoryService`.

        Built once per ``purgatory_cleanup`` per-org job. Both of the
        service's entry points are session-free, so the worker — not the
        service — decides which of its calls happen inside a
        transaction.
        """
        return PurgatoryService(
            build_store=self.create_build_store(),
            edition_store=self.create_edition_store(),
            logger=self._logger,
        )

    def create_edition_build_history_store(
        self,
    ) -> EditionBuildHistoryStore:
        """Create an EditionBuildHistoryStore."""
        return EditionBuildHistoryStore(
            session=self._session, logger=self._logger
        )

    def create_edition_tracking_service(self) -> EditionTrackingService:
        """Create an EditionTrackingService.

        The factory always wires in a :class:`LockService` so worker
        call paths (``build_processing``) get the EDITION_UPDATE
        advisory lock around each ``set_current_build`` call. Direct
        unit-test constructions of the service may omit ``lock_service``
        on the :class:`EditionTrackingDeps` dataclass.
        """
        deps = EditionTrackingDeps(
            edition_store=self.create_edition_store(),
            history_store=EditionBuildHistoryStore(
                session=self._session, logger=self._logger
            ),
            project_store=self.create_project_store(),
            org_store=self.create_org_store(),
            logger=self._logger,
            lock_service=self.create_lock_service(),
        )
        return EditionTrackingService(deps)

    def create_edition_service(self) -> EditionService:
        """Create an EditionService."""
        store = self.create_edition_store()
        org_store = self.create_org_store()
        project_store = self.create_project_store()
        history_store = EditionBuildHistoryStore(
            session=self._session, logger=self._logger
        )
        build_store = self.create_build_store()
        queue_job_store = QueueJobStore(
            session=self._session, logger=self._logger
        )
        return EditionService(
            store=store,
            org_store=org_store,
            project_store=project_store,
            logger=self._logger,
            history_store=history_store,
            build_store=build_store,
            dispatcher=self.queue_dispatcher,
            queue_job_store=queue_job_store,
        )

    def create_authorization_service(self) -> AuthorizationService:
        """Create an AuthorizationService."""
        membership_store = OrgMembershipStore(
            session=self._session, logger=self._logger
        )
        return AuthorizationService(
            membership_store=membership_store,
            logger=self._logger,
            superadmin_usernames=self._superadmin_usernames,
        )

    def create_membership_store(self) -> OrgMembershipStore:
        """Create an OrgMembershipStore."""
        return OrgMembershipStore(session=self._session, logger=self._logger)

    def create_queue_job_store(self) -> QueueJobStore:
        """Create a QueueJobStore."""
        return QueueJobStore(session=self._session, logger=self._logger)

    def create_credential_store(self) -> OrganizationCredentialStore:
        """Create an OrganizationCredentialStore."""
        return OrganizationCredentialStore(
            session=self._session, logger=self._logger
        )

    def create_service_store(self) -> OrganizationServiceStore:
        """Create an OrganizationServiceStore."""
        return OrganizationServiceStore(
            session=self._session, logger=self._logger
        )

    def create_credential_service(self) -> CredentialService:
        """Create a CredentialService.

        Raises
        ------
        RuntimeError
            If the credential encryptor is not configured.
        """
        if self._credential_encryptor is None:
            msg = "Credential encryption is not configured"
            raise RuntimeError(msg)
        return CredentialService(
            store=self.create_credential_store(),
            org_store=self.create_org_store(),
            service_store=self.create_service_store(),
            encryptor=self._credential_encryptor,
            logger=self._logger,
        )

    def create_infrastructure_service(self) -> InfrastructureService:
        """Create an InfrastructureService."""
        return InfrastructureService(
            store=self.create_service_store(),
            credential_store=self.create_credential_store(),
            org_store=self.create_org_store(),
            logger=self._logger,
        )

    def create_lock_service(self) -> LockService:
        """Create a LockService bound to this factory's session."""
        return LockService(session=self._session, logger=self._logger)

    def _require_github_app_config(
        self,
    ) -> tuple[int, SecretStr, SecretStr]:
        """Return the three GitHub App secrets, or raise if any is unset.

        The GitHub App feature is all-or-nothing: callers that touch
        any of the three secrets must treat them as a single bundle so
        a partial configuration cannot silently degrade behaviour. The
        gate also rejects when the startup-time credential validation
        has been recorded as failed — keeping the binding endpoints +
        webhook in lockstep with the startup hook's
        ``set_github_app_validated(False)`` decision.

        Raises
        ------
        GitHubAppNotConfiguredError
            If any of ``github_app_id``, ``github_app_private_key``, or
            ``github_webhook_secret`` is unset, or the startup-time
            validation marked the credentials as invalid.
        """
        if self._github_app_id is None:
            raise GitHubAppNotConfiguredError(missing_secret="app_id")
        if self._github_app_private_key is None:
            raise GitHubAppNotConfiguredError(missing_secret="private_key")
        if self._github_webhook_secret is None:
            raise GitHubAppNotConfiguredError(missing_secret="webhook_secret")
        if not self._github_app_validated:
            # The startup validator failed but does not record which
            # specific credential is to blame; the canonical failure
            # mode is a malformed PEM or a key that no longer matches
            # the registered app, both of which surface through the
            # private key. Keep the explicit "failed startup
            # validation" wording in pod logs and on the
            # ``SlackException`` rendering while tagging the Sentry
            # event with ``missing_secret="private_key"`` so the event
            # routes to the same operator persona as the unset-key
            # case.
            raise GitHubAppNotConfiguredError(
                missing_secret="private_key",
                message="GitHub App credentials failed startup validation",
            )
        return (
            self._github_app_id,
            self._github_app_private_key,
            self._github_webhook_secret,
        )

    def create_project_github_binding_resolver(
        self,
    ) -> ProjectGitHubBindingResolver:
        """Create a :class:`ProjectGitHubBindingResolver`.

        Used by the ``git_ref_audit`` worker (PRD #346) and by the
        proactive ``sync_project`` pre-fetch (PRD #332). Both callers
        need the same "installation > no token > skip" decision before
        calling :class:`GitHubRefSetFetcher`, so the resolver is the one
        place that ladder lives; both skip a project without a token
        (PRD #817).

        Raises
        ------
        GitHubAppNotConfiguredError
            If any of the three GitHub App secrets is unset. The audit
            cannot mint installation tokens without them; routing this
            via the same Sentry pipeline as other GitHub failures keeps
            misconfiguration loud.
        RuntimeError
            If no shared ``httpx2.AsyncClient`` is configured.
        """
        return ProjectGitHubBindingResolver(
            session=self._session,
            project_store=self.create_project_store(),
            app_client=self.create_github_app_client(),
            logger=self._logger,
        )

    def create_github_app_client(self) -> GitHubAppClient:
        """Create a GitHubAppClient from the configured GitHub App secrets.

        The returned :class:`GitHubAppClient` exposes installation-token
        exchange and a :class:`InstallationAuth` factory; downstream
        helpers (tree fetcher, compare API helper) attach that auth to
        the shared ``httpx2.AsyncClient`` per request rather than
        receiving a pre-authenticated client of their own.

        Raises
        ------
        GitHubAppNotConfiguredError
            If any of ``github_app_id``, ``github_app_private_key``, or
            ``github_webhook_secret`` is unset. Callers at HTTP
            boundaries translate this to a feature-disabled response
            (503 for admin endpoints, 404 for the webhook endpoint).
        RuntimeError
            If no shared ``httpx2.AsyncClient`` is configured on the
            factory — the GitHub REST calls need one.
        """
        app_id, private_key, _ = self._require_github_app_config()
        if self._http_client is None:
            msg = "HTTP client is required to build a GitHubAppClient"
            raise RuntimeError(msg)
        factory = GitHubAppClientFactory(
            id=app_id,
            key=private_key.get_secret_value(),
            name=self._github_app_name,
            http_client=self._http_client,
        )
        return GitHubAppClient(
            factory=factory,
            http_client=self._http_client,
            logger=self._logger,
        )

    def create_default_branch_service(self) -> DefaultBranchService:
        """Create the service converging ``__main`` on a default branch.

        Shares this factory's queue dispatcher through the edition
        service, so the ``publish_edition`` job a repoint defers is
        handed to arq by the caller's post-commit ``dispatch()``.
        """
        return DefaultBranchService(
            project_store=self.create_project_store(),
            edition_store=self.create_edition_store(),
            build_store=self.create_build_store(),
            edition_service=self.create_edition_service(),
            publishing_service=self.create_edition_publishing_service(),
            lock_service=self.create_lock_service(),
            logger=self._logger,
        )

    def create_duplicate_draft_retirer(self) -> DuplicateDraftRetirer:
        """Create the retirer of drafts duplicating a converged ``__main``.

        Keeper-sync's, for the visits whose own mapping moves a synced
        ``__main`` onto the default branch. ``DefaultBranchService``
        builds its own from the collaborators it already holds.
        """
        return DuplicateDraftRetirer(
            edition_store=self.create_edition_store(),
            edition_service=self.create_edition_service(),
            publishing_service=self.create_edition_publishing_service(),
        )

    def create_edition_publishing_service(self) -> EditionPublishingService:
        """Create an EditionPublishingService."""
        return EditionPublishingService(
            org_store=self.create_org_store(),
            edition_store=self.create_edition_store(),
            history_store=EditionBuildHistoryStore(
                session=self._session, logger=self._logger
            ),
            publisher_provider=self.create_edition_publisher_for_org,
            purger_provider=self.create_cdn_cache_purger_for_org,
            purge_coalescer=self._purge_coalescer,
            purge_enabled=self._cdn_purge_enabled,
            logger=self._logger,
        )

    def create_dashboard_github_template_binding_store(
        self,
    ) -> DashboardGitHubTemplateBindingStore:
        """Create a :class:`DashboardGitHubTemplateBindingStore`."""
        return DashboardGitHubTemplateBindingStore(
            session=self._session, logger=self._logger
        )

    def create_dashboard_template_binding_service(
        self,
    ) -> DashboardTemplateBindingService:
        """Create a :class:`DashboardTemplateBindingService`."""
        return DashboardTemplateBindingService(
            binding_store=self.create_dashboard_github_template_binding_store(),
            org_store=self.create_org_store(),
            project_store=self.create_project_store(),
            logger=self._logger,
        )

    def create_dashboard_build_enqueuer(
        self,
    ) -> DashboardBuildEnqueuer:
        """Create a DashboardBuildEnqueuer."""
        return DashboardBuildEnqueuer(
            org_store=self.create_org_store(),
            project_store=self.create_project_store(),
            dispatcher=self.queue_dispatcher,
            queue_job_store=self.create_queue_job_store(),
            logger=self._logger,
        )

    def create_template_resolver(self) -> TemplateResolver:
        """Create a TemplateResolver for render-time template lookup."""
        binding_store = DashboardGitHubTemplateBindingStore(
            session=self._session, logger=self._logger
        )
        template_store = DashboardGitHubTemplateStore(
            session=self._session, logger=self._logger
        )
        return TemplateResolver(
            binding_store=binding_store,
            template_store=template_store,
            logger=self._logger,
        )

    def create_dashboard_sync_enqueuer(self) -> DashboardSyncEnqueuer:
        """Create a :class:`DashboardSyncEnqueuer`."""
        return DashboardSyncEnqueuer(
            binding_store=self.create_dashboard_github_template_binding_store(),
            dispatcher=self.queue_dispatcher,
            queue_job_store=self.create_queue_job_store(),
            logger=self._logger,
        )

    def create_dashboard_rebuild_fanout(self) -> DashboardRebuildFanout:
        """Create a :class:`DashboardRebuildFanout`."""
        return DashboardRebuildFanout(
            binding_store=self.create_dashboard_github_template_binding_store(),
            project_store=self.create_project_store(),
            enqueuer=self.create_dashboard_build_enqueuer(),
            logger=self._logger,
        )

    def create_dashboard_template_syncer(self) -> DashboardTemplateSyncer:
        """Create a :class:`DashboardTemplateSyncer`.

        Raises
        ------
        GitHubAppNotConfiguredError
            If the GitHub App feature is not configured.
        RuntimeError
            If the shared HTTP client is not configured.
        """
        if self._http_client is None:
            msg = "HTTP client is required to build a DashboardTemplateSyncer"
            raise RuntimeError(msg)
        return DashboardTemplateSyncer(
            binding_store=self.create_dashboard_github_template_binding_store(),
            template_store=DashboardGitHubTemplateStore(
                session=self._session, logger=self._logger
            ),
            app_client=self.create_github_app_client(),
            http_client=self._http_client,
            logger=self._logger,
        )

    def create_webhook_dispatch(self) -> WebhookDispatch:
        """Return the webhook secret + every event-type processor.

        The webhook handler needs the HMAC secret (to verify
        ``x-hub-signature-256``) and one processor per registered
        event type. Bundling them into one accessor gives the handler
        a single ``GitHubAppNotConfiguredError`` raise site to
        translate into its 404 feature-disabled response, and the
        gidgethub router dispatches the right processor by event +
        action without per-handler factory plumbing.

        Raises
        ------
        GitHubAppNotConfiguredError
            If any of the three GitHub App secrets is unset.
        RuntimeError
            If the shared HTTP client is not configured.
        """
        _, _, webhook_secret = self._require_github_app_config()
        if self._http_client is None:
            msg = "HTTP client is required to build a PushEventProcessor"
            raise RuntimeError(msg)
        binding_store = self.create_dashboard_github_template_binding_store()
        template_store = DashboardGitHubTemplateStore(
            session=self._session, logger=self._logger
        )
        push = PushEventProcessor(
            binding_store=binding_store,
            enqueuer=self.create_dashboard_sync_enqueuer(),
            app_client=self.create_github_app_client(),
            http_client=self._http_client,
            logger=self._logger,
        )
        rename = RenameEventProcessor(
            binding_store=binding_store,
            template_store=template_store,
            project_store=self.create_project_store(),
            logger=self._logger,
        )
        installation = InstallationEventProcessor(
            binding_store=binding_store,
            project_store=self.create_project_store(),
            logger=self._logger,
        )
        ref_deleted = RefDeletedWebhookProcessor(
            project_store=self.create_project_store(),
            edition_store=self.create_edition_store(),
            edition_service=self.create_edition_service(),
            org_store=self.create_org_store(),
            publishing_service=self.create_edition_publishing_service(),
            logger=self._logger,
        )
        default_branch = DefaultBranchEventProcessor(
            project_store=self.create_project_store(),
            org_store=self.create_org_store(),
            default_branch_service=self.create_default_branch_service(),
            logger=self._logger,
        )
        return WebhookDispatch(
            webhook_secret=webhook_secret.get_secret_value(),
            push=push,
            rename=rename,
            installation=installation,
            ref_deleted=ref_deleted,
            default_branch=default_branch,
            keeper_sync_push=self.create_keeper_sync_push_processor(),
        )

    def create_keeper_sync_push_processor(self) -> KeeperSyncPushProcessor:
        """Create the processor stamping keeper-sync push hints.

        The hot-path switch is read from the process configuration on
        every call, as the keeper-sync worker functions read theirs, so a
        test can flip it per delivery.
        """
        return KeeperSyncPushProcessor(
            project_store=self.create_project_store(),
            org_store=self.create_org_store(),
            state_store=self.create_keeper_sync_state_store(),
            logger=self._logger,
            enabled=config.keeper_sync_push_hot_path_enabled,
        )

    def create_dashboard_publisher(self) -> DashboardPublisher:
        """Create a DashboardPublisher for one render.

        Raises
        ------
        RuntimeError
            If the Repertoire discovery client is not configured.
        """
        if self._discovery is None:
            msg = "DiscoveryClient is required to build a DashboardPublisher"
            raise RuntimeError(msg)
        return DashboardPublisher(
            org_store=self.create_org_store(),
            project_store=self.create_project_store(),
            edition_store=self.create_edition_store(),
            build_store=self.create_build_store(),
            discovery=self._discovery,
            logger=self._logger,
            template_resolver=self.create_template_resolver(),
        )

    async def create_edition_publisher_for_org(
        self, *, org_id: int, service_label: str
    ) -> EditionPublisher:
        """Resolve an org's EditionPublisher from its service configuration.

        Uses the two-step resolution: service label -> config +
        credential_label -> decrypt credential -> build EditionPublisher.

        Parameters
        ----------
        org_id
            Organization ID.
        service_label
            Service label to use (typically the org's
            ``cdn_service_label``).

        Returns
        -------
        EditionPublisher
            An unopened EditionPublisher. Caller must use as async
            context manager.
        """
        if self._http_client is None:
            msg = "HTTP client is required to build an EditionPublisher"
            raise RuntimeError(msg)

        provider, config, credentials = await self._resolve_cdn_service(
            org_id=org_id, service_label=service_label
        )
        return create_edition_publisher(
            provider=provider,
            config=config,
            credentials=credentials,
            logger=self._logger,
            http_client=self._http_client,
        )

    async def create_cdn_cache_purger_for_org(
        self, *, org_id: int, service_label: str
    ) -> CdnCachePurger:
        """Resolve an org's CdnCachePurger from its service configuration.

        Shares the org's CDN service row (and therefore its API token)
        with `create_edition_publisher_for_org`, so operators manage one
        Cloudflare service rather than two.

        Parameters
        ----------
        org_id
            Organization ID.
        service_label
            Service label to use (typically the org's
            ``cdn_service_label``).

        Returns
        -------
        CdnCachePurger
            An unopened CdnCachePurger. Caller must use as async context
            manager. Organizations whose service has no ``zone_id`` get a
            no-op purger rather than an error.
        """
        if self._http_client is None:
            msg = "HTTP client is required to build a CdnCachePurger"
            raise RuntimeError(msg)

        provider, config, credentials = await self._resolve_cdn_service(
            org_id=org_id, service_label=service_label
        )
        return create_cdn_cache_purger(
            provider=provider,
            config=config,
            credentials=credentials,
            logger=self._logger,
            http_client=self._http_client,
        )

    async def _resolve_cdn_service(
        self, *, org_id: int, service_label: str
    ) -> tuple[str, dict[str, Any], dict[str, Any]]:
        """Load a service row and decrypt its credential.

        Returns the service's provider, its non-secret config, and the
        decrypted credential payload — the three inputs every CDN
        storage factory takes.

        Raises
        ------
        RuntimeError
            If no service with ``service_label`` exists for the org.
        """
        service_store = self.create_service_store()
        svc = await service_store.get_by_label(
            organization_id=org_id, label=service_label
        )
        if svc is None:
            msg = f"Service {service_label!r} not found"
            raise RuntimeError(msg)

        credential_service = self.create_credential_service()
        _cred, cred_payload = await credential_service.get_decrypted(
            org_id=org_id, label=svc.credential_label
        )
        return svc.provider, svc.config, cred_payload

    async def create_objectstore_for_org(
        self,
        *,
        org_id: int,
        service_label: str,
        upload_max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        upload_max_backoff_seconds: float = MAX_BACKOFF_SECONDS,
        upload_http_client: httpx2.AsyncClient | None = None,
        upload_limiter: asyncio.Semaphore | None = None,
    ) -> ObjectStore:
        """Resolve an org's ObjectStore from its service configuration.

        Uses the two-step resolution: service label -> config +
        credential_label -> decrypt credential -> build ObjectStore.

        Parameters
        ----------
        org_id
            Organization ID.
        service_label
            Service label to use (e.g., the org's
            ``publishing_store_label``).
        upload_max_attempts
            Attempts the store spends on one presigned upload, including
            the first. Defaults to the shared ``_http_retry`` budget,
            which every caller but the keeper-sync copier keeps.
        upload_max_backoff_seconds
            Ceiling on any single wait between presigned upload
            attempts. Defaults to the shared ``_http_retry`` ceiling.
        upload_http_client
            Client the store PUTs presigned uploads over. Defaults to
            the factory's shared client, which every caller but the
            keeper-sync copier and
            :meth:`create_build_upload_objectstore_for_org` keeps.
        upload_limiter
            Semaphore the store holds around each presigned PUT.
            Defaults to ``None`` (no bound), which every caller but the
            keeper-sync copier and
            :meth:`create_build_upload_objectstore_for_org` keeps.

        Returns
        -------
        ObjectStore
            An unopened ObjectStore. Caller must use as async context
            manager.

        Notes
        -----
        With :attr:`objectstore_cache` set (the arq worker), the store
        returned is a handle on the cache: entering it borrows the one
        open client the process holds for this org, service and upload
        flavour, and leaving it releases that client without closing it.
        The service row and credential are still read on every call, and
        their ``date_updated`` decides whether the cached client is
        current, so a service edit or credential rotation takes effect
        on the next use. Without a cache the store opens a client of its
        own on entry and closes it on exit.
        """
        # Step 1: Load the service config
        service_store = self.create_service_store()
        svc = await service_store.get_by_label(
            organization_id=org_id, label=service_label
        )
        if svc is None:
            msg = f"Service {service_label!r} not found"
            raise RuntimeError(msg)

        # Step 2: Decrypt the credential
        credential_service = self.create_credential_service()
        cred, cred_payload = await credential_service.get_decrypted(
            org_id=org_id, label=svc.credential_label
        )

        # Step 3: Build the ObjectStore from config + credentials
        http_client = (
            upload_http_client
            if upload_http_client is not None
            else self._http_client
        )

        def build(logger: structlog.stdlib.BoundLogger) -> ObjectStore:
            return create_objectstore(
                provider=svc.provider,
                config=svc.config,
                credentials=cred_payload,
                logger=logger,
                http_client=http_client,
                max_attempts=upload_max_attempts,
                max_backoff_seconds=upload_max_backoff_seconds,
                upload_limiter=upload_limiter,
                aiobotocore_session=self._aiobotocore_session,
            )

        cache = self._objectstore_cache
        if cache is None:
            return build(self._logger)
        return cache.handle(
            ObjectStoreKey.create(
                org_id=org_id,
                service_label=service_label,
                provider=svc.provider,
                config=svc.config,
                max_attempts=upload_max_attempts,
                max_backoff_seconds=upload_max_backoff_seconds,
                http_client=http_client,
                upload_limiter=upload_limiter,
            ),
            (svc.date_updated, cred.date_updated),
            build,
        )

    async def create_build_upload_objectstore_for_org(
        self, *, org_id: int, service_label: str
    ) -> ObjectStore:
        """Resolve the store a default-pool job fans its uploads out into.

        ``build_processing`` unpacks a build into it, and
        ``dashboard_build`` uploads a project's dashboard artifacts to
        it. The same store :meth:`create_objectstore_for_org` resolves,
        on the keeper-sync copier's transport: its presigned PUTs go over
        :attr:`copy_http_client` and each one holds
        :attr:`keeper_sync_upload_limiter`, so these jobs upload under
        the same size of cap on PUTs in flight, over the same kind of
        pool sized to that cap, as keeper-sync copies do. The limiter is
        per worker process, and these jobs run on the default pool while
        keeper-sync runs on the sync pool, so the two never share one
        limiter; concurrent ``build_processing`` and ``dashboard_build``
        jobs on one default-pool worker split its slots. Over the shared
        client (5 s connect timeout, 20 connections kept alive) a
        pipelines build's first burst of presigned PUTs all timed out
        connecting to R2 (#877), and one dashboard PUT at a time was too
        slow for a project of a thousand editions (#863).

        It keeps the shared retry budget rather than the keeper-sync one:
        ``build_processing`` uploads inside the transaction that then
        completes the build, and the keeper-sync budget's longer waits
        are for callers that hold none. ``dashboard_build`` holds no
        transaction while it uploads, but takes the store as it is: its
        uploads run under the job's arq timeout rather than a slice
        budget, so the shorter waits suit it too.

        Without a copy client the store PUTs over the shared client, and
        without either it uploads through aiobotocore, as a directly
        constructed factory's stores do. Without a limiter its PUTs are
        unbounded.

        Parameters
        ----------
        org_id
            Organization ID.
        service_label
            Service label to use (the org's resolved staging store).

        Returns
        -------
        ObjectStore
            An unopened ObjectStore. Caller must use as async context
            manager.
        """
        return await self.create_objectstore_for_org(
            org_id=org_id,
            service_label=service_label,
            upload_http_client=self._copy_http_client,
            upload_limiter=self._keeper_sync_upload_limiter,
        )

    def create_ltd_client(
        self, *, base_url: str = "https://keeper.lsst.codes"
    ) -> LtdClient:
        """Create an :class:`LtdClient` over :attr:`ltd_http_client`."""
        if self._ltd_http_client is None:
            msg = "HTTP client is required to build an LtdClient"
            raise RuntimeError(msg)
        return LtdClient(
            http_client=self._ltd_http_client,
            base_url=base_url,
            logger=self._logger,
        )

    def create_ltd_s3_source(
        self, *, bucket: str = "lsst-the-docs"
    ) -> LtdS3Source:
        """Create an unopened anonymous S3 source for ``bucket``.

        The source opens its client from :attr:`aiobotocore_session` when
        the factory holds one.
        """
        return LtdS3Source(
            bucket=bucket,
            session=self._aiobotocore_session,
            logger=self._logger,
        )

    def create_build_content_copier_for_org(
        self,
        *,
        org_id: int,
        service_label: str,
    ) -> AbstractAsyncContextManager[BuildContentCopier]:
        """Return an async-CM that yields a wired-up copier for ``org``.

        Used as ``async with factory.create_build_content_copier_for_org(
        org_id=..., service_label=...) as copier:``. The per-org
        destination is entered on entry and left on exit. With
        :attr:`objectstore_cache` set (the arq worker) that borrows the
        process's one open destination client for the org and releases
        it without closing, so a backfill's copies and manifest hashes
        share a client rather than building one each (#751); without a
        cache the destination opens a client of its own and closes it.

        The LTD source is :attr:`ltd_s3_source` when the factory holds
        one: already open, shared by every copier in the worker process
        and left open on exit, so LTD downloads reuse its connections
        instead of re-dialling S3 per build and manifest hash (PRD #698).
        Otherwise the copier opens a source of its own from
        :meth:`create_ltd_s3_source` on entry and closes it on exit.

        The copier's fan-out bound comes from this factory's
        ``keeper_sync_copy_concurrency``, so an operator can move the
        sync worker's memory ceiling without a code change. Peak
        resident size scales with the pool's ``max_jobs`` times that
        bound times the largest object under a build prefix. That
        product bounds memory only and sizes no connection pool: the
        connections the copies open are bounded by the upload limiter
        and the shared source's pool, both sized from
        ``Config.keeper_sync_upload_concurrency``.

        The destination store is the only one this factory builds with
        the ``keeper_sync_upload_*`` retry budget rather than the shared
        one: a build copy holds no transaction or lock while an upload
        backs off, so it can ride out an R2 connect outage that the
        shared budget gives up inside (PRD #685). Like the store from
        :meth:`create_build_upload_objectstore_for_org`, and unlike any
        other, it PUTs over :attr:`copy_http_client`, the worker's
        client sized from its upload cap, rather than the shared client,
        and holds :attr:`keeper_sync_upload_limiter` around each PUT, so
        every copier and build upload in the worker process shares one
        cap on presigned PUTs in flight.
        """

        @asynccontextmanager
        async def _open() -> AsyncGenerator[BuildContentCopier]:
            async with self._session.begin():
                destination = await self.create_objectstore_for_org(
                    org_id=org_id,
                    service_label=service_label,
                    upload_max_attempts=self._keeper_sync_upload_max_attempts,
                    upload_max_backoff_seconds=(
                        self._keeper_sync_upload_max_backoff_seconds
                    ),
                    upload_http_client=self._copy_http_client,
                    upload_limiter=self._keeper_sync_upload_limiter,
                )
            shared_source = self._ltd_s3_source
            if shared_source is None:
                async with self.create_ltd_s3_source() as source, destination:
                    yield self._create_build_content_copier(
                        source=source, destination=destination
                    )
            else:
                async with destination:
                    yield self._create_build_content_copier(
                        source=shared_source, destination=destination
                    )

        return _open()

    def _create_build_content_copier(
        self, *, source: LtdSourceProtocol, destination: ObjectStore
    ) -> BuildContentCopier:
        return BuildContentCopier(
            source=source,
            destination=destination,
            logger=self._logger,
            max_concurrent=self._keeper_sync_copy_concurrency,
        )

    def create_keeper_sync_state_store(self) -> KeeperSyncStateStore:
        """Create a :class:`KeeperSyncStateStore`."""
        return KeeperSyncStateStore(session=self._session, logger=self._logger)

    def create_keeper_sync_tombstone_service(
        self,
    ) -> KeeperSyncTombstoneService:
        """Create a :class:`KeeperSyncTombstoneService`."""
        return KeeperSyncTombstoneService(
            session=self._session,
            state_store=self.create_keeper_sync_state_store(),
            logger=self._logger,
        )

    def create_keeper_sync_service(
        self,
        *,
        org_id: int,
        service_label: str,
        ltd_base_url: str = "https://keeper.lsst.codes",
        on_build_copied: BuildCopiedCallback | None = None,
    ) -> KeeperSyncService:
        """Create a :class:`KeeperSyncService` for one org's sync run.

        Always wires a :class:`LockService`, so the sync worker takes the
        EDITION_UPDATE advisory lock around the aggregate pointer
        updates it shares with the native ``build_processing`` path.
        Direct unit-test constructions of the service may omit it and
        run unwrapped, exactly as ``EditionTrackingService`` does.

        ``on_build_copied`` is handed one report per build-content copy;
        the keeper-sync worker passes a hook that publishes it as a
        ``BuildContentCopiedEvent``.

        Also wires a :class:`DuplicateDraftRetirer`, so a visit that moves
        a synced ``__main`` onto the project's default branch retires the
        ``draft`` tracking that branch, as the default-branch rule does.

        And wires ``on_project_created`` to enqueue
        ``project_github_resolve`` for each project the sync creates, as
        the REST create handler does (PRD #803), so a synced project
        learns its GitHub ids and default branch without waiting on the
        daily audit. The enqueue is best-effort and is skipped for a
        project with no GitHub binding.
        """
        ltd_client = self.create_ltd_client(base_url=ltd_base_url)

        async def copy_callable(
            source_prefix: str, dest_prefix: str, tally: CopyTally
        ) -> CopyResult:
            async with self.create_build_content_copier_for_org(
                org_id=org_id, service_label=service_label
            ) as copier:
                return await copier.copy_build(
                    source_prefix=source_prefix,
                    dest_prefix=dest_prefix,
                    tally=tally,
                )

        async def manifest_callable(source_prefix: str) -> str:
            async with self.create_build_content_copier_for_org(
                org_id=org_id, service_label=service_label
            ) as copier:
                return await copier.compute_manifest_hash(
                    source_prefix=source_prefix
                )

        async def on_project_created(project: Project) -> None:
            await try_enqueue_project_github_resolve_by_id(
                factory=self,
                session=self._session,
                logger=self._logger,
                project_id=project.id,
            )

        context = KeeperSyncContext(
            org_store=self.create_org_store(),
            project_store=self.create_project_store(),
            project_service=self.create_project_service(),
            edition_store=self.create_edition_store(),
            build_store=self.create_build_store(),
            state_store=self.create_keeper_sync_state_store(),
        )
        # The proactive lifecycle evaluator needs all three GitHub-aware
        # deps. Missing GitHub-App secrets or an unconfigured HTTP client
        # disables the proactive pass — sync_project then falls through
        # to the existing per-edition path; the regular lifecycle_eval
        # / git_ref_audit crons still catch any deletable editions on
        # their own schedule.
        tombstone_service = self.create_keeper_sync_tombstone_service()
        binding_resolver: ProjectGitHubBindingResolver | None
        ref_set_fetcher: GitHubRefSetFetcher | None
        try:
            binding_resolver = self.create_project_github_binding_resolver()
        except (GitHubAppNotConfiguredError, RuntimeError):
            binding_resolver = None
        try:
            ref_set_fetcher = self.create_github_ref_set_fetcher()
        except RuntimeError:
            ref_set_fetcher = None
        return KeeperSyncService(
            session=self._session,
            context=context,
            ltd_client=ltd_client,
            copy_callable=copy_callable,
            manifest_callable=manifest_callable,
            logger=self._logger,
            tombstone_service=tombstone_service,
            binding_resolver=binding_resolver,
            ref_set_fetcher=ref_set_fetcher,
            lock_service=self.create_lock_service(),
            copy_retry_delay_seconds=self._keeper_sync_copy_retry_delay_seconds,
            on_build_copied=on_build_copied,
            draft_retirer=self.create_duplicate_draft_retirer(),
            on_project_created=on_project_created,
        )


class HandlerFactory(Factory):
    """Factory for request handlers with arq queue and user info."""

    def __init__(
        self,
        *,
        session: AsyncSession,
        logger: structlog.stdlib.BoundLogger,
        arq_queue: ArqQueue,
        user_info_store: UserInfoStore,
        credential_encryptor: CredentialEncryptor | None = None,
        superadmin_usernames: list[str] | None = None,
        discovery: DiscoveryClient | None = None,
        http_client: httpx2.AsyncClient | None = None,
        github_app_id: int | None = None,
        github_app_private_key: SecretStr | None = None,
        github_webhook_secret: SecretStr | None = None,
        github_app_html_url: str | None = None,
        github_app_validated: bool = True,
        default_queue_name: str,
        aiobotocore_session: AioSession | None = None,
    ) -> None:
        super().__init__(
            session=session,
            logger=logger,
            credential_encryptor=credential_encryptor,
            superadmin_usernames=superadmin_usernames,
            arq_queue=arq_queue,
            discovery=discovery,
            http_client=http_client,
            github_app_id=github_app_id,
            github_app_private_key=github_app_private_key,
            github_webhook_secret=github_webhook_secret,
            github_app_validated=github_app_validated,
            default_queue_name=default_queue_name,
            aiobotocore_session=aiobotocore_session,
        )
        self._user_info_store = user_info_store
        self._github_app_html_url = github_app_html_url

    def get_user_info_store(self) -> UserInfoStore:
        """Get the UserInfoStore instance."""
        return self._user_info_store

    @property
    def github_app_html_url(self) -> str | None:
        """The GitHub App's public install-page URL, or ``None``.

        Captured from the startup ``GET /app`` validation and threaded
        through
        :class:`docverse_server.dependencies.context.ContextDependency`.
        Handlers read it as ``context.factory.github_app_html_url`` to
        populate ``github.app_url`` on project responses. ``None`` when
        the GitHub App feature is unconfigured or its credentials failed
        startup validation.
        """
        return self._github_app_html_url
