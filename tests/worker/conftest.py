"""Shared fixtures and helpers for ``tests/worker``.

The ``make_worker_ctx`` helper here matches the dependency wiring
``docverse_server.worker.main.startup`` performs in production: it builds a
``WorkerFactoryBuilder`` capturing the supplied process-lifetime deps
(or sensible test defaults) and returns a ctx dict with the same shape
each worker function expects (``factory_builder`` plus the ``http_client``
and ``arq_queue`` entries that the production ``shutdown`` would close).
"""

from __future__ import annotations

import asyncio
from typing import Any

import httpx2
from aiobotocore.session import AioSession
from cryptography.fernet import Fernet
from pydantic import SecretStr
from rubin.repertoire import DiscoveryClient
from safir.arq import MockArqQueue

from docverse_server.config import Configuration
from docverse_server.metrics.events import DocverseEvents
from docverse_server.services.credential_encryptor import CredentialEncryptor
from docverse_server.storage.ltd import LtdS3Source
from docverse_server.storage.objectstore import ObjectStoreCache
from docverse_server.worker.main import WorkerFactoryBuilder
from tests.support.database import ddl_database_url_for
from tests.support.xdist import verify_worker_isolation

__all__ = ["make_worker_ctx"]


_config = Configuration()
"""A second configuration, built the way ``worker.main.startup`` builds it.

Like the application's own singleton this snapshots the environment as it
is imported, so it too depends on ``tests/conftest.py`` having run the
pytest-xdist shim first -- pytest loads the root conftest before this one.
The check below fails collection rather than letting this module quietly
reintroduce the base database an xdist worker was moved off.
"""

verify_worker_isolation(
    database_url=_config.database_url,
    ddl_database_url=ddl_database_url_for(_config.database_url),
)


def make_worker_ctx(
    *,
    http_client: httpx2.AsyncClient,
    copy_http_client: httpx2.AsyncClient | None = None,
    arq_queue: MockArqQueue | None = None,
    job_id: str | None = None,
    encryptor: CredentialEncryptor | None = None,
    discovery: DiscoveryClient | None = None,
    github_app_id: int | None = None,
    github_app_private_key: SecretStr | None = None,
    github_webhook_secret: SecretStr | None = None,
    events: DocverseEvents | None = None,
    cdn_purge_enabled: bool = False,
    keeper_sync_upload_limiter: asyncio.Semaphore | None = None,
    ltd_s3_source: LtdS3Source | None = None,
    aiobotocore_session: AioSession | None = None,
    objectstore_cache: ObjectStoreCache | None = None,
) -> dict[str, Any]:
    """Build a worker ctx dict that mirrors ``worker.main.startup``.

    Defaults are filled in for every dep so individual tests only need
    to override the ones that drive their assertion (e.g.,
    ``arq_queue=mock_arq`` to read enqueued jobs back, or the GitHub-App
    secrets when exercising ``dashboard_sync``). Pass ``events`` (an
    initialized :class:`~docverse.metrics.events.DocverseEvents`) when a
    test asserts on published metrics; production's ``_startup`` always
    sets ``ctx["events"]``, but tests that do not care about metrics may
    leave it unset and the emitting worker simply skips publication.
    ``cdn_purge_enabled`` defaults to off like
    ``Configuration.cdn_purge_enabled``; tests that exercise the CDN
    purge path pass ``True``. ``ltd_s3_source`` and
    ``aiobotocore_session`` are the process-lifetime S3 resources
    ``_startup`` creates; tests that leave them out get per-job
    factories whose copiers and stores create their own, as directly
    constructed factories do. ``objectstore_cache`` is the same: given,
    it is recorded in ctx for ``shutdown`` and every per-job factory
    borrows org store clients from it; left out, each store opens and
    closes a client of its own. ``copy_http_client`` and
    ``keeper_sync_upload_limiter`` are the build-content upload transport
    ``_startup`` creates: given, the client is recorded in ctx for
    ``shutdown`` and every per-job factory's copier destinations and
    build-upload stores PUT over it under that limiter; left out, those
    stores PUT over ``http_client`` under a fresh limiter sized by
    ``keeper_sync_upload_concurrency``.
    """
    if encryptor is None:
        encryptor = CredentialEncryptor(
            current_key=Fernet.generate_key().decode()
        )
    if discovery is None:
        discovery = DiscoveryClient(http_client)
    if arq_queue is None:
        arq_queue = MockArqQueue(default_queue_name=_config.arq_queue_name)
    if keeper_sync_upload_limiter is None:
        keeper_sync_upload_limiter = asyncio.Semaphore(
            _config.keeper_sync_upload_concurrency
        )
    builder = WorkerFactoryBuilder(
        encryptor=encryptor,
        http_client=http_client,
        copy_http_client=copy_http_client,
        arq_queue=arq_queue,
        discovery=discovery,
        github_app_id=github_app_id,
        github_app_private_key=github_app_private_key,
        github_webhook_secret=github_webhook_secret,
        cdn_purge_enabled=cdn_purge_enabled,
        default_queue_name=_config.arq_queue_name,
        keeper_sync_copy_concurrency=_config.keeper_sync_copy_concurrency,
        keeper_sync_upload_max_attempts=_config.keeper_sync_upload_max_attempts,
        keeper_sync_upload_max_backoff_seconds=(
            _config.keeper_sync_upload_max_backoff_seconds
        ),
        keeper_sync_copy_retry_delay_seconds=(
            _config.keeper_sync_copy_retry_delay_seconds
        ),
        keeper_sync_upload_limiter=keeper_sync_upload_limiter,
        ltd_s3_source=ltd_s3_source,
        aiobotocore_session=aiobotocore_session,
        objectstore_cache=objectstore_cache,
    )
    ctx: dict[str, Any] = {
        "factory_builder": builder,
        "http_client": http_client,
        "arq_queue": arq_queue,
    }
    if copy_http_client is not None:
        ctx["copy_http_client"] = copy_http_client
    if objectstore_cache is not None:
        ctx["objectstore_cache"] = objectstore_cache
    if job_id is not None:
        ctx["job_id"] = job_id
    if events is not None:
        ctx["events"] = events
    return ctx
