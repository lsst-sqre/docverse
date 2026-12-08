"""S3-compatible object store implementation using aiobotocore."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from contextlib import nullcontext
from time import monotonic
from types import TracebackType
from typing import IO, Self

import httpx2
import structlog
from aiobotocore.client import AioBaseClient
from aiobotocore.session import AioSession, ClientCreatorContext, get_session
from botocore.config import Config

from .._http_retry import (
    DEFAULT_BASE_BACKOFF_SECONDS,
    DEFAULT_MAX_ATTEMPTS,
    MAX_BACKOFF_SECONDS,
    RETRYABLE_TRANSPORT_ERRORS,
    retry_request,
)
from ._exceptions import ObjectStoreError
from ._protocol import ObjectEntry, require_nonblank_prefix

__all__ = ["S3ObjectStore"]

#: Lifetime of a presigned upload signature. Every attempt mints a fresh
#: one, so this only has to outlive a single PUT rather than the whole
#: retry sequence.
_UPLOAD_URL_EXPIRES_SECONDS = 900

#: Keys carried by one ``DeleteObjects`` request. This is the API's own
#: hard limit — S3 rejects a larger batch outright, and R2 implements
#: the same bound — so it is a fact about the protocol rather than a
#: tunable, and a prefix delete simply issues as many requests as the
#: listing needs.
_DELETE_BATCH_SIZE = 1000

#: Bytes read off a ``GetObject`` body per write by
#: ``download_object_to_file``. Large enough that a ~100 MB staging
#: tarball is a hundred writes rather than aiobotocore's default 1 KiB
#: chunks, small enough to be noise next to the worker's memory limit.
_DOWNLOAD_CHUNK_BYTES = 1024 * 1024


class S3ObjectStore:
    """Object store backed by an S3-compatible service.

    Works with AWS S3, Cloudflare R2, MinIO, and other S3-compatible
    services.

    Use as an async context manager to manage the underlying client
    session, or call ``open`` / ``close`` explicitly.

    Parameters
    ----------
    endpoint_url
        S3-compatible endpoint URL, or ``None`` to use the default
        AWS endpoint.
    bucket
        Bucket name.
    access_key_id
        AWS access key ID (or equivalent).
    secret_access_key
        AWS secret access key (or equivalent).
    region
        AWS region name (optional for non-AWS services).
    logger
        Bound logger for contextual logging.
    http_client
        Shared HTTP client. When set, ``upload_object`` PUTs to a
        presigned URL over this client instead of going through
        aiobotocore.
    max_attempts
        Attempts allowed for a presigned upload, including the first.
        Clamped to at least 1 so a misconfigured budget degrades to
        "upload once, no retries" rather than to a silent no-op.
    base_backoff_seconds
        Delay after a presigned upload's first failure; doubles each
        subsequent attempt.
    max_backoff_seconds
        Ceiling on any single wait between presigned upload attempts,
        including one the destination asks for via ``Retry-After``.
        Defaults to the shared, deliberately tight ceiling. The
        keeper-sync copy path raises it (with ``max_attempts``) from
        ``Config.keeper_sync_upload_max_backoff_seconds``, the way
        `~docverse_server.storage.ltd.LtdClient` raises its own: a build
        copy holds no database transaction or purge lock while it waits,
        so it can afford to outlast an R2 outage instead of failing
        inside it.
    upload_limiter
        Semaphore bounding how many presigned PUTs are in flight at
        once. Each attempt holds one slot for its PUT alone: signing the
        URL happens before the slot is taken, and the backoff between
        attempts happens after it is released, so a retrying object never
        idles a slot another upload could use. A worker process shares
        one semaphore, sized by
        ``Config.keeper_sync_upload_concurrency``, across every copier's
        store and every ``build_processing`` job's store so the whole
        process never opens more upload connections than that cap.
        ``None`` (the default) leaves uploads unbounded.
        Only the presigned path honours it; the aiobotocore fallback
        manages its own connection pool.
    session
        aiobotocore session the store opens its S3 client from. Every
        process that builds stores repeatedly passes its one
        process-lifetime session: a session parses botocore's S3 service
        model and endpoint ruleset on first use, so a session per store
        repeats that work, and the garbage it leaves, for every build
        copy (PRD #753). ``None`` (the default) creates a session for
        this store alone, which suits a store built once.
    """

    def __init__(
        self,
        *,
        endpoint_url: str | None,
        bucket: str,
        access_key_id: str,
        secret_access_key: str,
        region: str = "",
        logger: structlog.stdlib.BoundLogger,
        http_client: httpx2.AsyncClient | None = None,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        base_backoff_seconds: float = DEFAULT_BASE_BACKOFF_SECONDS,
        max_backoff_seconds: float = MAX_BACKOFF_SECONDS,
        upload_limiter: asyncio.Semaphore | None = None,
        session: AioSession | None = None,
    ) -> None:
        self._endpoint_url = endpoint_url
        self._bucket = bucket
        self._access_key_id = access_key_id
        self._secret_access_key = secret_access_key
        self._region = region
        self._logger = logger
        self._http_client = http_client
        # Clamped here as well as inside ``retry_request`` so the stored
        # value is the one actually spent, and the exhausted-transport
        # log below can report it without re-deriving the policy.
        self._max_attempts = max(1, max_attempts)
        self._base_backoff_seconds = base_backoff_seconds
        self._max_backoff_seconds = max_backoff_seconds
        self._upload_limiter = upload_limiter
        self._session: AioSession = (
            session if session is not None else get_session()
        )
        self._client_cm: ClientCreatorContext | None = None
        self._client: AioBaseClient | None = None

    async def __aenter__(self) -> Self:
        """Open the S3 client session."""
        await self.open()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Close the S3 client session."""
        await self.close()

    async def open(self) -> None:
        """Create the underlying S3 client."""
        self._client_cm = self._session.create_client(
            "s3",
            endpoint_url=self._endpoint_url or None,
            aws_access_key_id=self._access_key_id,
            aws_secret_access_key=self._secret_access_key,
            region_name=self._region or None,
            config=Config(
                signature_version="s3v4",
                request_checksum_calculation="when_required",
                response_checksum_validation="when_required",
            ),
        )
        self._client = await self._client_cm.__aenter__()

    async def close(self) -> None:
        """Close the underlying S3 client."""
        if self._client_cm is not None:
            await self._client_cm.__aexit__(None, None, None)
            self._client_cm = None
            self._client = None

    def _get_client(self) -> AioBaseClient:
        if self._client is None:
            msg = "S3ObjectStore is not open; use as async context manager"
            raise RuntimeError(msg)
        return self._client

    async def generate_presigned_upload_url(
        self, *, key: str, content_type: str, expires_in: int = 3600
    ) -> str:
        """Generate a pre-signed URL for uploading an object."""
        client = self._get_client()
        url: str = await client.generate_presigned_url(
            "put_object",
            Params={
                "Bucket": self._bucket,
                "Key": key,
                "ContentType": content_type,
            },
            ExpiresIn=expires_in,
        )
        return url

    async def generate_presigned_download_url(
        self, *, key: str, expires_in: int = 3600
    ) -> str:
        """Generate a pre-signed URL for downloading an object."""
        client = self._get_client()
        url: str = await client.generate_presigned_url(
            "get_object",
            Params={
                "Bucket": self._bucket,
                "Key": key,
            },
            ExpiresIn=expires_in,
        )
        return url

    async def download_object(self, *, key: str) -> bytes:
        """Download an object from S3."""
        client = self._get_client()
        response = await client.get_object(Bucket=self._bucket, Key=key)
        async with response["Body"] as stream:
            data: bytes = await stream.read()
        return data

    async def download_object_to_file(
        self, *, key: str, fileobj: IO[bytes]
    ) -> int:
        """Stream an object from S3 into ``fileobj``.

        Copies the body :data:`_DOWNLOAD_CHUNK_BYTES` at a time, so the
        store holds one chunk of it, never the whole object. Retries are
        botocore's, which cover the ``GetObject`` request but not a body
        that fails partway. That raises with ``fileobj`` holding the part
        already written, so a caller that retries must truncate the file,
        or open a fresh one, before downloading again.
        """
        client = self._get_client()
        response = await client.get_object(Bucket=self._bucket, Key=key)
        written = 0
        async with response["Body"] as stream:
            async for chunk in stream.iter_chunks(_DOWNLOAD_CHUNK_BYTES):
                fileobj.write(chunk)
                written += len(chunk)
        return written

    async def delete_object(self, *, key: str) -> None:
        """Delete an object from S3."""
        client = self._get_client()
        await client.delete_object(Bucket=self._bucket, Key=key)

    async def delete_prefix(self, *, prefix: str) -> int:
        """Delete every object under ``prefix``, in bulk batches.

        Pages ``list_objects_v2`` and feeds the keys into
        ``DeleteObjects`` requests of at most
        :data:`_DELETE_BATCH_SIZE`. Batches are filled from the key
        stream rather than flushed per page, because the store does not
        choose the page size and an undersized batch is a wasted round
        trip: a build tree of a few thousand small files is the common
        case, and one-request-per-key would be thousands.

        Retries are botocore's: this path goes through the aiobotocore
        client, whose standard retry mode already covers the transient
        5xx and throttling responses, exactly as it does for
        :meth:`list_objects` and :meth:`delete_object`. The
        ``_http_retry`` helper this module also uses is HTTPX2-specific
        and drives the presigned PUT path — the one request this store
        issues outside aiobotocore — so it has nothing to wrap here.

        Returns
        -------
        int
            Number of objects deleted, which is every key the listing
            found: a batch that reports any per-key failure raises
            instead of counting.

        Raises
        ------
        ValueError
            If ``prefix`` is empty or contains only whitespace.
        ObjectStoreError
            If any batch's response carries an ``Errors`` entry. The
            raise abandons the remaining batches: the caller's whole
            reason for asking is to learn whether the subtree is gone,
            and it is not.
        """
        require_nonblank_prefix(prefix)
        client = self._get_client()
        paginator = client.get_paginator("list_objects_v2")
        deleted = 0
        batch: list[str] = []
        async for page in paginator.paginate(
            Bucket=self._bucket, Prefix=prefix
        ):
            for obj in page.get("Contents", []):
                batch.append(obj["Key"])
                if len(batch) == _DELETE_BATCH_SIZE:
                    await self._delete_batch(prefix=prefix, keys=batch)
                    deleted += len(batch)
                    batch = []
        if batch:
            await self._delete_batch(prefix=prefix, keys=batch)
            deleted += len(batch)
        return deleted

    async def _delete_batch(self, *, prefix: str, keys: Sequence[str]) -> None:
        """Delete one batch of keys, raising on any per-key failure.

        Runs in quiet mode, so a clean response says nothing at all and
        the caller counts the batch it sent. That is the honest count:
        S3 reports a key that was already gone as deleted, so "keys the
        listing found and the store did not object to" is the most any
        bulk delete can promise.

        Parameters
        ----------
        prefix
            Prefix being swept, carried only so a failure names it.
        keys
            At most :data:`_DELETE_BATCH_SIZE` keys to delete.

        Raises
        ------
        ObjectStoreError
            If the response carries an ``Errors`` entry.
        """
        client = self._get_client()
        response = await client.delete_objects(
            Bucket=self._bucket,
            Delete={
                "Objects": [{"Key": key} for key in keys],
                "Quiet": True,
            },
        )
        errors = response.get("Errors") or []
        if not errors:
            return
        raise ObjectStoreError(
            bucket=self._bucket,
            prefix=prefix,
            operation="DeleteObjects",
            failures=[
                f"{error.get('Key', '?')} ({error.get('Code', 'Unknown')})"
                for error in errors
            ],
        )

    async def list_objects(self, *, prefix: str) -> list[str]:
        """List objects with the given prefix."""
        client = self._get_client()
        keys: list[str] = []
        paginator = client.get_paginator("list_objects_v2")
        async for page in paginator.paginate(
            Bucket=self._bucket, Prefix=prefix
        ):
            keys.extend(obj["Key"] for obj in page.get("Contents", []))
        return keys

    async def list_object_entries(self, *, prefix: str) -> list[ObjectEntry]:
        """List objects with the given prefix, with their sizes.

        Reads ``Size`` off the same ``list_objects_v2`` pages
        :meth:`list_objects` pages through, so it issues no extra
        requests.
        """
        client = self._get_client()
        entries: list[ObjectEntry] = []
        paginator = client.get_paginator("list_objects_v2")
        async for page in paginator.paginate(
            Bucket=self._bucket, Prefix=prefix
        ):
            entries.extend(
                ObjectEntry(key=obj["Key"], size=obj["Size"])
                for obj in page.get("Contents", [])
            )
        return entries

    async def upload_object(
        self, *, key: str, data: bytes, content_type: str
    ) -> int:
        """Upload an object via presigned URL if http_client is available.

        Falls back to direct put_object when no http_client is set. The
        fallback needs no retry logic of its own: aiobotocore inherits
        botocore's standard retry mode.

        Returns
        -------
        int
            Attempts the presigned upload spent, counting the first. The
            fallback reports ``1``: botocore retries inside ``put_object``
            where this store cannot count them.
        """
        if self._http_client is not None:
            return await self._upload_via_presigned_url(
                http_client=self._http_client,
                key=key,
                data=data,
                content_type=content_type,
            )
        client = self._get_client()
        await client.put_object(
            Bucket=self._bucket,
            Key=key,
            Body=data,
            ContentType=content_type,
        )
        return 1

    async def _upload_via_presigned_url(
        self,
        *,
        http_client: httpx2.AsyncClient,
        key: str,
        data: bytes,
        content_type: str,
    ) -> int:
        """PUT an object to a presigned URL, retrying transient failures.

        Cloudflare R2 answers a bulk copy with occasional ``500``s and
        dropped connections, and this path — not the aiobotocore
        fallback — is the one production takes, so the retry lives here
        rather than in every caller. Retrying is safe because a PUT of
        the same key with the same bytes is idempotent.

        Returns
        -------
        int
            Attempts the upload spent before it landed, counting the
            first — `RetryOutcome.attempts
            <docverse_server.storage._http_retry.RetryOutcome.attempts>`.

        Raises
        ------
        httpx2.HTTPStatusError
            If the destination returns any non-2xx status that is not
            worth retrying (including a 3xx redirect, which this client
            does not follow), or keeps returning a retryable one until
            the attempt budget is exhausted.
        httpx2.TransportError
            If the transport keeps failing until the attempt budget is
            exhausted, or fails in a way a retry cannot fix.

        Notes
        -----
        Both "Presigned upload failed" lines report ``attempts`` and
        ``elapsed_seconds`` — how long the object was tried, backoff
        included — so the Sentry event for an outage says whether the
        budget or the outage was too short. The transport line logs the
        exception's ``repr`` because ``str(httpx2.ConnectTimeout())`` is
        the empty string.
        """
        logger = self._logger.bind(key=key)

        async def send() -> httpx2.Response:
            # Sign afresh on every attempt. The signature is only valid
            # for _UPLOAD_URL_EXPIRES_SECONDS, and a retry sequence that
            # honours a long Retry-After can outlive that window; signing
            # is a local HMAC, so re-minting costs nothing but rules out
            # ever replaying an expired URL.
            url = await self._generate_upload_url(key)
            # The slot covers the PUT alone. Signing above needs no
            # connection, and ``retry_request`` sleeps its backoff after
            # this returns or raises, so a retrying object never holds a
            # slot through its wait. Without a limiter the PUT runs
            # under a no-op context instead.
            async with self._upload_limiter or nullcontext():
                return await http_client.put(
                    url,
                    content=data,
                    headers={"Content-Type": content_type},
                )

        started = monotonic()
        try:
            outcome = await retry_request(
                send,
                operation="presigned upload",
                logger=logger,
                max_attempts=self._max_attempts,
                base_backoff_seconds=self._base_backoff_seconds,
                max_backoff_seconds=self._max_backoff_seconds,
            )
        except RETRYABLE_TRANSPORT_ERRORS as exc:
            logger.exception(
                "Presigned upload failed",
                error=repr(exc),
                error_type=type(exc).__name__,
                attempts=self._max_attempts,
                elapsed_seconds=monotonic() - started,
                retryable=True,
            )
            raise

        # Only a 2xx means the bytes landed. Anything else — a 3xx
        # region/endpoint redirect from S3 or R2 (this client does not
        # follow redirects, so the body went nowhere) as much as a 4xx or
        # 5xx — has to fail loudly rather than report a build as copied
        # when the object was never stored. ``raise_for_status`` raises
        # for every non-2xx, so only a landed object reaches the return.
        if not outcome.response.is_success:
            logger.error(
                "Presigned upload failed",
                status_code=outcome.response.status_code,
                response_body=outcome.response.text,
                attempts=outcome.attempts,
                elapsed_seconds=monotonic() - started,
                retryable=outcome.retryable,
            )
            outcome.response.raise_for_status()
        return outcome.attempts

    async def _generate_upload_url(self, key: str) -> str:
        """Mint a short-lived presigned PUT URL for ``key``."""
        client = self._get_client()
        url: str = await client.generate_presigned_url(
            "put_object",
            Params={"Bucket": self._bucket, "Key": key},
            ExpiresIn=_UPLOAD_URL_EXPIRES_SECONDS,
        )
        return url
