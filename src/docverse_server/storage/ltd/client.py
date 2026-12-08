"""HTTP client for the legacy LTD Keeper v1 API.

A thin async wrapper over an :class:`httpx2.AsyncClient` (in the worker,
the connection-capped LTD client from
``docverse_server.worker.main.create_ltd_http_client``; elsewhere, the
process's shared client) that translates the API's resource URLs into
typed Pydantic models, retries 429/5xx with bounded exponential
backoff (obeying a rate-limit ``Retry-After`` up to
:data:`_MAX_BACKOFF_SECONDS`, well past the tighter shared default),
and surfaces 404 as :class:`LtdNotFoundError` so callers can
distinguish "LTD doesn't have this any more" (soft-deletion path) from
"LTD is having a bad day" (transient retry path).
"""

from __future__ import annotations

import asyncio
from typing import Any, override

import httpx2
import structlog
from safir.slack.sentry import SentryEventInfo

from docverse_server.exceptions import DocverseSlackException

from .._http_retry import (
    DEFAULT_BASE_BACKOFF_SECONDS,
    DEFAULT_MAX_ATTEMPTS,
    retry_request,
)
from .models import LtdBuild, LtdEdition, LtdProduct, LtdProductsListing

__all__ = [
    "LtdClient",
    "LtdClientError",
    "LtdNotFoundError",
    "LtdProductsError",
]

#: Ceiling on any single wait between attempts, overriding the tighter
#: shared default in `docverse_server.storage._http_retry`.
#:
#: This client's calls are read-only GETs issued from sync jobs: they
#: hold no database transaction and no CDN purge coalescer lock, so a
#: long sleep blocks only the job doing it. That is what the shared
#: 10-second default protects against, and honouring it here was a
#: liability instead — LTD answers a rate-limited GET with the seconds
#: left in its window, so a ``Retry-After: 60`` clamped to 10 burned
#: the entire attempt budget inside the same window and failed the sync
#: job for every project in a tier tick, turning a self-healing
#: throttle into a fleet-wide outage. Five minutes is long enough to
#: outlast any window LTD actually asks for while still bounding a
#: pathological header value; the keeper-sync job's own arq ``timeout``
#: (``Config.keeper_sync_job_timeout_seconds``, an hour by default)
#: remains the outer bound on a job that keeps being throttled.
_MAX_BACKOFF_SECONDS = 300.0

#: Most edition GETs `LtdClient.list_editions_for_product` keeps in
#: flight at once.
#:
#: The legacy API has no bulk edition endpoint, so listing a product
#: costs one GET per edition. Following them one at a time made
#: ``pipelines`` (about 2,900 editions) a two-minute call, which pushed
#: the keeper-sync tier crons past arq's cron timeout. Eight in flight
#: cuts that close to eightfold while staying a polite load on a single
#: LTD Keeper deployment. Deliberately a constant rather than a
#: configuration setting: it bounds load on LTD, not on Docverse.
#: It bounds one call only; across a worker process, concurrent calls
#: share the connection cap of the worker's LTD client
#: (``docverse_server.worker.main.LTD_HTTP_MAX_CONNECTIONS``, #801).
_EDITION_FETCH_CONCURRENCY = 8

#: Cap on the response body bytes carried into Sentry events. LTD error
#: bodies can be arbitrarily large (HTML error pages, full JSON payloads);
#: 4 KiB is enough for the leading "what went wrong" snippet without
#: ballooning Sentry envelopes.
_MAX_BODY_BYTES = 4 * 1024


def _truncate_body(body: str | bytes | None) -> str | None:
    """Decode ``body`` if needed and cap it at :data:`_MAX_BODY_BYTES`.

    Truncation is done on the UTF-8 byte length so the cap is honoured
    even when the body contains multi-byte characters; any trailing
    partial code point is dropped via ``errors="ignore"`` so the
    resulting string is always well-formed.
    """
    if body is None:
        return None
    text = (
        body.decode("utf-8", errors="replace")
        if isinstance(body, bytes)
        else body
    )
    encoded = text.encode("utf-8")
    if len(encoded) <= _MAX_BODY_BYTES:
        return text
    return encoded[:_MAX_BODY_BYTES].decode("utf-8", errors="ignore")


class LtdClientError(DocverseSlackException):
    """Raised when an LTD Keeper API call cannot be satisfied.

    Carries the originating request URL, HTTP method, response status
    code (if a response came back at all), and a truncated response
    body so a Sentry triager can tell an LTD-side 5xx outage apart
    from a stale Docverse credential. The body is truncated to
    :data:`_MAX_BODY_BYTES` inside the constructor — callers pass the
    full body and the class enforces the cap.

    ``status_code`` and ``body`` default to ``None`` because the
    network-error raise sites in :meth:`LtdClient._get_json` have
    neither (the request never produced a response). ``to_sentry``
    omits the missing tag in that case rather than emitting a literal
    ``"None"`` string.
    """

    def __init__(
        self,
        *,
        url: str,
        method: str,
        status_code: int | None = None,
        body: str | bytes | None = None,
        message: str | None = None,
    ) -> None:
        if message is None:
            message = _format_ltd_error_message(
                url=url, method=method, status_code=status_code
            )
        super().__init__(message)
        self.url = url
        self.method = method
        self.status_code = status_code
        self.body = _truncate_body(body)

    @override
    def to_sentry(self) -> SentryEventInfo:
        info = super().to_sentry()
        if self.status_code is not None:
            info.tags["ltd_status_code"] = str(self.status_code)
        info.tags["ltd_method"] = self.method
        info.contexts["ltd_request"] = {
            "url": self.url,
            "method": self.method,
            "status_code": self.status_code,
            "body": self.body,
        }
        return info


def _format_ltd_error_message(
    *, url: str, method: str, status_code: int | None
) -> str:
    """Render a default message for :class:`LtdClientError`."""
    if status_code is not None:
        return f"LTD {method} {url} returned {status_code}"
    return f"LTD {method} {url} failed"


class LtdNotFoundError(LtdClientError):
    """Raised when an LTD resource returns 404.

    Distinct from :class:`LtdClientError` so the sync engine can map an
    LTD soft-deletion onto a Docverse soft-deletion without tripping
    the generic retry/error path. Inherits the constructor and the
    default ``to_sentry`` override from :class:`LtdClientError` — the
    404 status code already gets surfaced as ``ltd_status_code`` so no
    further override is needed.
    """


class LtdProductsError(LtdClientError):
    """Raised when the LTD product listing cannot be read as slugs.

    The single failure type
    :meth:`~docverse_server.storage.ltd.products_client.LtdProductsClient.list_product_slugs`
    raises, covering both halves of "we have no product list": the
    transport/status failures that never produced a body, and a 200
    whose body is not a usable listing (an HTML maintenance page, a
    JSON array where an object belongs, an entry that is not a product
    URL).

    Those second cases used to escape as ``json.JSONDecodeError`` /
    ``AttributeError`` from outside the :class:`LtdClientError`
    taxonomy every caller handles, which is what made the scope-preview
    endpoint answer a Docverse 500 where its contract promises a 502
    (issue #675). Folding them in here rather than at one call site
    fixes it for the worker's discovery and tier-cron fetches too.

    Inherits :class:`LtdClientError`'s constructor and ``to_sentry``
    override unchanged: ``status_code`` is LTD's status when a response
    came back at all (it is ``200`` for the malformed-body cases, which
    is exactly the surprise a triager needs to see) and ``None`` for a
    transport failure, and ``body`` carries the truncated response so
    the maintenance page is one click away.
    """


class LtdClient:
    """LTD Keeper v1 API client over a caller-owned ``httpx2.AsyncClient``."""

    def __init__(
        self,
        *,
        http_client: httpx2.AsyncClient,
        base_url: str,
        logger: structlog.stdlib.BoundLogger,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        base_backoff_seconds: float = DEFAULT_BASE_BACKOFF_SECONDS,
        max_backoff_seconds: float = _MAX_BACKOFF_SECONDS,
    ) -> None:
        self._http_client = http_client
        self._base_url = base_url.rstrip("/")
        self._logger = logger
        self._max_attempts = max_attempts
        self._base_backoff_seconds = base_backoff_seconds
        self._max_backoff_seconds = max_backoff_seconds

    async def list_products(self) -> LtdProductsListing:
        """Fetch ``GET /products/`` — the flat listing of product URLs."""
        payload = await self._get_json(self._url("/products/"))
        return LtdProductsListing.model_validate(payload)

    async def get_product(self, slug: str) -> LtdProduct:
        """Fetch ``GET /products/{slug}``."""
        payload = await self._get_json(self._url(f"/products/{slug}"))
        return LtdProduct.model_validate(payload)

    async def list_editions_for_product(
        self, product_slug: str
    ) -> list[LtdEdition]:
        """Fetch and follow ``GET /products/{slug}/editions/``.

        The legacy API returns ``{"editions": [<edition_url>, ...]}``;
        this helper follows each URL and validates the result so the
        caller gets a flat list of :class:`LtdEdition` models, in the
        URL list's order whatever order the GETs complete in.

        The edition GETs run concurrently, at most
        :data:`_EDITION_FETCH_CONCURRENCY` in flight at once, each
        through the same retrying :meth:`_get_json` path as every other
        call. The first one to fail cancels the rest, and its error is
        raised unchanged (an :class:`LtdNotFoundError` or
        :class:`LtdClientError`, never an exception group), as the
        one-at-a-time walk this replaces did.
        """
        edition_urls = await self.list_edition_urls_for_product(product_slug)
        semaphore = asyncio.Semaphore(_EDITION_FETCH_CONCURRENCY)

        async def _fetch(url: str) -> LtdEdition:
            async with semaphore:
                return await self.get_edition_by_url(url)

        tasks = [asyncio.create_task(_fetch(url)) for url in edition_urls]
        try:
            return await asyncio.gather(*tasks)
        except BaseException:
            # ``gather`` raises the first failure but leaves its siblings
            # running, so cancel them here, then wait for them to settle
            # so none outlives this call or logs an unretrieved
            # exception. The same teardown runs when this call itself is
            # cancelled (an arq job timeout or worker shutdown).
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise

    async def list_edition_urls_for_product(
        self, product_slug: str
    ) -> list[str]:
        """Fetch only the edition URL list for a product.

        The cheap variant of :meth:`list_editions_for_product`: one HTTP
        call returns every edition's resource URL, but this helper does
        not follow them. Each URL carries its edition's LTD id
        (:func:`~docverse_server.storage.ltd.models.parse_ltd_id`), so a
        caller that needs only ids should list URLs, not editions.
        ``keeper_sync_tier_main`` walks the URL list looking for the
        ``main`` edition without paying a round-trip per non-``main``
        edition along the way, and ``keeper_sync_tier_discovery`` and
        ``keeper_sync_tier_other`` decide from the ids alone.
        """
        payload = await self._get_json(
            self._url(f"/products/{product_slug}/editions/")
        )
        urls = payload.get("editions", [])
        return [url for url in urls if isinstance(url, str)]

    async def get_edition_by_url(self, url: str) -> LtdEdition:
        """Fetch an edition by its full ``self_url``."""
        payload = await self._get_json(url)
        return LtdEdition.model_validate(payload)

    async def get_edition(self, ltd_id: int) -> LtdEdition:
        """Fetch ``GET /editions/{ltd_id}``.

        For a caller that knows an edition's LTD id but not its URL,
        such as ``keeper_sync_tier_main`` checking the edition a pushed
        ref's ``keeper_sync_state`` row records.
        """
        return await self.get_edition_by_url(self._url(f"/editions/{ltd_id}"))

    async def get_build_by_url(self, url: str) -> LtdBuild:
        """Fetch a build by its full ``self_url``."""
        payload = await self._get_json(url)
        return LtdBuild.model_validate(payload)

    def _url(self, path: str) -> str:
        return f"{self._base_url}{path}"

    async def _get_json(self, url: str) -> dict[str, Any]:
        """Issue a GET with retries and return the parsed JSON body.

        Waits between attempts are bounded by this client's own generous
        ceiling rather than the shared default, so an LTD rate-limit
        window gets ridden out instead of being failed inside (see
        :data:`_MAX_BACKOFF_SECONDS`).

        Raises
        ------
        LtdNotFoundError
            On HTTP 404. Not retried.
        LtdClientError
            On any other non-2xx — including a 3xx redirect, which this
            client does not follow — either immediately if the status is
            not retryable or after the retry budget is exhausted, and on
            a transport failure. A transport failure a retry could fix
            is reported only once the budget is exhausted; one it could
            not (a malformed request, or a ``ltd_base_url`` whose scheme
            Docverse cannot speak) is reported from the first attempt,
            because every further attempt would fail identically.
        """
        try:
            outcome = await retry_request(
                lambda: self._http_client.get(url),
                operation="LTD GET",
                logger=self._logger.bind(ltd_url=url),
                max_attempts=self._max_attempts,
                base_backoff_seconds=self._base_backoff_seconds,
                max_backoff_seconds=self._max_backoff_seconds,
            )
        except httpx2.HTTPError as exc:
            raise LtdClientError(
                url=url,
                method="GET",
                message=f"LTD GET {url} failed: {exc}",
            ) from exc

        response = outcome.response
        if response.status_code == httpx2.codes.NOT_FOUND:
            raise LtdNotFoundError(
                url=url,
                method="GET",
                status_code=response.status_code,
                body=response.text,
                message=f"LTD resource {url} not found (404)",
            )

        if outcome.retryable:
            raise LtdClientError(
                url=url,
                method="GET",
                status_code=response.status_code,
                body=response.text,
                message=(
                    f"LTD GET {url} returned {response.status_code} "
                    f"after {outcome.attempts} attempts"
                ),
            )

        # Only a 2xx carries a JSON body worth parsing. A 3xx is not
        # followed on this client, so treating "not an error" as success
        # fed a redirect's HTML into ``response.json()`` and raised
        # ``JSONDecodeError`` from outside the ``LtdClientError``
        # taxonomy every caller handles.
        if not response.is_success:
            raise LtdClientError(
                url=url,
                method="GET",
                status_code=response.status_code,
                body=response.text,
                message=(
                    f"LTD GET {url} returned non-retryable status "
                    f"{response.status_code}"
                ),
            )

        payload: dict[str, Any] = response.json()
        return payload
