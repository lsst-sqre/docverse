"""Tests for the CloudflareKvEditionPublisher."""

from __future__ import annotations

import asyncio
import json

import httpx2
import pytest
import structlog
from structlog.testing import capture_logs

from docverse_server.config import Configuration
from docverse_server.domain.edition_pointer import EditionPointer
from docverse_server.storage._http_retry import MAX_BACKOFF_SECONDS
from docverse_server.storage.editionpublisher import (
    CLOUDFLARE_KV_HTTP_TIMEOUT,
    CloudflareKvEditionPublisher,
    CloudflareKvReadError,
)


def _make_publisher(
    handler: httpx2.MockTransport,
    *,
    account_id: str = "acct-123",
    namespace_id: str = "ns-456",
    api_token: str = "token-789",
    max_attempts: int = 4,
    base_backoff_seconds: float = 0.0,
) -> tuple[CloudflareKvEditionPublisher, httpx2.AsyncClient]:
    client = httpx2.AsyncClient(transport=handler)
    publisher = CloudflareKvEditionPublisher(
        account_id=account_id,
        namespace_id=namespace_id,
        api_token=api_token,
        http_client=client,
        logger=structlog.get_logger("test"),
        max_attempts=max_attempts,
        base_backoff_seconds=base_backoff_seconds,
    )
    return publisher, client


def _record_sleeps(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Replace ``asyncio.sleep`` with a recorder and return the log."""
    delays: list[float] = []

    async def _fake_sleep(delay: float) -> None:
        delays.append(delay)

    monkeypatch.setattr(asyncio, "sleep", _fake_sleep)
    return delays


@pytest.mark.asyncio
async def test_publish_issues_put_to_kv_endpoint() -> None:
    seen: dict[str, httpx2.Request] = {}

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen["request"] = request
        return httpx2.Response(200, json={"success": True})

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        await pub.publish(
            project_slug="myproject",
            edition_slug="main",
            build_public_id="ABC123",
            object_key_prefix="myproject/__builds/ABC123/",
            cache_profile="long",
        )

    request = seen["request"]
    assert request.method == "PUT"
    assert str(request.url) == (
        "https://api.cloudflare.com/client/v4"
        "/accounts/acct-123"
        "/storage/kv/namespaces/ns-456"
        "/values/myproject/main"
    )
    assert request.headers["Authorization"] == "Bearer token-789"
    assert json.loads(request.content) == {
        "build_id": "ABC123",
        "r2_prefix": "myproject/__builds/ABC123/",
        "cache_profile": "long",
    }


@pytest.mark.asyncio
async def test_publish_writes_short_cache_profile() -> None:
    seen: dict[str, httpx2.Request] = {}

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen["request"] = request
        return httpx2.Response(200, json={"success": True})

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        await pub.publish(
            project_slug="myproject",
            edition_slug="tickets-dm-1",
            build_public_id="ABC123",
            object_key_prefix="myproject/__builds/ABC123/",
            cache_profile="short",
        )

    assert json.loads(seen["request"].content) == {
        "build_id": "ABC123",
        "r2_prefix": "myproject/__builds/ABC123/",
        "cache_profile": "short",
    }


@pytest.mark.asyncio
async def test_publish_retries_429_then_succeeds() -> None:
    """A rate-limited pointer write is retried, not failed.

    The KV write is on the critical path of every publish and shares
    Cloudflare's API rate limits with the zone purge, so a single 429
    used to abandon an otherwise healthy publish.
    """
    statuses = [429, 429, 200]
    attempts: list[int] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        attempts.append(len(attempts) + 1)
        return httpx2.Response(
            statuses[len(attempts) - 1], json={"success": True}
        )

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        await pub.publish(
            project_slug="myproject",
            edition_slug="main",
            build_public_id="ABC123",
            object_key_prefix="myproject/__builds/ABC123/",
            cache_profile="long",
        )

    assert attempts == [1, 2, 3]


@pytest.mark.asyncio
async def test_publish_honours_retry_after(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cloudflare's own ``Retry-After`` sets the wait, up to the cap."""
    delays = _record_sleeps(monkeypatch)
    responses = [
        httpx2.Response(429, headers={"Retry-After": "4"}),
        httpx2.Response(200, json={"success": True}),
    ]

    def handler(request: httpx2.Request) -> httpx2.Response:
        return responses.pop(0)

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        await pub.publish(
            project_slug="myproject",
            edition_slug="main",
            build_public_id="ABC123",
            object_key_prefix="myproject/__builds/ABC123/",
            cache_profile="long",
        )

    assert delays == [4.0]


@pytest.mark.asyncio
async def test_publish_caps_long_retry_after(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The publisher keeps the tight shared ceiling on ``Retry-After``.

    The pointer write happens inside the publish job, which holds an
    open transaction and the CDN purge coalescer's per-hostname lock, so
    an obedient five-minute sleep would serialize a publish burst.
    """
    delays = _record_sleeps(monkeypatch)
    responses = [
        httpx2.Response(429, headers={"Retry-After": "300"}),
        httpx2.Response(200, json={"success": True}),
    ]

    def handler(request: httpx2.Request) -> httpx2.Response:
        return responses.pop(0)

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        await pub.publish(
            project_slug="myproject",
            edition_slug="main",
            build_public_id="ABC123",
            object_key_prefix="myproject/__builds/ABC123/",
            cache_profile="long",
        )

    assert delays == [MAX_BACKOFF_SECONDS]


@pytest.mark.asyncio
async def test_publish_exhausts_retries_on_persistent_5xx() -> None:
    """A never-clearing 5xx still fails the publish once the budget ends."""
    attempts: list[int] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        attempts.append(len(attempts) + 1)
        return httpx2.Response(503, json={"errors": ["boom"]})

    with capture_logs() as logs:
        publisher, client = _make_publisher(
            httpx2.MockTransport(handler), max_attempts=3
        )
        async with client, publisher as pub:
            with pytest.raises(httpx2.HTTPStatusError) as excinfo:
                await pub.publish(
                    project_slug="p",
                    edition_slug="e",
                    build_public_id="B",
                    object_key_prefix="p/__builds/B/",
                    cache_profile="long",
                )

    assert attempts == [1, 2, 3]
    assert excinfo.value.response.status_code == 503

    errors = [entry for entry in logs if entry["log_level"] == "error"]
    assert len(errors) == 1
    assert errors[0]["attempts"] == 3


@pytest.mark.asyncio
async def test_publish_does_not_retry_4xx() -> None:
    """A 404 namespace or a bad token fails on the first attempt."""
    attempts: list[int] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        attempts.append(len(attempts) + 1)
        return httpx2.Response(404, json={"errors": ["not found"]})

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        with pytest.raises(httpx2.HTTPStatusError):
            await pub.publish(
                project_slug="p",
                edition_slug="e",
                build_public_id="B",
                object_key_prefix="p/__builds/B/",
                cache_profile="long",
            )

    assert attempts == [1]


@pytest.mark.asyncio
async def test_publish_raises_on_4xx() -> None:
    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(404, json={"errors": ["not found"]})

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        with pytest.raises(httpx2.HTTPStatusError):
            await pub.publish(
                project_slug="p",
                edition_slug="e",
                build_public_id="B",
                object_key_prefix="p/__builds/B/",
                cache_profile="long",
            )


@pytest.mark.asyncio
async def test_publish_raises_on_5xx() -> None:
    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(500, json={"errors": ["boom"]})

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        with pytest.raises(httpx2.HTTPStatusError):
            await pub.publish(
                project_slug="p",
                edition_slug="e",
                build_public_id="B",
                object_key_prefix="p/__builds/B/",
                cache_profile="long",
            )


@pytest.mark.asyncio
async def test_publish_reports_redirect_response() -> None:
    """A 3xx publish failure reaches the log with its response context.

    The pointer write is not followed on this client, so a 302 from a
    proxy or a moved Cloudflare endpoint means the KV entry was never
    written. Gating the diagnostic on ``is_error`` (4xx/5xx only) left
    that failure with a bare ``HTTPStatusError`` and no status or body
    to triage from.
    """

    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(
            302,
            headers={"Location": "https://login.example.com/"},
            text="<html>login</html>",
        )

    with capture_logs() as logs:
        publisher, client = _make_publisher(httpx2.MockTransport(handler))
        async with client, publisher as pub:
            with pytest.raises(httpx2.HTTPStatusError):
                await pub.publish(
                    project_slug="p",
                    edition_slug="e",
                    build_public_id="B",
                    object_key_prefix="p/__builds/B/",
                    cache_profile="long",
                )

    errors = [
        entry
        for entry in logs
        if entry["event"] == "Cloudflare KV publish failed"
    ]
    assert len(errors) == 1
    assert errors[0]["status_code"] == 302
    assert errors[0]["response_body"] == "<html>login</html>"


@pytest.mark.asyncio
async def test_unpublish_issues_delete_to_kv_endpoint() -> None:
    seen: dict[str, httpx2.Request] = {}

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen["request"] = request
        return httpx2.Response(200, json={"success": True})

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        await pub.unpublish(
            project_slug="myproject",
            edition_slug="main",
        )

    request = seen["request"]
    assert request.method == "DELETE"
    assert str(request.url) == (
        "https://api.cloudflare.com/client/v4"
        "/accounts/acct-123"
        "/storage/kv/namespaces/ns-456"
        "/values/myproject/main"
    )
    assert request.headers["Authorization"] == "Bearer token-789"


@pytest.mark.asyncio
async def test_unpublish_treats_404_as_success() -> None:
    """A missing KV key must not raise — unpublish is idempotent."""
    call_count = {"n": 0}

    def handler(request: httpx2.Request) -> httpx2.Response:
        call_count["n"] += 1
        return httpx2.Response(404, json={"errors": ["not found"]})

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        # Should not raise.
        await pub.unpublish(project_slug="p", edition_slug="e")
    assert call_count["n"] == 1


@pytest.mark.asyncio
async def test_unpublish_reports_redirect_response() -> None:
    """A 3xx unpublish failure reaches the log with its response context.

    Only the 404 above is a successful no-op; a redirect means the
    delete never reached the namespace, so it has to be as loud as a
    5xx rather than an unexplained ``HTTPStatusError``.
    """

    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(
            307,
            headers={"Location": "https://login.example.com/"},
            text="<html>login</html>",
        )

    with capture_logs() as logs:
        publisher, client = _make_publisher(httpx2.MockTransport(handler))
        async with client, publisher as pub:
            with pytest.raises(httpx2.HTTPStatusError):
                await pub.unpublish(project_slug="p", edition_slug="e")

    errors = [
        entry
        for entry in logs
        if entry["event"] == "Cloudflare KV unpublish failed"
    ]
    assert len(errors) == 1
    assert errors[0]["status_code"] == 307
    assert errors[0]["response_body"] == "<html>login</html>"


@pytest.mark.asyncio
async def test_unpublish_raises_on_5xx() -> None:
    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(500, json={"errors": ["boom"]})

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        with pytest.raises(httpx2.HTTPStatusError):
            await pub.unpublish(project_slug="p", edition_slug="e")


@pytest.mark.asyncio
async def test_get_pointers_posts_bulk_get_and_decodes_values() -> None:
    """The read-back is one POST whose ``result.values`` are pointers."""
    seen: dict[str, httpx2.Request] = {}

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen["request"] = request
        return httpx2.Response(
            200,
            json={
                "success": True,
                "result": {
                    "values": {
                        "myproject/main": {
                            "build_id": "ABC123",
                            "r2_prefix": "myproject/__builds/ABC123/",
                            "cache_profile": "long",
                        }
                    }
                },
            },
        )

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        pointers = await pub.get_pointers(["myproject/main"])

    request = seen["request"]
    assert request.method == "POST"
    assert str(request.url) == (
        "https://api.cloudflare.com/client/v4"
        "/accounts/acct-123"
        "/storage/kv/namespaces/ns-456"
        "/bulk/get"
    )
    assert request.headers["Authorization"] == "Bearer token-789"
    assert json.loads(request.content) == {
        "keys": ["myproject/main"],
        "type": "json",
    }
    assert pointers == {
        "myproject/main": EditionPointer(
            build_public_id="ABC123",
            r2_prefix="myproject/__builds/ABC123/",
            cache_profile="long",
        )
    }


@pytest.mark.asyncio
async def test_get_pointers_chunks_at_cloudflares_limit() -> None:
    """250 keys become three POSTs of 100, 100, and 50.

    Cloudflare caps ``bulk/get`` at 100 keys, and an org with more
    editions than that is ordinary, so the read-back has to chunk rather
    than fail. The last chunk is the remainder, not a padded one.
    """
    chunk_sizes: list[int] = []
    keys = [f"myproject/e{index}" for index in range(250)]

    def handler(request: httpx2.Request) -> httpx2.Response:
        body = json.loads(request.content)
        chunk_sizes.append(len(body["keys"]))
        return httpx2.Response(
            200,
            json={
                "success": True,
                "result": {
                    "values": {
                        key: {
                            "build_id": "ABC123",
                            "r2_prefix": "myproject/__builds/ABC123/",
                            "cache_profile": "short",
                        }
                        for key in body["keys"]
                    }
                },
            },
        )

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        pointers = await pub.get_pointers(keys)

    assert chunk_sizes == [100, 100, 50]
    assert len(pointers) == 250
    assert set(pointers) == set(keys)


@pytest.mark.asyncio
async def test_get_pointers_maps_null_and_absent_keys_to_none() -> None:
    """Both ways Cloudflare says "nothing here" read the same.

    A key that has never been written is omitted from ``values``
    entirely; a key whose value is JSON ``null`` is present and null.
    The reconciler asks only whether a usable pointer is published, so
    the two collapse to ``None`` rather than to distinguishable states
    the caller would then have to re-collapse.
    """

    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(
            200,
            json={
                "success": True,
                "result": {"values": {"myproject/nulled": None}},
            },
        )

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        pointers = await pub.get_pointers(
            ["myproject/nulled", "myproject/absent"]
        )

    assert pointers == {"myproject/nulled": None, "myproject/absent": None}


@pytest.mark.parametrize(
    "value",
    [
        pytest.param("myproject/__builds/ABC123/", id="string"),
        pytest.param(42, id="number"),
        pytest.param(["ABC123"], id="list"),
        pytest.param(True, id="boolean"),
    ],
)
@pytest.mark.asyncio
async def test_get_pointers_reads_a_non_object_value_as_present(
    value: object,
) -> None:
    """A value that is not a JSON object is still a published key.

    Only an absent key and a JSON ``null`` mean "the edge serves nothing
    here". A hand edit, a legacy format, or a partial write can leave a
    key whose value this client cannot read as a pointer — but the key
    is there, and for a tombstoned edition deleting it is exactly the
    drift the unpublish leg exists for. Reading such a value as absent
    skipped that edition as ``tombstoned`` and left its key serving
    deleted content on every tick.
    """

    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(
            200,
            json={
                "success": True,
                "result": {"values": {"myproject/main": value}},
            },
        )

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        pointers = await pub.get_pointers(["myproject/main"])

    assert pointers == {
        "myproject/main": EditionPointer(
            build_public_id="", r2_prefix="", cache_profile=None
        )
    }


@pytest.mark.asyncio
async def test_get_pointers_reads_an_object_missing_every_field() -> None:
    """An object with no fields reads as the same fieldless pointer.

    The lenient field reads are what a non-object value falls through
    to, so this pins the case they were written for: an object that has
    lost its ``build_id`` and ``r2_prefix`` is present, unusable, and
    decoded exactly as a non-object value is. The two shapes are the
    same claim about the edge and must not drift apart.
    """

    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(
            200,
            json={
                "success": True,
                "result": {"values": {"myproject/main": {}}},
            },
        )

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        pointers = await pub.get_pointers(["myproject/main"])

    assert pointers == {
        "myproject/main": EditionPointer(
            build_public_id="", r2_prefix="", cache_profile=None
        )
    }


@pytest.mark.asyncio
async def test_get_pointers_reads_a_pointer_without_a_cache_profile() -> None:
    """A pointer written before the profile field is still a pointer."""

    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(
            200,
            json={
                "success": True,
                "result": {
                    "values": {
                        "myproject/main": {
                            "build_id": "ABC123",
                            "r2_prefix": "myproject/__builds/ABC123/",
                        }
                    }
                },
            },
        )

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        pointers = await pub.get_pointers(["myproject/main"])

    assert pointers == {
        "myproject/main": EditionPointer(
            build_public_id="ABC123",
            r2_prefix="myproject/__builds/ABC123/",
            cache_profile=None,
        )
    }


@pytest.mark.asyncio
async def test_get_pointers_issues_no_request_for_no_keys() -> None:
    """An org with nothing to read costs no Cloudflare rate-limit slot."""
    requests: list[httpx2.Request] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        requests.append(request)
        return httpx2.Response(200, json={"success": True})

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        pointers = await pub.get_pointers([])

    assert pointers == {}
    assert requests == []


@pytest.mark.asyncio
@pytest.mark.parametrize("first_status", [503, 520, 521, 522, 523, 524])
async def test_get_pointers_retries_5xx_then_succeeds(
    first_status: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The read-back shares the pointer write's backoff helper."""
    delays = _record_sleeps(monkeypatch)
    statuses = [first_status, 200]
    attempts: list[int] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        attempts.append(len(attempts) + 1)
        status = statuses[len(attempts) - 1]
        return httpx2.Response(
            status,
            json={
                "success": status == 200,
                "result": {
                    "values": {
                        "myproject/main": {
                            "build_id": "ABC123",
                            "r2_prefix": "myproject/__builds/ABC123/",
                            "cache_profile": "long",
                        }
                    }
                },
            },
        )

    publisher, client = _make_publisher(
        httpx2.MockTransport(handler), base_backoff_seconds=0.5
    )
    async with client, publisher as pub:
        pointers = await pub.get_pointers(["myproject/main"])

    assert attempts == [1, 2]
    assert delays == [0.5]
    assert pointers["myproject/main"] is not None


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [503, 520])
async def test_get_pointers_raises_on_persistent_5xx(status: int) -> None:
    """A failed read is never reported as an edge with no pointers.

    Returning a partial (or empty) view would tell the reconciler every
    edition had lost its pointer and re-drive a whole org's publishes
    over an HTTP outage, so the chunk's failure takes the read with it.
    """
    body = "<html>Origin error</html>"

    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(status, html=body)

    with capture_logs() as logs:
        publisher, client = _make_publisher(
            httpx2.MockTransport(handler), max_attempts=2
        )
        async with client, publisher as pub:
            with pytest.raises(httpx2.HTTPStatusError) as excinfo:
                await pub.get_pointers(["myproject/main"])

    assert excinfo.value.response.status_code == status
    errors = [entry for entry in logs if entry["log_level"] == "error"]
    assert len(errors) == 1
    assert errors[0]["attempts"] == 2
    assert errors[0]["retryable"] is True
    assert errors[0]["status_code"] == status
    assert errors[0]["response_body"] == body


@pytest.mark.asyncio
async def test_get_pointers_raises_when_result_lacks_values() -> None:
    """A 2xx whose ``result`` carries no ``values`` map is a failure.

    Reading the absent map as "no key is published" is the same lie a
    half-read view would tell: every ``published`` edition would come
    back as ``pointer_missing`` and the tick would re-drive the whole
    org's publishes, once every half hour, for as long as Cloudflare
    kept answering in that shape.
    """

    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(200, json={"success": True, "result": {}})

    with capture_logs() as logs:
        publisher, client = _make_publisher(httpx2.MockTransport(handler))
        async with client, publisher as pub:
            with pytest.raises(CloudflareKvReadError) as excinfo:
                await pub.get_pointers(["myproject/main", "myproject/v1"])

    assert excinfo.value.key_count == 2
    assert excinfo.value.missing_field == "result.values"
    assert "2 keys" in str(excinfo.value)
    assert "result.values" in str(excinfo.value)
    errors = [entry for entry in logs if entry["log_level"] == "error"]
    assert len(errors) == 1
    assert errors[0]["missing_field"] == "result.values"
    assert errors[0]["response_body"] == '{"success":true,"result":{}}'


@pytest.mark.asyncio
async def test_get_pointers_raises_when_values_is_not_an_object() -> None:
    """``result.values`` that is not a map cannot be read key by key."""

    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(
            200, json={"success": True, "result": {"values": []}}
        )

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        with pytest.raises(CloudflareKvReadError) as excinfo:
            await pub.get_pointers(["myproject/main"])

    assert excinfo.value.missing_field == "result.values"


@pytest.mark.asyncio
async def test_get_pointers_raises_when_body_is_not_an_object() -> None:
    """A 2xx body that is not a JSON object is malformed, not empty."""

    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(200, json=["not", "an", "object"])

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        with pytest.raises(CloudflareKvReadError) as excinfo:
            await pub.get_pointers(["myproject/main"])

    assert excinfo.value.missing_field == "body"


@pytest.mark.asyncio
async def test_get_pointers_raises_when_body_is_not_json() -> None:
    """An HTML error page served with a 2xx is a malformed body too.

    A proxy in front of Cloudflare can answer ``200 text/html``; letting
    the ``json()`` decode error escape would route the failure as an
    untyped ``ValueError`` with no namespace or key count attached.
    """

    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(200, text="<html>maintenance</html>")

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        with pytest.raises(CloudflareKvReadError) as excinfo:
            await pub.get_pointers(["myproject/main"])

    assert excinfo.value.missing_field == "body"


@pytest.mark.asyncio
async def test_get_pointers_malformed_body_reads_no_further_chunks() -> None:
    """The first malformed chunk takes the whole read with it."""
    requests: list[httpx2.Request] = []
    keys = [f"myproject/e{index}" for index in range(150)]

    def handler(request: httpx2.Request) -> httpx2.Response:
        requests.append(request)
        return httpx2.Response(200, json={"success": True})

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        with pytest.raises(CloudflareKvReadError) as excinfo:
            await pub.get_pointers(keys)

    assert len(requests) == 1
    assert excinfo.value.key_count == 100
    assert excinfo.value.missing_field == "result"


def test_kv_read_error_to_sentry_keeps_the_body_out_of_the_message() -> None:
    """The namespace and shape are tags; the body is context only.

    ``str(exc)`` is copied into the failing job's ``errors['message']``,
    becomes the Sentry issue title, and is what the Slack message
    renders — so the unbounded response body belongs in the context a
    triager opens, not in any of those three.
    """
    exc = CloudflareKvReadError(
        namespace_id="ns-456",
        key_count=100,
        missing_field="result.values",
        response_body='{"success": true, "result": {}}',
    )

    info = exc.to_sentry()

    assert info.tags == {
        "kv_namespace_id": "ns-456",
        "kv_key_count": "100",
        "kv_missing_field": "result.values",
    }
    assert info.contexts["cloudflare_kv_read"] == {
        "namespace_id": "ns-456",
        "key_count": 100,
        "missing_field": "result.values",
        "response_body": '{"success": true, "result": {}}',
    }
    assert '{"success": true' not in exc.message
    assert str(exc) == exc.message


def test_kv_read_error_truncates_a_large_body() -> None:
    """A megabyte of HTML does not ride into the Sentry envelope."""
    exc = CloudflareKvReadError(
        namespace_id="ns-456",
        key_count=1,
        missing_field="body",
        response_body="x" * (64 * 1024),
    )

    body = exc.to_sentry().contexts["cloudflare_kv_read"]["response_body"]

    assert body is not None
    assert len(body) < 64 * 1024


def _pointer_body(keys: list[str]) -> dict[str, object]:
    """Build a valid ``bulk/get`` body with one pointer per key."""
    return {
        "success": True,
        "result": {
            "values": {
                key: {
                    "build_id": "ABC123",
                    "r2_prefix": "myproject/__builds/ABC123/",
                    "cache_profile": "long",
                }
                for key in keys
            }
        },
    }


@pytest.mark.asyncio
async def test_publish_sends_with_the_kv_timeout() -> None:
    """The pointer write carries the KV timeout, not the client's.

    The publisher sends over whichever client it is handed, and that
    client's default (the worker's shared client, or safir's in the API
    process) is a flat 5 s. The override has to ride on the request
    itself for the publisher to behave the same in both processes.
    """
    seen: dict[str, dict[str, float | None]] = {}

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen["timeout"] = dict(request.extensions["timeout"])
        return httpx2.Response(200, json={"success": True})

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        await pub.publish(
            project_slug="myproject",
            edition_slug="main",
            build_public_id="ABC123",
            object_key_prefix="myproject/__builds/ABC123/",
            cache_profile="long",
        )

    assert seen["timeout"] == CLOUDFLARE_KV_HTTP_TIMEOUT.as_dict()
    assert seen["timeout"] != client.timeout.as_dict()


@pytest.mark.asyncio
async def test_unpublish_sends_with_the_kv_timeout() -> None:
    """The pointer delete carries the KV timeout too.

    Unpublish has no retry loop of its own, so in the API process's
    edition and project DELETE paths a single stalled answer would
    otherwise be the whole outcome.
    """
    seen: dict[str, dict[str, float | None]] = {}

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen["timeout"] = dict(request.extensions["timeout"])
        return httpx2.Response(200, json={"success": True})

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        await pub.unpublish(project_slug="myproject", edition_slug="main")

    assert seen["timeout"] == CLOUDFLARE_KV_HTTP_TIMEOUT.as_dict()
    assert seen["timeout"] != client.timeout.as_dict()


@pytest.mark.asyncio
async def test_get_pointers_sends_every_chunk_with_the_kv_timeout() -> None:
    """Every ``bulk/get`` chunk carries the KV timeout.

    ``bulk/get`` is the call that stalled on 2026-10-19 (#825), and it
    stalls per request regardless of key count, so each chunk of a
    multi-chunk read needs the override, not just the first.
    """
    timeouts: list[dict[str, float | None]] = []
    keys = [f"myproject/e{index}" for index in range(150)]

    def handler(request: httpx2.Request) -> httpx2.Response:
        timeouts.append(dict(request.extensions["timeout"]))
        body = json.loads(request.content)
        return httpx2.Response(200, json=_pointer_body(body["keys"]))

    publisher, client = _make_publisher(httpx2.MockTransport(handler))
    async with client, publisher as pub:
        pointers = await pub.get_pointers(keys)

    assert len(pointers) == 150
    assert len(timeouts) == 2
    for timeout in timeouts:
        assert timeout == CLOUDFLARE_KV_HTTP_TIMEOUT.as_dict()
        assert timeout != client.timeout.as_dict()


@pytest.mark.asyncio
async def test_get_pointers_retries_a_read_timeout_then_succeeds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A ``bulk/get`` that times out once is retried, then read.

    This is the exact shape of the 2026-10-19 incident log: the retry
    helper treats ``httpx2.ReadTimeout`` as a transient transport error,
    logs ``Retrying Cloudflare KV bulk read after transport error``,
    backs off, and sends the chunk again.
    """
    delays = _record_sleeps(monkeypatch)
    attempts: list[int] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        attempts.append(len(attempts) + 1)
        if len(attempts) == 1:
            raise httpx2.ReadTimeout("timed out", request=request)
        return httpx2.Response(200, json=_pointer_body(["myproject/main"]))

    with capture_logs() as logs:
        publisher, client = _make_publisher(httpx2.MockTransport(handler))
        async with client, publisher as pub:
            pointers = await pub.get_pointers(["myproject/main"])

    assert pointers == {
        "myproject/main": EditionPointer(
            build_public_id="ABC123",
            r2_prefix="myproject/__builds/ABC123/",
            cache_profile="long",
        )
    }
    assert attempts == [1, 2]
    assert len(delays) == 1
    retries = [
        entry
        for entry in logs
        if entry["event"]
        == "Retrying Cloudflare KV bulk read after transport error"
    ]
    assert len(retries) == 1
    assert retries[0]["error_type"] == "ReadTimeout"
    assert retries[0]["attempt"] == 1


def test_kv_timeout_outlasts_the_bulk_get_stall() -> None:
    """The KV timeout clears the ~5.4 s ``bulk/get`` stall with margin.

    On 2026-10-19 about half of all production ``bulk/get`` calls
    answered in ~5.4 s, just past the shared client's flat 5 s, so
    every attempt of the read-back's budget expired a few hundred
    milliseconds before the answer landed (#825). A future tidy-up
    that folds this back to the client default must fail here, and
    the all-attempts-time-out worst case must still fit one
    maintenance job.
    """
    timeout = CLOUDFLARE_KV_HTTP_TIMEOUT
    assert timeout.read is not None
    assert timeout.read >= 30.0
    for field in ("connect", "write", "pool"):
        assert getattr(timeout, field) is not None, field

    # Four attempts that each run the read timeout out, plus the
    # retry helper's 0.5 + 1 + 2 s backoff between them.
    worst_case = 4 * timeout.read + 0.5 + 1 + 2
    job_timeout = Configuration.model_fields[
        "maintenance_job_timeout_seconds"
    ].default
    assert worst_case < job_timeout
