"""Test fixtures for the Docverse client tests."""

from __future__ import annotations

from collections.abc import Iterator

import pytest
import pytest_httpx2  # noqa: F401  (registers respx's "httpcore2" mocker)
import respx


@pytest.fixture(autouse=True)
def _refuse_unmocked_requests() -> Iterator[None]:
    """Fail any request a test has not mocked instead of sending it.

    The client uses HTTPX2, which respx does not support natively yet.
    pytest-httpx2 adds a respx mocker named ``httpcore2`` that patches
    the transport under HTTPX2, and every router in these tests has to
    ask for it with ``respx.mock(using="httpcore2")``. A plain
    ``respx.mock()`` patches the transport under the original HTTPX
    instead, which the client no longer uses, so its routes would never
    match and the request would go to the real network.

    Two empty routers close that gap for the whole suite. The one on
    httpcore2 refuses a client request that no router of the test's own
    matches, and the one on httpcore refuses a request from a leftover
    ``httpx`` client. respx tries every router on a transport before it
    gives up, so a test's own ``respx.mock(using="httpcore2")`` routes
    answer as usual.

    respx itself still speaks HTTPX, so a route's ``return_value`` stays
    an ``httpx.Response``.
    """
    with (
        respx.mock(using="httpcore", assert_all_called=False),
        respx.mock(using="httpcore2", assert_all_called=False),
    ):
        yield
