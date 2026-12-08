"""Tests for ``BuildContentCopier``.

Drives the copier with an in-memory fake LTD source and the in-tree
``MockObjectStore`` so concurrency, ordering, and replay-after-failure
can be asserted without S3 or R2.
"""

from __future__ import annotations

import asyncio
import hashlib
import traceback

import httpx2
import pytest
import structlog
from botocore.exceptions import ClientError
from structlog.testing import capture_logs

from docverse_server.domain.content_hash import EMPTY_MANIFEST_HASH
from docverse_server.services.keeper_sync.copier import (
    BuildContentCopier,
    CopyTally,
)
from docverse_server.storage.ltd import (
    LtdSourceAccessDeniedError,
    LtdSourceProtocol,
)
from docverse_server.storage.objectstore import MockObjectStore
from tests.support.objectstore import ScriptedUploadStore


class _FakeSource(LtdSourceProtocol):
    """In-memory LTD source for copier tests.

    Every key handed to ``download_object`` is appended to
    ``downloaded``, so a test can assert that a key was never fetched.
    """

    def __init__(
        self,
        objects: dict[str, bytes],
        *,
        download_delay: float = 0.0,
        fail_once_for: set[str] | None = None,
    ) -> None:
        self._objects = objects
        self._download_delay = download_delay
        self._failed: set[str] = set()
        self._fail_once_for = fail_once_for or set()
        self.downloaded: list[str] = []

    async def list_keys(self, *, prefix: str) -> list[str]:
        return [k for k in self._objects if k.startswith(prefix)]

    async def download_object(self, *, key: str) -> bytes:
        self.downloaded.append(key)
        if key in self._fail_once_for and key not in self._failed:
            self._failed.add(key)
            msg = f"Simulated transient download error for {key}"
            raise RuntimeError(msg)
        if self._download_delay:
            await asyncio.sleep(self._download_delay)
        return self._objects[key]


class _TaskCountingSource(LtdSourceProtocol):
    """Source that records the peak live-task count during a download.

    ``len(asyncio.all_tasks())`` is sampled inside ``download_object``,
    which is the only point at which the copier's fan-out is guaranteed
    to be fully spun up. The recorded peak is compared against a
    baseline captured before the copy starts, so the assertion measures
    only the tasks the copier itself created.
    """

    def __init__(self, keys: list[str]) -> None:
        self._keys = keys
        self.peak_tasks = 0

    async def list_keys(self, *, prefix: str) -> list[str]:
        return list(self._keys)

    async def download_object(self, *, key: str) -> bytes:
        self.peak_tasks = max(self.peak_tasks, len(asyncio.all_tasks()))
        # Yield so a fan-out that spawned one task per key has every one
        # of them alive and countable at the same time.
        await asyncio.sleep(0)
        return b"x"


def _logger() -> structlog.stdlib.BoundLogger:
    logger: structlog.stdlib.BoundLogger = structlog.get_logger("test")
    return logger


def _expected_manifest_hash(entries: list[tuple[str, bytes]]) -> str:
    """Mirror the production hash function for the assertion."""
    hasher = hashlib.sha256()
    for relative, data in sorted(entries, key=lambda e: e[0]):
        digest = hashlib.sha256(data).hexdigest()
        hasher.update(f"{relative}\t{digest}\n".encode())
    return f"sha256:{hasher.hexdigest()}"


@pytest.mark.asyncio
async def test_copy_writes_keys_under_dest_prefix() -> None:
    source_objects = {
        "pipelines/builds/42/index.html": b"<html>1</html>",
        "pipelines/builds/42/assets/app.css": b"body{}",
    }
    source = _FakeSource(source_objects)
    dest = MockObjectStore()
    copier = BuildContentCopier(
        source=source, destination=dest, logger=_logger()
    )

    result = await copier.copy_build(
        source_prefix="pipelines/builds/42/",
        dest_prefix="pipelines/__builds/AAAA/",
    )

    assert result.object_count == 2
    assert result.total_size_bytes == sum(
        len(v) for v in source_objects.values()
    )
    assert "pipelines/__builds/AAAA/index.html" in dest.objects
    assert "pipelines/__builds/AAAA/assets/app.css" in dest.objects
    assert dest.objects["pipelines/__builds/AAAA/index.html"].data == (
        b"<html>1</html>"
    )


@pytest.mark.asyncio
async def test_manifest_hash_is_deterministic_across_runs() -> None:
    objects = {
        "src/builds/1/a.html": b"A",
        "src/builds/1/b/c.css": b"BC",
    }
    expected = _expected_manifest_hash(
        [
            ("a.html", b"A"),
            ("b/c.css", b"BC"),
        ]
    )

    first = await BuildContentCopier(
        source=_FakeSource(objects),
        destination=MockObjectStore(),
        logger=_logger(),
    ).copy_build(source_prefix="src/builds/1/", dest_prefix="dst/")
    second = await BuildContentCopier(
        source=_FakeSource(objects),
        destination=MockObjectStore(),
        logger=_logger(),
    ).copy_build(source_prefix="src/builds/1/", dest_prefix="dst/")

    assert first.content_hash == second.content_hash == expected


@pytest.mark.asyncio
async def test_manifest_hash_independent_of_dest_prefix() -> None:
    """Hash is over relative key + content, so the dest is irrelevant."""
    objects = {"src/builds/1/a.html": b"A"}
    a = await BuildContentCopier(
        source=_FakeSource(objects),
        destination=MockObjectStore(),
        logger=_logger(),
    ).copy_build(source_prefix="src/builds/1/", dest_prefix="dst-x/")
    b = await BuildContentCopier(
        source=_FakeSource(objects),
        destination=MockObjectStore(),
        logger=_logger(),
    ).copy_build(source_prefix="src/builds/1/", dest_prefix="dst-y/")
    assert a.content_hash == b.content_hash


@pytest.mark.asyncio
async def test_replay_after_partial_failure_succeeds() -> None:
    """A flaky source recovers cleanly on replay (idempotent destination)."""
    objects = {
        "src/builds/1/a.html": b"A",
        "src/builds/1/b.html": b"B",
    }
    source = _FakeSource(objects, fail_once_for={"src/builds/1/b.html"})
    dest = MockObjectStore()
    copier = BuildContentCopier(
        source=source, destination=dest, logger=_logger()
    )

    with pytest.raises(RuntimeError, match="Simulated transient"):
        await copier.copy_build(
            source_prefix="src/builds/1/", dest_prefix="dst/"
        )
    # Replay: the previously-failing key now succeeds.
    result = await copier.copy_build(
        source_prefix="src/builds/1/", dest_prefix="dst/"
    )
    assert result.object_count == 2
    assert result.content_hash == _expected_manifest_hash(
        [("a.html", b"A"), ("b.html", b"B")]
    )
    assert dest.objects["dst/a.html"].data == b"A"
    assert dest.objects["dst/b.html"].data == b"B"


@pytest.mark.asyncio
async def test_empty_source_prefix_produces_empty_manifest_hash() -> None:
    source = _FakeSource({})
    result = await BuildContentCopier(
        source=source, destination=MockObjectStore(), logger=_logger()
    ).copy_build(source_prefix="src/builds/1/", dest_prefix="dst/")
    assert result.object_count == 0
    assert result.total_size_bytes == 0
    assert result.content_hash == (f"sha256:{hashlib.sha256(b'').hexdigest()}")


@pytest.mark.asyncio
async def test_relative_key_with_dotdot_segment_raises() -> None:
    """A source key whose relative path contains ``..`` must be rejected."""
    objects = {
        "src/builds/1/ok.html": b"OK",
        "src/builds/1/../escape.html": b"BAD",
    }
    dest = MockObjectStore()
    copier = BuildContentCopier(
        source=_FakeSource(objects),
        destination=dest,
        logger=_logger(),
    )

    with pytest.raises(RuntimeError, match=r"\.\."):
        await copier.copy_build(
            source_prefix="src/builds/1/", dest_prefix="dst/"
        )

    # The malicious key never reached the destination.
    assert "dst/../escape.html" not in dest.objects
    assert "../escape.html" not in dest.objects


@pytest.mark.asyncio
async def test_large_prefix_bounds_live_tasks() -> None:
    """Fan-out is bounded by ``max_concurrent``, not by the key count.

    The pre-worker-pool implementation built one coroutine per key and
    handed the whole batch to ``asyncio.gather``, so a prefix with
    thousands of keys allocated thousands of pending tasks (and, on
    failure, thousands of orphaned buffers) before any download ran.
    """
    key_count = 2000
    max_concurrent = 4
    source = _TaskCountingSource([f"src/1/k{i:05d}" for i in range(key_count)])
    baseline_tasks = len(asyncio.all_tasks())

    result = await BuildContentCopier(
        source=source,
        destination=MockObjectStore(),
        logger=_logger(),
        max_concurrent=max_concurrent,
    ).copy_build(source_prefix="src/1/", dest_prefix="dst/")

    assert result.object_count == key_count
    assert source.peak_tasks <= baseline_tasks + max_concurrent


@pytest.mark.asyncio
async def test_manifest_hash_bounds_live_tasks() -> None:
    """``compute_manifest_hash`` bounds its fan-out the same way."""
    key_count = 2000
    max_concurrent = 4
    source = _TaskCountingSource([f"src/1/k{i:05d}" for i in range(key_count)])
    baseline_tasks = len(asyncio.all_tasks())

    await BuildContentCopier(
        source=source,
        destination=MockObjectStore(),
        logger=_logger(),
        max_concurrent=max_concurrent,
    ).compute_manifest_hash(source_prefix="src/1/")

    assert source.peak_tasks <= baseline_tasks + max_concurrent


@pytest.mark.asyncio
async def test_manifest_hash_bounds_concurrent_downloads() -> None:
    """``compute_manifest_hash`` holds at most ``max_concurrent`` bodies."""
    in_flight = 0
    peak = 0
    objects = {f"src/1/k{i}": b"x" for i in range(15)}

    class _Recorder(LtdSourceProtocol):
        async def list_keys(self, *, prefix: str) -> list[str]:
            return list(objects)

        async def download_object(self, *, key: str) -> bytes:
            nonlocal in_flight, peak
            in_flight += 1
            peak = max(peak, in_flight)
            await asyncio.sleep(0.01)
            in_flight -= 1
            return objects[key]

    await BuildContentCopier(
        source=_Recorder(),
        destination=MockObjectStore(),
        logger=_logger(),
        max_concurrent=4,
    ).compute_manifest_hash(source_prefix="src/1/")

    assert peak <= 4


@pytest.mark.asyncio
async def test_failing_key_stops_sibling_downloads() -> None:
    """A mid-iteration failure drains siblings instead of orphaning them.

    Under ``asyncio.gather`` (no ``return_exceptions``) the first error
    propagated to the caller while every sibling task kept running,
    kept downloading, and kept holding its buffer — the shape that
    OOM-killed the sync worker on projects whose oldest builds fail
    with ``AccessDenied`` on every pass. The load-bearing assertion is
    the last one: nothing starts after the copy has raised.
    """
    keys = [f"src/1/k{i:03d}" for i in range(200)]
    max_concurrent = 4
    started: list[str] = []
    completed: list[str] = []

    class _DenyingSource(LtdSourceProtocol):
        async def list_keys(self, *, prefix: str) -> list[str]:
            return list(keys)

        async def download_object(self, *, key: str) -> bytes:
            started.append(key)
            if key == "src/1/k005":
                msg = f"AccessDenied for {key}"
                raise RuntimeError(msg)
            await asyncio.sleep(0.05)
            completed.append(key)
            return b"x"

    copier = BuildContentCopier(
        source=_DenyingSource(),
        destination=MockObjectStore(),
        logger=_logger(),
        max_concurrent=max_concurrent,
    )

    with pytest.raises(RuntimeError, match="AccessDenied"):
        await copier.copy_build(source_prefix="src/1/", dest_prefix="dst/")

    # The pool only ever got a couple of generations of work in before
    # the failing key surfaced — nowhere near all 200 keys — and the
    # siblings that were mid-download when it failed were cancelled
    # rather than allowed to run to completion.
    started_at_failure = list(started)
    assert len(started_at_failure) <= 3 * max_concurrent
    assert len(completed) < len(started_at_failure)

    # No orphaned task survives the raise to pull further keys. This is
    # what ``gather`` got wrong: it raised on the first failure and left
    # every sibling running, so each failed build leaked a whole fan-out.
    await asyncio.sleep(0.2)
    assert started == started_at_failure


@pytest.mark.asyncio
async def test_pool_never_drops_keys_for_a_degenerate_bound() -> None:
    """A bound below 1, or above the key count, still copies every key."""
    objects = {f"src/1/k{i}": b"x" for i in range(5)}
    for max_concurrent in (0, 1, 500):
        dest = MockObjectStore()
        result = await BuildContentCopier(
            source=_FakeSource(objects),
            destination=dest,
            logger=_logger(),
            max_concurrent=max_concurrent,
        ).copy_build(source_prefix="src/1/", dest_prefix="dst/")
        assert result.object_count == len(objects)
        assert len(dest.objects) == len(objects)


@pytest.mark.asyncio
async def test_manifest_hash_matches_copy_build_hash() -> None:
    """Both entry points agree on the manifest hash for one prefix."""
    objects = {
        "src/builds/1/a.html": b"A",
        "src/builds/1/b/c.css": b"BC",
        "src/builds/1/d.js": b"DDD",
    }
    copied = await BuildContentCopier(
        source=_FakeSource(objects),
        destination=MockObjectStore(),
        logger=_logger(),
    ).copy_build(source_prefix="src/builds/1/", dest_prefix="dst/")
    hashed = await BuildContentCopier(
        source=_FakeSource(objects),
        destination=MockObjectStore(),
        logger=_logger(),
    ).compute_manifest_hash(source_prefix="src/builds/1/")

    assert copied.content_hash == hashed


@pytest.mark.asyncio
async def test_concurrency_observed_peak_does_not_exceed_limit() -> None:
    """Observe the peak via a custom source that records concurrency."""
    in_flight = 0
    peak = 0
    cond = asyncio.Lock()

    objects = {f"src/1/k{i}": b"x" for i in range(15)}

    class _Recorder(LtdSourceProtocol):
        async def list_keys(self, *, prefix: str) -> list[str]:
            return list(objects.keys())

        async def download_object(self, *, key: str) -> bytes:
            nonlocal in_flight, peak
            async with cond:
                in_flight += 1
                peak = max(peak, in_flight)
            await asyncio.sleep(0.01)
            async with cond:
                in_flight -= 1
            return objects[key]

    await BuildContentCopier(
        source=_Recorder(),
        destination=MockObjectStore(),
        logger=_logger(),
        max_concurrent=4,
    ).copy_build(source_prefix="src/1/", dest_prefix="dst/")

    assert peak <= 4


class _ChainedDenialSource(LtdSourceProtocol):
    """Source whose downloads raise a botocore-chained Docverse denial.

    Mirrors ``LtdS3Source.download_object``, which raises
    ``LtdSourceAccessDeniedError`` ``from`` the underlying botocore
    ``ClientError`` — the chain that carries the S3 error code and HTTP
    status into Sentry and ``queue_jobs.errors``.
    """

    def __init__(self) -> None:
        self.client_error = ClientError(
            {
                "Error": {"Code": "AccessDenied", "Message": "boom"},
                "ResponseMetadata": {"HTTPStatusCode": 403},
            },
            "GetObject",
        )

    async def list_keys(self, *, prefix: str) -> list[str]:
        return [f"{prefix}index.html"]

    async def download_object(self, *, key: str) -> bytes:
        try:
            raise self.client_error
        except ClientError as exc:
            raise LtdSourceAccessDeniedError(
                bucket="lsst-the-docs", key=key, operation="GetObject"
            ) from exc


@pytest.mark.asyncio
async def test_leaf_error_keeps_its_cause_through_the_pool() -> None:
    """The re-raised leaf keeps the ``__cause__`` its raiser gave it.

    ``raise leaf from None`` clobbers the leaf's own chain, so Sentry and
    ``queue_jobs.errors`` saw only the Docverse wrapper with no S3 error
    code or HTTP status underneath it.
    """
    source = _ChainedDenialSource()
    copier = BuildContentCopier(
        source=source, destination=MockObjectStore(), logger=_logger()
    )

    with pytest.raises(LtdSourceAccessDeniedError) as excinfo:
        await copier.copy_build(source_prefix="src/1/", dest_prefix="dst/")

    assert excinfo.value.__cause__ is source.client_error


@pytest.mark.asyncio
async def test_leaf_error_renders_its_cause_not_the_group() -> None:
    """The rendered chain shows the S3 fault, not the TaskGroup wrapper.

    This is the shape Sentry and ``queue_jobs.errors`` store: the
    botocore cause has to survive, and the pool's ``ExceptionGroup``
    must not be tacked on as noise.
    """
    copier = BuildContentCopier(
        source=_ChainedDenialSource(),
        destination=MockObjectStore(),
        logger=_logger(),
    )

    with pytest.raises(LtdSourceAccessDeniedError) as excinfo:
        await copier.copy_build(source_prefix="src/1/", dest_prefix="dst/")

    rendered = "".join(traceback.format_exception(excinfo.value))
    assert "ClientError" in rendered
    assert "AccessDenied" in rendered
    assert "direct cause" in rendered
    assert "unhandled errors in a TaskGroup" not in rendered
    assert "During handling of the above exception" not in rendered


@pytest.mark.asyncio
async def test_uncaused_leaf_error_does_not_render_the_group() -> None:
    """A leaf with no cause of its own still sheds the group context.

    Without an explicit ``__suppress_context__``, a bare ``raise leaf``
    inside the ``except BaseExceptionGroup`` block would install the
    group as ``__context__`` and render it under "During handling of the
    above exception" — the noise the old ``from None`` suppressed.
    """

    class _FailingSource(LtdSourceProtocol):
        async def list_keys(self, *, prefix: str) -> list[str]:
            return [f"{prefix}index.html"]

        async def download_object(self, *, key: str) -> bytes:
            msg = f"Simulated download failure for {key}"
            raise RuntimeError(msg)

    copier = BuildContentCopier(
        source=_FailingSource(),
        destination=MockObjectStore(),
        logger=_logger(),
    )

    with pytest.raises(RuntimeError) as excinfo:
        await copier.copy_build(source_prefix="src/1/", dest_prefix="dst/")

    rendered = "".join(traceback.format_exception(excinfo.value))
    assert "Simulated download failure" in rendered
    assert "unhandled errors in a TaskGroup" not in rendered
    assert "During handling of the above exception" not in rendered


# LTD's uploader writes a zero-byte object for every directory in a
# build ("directory markers"): the prefix itself plus one per
# subdirectory. They carry no content Docverse serves, and a client
# tarball of the same tree cannot contain them at all — a directory and
# a file cannot share a name — so the copier has to drop them for the
# two producers to agree on a content identity (#576).
_MARKER_KEYS = {
    "src/builds/1/": b"",
    "src/builds/1/_static": b"",
    "src/builds/1/_static/css": b"",
}

_MARKER_ONLY_KEYS = {
    # A prefix whose content is gone but whose markers remain. Every key
    # here is recognizable as a marker on its own terms: the two
    # slash-terminated ones by shape, the slash-less one because another
    # listed key lives under it. A slash-less marker with *nothing*
    # under it is, by key alone, an ordinary empty file — but LTD only
    # writes a marker for a directory it uploaded files into, so that
    # listing does not occur in the wild.
    "src/builds/1/": b"",
    "src/builds/1/_static": b"",
    "src/builds/1/_static/css": b"",
    "src/builds/1/_static/css/": b"",
}

_MARKER_FREE_OBJECTS = {
    "src/builds/1/index.html": b"<html>1</html>",
    "src/builds/1/_static/app.js": b"console.log(1)",
    "src/builds/1/_static/css/site.css": b"body{}",
}


@pytest.mark.asyncio
async def test_directory_markers_do_not_change_the_manifest_hash() -> None:
    """A marker-bearing prefix hashes like the same prefix without them."""
    with_markers = await BuildContentCopier(
        source=_FakeSource({**_MARKER_FREE_OBJECTS, **_MARKER_KEYS}),
        destination=MockObjectStore(),
        logger=_logger(),
    ).compute_manifest_hash(source_prefix="src/builds/1/")
    without_markers = await BuildContentCopier(
        source=_FakeSource(dict(_MARKER_FREE_OBJECTS)),
        destination=MockObjectStore(),
        logger=_logger(),
    ).compute_manifest_hash(source_prefix="src/builds/1/")

    assert with_markers == without_markers
    assert with_markers == _expected_manifest_hash(
        [
            (key.removeprefix("src/builds/1/"), data)
            for key, data in _MARKER_FREE_OBJECTS.items()
        ]
    )


@pytest.mark.asyncio
async def test_directory_markers_are_not_copied_to_the_destination() -> None:
    """No marker lands in the destination, and neither do its counts."""
    dest = MockObjectStore()
    result = await BuildContentCopier(
        source=_FakeSource({**_MARKER_FREE_OBJECTS, **_MARKER_KEYS}),
        destination=dest,
        logger=_logger(),
    ).copy_build(source_prefix="src/builds/1/", dest_prefix="dst/")

    assert set(dest.objects) == {
        "dst/index.html",
        "dst/_static/app.js",
        "dst/_static/css/site.css",
    }
    assert result.object_count == len(_MARKER_FREE_OBJECTS)
    assert result.total_size_bytes == sum(
        len(v) for v in _MARKER_FREE_OBJECTS.values()
    )


@pytest.mark.asyncio
async def test_marker_bearing_copy_matches_marker_free_copy() -> None:
    """The copied content hash is unaffected by markers in the listing."""
    with_markers = await BuildContentCopier(
        source=_FakeSource({**_MARKER_FREE_OBJECTS, **_MARKER_KEYS}),
        destination=MockObjectStore(),
        logger=_logger(),
    ).copy_build(source_prefix="src/builds/1/", dest_prefix="dst/")
    without_markers = await BuildContentCopier(
        source=_FakeSource(dict(_MARKER_FREE_OBJECTS)),
        destination=MockObjectStore(),
        logger=_logger(),
    ).copy_build(source_prefix="src/builds/1/", dest_prefix="dst/")

    assert with_markers == without_markers


@pytest.mark.asyncio
async def test_manifest_hash_matches_copy_build_hash_with_markers() -> None:
    """Hash and copy filter identically, so ``source_mutated`` stays off."""
    objects = {**_MARKER_FREE_OBJECTS, **_MARKER_KEYS}
    copied = await BuildContentCopier(
        source=_FakeSource(dict(objects)),
        destination=MockObjectStore(),
        logger=_logger(),
    ).copy_build(source_prefix="src/builds/1/", dest_prefix="dst/")
    hashed = await BuildContentCopier(
        source=_FakeSource(dict(objects)),
        destination=MockObjectStore(),
        logger=_logger(),
    ).compute_manifest_hash(source_prefix="src/builds/1/")

    assert copied.content_hash == hashed


@pytest.mark.asyncio
async def test_marker_only_prefix_copies_as_an_empty_prefix() -> None:
    """A prefix holding only markers is indistinguishable from empty."""
    dest = MockObjectStore()
    result = await BuildContentCopier(
        source=_FakeSource(dict(_MARKER_ONLY_KEYS)),
        destination=dest,
        logger=_logger(),
    ).copy_build(source_prefix="src/builds/1/", dest_prefix="dst/")

    assert result.object_count == 0
    assert result.total_size_bytes == 0
    assert result.content_hash == EMPTY_MANIFEST_HASH
    assert dest.objects == {}


@pytest.mark.asyncio
async def test_marker_only_prefix_hashes_as_an_empty_prefix() -> None:
    """The hash path collapses a marker-only prefix the same way.

    Load-bearing for the #516 ``AccessDenied`` fallback: an edition
    prefix that holds nothing but markers now reads as "nothing
    recovered", so ``_resolve_build_source`` re-raises the denial
    instead of importing a zero-object build.
    """
    hashed = await BuildContentCopier(
        source=_FakeSource(dict(_MARKER_ONLY_KEYS)),
        destination=MockObjectStore(),
        logger=_logger(),
    ).compute_manifest_hash(source_prefix="src/builds/1/")

    assert hashed == EMPTY_MANIFEST_HASH


@pytest.mark.asyncio
async def test_copy_tallies_objects_that_landed_after_a_retry() -> None:
    """An upload that took more than one attempt counts as retried.

    The count reaches the caller through the tally it passed in, which
    is what the keeper-sync metrics event reads.
    """
    objects = {
        "src/1/index.html": b"<html></html>",
        "src/1/app.css": b"body{}",
        "src/1/app.js": b"x",
    }
    tally = CopyTally()

    result = await BuildContentCopier(
        source=_FakeSource(objects),
        destination=ScriptedUploadStore({"app.css": [2]}),
        logger=_logger(),
    ).copy_build(source_prefix="src/1/", dest_prefix="dst/", tally=tally)

    assert tally.retried_object_count == 1
    assert tally.exhausted_object_count == 0
    assert tally.object_count == result.object_count == 3
    assert tally.total_size_bytes == result.total_size_bytes
    assert tally.peak_concurrent_copies >= 1


@pytest.mark.asyncio
async def test_copy_tallies_an_upload_that_exhausted_its_budget() -> None:
    """An upload that outlasted its retry budget counts as exhausted.

    The copy still fails with that upload's own error — the build-level
    retry keys off it — but the tally survives the raise, so the failed
    copy's metrics event can say an object ran out of attempts.
    """
    timeout = httpx2.ConnectTimeout("")
    tally = CopyTally()
    copier = BuildContentCopier(
        source=_FakeSource({"src/1/index.html": b"<html></html>"}),
        destination=ScriptedUploadStore({"index.html": [timeout]}),
        logger=_logger(),
    )

    with pytest.raises(httpx2.ConnectTimeout) as excinfo:
        await copier.copy_build(
            source_prefix="src/1/", dest_prefix="dst/", tally=tally
        )

    assert excinfo.value is timeout
    assert tally.exhausted_object_count == 1
    assert tally.object_count == 0
    assert tally.peak_concurrent_copies == 1


@pytest.mark.asyncio
async def test_copy_does_not_count_a_refused_upload_as_exhausted() -> None:
    """A ``403`` fails on its first attempt whatever the budget.

    It says the credential is wrong, not that R2 is flaky, so it stays
    out of the transport-health count.
    """
    request = httpx2.Request("PUT", "https://r2.example/dst/index.html")
    forbidden = httpx2.HTTPStatusError(
        "403 Forbidden",
        request=request,
        response=httpx2.Response(403, request=request),
    )
    tally = CopyTally()
    copier = BuildContentCopier(
        source=_FakeSource({"src/1/index.html": b"<html></html>"}),
        destination=ScriptedUploadStore({"index.html": [forbidden]}),
        logger=_logger(),
    )

    with pytest.raises(httpx2.HTTPStatusError):
        await copier.copy_build(
            source_prefix="src/1/", dest_prefix="dst/", tally=tally
        )

    assert tally.exhausted_object_count == 0


@pytest.mark.asyncio
async def test_copied_build_content_log_reports_transport_counts() -> None:
    """The "Copied build content" line says how many uploads were retried.

    Both counts ride on the one info line every successful copy already
    writes, so a log search finds a flaky copy without the metrics
    stream.
    """
    objects = {"src/1/index.html": b"<html></html>", "src/1/app.css": b"x"}

    with capture_logs() as logs:
        await BuildContentCopier(
            source=_FakeSource(objects),
            destination=ScriptedUploadStore({"app.css": [3]}),
            logger=_logger(),
        ).copy_build(source_prefix="src/1/", dest_prefix="dst/")

    copied = [e for e in logs if e["event"] == "Copied build content"]
    assert len(copied) == 1
    assert copied[0]["retried_object_count"] == 1
    assert copied[0]["exhausted_object_count"] == 0


# Sphinx leaves its build caches next to the HTML, and LTD published
# them verbatim: ``.doctrees/`` pickles (tens of megabytes per build)
# and ``.buildinfo``. Every key whose path relative to the build prefix
# has an excluded segment — at the top level or inside a nested
# sub-site — is dropped before it is downloaded (PRD #853).
_EXCLUDED_OBJECTS = {
    "src/builds/1/.doctrees/environment.pickle": b"pickle" * 64,
    "src/builds/1/.doctrees/index.doctree": b"doctree",
    "src/builds/1/.buildinfo": b"# Sphinx build info",
    "src/builds/1/_static/sub/.doctrees/page.doctree": b"nested",
}


@pytest.mark.asyncio
async def test_excluded_keys_are_neither_downloaded_nor_copied() -> None:
    """The copy pass never fetches, stores, or counts an excluded key."""
    source = _FakeSource({**_MARKER_FREE_OBJECTS, **_EXCLUDED_OBJECTS})
    dest = MockObjectStore()

    result = await BuildContentCopier(
        source=source, destination=dest, logger=_logger()
    ).copy_build(source_prefix="src/builds/1/", dest_prefix="dst/")

    assert set(source.downloaded) == set(_MARKER_FREE_OBJECTS)
    assert set(dest.objects) == {
        "dst/index.html",
        "dst/_static/app.js",
        "dst/_static/css/site.css",
    }
    assert result.object_count == len(_MARKER_FREE_OBJECTS)
    assert result.total_size_bytes == sum(
        len(v) for v in _MARKER_FREE_OBJECTS.values()
    )
    assert result.content_hash == _expected_manifest_hash(
        [
            (key.removeprefix("src/builds/1/"), data)
            for key, data in _MARKER_FREE_OBJECTS.items()
        ]
    )


@pytest.mark.asyncio
async def test_excluded_keys_are_neither_downloaded_nor_hashed() -> None:
    """The hash pass skips excluded keys before downloading them.

    The hash equals the hash of the same tree with the excluded keys
    absent, so a keeper-synced build keeps converging with a client
    upload, whose tarball never carries them.
    """
    source = _FakeSource({**_MARKER_FREE_OBJECTS, **_EXCLUDED_OBJECTS})

    hashed = await BuildContentCopier(
        source=source, destination=MockObjectStore(), logger=_logger()
    ).compute_manifest_hash(source_prefix="src/builds/1/")

    assert set(source.downloaded) == set(_MARKER_FREE_OBJECTS)
    without_excluded = await BuildContentCopier(
        source=_FakeSource(dict(_MARKER_FREE_OBJECTS)),
        destination=MockObjectStore(),
        logger=_logger(),
    ).compute_manifest_hash(source_prefix="src/builds/1/")
    assert hashed == without_excluded


@pytest.mark.asyncio
async def test_excluded_only_prefix_copies_as_an_empty_prefix() -> None:
    """A prefix holding only caches (and their markers) copies nothing."""
    source = _FakeSource(
        {
            **_EXCLUDED_OBJECTS,
            "src/builds/1/": b"",
            "src/builds/1/.doctrees": b"",
        }
    )
    dest = MockObjectStore()

    result = await BuildContentCopier(
        source=source, destination=dest, logger=_logger()
    ).copy_build(source_prefix="src/builds/1/", dest_prefix="dst/")

    assert source.downloaded == []
    assert result.object_count == 0
    assert result.content_hash == EMPTY_MANIFEST_HASH
    assert dest.objects == {}


@pytest.mark.asyncio
async def test_excluded_only_prefix_hashes_as_an_empty_prefix() -> None:
    """The hash path collapses a cache-only prefix the same way.

    Load-bearing for the #516 ``AccessDenied`` fallback: an edition
    prefix holding nothing but ``.doctrees/`` reads as "nothing
    recovered", so the denial is re-raised rather than importing a
    zero-object build.
    """
    source = _FakeSource(dict(_EXCLUDED_OBJECTS))

    hashed = await BuildContentCopier(
        source=source, destination=MockObjectStore(), logger=_logger()
    ).compute_manifest_hash(source_prefix="src/builds/1/")

    assert hashed == EMPTY_MANIFEST_HASH
    assert source.downloaded == []


@pytest.mark.asyncio
async def test_copy_result_counts_the_excluded_keys() -> None:
    """The result says how many content keys the copy left behind.

    Only bytes the copy read can be counted, and an excluded key is never
    read (LTD's listing carries names, not sizes), so the count is of
    keys alone. The directory marker for an excluded directory is a
    marker, not a left-behind object, so it is not counted.
    """
    result = await BuildContentCopier(
        source=_FakeSource(
            {
                **_MARKER_FREE_OBJECTS,
                **_EXCLUDED_OBJECTS,
                "src/builds/1/.doctrees": b"",
            }
        ),
        destination=MockObjectStore(),
        logger=_logger(),
    ).copy_build(source_prefix="src/builds/1/", dest_prefix="dst/")

    assert result.excluded_object_count == len(_EXCLUDED_OBJECTS)


@pytest.mark.asyncio
async def test_copy_tallies_the_excluded_keys() -> None:
    """The tally carries the excluded count to the metrics event."""
    tally = CopyTally()
    assert tally.excluded_object_count is None

    await BuildContentCopier(
        source=_FakeSource({**_MARKER_FREE_OBJECTS, **_EXCLUDED_OBJECTS}),
        destination=MockObjectStore(),
        logger=_logger(),
    ).copy_build(
        source_prefix="src/builds/1/", dest_prefix="dst/", tally=tally
    )

    assert tally.excluded_object_count == len(_EXCLUDED_OBJECTS)


@pytest.mark.asyncio
async def test_failed_copy_still_tallies_the_excluded_keys() -> None:
    """The count is known once the source is listed, before any upload.

    So a copy that fails mid-pass still reports it, the way it reports
    the objects it stored before stopping.
    """
    tally = CopyTally()
    copier = BuildContentCopier(
        source=_FakeSource({**_MARKER_FREE_OBJECTS, **_EXCLUDED_OBJECTS}),
        destination=ScriptedUploadStore(
            {"index.html": [httpx2.ConnectTimeout("")]}
        ),
        logger=_logger(),
    )

    with pytest.raises(httpx2.ConnectTimeout):
        await copier.copy_build(
            source_prefix="src/builds/1/", dest_prefix="dst/", tally=tally
        )

    assert tally.excluded_object_count == len(_EXCLUDED_OBJECTS)


@pytest.mark.asyncio
async def test_copied_build_content_log_reports_excluded_keys() -> None:
    """The "Copied build content" line says how many keys were left out."""
    with capture_logs() as logs:
        await BuildContentCopier(
            source=_FakeSource({**_MARKER_FREE_OBJECTS, **_EXCLUDED_OBJECTS}),
            destination=MockObjectStore(),
            logger=_logger(),
        ).copy_build(source_prefix="src/builds/1/", dest_prefix="dst/")

    copied = [e for e in logs if e["event"] == "Copied build content"]
    assert len(copied) == 1
    assert copied[0]["excluded_object_count"] == len(_EXCLUDED_OBJECTS)


@pytest.mark.asyncio
async def test_empty_source_prefix_log_reports_excluded_keys() -> None:
    """A cache-only prefix says why it was empty."""
    with capture_logs() as logs:
        await BuildContentCopier(
            source=_FakeSource(dict(_EXCLUDED_OBJECTS)),
            destination=MockObjectStore(),
            logger=_logger(),
        ).copy_build(source_prefix="src/builds/1/", dest_prefix="dst/")

    empty = [
        e for e in logs if e["event"] == "Empty source prefix; nothing to copy"
    ]
    assert len(empty) == 1
    assert empty[0]["excluded_object_count"] == len(_EXCLUDED_OBJECTS)
