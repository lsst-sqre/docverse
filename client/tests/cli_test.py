"""Tests for the docverse upload CLI command."""

from __future__ import annotations

import inspect
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import patch

import httpx
import respx
from click.testing import CliRunner

from docverse._cli import main
from docverse._tar import Tarball, create_tarball
from docverse.models.queue_enums import JobStatus

BASE_URL = "https://docverse.example.com"
TOKEN = "test-token"
ORG = "testorg"
PROJECT = "testproj"

# Valid Crockford Base32 IDs with checksum
BUILD_ID = "000000000195"
JOB_ID = "000000000292"


def _build_response(**overrides: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "self_url": f"/orgs/{ORG}/projects/{PROJECT}/builds/{BUILD_ID}",
        "project_url": f"/orgs/{ORG}/projects/{PROJECT}",
        "id": BUILD_ID,
        "git_ref": "abc123",
        "alternate_name": None,
        "content_hash": "sha256:" + "a" * 64,
        "status": "pending",
        "upload_url": "https://storage.example.com/presigned-put",
        "job_url": None,
        "object_count": None,
        "total_size_bytes": None,
        "uploader": "ci-bot",
        "annotations": None,
        "date_created": datetime(2026, 1, 1, tzinfo=UTC).isoformat(),
        "date_uploaded": None,
        "date_completed": None,
    }
    data.update(overrides)
    return data


def _job_response(**overrides: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "self_url": f"/orgs/{ORG}/jobs/" + JOB_ID,
        "id": JOB_ID,
        "kind": "build_processing",
        "status": "completed",
        "phase": None,
        "progress": None,
        "errors": None,
        "date_created": datetime(2026, 1, 1, tzinfo=UTC).isoformat(),
        "date_started": None,
        "date_completed": None,
    }
    data.update(overrides)
    return data


def _setup_routes(
    router: respx.Router,
    *,
    build_overrides: dict[str, Any] | None = None,
    complete_overrides: dict[str, Any] | None = None,
    job_overrides: dict[str, Any] | None = None,
) -> None:
    """Set up standard respx routes for a full upload flow."""
    build_url = f"/orgs/{ORG}/projects/{PROJECT}/builds"
    build_self = f"/orgs/{ORG}/projects/{PROJECT}/builds/{BUILD_ID}"
    job_url = f"/orgs/{ORG}/jobs/" + JOB_ID

    router.post(build_url).mock(
        return_value=httpx.Response(
            201, json=_build_response(**(build_overrides or {}))
        )
    )
    router.put("https://storage.example.com/presigned-put").mock(
        return_value=httpx.Response(200)
    )
    complete_data = {
        "status": "uploaded",
        "job_url": job_url,
        **(complete_overrides or {}),
    }
    router.patch(build_self).mock(
        return_value=httpx.Response(200, json=_build_response(**complete_data))
    )
    if job_overrides is not None or complete_overrides is None:
        router.get(job_url).mock(
            return_value=httpx.Response(
                200, json=_job_response(**(job_overrides or {}))
            )
        )


def _split_stream_runner() -> CliRunner:
    """Make a runner that captures stderr apart from stdout.

    Click 8.2 always captures stderr separately and removed the
    ``mix_stderr`` argument, while older Click mixes stderr into stdout
    unless ``mix_stderr=False``, and its ``result.stderr`` raises
    ``ValueError`` otherwise. The client supports ``click>=8``, so pass
    the argument only where this Click accepts it. Read ``result.stdout``
    and ``result.stderr`` from such a run, not ``result.output``, which
    holds both streams on Click 8.2 and only stdout before it.
    """
    if "mix_stderr" not in inspect.signature(CliRunner).parameters:
        return CliRunner()
    kwargs: dict[str, Any] = {"mix_stderr": False}
    return CliRunner(**kwargs)


def _invoke(
    source_dir: Path,
    extra_args: list[str] | None = None,
    *,
    split_streams: bool = False,
) -> Any:
    """Invoke the upload command with standard options.

    With ``split_streams``, the run captures stderr apart from stdout on
    every supported Click (see :func:`_split_stream_runner`).
    """
    runner = _split_stream_runner() if split_streams else CliRunner()
    args = [
        "upload",
        "--org",
        ORG,
        "--project",
        PROJECT,
        "--git-ref",
        "abc123",
        "--dir",
        str(source_dir),
        "--token",
        TOKEN,
        "--base-url",
        BASE_URL,
    ]
    if extra_args:
        args.extend(extra_args)
    return runner.invoke(main, args, catch_exceptions=False)


def test_upload_success(tmp_path: Path) -> None:
    """Full happy path: exit 0, output contains completion message."""
    source = tmp_path / "docs"
    source.mkdir()
    (source / "index.html").write_text("<h1>Hello</h1>")

    with respx.mock(using="httpcore2") as router:
        _setup_routes(router, job_overrides={"status": "completed"})
        with patch("docverse._client.asyncio.sleep"):
            result = _invoke(source)

    assert result.exit_code == 0
    assert "Build processing complete" in result.output


def test_upload_warns_when_build_was_superseded(tmp_path: Path) -> None:
    """A stale-skipped job warns on stderr that nothing was published.

    The server completes a superseded build's job as ``completed`` with
    ``progress.stale_skipped``, so the job status alone reads as a
    publish. Supersession is a legitimate outcome of back-to-back pushes,
    so the command still exits 0.
    """
    source = tmp_path / "docs"
    source.mkdir()
    (source / "index.html").write_text("<h1>Hello</h1>")

    with respx.mock(using="httpcore2") as router:
        _setup_routes(
            router,
            job_overrides={
                "status": "completed",
                "phase": "complete",
                "progress": {
                    "message": (
                        "Stale build skipped; superseded by build id 42"
                    ),
                    "stale_skipped": True,
                    "latest_build_id": 42,
                },
            },
        )
        with patch("docverse._client.asyncio.sleep"):
            result = _invoke(source, split_streams=True)

    assert result.exit_code == 0
    assert "superseded by a newer build" in result.stderr
    assert "not published" in result.stderr
    assert "superseded by a newer build" not in result.stdout
    assert "Build processing complete" not in result.stdout
    assert "Build processing complete" not in result.stderr


def test_upload_published_build_prints_no_superseded_warning(
    tmp_path: Path,
) -> None:
    """A normally completed build job reports completion, not supersession."""
    source = tmp_path / "docs"
    source.mkdir()
    (source / "index.html").write_text("<h1>Hello</h1>")

    with respx.mock(using="httpcore2") as router:
        _setup_routes(
            router,
            job_overrides={
                "status": "completed",
                "phase": "complete",
                "progress": {
                    "message": "Build processing complete",
                    "object_count": 1,
                    "editions_updated": [{"slug": "__main"}],
                },
            },
        )
        with patch("docverse._client.asyncio.sleep"):
            result = _invoke(source, split_streams=True)

    assert result.exit_code == 0
    assert "Build processing complete" in result.stdout
    assert "superseded" not in result.stdout
    assert "superseded" not in result.stderr


def test_upload_cancelled(tmp_path: Path) -> None:
    """Job returns cancelled: exit code 2."""
    source = tmp_path / "docs"
    source.mkdir()
    (source / "index.html").write_text("<h1>Hello</h1>")

    with respx.mock(using="httpcore2") as router:
        _setup_routes(router, job_overrides={"status": JobStatus.cancelled})
        with patch("docverse._client.asyncio.sleep"):
            result = _invoke(source, split_streams=True)

    assert result.exit_code == 2
    assert "cancelled" in result.stderr
    assert "Build processing was cancelled" not in result.stdout


def test_upload_no_wait(tmp_path: Path) -> None:
    """With --no-wait: exit 0, no job polling."""
    source = tmp_path / "docs"
    source.mkdir()
    (source / "index.html").write_text("<h1>Hello</h1>")

    with respx.mock(assert_all_called=False, using="httpcore2") as router:
        _setup_routes(router)
        result = _invoke(source, extra_args=["--no-wait"])

    assert result.exit_code == 0
    assert "Upload complete" in result.output


def test_upload_completed_with_errors(tmp_path: Path) -> None:
    """Job returns completed_with_errors: exit code 2."""
    source = tmp_path / "docs"
    source.mkdir()
    (source / "index.html").write_text("<h1>Hello</h1>")

    with respx.mock(using="httpcore2") as router:
        _setup_routes(
            router,
            job_overrides={
                "status": JobStatus.completed_with_errors,
                "phase": "editions",
            },
        )
        with patch("docverse._client.asyncio.sleep"):
            runner = CliRunner()
            result = runner.invoke(
                main,
                [
                    "upload",
                    "--org",
                    ORG,
                    "--project",
                    PROJECT,
                    "--git-ref",
                    "abc123",
                    "--dir",
                    str(source),
                    "--token",
                    TOKEN,
                    "--base-url",
                    BASE_URL,
                ],
            )

    assert result.exit_code == 2


def test_upload_failed(tmp_path: Path) -> None:
    """Job returns failed: exit code 1 (ClickException)."""
    source = tmp_path / "docs"
    source.mkdir()
    (source / "index.html").write_text("<h1>Hello</h1>")

    with respx.mock(using="httpcore2") as router:
        _setup_routes(
            router,
            job_overrides={"status": "failed", "phase": "inventory"},
        )
        with patch("docverse._client.asyncio.sleep"):
            runner = CliRunner()
            result = runner.invoke(
                main,
                [
                    "upload",
                    "--org",
                    ORG,
                    "--project",
                    PROJECT,
                    "--git-ref",
                    "abc123",
                    "--dir",
                    str(source),
                    "--token",
                    TOKEN,
                    "--base-url",
                    BASE_URL,
                ],
            )

    assert result.exit_code == 1
    assert "failed" in result.output.lower()


def test_upload_with_annotations(tmp_path: Path) -> None:
    """--annotation KEY=VALUE flags are included in the build creation."""
    source = tmp_path / "docs"
    source.mkdir()
    (source / "index.html").write_text("<h1>Hello</h1>")

    with respx.mock(using="httpcore2") as router:
        build_url = f"/orgs/{ORG}/projects/{PROJECT}/builds"
        build_route = router.post(build_url).mock(
            return_value=httpx.Response(201, json=_build_response())
        )
        router.put("https://storage.example.com/presigned-put").mock(
            return_value=httpx.Response(200)
        )
        build_self = f"/orgs/{ORG}/projects/{PROJECT}/builds/{BUILD_ID}"
        job_url = f"/orgs/{ORG}/jobs/" + JOB_ID
        router.patch(build_self).mock(
            return_value=httpx.Response(
                200,
                json=_build_response(status="uploaded", job_url=job_url),
            )
        )
        router.get(job_url).mock(
            return_value=httpx.Response(
                200, json=_job_response(status="completed")
            )
        )
        with patch("docverse._client.asyncio.sleep"):
            result = _invoke(
                source,
                extra_args=[
                    "--no-auto-annotations",
                    "--annotation",
                    "commit_sha=abc123",
                    "--annotation",
                    "custom=value",
                ],
            )

    assert result.exit_code == 0
    # Verify the POST body included annotations
    request = build_route.calls[0].request
    body = json.loads(request.content)
    assert body["annotations"]["commit_sha"] == "abc123"
    assert body["annotations"]["custom"] == "value"


def test_upload_annotation_bad_format(tmp_path: Path) -> None:
    """--annotation without = raises an error."""
    source = tmp_path / "docs"
    source.mkdir()
    (source / "index.html").write_text("<h1>Hello</h1>")

    result = _invoke(source, extra_args=["--annotation", "bad-format"])
    assert result.exit_code != 0
    assert "KEY=VALUE" in result.output


def test_upload_no_auto_annotations(tmp_path: Path) -> None:
    """--no-auto-annotations suppresses CI auto-detection."""
    source = tmp_path / "docs"
    source.mkdir()
    (source / "index.html").write_text("<h1>Hello</h1>")

    with respx.mock(using="httpcore2") as router:
        build_url = f"/orgs/{ORG}/projects/{PROJECT}/builds"
        build_route = router.post(build_url).mock(
            return_value=httpx.Response(201, json=_build_response())
        )
        router.put("https://storage.example.com/presigned-put").mock(
            return_value=httpx.Response(200)
        )
        build_self = f"/orgs/{ORG}/projects/{PROJECT}/builds/{BUILD_ID}"
        job_url = f"/orgs/{ORG}/jobs/" + JOB_ID
        router.patch(build_self).mock(
            return_value=httpx.Response(
                200,
                json=_build_response(status="uploaded", job_url=job_url),
            )
        )
        router.get(job_url).mock(
            return_value=httpx.Response(
                200, json=_job_response(status="completed")
            )
        )
        with (
            patch.dict(
                "os.environ",
                {
                    "GITHUB_ACTIONS": "true",
                    "GITHUB_SHA": "envsha",
                    "GITHUB_REPOSITORY": "owner/repo",
                },
            ),
            patch("docverse._client.asyncio.sleep"),
        ):
            result = _invoke(source, extra_args=["--no-auto-annotations"])

    assert result.exit_code == 0
    request = build_route.calls[0].request
    body = json.loads(request.content)
    # With --no-auto-annotations and no manual annotations, no annotations
    assert "annotations" not in body or body["annotations"] is None


def test_upload_git_ref_detection(tmp_path: Path) -> None:
    """Without --git-ref, uses _detect_git_ref value."""
    source = tmp_path / "docs"
    source.mkdir()
    (source / "index.html").write_text("<h1>Hello</h1>")

    detected_sha = "deadbeef" * 5

    with respx.mock(using="httpcore2") as router:
        _setup_routes(router, job_overrides={"status": "completed"})

        with (
            patch(
                "docverse._cli._detect_git_ref",
                return_value=detected_sha,
            ),
            patch("docverse._client.asyncio.sleep"),
        ):
            runner = CliRunner()
            result = runner.invoke(
                main,
                [
                    "upload",
                    "--org",
                    ORG,
                    "--project",
                    PROJECT,
                    "--dir",
                    str(source),
                    "--token",
                    TOKEN,
                    "--base-url",
                    BASE_URL,
                ],
                catch_exceptions=False,
            )

    assert result.exit_code == 0
    # The detected SHA should appear in the output
    assert detected_sha in result.output


def test_upload_reports_excluded_paths(tmp_path: Path) -> None:
    """Excluded cache paths are left out and their count is reported."""
    source = tmp_path / "docs"
    source.mkdir()
    (source / "index.html").write_text("<h1>Hello</h1>")
    (source / ".doctrees").mkdir()
    (source / ".doctrees" / "environment.pickle").write_bytes(b"pickle")
    (source / ".buildinfo").write_text("# Sphinx build info version 1\n")

    with respx.mock(using="httpcore2") as router:
        _setup_routes(router, job_overrides={"status": "completed"})
        with patch("docverse._client.asyncio.sleep"):
            result = _invoke(source)

    assert result.exit_code == 0
    assert "Excluded 2 cache paths" in result.output


def test_upload_does_not_report_zero_excluded_paths(tmp_path: Path) -> None:
    """A tree without caches gets no exclusion message."""
    source = tmp_path / "docs"
    source.mkdir()
    (source / "index.html").write_text("<h1>Hello</h1>")

    with respx.mock(using="httpcore2") as router:
        _setup_routes(router, job_overrides={"status": "completed"})
        with patch("docverse._client.asyncio.sleep"):
            result = _invoke(source)

    assert result.exit_code == 0
    assert "Excluded" not in result.output


def test_upload_refuses_only_excluded_paths(tmp_path: Path) -> None:
    """A directory holding only cache paths is refused before any API call."""
    source = tmp_path / "docs"
    source.mkdir()
    (source / ".doctrees").mkdir()
    (source / ".doctrees" / "environment.pickle").write_bytes(b"pickle")

    with respx.mock(
        base_url=BASE_URL, assert_all_called=False, using="httpcore2"
    ) as router:
        build_route = router.post(f"/orgs/{ORG}/projects/{PROJECT}/builds")
        result = _invoke(source)

    assert result.exit_code != 0
    assert "Excluded 1 cache path" in result.output
    assert "Nothing to upload" in result.output
    assert not build_route.called
    assert len(router.calls) == 0


def test_upload_refuses_empty_directory(tmp_path: Path) -> None:
    """An empty directory is refused before any API call."""
    source = tmp_path / "docs"
    source.mkdir()

    with respx.mock(
        base_url=BASE_URL, assert_all_called=False, using="httpcore2"
    ) as router:
        result = _invoke(source)

    assert result.exit_code != 0
    assert "Nothing to upload" in result.output
    assert len(router.calls) == 0


def test_upload_refusal_deletes_tarball(tmp_path: Path) -> None:
    """The refused tarball does not leak as a temporary file."""
    source = tmp_path / "docs"
    source.mkdir()
    (source / ".buildinfo").write_text("# Sphinx build info version 1\n")

    created: list[Tarball] = []

    def _recording_create_tarball(source_dir: Path) -> Tarball:
        tarball = create_tarball(source_dir)
        created.append(tarball)
        return tarball

    with patch("docverse._cli.create_tarball", _recording_create_tarball):
        result = _invoke(source)

    assert result.exit_code != 0
    assert len(created) == 1
    assert not created[0].path.exists()
