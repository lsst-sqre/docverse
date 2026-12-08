"""Lifespan-level tests for the API service ``main.py``.

These exercise the integration of the GitHub App startup validator
(see :func:`docverse.storage.github.validate_github_app`) with the
real FastAPI lifespan. The validator itself is unit-tested in
``tests/storage/github/startup_test.py`` — this file confirms that the
lifespan calls it and that the resulting ``context_dependency`` state
makes the webhook endpoint behave correctly. Later tests confirm the
lifespan starts the opt-in memory sampler (PRD #753) only when
configured, and stops it on exit, and that it hands requests one
aiobotocore session per process.

Every test here runs the real lifespan itself, whose shutdown closes
process-global dependencies. They therefore take the ``own_app_lifespan``
fixture, which stops the suite's shared lifespan first so these startups
and shutdowns cannot hollow it out for the rest of the session.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, MutableMapping
from typing import Any

import pytest
import pytest_asyncio
from asgi_lifespan import LifespanManager
from httpx2 import ASGITransport, AsyncClient
from pydantic import SecretStr
from safir.arq import MockArqQueue
from safir.dependencies.arq import arq_dependency
from structlog.testing import capture_logs

from docverse_server.config import config
from docverse_server.dependencies.context import context_dependency
from docverse_server.main import app as docverse_app
from docverse_server.storage.user_info_store import StubUserInfoStore
from tests.support.botocore_sessions import record_aiobotocore_sessions
from tests.support.github_mock import GitHubMock


@pytest_asyncio.fixture(autouse=True)
async def _reset_context_dependency() -> AsyncGenerator[None]:
    """Snapshot and restore the GitHub-App-related singleton state.

    The ``context_dependency`` singleton survives between tests in this
    module because the lifespan ``aclose`` flips ``_initialized`` but
    leaves the secrets and ``_github_app_validated`` flag untouched.
    Without this guard, a passing-secrets test could pollute a later
    ``test_..._skips_validation_when_secrets_unset`` run.
    """
    saved_secrets = (
        context_dependency._github_app_id,
        context_dependency._github_app_private_key,
        context_dependency._github_webhook_secret,
    )
    saved_validated = context_dependency._github_app_validated
    try:
        yield
    finally:
        context_dependency.set_github_secrets(
            app_id=saved_secrets[0],
            private_key=saved_secrets[1],
            webhook_secret=saved_secrets[2],
        )
        context_dependency.set_github_app_validated(value=saved_validated)


def _patch_github_secrets(
    monkeypatch: pytest.MonkeyPatch,
    *,
    app_id: int,
    private_key: str,
    webhook_secret: str = "wh-secret",
) -> None:
    monkeypatch.setattr(config, "github_app_id", app_id)
    monkeypatch.setattr(
        config, "github_app_private_key", SecretStr(private_key)
    )
    monkeypatch.setattr(
        config, "github_webhook_secret", SecretStr(webhook_secret)
    )


def _override_arq_and_user_info() -> None:
    """Replace process-global mocks the existing test suite assumes.

    The conftest ``app`` fixture sets these on the suite's shared
    lifespan; tests in this file borrow the process and run the lifespan
    themselves, so they must repeat the same overrides post-startup.
    """
    arq_dependency._arq_queue = MockArqQueue(
        default_queue_name=config.arq_queue_name
    )
    context_dependency._user_info_store = StubUserInfoStore()


@pytest.mark.asyncio
async def test_lifespan_validates_github_app_when_secrets_set(
    own_app_lifespan: None,
    mock_github: GitHubMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Valid mocked credentials → feature stays enabled, INFO log."""
    mock_github.seed_app()
    _patch_github_secrets(
        monkeypatch,
        app_id=mock_github.app_id,
        private_key=mock_github.private_key_pem,
    )

    with capture_logs() as captured:
        async with LifespanManager(docverse_app):
            _override_arq_and_user_info()
            assert context_dependency._github_app_validated is True

    info_events = [
        entry
        for entry in captured
        if entry.get("event") == "GitHub App config validated"
    ]
    assert len(info_events) == 1
    assert info_events[0]["app_id"] == mock_github.app_id


@pytest.mark.asyncio
async def test_lifespan_disables_github_app_on_invalid_key(
    own_app_lifespan: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Malformed PEM → feature disabled, ERROR log, service still starts.

    Acceptance #2: subsequent webhook POSTs return 404 (the same shape
    the endpoint produces when the three secrets are unset).
    """
    _patch_github_secrets(
        monkeypatch,
        app_id=999_999,
        private_key="not-a-real-pem",
    )

    with capture_logs() as captured:
        async with LifespanManager(docverse_app):
            _override_arq_and_user_info()
            assert context_dependency._github_app_validated is False
            async with AsyncClient(
                base_url="https://example.com/",
                transport=ASGITransport(app=docverse_app),
            ) as client:
                response = await client.post(
                    "/docverse/webhooks/github",
                    content=b"{}",
                    headers={
                        "Content-Type": "application/json",
                        "X-GitHub-Event": "push",
                        "X-GitHub-Delivery": (
                            "00000000-0000-0000-0000-000000000000"
                        ),
                    },
                )
            assert response.status_code == 404

    error_events = [
        entry
        for entry in captured
        if entry.get("event") == "GitHub App config invalid; disabling feature"
    ]
    assert len(error_events) == 1
    assert error_events[0]["log_level"] == "error"


@pytest.mark.asyncio
async def test_lifespan_disables_github_app_on_unauthorized_app(
    own_app_lifespan: None,
    mock_github: GitHubMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``GET /app`` returns 401 → feature disabled, ERROR log."""
    mock_github.seed_app(status_code=401, body={"message": "Bad credentials"})
    _patch_github_secrets(
        monkeypatch,
        app_id=mock_github.app_id,
        private_key=mock_github.private_key_pem,
    )

    with capture_logs() as captured:
        async with LifespanManager(docverse_app):
            _override_arq_and_user_info()
            assert context_dependency._github_app_validated is False

    error_events = [
        entry
        for entry in captured
        if entry.get("event") == "GitHub App config invalid; disabling feature"
    ]
    assert len(error_events) == 1


@pytest.mark.asyncio
async def test_lifespan_skips_validation_when_secrets_unset(
    own_app_lifespan: None,
    mock_github: GitHubMock,
) -> None:
    """No GitHub App secrets configured → no log, no GitHub call."""
    with capture_logs() as captured:
        async with LifespanManager(docverse_app):
            _override_arq_and_user_info()
            assert context_dependency.github_app_enabled is False
            assert context_dependency._github_app_validated is True

    validator_events = [
        entry
        for entry in captured
        if entry.get("event")
        in {
            "GitHub App config validated",
            "GitHub App config invalid; disabling feature",
        }
    ]
    assert validator_events == []
    app_calls = [
        call
        for call in mock_github.router.calls
        if call.request.url.path == "/app"
    ]
    assert app_calls == []


def _memory_sampler_tasks() -> list[asyncio.Task[Any]]:
    """Return the memory-sampler tasks still running on this event loop."""
    return [
        task
        for task in asyncio.all_tasks()
        if task.get_name().startswith("memory-sampler-") and not task.done()
    ]


async def _wait_for_memory_sample(
    captured: list[MutableMapping[str, Any]],
) -> MutableMapping[str, Any]:
    """Wait for the first ``"Memory sample"`` line; fail after 5 s."""
    async with asyncio.timeout(5):
        while True:
            for entry in captured:
                if entry["event"] == "Memory sample":
                    return entry
            await asyncio.sleep(0.01)


@pytest.mark.asyncio
async def test_lifespan_runs_no_memory_sampler_by_default(
    own_app_lifespan: None,
) -> None:
    """With memory diagnostics unset the API samples and logs nothing."""
    assert config.memory_diagnostics_enabled is False
    with capture_logs() as captured:
        async with LifespanManager(docverse_app):
            _override_arq_and_user_info()
            await asyncio.sleep(0.05)
            tasks = _memory_sampler_tasks()

    assert tasks == []
    assert not [e for e in captured if str(e["event"]).startswith("Memory")]


@pytest.mark.asyncio
async def test_lifespan_runs_a_memory_sampler_when_enabled(
    own_app_lifespan: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Enabled, the API samples as ``api`` until the lifespan exits."""
    monkeypatch.setattr(config, "memory_diagnostics_enabled", True)
    monkeypatch.setattr(config, "memory_diagnostics_interval_seconds", 1)

    with capture_logs() as captured:
        async with LifespanManager(docverse_app):
            _override_arq_and_user_info()
            [task] = _memory_sampler_tasks()
            sample = await _wait_for_memory_sample(captured)

    [enabled] = [
        e for e in captured if e["event"] == "Memory diagnostics enabled"
    ]
    assert enabled["component"] == "api"
    assert enabled["interval_seconds"] == 1
    assert sample["component"] == "api"
    assert "rss_peak_bytes" in sample
    assert task.done()
    assert _memory_sampler_tasks() == []


@pytest.mark.asyncio
async def test_lifespan_hands_one_aiobotocore_session_to_requests(
    own_app_lifespan: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Startup creates one session and every request factory shares it.

    Build uploads and dashboard renders open an object store per
    request, so the API needs the one-session-per-process wiring the
    workers have (PRD #753): the lifespan creates exactly one session
    and hands it to ``context_dependency``.
    """
    sessions = record_aiobotocore_sessions(monkeypatch)

    async with LifespanManager(docverse_app):
        _override_arq_and_user_info()
        shared = context_dependency.aiobotocore_session

    assert sessions == [shared]
