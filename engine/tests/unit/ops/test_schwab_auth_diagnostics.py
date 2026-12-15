"""Classify OAuth failures without retaining provider prose or changing retry policy."""

import json
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from nexus.ops.agent_paper_once import _raise_schwab_l1_incomplete
from nexus.providers.market import schwab_oauth as oauth

NOW = datetime(2026, 10, 29, 13, 30, tzinfo=UTC)
CONFIG = oauth.SchwabAppConfig("fake-key", "fake-secret", "https://127.0.0.1")
TOKEN = oauth.SchwabOAuthToken(
    "fake-access",
    "fake-refresh",
    NOW - timedelta(days=3),
    NOW - timedelta(days=3) + timedelta(minutes=30),
)


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["refresh", "exchange"])
@pytest.mark.parametrize(
    "category", ["invalid_grant", "invalid_client", "invalid_request", "unknown-provider-text"]
)
async def test_token_error_retains_only_allowlisted_category(operation, category, tmp_path):
    calls = []

    def transport(request):
        calls.append(request)
        return httpx.Response(
            400,
            json={
                "error": category,
                "error_description": "fake-refresh fake-secret personal-response",
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(transport)) as client:
        with pytest.raises(oauth.SchwabOAuthError) as caught:
            if operation == "refresh":
                await oauth.refresh_schwab_access_token(CONFIG, TOKEN, client, now=NOW)
            else:
                await oauth.exchange_schwab_authorization_code(CONFIG, "fake-code", client, now=NOW)
    expected = category if category != "unknown-provider-text" else None
    assert caught.value.oauth_error_code == expected
    assert len(calls) == 1
    assert (
        str(caught.value)
        == f"SCHWAB_OAUTH_{'REFRESH' if operation == 'refresh' else 'TOKEN'}_HTTP_400"
    )
    assert "personal-response" not in repr(caught.value)
    path = tmp_path / "failure.json"
    with pytest.raises(ValueError, match="^SCHWAB_L1_INCOMPLETE$"):
        _raise_schwab_l1_incomplete(caught.value, diagnostic_path=path)
    saved = json.loads(path.read_text())
    assert saved.get("oauth_error_code") == expected
    assert "fake-refresh" not in path.read_text() and "fake-secret" not in path.read_text()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [
        b"not json",
        b'{"error":"invalid_grant","error":"invalid_client"}',
        b'{"error":["invalid_grant"]}',
        b"x" * 262145,
    ],
    ids=["non-json", "duplicate-error", "non-string-error", "oversized"],
)
async def test_invalid_error_body_keeps_http_failure_unknown(body):
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda r: httpx.Response(400, content=body))
    ) as client:
        with pytest.raises(oauth.SchwabOAuthError) as caught:
            await oauth.refresh_schwab_access_token(CONFIG, TOKEN, client, now=NOW)
    assert str(caught.value) == "SCHWAB_OAUTH_REFRESH_HTTP_400"
    assert caught.value.oauth_error_code is None


@pytest.mark.parametrize("current", [False, True])
def test_local_readiness_never_claims_remote_authentication(tmp_path, current):
    token = (
        TOKEN
        if not current
        else oauth.SchwabOAuthToken("fake-access", "fake-refresh", NOW, NOW + timedelta(minutes=30))
    )
    oauth.save_schwab_token(tmp_path, token)
    original = (tmp_path / ".secrets/nexus-schwab-local/tokens.json").read_bytes()
    result = oauth.inspect_schwab_token_readiness(tmp_path, now=NOW)
    assert result["local_access_token"] == ("current" if current else "refresh_required")
    assert result["remote_authentication"] == "not_checked"
    assert result["market_window_evidence"] == "not_evaluated"
    assert (tmp_path / ".secrets/nexus-schwab-local/tokens.json").read_bytes() == original
    assert "fake-access" not in json.dumps(result) and "fake-refresh" not in json.dumps(result)


@pytest.mark.parametrize(
    ("runtime", "ambient_key"),
    [(None, False), ("codex_sdk", False), ("responses", False), ("responses", True)],
)
@pytest.mark.parametrize(
    ("case", "exit_code", "remote", "reason"),
    [
        ("current", 0, "not_checked", None),
        ("expired", 0, "not_checked", "SCHWAB_OAUTH_ACCESS_TOKEN_EXPIRED"),
        ("rejected", 1, "known_rejected", "SCHWAB_OAUTH_REFRESH_PREVIOUSLY_REJECTED"),
        ("invalid_token", 1, "not_checked", "SCHWAB_OAUTH_TOKEN_STORE_INVALID"),
        ("invalid_rejection", 1, "unknown", "SCHWAB_OAUTH_REFRESH_REJECTION_STORE_INVALID"),
        ("invalid_attempt", 1, "unknown", "SCHWAB_OAUTH_REFRESH_ATTEMPT_STORE_INVALID"),
    ],
)
def test_readiness_cli_separates_static_success_from_local_auth(
    tmp_path, monkeypatch, capsys, runtime, ambient_key, case, exit_code, remote, reason
):
    from nexus.ops import agent_paper_readiness as readiness

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return NOW

    monkeypatch.setattr(readiness, "datetime", Clock)
    (tmp_path / "infra").mkdir()
    (tmp_path / "infra/compose.yaml").touch()
    token = (
        oauth.SchwabOAuthToken("fake-access", "fake-refresh", NOW, NOW + timedelta(minutes=30))
        if case == "current"
        else TOKEN
    )
    token_file = oauth.save_schwab_token(tmp_path, token)
    if case in {"rejected", "invalid_rejection"}:
        oauth._save_refresh_rejection(
            tmp_path,
            token,
            CONFIG,
            oauth.SchwabOAuthError("SCHWAB_OAUTH_REFRESH_HTTP_400"),
            now=NOW,
        )
        if case == "invalid_rejection":
            next((token_file.parent / ".refresh-rejections").iterdir()).write_text("{")
    elif case == "invalid_token":
        token_file.write_text("{")
    elif case == "invalid_attempt":
        attempt = oauth._refresh_attempt_path(tmp_path)
        attempt.touch(mode=0o600)
        attempt.write_text("{")
    before = token_file.read_bytes()
    if ambient_key:
        monkeypatch.setenv("OPENAI_API_KEY", "unused-fixture-key")
    else:
        monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.setattr(readiness, "_validate_local_env", lambda *args: None)
    monkeypatch.setattr(
        readiness,
        "load_local_environment",
        lambda *args: {
            **({"AGENT_RUNTIME_MODE": runtime} if runtime is not None else {}),
            "NEXUS_ENV": "test",
            "DATABASE_URL": "postgresql+asyncpg://fixture:fixture@127.0.0.1:55439/fixture",
            "NEXUS_AGENT_PAPER_ACCOUNT_ID": "00000000-0000-0000-0000-000000000001",
            "NEXUS_AGENT_PAPER_CANDIDATE_BATCH_ID": "00000000-0000-0000-0000-000000000002",
        },
    )
    monkeypatch.setattr(oauth, "load_schwab_app_config", lambda *args: CONFIG)

    async def inspect(settings, **kwargs):
        assert settings.openai_api_key is None
        if runtime == "responses":
            assert settings.agent_runtime_mode == "fixture"
        return {
            "status": "ready_static",
            "market_open_at": (NOW + timedelta(hours=7)).isoformat(),
            "scheduled_decision_at": (NOW + timedelta(hours=7, minutes=30)).isoformat(),
            "window_evidence_status": "not_evaluated",
            "external_requests": 0,
        }

    monkeypatch.setattr(readiness, "_inspect", inspect)
    assert readiness.main(["--repo-root", str(tmp_path)]) == exit_code
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == "ready_static"
    assert result["window_evidence_status"] == "not_evaluated"
    assert result["external_requests"] == 0
    authentication = result["authentication"]
    assert authentication["local_access_token"] == {
        "current": "current",
        "invalid_token": "invalid",
    }.get(case, "refresh_required")
    assert authentication["market_window_evidence"] == "not_evaluated"
    projected = "unknown" if case == "invalid_token" else "refresh_required"
    assert authentication["opening_access_token"] == projected
    assert authentication["scheduled_decision_access_token"] == projected
    assert authentication["remote_authentication"] == remote
    assert authentication["reason_code"] == reason
    if case == "rejected":
        assert authentication["oauth_error_code"] == "unknown"
    assert token_file.read_bytes() == before


@pytest.mark.parametrize(
    ("open_in_minutes", "expected"),
    [(24, "current"), (25, "refresh_required"), (30, "refresh_required"), (0, "not_upcoming")],
)
def test_readiness_projects_local_access_to_open(tmp_path, open_in_minutes, expected):
    from nexus.ops.agent_paper_readiness import _schwab_authentication

    expires_at = NOW + timedelta(minutes=30)
    oauth.save_schwab_token(
        tmp_path, oauth.SchwabOAuthToken("fake-access", "fake-refresh", NOW, expires_at)
    )
    result = _schwab_authentication(
        tmp_path,
        {},
        now=NOW,
        market_open_at=NOW + timedelta(minutes=open_in_minutes),
        scheduled_decision_at=NOW + timedelta(minutes=open_in_minutes + 30),
    )
    assert result["local_access_token"] == "current"
    assert result["opening_access_token"] == expected
    assert result["scheduled_decision_access_token"] == "refresh_required"
    assert result["remote_authentication"] == "not_checked"


def test_readiness_projects_next_session_after_current_decision(tmp_path):
    from nexus.ops.agent_paper_readiness import _schwab_authentication

    oauth.save_schwab_token(
        tmp_path,
        oauth.SchwabOAuthToken("fake-access", "fake-refresh", NOW, NOW + timedelta(minutes=30)),
    )
    current_open = NOW - timedelta(hours=1)
    current_slot = NOW - timedelta(minutes=30)
    next_open = current_open + timedelta(days=1)
    next_slot = current_slot + timedelta(days=1)
    result = _schwab_authentication(
        tmp_path,
        {},
        now=NOW,
        market_open_at=current_open,
        scheduled_decision_at=current_slot,
        next_market_open_at=next_open,
        next_scheduled_decision_at=next_slot,
    )
    assert result["target_market_open_at"] == next_open.isoformat()
    assert result["target_scheduled_decision_at"] == next_slot.isoformat()
    assert (
        result["opening_access_token"]
        == result["scheduled_decision_access_token"]
        == "refresh_required"
    )
    assert result["remote_authentication"] == "not_checked"


@pytest.mark.parametrize(
    ("elapsed_minutes", "expected_state", "next_day"),
    [(0, "current", False), (3, "refresh_required", False), (5, "refresh_required", True)],
)
def test_readiness_preserves_the_active_original_decision_window(
    tmp_path, elapsed_minutes, expected_state, next_day
):
    from nexus.ops.agent_paper_readiness import _schwab_authentication

    current_slot = NOW
    current_open = current_slot - timedelta(minutes=30)
    next_open = current_open + timedelta(days=1)
    next_slot = current_slot + timedelta(days=1)
    oauth.save_schwab_token(
        tmp_path,
        oauth.SchwabOAuthToken(
            "fake-access", "fake-refresh", current_open, current_slot + timedelta(minutes=8)
        ),
    )
    result = _schwab_authentication(
        tmp_path,
        {},
        now=current_slot + timedelta(minutes=elapsed_minutes),
        market_open_at=current_open,
        scheduled_decision_at=current_slot,
        next_market_open_at=next_open,
        next_scheduled_decision_at=next_slot,
    )
    assert (
        result["target_scheduled_decision_at"]
        == (next_slot if next_day else current_slot).isoformat()
    )
    assert result["opening_access_token"] == ("refresh_required" if next_day else "not_upcoming")
    assert result["scheduled_decision_access_token"] == expected_state
    assert result["remote_authentication"] == "not_checked"


@pytest.mark.parametrize(
    "invalid", [{"AGENT_RUNTIME_MODE": "invalid-route"}, {"AGENT_DAILY_BUDGET_USD": "0"}]
)
def test_readiness_rejects_invalid_configuration_before_inspection(
    tmp_path, monkeypatch, capsys, invalid
):
    from nexus.ops import agent_paper_readiness as readiness

    (tmp_path / "infra").mkdir()
    (tmp_path / "infra/compose.yaml").touch()
    monkeypatch.setattr(readiness, "_validate_local_env", lambda *args: None)
    monkeypatch.setattr(
        readiness,
        "load_local_environment",
        lambda *args: {
            "NEXUS_ENV": "test",
            "AGENT_RUNTIME_MODE": "responses",
            "DATABASE_URL": "postgresql+asyncpg://127.0.0.1:55439/fixture",
            "NEXUS_AGENT_PAPER_ACCOUNT_ID": "00000000-0000-0000-0000-000000000001",
            "NEXUS_AGENT_PAPER_CANDIDATE_BATCH_ID": "00000000-0000-0000-0000-000000000002",
            **invalid,
        },
    )
    monkeypatch.setattr(
        readiness, "_inspect", lambda *a, **kw: pytest.fail("invalid scope reached DB")
    )
    assert readiness.main(["--repo-root", str(tmp_path)]) == 1
    assert json.loads(capsys.readouterr().out)["error_code"] == "AGENT_PAPER_READINESS_INVALID"
