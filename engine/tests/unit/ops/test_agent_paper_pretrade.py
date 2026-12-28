"""Opt-in probes use the regular guards with local fixtures and no model/provider transport."""

import json
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import httpx
import pytest
from nexus.agents import astra_sdk_runtime as runtime
from nexus.agents import codex_sdk as sdk
from nexus.ops import agent_paper_readiness as readiness
from nexus.ops import astra_subscription as gate
from nexus.ops.agent_paper_loop import _FileEngineSettings
from nexus.providers.market import schwab_oauth as oauth
from unit.ops.test_astra_subscription import _account, _Client, _confirmation


@pytest.fixture
def environment():
    return {
        "DATABASE_URL": "postgresql+asyncpg://127.0.0.1/nexus_test_pretrade",
        "NEXUS_AGENT_PAPER_ACCOUNT_ID": str(uuid4()),
        "NEXUS_AGENT_PAPER_CANDIDATE_BATCH_ID": str(uuid4()),
        "NEXUS_AGENT_PAPER_FORMAL_MODEL_CONFIG_ID": str(uuid4()),
        "NEXUS_AGENT_PAPER_CYCLE_ENABLED": "true",
        "AGENT_RUNTIME_MODE": "codex_sdk",
        "OPENAI_REASONING_MODEL": runtime.ASTRA_MODEL,
        "OPENAI_EXTRACTION_MODEL": runtime.ASTRA_MODEL,
        "AGENT_DAILY_BUDGET_USD": "43",
        "NEXUS_SCHWAB_APP_KEY": "fake-key",
        "NEXUS_SCHWAB_APP_SECRET": "fake-secret",
        "NEXUS_SCHWAB_CALLBACK_URL": "https://127.0.0.1",
    }


@pytest.fixture
def astra(tmp_path, monkeypatch, environment):
    runtime.invalidate_allowance()
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "empty"))
    monkeypatch.setattr(runtime, "verified_runtime", lambda: tmp_path / "fake")
    monkeypatch.setattr(sdk, "runtime_environment", lambda: {})
    path = tmp_path.resolve() / "private" / "check.json"
    path.parent.mkdir(mode=0o700)
    monkeypatch.setattr(gate, "confirmation_path", lambda: path)
    prior = gate.parse_record(_confirmation(-86400 * 4))
    confirmation = gate.authorize_standing(
        prior,
        _FileEngineSettings.model_validate(environment),
        _account(),
        authorized_at=prior.observed_at + timedelta(hours=1),
        accept_unobservable_change=True,
    )
    path.write_bytes(gate._encode(confirmation))
    path.chmod(0o600)
    fake = _Client()
    monkeypatch.setattr(sdk, "AsyncCodex", lambda config: fake)
    return fake, path


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("standing", None),
        ("short", "ASTRA_NO_RELOAD_EXPIRING"),
        ("exhausted", "ASTRA_SUBSCRIPTION_UNCONFIRMED"),
        ("login", "ASTRA_NO_RELOAD_UNCONFIRMED"),
        ("config", "ASTRA_NO_RELOAD_UNCONFIRMED"),
        ("close", "ASTRA_PROBE_EXIT_UNCONFIRMED"),
    ],
)
async def test_no_sdk_turn_or_transferred_proof(environment, astra, case, reason):
    client, path = astra
    if case == "short":
        path.write_bytes(_confirmation())
    if case == "exhausted":
        client.used = 90
    if case == "login":
        client.login = _account("different@example.invalid")
    if case == "config":
        environment["NEXUS_AGENT_PAPER_ACCOUNT_ID"] = str(uuid4())
    if case == "close":
        client.fail = "close"
    initial = path.read_bytes()
    target = datetime.now(UTC) + timedelta(days=1)
    result = await readiness._check_quota(environment, target)
    assert result.get("reason") == reason
    assert result["status"] == ("blocked" if reason else "checked")
    assert not result["switch_rechecked"] and result["recheck_before_dispatch"]
    if case in {"short", "standing"}:
        assert result["quota_now"] == "headroom"
        assert result["no_reload_window"] == ("covered" if case == "standing" else "expires_early")
    assert client.events.count("account/rateLimits/read") <= 1
    assert "turn/start" not in client.events
    assert runtime._ALLOWANCE.get() is None and path.read_bytes() == initial
    assert "example.invalid" not in json.dumps(result)


def _save(root, minutes):
    now = datetime.now(UTC)
    token = oauth.SchwabOAuthToken(
        "fake-access", "fake-refresh", now - timedelta(hours=1), now + timedelta(minutes=minutes)
    )
    return oauth.save_schwab_token(root, token)


@pytest.mark.parametrize(
    ("case", "expected", "count"),
    [
        ("current", "not_due", 0),
        ("due", "current_after_check", 1),
        ("expired", "current_after_check", 1),
        ("rejected", "blocked", 1),
        ("unknown", "blocked", 1),
        ("invalid", "blocked", 0),
    ],
)
@pytest.mark.asyncio
async def test_schwab_may_refresh_once_without_replaying_uncertain_or_refused(
    tmp_path, monkeypatch, environment, case, expected, count
):
    calls = []

    def transport(request):
        calls.append(request.url.path)
        assert request.url.host == "api.schwabapi.com" and request.method == "POST"
        if case == "rejected":
            return httpx.Response(400, json={"error": "invalid_grant"})
        if case == "unknown":
            raise httpx.ReadTimeout("private details")
        return httpx.Response(
            200,
            json={"access_token": "new-access", "token_type": "Bearer", "expires_in": 1800},
        )

    path = _save(tmp_path, {"current": 30, "due": 4}.get(case, -1))
    if case == "invalid":
        oauth._refresh_attempt_path(tmp_path).write_bytes(b"{")
    before = path.read_bytes()
    monkeypatch.setattr(
        oauth,
        "schwab_http_client",
        lambda: httpx.AsyncClient(transport=httpx.MockTransport(transport)),
    )
    assert await readiness._ensure_access(tmp_path, environment) == expected
    assert (path.read_bytes() != before) == (case in {"due", "expired"})
    assert await readiness._ensure_access(tmp_path, environment) == (
        "blocked" if expected == "blocked" else "not_due"
    )
    assert len(calls) == count


def test_pretrade_cli_separates_current_access_and_quota_from_next_slot(
    tmp_path, monkeypatch, capsys, environment, astra
):
    now = datetime.now(UTC)
    target = now + timedelta(days=1)
    (tmp_path / "infra").mkdir()
    (tmp_path / "infra/compose.yaml").touch()
    (tmp_path / "infra/.env.local").write_text(
        "".join(f"{k}={v}\n" for k, v in environment.items())
    )
    _save(tmp_path, 30)
    monkeypatch.setattr(readiness, "_validate_local_env", lambda *args: None)
    monkeypatch.setenv("OPENAI_API_KEY", "unused-fixture")
    monkeypatch.setattr(oauth, "schwab_http_client", lambda: pytest.fail("unnecessary refresh"))

    async def inspect(settings, **kwargs):
        assert settings.openai_api_key is None
        return {
            "status": "ready_static",
            "market_open_at": (now - timedelta(hours=2)).isoformat(),
            "scheduled_decision_at": (now - timedelta(hours=1)).isoformat(),
            "next_market_open_at": (target - timedelta(minutes=30)).isoformat(),
            "next_scheduled_decision_at": target.isoformat(),
            "external_requests": 0,
        }

    monkeypatch.setattr(readiness, "_inspect", inspect)
    assert (
        readiness.main(
            ["--repo-root", str(tmp_path), "--check-sdk-quota", "--refresh-schwab-if-needed"]
        )
        == 0
    )
    raw = capsys.readouterr().out
    assert all(value not in raw for value in ("example.invalid", "fake-", "unused-fixture"))
    output = json.loads(raw)
    assert output["model_requests_submitted"] == 0 and output["external_requests"] is None
    assert output["schwab_refresh"] == "not_due"
    assert output["authentication"]["remote_authentication"] == "not_checked"
    assert output["authentication"]["scheduled_decision_access_token"] == "refresh_required"
    assert output["astra_sdk"]["target_scheduled_decision_at"] == target.isoformat()
    assert astra[0].events.count("account/rateLimits/read") == 1
