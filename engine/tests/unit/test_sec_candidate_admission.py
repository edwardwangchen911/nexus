"""Exercise the real candidate loop with an in-memory ledger and synthetic HTTP."""

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import UUID

import httpx
import pytest
from nexus.ops import sec_atom_candidates as atom
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD
from nexus.settings import EngineSettings


@pytest.fixture
def candidates(monkeypatch, tmp_path):
    at = datetime(2026, 11, 18, 20, tzinfo=UTC)
    rules = [
        SimpleNamespace(
            id=UUID(int=i + 20),
            instrument_id=UUID(int=i),
            issuer_cik=f"{i:010d}",
            effective_at=at,
        )
        for i in (1, 2, 3)
    ]
    state = SimpleNamespace(
        mode="", claims={}, receipts=[], sends=[], entered=[], window=None, rules=rules
    )

    def remaining(seconds):
        state.window.reschedule(asyncio.get_running_loop().time() + seconds)

    @asynccontextmanager
    async def turn(*_args):
        yield

    async def noop(*_args):
        pass

    class Session:
        read_only = False

        def begin(self):
            return turn()

        async def scalars(self, _statement):
            return rules

        async def execute(self, statement):
            if getattr(statement, "is_insert", False):
                self.artifact = SimpleNamespace(**statement.compile().params)
                self.artifact.id = UUID(int=77)
            elif str(statement) == "SET TRANSACTION READ ONLY":
                self.read_only = True

        async def scalar(self, statement):
            if "SELECT version_num FROM alembic_version" in str(statement):
                return CURRENT_MIGRATION_HEAD
            entity = statement.column_descriptions[0].get("entity")
            if entity == atom.AuditEvent:
                return state.claims.get(str(self.rule.id))
            if entity == atom.DataArtifact:
                return self.artifact
            assert "clock_timestamp" in str(statement)
            return at if self.read_only else datetime.now(UTC)

        def add(self, row):
            row.id = UUID(int=100 + len(state.receipts))

        async def flush(self):
            pass

    class Factory:
        kw = {"bind": SimpleNamespace(dispose=noop)}

        @asynccontextmanager
        async def __call__(self):
            yield Session()

    async def scope(*_args):
        return at, tuple(rule.instrument_id for rule in rules)

    async def lock(session, rule):
        session.rule = rule
        state.entered.append(rule.id)

    async def active(*_args):
        return "active"

    async def identity(*_args):
        if state.mode == "slow_identity":
            remaining(1.731)
        return UUID(int=55)

    async def audit(_session, *, action, payload, **_kwargs):
        if action == atom.CLAIM:
            assert payload["rule_id"] not in state.claims
            state.claims[payload["rule_id"]] = payload["operation_id"]
            if state.mode == "slow_commit":
                remaining(3.313)
            if state.mode == "cancel_commit":
                remaining(0)
                await asyncio.Future()
        else:
            assert action == "research.monitor.sec_atom_candidates_received"
            assert payload["negative_conclusion_authorized"] is False
            state.receipts.append(payload["operation_id"])
            if state.mode == "slow_first":
                remaining(2.638)

    async def put(*, key, content):
        assert content
        return key

    async def request(req):
        trace = req.extensions["trace"]
        await trace("connection.start_tls.started", {})
        if state.mode == "slow_tls":
            remaining(3.313)
        await trace("http11.send_request_headers.started", {"request": req})
        cik = req.url.params["CIK"]
        state.sends.append(cik)
        await trace("http11.receive_response_headers.started", {"untrusted": "do-not-log"})
        if state.mode == "slow_response":
            remaining(0)
            await asyncio.Future()
        if state.mode == "external_cancel":
            raise asyncio.CancelledError("do-not-log")
        return httpx.Response(
            200,
            content=(
                f'<feed xmlns="http://www.w3.org/2005/Atom"><company-info><cik>{cik}</cik>'
                f"</company-info><updated>{at.isoformat()}</updated></feed>"
            ).encode(),
        )

    monkeypatch.setattr(atom, "session_factory", lambda _settings: Factory())
    monkeypatch.setattr(atom, "account_transaction_turn", turn)
    monkeypatch.setattr(atom, "_scope", scope)
    monkeypatch.setattr(atom, "require_observation_host", noop)
    monkeypatch.setattr(atom, "_lock", lock)
    monkeypatch.setattr(atom, "rule_state", active)
    monkeypatch.setattr(atom, "current_identity", identity)
    monkeypatch.setattr(atom, "append_audit_event", audit)
    monkeypatch.setattr(atom, "_quarantine", lambda *_: None)
    monkeypatch.setattr(
        atom, "configured_exhibit_store", lambda _: SimpleNamespace(put_if_absent=put)
    )
    monkeypatch.setattr(
        atom, "_client", lambda: httpx.AsyncClient(transport=httpx.MockTransport(request))
    )
    settings = EngineSettings(
        database_url="postgresql+asyncpg://localhost/nexus_test_atom_admission",
        agent_paper_cycle_enabled=True,
        agent_paper_account_id=UUID(int=11),
        agent_paper_formal_model_config_id=UUID(int=12),
    )

    async def run(mode="", seconds=10):
        state.mode = mode
        async with asyncio.timeout(seconds) as window:
            state.window = window
            return await atom.refresh_candidates(
                settings,
                calendar_authority_id=UUID(int=13),
                scheduled_at=at,
                environment={"SEC_CONTACT": "Synthetic nobody@example.invalid"},
                repo_root=tmp_path,
                candidate_window=window,
            )

    state.run = run
    state.settings, state.at = settings, at
    return state


@pytest.mark.asyncio
async def test_fast_three_issuers_commit_once_and_remain_only_hints(candidates):
    result = await candidates.run()
    assert result["status"] == "observed" and result["provider_requests"] == 3
    assert set(candidates.sends) == {r.issuer_cik for r in candidates.rules}
    assert len(candidates.claims) == 3 and candidates.receipts == list(candidates.claims.values())
    assert result["negative_conclusion_authorized"] is False
    assert result["model_requests"] == 0 and result["execution_locked"] is True
    assert all(i["primary_confirmation_required"] for i in result["items"])
    assert (await candidates.run())["items"] == []
    assert len(candidates.sends) == 3


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode,seconds,stage",
    [("", 0.331, "before_scope"), ("slow_identity", 10, "before_claim")],
)
async def test_short_window_does_not_claim(candidates, caplog, mode, seconds, stage):
    result = await candidates.run(mode, seconds)
    assert result["status"] == "skipped" and result["provider_requests"] == 0
    assert result["reason"] == "SEC_ATOM_WINDOW_INSUFFICIENT"
    assert not candidates.sends and not candidates.claims and not candidates.receipts
    assert f"stage={stage} " in caplog.text and "required_ms=5000" in caplog.text


@pytest.mark.asyncio
async def test_slow_first_keeps_receipt_but_does_not_start_second(candidates, caplog):
    result = await candidates.run("slow_first")
    assert result["status"] == "partial" and result["provider_requests"] == 1
    assert result["reason"] == "SEC_ATOM_WINDOW_INSUFFICIENT"
    assert len(result["items"]) == 1 and result["items"][0]["snapshot_id"]
    assert len(candidates.sends) == len(candidates.receipts) == len(candidates.claims) == 1
    assert len(set(candidates.entered)) == 1
    assert "position=2 " in caplog.text and "stage=before_rule " in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["slow_commit", "slow_tls"])
async def test_final_claim_cannot_be_resent_when_budget_shrinks(candidates, caplog, mode):
    candidates.rules[:] = candidates.rules[:1]
    result = await candidates.run(mode)
    assert result["status"] == "unknown" and result["provider_requests"] == 0
    assert result["items"][0]["status"] == "unknown"
    assert len(candidates.claims) == 1
    assert "code=SEC_ATOM_WINDOW_INSUFFICIENT " in caplog.text
    assert f"operation_id={next(iter(candidates.claims.values()))} " in caplog.text
    assert (await candidates.run())["items"] == []
    assert not candidates.sends and not candidates.receipts


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode,exception,code",
    [
        ("slow_response", TimeoutError, "candidate_window_expired"),
        ("external_cancel", asyncio.CancelledError, "cancelled"),
    ],
)
async def test_late_headers_are_unknown_and_cancellation_propagates(
    candidates, caplog, mode, exception, code
):
    candidates.rules[:] = candidates.rules[:1]
    with pytest.raises(exception):
        await candidates.run(mode)
    assert len(candidates.claims) == 1 and not candidates.receipts
    assert f"code={code} " in caplog.text and "http_phase=response_headers " in caplog.text
    assert "headers_remaining_ms=None" not in caplog.text
    assert "do-not-log" not in caplog.text and "nobody@example.invalid" not in caplog.text
    assert (await candidates.run())["items"] == []
    assert len(candidates.sends) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode,expected,reason,claims,sends",
    [
        ("slow_identity", "skipped", "SEC_ATOM_WINDOW_INSUFFICIENT", 0, 0),
        ("slow_first", "partial", "SEC_ATOM_WINDOW_INSUFFICIENT", 1, 1),
        ("cancel_commit", "unknown", "SEC_ATOM_WINDOW_EXPIRED", 1, 0),
        ("slow_response", "unknown", "SEC_ATOM_WINDOW_EXPIRED", 1, 1),
    ],
)
async def test_host_advances_to_authoritative_sources_without_extra_attempts(
    candidates, monkeypatch, tmp_path, caplog, mode, expected, reason, claims, sends
):
    from nexus.ops import monitor_disclosure_refresh, monitor_price_refresh, research_monitor
    from nexus.paper import agent_cycle_authority

    original = atom.refresh_candidates
    sources = []
    candidates.mode = mode

    async def calendar(*_args, **_kwargs):
        return SimpleNamespace(
            market_open_at=candidates.at, market_close_at=candidates.at + timedelta(hours=1)
        )

    async def reconcile(_settings, args):
        assert args.action == "reconcile"
        return {"status": "reconciled", "research_paused": True}

    async def optional(*args, **kwargs):
        candidates.window = kwargs["candidate_window"]
        return await original(*args, **kwargs)

    async def disclosure(*_args, **kwargs):
        sources.append("disclosure")
        assert kwargs["candidate_hints"] == {}
        return {"status": "refreshed", "provider_requests": 1}

    async def price(*_args, **_kwargs):
        sources.append("price")
        return {"status": "refreshed", "provider_requests": 1}

    monkeypatch.setattr(research_monitor, "session_factory", atom.session_factory)
    monkeypatch.setattr(
        agent_cycle_authority, "load_agent_paper_service_calendar_authority", calendar
    )
    monkeypatch.setattr(research_monitor, "run", reconcile)
    monkeypatch.setattr(atom, "refresh_candidates", optional)
    monkeypatch.setattr(monitor_disclosure_refresh, "refresh_disclosure_observations", disclosure)
    monkeypatch.setattr(monitor_price_refresh, "refresh_price_observations", price)
    result = await research_monitor.refresh_configured_observations(
        candidates.settings,
        calendar_authority_id=UUID(int=13),
        scheduled_at=candidates.at,
        environment={"SEC_CONTACT": "Synthetic nobody@example.invalid"},
        repo_root=tmp_path,
    )
    assert result["status"] == "refreshed" and sources == ["disclosure", "price"]
    optional_result = result["official_candidates"]
    assert optional_result["status"] == expected and optional_result["reason"] == reason
    assert optional_result["negative_conclusion_authorized"] is False
    assert len(candidates.claims) == claims and len(candidates.sends) == sends
    if expected == "unknown":
        assert result["provider_requests"] is None and not candidates.receipts
    else:
        assert result["provider_requests"] == sends + 2
    if mode == "cancel_commit":
        assert "stage=claim code=candidate_window_expired " in caplog.text
        assert f"operation_id={next(iter(candidates.claims.values()))} " in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("consume", ["prior_trace", "permit"])
async def test_send_gate_rechecks_after_original_trace_and_database_clock(consume):
    loop = asyncio.get_running_loop()
    permits = 0
    async with asyncio.timeout(10) as window:

        async def prior_trace(_name, _info):
            if consume == "prior_trace":
                window.reschedule(loop.time() + 0.331)

        async def permit():
            nonlocal permits
            permits += 1
            if permits == 2 and consume == "permit":
                window.reschedule(loop.time() + 3.313)

        fence = atom._SendDeadline(loop.time() + 300, permit, window)
        req = httpx.Request("GET", "https://example.invalid/", extensions={"trace": prior_trace})
        await fence.attach(req)
        with pytest.raises(atom._WindowShortfall):
            await req.extensions["trace"]("http11.send_request_headers.started", {"request": req})
        assert permits == (2 if consume == "permit" else 1)
        assert fence.headers_remaining_ms is None
        assert fence.http_phase == "send_check"
