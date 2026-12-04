from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from nexus.market.object_store import ProviderObjectIOUnavailable
from nexus.monitoring import durable_sec_host as host
from nexus.monitoring import durable_sec_research as bridge
from nexus.ops import monitor_disclosure_refresh as refresh

ACCOUNT, INSTRUMENT, RULE, BATCH, CALENDAR = (UUID(int=i) for i in range(1, 6))
NOW = datetime(2026, 11, 17, 15, tzinfo=UTC)


@asynccontextmanager
async def context(*args, **kwargs):
    yield


class Session:
    def __init__(self, *, commit_failure=None):
        self.scalar = AsyncMock(return_value=UUID(int=8))
        self.commit_failure = commit_failure

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return None

    @asynccontextmanager
    async def begin(self):
        yield
        if self.commit_failure:
            raise self.commit_failure


class Factory:
    def __init__(self, session):
        self.session = session
        self.kw = {"bind": SimpleNamespace(dispose=AsyncMock())}

    def __call__(self):
        return self.session


def setup(monkeypatch):
    session = Session()
    factory = Factory(session)
    monkeypatch.setattr("nexus.persistence.session.session_factory", lambda _: factory)
    monkeypatch.setattr("nexus.paper.account_transaction_turn.account_transaction_turn", context)
    monkeypatch.setattr("nexus.agents.research_maintenance.require_research_open", lambda: None)
    monkeypatch.setattr("nexus.paper.host_probe_state.require_host_admitting", AsyncMock())
    monkeypatch.setattr(refresh, "_scope", AsyncMock(return_value=(NOW, (INSTRUMENT,))))
    monkeypatch.setattr(host, "registered_rule", AsyncMock(return_value=SimpleNamespace(id=RULE)))
    monkeypatch.setattr(host, "_lock", AsyncMock())
    monkeypatch.setattr(host, "rule_state", AsyncMock(return_value="active"))
    producer = AsyncMock(return_value=SimpleNamespace(id=BATCH))
    monkeypatch.setattr(bridge, "prepare_durable_sec_research_batch", producer)
    settings = SimpleNamespace(
        agent_paper_cycle_enabled=True,
        agent_paper_formal_model_config_id=UUID(int=9),
        agent_paper_account_id=ACCOUNT,
    )
    return settings, session, factory, producer


async def invoke(settings):
    return await host.prepare_registered_research(
        settings, account_id=ACCOUNT, calendar_authority_id=CALENDAR, scheduled_at=NOW
    )


@pytest.mark.asyncio
async def test_normal_helper_reuses_producer_without_dispatch(monkeypatch):
    settings, _, factory, producer = setup(monkeypatch)
    result = await invoke(settings)
    assert result["items"] == [{"rule_id": str(RULE), "status": "sealed", "batch_id": str(BATCH)}]
    assert result["model_requests"] == result["provider_requests"] == 0
    assert result["job_created"] is False
    producer.assert_awaited_once()
    factory.kw["bind"].dispose.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["paused", "revoked"])
async def test_inactive_never_falls_back(monkeypatch, state):
    settings, _, _, producer = setup(monkeypatch)
    monkeypatch.setattr(host, "rule_state", AsyncMock(return_value=state))
    assert (await invoke(settings))["items"][0]["status"] == "inactive"
    producer.assert_not_awaited()


@pytest.mark.asyncio
async def test_no_earlier_saved_event_has_no_producer(monkeypatch):
    settings, session, _, producer = setup(monkeypatch)
    session.scalar.return_value = None
    assert (await invoke(settings))["items"] == []
    producer.assert_not_awaited()


@pytest.mark.asyncio
async def test_expired_plan_blocks_bridge_only(monkeypatch):
    settings, _, _, producer = setup(monkeypatch)
    producer.side_effect = ValueError("MONITOR_AWAITING_RECONCILIATION")
    assert (await invoke(settings))["items"][0]["status"] == "blocked"


@pytest.mark.asyncio
@pytest.mark.parametrize("code", ["OBJECT_IO_SATURATED", "OBJECT_IO_DEADLINE_EXCEEDED"])
async def test_bridge_storage_read_failure_is_isolated_to_one_instrument(monkeypatch, code):
    settings, _, _, producer = setup(monkeypatch)
    other_instrument, other_rule = UUID(int=10), UUID(int=11)
    monkeypatch.setattr(
        refresh, "_scope", AsyncMock(return_value=(NOW, (INSTRUMENT, other_instrument)))
    )
    monkeypatch.setattr(
        host,
        "registered_rule",
        AsyncMock(side_effect=[SimpleNamespace(id=RULE), SimpleNamespace(id=other_rule)]),
    )
    producer.side_effect = [ProviderObjectIOUnavailable(code), SimpleNamespace(id=BATCH)]

    result = await invoke(settings)

    assert result["status"] == "partial"
    assert result["items"] == [
        {"instrument_id": str(INSTRUMENT), "status": "unavailable", "reason": code},
        {"rule_id": str(other_rule), "status": "sealed", "batch_id": str(BATCH)},
    ]
    assert result["model_requests"] == result["provider_requests"] == 0
    assert result["job_created"] is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        ValueError("MONITOR_AWAITING_RECONCILIATION"),
        ProviderObjectIOUnavailable("OBJECT_IO_SATURATED"),
    ],
)
async def test_commit_failure_is_never_expected_material_gap(monkeypatch, error):
    settings, session, factory, producer = setup(monkeypatch)

    async def committed(*args, **kwargs):
        session.commit_failure = error
        return SimpleNamespace(id=BATCH)

    producer.side_effect = committed
    with pytest.raises(type(error), match=str(error)):
        await invoke(settings)
    factory.kw["bind"].dispose.assert_awaited_once()


@pytest.mark.asyncio
async def test_unknown_producer_error_propagates(monkeypatch):
    settings, _, _, producer = setup(monkeypatch)
    producer.side_effect = ValueError("DURABLE_SEC_PENDING_BATCH_CONFLICT")
    with pytest.raises(ValueError, match="DURABLE_SEC_PENDING_BATCH_CONFLICT"):
        await invoke(settings)


@pytest.mark.asyncio
async def test_no_rule_preserves_legacy_path(monkeypatch):
    settings, _, _, producer = setup(monkeypatch)
    monkeypatch.setattr(host, "registered_rule", AsyncMock(return_value=None))
    assert (await invoke(settings))["items"] == []
    producer.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure", [None, "reconciliation", "research_bridge", "bridge_storage", "price"]
)
async def test_normal_host_preparation_bridges_after_sec_before_price(
    monkeypatch, tmp_path, failure
):
    from datetime import timedelta

    from nexus.ops import monitor_price_refresh, research_monitor
    from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD

    settings, session, factory, _ = setup(monkeypatch)
    settings.database_url = "postgresql+asyncpg://test:test@127.0.0.1:56279/test"
    session.execute = AsyncMock()
    session.scalar.side_effect = [CURRENT_MIGRATION_HEAD, NOW]
    monkeypatch.setattr(research_monitor, "session_factory", lambda _: factory)
    monkeypatch.setattr(
        "nexus.paper.agent_cycle_authority.load_agent_paper_service_calendar_authority",
        AsyncMock(
            return_value=SimpleNamespace(
                market_open_at=NOW - timedelta(hours=1), market_close_at=NOW + timedelta(hours=1)
            )
        ),
    )
    calls = []

    async def reconcile(current, args):
        assert current is settings and args.action == "reconcile"
        calls.append("reconcile")
        if failure == "reconciliation":
            raise ValueError("MONITOR_HOST_SCOPE_CHANGED")
        return {"status": "reconciled", "recorded": 6}

    async def sec(*args, **kwargs):
        calls.append("sec")
        return {"status": "refreshed", "provider_requests": 2}

    async def prepare(*args, **kwargs):
        calls.append("bridge")
        if failure == "research_bridge":
            raise OSError("private bridge details")
        if failure == "bridge_storage":
            return {
                "status": "partial",
                "items": [{"status": "unavailable", "reason": "OBJECT_IO_SATURATED"}],
            }
        return {"items": [{"status": "blocked", "reason": "MONITOR_AWAITING_RECONCILIATION"}]}

    async def price(*args, **kwargs):
        calls.append("price")
        if failure == "price":
            raise OSError("private market details")
        return {"status": "refreshed", "provider_requests": 0}

    monkeypatch.setattr(refresh, "refresh_disclosure_observations", sec)
    monkeypatch.setattr(host, "prepare_registered_research", prepare)
    monkeypatch.setattr(monitor_price_refresh, "refresh_price_observations", price)
    monkeypatch.setattr(research_monitor, "run", reconcile)
    monkeypatch.setattr(
        "nexus.ops.sec_atom_candidates.refresh_candidates",
        AsyncMock(return_value={"status": "skipped", "provider_requests": 0}),
    )
    if failure == "reconciliation":
        with pytest.raises(ValueError, match="MONITOR_HOST_SCOPE_CHANGED"):
            await research_monitor.refresh_configured_observations(
                settings,
                calendar_authority_id=CALENDAR,
                environment={},
                repo_root=tmp_path,
                scheduled_at=NOW,
            )
        assert calls == ["reconcile"]
        return
    result = await research_monitor.refresh_configured_observations(
        settings,
        calendar_authority_id=CALENDAR,
        environment={},
        repo_root=tmp_path,
        scheduled_at=NOW,
    )
    assert calls == ["reconcile", "sec", "bridge", "price"]
    assert result["reconciliation"] == {"status": "reconciled", "recorded": 6}
    assert result["status"] == ("partial" if failure else "refreshed")
    assert result["sources"]["disclosure"]["status"] == "refreshed"
    assert result["sources"]["disclosure"]["provider_requests"] == 2
    bridge = result["sources"]["disclosure"]["research_bridge"]
    if failure == "research_bridge":
        assert bridge["status"] == "unknown"
        assert "private bridge details" not in repr(result)
    elif failure == "bridge_storage":
        assert bridge["items"][0]["status"] == "unavailable"
    else:
        assert bridge["items"][0]["status"] == "blocked"
    assert result["provider_requests"] == (None if failure == "price" else 2)
    reason = "research_bridge" if failure == "bridge_storage" else failure
    assert result["incomplete_sources"] == ((reason,) if reason else ())
