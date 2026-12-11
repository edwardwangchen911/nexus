from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from nexus.market.object_store import ProviderObjectIOUnavailable
from nexus.monitoring import durable_sec_host as host
from nexus.monitoring import durable_sec_research as bridge
from nexus.monitoring.durable_sec_contracts import SecRefreshProof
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
        self.info = {}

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
    assert result["items"] == [
        {
            "instrument_id": str(INSTRUMENT),
            "rule_id": str(RULE),
            "status": "sealed",
            "batch_id": str(BATCH),
        }
    ]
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
@pytest.mark.parametrize("earlier_work", [False, True])
async def test_first_bucket_only_excludes_issuers_with_an_earlier_preparation(
    monkeypatch, earlier_work
):
    from nexus.ops import agent_paper_formal, research_monitor

    settings, session, _, earlier_producer = setup(monkeypatch)
    settings.agent_paper_candidate_batch_id = UUID(int=33)
    session.scalar.side_effect = [UUID(int=31), UUID(int=32) if earlier_work else None]
    earlier_producer.return_value = None
    earlier = await invoke(settings)

    first_bucket_producer = AsyncMock()
    monkeypatch.setattr(host, "prepare_first_bucket_research", first_bucket_producer)
    monkeypatch.setattr(research_monitor, "load_host_settings", AsyncMock(return_value=settings))
    monkeypatch.setattr(
        agent_paper_formal, "require_formal_host_configuration_match", lambda *_: None
    )
    item = {
        "instrument_id": str(INSTRUMENT),
        "status": "refreshed",
        "operation_id": str(UUID(int=20)),
        "receipt_id": str(UUID(int=21)),
        "snapshot_id": str(UUID(int=22)),
        "snapshot_hash": "a" * 64,
    }
    await research_monitor.prepare_host_first_bucket_research(
        settings,
        account_id=ACCOUNT,
        calendar_authority_id=CALENDAR,
        scheduled_at=NOW,
        repo_root=Path("."),
        env_file=None,
        observations={
            "status": "refreshed",
            "sources": {
                "disclosure": {"status": "refreshed", "items": [item], "research_bridge": earlier},
            },
        },
    )

    if earlier_work:
        earlier_producer.assert_awaited_once()
        assert earlier["items"][0]["status"] == "empty"
        first_bucket_producer.assert_not_awaited()
    else:
        earlier_producer.assert_not_awaited()
        assert earlier["items"] == []
        first_bucket_producer.assert_awaited_once()
        assert first_bucket_producer.await_args.kwargs["proofs"][0].instrument_id == INSTRUMENT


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
        {
            "instrument_id": str(other_instrument),
            "rule_id": str(other_rule),
            "status": "sealed",
            "batch_id": str(BATCH),
        },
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
async def test_explicit_refresh_scope_cannot_open_other_candidates(monkeypatch):
    settings, _, _, producer = setup(monkeypatch)
    other = UUID(int=10)
    proof = SecRefreshProof(INSTRUMENT, UUID(int=20), UUID(int=21), UUID(int=22), "a" * 64)
    monkeypatch.setattr(refresh, "_scope", AsyncMock(return_value=(NOW, (INSTRUMENT, other))))
    verified = AsyncMock()
    monkeypatch.setattr(host, "_require_confirmed_refresh", verified)
    kwargs = dict(account_id=ACCOUNT, calendar_authority_id=CALENDAR, scheduled_at=NOW)
    assert (await host.prepare_registered_research(settings, **kwargs, confirmed_refreshes=()))[
        "items"
    ] == []
    producer.assert_not_awaited()
    with pytest.raises(ValueError, match="SEC_RESEARCH_REFRESH_RECEIPT_INVALID"):
        await host.prepare_registered_research(
            settings, **kwargs, confirmed_refreshes=(proof, proof)
        )
    producer.assert_not_awaited()
    await host.prepare_registered_research(settings, **kwargs, confirmed_refreshes=(proof,))
    assert verified.await_count == 1
    producer.assert_awaited_once()
    assert producer.await_args.kwargs["partial_refresh"] == (NOW, proof.snapshot_id)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [None, "unknown", "wrong_issuer", "wrong_bucket", "wrong_id"])
async def test_exact_same_bucket_refresh_receipt(monkeypatch, failure):
    from datetime import timedelta

    _, session, _, _ = setup(monkeypatch)
    now = NOW + timedelta(seconds=3)
    rule = SimpleNamespace(
        id=RULE, instrument_id=INSTRUMENT, account_id=ACCOUNT, issuer_cik="0001234567"
    )
    identity = UUID(int=70)
    proof = SecRefreshProof(INSTRUMENT, UUID(int=20), UUID(int=21), UUID(int=22), "a" * 64)
    claim_payload = {
        "account_id": str(ACCOUNT),
        "instrument_id": str(INSTRUMENT),
        "rule_id": str(RULE),
        "issuer_cik": "0007654321" if failure == "wrong_issuer" else rule.issuer_cik,
        "scheduled_at": (
            NOW - timedelta(minutes=5) if failure == "wrong_bucket" else NOW
        ).isoformat(),
        "feed": refresh.FEED,
        "operation_id": str(proof.operation_id),
        "durable_sec": True,
        "identity_snapshot_id": str(identity),
    }
    receipt = SimpleNamespace(
        id=UUID(int=99) if failure == "wrong_id" else proof.receipt_id,
        action=refresh.RESULT,
        occurred_at=now,
        created_at=now,
        payload={
            **claim_payload,
            "status": "refreshed",
            "snapshot_id": str(proof.snapshot_id),
            "snapshot_hash": proof.snapshot_hash,
        },
    )
    claim = SimpleNamespace(
        action=refresh.CLAIM, occurred_at=NOW, created_at=NOW, payload=claim_payload
    )
    session.scalars = AsyncMock(return_value=[claim] if failure == "unknown" else [claim, receipt])
    session.get = AsyncMock(
        return_value=SimpleNamespace(
            source=host.SOURCE,
            revision=proof.snapshot_hash,
            created_at=NOW,
            received_at=NOW,
            available_at=NOW,
            observed_at=NOW,
            payload={"index": claim_payload},
        )
    )
    monkeypatch.setattr(host, "current_identity", AsyncMock(return_value=identity))
    if failure is None:
        await host._require_confirmed_refresh(session, rule, proof, NOW, now)
        session.get.assert_awaited_once()
    else:
        with pytest.raises(host._BridgeGap, match="SEC_RESEARCH_REFRESH_RECEIPT_INVALID"):
            await host._require_confirmed_refresh(session, rule, proof, NOW, now)
        session.get.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [
        None,
        "reconciliation",
        "research_bridge",
        "bridge_storage",
        "price",
        "disclosure_partial",
        "disclosure_unknown",
        "disclosure_partial_unproved",
    ],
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
    first, second = (
        SecRefreshProof(UUID(int=n), UUID(int=n + 1), UUID(int=n + 2), UUID(int=n + 3), "a" * 64)
        for n in (20, 30)
    )

    async def reconcile(current, args):
        assert current is settings and args.action == "reconcile"
        calls.append("reconcile")
        if failure == "reconciliation":
            raise ValueError("MONITOR_HOST_SCOPE_CHANGED")
        return {"status": "reconciled", "recorded": 6}

    async def sec(*args, **kwargs):
        calls.append("sec")
        if failure in {"disclosure_partial", "disclosure_partial_unproved", "disclosure_unknown"}:
            items = [{"status": "failed", "instrument_id": str(UUID(int=40))}]
            for proof in (first, second):
                item = {
                    "status": "refreshed",
                    "instrument_id": str(proof.instrument_id),
                    "snapshot_id": str(proof.snapshot_id),
                    "snapshot_hash": proof.snapshot_hash,
                }
                if failure != "disclosure_partial_unproved":
                    item.update(
                        operation_id=str(proof.operation_id), receipt_id=str(proof.receipt_id)
                    )
                items.append(item)
            return {
                "status": "unknown" if failure == "disclosure_unknown" else "partial",
                "provider_requests": 2,
                "items": items,
            }
        return {"status": "refreshed", "provider_requests": 2}

    async def prepare(*args, **kwargs):
        calls.append("bridge")
        if failure in {"disclosure_partial", "disclosure_partial_unproved"}:
            assert kwargs["confirmed_refreshes"] == (
                (first, second) if failure == "disclosure_partial" else ()
            )
        else:
            assert kwargs["confirmed_refreshes"] is None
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
    assert calls == (
        ["reconcile", "sec", "price"]
        if failure == "disclosure_unknown"
        else ["reconcile", "sec", "bridge", "price"]
    )
    assert result["reconciliation"] == {"status": "reconciled", "recorded": 6}
    assert result["status"] == ("partial" if failure else "refreshed")
    if failure in {"disclosure_partial", "disclosure_partial_unproved", "disclosure_unknown"}:
        assert result["incomplete_sources"] == ("disclosure",)
        assert result["sources"]["disclosure"]["status"] == (
            "unknown" if failure == "disclosure_unknown" else "partial"
        )
        if failure == "disclosure_unknown":
            assert "research_bridge" not in result["sources"]["disclosure"]
        return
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
