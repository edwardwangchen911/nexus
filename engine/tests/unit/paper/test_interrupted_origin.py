from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from nexus.ops import split_exit_evidence as evidence
from nexus.paper import host_probe_state as host
from nexus.paper import interrupted_origin as guard

_HASH = "a" * 64
_DIRECT = "b" * 64


@pytest.fixture
def example(monkeypatch):
    account, old, new = uuid4(), uuid4(), uuid4()
    worker = f"agent-paper-loop-{old}:manual:{_HASH}"
    start = guard._LAST - timedelta(minutes=36)
    version = "protocol+" + guard._REVISION
    prior = host.ResearchOnlyState(
        operation_id=str(old),
        worker=worker,
        version=version,
        started=start.isoformat(),
        recorded_at=start.isoformat(),
        consecutive=0,
        total=0,
        stage="research_only_startup",
        reason="RESEARCH_ONLY_ACTIVE",
        stage_ms=0,
        elapsed_ms=0,
        clean_stop=_HASH,
        source_hold=_DIRECT,
        sealed_history=_HASH,
        notifications_allowed=False,
        split_identity=_DIRECT,
    )
    state = host.AstraIntakeHold.model_validate(
        dict(
            prior.model_dump(),
            prior=prior,
            held_at=(start + timedelta(minutes=2)).isoformat(),
            stage="astra_admission",
            reason="RESEARCH_PROCESS_UNAVAILABLE",
            total=1,
            consecutive=1,
            next_slot_only=False,
        )
    )
    proof = dict(contract=evidence.INTERRUPTED, proof=_HASH, held=state.model_dump(mode="json"))
    origin = evidence.idle_origin(_DIRECT, proof)
    a = host.MonitorSynthesisAncestry(
        old,
        worker,
        version,
        guard._LAST + timedelta(seconds=158),
        _HASH,
        origin,
        new,
        _HASH,
        origin,
        old,
        _DIRECT,
    )
    monkeypatch.setattr(evidence, "load_idle_exit", Mock(return_value=proof))
    monkeypatch.setattr(guard, "_archived_probe_state", AsyncMock(return_value=state))
    monkeypatch.setattr(guard, "_monitor_only_origin_hash", AsyncMock(return_value=_DIRECT))
    monkeypatch.setattr(host, "monitor_only_origin_hash", AsyncMock(return_value=_HASH))
    db = SimpleNamespace(scalar=AsyncMock(return_value=False))
    return db, dict(
        account=account,
        source=a,
        monitor=new,
        stopped=guard._LAST + timedelta(hours=1),
        schema="0162_sdk_astra_budget",
        seal=_HASH,
        direct=_HASH,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        "ok",
        "missing",
        "v4",
        "different_proof",
        "wrong_marker",
        "changed_origin",
        "heartbeat",
        "late_claim",
        "late_result",
        "unknown",
        "changed_source",
        "wrong_monitor",
        "wrong_archive",
        "missing_receipt",
        "stripped",
    ],
)
async def test_clean_stop_rechecks_only_its_interrupted_source(example, case):
    db, kwargs = example
    a = kwargs["source"]
    assert guard.interrupted_source(a)
    assert not guard.interrupted_source(a._replace(root_version="other"))
    assert not guard.interrupted_source(
        a._replace(root_exited_at=guard._LAST + timedelta(minutes=5))
    )
    digest = await guard.bind_interrupted_origin(db, **kwargs)
    assert digest != kwargs["direct"]
    evidence.load_idle_exit.assert_called_once_with(
        account=kwargs["account"],
        attempt=a.root_attempt,
        revision=guard._REVISION,
        exit_hash=a.root_exit_hash,
        exited_at=a.root_exited_at,
        binding_seal=_HASH,
    )
    params = guard._monitor_only_origin_hash.await_args.kwargs
    assert (
        params["historical"]
        and params["operation_id"] == a.root_attempt
        and params["worker"] == a.root_worker
    )
    assert params["exited_at"] == a.root_exited_at
    assert db.scalar.await_args.args[1]["owner"] == str(a.root_attempt)
    if case == "missing":
        evidence.load_idle_exit.return_value = None
    if case == "v4":
        evidence.load_idle_exit.return_value["contract"] = evidence.HELD_OBSERVED
    if case == "different_proof":
        evidence.load_idle_exit.return_value["proof"] = _DIRECT
    if case == "wrong_marker":
        evidence.load_idle_exit.return_value["held"] = {}
    if case == "changed_origin":
        guard._monitor_only_origin_hash.return_value = _HASH
    if case in {"heartbeat", "late_claim"}:
        guard._monitor_only_origin_hash.side_effect = ValueError(host.INVALID)
    if case == "late_result":
        db.scalar.return_value = True
    if case == "unknown":
        db.scalar.return_value = None
    if case == "changed_source":
        a = a._replace(parent_source=uuid4())
    if case == "wrong_monitor":
        a = a._replace(first_activation=uuid4())
    if case == "wrong_archive":
        a = a._replace(parent_digest=_DIRECT)
    if case == "missing_receipt":
        a = a._replace(root_exit_hash=None)
    replacement = host.MonitorReplacement(
        kwargs["monitor"],
        "monitor",
        "version",
        digest,
        source_schema=kwargs["schema"],
        exited_at=kwargs["stopped"],
        sealed_history=_HASH,
        clean_stop=_DIRECT,
        interrupted=None if case == "stripped" else a,
    )
    if case == "ok":
        await host._require_replacement_origin(db, kwargs["account"], replacement)
        assert evidence.load_idle_exit.call_count == 2 and db.scalar.await_count == 2
    else:
        with pytest.raises(ValueError):
            await host._require_replacement_origin(db, kwargs["account"], replacement)
