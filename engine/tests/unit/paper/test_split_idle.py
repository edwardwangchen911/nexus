"""A published startup alone must never erase another execution or grant a new permission."""

import hashlib
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID

import pytest
from nexus.agents import sol_official_prices as prices
from nexus.paper import split_idle as gate
from nexus.paper.host_probe_state import MonitorReplacement, ResearchOnlyState

BEFORE = datetime(2026, 10, 15, tzinfo=UTC)
START = BEFORE + timedelta(minutes=15)
FROZEN = START + timedelta(hours=2)
EXIT = FROZEN + timedelta(minutes=4)
ACCOUNT, ATTEMPT, PRICE, PROBE = (UUID(int=i) for i in range(1, 5))
BASE = "a" * 64
CHANGE = "b" * 64
VERSION = "paper+" + "c" * 40
WORKER = f"agent-paper-loop-{ATTEMPT}:manual:{BASE}"


@pytest.fixture(autouse=True)
def legacy_schema(monkeypatch):
    monkeypatch.setattr(gate, "CURRENT_MIGRATION_HEAD", "0162_sdk_astra_budget")


def test_idle_proof_is_not_available_on_the_formal_manifest(monkeypatch):
    monkeypatch.setattr(gate, "CURRENT_MIGRATION_HEAD", "0168_formal_manifest")
    with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
        gate._evidence(_source())


def _source():
    names = set(gate._TABLES) | gate._SPECIAL
    names.update(f"other_{i}" for i in range(253 - len(names)))
    before = {name: [1, BASE] for name in names}
    after = {name: [1, BASE] for name in names}
    for name in ("audit_events", "idempotency_records"):
        before[name] = list(gate._digest([bytes.fromhex(BASE)]))
        after[name] = list(gate._digest([bytes.fromhex(BASE), bytes.fromhex(CHANGE)]))
    after["worker_heartbeats"] = [3, CHANGE]
    after["used_nonces"] = [23, CHANGE]
    doc = dict(
        proof=CHANGE,
        before_at=BEFORE.isoformat(),
        started_at=START.isoformat(),
        snapshot_at=FROZEN.isoformat(),
        split_identity=BASE,
        before_tables=before,
        frozen_tables=after,
    )
    original = MonitorReplacement(
        attempt=ATTEMPT,
        worker=WORKER,
        version=VERSION,
        digest=gate.idle_origin(BASE, doc),
        source_schema=gate._HEAD,
        exited_at=EXIT,
        source_is_research=True,
        sealed_history=BASE,
        source_exit_hash=CHANGE,
    )._asdict()
    return SimpleNamespace(**(original | {"idle_split": doc}))


@pytest.mark.parametrize(
    "field, bad",
    [
        ("source_schema", "0161"),
        ("attempt", UUID(int=0)),
        ("source_is_research", False),
        ("source_exit_hash", None),
        ("clean_stop", BASE),
        ("sdk_parent", object()),
        ("unpublished_monitor", (PROBE, BEFORE)),
        ("sealed_monitor_exit", True),
        ("exited_at", FROZEN),
        ("idle_split", None),
        ("idle_successor", {}),
    ],
)
def test_reject_mixed_lineage(field, bad):
    source = _source()
    setattr(source, field, bad)
    with pytest.raises(ValueError):
        gate._evidence(source)


@pytest.mark.parametrize(
    "field, bad",
    [
        ("proof", None),
        ("split_identity", "z" * 64),
        ("before_at", START.isoformat()),
        ("started_at", START.replace(tzinfo=None).isoformat()),
        ("snapshot_at", START.isoformat()),
        ("before_tables", {}),
        ("frozen_tables", None),
    ],
)
def test_reject_incomplete_or_inverted_receipts(field, bad):
    source = _source()
    source.idle_split[field] = bad
    with pytest.raises(ValueError):
        gate._evidence(source)


@pytest.mark.parametrize(
    "name, bad",
    [
        ("jobs", [1, CHANGE]),
        ("job_leases", [2, BASE]),
        ("agent_research_runs", [1, CHANGE]),
        ("single_monitor_increment_claims", [1, CHANGE]),
        ("research_stage_observation", [1, CHANGE]),
        ("agent_daily_budget_reservations", [1, CHANGE]),
        ("bark_sec_notice_permits", [1, CHANGE]),
        ("outbox_delivery_attempts", [True, BASE]),
        ("worker_heartbeats", [2, CHANGE]),
        ("idempotency_records", [3, CHANGE]),
        ("audit_events", [1, BASE]),
        ("other_2", [1, CHANGE]),
    ],
)
def test_reject_same_count_edit_or_unaccounted_append(name, bad):
    source = _source()
    source.idle_split["frozen_tables"][name] = bad
    with pytest.raises(ValueError):
        gate._evidence(source)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "corruption",
    [
        None,
        "missing_old",
        "edited_old",
        "edited_delta",
        "wrong_uuid",
        "extra_delta",
        "job_status",
    ],
)
async def test_reconstruct_old_and_current_sets_with_row_identity(corruption):
    info = gate._evidence(_source())
    live = [(name, 1, BASE) for name in gate._TABLES]
    if corruption == "job_status":
        live[live.index(("jobs", 1, BASE))] = ("jobs", 1, CHANGE)
    db = SimpleNamespace(execute=AsyncMock(side_effect=[live] + [[]] * (len(gate._GROUPS) - 1)))
    streams = []
    for delta in (PRICE, PROBE):
        rows = [(ACCOUNT, bytes.fromhex(BASE)), (delta, bytes.fromhex(CHANGE))]
        if corruption == "missing_old":
            rows.pop(0)
        elif corruption == "edited_old":
            rows[0] = (ACCOUNT, bytes.fromhex(CHANGE))
        elif corruption == "edited_delta":
            rows[1] = (delta, bytes.fromhex(BASE))
        elif corruption == "wrong_uuid":
            rows[1] = (ATTEMPT, bytes.fromhex(CHANGE))
        elif corruption == "extra_delta":
            rows.append(rows[1])
        stream = AsyncMock()
        stream.__aiter__.return_value = rows[::-1]
        streams.append(stream)
    db.stream = AsyncMock(side_effect=streams)
    if corruption:
        with pytest.raises(ValueError):
            await gate._verify_tables(db, info, PRICE, PROBE)
    else:
        await gate._verify_tables(db, info, PRICE, PROBE)
    for stream in streams[: db.stream.await_count]:
        stream.close.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "tamper",
    [
        None,
        "proof",
        "split_identity",
        "worker",
        "state",
        "scope",
        "stage",
    ],
)
async def test_verify_original_research_probe_and_managed_origin(monkeypatch, tamper):
    from nexus.ops import agent_paper_loop

    source = _source()
    state = ResearchOnlyState(
        operation_id=str(ATTEMPT),
        worker=WORKER,
        version=VERSION,
        started=START.isoformat(),
        recorded_at=START.isoformat(),
        split_identity=BASE,
        consecutive=0,
        total=0,
        stage="research_only_startup",
        reason="RESEARCH_ONLY_ACTIVE",
        stage_ms=0,
        elapsed_ms=0,
        clean_stop=BASE,
        source_hold=CHANGE,
        sealed_history=BASE,
        notifications_allowed=False,
    )
    if tamper == "proof":
        source.idle_split["proof"] = BASE
    elif tamper == "split_identity":
        source.idle_split["split_identity"] = CHANGE
    elif tamper == "worker":
        source.worker = "other"
    elif tamper == "state":
        state = state.model_copy(update={"total": 1})
    elif tamper == "stage":
        state = state.model_copy(update={"reason": "unknown"})
    monkeypatch.setattr(gate, "latest_probe_state", AsyncMock(return_value=state))
    monkeypatch.setattr(gate, "monitor_only_origin_hash", AsyncMock(return_value=BASE))
    monkeypatch.setattr(
        agent_paper_loop,
        "agent_paper_host_identity",
        Mock(return_value=("other" if tamper == "scope" else WORKER, VERSION)),
    )
    db = SimpleNamespace(execute=AsyncMock(return_value=SimpleNamespace(scalar_one=lambda: PROBE)))
    result = gate._identity(db, ACCOUNT, source, gate._evidence(source), Mock())
    if tamper:
        with pytest.raises(ValueError):
            await result
    else:
        assert await result == PROBE


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "tamper", [None, "rate_change", "actor", "digest", "action", "time", "chain"]
)
async def test_exact_successful_unchanged_price_check_only(monkeypatch, tamper):
    document = "\n".join(
        [
            "Prices per 1M tokens.",
            prices._LEGACY_CONTEXTS,
            prices._STANDARD,
            "|" + "|".join(prices._HEADER) + "|",
            "|---" * 11 + "|",
            "|" + prices.SOL_MODEL + "|$1" * 10 + "|",
        ]
    )
    payload = dict(
        started_at=START.isoformat(),
        publisher_effective_at=None,
        failure_code=None,
        source_document=document,
        source_url=prices.OFFICIAL_PRICE_URL,
        source_sha256=hashlib.sha256(document.encode()).hexdigest(),
        prices=prices.parse_standard_prices(document).model_dump(mode="json"),
        rate_change="unchanged",
    )
    row = SimpleNamespace(
        id=PRICE,
        payload=payload,
        created_at=START,
        occurred_at=FROZEN,
        action="platform.sol_standard_price_checked",
        actor_id="local:platform-profile",
        schema_version="sol_official_prices_v1",
    )
    if tamper == "rate_change":
        payload["rate_change"] = "changed"
    elif tamper == "actor":
        row.actor_id = "other"
    elif tamper == "action":
        row.action = "other"
    elif tamper == "time":
        row.occurred_at = EXIT
    elif tamper == "digest":
        payload["source_sha256"] = BASE
    check = AsyncMock(side_effect=ValueError if tamper == "chain" else None)
    monkeypatch.setattr(gate, "_require_canonical_audit_event", check)
    db = SimpleNamespace(scalars=AsyncMock(return_value=SimpleNamespace(one=lambda: row)))
    result = gate._price_check(db, gate._evidence(_source()))
    if tamper:
        with pytest.raises(ValueError):
            await result
    else:
        assert await result == PRICE
        check.assert_awaited_once_with(db, row)


@pytest.mark.asyncio
@pytest.mark.parametrize("tamper", [None, "rules", "permit", "expiry", "enable", "release"])
async def test_all_existing_holds_grants_and_prerequisite_release(monkeypatch, tamper):
    rules = [SimpleNamespace(id=k, instrument_id=k) for k in range(3)]
    if tamper == "rules":
        rules[0].instrument_id = 2
    db = SimpleNamespace(execute=AsyncMock(return_value=SimpleNamespace(all=lambda: rules)))
    permits = [SimpleNamespace(id=k, until_revoked=True, expires_at=None) for k in range(3)]
    enabled = [SimpleNamespace(permit_id=k) for k in range(3)]
    if tamper == "permit":
        permits[2] = None
    elif tamper == "expiry":
        permits[1].expires_at = EXIT
    elif tamper == "enable":
        enabled[1].permit_id = 0
    monkeypatch.setattr(gate, "read_active_permit", AsyncMock(side_effect=permits))
    monkeypatch.setattr(gate, "read_observation_enable", AsyncMock(side_effect=enabled))
    release = AsyncMock(return_value=None if tamper == "release" else ATTEMPT)
    monkeypatch.setattr(gate, "disposed_cycle", release)
    if tamper:
        with pytest.raises(ValueError):
            await gate._authorities(db, ACCOUNT, True)
    else:
        await gate._authorities(db, ACCOUNT, True)
        release.assert_awaited_once_with(db, account=ACCOUNT, read_only=True)


def _held_source(fault="ok"):
    source = _source()
    doc = source.idle_split
    prior = ResearchOnlyState(
        operation_id=str(ATTEMPT),
        worker=WORKER,
        version=VERSION,
        started=START.isoformat(),
        recorded_at=START.isoformat(),
        split_identity=BASE,
        consecutive=0,
        total=0,
        stage="research_only_startup",
        reason="RESEARCH_ONLY_ACTIVE",
        stage_ms=0,
        elapsed_ms=0,
        clean_stop=BASE,
        source_hold=CHANGE,
        sealed_history=BASE,
        notifications_allowed=False,
    )
    hold = gate.AstraIntakeHold.model_validate(
        dict(
            prior.model_dump(),
            prior=prior,
            stage="astra_admission",
            consecutive=1,
            total=1,
            held_at=(START + timedelta(minutes=5)).isoformat(),
            next_slot_only=False,
            reason="RESEARCH_PROCESS_UNAVAILABLE",
        )
    )
    if fault != "price":
        doc["frozen_tables"]["audit_events"] = doc["before_tables"]["audit_events"]
    if fault != "chain":
        source.digest = gate.idle_origin(BASE, {**doc, "contract": "published_held_v2"})
    doc.update(contract="published_held_v2", held=hold.model_dump())
    return source, hold


@pytest.mark.parametrize(
    "fault", ["ok", "price", "prior", "reason", "next", "head", "frozen", "chain"]
)
@pytest.mark.asyncio
async def test_unavailable_child_requires_original_hold_and_no_new_audit(monkeypatch, fault):
    from nexus.ops import agent_paper_loop

    source, hold = _held_source(fault)
    prior = hold.prior
    doc = source.idle_split
    if fault == "prior":
        doc["held"]["prior"]["stage"] = "wrong"
    if fault == "reason":
        doc["held"]["reason"] = "ASTRA_SUBSCRIPTION_UNCONFIRMED"
    if fault == "next":
        doc["held"]["next_slot_only"] = True
    if fault == "frozen":
        doc["held"]["held_at"] = FROZEN.isoformat()
    monkeypatch.setattr(
        gate, "latest_probe_state", AsyncMock(return_value=prior if fault == "head" else hold)
    )
    monkeypatch.setattr(gate, "monitor_only_origin_hash", AsyncMock(return_value=BASE))
    monkeypatch.setattr(
        agent_paper_loop, "agent_paper_host_identity", Mock(return_value=(WORKER, VERSION))
    )
    db = SimpleNamespace(execute=AsyncMock(return_value=SimpleNamespace(scalar_one=lambda: PROBE)))
    if fault != "ok":
        with pytest.raises(ValueError):
            await gate._identity(db, ACCOUNT, source, gate._evidence(source), Mock())
    else:
        assert await gate._identity(db, ACCOUNT, source, gate._evidence(source), Mock()) == PROBE
        assert db.execute.await_args.args[1]["probe_schema"] == gate.ASTRA_SCHEMA


@pytest.mark.parametrize(
    "fault",
    [
        "ok",
        "wrong_kind",
        "wrong_previous",
        "premature",
        "missing_primary",
        "new_job",
        "old_edit",
        "usage",
        "grant",
        "notification",
        "extra_probe",
        "audit",
        "no_hold",
        "after_exit",
    ],
)
def test_observed_exit_requires_post_snapshot_and_exact_business_delta(fault):
    source = _source()
    doc = source.idle_split
    prior = ResearchOnlyState(
        operation_id=str(ATTEMPT),
        worker=WORKER,
        version=VERSION,
        started=START.isoformat(),
        recorded_at=START.isoformat(),
        split_identity=BASE,
        consecutive=0,
        total=0,
        stage="research_only_startup",
        reason="RESEARCH_ONLY_ACTIVE",
        stage_ms=0,
        elapsed_ms=0,
        clean_stop=BASE,
        source_hold=CHANGE,
        sealed_history=BASE,
        notifications_allowed=False,
    )
    held = dict(
        prior.model_dump(),
        prior=prior.model_dump(),
        stage="astra_admission",
        total=1,
        consecutive=1,
        held_at=FROZEN.isoformat(),
        next_slot_only=False,
        reason="RESEARCH_PROCESS_UNAVAILABLE",
    )
    doc.update(
        contract=gate.OBSERVED,
        held=held,
        previous=str(PROBE),
        snapshot_at=(EXIT + timedelta(minutes=7)).isoformat(),
    )
    before, after = doc["before_tables"], doc["frozen_tables"]
    for name in ("data_artifacts", "data_snapshots"):
        if name not in before:
            old = next(k for k in before if k.startswith("other_"))
            before[name], after[name] = before.pop(old), after.pop(old)
    for name, count in {**gate.APPENDS, "worker_heartbeats": 3}.items():
        after[name] = [before[name][0] + count, CHANGE]
    if fault == "ok":
        assert gate._evidence(source).previous == PROBE
        assert gate.idle_origin(BASE, doc) != gate.idle_origin(
            BASE, dict(doc, contract="published_held_v2")
        )
        return
    mutations = {
        "missing_primary": "sec_discovery_checks",
        "new_job": "jobs",
        "usage": "agent_daily_budget_reservations",
        "grant": "bark_sec_notice_permits",
        "notification": "outbox_events",
        "extra_probe": "idempotency_records",
        "audit": "audit_events",
    }
    if fault in mutations:
        name = mutations[fault]
        after[name] = [after[name][0] + (-1 if fault == "missing_primary" else 1), CHANGE]
    if fault == "wrong_kind":
        doc["contract"] = "published_held_v2"
    if fault == "wrong_previous":
        doc["previous"] = str(ATTEMPT)
    if fault == "premature":
        doc["snapshot_at"] = FROZEN.isoformat()
    if fault == "old_edit":
        after["agent_research_runs"] = [before["agent_research_runs"][0], CHANGE]
    if fault == "no_hold":
        doc["held"] = None
    if fault == "after_exit":
        held["held_at"] = EXIT.isoformat()
    with pytest.raises(ValueError):
        gate._evidence(source)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault", ["ok", "reloaded", "archive", "synthesis", "direct", "different", "mixed"]
)
async def test_archived_idle_parent_reloads_original_and_uses_wrapped_hash(monkeypatch, fault):
    from nexus.ops import agent_paper_loop, astra_subscription

    source, hold = _held_source()
    parent = MonitorReplacement(**vars(source))
    cfg = Mock(spec=gate.EngineSettings, agent_paper_account_id=ACCOUNT)
    db = SimpleNamespace(
        info={"engine_settings": cfg},
        execute=AsyncMock(return_value=SimpleNamespace(scalar_one=lambda: PROBE)),
    )
    monkeypatch.setattr(astra_subscription, "sdk_configured", lambda cfg: True)
    monkeypatch.setattr(
        agent_paper_loop, "agent_paper_host_identity", lambda *a, **k: (WORKER, VERSION)
    )
    monkeypatch.setattr(
        gate,
        "load_idle_exit",
        Mock(return_value=None if fault == "reloaded" else source.idle_split),
    )
    monkeypatch.setattr(
        gate,
        "inspect_research_exit_synthesis_hold",
        AsyncMock(return_value=object() if fault == "synthesis" else None),
    )
    monkeypatch.setattr(
        gate,
        "_archived_probe_state",
        AsyncMock(return_value=hold.prior if fault == "archive" else hold),
    )
    origin = AsyncMock(return_value=CHANGE if fault == "different" else BASE)
    monkeypatch.setattr(gate, "_monitor_only_origin_hash", origin)
    monkeypatch.setattr(gate, "latest_probe_state", AsyncMock(side_effect=AssertionError))
    if fault == "direct":
        parent = parent._replace(digest=BASE)
    if fault == "mixed":
        parent = parent._replace(unpublished_pair=((PRICE, START), (PROBE, EXIT)))
    if fault != "ok":
        with pytest.raises(ValueError, match=gate._BLOCK):
            await gate.validate_idle_parent(db, ACCOUNT, parent)
    else:
        await gate.validate_idle_parent(db, ACCOUNT, parent)
        assert origin.await_args.kwargs["historical"] is True
        assert origin.await_args.kwargs["state"] == hold
        assert origin.await_args.kwargs["source_exit_hash"] == CHANGE


@pytest.mark.parametrize(
    "fault", ["ok", "wrong_id", "parent", "self", "missing", "extra", "mixed", "wrong_version"]
)
def test_successor_binding_has_one_distinct_rejected_attempt(monkeypatch, fault):
    from nexus.ops import agent_paper_loop

    parent = MonitorReplacement(**vars(_held_source()[0]))
    monitor = f"agent-paper-loop-{PRICE}:manual:{BASE}"
    monkeypatch.setattr(
        agent_paper_loop, "agent_paper_host_identity", lambda *a, **k: (monitor, VERSION)
    )
    source = MonitorReplacement(
        attempt=PRICE,
        worker=monitor,
        version=VERSION,
        digest=CHANGE,
        source_schema=gate._HEAD,
        exited_at=EXIT + timedelta(minutes=5),
        sealed_history=BASE,
        sealed_monitor_exit=True,
        sdk_parent=parent,
    )
    proof = {"binding": BASE, "rejected": str(PROBE), "exit_hash": CHANGE}
    if fault in {"wrong_id", "parent", "self"}:
        proof["rejected"] = {"wrong_id": PROBE.hex, "parent": str(ATTEMPT), "self": str(PRICE)}[
            fault
        ]
    elif fault == "missing":
        del proof["exit_hash"]
    elif fault == "extra":
        proof["new"] = CHANGE
    elif fault == "mixed":
        source = source._replace(idle_split=parent.idle_split)
    elif fault == "wrong_version":
        source = source._replace(version="paper+" + "d" * 40)
    record = SimpleNamespace(
        **(
            source._asdict()
            | {"idle_successor": proof, "allows_proven_natural_monitor_holds": True}
        )
    )
    if fault == "ok":
        assert gate._successor_identity(record, parent, ACCOUNT, Mock()) == PROBE
    else:
        with pytest.raises(ValueError):
            gate._successor_identity(record, parent, ACCOUNT, Mock())


@pytest.mark.parametrize(
    "fault",
    [
        "ok",
        "edited_table",
        "snapshot",
        "missing",
        "duplicate",
        "edited_parent",
        "new_audit",
        "ordinary",
    ],
)
@pytest.mark.asyncio
async def test_successor_reconstructs_frozen_and_prior_sets_with_only_one_new_probe(fault):
    info = gate._evidence(_held_source()[0])
    groups = [[(name, *info.current[name]) for name in gate._TABLES]] + [[]] * (
        len(gate._GROUPS) - 1
    )
    for manifest in (info.prior, info.current):
        del manifest["other_0"]
        manifest["data_snapshots"] = gate._digest([bytes.fromhex(BASE)])
    groups.append([(ACCOUNT, bytes.fromhex(CHANGE if fault == "snapshot" else BASE))])
    extra = sorted(info.current.keys() - set(gate._TABLES) - gate._SPECIAL - {"data_snapshots"})
    for i in range(0, len(extra), 16):
        groups.append(
            [(name, 1, CHANGE if fault == "edited_table" else BASE) for name in extra[i : i + 16]]
        )
    audit, probes = AsyncMock(), AsyncMock()
    audit.__aiter__.return_value = [(ACCOUNT, bytes.fromhex(BASE))] * (
        2 if fault == "new_audit" else 1
    )
    probes.__aiter__.return_value = [
        (ACCOUNT, bytes.fromhex(BASE)),
        (PROBE, bytes.fromhex(BASE if fault == "edited_parent" else CHANGE)),
    ] + [(PRICE, bytes.fromhex(BASE))] * {"duplicate": 2, "missing": 0}.get(fault, 1)
    db = SimpleNamespace(
        execute=AsyncMock(side_effect=groups), stream=AsyncMock(side_effect=[audit, probes])
    )
    verify = gate._verify_tables(
        db, info, None, PROBE, successor_probe=None if fault == "ordinary" else PRICE
    )
    if fault == "ok":
        await verify
        assert db.execute.await_count == len(groups)
    else:
        with pytest.raises(ValueError):
            await verify


@pytest.mark.parametrize(
    "fault",
    ["ok", "usage", "lease", "notification", "research", "heartbeat", "outbox", "unknown", "late"],
)
def test_held_stop_requires_frozen_research_and_no_unexplained_effects(fault):
    source, _ = _held_source()
    doc = source.idle_split
    doc.update(exit_status=75, calendar=str(ATTEMPT))
    tables = doc["frozen_tables"]
    tables["worker_heartbeats"] = [2, CHANGE]
    tables["jobs"] = [3, CHANGE]
    if fault == "ok":
        assert gate._evidence(source).calendar == ATTEMPT
        return
    if fault == "late":
        doc["snapshot_at"] = EXIT.isoformat()
    elif fault == "unknown":
        doc["exit_status"] = 1
    else:
        table = {
            "usage": "agent_daily_budget_reservations",
            "lease": "research_stage_authorization",
            "notification": "bark_sec_notice_permits",
            "research": "agent_research_runs",
            "heartbeat": "worker_heartbeats",
            "outbox": "outbox_delivery_attempts",
        }[fault]
        tables[table] = [3, CHANGE]
    with pytest.raises(ValueError):
        gate._evidence(source)
