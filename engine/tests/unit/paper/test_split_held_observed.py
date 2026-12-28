"""Exact 373→374→375 audit replay over in-memory synthetic statements, no provider calls."""

import hashlib
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from nexus.audit.canonical import AuditChainInput, audit_event_hash, canonical_audit_event
from nexus.paper import split_held_observed as multi
from nexus.paper import split_idle as gate
from nexus.paper.host_probe_state import (
    AstraIntakeHold,
    MonitorOnlyState,
    MonitorReplacement,
    ResearchOnlyState,
)
from nexus.persistence.models.data import DataArtifact, DataSnapshot
from nexus.persistence.models.runtime import AuditEvent
from nexus.persistence.models.sec_monitor import SecMonitorRule
from nexus.research.sec_disclosure_index import SecDisclosureIndex

ACCOUNT, CALENDAR, FIRST, PREVIOUS, HOST, NEXT = (UUID(int=i) for i in range(1, 7))
VERSION = "paper+" + "a" * 40
HASH = "a" * 64
CHANGE = "b" * 64
SECOND = timedelta(seconds=1)


def worker(attempt):
    return f"agent-paper-loop-{attempt}:manual:{HASH}"


@pytest.fixture
def case(monkeypatch):
    monkeypatch.setattr(gate, "CURRENT_MIGRATION_HEAD", "0162_sdk_astra_budget")
    # Always test the whole closed session even when today's session is still open.
    for name in ("_FIRST", "_ORDINARY", "_CLOSE"):
        monkeypatch.setattr(multi, name, getattr(multi, name).replace(year=2025))
    monkeypatch.setattr(multi, "_SLOTS", tuple(v.replace(year=2025) for v in multi._SLOTS))
    start = multi._ORDINARY - 90 * SECOND
    prior = ResearchOnlyState(
        operation_id=str(HOST),
        worker=worker(HOST),
        version=VERSION,
        started=start.isoformat(),
        recorded_at=(start + 20 * SECOND).isoformat(),
        split_identity=HASH,
        consecutive=0,
        total=0,
        stage="research_only_startup",
        reason="RESEARCH_ONLY_ACTIVE",
        stage_ms=0,
        elapsed_ms=0,
        clean_stop=HASH,
        source_hold=CHANGE,
        sealed_history=HASH,
        notifications_allowed=False,
    )
    hold = AstraIntakeHold.model_validate(
        dict(
            prior.model_dump(),
            prior=prior,
            held_at=(multi._ORDINARY + 107 * SECOND).isoformat(),
            stage="astra_admission",
            reason="RESEARCH_PROCESS_UNAVAILABLE",
            total=1,
            consecutive=1,
            next_slot_only=False,
        )
    )
    monitor = MonitorOnlyState(
        worker=worker(PREVIOUS),
        version=VERSION,
        started=(multi._FIRST - 80 * SECOND).isoformat(),
        operation_id=str(PREVIOUS),
        recorded_at=(multi._FIRST - 20 * SECOND).isoformat(),
        consecutive=1,
        total=1,
        reason="RESEARCH_SETTLEMENT_HOLD",
        stage="monitor_only_startup",
        stage_ms=0,
        elapsed_ms=0,
        admitting=False,
    )
    names = set(gate._TABLES) | gate._SPECIAL | multi._APPEND
    names.update(f"extra_{i}" for i in range(253 - len(names)))
    old = {k: [10, HASH] for k in names}
    new = old.copy()
    for n, added in dict(
        audit_events=141 * 4 + 5,
        idempotency_records=2,
        worker_heartbeats=3,
        data_artifacts=180,
        data_snapshots=143,
        sec_discovery_checks=141,
    ).items():
        new[n] = [10 + added, CHANGE]
    doc = dict(
        contract=multi.CONTRACT,
        proof=CHANGE,
        split_identity=HASH,
        held=hold.model_dump(),
        started_at=start.isoformat(),
        before_at=(multi._FIRST - 120 * SECOND).isoformat(),
        snapshot_at=(multi._CLOSE + 30 * SECOND).isoformat(),
        before_tables=old,
        frozen_tables=new,
        predecessor=str(FIRST),
        previous=str(PREVIOUS),
        calendar=str(CALENDAR),
        monitor_started_at=monitor.started,
        monitor_exited_at=(start - 15 * SECOND).isoformat(),
        activated_at=(start + 5 * SECOND).isoformat(),
        monitor_revision=VERSION[-40:],
        stopped_at=(multi._CLOSE + 90 * SECOND).isoformat(),
    )
    source = SimpleNamespace(
        **(
            MonitorReplacement(
                attempt=HOST,
                worker=worker(HOST),
                version=VERSION,
                digest=HASH,
                source_schema=gate._HEAD,
                source_is_research=True,
                sealed_history=HASH,
                source_exit_hash=CHANGE,
                exited_at=multi._CLOSE + 60 * SECOND,
            )._asdict()
            | {"idle_split": doc}
        )
    )
    scopes = []
    for i, cik in enumerate(("0000000002", "0000000001", "0000000003")):
        policy = multi.DurableSecPolicy(
            account_id=ACCOUNT,
            instrument_id=UUID(int=50 + i),
            issuer_cik=cik,
            effective_at=multi._FIRST - timedelta(days=1),
        )
        rule = SecMonitorRule(
            id=uuid4(),
            account_id=ACCOUNT,
            instrument_id=policy.instrument_id,
            issuer_cik=cik,
            forms=list(policy.forms),
            effective_at=policy.effective_at,
        )
        scopes.append(multi.Scope(rule, policy, uuid4(), {}, frozenset()))
    return SimpleNamespace(source=source, doc=doc, scopes=tuple(scopes), monitor=monitor, hold=hold)


@pytest.mark.parametrize(
    "tamper",
    [
        "valid",
        "same_host",
        "revision",
        "version",
        "late",
        "not_closed",
        "monitor_late",
        "activated_late",
        "stopped_early",
        "hold_late",
        "changed_table",
        "extra_probe",
        "missing_worker",
        "missing_check",
        "extra_original",
        "atom_without_claim",
        "seal",
    ],
)
def test_exact_publication_and_closed_window(case, tamper):
    doc = case.doc
    tables = doc["frozen_tables"]
    if tamper == "same_host":
        doc["previous"] = doc["predecessor"]
    elif tamper == "revision":
        doc["monitor_revision"] = "c" * 40
    elif tamper == "version":
        doc["held"]["version"] = "other"
    elif tamper == "late":
        doc["snapshot_at"] = case.source.exited_at.isoformat()
    elif tamper == "not_closed":
        doc["snapshot_at"] = (multi._CLOSE - SECOND).isoformat()
    elif tamper == "monitor_late":
        doc["monitor_exited_at"] = doc["started_at"]
    elif tamper == "activated_late":
        doc["activated_at"] = multi._ORDINARY.isoformat()
    elif tamper == "stopped_early":
        doc["stopped_at"] = doc["snapshot_at"]
    elif tamper == "hold_late":
        doc["held"]["held_at"] = (multi._ORDINARY + multi._STEP).isoformat()
    elif tamper == "changed_table":
        tables["extra_3"] = [10, CHANGE]
    elif tamper == "extra_probe":
        tables["idempotency_records"][0] += 1
    elif tamper == "missing_worker":
        tables["worker_heartbeats"][0] -= 1
    elif tamper == "missing_check":
        tables["sec_discovery_checks"][0] -= 1
    elif tamper == "extra_original":
        tables["data_artifacts"][0] = 900
    elif tamper == "atom_without_claim":
        tables["audit_events"][0] -= 2
    elif tamper == "seal":
        doc["held"]["sealed_history"] = CHANGE
    if tamper == "valid":
        info = gate._evidence(case.source)
        assert info.window.predecessor == FIRST and info.previous == PREVIOUS
        assert len(multi._SLOTS) == 47 and multi._SLOTS[-1].minute == 55
    else:
        with pytest.raises(ValueError):
            gate._evidence(case.source)


def _refs(atom):
    refs = []
    for i in range(2 if atom else 4):
        digest = hashlib.sha256(uuid4().bytes).hexdigest()
        suffix = "xml" if atom and i == 0 else "json"
        subdir = "atom-candidates" if atom else "disclosure-index"
        uri = f"s3://offline/archive/raw/sec/{subdir}/{digest}.{suffix}?versionId=v1"
        refs.append(
            multi.IndexArchiveBinding(artifact_id=uuid4(), uri=uri, byte_size=30, sha256=digest)
        )
    return tuple(refs)


def _build(case, slot, atoms):
    events = []
    snapshots = {}
    checks = {}
    later = []
    restricted = slot < multi._ORDINARY

    def emit(action, body):
        row = AuditEvent(
            id=uuid4(),
            action=action,
            schema_version=multi._SCHEMAS[action],
            actor_id="sec-durable-index" if action == multi._GOT else "research-monitor",
            occurred_at=slot + SECOND * (len(events) + 1),
            payload=body,
        )
        row.created_at = row.occurred_at
        events.append(row)
        return row

    def snapshot(scope, data, refs, observed, available, atom):
        snap = DataSnapshot(
            id=uuid4(),
            source="sec_official_atom_candidates" if atom else "sec_durable_disclosure_index",
            schema_version=multi._SCHEMAS[multi._ATOM if atom else multi._GOT],
            provider_object_id=f"{scope.rule.instrument_id}:{refs[-1].sha256}",
            created_at=observed,
            observed_at=observed,
            received_at=available,
            available_at=available,
            payload=data,
            revision=hashlib.sha256(multi._json(data)).hexdigest(),
        )
        snapshots[snap.id] = snap
        return dict(snapshot_id=str(snap.id), snapshot_hash=snap.revision)

    ordered = sorted(case.scopes, key=lambda s: s.rule.issuer_cik)
    first = (int(slot.timestamp()) // 300) % 3
    for j, received in enumerate(atoms):
        scope = ordered[(first + j) % 3]
        rule = scope.rule
        hint = emit(
            multi._HINT,
            dict(
                rule_id=str(rule.id),
                scheduled_at=slot.isoformat(),
                identity_snapshot_id=str(scope.identity),
                operation_id=str(uuid4()),
            ),
        )
        hint.payload["claimed_at"] = hint.occurred_at.isoformat()
        if not received:
            continue
        refs = _refs(True)
        obs = multi.AtomObservation(
            issuer_cik=rule.issuer_cik,
            received_at=hint.occurred_at,
            source_updated_at=hint.occurred_at,
            has_next_page=False,
            entries=(),
        )
        data = dict(
            claim=hint.payload.copy(),
            schema_version=hint.schema_version,
            rule_id=str(rule.id),
            instrument_id=str(rule.instrument_id),
            identity_snapshot_id=str(scope.identity),
            source_url=multi.source_url(rule.issuer_cik),
            observation=obs.model_dump(mode="json"),
            originals=[r.model_dump(mode="json") for r in refs],
        )
        binding = snapshot(scope, data, refs, hint.occurred_at, hint.occurred_at + SECOND, True)
        emit(multi._ATOM, dict(hint.payload, **binding, negative_conclusion_authorized=False))
    for scope in case.scopes:
        rule = scope.rule
        op = uuid4()
        claim = dict(
            operation_id=str(op),
            account_id=str(ACCOUNT),
            instrument_id=str(rule.instrument_id),
            rule_id=str(rule.id),
            identity_snapshot_id=str(scope.identity),
            issuer_cik=rule.issuer_cik,
            durable_sec=True,
            listed_history=False,
            feed="sec_disclosure_index",
            scheduled_at=slot.isoformat(),
            archive_dir=f"/offline/.secrets/research-monitor-collections/index-{rule.issuer_cik}-{op}",
        )
        if restricted:
            claim.update(restricted_worker=case.monitor.worker, calendar_authority_id=str(CALENDAR))
        else:
            claim.update(
                managed_capture=dict(
                    worker=case.hold.worker,
                    activation=case.hold.operation_id,
                    started_at=case.hold.started,
                    process_version=case.hold.version,
                )
            )
        at = emit(multi._CLAIM, claim).occurred_at
        refs = _refs(False)
        idx = SecDisclosureIndex(
            instrument_id=rule.instrument_id,
            identity_snapshot_id=scope.identity,
            issuer_cik=rule.issuer_cik,
            received_at=at,
            coverage_start_at=None,
            history_complete=True,
            source_url=f"https://data.sec.gov/submissions/CIK{rule.issuer_cik}.json",
            entries=(),
            raw_content_hash=refs[2].sha256,
        )
        capture = multi.DurableIndexCapture(
            index=idx,
            originals=refs,
            raw_content_hash=idx.raw_content_hash,
            metadata_entries=(),
            issues=(),
        )
        binding = snapshot(scope, capture.model_dump(mode="json"), refs, at, at + SECOND, False)
        got = emit(
            multi._GOT,
            dict(
                snapshot_id=binding["snapshot_id"],
                instrument_id=str(rule.instrument_id),
                raw_hash=idx.raw_content_hash,
            ),
        )
        result = emit(
            multi._RESULT, dict(claim, **binding, provider_requests=2, status="refreshed")
        )
        checked = (
            result.occurred_at + SECOND
            if restricted
            else slot + SECOND * (len(events) + 7 - len(later) * 2)
        )
        observation = multi.evaluate_discovery(
            scope.policy, idx, got.occurred_at, checked, {}, frozenset()
        ).model_dump(mode="json")
        observation.update(
            coverage_details=dict(
                unread_history_files=0, invalid_rows=0, coverage_start_known=False
            ),
            row_issues=[],
            accepted_complete_through_at=None,
            evaluation_version=multi.ACCEPTED_CUTOFF_EVALUATION,
        )
        if restricted:
            observation["observation_receipt_id"] = str(result.id)
        check = multi.Check(
            uuid4(),
            rule.id,
            slot,
            checked,
            UUID(binding["snapshot_id"]),
            dict(observation=observation),
        )
        checks[slot, rule.id] = check
        payload = dict(row_id=str(check.id), binding=check.binding, table="sec_discovery_checks")
        if restricted:
            emit(multi._CHECK, payload)
        else:
            later.append(payload)
    for payload in later:
        emit(multi._CHECK, payload)
    return events, snapshots, checks


def _read(case, ledger, slot, bucket):
    multi._slot(ledger, slot, case.scopes, *bucket, case.monitor, CALENDAR, case.hold)


@pytest.mark.parametrize(
    "atoms",
    [
        (),
        (False,),
        (True,),
        (True, False),
        (False, True),
        (True, True, False),
        (True, True, True),
        (False, False, False),
    ],
)
def test_once_per_rule_even_when_no_candidate_receipt(case, atoms):
    ledger = multi.Ledger()
    slot = multi._ORDINARY + multi._STEP
    bucket = _build(case, slot, atoms)
    _read(case, ledger, slot, bucket)
    assert len(ledger.operations) == 3 + len(atoms)
    assert len(ledger.snapshots) == 3 + sum(atoms)
    with pytest.raises(ValueError):
        _read(case, ledger, slot, bucket)


@pytest.mark.parametrize(
    "tamper",
    [
        "duplicate",
        "rotation",
        "receipt_order",
        "receipt_rule",
        "receipt_extra",
        "atom_authority",
        "atom_source",
        "snapshot",
        "check",
        "escalate",
        "identity",
        "order",
        "event_after_hold",
        "operation_reuse",
        "unread",
        "invalid_count",
        "unexpected_fields",
        "restricted",
        "cross_bucket",
    ],
)
def test_cannot_borrow_or_reinterpret_an_ordinary_observation(case, tamper):
    slot = multi._ORDINARY
    bucket = _build(case, slot, (True, True, False))
    rows, snapshots, checks = bucket
    claim = rows[5].payload
    atom = snapshots[UUID(rows[1].payload["snapshot_id"])]
    first_check = checks[slot, case.scopes[0].rule.id]
    if tamper == "duplicate":
        rows[4].payload["rule_id"] = rows[0].payload["rule_id"]
    elif tamper == "rotation":
        rows[:4] = rows[2:4] + rows[:2]
    elif tamper == "receipt_order":
        rows[1], rows[2] = rows[2], rows[1]
    elif tamper == "receipt_rule":
        rows[1].payload["rule_id"] = str(uuid4())
    elif tamper == "receipt_extra":
        rows.insert(2, rows[1])
    elif tamper == "atom_authority":
        rows[1].payload["negative_conclusion_authorized"] = True
    elif tamper == "atom_source":
        atom.payload["claim"]["operation_id"] = str(uuid4())
    elif tamper == "snapshot":
        snapshots[first_check.capture].revision = HASH
    elif tamper == "check":
        first_check.binding["observation"]["observation_receipt_id"] = str(rows[7].id)
    elif tamper == "escalate":
        first_check.binding["observation"]["accepted_complete_through_at"] = slot.isoformat()
    elif tamper == "identity":
        claim["managed_capture"]["activation"] = str(PREVIOUS)
    elif tamper == "order":
        rows[5:11] = rows[8:11] + rows[5:8]
    elif tamper == "event_after_hold":
        rows[5].occurred_at = slot + 110 * SECOND
    elif tamper == "operation_reuse":
        claim["operation_id"] = rows[2].payload["operation_id"]
    elif tamper == "unread":
        first_check.binding["observation"]["coverage_details"]["unread_history_files"] = True
    elif tamper == "invalid_count":
        rows[7].payload["provider_requests"] = True
    elif tamper == "unexpected_fields":
        rows[6].payload["other"] = None
    elif tamper == "restricted":
        claim["restricted_worker"] = case.monitor.worker
    elif tamper == "cross_bucket":
        rows[0].payload["scheduled_at"] = (slot + multi._STEP).isoformat()
    with pytest.raises((ValueError, KeyError)):
        _read(case, multi.Ledger(), slot, bucket)


@pytest.mark.parametrize(
    "tamper",
    [
        "none",
        "calendar",
        "worker",
        "monitor_only",
        "receipt",
        "atom",
        "order",
        "count",
        "extra_scope",
    ],
)
def test_restricted_needs_own_worker_calendar_and_exact_receipt(case, tamper):
    slot = multi._FIRST
    bucket = _build(case, slot, (False,) if tamper == "atom" else ())
    rows, _, checks = bucket
    if tamper == "none":
        _read(case, multi.Ledger(), slot, bucket)
        return
    if tamper == "calendar":
        rows[0].payload["calendar_authority_id"] = str(uuid4())
    elif tamper == "worker":
        rows[0].payload["restricted_worker"] = case.hold.worker
    elif tamper == "monitor_only":
        rows[0].payload["managed_capture"] = {}
    elif tamper == "receipt":
        checks[slot, case.scopes[0].rule.id].binding["observation"]["observation_receipt_id"] = str(
            rows[6].id
        )
    elif tamper == "order":
        rows[3], rows[7] = rows[7], rows[3]
    elif tamper == "count":
        rows.pop()
    elif tamper == "extra_scope":
        rows[0].payload["restricted_probe_total"] = 2
    with pytest.raises((ValueError, KeyError)):
        _read(case, multi.Ledger(), slot, bucket)


def _sign(rows):
    predecessor = AuditEvent(
        event_seq=10,
        created_at=multi._FIRST - 240 * SECOND,
        occurred_at=multi._FIRST - 230 * SECOND,
        event_hash=HASH,
    )
    last = predecessor
    for row in rows:
        row.event_seq = last.event_seq + 1
        row.previous_hash = last.event_hash
        row.chain_version = "audit_jcs_sha256_v1"
        row.canonical_event = canonical_audit_event(
            AuditChainInput(
                event_seq=row.event_seq,
                actor_id=row.actor_id,
                schema_version=row.schema_version,
                occurred_at=row.occurred_at,
                action=row.action,
                payload=row.payload,
            )
        )
        row.event_hash = audit_event_hash(row.previous_hash, row.canonical_event)
        last = row
    return [*reversed(rows), predecessor]


def _interrupt(case):
    case.source.exited_at = multi._FIRST + timedelta(minutes=47, seconds=38)
    del case.doc["activated_at"]
    case.doc.update(
        contract=multi.INTERRUPTED,
        activation_confirmed_by=case.doc["held"]["prior"]["recorded_at"],
        snapshot_at=(case.source.exited_at + 180 * SECOND).isoformat(),
        stopped_at=(case.source.exited_at + 360 * SECOND).isoformat(),
    )
    for name, count in dict(
        audit_events=148, data_snapshots=41, sec_discovery_checks=30, data_artifacts=42
    ).items():
        case.doc["frozen_tables"][name] = [10 + count, CHANGE]


@pytest.mark.parametrize(
    "fault",
    [
        "same_time",
        "before_exit",
        "late_exit",
        "early_exit",
        "kind75",
        "changed_count",
        "v4",
        "invented",
        "fake_activation",
    ],
)
def test_interrupted_requires_two_post_exit_snapshots_and_exact_window(case, fault):
    _interrupt(case)
    if fault == "same_time":
        case.doc["stopped_at"] = case.doc["snapshot_at"]
    if fault == "before_exit":
        case.doc["snapshot_at"] = (case.source.exited_at - SECOND).isoformat()
    if fault == "late_exit":
        case.source.exited_at = multi._SLOTS[10]
    if fault == "early_exit":
        case.source.exited_at = multi._SLOTS[9] - SECOND
    if fault == "kind75":
        case.doc["exit_kind"] = "managed_stop_unconfirmed_75"
    if fault == "changed_count":
        case.doc["frozen_tables"]["audit_events"][0] -= 1
    if fault == "v4":
        case.doc["contract"] = multi.CONTRACT
        case.doc["activated_at"] = case.doc.pop("activation_confirmed_by")
    if fault == "invented":
        case.doc["activated_at"] = case.doc["activation_confirmed_by"]
    if fault == "fake_activation":
        case.doc["activation_confirmed_by"] = (multi._ORDINARY - 60 * SECOND).isoformat()
    with pytest.raises(ValueError):
        gate._evidence(case.source)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["v4", "v5", "v5_late", "v5_shift"])
async def test_reconstruct_slots_without_reissuing_unanswered_atom(monkeypatch, case, mode):
    if mode != "v4":
        _interrupt(case)
    info = gate._evidence(case.source)
    added = 180 if mode == "v4" else 42
    assert len(info.window.slots) == (47 if mode == "v4" else 10)
    events = []
    by_bucket = []
    checks = []
    patterns = [
        (),
        (),
        (True, True, False),
        (),
        (False,),
        (True, True, False),
        (True, False),
        (True, True, True),
        (True, True, False),
        (True, False),
    ]
    if mode == "v5_shift":
        patterns[3], patterns[4] = patterns[4], patterns[3]
    for i, slot in enumerate(info.window.slots):
        atoms = (
            patterns[i]
            if mode != "v4"
            else ((True, True, False) if slot == multi._ORDINARY else ())
        )
        rows, snaps, records = _build(case, slot, atoms)
        events.extend(rows)
        by_bucket.append(list(snaps.values()))
        checks.extend(tuple(check) for check in records.values())
    archive = []
    for snaps in by_bucket:
        for s in snaps:
            atom = s.source == "sec_official_atom_candidates"
            for i, ref in enumerate(s.payload["originals"]):
                schema = f"sec_{'atom' if atom else 'index'}_{'receipt' if i % 2 else 'raw'}_v1"
                created = s.created_at if len(archive) < added else info.before - 10 * SECOND
                archive.append(
                    DataArtifact(
                        id=UUID(ref["artifact_id"]),
                        uri=ref["uri"],
                        sha256=ref["sha256"],
                        byte_size=ref["byte_size"],
                        source="sec",
                        schema_version=schema,
                        mime_type="application/atom+xml" if atom and i == 0 else "application/json",
                        created_at=created,
                        observed_at=created,
                        received_at=created,
                        available_at=created,
                    )
                )
    db = SimpleNamespace(
        scalars=AsyncMock(
            side_effect=[SimpleNamespace(all=lambda: _sign(events)), *by_bucket, archive]
        ),
        execute=AsyncMock(return_value=checks),
        scalar=AsyncMock(return_value=None),
    )
    probe, previous = uuid4(), uuid4()
    monkeypatch.setattr(multi, "_hosts", AsyncMock(return_value=(previous, case.monitor)))
    monkeypatch.setattr(multi, "_scopes", AsyncMock(return_value=case.scopes))
    if mode == "v5_late":
        events[-1].occurred_at = info.exited + SECOND
    if mode in ("v5_late", "v5_shift"):
        with pytest.raises(ValueError):
            await multi.verify_observations(db, info, ACCOUNT, probe, Mock())
        return
    changes = await multi.verify_observations(db, info, ACCOUNT, probe, Mock())
    assert {k: len(v) for k, v in changes.items()} == {
        k: info.current[k][0] - info.prior[k][0] for k in multi._APPEND
    }
    assert changes["idempotency_records"] == {probe, previous}
    assert changes["data_artifacts"] == {r.id for r in archive[:added]}
    assert changes["audit_events"] == {r.id for r in events}
    assert changes["data_snapshots"] == {s.id for bucket in by_bucket for s in bucket}
    assert db.scalars.await_count == len(by_bucket) + 2


@pytest.mark.parametrize(
    "corruption", ["sequence", "digest", "previous", "version", "actor", "payload", "action"]
)
def test_audit_chain_and_pending_claim_immutable(case, corruption):
    rows, _, _ = _build(case, multi._ORDINARY, (False,))
    signed = _sign(rows)
    first = signed[-2]
    multi._link(first, signed[-1])
    if corruption == "sequence":
        first.event_seq += 1
    elif corruption == "digest":
        first.event_hash = HASH
    elif corruption == "previous":
        first.previous_hash = CHANGE
    elif corruption == "version":
        first.chain_version = "unknown"
    elif corruption == "actor":
        first.actor_id = "other"
    elif corruption == "payload":
        first.payload["operation_id"] = str(uuid4())
    elif corruption == "action":
        first.action = multi._ATOM
    with pytest.raises(ValueError):
        multi._link(first, signed[-1])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "tamper",
    [
        "none",
        "same_count",
        "old_row",
        "digest",
        "id",
        "unknown",
        "additional",
        "missing",
        "bad_identifier",
        "prior_forged",
        "duplicate_id",
        "null_id",
        "null_digest",
        "truncated",
    ],
)
async def test_digest_reconstruction_preserves_duplicates_and_untouched_tables(tamper):
    old = b"a" * 32
    delta = b"b" * 32
    prior = {k: gate._digest([old, old]) for k in multi._APPEND}
    frozen = {k: gate._digest([old, old, delta]) for k in multi._APPEND}
    allowed = {k: {uuid4()} for k in multi._APPEND}
    prior["untouched"] = frozen["untouched"] = (1, HASH)
    info = SimpleNamespace(current=frozen, prior=prior)
    pages = [[("untouched", 1, CHANGE if tamper == "same_count" else HASH)]]
    for n in sorted(multi._APPEND):
        rows = [(uuid4(), old), (uuid4(), old), (next(iter(allowed[n])), delta)]
        if n == "sec_discovery_checks":
            if tamper == "old_row":
                rows[0] = (uuid4(), delta)
            elif tamper == "digest":
                rows[2] = (rows[2][0], old)
            elif tamper == "id":
                rows[2] = (uuid4(), delta)
            elif tamper == "unknown":
                rows[1], rows[2] = (rows[2][0], old), (rows[1][0], delta)
            elif tamper == "additional":
                rows.append(rows[-1])
            elif tamper == "missing":
                rows.pop()
            elif tamper == "prior_forged":
                prior[n] = (2, CHANGE)
        rows.sort()
        if n == "data_snapshots":
            if tamper == "duplicate_id":
                rows[1] = (rows[0][0], rows[1][1])
            elif tamper == "null_id":
                rows[0] = (None, old)
            elif tamper == "null_digest":
                rows[0] = (rows[0][0], None)
            elif tamper == "truncated":
                rows[0] = (rows[0][0], old[:-1])
        pages.append(rows)
    if tamper == "bad_identifier":
        frozen["invalid'"] = frozen.pop("untouched")
    db = SimpleNamespace(execute=AsyncMock(side_effect=pages))
    if tamper == "none":
        await multi.verify_tables(db, info, allowed)
    else:
        with pytest.raises(ValueError):
            await multi.verify_tables(db, info, allowed)


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["none", "repeat", "skip", "reorder", "extra", "too_large"])
async def test_primary_key_pages_hash_all_rows_and_keep_duplicate_digests(fault):
    # The split is by UUID, never by hash. Old and appended rows can share a digest.
    rows = [(UUID(int=i), bytes([255 - i % 17]) * 32) for i in range(1024)]
    added = {rows[i][0] for i in (0, 511, 512, 1023)}
    prior = gate._digest([h for key, h in rows if key not in added])
    frozen = gate._digest([h for _, h in rows])
    if fault == "too_large":
        frozen = (multi._MAX_DIGEST_ROWS + 1, HASH)
        prior = (frozen[0] - len(added), HASH)
    pages = [rows[:512], rows[512:], []]
    if fault == "repeat":
        pages[1][0] = (pages[0][-1][0], rows[512][1])
    elif fault == "skip":
        pages[1].pop(2)
    elif fault == "reorder":
        pages[1][2:4] = reversed(pages[1][2:4])
    elif fault == "extra":
        pages[2].append((UUID(int=1024), rows[0][1]))
    db = SimpleNamespace(execute=AsyncMock(side_effect=pages))
    args = (db, "data_snapshots", added, prior, frozen)
    if fault == "none":
        await multi._verify_appended(*args)
        assert db.execute.await_count == 3
        for i, call in enumerate(db.execute.await_args_list):
            sql, params = call.args
            query = " ".join(str(sql).split())
            assert "AS MATERIALIZED" in query
            assert query.index("ORDER BY t.id LIMIT 512") < query.index("row_to_json(")
            assert "ORDER BY h" not in query and "OFFSET" not in query
            assert ("WHERE t.id > :after" in query) is bool(i)
            assert params == ({"after": rows[i * 512 - 1][0]} if i else {})
        assert len(added) == 4
    else:
        with pytest.raises(ValueError, match=multi._BLOCK):
            await multi._verify_appended(*args)
        if fault == "too_large":
            db.execute.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "tamper",
    [
        "none",
        "no_verification",
        "digest",
        "different_attempt",
        "worker",
        "stale_txn",
        "nested",
        "unbound",
        "legacy_refresh",
        "worker_alias",
        "no_insert",
    ],
)
async def test_private_first_pulse_cannot_move_between_attempts(monkeypatch, case, tamper):
    from nexus.ops import agent_paper_loop

    cfg = Mock(spec=gate.EngineSettings)
    cfg.agent_paper_account_id = ACCOUNT
    monkeypatch.setattr(gate, "sdk_configured", lambda _cfg: True)
    monkeypatch.setattr(
        agent_paper_loop,
        "agent_paper_host_identity",
        lambda _cfg, *, worker_id, account_id: (worker_id + ":manual:" + HASH, VERSION),
    )
    monkeypatch.setattr(gate, "_fresh", AsyncMock())
    bind = (case.source.digest, NEXT)
    row = SimpleNamespace(
        id=uuid4(),
        worker_id=worker(NEXT),
        process_version=VERSION,
        created_at=multi._CLOSE + 100 * SECOND,
        started_at=multi._CLOSE + 100 * SECOND,
        seen_at=multi._CLOSE + 102 * SECOND,
    )
    db = SimpleNamespace(
        info={"engine_settings": cfg},
        in_nested_transaction=Mock(return_value=False),
        sync_session=SimpleNamespace(get_transaction=Mock(return_value=object())),
        scalar=AsyncMock(side_effect=[None if tamper == "no_insert" else row, row.id, row.id]),
    )

    async def publish():
        await gate.stage_observed_pulse(
            db,
            worker=worker(FIRST) if tamper == "worker" else row.worker_id,
            version=VERSION,
            started=row.started_at,
            seen=row.seen_at,
            v4_binding=None if tamper == "unbound" else bind,
        )
        if tamper == "nested":
            db.in_nested_transaction.return_value = True
        if tamper == "stale_txn":
            db.sync_session.get_transaction.return_value = object()
        await gate.match_observed_pulse(db, row, v4_digest=CHANGE if tamper == "digest" else HASH)
        if tamper != "no_verification":
            db.info[gate._STAGE_KEY] = db.info[gate._STAGE_KEY]._replace(verified=True)
        await gate.refresh_observed_pulse(
            db,
            worker="else" if tamper == "worker_alias" else row.worker_id,
            seen=row.seen_at + 10 * SECOND,
            v4_binding=None
            if tamper == "legacy_refresh"
            else (HASH, FIRST)
            if tamper == "different_attempt"
            else bind,
        )

    if tamper == "none":
        await publish()
        assert db.scalar.await_count == 3
    else:
        with pytest.raises(ValueError):
            await publish()
        assert db.scalar.await_count < 3


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault",
    [
        "none",
        "prior_host",
        "prior_exit",
        "prior_hold",
        "old_scope",
        "monitor_session",
        "general_version",
        "held_digest",
        "extra_heartbeat",
        "late_monitor",
        "old_probe",
    ],
)
async def test_three_generations_keep_separate_probes_and_heartbeats(monkeypatch, case, fault):
    from nexus.ops import agent_paper_loop
    from nexus.paper import host_probe_state as states
    from nexus.persistence.models.runtime import IdempotencyRecord, WorkerHeartbeat

    info = gate._evidence(case.source)
    earlier = info.before - 300 * SECOND
    original = case.hold.prior.model_copy(
        update=dict(
            operation_id=str(FIRST),
            worker=worker(FIRST),
            started=earlier.isoformat(),
            recorded_at=(earlier + 15 * SECOND).isoformat(),
        )
    )
    first = case.hold.model_copy(
        update=dict(
            **original.model_dump(include={"operation_id", "worker", "started", "recorded_at"}),
            held_at=(earlier + 60 * SECOND).isoformat(),
            prior=original,
        )
    )

    def probe(state):
        actor = f"host-read-probe:{ACCOUNT}"
        request = states.job_input_hash(
            {"actor": actor, **state.model_dump(include={"worker", "started", "version"})}
        )
        return IdempotencyRecord(
            id=uuid4(),
            actor_id=actor,
            route=states.ROUTE,
            idempotency_key=state.worker,
            schema_version=states.ASTRA_SCHEMA
            if isinstance(state, AstraIntakeHold)
            else states.MONITOR_SCHEMA,
            response_payload=state.model_dump(),
            request_hash=request,
            created_at=multi._date(state.started) + SECOND,
        )

    def beat(state, seen):
        return WorkerHeartbeat(
            id=uuid4(),
            queue="agent_paper",
            worker_id=state.worker,
            process_version=state.version,
            migration_head=gate._HEAD,
            started_at=multi._date(state.started),
            seen_at=seen,
            created_at=multi._date(state.started) + SECOND,
        )

    before = beat(first, info.before - SECOND)
    current, monitor, old = probe(case.hold), probe(case.monitor), probe(first)
    beats = [
        beat(case.monitor, info.window.monitor_exited - SECOND),
        beat(case.hold, info.exited - SECOND),
        WorkerHeartbeat(
            id=uuid4(),
            queue="general",
            worker_id=f"agent-general-{uuid4()}",
            process_version=multi.CURRENT_GENERAL_WORKER_PROCESS_VERSION,
            migration_head=gate._HEAD,
            started_at=info.started,
            created_at=info.started + SECOND,
            seen_at=info.exited,
        ),
    ]
    if fault == "prior_host":
        info = info._replace(window=info.window._replace(predecessor=NEXT))
    elif fault == "prior_exit":
        before.seen_at = info.before + SECOND
    elif fault == "prior_hold":
        old.response_payload["reason"] = "ASTRA_SUBSCRIPTION_UNCONFIRMED"
    elif fault == "old_scope":
        old.request_hash = HASH
    elif fault == "monitor_session":
        monitor.created_at = info.started
    elif fault == "general_version":
        beats[-1].process_version = "changed"
    elif fault == "extra_heartbeat":
        beats.append(beats[-1])
    elif fault == "late_monitor":
        beats[0].seen_at = info.started
    elif fault == "old_probe":
        current.formal_budget_binding_id = uuid4()
    db = SimpleNamespace(
        scalars=AsyncMock(
            side_effect=[
                SimpleNamespace(all=lambda: [current, monitor, old]),
                SimpleNamespace(all=lambda: beats),
            ]
        ),
        scalar=AsyncMock(return_value=before),
    )
    monkeypatch.setattr(
        agent_paper_loop,
        "agent_paper_host_identity",
        Mock(return_value=(worker(PREVIOUS), VERSION)),
    )
    origin = AsyncMock(return_value=HASH if fault == "held_digest" else CHANGE)
    monkeypatch.setattr(multi, "_monitor_only_origin_hash", origin)
    result = multi._hosts(db, info, ACCOUNT, Mock(), current.id)
    if fault == "none":
        assert await result == (monitor.id, case.monitor)
        assert origin.await_args.kwargs["historical"] is True
        assert origin.await_args.kwargs["exited_at"] == info.window.monitor_exited
    else:
        with pytest.raises(ValueError):
            await result


@pytest.mark.asyncio
async def test_daily_tables_need_explicit_selection_and_original_job_key():
    db = SimpleNamespace(execute=AsyncMock(return_value=[]))
    changes = {n: set() for n in multi._APPEND | multi.DAILY_TABLES}
    info = SimpleNamespace(prior=dict.fromkeys(changes, multi._digest([])))
    info.current = info.prior
    with pytest.raises(ValueError):
        await multi.verify_tables(db, info, changes)
    with pytest.raises(ValueError):
        await multi.verify_tables(db, info, changes, append=set(changes) | {"paper_orders"})
    await multi.verify_tables(db, info, changes, append=set(changes))
    (sql,) = [
        str(call.args[0])
        for call in db.execute.await_args_list
        if "research_stage_prepared_job" in str(call.args[0])
    ]
    assert "t.job_id AS id" in sql and "ORDER BY t.job_id" in sql


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault",
    [
        "ok",
        "research",
        "lease",
        "attempt",
        "pending",
        "late",
        "edge",
        "digest",
        "target",
        "manifest",
        "extra",
    ],
)
async def test_closed_daily_pipeline_has_no_research_execution(monkeypatch, fault):
    from nexus.jobs import daily_local
    from nexus.jobs import daily_pipeline as pipeline
    from nexus.jobs.daily_payloads import DailyPipelinePayload, format_utc
    from nexus.jobs.models import JobKeyV1, JobType, canonical_job_key, job_input_hash
    from nexus.persistence.models.runtime import Job, JobDependency

    at = multi._CLOSE + timedelta(minutes=30)
    info = SimpleNamespace(before=at - SECOND, frozen=at + timedelta(hours=1))
    root = DailyPipelinePayload(
        calendar_authority_id=str(CALENDAR),
        session=at.date().isoformat(),
        planned_at=format_utc(at),
        market_close_at=format_utc(multi._CLOSE),
        quality_cutoff_at=format_utc(at + timedelta(hours=1)),
        profile_id=daily_local.LOCAL_SAFE_DAILY_PROFILE,
        last_session_of_week=False,
        next_session=(at + timedelta(days=1)).date().isoformat(),
        next_paper_execution_at=format_utc(at + timedelta(hours=17)),
        universe_snapshot_id=str(uuid4()),
        universe_content_hash=HASH,
        market_source="alpaca",
    )
    pulse = SimpleNamespace(
        worker_id="agent-general-" + str(uuid4()),
        started_at=at,
        seen_at=info.frozen,
        process_version=multi.CURRENT_GENERAL_WORKER_PROCESS_VERSION,
        migration_head=multi._HEAD,
    )
    rows, edges = [], []
    results = {
        JobType.DAILY_PIPELINE: "PIPELINE_MATERIALIZED",
        JobType.PAPER_PERFORMANCE: "PERFORMANCE_PUBLISHED",
        JobType.AUDIT_MANIFEST: "AUDIT_MANIFEST_PUBLISHED",
    }

    async def enqueue(_, *, key, schema_version, payload, dependencies=(), **kwargs):
        job = Job(
            id=uuid4(),
            job_key=canonical_job_key(key),
            job_type=key.job_type.value,
            input_hash=key.input_hash,
            scope_kind=key.scope_kind,
            scope_id=key.scope_id,
            effective_at=at,
            available_at=at,
            payload=payload,
            schema_version=schema_version,
            queue="general",
            status="succeeded",
            result_code=results[key.job_type],
            attempt_count=1,
            manual_retry_count=0,
            retry_policy="automatic_safe",
            started_at=at,
            finished_at=at + SECOND,
        )
        claim = dict(job_id=job.id, worker_id=pulse.worker_id, lease_token=uuid4(), fence_token=1)
        attempt = SimpleNamespace(
            **claim,
            id=uuid4(),
            started_at=at,
            finished_at=job.finished_at,
            attempt_no=1,
            outcome="succeeded",
            error_code=None,
        )
        lease = SimpleNamespace(
            **claim, id=uuid4(), acquired_at=at, heartbeat_at=at, expires_at=at + 60 * SECOND
        )
        rows.append((job, attempt, lease, pulse))
        edges.extend(
            JobDependency(
                id=uuid4(),
                job_id=job.id,
                depends_on_job_id=edge.depends_on_job_id,
                required_outcome=edge.required_outcome,
            )
            for edge in dependencies
        )
        return job

    doc = root.model_dump(mode="json")
    key = JobKeyV1(
        job_type=JobType.DAILY_PIPELINE,
        scope_kind="global",
        scope_id="XNYS." + root.session,
        effective_at=at,
        input_hash=job_input_hash(doc),
    )
    first = await enqueue(None, key=key, schema_version=pipeline.ROOT_SCHEMA, payload=doc)

    def record(row):
        if isinstance(row, JobDependency):
            edges.append(row)
        else:
            rows.append((row, None, None, None))

    monkeypatch.setattr(pipeline, "enqueue_job", enqueue)
    monkeypatch.setattr(daily_local, "_performance_target_ids", AsyncMock(return_value=(ACCOUNT,)))
    await pipeline._materialize_daily_dag(
        SimpleNamespace(
            session=SimpleNamespace(add=record, flush=AsyncMock()),
            claim=SimpleNamespace(job_id=first.id),
            finished_at=lambda: at,
        ),
        root,
        enabled_stage_types=frozenset({JobType.AUDIT_MANIFEST, JobType.PAPER_PERFORMANCE}),
        target_resolver=AsyncMock(return_value=pipeline.DailyTargetSet((), (), (ACCOUNT,))),
    )
    manifest = SimpleNamespace(
        id=uuid4(),
        created_at=at,
        object_uri=f"s3://test/audit/manifests/{root.session}/{HASH}.ndjson.gz",
        object_sha256=HASH,
    )
    snapshot = SimpleNamespace(id=uuid4())
    attr = SimpleNamespace(id=uuid4(), account_id=ACCOUNT)
    db = SimpleNamespace(
        execute=AsyncMock(
            side_effect=[
                Mock(all=lambda: rows),
                Mock(one=lambda: (snapshot.id, attr.id, attr.account_id, at)),
                Mock(one=lambda: manifest),
            ]
        ),
        scalars=AsyncMock(return_value=edges),
    )
    research = next(job for job, *_ in rows if job.job_type == JobType.AGENT_RESEARCH)
    if fault == "research":
        research.attempt_count = 1
    if fault == "lease":
        rows[0][2].fence_token += 1
    if fault == "attempt":
        rows[0][1].outcome = "failed"
    if fault == "pending":
        first.status = "running"
    if fault == "late":
        rows[0][2].expires_at = info.frozen
    if fault == "edge":
        edges[0].depends_on_job_id = uuid4()
    if fault == "digest":
        research.input_hash = CHANGE
    if fault == "target":
        attr.account_id = uuid4()
    if fault == "manifest":
        manifest.object_sha256 = CHANGE
    if fault == "extra":
        rows.append(rows[0])
    if fault != "ok":
        with pytest.raises(ValueError):
            await multi.daily_changes(db, info)
    else:
        delta = await multi.daily_changes(db, info)
        assert delta.keys() == multi.DAILY_TABLES
        assert research.id in delta["jobs"] == delta["research_stage_prepared_job"]
        assert delta["job_attempts"] == {a.id for _, a, _, _ in rows if a}
        assert delta["job_leases"] == {lease.id for _, _, lease, _ in rows if lease}
        assert delta["job_dependencies"] == {e.id for e in edges}
        assert delta["audit_chain_manifests"] == {manifest.id}
        assert delta["paper_performance_snapshots"] == {snapshot.id}
        assert delta["paper_performance_attributions"] == {attr.id}
