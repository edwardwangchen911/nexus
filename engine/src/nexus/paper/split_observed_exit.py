"""Verify the entire observation-only delta between two restored snapshots.

This is a narrow post-exit path for a published split host. ATOM hints have
no result requirement: their one-way claim exhausts the original bucket.
A primary disclosure without a matching result and check always blocks.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import TYPE_CHECKING
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.paper.host_probe_state import MonitorOnlyState, _validated
from nexus.paper.sec_capture_quiescence import ordinary_capture_bucket
from nexus.paper.synthesis_usage_acceptance import _require_canonical_audit_event
from nexus.persistence.models.data import DataSnapshot
from nexus.persistence.models.runtime import AuditEvent, IdempotencyRecord
from nexus.persistence.models.sec_monitor import SecMonitorRule

if TYPE_CHECKING:
    from nexus.paper.split_idle import _Evidence

_BLOCK = "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"
APPENDS = {
    "audit_events": 16,
    "idempotency_records": 2,
    "data_artifacts": 7,
    "data_snapshots": 4,
    "sec_discovery_checks": 3,
}
_ACTION = "research.monitor."


def require_interval(info: _Evidence) -> None:
    hold = info.held
    if (
        not hold
        or not info.previous
        or not info.previous.int
        or str(info.previous) == hold.operation_id
        or not info.before
        < info.started
        <= datetime.fromisoformat(hold.held_at)
        < info.exited
        < info.frozen
        or hold.reason != "RESEARCH_PROCESS_UNAVAILABLE"
        or hold.next_slot_only
        or hold.consecutive != 1
        or hold.total != 1
        or hold.pause_outcome is not None
        or hold.split_identity != info.identity
        or info.prior.keys() != info.current.keys()
        or not APPENDS.keys() <= info.current.keys()
        or any(
            info.prior[n] != info.current[n]
            for n in info.prior.keys() - APPENDS.keys() - {"worker_heartbeats", "used_nonces"}
        )
        or any(info.prior[n][0] + count != info.current[n][0] for n, count in APPENDS.items())
        or info.current["worker_heartbeats"][0] != info.prior["worker_heartbeats"][0] + 3
    ):
        raise ValueError(_BLOCK)


async def _previous_probe(session: AsyncSession, info: _Evidence, account: UUID) -> UUID:
    record = (
        await session.scalars(
            select(IdempotencyRecord)
            .where(
                IdempotencyRecord.created_at.between(info.before, info.started),
                IdempotencyRecord.actor_id == "host-read-probe:" + str(account),
                IdempotencyRecord.route == "agent-paper-host-read-probe-v1",
                IdempotencyRecord.formal_budget_binding_id.is_(None),
            )
            .execution_options(populate_existing=True)
        )
    ).one()
    state = _validated(record)
    if (
        not isinstance(state, MonitorOnlyState)
        or state.operation_id != str(info.previous)
        or info.held is None
        or state.version != info.held.version
        or not info.before
        < datetime.fromisoformat(state.started)
        <= record.created_at
        <= datetime.fromisoformat(state.recorded_at)
        < info.started
        or await session.scalar(
            text("""
          SELECT count(*) FROM public.worker_heartbeats
          WHERE worker_id=:worker AND started_at=:started AND queue='agent_paper'
          AND migration_head='0162_sdk_astra_budget' AND process_version=:version
          AND seen_at >= started_at AND seen_at < :until
        """),
            dict(
                worker=state.worker,
                version=state.version,
                started=datetime.fromisoformat(state.started),
                until=info.started,
            ),
        )
        != 1
    ):
        raise ValueError(_BLOCK)
    return record.id


async def verify_observations(
    session: AsyncSession, info: _Evidence, account: UUID, price: UUID, probe: UUID
) -> dict[str, set[UUID]]:
    hold = info.held
    if not hold:
        raise ValueError(_BLOCK)
    previous = await _previous_probe(session, info, account)
    events = (
        await session.scalars(
            select(AuditEvent)
            .where(AuditEvent.created_at >= info.before, AuditEvent.id != price)
            .order_by(AuditEvent.event_seq)
            .limit(16)
            .execution_options(populate_existing=True)
        )
    ).all()
    rules = {
        str(r.id): r
        for r in await session.scalars(
            select(SecMonitorRule).where(SecMonitorRule.account_id == account)
        )
    }
    snapshots = {
        str(s.id): s
        for s in await session.scalars(
            select(DataSnapshot).where(DataSnapshot.created_at >= info.before).limit(5)
        )
    }
    if len(events) != 15 or len(rules) != 3 or len(snapshots) != 4:
        raise ValueError(_BLOCK)
    slot = ordinary_capture_bucket(events[3], account)
    until = slot + timedelta(minutes=5)
    if not datetime.fromisoformat(hold.held_at) <= slot < info.exited < until <= info.frozen:
        raise ValueError(_BLOCK)

    def event(i: int, action: str, schema: str, actor: str = "research-monitor") -> AuditEvent:
        row = events[i]
        if (
            row.action != _ACTION + action
            or row.actor_id != actor
            or row.schema_version != schema
            or not slot <= row.created_at <= row.occurred_at <= info.exited
        ):
            raise ValueError(_BLOCK)
        return row

    for row in events:
        await _require_canonical_audit_event(session, row)
    claims = {}
    captures = set()
    original_refs = []
    operations = set()
    for i in (3, 6, 9):
        claim = event(i, "disclosure_refresh_claimed", "monitor_disclosure_refresh_v1")
        got = event(
            i + 1, "sec_durable_index_received", "sec_durable_index_v1", "sec-durable-index"
        )
        result = event(i + 2, "disclosure_refresh_result", "monitor_disclosure_refresh_v1")
        p = claim.payload
        rule = rules[str(p["rule_id"])]
        s = snapshots[str(result.payload["snapshot_id"])]
        index = s.payload["index"]
        requests = result.payload["provider_requests"]
        if (
            ordinary_capture_bucket(claim, account) != slot
            or p["instrument_id"] != str(rule.instrument_id)
            or p["issuer_cik"] != rule.issuer_cik
            or p["rule_id"] in claims
            or p["managed_capture"]
            != dict(
                worker=hold.worker,
                activation=hold.operation_id,
                started_at=hold.started,
                process_version=hold.version,
            )
            or not claim.occurred_at <= got.occurred_at <= result.occurred_at
            or type(requests) is not int
            or requests not in (1, 2)
            or result.payload
            != dict(
                p,
                status="refreshed",
                snapshot_id=str(s.id),
                snapshot_hash=s.revision,
                provider_requests=requests,
            )
            or got.payload
            != dict(
                snapshot_id=str(s.id),
                instrument_id=p["instrument_id"],
                raw_hash=s.payload["raw_content_hash"],
            )
            or s.source != "sec_durable_disclosure_index"
            or s.schema_version != got.schema_version
            or not isinstance(index, dict)
            or any(
                index[k] != p[k] for k in ("issuer_cik", "instrument_id", "identity_snapshot_id")
            )
        ):
            raise ValueError(_BLOCK)
        claims[p["rule_id"]] = p
        operations.add(p["operation_id"])
        captures.add(s.id)
    # ATOM claims intentionally lack a managed_capture field. Attribute them
    # only via the original issuer identity, slot, unique host and ordered log.
    hints = set()
    for i in (0, 2):
        hint = event(i, "sec_atom_candidates_claimed", "sec_atom_candidates_v1")
        body = hint.payload
        primary = claims[body["rule_id"]]
        if (
            body
            != dict(
                rule_id=primary["rule_id"],
                identity_snapshot_id=primary["identity_snapshot_id"],
                scheduled_at=slot.isoformat(),
                operation_id=body["operation_id"],
                claimed_at=hint.occurred_at.isoformat(),
            )
            or UUID(str(body["operation_id"])).version != 4
        ):
            raise ValueError(_BLOCK)
        hints.add(body["rule_id"])
        operations.add(body["operation_id"])
    receipt = event(1, "sec_atom_candidates_received", "sec_atom_candidates_v1")
    atom = snapshots[str(receipt.payload["snapshot_id"])]
    if (
        len(hints) != 2
        or len(operations) != 5
        or len(captures) != 3
        or receipt.payload
        != dict(
            events[0].payload,
            snapshot_id=str(atom.id),
            snapshot_hash=atom.revision,
            negative_conclusion_authorized=False,
        )
        or atom.source != "sec_official_atom_candidates"
        or atom.schema_version != receipt.schema_version
        or atom.payload["claim"] != events[0].payload
        or atom.payload["instrument_id"]
        != str(rules[str(receipt.payload["rule_id"])].instrument_id)
    ):
        raise ValueError(_BLOCK)
    captures.add(atom.id)
    for snapshot in snapshots.values():
        refs = snapshot.payload["originals"]
        if not isinstance(refs, list) or len(refs) != (2 if snapshot is atom else 4):
            raise ValueError(_BLOCK)
        original_refs.extend(refs)
    originals = {o["artifact_id"]: o for o in original_refs}
    if any(originals[o["artifact_id"]] != o for o in original_refs):
        raise ValueError(_BLOCK)
    matched = set()
    artifacts = set()
    for artifact in await session.execute(
        text("""
        SELECT id, uri, sha256, byte_size, created_at FROM public.data_artifacts
         WHERE id=ANY(CAST(:ids AS uuid[]))
    """),
        dict(ids=[UUID(k) for k in originals]),
    ):
        if (
            dict(
                artifact_id=str(artifact.id),
                uri=artifact.uri,
                sha256=artifact.sha256,
                byte_size=artifact.byte_size,
            )
            != originals[str(artifact.id)]
        ):
            raise ValueError(_BLOCK)
        matched.add(str(artifact.id))
        if artifact.created_at >= info.before:
            artifacts.add(artifact.id)
    if matched != originals.keys():
        raise ValueError(_BLOCK)
    checks = set()
    seen_rules = set()
    for i in (12, 13, 14):
        fact = event(i, "durable_fact", "durable_sec_v1")
        check = (
            await session.execute(
                text("""
            SELECT id, rule_id, capture_id, to_jsonb(c)-'created_at' AS binding
            FROM public.sec_discovery_checks c WHERE id=:id AND scheduled_at=:slot
            AND checked_at=:checked AND coverage='partial' AND result='unknown'
            AND reason='DURABLE_SEC_ACCEPTED_CUTOFF_UNPROVEN'
        """),
                dict(id=UUID(str(fact.payload["row_id"])), slot=slot, checked=fact.occurred_at),
            )
        ).one()
        primary = claims[str(check.rule_id)]
        checked_snapshot = snapshots[str(check.capture_id)]
        checked_index = checked_snapshot.payload.get("index")
        if (
            fact.payload
            != dict(table="sec_discovery_checks", row_id=str(check.id), binding=check.binding)
            or check.rule_id in seen_rules
            or not isinstance(checked_index, dict)
            or checked_index["instrument_id"] != primary["instrument_id"]
            or check.binding["observation"]["account_id"] != str(account)
        ):
            raise ValueError(_BLOCK)
        seen_rules.add(check.rule_id)
        checks.add(check.id)
    return {
        "data_artifacts": artifacts,
        "data_snapshots": captures,
        "sec_discovery_checks": checks,
        "audit_events": {price, *(row.id for row in events)},
        "idempotency_records": {previous, probe},
    }
