"""Prove a published split host exited without acquiring any work.

Only for 0162. The manager authenticates the *two independent* restore manifests,
the source processes, their exit and the persisted split binding. Neither a missing
loss record nor an empty active queue is evidence of an idle interval.
"""

from __future__ import annotations

import hashlib
import re
from datetime import UTC, datetime
from typing import NamedTuple
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.sol_official_prices import OFFICIAL_PRICE_URL, parse_standard_prices
from nexus.notifications.bark_sec_permits import read_active_permit, read_observation_enable
from nexus.ops.astra_subscription import sdk_configured
from nexus.ops.split_exit_evidence import OBSERVED, idle_origin, load_idle_exit
from nexus.paper import split_held_observed as multi
from nexus.paper.host_probe_state import (
    ASTRA_SCHEMA,
    MONITOR_SCHEMA,
    RESEARCH_SCHEMA,
    AstraIntakeHold,
    MonitorOnlyState,
    MonitorReplacement,
    ResearchOnlyState,
    _archived_probe_state,
    _monitor_only_origin_hash,
    _require_bark_publication_fence,
    bark_hold_exists,
    inspect_research_exit_synthesis_hold,
    latest_probe_state,
    monitor_activation_bark_hold,
    monitor_only_origin_hash,
)
from nexus.paper.manual_entry import manual_host_scope, require_manual_host
from nexus.paper.sdk_crossday import disposed_cycle
from nexus.paper.sdk_execution_loss import fence_loss
from nexus.paper.split_observed_exit import APPENDS, require_interval, verify_observations
from nexus.paper.synthesis_usage_acceptance import _require_canonical_audit_event
from nexus.paper.target_service import try_lock_portfolio_account
from nexus.persistence.migrations import (
    CURRENT_GENERAL_WORKER_PROCESS_VERSION,
    CURRENT_MIGRATION_HEAD,
)
from nexus.persistence.models.runtime import AuditEvent, WorkerHeartbeat
from nexus.settings import EngineSettings

_BLOCK = "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"
_HEAD = "0162_sdk_astra_budget"

# Static identifiers only. Compare every row, including old terminal attempts,
# historical leases, unsent notifications and still-reserved unknown usage.
_TABLES = """
alembic_version accounts portfolios paper_accounts paper_ledger_accounts
agent_paper_candidate_batches agent_model_configs agent_prompt_versions
agent_version_cycle_pairs agent_version_evaluations agent_version_evaluation_decisions
agent_research_output_evidence agent_data_snapshot_evidence research_evidence_refs
single_monitor_increment_claims formal_intraday_intents paper_request_idempotency
paper_target_versions paper_drawdown_lock_events paper_execution_window_authorities
paper_execution_window_members paper_initial_target_approvals paper_position_adjustment_events
paper_position_snapshots paper_performance_snapshots paper_performance_attributions
broker_account_bindings broker_batch_approvals broker_reconciliation_diffs
broker_reconciliation_runs broker_webhook_receipts broker_simulation_admissions
broker_order_snapshots broker_cash_flows broker_cash_flow_watermarks
shadow_advance_attempts shadow_simulated_fills shadow_simulated_outcomes
strategy_rnd_runs strategy_rnd_outputs strategy_shadow_advance_attempts
strategy_shadow_orders strategy_shadow_fills provider_capabilities latest_quotes
agent_paper_cycle_events agent_paper_cycles agent_paper_market_windows
agent_research_runs agent_research_events agent_research_outputs
agent_portfolio_synthesis_runs agent_portfolio_synthesis_outputs
agent_daily_budget_reservations agent_portfolio_synthesis_budget_reservations
portfolio_decision_runs portfolio_decision_outputs portfolio_decision_budget_reservations
single_sol_budget_scopes single_sol_budget_credits routine_budget_scopes routine_budget_credits
formal_budget_bindings audit_chain_manifests
jobs job_attempts job_dependencies job_leases manual_host_exits
manual_paper_request_events manual_paper_requests
research_request_manifests research_request_members
research_stage_scope research_stage_route research_stage_prepared_job research_stage_member
research_stage_authorization research_stage_observation research_stage_verification
research_stage_cleanup research_stage_terminal
research_comparison_chain research_comparison_chain_stop research_comparison_manifest
research_monitor_batches research_monitor_checks research_monitor_coverage
research_monitor_daily_event_receipts research_monitor_daily_trigger_receipts
research_monitor_episodes research_monitor_increments research_monitor_mixed_event_receipts
research_monitor_plans research_monitor_triggers
sec_auto_increment_day_claims sec_disclosure_key_conflicts sec_discovery_checks
sec_discovery_event_revisions sec_discovery_events sec_durable_daily_event_receipts
sec_event_consumption_receipts sec_event_research_bindings sec_monitor_rule_states
sec_monitor_rules sec_notification_claims sec_research_batch_supersessions
bark_sec_notice_bindings bark_sec_notice_permits bark_sec_notice_revocations
bark_sec_observation_enables bark_sec_observation_notices outbox_events outbox_delivery_attempts
broker_execution_intents broker_execution_intent_orders broker_commands broker_command_attempts
broker_order_events broker_sync_attempts broker_sync_requests broker_sync_runs provider_runs
paper_orders paper_order_events paper_fills paper_order_batches paper_reservations
paper_reservation_events paper_ledger_entries paper_ledger_transactions
""".split()
_SPECIAL = {"audit_events", "idempotency_records", "worker_heartbeats", "used_nonces"}
_FENCE = text(
    "LOCK TABLE "
    + ", ".join("public." + name for name in sorted(set(_TABLES) | (_SPECIAL - {"used_nonces"})))
    + " IN SHARE ROW EXCLUSIVE MODE NOWAIT"
)

type _Digests = dict[str, tuple[int, str]]


class _Evidence(NamedTuple):
    before: datetime
    started: datetime
    frozen: datetime
    exited: datetime
    identity: str
    proof: str
    prior: _Digests
    current: _Digests
    held: AstraIntakeHold | None = None
    previous: UUID | None = None
    window: multi.Window | None = None
    calendar: UUID | None = None


def _sha(value: object) -> str:
    if not isinstance(value, str) or not re.fullmatch("[0-9a-f]{64}", value):
        raise ValueError(_BLOCK)
    return value


def _timestamp(value: object) -> datetime:
    if not isinstance(value, str) or (stamp := datetime.fromisoformat(value)).tzinfo != UTC:
        raise ValueError(_BLOCK)
    return stamp


def _tables(rows: object) -> _Digests:
    if not isinstance(rows, dict) or len(rows) != 253 or not set(_TABLES) | _SPECIAL <= rows.keys():
        raise ValueError(_BLOCK)
    result = {}
    for name, item in rows.items():
        if (
            not isinstance(name, str)
            or not isinstance(item, list)
            or len(item) != 2
            or type(item[0]) is not int
            or item[0] < 0
        ):
            raise ValueError(_BLOCK)
        result[name] = item[0], _sha(item[1])
    return result


def _evidence(source: MonitorReplacement) -> _Evidence:
    doc = getattr(source, "idle_split", None)
    if (
        not isinstance(doc, dict)
        or CURRENT_MIGRATION_HEAD != _HEAD
        or source.source_schema != _HEAD
        or not source.source_is_research
        or source.clean_stop is not None
        or source.sealed_monitor_exit
        or source.synthesis_hold is not None
        or source.synthesis_ancestry is not None
        or source.clean_synthesis is not None
        or source.unpublished_pair is not None
        or source.unpublished_monitor is not None
        or source.sdk_parent is not None
        or getattr(source, "idle_successor", None) is not None
        or source.exited_at is None
        or source.exited_at.tzinfo != UTC
        or not isinstance(source.attempt, UUID)
        or not source.attempt.int
    ):
        raise ValueError(_BLOCK)
    _sha(source.source_exit_hash)
    _sha(source.sealed_history)
    _sha(source.digest)
    held = None
    if "contract" in doc or "held" in doc:
        if doc.get("contract") not in (
            "published_held_v2",
            OBSERVED,
            multi.CONTRACT,
            multi.INTERRUPTED,
        ):
            raise ValueError(_BLOCK)
        held = AstraIntakeHold.model_validate(doc.get("held"))
    info = _Evidence(
        _timestamp(doc.get("before_at")),
        _timestamp(doc.get("started_at")),
        _timestamp(doc.get("snapshot_at")),
        source.exited_at,
        _sha(doc.get("split_identity")),
        _sha(doc.get("proof")),
        _tables(doc.get("before_tables")),
        _tables(doc.get("frozen_tables")),
        held,
        UUID(str(doc["previous"]))
        if doc.get("contract") in (OBSERVED, multi.CONTRACT, multi.INTERRUPTED)
        else None,
    )
    if "exit_status" in doc:
        if (
            doc.get("contract") != "published_held_v2"
            or doc["exit_status"] != 75
            or held is None
            or held.split_identity != info.identity
            or held.reason != "RESEARCH_PROCESS_UNAVAILABLE"
            or held.next_slot_only
            or not info.before
            < info.started
            <= _timestamp(held.held_at)
            < info.frozen
            < info.exited
            or info.current.keys() != info.prior.keys()
            or any(
                info.current[t] != info.prior[t]
                for t in info.prior.keys() - _SPECIAL - multi._APPEND - multi.DAILY_TABLES
            )
            or info.current["worker_heartbeats"][0] != info.prior["worker_heartbeats"][0] + 1
        ):
            raise ValueError(_BLOCK)
        return info._replace(calendar=multi._id(doc["calendar"]))
    if doc.get("contract") in (multi.CONTRACT, multi.INTERRUPTED):
        return info._replace(window=multi.require_window(info, doc, source))
    if info.previous is not None:
        require_interval(info)
        return info
    if (
        not info.before < info.started < info.frozen < info.exited
        or info.prior.keys() != info.current.keys()
        or any(info.prior[n] != info.current[n] for n in info.prior.keys() - _SPECIAL)
        or info.current["idempotency_records"][0] != info.prior["idempotency_records"][0] + 1
        or (
            info.current["audit_events"][0] != info.prior["audit_events"][0] + 1
            if held is None
            else info.current["audit_events"] != info.prior["audit_events"]
            or held.reason != "RESEARCH_PROCESS_UNAVAILABLE"
            or held.next_slot_only
            or held.consecutive != 1
            or held.total != 1
            or held.pause_outcome is not None
            or held.split_identity != info.identity
            or not info.started <= _timestamp(held.held_at) < info.frozen
        )
        or info.current["worker_heartbeats"][0] != info.prior["worker_heartbeats"][0] + 2
    ):
        raise ValueError(_BLOCK)
    return info


# Match table-digests.json exactly: SHA-256 over the sorted binary row digests,
# no deduplication. The two deltas also reconstruct the original complete stream.
def _statement(name: str) -> str:
    return (
        f"SELECT '{name}', count(*), "
        "encode(sha256(coalesce(string_agg(h, ''::bytea ORDER BY h), ''::bytea)), 'hex') "
        f"FROM (SELECT sha256(convert_to(row_to_json(t)::text,'UTF8')) h FROM public.{name} t) q"
    )


_GROUPS = [
    text(" UNION ALL ".join(_statement(t) for t in _TABLES[i : i + 16]))
    for i in range(0, len(_TABLES), 16)
]
# Fetch bounded pages of digests. In particular, never decompress or hash
# each large audit document twice for the before and after comparisons.
_DELTAS = {
    name: text(
        f"SELECT id, sha256(convert_to(row_to_json(t)::text,'UTF8')) FROM public.{name} t"
    ).execution_options(yield_per=512)
    for name in ("audit_events", "idempotency_records")
}


def _digest(rows: list[bytes]) -> tuple[int, str]:
    return len(rows), hashlib.sha256(b"".join(sorted(rows))).hexdigest()


async def _verify_tables(
    session: AsyncSession,
    info: _Evidence,
    price: UUID | None,
    probe: UUID,
    *,
    successor_probe: UUID | None = None,
) -> None:
    found = {}
    for stmt in _GROUPS:
        for name, count, digest in await session.execute(stmt):
            found[name] = (count, digest)
    if found != {table: info.current[table] for table in _TABLES}:
        raise ValueError(_BLOCK)
    if successor_probe is not None:
        if successor_probe == probe or price is not None or info.held is None:
            raise ValueError(_BLOCK)
        # The direct historical path covers the operational tables. This one-hop
        # successor also requires every other static table from both manifests.
        # The large snapshot documents alone can exhaust the statement budget
        # before the aggregate returns. Reuse the locked/keyset digest reader.
        # No additions are legal here, and BOTH signed manifests must match.
        snapshots = "data_snapshots"
        if snapshots not in info.current or snapshots not in info.prior:
            raise ValueError(_BLOCK)
        await multi._verify_appended(
            session, snapshots, set(), info.prior[snapshots], info.current[snapshots]
        )
        names = sorted(info.current.keys() - set(_TABLES) - _SPECIAL - {snapshots})
        for start in range(0, len(names), 16):
            batch = names[start : start + 16]
            if any(not re.fullmatch("[a-z][a-z_0-9]{0,62}", name) for name in batch):
                raise ValueError(_BLOCK)
            stmt = text(" UNION ALL ".join(_statement(name) for name in batch))
            if {n: (count, h) for n, count, h in await session.execute(stmt)} != {
                n: info.current[n] for n in batch
            }:
                raise ValueError(_BLOCK)
    for name, delta in (("audit_events", price), ("idempotency_records", probe)):
        extra = successor_probe if name == "idempotency_records" else None
        observed = 0
        rows = await session.stream(_DELTAS[name])
        prior: list[bytes] = []
        added: list[bytes] = []
        try:
            async for identity, digest in rows:
                if extra is not None and identity == extra:
                    observed += 1
                    continue
                (added if identity == delta else prior).append(digest)
                if len(added) > 1 or len(prior) > info.prior[name][0]:
                    raise ValueError(_BLOCK)
        finally:
            await rows.close()
        if (
            observed != int(extra is not None)
            or len(added) != (0 if delta is None else 1)
            or _digest(prior) != info.prior[name]
            or _digest(prior + added) != info.current[name]
        ):
            raise ValueError(_BLOCK)


_OBSERVED_GROUPS = [
    text(" UNION ALL ".join(_statement(t) for t in _TABLES[i : i + 16] if t not in APPENDS))
    for i in range(0, len(_TABLES), 16)
]
# Independently reconstruct both complete row streams. An update to an old
# record, including a same-count substitution, cannot be hidden by an append.
_OBSERVED_DELTAS = {
    name: text(f"""
         SELECT id, sha256(convert_to(row_to_json(t)::text,'UTF8')) FROM public.{name} t
    """).execution_options(yield_per=128)
    for name in APPENDS
}


async def _verify_observed_tables(
    session: AsyncSession, info: _Evidence, changes: dict[str, set[UUID]]
) -> None:
    found = {}
    for stmt in _OBSERVED_GROUPS:
        for name, count, digest in await session.execute(stmt):
            found[name] = (count, digest)
    if changes.keys() != APPENDS.keys() or found != {
        n: info.current[n] for n in _TABLES if n not in APPENDS
    }:
        raise ValueError(_BLOCK)
    for name, stmt in _OBSERVED_DELTAS.items():
        if len(changes[name]) != APPENDS[name]:
            raise ValueError(_BLOCK)
        prior: list[bytes] = []
        added: list[bytes] = []
        rows = await session.stream(stmt)
        try:
            async for identity, digest in rows:
                (added if identity in changes[name] else prior).append(digest)
                if len(added) > APPENDS[name] or len(prior) > info.prior[name][0]:
                    raise ValueError(_BLOCK)
        finally:
            await rows.close()
        if _digest(prior) != info.prior[name] or _digest(prior + added) != info.current[name]:
            raise ValueError(_BLOCK)


async def _price_check(session: AsyncSession, info: _Evidence) -> UUID:
    """The only independent append was a successful, unchanged scheduled price check."""
    query = select(AuditEvent).where(
        (AuditEvent.created_at >= info.before) | (AuditEvent.occurred_at >= info.before)
    )
    if info.previous or info.calendar:
        query = query.where(AuditEvent.action == "platform.sol_standard_price_checked")
    row = (await session.scalars(query.limit(2).execution_options(populate_existing=True))).one()
    payload = row.payload
    document = payload.get("source_document")
    if (
        row.actor_id != "local:platform-profile"
        or row.action != "platform.sol_standard_price_checked"
        or row.schema_version != "sol_official_prices_v1"
        or not isinstance(document, str)
        or not info.started
        <= row.created_at
        <= _timestamp(payload.get("started_at"))
        <= row.occurred_at
        <= info.frozen
        or payload
        != {
            "started_at": payload["started_at"],
            "publisher_effective_at": None,
            "failure_code": None,
            "source_document": document,
            "source_url": OFFICIAL_PRICE_URL,
            "source_sha256": hashlib.sha256(document.encode()).hexdigest(),
            "prices": parse_standard_prices(document).model_dump(mode="json"),
            "rate_change": "unchanged",
        }
    ):
        raise ValueError(_BLOCK)
    await _require_canonical_audit_event(session, row)
    return row.id


async def _identity(
    session: AsyncSession,
    account: UUID,
    source: MonitorReplacement,
    info: _Evidence,
    cfg: EngineSettings,
    *,
    historical: bool = False,
) -> UUID:
    from nexus.ops.agent_paper_loop import agent_paper_host_identity

    prior_revision = source.version[-40:]
    worker, version = agent_paper_host_identity(
        cfg.model_copy(update={"release_revision": prior_revision}),
        worker_id=f"agent-paper-loop-{source.attempt}",
        account_id=account,
    )
    archived = await _archived_probe_state(session, account, worker) if historical else None
    state = archived if historical else await latest_probe_state(session, account)
    bound: dict[str, object] = {"proof": info.proof}
    if info.held is not None:
        if type(state) is not AstraIntakeHold or state != info.held:
            raise ValueError(_BLOCK)
        bound["contract"] = (
            info.window.contract
            if info.window
            else OBSERVED
            if info.previous
            else "published_held_v2"
        )
        state = state.prior
    if (
        not re.fullmatch("[a-f0-9]{40}", prior_revision)
        or type(state) is not ResearchOnlyState
        or state.worker != worker
        or source.worker != worker
        or state.version != version
        or source.version != version
        or state.operation_id != str(source.attempt)
        or state.split_identity != info.identity
        or _timestamp(state.started) != info.started
        or not info.started <= _timestamp(state.recorded_at) <= info.frozen
        or state.stage != "research_only_startup"
        or state.reason != "RESEARCH_ONLY_ACTIVE"
        or state.consecutive
        or state.total
        or state.stage_ms
        or state.elapsed_ms
        or state.pause_outcome
        or state.sealed_history != source.sealed_history
    ):
        raise ValueError(_BLOCK)
    if historical:
        if type(archived) is not AstraIntakeHold:
            raise ValueError(_BLOCK)
        direct = await _monitor_only_origin_hash(
            session,
            account_id=account,
            operation_id=source.attempt,
            worker=worker,
            version=version,
            exited_at=info.exited,
            source_schema=_HEAD,
            source_is_research=True,
            source_seal=source.sealed_history,
            source_exit_hash=source.source_exit_hash,
            state=archived,
            historical=True,
        )
    else:
        direct = await monitor_only_origin_hash(
            session,
            account_id=account,
            operation_id=source.attempt,
            worker=worker,
            version=version,
            exited_at=info.exited,
            source_schema=_HEAD,
            source_is_research=True,
            source_seal=source.sealed_history,
            source_exit_hash=source.source_exit_hash,
        )
    if source.digest != idle_origin(direct, bound):
        raise ValueError(_BLOCK)
    return await _original_probe(session, account, worker, info)


async def _original_probe(
    session: AsyncSession, account: UUID, worker: str, info: _Evidence
) -> UUID:
    probe = (
        await session.execute(
            text("""
        SELECT id FROM public.idempotency_records WHERE created_at BETWEEN :started AND :frozen
        AND route='agent-paper-host-read-probe-v1' AND schema_version=:probe_schema
        AND idempotency_key=:worker AND actor_id=:actor AND formal_budget_binding_id IS NULL
    """),
            dict(
                started=info.started,
                frozen=info.frozen,
                worker=worker,
                actor="host-read-probe:" + str(account),
                probe_schema=ASTRA_SCHEMA if info.held is not None else RESEARCH_SCHEMA,
            ),
        )
    ).scalar_one()
    if not isinstance(probe, UUID):
        raise ValueError(_BLOCK)
    return probe


async def _authorities(session: AsyncSession, account: UUID, read_only: bool) -> None:
    # Reconstruct all nine original holds and their exact active grants. These
    # readers check the hold digest, rule ownership, revocation and grant times.
    rules = (
        await session.execute(
            text("""
       SELECT r.id, r.instrument_id FROM public.sec_monitor_rules r
       WHERE r.account_id=:account AND (SELECT count(*) FROM public.sec_monitor_rules)=3
    """),
            dict(account=account),
        )
    ).all()
    if len({r.instrument_id for r in rules}) != 3:
        raise ValueError(_BLOCK)
    for rule in rules:
        grant = await read_active_permit(session, rule_id=rule.id)
        enabled = await read_observation_enable(session, rule.id)
        if (
            grant is None
            or not grant.until_revoked
            or grant.expires_at is not None
            or enabled is None
            or enabled.permit_id != grant.id
        ):
            raise ValueError(_BLOCK)
    # Includes canonical loss and new-slots-only audits, immutable three-run
    # settlement and original reservation. It never clears or accepts a new loss.
    if await disposed_cycle(session, account=account, read_only=read_only) is None:
        raise ValueError(_BLOCK)


_IDLE_PREFIX = """
 SELECT NOT pg_is_in_recovery()
    AND current_setting('transaction_read_only')=:mode
    AND current_setting('transaction_isolation')=:isolation
    AND (SELECT count(*)=1 AND min(version_num)=:head FROM public.alembic_version)
    AND :exited < clock_timestamp()-interval '30 seconds'
    AND NOT EXISTS (SELECT FROM pg_prepared_xacts WHERE database=current_database())
    AND NOT EXISTS (SELECT FROM pg_stat_activity WHERE datname=current_database()
        AND pid<>pg_backend_pid() AND backend_type='client backend'
        AND (xact_start IS NOT NULL OR state IS DISTINCT FROM 'idle'))
    AND NOT EXISTS (SELECT FROM public.jobs WHERE finished_at IS NULL
        OR status NOT IN ('succeeded','failed','skipped','dead_letter')
        OR greatest(created_at,started_at,finished_at)>=:jobs_until)
    AND NOT EXISTS (SELECT FROM public.job_leases WHERE
        greatest(created_at,expires_at,heartbeat_at,acquired_at)>=:jobs_until)
    AND NOT EXISTS (SELECT FROM public.job_attempts WHERE finished_at IS NULL
        OR outcome='running' OR greatest(created_at,started_at,finished_at)>=:jobs_until)
    AND NOT EXISTS (SELECT FROM public.outbox_delivery_attempts WHERE finished_at IS NULL
        OR outcome='delivering' OR greatest(created_at,started_at,finished_at)>=:started)
    AND NOT EXISTS (SELECT FROM public.outbox_events WHERE
        greatest(created_at,published_at,dead_lettered_at)>=:started)
    AND NOT EXISTS (SELECT FROM public.agent_paper_cycles WHERE execution_locked IS NOT TRUE)
    AND NOT EXISTS (SELECT FROM public.broker_commands)
    AND NOT EXISTS (SELECT FROM public.bark_sec_notice_bindings)
    AND (SELECT count(*)=9 FROM public.idempotency_records
        WHERE route='agent-paper-bark-hold-v1')
    AND (SELECT count(*)=1 FROM public.worker_heartbeats
        WHERE queue='agent_paper' AND worker_id=:worker AND process_version=:version
        AND migration_head=:head AND started_at=:started
        AND created_at BETWEEN :started AND :frozen
        AND seen_at BETWEEN created_at AND :exited)
    AND NOT EXISTS (SELECT FROM public.worker_heartbeats
        WHERE greatest(started_at,created_at,seen_at)>=:started
        AND NOT (
           (queue='general'
             AND worker_id ~ '^agent-general-[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
             AND process_version=:general AND migration_head=:head
             AND started_at<=created_at AND created_at<=clock_timestamp()
             AND started_at<=seen_at AND seen_at<=clock_timestamp())
           OR (queue='agent_paper' AND worker_id=:worker)
"""
_IDLE_SUFFIX = """
           OR (:mode='off' AND queue='agent_paper' AND started_at>:exited
             AND created_at=transaction_timestamp() AND seen_at>=started_at
             AND seen_at<=clock_timestamp() AND migration_head=:head
             AND xmin=pg_current_xact_id_if_assigned()::xid)))
    AND (SELECT count(*)=:own FROM public.worker_heartbeats
         WHERE queue='agent_paper' AND xmin=pg_current_xact_id_if_assigned()::xid)
"""
_IDLE = text(_IDLE_PREFIX + _IDLE_SUFFIX)
# Keep the historical predicate unchanged. Only this branch permits the
# additional, already stale monitor row. The provisional publisher must have
# started strictly after that monitor's exit and be the sole local INSERT.
_IDLE_SUCCESSOR = text(
    _IDLE_PREFIX
    + """
           OR (queue='agent_paper' AND worker_id=:monitor)
"""
    + _IDLE_SUFFIX
    + """
    AND :monitor_exit < clock_timestamp() - interval '30 seconds'
    AND (SELECT count(*)=:total FROM public.worker_heartbeats)
    AND (SELECT count(*)=1 FROM public.worker_heartbeats
         WHERE queue='agent_paper' AND worker_id=:monitor
         AND process_version=:version AND migration_head=:head
         AND started_at=:monitor_started AND created_at=:monitor_created
         AND seen_at BETWEEN :recorded AND :monitor_exit
         AND xmin IS DISTINCT FROM pg_current_xact_id_if_assigned()::xid)
    AND NOT EXISTS (SELECT FROM public.worker_heartbeats
         WHERE queue='agent_paper' AND xmin=pg_current_xact_id_if_assigned()::xid
         AND (started_at<=:monitor_exit OR worker_id IN (:worker,:monitor)))
"""
)


class _Staged(NamedTuple):
    transaction: object
    identity: UUID
    worker: str
    version: str
    started: datetime
    seen: datetime
    created: datetime
    v4_binding: tuple[str, UUID] | None = None
    verified: bool = False


_STAGE_KEY = "nexus_observed_split_first_pulse"


async def _fresh(session: AsyncSession, row: WorkerHeartbeat) -> None:
    from nexus.paper.host_probe_state import _verified_host

    cfg = session.info["engine_settings"]
    now = await _verified_host(
        session, worker=row.worker_id, started=row.started_at, version=row.process_version
    )
    require_manual_host(
        [row], now=now, release_revision=cfg.release_revision, scope_hash=manual_host_scope(cfg)
    )


def _check_v4_worker(
    session: AsyncSession, worker: str, version: str, binding: tuple[str, UUID]
) -> None:
    from nexus.ops.agent_paper_loop import agent_paper_host_identity

    cfg = session.info.get("engine_settings")
    if (
        type(binding) is not tuple
        or len(binding) != 2
        or not _sha(binding[0])
        or type(binding[1]) is not UUID
        or not binding[1].int
        or not isinstance(cfg, EngineSettings)
        or not sdk_configured(cfg)
        or cfg.agent_paper_account_id is None
        or agent_paper_host_identity(
            cfg, worker_id=f"agent-paper-loop-{binding[1]}", account_id=cfg.agent_paper_account_id
        )
        != (worker, version)
    ):
        raise ValueError(_BLOCK)


async def stage_observed_pulse(
    session: AsyncSession,
    *,
    worker: str,
    version: str,
    started: datetime,
    seen: datetime,
    v4_binding: tuple[str, UUID] | None = None,
) -> None:
    """Only stage a never-published identity. No previous pulse may be renewed here."""
    from sqlalchemy.dialects.postgresql import insert

    transaction = session.sync_session.get_transaction()
    if transaction is None or session.in_nested_transaction() or _STAGE_KEY in session.info:
        raise ValueError(_BLOCK)
    if v4_binding is not None:
        _check_v4_worker(session, worker, version, v4_binding)
    row = await session.scalar(
        insert(WorkerHeartbeat)
        .values(
            queue="agent_paper",
            worker_id=worker,
            process_version=version,
            migration_head=_HEAD,
            started_at=started,
            seen_at=seen,
        )
        .on_conflict_do_nothing()
        .returning(WorkerHeartbeat)
    )
    if row is None or (row.worker_id, row.process_version, row.started_at, row.seen_at) != (
        worker,
        version,
        started,
        seen,
    ):
        raise ValueError(_BLOCK)
    await _fresh(session, row)
    session.info[_STAGE_KEY] = _Staged(
        transaction, row.id, worker, version, started, seen, row.created_at, v4_binding
    )


async def match_observed_pulse(
    session: AsyncSession, pulse: WorkerHeartbeat, *, v4_digest: str | None = None
) -> None:
    """History verification may outlast a pulse. This row is still private to its INSERT."""
    witness = session.info.get(_STAGE_KEY)
    if (
        not isinstance(witness, _Staged)
        or witness.transaction is not session.sync_session.get_transaction()
        or session.in_nested_transaction()
        or pulse.id != witness.identity
        or (witness.v4_binding[0] if witness.v4_binding else None) != v4_digest
        or witness.verified
    ):
        raise ValueError(_BLOCK)
    if witness.v4_binding is not None:
        _check_v4_worker(session, witness.worker, witness.version, witness.v4_binding)
    stored = await session.scalar(
        select(WorkerHeartbeat.id).where(
            WorkerHeartbeat.id == witness.identity,
            WorkerHeartbeat.queue == "agent_paper",
            WorkerHeartbeat.worker_id == witness.worker,
            WorkerHeartbeat.process_version == witness.version,
            WorkerHeartbeat.started_at == witness.started,
            WorkerHeartbeat.seen_at == witness.seen,
            WorkerHeartbeat.created_at == witness.created,
            WorkerHeartbeat.migration_head == _HEAD,
            text(
                "xmin=pg_current_xact_id_if_assigned()::xid AND created_at=transaction_timestamp()"
            ),
        )
    )
    if stored != pulse.id:
        raise ValueError(_BLOCK)


async def refresh_observed_pulse(
    session: AsyncSession,
    *,
    worker: str,
    seen: datetime,
    v4_binding: tuple[str, UUID] | None = None,
) -> None:
    """The initial insert and the completion timestamp must belong to one row."""
    from sqlalchemy import update

    w = session.info.get(_STAGE_KEY)
    if (
        not isinstance(w, _Staged)
        or w.transaction is not session.sync_session.get_transaction()
        or session.in_nested_transaction()
        or worker != w.worker
        or v4_binding != w.v4_binding
        or (v4_binding is not None and not w.verified)
        or seen <= w.seen
    ):
        raise ValueError(_BLOCK)
    if v4_binding is not None:
        _check_v4_worker(session, worker, w.version, v4_binding)
    actual = await session.scalar(
        update(WorkerHeartbeat)
        .where(
            WorkerHeartbeat.id == w.identity,
            WorkerHeartbeat.queue == "agent_paper",
            WorkerHeartbeat.worker_id == w.worker,
            WorkerHeartbeat.process_version == w.version,
            WorkerHeartbeat.started_at == w.started,
            WorkerHeartbeat.seen_at == w.seen,
            WorkerHeartbeat.created_at == w.created,
            WorkerHeartbeat.migration_head == _HEAD,
            text(
                "xmin=pg_current_xact_id_if_assigned()::xid AND created_at=transaction_timestamp()"
            ),
        )
        .values(seen_at=seen)
        .returning(WorkerHeartbeat.id)
        .execution_options(synchronize_session=False)
    )
    if actual != w.identity:
        raise ValueError(_BLOCK)


async def require_fresh_publication(
    session: AsyncSession, *, worker: str, seen: datetime, committed: bool
) -> None:
    """Check the actual first pulse before commit and again from a separate reader."""
    row = (
        await session.scalars(
            select(WorkerHeartbeat)
            .where(
                WorkerHeartbeat.worker_id == worker,
                WorkerHeartbeat.queue == "agent_paper",
                WorkerHeartbeat.seen_at == seen,
            )
            .execution_options(populate_existing=True)
        )
    ).one_or_none()
    if row is None:
        raise ValueError(_BLOCK)
    if not committed:
        w = session.info.get(_STAGE_KEY)
        if (
            not isinstance(w, _Staged)
            or w.transaction is not session.sync_session.get_transaction()
            or (row.id, row.worker_id, row.process_version, row.started_at, row.created_at)
            != (w.identity, w.worker, w.version, w.started, w.created)
            or row.seen_at <= w.seen
        ):
            raise ValueError(_BLOCK)
    await _fresh(session, row)


def _settings(session: AsyncSession, account: UUID, read_only: bool) -> EngineSettings:
    cfg = session.info.get("engine_settings")
    if (
        type(read_only) is not bool
        or not isinstance(cfg, EngineSettings)
        or not sdk_configured(cfg)
        or cfg.agent_paper_account_id != account
        or not cfg.agent_paper_manual_enabled
        or not cfg.agent_paper_cycle_enabled
        or cfg.formal_budget_protection_enabled
        or not session.in_transaction()
        or session.in_nested_transaction()
        or session.new
        or session.dirty
        or session.deleted
    ):
        raise ValueError(_BLOCK)
    return cfg


async def require_idle_split(
    session: AsyncSession, *, account: UUID, source: MonitorReplacement, read_only: bool
) -> None:
    """Check the original snapshot or fence and recheck before publishing the successor.

    For publication the caller has already inserted its provisional heartbeat.
    A failure must abort that transaction. No grants or evidence are written here.
    """
    try:
        cfg = _settings(session, account, read_only)
        info = _evidence(source)
        await session.execute(text("SET LOCAL row_security = off"))
        await session.execute(text("SET LOCAL TIME ZONE 'UTC'"))
        if not read_only:
            if not await try_lock_portfolio_account(session, account):
                raise ValueError(_BLOCK)
            await _require_bark_publication_fence(session)
            await fence_loss(session)
            await session.execute(_FENCE)
            if info.previous:
                await session.execute(
                    text(
                        "LOCK TABLE public.data_artifacts, public.data_snapshots "
                        "IN SHARE ROW EXCLUSIVE MODE NOWAIT"
                    )
                )
        if info.window or info.calendar:
            await multi.additional_fences(session, info, set(_TABLES) | _SPECIAL, read_only)
        # Refresh the backend view *after* getting the fences. Once they are
        # held, any prospective writer queues behind this publication.
        await session.execute(text("SELECT pg_stat_clear_snapshot()"))
        if (
            await session.scalar(
                _IDLE,
                dict(
                    mode="on" if read_only else "off",
                    isolation="repeatable read" if read_only else "read committed",
                    own=0 if read_only else 1,
                    head=_HEAD,
                    worker=source.worker,
                    version=source.version,
                    started=info.started,
                    jobs_until=info.frozen if info.calendar else info.started,
                    exited=info.exited,
                    frozen=info.frozen,
                    general=CURRENT_GENERAL_WORKER_PROCESS_VERSION,
                ),
            )
            is not True
        ):
            raise ValueError(_BLOCK)
        if (
            set(
                await session.scalars(
                    text("SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname='public'")
                )
            )
            != info.current.keys()
        ):
            raise ValueError(_BLOCK)
        if not read_only:
            pulse = (
                await session.scalars(
                    select(WorkerHeartbeat)
                    .where(
                        WorkerHeartbeat.queue == "agent_paper",
                        text("xmin = pg_current_xact_id_if_assigned()::xid"),
                    )
                    .execution_options(populate_existing=True)
                )
            ).one()
            if info.previous:
                await match_observed_pulse(
                    session, pulse, v4_digest=source.digest if info.window else None
                )
            else:
                require_manual_host(
                    [pulse],
                    now=await session.scalar(select(text("clock_timestamp()"))),
                    release_revision=cfg.release_revision,
                    scope_hash=manual_host_scope(cfg),
                )
        probe = await _identity(session, account, source, info, cfg)
        if info.calendar:
            changes = await multi.daily_changes(session, info)
            changes.update(await multi.held_changes(session, info, account, probe, cfg))
            await multi.verify_tables(
                session, info, changes, append=multi._APPEND | multi.DAILY_TABLES
            )
        elif info.window:
            changes = await multi.verify_observations(session, info, account, probe, cfg)
            await multi.verify_tables(session, info, changes)
        elif info.previous:
            price_id = await _price_check(session, info)
            changes = await verify_observations(session, info, account, price_id, probe)
            await _verify_observed_tables(session, info, changes)
        else:
            # A v2 held exit allows NO extra audit, even a successful price check.
            price = None if info.held is not None else await _price_check(session, info)
            await _verify_tables(session, info, price, probe)
        await _authorities(session, account, read_only)
        if info.window and not read_only:
            await match_observed_pulse(session, pulse, v4_digest=source.digest)
            w = session.info[_STAGE_KEY]
            if w.v4_binding[1] in (source.attempt, info.previous, info.window.predecessor):
                raise ValueError(_BLOCK)
            session.info[_STAGE_KEY] = w._replace(verified=True)
    except Exception:
        raise ValueError(_BLOCK) from None


async def validate_idle_parent(
    session: AsyncSession, account: UUID, parent: MonitorReplacement
) -> None:
    """Verify the archived V2 denial and the *wrapped* origin of the split host."""
    try:
        cfg = session.info.get("engine_settings")
        if (
            not isinstance(cfg, EngineSettings)
            or cfg.agent_paper_account_id != account
            or not parent.sdk_research_exit(cfg)
            or parent.interrupted is not None
            or parent.idle_split is None
            or parent.idle_split.get("contract") != "published_held_v2"
        ):
            raise ValueError(_BLOCK)
        info = _evidence(parent)
        if (
            info.held is None
            or info.previous is not None
            or info.window is not None
            or load_idle_exit(
                account=account,
                attempt=parent.attempt,
                revision=parent.version[-40:],
                exit_hash=parent.source_exit_hash,
                exited_at=info.exited,
                binding_seal=parent.sealed_history,
            )
            != parent.idle_split
            or await inspect_research_exit_synthesis_hold(
                session,
                account_id=account,
                worker=parent.worker,
                exited_at=info.exited,
            )
            is not None
        ):
            raise ValueError(_BLOCK)
        await _identity(session, account, parent, info, cfg, historical=True)
    except Exception:
        raise ValueError(_BLOCK) from None


def _successor_identity(
    source: MonitorReplacement, parent: MonitorReplacement, account: UUID, cfg: EngineSettings
) -> UUID:
    from nexus.ops.agent_paper_loop import agent_paper_host_identity

    proof = getattr(source, "idle_successor", None)
    if (
        not source.allows_proven_natural_monitor_holds
        or source.sdk_parent is not parent
        or source.sealed_monitor_exit is not True
        or source.source_is_research is not False
        or source.idle_split is not None
        or source.interrupted is not None
        or source.unpublished_pair is not None
        or source.exited_at is None
        or source.exited_at.tzinfo != UTC
        or not isinstance(source.attempt, UUID)
        or not source.attempt.int
        or source.version != parent.version
        or type(proof) is not dict
        or proof.keys() != {"binding", "rejected", "exit_hash"}
        or any(type(v) is not str for v in proof.values())
    ):
        raise ValueError(_BLOCK)
    _sha(proof["binding"])
    _sha(proof["exit_hash"])
    _sha(source.digest)
    denied = UUID(proof["rejected"])
    if (
        str(denied) != proof["rejected"]
        or not denied.int
        or denied in (source.attempt, parent.attempt)
        or agent_paper_host_identity(
            cfg.model_copy(update={"release_revision": source.version[-40:]}),
            worker_id=f"agent-paper-loop-{source.attempt}",
            account_id=account,
        )
        != (source.worker, source.version)
    ):
        raise ValueError(_BLOCK)
    return denied


async def _successor_probe(
    session: AsyncSession, account: UUID, source: MonitorReplacement, info: _Evidence
) -> tuple[UUID, datetime, datetime, datetime]:
    """Only a single denied monitor may have appended a row to the V2 snapshot."""
    marker = await latest_probe_state(session, account)
    if (
        type(marker) is not MonitorOnlyState
        or marker.worker != source.worker
        or marker.version != source.version
        or marker.operation_id != str(source.attempt)
        or marker.elapsed_ms
        or marker.stage_ms
        or source.exited_at is None
        or await monitor_activation_bark_hold(session, account, marker) is not None
        or await session.scalar(select(bark_hold_exists(sealed_history=source.sealed_history)))
        is not True
    ):
        raise ValueError(_BLOCK)
    started, recorded = _timestamp(marker.started), _timestamp(marker.recorded_at)
    probe, created = (
        await session.execute(
            text("""
            SELECT id, created_at FROM public.idempotency_records
            WHERE route='agent-paper-host-read-probe-v1' AND schema_version=:schema
              AND idempotency_key=:worker AND actor_id=:actor AND formal_budget_binding_id IS NULL
              AND xmin IS DISTINCT FROM pg_current_xact_id_if_assigned()::xid
        """),
            dict(
                schema=MONITOR_SCHEMA, worker=marker.worker, actor="host-read-probe:" + str(account)
            ),
        )
    ).one()
    if (
        not isinstance(probe, UUID)
        or not info.exited < started <= created <= recorded <= source.exited_at
    ):
        raise ValueError(_BLOCK)
    return probe, started, created, recorded


async def require_idle_successor(
    session: AsyncSession, account: UUID, source: MonitorReplacement, *, read_only: bool
) -> None:
    """Fence one sealed monitor successor of an idle V2 split exit, with no replay."""
    from nexus.ops.monitor_unpublished import _RESIDUE

    try:
        cfg = _settings(session, account, read_only)
        parent = source.sdk_parent
        if parent is None:
            raise ValueError(_BLOCK)
        denied = _successor_identity(source, parent, account, cfg)
        info = _evidence(parent)
        await session.execute(text("SET LOCAL row_security = off"))
        await session.execute(text("SET LOCAL TIME ZONE 'UTC'"))
        if not read_only:
            if not await try_lock_portfolio_account(session, account):
                raise ValueError(_BLOCK)
            await _require_bark_publication_fence(session)
            await fence_loss(session)
            await session.execute(_FENCE)
        # Validate all catalog names against both signed manifests before
        # interpolating a name. Extend the original publication fences NOWAIT.
        await multi.additional_fences(session, info, set(_TABLES) | _SPECIAL, read_only)
        from nexus.paper.split_worker_history import worker_binding

        await validate_idle_parent(session, account, parent)
        if await worker_binding(session, publishing=not read_only) != source.idle_workers:
            raise ValueError(_BLOCK)
        probe, started, created, recorded = await _successor_probe(session, account, source, info)
        await session.execute(text("SELECT pg_stat_clear_snapshot()"))
        if (
            await session.scalar(
                _IDLE_SUCCESSOR,
                dict(
                    mode="on" if read_only else "off",
                    isolation="repeatable read" if read_only else "read committed",
                    own=0 if read_only else 1,
                    # Published monitor, two verified general replacements and
                    # only the local candidate when publishing.
                    total=info.current["worker_heartbeats"][0] + 3 + int(not read_only),
                    head=_HEAD,
                    worker=parent.worker,
                    jobs_until=info.started,
                    version=parent.version,
                    started=info.started,
                    exited=info.exited,
                    frozen=info.frozen,
                    general=CURRENT_GENERAL_WORKER_PROCESS_VERSION,
                    monitor=source.worker,
                    monitor_started=started,
                    monitor_created=created,
                    recorded=recorded,
                    monitor_exit=source.exited_at,
                ),
            )
            is not True
            or await session.scalar(_RESIDUE, dict(attempt=denied, needle=str(denied))) is not False
        ):
            raise ValueError(_BLOCK)
        if not read_only:
            pulse = (
                await session.scalars(
                    select(WorkerHeartbeat)
                    .where(
                        WorkerHeartbeat.queue == "agent_paper",
                        text("xmin = pg_current_xact_id_if_assigned()::xid"),
                    )
                    .execution_options(populate_existing=True)
                )
            ).one()
            await _fresh(session, pulse)
        original = await _original_probe(session, account, parent.worker, info)
        await _verify_tables(session, info, None, original, successor_probe=probe)
        await _authorities(session, account, read_only)
    except Exception:
        raise ValueError(_BLOCK) from None
