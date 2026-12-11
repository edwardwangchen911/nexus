"""Prospective official filing custody for an ordinary daily research input gap."""

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from uuid import UUID

from sqlalchemy import DateTime, Select, cast, exists, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.research_maintenance import require_research_open
from nexus.agents.research_usage import require_research_accounting_clear
from nexus.domain.ids import new_uuid7
from nexus.monitoring.durable_sec_contracts import SecRefreshProof
from nexus.monitoring.durable_sec_host import (
    _require_confirmed_refresh,
    current_identity,
    latest_capture,
)
from nexus.monitoring.durable_sec_research import verify_event_evidence
from nexus.monitoring.durable_sec_storage import _lock, rule_state
from nexus.monitoring.filing_archive import SOURCE as FILING_SOURCE
from nexus.monitoring.filing_originals import SOURCE as ORIGINALS_SOURCE
from nexus.ops.filing_collection_once import (
    ACTOR,
    CLAIM,
    AutomaticFilingOrigin,
    _read_record,
    _record_values,
)
from nexus.ops.monitor_batch_prepare import _archive_root
from nexus.ops.monitor_content_local import collect_filing_content
from nexus.ops.monitor_disclosure_refresh import _scope
from nexus.paper.agent_cycle_authority import load_agent_paper_service_calendar_authority
from nexus.paper.candidate_batch import validate_agent_paper_candidate_batch
from nexus.paper.host_probe_state import (
    ResearchOnlyState,
    latest_probe_state,
    require_host_admitting,
)
from nexus.paper.single_sol_obligations import original_slot
from nexus.paper.target_service import lock_portfolio_account
from nexus.persistence.models.data import DataSnapshot
from nexus.persistence.models.monitoring import MonitorPlan
from nexus.persistence.models.runtime import IdempotencyRecord
from nexus.persistence.models.sec_conflicts import SecDisclosureKeyConflict
from nexus.persistence.models.sec_daily import SecDurableDailyEventReceipt
from nexus.persistence.models.sec_monitor import (
    SecDiscoveryCheck,
    SecDiscoveryEvent,
    SecDiscoveryEventRevision,
    SecMonitorRule,
)
from nexus.persistence.models.sec_research import (
    SecEventConsumptionReceipt,
    SecEventResearchBinding,
)
from nexus.persistence.session import session_factory
from nexus.research.durable_sec_index_storage import read_durable_index_capture
from nexus.research.sec_exhibit_storage import configured_exhibit_store
from nexus.settings import EngineSettings

POLICY = "research-monitor-sec-filing-auto-policy"
PAUSE = "research-monitor-sec-filing-auto-stop"
COLLECTION_SECONDS = 60.0
_BLOCKED = "SEC_UNBOUND_CONTENT_NOT_ELIGIBLE"


@dataclass(frozen=True)
class Candidate:
    event_id: UUID
    snapshot_id: UUID
    accession: str


async def _host(session: AsyncSession, account: UUID) -> None:
    require_research_open()
    await require_host_admitting(session, account)
    state = await latest_probe_state(session, account)
    # Do not include the ResearchOnlyState subtypes that carry a source hold.
    if (
        type(state) is not ResearchOnlyState
        or state.consecutive
        or state.reason != "RESEARCH_ONLY_ACTIVE"
    ):
        raise ValueError(_BLOCKED)


async def configure(
    session: AsyncSession, settings: EngineSettings, *, account: UUID, now: datetime, pause: bool
) -> dict[str, object]:
    await lock_portfolio_account(session, account)
    existing = await _read_record(session, POLICY, str(account))
    stopped = await _read_record(session, PAUSE, str(account))
    if pause:
        if existing is not None and stopped is None:
            session.add(
                IdempotencyRecord(
                    **_record_values(PAUSE, str(account), {"policy_id": str(existing.id)})
                )
            )
        return {"status": "paused", "provider_requests": 0, "model_requests": 0}
    if (
        stopped is not None
        or not settings.agent_paper_cycle_enabled
        or settings.agent_paper_formal_model_config_id is None
    ):
        raise ValueError(_BLOCKED)
    await _host(session, account)
    await require_research_accounting_clear(session)
    batch, identities = await validate_agent_paper_candidate_batch(
        session, account_id=account, batch_id=settings.agent_paper_candidate_batch_id, as_of=now
    )
    if {candidate.symbol for candidate in identities} != {"AAPL", "AVGO", "NVDA"}:
        raise ValueError(_BLOCKED)
    rules = tuple(
        await session.scalars(
            select(SecMonitorRule).where(
                SecMonitorRule.account_id == account,
                SecMonitorRule.instrument_id.in_(batch.instrument_ids),
            )
        )
    )
    if len(rules) != 3:
        raise ValueError(_BLOCKED)
    for rule in sorted(rules, key=lambda rule: str(rule.id)):
        await _lock(session, rule)
        if await rule_state(session, rule) != "active":
            raise ValueError(_BLOCKED)
    scope: dict[str, object] = {
        "batch_id": str(batch.batch_id),
        "rules": sorted(str(rule.id) for rule in rules),
    }
    if existing is None:
        activated_at = await session.scalar(select(func.clock_timestamp()))
        if not isinstance(activated_at, datetime) or activated_at < now:
            raise ValueError(_BLOCKED)
        session.add(
            IdempotencyRecord(
                **_record_values(POLICY, str(account), scope), created_at=activated_at
            )
        )
    elif existing.response_payload != scope:
        raise ValueError(_BLOCKED)
    return {"status": "registered", "provider_requests": 0, "model_requests": 0}


async def _policy(
    session: AsyncSession, settings: EngineSettings, account: UUID
) -> IdempotencyRecord | None:
    policy = await _read_record(session, POLICY, str(account))
    if (
        policy is None
        or policy.response_payload.get("batch_id") != str(settings.agent_paper_candidate_batch_id)
        or await _read_record(session, PAUSE, str(account)) is not None
    ):
        return None
    return policy


def _events(
    account: UUID, rules: list[UUID], since: datetime, bucket: datetime
) -> Select[tuple[SecDiscoveryEvent]]:
    event = SecDiscoveryEvent
    return select(event).where(
        event.account_id == account,
        event.rule_id.in_(rules),
        event.first_seen_at > since,
        event.first_seen_at < bucket,
        cast(event.entry["accepted_at"].astext, DateTime(timezone=True)) > since,
        event.observation_receipt_id.is_(None),
        ~exists().where(SecEventResearchBinding.event_id == event.id),
        ~exists().where(SecEventConsumptionReceipt.event_id == event.id),
        ~exists().where(SecDurableDailyEventReceipt.event_id == event.id),
        ~exists().where(SecDiscoveryEventRevision.event_id == event.id),
        ~exists().where(
            SecDisclosureKeyConflict.account_id == account,
            SecDisclosureKeyConflict.instrument_id == event.instrument_id,
            SecDisclosureKeyConflict.event_key == event.event_key,
        ),
    )


def _without_attempts(query: Select[tuple[SecDiscoveryEvent]]) -> Select[tuple[SecDiscoveryEvent]]:
    event = SecDiscoveryEvent
    content_key = func.substr(event.event_key, 5)
    return query.where(
        ~exists().where(
            IdempotencyRecord.actor_id == ACTOR,
            IdempotencyRecord.route == CLAIM,
            IdempotencyRecord.idempotency_key == content_key,
        ),
        ~exists().where(
            DataSnapshot.source.in_((FILING_SOURCE, ORIGINALS_SOURCE)),
            DataSnapshot.provider_object_id == content_key,
        ),
    )


async def _check_candidate(
    session: AsyncSession, event: SecDiscoveryEvent, *, cutoff: datetime, now: datetime
) -> Candidate | None:
    rule = await session.get(SecMonitorRule, event.rule_id)
    if (
        rule is None
        or rule.account_id != event.account_id
        or rule.instrument_id != event.instrument_id
        or await rule_state(session, rule) != "active"
    ):
        return None
    plan = await session.scalar(
        select(MonitorPlan)
        .where(
            MonitorPlan.account_id == event.account_id,
            MonitorPlan.instrument_id == event.instrument_id,
            MonitorPlan.kind == "disclosure",
        )
        .order_by(MonitorPlan.generation.desc())
        .limit(1)
    )
    if plan is not None and now < plan.valid_until:
        return None
    key = event.event_key.removeprefix("sec:")
    if (
        await _read_record(session, CLAIM, key) is not None
        or await session.scalar(
            select(DataSnapshot.id)
            .where(
                DataSnapshot.source.in_((FILING_SOURCE, ORIGINALS_SOURCE)),
                DataSnapshot.provider_object_id == key,
            )
            .limit(1)
        )
        is not None
    ):
        return None
    origin = await session.scalar(
        select(SecDiscoveryCheck.id)
        .where(
            SecDiscoveryCheck.rule_id == rule.id,
            SecDiscoveryCheck.capture_id == event.capture_id,
            SecDiscoveryCheck.checked_at == event.first_seen_at,
            SecDiscoveryCheck.result == "true",
        )
        .limit(1)
    )
    if origin is None:
        return None
    identity = await current_identity(session, rule, now)
    newest = await latest_capture(session, rule, now)
    if newest is None:
        return None
    _, verified = await read_durable_index_capture(
        session, configured_exhibit_store(session), snapshot_id=newest.id, as_of=now
    )
    if verified.index.identity_snapshot_id != identity:
        return None
    entry = verify_event_evidence(event, verified, now=now)
    if entry.accepted_at <= cutoff:
        # A filing accepted before activation could have had an unregistered old request.
        return None
    return Candidate(event.id, newest.id, entry.accession_number)


async def prepare_unbound_content(
    settings: EngineSettings,
    *,
    calendar_id: UUID,
    bucket: datetime,
    repo_root: Path,
    contact: str,
    deadline: float,
    confirmed_refreshes: tuple[SecRefreshProof, ...] | None = None,
) -> dict[str, object]:
    """Use at most one remaining preparation interval, with no job or notification."""
    if settings.agent_paper_account_id is None or not settings.agent_paper_cycle_enabled:
        return {"status": "disabled", "provider_requests": 0}
    account = settings.agent_paper_account_id
    confirmed = {proof.instrument_id: proof for proof in confirmed_refreshes or ()}
    if confirmed_refreshes is not None and (
        not confirmed or len(confirmed) != len(confirmed_refreshes)
    ):
        return {"status": "skipped", "provider_requests": 0}
    loop = asyncio.get_running_loop()
    if deadline - loop.time() < COLLECTION_SECONDS:
        return {"status": "skipped", "provider_requests": 0}
    factory = session_factory(settings)
    begun = False
    try:
        async with asyncio.timeout_at(min(deadline, loop.time() + COLLECTION_SECONDS)):
            async with factory.begin() as db:
                policy = await _policy(db, settings, account)
                if policy is None:
                    return {"status": "disabled", "provider_requests": 0}
                now, current = await _scope(db, settings, account, calendar_id, bucket)
                if not current:
                    return {"status": "skipped", "provider_requests": 0}
                await _host(db, account)
                await require_research_accounting_clear(db)
                raw_rules = policy.response_payload.get("rules")
                if not isinstance(raw_rules, list) or len(raw_rules) != 3:
                    raise ValueError(_BLOCKED)
                rules = [UUID(str(r)) for r in raw_rules]
                if len(set(rules)) != 3:
                    raise ValueError(_BLOCKED)
                query = _events(account, rules, policy.created_at, bucket)
                if confirmed:
                    query = query.where(SecDiscoveryEvent.instrument_id.in_(tuple(confirmed)))
                candidate = None
                for event in await db.scalars(
                    _without_attempts(query)
                    .order_by(SecDiscoveryEvent.first_seen_at, SecDiscoveryEvent.id)
                    .limit(8)
                ):
                    try:
                        candidate = await _check_candidate(
                            db, event, cutoff=policy.created_at, now=now
                        )
                    except ValueError:
                        continue
                    if candidate is not None:
                        proof = confirmed.get(event.instrument_id)
                        if proof is None or proof.snapshot_id == candidate.snapshot_id:
                            break
                        candidate = None
            if candidate is None:
                return {"status": "empty", "provider_requests": 0}
            chosen = candidate

            async def pending_scope(db: AsyncSession) -> tuple[datetime, SecDiscoveryEvent]:
                now, current = await _scope(db, settings, account, calendar_id, bucket)
                await _host(db, account)
                marker = await _policy(db, settings, account)
                event = await db.scalar(query.where(SecDiscoveryEvent.id == chosen.event_id))
                if (
                    marker is None
                    or marker.id != policy.id
                    or event is None
                    or event.instrument_id not in current
                ):
                    raise ValueError(_BLOCKED)
                return now, event

            async def verify_confirmed(
                db: AsyncSession, rule: SecMonitorRule, now: datetime
            ) -> None:
                proof = confirmed.get(rule.instrument_id)
                if proof is not None:
                    await _require_confirmed_refresh(db, rule, proof, bucket, now)

            async def authorize(db: AsyncSession) -> AutomaticFilingOrigin:
                now, event = await pending_scope(db)
                rule = await db.get(SecMonitorRule, event.rule_id)
                if rule is None:
                    raise ValueError(_BLOCKED)
                await _lock(db, rule)
                await verify_confirmed(db, rule, now)
                await require_research_accounting_clear(db)
                if await _check_candidate(db, event, cutoff=policy.created_at, now=now) != chosen:
                    raise ValueError(_BLOCKED)
                calendar = await load_agent_paper_service_calendar_authority(
                    db, now=now, expected_calendar_authority_id=calendar_id
                )
                day_count, bucket_count = (
                    await db.execute(
                        select(
                            func.count(),
                            func.count().filter(
                                IdempotencyRecord.response_payload["automatic"]["bucket"].astext
                                == bucket.isoformat()
                            ),
                        )
                        .select_from(IdempotencyRecord)
                        .where(
                            IdempotencyRecord.actor_id == ACTOR,
                            IdempotencyRecord.route == CLAIM,
                            IdempotencyRecord.response_payload["automatic"]["account_id"].astext
                            == str(account),
                            IdempotencyRecord.response_payload["automatic"]["session"].astext
                            == calendar.session.isoformat(),
                        )
                    )
                ).one()
                if day_count >= len(rules) or bucket_count:
                    raise ValueError(_BLOCKED)
                return AutomaticFilingOrigin(account, event.id, calendar.session, bucket)

            async def verify_current(db: AsyncSession) -> None:
                now, event = await pending_scope(db)
                rule = await db.get(SecMonitorRule, event.rule_id)
                if rule is None:
                    raise ValueError(_BLOCKED)
                await _lock(db, rule)
                if await rule_state(db, rule) != "active":
                    raise ValueError(_BLOCKED)
                await verify_confirmed(db, rule, now)
                await require_research_accounting_clear(db)
                latest = await latest_capture(db, rule, now)
                if latest is None or latest.id != chosen.snapshot_id:
                    raise ValueError(_BLOCKED)
                calendar = await load_agent_paper_service_calendar_authority(
                    db, now=now, expected_calendar_authority_id=calendar_id
                )
                slot = original_slot(calendar.session)
                if slot <= now < slot + timedelta(minutes=5):
                    raise ValueError(_BLOCKED)

            async def before_request() -> None:
                nonlocal begun
                async with factory.begin() as db:
                    await verify_current(db)
                begun = True

            result = await collect_filing_content(
                settings,
                index_snapshot_id=chosen.snapshot_id,
                accession=chosen.accession,
                archive_dir=_archive_root(repo_root) / str(new_uuid7()),
                contact=contact,
                authorize_automatic=authorize,
                before_request=before_request,
                before_import=verify_current,
            )
            return {"status": result["status"], "provider_requests": result["provider_requests"]}
    except Exception:
        return {"status": "deferred", "provider_requests": None if begun else 0}
    finally:
        await factory.kw["bind"].dispose()
