"""Host adapters for registered SEC scopes; no research authority or TTL extension."""

from datetime import datetime, timedelta
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Literal
from uuid import UUID, uuid4

from sqlalchemy import case, func, or_, select, true, tuple_
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.audit.service import append_audit_event
from nexus.jobs.models import job_input_hash
from nexus.market.current_identity import SOURCE as IDENTITY_SOURCE
from nexus.market.current_identity import identity_parse_scope
from nexus.market.current_listing_revision import SOURCE as LISTING_SOURCE
from nexus.market.object_store import ObjectIOSlotUnavailable, ProviderObjectIOUnavailable
from nexus.monitoring.durable_sec_contracts import SecFirstBucketDiscovery, SecRefreshProof
from nexus.monitoring.durable_sec_storage import (
    _lock,
    _publish_discovery_notice,
    _record_discovery_facts,
    record_discovery_with_counts,
    rule_state,
)
from nexus.notifications.bark_sec_permits import read_observation_enable
from nexus.persistence.models.data import DataSnapshot
from nexus.persistence.models.monitoring import MonitorIncrement
from nexus.persistence.models.runtime import AuditEvent, IdempotencyRecord
from nexus.persistence.models.sec_daily import SecDurableDailyEventReceipt
from nexus.persistence.models.sec_monitor import (
    SecDiscoveryCheck,
    SecDiscoveryEvent,
    SecMonitorRule,
)
from nexus.persistence.models.sec_research import (
    SecEventConsumptionReceipt,
    SecEventResearchBinding,
)
from nexus.research.artifact_read_scope import artifact_read_scope
from nexus.research.sec_exhibit_storage import _read_identity, configured_exhibit_store
from nexus.workbench.evidence_read_scope import evidence_read_scope

if TYPE_CHECKING:
    from nexus.paper.host_probe_state import ResearchOnlyState
    from nexus.settings import EngineSettings

SOURCE = "sec_durable_disclosure_index"
FIRST_BUCKET_CLAIM = "research-monitor-sec-first-bucket-prepare"
FIRST_BUCKET_SCHEMA = "sec_first_bucket_v1"


async def registered_rule(
    session: AsyncSession, account_id: UUID, instrument_id: UUID
) -> SecMonitorRule | None:
    row: SecMonitorRule | None = await session.scalar(
        select(SecMonitorRule)
        .where(
            SecMonitorRule.account_id == account_id,
            SecMonitorRule.instrument_id == instrument_id,
        )
        .execution_options(populate_existing=True)
    )

    return row


async def current_identity(session: AsyncSession, rule: SecMonitorRule, now: datetime) -> UUID:
    store = configured_exhibit_store(session)
    original = await _read_identity(
        session, store, snapshot_id=rule.identity_snapshot_id, as_of=now
    )
    if (original.instrument_id, original.identity.cik) != (
        rule.instrument_id,
        rule.issuer_cik,
    ) or original.checked_at > now:
        raise ValueError("SEC_DURABLE_IDENTITY_INVALID")
    latest = await session.scalar(
        select(DataSnapshot)
        .where(
            DataSnapshot.source.in_((IDENTITY_SOURCE, LISTING_SOURCE)),
            DataSnapshot.payload["instrument_id"].astext == str(rule.instrument_id),
            DataSnapshot.created_at <= now,
            DataSnapshot.available_at <= now,
            DataSnapshot.observed_at <= now,
            DataSnapshot.received_at <= now,
        )
        .order_by(
            DataSnapshot.observed_at.desc(), DataSnapshot.created_at.desc(), DataSnapshot.id.desc()
        )
        .limit(1)
    )
    if latest is None:
        raise ValueError("SEC_DURABLE_IDENTITY_INVALID")
    proof = await _read_identity(session, store, snapshot_id=latest.id, as_of=now)
    if (proof.instrument_id, proof.identity.cik) != (
        rule.instrument_id,
        rule.issuer_cik,
    ) or proof.checked_at > now:
        raise ValueError("SEC_DURABLE_IDENTITY_INVALID")
    return latest.id


async def latest_capture(
    session: AsyncSession, rule: SecMonitorRule, now: datetime
) -> DataSnapshot | None:
    visible = (
        DataSnapshot.source == SOURCE,
        DataSnapshot.created_at <= now,
        DataSnapshot.available_at <= now,
        DataSnapshot.observed_at <= now,
        DataSnapshot.received_at <= now,
    )
    rank = (
        DataSnapshot.observed_at,
        DataSnapshot.available_at,
        DataSnapshot.received_at,
        DataSnapshot.created_at,
        DataSnapshot.id,
    )
    order = tuple(column.desc() for column in rank)
    prefix = DataSnapshot.provider_object_id.startswith(f"{rule.instrument_id}:")

    # A matching prefix alone already qualifies under the original OR.
    # Its best visible rank is a lower bound, never a replacement for the
    # JSON identity check. All five columns are NOT NULL. Use one snapshot
    # and CASE (not predicate ordering) to avoid detoasting older payloads.
    floor = select(*rank).where(*visible, prefix).order_by(*order).limit(1).cte()
    eligible = or_(floor.c.id.is_(None), tuple_(*rank) >= tuple_(*floor.c))
    matches = or_(
        prefix, DataSnapshot.payload["index"]["instrument_id"].astext == str(rule.instrument_id)
    )
    row: DataSnapshot | None = await session.scalar(
        select(DataSnapshot)
        .outerjoin(floor, true())
        .where(*visible, case((eligible, matches), else_=False))
        .order_by(*order)
        .limit(1)
    )
    return row


async def claim_refresh(
    session: AsyncSession,
    *,
    rule: SecMonitorRule,
    now: datetime,
    scheduled: datetime,
    repo_root: Path,
    contact: str | None,
    candidate_keys: tuple[str, ...] = (),
    restricted_scope: tuple[str, UUID] | None = None,
    restricted_probe_total: int | None = None,
    reviewed_closure: dict[str, object] | None = None,
    managed_source: "ResearchOnlyState | None" = None,
) -> dict[str, object] | None:
    from nexus.ops.monitor_batch_prepare import _archive_root
    from nexus.ops.monitor_disclosure_refresh import (
        CLAIM,
        FEED,
        REUSE_MAX_AGE_SECONDS,
        SCHEMA,
        _bucket,
        _report_refresh_failure,
    )
    from nexus.research.durable_sec_index_storage import read_durable_index_capture

    await _lock(session, rule)
    if await rule_state(session, rule) != "active":
        return {"status": "paused", "reason": "SEC_DURABLE_RULE_INACTIVE"}
    if now < rule.effective_at or now < rule.created_at:
        return {"status": "unknown", "reason": "SEC_DURABLE_SCOPE_NOT_EFFECTIVE"}
    try:
        identity_id = await current_identity(session, rule, now)
        latest = await latest_capture(session, rule, now) if restricted_scope is None else None
        if latest is not None:
            try:
                _, capture = await read_durable_index_capture(
                    session, configured_exhibit_store(session), snapshot_id=latest.id, as_of=now
                )
                index = capture.index
                if (
                    (index.instrument_id, index.issuer_cik, index.identity_snapshot_id)
                    == (
                        rule.instrument_id,
                        rule.issuer_cik,
                        identity_id,
                    )
                    and timedelta(0)
                    <= now - index.received_at
                    <= timedelta(seconds=REUSE_MAX_AGE_SECONDS)
                    and not set(candidate_keys).difference(
                        e.accession_number for e in index.entries
                    )
                ):
                    return None
            except (ValueError, OSError):
                # A bad latest source is never replaced by an older cached source.
                # A new bucket may collect new originals through the normal once gate.
                pass
    except ProviderObjectIOUnavailable as error:
        # A slot rejection starts no object reader. A deadline can leave one running.
        if restricted_scope is not None and not isinstance(error, ObjectIOSlotUnavailable):
            raise
        # The issuer's read failed before this transaction could claim a collect.
        _report_refresh_failure(scheduled, "claim", error)
        return {"status": "unknown", "reason": "SEC_BASELINE_SCOPE_UNAVAILABLE"}
    previous = await session.scalar(
        select(AuditEvent.id)
        .where(
            AuditEvent.action == CLAIM,
            AuditEvent.payload["account_id"].astext == str(rule.account_id),
            AuditEvent.payload["instrument_id"].astext == str(rule.instrument_id),
            AuditEvent.payload["feed"].astext == FEED,
            AuditEvent.payload["scheduled_at"].astext == scheduled.isoformat(),
        )
        .limit(1)
    )
    if previous is not None:
        return {"status": "already_claimed"}
    if contact is None:
        return {"status": "blocked", "reason": "SEC_MONITOR_CONTACT_REQUIRED"}
    at = await session.scalar(select(func.clock_timestamp()))
    if not isinstance(at, datetime) or _bucket(at) != scheduled:
        raise ValueError("MONITOR_REFRESH_BUCKET_UNAVAILABLE")
    operation = uuid4()
    claim: dict[str, object] = dict(
        operation_id=str(operation),
        account_id=str(rule.account_id),
        instrument_id=str(rule.instrument_id),
        rule_id=str(rule.id),
        durable_sec=True,
        identity_snapshot_id=str(identity_id),
        issuer_cik=rule.issuer_cik,
        feed=FEED,
        listed_history=False,
        scheduled_at=scheduled.isoformat(),
        archive_dir=str(_archive_root(repo_root) / f"index-{rule.issuer_cik}-{operation}"),
    )
    if restricted_scope is not None:
        worker, calendar = restricted_scope
        claim["restricted_worker"] = worker
        claim["calendar_authority_id"] = str(calendar)
        if restricted_probe_total is not None:
            claim["restricted_probe_total"] = restricted_probe_total
            if reviewed_closure is not None:
                claim["reviewed_legacy_closure"] = reviewed_closure
    if managed_source is not None:
        claim["managed_capture"] = {
            "activation": managed_source.operation_id,
            "worker": managed_source.worker,
            "started_at": managed_source.started,
            "process_version": managed_source.version,
        }
    await append_audit_event(
        session,
        actor_id="research-monitor",
        action=CLAIM,
        schema_version=SCHEMA,
        occurred_at=at,
        payload=claim,
    )
    return claim


async def record_restricted_discovery(
    session: AsyncSession,
    *,
    settings: "EngineSettings",
    account_id: UUID,
    calendar_id: UUID,
    instrument_id: UUID,
    scheduled_at: datetime,
    worker: str,
    operation_id: UUID,
    expected_probe: "ResearchOnlyState | None" = None,
) -> SecDiscoveryCheck:
    """Evaluate one committed collection using the restricted host's own scope."""
    from nexus.ops.monitor_disclosure_refresh import CLAIM, FEED, RESULT, SCHEMA, _scope
    from nexus.paper.host_probe_state import require_monitor_only_capture

    now, instruments = await _scope(session, settings, account_id, calendar_id, scheduled_at)
    await require_monitor_only_capture(session, account_id, worker, expected_probe=expected_probe)
    if instrument_id not in instruments:
        raise ValueError("SEC_OBSERVATION_SCOPE_INVALID")
    rule = await registered_rule(session, account_id, instrument_id)
    if rule is None:
        raise ValueError("SEC_OBSERVATION_SCOPE_INVALID")
    await _lock(session, rule)
    scope: dict[str, object] = {
        "account_id": str(account_id),
        "instrument_id": str(instrument_id),
        "rule_id": str(rule.id),
        "scheduled_at": scheduled_at.isoformat(),
        "restricted_worker": worker,
        "calendar_authority_id": str(calendar_id),
        "operation_id": str(operation_id),
        "issuer_cik": rule.issuer_cik,
        "feed": FEED,
        "durable_sec": True,
    }
    if expected_probe is not None:
        scope["restricted_probe_total"] = expected_probe.total
    records = tuple(
        await session.scalars(
            select(AuditEvent)
            .where(
                AuditEvent.actor_id == "research-monitor",
                AuditEvent.schema_version == SCHEMA,
                AuditEvent.action.in_((CLAIM, RESULT)),
                AuditEvent.payload["operation_id"].astext == str(operation_id),
            )
            .limit(3)
        )
    )
    claims = [row for row in records if row.action == CLAIM]
    receipts = [row for row in records if row.action == RESULT]
    if len(claims) != 1 or len(receipts) != 1:
        raise ValueError("SEC_OBSERVATION_RECEIPT_INVALID")
    claim, receipt = claims[0], receipts[0]
    if (
        any(claim.payload.get(key) != value for key, value in scope.items())
        or claim.event_seq >= receipt.event_seq
        or not scheduled_at <= claim.occurred_at <= receipt.occurred_at <= now
        or any(receipt.payload.get(key) != value for key, value in claim.payload.items())
    ):
        raise ValueError("SEC_OBSERVATION_RECEIPT_INVALID")
    status = receipt.payload.get("status")
    capture_id = None
    with identity_parse_scope(), evidence_read_scope(session), artifact_read_scope(session):
        if status == "refreshed":
            snapshot_id = UUID(str(receipt.payload.get("snapshot_id")))
            snapshot = await session.get(DataSnapshot, snapshot_id)
            index_payload = snapshot.payload.get("index") if snapshot is not None else None
            if (
                snapshot is None
                or snapshot.source != SOURCE
                or snapshot.revision != receipt.payload.get("snapshot_hash")
                or not isinstance(index_payload, dict)
                or index_payload.get("identity_snapshot_id")
                != claim.payload.get("identity_snapshot_id")
            ):
                raise ValueError("SEC_OBSERVATION_RECEIPT_INVALID")
            try:
                identity = await current_identity(session, rule, now)
            except (ValueError, OSError):
                identity = None
            if str(identity) == claim.payload.get("identity_snapshot_id"):
                capture_id = snapshot.id
        elif status != "failed" or receipt.payload.get("reason") != "SEC_INDEX_REFRESH_FAILED":
            raise ValueError("SEC_OBSERVATION_RECEIPT_INVALID")
        enable = (
            await read_observation_enable(session, rule.id)
            if capture_id is not None and expected_probe is None
            else None
        )
        check, discovered = await _record_discovery_facts(
            session,
            account_id=account_id,
            rule_id=rule.id,
            capture_id=capture_id,
            scheduled_at=scheduled_at,
            receipt=receipt,
        )
        if enable is not None:
            for event in discovered:
                await _publish_discovery_notice(session, event, observation=(check, enable))
    return check


async def scan_registered(
    session: AsyncSession, rule: SecMonitorRule, now: datetime
) -> tuple[SecDiscoveryCheck | None, int, int]:
    """Return the check, newly recorded events and newly queued notices."""
    await _lock(session, rule)
    if await rule_state(session, rule) != "active" or now < max(rule.effective_at, rule.created_at):
        return None, 0, 0
    scheduled = now.replace(minute=now.minute // 5 * 5, second=0, microsecond=0)
    # The current identity and frozen capture can refer to the same originals.
    # Reuse only immutable inputs, while each reader checks its own binding and time.
    with identity_parse_scope(), evidence_read_scope(session), artifact_read_scope(session):
        try:
            await current_identity(session, rule, now)
            capture = await latest_capture(session, rule, now)
        except (ValueError, OSError, ProviderObjectIOUnavailable):
            capture = None
        return await record_discovery_with_counts(
            session,
            account_id=rule.account_id,
            rule_id=rule.id,
            capture_id=None if capture is None else capture.id,
            scheduled_at=scheduled,
        )


class _BridgeGap(Exception):
    """Only a known pre-publication bridge rejection, never a commit exception."""

    def __init__(
        self, reason: str, *, status: Literal["blocked", "unavailable"] = "blocked"
    ) -> None:
        super().__init__(reason)
        self.status = status


async def _require_confirmed_refresh(
    session: AsyncSession,
    rule: SecMonitorRule,
    proof: SecRefreshProof,
    scheduled_at: datetime,
    now: datetime,
) -> None:
    from nexus.ops.monitor_disclosure_refresh import CLAIM, FEED, RESULT, SCHEMA

    records = tuple(
        await session.scalars(
            select(AuditEvent)
            .where(
                AuditEvent.actor_id == "research-monitor",
                AuditEvent.schema_version == SCHEMA,
                AuditEvent.action.in_((CLAIM, RESULT)),
                AuditEvent.payload["operation_id"].astext == str(proof.operation_id),
            )
            .order_by(AuditEvent.event_seq)
            .limit(3)
        )
    )
    invalid = "SEC_RESEARCH_REFRESH_RECEIPT_INVALID"
    if len(records) != 2:
        raise _BridgeGap(invalid)
    claim, receipt = records
    scope = {
        "account_id": str(rule.account_id),
        "instrument_id": str(rule.instrument_id),
        "rule_id": str(rule.id),
        "issuer_cik": rule.issuer_cik,
        "scheduled_at": scheduled_at.isoformat(),
        "feed": FEED,
        "durable_sec": True,
    }
    if (
        proof.instrument_id != rule.instrument_id
        or (claim.action, receipt.action, receipt.id) != (CLAIM, RESULT, proof.receipt_id)
        or not scheduled_at <= claim.occurred_at <= receipt.occurred_at <= now
        or receipt.occurred_at >= scheduled_at + timedelta(minutes=5)
        or max(claim.created_at, receipt.created_at) > now
        or "restricted_worker" in claim.payload
        or any(claim.payload.get(key) != value for key, value in scope.items())
        or any(receipt.payload.get(key) != value for key, value in claim.payload.items())
        or (
            receipt.payload.get("status"),
            receipt.payload.get("snapshot_id"),
            receipt.payload.get("snapshot_hash"),
        )
        != ("refreshed", str(proof.snapshot_id), proof.snapshot_hash)
    ):
        raise _BridgeGap(invalid)
    snapshot = await session.get(DataSnapshot, proof.snapshot_id)
    index = snapshot.payload.get("index") if snapshot is not None else None
    if (
        snapshot is None
        or snapshot.source != SOURCE
        or snapshot.revision != proof.snapshot_hash
        or max(
            snapshot.created_at, snapshot.available_at, snapshot.observed_at, snapshot.received_at
        )
        > receipt.occurred_at
        or not isinstance(index, dict)
        or (index.get("instrument_id"), index.get("issuer_cik"), index.get("identity_snapshot_id"))
        != (str(rule.instrument_id), rule.issuer_cik, claim.payload.get("identity_snapshot_id"))
    ):
        raise _BridgeGap(invalid)
    with identity_parse_scope(), evidence_read_scope(session), artifact_read_scope(session):
        try:
            identity = await current_identity(session, rule, now)
        except ProviderObjectIOUnavailable as error:
            raise _BridgeGap(error.error_code, status="unavailable") from error
        except (ValueError, OSError) as error:
            raise _BridgeGap(invalid) from error
    if str(identity) != claim.payload.get("identity_snapshot_id"):
        raise _BridgeGap(invalid)


async def _has_unconsumed_unsubmitted_event(
    session: AsyncSession, *, account_id: UUID, instrument_id: UUID
) -> bool:
    """Use durable proof to skip an empty pass; never grant preparation authority."""
    return (
        await session.scalar(
            select(SecDiscoveryEvent.id)
            .where(
                SecDiscoveryEvent.account_id == account_id,
                SecDiscoveryEvent.instrument_id == instrument_id,
                SecDiscoveryEvent.observation_receipt_id.is_(None),
                ~select(SecEventConsumptionReceipt.id)
                .where(SecEventConsumptionReceipt.event_id == SecDiscoveryEvent.id)
                .exists(),
                ~select(SecDurableDailyEventReceipt.id)
                .where(SecDurableDailyEventReceipt.event_id == SecDiscoveryEvent.id)
                .exists(),
                ~select(MonitorIncrement.id)
                .join(
                    SecEventResearchBinding,
                    SecEventResearchBinding.batch_id == MonitorIncrement.batch_id,
                )
                .where(
                    SecEventResearchBinding.event_id == SecDiscoveryEvent.id,
                    SecEventResearchBinding.account_id == account_id,
                    SecEventResearchBinding.instrument_id == instrument_id,
                )
                .exists(),
            )
            .limit(1)
        )
        is not None
    )


async def _first_bucket_discovery(
    session: AsyncSession,
    settings: "EngineSettings",
    *,
    account_id: UUID,
    calendar_id: UUID,
    bucket: datetime,
    proof: SecRefreshProof,
) -> tuple[SecDiscoveryCheck, SecFirstBucketDiscovery] | None:
    from nexus.monitoring.admission import require_monitor_account_available
    from nexus.monitoring.host import BATCH_PREPARATION_HEADROOM_SECONDS
    from nexus.ops.monitor_disclosure_refresh import _scope
    from nexus.paper.agent_cycle_authority import load_agent_paper_service_calendar_authority
    from nexus.paper.host_probe_state import require_host_admitting
    from nexus.paper.manual_request import account_history_evidence_scope
    from nexus.paper.single_sol_obligations import original_slot

    now, instruments = await _scope(session, settings, account_id, calendar_id, bucket)
    if proof.instrument_id not in instruments:
        return None
    await require_host_admitting(session, account_id)
    calendar = await load_agent_paper_service_calendar_authority(
        session, now=now, expected_calendar_authority_id=calendar_id
    )
    slot = original_slot(calendar.session)
    if bucket <= slot <= now:
        return None
    deadline = min(bucket + timedelta(minutes=5), calendar.market_close_at)
    if now < slot:
        deadline = min(deadline, slot - timedelta(seconds=BATCH_PREPARATION_HEADROOM_SECONDS))
    if now >= deadline:
        return None
    rule = await registered_rule(session, account_id, proof.instrument_id)
    if rule is None:
        return None
    await _lock(session, rule)
    if await rule_state(session, rule) != "active":
        return None
    check = await session.scalar(
        select(SecDiscoveryCheck).where(
            SecDiscoveryCheck.rule_id == rule.id,
            SecDiscoveryCheck.scheduled_at == bucket,
            SecDiscoveryCheck.capture_id == proof.snapshot_id,
            SecDiscoveryCheck.result == "true",
            SecDiscoveryCheck.checked_at <= now,
            SecDiscoveryCheck.created_at <= now,
        )
    )
    if check is None or "observation_receipt_id" in check.observation:
        return None
    items = check.observation.get("events")
    if not isinstance(items, list):
        return None
    keys = {
        item["event_key"]
        for item in items
        if isinstance(item, dict)
        and item.get("classification") == "new"
        and isinstance(item.get("event_key"), str)
    }
    if not keys:
        return None
    events = tuple(
        await session.scalars(
            select(SecDiscoveryEvent)
            .where(
                SecDiscoveryEvent.account_id == account_id,
                SecDiscoveryEvent.rule_id == rule.id,
                SecDiscoveryEvent.instrument_id == proof.instrument_id,
                SecDiscoveryEvent.capture_id == proof.snapshot_id,
                SecDiscoveryEvent.event_key.in_(keys),
                SecDiscoveryEvent.first_seen_at == check.checked_at,
                SecDiscoveryEvent.created_at <= now,
                SecDiscoveryEvent.observation_receipt_id.is_(None),
            )
            .order_by(SecDiscoveryEvent.id)
        )
    )
    if {event.event_key for event in events} != keys:
        return None
    await _require_confirmed_refresh(session, rule, proof, bucket, now)
    try:
        with account_history_evidence_scope(session):
            await require_monitor_account_available(session, account_id=account_id, now=now)
    except ValueError as error:
        if str(error) != "MONITOR_ACCOUNT_BUSY_OR_UNKNOWN":
            raise
        raise _BridgeGap(str(error)) from error
    return (
        check,
        SecFirstBucketDiscovery(
            snapshot_id=proof.snapshot_id,
            event_ids=tuple(event.id for event in events),
            deadline=deadline,
        ),
    )


async def prepare_first_bucket_research(
    settings: "EngineSettings",
    *,
    account_id: UUID,
    calendar_authority_id: UUID,
    scheduled_at: datetime,
    proofs: tuple[SecRefreshProof, ...],
) -> None:
    """Try each newly committed discovery once, using the ordinary material producer."""
    from nexus.agents.research_maintenance import require_research_open
    from nexus.monitoring.durable_sec_research import prepare_durable_sec_research_batch
    from nexus.paper.account_transaction_turn import account_transaction_turn
    from nexus.persistence.session import session_factory

    require_research_open()
    if (
        not settings.agent_paper_cycle_enabled
        or settings.agent_paper_formal_model_config_id is None
        or settings.agent_paper_account_id != account_id
        or len({proof.instrument_id for proof in proofs}) != len(proofs)
    ):
        raise ValueError("MONITOR_HOST_SCOPE_CHANGED")
    factory = session_factory(settings)
    try:
        for proof in proofs:
            read_discovery = partial(
                _first_bucket_discovery,
                settings=settings,
                account_id=account_id,
                calendar_id=calendar_authority_id,
                bucket=scheduled_at,
                proof=proof,
            )

            try:
                async with (
                    account_transaction_turn(settings),
                    factory() as session,
                    session.begin(),
                ):
                    discovery = await read_discovery(session)
                    if discovery is None:
                        continue
                    check, source = discovery
                    previous = await session.scalar(
                        select(IdempotencyRecord.id).where(
                            IdempotencyRecord.actor_id == "research-monitor",
                            IdempotencyRecord.route == FIRST_BUCKET_CLAIM,
                            IdempotencyRecord.idempotency_key == str(check.id),
                        )
                    )
                    if previous is not None:
                        continue
                    claimed_at = await session.scalar(select(func.clock_timestamp()))
                    if (
                        not isinstance(claimed_at, datetime)
                        or claimed_at.utcoffset() is None
                        or claimed_at >= source.deadline
                    ):
                        continue
                    payload: dict[str, object] = {
                        "account_id": str(account_id),
                        "instrument_id": str(proof.instrument_id),
                        "rule_id": str(check.rule_id),
                        "check_id": str(check.id),
                        "operation_id": str(proof.operation_id),
                        "receipt_id": str(proof.receipt_id),
                        "snapshot_id": str(proof.snapshot_id),
                        "scheduled_at": scheduled_at.isoformat(),
                        "event_ids": [str(event_id) for event_id in source.event_ids],
                    }
                    session.add(
                        IdempotencyRecord(
                            actor_id="research-monitor",
                            route=FIRST_BUCKET_CLAIM,
                            idempotency_key=str(check.id),
                            request_hash=job_input_hash(payload),
                            schema_version=FIRST_BUCKET_SCHEMA,
                            response_payload=payload,
                        )
                    )
                async with (
                    account_transaction_turn(settings),
                    factory() as session,
                    session.begin(),
                ):
                    confirmed = await read_discovery(session)
                    if confirmed is None or confirmed[0].id != check.id or confirmed[1] != source:
                        continue
                    try:
                        await prepare_durable_sec_research_batch(
                            session,
                            account_id=account_id,
                            rule_id=check.rule_id,
                            first_bucket=source,
                        )
                    except (ValueError, ProviderObjectIOUnavailable) as error:
                        # Roll back only this issuer's preparation; its separate
                        # claim still forbids a second attempt for the same check.
                        if isinstance(error, ProviderObjectIOUnavailable) or str(error) in (
                            "MONITOR_AWAITING_RECONCILIATION",
                            "DURABLE_SEC_RULE_INACTIVE",
                            "DURABLE_SEC_PENDING_EVENTS_DEFERRED",
                            "MONITOR_PENDING_OVERFLOW",
                            "DURABLE_SEC_RESEARCH_EVIDENCE_INVALID",
                        ):
                            raise _BridgeGap("SEC_FIRST_BUCKET_PREPARATION_BLOCKED") from error
                        raise
            except _BridgeGap:
                # Known pre-write proof rejection or issuer-local prepare failure.
                continue
    finally:
        await factory.kw["bind"].dispose()


async def prepare_registered_research(
    settings: "EngineSettings",
    *,
    account_id: UUID,
    calendar_authority_id: UUID,
    scheduled_at: datetime,
    confirmed_refreshes: tuple[SecRefreshProof, ...] | None = None,
) -> dict[str, object]:
    """Prepare saved earlier-bucket events within host preparation, never dispatch a job.

    Each instrument owns a transaction. Expected source/TTL gaps cannot roll back
    already persisted discovery or other instruments. Commit errors propagate;
    subsequent readback uses the bridge's existing exact event/plan bindings.
    """
    from nexus.agents.research_maintenance import require_research_open
    from nexus.monitoring.durable_sec_research import prepare_durable_sec_research_batch
    from nexus.ops.monitor_disclosure_refresh import _scope
    from nexus.paper.account_transaction_turn import account_transaction_turn
    from nexus.paper.host_probe_state import require_host_admitting
    from nexus.persistence.session import session_factory

    require_research_open()
    if (
        not settings.agent_paper_cycle_enabled
        or settings.agent_paper_formal_model_config_id is None
        or settings.agent_paper_account_id != account_id
    ):
        raise ValueError("MONITOR_HOST_SCOPE_CHANGED")
    factory = session_factory(settings)
    results: list[dict[str, object]] = []
    expected_gaps = frozenset(
        {
            "MONITOR_AWAITING_RECONCILIATION",
            "DURABLE_SEC_RULE_INACTIVE",
            "DURABLE_SEC_PENDING_EVENTS_DEFERRED",
            "MONITOR_PENDING_OVERFLOW",
            "DURABLE_SEC_RESEARCH_EVIDENCE_INVALID",
        }
    )
    try:
        async with account_transaction_turn(settings), factory() as session, session.begin():
            _, instruments = await _scope(
                session, settings, account_id, calendar_authority_id, scheduled_at
            )
        proofs = {proof.instrument_id: proof for proof in confirmed_refreshes or ()}
        if confirmed_refreshes is not None:
            if len(proofs) != len(confirmed_refreshes) or not set(proofs).issubset(instruments):
                raise ValueError("SEC_RESEARCH_REFRESH_RECEIPT_INVALID")
            instruments = tuple(instrument for instrument in instruments if instrument in proofs)
        for instrument_id in instruments:
            try:
                async with (
                    account_transaction_turn(settings),
                    factory() as session,
                    session.begin(),
                ):
                    now, current = await _scope(
                        session, settings, account_id, calendar_authority_id, scheduled_at
                    )
                    if instrument_id not in current:
                        raise ValueError("MONITOR_HOST_SCOPE_CHANGED")
                    await require_host_admitting(session, account_id)
                    rule = await registered_rule(session, account_id, instrument_id)
                    if rule is None:
                        continue
                    await _lock(session, rule)
                    if await rule_state(session, rule) != "active":
                        results.append(
                            {
                                "instrument_id": str(instrument_id),
                                "rule_id": str(rule.id),
                                "status": "inactive",
                            }
                        )
                        continue
                    pending = await session.scalar(
                        select(SecDiscoveryEvent.id)
                        .where(
                            SecDiscoveryEvent.rule_id == rule.id,
                            SecDiscoveryEvent.observation_receipt_id.is_(None),
                            SecDiscoveryEvent.first_seen_at < scheduled_at,
                            SecDiscoveryEvent.created_at <= now,
                        )
                        .limit(1)
                    )
                    if pending is None or not await _has_unconsumed_unsubmitted_event(
                        session, account_id=account_id, instrument_id=instrument_id
                    ):
                        # No submittable event was found, so the earlier
                        # material producer did not run for this issuer.
                        continue
                    # Keep the earlier-bucket wakeup separate. The producer can
                    # also include new events already saved during this bucket.
                    proof = proofs.get(instrument_id)
                    try:
                        if proof is not None:
                            await _require_confirmed_refresh(
                                session, rule, proof, scheduled_at, now
                            )
                        batch = await prepare_durable_sec_research_batch(
                            session,
                            account_id=account_id,
                            rule_id=rule.id,
                            partial_refresh=(scheduled_at, proof.snapshot_id)
                            if proof is not None
                            else None,
                        )
                    except ProviderObjectIOUnavailable as error:
                        raise _BridgeGap(error.error_code, status="unavailable") from error
                    except ValueError as error:
                        if str(error) not in expected_gaps:
                            raise
                        raise _BridgeGap(str(error)) from error
                    result: dict[str, object] = {
                        "instrument_id": str(instrument_id),
                        "rule_id": str(rule.id),
                        "status": "empty" if batch is None else "sealed",
                        "batch_id": None if batch is None else str(batch.id),
                    }
                # Record success only after transaction exit confirms the commit.
                results.append(result)
            except _BridgeGap as error:
                results.append(
                    {
                        "instrument_id": str(instrument_id),
                        "status": error.status,
                        "reason": str(error),
                    }
                )
        incomplete = any(item["status"] == "unavailable" for item in results)
        return {
            "status": "partial" if incomplete else "prepared",
            "items": results,
            "model_requests": 0,
            "provider_requests": 0,
            "job_created": False,
            "execution_locked": True,
        }
    finally:
        await factory.kw["bind"].dispose()
