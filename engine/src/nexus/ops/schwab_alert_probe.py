"""Read Schwab authorization health and committed formal quotes. Never renew or collect."""

import fcntl
import os
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Literal
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.domain.time import require_utc
from nexus.monitoring.contracts import PriceObservation
from nexus.paper.agent_cycle_models import candidate_manifest_hash, parse_candidate_manifest
from nexus.paper.candidate_batch import validate_agent_paper_candidate_batch
from nexus.persistence.models.data import DataArtifact
from nexus.persistence.models.market import LatestQuote
from nexus.persistence.models.paper import (
    PAPER_SCHWAB_DECISION_SOURCE_POLICY_ID,
    AgentPaperCycleEventRecord,
    AgentPaperCycleRecord,
)
from nexus.providers.market import schwab_oauth as oauth


@dataclass(frozen=True)
class Observation:
    kind: Literal["rejected", "invalid", "uncertain", "recovered", "pending", "clear"]
    evidence_at: datetime | None = None


def _renewing(root: Path) -> bool:
    # A refresh writes its intent *before* the HTTP exchange. While its owner is
    # still working, an unresolved intent is neither a refusal nor a lost reply.
    lock = root.resolve() / ".secrets" / "nexus-schwab-local" / oauth._TOKEN_REFRESH_LOCK
    try:
        fd = os.open(lock, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    except FileNotFoundError:
        return False
    try:
        fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    finally:
        os.close(fd)
    return False


def _local(root: Path, environment: Mapping[str, str], now: datetime) -> Observation:
    try:
        config = oauth.load_schwab_app_config(root, environment)
        token = oauth.load_schwab_token(root)
        if token.obtained_at > now:
            return Observation("invalid")
        state = oauth.inspect_schwab_token_readiness(root, now=now, process_environment=environment)
        if state["remote_authentication"] == "known_rejected":
            receipt = oauth._read_refresh_rejection(root, token, config)
            if receipt and (stamp := receipt["observed_at"]):
                at = require_utc(datetime.fromisoformat(stamp))
                if token.obtained_at <= at <= now:
                    return Observation("rejected", at)
            return Observation("uncertain")
        if state["remote_authentication"] == "unknown":
            if state["reason_code"] == oauth.REFRESH_OUTCOME_UNKNOWN:
                if _renewing(root):
                    return Observation("pending")
                # The refresh may have completed between the first read and the lock check.
                again = oauth.inspect_schwab_token_readiness(
                    root, now=now, process_environment=environment
                )
                if again != state or oauth.load_schwab_token(root) != token:
                    return Observation("pending")
            return Observation("uncertain")
        if state["local_access_token"] == "refresh_required":
            # Ordinary access expiry is handled by the existing collector.
            return Observation("clear")
        if state["local_access_token"] == "current":
            return Observation("clear", require_utc(token.obtained_at))
    except (OSError, ValueError, RecursionError):
        pass
    return Observation("invalid")


async def _formal_evidence(
    session: AsyncSession, account_id: UUID, batch_id: UUID, after: datetime, now: datetime
) -> datetime | None:
    # A formal commit can lag the quote read. Limit notification age separately
    # from both 60 s freshness checks at the actual decision instant.
    c, e = AgentPaperCycleRecord, AgentPaperCycleEventRecord
    cycle = await session.scalar(
        select(c)
        .join(e, e.cycle_id == c.id)
        .where(
            c.account_id == account_id,
            c.candidate_batch_id == batch_id,
            c.execution_locked.is_(True),
            c.decision_price_policy_id == PAPER_SCHWAB_DECISION_SOURCE_POLICY_ID,
            c.decision_session == c.execution_session,
            c.decision_time > after,
            c.decision_time >= now - timedelta(minutes=5),
            c.decision_time <= now,
            c.created_at <= now,
            e.sequence == 1,
            e.from_status.is_(None),
            e.to_status == "prepared",
            e.result_code == "CYCLE_PREPARED",
            e.fact_ids.contains({"formal_stage_capacity": True}),
            e.created_at <= now,
        )
        .order_by(c.decision_time.desc(), c.id.desc())
        .limit(1)
    )
    if cycle is None:
        return None
    _, identities = await validate_agent_paper_candidate_batch(
        session,
        batch_id=batch_id,
        account_id=account_id,
        as_of=cycle.decision_time,
        universe_snapshot_id=cycle.universe_snapshot_id,
    )
    manifest = parse_candidate_manifest(cycle.candidate_manifest, allow_legacy=False)
    quotes = {item.decision_quote_id: item.instrument_id for item in manifest}
    if (
        not manifest
        or len(quotes) != len(manifest)
        or len(manifest) != len(identities)
        or {m.instrument_id: m.symbol for m in manifest}
        != {i.instrument_id: i.symbol for i in identities}
        or candidate_manifest_hash(manifest) != cycle.candidate_hash
        or len({(m.decision_artifact_id, m.decision_evidence_hash) for m in manifest}) != 1
    ):
        return None
    return await _verified(
        session,
        quotes,
        manifest[0].decision_artifact_id,
        after,
        cycle.decision_time,
        digest=manifest[0].decision_evidence_hash,
    )


async def _monitor_evidence(
    session: AsyncSession, account_id: UUID, batch_id: UUID, after: datetime, now: datetime
) -> datetime | None:
    # Intraday monitoring is independent of the daily cycle. Accept only a
    # committed full-scope capture, never a subset combined with cached prices.
    from nexus.ops import monitor_price_refresh as monitor

    slot = monitor._bucket(now)
    events = await monitor._events(session, account_id, slot)
    result = monitor._prior(events)
    if (
        result is None
        or result.get("status") != "prepared"
        or result.get("reason") != "MONITOR_PRICE_REFRESHED"
        or result.get("capture_count") != 1
        or result.get("execution_locked") is not True
    ):
        return None
    claim, terminal = events
    scope = claim.payload.get("scope")
    evidence = result.get("observations")
    if (
        not slot <= claim.occurred_at <= terminal.occurred_at <= now
        or terminal.occurred_at <= after
        or not isinstance(scope, dict)
        or scope.get("account_id") != str(account_id)
        or scope.get("candidate_batch_id") != str(batch_id)
        or scope.get("feed") != "schwab.l1"
        or not isinstance(evidence, list)
    ):
        return None
    _, identities = await validate_agent_paper_candidate_batch(
        session,
        batch_id=batch_id,
        account_id=account_id,
        as_of=terminal.occurred_at,
        universe_snapshot_id=UUID(str(scope["universe_snapshot_id"])),
        independent_research=True,
    )
    instruments = {i.instrument_id for i in identities}
    observations = tuple(PriceObservation.model_validate(item) for item in evidence)
    quotes = {row.quote_id: row.instrument_id for row in observations}
    captured = claim.payload.get("capture_instrument_ids")
    if (
        not isinstance(captured, list)
        or len(captured) != len(instruments)
        or set(captured) != {str(i) for i in instruments}
        or len(quotes) != len(observations)
        or len(quotes) != len(instruments)
        or set(quotes.values()) != instruments
        or len({row.artifact_id for row in observations}) != 1
    ):
        return None
    return await _verified(
        session,
        quotes,
        observations[0].artifact_id,
        after,
        terminal.occurred_at,
        observations={row.quote_id: row for row in observations},
    )


async def _verified(
    session: AsyncSession,
    quotes: dict[UUID, UUID],
    artifact_id: UUID,
    after: datetime,
    checked: datetime,
    *,
    digest: str | None = None,
    observations: dict[UUID, PriceObservation] | None = None,
) -> datetime | None:
    artifact = await session.get(DataArtifact, artifact_id)
    if (
        artifact is None
        or artifact.id != artifact_id
        or (digest is not None and artifact.sha256 != digest)
        or artifact.source != "schwab"
        or artifact.schema_version != "schwab_level_one_stream_v1"
        or artifact.created_at > checked
        or artifact.available_at != artifact.received_at
        or not after < artifact.observed_at <= artifact.received_at <= checked
        or checked - artifact.received_at > timedelta(seconds=60)
    ):
        return None
    rows = await session.scalars(select(LatestQuote).where(LatestQuote.id.in_(tuple(quotes))))
    for quote in rows:
        if observations is not None:
            observed = observations[quote.id]
            if (
                observed.content_hash != quote.content_hash
                or observed.source != quote.source
                or observed.feed != quote.feed
                or observed.currency != "USD"
                or observed.delivery_mode != quote.delivery_mode
                or observed.evidence_status != quote.evidence_status
                or observed.available_at != quote.available_at
                or observed.bid != quote.bid
                or observed.ask != quote.ask
                or observed.observed_at != quote.observed_at
                or observed.received_at != quote.received_at
                or checked - quote.observed_at > timedelta(seconds=60)
            ):
                return None
        if (
            quotes.pop(quote.id, None) != quote.instrument_id
            or quote.data_artifact_id != artifact.id
            or quote.revision != artifact.sha256
            or quote.source != "schwab"
            or quote.feed != "l1"
            or quote.event_kind != "quote"
            or quote.delivery_mode != "real_time"
            or quote.evidence_status != "verified"
            or quote.bid is None
            or quote.ask is None
            or not quote.bid.is_finite()
            or not quote.ask.is_finite()
            or not 0 < quote.bid <= quote.ask
            or quote.quality_flags
            or quote.created_at > checked
            or quote.received_at != artifact.received_at
            or quote.available_at != quote.received_at
            or not after < quote.observed_at <= artifact.observed_at
            or quote.received_at - quote.observed_at > timedelta(seconds=60)
        ):
            return None
    return None if quotes else artifact.received_at


async def observe(
    session: AsyncSession,
    *,
    root: Path,
    environment: Mapping[str, str],
    account_id: UUID,
    now: datetime,
    opened_at: datetime | None,
    accepted_existing: bool = False,
) -> Observation:
    """Inspect only. A timestamp on pending confirms a new local token, not prices."""
    now = require_utc(now)
    local = _local(root, environment, now)
    if local.kind != "clear":
        return local
    if opened_at is None:
        return Observation("clear")
    obtained = local.evidence_at
    opened_at = require_utc(opened_at)
    if obtained is None or (obtained <= opened_at and not accepted_existing):
        return Observation("pending")
    # Only a local store fault can be repaired without rotating credentials.
    after = max(obtained, opened_at)
    try:
        batch_id = UUID(environment["NEXUS_AGENT_PAPER_CANDIDATE_BATCH_ID"])
        if UUID(environment["NEXUS_AGENT_PAPER_ACCOUNT_ID"]) != account_id:
            return Observation("pending")
        with session.no_autoflush:
            at = await _formal_evidence(session, account_id, batch_id, after, now)
            if at is None:
                at = await _monitor_evidence(session, account_id, batch_id, after, now)
    except (KeyError, TypeError, ValueError):
        at = None
    if _local(root, environment, now) != local:
        return Observation("pending")
    if at is None:
        return Observation("pending", obtained if obtained > opened_at else None)
    return Observation("recovered", at)
