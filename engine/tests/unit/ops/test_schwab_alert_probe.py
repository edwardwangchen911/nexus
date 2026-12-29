"""Synthetic local OAuth stores and committed quote rows only."""

import asyncio
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.audit.canonical import AuditChainInput, audit_event_hash, canonical_audit_event
from nexus.monitoring.contracts import PriceObservation
from nexus.ops import monitor_price_refresh as monitor
from nexus.ops import schwab_alert_probe as probe
from nexus.paper.agent_cycle_models import CandidateManifestEntry, candidate_manifest_hash
from nexus.persistence.models.data import DataArtifact
from nexus.persistence.models.market import LatestQuote
from nexus.persistence.models.paper import AgentPaperCycleRecord
from nexus.persistence.models.runtime import AuditEvent
from nexus.providers.market import schwab_oauth as oauth
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import AsyncSession

NOW = datetime(2026, 12, 29, 15, 2, tzinfo=UTC)
OPEN = NOW - timedelta(hours=1)
OBTAINED = NOW - timedelta(minutes=3)
DECISION = NOW - timedelta(seconds=20)
RECEIVED = DECISION - timedelta(seconds=10)
ACCOUNT, BATCH = uuid4(), uuid4()
ENV = {
    "NEXUS_SCHWAB_APP_KEY": "test-key",
    "NEXUS_SCHWAB_APP_SECRET": "test-secret",
    "NEXUS_SCHWAB_CALLBACK_URL": "https://127.0.0.1",
    "NEXUS_AGENT_PAPER_ACCOUNT_ID": str(ACCOUNT),
    "NEXUS_AGENT_PAPER_CANDIDATE_BATCH_ID": str(BATCH),
}


def _save(root: Path, obtained: datetime = OBTAINED) -> oauth.SchwabOAuthToken:
    token = oauth.SchwabOAuthToken(
        "test-access", "test-refresh", obtained, obtained + timedelta(minutes=30)
    )
    oauth.save_schwab_token(root, token)
    return token


def _read(root: Path, session: AsyncMock, opened: datetime | None = OPEN) -> probe.Observation:
    return asyncio.run(
        probe.observe(
            session, root=root, environment=ENV, account_id=ACCOUNT, now=NOW, opened_at=opened
        )
    )


def test_read_only_local_preflight_and_normal_expiry(tmp_path: Path) -> None:
    session = AsyncMock(spec=AsyncSession)
    assert _read(tmp_path, session, None) == probe.Observation("invalid")
    assert not list(tmp_path.iterdir())
    _save(tmp_path, OPEN)
    assert _read(tmp_path, session, None) == probe.Observation("clear")
    assert _read(tmp_path, session) == probe.Observation("pending")
    _save(tmp_path)
    assert _read(tmp_path, session, None) == probe.Observation("clear")
    assert _read(tmp_path, session, OBTAINED) == probe.Observation("pending")
    assert not session.mock_calls


def test_rejection_is_bound_to_original_version_and_time(tmp_path: Path) -> None:
    session = AsyncMock(spec=AsyncSession)
    token = _save(tmp_path, OPEN - timedelta(hours=1))
    config = oauth.load_schwab_app_config(tmp_path, ENV)
    oauth._save_refresh_rejection(
        tmp_path, token, config, oauth.SchwabOAuthError("SCHWAB_OAUTH_REFRESH_HTTP_400"), now=OPEN
    )
    assert _read(tmp_path, session, None) == probe.Observation("rejected", OPEN)
    assert _read(tmp_path, session) == probe.Observation("rejected", OPEN)
    _save(tmp_path)
    assert _read(tmp_path, session, None) == probe.Observation("clear")
    assert not session.mock_calls


def test_lost_reply_and_in_flight_are_distinct(tmp_path: Path) -> None:
    token = _save(tmp_path)
    config = oauth.load_schwab_app_config(tmp_path, ENV)
    path = oauth._refresh_attempt_path(tmp_path)
    oauth._write_refresh_attempt(
        path, oauth._RefreshAttempt("a" * 32, oauth._credential_version(token, config))
    )
    before = path.stat()
    session = AsyncMock(spec=AsyncSession)

    async def during_refresh() -> probe.Observation:
        async with oauth._exclusive_schwab_token_refresh(tmp_path):
            return await probe.observe(
                session, root=tmp_path, environment=ENV, account_id=ACCOUNT, now=NOW, opened_at=None
            )

    assert asyncio.run(during_refresh()) == probe.Observation("pending")
    assert _read(tmp_path, session, None) == probe.Observation("uncertain")
    assert before == path.stat()
    assert not session.mock_calls


@pytest.fixture
def formal(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    _save(tmp_path)
    session = AsyncMock(spec=AsyncSession)
    session.no_autoflush = nullcontext()
    artifact = DataArtifact(
        id=uuid4(),
        sha256="a" * 64,
        source="schwab",
        schema_version="schwab_level_one_stream_v1",
        created_at=RECEIVED,
        received_at=RECEIVED,
        available_at=RECEIVED,
        observed_at=RECEIVED,
    )
    manifest = tuple(
        CandidateManifestEntry(
            instrument_id=uuid4(),
            symbol=symbol,
            inclusion_reason="fixture",
            research_snapshot_id=uuid4(),
            prior_daily_price_authority_id=uuid4(),
            decision_quote_id=uuid4(),
            decision_trade_id=None,
            decision_artifact_id=artifact.id,
            decision_evidence_hash=artifact.sha256,
            risk_query_authority_ids=(uuid4(), uuid4(), uuid4()),
        )
        for symbol in ("ONE", "TWO", "THREE", "FOUR")
    )
    session.scalar.return_value = AgentPaperCycleRecord(
        decision_slot_at=monitor._bucket(DECISION),
        id=uuid4(),
        decision_time=DECISION,
        universe_snapshot_id=uuid4(),
        candidate_manifest=[entry.model_dump(mode="json") for entry in manifest],
        candidate_hash=candidate_manifest_hash(manifest),
    )
    session.get.return_value = artifact
    session.scalars.return_value = [
        LatestQuote(
            id=m.decision_quote_id,
            instrument_id=m.instrument_id,
            data_artifact_id=artifact.id,
            revision=artifact.sha256,
            content_hash="a" * 64,
            source="schwab",
            feed="l1",
            event_kind="quote",
            delivery_mode="real_time",
            evidence_status="verified",
            bid=Decimal("10"),
            ask=Decimal("11"),
            created_at=RECEIVED,
            observed_at=RECEIVED,
            available_at=RECEIVED,
            received_at=RECEIVED,
        )
        for m in manifest
    ]
    monkeypatch.setattr(
        probe, "validate_agent_paper_candidate_batch", AsyncMock(return_value=(None, manifest))
    )
    return session


def test_new_authorization_and_full_formal_scope(tmp_path: Path, formal: AsyncMock) -> None:
    assert _read(tmp_path, formal) == probe.Observation("recovered", RECEIVED)
    stmt = formal.scalar.await_args_list[0].args[0].compile(dialect=postgresql.dialect())
    for field in ("candidate_batch_id", "decision_price_policy_id", "execution_locked", "fact_ids"):
        assert field in str(stmt).split("WHERE")[1]
    for value in (ACCOUNT, BATCH, OBTAINED, NOW, "CYCLE_PREPARED", {"formal_stage_capacity": True}):
        assert value in stmt.params.values()
    formal.commit.assert_not_called()
    formal.flush.assert_not_called()


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("source", "other"),
        ("feed", "other"),
        ("delivery_mode", "delayed"),
        ("evidence_status", "unverified"),
        ("bid", None),
        ("ask", Decimal("9")),
        ("instrument_id", uuid4()),
        ("data_artifact_id", uuid4()),
        ("revision", "b" * 64),
        ("created_at", NOW),
        ("observed_at", RECEIVED - timedelta(seconds=61)),
        ("available_at", NOW),
        ("received_at", NOW),
    ],
)
def test_one_bad_quote_blocks_recovery(
    tmp_path: Path, formal: AsyncMock, field: str, value: object
) -> None:
    setattr(formal.scalars.return_value[-1], field, value)
    assert _read(tmp_path, formal) == probe.Observation("pending", OBTAINED)


def test_partial_or_stale_or_mismatched_batch(tmp_path: Path, formal: AsyncMock) -> None:
    cycle = formal.scalar.return_value
    cycle.decision_time = RECEIVED + timedelta(seconds=61)
    assert _read(tmp_path, formal) == probe.Observation("pending", OBTAINED)
    cycle.decision_time = DECISION
    quotes = formal.scalars.return_value
    formal.scalars.return_value = quotes[:1]
    assert _read(tmp_path, formal) == probe.Observation("pending", OBTAINED)
    formal.scalars.return_value = quotes
    _save(tmp_path, RECEIVED)
    assert _read(tmp_path, formal) == probe.Observation("pending", RECEIVED)
    _save(tmp_path)
    cycle.candidate_hash = "0" * 64
    assert _read(tmp_path, formal) == probe.Observation("pending", OBTAINED)
    formal.scalar.return_value = None
    assert _read(tmp_path, formal) == probe.Observation("pending", OBTAINED)


def _audit(sequence: int, at: datetime, **payload: object) -> AuditEvent:
    event = AuditChainInput(
        event_seq=sequence,
        occurred_at=at,
        actor_id="research-monitor",
        action="research.monitor.price_refresh",
        schema_version="monitor_price_refresh_v1",
        payload=dict(
            account_id=str(ACCOUNT),
            scheduled_at=monitor._bucket(NOW).isoformat(),
            feed="schwab.l1",
            **payload,
        ),
    )
    canonical = canonical_audit_event(event)
    return AuditEvent(
        id=uuid4(),
        **event.model_dump(),
        canonical_event=canonical,
        previous_hash="0" * 64,
        event_hash=audit_event_hash("0" * 64, canonical),
    )


@pytest.mark.parametrize("case", ["full", "subset", "tampered", "other_batch", "stale"])
def test_monitor_refresh_without_daily_cycle(tmp_path: Path, formal: AsyncMock, case: str) -> None:
    formal.scalar.return_value = None
    quotes = formal.scalars.return_value
    ids = [str(q.instrument_id) for q in quotes]
    claim = _audit(
        1,
        monitor._bucket(NOW),
        phase="claimed",
        scope=dict(
            account_id=str(ACCOUNT),
            feed="schwab.l1",
            candidate_batch_id=str(uuid4() if case == "other_batch" else BATCH),
            universe_snapshot_id=str(uuid4()),
        ),
        capture_instrument_ids=ids[:1] if case == "subset" else ids,
    )
    if case == "stale":
        quotes[0].observed_at = DECISION - timedelta(seconds=61)
    evidence = [
        PriceObservation(
            instrument_id=q.instrument_id,
            quote_id=q.id,
            artifact_id=q.data_artifact_id,
            content_hash=q.content_hash,
            source=q.source,
            feed=q.feed,
            currency="USD",
            price_basis="unadjusted_bid_ask_midpoint",
            delivery_mode=q.delivery_mode,
            evidence_status=q.evidence_status,
            bid=q.bid,
            ask=q.ask,
            observed_at=q.observed_at,
            available_at=q.available_at,
            received_at=q.received_at,
        ).model_dump(mode="json")
        for q in quotes
    ]
    terminal = _audit(
        2,
        DECISION,
        phase="result",
        claim_id=str(claim.id),
        claim_hash=claim.event_hash,
        result=dict(
            status="prepared",
            reason="MONITOR_PRICE_REFRESHED",
            capture_count=1,
            execution_locked=True,
            observations=evidence,
        ),
    )
    if case == "tampered":
        terminal.event_hash = "0" * 64
    formal.scalars.side_effect = [(claim, terminal), quotes]
    expected = (
        probe.Observation("recovered", RECEIVED)
        if case == "full"
        else probe.Observation("pending", OBTAINED)
    )
    assert _read(tmp_path, formal) == expected


def test_existing_token_only_after_local_repair(tmp_path: Path, formal: AsyncMock) -> None:
    def repaired(opened: datetime) -> probe.Observation:
        return asyncio.run(
            probe.observe(
                formal,
                root=tmp_path,
                environment=ENV,
                account_id=ACCOUNT,
                now=NOW,
                opened_at=opened,
                accepted_existing=True,
            )
        )

    incident = OBTAINED + timedelta(seconds=10)
    assert _read(tmp_path, formal, incident) == probe.Observation("pending")
    assert repaired(incident) == probe.Observation("recovered", RECEIVED)
    assert repaired(RECEIVED) == probe.Observation("pending")


def test_successful_refresh_between_readiness_and_lock_is_not_a_fault(tmp_path, monkeypatch):
    token = _save(tmp_path, OPEN)
    config = oauth.load_schwab_app_config(tmp_path, ENV)
    oauth._write_refresh_attempt(
        oauth._refresh_attempt_path(tmp_path),
        oauth._RefreshAttempt("a" * 32, oauth._credential_version(token, config)),
    )

    def finished(root):
        _save(root)
        return False

    monkeypatch.setattr(probe, "_renewing", finished)
    assert _read(tmp_path, AsyncMock(spec=AsyncSession), None) == probe.Observation("pending")
