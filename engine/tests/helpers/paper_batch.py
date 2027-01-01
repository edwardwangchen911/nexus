from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from unittest.mock import patch
from uuid import UUID

from helpers.fosun_lineage import live_fixture_expiry, seed_fosun_daily_lineage
from nexus.market.price_bar_authority import SOURCE_POLICY_V2_ID, finalize_price_bar_set
from nexus.paper.projection import load_paper_projection
from nexus.persistence.models.backtest import (
    ExchangeCalendarAuthorityRecord,
    ExchangeCalendarSessionRecord,
    StrategyDefinitionRecord,
)
from nexus.persistence.models.data import (
    DataArtifact,
    DataSnapshot,
    PriceBarRecord,
    PriceSeriesManifest,
    ProviderCapability,
    QualityReport,
)
from nexus.persistence.models.evolution import StrategyRegistryHeadRecord
from nexus.persistence.models.market import (
    Instrument,
    InstrumentAlias,
    SectorExposure,
    UniverseMember,
    UniverseSnapshot,
)
from nexus.persistence.models.paper import RiskQueryAuthorityRecord
from nexus.persistence.models.runtime import IntegrationStatus
from nexus.risk.authority import (
    build_risk_market_snapshot,
    canonical_query_authority_hash,
)
from nexus.risk.canonical import canonical_forward_strategy_decision_hash
from nexus.risk.models import AuthorityQueryProof, RiskPrice, RiskSectorExposure
from nexus.strategy.forward import (
    ForwardStrategyDecision,
    ForwardStrategyTarget,
    persist_forward_strategy_decision,
)
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

PAPER_ACCOUNT_ID = UUID("d31672c0-3922-5ebd-8fdb-cd3174266731")
PORTFOLIO_ID = UUID("ee2ff673-eaf6-5076-bbab-f4c9cedfc74e")
DECISION_SESSION = date(2026, 8, 26)
EXECUTION_SESSION = date(2026, 8, 27)
DECISION_TIME = datetime(2026, 8, 26, 21, tzinfo=UTC)
AVAILABLE_AT = datetime(2026, 8, 26, 20, tzinfo=UTC)
REQUEST_TIME = datetime(2026, 8, 26, 21, 0, 1, tzinfo=UTC)
PROVIDER_AUTHORIZED_AT = datetime(2026, 8, 26, 20, 30, tzinfo=UTC)
FOSUN_CAPABILITY_ID = UUID("51000000-0000-7000-8000-000000000005")
FOSUN_STATUS_ID = UUID("51000000-0000-7000-8000-000000000006")
FOSUN_CONTRACT_HASH = "f" * 64
CALENDAR_ID = UUID("51000000-0000-7000-8000-000000000001")
UNIVERSE_ID = UUID("51000000-0000-7000-8000-000000000002")
DATA_SNAPSHOT_ID = UUID("51000000-0000-7000-8000-000000000003")
QUALITY_REPORT_ID = UUID("51000000-0000-7000-8000-000000000004")
INSTRUMENTS = (
    (
        UUID("51000000-0000-7000-8000-000000000010"),
        Decimal("100"),
        Decimal("0.20"),
        "health_care",
    ),
    (
        UUID("51000000-0000-7000-8000-000000000011"),
        Decimal("100"),
        Decimal("0.10"),
        "technology",
    ),
    (
        UUID("51000000-0000-7000-8000-000000000012"),
        Decimal("60"),
        Decimal("0.01"),
        "utilities",
    ),
)
NO_CHANGE_INSTRUMENT = (
    UUID("51000000-0000-7000-8000-000000000013"),
    Decimal("50"),
    Decimal("0"),
    "industrials",
)


@dataclass(frozen=True)
class PaperBatchSeed:
    account_id: UUID
    portfolio_id: UUID
    decision_id: UUID
    decision_time: datetime
    request_time: datetime
    expected_outcomes: dict[UUID, str]


async def seed_paper_batch(
    database_url: str,
    *,
    decision_time: datetime = DECISION_TIME,
    execution_session: date = EXECUTION_SESSION,
    omit_persisted_query_kind: str | None = None,
    include_no_change: bool = False,
    execution_market_close_at: datetime | None = None,
    calendar_through: date | None = None,
    expired_ticker_instrument_id: UUID | None = None,
    additional_instruments: tuple[tuple[UUID, Decimal, Decimal, str], ...] = (),
    risk_bucket_overrides: dict[UUID, str] | None = None,
) -> PaperBatchSeed:
    decision_session = decision_time.date()
    available_at = decision_time - timedelta(hours=1)
    request_time = decision_time + timedelta(seconds=1)
    provider_authorized_at = decision_time - timedelta(minutes=30)
    month_start = decision_session.replace(day=1)
    month_end = (month_start + timedelta(days=32)).replace(day=1) - timedelta(days=1)
    execution_decision_at = datetime.combine(execution_session, decision_time.timetz())
    engine = create_async_engine(database_url)
    sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    try:
        async with sessions.begin() as session:
            session.add_all(
                (
                    ProviderCapability(
                        id=FOSUN_CAPABILITY_ID,
                        provider="fosun",
                        capability="READ_ONLY",
                        contract_hash=FOSUN_CONTRACT_HASH,
                        expires_at=live_fixture_expiry(),
                        schema_version="1",
                        payload={
                            "operation": "fosun_get_bars",
                            "market_scope": "US",
                            "delivery_mode": "real_time",
                        },
                        created_at=available_at - timedelta(hours=1),
                    ),
                    IntegrationStatus(
                        id=FOSUN_STATUS_ID,
                        provider="fosun",
                        status="read_only",
                        last_success_at=provider_authorized_at,
                        version=1,
                        mode_changed_at=available_at - timedelta(hours=1),
                        capability_invalidated_at=None,
                        admitted_contract_hash=FOSUN_CONTRACT_HASH,
                        created_at=available_at - timedelta(hours=1),
                    ),
                )
            )
            session.add(
                ExchangeCalendarAuthorityRecord(
                    id=CALENDAR_ID,
                    exchange="XNYS",
                    version="paper-batch-v1",
                    source="fixture",
                    range_start=month_start,
                    range_end=max(month_end, execution_session, calendar_through or month_end),
                    query_parameters={},
                    completeness_status="complete",
                    content_hash="a" * 64,
                    published_at=available_at,
                )
            )
            session.add_all(
                (
                    ExchangeCalendarSessionRecord(
                        calendar_authority_id=CALENDAR_ID,
                        session=decision_session,
                        decision_at=decision_time,
                    ),
                    ExchangeCalendarSessionRecord(
                        calendar_authority_id=CALENDAR_ID,
                        session=execution_session,
                        decision_at=execution_decision_at,
                        **(
                            {
                                "market_open_at": execution_decision_at.replace(hour=13, minute=30),
                                "market_close_at": execution_market_close_at,
                            }
                            if execution_market_close_at is not None
                            else {}
                        ),
                    ),
                )
            )
            session.add(
                UniverseSnapshot(
                    id=UNIVERSE_ID,
                    key="paper-batch",
                    version="v1",
                    effective_from=month_start,
                    source="fixture",
                    content_hash="b" * 64,
                    published_at=None,
                )
            )
            session.add(
                DataSnapshot(
                    id=DATA_SNAPSHOT_ID,
                    source="fixture",
                    provider_object_id="paper-batch-quality",
                    revision="v1",
                    observed_at=available_at,
                    available_at=available_at,
                    received_at=available_at,
                    schema_version="v1",
                    payload={},
                )
            )
            await session.flush()

            price_inputs: list[RiskPrice] = []
            sector_inputs: list[RiskSectorExposure] = []
            instruments = INSTRUMENTS + additional_instruments
            if include_no_change:
                instruments += (NO_CHANGE_INSTRUMENT,)
            for index, (instrument_id, close, _, sector) in enumerate(instruments, start=1):
                artifact_id = UUID(int=0x51000000000000000000000000000100 + index)
                manifest_id = UUID(int=0x51000000000000000000000000000200 + index)
                bar_id = UUID(int=0x51000000000000000000000000000300 + index)
                sector_id = UUID(int=0x51000000000000000000000000000400 + index)
                session.add(
                    Instrument(
                        id=instrument_id,
                        asset_type="common_stock",
                        exchange="NASDAQ",
                        currency="USD",
                        tick_size=Decimal("0.01"),
                        risk_bucket=(risk_bucket_overrides or {}).get(instrument_id, sector),
                    )
                )
                session.add(
                    InstrumentAlias(
                        id=UUID(int=0x51000000000000000000000000000080 + index),
                        instrument_id=instrument_id,
                        symbol=f"TST{index}",
                        alias_type="ticker",
                        valid_from=month_start,
                        valid_to=(
                            decision_session - timedelta(days=1)
                            if instrument_id == expired_ticker_instrument_id
                            else None
                        ),
                        created_at=available_at - timedelta(hours=1),
                    )
                )
                session.add(
                    UniverseMember(
                        id=UUID(int=0x51000000000000000000000000000500 + index),
                        universe_snapshot_id=UNIVERSE_ID,
                        instrument_id=instrument_id,
                        inclusion_reason="PAPER_BATCH_TEST",
                    )
                )
                session.add(
                    DataArtifact(
                        id=artifact_id,
                        uri=f"memory://sha256/{f'{index}' * 64}",
                        sha256=f"{index}" * 64,
                        byte_size=100,
                        mime_type="application/vnd.apache.parquet",
                        schema_version="price_bars_v1",
                        source="fosun",
                        observed_at=available_at,
                        available_at=available_at,
                        received_at=available_at,
                    )
                )
                lineage = await seed_fosun_daily_lineage(
                    session,
                    manifest_id=manifest_id,
                    provider_authorized_at=provider_authorized_at,
                    sessions=(decision_session,),
                    raw_payload=f'{{"paper_batch":{index}}}'.encode(),
                    received_at=available_at,
                    calendar_range_end=execution_session,
                )
                manifest = PriceSeriesManifest(
                    id=manifest_id,
                    evidence_ref_id=None,
                    data_artifact_id=artifact_id,
                    instrument=str(instrument_id),
                    source="fosun",
                    feed="l1",
                    delivery_mode="real_time",
                    adjustment="raw",
                    interval="1Day",
                    start_at=available_at,
                    end_at=available_at,
                    row_count=1,
                    provider_capability_id=FOSUN_CAPABILITY_ID,
                    provider_status_id=FOSUN_STATUS_ID,
                    provider_status_version=1,
                    provider_contract_hash=FOSUN_CONTRACT_HASH,
                    provider_authorized_at=provider_authorized_at,
                    gateway_transport_artifact_id=lineage.raw_artifact.id,
                    daily_calendar_authority_id=lineage.calendar_authority_id,
                    gateway_request_start_at=lineage.request_start_at,
                    gateway_request_end_at=lineage.request_end_at,
                )
                session.add(manifest)
                await session.flush()
                session.add(
                    PriceBarRecord(
                        id=bar_id,
                        price_series_manifest_id=manifest_id,
                        instrument_id=instrument_id,
                        session=decision_session,
                        open=close,
                        high=close,
                        low=close,
                        close=close,
                        volume=Decimal("1000000"),
                        observed_at=available_at,
                        available_at=available_at,
                        received_at=available_at,
                        revision=lineage.raw_digest,
                        quality_flags=[],
                    )
                )
                session.add(
                    SectorExposure(
                        id=sector_id,
                        instrument_id=instrument_id,
                        sector_code=sector,
                        weight=Decimal(1),
                        as_of=decision_session,
                        source_url=f"memory://paper-batch/sector/{index}",
                        content_hash=f"{index + 3}" * 64,
                        synthetic=False,
                        reviewed=True,
                    )
                )
                await session.flush()
                finalized = await finalize_price_bar_set(session, manifest)
                assert finalized is not None
                authority, _ = finalized
                price_inputs.append(
                    RiskPrice(
                        instrument_id=instrument_id,
                        authority_id=authority.id,
                        market="US",
                        currency="USD",
                        asset_type="common_stock",
                        close=close,
                        source="fosun",
                        delivery_mode="real_time",
                        available_at=provider_authorized_at,
                        content_hash=authority.content_hash,
                    )
                )
                sector_inputs.append(
                    RiskSectorExposure(
                        instrument_id=instrument_id,
                        authority_id=sector_id,
                        sector=sector,
                        weight=Decimal(1),
                        content_hash=f"{index + 3}" * 64,
                    )
                )

            await session.execute(
                text("UPDATE universe_snapshots SET published_at = :at WHERE id = :id"),
                {"at": available_at, "id": UNIVERSE_ID},
            )
            required_ids = tuple(
                sorted((item[0] for item in instruments), key=lambda value: value.int)
            )
            session.add(
                QualityReport(
                    id=QUALITY_REPORT_ID,
                    data_snapshot_id=DATA_SNAPSHOT_ID,
                    status="PASS",
                    schema_version="v1",
                    payload={
                        "required_instrument_ids": [str(value) for value in required_ids],
                        "decision_session": decision_session.isoformat(),
                    },
                )
            )
            proofs: list[AuthorityQueryProof] = []
            for instrument_index, instrument_id in enumerate(required_ids, start=1):
                for kind_index, kind in enumerate(
                    ("corporate_action", "suspension", "delisting"), start=1
                ):
                    authority_id = UUID(
                        int=0x51000000000000000000000000000600 + instrument_index * 16 + kind_index
                    )
                    source_watermark_hash = f"{(instrument_index + kind_index + 5) % 10}" * 64
                    content_hash = canonical_query_authority_hash(
                        source_policy_id=SOURCE_POLICY_V2_ID,
                        universe_snapshot_id=UNIVERSE_ID,
                        decision_session=decision_session,
                        kind=kind,
                        required_instrument_ids=(instrument_id,),
                        blocked_instrument_ids=(),
                        complete=True,
                        source_watermark_hash=source_watermark_hash,
                        available_at=available_at,
                    )
                    if kind != omit_persisted_query_kind:
                        session.add(
                            RiskQueryAuthorityRecord(
                                id=authority_id,
                                source_policy_id=SOURCE_POLICY_V2_ID,
                                universe_snapshot_id=UNIVERSE_ID,
                                decision_session=decision_session,
                                kind=kind,
                                required_instrument_ids=[instrument_id],
                                blocked_instrument_ids=[],
                                complete=True,
                                source_watermark_hash=source_watermark_hash,
                                available_at=available_at,
                                content_hash=content_hash,
                            )
                        )
                    proofs.append(
                        AuthorityQueryProof(
                            kind=kind,
                            authority_id=authority_id,
                            complete=True,
                            blocked=False,
                            available_at=available_at,
                            content_hash=content_hash,
                            required_instrument_ids=(instrument_id,),
                        )
                    )

            projection = await load_paper_projection(
                session,
                account_id=PAPER_ACCOUNT_ID,
                as_of=decision_time,
            )
            registry = await session.get(StrategyRegistryHeadRecord, "internal_paper")
            assert registry is not None
            strategy_definition = await session.get(
                StrategyDefinitionRecord,
                registry.active_definition_id,
            )
            assert strategy_definition is not None
            targets = tuple(
                ForwardStrategyTarget(
                    instrument_id=instrument_id,
                    target_weight=weight,
                    exit=False,
                    strategy_priority=2,
                    reason="BASELINE_NEW_TARGET",
                )
                for instrument_id, _, weight, _ in instruments
            )
            provisional = ForwardStrategyDecision(
                account_id=PAPER_ACCOUNT_ID,
                portfolio_id=PORTFOLIO_ID,
                strategy_id="baseline",
                strategy_version="baseline_v1",
                strategy_definition_id=registry.active_definition_id,
                registry_event_id=registry.last_event_id,
                champion_generation=registry.active_generation,
                decision_session=decision_session,
                decision_time=decision_time,
                execution_session=execution_session,
                source_policy_id=SOURCE_POLICY_V2_ID,
                calendar_authority_id=CALENDAR_ID,
                universe_snapshot_id=UNIVERSE_ID,
                quality_report_id=QUALITY_REPORT_ID,
                portfolio_projection_hash=projection.projection_hash,
                authority_hash="0" * 64,
                strategy_parameters_hash=strategy_definition.expression_hash,
                decision_hash="0" * 64,
                cash_weight=Decimal("0.69"),
                reason="WEEKLY_REBALANCE",
                targets=targets,
            )
            market = build_risk_market_snapshot(
                decision=provisional,
                required_instrument_ids=required_ids,
                whitelisted_instrument_ids=required_ids,
                prices=price_inputs,
                sector_exposures=sector_inputs,
                query_proofs=proofs,
            )
            decision = provisional.model_copy(update={"authority_hash": market.authority_hash})
            decision = decision.model_copy(
                update={"decision_hash": canonical_forward_strategy_decision_hash(decision)}
            )
            with patch(
                "nexus.strategy.forward.source_policy_v2_supports_adjusted_prices",
                return_value=True,
            ):
                persisted = await persist_forward_strategy_decision(session, decision)
        return PaperBatchSeed(
            account_id=PAPER_ACCOUNT_ID,
            portfolio_id=PORTFOLIO_ID,
            decision_id=persisted.decision_id,
            decision_time=decision_time,
            request_time=request_time,
            expected_outcomes={
                INSTRUMENTS[0][0]: "reduced",
                INSTRUMENTS[1][0]: "approved",
                INSTRUMENTS[2][0]: "rejected",
            },
        )
    finally:
        await engine.dispose()
