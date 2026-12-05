"""Strict public shapes for bounded research-run state and evidence summaries."""

from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Literal, cast
from uuid import UUID

from nexus.agents.committee import AgentRole, StageInputIdentity
from nexus.agents.portfolio_context import PortfolioResearchContext
from nexus.api.schemas.durable_sec import DurableSecView
from nexus.api.schemas.integrations import SuccessMetaResponse
from nexus.api.schemas.research_monitoring import (
    MonitoringApplicability,
    PriceCheckWindows,
    ResearchDisclosureMonitoringView,
    ResearchMonitoringView,
)
from nexus.domain.decimal import DecimalString
from nexus.domain.evidence import EvidenceRef
from nexus.domain.time import require_utc
from nexus.monitoring.daily_v2_context import DailyDeferredBatch, DailyEventGap
from nexus.monitoring.durable_sec_daily import SecGapReason
from nexus.providers.news import NewsArticle
from nexus.research.liquidity_observation import LiquidityObservation
from nexus.research.sec_exhibit_quarter_metrics import ExhibitQuarterMetrics
from nexus.research.sec_exhibits import ExhibitText
from nexus.strategy.intents import (
    ResearchClaim,
    ResearchCondition,
    ResearchIntent,
    RoleVote,
    SynthesisAssessment,
)
from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    SerializerFunctionWrapHandler,
    field_validator,
    model_serializer,
    model_validator,
)


class _StrictAgentSchema(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


type AgentRunStatus = Literal[
    "prepared",
    "running",
    "validated",
    "audited",
    "synthesized",
    "completed",
    "failed",
    "abstained",
]


class ResearchRunCreateRequest(_StrictAgentSchema):
    instrument_id: UUID
    data_snapshot_id: UUID
    decision_time: datetime

    @field_validator("decision_time")
    @classmethod
    def require_utc_time(cls, value: datetime) -> datetime:
        return require_utc(value)


class ResearchStageRole(_StrictAgentSchema):
    synthesis_assessment: SynthesisAssessment | None = None

    @model_serializer(mode="wrap")
    # A return annotation would replace the closed model serialization schema.
    def _legacy_payload(self, handler: SerializerFunctionWrapHandler):  # type: ignore[no-untyped-def]
        payload = cast(dict[str, object], handler(self))
        if self.synthesis_assessment is None:
            payload.pop("synthesis_assessment", None)
        return payload

    role: AgentRole
    claims: tuple[ResearchClaim, ...] = Field(min_length=1, max_length=2)
    reviewed_claim_ids: tuple[str, ...] = Field(max_length=16)


class ResearchStageSummary(_StrictAgentSchema):
    stage: Literal["research", "critique", "synthesis"]
    status: Literal["complete", "partial", "unavailable"]
    roles: tuple[ResearchStageRole, ...] = Field(max_length=5)
    input_tokens: int = Field(ge=0)
    output_tokens: int = Field(ge=0)
    input_hash: str | None = Field(default=None, pattern="^[0-9a-f]{64}$")
    frozen_inputs_hash: str | None = Field(default=None, pattern="^[0-9a-f]{64}$")


class ResearchStageTrace(_StrictAgentSchema):
    evidence_hash: str = Field(pattern="^[0-9a-f]{64}$")
    status: Literal["verified", "invalid"]
    stages: tuple[ResearchStageSummary, ...] = Field(max_length=3)


class DailySecInputIssue(_StrictAgentSchema):
    event_key: str
    reason: Literal["DURABLE_SEC_EVENT_CONFLICT", "DURABLE_SEC_EVENT_EVIDENCE_UNAVAILABLE"]


class DailySecInputGap(_StrictAgentSchema):
    observed_at: AwareDatetime
    pending_count: int = Field(ge=1)
    reason: SecGapReason | None
    issues: tuple[DailySecInputIssue, ...] = Field(max_length=32)


class DailySecReviewItem(_StrictAgentSchema):
    event_id: UUID
    event_key: str
    judgment: Literal["addressed", "unresolved"]
    rationale: str
    receipt_status: Literal["recorded", "not_recorded", "unverified"]
    receipt_at: AwareDatetime | None


class DailyMonitoringPartitionView(_StrictAgentSchema):
    observed_at: datetime
    included_trigger_ids: tuple[UUID, ...] = Field(min_length=1, max_length=32)
    consumed_trigger_ids: tuple[UUID, ...] = Field(max_length=32)
    deferred: tuple[DailyDeferredBatch, ...] = Field(min_length=1, max_length=31)


class ResearchRunResponse(_StrictAgentSchema):
    run_id: UUID
    instrument_id: UUID
    data_snapshot_id: UUID
    decision_time: datetime
    status: AgentRunStatus
    retry_count: int
    reserved_cost_usd: DecimalString
    settled_cost_usd: DecimalString | None
    billing_mode: Literal["chatgpt_subscription", "platform_responses"] | None = None
    input_tokens: int | None = Field(default=None, ge=0)
    output_tokens: int | None = Field(default=None, ge=0)
    intent: ResearchIntent | None
    evidence: tuple[EvidenceRef, ...] = Field(max_length=100)
    role_votes: tuple[RoleVote, ...] = Field(max_length=8)
    disagreement: str | None = Field(default=None, max_length=500)
    invalidation_conditions: tuple[ResearchCondition, ...] = Field(max_length=10)
    quality_status: Literal["complete", "partial"] | None
    budget_reason: Literal["budget_exhausted"] | None
    abstention_reason: str | None = Field(default=None, max_length=100)
    stage_trace: ResearchStageTrace | None = None
    failed_stage_input: StageInputIdentity | None = None
    price_check_windows: PriceCheckWindows | None = None
    monitoring_applicability: MonitoringApplicability | None = None
    monitoring: ResearchMonitoringView | None = None
    disclosure_monitoring: ResearchDisclosureMonitoringView | None = None
    durable_disclosure: DurableSecView | None = None
    daily_monitoring_gap: DailyEventGap | None = None
    daily_monitoring_partition: DailyMonitoringPartitionView | None = None
    daily_sec_input_gap: DailySecInputGap | None = None
    daily_sec_reviews: tuple[DailySecReviewItem, ...] | None = Field(default=None, max_length=32)
    inputs: "ResearchInputsSummary | None" = None


class ResearchRunEnvelope(_StrictAgentSchema):
    data: ResearchRunResponse
    meta: SuccessMetaResponse


class ResearchInputExhibit(ExhibitText):
    parent_received_at: AwareDatetime
    parent_raw_content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    quarter_metrics: ExhibitQuarterMetrics | None = None


class ResearchInputAmendment(_StrictAgentSchema):
    relation_status: Literal["unknown"]
    original_accession_number: None = None
    content_coverage: Literal["primary_document_only"]
    attachments_status: Literal["not_collected"]
    accounting_revision_status: Literal["unverified"]


class ResearchInputFiling(_StrictAgentSchema):
    evidence_ref_id: UUID
    source: Literal["sec"] = "sec"
    form: str = Field(max_length=32)
    accession_number: str = Field(max_length=32)
    accepted_at: datetime
    received_at: datetime
    revision: str = Field(max_length=255)
    content_hash: str = Field(pattern="^[0-9a-f]{64}$")
    disclosure_excerpt: str | None = Field(default=None, max_length=12000)
    disclosure_truncated: bool = False
    amendment: ResearchInputAmendment | None = None
    exhibit: ResearchInputExhibit | None = None
    source_url: str | None = Field(
        default=None,
        max_length=512,
        pattern=r"^https://www\.sec\.gov/Archives/edgar/data/[0-9]+/[0-9]{18}/[A-Za-z0-9][A-Za-z0-9._-]*\.htm[l]?$",
    )


class ResearchInputFact(_StrictAgentSchema):
    id: UUID
    evidence_ref_id: UUID
    fact: str = Field(max_length=64)
    raw_tag: str = Field(max_length=255)
    value: DecimalString
    unit: str = Field(max_length=100)
    period_kind: Literal["instant", "duration"]
    period_start: date | None
    period_end: date


class ResearchInputIssuerDistribution(_StrictAgentSchema):
    """Latest bound issuer observation; amounts are USD per fund share."""

    evidence_ref_id: UUID
    source: Literal["ssga_distribution"]
    revision: str = Field(max_length=255)
    content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    ex_date: date
    record_date: date
    payable_date: date
    currency: Literal["USD"]
    amount_basis: Literal["per_share"]
    dividend_per_share: DecimalString
    short_term_capital_gain: DecimalString | None
    long_term_capital_gain: DecimalString | None
    available_at: AwareDatetime
    received_at: AwareDatetime
    source_url: str = Field(max_length=512)
    historical_backtest_eligible: Literal[False]


class ResearchInputFundIndustry(_StrictAgentSchema):
    label: str = Field(min_length=1, max_length=512)
    weight_percent: DecimalString


class ResearchInputFundHolding(_StrictAgentSchema):
    name: str = Field(min_length=1, max_length=512)
    ticker: str | None = Field(max_length=100)
    classification: str | None = Field(max_length=512)
    weight_percent: DecimalString
    local_currency: str | None = Field(max_length=100)


class ResearchInputFundObservation(_StrictAgentSchema):
    """Bounded original issuer classifications, never inferred sector-risk exposure."""

    evidence_ref_id: UUID
    source: Literal["ssga_fund_observation"]
    revision: str = Field(pattern=r"^[0-9a-f]{64}$")
    content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    as_of: date
    classification_level: Literal["industry"]
    weight_unit: Literal["percent"]
    industries: tuple[ResearchInputFundIndustry, ...] = Field(min_length=1, max_length=50)
    holdings: tuple[ResearchInputFundHolding, ...] = Field(min_length=1, max_length=100)
    total_industries: int = Field(ge=1)
    total_holdings: int = Field(ge=1)
    truncated: bool
    html_url: str = Field(
        max_length=512, pattern=r"^https://www\.ssga\.com/us/en/individual/etfs/[^?#%]+$"
    )
    workbook_url: str = Field(
        max_length=512,
        pattern=r"^https://www\.ssga\.com/library-content/products/fund-data/etfs/us/[^?#%]+$",
    )
    html_content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    workbook_content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    html_received_at: AwareDatetime
    workbook_received_at: AwareDatetime
    available_at: AwareDatetime
    source_published_at: None
    valid_until: None
    denominator: None
    residual_classification: None
    historical_backtest_eligible: Literal[False]
    sector_risk_eligible: Literal[False]


class ResearchInputNavObservation(_StrictAgentSchema):
    date: date
    nav: DecimalString
    shares_outstanding: DecimalString | None
    total_net_assets: DecimalString | None


class ResearchInputNavHistory(_StrictAgentSchema):
    """Issuer per-share NAV observations, not executable market-price authority."""

    evidence_ref_id: UUID
    source: Literal["ssga_nav_history"]
    revision: str = Field(pattern=r"^[0-9a-f]{64}$")
    content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    currency: Literal["USD"]
    currency_basis: Literal["issuer_page_base_currency"]
    nav_unit: Literal["currency_per_share"]
    observations: tuple[ResearchInputNavObservation, ...] = Field(min_length=1, max_length=32)
    total_observations: int = Field(ge=1)
    truncated: bool
    coverage_start: date
    coverage_end: date
    date_semantics: Literal["issuer_observation_date_not_verified_trading_session"]
    html_url: str = Field(
        max_length=512, pattern=r"^https://www\.ssga\.com/us/en/individual/etfs/[^?#%]+$"
    )
    workbook_url: str = Field(
        max_length=512,
        pattern=r"^https://www\.ssga\.com/library-content/products/fund-data/etfs/us/[^?#%]+$",
    )
    html_content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    workbook_content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    html_received_at: AwareDatetime
    workbook_received_at: AwareDatetime
    available_at: AwareDatetime
    source_published_at: None
    valid_until: None
    revision_method: None
    split_adjustment: None
    reinvestment_method: None
    historical_backtest_eligible: Literal[False]
    market_price_eligible: Literal[False]
    total_return_eligible: Literal[False]


class ResearchInputActionEvent(_StrictAgentSchema):
    category: str = Field(min_length=1, max_length=255)
    provider_event_id: str = Field(min_length=1, max_length=255)
    page_number: int = Field(ge=1, le=100)
    index: int = Field(ge=0, le=999)
    symbol: str | None = Field(max_length=255)
    old_symbol: str | None = Field(max_length=255)
    new_symbol: str | None = Field(max_length=255)
    process_date: date | None
    ex_date: date | None
    record_date: date | None
    payable_date: date | None
    declaration_date: date | None
    rate: DecimalString | None
    old_rate: DecimalString | None
    new_rate: DecimalString | None
    currency: str | None = Field(max_length=32)
    unavailable_numeric_fields: tuple[Literal["rate", "old_rate", "new_rate"], ...] = Field(
        max_length=3
    )


class ResearchInputActionObservation(_StrictAgentSchema):
    evidence_ref_id: UUID
    source: Literal["alpaca_action_observation"]
    revision: str = Field(pattern="^[0-9a-f]{64}$")
    content_hash: str = Field(pattern="^[0-9a-f]{64}$")
    symbol: str = Field(min_length=1, max_length=255)
    query_start: date
    query_end: date
    available_at: AwareDatetime
    manifest_content_hash: str = Field(pattern="^[0-9a-f]{64}$")
    page_count: int = Field(ge=1, le=100)
    total_event_count: int = Field(ge=0, le=10000)
    bound_event_count: int = Field(ge=0, le=10000)
    unbound_event_count: int = Field(ge=0, le=10000)
    truncated: bool
    events: tuple[ResearchInputActionEvent, ...] = Field(max_length=32)
    pagination_exhausted: Literal[True]
    source_completeness: Literal["unknown"]
    revision_semantics: Literal["local_content_hash"]
    historical_backtest_eligible: Literal[False]
    ledger_eligible: Literal[False]
    execution_locked: Literal[True]
    available_at_semantics: Literal["maximum_page_receipt_not_historical_availability"]


class ResearchInputCompanyProfile(_StrictAgentSchema):
    evidence_ref_id: UUID
    source: Literal["fmp_company_profile"]
    revision: str = Field(pattern=r"^[0-9a-f]{64}$")
    content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    raw_content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    receipt_content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    symbol: str = Field(pattern=r"^[A-Z][A-Z0-9.-]{0,14}$")
    company_name: str | None = Field(max_length=1000)
    description: str | None = Field(max_length=16000)
    cik: str | None = Field(max_length=1000)
    isin: str | None = Field(max_length=1000)
    cusip: str | None = Field(max_length=1000)
    industry: str | None = Field(max_length=1000)
    sector: str | None = Field(max_length=1000)
    source_url: str = Field(
        pattern=r"^https://financialmodelingprep\.com/stable/profile\?symbol=[A-Z][A-Z0-9.-]{0,14}$"
    )
    received_at: AwareDatetime
    available_at: AwareDatetime
    source_published_at: None
    valid_until: None
    sector_taxonomy: None
    revision_semantics: Literal["local_content_hash"]
    sector_risk_eligible: Literal[False]
    financial_fact_eligible: Literal[False]
    price_authority_eligible: Literal[False]
    historical_backtest_eligible: Literal[False]
    execution_locked: Literal[True]


class ResearchInputMacroObservation(_StrictAgentSchema):
    observation_id: UUID
    evidence_ref_id: UUID
    calendar_evidence_ref_id: UUID
    source: Literal["fred"]
    revision: str = Field(max_length=255)
    content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    raw_content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    series: str = Field(max_length=100)
    observed_on: date
    vintage: date
    value: DecimalString
    unit: str = Field(max_length=255)
    received_at: AwareDatetime
    available_at: AwareDatetime
    revision_semantics: Literal["local_content_hash"]
    historical_backtest_eligible: Literal[False]
    execution_locked: Literal[True]


class ResearchInputPriceTrendFeatures(_StrictAgentSchema):
    close: DecimalString | None
    sma_20: DecimalString | None
    sma_200: DecimalString | None
    rsi_14: DecimalString | None
    volatility_20: DecimalString | None

    @model_validator(mode="after")
    def value_ranges(self) -> "ResearchInputPriceTrendFeatures":
        for value in (self.close, self.sma_20, self.sma_200):
            if value is not None and Decimal(value) <= 0:
                raise ValueError("TREND_PRICE_INVALID")
        if self.rsi_14 is not None and not 0 <= Decimal(self.rsi_14) <= 100:
            raise ValueError("TREND_RSI_INVALID")
        if self.volatility_20 is not None and Decimal(self.volatility_20) < 0:
            raise ValueError("TREND_VOLATILITY_INVALID")
        return self


class ResearchInputPriceTrend(_StrictAgentSchema):
    evidence_ref_id: UUID
    source: Literal["alpaca_current_trends"]
    revision: str = Field(pattern=r"^[0-9a-f]{64}$")
    content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    feed: Literal["sip"]
    adjustment: Literal["split"]
    currency: Literal["USD"]
    timeframe: Literal["1Day"]
    identity_asof: date
    query_start: date
    query_end: date
    first_observed_on: date | None
    last_observed_on: date | None
    observed_sessions: int = Field(ge=0)
    expected_sessions: int = Field(ge=0)
    contiguous_tail_sessions: int = Field(ge=0)
    missing_sessions: tuple[date, ...] = Field(max_length=20)
    missing_sessions_total: int = Field(ge=0)
    missing_sessions_truncated: bool
    received_at: AwareDatetime
    available_at: AwareDatetime
    features: ResearchInputPriceTrendFeatures
    liquidity_observation: LiquidityObservation | None = None
    historical_backtest_eligible: Literal[False]
    market_price_eligible: Literal[False]
    total_return_eligible: Literal[False]
    execution_locked: Literal[True]

    @model_serializer(mode="wrap")
    # Keep the closed serialization schema, as for the legacy role payload above.
    def preserve_legacy_shape(self, handler: SerializerFunctionWrapHandler):  # type: ignore[no-untyped-def]
        value = cast(dict[str, object], handler(self))
        if self.liquidity_observation is None:
            value.pop("liquidity_observation", None)
        return value

    @field_validator("received_at", "available_at")
    @classmethod
    def utc_times(cls, value: datetime) -> datetime:
        return require_utc(value)

    @model_validator(mode="after")
    def scope_consistency(self) -> "ResearchInputPriceTrend":
        if self.liquidity_observation is not None and not (
            self.query_start
            <= self.liquidity_observation.window_start
            <= self.liquidity_observation.window_end
            == self.query_end
        ):
            raise ValueError("TREND_LIQUIDITY_WINDOW_INVALID")
        if self.identity_asof > self.received_at.date() or self.revision != self.content_hash:
            raise ValueError("TREND_IDENTITY_INVALID")
        if not self.query_start <= self.query_end <= self.received_at.date():
            raise ValueError("TREND_QUERY_WINDOW_INVALID")
        if self.available_at < self.received_at:
            raise ValueError("TREND_AVAILABILITY_INVALID")
        if (
            self.observed_sessions + self.missing_sessions_total != self.expected_sessions
            or self.contiguous_tail_sessions > self.observed_sessions
            or len(self.missing_sessions) != min(self.missing_sessions_total, 20)
            or self.missing_sessions_truncated != (self.missing_sessions_total > 20)
            or tuple(sorted(set(self.missing_sessions))) != self.missing_sessions
            or any(not self.query_start <= day <= self.query_end for day in self.missing_sessions)
        ):
            raise ValueError("TREND_COVERAGE_INVALID")
        if self.observed_sessions == 0:
            if self.first_observed_on is not None or self.last_observed_on is not None:
                raise ValueError("TREND_OBSERVATION_WINDOW_INVALID")
        elif (
            self.first_observed_on is None
            or self.last_observed_on is None
            or not self.query_start
            <= self.first_observed_on
            <= self.last_observed_on
            <= self.query_end
        ):
            raise ValueError("TREND_OBSERVATION_WINDOW_INVALID")
        for feature, required in (
            ("close", 1),
            ("sma_20", 20),
            ("sma_200", 200),
            ("rsi_14", 15),
            ("volatility_20", 21),
        ):
            if (
                getattr(self.features, feature) is not None
                and self.contiguous_tail_sessions < required
            ):
                raise ValueError("TREND_WARMUP_INSUFFICIENT")
        return self


class ResearchInputNews(_StrictAgentSchema):
    evidence_ref_id: UUID
    content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    source: Literal["alpaca_news"] = "alpaca_news"
    available_at: AwareDatetime
    received_at: AwareDatetime
    window_start: AwareDatetime
    window_end: AwareDatetime
    articles: tuple[NewsArticle, ...] = Field(min_length=1, max_length=5)
    collected_count: int = Field(ge=1, le=50)
    has_more: bool
    primary_source_verified: Literal[False] = False
    execution_locked: Literal[True] = True


class ResearchInputsSummary(_StrictAgentSchema):
    display_symbol: str | None = Field(max_length=100)
    filings: tuple[ResearchInputFiling, ...] = Field(max_length=20)
    facts: tuple[ResearchInputFact, ...] = Field(max_length=100)
    total_facts: int = Field(ge=0)
    truncated: bool
    portfolio_context: PortfolioResearchContext | None = None
    issuer_distributions: tuple[ResearchInputIssuerDistribution, ...] = Field(
        default=(), max_length=1
    )
    issuer_fund_observations: tuple[ResearchInputFundObservation, ...] = Field(
        default=(), max_length=1
    )
    issuer_nav_histories: tuple[ResearchInputNavHistory, ...] = Field(default=(), max_length=1)
    corporate_action_observations: tuple[ResearchInputActionObservation, ...] = Field(
        default=(), max_length=1
    )
    company_profiles: tuple[ResearchInputCompanyProfile, ...] = Field(default=(), max_length=1)
    macro_observations: tuple[ResearchInputMacroObservation, ...] = Field(default=(), max_length=8)
    current_price_trends: tuple[ResearchInputPriceTrend, ...] = Field(default=(), max_length=1)
    news_observations: tuple[ResearchInputNews, ...] = Field(default=(), max_length=1)


class ResearchAdmissionResponse(_StrictAgentSchema):
    eligible: bool
    reason: (
        Literal[
            "instrument_not_found",
            "decision_time_in_future",
            "data_snapshot_unavailable",
            "prompt_authority_unavailable",
            "model_pricing_unavailable",
        ]
        | None
    )
    instrument_id: UUID
    data_snapshot_id: UUID | None
    decision_time: datetime
    inputs: ResearchInputsSummary | None = None

    @field_validator("decision_time")
    @classmethod
    def require_decision_utc(cls, value: datetime) -> datetime:
        return require_utc(value)


class ResearchAdmissionEnvelope(_StrictAgentSchema):
    data: ResearchAdmissionResponse
    meta: SuccessMetaResponse


class DailyBriefItem(_StrictAgentSchema):
    run_id: UUID
    instrument_id: UUID
    status: AgentRunStatus
    stance: Literal["buy_candidate", "reduce_candidate", "hold", "watch"] | None
    reason: str | None = Field(default=None, max_length=100)


class EvidenceCompletenessSummary(_StrictAgentSchema):
    total_runs: int = Field(ge=0, le=100)
    complete: int = Field(ge=0, le=100)
    partial: int = Field(ge=0, le=100)
    failed: int = Field(ge=0, le=100)


class BriefDisagreementSummary(_StrictAgentSchema):
    run_id: UUID
    instrument_id: UUID
    summary: str = Field(min_length=1, max_length=500)


class BriefInvalidationSummary(_StrictAgentSchema):
    run_id: UUID
    instrument_id: UUID
    conditions: tuple[ResearchCondition, ...] = Field(min_length=1, max_length=10)


class DailyBriefResponse(_StrictAgentSchema):
    session_date: date
    generated_at: datetime
    candidates: tuple[DailyBriefItem, ...] = Field(max_length=20)
    holding_risks: tuple[DailyBriefItem, ...] = Field(max_length=20)
    rejected: tuple[DailyBriefItem, ...] = Field(max_length=20)
    budget_exhausted_watch: tuple[DailyBriefItem, ...] = Field(max_length=20)
    evidence_completeness: EvidenceCompletenessSummary
    disagreements: tuple[BriefDisagreementSummary, ...] = Field(max_length=20)
    invalidations: tuple[BriefInvalidationSummary, ...] = Field(max_length=50)
    truncated: bool

    @field_validator("generated_at")
    @classmethod
    def require_generated_utc(cls, value: datetime) -> datetime:
        return require_utc(value)


class DailyBriefEnvelope(_StrictAgentSchema):
    data: DailyBriefResponse
    meta: SuccessMetaResponse


def utc_now() -> datetime:
    """One UTC source for read response metadata."""
    return datetime.now(UTC)
