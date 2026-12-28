"""Read-only monitoring observations, separate from the frozen research conclusion."""

from datetime import datetime
from typing import Literal
from uuid import UUID

from nexus.monitoring.contracts import DisclosureReviewCondition, PriceReviewCondition
from nexus.outbox.failure import FailureReason
from pydantic import BaseModel, ConfigDict, Field

type MonitoringState = Literal[
    "not_installed", "valid", "expired", "superseded", "withdrawn", "unknown"
]
type CoverageReason = Literal[
    "audit_rejected",
    "source_invalid",
    "no_condition",
    "run_failed",
    "usage_unknown",
    "awaiting_reconciliation",
    "events_unresolved",
    "review_unverified",
    "replacement_rejected",
]
type BlockedReason = Literal[
    "budget", "account_occupied", "inputs", "overflow", "one_time_limit", "unknown"
]
type UsageStatus = Literal["not_started", "in_progress", "known", "unknown"]


class MonitoringViewModel(BaseModel):
    model_config = ConfigDict(
        frozen=True,
        extra="forbid",
        hide_input_in_errors=True,
        json_schema_serialization_defaults_required=True,
    )


type MonitorApplicability = Literal["applicable", "not_applicable", "unknown"]


class MonitoringApplicability(MonitoringViewModel):
    price: MonitorApplicability
    disclosure: MonitorApplicability


class ResearchMonitorCheck(MonitoringViewModel):
    result: Literal["true", "false", "unknown"]
    scheduled_at: datetime
    checked_at: datetime
    reason: (
        Literal["observation_missing", "authority_mismatch", "time_unproven", "price_missing"]
        | None
    )


class ResearchMonitorTrigger(MonitoringViewModel):
    trigger_id: UUID
    cause: Literal["initial_match", "crossed"]
    checked_at: datetime
    status: Literal["pending", "blocked", "admitted", "completed", "failed", "unknown", "covered"]
    blocked_reason: BlockedReason | None
    run_id: UUID | None
    usage_status: UsageStatus
    notification_status: Literal["queued", "delivering", "published", "dead_letter", "unknown"]


class PriceCheckWindows(MonitoringViewModel):
    expected: int = Field(ge=0)
    recorded: int = Field(ge=0)
    missing: tuple[datetime, ...]
    uncertain: int = Field(ge=0)
    scope_complete: bool
    recorded_outside_verified_windows: int = Field(ge=0)


class ResearchMonitoringView(MonitoringViewModel):
    observed_at: datetime
    state: MonitoringState
    plan_id: UUID | None = None
    condition: PriceReviewCondition | None = None
    valid_until: datetime | None = None
    review_due_at: datetime | None = None
    replacement_run_id: UUID | None = None
    coverage_reason: (
        CoverageReason
        | Literal[
            "price_not_proposed", "price_rejected", "price_not_adopted", "price_install_failed"
        ]
        | None
    ) = None
    latest_check: ResearchMonitorCheck | None = None
    triggers: tuple[ResearchMonitorTrigger, ...] = Field(default=(), max_length=5)
    trigger_count: int = Field(default=0, ge=0)
    execution_locked: Literal[True] = True


class ResearchDisclosureMonitorCheck(MonitoringViewModel):
    result: Literal["true", "false", "unknown"]
    scheduled_at: datetime
    checked_at: datetime
    reason: Literal["observation_unverified"] | None
    comparison_from: datetime | None = None
    prior_history_from: datetime | None = None
    prior_history_unknown: Literal[True] | None = None


type NoticeCloseoutReason = Literal["lease_expired"]


class ResearchDisclosureMonitorTrigger(MonitoringViewModel):
    # Older API processes can omit the optional failure reason.
    model_config = ConfigDict(json_schema_serialization_defaults_required=False)

    trigger_id: UUID
    batch_id: UUID | None
    event_key: str
    checked_at: datetime
    status: Literal["pending", "blocked", "admitted", "completed", "failed", "unknown", "covered"]
    blocked_reason: BlockedReason | None
    run_id: UUID | None
    usage_status: UsageStatus
    notification_status: Literal["queued", "delivering", "published", "dead_letter", "unknown"]
    notification_failure_reason: FailureReason | None = None
    notification_closeout_reason: NoticeCloseoutReason | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    event_review: Literal["addressed", "unresolved", "unverified", "not_performed"]


class ResearchDisclosureMonitoringView(MonitoringViewModel):
    observed_at: datetime
    state: MonitoringState
    coverage_reason: (
        CoverageReason
        | Literal[
            "sec_not_proposed",
            "sec_review_rejected",
            "sec_audit_veto",
            "sec_missing_baseline_citation",
            "sec_not_adopted",
            "sec_not_installed",
        ]
        | None
    ) = None
    plan_id: UUID | None = None
    condition: DisclosureReviewCondition | None = None
    baseline_as_of: datetime | None = None
    review_due_at: datetime | None = None
    valid_until: datetime | None = None
    replacement_run_id: UUID | None = None
    latest_check: ResearchDisclosureMonitorCheck | None = None
    trigger_count: int = Field(default=0, ge=0)
    triggers: tuple[ResearchDisclosureMonitorTrigger, ...] = Field(default=(), max_length=5)
    execution_locked: Literal[True] = True
