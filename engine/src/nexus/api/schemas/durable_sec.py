"""Saved durable discovery facts; no research or execution admission inference."""

from datetime import datetime
from typing import Literal
from uuid import UUID

from nexus.api.schemas.integrations import SuccessMetaResponse
from nexus.api.schemas.research_monitoring import MonitoringViewModel, NoticeCloseoutReason
from nexus.outbox.failure import FailureReason
from pydantic import ConfigDict, Field


class DurableSecCoverageDetails(MonitoringViewModel):
    unread_history_files: int | None = Field(default=None, ge=0, le=10000, strict=True)
    invalid_rows: int = Field(ge=0, le=10000, strict=True)
    coverage_start_known: bool = Field(strict=True)


class DurableSecCheckView(MonitoringViewModel):
    # Earlier API versions omit the new readback fields.
    model_config = ConfigDict(json_schema_serialization_defaults_required=False)

    scheduled_at: datetime
    checked_at: datetime
    result: Literal["true", "false", "unknown"]
    coverage: Literal["complete", "partial", "unknown"]
    interval_start: datetime | None
    interval_end: datetime | None
    evaluation_version: Literal["accepted_cutoff_v1"] | None = None
    source_received_at: datetime | None = None
    accepted_complete_through_at: datetime | None = None
    reason: (
        Literal[
            "evidence_unverified",
            "coverage_incomplete",
            "accepted_cutoff_unproven",
            "coverage_conflict",
            "source_stale",
            "source_invalid",
            "collection_failed",
            "time_invalid",
            "history_invalid",
            "rule_inactive",
        ]
        | None
    )
    coverage_details: DurableSecCoverageDetails | None


class DurableSecHandsetReceiptView(MonitoringViewModel):
    status: Literal["confirmed", "unverified"]
    confirmed_at: datetime | None


class DurableSecNoticeView(MonitoringViewModel):
    outbox_id: UUID
    status: Literal["queued", "delivering", "published", "dead_letter"]
    attempt_count: Literal[0, 1]
    attempted_at: datetime | None = None
    finished_at: datetime | None = None
    failure_reason: FailureReason | None = None
    closeout_reason: (
        NoticeCloseoutReason | Literal["permit_expired", "permit_revoked", "notice_expired"] | None
    ) = Field(default=None, exclude_if=lambda value: value is None)
    server_result: Literal["accepted", "http_error", "unconfirmed"] = "unconfirmed"
    device_result: Literal["unknown"] = "unknown"
    handset_receipt: DurableSecHandsetReceiptView | None = Field(
        default=None, exclude_if=lambda value: value is None
    )


DurableSecResearchStatus = Literal[
    "observation_only",
    "no_receipt",
    "bound",
    "increment_failed",
    "addressed_increment",
    "addressed_daily",
    "unverified",
]


class DurableSecPreparationRejection(MonitoringViewModel):
    rejected_at: datetime
    reason: Literal["ineligible", "account_unavailable"]


class DurableSecEventView(MonitoringViewModel):
    # Older API processes omit the optional readback fields.
    model_config = ConfigDict(json_schema_serialization_defaults_required=False)

    event_key: str
    form: Literal["8-K", "8-K/A"]
    accepted_at: datetime
    first_seen_at: datetime
    metadata_status: Literal["recorded", "conflict"]
    event_id: UUID | None = None
    notice: DurableSecNoticeView | None = None
    research_status: DurableSecResearchStatus | None = None
    preparation_rejection: DurableSecPreparationRejection | None = None


class DurableSecCollectionView(MonitoringViewModel):
    scheduled_at: datetime
    claimed_at: datetime
    finished_at: datetime | None
    status: Literal["archived", "failed", "unknown"]


class SavedSecBucketView(MonitoringViewModel):
    rule_id: UUID
    scheduled_at: datetime
    observed_at: datetime
    window_verified: bool
    check_status: Literal["recorded", "missing", "unverified"]
    check_origin: Literal["ordinary", "restricted"] | None
    check: DurableSecCheckView | None
    collection_unconfirmed: bool
    collection: DurableSecCollectionView | None
    execution_locked: Literal[True]


class SavedSecBucketEnvelope(MonitoringViewModel):
    data: SavedSecBucketView
    meta: SuccessMetaResponse


class DurableSecNoticePermitView(MonitoringViewModel):
    # Active with no expiry means an explicitly issued standing permit.
    active: bool = False
    expires_at: datetime | None


class DurableSecView(MonitoringViewModel):
    # Additional readbacks are negotiated independently of the existing discovery fields.
    model_config = ConfigDict(json_schema_serialization_defaults_required=False)

    observed_at: datetime
    rule_id: UUID
    state: Literal["active", "paused", "revoked", "unknown"]
    effective_at: datetime | None
    forms: tuple[Literal["8-K", "8-K/A"], ...]
    latest_check: DurableSecCheckView | None
    event_count: int = Field(ge=0)
    events: tuple[DurableSecEventView, ...] = Field(max_length=5)
    execution_locked: Literal[True]
    latest_collection: DurableSecCollectionView | None = None
    notice_permit: DurableSecNoticePermitView | None = None
