"""Frozen identity for one explicitly selected research-only Sol request."""

from datetime import date, datetime, timedelta
from typing import Annotated, Final, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from nexus.jobs.models import job_input_hash
from nexus.persistence.models.manual_paper import ManualPaperRequest

OFF_SESSION_VERSION = 7
OFF_SESSION_SCOPE: Final[Literal["off_session_single_sol_once_v1"]] = (
    "off_session_single_sol_once_v1"
)
OFF_SESSION_ACTOR = "local-off-session-single-sol-v1"


class SingleSolBinding(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    instrument_id: UUID
    selection_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    budget_day: date
    calendar_id: UUID
    deadline: datetime
    history_policy: Literal[
        "single_sol_original_acceptances_v1", "single_monitor_original_acceptances_once_v1"
    ] = "single_sol_original_acceptances_v1"
    preparation_proof: Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")] | None
    scheduled_proof: Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")] | None

    @property
    def intent_hash(self) -> str:
        return job_input_hash(
            {"contract": "single_sol_request_intent_v1", **self.model_dump(mode="json")}
        )


class BudgetedSingleSolBinding(SingleSolBinding):
    admission_policy: Literal["shared_budget_v1"] = "shared_budget_v1"
    protection_context_hash: str = Field(pattern=r"^[0-9a-f]{64}$")

    @property
    def intent_hash(self) -> str:
        return job_input_hash(
            {"contract": "budgeted_single_sol_intent_v1", **self.model_dump(mode="json")}
        )


class SingleMonitorSolBinding(BudgetedSingleSolBinding):
    authorization_scope: Literal["single_monitor_root_20261116_once_v1"]

    @property
    def intent_hash(self) -> str:
        return job_input_hash(
            {"contract": "single_monitor_sol_intent_v1", **self.model_dump(mode="json")}
        )


class OffSessionSingleSolBinding(SingleSolBinding):
    admission_policy: Literal["off_session_shared_budget_v1"] = "off_session_shared_budget_v1"
    authorization_scope: Literal["off_session_single_sol_once_v1"] = OFF_SESSION_SCOPE

    @property
    def intent_hash(self) -> str:
        return job_input_hash({"contract": OFF_SESSION_SCOPE, **self.model_dump(mode="json")})


class SingleSolOffer(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    binding: (
        OffSessionSingleSolBinding
        | SingleMonitorSolBinding
        | BudgetedSingleSolBinding
        | SingleSolBinding
    )

    intent_hash: str


def binding_for(row: ManualPaperRequest) -> SingleSolBinding:
    if (
        row.contract_version not in {4, 5, 6, OFF_SESSION_VERSION}
        or row.mode != ("research_and_monitor" if row.contract_version == 6 else "research_only")
        or row.research_profile is None
    ):
        raise ValueError("SINGLE_SOL_REQUEST_BINDING_INVALID")
    try:
        model = (
            OffSessionSingleSolBinding
            if row.contract_version == OFF_SESSION_VERSION
            else SingleMonitorSolBinding
            if row.contract_version == 6
            else BudgetedSingleSolBinding
            if row.contract_version == 5
            else SingleSolBinding
        )
        binding = model.model_validate(row.research_profile["single_sol"])
        if binding.history_policy != (
            "single_monitor_original_acceptances_once_v1"
            if row.contract_version == 6
            else "single_sol_original_acceptances_v1"
        ):
            raise ValueError
        if binding.deadline.utcoffset() is None or binding.deadline.date() != binding.budget_day:
            raise ValueError
        if isinstance(binding, OffSessionSingleSolBinding) and (
            binding.deadline.utcoffset() != timedelta(0) or row.requested_at >= binding.deadline
        ):
            raise ValueError
        return binding
    except (ValueError, KeyError):
        raise ValueError("SINGLE_SOL_REQUEST_BINDING_INVALID") from None


def research_identity(version: int) -> tuple[str, str]:
    if version == OFF_SESSION_VERSION:
        return OFF_SESSION_ACTOR, "off-session-single-sol"
    if version == 6:
        return "local-single-monitor-sol-v1", "single-monitor-sol"
    if version == 5:
        return "local-budgeted-single-sol-v1", "budgeted-single-sol"
    if version == 4:
        return "local-single-sol-research-v1", "single-sol"
    if version == 3:
        return "local-independent-monitor-research-v1", "independent-monitor"
    if version == 2:
        return "local-research-only-v2", "research-only"
    raise ValueError("MANUAL_REQUEST_INVALID")
