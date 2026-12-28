"""Validate the frozen Astra channel for manual admission without granting dispatch."""

from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.astra_sdk_profile import sdk_astra_model_matches, sdk_astra_selected
from nexus.agents.platform_profile import sol_business_model_matches
from nexus.paper.native_budget import ASTRA_LIMIT, ASTRA_MODEL, require_compatible_budget_day
from nexus.persistence.models.agents import AgentModelConfigRecord
from nexus.settings import AgentRuntimeMode, EngineSettings, Environment


async def check_manual_astra(
    session: AsyncSession,
    settings: EngineSettings,
    model: AgentModelConfigRecord,
    now: datetime,
) -> None:
    """The HTTP service knows only the chosen profile UUID. Never infer a paid fallback."""
    if model.model_id != ASTRA_MODEL:
        return
    mode = settings.research_admission_mode
    if (
        settings.agent_paper_formal_model_config_id != model.id
        or settings.agent_daily_budget_usd != ASTRA_LIMIT
        or not (
            mode is AgentRuntimeMode.CODEX_SDK
            and sdk_astra_model_matches(model)
            and (
                sdk_astra_selected(settings, model)
                or (
                    settings.openai_reasoning_model is None
                    and settings.openai_extraction_model is None
                    and settings.openai_api_key is None
                )
            )
            or mode is AgentRuntimeMode.RESPONSES
            and sol_business_model_matches(model)
        )
    ):
        raise ValueError("MANUAL_CONFIGURATION_UNAVAILABLE")
    try:
        await require_compatible_budget_day(session, day=now.date(), daily_limit_usd=ASTRA_LIMIT)
    except ValueError:
        raise ValueError("MANUAL_BUDGET_PROTECTED") from None


@dataclass(frozen=True, repr=False)
class RegistrationReview:
    """Only the configured HTTP queue writer may inspect a signed prior release."""

    transaction: object
    settings: EngineSettings
    account: UUID
    batch: UUID
    model: UUID
    checked_at: datetime

    async def require(self, session: AsyncSession, account: UUID) -> None:
        cfg = self.settings
        if (
            not isinstance(cfg, EngineSettings)
            or self.transaction is None
            or session.sync_session.get_transaction() is not self.transaction
            or session.in_nested_transaction()
            or session.info.get("engine_settings") is not cfg
            or cfg.environment is not Environment.DEVELOPMENT
            or cfg.agent_runtime_mode is not AgentRuntimeMode.CODEX_SDK
            or cfg.research_admission_mode is not AgentRuntimeMode.CODEX_SDK
            or cfg.openai_reasoning_model is not None
            or cfg.openai_extraction_model is not None
            or cfg.openai_api_key is not None
            or cfg.provider_jobs_enabled is not False
            or not cfg.agent_paper_cycle_enabled
            or not cfg.agent_paper_manual_enabled
            or cfg.formal_budget_protection_enabled
            or cfg.agent_daily_budget_usd != ASTRA_LIMIT
            or account != self.account
            or cfg.agent_paper_account_id != account
            or cfg.agent_paper_candidate_batch_id != self.batch
            or cfg.agent_paper_formal_model_config_id != self.model
            or not all(isinstance(x, UUID) and x.int for x in (account, self.batch, self.model))
            or self.checked_at.utcoffset() is None
            or await session.scalar(
                text("""
                SELECT current_setting('transaction_read_only')='off'
                   AND current_setting('transaction_isolation')='read committed'
                   AND clock_timestamp() >= :checked
                """),
                {"checked": self.checked_at},
            )
            is not True
        ):
            raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
