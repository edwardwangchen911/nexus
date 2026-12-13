"""Bind a native service limit to the selected profile and the original UTC day."""

from datetime import date
from decimal import Decimal

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.platform_pricing import ASTRA_MODEL as ASTRA_MODEL
from nexus.agents.platform_pricing import SOL_MODEL as SOL_MODEL
from nexus.agents.platform_profile import sol_business_model_matches
from nexus.persistence.models.agents import AgentModelConfigRecord
from nexus.settings import EngineSettings

SOL_LIMIT = Decimal(13)
ASTRA_LIMIT = Decimal(43)


def _limit_matches(name: str | None, limit: Decimal) -> bool:
    return (name == SOL_MODEL and limit == SOL_LIMIT) or (
        name == ASTRA_MODEL and limit == ASTRA_LIMIT
    )


def native_budget_settings_match(settings: EngineSettings) -> bool:
    return settings.openai_extraction_model == settings.openai_reasoning_model and _limit_matches(
        settings.openai_reasoning_model, settings.agent_daily_budget_usd
    )


async def credentialless_read_only(session: AsyncSession, settings: EngineSettings) -> bool:
    # read_only=True on a dispatch savepoint only prevents publishing a scope.
    # Require a genuinely read-only PostgreSQL transaction for the API exception.
    return (
        settings.openai_reasoning_model is None
        and settings.openai_extraction_model is None
        and settings.openai_api_key is None
        and await session.scalar(text("SHOW transaction_read_only")) == "on"
    )


def native_selection_matches(settings: EngineSettings, model: AgentModelConfigRecord) -> bool:
    """Legacy Sol previews may use hypothetical limits, never the Astra cap."""
    return (
        model.id == settings.agent_paper_formal_model_config_id
        and model.model_id == settings.openai_reasoning_model == settings.openai_extraction_model
        and (
            model.model_id == SOL_MODEL
            and settings.agent_daily_budget_usd != ASTRA_LIMIT
            or _limit_matches(model.model_id, settings.agent_daily_budget_usd)
        )
        and sol_business_model_matches(model)
    )


def native_budget_matches(
    settings: EngineSettings,
    model: AgentModelConfigRecord,
    *,
    read_only: bool = False,
    allow_unconfigured_sol: bool = False,
) -> bool:
    if (
        settings.openai_reasoning_model is None
        and settings.openai_extraction_model is None
        and (
            read_only
            and settings.openai_api_key is None
            or allow_unconfigured_sol
            and model.model_id == SOL_MODEL
        )
    ):
        # The API sees only the frozen UUID and profile. Legacy Sol allocation
        # contexts can also predate a configured native runtime.
        return (
            model.id == settings.agent_paper_formal_model_config_id
            and _limit_matches(model.model_id, settings.agent_daily_budget_usd)
            and sol_business_model_matches(model)
        )
    return native_budget_settings_match(settings) and native_selection_matches(settings, model)


async def require_compatible_budget_day(
    session: AsyncSession, *, day: date, daily_limit_usd: Decimal
) -> None:
    # Readiness observes this predicate. Admission repeats it under the day lock.
    if (
        await session.scalar(
            text("SELECT public.nexus_native_budget_day_compatible(:day, :cap)"),
            {"day": day, "cap": daily_limit_usd},
        )
        is not True
    ):
        raise ValueError("ROUTINE_BUDGET_SCOPE_INVALID")
