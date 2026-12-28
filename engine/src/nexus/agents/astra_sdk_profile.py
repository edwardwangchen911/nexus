"""Frozen Astra subscription identity, separate from Platform and legacy SDK profiles."""

import hashlib
import json
from datetime import datetime
from decimal import Decimal
from typing import TypedDict
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.persistence.models.agents import AgentModelConfigRecord
from nexus.settings import AgentRuntimeMode, EngineSettings

# These are the archived contract values. Live transport must independently
# verify the selected executable and model before sending a request.
SDK_ASTRA_MODEL = "gpt-6.3-astra"
SDK_ASTRA_STAGE_INPUT = 272_000
SDK_ASTRA_TOTAL_INPUT = 3 * SDK_ASTRA_STAGE_INPUT
SDK_ASTRA_MAX_WIRE = 272_000
_RUNTIME_SHA256 = "226621cc5defa64283db7e38f9dca4ce3a83fc0502101b30a6f17a95eef19991"


def sdk_astra_config() -> dict[str, str | int | bool]:
    """Keep the v11 clock and logical request, with an independent wire envelope."""
    from nexus.agents.codex_bounded_budget import bounded_stage_config

    return bounded_stage_config() | {
        "model_id": SDK_ASTRA_MODEL,
        "max_input_tokens": SDK_ASTRA_TOTAL_INPUT,
        "max_stage_input_tokens": SDK_ASTRA_STAGE_INPUT,
        "max_wire_bytes": SDK_ASTRA_MAX_WIRE,
        "effort": "medium",
        "credential_kind": "chatgpt",
        "runtime_sha256": _RUNTIME_SHA256,
        "wire_format": "astra-lossless-v1",
        "billing": "chatgpt-included-and-existing-credits-no-reload-v1",
        "acceptance_output_limit": 8192,
    }


def sdk_astra_config_hash() -> str:
    return hashlib.sha256(json.dumps(sdk_astra_config(), sort_keys=True).encode()).hexdigest()


def _zero_price(value: object) -> bool:
    return (type(value) is int and value == 0) or (isinstance(value, Decimal) and value.is_zero())


def sdk_astra_model_matches(model: AgentModelConfigRecord | None) -> bool:
    """Check an immutable model row only. Caller owns validity time and admission."""
    if (
        model is None
        or model.model_id != SDK_ASTRA_MODEL
        or getattr(model, "platform_profile", False) is not None
    ):
        return False
    config = sdk_astra_config()
    return (
        model.version == config["version"]
        and model.config_hash == sdk_astra_config_hash()
        and type(model.max_input_tokens) is int
        and model.max_input_tokens == config["max_input_tokens"]
        and type(model.max_output_tokens) is int
        and model.max_output_tokens == config["max_output_tokens"]
        and type(model.max_tool_calls) is int
        and model.max_tool_calls == config["max_tool_calls"]
        and _zero_price(model.input_usd_per_million)
        and _zero_price(model.output_usd_per_million)
        and model.pricing_available_at
        == datetime.fromisoformat(str(config["pricing_available_at"]))
        and model.pricing_expires_at == datetime.fromisoformat(str(config["pricing_expires_at"]))
    )


def sdk_astra_selected(settings: EngineSettings, model: AgentModelConfigRecord) -> bool:
    """Only explicit selection can issue a new subscription call."""
    return (
        settings.agent_runtime_mode is AgentRuntimeMode.CODEX_SDK
        and isinstance(model.id, UUID)
        and settings.agent_paper_formal_model_config_id == model.id
        and settings.openai_reasoning_model == settings.openai_extraction_model == SDK_ASTRA_MODEL
        and sdk_astra_model_matches(model)
    )


class SdkModelOptions(TypedDict, total=False):
    sdk_model: str


def sdk_model_options(sdk_model: str) -> SdkModelOptions:
    """Keep legacy call signatures unchanged and refuse unknown model names."""
    from nexus.agents.codex_sdk import MODEL_ID

    if sdk_model == MODEL_ID:
        return {}
    if sdk_model != SDK_ASTRA_MODEL:
        raise ValueError("CODEX_FORMAL_AUTHORITY_INVALID")
    return {"sdk_model": SDK_ASTRA_MODEL}


async def register_sdk_astra_profile(session: AsyncSession) -> AgentModelConfigRecord:
    """Register only the bounded SDK identity. The caller owns the transaction."""
    config = sdk_astra_config()
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended('nexus:sdk-astra-profile',0))")
    )
    model = await session.scalar(
        select(AgentModelConfigRecord)
        .where(
            AgentModelConfigRecord.model_id == SDK_ASTRA_MODEL,
            AgentModelConfigRecord.version == config["version"],
        )
        .execution_options(populate_existing=True)
    )
    if model is None:
        model = AgentModelConfigRecord(
            model_id=SDK_ASTRA_MODEL,
            version=config["version"],
            config_hash=sdk_astra_config_hash(),
            max_input_tokens=config["max_input_tokens"],
            max_output_tokens=config["max_output_tokens"],
            max_tool_calls=config["max_tool_calls"],
            input_usd_per_million=Decimal("0"),
            output_usd_per_million=Decimal("0"),
            pricing_available_at=datetime.fromisoformat(str(config["pricing_available_at"])),
            pricing_expires_at=datetime.fromisoformat(str(config["pricing_expires_at"])),
            platform_profile=None,
        )
        session.add(model)
        await session.flush()
    if not sdk_astra_model_matches(model):
        raise ValueError("OPENAI_MODEL_VERSION_CONFLICT")
    return model
