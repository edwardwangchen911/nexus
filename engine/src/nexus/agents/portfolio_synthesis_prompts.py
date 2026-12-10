"""Select the prompt for new ordinary synthesis without rebinding existing work."""

from collections.abc import Mapping
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from typing import Final
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.portfolio_synthesis_contracts import SYNTHESIS_PROMPT_VERSION
from nexus.persistence.models.agents import AgentPromptVersionRecord

GUIDED_SYNTHESIS_PROMPT_VERSION: Final = "portfolio-management-synthesis-v2"
ORDINARY_SYNTHESIS_PROMPT_VERSIONS: Final = (
    SYNTHESIS_PROMPT_VERSION,
    GUIDED_SYNTHESIS_PROMPT_VERSION,
)
# Keep readers for both versions when rolling back the default for new work.
DEFAULT_SYNTHESIS_PROMPT_VERSION = GUIDED_SYNTHESIS_PROMPT_VERSION


async def select_ordinary_synthesis_prompt(
    session: AsyncSession,
    *,
    as_of: datetime,
    bound: Mapping[str, str] | None = None,
) -> AgentPromptVersionRecord | None:
    query = select(AgentPromptVersionRecord).where(
        AgentPromptVersionRecord.role == "portfolio_decision",
        AgentPromptVersionRecord.release_channel == "active",
        AgentPromptVersionRecord.created_at <= as_of,
    )
    if bound is not None:
        try:
            bound_id = UUID(bound["id"])
        except (KeyError, ValueError):
            raise ValueError("PORTFOLIO_SYNTHESIS_PROMPT_INVALID") from None
        query = query.where(
            AgentPromptVersionRecord.id == bound_id,
            AgentPromptVersionRecord.version.in_(ORDINARY_SYNTHESIS_PROMPT_VERSIONS),
        )
    else:
        query = (
            query.where(
                AgentPromptVersionRecord.version.in_(
                    (SYNTHESIS_PROMPT_VERSION, DEFAULT_SYNTHESIS_PROMPT_VERSION)
                )
            )
            .order_by((AgentPromptVersionRecord.version == DEFAULT_SYNTHESIS_PROMPT_VERSION).desc())
            .limit(1)
        )
    prompt = await session.scalar(query.execution_options(populate_existing=True))
    if prompt is not None and (
        sha256(prompt.content.encode()).hexdigest() != prompt.content_hash
        or bound is not None
        and (
            prompt.version != bound.get("version")
            or prompt.content_hash != bound.get("content_hash")
        )
    ):
        raise ValueError("PORTFOLIO_SYNTHESIS_PROMPT_INVALID")
    return prompt


async def register_guided_synthesis_prompt(session: AsyncSession) -> dict[str, object]:
    version = GUIDED_SYNTHESIS_PROMPT_VERSION
    content = (Path(__file__).parent / "prompts" / f"{version}.md").read_text(encoding="utf-8")
    digest = sha256(content.encode()).hexdigest()
    inserted = await session.scalar(
        insert(AgentPromptVersionRecord)
        .values(
            role="portfolio_decision",
            version=version,
            content=content,
            content_hash=digest,
            release_channel="active",
            created_at=func.clock_timestamp(),
        )
        .on_conflict_do_nothing(index_elements=["role", "version"])
        .returning(AgentPromptVersionRecord.id)
    )
    row = (
        await session.scalars(
            select(AgentPromptVersionRecord).where(
                AgentPromptVersionRecord.role == "portfolio_decision",
                AgentPromptVersionRecord.version == version,
            )
        )
    ).one()
    if row.content != content or row.content_hash != digest or row.release_channel != "active":
        raise ValueError("OPENAI_PROMPT_VERSION_CONFLICT")
    return {
        "version": row.version,
        "content_hash": row.content_hash,
        "created_at": row.created_at.isoformat(),
        "registered": inserted is not None,
    }
