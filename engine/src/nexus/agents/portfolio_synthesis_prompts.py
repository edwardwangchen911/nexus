"""Select the prompt for new ordinary synthesis without rebinding existing work."""

from collections.abc import Mapping
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from typing import Final
from uuid import UUID

from sqlalchemy import func, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.portfolio_synthesis_contracts import SYNTHESIS_PROMPT_VERSION
from nexus.audit.canonical import AuditChainInput, audit_event_hash, canonical_audit_event
from nexus.audit.service import append_audit_event
from nexus.persistence.models.agents import AgentPromptVersionRecord
from nexus.persistence.models.runtime import AuditEvent

GUIDED_SYNTHESIS_PROMPT_VERSION: Final = "portfolio-management-synthesis-v2"
ORDINARY_SYNTHESIS_PROMPT_VERSIONS: Final = (
    SYNTHESIS_PROMPT_VERSION,
    GUIDED_SYNTHESIS_PROMPT_VERSION,
)
# Keep readers for both versions when rolling back the default for new work.
DEFAULT_SYNTHESIS_PROMPT_VERSION = GUIDED_SYNTHESIS_PROMPT_VERSION
_PUBLICATION_ACTION = "portfolio.synthesis_prompt_published"
_PUBLICATION_SCHEMA = "synthesis_prompt_publication_v1"
_REGISTRY_ACTOR = "local-portfolio-synthesis-registry"


def _publication_payload(prompt: AgentPromptVersionRecord) -> dict[str, object]:
    return {"prompt_id": str(prompt.id), "version": prompt.version, "hash": prompt.content_hash}


async def _publication(
    session: AsyncSession, prompt: AgentPromptVersionRecord
) -> AuditEvent | None:
    events = (
        await session.scalars(
            select(AuditEvent).where(AuditEvent.action == _PUBLICATION_ACTION).limit(2)
        )
    ).all()
    if not events:
        return None
    if len(events) != 1:
        raise ValueError("PORTFOLIO_SYNTHESIS_PROMPT_INVALID")
    event = events[0]
    payload = _publication_payload(prompt)
    canonical = canonical_audit_event(
        AuditChainInput(
            event_seq=event.event_seq,
            occurred_at=event.occurred_at,
            actor_id=_REGISTRY_ACTOR,
            action=_PUBLICATION_ACTION,
            schema_version=_PUBLICATION_SCHEMA,
            payload=payload,
        )
    )
    if (
        event.actor_id != _REGISTRY_ACTOR
        or event.schema_version != _PUBLICATION_SCHEMA
        or event.occurred_at < prompt.created_at
        or event.payload != payload
        or event.canonical_event != canonical
        or event.event_hash != audit_event_hash(event.previous_hash, canonical)
    ):
        raise ValueError("PORTFOLIO_SYNTHESIS_PROMPT_INVALID")
    return event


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
        prompt = await session.scalar(query.execution_options(populate_existing=True))
    else:
        prompts = await session.scalars(
            query.where(
                AgentPromptVersionRecord.version.in_(
                    (SYNTHESIS_PROMPT_VERSION, DEFAULT_SYNTHESIS_PROMPT_VERSION)
                )
            ).execution_options(populate_existing=True)
        )
        versions = {candidate.version: candidate for candidate in prompts}
        prompt = versions.get(SYNTHESIS_PROMPT_VERSION)
        guided = versions.get(GUIDED_SYNTHESIS_PROMPT_VERSION)
        if guided is not None:
            # An INSERT timestamp is not evidence of visibility to earlier freezes.
            publication = await _publication(session, guided)
            if publication is not None and publication.occurred_at <= as_of:
                prompt = guided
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


def _guided_asset() -> tuple[str, str]:
    path = Path(__file__).parent / "prompts" / f"{GUIDED_SYNTHESIS_PROMPT_VERSION}.md"
    content = path.read_text(encoding="utf-8")
    return content, sha256(content.encode()).hexdigest()


async def _read_guided_row(
    session: AsyncSession, content: str, digest: str
) -> AgentPromptVersionRecord:
    row = (
        await session.scalars(
            select(AgentPromptVersionRecord).where(
                AgentPromptVersionRecord.role == "portfolio_decision",
                AgentPromptVersionRecord.version == GUIDED_SYNTHESIS_PROMPT_VERSION,
            )
        )
    ).one()
    if row.content != content or row.content_hash != digest or row.release_channel != "active":
        raise ValueError("OPENAI_PROMPT_VERSION_CONFLICT")
    return row


async def register_guided_synthesis_prompt(session: AsyncSession) -> dict[str, object]:
    content, digest = _guided_asset()
    inserted = await session.scalar(
        insert(AgentPromptVersionRecord)
        .values(
            role="portfolio_decision",
            version=GUIDED_SYNTHESIS_PROMPT_VERSION,
            content=content,
            content_hash=digest,
            release_channel="active",
            created_at=func.clock_timestamp(),
        )
        .on_conflict_do_nothing(index_elements=["role", "version"])
        .returning(AgentPromptVersionRecord.id)
    )
    row = await _read_guided_row(session, content, digest)
    return {
        "version": row.version,
        "content_hash": row.content_hash,
        "created_at": row.created_at.isoformat(),
        "registered": inserted is not None,
    }


async def confirm_guided_synthesis_prompt(session: AsyncSession) -> datetime:
    """Record visibility from a separate transaction after registration commits."""
    await session.execute(
        text(
            "SELECT pg_advisory_xact_lock(hashtextextended('nexus:synthesis-prompt-publish', 2020))"
        )
    )
    row = await _read_guided_row(session, *_guided_asset())
    prior = await _publication(session, row)
    if prior is not None:
        return prior.occurred_at
    now = await session.scalar(select(func.clock_timestamp()))
    if not isinstance(now, datetime) or now < row.created_at:
        raise ValueError("OPENAI_PROMPT_REGISTRATION_CLOCK_INVALID")
    await append_audit_event(
        session,
        actor_id=_REGISTRY_ACTOR,
        action=_PUBLICATION_ACTION,
        schema_version=_PUBLICATION_SCHEMA,
        payload=_publication_payload(row),
        occurred_at=now,
    )
    return now
