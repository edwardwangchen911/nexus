"""Bounded primary-key lookahead for the workbench's cold historical proof.

Payloads suggest keys only. Missing or malformed keys, and oversized batches,
leave the ordinary evidence readers in charge. No qualification is reused.
"""

from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.agents.paper_context import current_daily_sec_parses
from nexus.persistence.models.agents import AgentResearchRunRecord
from nexus.persistence.models.data import DataSnapshot
from nexus.persistence.models.research import ResearchEvidenceRef
from nexus.research.artifact_read_scope import prefetch_registrations, read_archive_registrations
from nexus.workbench.history_evidence_rows import TRENDS, Hints


def _field(payload: object, *keys: str) -> object:
    for key in keys:
        if not isinstance(payload, dict):
            return None
        payload = payload.get(key)
    return payload


def _id(value: object) -> UUID | None:
    if isinstance(value, str) and len(value) == 36:
        try:
            return UUID(value)
        except ValueError:
            pass
    return None


async def prefetch_history(
    session: AsyncSession, runs: list[AgentResearchRunRecord], *, lookups: Hints | None = None
) -> set[tuple[UUID, ...]] | None:
    owner = current_daily_sec_parses(session)
    if owner is None or not 2 <= len(runs) <= 200:
        return None
    snapshots = list(
        await session.scalars(
            select(DataSnapshot).where(DataSnapshot.id.in_({r.data_snapshot_id for r in runs}))
        )
    )
    manifests = set()
    refs = set()
    hints = set()
    for r in runs:
        if not isinstance(r.evidence_manifest, list) or len(r.evidence_manifest) > 100:
            return None
        manifest = []
        for item in r.evidence_manifest:
            if key := _id(_field(item, "id")):
                refs.add(key)
                manifest.append(key)
                if lookups is not None:
                    lookups.pair(_field(item, "source"), key, r.instrument_id, r.decision_time)
            if len(refs) > 1024:
                return None
        if manifest and len(set(manifest)) == len(r.evidence_manifest):
            manifests.add(tuple(manifest))
    for s in snapshots:
        for context in ("agent_paper_context", "independent_monitor_context", "monitor_context"):
            if key := _id(
                _field(s.payload, context, "disclosure_monitoring", "baseline", "snapshot_id")
            ):
                hints.add(key)
        if key := _id(_field(s.payload, "independent_monitor_context", "source_snapshot_id")):
            hints.add(key)
    digests = set()
    if refs and current_daily_sec_parses(session) is owner:
        # This join supplies only hints. The evidence readers select full pairs
        # again with their own identity and cutoff predicates. Keep the separate
        # primary-key loads complete for the readers that use Session.get().
        objects = await session.execute(
            select(
                DataSnapshot.payload, ResearchEvidenceRef.source, ResearchEvidenceRef.content_hash
            )
            .join(
                ResearchEvidenceRef,
                (ResearchEvidenceRef.source == DataSnapshot.source)
                & (ResearchEvidenceRef.provider_object_id == DataSnapshot.provider_object_id)
                & (ResearchEvidenceRef.revision == DataSnapshot.revision),
            )
            .where(
                ResearchEvidenceRef.id.in_(refs),
                ResearchEvidenceRef.source.in_(
                    ("research_current_identity", "alpaca_current_trends")
                ),
            )
        )
        for payload, source, content_hash in objects:
            digests.add(content_hash)
            if lookups is not None and source == TRENDS:
                lookups.alias(payload)
            if key := _id(_field(payload, "identity_snapshot_id")):
                hints.add(key)
            for field in ("identity_artifacts", "source_artifacts", "originals"):
                rows = _field(payload, field)
                if isinstance(rows, list) and len(rows) <= 32:
                    for row in rows:
                        digest = _field(row, "content_hash" if field == "originals" else "sha256")
                        if isinstance(digest, str) and len(digest) == 64:
                            digests.add(digest)
    if 1 < len(hints) <= 256 and current_daily_sec_parses(session) is owner:
        linked = await session.scalars(select(DataSnapshot).where(DataSnapshot.id.in_(hints)))
        originals = {}
        for s in linked:
            rows = _field(s.payload, "originals")
            if isinstance(rows, list) and len(rows) <= 32:
                for row in rows:
                    ident = _id(_field(row, "artifact_id"))
                    digest = _field(row, "sha256")
                    if ident and isinstance(digest, str) and len(digest) == 64:
                        originals[ident] = digest
        if 1 < len(originals) <= 256 and current_daily_sec_parses(session) is owner:
            await read_archive_registrations(session, originals.items())
    if current_daily_sec_parses(session) is owner:
        await prefetch_registrations(session, digests)
        return manifests
    return None
