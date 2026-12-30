"""Rebuild a frozen review export from verified immutable originals."""

import json
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from nexus.monitoring.filing_originals import OriginalArchive, _read_pairs, read_originals
from nexus.monitoring.filing_relations import OriginalRelations, _prove
from nexus.monitoring.filing_review import ERROR, observe_html_dependencies

# These revisions retain the same archive, review and approval contracts.
REVIEW_MATERIAL_SCHEMA_REVISIONS = frozenset(
    {
        "0134_sec_foundation",
        "0135_routine_budget",
        "0136_sec_adopted_content",
        "0137_linear_json_canonical",
        "0138_sec_accepted_cutoff",
        "0139_sec_audit_lookup",
        "0140_sec_observation_only",
        "0141_sol_price_authority",
        "0142_off_session_single_sol",
        "0143_frozen_sol_reserve",
        "0144_sec_probe_hold",
        "0145_bark_sec_permits",
        "0146_sec_handset_receipt",
        "0147_sec_daily_batch_partition",
        "0148_sec_object_probe_hold",
        "0149_sec_monitor_only_bark",
        "0150_sec_synthesis_timeout_hold",
        "0151_sec_filing_collection_once",
        "0152_sec_saved_bucket_index",
        "0153_routine_shared_sol_owner",
        "0154_sec_daily_filing_transport",
        "0155_sec_manual_unknown_hold",
        "0156_bark_standing_permits",
        "0157_astra_profile",
        "0158_astra_budget",
        "0159_pricing_context",
        "0160_pricing_cached_context",
        "0161_sdk_astra_output",
        "0162_sdk_astra_budget",
        "0168_formal_manifest",
        "0169_routine_successor",
    }
)


async def rebuild_material(
    db: AsyncSession, *, snapshot_id: UUID, prepared_at: datetime, schema: str
) -> tuple[dict[str, object], dict[str, tuple[bytes, bytes]]]:
    document = await read_originals(db, snapshot_id=snapshot_id, as_of=prepared_at)
    pairs = await _read_pairs(db, document=document, as_of=prepared_at)
    relations = await _prove(db, snapshot_id=snapshot_id, as_of=prepared_at)
    return build_material(
        document=document,
        snapshot_id=snapshot_id,
        pairs=pairs,
        relations=relations,
        prepared_at=prepared_at,
        schema=schema,
    ), pairs


def build_material(
    *,
    document: OriginalArchive,
    snapshot_id: UUID,
    pairs: dict[str, tuple[bytes, bytes]],
    relations: OriginalRelations,
    prepared_at: datetime,
    schema: str,
) -> dict[str, object]:
    descriptions = []
    html = {}
    for name, (raw, receipt) in pairs.items():
        if Path(name).name != name or name in {"material.json", "complete.json"}:
            raise ValueError(ERROR)
        proof = json.loads(receipt)
        descriptions.append(
            {
                "filename": name,
                "sha256": sha256(raw).hexdigest(),
                "bytes": len(raw),
                "receipt_sha256": sha256(receipt).hexdigest(),
                "source_url": proof["source_url"],
                "received_at": proof["received_at"],
            }
        )
        if any(
            d["filename"] == name and d["document_type"] != "GRAPHIC" for d in document.declarations
        ):
            html[name] = observe_html_dependencies(raw)
    material = {
        "schema_version": "sec_content_review_material_v1",
        "original_snapshot_id": str(snapshot_id),
        "original_hash": relations.original_hash,
        "source_schema": document.schema_version,
        "prepared_at": prepared_at.isoformat(),
        "database_schema": schema,
        "entry": document.entry.model_dump(mode="json"),
        "issuer_cik": document.issuer_cik,
        "originals": descriptions,
        "original_declarations": document.declarations,
        "derived_relations": relations.model_dump(mode="json"),
        "html_dependency_observations": html,
        "authority_status": "unverified",
        "reviewer_status": "not_designated",
        "research_qualified": False,
        "nontext_content_status": "uninterpreted",
    }
    return material
