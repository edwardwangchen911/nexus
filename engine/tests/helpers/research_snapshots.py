"""Synthetic filing authority shared by research snapshot path tests."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID

import pytest
from nexus.persistence.models.market import Instrument, InstrumentAlias
from nexus.persistence.models.research import Filing, ResearchEvidenceRef

NOW = datetime(2026, 9, 2, 4, tzinfo=UTC)
INSTRUMENT = UUID("0198d500-1000-7000-8000-000000002001")


@pytest.fixture(autouse=True)
def synthetic_context_model(monkeypatch: pytest.MonkeyPatch):
    # These storage/admission tests never call a model. Keep their synthetic
    # configuration independent of expiring official production price evidence.
    from nexus.ops import openai_local

    configured = dict(openai_local._CONFIG)
    configured.update(
        model_id="synthetic-research-context-model",
        version="synthetic-research-context-v1",
        pricing_available_at="2026-09-01T00:00:00+00:00",
        pricing_expires_at=(datetime.now(UTC) + timedelta(days=365)).isoformat(),
    )
    monkeypatch.setattr(openai_local, "_CONFIG", configured)


async def seed_filing(
    session,
    *,
    source="sec",
    accepted_at=NOW,
    created_at=NOW,
    instrument_id=INSTRUMENT,
    seed_instrument=True,
    provider_object_id="filing:test",
    accession_number="0000000001-26-000001",
):
    if seed_instrument:
        session.add(
            Instrument(
                id=instrument_id,
                asset_type="equity",
                exchange="XNAS",
                currency="USD",
                tick_size=Decimal("0.01"),
                risk_bucket="us_equity",
            )
        )
        await session.flush()
        session.add(
            InstrumentAlias(
                instrument_id=instrument_id,
                symbol="TEST",
                alias_type="ticker",
                valid_from=NOW.date(),
                valid_to=None,
            )
        )
    evidence = ResearchEvidenceRef(
        source=source,
        provider_object_id=provider_object_id,
        revision="test-v1",
        available_at=NOW,
        created_at=created_at,
        content_hash="a" * 64,
        location="memory://sha256/" + "a" * 64,
        byte_length=10,
    )
    session.add(evidence)
    await session.flush()
    session.add(
        Filing(
            instrument_id=instrument_id,
            evidence_ref_id=evidence.id,
            source=source,
            provider_object_id=evidence.provider_object_id,
            revision=evidence.revision,
            accession_number=accession_number,
            form="10-Q",
            filed_at=NOW,
            accepted_at=accepted_at,
            created_at=created_at,
        )
    )
    await session.flush()
    return evidence
