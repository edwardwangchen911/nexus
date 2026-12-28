from datetime import UTC, datetime
from hashlib import sha256
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from nexus.market import current_listing_revision as listing
from nexus.paper import recovery_history_inputs
from nexus.research import artifact_read_scope


@pytest.mark.asyncio
async def test_each_listing_read_recomputes_both_fingerprints_once(monkeypatch):
    now = datetime.now(UTC)
    instrument = listing.Instrument(id=uuid4(), exchange="NASDAQ")
    alias = listing.InstrumentAlias(id=uuid4(), valid_from=now.date(), symbol="TEST")
    identity = SimpleNamespace(symbol=alias.symbol)
    inputs = SimpleNamespace(identity=identity, sec_url="source", revision="revision")
    left, right = listing._fingerprint(instrument), listing._fingerprint(alias)
    proof = SimpleNamespace(
        checked_at=now,
        effective_at=now,
        identity=identity,
        sec_url=inputs.sec_url,
        artifacts=[SimpleNamespace(sha256="test")] * 4,
        instrument_id=instrument.id,
        alias_id=alias.id,
        alias_valid_from=alias.valid_from,
        definition_instrument_id=uuid4(),
        original_exchange=instrument.exchange,
        instrument_fingerprint=left,
        alias_fingerprint=right,
    )
    snapshot = SimpleNamespace(
        source=listing.SOURCE,
        schema_version=listing.SCHEMA,
        observed_at=now,
        received_at=now,
        available_at=now,
        created_at=now,
        payload=proof,
        provider_object_id="identity:TEST",
        revision=sha256(f"{listing.SCHEMA}:revision:{left}:{right}".encode()).hexdigest(),
    )
    db = SimpleNamespace(scalar=AsyncMock(return_value=now))
    monkeypatch.setattr(
        recovery_history_inputs, "identity_snapshot", AsyncMock(return_value=snapshot)
    )
    monkeypatch.setattr(listing.CurrentListingRevision, "model_validate", lambda value: value)
    monkeypatch.setattr(artifact_read_scope, "prefetch_registrations", AsyncMock())
    monkeypatch.setattr(listing, "read_artifact", AsyncMock(return_value=proof.artifacts[0]))
    monkeypatch.setattr(listing, "_binding", lambda row: row)
    monkeypatch.setattr(listing, "_read_artifact", AsyncMock(return_value=b"identity"))
    monkeypatch.setattr(listing, "validate_identity_originals", lambda **kwargs: inputs)
    monkeypatch.setattr(listing, "_base_identity", AsyncMock(return_value=(instrument, alias)))
    member = SimpleNamespace(instrument_id=proof.definition_instrument_id)
    monkeypatch.setattr(listing, "member_for", lambda symbol: member)
    fingerprint = Mock(wraps=listing._fingerprint)
    monkeypatch.setattr(listing, "_fingerprint", fingerprint)
    key = uuid4()
    assert await listing.read_listing_revision(db, None, snapshot_id=key) is proof
    assert fingerprint.call_count == 2
    alias.valid_to = now.date()
    with pytest.raises(ValueError, match="CURRENT_LISTING_READBACK_INVALID"):
        await listing.read_listing_revision(db, None, snapshot_id=key)
    assert fingerprint.call_count == 4
