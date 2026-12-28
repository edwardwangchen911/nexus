"""Serialization of completed, display-only checks. Never deserialize executable objects."""

from typing import Annotated
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from nexus.workbench.evidence_read_scope import ObjectManifest, _Object
from nexus.workbench.history_delta import CandidateBinding, _Witness
from nexus.workbench.history_versions import Versions

_Digest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]


class _Record(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True, hide_input_in_errors=True)
    account: UUID
    settings: _Digest
    at: AwareDatetime
    fingerprint: _Digest
    clock: AwareDatetime
    xid: int
    next_read: AwareDatetime | None
    next_clock: AwareDatetime | None
    shared: _Digest
    events: dict[UUID, _Digest] = Field(max_length=4096)
    members: dict[UUID, frozenset[UUID]] = Field(max_length=512)
    owners: dict[UUID, UUID] = Field(max_length=4096)
    objects: tuple[_Object, ...] = Field(max_length=512)
    released: frozenset[UUID] = Field(max_length=512)
    manual: frozenset[UUID] = Field(max_length=512)
    bindings: frozenset[CandidateBinding] = Field(max_length=15)


def encode(witness: _Witness) -> bytes:
    v = witness.versions
    return (
        _Record(
            account=witness.account,
            settings=witness.settings.hex(),
            at=witness.at,
            fingerprint=v.fingerprint.hex(),
            clock=v.clock,
            xid=v.xid,
            next_read=v.next_read,
            next_clock=v.next_clock,
            shared=v.shared.hex(),
            events=v.events,
            owners=witness.owners,
            members=witness.members,
            objects=tuple(witness.objects),
            released=witness.released,
            manual=witness.manual,
            bindings=witness.bindings,
        )
        .model_dump_json()
        .encode()
    )


def decode(body: bytes) -> _Witness:
    row = _Record.model_validate_json(body)
    if not (row.released or row.manual) or not set(row.owners.values()) <= row.released:
        raise ValueError("WORKBENCH_HISTORY_CHECKPOINT")
    v = Versions(
        bytes.fromhex(row.fingerprint),
        row.clock,
        row.xid,
        row.next_read,
        row.next_clock,
        bytes.fromhex(row.shared),
        row.events,
    )
    # A full read rebuilds manual evidence. Neither the original review time
    # for incremental mode nor any eligibility can come from disk.
    return _Witness(
        row.account,
        bytes.fromhex(row.settings),
        row.at,
        v,
        ObjectManifest(row.objects),
        row.released,
        row.manual,
        row.bindings,
        frozenset(),
        row.owners,
        row.members,
    )
