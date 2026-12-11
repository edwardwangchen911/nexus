"""Explicit capture-version routing for monitor evidence consumers, never a baseline rewrite."""

from datetime import datetime
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from nexus.persistence.models.data import DataSnapshot
from nexus.research.durable_sec_index_storage import SOURCE as DURABLE_SOURCE
from nexus.research.durable_sec_index_storage import read_durable_index_capture
from nexus.research.sec_disclosure_index import SecDisclosureIndex
from nexus.research.sec_exhibit_storage import ExhibitStore
from nexus.research.sec_index_storage import read_index_capture
from nexus.research.sec_listed_storage import SOURCE, read_listed_capture


async def read_monitor_index(
    session: AsyncSession,
    store: ExhibitStore,
    *,
    snapshot_id: UUID,
    as_of: datetime,
    for_frozen_baseline: bool = False,
) -> tuple[DataSnapshot, SecDisclosureIndex]:
    row = await session.get(DataSnapshot, snapshot_id)
    if row is not None and row.source == DURABLE_SOURCE:
        stored, capture = await read_durable_index_capture(
            session,
            store,
            snapshot_id=snapshot_id,
            as_of=as_of,
            require_originals_observed_by_as_of=for_frozen_baseline,
        )
        return stored, capture.index
    if row is not None and row.source == SOURCE:
        if for_frozen_baseline:
            # Listed history is not a supported input to the frozen T0 baseline.
            raise ValueError("SEC_BASELINE_INVALID")
        return await read_listed_capture(session, store, snapshot_id=snapshot_id, as_of=as_of)
    return await read_index_capture(
        session,
        store,
        snapshot_id=snapshot_id,
        as_of=as_of,
        require_originals_observed_by_as_of=for_frozen_baseline,
    )
