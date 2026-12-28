"""Normal installed plans, sealed batch and exact local original import for mixed tests."""

import argparse
from datetime import timedelta
from uuid import UUID

from integration.test_candidate_multistock_path import AT, _set_test_insert_clock
from integration.test_monitor_batches_pg import installed
from integration.test_monitor_filing_content_pg import archive
from integration.test_monitor_increment_pg import append_fresh_inputs
from nexus.monitoring.batches import scan_stock_batch
from nexus.ops.research_monitor import run
from nexus.persistence.models.data import DataSnapshot
from sqlalchemy import select


async def prepared_materials(
    database_url,
    monkeypatch,
    root,
    *,
    sec_only=False,
    independent=False,
    exhibit_text="",
    forward=False,
    monitoring_lifetime_days=None,
    scan_not_before=None,
):
    factory, settings, store, captured, pointer = await installed(
        database_url,
        monkeypatch,
        root,
        kinds=("disclosure",) if sec_only else ("price", "disclosure"),
        independent=independent,
        listed_history=forward,
        monitoring_lifetime_days=monitoring_lifetime_days,
    )
    monkeypatch.setattr(
        "nexus.monitoring.filing_archive.configured_exhibit_store", lambda session: store
    )

    async def read_evidence(key, *, uri):
        assert uri == "s3://synthetic/" + key
        return store.objects[key]

    if not independent:
        monkeypatch.setattr(store, "read_evidence", read_evidence, raising=False)
    if forward:
        from integration.test_sec_forward_origin_pg import listed
        from nexus.monitoring.disclosure_forward import establish_origin
        from nexus.persistence.models.monitoring import MonitorPlan

        factory.kw["info"] = {"sec_exhibit_store": store}
        monkeypatch.setattr(
            "nexus.monitoring.disclosure_forward.configured_exhibit_store", lambda s: store
        )
        captured["clock"][0] += timedelta(seconds=1)
        first_id = await listed(
            settings, store, factory, captured, root, "forward-first", recent_added=2
        )
        async with factory() as session, session.begin():
            prior = await session.scalar(
                select(MonitorPlan).where(MonitorPlan.kind == "disclosure")
            )
            origin = await establish_origin(
                session, plan_id=prior.id, capture_id=first_id, now=captured["clock"][0]
            )
            captured["forward_origin_id"] = origin.id
            captured["forward_origin_hash"] = origin.revision
            captured["forward_comparison_from"] = origin.available_at
            captured["forward_first_id"] = first_id
            captured["forward_prior_id"] = prior.id
    if scan_not_before is not None and captured["clock"][0] < scan_not_before:
        captured["clock"][0] = scan_not_before
        await _set_test_insert_clock(factory, scan_not_before)
    if not sec_only:
        # The parent stages advance with elapsed time. Give the mixed scan its
        # own quote without rewriting the frozen price or refreshing risk facts.
        await append_fresh_inputs(
            factory, pointer.instrument_id, captured["clock"][0], quote_only=True
        )
    async with factory() as session, session.begin():
        observed = await scan_stock_batch(
            session,
            account_id=pointer.account_id,
            instrument_id=pointer.instrument_id,
            now=captured["clock"][0],
        )
    captured["clock"][0] = max(captured["clock"][0], AT + timedelta(seconds=9))
    await _set_test_insert_clock(factory, captured["clock"][0])
    async with factory() as session:
        current = await session.scalar(
            select(DataSnapshot)
            .where(
                DataSnapshot.source
                == ("sec_disclosure_listed_index" if forward else "sec_disclosure_index")
            )
            .order_by(DataSnapshot.created_at.desc())
        )
    entries = [
        row
        for row in current.payload["index"]["entries"]
        if row["accession_number"].endswith(("000002", "000003"))
    ]
    for number, entry in enumerate(entries):
        await run(
            settings,
            argparse.Namespace(
                action="import-content",
                index_snapshot_id=current.id,
                accession=entry["accession_number"],
                archive_dir=archive(
                    root / f"original-{number}",
                    entry,
                    extra=number == 1,
                    exhibit_text=exhibit_text if number == 0 else "",
                ),
            ),
        )
    prepared = await run(
        settings, argparse.Namespace(action="prepare-batch", batch_id=UUID(observed["batch_id"]))
    )
    assert prepared["status"] == "prepared", prepared
    return (
        factory,
        settings,
        store,
        captured,
        pointer,
        UUID(observed["batch_id"]),
        UUID(prepared["snapshot_id"]),
    )
