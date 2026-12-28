from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.paper import manual_request as history
from nexus.persistence.models.runtime import Job, JobLease
from sqlalchemy import inspect
from sqlalchemy.orm import Session, make_transient_to_detached


def _bound(session, row):
    # Exercise the runtime's existing page fingerprint on fully loaded,
    # persistent rows. No engine or database connection is attached.
    for column in inspect(row).mapper.column_attrs:
        if column.key not in vars(row):
            setattr(row, column.key, None)
    make_transient_to_detached(row)
    session.add(row)
    return row


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "drift",
    [
        None,
        "lease",
        "job",
        "earlier_page_event",
        "same_job_payload",
        "stage_route",
        "stage_only_payload",
        "transaction",
        "dirty",
        "duplicate_snapshot",
    ],
)
async def test_publication_rechecks_all_captured_cycle_inputs(monkeypatch, drift):
    account, first, second, run = (uuid4() for _ in range(4))
    owner = Session()
    job = _bound(owner, Job(id=uuid4(), payload={"run_id": str(run)}, status="succeeded"))
    stage_job = _bound(owner, Job(id=uuid4(), payload={"run_id": str(run)}))
    source_facts = {first: [{"research_run_ids": [str(run)]}], second: [{}]}
    rows = {
        first: history._TerminalCycleRuns(
            {run}, [], [], [job], [], [(job, True), (stage_job, False)]
        ),
        second: history._TerminalCycleRuns(set(), [], [], [], [], []),
    }
    now = datetime(2026, 12, 10, tzinfo=UTC)
    source = [
        (first, "completed", source_facts[first][0]),
        (second, "failed", source_facts[second][0]),
    ]
    transaction = object()
    session = SimpleNamespace(
        scalar=AsyncMock(return_value="read committed"),
        execute=AsyncMock(return_value=source),
        sync_session=SimpleNamespace(get_transaction=lambda: transaction),
        in_nested_transaction=lambda: False,
        new=(),
        dirty=(),
        deleted=(),
    )
    observed = history.RecoveryHistoryReadback(session)
    observed.remember(now, {first: "completed"}, source_facts, {first: rows[first]})
    observed.remember(now, {second: "failed"}, source_facts, {second: rows[second]})
    if drift == "lease":
        lease = _bound(owner, JobLease(id=uuid4(), job_id=job.id, expires_at=now))
        rows[first] = history._TerminalCycleRuns(
            {run}, [], [], [job], [lease], rows[first].stage_jobs
        )
    elif drift == "job":
        other = _bound(owner, Job(id=uuid4(), payload={"run_id": str(run)}))
        rows[first] = history._TerminalCycleRuns(
            {run}, [], [], [job], [], [(job, True), (stage_job, False), (other, False)]
        )
    elif drift == "stage_only_payload":
        stage_job.payload["unexpected"] = str(uuid4())
    elif drift == "stage_route":
        rows[first] = history._TerminalCycleRuns(
            {run}, [], [], [job], [], [(job, False), (stage_job, False)]
        )
    elif drift == "earlier_page_event":
        source[0] = (first, "completed", {"research_run_ids": [str(uuid4())]})
    elif drift in {"same_job_payload", "duplicate_snapshot"}:
        job.payload["unexpected"] = str(uuid4())
        if drift == "duplicate_snapshot":
            with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
                observed.remember(now, {first: "completed"}, source_facts, {first: rows[first]})
    elif drift == "transaction":
        transaction = object()
    elif drift == "dirty":
        session.dirty = (job,)

    reload_rows = AsyncMock(return_value=rows)
    monkeypatch.setattr(history, "_load_terminal_cycle_runs", reload_rows)
    if drift is not None:
        with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
            await observed.verify(session, account_id=account)
    else:
        await observed.verify(session, account_id=account)
        assert reload_rows.await_args.kwargs == {"refresh": True}
        assert set(reload_rows.await_args.args[1]) == {first, second}


@pytest.mark.asyncio
async def test_unknown_final_read_propagates_before_publication(monkeypatch):
    cycle = uuid4()
    now = datetime(2026, 12, 10, tzinfo=UTC)
    transaction = object()
    session = SimpleNamespace(
        scalar=AsyncMock(return_value="read committed"),
        execute=AsyncMock(side_effect=TimeoutError),
        sync_session=SimpleNamespace(get_transaction=lambda: transaction),
        in_nested_transaction=lambda: False,
        new=(),
        dirty=(),
        deleted=(),
    )
    observed = history.RecoveryHistoryReadback(session)
    observed.remember(
        now,
        {cycle: "completed"},
        {cycle: [{}]},
        {cycle: history._TerminalCycleRuns(set(), [], [], [], [], [])},
    )
    reload_rows = AsyncMock()
    monkeypatch.setattr(history, "_load_terminal_cycle_runs", reload_rows)
    with pytest.raises(TimeoutError):
        await observed.verify(session, account_id=uuid4())
    reload_rows.assert_not_awaited()
