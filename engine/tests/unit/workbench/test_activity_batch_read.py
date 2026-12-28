"""Batch raw inputs only inside the workbench's verified snapshot."""

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.workbench import activity_read as read
from sqlalchemy.exc import MultipleResultsFound, NoResultFound
from sqlalchemy.ext.asyncio import AsyncSession

NOW = datetime(2026, 12, 10, 17, tzinfo=UTC)


@pytest.fixture
def projection(monkeypatch):
    rows = [
        SimpleNamespace(
            id=uuid4(), decision_time=NOW - timedelta(minutes=n), decision_session=NOW.date()
        )
        for n in range(3)
    ]
    state = SimpleNamespace(
        account=uuid4(),
        rows=rows,
        latest=None,
        scan_limits=[],
        seal_batches=[],
        statuses={row.id: "completed" for row in rows},
        busy=set(),
        future=set(),
        facts={row.id: [{}, {"research_run_ids": [str(uuid4())]}] for row in rows},
        inputs={row.id: SimpleNamespace(research=()) for row in rows},
        requests=[],
        single_future=[],
        batch_future=[],
        checked=[],
    )

    async def detail(key):
        return SimpleNamespace(
            cycle=SimpleNamespace(status=state.statuses[key], result_code=None, decision=object())
        )

    async def load(session, keys, facts, now):
        assert now == NOW
        assert all(facts[key] == state.facts[key] for key in keys)
        return {key: state.inputs[key] for key in keys}

    async def check(session, *, cycle_id, now, allow_accepted_synthesis, read_only, **kwargs):
        assert now == NOW and allow_accepted_synthesis and read_only
        state.checked.append((cycle_id, kwargs.get("_terminal_runs")))
        if cycle_id in state.busy:
            raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")

    async def scalar(query):
        if str(query) == "SHOW transaction_isolation":
            return "repeatable read"
        if str(query) == "SHOW transaction_read_only":
            return "on"
        expr = query.column_descriptions[0]["expr"]
        if expr is read.AgentPaperCycleRecord:
            return state.latest or (rows[0] if rows else None)
        if expr is read.ManualPaperRequest:
            return state.requests[-1] if state.requests else None
        if str(query).startswith("SELECT EXISTS"):
            state.single_future.append(query)
            return bool(state.future.intersection(query.compile().params.values()))
        return 0

    async def scalars(query):
        expr = query.column_descriptions[0]["expr"]
        if expr is read.ManualPaperRequest:
            return state.requests[:-1]
        if expr is read.AgentPaperCycleRecord:
            limit = query._limit_clause.value
            assert [str(x) for x in query._order_by_clauses] == [
                str(read.AgentPaperCycleRecord.decision_time.desc()),
                str(read.AgentPaperCycleRecord.id.desc()),
            ]
            state.scan_limits.append(limit)
            return rows[:limit]
        assert expr is read.ManualPaperRequestEvent.request_id
        state.batch_future.append(query)
        return state.future

    async def execute(query):
        from nexus.persistence.models.runtime import AuditEvent

        if query.column_descriptions[0]["expr"] is read.AgentPaperCycleRecord:
            # The mock renders its own detail. Exercise the ordinary display fallback.
            return SimpleNamespace(all=lambda: [])
        if query.column_descriptions[1]["expr"] is AuditEvent:
            state.seal_batches.append(query)
            return SimpleNamespace(all=lambda: [])
        assert query.column_descriptions[1]["expr"] is read.AgentPaperCycleEventRecord.fact_ids
        keys = next(iter(query.compile().params.values()))
        assert set(keys) == {key for key, status in state.statuses.items() if status != "active"}
        return [(key, fact) for key in keys for fact in state.facts[key]]

    async def run(*, enabled=True, child=False):
        async with AsyncSession() as session, session.begin():
            monkeypatch.setattr(session, "scalar", scalar)
            monkeypatch.setattr(session, "scalars", scalars)
            monkeypatch.setattr(session, "execute", execute)
            async with read.verified_paper_context_scope(session, reuse_daily_sec_parses=enabled):
                work = read._scope(
                    session,
                    state.paper,
                    state.account,
                    "research_and_paper",
                    NOW,
                    NOW.date(),
                    read.HistoryRead(),
                )
                return await asyncio.create_task(work) if child else await work

    state.paper = SimpleNamespace(agent_cycle_detail=AsyncMock(side_effect=detail))
    state.load = AsyncMock(side_effect=load)
    state.run = run
    monkeypatch.setattr(read, "_load_terminal_cycle_runs", state.load)
    monkeypatch.setattr(read, "_require_cycle_jobs_settled", check)
    monkeypatch.setattr(read, "cycle_candidates", AsyncMock(return_value=()))
    return state


@pytest.fixture
def sdk_cycle(projection, monkeypatch):
    from nexus.paper import sdk_crossday

    p = projection
    for row in p.rows:
        row.decision_time -= timedelta(days=1)
        row.decision_session = row.decision_time.date()
    p.target = p.rows[0].id
    p.statuses[p.target] = "unavailable"
    p.busy.add(p.target)
    run = SimpleNamespace(id=uuid4(), status="failed", settled_cost_usd=None)
    p.inputs[p.target] = read._TerminalCycleRuns({run.id}, [run], [], [], [], None)

    async def detail(key):
        return SimpleNamespace(
            cycle=SimpleNamespace(
                cycle_id=key,
                status=p.statuses[key],
                result_code="RESEARCH_OUTPUT_NOT_ACTIONABLE" if key == p.target else None,
                decision=None,
                execution_locked=True,
            )
        )

    p.paper.agent_cycle_detail.side_effect = detail
    p.proof = AsyncMock(return_value=p.target)
    monkeypatch.setattr(sdk_crossday, "display_disposed_cycle", p.proof, raising=False)
    return p


@pytest.mark.asyncio
async def test_sdk_release_is_display_only_and_rechecked_without_history_cache(
    sdk_cycle, monkeypatch
):
    p = sdk_cycle
    history = AsyncMock(return_value=None)
    monkeypatch.setattr(read.HistoryRead, "open", history)
    result = await p.run()
    assert result.cycle_id == p.target and result.href == f"/decisions/{p.target}"
    assert (result.selection, result.status, result.occupancy) == (
        "historical",
        "unavailable",
        "released",
    )
    assert result.historical and result.portfolio_status == "unavailable"
    assert result.trigger == "scheduled"
    assert p.inputs[p.target].research[0].settled_cost_usd is None
    assert p.proof.await_args.kwargs == {"account": p.account, "read_at": NOW}
    assert [key for key, _ in p.checked] == [row.id for row in p.rows[1:]]
    history.assert_not_awaited()
    p.proof.side_effect = ValueError("LATE_CONFLICT")
    with pytest.raises(ValueError, match="LATE_CONFLICT"):
        await p.run()
    assert p.proof.await_count == 2


@pytest.mark.asyncio
async def test_sdk_release_never_hides_another_pending_cycle(sdk_cycle):
    p = sdk_cycle
    other = p.rows[1].id
    p.busy.add(other)
    result = await p.run()
    assert result.cycle_id == other
    assert result.selection == "historical_unresolved" and result.occupancy == "unresolved"


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["missing_or_future", "other", "unverified_scope"])
async def test_no_matching_visible_sdk_release_keeps_the_old_occupancy(sdk_cycle, reason):
    p = sdk_cycle
    if reason == "missing_or_future":
        p.proof.return_value = None
    elif reason == "other":
        p.proof.return_value = uuid4()
    result = await p.run(enabled=reason != "unverified_scope")
    assert p.proof.await_count == int(reason != "unverified_scope")
    assert result.cycle_id == p.target and result.status == "unavailable"
    assert result.selection == "historical_unresolved" and result.occupancy == "unresolved"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "conflict", ["wrong_cycle_state", "live_lease", KeyError, NoResultFound, MultipleResultsFound]
)
async def test_unverified_sdk_release_is_not_a_positive_disposition(sdk_cycle, conflict):
    p = sdk_cycle
    if conflict == "wrong_cycle_state":
        p.proof.return_value = p.rows[1].id
    elif conflict == "live_lease":
        p.inputs[p.target].live_leases.append(object())
    else:
        p.proof.side_effect = conflict()
    with pytest.raises(ValueError, match="WORKBENCH_ACTIVITY_UNVERIFIED"):
        await p.run()


@pytest.mark.asyncio
@pytest.mark.parametrize("enabled,child", [(True, False), (False, False), (True, True)])
async def test_only_current_task_batches_and_reuses_scheduled_display(projection, enabled, child):
    p = projection
    first, busy, last = p.rows
    p.statuses.update({busy.id: "failed", last.id: "unavailable"})
    p.busy.add(busy.id)
    result = await p.run(enabled=enabled, child=child)
    assert (result.cycle_id, result.status, result.occupancy) == (busy.id, "failed", "unresolved")
    assert result.portfolio_status == "recorded"
    batched = enabled and not child
    assert p.load.await_count == int(batched)
    assert p.checked == [(row.id, p.inputs[row.id] if batched else None) for row in p.rows]
    assert p.paper.agent_cycle_detail.await_count == (3 if batched else 4)
    if batched:
        p.busy.clear()
        assert (await p.run()).cycle_id == first.id
        assert p.load.await_count == 2 and len(p.checked) == 6


@pytest.mark.asyncio
async def test_bad_fact_falls_back_only_for_its_cycle_and_active_is_never_closed(projection):
    p = projection
    active, bad, valid = p.rows
    p.statuses[active.id] = "active"
    p.facts[bad.id] = [{"research_run_ids": ["bad"]}]
    p.busy.add(bad.id)
    result = await p.run()
    assert result.selection == "ambiguous" and result.occupancy == "unverified"
    assert p.load.await_args.args[1] == [valid.id]
    assert p.checked == [(bad.id, None), (valid.id, p.inputs[valid.id])]


@pytest.mark.asyncio
async def test_scope_loss_discards_remaining_inputs_and_selected_display(projection, monkeypatch):
    p = projection
    first, second, third = p.rows
    check = read._require_cycle_jobs_settled

    async def change_store(session, **kwargs):
        await check(session, **kwargs)
        session.info["sec_exhibit_store"] = object()

    monkeypatch.setattr(read, "_require_cycle_jobs_settled", change_store)
    assert (await p.run()).cycle_id == first.id
    assert p.checked == [(first.id, p.inputs[first.id]), (second.id, None), (third.id, None)]
    assert p.paper.agent_cycle_detail.await_count == 6


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [asyncio.CancelledError(), ValueError("INVALID_BINDING")])
async def test_unexpected_validation_failures_never_become_busy(projection, monkeypatch, error):
    monkeypatch.setattr(read, "_require_cycle_jobs_settled", AsyncMock(side_effect=error))
    with pytest.raises(type(error)) as raised:
        await projection.run()
    assert raised.value is error


@pytest.mark.asyncio
@pytest.mark.parametrize("enabled", [True, False])
async def test_future_event_in_latest_manual_request_still_blocks(projection, monkeypatch, enabled):
    p = projection
    p.requests = [
        SimpleNamespace(id=uuid4(), contract_version=2, requested_at=NOW) for _ in range(2)
    ]
    p.future.add(p.requests[-1].id)
    view = SimpleNamespace(status="completed", cycle_id=None, research=None)
    manual = AsyncMock(return_value=view)
    monkeypatch.setattr(read, "read_manual_request", manual)
    with pytest.raises(ValueError, match="WORKBENCH_ACTIVITY_UNVERIFIED"):
        await p.run(enabled=enabled)
    assert manual.await_count == 2
    assert len(p.single_future) == (0 if enabled else 2)
    assert len(p.batch_future) == int(enabled)
    if enabled:
        query = p.batch_future[0]
        assert [row.id for row in p.requests] in query.compile().params.values()
        assert "occurred_at >" in str(query) and "created_at >" in str(query)


@pytest.mark.asyncio
async def test_single_scheduled_cycle_does_not_preload_or_hide_missing_detail(projection):
    p = projection
    del p.rows[1:]
    assert (await p.run()).cycle_id == p.rows[0].id
    p.load.assert_not_awaited()
    assert p.checked == [(p.rows[0].id, None)]
    p.paper.agent_cycle_detail.side_effect = None
    p.paper.agent_cycle_detail.return_value = None
    with pytest.raises(ValueError, match="WORKBENCH_ACTIVITY_UNVERIFIED"):
        await p.run()


def scheduled(p, count, *, unknown, kind="research", separate_latest=False):
    p.rows.clear()
    p.statuses.clear()
    for index in range(count + int(separate_latest)):
        row = SimpleNamespace(
            id=uuid4(), decision_time=NOW - timedelta(minutes=index), decision_session=NOW.date()
        )
        if separate_latest and index == 0:
            p.latest = row
        else:
            p.rows.append(row)
        missing = index >= count + int(separate_latest) - unknown
        run = SimpleNamespace(id=uuid4(), settled_cost_usd=None if missing else 0)
        p.statuses[row.id] = "failed"
        p.inputs[row.id] = SimpleNamespace(
            research=(run,) if kind == "research" else (),
            synthesis=(run,) if kind == "synthesis" else (),
        )
        p.facts[row.id] = [{"research_run_ids": [str(run.id)] if kind == "research" else []}]


def assert_limit(result):
    assert result.selection == "unavailable" and result.occupancy == "unverified"
    assert result.reason_code == "WORKBENCH_ACTIVITY_LIMIT"
    assert result.portfolio_status == "unavailable"
    assert result.cycle_id is result.request_id is result.href is None


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["research", "synthesis"])
@pytest.mark.parametrize("count,unknown,separate", [(21, 1, True), (40, 20, False), (40, 40, True)])
async def test_disposed_overflow_keeps_latest_and_checks_every_cycle_once(
    projection, kind, count, unknown, separate
):
    p = projection
    scheduled(p, count, unknown=unknown, kind=kind, separate_latest=separate)
    result = await p.run()
    assert result.selection == "today" and result.occupancy == "not_indicated"
    assert result.cycle_id == (p.latest or p.rows[0]).id
    assert p.scan_limits == [41]
    expected = [*p.rows, p.latest] if separate else p.rows
    assert p.checked == [(row.id, p.inputs[row.id]) for row in expected]
    assert p.paper.agent_cycle_detail.await_count == count + int(separate)
    assert len(p.seal_batches) == int(kind == "research" and unknown > 1)


@pytest.mark.asyncio
@pytest.mark.parametrize("count,unknown", [(21, 0), (40, 19), (41, 41)])
async def test_disposition_capacity_and_raw_sentinel_are_both_bounded(projection, count, unknown):
    p = projection
    scheduled(p, count, unknown=unknown)
    assert_limit(await p.run())
    assert p.scan_limits == [41]
    assert not p.checked
    if count == 41:
        p.paper.agent_cycle_detail.assert_not_awaited()
        p.load.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["research", "synthesis"])
async def test_any_denied_disposition_blocks_overflow_even_when_others_would_fit(projection, kind):
    p = projection
    scheduled(p, 21, unknown=21, kind=kind)
    p.busy.add(p.rows[-1].id)
    assert_limit(await p.run())
    assert len(p.checked) == 21


@pytest.mark.asyncio
async def test_expansion_keeps_the_oldest_unresolved_candidate_and_today_count(projection):
    p = projection
    scheduled(p, 40, unknown=39)
    p.statuses[p.rows[0].id] = "active"
    p.rows[0].decision_time -= timedelta(days=2)
    p.rows[0].decision_session = p.rows[0].decision_time.date()
    p.rows.append(p.rows.pop(0))
    result = await p.run()
    assert result.selection == "historical_unresolved" and result.occupancy == "unresolved"
    assert result.cycle_id == p.rows[-1].id and len(p.checked) == 39
    assert result.today_started == 0


@pytest.mark.asyncio
async def test_twenty_candidates_keep_original_unresolved_selection(projection):
    p = projection
    scheduled(p, 20, unknown=20)
    p.busy.add(p.rows[-1].id)
    result = await p.run()
    assert result.selection == "active" and result.occupancy == "unresolved"
    assert result.cycle_id == p.rows[-1].id and len(p.checked) == 20


@pytest.mark.asyncio
async def test_one_closed_disposition_can_leave_twenty_genuinely_active(projection):
    p = projection
    scheduled(p, 21, unknown=1)
    for row in p.rows[:-1]:
        p.statuses[row.id] = "active"
    result = await p.run()
    assert result.selection == "ambiguous" and result.occupancy == "unverified"
    assert p.checked == [(p.rows[-1].id, p.inputs[p.rows[-1].id])]


@pytest.mark.asyncio
@pytest.mark.parametrize("enabled,child", [(False, False), (True, True)])
async def test_untrusted_scope_keeps_original_sentinel(projection, enabled, child):
    p = projection
    scheduled(p, 21, unknown=21)
    assert_limit(await p.run(enabled=enabled, child=child))
    assert p.scan_limits == [21]
    p.paper.agent_cycle_detail.assert_not_awaited()


@pytest.mark.asyncio
async def test_overflow_fails_on_missing_group_or_loss_of_last_proof_scope(projection, monkeypatch):
    p = projection
    scheduled(p, 21, unknown=21)
    p.facts[p.rows[-1].id] = [{"research_run_ids": ["invalid"]}]
    assert_limit(await p.run())
    assert not p.checked
    scheduled(p, 21, unknown=21)
    check = read._require_cycle_jobs_settled

    async def lose_store(session, **kwargs):
        await check(session, **kwargs)
        if kwargs["cycle_id"] == p.rows[-1].id:
            session.info["sec_exhibit_store"] = object()

    monkeypatch.setattr(read, "_require_cycle_jobs_settled", lose_store)
    assert_limit(await p.run())
    assert len(p.checked) == 21


@pytest.mark.asyncio
async def test_pending_manual_limit_is_never_expanded(projection):
    p = projection
    p.requests = [SimpleNamespace(id=uuid4()) for _ in range(22)]
    assert_limit(await p.run())
    assert not p.scan_limits and not p.checked


@pytest.mark.asyncio
async def test_disposed_overflow_preserves_tie_breaking_and_ambiguity(projection):
    p = projection
    scheduled(p, 21, unknown=21)
    for row in p.rows:
        row.decision_time = NOW
    result = await p.run()
    assert result.cycle_id == max(row.id for row in p.rows)
    for row in p.rows[-2:]:
        p.statuses[row.id] = "active"
    result = await p.run()
    assert result.selection == "ambiguous" and result.occupancy == "unverified"


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["research", "synthesis"])
async def test_only_released_historical_members_skip_proof_expansion(projection, monkeypatch, kind):
    p = projection
    scheduled(p, 4, unknown=4, kind=kind)
    today, lease, released, pending = p.rows
    for row in p.rows:
        if row is not today:
            row.decision_time -= timedelta(days=2)
            row.decision_session = row.decision_time.date()
        inputs = p.inputs[row.id]
        p.inputs[row.id] = read._TerminalCycleRuns(
            {run.id for run in inputs.research},
            inputs.research,
            inputs.synthesis,
            (),
            [object()] if row is lease else [],
            None,
        )
    p.busy.add(pending.id)
    delta = SimpleNamespace(
        released={today.id, lease.id, released.id}, active=lambda _: True, partial=False
    )
    for group in p.inputs.values():
        for run in group.research:
            run.status = "failed"
            run.actor_id = "fixture"
    monkeypatch.setattr(read.HistoryRead, "open", AsyncMock(return_value=delta))
    result = await p.run()
    assert result.occupancy == "unresolved" and result.cycle_id == pending.id
    assert [key for key, _ in p.checked] == [today.id, lease.id, pending.id]
    assert pending.id not in delta.released
    p.checked.clear()
    delta.released.clear()
    p.busy = {released.id}
    changed = await p.run()
    assert changed.occupancy == "unresolved" and changed.cycle_id == released.id
    assert [key for key, _ in p.checked] == [row.id for row in p.rows]
    assert delta.released == {pending.id}


@pytest.mark.asyncio
async def test_manual_receipt_rechecks_manifest_and_event_horizon_before_reuse(
    projection, monkeypatch
):
    p = projection
    row = SimpleNamespace(id=uuid4(), contract_version=3, requested_at=NOW - timedelta(days=3))
    p.requests = [row]
    view = SimpleNamespace(status="unknown", cycle_id=None, research=object())
    manifest = AsyncMock(return_value=view)
    receipt = AsyncMock(return_value="unknown_acknowledged")
    delta = SimpleNamespace(manual=set())
    monkeypatch.setattr(read, "read_manual_request", manifest)
    monkeypatch.setattr(read, "read_independent_disposition", receipt)
    monkeypatch.setattr(read, "research_candidates", AsyncMock(return_value=()))
    monkeypatch.setattr(read.HistoryRead, "open", AsyncMock(return_value=delta))
    result = await p.run()
    assert delta.manual == {row.id}
    assert await p.run() == result
    assert manifest.await_count == 2 and receipt.await_count == 1
    p.future.add(row.id)
    with pytest.raises(ValueError, match="WORKBENCH_ACTIVITY_UNVERIFIED"):
        await p.run()
    assert receipt.await_count == 1
    p.future.clear()
    delta.manual.clear()
    receipt.return_value = "recheck_required"
    view.code = "MANUAL_UNKNOWN"
    assert (await p.run()).occupancy == "unresolved"
    assert receipt.await_count == 2 and not delta.manual


@pytest.mark.asyncio
async def test_closed_utc_day_reuses_only_positive_proof_before_ny_midnight(
    projection, monkeypatch
):
    import sys

    p = projection
    scheduled(p, 3, unknown=3, kind="research")
    released, leased, unsealed = p.rows
    for row in p.rows:
        p.statuses[row.id] = "unavailable"
        (run,) = p.inputs[row.id].research
        run.status = "failed"
        run.actor_id = "fixture"
        p.inputs[row.id] = read._TerminalCycleRuns(
            {run.id}, (run,), (), (), [object()] if row is leased else [], None
        )
    # UTC has crossed the accounting boundary. The local session is still today.
    monkeypatch.setattr(sys.modules[__name__], "NOW", NOW + timedelta(hours=9))
    p.busy.update((leased.id, unsealed.id))
    delta = SimpleNamespace(released=set(), active=lambda _: True, partial=False)
    monkeypatch.setattr(read.HistoryRead, "open", AsyncMock(return_value=delta))
    first = await p.run()
    assert [key for key, _ in p.checked] == [row.id for row in p.rows]
    assert delta.released == {released.id}
    p.checked.clear()
    second = await p.run()
    assert first == second
    assert [key for key, _ in p.checked] == [leased.id, unsealed.id]
    assert delta.released == {released.id}
    p.checked.clear()
    # A new lease prevents reuse even with an earlier positive disposition.
    p.inputs[released.id].live_leases.append(object())
    p.busy.add(released.id)
    await p.run()
    assert [key for key, _ in p.checked] == [row.id for row in p.rows]


@pytest.mark.asyncio
async def test_verified_sdk_release_never_prefetches_unused_seal_or_stage_rows(
    sdk_cycle, monkeypatch
):
    from contextlib import asynccontextmanager
    from dataclasses import replace

    from nexus.agents.research_stages import proof_rows
    from nexus.paper import history_seal
    from nexus.workbench import history_selectors

    p = sdk_cycle
    p.inputs[p.target] = replace(p.inputs[p.target], stage_jobs=[])
    others, staged, sources = set(), set(), set()
    for index, row in enumerate(p.rows[1:]):
        run = SimpleNamespace(id=uuid4(), status="failed", settled_cost_usd=None)
        completed = SimpleNamespace(id=uuid4(), status="completed", settled_cost_usd=1)
        synthesis = [SimpleNamespace(settled_cost_usd=1)]
        if index == 0:
            synthesis.append(SimpleNamespace(settled_cost_usd=None))
            sources.add(completed.id)
        ids = {run.id, completed.id}
        p.inputs[row.id] = read._TerminalCycleRuns(ids, [run, completed], synthesis, [], [], [])
        others.add(run.id)
        staged.update(ids)
    observed = []

    @asynccontextmanager
    async def capture(session, ids, **kwargs):
        if isinstance(ids, dict):
            assert kwargs["output_runs"] == (others | sources if ids else others)
        observed.append(set(ids))
        yield

    monkeypatch.setattr(history_seal, "history_seal_rows", capture)
    monkeypatch.setattr(proof_rows, "terminal_proof_rows", capture)
    monkeypatch.setattr(history_selectors, "history_selectors", capture)
    monkeypatch.setattr(read.HistoryRead, "open", AsyncMock(return_value=None))
    monkeypatch.setattr(read, "inputs_supported", lambda _: False)
    before = await p.run()
    assert observed == [set(), others, staged]
    observed.clear()
    monkeypatch.setattr(read, "inputs_supported", lambda _: True)
    assert await p.run() == before
    assert observed == [{row.id for row in p.rows[1:]}, others, staged]
    assert p.proof.await_count == 2
    assert len(p.checked) == 4 and all(key != p.target for key, inputs in p.checked)
    p.inputs[p.target].live_leases.append(object())
    with pytest.raises(ValueError, match="WORKBENCH_ACTIVITY_UNVERIFIED"):
        await p.run()
    assert p.proof.await_count == 3


@pytest.mark.asyncio
async def test_missing_history_witness_still_prefetches_manual_inputs_without_reuse(
    projection, monkeypatch
):
    p = projection
    p.rows.clear()
    p.statuses.clear()
    row = SimpleNamespace(id=uuid4(), contract_version=3, requested_at=NOW - timedelta(days=3))
    p.requests = [row]
    view = SimpleNamespace(status="unknown", cycle_id=None, research=object(), code="UNKNOWN")
    prefetch = AsyncMock()
    receipts = AsyncMock(side_effect=["unknown_acknowledged", "recheck_required"])
    monkeypatch.setattr(read, "inputs_supported", lambda _: True)
    monkeypatch.setattr(read.HistoryRead, "open", AsyncMock(return_value=None))
    monkeypatch.setattr(read, "read_manual_request", AsyncMock(return_value=view))
    monkeypatch.setattr(read, "prefetch_manual_history", prefetch)
    monkeypatch.setattr(read, "read_independent_disposition", receipts)
    monkeypatch.setattr(read, "research_candidates", AsyncMock(return_value=()))
    assert (await p.run()).occupancy == "released"
    assert (await p.run()).occupancy == "unresolved"
    assert receipts.await_count == prefetch.await_count == 2
    assert all(call.kwargs["released"] == set() for call in prefetch.await_args_list)


@pytest.mark.asyncio
async def test_missing_sdk_release_restores_the_ordinary_seal_batch(sdk_cycle):
    p = sdk_cycle
    runs = [SimpleNamespace(id=uuid4(), status="failed", settled_cost_usd=None) for _ in range(3)]
    p.inputs[p.target] = read._TerminalCycleRuns({run.id for run in runs}, runs, [], [], [], None)
    assert (await p.run()).occupancy == "released"
    assert not p.seal_batches
    p.proof.return_value = None
    assert (await p.run()).occupancy == "unresolved"
    assert len(p.seal_batches) == 1 and p.proof.await_count == 2
    assert all(run.settled_cost_usd is None for run in runs)


@pytest.mark.asyncio
async def test_incremental_sdk_binding_still_requires_current_release(sdk_cycle, monkeypatch):
    p = sdk_cycle
    witness = SimpleNamespace(active=lambda _: True, released=set(), manual=set(), bindings={1})
    cls = read.HistoryRead
    monkeypatch.setattr(read, "HistoryRead", lambda: cls(delta=witness, started=True))
    monkeypatch.setattr(read, "reviewing_history", lambda _: True)
    assert (await p.run()).occupancy == "released"
    assert read.cycle_candidates.await_args.kwargs.get("history") is witness
    assert not witness.released
    p.proof.return_value = None
    assert (await p.run()).occupancy == "unresolved"
    assert "history" not in read.cycle_candidates.await_args.kwargs
    assert p.proof.await_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("usage,expected", [("7.2", "35.8"), ("43", "0"), (None, None)])
async def test_request_preview_is_a_snapshot_not_an_admission(monkeypatch, usage, expected):
    from decimal import Decimal

    from nexus.settings import EngineSettings
    from nexus.workbench import saved_requests as saved

    account = uuid4()
    settings = EngineSettings.for_test().model_copy(
        update={
            "agent_paper_account_id": account,
            "agent_paper_formal_model_config_id": uuid4(),
            "agent_paper_candidate_batch_id": uuid4(),
            "agent_daily_budget_usd": Decimal("43"),
            "formal_budget_protection_enabled": False,
        }
    )
    session = SimpleNamespace(info={"engine_settings": settings})
    model = SimpleNamespace(model_id="example", worst_case_cost_usd=Decimal("8.48768"))
    members = tuple(SimpleNamespace(symbol=s) for s in ("AAA", "BBB", "CCC"))
    monkeypatch.setattr(
        saved, "validate_agent_paper_candidate_batch", AsyncMock(return_value=(None, members))
    )
    monkeypatch.setattr(saved, "require_formal_stage_model_profile", AsyncMock(return_value=model))
    monkeypatch.setattr(saved, "credentialless_read_only", AsyncMock(return_value=True))
    monkeypatch.setattr(saved, "native_budget_matches", lambda *a, **kw: True)
    compatible = AsyncMock()
    monkeypatch.setattr(saved, "require_compatible_budget_day", compatible)
    ledger = AsyncMock(return_value=Decimal(usage)) if usage else AsyncMock(side_effect=ValueError)
    monkeypatch.setattr(saved, "_shared_daily_budget_used", ledger)
    assert await saved.research_preview(session, uuid4(), NOW) is None
    ledger.assert_not_called()
    preview = await saved.research_preview(session, account, NOW)
    assert preview is not None and preview.symbols == ("AAA", "BBB", "CCC")
    assert preview.research_max_usd == "25.46304"
    assert preview.with_synthesis_max_usd == "33.95072"
    assert preview.ledger_remaining_usd == expected
    ledger.assert_awaited_once_with(session, business_date=NOW.date())
    compatible.side_effect = ValueError
    assert await saved.research_preview(session, account, NOW) is None
    ledger.assert_awaited_once()


@pytest.mark.asyncio
async def test_sdk_preview_requires_verified_subscription_without_native_prices(monkeypatch):
    from decimal import Decimal

    from nexus.settings import AgentRuntimeMode, EngineSettings
    from nexus.workbench import saved_requests as saved

    account = uuid4()
    settings = EngineSettings.for_test().model_copy(
        update={
            "agent_runtime_mode": AgentRuntimeMode.CODEX_SDK,
            "agent_paper_account_id": account,
            "agent_paper_formal_model_config_id": uuid4(),
            "agent_paper_candidate_batch_id": uuid4(),
            "agent_daily_budget_usd": Decimal("3"),
        }
    )
    session = SimpleNamespace(
        info={"engine_settings": settings}, scalar=AsyncMock(return_value="on")
    )
    members = tuple(SimpleNamespace(symbol=s) for s in ("AAA", "BBB", "CCC"))
    model = SimpleNamespace(
        id=settings.agent_paper_formal_model_config_id,
        model_id=saved.SDK_MODEL,
        worst_case_cost_usd=Decimal(0),
        platform_profile=None,
    )
    monkeypatch.setattr(
        saved, "validate_agent_paper_candidate_batch", AsyncMock(return_value=(None, members))
    )
    authority = AsyncMock(return_value=model)
    monkeypatch.setattr(saved, "require_formal_stage_model_profile", authority)
    ledger = AsyncMock(side_effect=ValueError("unknown"))
    monkeypatch.setattr(saved, "_shared_daily_budget_used", ledger)
    preview = await saved.research_preview(session, account, NOW)
    assert preview is not None and preview.symbols == ("AAA", "BBB", "CCC")
    assert preview.research_max_usd == preview.with_synthesis_max_usd == "0"
    assert preview.ledger_remaining_usd is None
    assert preview.model == saved.SDK_MODEL and preview.budget_day == NOW.date()
    session.scalar.return_value = "off"
    assert await saved.research_preview(session, account, NOW) is None
    session.scalar.return_value = "on"
    for key, value in (
        ("id", uuid4()),
        ("platform_profile", {}),
        ("worst_case_cost_usd", Decimal("0.001")),
        ("model_id", "other"),
    ):
        original = getattr(model, key)
        setattr(model, key, value)
        assert await saved.research_preview(session, account, NOW) is None
        setattr(model, key, original)
    session.info["engine_settings"] = settings.model_copy(
        update={"openai_reasoning_model": "other"}
    )
    assert await saved.research_preview(session, account, NOW) is None
    session.info["engine_settings"] = settings
    authority.side_effect = ValueError("expired")
    assert await saved.research_preview(session, account, NOW) is None
    ledger.assert_awaited_once()
