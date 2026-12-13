"""Keep all batch histories, including rows outside the initial account projection."""

import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from nexus.ops import monitor_probe_idle as idle

material = idle.material


class _History:
    def __init__(self, count):
        self.account = uuid4()
        self.batches = {}
        self.claims = []
        self.results = []
        self.batch_queries = self.history_queries = self.closed = 0
        self.cancel = False
        for n in range(count):
            batch = SimpleNamespace(
                id=UUID(int=n + 1),
                account_id=self.account,
                instrument_id=uuid4(),
                routing_version="durable_research_v2",
            )
            self.batches[batch.id] = batch
            data = dict(
                account_id=str(self.account),
                batch_id=str(batch.id),
                instrument_id=str(batch.instrument_id),
                operation_id=str(uuid4()),
            )
            self.claims.append(self.event(material.CLAIM, data))
            self.results.append(self.event(material.RESULT, {**data, "status": "prepared"}))

    def event(self, action, payload):
        return SimpleNamespace(
            action=action,
            actor_id="research-monitor",
            schema_version=material.SCHEMA,
            payload=payload,
        )

    async def scalar(self, statement, *args):
        return False if args else datetime.now(UTC)

    async def get(self, model, batch_id):
        assert model is idle.MonitorObservationBatch
        self.batch_queries += 1
        return self.batches.get(batch_id)

    def material_rows(self, statement):
        params = list(statement.compile().params.values())
        assert "account_id" not in params
        assert tuple(statement._order_by_clauses)[0].key == "event_seq"
        assert statement._limit_clause is None and statement._offset_clause is None
        assert [material.CLAIM, material.RESULT] in params
        ids = next(
            value if isinstance(value, list) else [value]
            for value in params
            if (isinstance(value, str) and len(value) == 36)
            or (isinstance(value, list) and value and len(str(value[0])) == 36)
        )
        self.history_queries += 1
        return [e for e in self.claims + self.results if e.payload["batch_id"] in ids]

    async def scalars(self, statement):
        params = list(statement.compile().params.values())
        if statement.column_descriptions[0].get("entity") is idle.MonitorObservationBatch:
            self.batch_queries += 1
            ids = next(value for value in params if isinstance(value, list))
            return [self.batches[key] for key in ids if key in self.batches]
        if "batch_id" in params:
            return self.material_rows(statement)
        return []

    async def stream_scalars(self, statement):
        scoped = "account_id" in statement.compile().params.values()
        if scoped:
            rows = [
                row
                for row in self.claims + self.results
                if row.payload["account_id"] == str(self.account)
            ]
        else:
            rows = self.material_rows(statement)

        async def partitions(size):
            for i in range(0, len(rows), size):
                if self.cancel and not scoped:
                    asyncio.get_running_loop().call_soon(asyncio.current_task().cancel)
                yield rows[i : i + size]

        async def close():
            self.closed += 1

        return SimpleNamespace(partitions=partitions, close=close)


@pytest.fixture(autouse=True)
def no_monitor(monkeypatch):
    monkeypatch.setattr(idle, "active_monitor_runs", AsyncMock(return_value=False))


@pytest.mark.asyncio
async def test_idle_reads_material_in_bounded_groups_without_dropping_any_batch(monkeypatch):
    history = _History(129)
    checked = []
    validate = material._history_state

    def observe(batch, rows):
        checked.append(batch.id)
        assert list(rows) == [history.claims[batch.id.int - 1], history.results[batch.id.int - 1]]
        return validate(batch, rows)

    monkeypatch.setattr(material, "_history_state", observe)
    assert await idle.require_monitor_probe_idle(history, history.account) is None
    assert sorted(checked) == sorted(history.batches)
    assert (history.batch_queries, history.history_queries) == (3, 3)
    assert history.closed == 4


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "damage",
    [
        "missing_batch",
        "batch_owner",
        "foreign_claim",
        "foreign_result",
        "wrong_symbol",
        "wrong_schema",
        "open_claim",
        "duplicate_claim",
        "duplicate_result",
        "invalid_deferral",
    ],
)
async def test_any_invalid_material_still_blocks_even_in_the_last_group(damage):
    history = _History(65)
    batch = history.batches[UUID(int=65)]
    if damage == "missing_batch":
        del history.batches[batch.id]
    elif damage == "batch_owner":
        batch.account_id = uuid4()
    elif damage == "foreign_claim":
        history.claims[-1].payload["account_id"] = str(uuid4())
    elif damage == "foreign_result":
        history.results[-1].payload["account_id"] = str(uuid4())
    elif damage == "wrong_symbol":
        history.results[-1].payload["instrument_id"] = str(uuid4())
    elif damage == "wrong_schema":
        history.results[-1].schema_version = "other"
    elif damage == "open_claim":
        history.results.pop()
    elif damage == "duplicate_claim":
        history.claims.append(history.claims[-1])
    elif damage == "duplicate_result":
        history.results.append(history.results[-1])
    else:
        history.results[-1].payload["deferred_before_collection"] = True
    with pytest.raises(ValueError, match=idle.INVALID) as rejected:
        await idle.require_monitor_probe_idle(history, history.account)
    assert rejected.value._nexus_monitor_idle_check is idle.PauseCheck.MATERIAL_HISTORY


@pytest.mark.asyncio
async def test_cancelling_material_history_closes_cursor_before_another_group():
    history = _History(65)
    history.cancel = True
    task = asyncio.create_task(idle.require_monitor_probe_idle(history, history.account))
    with pytest.raises(asyncio.CancelledError):
        await task
    assert history.closed == 2
    assert (history.batch_queries, history.history_queries) == (1, 1)


@pytest.mark.asyncio
async def test_deferred_preflight_is_revalidated_on_every_check():
    history = _History(2)
    history.claims.pop()
    result = history.results[-1].payload
    result.update(
        status="blocked",
        deferred_before_collection=True,
        reason=material._ACCOUNT_BUSY,
        provider_requests=0,
        model_requests=0,
        job_created=False,
        execution_locked=True,
    )
    batch = history.batches[UUID(int=2)]
    assert await material._history(history, batch) == (False, result)
    assert await idle.require_monitor_probe_idle(history, history.account) is None
    result["provider_requests"] = 1
    assert await material._history(history, batch) == (True, None)
    with pytest.raises(ValueError, match=idle.INVALID):
        await idle.require_monitor_probe_idle(history, history.account)
