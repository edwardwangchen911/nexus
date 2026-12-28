"""Import preflight never echoes private arguments or reaches remote services."""

import asyncio
import json
import stat
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import httpx
import pytest
from nexus.ops import alpaca_actions_import as entry
from nexus.ops import alpaca_actions_local as collector
from nexus.settings import EngineSettings
from pydantic import SecretStr


@pytest.mark.asyncio
async def test_daily_reuses_covered_symbols_and_never_retries_a_failed_archive(
    monkeypatch, tmp_path
):
    now = datetime(2026, 12, 26, 8, tzinfo=UTC)
    first, second = UUID(int=1), UUID(int=2)
    factory = MagicMock()
    factory.kw = {"bind": SimpleNamespace(dispose=AsyncMock())}
    monkeypatch.setattr(entry, "session_factory", lambda _: factory)
    monkeypatch.setattr(entry, "_local_services", lambda _: None)

    async def existing(session, *, instrument_id, as_of):
        return {
            first: SimpleNamespace(
                symbol="AAA" if instrument_id == first else "BBB",
                available_at=as_of,
                query_start=date(2026, 11, 16),
                query_end=date(2027, 1, 26) if instrument_id == first else date(2026, 12, 26),
            )
        }

    monkeypatch.setattr(entry, "read_action_observations", existing)
    collect = AsyncMock(return_value={"status": "partial"})
    monkeypatch.setattr(entry, "collect_actions", collect)
    for _ in range(2):
        await entry.prepare_research_actions(
            SimpleNamespace(alpaca_key=None, alpaca_secret=None),
            repo_root=tmp_path,
            now=now,
            bindings={"AAA": first, "BBB": second},
        )
    collect.assert_awaited_once()
    (request,) = collect.await_args.args
    assert (request.symbol, request.start, request.end) == (
        "BBB",
        date(2026, 11, 16),
        date(2027, 1, 26),
    )
    factory.begin.assert_not_called()


@pytest.mark.parametrize(
    "args",
    [
        [],
        ["--instrument-id", "private-canary"],
        ["--unknown", "private-canary"],
    ],
)
def test_bad_cli_parameters_are_safe_before_settings_or_io(monkeypatch, capsys, args):
    monkeypatch.setattr("sys.argv", ["alpaca_actions_import", *args])

    def forbidden(*args, **kwargs):
        pytest.fail("bad CLI arguments reached local configuration")

    monkeypatch.setattr(entry, "load_local_environment", forbidden)
    assert entry.main() == 1
    captured = capsys.readouterr()
    assert not captured.out
    assert json.loads(captured.err) == {"status": "failed", "error": "ALPACA_ACTIONS_IMPORT_FAILED"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "database,endpoint",
    [
        (None, "http://localhost:9000"),
        ("postgresql+asyncpg://fake:fake@outside.invalid/test", "http://localhost:9000"),
        ("postgresql+asyncpg://fake:fake@localhost/test", "https://outside.invalid"),
        ("postgresql+asyncpg://fake:fake@localhost/test", "http://user:secret@localhost:9000"),
        ("postgresql+asyncpg://fake:fake@localhost/test", "http://localhost:9000/path"),
    ],
)
async def test_remote_or_implicit_services_fail_before_session(
    monkeypatch, tmp_path, database, endpoint
):
    def forbidden(*args, **kwargs):
        pytest.fail("invalid service coordinates reached database")

    monkeypatch.setattr(entry, "session_factory", forbidden)
    with pytest.raises(ValueError, match="^ALPACA_ACTIONS_LOCAL_SERVICES_REQUIRED$"):
        await entry.import_collection(
            EngineSettings(database_url=database, object_store_endpoint=endpoint),
            instrument_id=UUID(int=1),
            collection_dir=tmp_path,
        )


def test_existing_output_is_untouched_and_does_not_start_import(monkeypatch, tmp_path, capsys):
    tmp_path.chmod(0o700)
    output = tmp_path / "result.json"
    output.write_bytes(b"private-existing-result")

    def forbidden(*args, **kwargs):
        pytest.fail("existing output reached configuration")

    monkeypatch.setattr(entry, "load_local_environment", forbidden)
    monkeypatch.setattr(
        "sys.argv",
        [
            "alpaca_actions_import",
            "--repo-root",
            str(tmp_path),
            "--instrument-id",
            str(UUID(int=1)),
            "--collection-dir",
            str(tmp_path),
            "--output",
            str(output),
        ],
    )
    assert entry.main() == 1
    assert output.read_bytes() == b"private-existing-result"
    assert "private-existing-result" not in capsys.readouterr().err


@pytest.mark.parametrize("failed", [False, True])
def test_cli_outcome_ids_are_private_and_failure_never_echoes_exception(
    monkeypatch, tmp_path, capsys, failed
):
    tmp_path.chmod(0o700)
    output = tmp_path / "result.json"
    result = {
        "status": "verified",
        "evidence_id": str(UUID(int=9)),
        "research_snapshot_id": str(UUID(int=10)),
        "execution_locked": True,
    }

    async def imported(settings, *, instrument_id, collection_dir):
        assert instrument_id == UUID(int=1) and collection_dir == tmp_path
        if failed:
            raise RuntimeError("private-upstream-canary")
        return result

    monkeypatch.setattr(entry, "import_collection", imported)
    monkeypatch.setattr(entry, "load_local_environment", lambda *args: {})
    monkeypatch.setattr(
        "sys.argv",
        [
            "alpaca_actions_import",
            "--repo-root",
            str(tmp_path),
            "--instrument-id",
            str(UUID(int=1)),
            "--collection-dir",
            str(tmp_path),
            "--output",
            str(output),
        ],
    )
    assert entry.main() == (1 if failed else 0)
    captured = capsys.readouterr()
    assert "private-upstream-canary" not in captured.out + captured.err
    assert str(UUID(int=9)) not in captured.out + captured.err
    if failed:
        assert not output.exists()
    else:
        assert json.loads(output.read_bytes()) == result
        assert stat.S_IMODE(output.stat().st_mode) == 0o600


@pytest.mark.asyncio
@pytest.mark.parametrize("count", [1, 2, 3, 5, 6, 10])
async def test_parallel_new_york_window_reuses_and_orders_identical_pages(
    monkeypatch, tmp_path, count
):
    midnight = datetime(2026, 12, 27, 5, tzinfo=UTC)
    bindings = {f"T{i}": UUID(int=i) for i in range(1, count + 1)}
    saved = {
        iid: SimpleNamespace(
            symbol=symbol,
            available_at=midnight - timedelta(hours=1),
            query_start=date(2026, 11, 16),
            query_end=date(2027, 1, 26),
        )
        for symbol, iid in bindings.items()
    }
    factory = MagicMock()
    factory.kw = {"bind": SimpleNamespace(dispose=AsyncMock())}
    monkeypatch.setattr(entry, "session_factory", lambda _: factory)
    monkeypatch.setattr(entry, "_local_services", lambda _: None)
    settings = SimpleNamespace(alpaca_key=SecretStr("fixture"), alpaca_secret=SecretStr("fixture"))
    reads, received, writes = [], [], []
    rendezvous = asyncio.Barrier(count)
    raw = b'{"corporate_actions":{},"next_page_token":null}'

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return midnight + timedelta(seconds=len(received))

    async def read(session, *, instrument_id, as_of):
        reads.append(as_of)
        return {instrument_id: saved[instrument_id]}

    async def respond(request):
        await rendezvous.wait()
        received.append(request.url.params["symbols"])
        return httpx.Response(200, content=raw)

    client = httpx.AsyncClient
    monkeypatch.setattr(
        collector.httpx,
        "AsyncClient",
        lambda **kw: client(**kw, transport=httpx.MockTransport(respond)),
    )
    monkeypatch.setattr(collector, "datetime", Clock)
    monkeypatch.setattr(entry, "datetime", Clock)
    monkeypatch.setattr(entry, "read_action_observations", read)

    async def collect(request, **kwargs):
        result = await collector.collect_actions(request, **kwargs)
        if request.symbol == received[0]:
            await asyncio.sleep(0)  # The first receipt can finish archiving last.
        return result

    async def symbol(session, iid, now):
        return saved[iid].symbol

    async def store(session, settings, archive):
        doc = archive.document
        assert archive.originals[0].content == raw
        assert doc.source_completeness == "unknown" and doc.execution_locked
        assert (doc.query_start, doc.query_end) == (date(2026, 11, 17), date(2027, 1, 27))
        writes.append(doc.symbol)
        saved[doc.instrument_id] = doc

    monkeypatch.setattr(entry, "collect_actions", collect)
    monkeypatch.setattr(entry, "_current_symbol", symbol)
    monkeypatch.setattr(entry, "_store_collection", store)
    for at, expected in [
        (midnight - timedelta(seconds=1), 0),
        (midnight, count),
        (midnight + timedelta(hours=1), count),
    ]:
        async with asyncio.timeout(3):
            await entry.prepare_research_actions(
                settings, repo_root=tmp_path, now=at, bindings=bindings
            )
        assert len(received) == expected and writes == received
    assert len(reads) == 3 * count and set(received) == set(bindings)
    assert factory.begin.call_count == count


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel", [False, True])
async def test_action_errors_stay_local_and_cancellation_joins_children(
    monkeypatch, tmp_path, cancel
):
    settings = SimpleNamespace(alpaca_key=None, alpaca_secret=None)
    factory = MagicMock()
    factory.kw = {"bind": SimpleNamespace(dispose=AsyncMock())}
    monkeypatch.setattr(entry, "session_factory", lambda _: factory)
    monkeypatch.setattr(entry, "_local_services", lambda _: None)
    monkeypatch.setattr(entry, "read_action_observations", AsyncMock(return_value={}))
    started, finished = [], []
    ready = asyncio.Event()
    symbols = ["FAIL", "PART", "DBFAIL", "OK"]
    now = datetime(2026, 12, 27, 5, tzinfo=UTC)

    async def collect(request, **kwargs):
        started.append(request.symbol)
        if len(started) == len(symbols):
            ready.set()
        try:
            if cancel:
                await asyncio.Event().wait()
            if request.symbol == "FAIL":
                raise TimeoutError()
            return {"status": "partial" if request.symbol == "PART" else "collected"}
        finally:
            finished.append(request.symbol)

    def load(directory, *, instrument_id, symbol, now):
        return SimpleNamespace(
            document=SimpleNamespace(instrument_id=instrument_id, symbol=symbol, available_at=now)
        )

    async def symbol(session, iid, now):
        return symbols[iid.int]

    writes = []

    async def store(session, settings, archive):
        if archive.document.symbol == "DBFAIL":
            raise ValueError("bad archive")
        writes.append(archive.document.symbol)

    monkeypatch.setattr(entry, "collect_actions", collect)
    monkeypatch.setattr(entry, "load_action_collection", load)
    monkeypatch.setattr(entry, "_current_symbol", symbol)
    monkeypatch.setattr(entry, "_store_collection", store)
    task = asyncio.create_task(
        entry.prepare_research_actions(
            settings,
            repo_root=tmp_path,
            now=now,
            bindings={s: UUID(int=i) for i, s in enumerate(symbols)},
        )
    )
    await asyncio.wait_for(ready.wait(), timeout=3)
    if cancel:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        factory.begin.assert_not_called()
    else:
        await task
        assert writes == ["OK"] and factory.begin.call_count == 2
    assert sorted(finished) == sorted(symbols)
    factory.kw["bind"].dispose.assert_awaited_once()
