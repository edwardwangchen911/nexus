"""Wakeup reuses fixed bytes per read, never a queue/eligibility conclusion."""

import asyncio
from contextlib import asynccontextmanager
from hashlib import sha256
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.ops import manual_paper_host as host
from nexus.paper import formal_intraday_intent
from nexus.research.sec_exhibit_storage import configured_exhibit_store
from nexus.settings import EngineSettings
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [None, "error", "cancel"])
async def test_wakeup_read_scope_is_local_and_rechecks_dynamic_work(monkeypatch, failure):
    raw = b"fixed original"
    reads = []
    checks = []
    corrupt = pending = False

    class Store:
        async def read_raw(self, key, *, uri):
            reads.append((key, uri))
            return b"changed original" if corrupt else raw

    store = Store()
    session = AsyncSession(info={"sec_exhibit_store": store})
    monkeypatch.setattr(session, "execute", AsyncMock())

    @asynccontextmanager
    async def begin():
        yield session

    engine = SimpleNamespace(dispose=AsyncMock(), pool=SimpleNamespace(checkedout=lambda: 0))
    factory = SimpleNamespace(begin=begin, kw={"bind": engine})
    monkeypatch.setattr(host, "session_factory", lambda _: factory)

    async def original():
        data = await configured_exhibit_store(session).read_raw(
            "raw/fixed", uri="s3://synthetic/raw/fixed?versionId=frozen-version"
        )
        if sha256(data).digest() != sha256(raw).digest():
            raise ValueError("ORIGINAL_CHANGED")

    async def peek(*args, **kwargs):
        checks.append("peek")
        await original()
        await original()
        if failure == "error":
            raise RuntimeError("QUEUE_READ_REJECTED")
        if failure == "cancel":
            raise asyncio.CancelledError
        return SimpleNamespace() if pending else None

    async def due(*args, **kwargs):
        checks.append("due")
        await original()
        return None

    monkeypatch.setattr(host, "peek_manual_request", peek)
    monkeypatch.setattr(formal_intraday_intent, "due_intent", due)
    account = uuid4()
    settings = EngineSettings.for_test().model_copy(
        update={"agent_paper_manual_enabled": True, "agent_paper_account_id": account}
    )
    try:
        if failure:
            with pytest.raises(RuntimeError if failure == "error" else asyncio.CancelledError):
                await host.manual_work_pending(settings, account_id=account)
        else:
            assert await host.manual_work_pending(settings, account_id=account) is False
        assert len(reads) == 1
        assert session.info["sec_exhibit_store"] is store
        assert "nexus_immutable_artifact_read_scope" not in session.info
        if failure:
            failure = None
        pending = True
        assert await host.manual_work_pending(settings, account_id=account) is True
        assert len(reads) == 2 and checks.count("peek") == 2
        corrupt = True
        with pytest.raises(ValueError, match="ORIGINAL_CHANGED"):
            await host.manual_work_pending(settings, account_id=account)
        assert len(reads) == 3 and checks.count("peek") == 3
        assert session.info["sec_exhibit_store"] is store
    finally:
        await session.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "defect", ["none", "enqueue", "intent", "close", "cancel", "late", "unknown", "corrupt", "busy"]
)
async def test_full_queue_inspection_only_seeds_next_idle_hint_after_cleanup(monkeypatch, defect):
    from datetime import UTC, datetime

    from nexus.ops.agent_paper_loop import AgentPaperLoopSnapshot
    from nexus.paper.research_request import _pending_reader

    account = uuid4()
    settings = EngineSettings.for_test().model_copy(
        update={"agent_paper_manual_enabled": True, "agent_paper_account_id": account}
    )
    state = AgentPaperLoopSnapshot(now=datetime.now(UTC))
    session = AsyncSession()
    monkeypatch.setattr(session, "execute", AsyncMock())
    now = [1.0]
    monkeypatch.setattr(host, "monotonic", lambda: now[0])
    signal = [(account, 1)]
    wake = host.ManualWake()
    calls = []

    async def hint(*args):
        return signal[0]

    async def peek(*args, **kwargs):
        calls.append(1)
        assert _pending_reader.get() is session and kwargs["read_only"]
        if defect == "enqueue":
            signal[0] = (account, 2)
        if defect == "cancel":
            raise asyncio.CancelledError()
        if defect == "corrupt" and len(calls) > 1:
            raise ValueError("INVALID")
        if defect == "unknown":
            return SimpleNamespace(
                research_contract="research_only_v2", request_id=uuid4(), status="unknown"
            )
        return None

    @asynccontextmanager
    async def begin():
        yield session
        assert _pending_reader.get() is None

    pool = SimpleNamespace(checkedout=lambda: int(defect in ("busy", "cancel")))

    async def dispose():
        assert wake._idle is None
        pool.checkedout = lambda: 0
        if defect == "close":
            raise ValueError("INVALID")
        if defect == "late":
            now[0] += 300

    factory = SimpleNamespace(begin=begin, kw={"bind": SimpleNamespace(dispose=dispose, pool=pool)})
    monkeypatch.setattr(host, "session_factory", lambda _: factory)
    monkeypatch.setattr(host, "_wake_signal", hint)
    monkeypatch.setattr(host, "peek_manual_request", peek)
    full = AsyncMock(return_value=True)
    monkeypatch.setattr(host, "manual_work_pending", full)
    monkeypatch.setattr(
        formal_intraday_intent,
        "due_intent",
        AsyncMock(return_value=uuid4() if defect == "intent" else None),
    )

    async def inspect():
        return await host.inspect_manual_queue(
            settings, account_id=account, snapshot=state, wake=wake
        )

    try:
        if defect == "busy":
            with pytest.raises(RuntimeError, match="MANUAL_QUEUE_CLOSE_UNCONFIRMED"):
                await inspect()
        elif defect in ("close", "cancel"):
            with pytest.raises(ValueError if defect == "close" else asyncio.CancelledError):
                await inspect()
        else:
            result = await inspect()
            if defect == "unknown":
                assert result.manual_pending_status == "unknown"
            if defect == "corrupt":
                with pytest.raises(ValueError, match="INVALID"):
                    await inspect()
                assert len(calls) == 2
        assert _pending_reader.get() is None
        assert "nexus_immutable_artifact_read_scope" not in session.info
        assert await wake.poll(settings, account) is (defect != "none")
        full.assert_not_awaited()
    finally:
        await session.close()
