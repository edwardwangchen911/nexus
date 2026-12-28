"""A positive null check rejects under the account lock, never grants idleness."""

from uuid import uuid4

import pytest
from nexus.audit.service import append_audit_event
from nexus.ops import monitor_probe_idle as idle
from nexus.paper.target_service import lock_portfolio_account
from nexus.persistence.models.runtime import AuditEvent
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings
from sqlalchemy import event, func, select


@pytest.mark.asyncio
async def test_only_explicit_result_null_can_reject_without_loading_history(
    migrated_database_url, tmp_path
):
    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    known, missing, string, unknown = (uuid4() for _ in range(4))
    try:
        async with factory.begin() as writer:
            now = await writer.scalar(select(func.clock_timestamp()))

            async def append(action, payload):
                await append_audit_event(
                    writer,
                    actor_id="research-monitor",
                    action=action,
                    schema_version=idle.disclosure.SCHEMA,
                    payload=payload,
                    occurred_at=now,
                )

            for account, requests in (
                (known, {"provider_requests": 0}),
                (missing, {}),
                (string, {"provider_requests": "null"}),
                (unknown, {"provider_requests": None}),
            ):
                claim = {"account_id": str(account), "operation_id": str(uuid4())}
                await append(idle.disclosure.CLAIM, claim)
                await append(idle.disclosure.RESULT, {**claim, "status": "failed", **requests})
            await append("synthetic.other", {"account_id": str(known), "provider_requests": None})

        async def check(account, **options):
            loaded = []
            async with factory.begin() as reader:
                await lock_portfolio_account(reader, account)

                @event.listens_for(reader.sync_session, "loaded_as_persistent")
                def observe(_, item):
                    if isinstance(item, AuditEvent):
                        loaded.append(item.id)

                if account == known:
                    assert await idle.require_monitor_probe_idle(reader, account) is None
                else:
                    with pytest.raises(ValueError, match=idle.INVALID) as rejected:
                        await idle.require_monitor_probe_idle(reader, account, **options)
                    if not options:
                        assert (
                            rejected.value._nexus_monitor_idle_check
                            == idle.PauseCheck.DISCLOSURE_PROVIDER_REQUESTS
                        )
            return len(loaded)

        assert await check(known) == 2  # unrelated account and action cannot block
        assert await check(missing) == 2
        assert await check(string) == 2
        assert await check(unknown) == 0
        assert await check(unknown, continuation_repo_root=tmp_path) == 2
        assert await check(unknown, accept_historical_capture_close=True) == 2
        assert await check(unknown, accept_quiesced_captures=True) == 2
    finally:
        await factory.kw["bind"].dispose()
