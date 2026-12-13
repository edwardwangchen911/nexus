"""A missing field is not evidence of an explicit JSON null."""

from uuid import uuid4

import pytest
from nexus.audit.service import append_audit_event
from nexus.ops import monitor_disclosure_refresh as disclosure
from nexus.ops.monitor_probe_idle import has_null_disclosure_requests
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings
from sqlalchemy import func, select


@pytest.mark.asyncio
async def test_probe_rejection_only_for_same_account_disclosure_result(migrated_database_url):
    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    account, other = uuid4(), uuid4()
    try:
        async with factory.begin() as session:
            for action, payload in [
                (disclosure.RESULT, {"account_id": str(other), "provider_requests": None}),
                (disclosure.CLAIM, {"account_id": str(account), "provider_requests": None}),
                (disclosure.RESULT, {"account_id": str(account)}),
                (disclosure.RESULT, {"account_id": str(account), "provider_requests": []}),
                (disclosure.RESULT, {"account_id": str(account), "provider_requests": None}),
            ]:
                assert not await has_null_disclosure_requests(session, account)
                await append_audit_event(
                    session,
                    actor_id="research-monitor",
                    action=action,
                    schema_version=disclosure.SCHEMA,
                    payload={**payload, "operation_id": str(uuid4())},
                    occurred_at=await session.scalar(select(func.clock_timestamp())),
                )
        async with factory.begin() as reader:
            assert await has_null_disclosure_requests(reader, account)
            assert not await has_null_disclosure_requests(reader, uuid4())
    finally:
        await factory.kw["bind"].dispose()
