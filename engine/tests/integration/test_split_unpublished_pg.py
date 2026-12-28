"""Only disposable 0162 databases. Exercise both identities and a racing publication."""

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from integration.test_monitor_unpublished_pg import _seed
from nexus.ops.monitor_unpublished import check_unpublished_pair, require_unpublished_pair
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

_AT = datetime(2025, 12, 1, tzinfo=UTC)
_INVALID = "^AGENT_PAPER_RECOVERY_SCOPE_INVALID$"
pytestmark = pytest.mark.asyncio


def _pair():
    return ((uuid4(), _AT), (uuid4(), _AT + timedelta(minutes=2)))


async def test_pair_has_one_transactional_fence_for_both_attempts(migrated_database_url):
    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    try:
        pair = _pair()
        async with factory.begin() as db:
            await db.execute(text("SET TRANSACTION READ ONLY"))
            await check_unpublished_pair(db, pair=pair)
        async with factory.begin() as db:
            await _seed(db, uuid4(), "manual")
            await require_unpublished_pair(db, pair=pair)
            with pytest.raises(DBAPIError):
                async with factory.begin() as other:
                    await other.execute(
                        text("LOCK public.audit_events IN ROW EXCLUSIVE MODE NOWAIT")
                    )
        async with factory.begin() as writer:
            await _seed(writer, pair[1][0], "manual")
            with pytest.raises(ValueError, match=_INVALID):
                async with factory.begin() as db:
                    await require_unpublished_pair(db, pair=pair)
        with pytest.raises(ValueError, match=_INVALID):
            async with factory.begin() as db:
                await require_unpublished_pair(db, pair=pair)
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.parametrize(
    "kind", ["heartbeat", "operation", "managed", "restricted", "job", "claim", "notification"]
)
async def test_each_retained_fact_blocks_either_failed_attempt(migrated_database_url, kind):
    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    try:
        pair = _pair()
        async with factory.begin() as db:
            await _seed(db, pair[0][0], kind)
        alternative = ((uuid4(), pair[0][1]), (pair[0][0], pair[1][1]))
        for target in (pair, alternative):
            with pytest.raises(ValueError, match=_INVALID):
                async with factory.begin() as db:
                    await require_unpublished_pair(db, pair=target)
        async with factory.begin() as db:
            await require_unpublished_pair(db, pair=_pair())
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.parametrize("mode", ["READ ONLY", "ISOLATION LEVEL REPEATABLE READ"])
async def test_publication_needs_a_current_writable_snapshot(migrated_database_url, mode):
    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    try:
        with pytest.raises(ValueError, match=_INVALID):
            async with factory.begin() as db:
                await db.execute(text("SET TRANSACTION " + mode))
                await require_unpublished_pair(db, pair=_pair())
    finally:
        await factory.kw["bind"].dispose()
