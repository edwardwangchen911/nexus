"""Reuse schema capabilities without caching any stage or admission facts."""

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import SessionTransaction

_CHECK = text("""
    SELECT COALESCE(
        to_regclass('research_stage_route') = to_regclass('public.research_stage_route')
        AND to_regclass('research_stage_member') = to_regclass('public.research_stage_member')
        AND to_regclass('research_stage_scope') = to_regclass('public.research_stage_scope')
        AND EXISTS (
            SELECT 1 FROM pg_catalog.pg_proc p
            JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
            JOIN pg_catalog.pg_class r ON r.reltype = p.proargtypes[0]
            WHERE n.nspname = 'public' AND p.proname = 'nexus_sol_native_route_valid'
              AND p.pronargs = 1 AND r.oid = to_regclass('public.research_stage_route')
        ), false)
""")


@dataclass
class _Catalog:
    owner: AsyncSession
    transaction: SessionTransaction | None = None
    current: bool | None = None
    active: bool = True


_CATALOG: ContextVar[_Catalog | None] = ContextVar("research_stage_catalog", default=None)


@contextmanager
def stage_catalog_scope(session: AsyncSession) -> Iterator[None]:
    scope = _Catalog(session)
    token = _CATALOG.set(scope)
    try:
        yield
    finally:
        scope.active = False
        _CATALOG.reset(token)


async def uses_current_stage_schema(session: AsyncSession) -> bool:
    scope = _CATALOG.get()
    if scope is None or not scope.active or scope.owner is not session or not session.is_active:
        return False
    transaction = session.sync_session.get_transaction()
    if session.in_nested_transaction():
        from nexus.paper.recovery_history_inputs import pinned_inputs_active

        # Only a locked preparation read can own a savepoint-local catalog.
        if not pinned_inputs_active(session):
            return False
        transaction = session.sync_session.get_nested_transaction()
    if transaction is None or not transaction.is_active:
        return False
    if scope.transaction is not transaction:
        scope.transaction = transaction
        scope.current = None
    if scope.current is None:
        scope.current = await session.scalar(_CHECK) is True
    return scope.current
