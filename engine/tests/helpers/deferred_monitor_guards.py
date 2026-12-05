"""Validate completed seed facts before an existing legacy-fixture DDL boundary."""

from typing import Literal

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


async def validate_pending_monitor_guards(
    session: AsyncSession, *, table: Literal["agent_research_runs", "data_snapshots"]
) -> None:
    """Validate initially deferred constraints before the fixture alters its table.

    Call after a complete valid seed and before the fixture's pre-existing trigger
    bypass. This executes validation; it neither disables nor drops any guard.
    These callers have not overridden the guards' initially deferred mode.
    """
    await session.flush()
    constraints = await session.scalars(
        text("""
            SELECT DISTINCT format('%I.%I', ns.nspname, c.conname)
            FROM pg_trigger AS t
            JOIN pg_constraint AS c ON c.oid = t.tgconstraint
            JOIN pg_namespace AS ns ON ns.oid = c.connamespace
            WHERE t.tgrelid = to_regclass(:table_name)
                AND t.tgdeferrable AND t.tginitdeferred
            ORDER BY 1
            """),
        {"table_name": f"public.{table}"},
    )
    names = ", ".join(constraints)
    assert names, "The fixture table must have initially deferred constraints"
    await session.execute(text(f"SET CONSTRAINTS {names} IMMEDIATE"))
    await session.execute(text(f"SET CONSTRAINTS {names} DEFERRED"))
