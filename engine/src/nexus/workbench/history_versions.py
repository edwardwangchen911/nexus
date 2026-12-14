"""Change detector for historical display proofs in a new PostgreSQL snapshot.

A successful proof can depend on absence, uniqueness, ancestors and SQL functions.
A last event ID (or a table statistic) cannot witness those properties. Compare
the relevant visible MVCC row-version sets, including inserts and removals. No
payload, ORM identity, SQL parameter or user data leaves the current transaction.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
from re import fullmatch
from typing import Any

from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD

# Bound work and memory. Unknown layouts and oversized sets use the ordinary reader.
_MAX_TABLES = 320
_MAX_ROWS = 250_000
_CATALOG = text("""
    SELECT c.relname, c.oid, pg_relation_filenode(c.oid),
           c.relkind='r' AND NOT (c.relhassubclass OR c.relrowsecurity OR c.relispartition)
           AND has_table_privilege('pg_catalog.pg_locks','SELECT')
           AND has_table_privilege(c.oid,'SELECT') AND to_regclass(quote_ident(c.relname))=c.oid
    FROM pg_catalog.pg_class c
    WHERE c.relnamespace='public'::regnamespace AND c.relkind IN ('r','p','f','m')
    ORDER BY c.relname LIMIT 321
""")
_CONTEXT = text("""
    SELECT current_database(), current_user, current_schemas(true), pg_postmaster_start_time(),
           current_setting('TimeZone'), current_setting('transaction_isolation'),
           current_setting('transaction_read_only'), pg_current_snapshot()::text,
           (SELECT array_agg(version_num) FROM public.alembic_version),
           (SELECT sha256(convert_to(string_agg(oid::text||'/'||xmin::text,',' ORDER BY oid),
                                    'UTF8'))
            FROM pg_proc WHERE pronamespace='public'::regnamespace),
           clock_timestamp()
""")
# Only these heartbeat rows can be referenced by an archived synthesis exit.
# Its original worker started before exit, which precedes the signed receipt.
# Current worker freshness is read independently by the live overview.
_EXIT_CUTOFF = """ WHERE queue='agent_paper' AND started_at <=
    (SELECT max(occurred_at) FROM public.audit_events
     WHERE action IN ('paper.synthesis.prepared_execution_disposed',
                      'paper.synthesis.unknown_usage_accepted'))"""
# Time can advance without a new row. Keep the complete set of visibility
# boundaries for the as-of proof and the live database price/clock checks.
_BOUNDARIES = {
    "agent_model_configs": ("pricing_available_at", "pricing_expires_at"),
    "research_stage_cleanup": ("observed_at",),
    "research_stage_terminal": ("closed_at",),
    "job_leases": ("expires_at",),
    "job_attempts": ("finished_at",),
    "jobs": ("finished_at",),
    "manual_paper_request_events": ("occurred_at", "created_at"),
    "manual_paper_requests": ("requested_at", "created_at"),
    "audit_events": ("occurred_at", "created_at"),
    "agent_paper_cycle_events": ("occurred_at", "created_at"),
    "agent_research_events": ("created_at",),
    "agent_research_outputs": ("created_at",),
    "agent_paper_cycles": ("decision_time",),
}
_REQUIRED = frozenset(_BOUNDARIES) | {
    "alembic_version",
    "worker_heartbeats",
    "price_bar_set_authorities",
    "price_series_manifests",
    "price_bar_records",
    "portfolio_diagnostic_evidence_refs",
}

# The candidate proof reads bars only through a single-session authority.
# Keep ALL versions for each eligible manifest, including extra instruments,
# duplicate observations and corrections. Authority and manifest rows themselves
# are still stamped in full. OFFSET 0 keeps this an indexed lookup per manifest.
_BAR_STAMP = """
    SELECT bar.relation, bar.pos, bar.tx, NULL::timestamptz AS next_read,
           NULL::timestamptz AS next_clock
    FROM (SELECT DISTINCT price_series_manifest_id
          FROM ONLY public.price_bar_set_authorities
          WHERE first_session = last_session) AS authority
    CROSS JOIN LATERAL (
        SELECT tableoid AS relation, ctid AS pos, xmin AS tx
        FROM ONLY public.price_bar_records AS b
        WHERE b.price_series_manifest_id = authority.price_series_manifest_id
        OFFSET 0
    ) AS bar
"""
_SCOPE = "workbench_history_inputs"


@dataclass
class _Inputs:
    owner: object
    supported: bool = True

    def savepoint(self, conn: Any, name: str | None) -> None:
        # A rollback to a savepoint can release relation locks before the final check.
        self.supported = False

    def observe(
        self, conn: Any, cursor: Any, sql: str, params: Any, context: Any, many: bool
    ) -> None:
        if not self.supported or context.execution_options.get("nexus_history_versions"):
            return
        statement = sql.lower()
        if (
            statement.lstrip().startswith(("savepoint ", "rollback "))
            or "portfolio_diagnostic_evidence_refs" in statement
            or "nexus_daily_price_revisions_valid" in statement
            or "nexus_fosun_price_bar_set_valid_at" in statement
            or "bar_set_canonical_v" in statement
            or (
                "price_bar_records" in statement
                and context.execution_options.get("nexus_single_session_bars") is not True
            )
        ):
            self.supported = False


@asynccontextmanager
async def history_inputs(session: AsyncSession) -> AsyncIterator[None]:
    """A different price reader or diagnostic expansion forbids reuse, even in a savepoint."""
    conn = (await session.connection()).sync_connection
    inputs = _Inputs(session.sync_session.get_transaction())
    session.info[_SCOPE] = inputs
    event.listen(conn, "before_cursor_execute", inputs.observe)
    event.listen(conn, "savepoint", inputs.savepoint)
    try:
        yield
    finally:
        session.info.pop(_SCOPE, None)
        event.remove(conn, "savepoint", inputs.savepoint)
        event.remove(conn, "before_cursor_execute", inputs.observe)


def inputs_supported(session: AsyncSession) -> bool:
    inputs = session.info.get(_SCOPE)
    return (
        isinstance(inputs, _Inputs)
        and inputs.owner is not None
        and inputs.owner is session.sync_session.get_transaction()
        and inputs.supported
    )


@dataclass(frozen=True)
class Versions:
    fingerprint: bytes
    clock: datetime
    xid: int
    next_read: datetime | None
    next_clock: datetime | None

    def unchanged(self, previous: "Versions", now: datetime) -> bool:
        return (
            self.fingerprint == previous.fingerprint
            and 0 <= self.xid - previous.xid < 2**31
            and self.clock >= previous.clock
            and self.clock.date() == previous.clock.date()
            and (previous.next_read is None or now < previous.next_read)
            and (previous.next_clock is None or self.clock < previous.next_clock)
        )


def _stamp(table: str) -> str:
    # Catalog identifiers must match the plain-name grammar before interpolation.
    if not fullmatch("[a-z_][a-z0-9_]{0,62}", table):
        raise ValueError("WORKBENCH_HISTORY_TABLE")
    if table == "price_bar_records":
        return _BAR_STAMP
    where = _EXIT_CUTOFF if table == "worker_heartbeats" else ""
    fields = _BOUNDARIES.get(table, ())

    def boundary(param: str) -> str:
        if not fields:
            return "NULL::timestamptz"
        parts = ", ".join(f"CASE WHEN {f} > :{param} THEN {f} END" for f in fields)
        return f"least({parts})"

    return f"""
        SELECT tableoid AS relation, ctid AS pos, xmin AS tx,
               {boundary("at")} AS next_read, {boundary("clock")} AS next_clock
        FROM ONLY public."{table}"{where}
    """


def _versions_query(tables: list[str]) -> str:
    tables = [t for t in tables if t != "portfolio_diagnostic_evidence_refs"]
    # Apply one global limit before aggregation. Never grant each branch an
    # independent full scan budget, and never compare a truncated witness.
    return f"""
        SELECT relation, count(*) AS total,
               -- Hash the complete sequence of fixed-width tid + xid pairs. An
               -- executor order change can only force a fresh proof. Avoid a
               -- global sort/spill for a detector that never trusts a mismatch.
               sha256(string_agg(pg_catalog.tidsend(pos) || pg_catalog.xidsend(tx),
                                 ''::bytea)) AS digest,
               min(next_read) AS next_read, min(next_clock) AS next_clock
        FROM ({" UNION ALL ".join(map(_stamp, tables))}
              LIMIT {_MAX_ROWS + 1}) AS visible
        GROUP BY relation ORDER BY relation
    """


async def read_versions(session: AsyncSession, now: datetime) -> Versions | None:
    catalog = (await session.execute(_CATALOG)).all()
    if not 0 < len(catalog) <= _MAX_TABLES or not all(
        supported and node and fullmatch("[a-z_][a-z0-9_]{0,62}", name)
        for name, _, node, supported in catalog
    ):
        return None
    # Authentication consumes a fresh nonce outside the business snapshot.
    tables = [row[0] for row in catalog if row[0] != "used_nonces"]
    if not _REQUIRED.issubset(tables):
        return None
    context = (await session.execute(_CONTEXT)).one()
    *identity, isolation, readonly, snapshot, heads, functions, clock = context
    if (
        isolation != "repeatable read"
        or readonly != "on"
        or heads != [CURRENT_MIGRATION_HEAD]
        or clock < now
    ):
        return None
    query = text(_versions_query(tables)).execution_options(nexus_history_versions=True)
    rows = (await session.execute(query, {"at": now, "clock": clock})).all()
    if sum(row.total for row in rows) > _MAX_ROWS:
        return None
    digest = sha256(repr((identity, heads, functions, catalog)).encode())
    for row in rows:
        digest.update(repr((row.relation, row.total, row.digest)).encode())
    return Versions(
        digest.digest(),
        clock,
        int(snapshot.split(":")[1]),
        min((row.next_read for row in rows if row.next_read), default=None),
        min((row.next_clock for row in rows if row.next_clock), default=None),
    )
