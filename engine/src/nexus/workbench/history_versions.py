"""Change detector for historical display proofs in a new PostgreSQL snapshot.

A successful proof can depend on absence, uniqueness, ancestors and SQL functions.
A last event ID (or a table statistic) cannot witness those properties. Compare
the relevant visible MVCC row-version sets, including inserts and removals. No
payload, ORM identity, SQL parameter or user data leaves the current transaction.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime
from hashlib import sha256
from re import fullmatch
from typing import Any
from uuid import UUID

from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD

# Bound work and memory. Unknown layouts and oversized sets use the ordinary reader.
_MAX_TABLES = 320
_MAX_ROWS = 250_000
_MAX_RUNS = 4096
_CATALOG = text("""
    SELECT c.relname, c.oid, pg_relation_filenode(c.oid),
           c.relkind='r' AND NOT (c.relhassubclass OR c.relrowsecurity OR c.relispartition)
           AND has_table_privilege('pg_catalog.pg_locks','SELECT')
           AND has_table_privilege(c.oid,'SELECT') AND to_regclass(quote_ident(c.relname))=c.oid
    FROM pg_catalog.pg_class c
    WHERE c.relnamespace='public'::regnamespace AND c.relkind IN ('r','p','f','m')
    ORDER BY c.relname LIMIT 321
""")
# pg_locks cannot report reads rolled back by a PL/pgSQL EXCEPTION block.
# Audited through 0169. Its two new proof functions and owner branch only
# apply to paid succession. Both immutable relations are stamped in full.
# The 0165 route inputs remain fully stamped as well.
# Reaudit against a clean migration before changing this digest.
_READER_DIGEST = "d7368fbd94fa51e2dbe712af47fbb496b83d5e445af0eb7217da42eac9aae3af"
_READER_DEFINITIONS = """
    SELECT encode(sha256(convert_to(
        string_agg(signature, '' ORDER BY signature COLLATE "C"), 'UTF8')), 'hex')
    FROM (
        SELECT CASE WHEN p.prokind = 'f' THEN
            -- Only the literal timestamp in 0141 varies per installation.
            -- Keep the function signature and full catalog MVCC check.
            encode(sha256(convert_to(
                CASE WHEN proname = 'nexus_sol_price_policy_cutover'
                     AND btrim(prosrc, E' \\n\\r\\t') ~
                         '^SELECT ''[0-9TZ:+.-]{19,35}''::timestamptz$'
                THEN replace(pg_get_functiondef(p.oid), prosrc, '<cutover>')
                ELSE pg_get_functiondef(p.oid) END,
                'UTF8')), 'hex')
            ELSE 'unsupported' END AS signature
        FROM pg_catalog.pg_proc p
        WHERE p.pronamespace = 'public'::regnamespace AND p.prorettype <> 'trigger'::regtype
    ) AS readers
"""
_CONTEXT = text(f"""
    SELECT current_database(), current_user, current_schemas(true), pg_postmaster_start_time(),
           current_setting('TimeZone'), current_setting('transaction_isolation'),
           current_setting('transaction_read_only'), pg_current_snapshot()::text,
           (SELECT array_agg(version_num) FROM public.alembic_version),
           (SELECT sha256(convert_to(string_agg(oid::text||'/'||xmin::text,',' ORDER BY oid),
                                    'UTF8'))
            FROM pg_proc WHERE pronamespace='public'::regnamespace),
           ({_READER_DEFINITIONS}), current_setting('max_parallel_workers_per_gather'),
           clock_timestamp()
""")
# Only these heartbeat rows can be referenced by an archived synthesis exit.
# Its original worker started before exit, which precedes the signed receipt.
# Current worker freshness is read independently by the live overview.
_EXIT_AT = """, CASE WHEN action IN ('paper.synthesis.prepared_execution_disposed',
                                      'paper.synthesis.unknown_usage_accepted')
                      THEN occurred_at END AS exit_at"""
_EXIT_CUTOFF = """ WHERE queue='agent_paper'
                       AND started_at <= (SELECT cutoff FROM audit_summary)"""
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
# Explicitly outside the historical display graph. Keep the full catalog in
# the fingerprint and reject reuse if the reader reaches any of these tables,
# even through a view. New tables are stamped by default. Do not infer this
# list from the reads of a warm request: it skips entire historical branches.
_GUARDED_TABLES = frozenset(
    {
        "backtest_authority_publication_marks",
        "job_dependencies",
        "portfolio_diagnostic_evidence_refs",
        "portfolio_diagnostic_items",
    }
)

_REQUIRED = (
    frozenset(_BOUNDARIES)
    | _GUARDED_TABLES
    | {
        "alembic_version",
        "instrument_aliases",
        "worker_heartbeats",
        "price_bar_set_authorities",
        "price_series_manifests",
        "price_bar_records",
        "research_request_manifests",
        "research_request_members",
        "routine_budget_successions",
        "routine_budget_replacements",
    }
)

# Both identity readers resolve ticker conflicts using the database's current
# UTC day, even for historical as-of inputs. valid_to is inclusive. Keep the
# date arithmetic inside CASE so an unbounded end cannot overflow.
_TODAY = "(CAST(:clock AS timestamptz) AT TIME ZONE 'UTC')::date"
_TICKER_CLOCK = f"""
    CASE WHEN alias_type = 'ticker' THEN least(
        CASE WHEN valid_from > {_TODAY} AND valid_from <= DATE '9999-12-31'
             THEN valid_from::timestamp AT TIME ZONE 'UTC' END,
        CASE WHEN valid_to >= {_TODAY} AND valid_to < DATE '9999-12-31'
             THEN (valid_to + 1)::timestamp AT TIME ZONE 'UTC' END
    ) END
"""

# The candidate proof reads bars only through a single-session authority.
# Keep ALL versions for each eligible manifest, including extra instruments,
# duplicate observations and corrections. Authority and manifest rows themselves
# are still stamped in full. OFFSET 0 keeps this an indexed lookup per manifest.
_BAR_STAMP = """
    SELECT bar.relation, bar.pos, bar.tx, NULL::uuid AS member, NULL::timestamptz AS next_read,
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
            or any(name in statement for name in _GUARDED_TABLES)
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
    connection = await session.connection()
    # A parallel worker can release its own locks before the leader checks.
    # Set this on this transaction only, before the first business read.
    if connection.dialect.name == "postgresql":
        await connection.execute(text("SET LOCAL max_parallel_workers_per_gather = 0"))
    conn = connection.sync_connection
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

    # The whole-snapshot digest still controls all incremental reviews.
    # A separately bounded run map permits conservative partial reuse only
    # during a full read. Empty or oversized maps disable that optimization.
    shared: bytes = b""
    events: dict[UUID, str] = field(default_factory=dict, repr=False)

    def changed_runs(self, previous: "Versions", now: datetime) -> set[UUID] | None:
        if (
            not self.shared
            or self.shared != previous.shared
            or not self.events
            or not previous.events
            or not self._in_window(previous, now)
        ):
            return None
        return {
            run
            for run in self.events.keys() | previous.events.keys()
            if self.events.get(run) != previous.events.get(run)
        }

    def unchanged(self, previous: "Versions", now: datetime) -> bool:
        return self.fingerprint == previous.fingerprint and self._in_window(previous, now)

    def _in_window(self, previous: "Versions", now: datetime) -> bool:
        # Historical release is monotone across accounting days. Check the
        # actual as-of and database horizons separately, including when the
        # next cleanup, lease or model-price transition is exactly midnight.
        return (
            0 <= self.xid - previous.xid < 2**31
            and self.clock >= previous.clock
            and (previous.next_read is None or now < previous.next_read)
            and (previous.next_clock is None or self.clock < previous.next_clock)
        )


def _stamp(table: str, *, with_cutoff: bool = False) -> str:
    # Catalog identifiers must match the plain-name grammar before interpolation.
    if not fullmatch("[a-z_][a-z0-9_]{0,62}", table):
        raise ValueError("WORKBENCH_HISTORY_TABLE")
    if table == "price_bar_records":
        return _BAR_STAMP
    where = _EXIT_CUTOFF if table == "worker_heartbeats" else ""
    member = "run_id" if table == "agent_research_events" else "NULL::uuid"
    fields = _BOUNDARIES.get(table, ())

    def boundary(param: str) -> str:
        if table == "instrument_aliases" and param == "clock":
            return _TICKER_CLOCK
        if not fields:
            return "NULL::timestamptz"
        parts = ", ".join(f"CASE WHEN {f} > :{param} THEN {f} END" for f in fields)
        return f"least({parts})"

    return f"""
        SELECT tableoid AS relation, ctid AS pos, xmin AS tx, {member} AS member,
               {boundary("at")} AS next_read, {boundary("clock")} AS next_clock
               {_EXIT_AT if with_cutoff else ""}
        FROM ONLY public."{table}"{where}
    """


# Hash every fixed-width tid + xid pair in physical tuple order within
# each group. An unordered aggregate can reshuffle even unrelated groups
# when one event arrives. The shared row limit precedes this bounded sort.
_SUMMARY = """
    relation, count(*) AS total,
    sha256(string_agg(pg_catalog.tidsend(pos) || pg_catalog.xidsend(tx),
                      ''::bytea ORDER BY pos)) AS digest,
    min(next_read) AS next_read, min(next_clock) AS next_clock
"""


def _versions_query(tables: list[str]) -> str:
    tables = [t for t in tables if t not in _GUARDED_TABLES]
    budget = str(_MAX_ROWS + 1)
    prefix = ""
    if "worker_heartbeats" in tables:
        # Compute the exit cutoff during the mandatory audit scan. Materialize
        # only its single summary row. Debit exactly those rows from the shared
        # budget, including the extra row that signals an oversized snapshot.
        tables.remove("audit_events")
        prefix = f"""
            WITH audit_summary AS MATERIALIZED (
                SELECT {_SUMMARY}, max(exit_at) AS cutoff
                FROM ({_stamp("audit_events", with_cutoff=True)} LIMIT {budget}) AS events
                GROUP BY relation
            )
            SELECT relation, total, digest, next_read, next_clock, NULL::uuid AS member
            FROM audit_summary
            UNION ALL
        """
        budget += " - coalesce((SELECT total FROM audit_summary), 0)"
    return f"""
        {prefix}
        SELECT {_SUMMARY}, member
        FROM ({" UNION ALL ".join(map(_stamp, tables))}
              LIMIT {budget}) AS visible
        GROUP BY relation, member ORDER BY relation, member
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
    *identity, isolation, readonly, snapshot, heads, functions, readers, parallel, clock = context
    if (
        isolation != "repeatable read"
        or readonly != "on"
        or heads != [CURRENT_MIGRATION_HEAD]
        or readers != _READER_DIGEST
        or parallel != "0"
        or clock < now
    ):
        return None
    # Cap client memory independently of the shared SQL row budget. The
    # capacity diagnostic counts every group, not this overflow sentinel.
    limit = _MAX_TABLES + _MAX_RUNS
    query = text(_versions_query(tables) + f" LIMIT {limit + 1}").execution_options(
        nexus_history_versions=True
    )
    rows = (await session.execute(query, {"at": now, "clock": clock})).all()
    if len(rows) > limit or sum(row.total for row in rows) > _MAX_ROWS:
        return None
    digest = sha256(repr((identity, heads, functions, catalog)).encode())
    digest.update(repr((readers, sorted(_GUARDED_TABLES))).encode())
    shared = digest.copy()
    events: dict[UUID, str] = {}
    for row in rows:
        payload = repr((row.relation, row.member, row.total, row.digest)).encode()
        digest.update(payload)
        if row.member is None:
            shared.update(payload)
        else:
            events[row.member] = sha256(payload).hexdigest()
    if len(events) > _MAX_RUNS:
        return None
    return Versions(
        digest.digest(),
        clock,
        int(snapshot.split(":")[1]),
        min((row.next_read for row in rows if row.next_read), default=None),
        min((row.next_clock for row in rows if row.next_clock), default=None),
        shared.digest(),
        events,
    )
