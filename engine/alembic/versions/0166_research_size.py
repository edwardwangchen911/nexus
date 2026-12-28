"""Bind independent Responses research size to the complete explicit candidate set."""

from alembic import op
from sqlalchemy import text

revision = "0166_research_size"
down_revision = "0165_batch_reserve"
branch_labels = None
depends_on = None

_ARRAY = (
    "array_ndims(candidate_instrument_ids) = 1 AND cardinality(candidate_instrument_ids) {} "
    "AND array_position(candidate_instrument_ids, NULL) IS NULL"
)
_CHECKS = (
    (
        "agent_paper_candidate_batches",
        "candidates_bounded",
        _ARRAY.format("BETWEEN 1 AND 5"),
        _ARRAY.format(">= 1"),
    ),
    (
        "research_request_manifests",
        "member_count_valid",
        "member_count BETWEEN 1 AND 5",
        "member_count >= 1",
    ),
    ("research_request_members", "ordinal_valid", "ordinal BETWEEN 0 AND 4", "ordinal >= 0"),
)
_BASE = "OR n<>m.member_count"
_SCOPED = (
    _BASE
    + """
        OR EXISTS (SELECT FROM public.research_request_members x
                   WHERE x.manifest_id=m.id AND x.ordinal>=m.member_count)
        OR (m.member_count>5 AND (r.contract_version=3 AND r.mode='research_and_monitor'
             AND r.research_profile->>'runtime_mode'='responses'
             AND r.research_profile->'execution_policy'=jsonb_build_object(
             'version','research_manifest_v2', 'max_in_flight','member_count',
             'dispatch_order','manifest_order','first_failure','stop_at_stage_boundary')
            ) IS NOT TRUE)"""
)


def _apply(forward: bool) -> None:
    op.execute("SET LOCAL lock_timeout='5s'")
    op.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended('nexus:intraday-schema-admission:v1',0))"
    )
    conn = op.get_bind()
    definition = conn.scalar(
        text("SELECT pg_get_functiondef('public.nexus_research_manifest_complete()'::regprocedure)")
    )
    before, after = (_BASE, _SCOPED) if forward else (_SCOPED, _BASE)
    if not definition or definition.count(before) != 1 or forward and _SCOPED in definition:
        raise ValueError("UNEXPECTED_RESEARCH_SIZE_GUARD")
    # Re-adding the validated original constraints rejects an unsafe downgrade
    # atomically if a larger candidate set or manifest is already in use.
    for table, suffix, bounded, nonempty in _CHECKS:
        name = op.f(f"ck_{table}_{suffix}")
        op.drop_constraint(name, table, type_="check")
        op.create_check_constraint(name, table, nonempty if forward else bounded)
    conn.exec_driver_sql(definition.replace(before, after))


def upgrade() -> None:
    _apply(True)


def downgrade() -> None:
    _apply(False)
