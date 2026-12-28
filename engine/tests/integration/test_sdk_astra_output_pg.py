"""Frozen SDK registration and SQL predicate agree, independently of any active host."""

import asyncio
import json

import pytest
from alembic import command
from alembic.config import Config
from integration.test_isolated_v9_output_migration import definition
from nexus.agents.astra_sdk_profile import (
    register_sdk_astra_profile,
    sdk_astra_config_hash,
    sdk_astra_model_matches,
)
from nexus.agents.codex_bounded_budget import bounded_stage_config_hash
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine


@pytest.mark.asyncio
async def test_same_model_name_cannot_cross_the_platform_subscription_boundary(
    migrated_database_url,
):
    engine = create_async_engine(migrated_database_url)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as session:
            row = await register_sdk_astra_profile(session)
            assert row.config_hash == sdk_astra_config_hash()
            assert row.worst_case_cost_usd == 0
            assert sdk_astra_model_matches(row)
            assert await session.scalar(text("SELECT count(*) FROM agent_model_configs")) == 1
            for table in (
                "jobs",
                "agent_research_runs",
                "agent_portfolio_synthesis_runs",
                "agent_daily_budget_reservations",
                "portfolio_decision_runs",
            ):
                assert await session.scalar(text(f"SELECT count(*) FROM {table}")) == 0

        async with sessions.begin() as session:
            assert (await register_sdk_astra_profile(session)).id == row.id
            for change in (
                {},
                {"model_id": "gpt-5.6-terra"},
                {"config_hash": bounded_stage_config_hash()},
                {"version": "codex-sdk-chatgpt-v10-flexible-stage-budget"},
                {"max_input_tokens": 96000},
                {"max_input_tokens": 816001},
                {"max_output_tokens": 8193},
                {"max_tool_calls": 1},
                {"input_usd_per_million": 8},
                {"output_usd_per_million": 40},
                {"platform_profile": {"model": row.model_id}},
                {"platform_profile": {}},
                {"pricing_expires_at": "2027-09-03T00:00:00Z"},
                {"pricing_available_at": "2026-09-01T00:00:00Z"},
            ):
                valid = await session.scalar(
                    text("""
                        SELECT public.nexus_sdk_astra_profile_valid(
                            jsonb_populate_record(m,CAST(:change AS jsonb))
                        ) FROM public.agent_model_configs m WHERE id=:id
                    """),
                    {"id": row.id, "change": json.dumps(change)},
                )
                assert valid is (not change)
            assert (
                await session.scalar(text("SELECT public.nexus_sdk_astra_output_valid(NULL, NULL)"))
                is False
            )
    finally:
        await engine.dispose()


def test_only_the_new_formal_output_branch_is_added(migrated_database_url):
    config = Config("engine/alembic.ini")
    command.downgrade(config, "0160_pricing_cached_context")
    original = asyncio.run(definition(migrated_database_url))
    assert "nexus_sdk_astra_output_valid" not in original
    command.upgrade(config, "0161_sdk_astra_output")
    expanded = asyncio.run(definition(migrated_database_url))
    added = (
        "               public.nexus_sdk_astra_output_valid(\n"
        "                 NEW.strategy_decision_id, NEW.agent_research_output_id) OR\n"
    )
    assert expanded.count(added) == 1 and expanded.replace(added, "") == original
    assert bounded_stage_config_hash() in expanded
    assert "public.nexus_sol_formal_output_binding_valid" in expanded
    command.downgrade(config, "0160_pricing_cached_context")
    assert asyncio.run(definition(migrated_database_url)) == original
    command.upgrade(config, "head")
