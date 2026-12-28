"""Exercise actual ORM query reuse without requiring any server."""

from hashlib import sha256
from types import SimpleNamespace
from uuid import uuid4

import pytest
from nexus.agents.execution_authority import ROLE_ORDER, _hash, load_frozen_prompts
from nexus.paper.recovery_history_inputs import locked_research_inputs
from nexus.persistence.models.agents import AgentPromptVersionRecord as Prompt
from sqlalchemy import create_engine, event, select
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.asyncio
async def test_only_complete_prompt_inputs_are_pinned_and_checks_stay_live():
    engine = create_engine("sqlite://")
    ids = {role: uuid4() for role in ROLE_ORDER}
    digest = sha256(b"prompt").hexdigest()
    manifest = {
        role: {"id": str(key), "version": "v1", "content_hash": digest} for role, key in ids.items()
    }
    first = ROLE_ORDER[0]
    run = SimpleNamespace(
        prompt_version_id=ids[first], prompt_manifest=manifest, prompt_hash=_hash(manifest)
    )
    with engine.begin() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE agent_prompt_versions (id TEXT PRIMARY KEY, role TEXT, version TEXT,"
            " content_hash TEXT, content TEXT, release_channel TEXT, created_at TEXT)"
        )
        conn.exec_driver_sql(
            "INSERT INTO agent_prompt_versions VALUES (?, ?, 'v1', ?, 'prompt', 'active',"
            " '2026-01-01 00:00:00+00:00')",
            [(key.hex, role, digest) for role, key in ids.items()],
        )
    queries = []
    event.listen(engine, "before_cursor_execute", lambda *args: queries.append(args[2]))
    async with AsyncSession() as db, db.begin():
        db.sync_session.bind = engine
        with locked_research_inputs(db):
            for _ in range(2):
                assert await load_frozen_prompts(db, run)
            manifest[first]["version"] = "v2"
            run.prompt_hash = _hash(manifest)
            assert await load_frozen_prompts(db, run) is None
            assert len(queries) == 1
            # Neither a partial positive response nor a duplicate key list is reusable.
            for batch in ([ids[first], uuid4()], [ids[first]] * 2):
                for _ in range(2):
                    assert (
                        len((await db.scalars(select(Prompt).where(Prompt.id.in_(batch)))).all())
                        == 1
                    )
            assert len(queries) == 5
            query = select(Prompt).where(Prompt.id.in_(list(reversed(ids.values()))))
            for _ in range(2):
                assert len((await db.scalars(query)).all()) == len(ids)
            assert len(queries) == 6
            await db.scalars(query.execution_options(populate_existing=True))
            await db.scalars(query)
            assert len(queries) == 8
        await db.scalars(query)
        assert len(queries) == 9
