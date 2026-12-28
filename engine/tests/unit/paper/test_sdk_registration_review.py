"""A configured manual queue can review a release, never sign one or run the SDK."""

from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from nexus.paper import sdk_crossday as gate
from nexus.paper import sdk_execution_loss as loss
from nexus.paper.manual_astra import RegistrationReview
from nexus.paper.manual_request import require_settled_account_cycle_history
from nexus.settings import AgentRuntimeMode

from engine.tests.unit.paper.test_sdk_disposition_display import (
    ACCOUNT,
    BATCH,
    CYCLE,
    MODEL,
    NOW,
    _db,
)


def _review(**settings):
    db = _db()
    cfg = db.info["engine_settings"].model_copy(update=settings)
    db.info["engine_settings"] = cfg
    tx = object()
    db.sync_session = SimpleNamespace(get_transaction=lambda: tx)
    db.in_nested_transaction = lambda: False
    return db, RegistrationReview(tx, cfg, ACCOUNT, BATCH, MODEL, NOW)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        {"agent_runtime_mode": AgentRuntimeMode.RESPONSES},
        {"agent_daily_budget_usd": Decimal("44")},
        {"agent_paper_account_id": BATCH},
        {"agent_paper_candidate_batch_id": MODEL},
        {"agent_paper_formal_model_config_id": None},
        {"openai_reasoning_model": "gpt-6.3-astra"},
        {"provider_jobs_enabled": True},
        {"agent_paper_manual_enabled": False},
        {"formal_budget_protection_enabled": True},
    ],
)
async def test_only_configured_queue_is_eligible(change):
    db, review = _review(**change)
    with pytest.raises(ValueError, match=loss.BLOCKED):
        await review.require(db, ACCOUNT)


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["other_tx", "nested", "settings", "read_only", "wrong_account"])
async def test_proof_cannot_be_borrowed_by_another_transaction(case):
    db, review = _review()
    if case == "other_tx":
        review = replace(review, transaction=object())
    if case == "nested":
        db.in_nested_transaction = lambda: True
    if case == "settings":
        db.info["engine_settings"] = review.settings.model_copy()
    if case == "read_only":
        db.scalar.return_value = False
    with pytest.raises(ValueError, match=loss.BLOCKED):
        await review.require(db, BATCH if case == "wrong_account" else ACCOUNT)


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["missing", "unsigned", "later_release", "later_loss", "signed"])
async def test_queue_requires_prior_release_and_locked_reverification(monkeypatch, case):
    db, review = _review()
    original = SimpleNamespace(occurred_at=NOW, created_at=NOW)
    release = SimpleNamespace(occurred_at=NOW, created_at=NOW)
    if case == "later_loss":
        original.created_at += timedelta(seconds=1)
    if case == "later_release":
        release.occurred_at += timedelta(seconds=1)
    rows = (
        None if case == "missing" else original,
        None if case in {"missing", "unsigned"} else release,
    )
    monkeypatch.setattr(gate, "_events", AsyncMock(return_value=rows))
    verify = AsyncMock(return_value=(CYCLE, "proof"))
    monkeypatch.setattr(gate, "_verify", verify)
    if case == "signed":
        assert await gate.registration_disposed_cycle(db, ACCOUNT, review) == CYCLE
        verify.assert_awaited_once_with(
            db, ACCOUNT, original, release, write=True, registration=review
        )
    elif case == "missing":
        assert await gate.registration_disposed_cycle(db, ACCOUNT, review) is None
        verify.assert_not_awaited()
    else:
        with pytest.raises(ValueError, match=loss.BLOCKED):
            await gate.registration_disposed_cycle(db, ACCOUNT, review)
        verify.assert_not_awaited()


@pytest.mark.asyncio
async def test_review_preserves_evidence_and_cannot_attest_for_host(monkeypatch):
    db, review = _review()
    original = NOW - timedelta(days=1)
    source = loss.SourceExit(UUID(int=5), "a" * 40, "b" * 64, original - timedelta(hours=1))
    run = UUID(int=6)
    facts = {**source.fields(), "run": str(run)}
    event = SimpleNamespace(
        schema_version=loss.SCHEMA,
        actor_id="local-research-maintenance",
        payload={**facts, "precondition": "c" * 64},
        created_at=original,
        occurred_at=original,
    )
    db.scalars = AsyncMock(return_value=[event])
    canonical = AsyncMock()
    monkeypatch.setattr(loss, "_require_canonical_audit_event", canonical)
    reader = AsyncMock(return_value=facts)
    monkeypatch.setattr(loss, "_execution_facts", reader)
    args = dict(account=ACCOUNT, cycle_id=CYCLE, expected_source=source, now=NOW)
    with pytest.raises(ValueError, match=loss.BLOCKED):
        await loss.read_execution_loss(db, **args)
    reader.assert_not_awaited()
    assert await loss._read_loss(db, **args, display_at=None, registration=review) == run
    canonical.assert_awaited_with(db, event)
    reader.assert_awaited_once_with(
        db, account=ACCOUNT, cycle_id=CYCLE, source=source, now=original, closed=True
    )
    reader.return_value = {**facts, "run": str(UUID(int=7))}
    with pytest.raises(ValueError, match=loss.BLOCKED):
        await loss._read_loss(db, **args, display_at=None, registration=review)


@pytest.mark.asyncio
async def test_review_cannot_sign_or_schedule():
    db, review = _review()
    with pytest.raises(ValueError, match=loss.BLOCKED):
        await gate._facts(
            db, ACCOUNT, CYCLE, None, None, NOW, write=True, signing=True, registration=review
        )
    with pytest.raises(ValueError, match=loss.BLOCKED):
        await require_settled_account_cycle_history(
            db, account_id=ACCOUNT, allow_scheduled_completion=True, _registration=review
        )
