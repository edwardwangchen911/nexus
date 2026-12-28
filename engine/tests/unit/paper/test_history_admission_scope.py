from datetime import UTC, datetime
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.paper import manual_request, preparation_unknown_ack
from nexus.paper.manual_astra import RegistrationReview
from nexus.paper.recovery_history_inputs import pinned_inputs_active
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.asyncio
@pytest.mark.parametrize("registration,independent", [(True, False), (False, True), (False, False)])
async def test_pins_only_after_account_and_registration_revalidated(
    monkeypatch, registration, independent
):
    account = uuid4()
    calls = []
    review = AsyncMock(spec=RegistrationReview) if registration else None
    async with AsyncSession() as db, db.begin():

        async def lock(session, account_id):
            assert session is db and account_id == account and not pinned_inputs_active(db)
            calls.append("lock")

        async def check(session, **_):
            assert session is db and pinned_inputs_active(db) is (registration or independent)
            if review is not None:
                review.require.assert_awaited_once_with(db, account)
            calls.append("check")

        monkeypatch.setattr(manual_request, "lock_portfolio_account", lock)
        monkeypatch.setattr(manual_request, "require_manual_account_state_available", check)
        monkeypatch.setattr(preparation_unknown_ack, "require_acknowledged_native_claims", check)
        await manual_request.require_manual_account_available(
            db,
            account_id=account,
            now=datetime.now(UTC),
            _registration=review,
            _independent_history=independent,
        )
        assert calls == ["lock", "check", "check"]
        assert not pinned_inputs_active(db)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "formal,fail", [(True, "lock"), (True, "history"), (True, None), (False, None)]
)
async def test_scheduled_occupancy_precedes_history_and_scope_cannot_escape(
    monkeypatch, formal, fail
):
    account = uuid4()
    seen = []
    async with AsyncSession() as db, db.begin():

        async def lock(session, account_id):
            assert session is db and account_id == account and not pinned_inputs_active(session)
            seen.append("lock")
            if fail == "lock":
                raise ValueError("busy")

        async def ongoing(session, account_id, key):
            assert session is db and account_id == account and key == "trigger"
            assert pinned_inputs_active(session) is formal
            seen.append("ongoing")

        async def history(session, **kw):
            assert session is db and pinned_inputs_active(session)
            assert kw["account_id"] == account and kw["allow_scheduled_completion"]
            seen.append("history")
            if fail == "history":
                raise ValueError("busy")

        monkeypatch.setattr(manual_request, "lock_portfolio_account", lock)
        monkeypatch.setattr(manual_request, "_check_manual_requests", ongoing)
        monkeypatch.setattr(manual_request, "require_settled_account_cycle_history", history)
        call = manual_request.require_scheduled_account_available(
            db, account_id=account, trigger_key="trigger", formal_stage_capacity=formal
        )
        if fail:
            with pytest.raises(ValueError, match="busy"):
                await call
        else:
            await call
        assert not pinned_inputs_active(db)
        assert seen == (
            ["lock"] if fail == "lock" else ["lock", "ongoing"] + (["history"] if formal else [])
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("independent,checked", [(True, True), (True, False), (False, True)])
async def test_only_matching_capacity_read_can_supply_batch(monkeypatch, independent, checked):
    from types import SimpleNamespace

    from nexus.paper import independent_history_scope

    row = SimpleNamespace(candidate_batch_id=uuid4(), account_id=uuid4())
    batch, fresh = object(), object()
    recheck = AsyncMock(return_value=batch if checked else None)
    validate = AsyncMock(return_value=(fresh, ()))
    monkeypatch.setattr(independent_history_scope, "recheck", recheck)
    monkeypatch.setattr(manual_request, "uses_independent_manifest", lambda _: independent)
    monkeypatch.setattr(manual_request, "validate_agent_paper_candidate_batch", validate)
    now = datetime.now(UTC)
    async with AsyncSession() as db:
        result = await manual_request.preparation_batch(db, row, now=now)
        recheck.assert_awaited_once_with(db, row, now=now, for_preparation=True)
        if independent and checked:
            assert result is batch
            validate.assert_not_awaited()
        else:
            assert result is fresh
            validate.assert_awaited_once_with(
                db,
                account_id=row.account_id,
                batch_id=row.candidate_batch_id,
                independent_research=independent,
                as_of=now,
            )


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["queued", "preparing"])
async def test_preparation_shares_locked_audits_but_revalidates_claims(monkeypatch, status):
    from types import SimpleNamespace

    from nexus.paper import independent_history_scope as scope

    row = SimpleNamespace(
        contract_version=3,
        id=uuid4(),
        account_id=uuid4(),
        model_config_id=uuid4(),
        candidate_batch_id=uuid4(),
        research_profile={"daily_limit_usd": "43"},
    )
    now = datetime.now(UTC)
    history, prep, scheduled = object(), (object(),), [object()]
    view = SimpleNamespace(request_id=row.id, status=status, cycle_id=None)
    capture = AsyncMock(return_value=(history, prep, scheduled))
    state = AsyncMock()
    read = AsyncMock(return_value=view)
    claims = AsyncMock(side_effect=[None, ValueError("late receipt")])
    capacity = AsyncMock(return_value=(None, "batch"))
    monkeypatch.setattr(scope, "binding", lambda r: history)
    monkeypatch.setattr(scope, "_capture", capture)
    monkeypatch.setattr(scope, "_checked_capacity", capacity)
    monkeypatch.setattr(manual_request, "read_manual_request", read)
    monkeypatch.setattr(manual_request, "require_manual_account_state_available", state)
    monkeypatch.setattr(preparation_unknown_ack, "_require_native_claims", claims)
    async with AsyncSession() as db, db.begin():
        assert await scope.recheck(db, row, now=now, for_preparation=True) == "batch"
        state.assert_awaited_once_with(
            db, account_id=row.account_id, now=now, excluding_request_id=row.id
        )
        read.assert_awaited_once_with(db, row)
        args = claims.await_args.kwargs
        assert args["audits"] is prep and args["scheduled_audits"] is scheduled
        assert args["checked_request"] is view
        assert args["excluding_request_id"] == (row.id if status == "preparing" else None)
        with pytest.raises(ValueError, match="late receipt"):
            await scope.recheck(db, row, now=now, for_preparation=True)
        assert capture.await_count == claims.await_count == state.await_count == 2
        assert capacity.await_count == 1 and not pinned_inputs_active(db)
