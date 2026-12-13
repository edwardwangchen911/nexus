"""SEC-only execution proof must not become ordinary manual admission authority."""

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from nexus.paper import manual_request, research_request


@pytest.mark.asyncio
@pytest.mark.parametrize("known_route, known_proof", [(True, True), (False, True), (True, False)])
async def test_mixed_manifest_checks_known_member_native_proof(
    monkeypatch, known_route, known_proof
):
    from nexus.agents.research_stages import proof as proofs
    from nexus.agents.research_stages import routes

    members = [
        SimpleNamespace(run_id=UUID(int=n), job_id=UUID(int=n + 10), usage_known=n == 2)
        for n in (1, 2)
    ]
    row = SimpleNamespace(
        id=UUID(int=20), contract_version=5, research_profile={"runtime_mode": "responses"}
    )
    view = SimpleNamespace(status="unknown", research=SimpleNamespace(members=members))
    session = SimpleNamespace(scalar=AsyncMock(return_value=True))
    settled = AsyncMock()
    monkeypatch.setattr(research_request, "require_research_jobs_settled", settled)

    async def route(_session, job_id):
        return {"platform_binding": job_id == members[0].job_id or known_route}

    async def proof(_session, *, run_id, **kwargs):
        assert kwargs["expected_owner"] == (row.id, "independent")
        assert kwargs["expected_job_id"] == next(m.job_id for m in members if m.run_id == run_id)
        known = run_id == members[1].run_id and known_proof
        return SimpleNamespace(
            known=known,
            budget_settled=known,
            cleanup_confirmed=True,
            empty_authorizations=False,
            orphan=False,
        )

    monkeypatch.setattr(routes, "_selected_route_row", route)
    monkeypatch.setattr(proofs, "read_terminal_proof", proof)
    now = datetime(2026, 12, 11, tzinfo=UTC)
    call = manual_request._require_stopped_manual_monitor_execution(session, row, view, now=now)
    if known_route and known_proof:
        await call
    else:
        with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
            await call

    settled.assert_awaited_once_with(
        session, row=row, view=view.research, now=now, allow_unknown_usage=True
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "version, mode",
    [(3, "research_only"), (4, "research_only"), (6, "research_only"), (5, "research_and_monitor")],
)
async def test_manual_hold_rejects_other_contracts_before_reading_proof(monkeypatch, version, mode):
    from nexus.paper import manual_unknown_hold as hold

    session = SimpleNamespace(scalar=AsyncMock(return_value="on"))
    request = SimpleNamespace(contract_version=version, mode=mode)
    monkeypatch.setattr(hold, "load_independent_request", AsyncMock(return_value=request))
    read_request = AsyncMock()
    monkeypatch.setattr(hold, "read_manual_request", read_request)
    with pytest.raises(ValueError, match=hold.INVALID):
        await hold.closed_manual_proof(
            session,
            account_id=UUID(int=1),
            request_id=UUID(int=2),
            now=datetime(2026, 12, 11, tzinfo=UTC),
        )
    read_request.assert_not_awaited()
