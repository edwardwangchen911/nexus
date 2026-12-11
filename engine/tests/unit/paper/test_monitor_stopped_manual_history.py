"""SEC-only execution proof must not become ordinary manual admission authority."""

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from nexus.paper import manual_request, research_request


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "monitor_only, trailing_pending", [(False, False), (True, False), (True, True)]
)
async def test_unknown_execution_scope_does_not_hide_other_requests(
    monkeypatch, monitor_only, trailing_pending
):
    unknown = SimpleNamespace(id=UUID(int=1), contract_version=5)
    pending = SimpleNamespace(id=UUID(int=2), contract_version=5)
    rows = [unknown, pending] if trailing_pending else [unknown]
    session = SimpleNamespace(scalars=AsyncMock(return_value=SimpleNamespace(all=lambda: rows)))
    research = SimpleNamespace(members=[SimpleNamespace(usage_known=False)])

    async def read(_session, row):
        return SimpleNamespace(
            status="unknown" if row is unknown else "queued",
            research=research if row is unknown else None,
            code=None,
        )

    proof = AsyncMock()
    settled = AsyncMock(side_effect=ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"))
    monkeypatch.setattr(manual_request, "read_manual_request", read)
    monkeypatch.setattr(manual_request, "_require_stopped_manual_monitor_execution", proof)
    monkeypatch.setattr(research_request, "require_research_jobs_settled", settled)
    args = {"_monitor_stopped_manual_execution": True} if monitor_only else {}
    call = manual_request.require_manual_request_history(
        session, account_id=UUID(int=3), now=datetime(2026, 12, 11, tzinfo=UTC), **args
    )
    if not monitor_only or trailing_pending:
        with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
            await call
    else:
        await call
    assert proof.await_count == int(monitor_only)
    assert settled.await_count == int(not monitor_only)


@pytest.mark.asyncio
async def test_monitor_scope_never_swallows_incomplete_execution_proof(monkeypatch):
    row = SimpleNamespace(id=UUID(int=1), contract_version=5)
    session = SimpleNamespace(scalars=AsyncMock(return_value=SimpleNamespace(all=lambda: [row])))
    monkeypatch.setattr(
        manual_request,
        "read_manual_request",
        AsyncMock(
            return_value=SimpleNamespace(
                status="unknown",
                research=SimpleNamespace(members=[SimpleNamespace(usage_known=False)]),
            )
        ),
    )
    monkeypatch.setattr(
        manual_request,
        "_require_stopped_manual_monitor_execution",
        AsyncMock(side_effect=ValueError("STAGED_TERMINAL_PROOF_INVALID")),
    )
    with pytest.raises(ValueError, match="STAGED_TERMINAL_PROOF_INVALID"):
        await manual_request.require_manual_request_history(
            session,
            account_id=UUID(int=3),
            now=datetime(2026, 12, 11, tzinfo=UTC),
            _monitor_stopped_manual_execution=True,
        )


@pytest.mark.asyncio
async def test_existing_preparation_close_keeps_its_own_proof(monkeypatch):
    from nexus.paper import manual_preparation_close

    row = SimpleNamespace(id=UUID(int=1), contract_version=5)
    session = SimpleNamespace(scalars=AsyncMock(return_value=SimpleNamespace(all=lambda: [row])))
    monkeypatch.setattr(
        manual_request,
        "read_manual_request",
        AsyncMock(return_value=SimpleNamespace(status="unknown", research=None, code=None)),
    )
    native = AsyncMock(side_effect=AssertionError("not a native execution"))
    prior = AsyncMock(return_value=True)
    monkeypatch.setattr(manual_request, "_require_stopped_manual_monitor_execution", native)
    monkeypatch.setattr(manual_preparation_close, "preparation_closed", prior)
    await manual_request.require_manual_request_history(
        session,
        account_id=UUID(int=3),
        now=datetime(2026, 12, 11, tzinfo=UTC),
        _monitor_stopped_manual_execution=True,
    )
    native.assert_not_called()
    prior.assert_awaited_once()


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
        id=UUID(int=20), contract_version=3, research_profile={"runtime_mode": "responses"}
    )
    view = SimpleNamespace(status="unknown", research=SimpleNamespace(members=members))
    session = SimpleNamespace(scalar=AsyncMock(return_value=True))
    monkeypatch.setattr(research_request, "require_research_jobs_settled", AsyncMock())

    async def route(_session, job_id):
        return {"platform_binding": job_id == members[0].job_id or known_route}

    async def proof(_session, *, run_id, **kwargs):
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
    call = manual_request._require_stopped_manual_monitor_execution(
        session, row, view, now=datetime(2026, 12, 11, tzinfo=UTC)
    )
    if known_route and known_proof:
        await call
    else:
        with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
            await call
