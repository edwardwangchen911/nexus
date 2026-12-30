"""A stop during SDK setup is proven uncalled, unlike a lost in-flight response."""

import json

import pytest
from nexus.agents import codex_sdk, codex_staged
from nexus.agents.committee import ROLE_ORDER
from nexus.agents.responses_budget import UsageSnapshot
from unit.agents.test_codex_sdk import _authority, _sdk, _staged_batch, _tools


@pytest.mark.asyncio
@pytest.mark.parametrize("completed_research", [False, True])
async def test_peer_stop_during_sdk_setup_retains_known_usage_without_new_turn(
    monkeypatch, completed_research
):
    request, evidence, prompts = _authority()
    client, thread, response, _ = _sdk(monkeypatch)
    response.final_response = json.dumps(_staged_batch("research", ROLE_ORDER[:5]))
    committee = codex_staged.StagedCodexCommittee(prompts=prompts, tools=_tools())
    if completed_research:
        for role in ROLE_ORDER[:5]:
            await committee.analyze(role, request, evidence, prompts[role])
    prior = committee.usage
    prior_calls = thread.run.await_count
    stopped = False
    account = client.account.return_value

    async def account_with_peer_failure(**_):
        nonlocal stopped
        stopped = True
        return account

    def guard():
        if stopped:
            raise codex_sdk.CodexInvocationError(
                "CODEX_RESEARCH_STOPPED",
                provider_call_started=False,
                usage=UsageSnapshot(),
            )

    client.account.side_effect = account_with_peer_failure
    committee.dispatch_guard = guard
    role = "bear" if completed_research else "orchestrator"
    with pytest.raises(codex_sdk.CodexInvocationError) as caught:
        await committee.analyze(role, request, evidence, prompts[role])
    assert thread.run.await_count == prior_calls
    assert caught.value.provider_call_started is False
    assert caught.value.reason == "CODEX_RESEARCH_STOPPED"
    assert committee.failure_reason == "model_research_stopped"
    assert committee.usage.input_tokens == prior.input_tokens
    assert committee.usage.output_tokens == prior.output_tokens
    assert committee.usage.provider_calls == prior.provider_calls
    assert tuple(committee._outputs) == (ROLE_ORDER[:5] if completed_research else ())


@pytest.mark.asyncio
@pytest.mark.parametrize("invalid", ["incomplete", "usage_missing"])
async def test_response_failure_stops_peers_before_blocked_cleanup(monkeypatch, invalid):
    import asyncio
    from datetime import UTC, datetime
    from uuid import uuid4

    from nexus.agents.research_dispatch import ResearchDispatch, dispatch_member
    from nexus.paper.manual_request import ResearchManifestView, ResearchMemberView

    run_id = uuid4()
    state = ResearchDispatch(
        uuid4(),
        ResearchManifestView(
            manifest_id=uuid4(),
            manifest_hash="a" * 64,
            research_as_of=datetime.now(UTC),
            members=[
                ResearchMemberView(
                    instrument_id=uuid4(),
                    run_id=run_id,
                    job_id=uuid4(),
                    status="prepared",
                    quality=None,
                    usage_known=False,
                )
            ],
        ),
    )
    state.start(run_id)
    client, _, response, _ = _sdk(monkeypatch)
    if invalid == "incomplete":
        response.final_response = ""
    else:
        response.usage = None
    closing = asyncio.Event()
    release = asyncio.Event()

    async def close():
        closing.set()
        await release.wait()

    client.close.side_effect = close
    with dispatch_member(state, run_id):
        task = asyncio.create_task(codex_sdk.invoke_codex({}))
        try:
            await asyncio.wait_for(closing.wait(), 30)
            assert state.stopped, (
                "invalid response was known before cleanup but peers stayed enabled"
            )
        finally:
            release.set()
            with pytest.raises(codex_sdk.CodexInvocationError):
                await task


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_at", ["body", "commit"])
async def test_worker_failure_stops_peers_before_session_cleanup(monkeypatch, failure_at):
    import asyncio
    from datetime import UTC, datetime
    from unittest.mock import AsyncMock
    from uuid import uuid4

    from nexus.agents.research_dispatch import ResearchDispatch, dispatch_member
    from nexus.jobs import worker
    from nexus.jobs.models import QueueName
    from nexus.jobs.registry import JobRegistry
    from nexus.paper.manual_request import ResearchManifestView, ResearchMemberView

    run_id = uuid4()
    state = ResearchDispatch(
        uuid4(),
        ResearchManifestView(
            manifest_id=uuid4(),
            manifest_hash="a" * 64,
            research_as_of=datetime.now(UTC),
            members=[
                ResearchMemberView(
                    instrument_id=uuid4(),
                    run_id=run_id,
                    job_id=uuid4(),
                    status="prepared",
                    quality=None,
                    usage_known=False,
                )
            ],
        ),
    )
    state.start(run_id)
    cleaning = asyncio.Event()
    release = asyncio.Event()

    class Transaction:
        async def __aenter__(self):
            return self

        async def __aexit__(self, kind, error, traceback):
            if kind is None and failure_at == "commit":
                raise RuntimeError("synthetic_commit_failure")

    from sqlalchemy import create_engine

    engine = create_engine("sqlite://")

    class Session:
        def get_bind(self):
            return engine

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            cleaning.set()
            await release.wait()

        def begin(self):
            return Transaction()

    for name in ("upsert_worker_heartbeat", "reclaim_expired_jobs", "claim_next_job"):
        monkeypatch.setattr(worker, name, AsyncMock(return_value=None))

    async def preclaim(_):
        if failure_at == "body":
            raise RuntimeError("synthetic_body_failure")

    now = datetime.now(UTC)
    with dispatch_member(state, run_id):
        task = asyncio.create_task(
            worker.run_job_worker_once(
                Session,
                registry=JobRegistry(),
                queue=QueueName.AGENT_PAPER,
                worker_id="synthetic",
                worker_started_at=now,
                process_version="test",
                migration_head="test",
                clock=lambda: now,
                preclaim_guard=preclaim,
            )
        )
        try:
            await asyncio.wait_for(cleaning.wait(), 30)
            assert state.stopped
            with pytest.raises(codex_sdk.CodexInvocationError, match="CODEX_RESEARCH_STOPPED"):
                state.guard()
        finally:
            release.set()
            with pytest.raises(RuntimeError, match=f"synthetic_{failure_at}_failure"):
                await task


@pytest.mark.asyncio
@pytest.mark.parametrize("timer_expiry", [True, False])
async def test_real_timer_expiry_stops_dispatch_before_cleanup(monkeypatch, timer_expiry):
    import asyncio
    from datetime import UTC, datetime
    from uuid import uuid4

    from nexus.agents.research_dispatch import ResearchDispatch, dispatch_member
    from nexus.paper.manual_request import ResearchManifestView, ResearchMemberView

    run_id = uuid4()
    state = ResearchDispatch(
        uuid4(),
        ResearchManifestView(
            manifest_id=uuid4(),
            manifest_hash="a" * 64,
            research_as_of=datetime.now(UTC),
            members=[
                ResearchMemberView(
                    instrument_id=uuid4(),
                    run_id=run_id,
                    job_id=uuid4(),
                    status="prepared",
                    quality=None,
                    usage_known=False,
                )
            ],
        ),
    )
    state.start(run_id)
    client, thread, response, _ = _sdk(monkeypatch)
    submitted, closing, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    timers = []
    direct_timeout = asyncio.Event()
    timeout = asyncio.timeout

    def capture_timer(seconds):
        timer = timeout(seconds)
        timers.append(timer)
        return timer

    async def run(*_, **__):
        submitted.set()
        if not timer_expiry:
            await direct_timeout.wait()
            raise TimeoutError("synthetic SDK timeout")
        await release.wait()
        return response

    async def close():
        closing.set()
        await release.wait()

    monkeypatch.setattr(asyncio, "timeout", capture_timer)
    thread.run.side_effect = run
    client.close.side_effect = close
    with dispatch_member(state, run_id):
        task = asyncio.create_task(codex_sdk.invoke_codex({}))
        try:
            await asyncio.wait_for(submitted.wait(), 30)
            # Expire the real asyncio timer after actual submission, without a
            # short wall-clock assumption or replacing it with a fake exception.
            if timer_expiry:
                timers[0].reschedule(asyncio.get_running_loop().time())
            else:
                direct_timeout.set()
            await asyncio.wait_for(closing.wait(), 30)
            assert state.stopped, "timer expiry was known while peers stayed enabled"
            assert state.first_error is not None
            assert state.first_error.reason == "CODEX_TIMEOUT"
            with pytest.raises(codex_sdk.CodexInvocationError, match="CODEX_RESEARCH_STOPPED"):
                state.guard()
        finally:
            release.set()
            with pytest.raises(codex_sdk.CodexInvocationError, match="CODEX_TIMEOUT"):
                await task


@pytest.mark.asyncio
async def test_first_failure_trace_keeps_origin_and_order(caplog):
    import logging
    from datetime import UTC, datetime
    from uuid import uuid4

    from nexus.agents.research_dispatch import (
        ResearchDispatch,
        dispatch_member,
        stop_current_dispatch,
    )
    from nexus.paper.manual_request import ResearchManifestView, ResearchMemberView

    runs = [uuid4(), uuid4()]
    state = ResearchDispatch(
        uuid4(),
        ResearchManifestView(
            manifest_id=uuid4(),
            manifest_hash="a" * 64,
            research_as_of=datetime.now(UTC),
            members=[
                ResearchMemberView(
                    instrument_id=uuid4(),
                    run_id=run,
                    job_id=uuid4(),
                    status="prepared",
                    quality=None,
                    usage_known=False,
                )
                for run in runs
            ],
        ),
    )
    caplog.set_level(logging.INFO, logger="nexus.research_dispatch")
    for run in runs:
        state.start(run)
    original = codex_sdk.CodexInvocationError("CODEX_TIMEOUT")
    with dispatch_member(state, runs[0]):
        stop_current_dispatch(original)
    with dispatch_member(state, runs[1]):
        stop_current_dispatch(codex_sdk.CodexInvocationError("CODEX_RESEARCH_STOPPED"))
    assert state.first_error is original
    assert state.first_failure_run == runs[0]
    rows = [json.loads(record.message) for record in caplog.records]
    assert [row["event"] for row in rows] == ["slot_acquired", "slot_acquired", "first_failure"]
    assert [row["sequence"] for row in rows] == [1, 2, 3]
    assert rows[-1]["code"] == "CODEX_TIMEOUT"
    assert [row["monotonic_ns"] for row in rows] == sorted(row["monotonic_ns"] for row in rows)
    assert all(
        set(row) <= {"event", "sequence", "monotonic_ns", "request_id", "run_id", "code", "stage"}
        for row in rows
    )


@pytest.mark.asyncio
async def test_first_failure_empty_notice_only_origin_can_fill_cause(caplog):
    import logging
    from datetime import UTC, datetime
    from uuid import uuid4

    from nexus.agents.research_dispatch import ResearchDispatch
    from nexus.paper.manual_request import ResearchManifestView, ResearchMemberView

    runs = [uuid4(), uuid4()]
    state = ResearchDispatch(
        uuid4(),
        ResearchManifestView(
            manifest_id=uuid4(),
            manifest_hash="a" * 64,
            research_as_of=datetime.now(UTC),
            members=[
                ResearchMemberView(
                    instrument_id=uuid4(),
                    run_id=run,
                    job_id=uuid4(),
                    status="prepared",
                    quality=None,
                    usage_known=False,
                )
                for run in runs
            ],
        ),
    )
    caplog.set_level(logging.INFO, logger="nexus.research_dispatch")
    state.stop(runs[0])
    state.stop(runs[1], RuntimeError("secondary"))
    assert state.first_error is None
    original = codex_sdk.CodexInvocationError("CODEX_TIMEOUT")
    state.stop(runs[0], original)
    assert state.first_error is original and state.first_failure_run == runs[0]
    state.stop(runs[0], RuntimeError("later cleanup"))
    assert state.first_error is original
    rows = [json.loads(record.message) for record in caplog.records]
    assert [row["event"] for row in rows] == ["first_failure", "first_failure_cause"]
    assert rows[0]["sequence"] == 1 and rows[1]["sequence"] == 2
    assert rows[1]["run_id"] == rows[0]["run_id"] == str(runs[0])


def test_frozen_dispatch_policy_binds_manifest_and_retains_legacy_ceiling():
    from types import SimpleNamespace
    from uuid import uuid4

    from nexus.agents.research_dispatch import (
        ResearchDispatch,
        manifest_policy,
        two_flight_policy,
        uses_dispatch,
    )

    for count in (1, 2, 3, 4, 5):
        members = [SimpleNamespace(run_id=uuid4()) for _ in range(count)]
        for policy in (two_flight_policy(), manifest_policy()):
            profile = {"runtime_mode": "responses", "execution_policy": policy}
            assert uses_dispatch(profile)
            state = ResearchDispatch(
                uuid4(), SimpleNamespace(members=members), by_manifest=policy == manifest_policy()
            )
            for i, m in enumerate(members):
                if policy == two_flight_policy() and i >= 2:
                    with pytest.raises(ValueError, match="RESEARCH_DISPATCH_INVALID"):
                        state.start(m.run_id)
                else:
                    state.start(m.run_id)
            assert len(state.active) == (min(2, count) if policy == two_flight_policy() else count)
    for runtime, policy in (
        ("codex_sdk", manifest_policy()),
        ("responses", {**manifest_policy(), "max_in_flight": 100}),
        ("responses", {**two_flight_policy(), "max_in_flight": 3}),
    ):
        with pytest.raises(ValueError, match="MANUAL_CONFIGURATION_UNAVAILABLE"):
            uses_dispatch(dict(runtime_mode=runtime, execution_policy=policy))


@pytest.mark.asyncio
@pytest.mark.parametrize("completed_roles", [5, 7])
async def test_stop_preserves_cached_roles_and_skips_next_stage_input(monkeypatch, completed_roles):
    request, evidence, prompts = _authority()
    sent = []

    async def invoke(payload, **kwargs):
        sent.append(payload["stage"])
        return json.dumps(
            _staged_batch(payload["stage"], payload["requested_roles"])
        ), UsageSnapshot(input_tokens=300, output_tokens=80, provider_calls=1)

    monkeypatch.setattr(codex_staged, "invoke_codex", invoke)
    committee = codex_staged.StagedCodexCommittee(prompts=prompts, tools=_tools())
    for role in ROLE_ORDER[: completed_roles - 1]:
        await committee.analyze(role, request, evidence, prompts[role])
    prior = committee.usage

    def stopped():
        raise codex_sdk.CodexInvocationError("CODEX_RESEARCH_STOPPED", provider_call_started=False)

    def no_input(**kwargs):
        pytest.fail("stopped dispatch must not construct the next input")

    committee.dispatch_guard = stopped
    monkeypatch.setattr(committee, "build_stage_request", no_input)
    cached, next_role = ROLE_ORDER[completed_roles - 1 : completed_roles + 1]
    assert await committee.analyze(cached, request, evidence, prompts[cached])
    with pytest.raises(codex_sdk.CodexInvocationError) as caught:
        await committee.analyze(next_role, request, evidence, prompts[next_role])
    assert caught.value.provider_call_started is False
    assert committee.failure_reason == "model_research_stopped"
    assert committee.usage == prior
    assert sent == (["research"] if completed_roles == 5 else ["research", "critique"])
