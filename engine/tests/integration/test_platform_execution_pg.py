"""Full normal native executor with only the HTTP provider replaced; no real calls."""

import json
from argparse import Namespace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID

import httpx
import pytest
from integration.test_comparison_execution_pg import stage_response
from integration.test_platform_funding_pg import funding_fixture
from integration.test_platform_producer_pg import setup
from nexus.agents.comparison_execution import execute_comparison_position
from nexus.agents.platform_schema import CURRENT_PLATFORM_UNITS_VERSION
from nexus.agents.platform_usage import CURRENT_PLATFORM_PRICE_VERSION, PLATFORM_PRICE_VERSION
from nexus.agents.research_stages.proof import read_terminal_proof
from nexus.persistence.models.agents import AgentDailyBudgetReservationRecord
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings
from sqlalchemy import select, text
from unit.agents.test_http_stage_lifecycle import Body, terminal


@pytest.mark.asyncio
@pytest.mark.parametrize("explicit_spend", [False, True], ids=["gift", "explicit-spend"])
@pytest.mark.parametrize(
    "mode",
    [
        "complete",
        "changed_key",
        "missing_cache",
        "wait_key",
        "wait_proof",
        "wait_console",
        "wait_price",
        "wait_authorization",
    ],
)
async def test_three_full_native_chains_share_actual_cache_fees_and_no_sdk(
    migrated_database_url,
    monkeypatch,
    tmp_path,
    mode,
    explicit_spend,
    price_version=PLATFORM_PRICE_VERSION,
    purpose=None,
    review_case="insufficient",
    authorization_refusal=None,
):
    settings = EngineSettings(
        database_url=migrated_database_url, agent_daily_budget_usd=Decimal(20)
    )
    f = session_factory(settings)
    source, prepared, m, model, old, protected = await setup(
        f,
        monkeypatch,
        source_kind="SEC",
        price_version=price_version,
        purpose=purpose,
        units_version=CURRENT_PLATFORM_UNITS_VERSION,
    )
    m, funding = await funding_fixture(f, m, tmp_path, monkeypatch, explicit_spend=explicit_spend)
    if m.purpose == "platform-qualification-v1":
        from nexus.agents.comparison_registration import register_comparison

        async with f.begin() as session:
            await register_comparison(session, m, allow_new_round=True)
    from nexus.agents import codex_staged

    async def forbidden(*a, **k):
        raise AssertionError("Platform must never fall back to SDK")

    monkeypatch.setattr(codex_staged, "invoke_codex", forbidden)
    if authorization_refusal is not None:
        from nexus.agents.research_stages.protocol import ProtocolRejected, StagedProtocol

        authorize = StagedProtocol.authorize

        async def reject_third_stage(self, claim, **kwargs):
            if kwargs["stage"] == 3:
                raise ProtocolRejected(authorization_refusal)
            return await authorize(self, claim, **kwargs)

        monkeypatch.setattr(StagedProtocol, "authorize", reject_third_stage)
    if mode.startswith("wait_"):
        from nexus.agents import platform_funding
        from nexus.ops.platform_credentials import PLATFORM_KEY_PATH

        check_funding = platform_funding.require_platform_funding
        expired_at_send = [False]
        if mode in ("wait_price", "wait_authorization"):
            from nexus.agents import comparison_execution as execution_clock

            class SendBoundaryClock:
                @staticmethod
                def now(tz):
                    value = datetime.now(tz)
                    if expired_at_send[0]:
                        expired_at_send[0] = False
                        return value + (
                            timedelta(days=2) if mode == "wait_price" else timedelta(hours=1)
                        )
                    return value

            monkeypatch.setattr(execution_clock, "datetime", SendBoundaryClock)

        async def change_while_qualifying(session, manifest, funding, **kwargs):
            await check_funding(session, manifest, funding, **kwargs)
            if kwargs.get("required_valid_until") is not None:
                # This is after the native pre-send loader and its async DB
                # checks, before the owning transaction exits and HTTP sends.
                if mode in ("wait_price", "wait_authorization"):
                    expired_at_send[0] = True
                elif mode == "wait_key":
                    (tmp_path / PLATFORM_KEY_PATH).write_text("synthetic-key-changed-during-wait")
                else:
                    path = tmp_path / ("funding.json" if mode == "wait_proof" else "console.txt")
                    path.write_text(path.read_text() + "\n")

        monkeypatch.setattr(platform_funding, "require_platform_funding", change_while_qualifying)
    seen = []
    clients = []
    wires = []

    async def handle(request):
        async with f() as s:
            assert (
                await s.scalar(
                    text(
                        "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() "
                        "AND pid<>pg_backend_pid() AND xact_start IS NOT NULL"
                    )
                )
                == 0
            )
        assert request.headers["authorization"] == "Bearer synthetic-platform-native-funding"
        if explicit_spend:
            assert "openai-project" not in request.headers
            assert "openai-organization" not in request.headers
        else:
            assert request.headers["openai-project"] == "proj-fixture"
        body = json.loads(request.content)
        wires.append(body)
        payload = json.loads(body["input"][1]["content"])
        if payload["stage"] == "research":
            forms = body["text"]["format"]["schema"]["$defs"]["DisclosureReviewCondition"][
                "properties"
            ]["forms"]
            assert "prefixItems" not in forms
            assert forms["items"] == {"type": "string", "enum": ["8-K", "8-K/A"]}
            assert forms["minItems"] == forms["maxItems"] == 2
        if mode.startswith("http_"):
            # Observe the actual requested stage even when no answer is generated.
            seen.append(("platform", payload["stage"]))
            return httpx.Response(
                int(mode.removeprefix("http_")),
                headers={"content-type": "application/json"},
                stream=Body(
                    b'{"error":{"code":"insufficient_quota","message":"PRIVATE_SENTINEL"}}'
                ),
            )
        answer = stage_response(payload, "platform", seen)
        if review_case != "insufficient":
            if payload["stage"] == "critique":
                for role in answer["roles"]:
                    if role["role"] == "evidence_audit":
                        role["vote"] = "oppose" if review_case == "veto" else "support"
            elif payload["stage"] == "synthesis":
                assessment = answer["synthesis_assessment"]
                assessment["review_conclusion"] = (
                    "sufficient" if review_case in {"sufficient", "veto"} else "limited"
                )
                for review in assessment["reviews"]:
                    review.update(resolved=True, missing_evidence=[], prevented_conclusion=None)
        event = terminal("completed")
        event["response"]["service_tier"] = "default"
        event["response"]["output"][0]["content"][0]["text"] = json.dumps(answer)
        event["response"]["usage"] = {
            "input_tokens": 300,
            "output_tokens": 80,
            "total_tokens": 380,
            "input_tokens_details": {
                "cached_tokens": 100,
                "cache_write_tokens": 100,
                "cache_write_tokens_details": {"ttl_30m_tokens": 100, "ttl_12h_tokens": 0},
            },
            "output_tokens_details": {"reasoning_tokens": 60},
        }
        if mode == "changed_key":
            from nexus.ops.platform_credentials import PLATFORM_KEY_PATH

            (tmp_path / PLATFORM_KEY_PATH).write_text("synthetic-changed-key")
        if mode == "missing_cache":
            del event["response"]["usage"]["input_tokens_details"]["cache_write_tokens"]
        if mode == "usage_first_failed" and payload["stage"] == "research":
            event = terminal("failed", usage=False)
            event["response"].update(usage=None, error={"code": "PRIVATE_USAGE_SENTINEL"})
        if payload["stage"] == "synthesis":
            if mode == "usage_missing":
                del event["response"]["usage"]
            elif mode == "usage_failed_null":
                event = terminal("failed", usage=False)
                event["response"].update(
                    usage=None,
                    error={"code": "server_error", "message": "PRIVATE_USAGE_SENTINEL"},
                )
            elif mode == "usage_shape":
                event["response"]["usage"] = "PRIVATE_USAGE_SENTINEL"
            elif mode == "usage_counters":
                event["response"]["usage"]["input_tokens"] = "PRIVATE_USAGE_SENTINEL"
            elif mode == "usage_total":
                event["response"]["usage"]["total_tokens"] = 379
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream", "x-request-id": "req_" + "f" * 32},
            stream=Body(("data: " + json.dumps(event) + "\n\n").encode()),
        )

    def client_factory():
        c = httpx.AsyncClient(transport=httpx.MockTransport(handle))
        clients.append(c)
        return c

    from nexus.agents import comparison_execution
    from nexus.agents.chatgpt_grant import GrantStore
    from nexus.ops import openai_local
    from nexus.ops.research_comparison import native_command

    async def with_mock_transport(**kwargs):
        return await execute_comparison_position(**kwargs, client_factory=client_factory)

    monkeypatch.setattr(comparison_execution, "execute_comparison_position", with_mock_transport)
    real_settings = openai_local.local_settings

    def settings_for_command(*a, **k):
        return settings if k.get("load_model_key") is False else real_settings(*a, **k)

    monkeypatch.setattr(openai_local, "local_settings", settings_for_command)
    monkeypatch.setattr(GrantStore, "load_verified", forbidden)
    paths = {}
    for name, content in {
        "source": source,
        "prepared": json.dumps(prepared).encode(),
        "manifest": m.model_dump_json().encode(),
    }.items():
        paths[name] = tmp_path / (name + ".json")
        paths[name].write_bytes(content)
    args = Namespace(
        command="admit-position",
        repo_root=tmp_path,
        position=1,
        model_config_id=model,
        funding_proof=tmp_path / "funding.json",
        worker_id="platform-native-nine",
        **paths,
    )
    try:
        for ordinal in (1, 2, 3):
            args.command, args.position = "admit-position", ordinal
            admitted = await native_command(args)
            assert admitted["status"] == "position_prepared"
            args.command = "run-position"
            reply = await native_command(args)
            assert reply["status"] == "position_executor_returned"
            assert reply["readback_required"] and not reply["replay_allowed"]
            if mode == "complete":
                before = tuple(seen)
                with pytest.raises(ValueError, match="COMPARISON_POSITION_CONSUMED"):
                    await native_command(args)
                assert tuple(seen) == before
            if explicit_spend and mode == "complete" and ordinal == 3:
                # Revocation/expiry after all sends cannot block fact readback or closeout.
                path = tmp_path / "funding.json"
                record = json.loads(path.read_text())
                record["window_end"] = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
                path.write_text(json.dumps(record))
            read_args = Namespace(
                command="inspect-position",
                repo_root=tmp_path,
                experiment_id=m.experiment_id,
                position=ordinal,
            )
            try:
                readback = await native_command(read_args)
            except ValueError as error:
                if str(error) == "COMPARISON_TERMINAL_PROOF_INVALID":
                    # Synthetic fixtures only: retain the exact rejected proof
                    # line without changing the public safe error or its object.
                    raise error from error.__context__
                raise
            assert readback["status"] == "position_registered"
            assert readback["attempt_count"] == 1 and not readback["replay_allowed"]
            assert readback["terminal_proof"]["known"] is (
                mode == "complete" or authorization_refusal is not None
            )
            read_args.command = "close-expired-position"
            assert await native_command(read_args) == readback
            async with f() as s:
                proof = await read_terminal_proof(
                    s, run_id=UUID(admitted["run_id"]), now=datetime.now(UTC)
                )
                if authorization_refusal is not None:
                    assert proof.known and proof.budget_settled and proof.cleanup_confirmed
                    assert not proof.orphan
                    failure = (
                        await s.execute(
                            text(
                                "SELECT payload FROM audit_events "
                                "WHERE action='research.stage_failure' "
                                "AND payload->>'run_id'=:run"
                            ),
                            {"run": admitted["run_id"]},
                        )
                    ).scalar_one()
                    expected = (
                        "RESEARCH_FAILURE_UNCLASSIFIED"
                        if "PRIVATE_SENTINEL" in authorization_refusal
                        else authorization_refusal
                    )
                    assert failure["failure_code"] == expected
                    assert failure["stage"] == 3 and failure["failure_phase"] == "authorization"
                    assert failure["exception_kind"] == "protocol_rejected"
                    assert "PRIVATE_SENTINEL" not in json.dumps(failure)
                    assert seen == [("platform", "research"), ("platform", "critique")]
                    assert len(wires) == len(clients) == 2 and all(c.is_closed for c in clients)
                    assert (
                        await s.scalar(
                            text(
                                "SELECT count(*) FROM research_stage_authorization "
                                "WHERE run_id=:run AND stage=3"
                            ),
                            {"run": UUID(admitted["run_id"])},
                        )
                        == 0
                    )
                    assert (
                        await s.scalar(
                            text(
                                "SELECT to_jsonb(b) FROM agent_daily_budget_reservations b "
                                "WHERE id=:id"
                            ),
                            {"id": old},
                        )
                        == protected
                    )
                    return
                if mode != "complete":
                    assert proof.known is False
                    assert not proof.budget_settled and proof.cleanup_confirmed
                    held = await s.scalar(
                        select(AgentDailyBudgetReservationRecord).where(
                            AgentDailyBudgetReservationRecord.run_id == UUID(admitted["run_id"])
                        )
                    )
                    assert held.state == "reserved" and held.settled_usd is None
                    if mode.startswith("http_"):
                        from nexus.agents.committee import StageFailureDiagnostic
                        from nexus.persistence.models.agents import AgentResearchOutputRecord

                        output = await s.scalar(
                            select(AgentResearchOutputRecord).where(
                                AgentResearchOutputRecord.run_id == UUID(admitted["run_id"]),
                                AgentResearchOutputRecord.status == "failed",
                            )
                        )
                        assert output.payload["reason"] == "model_usage_uncertain"
                        diagnostic = StageFailureDiagnostic.model_validate(
                            output.payload["diagnostic"]
                        )
                        facts = diagnostic.http_failure_facts
                        assert facts is not None
                        assert facts.phase == "headers" and facts.error_kind == "http_status"
                        assert facts.http_status == int(mode.removeprefix("http_"))
                        assert facts.provider_error_code == "insufficient_quota"
                        assert (
                            facts.send_started
                            and facts.headers_received
                            and facts.cleanup_confirmed
                        )
                        assert not facts.terminal_seen and diagnostic.failure_facts is None
                        assert readback["http_failure_facts"] == facts.model_dump(mode="json")
                        assert "PRIVATE_SENTINEL" not in json.dumps(output.payload)
                        assert len(wires) == len(clients) == 1
                    if mode.startswith("usage_"):
                        failure = (
                            await s.execute(
                                text(
                                    "SELECT payload FROM audit_events "
                                    "WHERE action='research.stage_failure' "
                                    "AND payload->>'run_id'=:run"
                                ),
                                {"run": admitted["run_id"]},
                            )
                        ).scalar_one()
                        first = mode == "usage_first_failed"
                        assert failure["stage"] == (1 if first else 3)
                        assert failure["failure_phase"] == "transport"
                        assert failure["provider_request_id"] == "req_" + "f" * 32
                        assert failure["exception_kind"] == "protocol_rejected"
                        if mode in ("usage_failed_null", "usage_first_failed"):
                            assert failure["failure_code"] == "RESPONSES_PROVIDER_FAILED"
                            assert failure["usage_failure_code"] == "RESPONSES_USAGE_UNKNOWN"
                            assert failure["response_usage_rejection"] == "missing"
                            assert failure["response_terminal"] == {
                                "status": "failed",
                                "usage_field": "null",
                                "error_code": None if first else "server_error",
                                "error_type": None,
                                "stream_error_type": None,
                                "error_state": "unknown_code" if first else "known",
                                "stream_error_state": None,
                                "stream_error_code": None,
                                "incomplete_reason": None,
                                "event_usage_present": False,
                            }
                        else:
                            assert failure["failure_code"] == "RESPONSES_USAGE_UNKNOWN"
                            assert failure["response_usage_rejection"] == mode.removeprefix(
                                "usage_"
                            )
                            assert failure["response_terminal"]["status"] == "completed"
                            assert failure["response_terminal"]["usage_field"] == (
                                "absent" if mode == "usage_missing" else "present"
                            )
                        assert "PRIVATE_USAGE_SENTINEL" not in json.dumps(failure)
                    assert (
                        await s.scalar(
                            text(
                                "SELECT to_jsonb(b) FROM agent_daily_budget_reservations b "
                                "WHERE id=:id"
                            ),
                            {"id": old},
                        )
                        == protected
                    )
                    expected = [] if mode.startswith("wait_") else [("platform", "research")]
                    if mode.startswith("usage_") and mode != "usage_first_failed":
                        expected.extend([("platform", "critique"), ("platform", "synthesis")])
                    assert seen == expected
                    assert all(c.is_closed for c in clients)
                    return
                assert (
                    proof.known
                    and proof.budget_settled
                    and proof.cleanup_confirmed
                    and not proof.orphan
                )
                budget = await s.scalar(
                    select(AgentDailyBudgetReservationRecord).where(
                        AgentDailyBudgetReservationRecord.run_id == UUID(admitted["run_id"])
                    )
                )
                assert budget.settled_usd == Decimal("0.00429")
                from nexus.persistence.models.agents import AgentResearchOutputRecord

                outputs = list(
                    await s.scalars(
                        select(AgentResearchOutputRecord).where(
                            AgentResearchOutputRecord.run_id == UUID(admitted["run_id"])
                        )
                    )
                )
                raw = next(o for o in outputs if o.role == "portfolio").payload[
                    "synthesis_assessment"
                ]
                final = next(o for o in outputs if o.status == "synthesized").intent
                if review_case == "veto":
                    assert raw["review_conclusion"] == "sufficient"
                    assert final["synthesis_assessment"] == {**raw, "review_conclusion": "limited"}
                else:
                    assert final["synthesis_assessment"] == raw
                assert final["theses"] == raw["claims"]
                assert all(value in final["uncertainties"] for value in raw["uncertainties"])
                assert final["stance"] == "watch" and final["exposure_action"] == "none"
                assert final["quality_status"] == "partial"
                from nexus.api.research_stages import read_stage_trace
                from nexus.persistence.models.agents import AgentResearchRunRecord

                saved_run = await s.get(AgentResearchRunRecord, UUID(admitted["run_id"]))
                trace = await read_stage_trace(s, saved_run)
                assert trace is not None and trace.status == "verified"
                assert trace.stages[-1].roles[0].synthesis_assessment.model_dump(mode="json") == raw
                assert not s.new and not s.dirty and not s.deleted
                assert (
                    await s.scalar(
                        text(
                            "SELECT to_jsonb(b) FROM agent_daily_budget_reservations b WHERE id=:id"
                        ),
                        {"id": old},
                    )
                    == protected
                )
        assert seen == [
            ("platform", s) for _ in range(3) for s in ("research", "critique", "synthesis")
        ]
        assert [w["max_output_tokens"] for w in wires] == [8192, 8112, 8032] * 3
        assert all(c.is_closed for c in clients) and len(clients) == 9
    finally:
        await f.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "code",
    [
        "MANUAL_HOST_NOT_READY",
        "HOST_READ_PROBE_STATE_INVALID",
        "STOPPED_OR_DEADLINE",
        "ORIGIN_STOPPED_OR_UNAVAILABLE",
        "PRIVATE_SENTINEL arbitrary exception",
    ],
)
async def test_stage_authorization_refusal_preserves_reason_without_third_send(
    migrated_database_url, monkeypatch, tmp_path, code
):
    await test_three_full_native_chains_share_actual_cache_fees_and_no_sdk(
        migrated_database_url,
        monkeypatch,
        tmp_path,
        "authorization_refused",
        True,
        price_version=CURRENT_PLATFORM_PRICE_VERSION,
        authorization_refusal=code,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["complete", "missing_cache", "wait_price", "wait_authorization"])
@pytest.mark.parametrize("explicit_spend", [False, True], ids=["gift", "explicit-spend-v2"])
async def test_renewed_price_full_worker_http_and_fail_closed_matrix(
    migrated_database_url, monkeypatch, tmp_path, mode, explicit_spend
):
    await test_three_full_native_chains_share_actual_cache_fees_and_no_sdk(
        migrated_database_url,
        monkeypatch,
        tmp_path,
        mode,
        explicit_spend,
        price_version=CURRENT_PLATFORM_PRICE_VERSION,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["http_400", "http_401", "http_429", "http_502"])
async def test_http_failure_survives_real_worker_output_and_normal_inspection(
    migrated_database_url, monkeypatch, tmp_path, mode
):
    await test_three_full_native_chains_share_actual_cache_fees_and_no_sdk(
        migrated_database_url,
        monkeypatch,
        tmp_path,
        mode,
        True,
        price_version=CURRENT_PLATFORM_PRICE_VERSION,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode",
    [
        "usage_missing",
        "usage_first_failed",
        "usage_failed_null",
        "usage_shape",
        "usage_counters",
        "usage_total",
    ],
)
async def test_rejected_terminal_usage_preserves_the_specific_audit_without_settling(
    migrated_database_url, monkeypatch, tmp_path, mode
):
    await test_three_full_native_chains_share_actual_cache_fees_and_no_sdk(
        migrated_database_url,
        monkeypatch,
        tmp_path,
        mode,
        True,
        price_version=CURRENT_PLATFORM_PRICE_VERSION,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("purpose", ["platform-terra-v3-20261101", "platform-qualification-v1"])
@pytest.mark.parametrize("mode", ["complete", "missing_cache", "wait_authorization", "http_400"])
async def test_new_round_full_native_worker_keeps_unknown_budget_and_new_authority(
    migrated_database_url, monkeypatch, tmp_path, mode, purpose
):
    await test_three_full_native_chains_share_actual_cache_fees_and_no_sdk(
        migrated_database_url,
        monkeypatch,
        tmp_path,
        mode,
        True,
        price_version=CURRENT_PLATFORM_PRICE_VERSION,
        purpose=purpose,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("review_case", ["sufficient", "limited", "veto"])
async def test_platform_final_intent_preserves_reviews_and_audit_veto(
    migrated_database_url, monkeypatch, tmp_path, review_case
):
    from nexus.agents.comparison_manifest import PLATFORM_QUALIFICATION_PURPOSE

    await test_three_full_native_chains_share_actual_cache_fees_and_no_sdk(
        migrated_database_url,
        monkeypatch,
        tmp_path,
        "complete",
        True,
        price_version=CURRENT_PLATFORM_PRICE_VERSION,
        purpose=PLATFORM_QUALIFICATION_PURPOSE,
        review_case=review_case,
    )
