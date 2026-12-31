"""Native Sol authorization and shared terminal accounting, using isolated PG only."""

import hashlib
import json
from datetime import timedelta
from decimal import Decimal
from uuid import uuid4

import pytest
from integration.test_sol_native_preparation_pg import admit, scope
from integration.test_sol_profile_pg import current_record
from nexus.agents.codex_formal_stage import formal_stage_job_qualified
from nexus.agents.codex_versions import BOUNDED_STAGE_BUDGET_CONFIG_VERSION
from nexus.agents.platform_native import native_prepared_material, read_native_allocation
from nexus.agents.platform_wire import compile_native_platform_stage
from nexus.agents.research_stages.proof import read_terminal_proof
from nexus.agents.research_stages.protocol import StagedProtocol, stage_evidence, usage_known
from nexus.agents.research_stages.routes import VERSION
from nexus.agents.research_usage import research_reserved_occupancy
from nexus.audit.service import append_audit_event
from nexus.jobs.models import QueueName
from nexus.jobs.repository import claim_next_job
from nexus.paper.research_request import prepare_research_request
from nexus.persistence.models.agents import (
    AgentDailyBudgetReservationRecord,
    AgentModelConfigRecord,
    AgentResearchRunRecord,
)
from sqlalchemy import select, text
from unit.agents.test_platform_usage import usage


async def prepared_stage(url, tmp_path):
    factory, settings, store, _ = await scope(url, tmp_path)
    return await prepare_successor_stage(factory, settings, store)


async def archived_price(factory, *, registration=True, fixture_time=None):
    from nexus.agents.platform_pricing import sol_price_record
    from nexus.agents.platform_profile import sol_business_model_fields

    raw = await current_record(factory)
    async with factory.begin() as session:
        now = fixture_time or await session.scalar(text("SELECT clock_timestamp()"))
        if fixture_time is None:
            for table in (
                "manual_paper_requests",
                "agent_research_runs",
                "agent_portfolio_synthesis_runs",
            ):
                # The base template otherwise timestamps rows before the migration.
                await session.execute(
                    text(
                        f"ALTER TABLE {table} ALTER COLUMN created_at SET DEFAULT clock_timestamp()"
                    )
                )
        price = sol_price_record(
            raw
            | {
                "verified_at": (now - timedelta(days=2)).isoformat(),
                "expires_at": (now - timedelta(days=1)).isoformat(),
            }
        )
        model = AgentModelConfigRecord(id=uuid4(), **sol_business_model_fields(price))
        session.add(model)
        if registration:
            await append_audit_event(
                session,
                actor_id="local:platform-profile",
                action="platform.sol_profile_registered",
                schema_version="platform-sol-business-v1",
                occurred_at=now,
                payload={
                    "model_config_id": str(model.id),
                    "config_hash": model.config_hash,
                    "source_evidence_sha256": price.source_evidence_sha256,
                },
            )
        return model.id


async def prepare_successor_stage(factory, settings, store):
    request_id = await admit(factory, settings, store, two_flight=False)
    async with factory.begin() as session:
        session.info["sec_exhibit_store"] = store
        result = await prepare_research_request(session, settings, request_id=request_id)
        member = result.research.members[0]
        run = await session.get(AgentResearchRunRecord, member.run_id)
        model = await session.get(AgentModelConfigRecord, run.model_config_id)
        binding, allocation = await read_native_allocation(session, run=run)
        compiler, request, refs, inputs = await native_prepared_material(
            session, run=run, model=model
        )
        compiled = compile_native_platform_stage(
            input_hash=allocation.input_hash,
            allocation=allocation,
            expected_allocation_hash=allocation.allocation_hash,
            stage="research",
            prior_usage=[],
            compiled_request=compiler.build_stage_request(
                stage="research",
                request=request,
                evidence_refs=refs,
                frozen_inputs=inputs,
                previous=[],
                financial_table_candidate=True,
            ),
            price_record=model.platform_profile["price_record"],
        )
    async with factory.begin() as session:
        now = await session.scalar(text("SELECT clock_timestamp()"))
        await session.execute(
            text("SELECT set_config('nexus.stage_protocol',:v,true)"), {"v": VERSION}
        )
        claim = await claim_next_job(
            session,
            queue=QueueName.GENERAL,
            worker_id="sol-offline",
            now=now,
            job_ids=(member.job_id,),
            research_budget_profile=BOUNDED_STAGE_BUDGET_CONFIG_VERSION,
            locked_job_guard=formal_stage_job_qualified,
            lease_seconds=330,
        )
        assert claim is not None
    protocol = StagedProtocol(factory)
    await protocol.install(
        scope_id=request_id,
        claims=(claim,),
        now=now,
        independent=True,
        work_deadline=now + timedelta(seconds=300),
        cleanup_deadline=now + timedelta(seconds=307),
    )
    return factory, member, model, claim, protocol, now, compiled


@pytest.mark.asyncio
@pytest.mark.parametrize("proxy", [False, True])
async def test_native_connect_releases_scope_and_rejects_stop_before_send(
    migrated_database_url, tmp_path, proxy
):
    import asyncio
    from types import SimpleNamespace

    import httpx
    from nexus.monitoring.durable_sec_permission import SecRequestFence
    from sqlalchemy.exc import DBAPIError

    factory, member, _, claim, protocol, _, _ = await prepared_stage(
        migrated_database_url, tmp_path
    )
    fence = SecRequestFence(factory, member.run_id, native_research=True)
    try:
        request = httpx.Request("POST", "https://example.invalid/")
        await fence.acquire(request)
        trace = request.extensions["trace"]
        await trace("connection.connect_tcp.started", {})
        async with factory.begin() as writer:
            await writer.execute(text("SET LOCAL lock_timeout='500ms'"))
            scope = (await protocol._member(writer, claim))["scope_id"]
        if proxy:
            connect = {"request": SimpleNamespace(method=b"CONNECT")}
            await trace("http11.send_request_headers.started", connect)
            with pytest.raises(DBAPIError) as conflict:
                async with factory.begin() as writer:
                    await writer.execute(text("SET LOCAL lock_timeout='100ms'"))
                    await protocol._member(writer, claim)
            assert conflict.value.orig.sqlstate == "55P03"
            await trace("http11.send_request_headers.complete", connect)
        async with asyncio.timeout(2):
            await protocol.stop(scope)
        with pytest.raises(ValueError, match="PLATFORM_NATIVE_ROUTE_INVALID"):
            await trace("http2.send_request_headers.started", {})
    finally:
        await fence.release()
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_native_pre_send_shares_scope_with_headers_but_still_blocks_stop(
    migrated_database_url, tmp_path
):
    from sqlalchemy.exc import DBAPIError

    factory, _, _, claim, protocol, _, _ = await prepared_stage(migrated_database_url, tmp_path)
    try:
        async with factory.begin() as check:
            member = await protocol._member(check, claim, pre_send=True)
            assert not member["stopped"]
            async with factory.begin() as peer:
                await peer.execute(text("SET LOCAL lock_timeout = '1s'"))
                assert await protocol._member(peer, claim, pre_send=True) == member
            with pytest.raises(DBAPIError) as conflict:
                async with factory.begin() as writer:
                    await writer.execute(text("SET LOCAL lock_timeout = '100ms'"))
                    await protocol._member(writer, claim)
            assert conflict.value.orig.sqlstate == "55P03"
        await protocol.stop(member["scope_id"])
        async with factory.begin() as check:
            assert (await protocol._member(check, claim, pre_send=True))["stopped"]
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("orphan", [False, True])
@pytest.mark.parametrize("known", [True, False])
async def test_sol_normal_and_orphan_consume_identical_original_price(
    migrated_database_url, tmp_path, orphan, known
):
    factory, member, model, claim, protocol, now, compiled = await prepared_stage(
        migrated_database_url, tmp_path
    )
    try:
        ticket = await protocol.authorize(
            claim, stage=1, now=now, wire=compiled.wire, platform_wire=compiled
        )
        raw = dict(model="gpt-6.1-sol", service_tier="default", status="completed", usage=usage())
        if not known:
            del raw["usage"]["input_tokens_details"]["cache_write_tokens"]
        payload = json.dumps(raw).encode()
        await protocol.observe(ticket, now=now, payload=payload, tokens=(12000, 1000))
        assert await protocol.verify(
            ticket,
            now=now,
            wire_hash=hashlib.sha256(compiled.wire).hexdigest(),
            payload=payload,
            tokens=(12000, 1000),
        )
        await protocol.cleanup(ticket, now=now, confirmed=True)
        end = claim.expires_at + timedelta(seconds=1) if orphan else now + timedelta(seconds=1)
        assert await protocol.close(claim, now=end, orphan=orphan) is known
        async with factory() as session:
            rows = await stage_evidence(session, member.run_id)
            assert rows[0]["platform_binding"]["version"] == 2
            assert usage_known(rows, model=model) is known
            proof = await read_terminal_proof(session, run_id=member.run_id, now=end)
            assert proof is not None
            hold = await session.scalar(
                select(AgentDailyBudgetReservationRecord).where(
                    AgentDailyBudgetReservationRecord.run_id == member.run_id
                )
            )
            if known:
                assert hold.state == "settled" and hold.settled_usd == Decimal("0.0299")
            else:
                assert hold.state == "reserved" and hold.settled_usd is None
                assert await research_reserved_occupancy(session, hold) == hold.reserved_usd
            assert await session.scalar(text("SELECT count(*) FROM research_comparison_chain")) == 0
    finally:
        await factory.kw["bind"].dispose()


async def send_mock_headers(request, _payload):
    # MockTransport bypasses httpcore. Complete the real send fence before
    # the simulated provider waits for all independent requests.
    trace = request.extensions["trace"]
    await trace("http11.send_request_headers.started", {})
    await trace("http11.send_request_headers.complete", {})


def install_sol_http(
    monkeypatch,
    store,
    *,
    audit_veto=False,
    on_request=None,
    model_response=None,
    critique_instruction_bytes=0,
    before_headers=None,
    before_body=None,
    fail_stream_close=False,
    expected_model="gpt-6.1-sol",
):
    from inspect import isawaitable

    import httpx
    from nexus.agents import platform_native
    from unit.agents.test_codex_sdk import _assessment_payload, _restore_view, _staged_batch
    from unit.agents.test_http_stage_lifecycle import Body, terminal

    requests, clients = [], []

    class ResponseBody(Body):
        def __init__(self, data, payload):
            super().__init__(data)
            self.payload = payload

        async def __aiter__(self):
            if before_body is not None:
                await before_body(self.payload)
            async for chunk in super().__aiter__():
                yield chunk

        async def aclose(self):
            await super().aclose()
            if fail_stream_close:
                raise RuntimeError("controlled Responses stream close failure")

    async def handle(request):
        body = json.loads(request.content)
        assert body["model"] == expected_model and body["reasoning"] == {"effort": "medium"}
        assert body["store"] is False and body["tools"] == []
        payload = _restore_view(json.loads(body["input"][1]["content"]))
        if before_headers is not None:
            await before_headers(request, payload)
        requests.append(payload["stage"])
        if on_request is not None:
            await on_request(payload)
        if payload["stage"] == "synthesis":
            response = _assessment_payload(payload["previous_claims"])
            response["synthesis_assessment"]["stance"] = "watch"
            response.update(
                monitoring_adoption_hash=None,
                disclosure_adoption_hash=None,
                daily_pending_adoption_hash=None,
            )
        else:
            response = _staged_batch(payload["stage"], payload["requested_roles"])
            suffix = "proposal" if payload["stage"] == "research" else "review"
            for role in response["roles"]:
                if audit_veto and role["role"] == "evidence_audit":
                    role["vote"] = "abstain"
                role.update(
                    {
                        f"monitoring_{suffix}": None,
                        f"disclosure_{suffix}": None,
                        f"daily_pending_{suffix}": None,
                    }
                )
        if model_response is not None:
            update = model_response(response, payload)
            if isawaitable(update):
                await update
        # The normal formal prompt has no monitor fields. Omit only absent
        # optional-null fixture fields; keep every substantive value for validation.
        properties = body["text"]["format"]["schema"]["properties"]
        response = {k: v for k, v in response.items() if v is not None or k in properties}
        if "roles" in response:
            role_schema = properties["roles"]["items"]
            if "$ref" in role_schema:
                role_schema = body["text"]["format"]["schema"]["$defs"][
                    role_schema["$ref"].split("/")[-1]
                ]
            role_properties = role_schema["properties"]
            response["roles"] = [
                {k: v for k, v in role.items() if v is not None or k in role_properties}
                for role in response["roles"]
            ]
        value = terminal()
        value["response"].update(model=expected_model, service_tier="default", usage=usage())
        if payload["stage"] == "critique" and critique_instruction_bytes:
            value["response"]["instructions"] = "x" * critique_instruction_bytes
        value["response"]["output"][0]["content"][0]["text"] = json.dumps(response)
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            stream=ResponseBody(("data: " + json.dumps(value) + "\n\n").encode(), payload),
        )

    def client():
        value = httpx.AsyncClient(transport=httpx.MockTransport(handle))
        clients.append(value)
        return value

    monkeypatch.setattr(platform_native, "native_http_client", client)
    monkeypatch.setattr(
        "nexus.research.sec_exhibit_storage.S3ProviderEvidenceStore", lambda *_, **__: store
    )
    monkeypatch.setattr(
        "nexus.monitoring.disclosure_context.configured_exhibit_store", lambda s: store
    )
    return requests, clients


@pytest.mark.asyncio
async def test_manifest_preclaim_checks_every_original_once_and_rejects_late_drift(
    migrated_database_url, tmp_path, monkeypatch
):
    from nexus.agents import platform_native
    from nexus.agents.research_dispatch import ResearchDispatch
    from nexus.paper.research_failure import CapacityPreclaimRejected
    from nexus.worker import prepare_research_manifest

    factory, settings, store, _ = await scope(migrated_database_url, tmp_path)
    try:
        request_id = await admit(factory, settings, store)
        async with factory.begin() as session:
            session.info["sec_exhibit_store"] = store
            result = await prepare_research_request(session, settings, request_id=request_id)
        manifest = result.research
        expected = sorted(member.run_id for member in manifest.members)
        calls = []
        original = platform_native.native_prepared_material

        async def check(session, *, run, model):
            calls.append(run.id)
            if changed and run.id == expected[-1]:
                raise ValueError("PLATFORM_NATIVE_INPUT_CHANGED")
            return await original(session, run=run, model=model)

        monkeypatch.setattr(platform_native, "native_prepared_material", check)
        for changed in (False, True):
            state = ResearchDispatch(request_id, manifest, by_manifest=True)
            async with factory.begin() as session:
                session.info["sec_exhibit_store"] = store
                if changed:
                    with pytest.raises(
                        CapacityPreclaimRejected, match="PLATFORM_NATIVE_INPUT_CHANGED"
                    ):
                        await prepare_research_manifest(session, settings, state)
                else:
                    await prepare_research_manifest(session, settings, state)
                assert calls == expected
                calls.clear()
                assert not state.claims
                assert not await session.scalar(text("SELECT count(*) FROM job_attempts"))
                assert not await session.scalar(
                    text("SELECT count(*) FROM research_stage_authorization")
                )

        from nexus.agents.research_dispatch import dispatch_member
        from nexus.agents.tools import ToolInputError

        async def missing(*args, **kwargs):
            raise ToolInputError("missing input")

        monkeypatch.setattr(platform_native, "native_prepared_material", missing)
        state = ResearchDispatch(request_id, manifest, by_manifest=True)
        state.start(expected[0])
        with dispatch_member(state, expected[0]):
            async with factory.begin() as session:
                assert await platform_native.prepare_claimed_material(session, expected[0]) is None
                assert state.stopped and state.first_failure_run == expected[0]
                assert not await session.scalar(
                    text("SELECT count(*) FROM research_stage_authorization")
                )
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_native_pool_shares_originals_but_revalidates_each_member_on_next_check(
    migrated_database_url, tmp_path, monkeypatch
):
    from time import monotonic

    from nexus.agents import database_tools, execution_authority, platform_native
    from nexus.research.sec_exhibit_storage import configured_exhibit_store

    factory, settings, store, _ = await scope(migrated_database_url, tmp_path)
    try:
        request_id = await admit(factory, settings, store, two_flight=False)
        async with factory.begin() as session:
            session.info["sec_exhibit_store"] = store
            result = await prepare_research_request(session, settings, request_id=request_id)
        members = result.research.members
        assert len(members) == 3
        calls, reads = [], []
        loads = []
        load = execution_authority.load_frozen_evidence

        async def counted_load(session, run, **kwargs):
            loads.append(run.id)
            return await load(session, run, **kwargs)

        for source in (platform_native, database_tools):
            if hasattr(source, "load_frozen_evidence"):
                monkeypatch.setattr(source, "load_frozen_evidence", counted_load)
        material = platform_native.native_prepared_material
        read = store.read_raw
        key, uri = "raw/shared", "s3://fixture/raw/shared?versionId=v1"

        async def counted(name, *, uri):
            if name == key:
                reads.append(uri)
                return b"same immutable original"
            return await read(name, uri=uri)

        async def checked(session, *, run, model):
            calls.append(run.id)
            reader = configured_exhibit_store(session)
            assert await reader.read_raw(key, uri=uri) == b"same immutable original"
            return await material(session, run=run, model=model)

        monkeypatch.setattr(store, "read_raw", counted)
        monkeypatch.setattr(platform_native, "native_prepared_material", checked)
        for _ in range(2):
            async with factory.begin() as session:
                session.info["sec_exhibit_store"] = store
                run = await session.get(AgentResearchRunRecord, members[0].run_id)
                await platform_native.prepare_native_pool(
                    session, settings, run, deadline=monotonic() + 120
                )
                assert configured_exhibit_store(session) is store
        assert calls == sorted(member.run_id for member in members) * 2
        assert loads == calls
        assert reads == [uri, uri]
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("audit_veto, expired", [(False, False), (True, False), (False, True)])
async def test_normal_worker_sends_native_sol_three_stages_and_settles_original_price(
    migrated_database_url, tmp_path, monkeypatch, audit_veto, expired
):
    import asyncio

    from alembic import command
    from alembic.config import Config
    from nexus import worker
    from sqlalchemy.exc import DBAPIError

    factory, settings, store, _ = await scope(migrated_database_url, tmp_path)
    if expired:
        settings = settings.model_copy(
            update={
                "agent_paper_formal_model_config_id": await archived_price(factory),
                "agent_daily_budget_usd": Decimal("13"),
            }
        )
    request_id = await admit(factory, settings, store, two_flight=False)
    async with factory.begin() as session:
        session.info["sec_exhibit_store"] = store
        result = await prepare_research_request(session, settings, request_id=request_id)
    if expired:
        # Once an owner from the new policy is persisted, the old schema
        # cannot be installed over its route even before the first send.
        with pytest.raises(DBAPIError, match="SOL_PRICE_AUTHORITY_DOWNGRADE_FORBIDDEN"):
            await asyncio.to_thread(
                command.downgrade, Config("engine/alembic.ini"), "0140_sec_observation_only"
            )
    requests, clients = install_sol_http(monkeypatch, store, audit_veto=audit_veto)
    from nexus.agents import execution
    from nexus.research.sec_exhibit_storage import configured_exhibit_store

    reads = []
    terminal_uri = f"s3://{settings.object_store_bucket}/{settings.object_store_prefix}/raw/terminal?versionId=v1"
    load = execution.load_frozen_evidence
    read = store.read_raw

    async def counted(key, *, uri):
        if key == "raw/terminal":
            reads.append(uri)
            return b"exact version"
        return await read(key, uri=uri)

    async def checked(session, run, **kwargs):
        reader = configured_exhibit_store(session)
        for _ in range(2):
            assert await reader.read_raw("raw/terminal", uri=terminal_uri) == b"exact version"
        return await load(session, run, **kwargs)

    monkeypatch.setattr(store, "read_raw", counted)
    monkeypatch.setattr(execution, "load_frozen_evidence", checked)
    try:
        for member in result.research.members:
            reads.clear()
            assert await worker.run_agent_worker_once(
                settings, job_ids=(member.job_id,), formal_stage_capacity=True
            )
            # Separate cold reads for preparation and settlement, shared within each.
            assert len(reads) == 2
            async with factory() as session:
                run = await session.get(AgentResearchRunRecord, member.run_id)
                rows = await stage_evidence(session, run.id)
                facts = (
                    await session.execute(
                        text(
                            "SELECT state,details FROM agent_research_events "
                            "WHERE run_id=:run ORDER BY sequence"
                        ),
                        {"run": run.id},
                    )
                ).all()
                assert len(rows) == 3, (run.status, facts, rows)
                assert run.status == "completed", (run.status, facts)
                assert run.settled_cost_usd == Decimal("0.0897")
                from nexus.ops.research_budget_diagnostic import timing_metadata
                from nexus.persistence.models.agents import AgentResearchOutputRecord

                records = list(
                    await session.scalars(
                        select(AgentResearchOutputRecord).where(
                            AgentResearchOutputRecord.run_id == run.id
                        )
                    )
                )
                timing = timing_metadata(records)["native_timeline_ms"]
                assert {r.status for r in records if "native_timeline_ms" in r.payload} == {
                    "synthesized"
                }
                prepare = timing["preparation"]
                assert prepare["executor_entered"] <= prepare["route_checked"]
                assert prepare["handler_entered"] <= prepare["qualified"] <= prepare["pool_ready"]
                previous = prepare["pool_ready"]
                for name in ("research", "critique", "synthesis"):
                    stage = timing[name]
                    steps = [
                        stage[key]
                        for key in (
                            "invocation",
                            "authorization_started",
                            "authorized",
                            "pre_send_started",
                            "pre_send_returned",
                            "fence_started",
                            "fence_acquired",
                            "send_started",
                            "headers_received",
                            "first_body_chunk",
                            "first_event",
                            "terminal_seen",
                            "stream_wait_ended",
                            "client_cleanup_returned",
                            "invocation_finished",
                        )
                    ]
                    assert previous <= steps[0] and steps == sorted(steps)
                    previous = steps[-1]
                intent = await session.scalar(
                    text(
                        "SELECT intent FROM agent_research_outputs "
                        "WHERE run_id=:run AND status='completed'"
                    ),
                    {"run": run.id},
                )
                assert intent["synthesis_assessment"]["stance"] == "watch"
                assert intent["stance"] == "watch" and intent["exposure_action"] == "none"
                if audit_veto:
                    assert intent["evidence_audit"] == "partial"
                proof = await read_terminal_proof(
                    session,
                    run_id=run.id,
                    now=await session.scalar(text("SELECT clock_timestamp()")),
                )
                assert proof.known and proof.cleanup_confirmed and not proof.orphan
                from nexus.api.research_stages import read_stage_trace
                from nexus.monitoring.source_qualification import load_qualified_source
                from nexus.persistence.models.agents import AgentResearchOutputRecord

                trace = await read_stage_trace(session, run)
                assert trace is not None and trace.status == "verified"
                output = await session.scalar(
                    select(AgentResearchOutputRecord).where(
                        AgentResearchOutputRecord.run_id == run.id,
                        AgentResearchOutputRecord.status == "completed",
                    )
                )
                source = await load_qualified_source(
                    session,
                    account_id=settings.agent_paper_account_id,
                    output_id=output.id,
                    now=await session.scalar(text("SELECT clock_timestamp()")),
                )
                assert source.intent.model_dump(mode="json") == intent
                from nexus.agents.codex_formal_stage import formal_stage_output_qualified

                assert not await formal_stage_output_qualified(
                    session,
                    run.id,
                    decision_time=await session.scalar(text("SELECT clock_timestamp()")),
                )
        async with factory.begin() as session:
            from nexus.paper.manual_request import require_manual_account_available
            from nexus.paper.research_request import finish_research_request
            from nexus.persistence.models.manual_paper import ManualPaperRequest

            row = await session.get(ManualPaperRequest, request_id)
            done = await finish_research_request(session, row=row)
            assert done.status == "completed"
            await require_manual_account_available(
                session,
                account_id=settings.agent_paper_account_id,
                now=await session.scalar(text("SELECT clock_timestamp()")),
            )
        assert requests == ["research", "critique", "synthesis"] * 3
        assert len(clients) == 9 and all(c.is_closed for c in clients)
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("rollback_clock", [False, True])
async def test_relevant_price_change_after_authorization_stops_the_transport(
    migrated_database_url, tmp_path, monkeypatch, rollback_clock
):
    from nexus import worker
    from nexus.monitoring.durable_sec_permission import SecRequestFence

    factory, settings, store, _ = await scope(migrated_database_url, tmp_path)
    try:
        settings = settings.model_copy(
            update={
                "agent_paper_formal_model_config_id": await archived_price(factory),
                "agent_daily_budget_usd": Decimal("13"),
            }
        )
        request_id = await admit(factory, settings, store, two_flight=False)
        async with factory.begin() as session:
            session.info["sec_exhibit_store"] = store
            result = await prepare_research_request(session, settings, request_id=request_id)
        member = result.research.members[0]
        requests, _ = install_sol_http(monkeypatch, store)
        original = SecRequestFence.acquire

        async def changed(fence, request):
            document = "synthetic official Standard price update"
            async with factory.begin() as session:
                now = await session.scalar(text("SELECT clock_timestamp()"))
                if rollback_clock:
                    # The current clock sees a previously committed observation
                    # timestamped ahead, as it would after a wall-clock rollback.
                    now += timedelta(minutes=1)
                await append_audit_event(
                    session,
                    actor_id="local:platform-profile",
                    occurred_at=now,
                    action="platform.sol_standard_price_checked",
                    schema_version="sol_official_prices_v1",
                    payload={
                        "failure_code": None,
                        "source_url": "https://developers.openai.com/api/docs/pricing.md",
                        "source_document": document,
                        "source_sha256": hashlib.sha256(document.encode()).hexdigest(),
                        "prices": {
                            "short_context": {
                                "input": "2",
                                "output": "11",
                                "cached_input": "0.1",
                                "cache_write_30m": "2.5",
                            }
                        },
                    },
                )
            await original(fence, request)

        monkeypatch.setattr(SecRequestFence, "acquire", changed)
        assert await worker.run_agent_worker_once(
            settings, job_ids=(member.job_id,), formal_stage_capacity=True
        )
        assert requests == []
        async with factory() as session:
            rows = await stage_evidence(session, member.run_id)
            assert len(rows) == 1
            run = await session.get(AgentResearchRunRecord, member.run_id)
            assert run.model_config_id == settings.agent_paper_formal_model_config_id
            assert run.status == "failed"
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "field",
    [
        "version",
        "price_record_hash",
        "model_hash",
        "credential_binding_hash",
        "allocation_hash",
        "input_hash",
        "input_upper_bound",
    ],
)
async def test_sql_rejects_mismatched_native_stage_binding(
    migrated_database_url, tmp_path, monkeypatch, field
):
    from nexus.agents import platform_stage_accounting as accounting
    from sqlalchemy.exc import DBAPIError

    factory, member, model, claim, protocol, now, compiled = await prepared_stage(
        migrated_database_url, tmp_path
    )
    original = accounting.platform_authorization_binding

    async def tamper(*args, **kwargs):
        binding, prior = await original(*args, **kwargs)
        binding[field] = (
            1
            if field == "version"
            else binding[field] + 1
            if field == "input_upper_bound"
            else "0" * 64
        )
        return binding, prior

    monkeypatch.setattr(accounting, "platform_authorization_binding", tamper)
    try:
        with pytest.raises(DBAPIError, match="PLATFORM_NATIVE_AUTHORIZATION_INVALID"):
            await protocol.authorize(
                claim, stage=1, now=now, wire=compiled.wire, platform_wire=compiled
            )
        async with factory() as session:
            assert (
                await session.scalar(text("SELECT count(*) FROM research_stage_authorization")) == 0
            )
            hold = await session.scalar(
                select(AgentDailyBudgetReservationRecord).where(
                    AgentDailyBudgetReservationRecord.run_id == member.run_id
                )
            )
            assert hold.state == "reserved" and hold.settled_usd is None
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_late_sol_observation_cannot_reprice_or_release_a_frozen_unknown(
    migrated_database_url, tmp_path
):
    factory, member, model, claim, protocol, now, compiled = await prepared_stage(
        migrated_database_url, tmp_path
    )
    try:
        ticket = await protocol.authorize(
            claim, stage=1, now=now, wire=compiled.wire, platform_wire=compiled
        )
        await protocol.cleanup(ticket, now=now, confirmed=True)
        assert await protocol.close(claim, now=now + timedelta(seconds=1)) is False
        async with factory() as session:
            proof = await read_terminal_proof(
                session, run_id=member.run_id, now=now + timedelta(seconds=1)
            )
        raw = json.dumps(
            dict(model="gpt-6.1-sol", service_tier="default", status="completed", usage=usage())
        ).encode()
        await protocol.observe(
            ticket, now=now + timedelta(seconds=2), payload=raw, tokens=(12000, 1000)
        )
        async with factory() as session:
            assert (
                await read_terminal_proof(
                    session, run_id=member.run_id, now=now + timedelta(days=8)
                )
                == proof
            )
            hold = await session.scalar(
                select(AgentDailyBudgetReservationRecord).where(
                    AgentDailyBudgetReservationRecord.run_id == member.run_id
                )
            )
            assert hold.state == "reserved" and hold.settled_usd is None
            assert await research_reserved_occupancy(session, hold) == hold.reserved_usd
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("price_tier_known", [True, False])
async def test_verified_sol_overrun_fences_scope_and_preserves_original_hold(
    migrated_database_url, tmp_path, price_tier_known
):
    factory, member, model, claim, protocol, now, compiled = await prepared_stage(
        migrated_database_url, tmp_path
    )
    try:
        ticket = await protocol.authorize(
            claim, stage=1, now=now, wire=compiled.wire, platform_wire=compiled
        )
        measured = usage()
        # Output overrun has a known rate; >272000 input leaves this price tier.
        tokens = (12000, 400000) if price_tier_known else (3000000, 1000)
        measured.update(input_tokens=tokens[0], output_tokens=tokens[1], total_tokens=sum(tokens))
        raw = json.dumps(
            dict(model="gpt-6.1-sol", service_tier="default", status="completed", usage=measured)
        ).encode()
        await protocol.observe(ticket, now=now, payload=raw, tokens=tokens)
        assert await protocol.verify(
            ticket,
            now=now,
            wire_hash=hashlib.sha256(compiled.wire).hexdigest(),
            payload=raw,
            tokens=tokens,
        )
        assert protocol.local_stopped
        await protocol.cleanup(ticket, now=now, confirmed=True)
        assert await protocol.close(claim, now=now + timedelta(seconds=1)) is price_tier_known
        async with factory() as session:
            hold = await session.scalar(
                select(AgentDailyBudgetReservationRecord).where(
                    AgentDailyBudgetReservationRecord.run_id == member.run_id
                )
            )
            assert hold.state == "reserved" and hold.settled_usd is None
            occupancy = await research_reserved_occupancy(session, hold)
            if price_tier_known:
                assert occupancy > hold.reserved_usd
            else:
                assert occupancy == hold.reserved_usd
            if price_tier_known:
                proof = await read_terminal_proof(
                    session, run_id=member.run_id, now=now + timedelta(seconds=1)
                )
                assert proof.known and not proof.budget_settled
            else:
                from nexus.agents.research_stages.protocol import ProtocolRejected

                # Unknown acceptance must not waive the separately verified capacity overrun.
                with pytest.raises(ProtocolRejected, match="STAGED_TERMINAL_PROOF_INVALID"):
                    await read_terminal_proof(
                        session, run_id=member.run_id, now=now + timedelta(seconds=1)
                    )
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault",
    [
        "timeout",
        "stream_timeout",
        "failed_null",
        "incomplete_null",
        "quota_stream",
        "quota_http",
        "cache_unknown",
        "incomplete_known",
        "output_limit",
        "verification_ack_lost",
        "authorization_ack_lost",
    ],
)
async def test_native_worker_failure_never_retries_or_falls_back_and_preserves_accounting(
    migrated_database_url, tmp_path, monkeypatch, fault
):
    import httpx
    from nexus import worker
    from nexus.agents import platform_native
    from nexus.agents.research_stages.executor import StagedCommitUnconfirmed
    from unit.agents.test_http_stage_lifecycle import Body, terminal

    factory, settings, store, _ = await scope(migrated_database_url, tmp_path)
    request_id = await admit(factory, settings, store, two_flight=False)
    async with factory.begin() as session:
        session.info["sec_exhibit_store"] = store
        result = await prepare_research_request(session, settings, request_id=request_id)
    calls, clients = [], []

    def handle(request):
        calls.append(request)
        if fault == "timeout":
            raise httpx.ReadTimeout("controlled offline timeout")
        if fault == "stream_timeout":
            return httpx.Response(
                200,
                headers={"content-type": "text/event-stream"},
                stream=Body(b": private-canary\n\n", after=TimeoutError("RESPONSES_WORK_DEADLINE")),
            )
        if fault == "quota_http":
            return httpx.Response(
                429,
                headers={"content-type": "application/json"},
                stream=Body(
                    b'{"error":{"code":"project_spend_limit_exceeded","type":"insufficient_quota"}}'
                ),
            )
        value = terminal(
            "incomplete" if fault in {"incomplete_known", "output_limit"} else "completed"
        )
        if fault == "quota_stream":
            value = terminal("failed", usage=False)
            value["response"].update(
                usage=None,
                output=[],
                model="gpt-6.1-sol",
                error={
                    "type": "insufficient_quota",
                    "code": "private-canary",
                    "message": "private-canary",
                },
            )
            return httpx.Response(
                200,
                headers={"content-type": "text/event-stream"},
                stream=Body(("data: " + json.dumps(value) + "\n\n").encode()),
            )
        value["response"].update(model="gpt-6.1-sol", service_tier="default", usage=usage())
        if fault in {"failed_null", "incomplete_null"}:
            value = terminal(fault.removesuffix("_null"), usage=False)
            value["response"].update(usage=None, output=[], model="gpt-6.1-sol")
            if fault == "failed_null":
                value["response"]["error"] = {"code": "server_error", "message": "private-canary"}
            else:
                value["response"]["incomplete_details"] = {"reason": "max_output_tokens"}
        if fault == "output_limit":
            value["response"]["incomplete_details"] = {"reason": "max_output_tokens"}
        if fault == "cache_unknown":
            del value["response"]["usage"]["input_tokens_details"]["cache_write_tokens"]
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            stream=Body(("data: " + json.dumps(value) + "\n\n").encode()),
        )

    def client():
        item = httpx.AsyncClient(transport=httpx.MockTransport(handle))
        clients.append(item)
        return item

    monkeypatch.setattr(platform_native, "native_http_client", client)
    monkeypatch.setattr(
        "nexus.research.sec_exhibit_storage.S3ProviderEvidenceStore",
        lambda _settings, *, disable_environment_proxies=False: store,
    )
    if fault == "verification_ack_lost":
        original = StagedProtocol.verify

        async def lost(*args, **kwargs):
            await original(*args, **kwargs)
            raise RuntimeError("controlled lost verification acknowledgement")

        monkeypatch.setattr(StagedProtocol, "verify", lost)
    if fault == "authorization_ack_lost":
        commit = StagedProtocol._commit
        injected = [False]

        async def lost_commit(self, session, scope):
            target = (
                not injected[0]
                and await session.scalar(text("SELECT count(*) FROM research_stage_authorization"))
                == 1
            )
            await commit(self, session, scope)
            if target:
                injected[0] = True
                raise RuntimeError("controlled lost authorization acknowledgement")

        monkeypatch.setattr(StagedProtocol, "_commit", lost_commit)
    try:
        member = result.research.members[0]
        if fault == "authorization_ack_lost":
            with pytest.raises(StagedCommitUnconfirmed, match="AUTHORIZATION_COMMIT_UNCONFIRMED"):
                await worker.run_agent_worker_once(
                    settings, job_ids=(member.job_id,), formal_stage_capacity=True
                )
        else:
            assert await worker.run_agent_worker_once(
                settings, job_ids=(member.job_id,), formal_stage_capacity=True
            )
        assert len(calls) == (0 if fault == "authorization_ack_lost" else 1)
        assert all(c.is_closed for c in clients)
        async with factory() as session:
            holds = (await session.scalars(select(AgentDailyBudgetReservationRecord))).all()
            hold = next(h for h in holds if h.run_id == member.run_id)
            known = fault in {"incomplete_known", "output_limit", "verification_ack_lost"}
            assert hold.state == ("settled" if known else "reserved")
            assert hold.settled_usd == (Decimal("0.0299") if known else None)
            assert all(
                h.state == "reserved" and h.settled_usd is None
                for h in holds
                if h.run_id != member.run_id
            )
            assert await session.scalar(text("SELECT count(*) FROM job_attempts")) == 1
            assert (
                await session.scalar(text("SELECT count(*) FROM research_stage_authorization")) == 1
            )
            if fault == "authorization_ack_lost":
                from nexus.agents.research_stages.protocol import ProtocolRejected

                assert (
                    await session.scalar(text("SELECT count(*) FROM research_stage_terminal")) == 0
                )
                with pytest.raises(ProtocolRejected, match="STAGED_TERMINAL_PROOF_INVALID"):
                    await read_terminal_proof(
                        session,
                        run_id=member.run_id,
                        now=await session.scalar(text("SELECT clock_timestamp()")),
                    )
            else:
                proof = await read_terminal_proof(
                    session,
                    run_id=member.run_id,
                    now=await session.scalar(text("SELECT clock_timestamp()")),
                )
                assert proof is not None and proof.known is known
                if fault in {"failed_null", "incomplete_null", "quota_stream", "quota_http"}:
                    from nexus.persistence.models.runtime import Job
                    from nexus.workbench.research_summary import _project
                    from nexus.workbench.research_terminal import terminal_description

                    run = await session.get(AgentResearchRunRecord, member.run_id)
                    job = await session.get(Job, member.job_id)
                    now = await session.scalar(text("SELECT clock_timestamp()"))
                    summary = await _project(
                        session,
                        instrument_id=run.instrument_id,
                        symbol="TEST",
                        run=run,
                        jobs=(job,),
                        reader=None,
                        read_at=now,
                    )
                    assert summary.reason_code == "model_usage_uncertain"
                    message = summary.limitations[0].text
                    reason = (
                        "模型服务返回失败（服务端错误）"
                        if fault == "failed_null"
                        else "模型响应未完成（达到输出上限）"
                    )
                    if fault == "quota_stream":
                        assert "服务商余额和限额" in message and "费用未知" in message
                    elif fault == "quota_http":
                        assert "项目支出已达上限" in message and "费用未知" in message
                    else:
                        assert (
                            message == f"初步研究阶段{reason}，用量为空。费用未知，原预算预留不变。"
                        )
                    assert "private-canary" not in summary.model_dump_json()
                    for wrong in (
                        {"run_id": uuid4()},
                        {"stage": 2},
                        {"read_at": job.finished_at - timedelta(microseconds=1)},
                    ):
                        args = {"run_id": member.run_id, "job": job, "stage": 1, "read_at": now}
                        assert await terminal_description(session, **(args | wrong)) is None
                if fault in {"timeout", "stream_timeout"}:
                    from nexus.ops.research_budget_diagnostic import timing_metadata
                    from nexus.ops.research_workload_inspection import inspect_native_timing
                    from nexus.persistence.models.agents import AgentResearchOutputRecord

                    failed = await session.scalar(
                        select(AgentResearchOutputRecord).where(
                            AgentResearchOutputRecord.run_id == member.run_id,
                            AgentResearchOutputRecord.status == "failed",
                        )
                    )
                    assert failed is not None
                    trace = timing_metadata([failed])["native_timeline_ms"]
                    assert await inspect_native_timing(settings, run_id=member.run_id) == {
                        "status": "timing_observed",
                        "native_timeline_ms": trace,
                    }
                    assert set(trace) == {"preparation", "research"}
                    points = trace["research"]
                    assert points["send_started"] <= points["client_cleanup_returned"]
                    assert ("headers_received" in points) is (fault == "stream_timeout")
                    assert ("first_body_chunk" in points) is (fault == "stream_timeout")
                    assert "first_event" not in points and "terminal_seen" not in points
                    assert "private-canary" not in json.dumps(failed.payload)
                if fault in {"incomplete_known", "output_limit"}:
                    from nexus.api.routes.research import _hydrate_response
                    from nexus.persistence.models.agents import AgentResearchOutputRecord

                    run = await session.get(AgentResearchRunRecord, member.run_id)
                    output = await session.scalar(
                        select(AgentResearchOutputRecord)
                        .where(AgentResearchOutputRecord.run_id == member.run_id)
                        .order_by(AgentResearchOutputRecord.sequence.desc())
                        .limit(1)
                    )
                    original_payload = dict(output.payload)
                    view = await _hydrate_response(session, run, output)
                    assert view.status == "failed" and view.intent is None
                    assert view.abstention_reason == (
                        "model_output_limit_reached"
                        if fault == "output_limit"
                        else "model_research_stopped"
                    )
                    assert view.settled_cost_usd == str(hold.settled_usd)
                    assert output.payload == original_payload
        if fault in {"cache_unknown", "timeout"}:
            from nexus.paper.independent_unknown_proof import independent_unknown_proof
            from nexus.paper.manual_request import require_manual_account_available
            from nexus.paper.research_request import finish_research_request
            from nexus.persistence.models.manual_paper import ManualPaperRequest

            async with factory.begin() as session:
                row = await session.get(ManualPaperRequest, request_id)
                ended = await finish_research_request(session, row=row, cancel_unused=True)
                assert ended.status == "unknown"
                now = await session.scalar(text("SELECT clock_timestamp()"))
                native_proof = await independent_unknown_proof(session, row=row, now=now)
                assert native_proof["unknown_run_ids"] == [str(member.run_id)]
                with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
                    await require_manual_account_available(
                        session, account_id=settings.agent_paper_account_id, now=now
                    )
                held = await session.scalar(
                    select(AgentDailyBudgetReservationRecord).where(
                        AgentDailyBudgetReservationRecord.run_id == member.run_id
                    )
                )
                assert held.state == "reserved" and held.settled_usd is None
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("changed", ["credential", "material"])
async def test_native_preclaim_rejects_changed_authority_without_claim_or_send(
    migrated_database_url, tmp_path, monkeypatch, changed
):
    from copy import deepcopy

    from nexus import worker
    from nexus.agents import platform_native
    from pydantic import SecretStr

    factory, settings, store, _ = await scope(migrated_database_url, tmp_path)
    request_id = await admit(factory, settings, store, two_flight=False)
    async with factory.begin() as session:
        session.info["sec_exhibit_store"] = store
        result = await prepare_research_request(session, settings, request_id=request_id)
    monkeypatch.setattr(
        "nexus.research.sec_exhibit_storage.S3ProviderEvidenceStore", lambda *_, **__: store
    )

    def forbidden():
        pytest.fail("preclaim refusal must not create an HTTP client")

    monkeypatch.setattr(platform_native, "native_http_client", forbidden)
    if changed == "credential":
        settings = settings.model_copy(
            update={"openai_api_key": SecretStr("sk-proj-" + "different-synthetic" * 4)}
        )
        reason = "PLATFORM_HTTP_CREDENTIAL_CHANGED"
    else:
        original = platform_native.native_prepared_material

        async def drift(*args, **kwargs):
            compiler, request, refs, inputs = await original(*args, **kwargs)
            inputs = deepcopy(inputs)
            inputs["new_unfrozen_material"] = "not in the prepared input"
            return compiler, request, refs, inputs

        monkeypatch.setattr(platform_native, "native_prepared_material", drift)
        reason = "CODEX_TOOL_CITATION_BINDING_INVALID"
    try:
        with pytest.raises(ValueError, match=reason):
            await worker.run_agent_worker_once(
                settings, job_ids=(result.research.members[0].job_id,), formal_stage_capacity=True
            )
        async with factory() as session:
            assert await session.scalar(text("SELECT count(*) FROM job_attempts")) == 0
            assert (
                await session.scalar(text("SELECT count(*) FROM research_stage_authorization")) == 0
            )
            assert (
                await session.scalar(
                    text(
                        "SELECT count(*) FROM agent_daily_budget_reservations "
                        "WHERE state='reserved' AND settled_usd IS NULL"
                    )
                )
                == 3
            )
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_native_host_preclaim_refusal_closes_only_proved_unused_members(
    migrated_database_url, tmp_path, monkeypatch
):
    from nexus.agents import platform_native
    from nexus.ops.manual_paper_host import dispatch_pure_research_request
    from nexus.paper.manual_request import read_manual_request, require_manual_account_available
    from nexus.persistence.models.manual_paper import ManualPaperRequest
    from pydantic import SecretStr

    factory, settings, store, _ = await scope(migrated_database_url, tmp_path)
    request_id = await admit(factory, settings, store, claim=False)
    from nexus.paper import research_request

    prepare = research_request.prepare_research_request

    async def changed_after_prepare(session, *args, **kwargs):
        session.info["sec_exhibit_store"] = store
        result = await prepare(session, *args, **kwargs)
        settings.openai_api_key = SecretStr("different-synthetic")
        return result

    monkeypatch.setattr(research_request, "prepare_research_request", changed_after_prepare)
    monkeypatch.setattr(
        "nexus.research.sec_exhibit_storage.S3ProviderEvidenceStore", lambda *_: store
    )
    monkeypatch.setattr(
        "nexus.monitoring.disclosure_context.configured_exhibit_store", lambda *_: store
    )

    def forbidden():
        pytest.fail("pure preparation refusal must not send")

    monkeypatch.setattr(platform_native, "native_http_client", forbidden)
    try:
        assert await dispatch_pure_research_request(settings, request_id=request_id)
        async with factory() as session:
            row = await session.get(ManualPaperRequest, request_id)
            result = await read_manual_request(session, row)
            assert result.status == "unavailable"
            assert (
                await session.scalar(text("SELECT count(*) FROM research_stage_authorization")) == 0
            )
            holds = (await session.scalars(select(AgentDailyBudgetReservationRecord))).all()
            assert len(holds) == 3 and all(
                h.state == "released" and h.settled_usd is None for h in holds
            )
            assert (
                await session.scalar(
                    text(
                        "SELECT count(*) FROM audit_events WHERE action='research.request_failure' "
                        "AND payload->>'failure_code'='PLATFORM_HTTP_CREDENTIAL_CHANGED'"
                    )
                )
                == 1
            )
            await require_manual_account_available(
                session,
                account_id=settings.agent_paper_account_id,
                now=await session.scalar(text("SELECT clock_timestamp()")),
            )
    finally:
        await factory.kw["bind"].dispose()


async def astra_settings(factory, settings, monkeypatch):
    from integration.test_sdk_astra_budget_pg import _paid_profile
    from nexus.monitoring.auto_increment_policy import enable_scope
    from nexus.paper.native_budget import ASTRA_LIMIT
    from nexus.persistence.models.backtest import (
        ExchangeCalendarAuthorityRecord,
        ExchangeCalendarSessionRecord,
    )

    async with factory.begin() as session:
        model = await _paid_profile(session, monkeypatch)
        now = await session.scalar(text("SELECT clock_timestamp()"))
        cid = uuid4()
        session.add(
            ExchangeCalendarAuthorityRecord(
                id=cid,
                exchange="XNYS",
                version="frozen-batch",
                source="fixture",
                range_start=now.date() - timedelta(days=1),
                range_end=now.date() + timedelta(days=4),
                query_parameters={},
                completeness_status="complete",
                content_hash="d" * 64,
                published_at=now,
                created_at=now,
            )
        )
        await session.flush()
        for offset in (2, 3):
            start = now.replace(hour=14, minute=30) + timedelta(days=offset)
            end = start + timedelta(hours=6)
            session.add(
                ExchangeCalendarSessionRecord(
                    calendar_authority_id=cid,
                    session=start.date(),
                    market_open_at=start,
                    market_close_at=end,
                    decision_at=end,
                    created_at=now,
                )
            )
        await enable_scope(
            session,
            account_id=settings.agent_paper_account_id,
            candidate_batch_id=settings.agent_paper_candidate_batch_id,
        )
        return settings.model_copy(
            update=dict(
                agent_daily_budget_usd=ASTRA_LIMIT,
                agent_paper_formal_model_config_id=model.id,
                openai_reasoning_model=model.model_id,
                openai_extraction_model=model.model_id,
            )
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["last_guard", "history_changed", "lost_commit"])
async def test_manifest_claim_never_publishes_before_confirmed_commit(
    migrated_database_url, tmp_path, monkeypatch, fault
):
    from contextlib import asynccontextmanager

    from nexus import worker
    from nexus.jobs import repository
    from nexus.ops import manual_paper_host
    from nexus.paper.research_request import finish_research_request
    from nexus.persistence.models.manual_paper import ManualPaperRequest

    factory, settings, store, _ = await scope(migrated_database_url, tmp_path)
    try:
        request_id = await admit(factory, settings, store)
        async with factory.begin() as session:
            session.info["sec_exhibit_store"] = store
            view = await prepare_research_request(session, settings, request_id=request_id)
        members = view.research.members
        original = repository.claim_next_job
        attempts = []

        async def claim(session, **kwargs):
            attempts.append(kwargs["job_ids"][0])
            if fault == "last_guard" and len(attempts) == len(members):
                assert (
                    await session.scalar(text("SELECT count(*) FROM job_attempts"))
                    == len(members) - 1
                )

                async def refuse(*_):
                    return False

                kwargs["locked_job_guard"] = refuse
            return await original(session, **kwargs)

        @asynccontextmanager
        async def begin():
            async with factory() as session, session.begin():
                session.info["sec_exhibit_store"] = store
                yield session
            if fault == "lost_commit":
                raise RuntimeError("COMMIT_OUTCOME_UNCONFIRMED")

        async def forbidden(*args, **kwargs):
            pytest.fail("no dispatch before a confirmed complete claim")

        with monkeypatch.context() as patch:
            patch.setattr(manual_paper_host, "session_factory", lambda _: factory)
            patch.setattr(factory, "begin", begin)
            patch.setattr(repository, "claim_next_job", claim)
            patch.setattr(worker, "execute_research_member", forbidden)
            if fault == "history_changed":
                from nexus.paper import independent_history_scope

                recheck = independent_history_scope.recheck

                async def drift(session, row, **kwargs):
                    if isinstance(kwargs.get("run_id"), frozenset):
                        assert kwargs["run_id"] == {m.run_id for m in members}
                        assert await session.scalar(
                            text("SELECT count(*) FROM job_attempts")
                        ) == len(members)
                        raise ValueError("MANUAL_ACCOUNT_BUSY_OR_UNKNOWN")
                    return await recheck(session, row, **kwargs)

                patch.setattr(independent_history_scope, "recheck", drift)
            with pytest.raises(
                (ValueError, RuntimeError),
                match={
                    "lost_commit": "COMMIT_OUTCOME_UNCONFIRMED",
                    "history_changed": "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN",
                    "last_guard": "RESEARCH_DISPATCH_INVALID",
                }[fault],
            ):
                await manual_paper_host._dispatch_research_members(
                    settings, view=view, by_manifest=True
                )
        assert attempts == [m.job_id for m in members]
        async with factory.begin() as session:
            expected = len(members) if fault == "lost_commit" else 0
            assert await session.scalar(text("SELECT count(*) FROM job_attempts")) == expected
            assert await session.scalar(text("SELECT count(*) FROM job_leases")) == expected
            assert not await session.scalar(
                text("SELECT count(*) FROM research_stage_authorization")
            )
            if expected:
                request = await session.get(ManualPaperRequest, request_id)
                with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
                    await finish_research_request(session, row=request, cancel_unused=True)
                assert (
                    await session.scalar(
                        text(
                            "SELECT count(*) FROM agent_daily_budget_reservations "
                            "WHERE state='reserved'"
                        )
                    )
                    == expected
                )
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "count,astra", [(n, False) for n in range(1, 6)] + [(n, True) for n in (1, 2, 3, 5, 6, 10)]
)
async def test_native_host_manifest_uses_existing_dispatch_and_public_closeout(
    migrated_database_url, tmp_path, monkeypatch, count, astra
):
    import asyncio
    from unittest.mock import AsyncMock

    from nexus.agents import platform_native
    from nexus.agents.research_dispatch import current_dispatch
    from nexus.agents.research_stages import executor
    from nexus.ops.manual_paper_host import dispatch_pure_research_request
    from nexus.paper.manual_request import read_manual_request, require_manual_account_available
    from nexus.persistence.models.manual_paper import ManualPaperRequest

    factory, settings, store, _ = await scope(
        migrated_database_url,
        tmp_path,
        symbols=("AAPL", "NVDA", "AVGO", "MSFT", "AMD", "META", "HD", "AMZN", "V", "NFLX")[:count],
    )
    settings = settings.model_copy(update={"agent_daily_budget_usd": Decimal("13")})
    if astra:
        settings = await astra_settings(factory, settings, monkeypatch)
    if count > 5:
        from nexus.paper.candidate_batch import validate_agent_paper_candidate_batch

        async with factory.begin() as session:
            with pytest.raises(ValueError, match="CANDIDATE_BATCH_INVALID"):
                await validate_agent_paper_candidate_batch(
                    session,
                    batch_id=settings.agent_paper_candidate_batch_id,
                    account_id=settings.agent_paper_account_id,
                    as_of=await session.scalar(text("SELECT clock_timestamp()")),
                )
        with pytest.raises(ValueError, match="CANDIDATE_BATCH_INVALID"):
            await admit(factory, settings, store, claim=False, two_flight=False)
    request_id = await admit(factory, settings, store, claim=False)
    from nexus.agents.research_stages import routes
    from nexus.paper import independent_history_scope

    qualified = AsyncMock(wraps=routes.formal_stage_job_qualified)
    monkeypatch.setattr(routes, "formal_stage_job_qualified", qualified)
    reviews = AsyncMock(wraps=independent_history_scope.recheck)
    monkeypatch.setattr(independent_history_scope, "recheck", reviews)
    original = platform_native.native_prepared_material
    compiled = []
    preparing = set()
    all_preparing = asyncio.Event()
    peak = 0
    bind = AsyncMock(wraps=executor.database_read_only_tools)
    monkeypatch.setattr(executor, "database_read_only_tools", bind)

    async def record_material(session, *, run, model):
        nonlocal peak
        dispatch = current_dispatch()
        if dispatch is not None:
            compiled.append(run.id)
        if dispatch is None or not dispatch.claims:
            return await original(session, run=run, model=model)
        assert await session.scalar(text("SHOW transaction_read_only")) == "on"
        preparing.add(run.id)
        peak = max(peak, len(preparing))
        try:
            # Hold only the test reader open. Even a very fast first stock
            # must allow every sibling to enter before it can finish.
            if len(preparing) == count:
                all_preparing.set()
            await all_preparing.wait()
            return await original(session, run=run, model=model)
        finally:
            preparing.remove(run.id)

    monkeypatch.setattr(platform_native, "native_prepared_material", record_material)
    first = asyncio.Event()
    research = []
    running = []

    async def concurrent(payload):
        async with factory() as session:
            running.append(
                await session.scalar(text("SELECT count(*) FROM jobs WHERE status='running'"))
            )
        if payload["stage"] == "research":
            research.append(payload)
            if len(research) == count:
                first.set()
            await first.wait()

    requests, clients = install_sol_http(
        monkeypatch,
        store,
        on_request=concurrent,
        before_headers=send_mock_headers,
        expected_model=settings.openai_reasoning_model,
    )
    try:
        async with asyncio.timeout(30):
            assert await dispatch_pure_research_request(settings, request_id=request_id)
        # Only the qualification under the Job lock is needed to bind the new route.
        assert qualified.await_count == count
        assert len({call.args[1].id for call in qualified.await_args_list}) == count
        assert max(running) == count and all(n <= count for n in running)
        # One preclaim and one whole-batch check, then every paid stage.
        checks = [
            call.kwargs["run_id"] for call in reviews.await_args_list if call.kwargs.get("run_id")
        ]
        assert len(checks) == 2 + 3 * count
        assert checks[1] == frozenset(compiled)
        assert all(checks[2:].count(r) == 3 for r in set(compiled))
        # One complete preclaim, then each owner independently rechecks its own material.
        assert peak == count
        assert len(compiled) == 2 * count
        assert len(set(compiled)) == count and all(compiled.count(r) == 2 for r in set(compiled))
        assert bind.await_count == count
        assert len(requests) == 3 * count and all(
            requests.count(stage) == count for stage in ["research", "critique", "synthesis"]
        )
        assert len(clients) == 3 * count and all(c.is_closed for c in clients)
        async with factory() as session:
            row = await session.get(ManualPaperRequest, request_id)
            result = await read_manual_request(session, row)
            assert result.status == "completed" and len(result.research.members) == count
            assert all(m.usage_known for m in result.research.members)
            assert result.execution_locked and result.cycle_id is None
            assert row.account_id == settings.agent_paper_account_id
            assert (
                await session.execute(
                    text("""
                SELECT count(*), count(DISTINCT a.created_at), count(DISTINCT j.started_at)
                FROM research_request_manifests m
                JOIN research_request_members x ON x.manifest_id=m.id
                JOIN jobs j ON j.id=x.job_id AND j.status='succeeded' AND j.attempt_count=1
                JOIN job_attempts a ON a.job_id=x.job_id
                JOIN agent_daily_budget_reservations b ON b.run_id=x.run_id
                WHERE m.request_id=:id AND b.state='settled' AND b.settled_usd>0
            """),
                    dict(id=request_id),
                )
            ).one() == (count, 1, 1)
            coverage = set(
                (
                    await session.execute(
                        text("""
                SELECT run_id, kind FROM research_monitor_coverage WHERE account_id=:id
            """),
                        dict(id=row.account_id),
                    )
                ).all()
            )
            assert coverage == {
                (m.run_id, kind)
                for m in result.research.members
                for kind in ("price", "disclosure")
            }
            if astra:
                from nexus.agents.platform_native import native_reservation_usd

                model = await session.get(AgentModelConfigRecord, row.model_config_id)
                for member in result.research.members:
                    run = await session.get(AgentResearchRunRecord, member.run_id)
                    binding, allocation = await read_native_allocation(session, run=run)
                    assert binding["version"] == 2
                    assert run.reserved_cost_usd == native_reservation_usd(model, allocation)
                    assert (
                        0
                        < run.settled_cost_usd
                        <= run.reserved_cost_usd
                        < model.worst_case_cost_usd
                    )
                    assert not await session.scalar(
                        text(
                            "SELECT nexus_sol_native_route_valid(jsonb_populate_record(rt,"
                            "jsonb_build_object('job_id',gen_random_uuid()))) "
                            "FROM research_stage_route rt WHERE run_id=:run"
                        ),
                        dict(run=run.id),
                    )
            await require_manual_account_available(
                session,
                account_id=settings.agent_paper_account_id,
                now=await session.scalar(text("SELECT clock_timestamp()")),
            )
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_frozen_batch_queue_checks_pending_cost_without_charging_the_context_window(
    migrated_database_url, tmp_path, monkeypatch
):
    from unittest.mock import AsyncMock

    from nexus.agents import persistence
    from nexus.paper.independent_history_scope import BUDGET, require_capacity

    factory, settings, _, _ = await scope(migrated_database_url, tmp_path)
    try:
        settings = await astra_settings(factory, settings, monkeypatch)
        usage = AsyncMock(return_value=Decimal("18.0377012"))
        monkeypatch.setattr(persistence, "_shared_daily_budget_used", usage)
        async with factory.begin() as session:
            session.info["engine_settings"] = settings
            args = dict(
                account_id=settings.agent_paper_account_id,
                batch_id=settings.agent_paper_candidate_batch_id,
                model_id=settings.agent_paper_formal_model_config_id,
                daily_limit=settings.agent_daily_budget_usd,
                now=await session.scalar(text("SELECT clock_timestamp()")),
            )
            assert await require_capacity(session, **args) is None
            usage.return_value = settings.agent_daily_budget_usd - Decimal("0.01")
            with pytest.raises(ValueError, match=BUDGET):
                await require_capacity(session, **args)
            assert (
                await session.scalar(text("SELECT count(*) FROM agent_daily_budget_reservations"))
                == 0
            )
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_frozen_batch_last_reserve_refusal_rolls_back_before_dispatch(
    migrated_database_url, tmp_path, monkeypatch
):
    from nexus.agents.budget import BudgetExhausted
    from nexus.ops.manual_paper_host import dispatch_pure_research_request
    from nexus.paper import routine_budget
    from nexus.paper.independent_history_scope import BUDGET
    from nexus.persistence.models.runtime import AuditEvent

    factory, settings, store, _ = await scope(migrated_database_url, tmp_path)
    original = routine_budget._shared_daily_budget_used
    seen = []

    async def occupied(session, *, business_date):
        used = await original(session, business_date=business_date)
        seen.append(used)
        # Leave less than the last wire requires without changing the cap.
        if len(seen) == 3:
            return settings.agent_daily_budget_usd - Decimal("0.01")
        return used

    try:
        settings = await astra_settings(factory, settings, monkeypatch)
        request_id = await admit(factory, settings, store, claim=False)
        requests, _ = install_sol_http(
            monkeypatch, store, expected_model=settings.openai_reasoning_model
        )
        monkeypatch.setattr(routine_budget, "_shared_daily_budget_used", occupied)
        with pytest.raises(BudgetExhausted, match="ROUTINE_NATURAL_BUDGET_PROTECTED"):
            await dispatch_pure_research_request(settings, request_id=request_id)
        assert len(seen) == 3 and seen[0] == 0 < seen[1] < seen[2]
        assert not requests
        async with factory() as session:
            for table in (
                "agent_research_runs",
                "agent_daily_budget_reservations",
                "research_request_manifests",
                "research_stage_authorization",
                "job_attempts",
            ):
                assert await session.scalar(text(f"SELECT count(*) FROM {table}")) == 0
            failure = await session.scalar(
                select(AuditEvent).where(AuditEvent.action == "research.request_failure")
            )
            assert failure.payload["failure_code"] == BUDGET
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_native_parallel_manifest_requires_original_dispatch_authority(
    migrated_database_url, tmp_path, monkeypatch
):
    from nexus import worker
    from nexus.agents import platform_native

    factory, settings, store, _ = await scope(migrated_database_url, tmp_path)
    request_id = await admit(factory, settings, store)
    async with factory.begin() as session:
        session.info["sec_exhibit_store"] = store
        prepared = await prepare_research_request(session, settings, request_id=request_id)

    def forbidden():
        pytest.fail("missing dispatch proof must reject before HTTP")

    monkeypatch.setattr(platform_native, "native_http_client", forbidden)
    monkeypatch.setattr(
        "nexus.research.sec_exhibit_storage.S3ProviderEvidenceStore", lambda *_: store
    )
    try:
        with pytest.raises(ValueError, match="RESEARCH_ONLY_POOL_BINDING_INVALID"):
            await worker.run_agent_worker_once(
                settings, job_ids=(prepared.research.members[0].job_id,), formal_stage_capacity=True
            )
        async with factory() as session:
            assert await session.scalar(text("SELECT count(*) FROM job_attempts")) == 0
            assert (
                await session.scalar(text("SELECT count(*) FROM research_stage_authorization")) == 0
            )
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_native_formal_worker_retains_original_cycle_and_output_gate(
    migrated_database_url, monkeypatch
):
    from unittest.mock import AsyncMock

    from integration.test_sol_native_preparation_pg import (
        test_formal_root_preserves_cycle_owner_and_freezes_native_sol_routes as prepare,
    )
    from nexus import worker
    from nexus.agents import paper_context
    from nexus.agents.capacity_cycle import capacity_output_mode_qualified
    from nexus.agents.codex_formal_stage import formal_stage_output_qualified
    from nexus.api.research_stages import read_stage_trace
    from nexus.monitoring import source_qualification
    from nexus.persistence.models.agents import AgentResearchOutputRecord
    from nexus.strategy.intents import ResearchIntent
    from sqlalchemy import func

    requests, clients = install_sol_http(monkeypatch, None)

    async def validate(factory, settings, cycle_id):
        async with factory() as session:
            routes = (
                await session.execute(
                    text("SELECT run_id,job_id FROM research_stage_route ORDER BY run_id")
                )
            ).all()
        from nexus.ops.agent_paper_formal import (
            require_formal_host_trigger_profile,
            resolve_formal_host_cycle_profile,
        )
        from nexus.persistence.models.paper import AgentPaperCycleRecord

        async with factory() as session:
            at = await session.scalar(select(func.clock_timestamp()))
            cycle = await session.get(AgentPaperCycleRecord, cycle_id)
        await require_formal_host_trigger_profile(settings, now=at)
        from nexus.settings import AgentRuntimeMode

        sdk_with_native_identity = settings.model_copy(
            update={"agent_runtime_mode": AgentRuntimeMode.CODEX_SDK}
        )
        with pytest.raises(ValueError, match="CODEX_FORMAL_HOST_PROFILE_INVALID"):
            await require_formal_host_trigger_profile(sdk_with_native_identity, now=at)
        with pytest.raises(ValueError, match="CODEX_FORMAL_HOST_PROFILE_INVALID"):
            await resolve_formal_host_cycle_profile(
                sdk_with_native_identity,
                account_id=cycle.account_id,
                cycle_id=cycle_id,
                research_job_id=routes[0].job_id,
            )
        assert await resolve_formal_host_cycle_profile(
            settings,
            account_id=cycle.account_id,
            cycle_id=cycle_id,
            research_job_id=routes[0].job_id,
        )
        for rid, jid in routes:
            assert await worker.run_agent_worker_once(
                settings, job_ids=(jid,), formal_stage_capacity=True
            )
            async with factory() as session:
                run = await session.get(AgentResearchRunRecord, rid)
                if run.status != "completed":
                    print(
                        "synthetic formal diagnostic",
                        await session.scalar(
                            text(
                                "SELECT payload->'diagnostic' FROM agent_research_outputs "
                                "WHERE run_id=:id AND status='failed'"
                            ),
                            {"id": run.id},
                        ),
                    )
                assert run.status == "completed"
                now = await session.scalar(select(func.clock_timestamp()))
                assert await formal_stage_output_qualified(session, rid, decision_time=now)
                assert await capacity_output_mode_qualified(session, run, formal=True)
                assert not await capacity_output_mode_qualified(session, run, formal=False)
                trace = await read_stage_trace(session, run)
                assert trace.status == "verified"
                if rid == routes[0].run_id:
                    output = (
                        await session.scalars(
                            select(AgentResearchOutputRecord).where(
                                AgentResearchOutputRecord.run_id == rid,
                                AgentResearchOutputRecord.status == "completed",
                                AgentResearchOutputRecord.role.is_(None),
                            )
                        )
                    ).one()
                    read_context = AsyncMock(
                        wraps=source_qualification.read_agent_paper_research_context
                    )
                    read_context_again = AsyncMock(
                        wraps=paper_context.revalidate_frozen_agent_paper_context
                    )
                    intent = ResearchIntent.model_validate(output.intent)
                    with monkeypatch.context() as observed:
                        observed.setattr(
                            source_qualification, "read_agent_paper_research_context", read_context
                        )
                        observed.setattr(
                            paper_context,
                            "revalidate_frozen_agent_paper_context",
                            read_context_again,
                        )
                        context, _, _ = await source_qualification._qualify_source(
                            session,
                            run=run,
                            output=output,
                            intent=intent,
                            account_id=cycle.account_id,
                            now=now,
                        )
                    assert context.cycle_id == cycle_id
                    read_context.assert_awaited_once()
                    read_context_again.assert_not_awaited()
                    with pytest.raises(ValueError, match="^MONITOR_SOURCE_INVALID$"):
                        await source_qualification._qualify_source(
                            session,
                            run=run,
                            output=output,
                            intent=intent,
                            account_id=uuid4(),
                            now=now,
                        )
        # The workbench may combine original rows, never the qualification.
        # Replay a duplicate attempt in the result only, without a business write.
        from nexus.persistence.models.runtime import JobAttempt
        from nexus.workbench.snapshot_rows import snapshot_rows
        from sqlalchemy import event

        async with factory.begin() as reader:
            await reader.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            calls = []
            duplicate = False

            @event.listens_for(reader.sync_session, "do_orm_execute", retval=True)
            def observe(state):
                if state.is_select and state.is_orm_statement:
                    fields = tuple(x["expr"] for x in state.statement.column_descriptions)
                    if len(fields) == 2 and fields[1] is AgentModelConfigRecord:
                        calls.append("run")
                    if (
                        len(fields) == 2
                        and fields[0] is AgentModelConfigRecord
                        and fields[1] is JobAttempt
                    ):
                        calls.append("attempt")
                        if duplicate:
                            frozen = state.invoke_statement().freeze()
                            assert len(frozen.data) == 1
                            return frozen.with_new_rows([tuple(frozen.data[0])] * 2)()
                return None

            async def check():
                return await formal_stage_output_qualified(reader, rid, decision_time=now)

            async with snapshot_rows(reader):
                assert await check()
                assert not calls
                async with paper_context.verified_paper_context_scope(
                    reader, reuse_daily_sec_parses=True
                ):
                    assert await check()
                    assert calls == ["run", "attempt"]
                    duplicate = True
                    assert not await check()
                    assert calls == ["run", "attempt"] * 2
                    duplicate = False
                    assert await check()
                    assert calls == ["run", "attempt"] * 3
                assert await check()
                assert calls == ["run", "attempt"] * 3
        assert len(requests) == 9 and all(c.is_closed for c in clients)

    await prepare(migrated_database_url, monkeypatch, after_prepared=validate)


@pytest.mark.asyncio
async def test_native_increment_worker_settles_only_child_and_retains_parent(
    migrated_database_url, monkeypatch
):
    from integration.test_sol_native_preparation_pg import (
        test_normal_increment_selects_sol_and_retains_exact_sdk_predecessor as prepare,
    )
    from nexus import worker
    from nexus.monitoring.admission import finish_increment, require_monitor_account_available
    from nexus.monitoring.source_qualification import load_qualified_source
    from nexus.persistence.models.agents import AgentResearchOutputRecord
    from sqlalchemy import func

    async def validate(factory, settings, member, trigger, parent):
        requests, clients = install_sol_http(monkeypatch, None)
        async with factory() as session:
            before = tuple(
                await session.scalars(
                    text(
                        "SELECT to_jsonb(o)::text FROM agent_research_outputs o "
                        "WHERE run_id=:id ORDER BY sequence"
                    ),
                    {"id": parent.id},
                )
            )
        assert await worker.run_agent_worker_once(
            settings, job_ids=(member.job_id,), formal_stage_capacity=True
        )
        async with factory.begin() as session:
            child = await session.get(AgentResearchRunRecord, member.run_id)
            assert child.status == "completed"
            assert child.settled_cost_usd == Decimal("0.0897")
            now = await session.scalar(select(func.clock_timestamp()))
            result = await finish_increment(
                session, account_id=settings.agent_paper_account_id, trigger_id=trigger.id, now=now
            )
            assert result.status == "completed"
            output = await session.scalar(
                select(AgentResearchOutputRecord).where(
                    AgentResearchOutputRecord.run_id == child.id,
                    AgentResearchOutputRecord.status == "completed",
                )
            )
            source = await load_qualified_source(
                session, account_id=settings.agent_paper_account_id, output_id=output.id, now=now
            )
            assert source.run.id == child.id and source.context.parent_run_id == parent.id
            await require_monitor_account_available(
                session, account_id=settings.agent_paper_account_id, now=now
            )
            after = tuple(
                await session.scalars(
                    text(
                        "SELECT to_jsonb(o)::text FROM agent_research_outputs o "
                        "WHERE run_id=:id ORDER BY sequence"
                    ),
                    {"id": parent.id},
                )
            )
            assert before == after
        assert requests == ["research", "critique", "synthesis"] and len(clients) == 3
        assert all(c.is_closed for c in clients)

    await prepare(migrated_database_url, monkeypatch, after_admitted=validate)


@pytest.mark.asyncio
async def test_native_formal_uncalled_pair_requires_cycle_closeout(
    migrated_database_url, monkeypatch, tmp_path
):
    await test_normal_sol_formal_research_reconciles_monitor_plans_once(
        migrated_database_url, monkeypatch, tmp_path, grouped=True, stop_before_send=True
    )


@pytest.mark.asyncio
async def test_native_formal_legacy_preparation_keeps_two_slots(
    migrated_database_url, monkeypatch, tmp_path
):
    from nexus.paper import agent_cycle

    append = agent_cycle._append_event

    async def previous(session, cycle, before, after, code, facts, **kwargs):
        if code == "RESEARCH_JOBS_PREPARED":
            facts = {"research_run_ids": facts["research_run_ids"]}
        await append(session, cycle, before, after, code, facts, **kwargs)

    monkeypatch.setattr(agent_cycle, "_append_event", previous)
    await test_normal_sol_formal_research_reconciles_monitor_plans_once(
        migrated_database_url, monkeypatch, tmp_path, grouped=True, legacy=True
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("count", [3, 1, 2, 5])
async def test_native_formal_manifest_shares_dispatch(
    migrated_database_url, monkeypatch, tmp_path, count
):
    from functools import partial

    from integration.test_sol_portfolio_responses_pg import _run_native_portfolio_http

    complete = count in (1, 5)
    finish = (
        partial(_run_native_portfolio_http, expected_complete_code="NO_ORDER_REQUIRED")
        if complete
        else _run_native_portfolio_http
    )
    await test_normal_sol_formal_research_reconciles_monitor_plans_once(
        migrated_database_url,
        monkeypatch,
        tmp_path,
        grouped=True,
        count=count,
        portfolio_case="complete",
        after_admission=finish,
        all_approved=complete,
    )


@pytest.mark.asyncio
async def test_normal_sol_formal_research_reconciles_monitor_plans_once(
    migrated_database_url,
    monkeypatch,
    tmp_path,
    portfolio_case="orphan",
    after_admission=None,
    all_approved=False,
    after_finished=None,
    grouped=False,
    stop_before_send=False,
    count=3,
    legacy=False,
):
    from unittest.mock import AsyncMock

    from integration.test_sol_native_preparation_pg import (
        test_formal_root_preserves_cycle_owner_and_freezes_native_sol_routes as prepare,
    )
    from nexus.agents.research_stages import proof
    from nexus.monitoring.source_qualification import load_qualified_source
    from nexus.ops import agent_paper_loop as loop
    from nexus.ops import research_monitor
    from nexus.ops.platform_credentials import PLATFORM_KEY_PATH
    from nexus.persistence.models.agents import AgentResearchOutputRecord
    from nexus.persistence.models.monitoring import MonitorCoverageReceipt, MonitorPlan
    from nexus.persistence.models.paper import AgentPaperCycleRecord
    from sqlalchemy import func
    from unit.ops.test_sol_host_runtime import environment

    async def validate(factory, settings, cycle_id):
        async with factory() as session:
            cycle = await session.get(AgentPaperCycleRecord, cycle_id)
            routes = (
                await session.execute(
                    text(
                        "SELECT run_id,job_id FROM research_stage_route "
                        "WHERE scope_id=:cycle ORDER BY run_id"
                    ),
                    {"cycle": cycle_id},
                )
            ).all()
        config = environment()
        config.pop("OPENAI_API_KEY")
        config.update(
            DATABASE_URL=migrated_database_url,
            NEXUS_AGENT_PAPER_ACCOUNT_ID=str(cycle.account_id),
            NEXUS_AGENT_PAPER_CANDIDATE_BATCH_ID=str(cycle.candidate_batch_id),
            NEXUS_AGENT_PAPER_FORMAL_MODEL_CONFIG_ID=str(
                settings.agent_paper_formal_model_config_id
            ),
            AGENT_DAILY_BUDGET_USD=str(settings.agent_daily_budget_usd),
        )
        secret_path = tmp_path / PLATFORM_KEY_PATH
        secret_path.parent.mkdir(parents=True)
        secret_path.write_text(settings.openai_api_key.get_secret_value())
        secret_path.chmod(0o600)
        env_file = tmp_path / "host.env"
        env_file.write_text("\n".join(f"{k}={v}" for k, v in config.items()))
        host = loop._FileEngineSettings.model_validate(
            loop.load_agent_paper_service_environment(tmp_path, {}, env_file=env_file)
        )
        async with factory.begin() as session:
            at = await session.scalar(select(func.clock_timestamp()))
            assert not await claim_next_job(
                session,
                queue=QueueName.GENERAL,
                worker_id="generic",
                now=at,
                lease_seconds=120,
                job_ids=tuple(route.job_id for route in routes),
            )
        from unit.agents.test_monitoring_producer import proposal_wire

        def reviewed_response(body, payload):
            from nexus.agents.research_dispatch import current_dispatch

            if grouped:
                assert current_dispatch() is not None
                approved = all_approved or current_dispatch(routes[-1].run_id) is None
            else:
                approved = sequential_approved
            proposal = payload.get("monitoring_proposal")
            if payload["stage"] == "synthesis":
                assessment = body["synthesis_assessment"]
                for review in assessment["reviews"]:
                    review.update(
                        status="accepted",
                        resolved=True,
                        missing_evidence=[],
                        prevented_conclusion=None,
                        rationale="已核对冻结证据。",
                    )
                assessment.update(
                    review_conclusion="sufficient",
                    uncertainties=[],
                    claims=[{"text": "证据支持继续观察并复核价格。", "citations": [0]}],
                )
                body["monitoring_adoption_hash"] = proposal["content_hash"] if approved else None
            else:
                for row in body["roles"]:
                    row["vote"] = "support"
                    if payload["stage"] == "research" and row["role"] == "market_state":
                        row["monitoring_proposal"] = proposal_wire(cycle.decision_time)
                    if payload["stage"] == "critique":
                        veto = not approved and row["role"] == "evidence_audit"
                        row["vote"] = "abstain" if veto else "support"
                        row["monitoring_review"] = {
                            "proposal_hash": proposal["content_hash"],
                            "decision": "rejected" if veto else "accepted",
                            "rationale": "核对冻结价格条件及其证据。",
                            "citations": [0],
                        }

        import asyncio

        if stop_before_send:
            from nexus.agents.research_dispatch import ResearchDispatch

            publish = ResearchDispatch.bind_claim

            def stop_after_claims(state, run_id, claim):
                publish(state, run_id, claim)
                if len(state.claims) == count:
                    state.stop(run_id)

            monkeypatch.setattr(ResearchDispatch, "bind_claim", stop_after_claims)
        width = 2 if legacy else count
        first_wave = asyncio.Barrier(width)

        async def overlap(payload):
            if grouped and len(requests) <= width:
                assert payload["stage"] == "research"
                await asyncio.wait_for(first_wave.wait(), timeout=10)

        requests, clients = install_sol_http(
            monkeypatch,
            None,
            model_response=reviewed_response,
            on_request=overlap,
            before_headers=send_mock_headers,
        )
        for index, (run_id, job_id) in enumerate(routes):
            manifest = None
            by_count = False
            if grouped:
                if index % width:
                    continue
                async with factory() as session:
                    job, manifest, by_count = await loop._read_portfolio_security_job(
                        session, cycle
                    )
                assert by_count is not legacy
                assert job.id == job_id
                assert [m.status for m in manifest.members] == ["succeeded"] * index + [
                    "queued"
                ] * (count - index)
            sequential_approved = all_approved or run_id != routes[-1].run_id
            snapshot = loop.AgentPaperLoopSnapshot(
                now=cycle.decision_time,
                cycle_id=cycle_id,
                cycle_status="researching",
                research_job_id=job_id,
                research_job_status="queued",
                research_manifest=manifest,
                formal_by_count=by_count,
            )
            assert loop.choose_loop_action(snapshot) == loop.AgentPaperLoopAction.RUN_RESEARCH_JOB
            assert (
                await loop.execute_agent_paper_loop_action(
                    host,
                    account_id=cycle.account_id,
                    repo_root=tmp_path,
                    env_file=env_file,
                    action=loop.choose_loop_action(snapshot),
                    snapshot=snapshot,
                )
                is None
            )
            if stop_before_send:
                async with factory() as session:
                    job, stopped, _ = await loop._read_portfolio_security_job(session, cycle)
                assert [m.status for m in stopped.members] == ["skipped"] * count
                from dataclasses import replace

                failed = replace(
                    snapshot,
                    research_job_id=job.id,
                    research_job_status=job.status,
                    research_manifest=stopped,
                )
                assert loop.choose_loop_action(failed) == loop.AgentPaperLoopAction.RESUME
                await loop.execute_agent_paper_loop_action(
                    host,
                    account_id=cycle.account_id,
                    repo_root=tmp_path,
                    env_file=env_file,
                    action=loop.choose_loop_action(failed),
                    snapshot=failed,
                )
                async with factory() as session:
                    _, closed, _ = await loop._read_portfolio_security_job(session, cycle)
                    assert [m.status for m in closed.members] == ["skipped"] * count
                assert not requests and not clients
                return
            async with factory() as session:
                run = await session.get(AgentResearchRunRecord, run_id)
                assert run.status == "completed" and run.settled_cost_usd == Decimal("0.0897")
        stages = ["research", "critique", "synthesis"]
        assert sorted(requests) == sorted(stages * count)
        if grouped:
            assert requests[:width] == ["research"] * width
            if legacy:
                assert requests[6:] == stages
        else:
            assert requests == stages * count
        async with factory() as session:
            output = await session.scalar(
                select(AgentResearchOutputRecord).where(
                    AgentResearchOutputRecord.run_id == routes[0].run_id,
                    AgentResearchOutputRecord.status == "completed",
                    AgentResearchOutputRecord.role.is_(None),
                )
            )
            checked_at = await session.scalar(select(func.clock_timestamp()))
            terminal = AsyncMock(wraps=proof.read_terminal_proof)
            with monkeypatch.context() as observe:
                observe.setattr(proof, "read_terminal_proof", terminal)
                qualified = await load_qualified_source(
                    session, account_id=cycle.account_id, output_id=output.id, now=checked_at
                )
            assert qualified.run.id == routes[0].run_id
            read_times = [
                call.kwargs["now"]
                for call in terminal.await_args_list
                if call.kwargs["run_id"] == qualified.run.id
            ]
            assert read_times == [checked_at]
        if portfolio_case == "orphan" and after_admission is None and not all_approved:
            await _assert_formal_source_readback(
                factory, cycle.account_id, output.id, checked_at, monkeypatch
            )
        args = research_monitor.parser().parse_args(["reconcile"])
        if grouped:
            from dataclasses import replace

            from nexus.agents.portfolio_synthesis_worker import read_synthesis_job

            async with factory() as session:
                job, done, _ = await loop._read_portfolio_security_job(session, cycle)
                assert await read_synthesis_job(session, cycle_id=cycle_id) is None
            pending = replace(
                snapshot,
                research_job_id=job.id,
                research_job_status=job.status,
                synthesis_admission_pending=True,
                research_manifest=done,
            )
            assert loop.choose_loop_action(pending) == loop.AgentPaperLoopAction.RESUME
            installed = []
            monitor_run = research_monitor.run

            async def after_commit(settings, request):
                async with factory() as session:
                    assert await read_synthesis_job(session, cycle_id=cycle_id) is not None
                assert request.completed_run_ids == frozenset(r.run_id for r in routes)
                installed.append(await monitor_run(settings, request))
                return installed[-1]

            with monkeypatch.context() as hook:
                from nexus import worker
                from nexus.ops import agent_paper_once

                # The dated fixture advances both DB and Worker clocks together.
                hook.setattr(agent_paper_once, "datetime", worker.datetime)
                hook.setattr(research_monitor, "run", after_commit)
                await loop.execute_agent_paper_loop_action(
                    host,
                    account_id=cycle.account_id,
                    repo_root=tmp_path,
                    env_file=env_file,
                    action=loop.choose_loop_action(pending),
                    snapshot=pending,
                )
            (result,) = installed
        else:
            result = await research_monitor.run(host, args)
        async with factory() as session:
            coverage = (
                await session.execute(
                    select(MonitorCoverageReceipt.reason, MonitorCoverageReceipt.quality_status)
                )
            ).all()
        if all_approved:
            assert result["installed"] == count and result["gap"] == 0, coverage
            assert ("MONITOR_AUDIT_REJECTED", "partial") not in coverage
        else:
            assert result["installed"] == count - 1 and result["gap"] == 1, coverage
            assert ("MONITOR_AUDIT_REJECTED", "partial") in coverage
        assert (
            result["execution_locked"]
            and result["model_requests"] == result["provider_requests"] == 0
        )
        again = await research_monitor.run(host, args)
        assert again["installed"] == 0 and again["recorded"] == 0
        async with factory() as session:
            plans = tuple(await session.scalars(select(MonitorPlan)))
            expected = routes if all_approved else routes[:-1]
            assert len(plans) == len(expected) and {p.source_run_id for p in plans} == {
                r.run_id for r in expected
            }
            assert (
                await session.scalar(select(func.count()).select_from(MonitorCoverageReceipt))
                == count
            )
        assert len(requests) == count * 3 and all(c.is_closed for c in clients)
        await _verify_native_portfolio_boundary(
            factory,
            host,
            cycle_id,
            monkeypatch,
            portfolio_case,
            tmp_path,
            env_file,
            after_admission,
        )
        assert len(requests) == count * 3
        if after_finished is not None:
            await after_finished(factory, host, cycle_id)

    options = {"count": count, "daily_limit": Decimal("13")} if count != 3 else {}
    await prepare(
        migrated_database_url, monkeypatch, after_prepared=validate, monitoring=True, **options
    )


async def _assert_formal_source_readback(factory, account_id, output_id, now, monkeypatch):
    """A warm ownership proof must never grant a terminal or a price check."""
    from unittest.mock import AsyncMock

    from nexus.agents import platform_native
    from nexus.agents.paper_context import verified_paper_context_scope
    from nexus.agents.research_stages import proof
    from nexus.monitoring import source_qualification

    async with factory.begin() as session:
        await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))

        async def load():
            return await source_qualification.load_qualified_source(
                session, account_id=account_id, output_id=output_id, now=now
            )

        native = AsyncMock(wraps=platform_native.native_platform_semantics)
        price = AsyncMock(wraps=source_qualification.frozen_sol_price_valid)
        with monkeypatch.context() as patch:
            patch.setattr(platform_native, "native_platform_semantics", native)
            patch.setattr(source_qualification, "frozen_sol_price_valid", price)
            async with verified_paper_context_scope(session, reuse_native_semantics=True):
                first = await load()
                assert first.run.actor_id == "local-agent-paper-cycle"

                def owner_reads():
                    return sum(call.args[1] is first.run for call in native.await_args_list)

                initial = owner_reads()
                assert initial > 0
                assert (await load()).intent == first.intent
                assert owner_reads() == initial
                assert price.await_count == 2

                from nexus.agents.paper_context import _native_semantics_read_slot
                from nexus.persistence.models.agents import AgentModelConfigRecord

                model = await session.get(AgentModelConfigRecord, first.run.model_config_id)
                assert _native_semantics_read_slot(session, first.run, model) is not None
                session.expire(first.run, ["decision_time"])
                assert _native_semantics_read_slot(session, first.run, model) is None
                await session.refresh(first.run)
                with monkeypatch.context() as deny:
                    deny.setattr(
                        source_qualification,
                        "frozen_sol_price_valid",
                        AsyncMock(return_value=False),
                    )
                    with pytest.raises(ValueError, match="^MONITOR_SOURCE_INVALID$"):
                        await load()
                with monkeypatch.context() as deny:
                    deny.setattr(proof, "read_terminal_proof", AsyncMock(return_value=None))
                    with pytest.raises(ValueError, match="^MONITOR_SOURCE_INVALID$"):
                        await load()
            assert (await load()).intent == first.intent
            assert owner_reads() > initial


async def _verify_native_portfolio_boundary(
    factory, host, cycle_id, monkeypatch, portfolio_case, root, env_file, after_admission
):
    from nexus.paper.agent_cycle import resume_schwab_agent_paper_cycle
    from nexus.persistence.models.agents import AgentPortfolioSynthesisRunRecord
    from nexus.persistence.models.paper import AgentPaperCycleEventRecord
    from sqlalchemy import func

    async with factory.begin() as session:
        at = await session.scalar(select(func.clock_timestamp()))
        result = await resume_schwab_agent_paper_cycle(
            session,
            cycle_id=cycle_id,
            idempotency_key="sol-formal-portfolio-admit",
            now=at,
            daily_limit_usd=host.agent_daily_budget_usd,
            formal_stage_capacity=True,
        )
        last = await session.scalar(
            select(AgentPaperCycleEventRecord)
            .where(AgentPaperCycleEventRecord.cycle_id == cycle_id)
            .order_by(AgentPaperCycleEventRecord.sequence.desc())
        )
        assert result.status == "researching", (last.result_code, last.fact_ids)
        portfolio = await session.scalar(
            select(AgentPortfolioSynthesisRunRecord).where(
                AgentPortfolioSynthesisRunRecord.cycle_id == cycle_id
            )
        )
        assert (
            portfolio is not None
            and portfolio.model_config_id == host.agent_paper_formal_model_config_id
        )
        from nexus.agents.portfolio_synthesis_worker import read_synthesis_job

        portfolio_job = await read_synthesis_job(session, cycle_id=cycle_id)
        assert portfolio_job is not None
        at = await session.scalar(select(func.clock_timestamp()))
        assert portfolio_job.available_at <= at
        ordinary = await claim_next_job(
            session,
            queue=QueueName.GENERAL,
            worker_id="generic",
            now=at,
            lease_seconds=120,
            job_ids=(portfolio_job.id,),
        )
        assert ordinary is None
    from nexus.agents.portfolio_synthesis_worker import (
        CodexSynthesisTransport,
        run_synthesis_job_once,
    )

    async def forbidden(*args, **kwargs):
        raise AssertionError("SDK attempted native portfolio I/O")

    monkeypatch.setattr(CodexSynthesisTransport, "invoke", forbidden)
    assert not await run_synthesis_job_once(
        factory,
        transport=CodexSynthesisTransport(formal_stage_capacity=True),
        worker_id="sdk",
        clock=lambda: at,
        job_ids=(portfolio_job.id,),
        formal_stage_capacity=True,
    )
    async with factory.begin() as session:
        from nexus.persistence.models.agents import (
            AgentPortfolioSynthesisBudgetReservationRecord,
        )
        from nexus.persistence.models.runtime import Job

        repeated = await resume_schwab_agent_paper_cycle(
            session,
            cycle_id=cycle_id,
            idempotency_key="sol-formal-portfolio-reread",
            now=await session.scalar(select(func.clock_timestamp())),
            daily_limit_usd=host.agent_daily_budget_usd,
            formal_stage_capacity=True,
        )
        assert repeated.result_code == "PORTFOLIO_SYNTHESIS_PENDING"
        assert (await read_synthesis_job(session, cycle_id=cycle_id)).id == portfolio_job.id
        job = await session.get(Job, portfolio_job.id)
        hold = await session.scalar(
            select(AgentPortfolioSynthesisBudgetReservationRecord).where(
                AgentPortfolioSynthesisBudgetReservationRecord.run_id == portfolio.id
            )
        )
        from nexus.agents.portfolio_synthesis_persistence import (
            persist_portfolio_synthesis_terminal,
        )

        for unproven in (False, None):
            with pytest.raises(
                ValueError, match="PORTFOLIO_SYNTHESIS_PLATFORM_USAGE_PROOF_REQUIRED"
            ):
                await persist_portfolio_synthesis_terminal(
                    session,
                    run_id=portfolio.id,
                    input_hash=portfolio.input_hash,
                    status="failed",
                    intent=None,
                    input_tokens=None,
                    output_tokens=None,
                    now=at,
                    provider_call_started=unproven,
                )
        assert job.status == "queued" and job.attempt_count == 0
        assert hold.state == "reserved" and hold.reserved_usd > 0 and hold.settled_usd is None
    if after_admission is not None:
        await after_admission(
            factory, host, portfolio, portfolio_job, at, monkeypatch, portfolio_case, root, env_file
        )
        return

    # A committed claim can outlive its process. Exercise normal cycle
    # recovery with no provider I/O or made-up zero-call settlement.
    from nexus.agents.portfolio_synthesis_worker import formal_synthesis_job_qualified

    async with factory.begin() as session:
        claim_at = await session.scalar(select(func.clock_timestamp()))

        async def original_owner(locked_session, job):
            return await formal_synthesis_job_qualified(locked_session, job, now=claim_at)

        claim = await claim_next_job(
            session,
            queue=QueueName.GENERAL,
            worker_id="isolated-exit",
            now=claim_at,
            lease_seconds=120,
            job_ids=(portfolio_job.id,),
            job_types=("agent.portfolio_synthesis",),
            formal_synthesis_profile=True,
            locked_job_guard=original_owner,
        )
        assert claim is not None
        member = await session.get(AgentPortfolioSynthesisRunRecord, portfolio.id)
        if portfolio_case != "prepared_orphan":
            member.status = "running"
    from datetime import timedelta

    from nexus.persistence.models.agents import AgentModelConfigRecord
    from sqlalchemy.ext.asyncio import AsyncSession

    async with factory() as session:
        model = await session.get(AgentModelConfigRecord, portfolio.model_config_id)
        after_price = model.pricing_expires_at + timedelta(seconds=1)
    original_scalar = AsyncSession.scalar

    async def historical_clock(self, statement, *args, **kwargs):
        if str(statement) == "SELECT clock_timestamp() AS clock_timestamp_1":
            return after_price
        return await original_scalar(self, statement, *args, **kwargs)

    for instant, key, expected in (
        (claim_at, "live", "researching"),
        (after_price, "expired", "unavailable"),
    ):
        if key == "expired":
            monkeypatch.setattr(AsyncSession, "scalar", historical_clock)
            from nexus.ops.agent_paper_formal import require_formal_host_trigger_profile

            # The selected Standard rates remain usable for new preparation.
            # This still cannot reopen the old synthesis claim or its hold.
            await require_formal_host_trigger_profile(host, now=instant)
        async with factory.begin() as session:
            resumed = await resume_schwab_agent_paper_cycle(
                session,
                cycle_id=cycle_id,
                idempotency_key="sol-synthesis-" + key,
                now=instant,
                daily_limit_usd=host.agent_daily_budget_usd,
                formal_stage_capacity=True,
            )
            assert resumed.status == expected, resumed
            held = await session.get(AgentPortfolioSynthesisBudgetReservationRecord, hold.id)
            original = await session.get(AgentPortfolioSynthesisRunRecord, portfolio.id)
            assert (
                held.state == "reserved"
                and held.reserved_usd == hold.reserved_usd
                and held.settled_usd is None
            )
            assert original.status == (
                ("prepared" if portfolio_case == "prepared_orphan" else "running")
                if key == "live"
                else "failed"
            )
            assert original.input_tokens is None and original.settled_cost_usd is None
            assert (await session.get(Job, portfolio_job.id)).attempt_count == 1
    async with factory.begin() as session:
        reread = await resume_schwab_agent_paper_cycle(
            session,
            cycle_id=cycle_id,
            idempotency_key="sol-synthesis-expired",
            now=after_price,
            daily_limit_usd=host.agent_daily_budget_usd,
            formal_stage_capacity=True,
        )
        assert reread.replayed and reread.status == "unavailable"
        assert reread.result_code == "PORTFOLIO_SYNTHESIS_UNAVAILABLE"
        from nexus.paper.manual_request import require_manual_account_available

        with pytest.raises(ValueError, match="MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"):
            await require_manual_account_available(
                session,
                account_id=host.agent_paper_account_id,
                now=after_price,
                read_only=True,
            )
        held = await session.get(AgentPortfolioSynthesisBudgetReservationRecord, hold.id)
        assert held.state == "reserved" and held.settled_usd is None


@pytest.mark.asyncio
async def test_late_invalid_history_fences_only_the_unsent_formal_sol_stages(
    migrated_database_url,
    monkeypatch,
):
    from integration.test_sol_native_preparation_pg import (
        test_formal_root_preserves_cycle_owner_and_freezes_native_sol_routes as prepare,
    )
    from nexus.audit.service import append_audit_event
    from nexus.paper import preparation_unknown_ack as legacy
    from nexus.worker import run_agent_worker_once

    async def after_prepared(factory, settings, cycle_id):
        async with factory() as session:
            account_id = await session.scalar(
                text("SELECT account_id FROM agent_paper_cycles WHERE id=:cycle"),
                {"cycle": cycle_id},
            )
            decision_time = await session.scalar(
                text("SELECT decision_time FROM agent_paper_cycles WHERE id=:cycle"),
                {"cycle": cycle_id},
            )
            monkeypatch.setattr(
                legacy, "_FORMAL_SUCCESSOR_POLICY_AT", decision_time - timedelta(minutes=1)
            )
            assert account_id is not None
            run_id, job_id = (
                await session.execute(
                    text(
                        "SELECT run_id,job_id FROM research_stage_route WHERE scope_id=:cycle "
                        "ORDER BY run_id LIMIT 1"
                    ),
                    {"cycle": cycle_id},
                )
            ).one()

        async def late_history(payload):
            if payload["stage"] == "research":
                async with factory.begin() as session:
                    await append_audit_event(
                        session,
                        actor_id=legacy.ACTOR,
                        action=legacy.ACTION,
                        schema_version=legacy.SCHEMA,
                        payload={"account_id": str(account_id)},
                        occurred_at=await session.scalar(text("SELECT clock_timestamp()")),
                    )

        import asyncio

        from nexus.agents.persistence import try_lock_budget_day
        from nexus.agents.research_stages.protocol import StagedProtocol
        from nexus.jobs.repository import _lock_active_claim

        authorize = StagedProtocol.authorize
        lock_order_checked = []

        async def verify_then_authorize(protocol, claim, **kwargs):
            if kwargs["stage"] != 2:
                return await authorize(protocol, claim, **kwargs)
            async with factory.begin() as closing:
                await protocol._member(closing, claim)
                await _lock_active_claim(closing, claim=claim, now=kwargs["now"])
                pid = await closing.scalar(text("SELECT pg_backend_pid()"))
                pending = asyncio.create_task(authorize(protocol, claim, **kwargs))
                try:
                    async with asyncio.timeout(10):
                        while not await closing.scalar(
                            text(
                                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity "
                                "WHERE :pid=ANY(pg_blocking_pids(pid)))"
                            ),
                            {"pid": pid},
                        ):
                            await asyncio.sleep(0.02)
                    assert await try_lock_budget_day(closing, kwargs["now"].date().isoformat())
                    lock_order_checked.append(True)
                except BaseException:
                    pending.cancel()
                    await asyncio.gather(pending, return_exceptions=True)
                    raise
            return await pending

        monkeypatch.setattr(StagedProtocol, "authorize", verify_then_authorize)
        requests, clients = install_sol_http(monkeypatch, object(), on_request=late_history)
        assert await run_agent_worker_once(settings, job_ids=(job_id,), formal_stage_capacity=True)
        assert lock_order_checked == [True]
        assert requests == ["research"]
        assert all(client.is_closed for client in clients)
        async with factory() as session:
            rows = await stage_evidence(session, run_id)
            assert len(rows) == 1 and rows[0]["response_hash"] is not None
            assert (
                await session.scalar(
                    text("SELECT count(*) FROM research_stage_authorization WHERE run_id=:r"),
                    {"r": run_id},
                )
                == 1
            )

    await prepare(migrated_database_url, monkeypatch, after_prepared=after_prepared)


@pytest.mark.asyncio
async def test_cycle_member_refresh_preserves_order_and_stops_at_first_missing(
    migrated_database_url, tmp_path
):
    from nexus.agents.capacity_cycle import _read_cycle_members
    from nexus.agents.paper_context import verified_paper_context_scope
    from nexus.workbench.snapshot_rows import snapshot_rows
    from sqlalchemy import event

    factory, settings, store, _ = await scope(migrated_database_url, tmp_path)
    try:
        request_id = await admit(factory, settings, store, two_flight=False)
        async with factory.begin() as session:
            session.info["sec_exhibit_store"] = store
            result = await prepare_research_request(session, settings, request_id=request_id)
            ids = tuple(m.run_id for m in reversed(result.research.members))
            assert len(ids) == 3
        async with factory.begin() as session:
            await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            session.info["sec_exhibit_store"] = store
            runs = [await session.get(AgentResearchRunRecord, rid) for rid in ids]
            connection = (await session.connection()).sync_connection
            reads = 0

            @event.listens_for(connection, "before_cursor_execute")
            def count_members(conn, cursor, statement, parameters, context, executemany):
                nonlocal reads
                if "FROM agent_research_runs" in statement:
                    reads += 1

            async with snapshot_rows(session), verified_paper_context_scope(session):
                assert await _read_cycle_members(session, ids) == runs
                assert reads == 3
            async with (
                snapshot_rows(session),
                verified_paper_context_scope(
                    session, reuse_native_semantics=True, batch_cycle_members=True
                ),
            ):
                for _ in range(2):
                    reads = 0
                    for run in runs:
                        run.prompt_manifest["local"] = True
                    assert not session.dirty
                    assert await _read_cycle_members(session, ids) == runs
                    assert all("local" not in run.prompt_manifest for run in runs)
                    assert reads == 1

                # Nested settlement checks reuse the workbench's verified snapshot.
                async with verified_paper_context_scope(
                    session, reuse_native_semantics=True, reuse_active=True
                ):
                    reads = 0
                    assert await _read_cycle_members(session, ids) == runs
                    assert reads == 1

                missing = uuid4()
                for run in runs:
                    run.prompt_manifest["local"] = True
                assert await _read_cycle_members(session, (missing, *ids)) is None
                assert all(run.prompt_manifest["local"] for run in runs)
                assert await _read_cycle_members(session, (ids[0], missing, ids[2])) is None
                assert "local" not in runs[0].prompt_manifest
                assert runs[2].prompt_manifest["local"]
                reads = 0
                assert await _read_cycle_members(session, (ids[1], ids[1])) == [runs[1], runs[1]]
                assert reads == 2
                async with session.begin_nested():
                    reads = 0
                    assert await _read_cycle_members(session, ids) == runs
                    assert reads == 3
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("scheduled", [False, True])
async def test_formal_authorization_refusal_stops_peers_before_their_next_input(
    migrated_database_url, monkeypatch, scheduled
):
    """Two headers sent, then a sibling refused, then two valid stage-one responses."""
    import asyncio

    from integration.test_sol_native_preparation_pg import (
        test_formal_root_preserves_cycle_owner_and_freezes_native_sol_routes as prepare,
    )
    from nexus.agents.research_dispatch import ResearchDispatch
    from nexus.agents.research_stages.protocol import ProtocolRejected
    from nexus.monitoring import durable_sec_permission
    from nexus.ops.agent_paper_loop import _read_portfolio_security_job
    from nexus.ops.manual_paper_host import dispatch_research_members
    from nexus.paper import agent_cycle
    from nexus.paper.manual_unknown_hold import closed_manual_proof
    from nexus.persistence.models.paper import AgentPaperCycleRecord

    async def validate(factory, settings, cycle_id):
        async with factory() as session:
            cycle = await session.get(AgentPaperCycleRecord, cycle_id)
            _, manifest, by_count = await _read_portfolio_security_job(session, cycle)
        assert by_count and len(manifest.members) == 3
        state = ResearchDispatch(
            cycle_id, manifest, by_manifest=True, formal=True, formal_by_count=True
        )
        refused = manifest.members[-1]
        sent, stopped = asyncio.Event(), asyncio.Event()
        authorize = StagedProtocol.authorize
        require_new_send = durable_sec_permission.require_new_send

        async def ordered_authorization(protocol, claim, **options):
            if claim.job_id != refused.job_id:
                return await authorize(protocol, claim, **options)
            # Wait outside the real authorization transaction and account lock.
            await asyncio.wait_for(sent.wait(), timeout=20)
            try:
                return await authorize(protocol, claim, **options)
            except ProtocolRejected:
                if state.stopped and state.first_failure_run == refused.run_id:
                    stopped.set()
                raise

        async def refuse_one(session, run_id):
            if run_id == refused.run_id:
                raise ValueError("SEC_RESEARCH_PERMISSION_INVALID")
            await require_new_send(session, run_id)

        async def hold_first_responses(payload):
            if len(requests) == 2:
                sent.set()
            await asyncio.wait_for(stopped.wait(), timeout=20)

        monkeypatch.setattr(StagedProtocol, "authorize", ordered_authorization)
        monkeypatch.setattr(durable_sec_permission, "require_new_send", refuse_one)
        requests, clients = install_sol_http(
            monkeypatch, None, before_headers=send_mock_headers, on_request=hold_first_responses
        )
        if scheduled:
            await dispatch_research_members(settings, state)
        else:
            # A direct cycle without the original scheduler claim cannot enter a hold.
            with pytest.raises(ValueError, match="^MANUAL_ACCOUNT_BUSY_OR_UNKNOWN$"):
                await dispatch_research_members(settings, state)
        assert stopped.is_set() and requests == ["research", "research"]
        assert all(client.is_closed for client in clients)
        async with factory() as session:
            failures = (
                await session.scalars(
                    text(
                        "SELECT payload FROM audit_events WHERE action='research.stage_failure' "
                        "AND payload->>'scope_id'=:scope"
                    ),
                    {"scope": str(cycle_id)},
                )
            ).all()
            assert len(failures) == 3
            by_run = {f["run_id"]: f for f in failures}
            first = by_run[str(refused.run_id)]
            assert first["stage"] == 1 and first["failure_phase"] == "authorization"
            assert first["failure_code"] == "SEC_RESEARCH_PERMISSION_INVALID"
            assert not await stage_evidence(session, refused.run_id)
            uncalled = await session.get(AgentResearchRunRecord, refused.run_id)
            assert uncalled.settled_cost_usd is None
            for peer in manifest.members[:-1]:
                rows = await stage_evidence(session, peer.run_id)
                assert len(rows) == 1 and rows[0]["verified"] and rows[0]["confirmed"]
                assert rows[0]["valid"]
                run = await session.get(AgentResearchRunRecord, peer.run_id)
                assert run.settled_cost_usd == Decimal("0.0299")
                failure = by_run[str(peer.run_id)]
                assert failure["stage"] == 2 and failure["failure_phase"] == "input_preparation"
                assert failure["failure_code"] == "CODEX_RESEARCH_STOPPED"
                assert failure["exception_kind"] == "dispatch_stopped"

        if scheduled:
            async with factory.begin() as session:
                result = await agent_cycle.resume_schwab_agent_paper_cycle(
                    session,
                    cycle_id=cycle_id,
                    idempotency_key="mixed-failure-close",
                    now=await session.scalar(text("select clock_timestamp()")),
                    formal_stage_capacity=True,
                    daily_limit_usd=settings.agent_daily_budget_usd,
                )
                assert result.status == "unavailable"
            async with factory.begin() as session:
                await session.execute(text("SET TRANSACTION READ ONLY"))
                digest = await closed_manual_proof(
                    session,
                    account_id=cycle.account_id,
                    request_id=cycle_id,
                    now=await session.scalar(text("select clock_timestamp()")),
                )
                assert len(digest) == 64
                held = await session.scalar(
                    select(AgentDailyBudgetReservationRecord).where(
                        AgentDailyBudgetReservationRecord.run_id == refused.run_id
                    )
                )
                assert held.state == "reserved" and held.settled_usd is None

    await prepare(
        migrated_database_url,
        monkeypatch,
        after_prepared=validate,
        natural_time=scheduled,
        monitoring=scheduled,
        scheduled_trigger=scheduled,
    )
