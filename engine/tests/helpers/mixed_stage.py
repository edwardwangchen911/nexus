"""Synthetic per-event output and Responses transport for mixed-v2 staged fixtures."""

import json


async def mixed_responses_settings(url, factory, settings, now):
    from helpers.durable_test_clock import DisposableClock
    from integration.test_sol_profile_pg import current_record, register
    from nexus.settings import AgentRuntimeMode
    from pydantic import SecretStr

    clock = DisposableClock(url)
    async with factory.begin() as session:
        await clock.set(session, now, running=False)
    model_id = await register(factory, await current_record(factory))
    return (
        settings.model_copy(
            update={
                "agent_paper_formal_model_config_id": model_id,
                "agent_runtime_mode": AgentRuntimeMode.RESPONSES,
                "openai_api_key": SecretStr("sk-proj-" + "synthetic-only" * 5),
                "openai_extraction_model": "gpt-6.1-sol",
                "openai_reasoning_model": "gpt-6.1-sol",
            },
        ),
        clock,
    )


def install_mixed_responses(monkeypatch, store, *, response, fail_on_critique=False):
    from integration.test_sol_native_stage_pg import install_sol_http

    # Exercise the real SEC send fence with MockTransport, as in #254.
    async def send_headers(request, payload):
        trace = request.extensions["trace"]
        await trace("http11.send_request_headers.started", {})
        await trace("http11.send_request_headers.complete", {})

    async def on_request(payload):
        if fail_on_critique and payload["stage"] == "critique":
            raise TimeoutError("synthetic unknown")

    def supporting_response(body, payload):
        for role in body.get("roles", ()):
            role["vote"] = "support"
        return response(body, payload)

    return install_sol_http(
        monkeypatch,
        store,
        model_response=supporting_response,
        before_headers=send_headers,
        on_request=on_request,
    )


async def use_prepared_stage_fixture(body, payload, invoke):
    """Reuse the synthetic plan output with the real Responses Worker transport."""
    if "prompts" not in payload:
        payload = {**payload, "prompts": [{"role": role} for role in payload["requested_roles"]]}
    raw, _ = await invoke(payload, timeout_seconds=1)
    body.clear()
    body.update(json.loads(raw))


def add_mixed_fields(body, payload):
    """Mutate a normal stage response; payload must already be decompressed."""
    context = next(
        row["monitor_context"]
        for row in payload["frozen_inputs"]["security_snapshot"]["items"]
        if row["source"] == "nexus_monitor_increment_v2"
    )
    citation = next(
        row["index"] for row in payload["evidence"] if row["source"] == "nexus_monitor_increment_v2"
    )
    if payload["stage"] == "research":
        content_ids = {
            (
                f"sec:{row['archive']['issuer_cik']}:{row['archive']['entry']['accession_number']}"
            ): row["snapshot_id"]
            for row in context["materials"]["contents"]
        }
        for row in body["roles"]:
            row["mixed_event_proposal"] = None
            if row["role"] == "market_state":
                row["mixed_event_proposal"] = {
                    "context_hash": payload["mixed_event_context_hash"],
                    "items": [
                        {
                            "trigger_id": item["trigger_id"],
                            "kind": item["kind"],
                            "event_key": item["event_key"],
                            "status": "addressed",
                            "rationale": "已复核冻结原件及原论点，本项判断仅限当前单股研究。",
                            "content_snapshot_id": content_ids[item["event_key"]]
                            if item["kind"] == "disclosure"
                            else None,
                            "citations": [citation],
                        }
                        for item in context["trigger_checks"]
                    ],
                }
    elif payload["stage"] == "critique":
        for row in body["roles"]:
            row["mixed_event_review"] = {
                "proposal_hash": payload["mixed_event_proposal"]["content_hash"],
                "decision": "accepted",
                "rationale": "逐项核验原始触发、正文绑定和投资影响判断。",
                "citations": [citation],
            }
    else:
        body["mixed_event_adoption_hash"] = payload["mixed_event_proposal"]["content_hash"]
    return body
