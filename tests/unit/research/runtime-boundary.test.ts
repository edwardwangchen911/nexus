import { describe, expect, it } from "vitest";

import { sanitizeEngineResponse } from "../../../app/lib/engine/client";
import { briefEnvelope, decisionTime, fundObservationInputs, instrumentId, researchAdmissionData, researchAdmissionEnvelope, researchData, researchEnvelope, runId, sessionDate } from "./fixtures";

describe("research Engine response boundary", () => {
  it("preserves bounded SEC notice permission without accepting unknown permission fields", async () => {
    const path = `/internal/v1/research-runs/${runId}`;
    const noticePermit = { expires_at: decisionTime };
    const discovery = {
      observed_at: decisionTime, rule_id: runId, state: "active",
      effective_at: decisionTime, forms: ["8-K"], execution_locked: true,
      latest_check: null, event_count: 0, events: [], notice_permit: noticePermit,
    };
    const response = await sanitizeEngineResponse(json(researchEnvelope(researchData({ durable_disclosure: discovery }))), undefined, path);
    expect(response.status).toBe(200);
    expect((await response.json()).data.durable_disclosure.notice_permit).toEqual(noticePermit);
    Object.assign(noticePermit, { device_key: "private-canary" });
    const rejected = await sanitizeEngineResponse(json(researchEnvelope(researchData({ durable_disclosure: discovery }))), undefined, path);
    expect(rejected.status).toBe(500);
    expect(await rejected.text()).not.toContain("private-canary");
  });
  it("preserves an optional frozen monitoring gap and rejects unrecognized evidence", async () => {
    const path = `/internal/v1/research-runs/${runId}`;
    const gap = {
      purpose: "daily_monitor_gap_v2", scope: "whole_stock_typed_v2", max_pending: 32,
      observed_at: decisionTime, pending_count: 3, reason: "MONITOR_CONTENT_MISSING",
    };
    const secGap = {
      observed_at: decisionTime, pending_count: 1, reason: null,
      issues: [{ event_key: "sec:0001045810:0001045810-26-000090", reason: "DURABLE_SEC_EVENT_CONFLICT" }],
    } as const;
    const response = await sanitizeEngineResponse(json(researchEnvelope(researchData({
      daily_monitoring_gap: gap,
      daily_sec_input_gap: { ...secGap, issues: [...secGap.issues] },
    }))), undefined, path);
    expect(response.status).toBe(200);
    const { data } = await response.json();
    expect(data.daily_monitoring_gap).toEqual(gap);
    expect(data.daily_sec_input_gap).toEqual(secGap);

    const malformed = await sanitizeEngineResponse(json(researchEnvelope(researchData({
      daily_monitoring_gap: { ...gap, reason: "unknown_rule" },
    }))), undefined, path);
    expect(malformed.status).toBe(500);
    const secGapWithRawDocument = { ...secGap, issues: [{ ...secGap.issues[0], raw_document: "private text" }] };
    const malformedSec = await sanitizeEngineResponse(json(researchEnvelope(researchData({
      daily_sec_input_gap: secGapWithRawDocument,
    }))), undefined, path);
    expect(malformedSec.status).toBe(500);
    expect(await malformedSec.text()).not.toContain("private text");
  });

  it("preserves issuer fund units and unknowns through the real response boundary", async () => {
    const inputs = fundObservationInputs();
    const response = await sanitizeEngineResponse(
      json(researchAdmissionEnvelope(researchAdmissionData({ inputs }))),
      `https://nexus.test/api/v1/instruments/${instrumentId}/research-admission?as_of=${encodeURIComponent(decisionTime)}`,
    );
    expect(response.status).toBe(200);
    expect((await response.json()).data.inputs).toEqual(inputs);
  });

  it.each(["external-url", "oversized-holdings", "unexpected-account", "risk-promotion"])("rejects unsafe fund observation %s", async (mutation) => {
    const inputs = fundObservationInputs();
    const observation = inputs.issuer_fund_observations[0];
    if (mutation === "external-url") observation.workbook_url = "https://untrusted.invalid/source";
    if (mutation === "oversized-holdings") observation.holdings = Array.from({ length: 101 }, () => observation.holdings[0]);
    if (mutation === "unexpected-account") Object.assign(observation, { account_id: "must-not-escape" });
    if (mutation === "risk-promotion") Object.assign(observation, { sector_risk_eligible: true });
    const response = await sanitizeEngineResponse(
      json(researchAdmissionEnvelope(researchAdmissionData({ inputs }))),
      `https://nexus.test/api/v1/instruments/${instrumentId}/research-admission?as_of=${encodeURIComponent(decisionTime)}`,
    );
    expect(response.status).toBe(500);
    expect(await response.text()).not.toContain("must-not-escape");
  });
  it("accepts closed research and brief contracts", async () => {
    const research = await sanitizeEngineResponse(json(researchEnvelope()), undefined, `/internal/v1/research-runs/${runId}`);
    expect(research.status).toBe(200);

    const brief = await sanitizeEngineResponse(json(briefEnvelope()), undefined, `/internal/v1/briefs/${sessionDate}`);
    expect(brief.status).toBe(200);
  });

  it("accepts a closed server-authoritative research admission", async () => {
    const response = await sanitizeEngineResponse(
      json(researchAdmissionEnvelope()),
      `https://nexus.test/api/v1/instruments/${instrumentId}/research-admission?as_of=${encodeURIComponent(decisionTime)}`,
    );
    expect(response.status).toBe(200);
  });

  it.each([
    researchAdmissionData({ instrument_id: "0198d600-1000-7000-8000-000000001598" }),
    researchAdmissionData({ decision_time: "2026-08-24T20:00:00.001Z" }),
    researchAdmissionData({ eligible: true, reason: "data_snapshot_unavailable", data_snapshot_id: null }),
    researchAdmissionData({ eligible: false, reason: null, data_snapshot_id: null }),
    researchAdmissionData({ eligible: false, reason: "data_snapshot_unavailable", data_snapshot_id: "0198d600-1000-7000-8000-000000001598" }),
    researchAdmissionData({ credential: "must-not-escape" }),
  ])("rejects a mismatched or unsafe research admission %#", async (admission) => {
    const response = await sanitizeEngineResponse(
      json(researchAdmissionEnvelope(admission)),
      `https://nexus.test/api/v1/instruments/${instrumentId}/research-admission?as_of=${encodeURIComponent(decisionTime)}`,
    );
    expect(response.status).toBe(500);
  });

  it.each([
    { credential: "must-not-escape" },
    { account_id: "must-not-escape" },
    { broker_account_id: "must-not-escape" },
    { exact_total_assets: "90000" },
  ])("rejects added sensitive field %j", async (extra) => {
    const data = researchData(extra);
    const response = await sanitizeEngineResponse(json(researchEnvelope(data)), undefined, `/internal/v1/research-runs/${runId}`);
    expect(response.status).toBe(500);
  });

  it("binds returned UUIDs and session date to the requested resource", async () => {
    expect((await sanitizeEngineResponse(json(researchEnvelope()), undefined, `/internal/v1/research-runs/${runId.toUpperCase()}`)).status).toBe(200);
    const mismatchedRun = researchData({ run_id: "0198d600-1000-7000-8000-000000001598" });
    expect((await sanitizeEngineResponse(json(researchEnvelope(mismatchedRun)), undefined, `/internal/v1/research-runs/${runId}`)).status).toBe(500);

    const mismatchedInstrument = researchData({ instrument_id: "0198d600-1000-7000-8000-000000001598" });
    expect((await sanitizeEngineResponse(json(researchEnvelope(mismatchedInstrument)), undefined, `/internal/v1/instruments/${instrumentId}/research`)).status).toBe(500);

    const mismatchedBrief = briefEnvelope({ ...briefEnvelope().data, session_date: "2026-08-23" });
    expect((await sanitizeEngineResponse(json(mismatchedBrief), undefined, `/internal/v1/briefs/${sessionDate}`)).status).toBe(500);
  });

  it("rejects a sub-second decision that is later than the requested as-of", async () => {
    const late = researchEnvelope(researchData({ decision_time: "2026-08-24T20:00:00.900Z" }));
    const response = await sanitizeEngineResponse(
      json(late),
      `https://nexus.test/api/v1/instruments/${instrumentId}/research?as_of=${encodeURIComponent("2026-08-24T20:00:00Z")}`,
    );
    expect(response.status).toBe(500);
  });

  it("rejects an intent whose frozen identity differs from its run", async () => {
    const current = researchData();
    const mismatched = researchData({ intent: { ...current.intent!, data_snapshot_id: "0198d600-1000-7000-8000-000000001598" } });
    const response = await sanitizeEngineResponse(json(researchEnvelope(mismatched)), undefined, `/internal/v1/research-runs/${runId}`);
    expect(response.status).toBe(500);
  });

  it("rejects oversized evidence, role-vote and brief collections", async () => {
    expect((await sanitizeEngineResponse(json(researchEnvelope(researchData({ evidence: Array.from({ length: 101 }, () => researchData().evidence[0]) }))), undefined, `/internal/v1/research-runs/${runId}`)).status).toBe(500);
    expect((await sanitizeEngineResponse(json(researchEnvelope(researchData({ role_votes: Array.from({ length: 9 }, () => researchData().role_votes[0]) }))), undefined, `/internal/v1/research-runs/${runId}`)).status).toBe(500);
    expect((await sanitizeEngineResponse(json(briefEnvelope({ ...briefEnvelope().data, candidates: Array.from({ length: 21 }, () => briefEnvelope().data.candidates[0]) })), undefined, `/internal/v1/briefs/${sessionDate}`)).status).toBe(500);
  });

  it("preserves a safe budget-exhausted recovery code from Engine", async () => {
    const response = await sanitizeEngineResponse(new Response(JSON.stringify({
      error: {
        code: "BUDGET_EXHAUSTED",
        message: "upstream details must be redacted",
        request_id: "0198d600-1000-7000-8000-000000001597",
        details: { daily_spend: "must-not-escape" },
      },
    }), { status: 409, headers: { "content-type": "application/json" } }), undefined, "/internal/v1/research-runs");

    expect(response.status).toBe(409);
    expect(await response.json()).toEqual({
      error: {
        code: "BUDGET_EXHAUSTED",
        message: "The configured budget is exhausted.",
        request_id: "0198d600-1000-7000-8000-000000001597",
        details: {},
      },
    });
  });
});

function json(value: unknown): Response {
  return new Response(JSON.stringify(value), { status: 200, headers: { "content-type": "application/json" } });
}
