import { afterEach, describe, expect, it, vi } from "vitest";
import { engineFetch, sanitizeEngineResponse, timeoutForMethod } from "../../../app/lib/engine/client";
import { ERROR_STATUSES, rebuildAllowedEngineResponse, SAFE_ENGINE_ERROR_MESSAGES } from "../../../app/lib/engine/errors";
import { createEngineHmacHeaders } from "../../../app/lib/engine/hmac";
import { astraSdkPreview } from "../manual-paper/research-fixture";
import { agentPaperCycle, olderAgentPaperCycle, portfolioId } from "../paper/fixtures";
import { decisionTime, instrumentId, researchData, researchEnvelope, runId } from "../research/fixtures";

const actor = { userId: "nexus-test-user", requestId: "0198f7a0-1111-7777-8111-111111111114" };
const engineRequestId = "0198f7a0-1111-7777-8111-111111111115";

function successPayload(asOf = "2026-08-22T00:00:00Z") {
  return {
    data: { status: "ok" },
    meta: { request_id: engineRequestId, schema_version: "1", as_of: asOf },
  };
}

function integrationStatus() {
  return {
    as_of: "2026-08-22T00:00:00Z",
    capability_expires_at: null,
    contract_hash: null,
    mode: "fixture",
    next_action: "Read-only admission is required.",
    provider: "fosun",
    quality: "PASS",
    version: 1,
  };
}

function marketEnvelope(barCount = 1) {
  const bar = {
    session: "2026-08-21",
    open: "228.200000000000",
    high: "229.400000000000",
    low: "225.900000000000",
    close: "227.160000000000",
    volume: "46300000.000000000000",
    available_at: "2026-08-22T00:01:00Z",
    observed_at: "2026-08-21T20:00:00Z",
    quality_flags: [],
  };
  return {
    data: {
      items: [{
        instrument_id: "018f3f4e-8e8f-7f5b-9f26-a3cc4da1e781",
        symbol: "AAPL",
        price: "227.160000000000",
        source: "alpaca",
        feed: "iex",
        delivery_mode: "real_time",
        as_of: "2026-08-21T20:00:00Z",
        quality: "PASS",
        quality_reasons: [],
        watchlisted: true,
      }],
      next_cursor: null,
      selected_series: {
        instrument_id: "018f3f4e-8e8f-7f5b-9f26-a3cc4da1e781",
        source: "alpaca",
        feed: "sip",
        delivery_mode: "delayed",
        adjustment: "raw",
        interval: "1Day",
        quality: "PASS",
        quality_reasons: [],
        bars: Array.from({ length: barCount }, (_, index) => ({
          ...bar,
          session: new Date(Date.UTC(2025, 0, index + 1)).toISOString().slice(0, 10),
        })),
      },
      intraday_monitor: {
        instrument_id: "018f3f4e-8e8f-7f5b-9f26-a3cc4da1e781",
        status: "ready",
        source: "alpaca",
        feed: "iex",
        delivery_mode: "real_time",
        last: "103.00",
        bid: "102.98",
        ask: "103.02",
        trade_as_of: "2026-08-28T15:30:50Z",
        quote_as_of: "2026-08-28T15:30:51Z",
        bar_as_of: "2026-08-28T15:30:00Z",
        return_5m: "0.010000000000",
        return_30m: "0.030000000000",
        range_30m: "0.040000000000",
        spread_bps: "3.883872000000",
        quote_age_seconds: 9,
        bar_age_seconds: 60,
        sample_count: 1,
        quality_reasons: [],
        bars: [{
          observed_at: "2026-08-28T15:30:00Z",
          open: "102.90",
          high: "103.10",
          low: "102.80",
          close: "103.00",
          volume: "1200",
          available_at: "2026-08-28T15:31:00Z",
          quality_flags: [],
        }],
      },
    },
    meta: successPayload().meta,
  };
}

function portfolioDecisionEnvelope() {
  return {
    data: {
      schema_version: "portfolio_decision_run_v1",
      run_id: "0198d500-1000-7000-8000-000000000241",
      portfolio_id: "0198d500-1000-7000-8000-000000000341",
      portfolio_snapshot_id: "0198d500-1000-7000-8000-000000000041",
      diagnostic_report_id: "0198d500-1000-7000-8000-000000000141",
      decision_time: "2026-09-10T08:00:00Z",
      scenario_request_hash: "a".repeat(64),
      expected_scenario_result_hash: "b".repeat(64),
      objective: "reduce_security_concentration",
      status: "prepared",
      reserved_cost_usd: "0.01",
      settled_cost_usd: null,
      input_tokens: null,
      output_tokens: null,
      output: null,
      citations: [],
      execution_locked: true,
    },
    meta: {
      request_id: engineRequestId,
      schema_version: "1",
      as_of: "2026-09-10T08:00:00Z",
    },
  };
}

function workbenchEnvelope() {
  return {
    data: {
      mode: "internal_paper",
      execution_locked: true,
      loop: {
        status: "offline",
        reason_code: "HEARTBEAT_STALE",
        started_at: null,
        last_seen_at: null,
        stale_after_seconds: 30,
      },
      session: {
        decision_session: null,
        status: "not_started",
        cycle_count: 0,
        completed_count: 0,
        latest_result_code: null,
        last_completed_decision_at: null,
        next_eligible_at: null,
        next_eligible_reason: null,
        execution_locked: true,
      },
      latest_cycle: null,
      active_orders: [],
      account: null,
      attention: [],
    },
    meta: successPayload().meta,
  };
}

function cycleDetailEnvelope() {
  return {
    data: { cycle: olderAgentPaperCycle, orders: [] },
    meta: successPayload().meta,
  };
}

function jsonResponse(value: unknown, status = 200, headers: HeadersInit = {}): Response {
  return new Response(JSON.stringify(value), {
    status,
    headers: { "content-type": "application/json", ...headers },
  });
}

async function expectSafeInternalError(response: Response): Promise<void> {
  expect(response.status).toBe(500);
  expect(Array.from(response.headers.keys())).toEqual(["content-type"]);
  expect(await response.json()).toEqual({
    error: {
      code: "INTERNAL_ERROR",
      message: "The request could not be completed.",
      request_id: expect.stringMatching(/^.{8}-.{4}-7.{3}-.{4}-.{12}$/),
      details: {},
    },
  });
}

function setEngineEnvironment(): void {
  process.env.NEXUS_ENGINE_BASE_URL = "http://127.0.0.1:8000";
  process.env.NEXUS_ENGINE_HMAC_CURRENT_KEY_ID = "test-current";
  process.env.NEXUS_ENGINE_HMAC_CURRENT_SECRET = "nexus-test-hmac-key-32-bytes!!!!";
  process.env.NEXUS_ENV = "test";
}

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
  delete process.env.NEXUS_ENGINE_BASE_URL;
  delete process.env.NEXUS_ENGINE_HMAC_CURRENT_KEY_ID;
  delete process.env.NEXUS_ENGINE_HMAC_CURRENT_SECRET;
  delete process.env.NEXUS_ENV;
});

describe("engineFetch runtime boundary", () => {
  it.each([
    { template: "/internal/v1/research-runs/{run_id}", path: `/internal/v1/research-runs/${runId}` },
    {
      template: "/internal/v1/instruments/{instrument_id}/research",
      path: `/internal/v1/instruments/${instrumentId}/research`,
      query: `as_of=${encodeURIComponent(decisionTime)}`,
    },
  ] as const)("requests both daily SEC review sources on $template and bounds their combined size", async target => {
    setEngineEnvironment();
    const reviews = Array.from({ length: 64 }, (_, i) => ({
      event_id: `0198d600-1000-7000-8000-${String(i + 1).padStart(12, "0")}`,
      event_key: `sec:0000123456:0000123456-26-${String(i + 1).padStart(6, "0")}`,
      judgment: "unresolved", rationale: "Further review required.",
      receipt_status: "not_recorded", receipt_at: null,
    }));
    let headers = new Headers();
    vi.stubGlobal("fetch", async (_input: RequestInfo | URL, init?: RequestInit) => {
      headers = new Headers(init?.headers);
      return jsonResponse(researchEnvelope(researchData({ daily_sec_reviews: reviews })));
    });
    const response = await engineFetch<typeof target.template>(target, { method: "GET", actor });
    expect(headers.get("X-Nexus-Daily-SEC-Review-View")).toBe("1");
    expect(headers.get("X-Nexus-Bound-Daily-SEC-Review-View")).toBe("1");
    expect(response.status).toBe(200);
    expect((await response.json()).data.daily_sec_reviews).toEqual(reviews);
    const overflow = researchEnvelope(researchData({ daily_sec_reviews: [...reviews, reviews[0]] }));
    expect(rebuildAllowedEngineResponse(200, overflow, new Headers(), undefined, target.path)).toBeNull();
  });

  it.each(["deadline", "transport", "response"] as const)(
    "records only safe research detail failure context for %s",
    async (phase) => {
      setEngineEnvironment();
      const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
      if (phase === "deadline") {
        vi.spyOn(AbortSignal, "timeout").mockReturnValue(AbortSignal.abort());
      }
      vi.stubGlobal("fetch", async () => {
        if (phase === "response") return new Response("private-upstream-payload");
        throw new TypeError("private-transport-detail");
      });
      const runId = "0198f7a0-1111-7777-8111-111111111116";
      await expectSafeInternalError(await engineFetch({
        template: "/internal/v1/research-runs/{run_id}",
        path: `/internal/v1/research-runs/${runId}`,
      }, { method: "GET", actor }));

      expect(warn).toHaveBeenCalledTimes(1);
      expect(JSON.parse(warn.mock.calls[0][0])).toEqual({
        event: "nexus_research_detail_read_failed",
        phase,
        elapsed_ms: expect.any(Number),
        upstream_status: phase === "response" ? 200 : null,
      });
    },
  );

  it.each(["//attacker.invalid", "https://attacker.invalid/x", "/internal/v1/system-status?x=1", "/internal/v1/unknown"])(
    "rejects unsafe path %s before any network call",
    async (path) => {
      setEngineEnvironment();
      let calls = 0;
      vi.stubGlobal("fetch", async () => {
        calls += 1;
        return Response.json({});
      });

      await expect(engineFetch(path as "/internal/v1/system-status", { method: "GET", actor })).resolves.toMatchObject({ status: 500 });
      expect(calls).toBe(0);
    },
  );

  it("rebuilds only the strict system-status success envelope", async () => {
    setEngineEnvironment();
    vi.stubGlobal(
      "fetch",
      async () =>
        new Response(
          JSON.stringify({
            data: { status: "ok" },
            meta: {
              request_id: "0198f7a0-1111-7777-8111-111111111114",
              schema_version: "1",
              as_of: "2026-08-22T00:00:00Z",
            },
          }),
          { status: 200, headers: { "content-type": "application/json", "x-secret": "discard" } },
        ),
    );

    const response = await engineFetch("/internal/v1/system-status", { method: "GET", actor });

    expect(response.status).toBe(200);
    expect(response.headers.get("x-secret")).toBeNull();
    expect(await response.json()).toEqual({
      data: { status: "ok" },
      meta: {
        request_id: "0198f7a0-1111-7777-8111-111111111114",
        schema_version: "1",
        as_of: "2026-08-22T00:00:00Z",
      },
    });
  });

  it("accepts the strict integration list envelope without leaking extra fields", async () => {
    setEngineEnvironment();
    vi.stubGlobal("fetch", async () => jsonResponse({
      data: [integrationStatus()],
      meta: successPayload().meta,
    }));

    const response = await engineFetch("/internal/v1/integrations", { method: "GET", actor });

    expect(response.status).toBe(200);
    expect(await response.json()).toEqual({
      data: [integrationStatus()],
      meta: successPayload().meta,
    });

    vi.stubGlobal("fetch", async () => jsonResponse({
      data: [{ ...integrationStatus(), credential: "must-not-escape" }],
      meta: successPayload().meta,
    }));
    await expectSafeInternalError(
      await engineFetch("/internal/v1/integrations", { method: "GET", actor }),
    );
  });

  it("accepts only the generated closed market contract at the runtime boundary", async () => {
    const payload = marketEnvelope();
    const accepted = await sanitizeEngineResponse(
      jsonResponse(payload),
      undefined,
      "/internal/v1/market",
    );
    expect(accepted.status).toBe(200);
    expect(await accepted.json()).toEqual(payload);

    const withNestedSecret = marketEnvelope();
    Object.assign(withNestedSecret.data.selected_series.bars[0], { credential: "must-not-escape" });
    await expectSafeInternalError(await sanitizeEngineResponse(
      jsonResponse(withNestedSecret),
      undefined,
      "/internal/v1/market",
    ));

    const invalidDecimal = marketEnvelope();
    invalidDecimal.data.items[0].price = "NaN";
    await expectSafeInternalError(await sanitizeEngineResponse(
      jsonResponse(invalidDecimal),
      undefined,
      "/internal/v1/market",
    ));

    const withIntradaySecret = marketEnvelope();
    Object.assign(withIntradaySecret.data.intraday_monitor.bars[0], { token: "must-not-escape" });
    await expectSafeInternalError(await sanitizeEngineResponse(
      jsonResponse(withIntradaySecret),
      undefined,
      "/internal/v1/market",
    ));

    const invalidIntradayDecimal = marketEnvelope();
    Object.assign(invalidIntradayDecimal.data.intraday_monitor, { return_5m: 0.01 });
    await expectSafeInternalError(await sanitizeEngineResponse(
      jsonResponse(invalidIntradayDecimal),
      undefined,
      "/internal/v1/market",
    ));
  });

  it("streams the legal 500-bar market envelope through the real engine client", async () => {
    setEngineEnvironment();
    const payload = marketEnvelope(500);
    const encodedBytes = new TextEncoder().encode(JSON.stringify(payload)).byteLength;
    expect(encodedBytes).toBeGreaterThan(64 * 1024);
    expect(encodedBytes).toBeLessThanOrEqual(256 * 1024);
    vi.stubGlobal("fetch", async () => jsonResponse(payload));

    const response = await engineFetch({
      template: "/internal/v1/market",
      path: "/internal/v1/market",
      query: "limit=50",
    }, { method: "GET", actor });

    expect(response.status).toBe(200);
    expect((await response.json()).data.selected_series.bars).toHaveLength(500);
  });

  it("enforces explicit market and selected-series collection bounds", () => {
    const tooManyItems = marketEnvelope();
    tooManyItems.data.items = Array.from({ length: 101 }, () => tooManyItems.data.items[0]);
    expect(rebuildAllowedEngineResponse(200, tooManyItems, new Headers(), undefined, "/internal/v1/market")).toBeNull();

    const tooManyBars = marketEnvelope();
    tooManyBars.data.selected_series.bars = Array.from({ length: 501 }, () => tooManyBars.data.selected_series.bars[0]);
    expect(rebuildAllowedEngineResponse(200, tooManyBars, new Headers(), undefined, "/internal/v1/market")).toBeNull();

    const tooManyIntradayBars = marketEnvelope();
    tooManyIntradayBars.data.intraday_monitor.bars = Array.from(
      { length: 61 },
      () => tooManyIntradayBars.data.intraday_monitor.bars[0],
    );
    expect(rebuildAllowedEngineResponse(200, tooManyIntradayBars, new Headers(), undefined, "/internal/v1/market")).toBeNull();
  });

  it("accepts only the generated closed watchlist membership contract", async () => {
    const payload = {
      data: { instrument_id: "018f3f4e-8e8f-7f5b-9f26-a3cc4da1e781", watchlisted: true },
      meta: successPayload().meta,
    };
    const accepted = await sanitizeEngineResponse(
      jsonResponse(payload),
      undefined,
      "/internal/v1/watchlist/018f3f4e-8e8f-7f5b-9f26-a3cc4da1e781",
    );
    expect(accepted.status).toBe(200);
    expect(await accepted.json()).toEqual(payload);

    await expectSafeInternalError(await sanitizeEngineResponse(
      jsonResponse({ ...payload, data: { ...payload.data, account_id: "must-not-escape" } }),
      undefined,
      "/internal/v1/watchlist/018f3f4e-8e8f-7f5b-9f26-a3cc4da1e781",
    ));
  });

  it("signs the resolved dynamic integration path and rejects template mismatches", async () => {
    setEngineEnvironment();
    vi.spyOn(Date, "now").mockReturnValue(1_787_371_200_000);
    let sentInit: RequestInit | undefined;
    let calls = 0;
    vi.stubGlobal("fetch", async (_input: RequestInfo | URL, init?: RequestInit) => {
      calls += 1;
      sentInit = init;
      return jsonResponse({ data: integrationStatus(), meta: successPayload().meta });
    });
    const body = new Uint8Array([123, 125]);
    const response = await engineFetch({
      template: "/internal/v1/integrations/{provider}/test",
      path: "/internal/v1/integrations/fosun/test",
    }, { method: "POST", actor, body });

    expect(response.status).toBe(200);
    const sentHeaders = new Headers(sentInit?.headers);
    const expectedHeaders = createEngineHmacHeaders({
      keyId: "test-current",
      secret: "nexus-test-hmac-key-32-bytes!!!!",
      method: "POST",
      pathAndQuery: "/internal/v1/integrations/fosun/test",
      timestamp: 1_787_371_200,
      nonce: sentHeaders.get("x-nexus-nonce")!,
      actorId: actor.userId,
      requestId: actor.requestId,
      body,
    });
    expect(sentHeaders.get("x-nexus-signature")).toBe(expectedHeaders["X-Nexus-Signature"]);

    const rejected = await engineFetch({
      template: "/internal/v1/integrations/{provider}/mode",
      path: "/internal/v1/integrations/fosun/test",
    }, { method: "POST", actor, body });
    await expectSafeInternalError(rejected);
    expect(calls).toBe(1);
  });

  it("allowlists and signs portfolio decision create/read paths only", async () => {
    setEngineEnvironment();
    vi.spyOn(Date, "now").mockReturnValue(1_789_027_200_000);
    const calls: Array<{ input: string; init?: RequestInit }> = [];
    vi.stubGlobal("fetch", async (input: RequestInfo | URL, init?: RequestInit) => {
      calls.push({ input: String(input), init });
      return jsonResponse(
        portfolioDecisionEnvelope(),
        init?.method === "POST" ? 202 : 200,
        init?.method === "POST"
          ? { location: "/api/v1/portfolio-decision-runs/0198d500-1000-7000-8000-000000000241" }
          : {},
      );
    });
    const body = new Uint8Array([123, 125]);

    expect((await engineFetch("/internal/v1/portfolio-decision-runs", {
      method: "POST",
      actor,
      body,
    })).status).toBe(202);
    expect((await engineFetch({
      template: "/internal/v1/portfolio-decision-runs/{run_id}",
      path: "/internal/v1/portfolio-decision-runs/0198d500-1000-7000-8000-000000000241",
    }, { method: "GET", actor })).status).toBe(200);
    expect((await engineFetch({
      template: "/internal/v1/portfolio-decision-runs/latest",
      path: "/internal/v1/portfolio-decision-runs/latest",
      query: `portfolio_snapshot_id=0198d500-1000-7000-8000-000000000041&diagnostic_report_id=0198d500-1000-7000-8000-000000000141&expected_scenario_result_hash=${"b".repeat(64)}`,
    }, { method: "GET", actor })).status).toBe(200);

    expect(calls.map((call) => call.input)).toEqual([
      "http://127.0.0.1:8000/internal/v1/portfolio-decision-runs",
      "http://127.0.0.1:8000/internal/v1/portfolio-decision-runs/0198d500-1000-7000-8000-000000000241",
      `http://127.0.0.1:8000/internal/v1/portfolio-decision-runs/latest?diagnostic_report_id=0198d500-1000-7000-8000-000000000141&expected_scenario_result_hash=${"b".repeat(64)}&portfolio_snapshot_id=0198d500-1000-7000-8000-000000000041`,
    ]);
    for (const [index, call] of calls.entries()) {
      const sentHeaders = new Headers(call.init?.headers);
      const expected = createEngineHmacHeaders({
        keyId: "test-current",
        secret: "nexus-test-hmac-key-32-bytes!!!!",
        method: index === 0 ? "POST" : "GET",
        pathAndQuery: `${new URL(call.input).pathname}${new URL(call.input).search}`,
        timestamp: 1_789_027_200,
        nonce: sentHeaders.get("x-nexus-nonce")!,
        actorId: actor.userId,
        requestId: actor.requestId,
        body: index === 0 ? body : new Uint8Array(),
      });
      expect(sentHeaders.get("x-nexus-signature")).toBe(expected["X-Nexus-Signature"]);
    }

    await expectSafeInternalError(await engineFetch({
      template: "/internal/v1/portfolio-decision-runs/{run_id}",
      path: "/internal/v1/portfolio-decision-runs/not-a-uuid",
    }, { method: "GET", actor }));
    await expectSafeInternalError(await engineFetch({
      template: "/internal/v1/portfolio-decision-runs/latest",
      path: "/internal/v1/portfolio-decision-runs/latest",
      query: `portfolio_snapshot_id=0198d500-1000-7000-8000-000000000041&diagnostic_report_id=0198d500-1000-7000-8000-000000000141`,
    }, { method: "GET", actor }));
    expect(calls).toHaveLength(3);
  });

  it("allowlists the workbench and one validated cycle detail without forwarding caller or upstream headers", async () => {
    setEngineEnvironment();
    const calls: Array<{ input: string; init?: RequestInit }> = [];
    vi.stubGlobal("fetch", async (input: RequestInfo | URL, init?: RequestInit) => {
      calls.push({ input: String(input), init });
      return jsonResponse(
        String(input).endsWith("/internal/v1/workbench") ? workbenchEnvelope() : cycleDetailEnvelope(),
        200,
        { etag: '"safe"', "x-upstream-secret": "discard", "server-timing": "workbench;dur=123.4" },
      );
    });

    const workbench = await engineFetch("/internal/v1/workbench", {
      method: "GET",
      actor,
      headers: { authorization: "must-not-forward", "x-nexus-actor-id": "attacker" },
    });
    const detail = await engineFetch({
      template: "/internal/v1/paper/cycles/{cycle_id}",
      path: `/internal/v1/paper/cycles/${olderAgentPaperCycle.cycle_id}`,
    }, {
      method: "GET",
      actor,
      headers: { cookie: "must-not-forward", "x-nexus-signature": "attacker" },
    });

    expect(workbench.status).toBe(200);
    expect(detail.status).toBe(200);
    expect(workbench.headers.get("etag")).toBe('"safe"');
    expect(workbench.headers.get("x-upstream-secret")).toBeNull();
    expect(workbench.headers.get("server-timing")).toBe("workbench;dur=123.4");
    const forwarded = workbench.clone();
    forwarded.headers.append("server-timing", "bff;dur=124.5");
    const browserResponse = await sanitizeEngineResponse(forwarded, "http://localhost/api/v1/workbench", undefined, "GET");
    expect(browserResponse.headers.get("server-timing")).toBe("workbench;dur=123.4, bff;dur=124.5");
    expect(detail.headers.get("server-timing")).toBeNull();
    expect(await workbench.json()).toEqual(workbenchEnvelope());
    expect(await detail.json()).toEqual(cycleDetailEnvelope());
    expect(calls.map((call) => call.input)).toEqual([
      "http://127.0.0.1:8000/internal/v1/workbench",
      `http://127.0.0.1:8000/internal/v1/paper/cycles/${olderAgentPaperCycle.cycle_id}`,
    ]);
    for (const call of calls) {
      const headers = new Headers(call.init?.headers);
      expect(headers.get("authorization")).toBeNull();
      expect(headers.get("cookie")).toBeNull();
      expect(headers.get("x-nexus-actor-id")).toBe(actor.userId);
      expect(headers.get("x-nexus-signature")).not.toBe("attacker");
    }
  });

  it("rejects malformed cycle detail paths before fetch", async () => {
    setEngineEnvironment();
    const fetchSpy = vi.fn(async () => jsonResponse(cycleDetailEnvelope()));
    vi.stubGlobal("fetch", fetchSpy);

    for (const path of [
      "/internal/v1/paper/cycles/not-a-uuid",
      `/internal/v1/paper/cycles/${olderAgentPaperCycle.cycle_id}/extra`,
      "/internal/v1/paper/cycles/%2e%2e%2fworkbench",
    ]) {
      await expectSafeInternalError(await engineFetch({
        template: "/internal/v1/paper/cycles/{cycle_id}",
        path,
      } as never, { method: "GET", actor } as never));
    }
    expect(fetchSpy).not.toHaveBeenCalled();
  });

  it("uses the bounded paper response budget for the workbench", async () => {
    let cancelAttempted = false;
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new Uint8Array(64 * 1024 + 1));
        controller.close();
      },
      cancel() {
        cancelAttempted = true;
      },
    });

    await expectSafeInternalError(await sanitizeEngineResponse(
      new Response(stream, { status: 200, headers: { "content-type": "application/json" } }),
      "http://127.0.0.1:8000/internal/v1/workbench",
      "/internal/v1/workbench",
      "GET",
    ));
    expect(cancelAttempted).toBe(false);
  });

  it("accepts large workbench scopes only for independent monitoring and API previews", async () => {
    const payload = workbenchEnvelope();
    const symbols = Array.from({ length: 10 }, (_, i) => `SYM${i}`);
    const candidates = symbols.map((symbol, i) => ({ symbol, instrument_id: `0198f7a0-1111-7777-8111-11111111111${i}` }));
    const scope = { registration_date: "2026-08-22", decision_session: null, selection: "historical" };
    const read = (mode: string, billing_mode: string) => sanitizeEngineResponse(jsonResponse({
      ...payload, data: { ...payload.data,
        research_preview: { ...astraSdkPreview(payload.meta.as_of), symbols, billing_mode, research_max_usd: "10", with_synthesis_max_usd: "11" },
        activity: { read_at: payload.meta.as_of, read_status: "complete", scopes: [
          { ...scope, mode, candidates }, { ...scope, mode: "research_only" },
        ] },
      },
    }), undefined, "/internal/v1/workbench", "GET");
    expect((await read("research_and_monitor", "responses")).status).toBe(200);
    await expectSafeInternalError(await read("research_and_paper", "responses"));
    await expectSafeInternalError(await read("research_and_monitor", "codex_sdk"));
  });

  it("forwards the SDK billing mode in a workbench preview but rejects unknown modes and extra fields", async () => {
    const payload = workbenchEnvelope();
    const preview = astraSdkPreview(payload.meta.as_of);
    const read = (changes: object) => sanitizeEngineResponse(jsonResponse({
      ...payload, data: { ...payload.data, research_preview: { ...preview, ...changes } },
    }), undefined, "/internal/v1/workbench", "GET");
    const response = await read({});
    expect(response.status).toBe(200);
    expect((await response.json()).data.research_preview).toEqual(preview);
    await expectSafeInternalError(await read({ billing_mode: "unknown" }));
    await expectSafeInternalError(await read({ credentials: "must-not-escape" }));
  });

  it.each(["/internal/v1/workbench", "/internal/v1/workbench/overview"] as const)(
    "requires a consistent host heartbeat for research process loss at %s", async path => {
      const payload = workbenchEnvelope();
      const loop = {
        ...payload.data.loop, status: "degraded", reason_code: "RESEARCH_PROCESS_UNAVAILABLE",
        started_at: "2026-08-21T23:55:00Z", last_seen_at: payload.meta.as_of,
      };
      const read = (changes: object) => sanitizeEngineResponse(jsonResponse({
        ...payload, data: { ...payload.data, loop: { ...loop, ...changes } },
      }), undefined, path, "GET");
      expect((await read({})).status).toBe(200);
      for (const changes of [
        { status: "online" }, { status: "offline" }, { status: "unknown" },
        { started_at: null }, { last_seen_at: null }, { started_at: "2026-08-22T00:00:00.000001Z" },
      ]) await expectSafeInternalError(await read(changes));
    },
  );

  it("requires the bounded, read-only review envelope on both sides of the BFF", async () => {
    const path = "/internal/v1/workbench/review";
    const url = "https://nexus.test/api/v1/workbench/review";
    const meta = successPayload("2026-08-22T00:00:00.000002Z").meta;
    const scopes = ["research_and_paper", "research_only", "research_and_monitor"]
      .map(mode => ({ mode, selection: "historical", occupancy: "released" }));
    const data = {
      portfolio_id: portfolioId, mode: "incremental", observed_at: meta.as_of,
      originals_verified_at: "2026-08-22T00:00:00.000001Z", historical_originals_rechecked: false,
      execution_locked: true, can_start: false, scopes,
    };
    const required = { ...data, mode: "full_required", originals_verified_at: null, scopes: [] };
    setEngineEnvironment();
    const transport = vi.fn<typeof fetch>(async () => jsonResponse({ data, meta }));
    vi.stubGlobal("fetch", transport);
    const signed = await engineFetch(path, { method: "GET", actor, cache: "no-store" });
    expect(await signed.json()).toEqual({ data, meta });
    const [target, init] = transport.mock.calls[0];
    expect(new URL(String(target)).pathname).toBe(path);
    expect(init).toMatchObject({ method: "GET", cache: "no-store" });
    expect(new Headers(init?.headers).get("x-nexus-signature")).toBeTruthy();
    for (const [request, schema] of [[undefined, path], [url, undefined]]) {
      const read = (value: unknown, method = "GET", status = 200) =>
        sanitizeEngineResponse(jsonResponse(value, status), request, schema, method);
      for (const result of [data, required]) {
        expect(await (await read({ data: result, meta })).json()).toEqual({ data: result, meta });
      }
      for (const changes of [
        { mode: "full_required" }, { ...required, scopes }, { ...required, originals_verified_at: meta.as_of },
        { mode: "full" }, { originals_verified_at: null }, { originals_verified_at: "2026-08-22T00:00:00.000003Z" },
        { originals_verified_at: "2026-02-30T00:00:00Z" }, { observed_at: "2026-08-22T00:00:00Z" },
        { can_start: true }, { execution_locked: false }, { historical_originals_rechecked: true },
        { scopes: scopes.slice(1) }, { scopes: [...scopes, scopes[0]] }, { scopes: scopes.map(() => scopes[0]) },
        { scopes: scopes.map(scope => ({ ...scope, occupancy: "free" })) },
        { scopes: scopes.map(scope => ({ ...scope, selection: "complete" })) },
        { scopes: scopes.map(scope => ({ ...scope, candidates: [] })) },
        { portfolio_id: "invalid" }, { research_preview: {} }, { activity: {} },
      ]) await expectSafeInternalError(await read({ data: { ...data, ...changes }, meta }));
      await expectSafeInternalError(await read(workbenchEnvelope()));
      await expectSafeInternalError(await read({ data, meta }, "POST"));
      await expectSafeInternalError(await read({ data, meta }, "GET", 202));
    }
  });

  it("sanitizes invalid workbench and cycle detail bodies", async () => {
    const unsafeWorkbench = workbenchEnvelope();
    Object.assign(unsafeWorkbench.data, { account_id: "must-not-escape" });
    await expectSafeInternalError(await sanitizeEngineResponse(
      jsonResponse(unsafeWorkbench, 200, { "x-upstream-secret": "discard" }),
      undefined,
      "/internal/v1/workbench",
      "GET",
    ));

    const wrongCycle = cycleDetailEnvelope();
    wrongCycle.data.cycle = agentPaperCycle;
    await expectSafeInternalError(await sanitizeEngineResponse(
      jsonResponse(wrongCycle),
      `http://127.0.0.1:8000/internal/v1/paper/cycles/${olderAgentPaperCycle.cycle_id}`,
      `/internal/v1/paper/cycles/${olderAgentPaperCycle.cycle_id}`,
      "GET",
    ));
  });

  it("sends and signs one canonical allowlisted market query", async () => {
    setEngineEnvironment();
    vi.spyOn(Date, "now").mockReturnValue(1_787_371_200_000);
    let sentInput: RequestInfo | URL | undefined;
    let sentInit: RequestInit | undefined;
    vi.stubGlobal("fetch", async (input: RequestInfo | URL, init?: RequestInit) => {
      sentInput = input;
      sentInit = init;
      return jsonResponse({
        error: {
          code: "PROVIDER_UNAVAILABLE",
          message: "must be redacted",
          request_id: engineRequestId,
          details: {},
        },
      }, 503);
    });
    const query = `watchlist=true&selected_instrument_id=018f3f4e-8e8f-7f5b-9f26-a3cc4da1e781&limit=50&cursor=opaque%2Bcursor`;

    const response = await engineFetch({
      template: "/internal/v1/market",
      path: "/internal/v1/market",
      query,
    }, { method: "GET", actor });

    expect(response.status).toBe(503);
    const canonicalPath = "/internal/v1/market?cursor=opaque%2Bcursor&limit=50&selected_instrument_id=018f3f4e-8e8f-7f5b-9f26-a3cc4da1e781&watchlist=true";
    expect(String(sentInput)).toBe(`http://127.0.0.1:8000${canonicalPath}`);
    const sentHeaders = new Headers(sentInit?.headers);
    const expected = createEngineHmacHeaders({
      keyId: "test-current",
      secret: "nexus-test-hmac-key-32-bytes!!!!",
      method: "GET",
      pathAndQuery: canonicalPath,
      timestamp: 1_787_371_200,
      nonce: sentHeaders.get("x-nexus-nonce")!,
      actorId: actor.userId,
      requestId: actor.requestId,
      body: new Uint8Array(),
    });
    expect(sentHeaders.get("x-nexus-signature")).toBe(expected["X-Nexus-Signature"]);
  });

  it("canonicalizes overview filters and accepts only allowlisted optimization paths", async () => {
    setEngineEnvironment();
    const sent: string[] = [];
    vi.stubGlobal("fetch", async (input: RequestInfo | URL) => {
      sent.push(String(input));
      return jsonResponse({
        error: {
          code: "NOT_FOUND",
          message: "must be redacted",
          request_id: engineRequestId,
          details: {},
        },
      }, 404);
    });

    await engineFetch({
      template: "/internal/v1/overview",
      path: "/internal/v1/overview",
      query: "session_date=2026-08-24&portfolio_id=0198d500-1000-7000-8000-000000001301",
    } as never, { method: "GET", actor } as never);
    await engineFetch({
      template: "/internal/v1/optimization-proposals/{group_id}/shadow",
      path: "/internal/v1/optimization-proposals/0198d500-1000-7000-8000-000000001303/shadow",
    } as never, { method: "POST", actor, body: new Uint8Array() } as never);
    await engineFetch({
      template: "/internal/v1/optimization-proposals/{group_id}/shadow",
      path: "/internal/v1/optimization-proposals/0198d500-1000-7000-8000-000000001303/shadow",
    } as never, { method: "GET", actor } as never);

    expect(sent).toEqual([
      "http://127.0.0.1:8000/internal/v1/overview?portfolio_id=0198d500-1000-7000-8000-000000001301&session_date=2026-08-24",
      "http://127.0.0.1:8000/internal/v1/optimization-proposals/0198d500-1000-7000-8000-000000001303/shadow",
      "http://127.0.0.1:8000/internal/v1/optimization-proposals/0198d500-1000-7000-8000-000000001303/shadow",
    ]);

    await engineFetch({
      template: "/internal/v1/optimization-proposals/{group_id}/reject",
      path: "/internal/v1/optimization-proposals/not-a-uuid/reject",
    } as never, { method: "POST", actor } as never);
    await engineFetch({
      template: "/internal/v1/overview",
      path: "/internal/v1/overview",
      query: "session_date=2026-02-30",
    } as never, { method: "GET", actor } as never);
    expect(sent).toHaveLength(3);
  });

  it.each([
    { template: "/internal/v1/market", path: "/internal/v1/market", query: "limit=10&limit=20" },
    { template: "/internal/v1/market", path: "/internal/v1/market", query: "limit=101" },
    { template: "/internal/v1/market", path: "/internal/v1/market", query: "selected_instrument_id=not-a-uuid" },
    { template: "/internal/v1/market", path: "/internal/v1/market", query: "redirect=https%3A%2F%2Fattacker.invalid" },
    { template: "/internal/v1/integrations/{provider}/test", path: "/internal/v1/integrations/fosun/test", query: "limit=1" },
  ])("rejects a non-canonical or unauthorized engine query %# before fetch", async (target) => {
    setEngineEnvironment();
    const fetchSpy = vi.fn(async () => jsonResponse(successPayload()));
    vi.stubGlobal("fetch", fetchSpy);

    await expect(engineFetch(target as never, { method: "GET", actor } as never)).resolves.toMatchObject({ status: 500 });
    expect(fetchSpy).not.toHaveBeenCalled();
  });

  it.each([
    "//attacker.invalid/internal/v1/market",
    "/internal/v1/market/../system-status",
    "/internal/v1/market%2F..%2Fsystem-status",
  ])("rejects unsafe market target path %s before fetch", async (path) => {
    setEngineEnvironment();
    const fetchSpy = vi.fn(async () => jsonResponse(successPayload()));
    vi.stubGlobal("fetch", fetchSpy);

    await expect(engineFetch({
      template: "/internal/v1/market",
      path,
      query: "limit=10",
    } as never, { method: "GET", actor } as never)).resolves.toMatchObject({ status: 500 });
    expect(fetchSpy).not.toHaveBeenCalled();
  });

  it("bounds full research reads and retains caller cancellation", async () => {
    setEngineEnvironment();
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    const timeout = vi.spyOn(AbortSignal, "timeout");
    const controller = new AbortController();
    let sentSignal: AbortSignal | undefined;
    vi.stubGlobal("fetch", async (_input: RequestInfo | URL, init?: RequestInit) => {
      sentSignal = init?.signal as AbortSignal;
      return await new Promise<Response>((_resolve, reject) => {
        sentSignal?.addEventListener("abort", () => reject(sentSignal?.reason), { once: true });
      });
    });
    const path = `/internal/v1/research-runs/${engineRequestId}`;
    const pending = engineFetch({ template: "/internal/v1/research-runs/{run_id}", path }, { actor, signal: controller.signal });
    expect(timeout).toHaveBeenCalledWith(20_000);
    expect(sentSignal?.aborted).toBe(false);
    controller.abort();
    await expectSafeInternalError(await pending);
    expect(sentSignal?.aborted).toBe(true);
    expect(warn).toHaveBeenCalledTimes(1);
    expect(JSON.parse(warn.mock.calls[0][0])).toEqual({
      event: "nexus_research_detail_read_failed",
      phase: "caller_cancelled",
      elapsed_ms: expect.any(Number),
      upstream_status: null,
    });
    expect(timeoutForMethod("POST", path)).toBe(30_000);
    expect(timeoutForMethod("GET", "/internal/v1/research-runs")).toBe(10_000);
    expect(timeoutForMethod("GET", `${path}/sec-check`)).toBe(10_000);
  });

  it.each([["GET", 10_000], ["HEAD", 10_000], ["POST", 30_000], ["PUT", 30_000]])("uses %i ms timeout for %s", (method, expected) => {
    expect(timeoutForMethod(method as string)).toBe(expected);
  });

  it.each(["/internal/v1/workbench", "/internal/v1/workbench/review"] as const)("bounds %s without weakening caller cancellation", async path => {
    setEngineEnvironment();
    const timeout = vi.spyOn(AbortSignal, "timeout");
    const controller = new AbortController();
    let sentSignal: AbortSignal | undefined;
    vi.stubGlobal("fetch", async (_input: RequestInfo | URL, init?: RequestInit) => {
      sentSignal = init?.signal as AbortSignal;
      return await new Promise<Response>((_resolve, reject) => {
        sentSignal?.addEventListener("abort", () => reject(sentSignal?.reason), { once: true });
      });
    });
    const pending = engineFetch(path, { actor, signal: controller.signal });
    expect(timeout).toHaveBeenCalledWith(20_000);
    expect(sentSignal?.aborted).toBe(false);
    controller.abort();
    await expectSafeInternalError(await pending);
    expect(sentSignal?.aborted).toBe(true);
    expect(timeoutForMethod("POST", path)).toBe(30_000);
    expect(timeoutForMethod("GET", "/internal/v1/workbench/overview")).toBe(10_000);
    expect(timeoutForMethod("GET", "/internal/v1/paper/cycles/latest")).toBe(10_000);
  });

  it.each([
    "2026-08-22",
    "2026-08-22T08:00:00+08:00",
    "tomorrow morning",
    "2026-02-30T00:00:00Z",
  ])("rejects invalid success meta.as_of %s", async (asOf) => {
    await expectSafeInternalError(await sanitizeEngineResponse(jsonResponse(successPayload(asOf))));
  });

  it.each(["2026-08-22T00:00:00Z", "2026-08-22T00:00:00.123456Z"])(
    "accepts UTC success meta.as_of %s",
    async (asOf) => {
      const payload = successPayload(asOf);
      const response = await sanitizeEngineResponse(jsonResponse(payload));

      expect(response.status).toBe(200);
      expect(await response.json()).toEqual(payload);
    },
  );

  it.each(Object.entries(ERROR_STATUSES).flatMap(([code, statuses]) =>
    statuses.map((status) => [code, status] as const),
  ))("rebuilds a redacted public %s envelope at allowed status %i", async (code, status) => {
    const payload = {
      error: {
        code,
        message: "upstream message must not escape",
        request_id: engineRequestId,
        details: { api_key: "must-not-escape", nested: { credential: "must-not-escape" } },
      },
    };

    const response = await sanitizeEngineResponse(jsonResponse(payload, status));

    expect(response.status).toBe(status);
    expect(await response.json()).toEqual({
      error: {
        code,
        message: SAFE_ENGINE_ERROR_MESSAGES[code as keyof typeof SAFE_ENGINE_ERROR_MESSAGES],
        request_id: engineRequestId,
        details: {},
      },
    });
  });

  it.each([
    [409, "UNKNOWN_CODE"],
    [409, "UNAUTHENTICATED"],
    [422, "DATA_STALE"],
  ])("rejects code/status pair %s %s at the client boundary", async (status, code) => {
    await expectSafeInternalError(await sanitizeEngineResponse(jsonResponse({
      error: {
        code,
        message: "must not escape",
        request_id: engineRequestId,
        details: { upstream: "must not escape" },
      },
    }, status, { "retry-after": "60", "x-upstream": "secret" })));
  });

  it.each([
    "/internal/v1/next",
    "http://127.0.0.1:8000/internal/v1/next?cursor=1",
    "//attacker.invalid/steal",
    "https://attacker.invalid/steal",
  ])("drops engine-side Location %s", async (location) => {
    setEngineEnvironment();
    vi.stubGlobal("fetch", async () => jsonResponse(successPayload(), 200, { location }));

    const response = await engineFetch("/internal/v1/system-status", { method: "GET", actor });

    expect(response.status).toBe(200);
    expect(response.headers.get("location")).toBeNull();
  });

  it("retains only Retry-After and ETag from a valid public response", async () => {
    const response = await sanitizeEngineResponse(jsonResponse(successPayload(), 200, {
      etag: '"revision-1"',
      "retry-after": "60",
      "x-upstream-secret": "discard",
    }));

    expect(response.headers.get("etag")).toBe('"revision-1"');
    expect(response.headers.get("retry-after")).toBe("60");
    expect(response.headers.get("x-upstream-secret")).toBeNull();
  });

  it("maps non-JSON, malformed, and oversized upstream responses to safe errors", async () => {
    const cases = [
      new Response("upstream secret", { status: 502, headers: { "content-type": "text/plain", "x-upstream": "secret" } }),
      jsonResponse({ data: { upstream: "secret" } }, 200, { "x-upstream": "secret" }),
      jsonResponse({
        data: { padding: "x".repeat(64 * 1024) },
        meta: successPayload().meta,
      }, 200, { "x-upstream": "secret" }),
    ];

    for (const upstream of cases) {
      await expectSafeInternalError(await sanitizeEngineResponse(upstream));
    }
  });

  it("completes a safe error when oversized response stream cancellation rejects", async () => {
    let cancelAttempted = false;
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new Uint8Array(64 * 1024 + 1));
      },
      cancel() {
        cancelAttempted = true;
        return Promise.reject(new Error("cancel failed"));
      },
    });

    const response = await sanitizeEngineResponse(new Response(stream, {
      status: 200,
      headers: { "content-type": "application/json", "x-upstream": "secret" },
    }));

    await expectSafeInternalError(response);
    expect(cancelAttempted).toBe(true);
  });

  it.each([
    { inputMethod: "get", expectedMethod: "GET", expectedTimeout: 10_000, body: undefined },
    { inputMethod: "post", expectedMethod: "POST", expectedTimeout: 30_000, body: new Uint8Array([0, 1, 2, 255]) },
    { inputMethod: "put", expectedMethod: "PUT", expectedTimeout: 30_000, body: '{"version":7}' },
  ])("uses one normalized $expectedMethod method for fetch, HMAC, body, and timeout", async ({ inputMethod, expectedMethod, expectedTimeout, body }) => {
    setEngineEnvironment();
    vi.spyOn(Date, "now").mockReturnValue(1_787_371_200_000);
    const timeoutSpy = vi.spyOn(AbortSignal, "timeout");
    let sentInit: RequestInit | undefined;
    vi.stubGlobal("fetch", async (_input: RequestInfo | URL, init?: RequestInit) => {
      sentInit = init;
      return jsonResponse(successPayload());
    });
    const unsafeInit = { method: inputMethod, actor, body } as unknown as Parameters<typeof engineFetch>[1];

    const response = await engineFetch("/internal/v1/system-status", unsafeInit);

    expect(response.status).toBe(200);
    expect(sentInit?.method).toBe(expectedMethod);
    expect(timeoutSpy).toHaveBeenCalledWith(expectedTimeout);
    const sentBody = sentInit?.body === undefined ? new Uint8Array() : sentInit.body as Uint8Array;
    const expectedBody = typeof body === "string" ? new TextEncoder().encode(body) : body ?? new Uint8Array();
    expect(Array.from(sentBody)).toEqual(Array.from(expectedBody));
    const sentHeaders = new Headers(sentInit?.headers);
    const expectedHeaders = createEngineHmacHeaders({
      keyId: "test-current",
      secret: "nexus-test-hmac-key-32-bytes!!!!",
      method: expectedMethod,
      pathAndQuery: "/internal/v1/system-status",
      timestamp: 1_787_371_200,
      nonce: sentHeaders.get("x-nexus-nonce")!,
      actorId: actor.userId,
      requestId: actor.requestId,
      body: sentBody,
    });
    expect(sentHeaders.get("x-nexus-signature")).toBe(expectedHeaders["X-Nexus-Signature"]);
    expect(sentHeaders.get("x-nexus-body-sha256")).toBe(expectedHeaders["X-Nexus-Body-SHA256"]);
  });
});

 it.each(["workbench;dur=NaN", "workbench;dur=2;desc=private", "other;dur=123.4", "workbench;dur=1234567", "workbench;dur=-1"])("drops non-allowlisted workbench timing %s", async (timing) => {
   setEngineEnvironment();
   vi.stubGlobal("fetch", async () => jsonResponse(workbenchEnvelope(), 200, { "server-timing": timing }));
   const result = await engineFetch("/internal/v1/workbench", { method: "GET", actor });
   expect(result.status).toBe(200);
   expect(result.headers.get("server-timing")).toBeNull();
 });

vi.mock("../../../app/lib/auth/nexus-user", () => ({
  NexusApiAuthError: class NexusApiAuthError extends Error {},
  requireNexusApiActor: vi.fn(async () => actor),
}));

describe.each([
  {
    path: "/api/v1/paper/management/portfolio",
    load: () => import("../../../app/api/v1/paper/management/portfolio/route"),
    event: "nexus_portfolio_read_failed",
  },
  {
    path: "/api/v1/workbench",
    load: () => import("../../../app/api/v1/workbench/route"),
    event: "nexus_workbench_read_failed",
  },
  {
    path: "/api/v1/workbench/overview",
    load: () => import("../../../app/api/v1/workbench/overview/route"),
    event: "nexus_workbench_overview_read_failed",
  },
] as const)("$path failure diagnostics", ({ path, load, event }) => {
  const url = "https://nexus.test" + path;

  it.each(["prepare", "transport", "response", "upstream", "deadline", "caller_cancelled"] as const)(
    "keeps one bounded diagnostic for %s without replaying the read", async (phase) => {
      const { GET } = await load();
      const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
      if (phase !== "prepare") setEngineEnvironment();
      const controller = new AbortController();
      if (phase === "deadline") vi.spyOn(AbortSignal, "timeout").mockReturnValue(AbortSignal.abort());
      const outbound = vi.fn<(input: RequestInfo | URL, init?: RequestInit) => Promise<Response>>(async () => {
        if (phase === "response") return new Response("private-upstream-payload");
        if (phase === "upstream") return new Response("private-upstream-payload", { status: 503 });
        if (phase === "caller_cancelled") controller.abort();
        throw new TypeError("private-transport-detail");
      });
      vi.stubGlobal("fetch", outbound);
      await expectSafeInternalError(await GET(new Request(url, { signal: controller.signal })));
      expect(outbound).toHaveBeenCalledTimes(phase === "prepare" ? 0 : 1);
      if (phase === "caller_cancelled") expect(outbound.mock.calls[0][1]?.signal?.aborted).toBe(true);
      expect(warn).toHaveBeenCalledTimes(1);
      expect(JSON.parse(warn.mock.calls[0][0])).toEqual({
        event,
        phase,
        elapsed_ms: expect.any(Number),
        upstream_status: phase === "response" ? 200 : phase === "upstream" ? 503 : null,
      });
    },
  );

  it("reports final sanitization failure separately and leaves validation failures quiet", async () => {
    const { withNexusBff } = await import("../../../app/lib/engine/with-nexus-bff");
    const { GET } = await load();
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    expect((await GET(new Request(url + "?untrusted=1"))).status).toBe(400);
    expect(warn).not.toHaveBeenCalled();
    const route = withNexusBff(async () => new Response("private-response"), { diagnoseRead: event });
    await expectSafeInternalError(await route(new Request(url)));
    expect(warn).toHaveBeenCalledTimes(1);
    expect(JSON.parse(warn.mock.calls[0][0])).toEqual({
      event,
      phase: "bff_response",
      elapsed_ms: expect.any(Number),
      upstream_status: null,
    });
  });
});

it.each([2999, 3000, 3540, 3730])("keeps overview HTTP 200 and reports only late timings at %i ms", async (elapsed) => {
  const { GET } = await import("../../../app/api/v1/workbench/overview/route");
  setEngineEnvironment();
  let now = 0;
  vi.spyOn(performance, "now").mockImplementation(() => now);
  const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
  const outbound = vi.fn(async () => {
    now = elapsed;
    return jsonResponse(workbenchEnvelope(), 200, { "server-timing": "workbench;dur=224.6" });
  });
  vi.stubGlobal("fetch", outbound);
  const response = await GET(new Request("https://nexus.test/api/v1/workbench/overview"));
  expect(response.status).toBe(200);
  expect(await response.json()).toEqual(workbenchEnvelope());
  expect(outbound).toHaveBeenCalledTimes(1);
  expect(warn).toHaveBeenCalledTimes(elapsed < 3000 ? 0 : 1);
  if (elapsed >= 3000) expect(JSON.parse(warn.mock.calls[0][0])).toEqual({
    event: "nexus_workbench_overview_slow", elapsed_ms: elapsed, workbench_ms: 224.6, bff_ms: elapsed,
  });
});
