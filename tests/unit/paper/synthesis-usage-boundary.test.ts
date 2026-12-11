import { describe, expect, it } from "vitest";
import { sanitizeEngineResponse } from "../../../app/lib/engine/client";
import { meta } from "./fixtures";
import { synthesisUsageDetail } from "./synthesis-usage-fixture";

const path = `/internal/v1/paper/management/cycles/${synthesisUsageDetail.cycle.cycle_id}`;
const status = async (data: unknown) => (await sanitizeEngineResponse(new Response(JSON.stringify({ data, meta: meta() }), { headers: { "Content-Type": "application/json" } }), undefined, path, "GET")).status;

describe("synthesis usage read boundary", () => {
  it("preserves the original unknown reservation and rejects extra reservation fields", async () => {
    const detail = structuredClone(synthesisUsageDetail);
    const reservation = { business_date: "2026-12-10", reserved_usd: "2.12192" };
    Object.assign(detail.synthesis_usage_disposition!, { reservation });
    const response = await sanitizeEngineResponse(new Response(JSON.stringify({ data: detail, meta: meta() }), { headers: { "Content-Type": "application/json" } }), undefined, path, "GET");
    expect(response.status).toBe(200);
    expect((await response.json()).data.synthesis_usage_disposition.reservation).toEqual(reservation);
    Object.assign(reservation, { account_id: "private-canary" });
    expect(await status(detail)).toBe(500);
  });
  it.each(["not_accepted", "accepted", "invalid"])("accepts bounded %s historical disposition", async (value) => {
    const detail = structuredClone(synthesisUsageDetail);
    Object.assign(detail.synthesis_usage_disposition!, { status: value });
    expect(await status(detail)).toBe(200);
  });
  it.each([
    { execution_allowed: true }, { budget_preserved: false }, { usage: "known" },
    { status: "success" }, { account_id: "private-canary" },
  ])("rejects unsafe or unexpected disposition fields %j", async (mutation) => {
    const detail = structuredClone(synthesisUsageDetail);
    Object.assign(detail.synthesis_usage_disposition!, mutation);
    expect(await status(detail)).toBe(500);
  });
  it("accepts the exact reservation only for a verified disposition", async () => {
    const detail = structuredClone(synthesisUsageDetail);
    Object.assign(detail.synthesis_usage_disposition!, {
      reservation: { reserved_usd: "2.121920000000", business_date: "2026-12-08" },
    });
    expect(await status(detail)).toBe(200);
    detail.synthesis_usage_disposition!.status = "invalid";
    expect(await status(detail)).toBe(500);
  });

  it("rejects a completed cycle presented with failed usage disposition", async () => {
    const detail = structuredClone(synthesisUsageDetail);
    detail.cycle.status = "completed";
    expect(await status(detail)).toBe(500);
  });
  it("also accepts a failed cycle with unknown failed synthesis", async () => {
    const detail = structuredClone(synthesisUsageDetail);
    detail.cycle.status = "failed";
    expect(await status(detail)).toBe(200);
  });
  it("preserves older responses without disposition", async () => {
    const detail = structuredClone(synthesisUsageDetail);
    delete detail.synthesis_usage_disposition;
    expect(await status(detail)).toBe(200);
  });
});
