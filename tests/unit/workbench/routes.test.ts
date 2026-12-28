import { beforeEach, describe, expect, it, vi } from "vitest";

const actor = { userId: "allowed-user", requestId: "0198f7a0-1111-7777-8111-111111111111" };
const engineFetch = vi.hoisted(() => vi.fn());

vi.mock("../../../app/lib/auth/nexus-user", () => ({
  NexusApiAuthError: class NexusApiAuthError extends Error {},
  requireNexusApiActor: vi.fn(async () => actor),
}));

vi.mock("../../../app/lib/engine/client", () => ({
  engineFetch,
  sanitizeEngineResponse: vi.fn(async (response: Response) => response),
}));

async function route(suffix: string) {
  if (suffix === "/review") return import("../../../app/api/v1/workbench/review/route");
  return suffix ? import("../../../app/api/v1/workbench/overview/route") : import("../../../app/api/v1/workbench/route");
}

describe("workbench BFF route", () => {
  beforeEach(() => {
    engineFetch.mockReset();
    engineFetch.mockResolvedValue(Response.json({
      data: {},
      meta: { request_id: actor.requestId, schema_version: "1", as_of: "2026-09-15T00:00:00Z" },
    }));
  });

  it.each(["", "/overview", "/review"])("forwards the workbench%s as a query-free GET", async suffix => {
    const { GET } = await route(suffix);
    const controller = new AbortController();
    const request = new Request("https://nexus.test/api/v1/workbench" + suffix, { signal: controller.signal });
    const response = await GET(request);

    expect(response.status).toBe(200);
    expect(response.headers.get("server-timing")).toMatch(/^bff;dur=\d+\.\d$/);
    expect(engineFetch).toHaveBeenCalledWith(
      "/internal/v1/workbench" + suffix,
      { method: "GET", actor, signal: expect.anything(), ...(suffix === "/review" ? { cache: "no-store" } : {}) },
    );
    if (suffix === "/review") expect(response.headers.get("cache-control")).toBe("no-store");
    const upstream = engineFetch.mock.calls[0][1].signal;
    expect(upstream.aborted).toBe(false);
    controller.abort();
    expect(upstream.aborted).toBe(true);
  });

  it.each(["", "/overview", "/review"])("rejects arbitrary workbench%s filters before Engine", async suffix => {
    const { GET } = await route(suffix);
    const response = await GET(new Request("https://nexus.test/api/v1/workbench" + suffix + "?account_id=secret"));

    expect(response.status).toBe(400);
    if (suffix === "/review") expect(response.headers.get("cache-control")).toBe("no-store");
    expect(engineFetch).not.toHaveBeenCalled();
  });
});
