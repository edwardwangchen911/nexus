// @vitest-environment node
import { afterEach, expect, it, vi } from "vitest";
import { GET, POST } from "../../../app/api/v1/paper/manual-requests/route";

const id = "0198f7a0-1111-7777-8111-111111111111";
const meta = { request_id: id, schema_version: "1", as_of: "2026-10-09T14:00:00Z" };
afterEach(() => { vi.restoreAllMocks(); vi.unstubAllEnvs(); vi.unstubAllGlobals(); });
it.each(["GET", "POST"] as const)("%s traverses the real BFF client path with the original key", async method => {
  vi.stubEnv("NEXUS_ENGINE_BASE_URL", "http://127.0.0.1:8000");
  vi.stubEnv("NEXUS_ENGINE_HMAC_CURRENT_SECRET", "isolated-test-secret");
  const data = method === "GET" ? null : { request_id: id, mode: "research_only", requested_at: meta.as_of, status: "queued", code: "MANUAL_REQUEST_QUEUED", cycle_id: null, execution_locked: true };
  const fetch = vi.fn(async () => Response.json({ data, meta }));
  vi.stubGlobal("fetch", fetch);
  const response = await (method === "GET" ? GET : POST)(new Request("http://127.0.0.1:3000/api/v1/paper/manual-requests", {
    method, headers: { "Idempotency-Key": "original-key", ...(method === "POST" ? { origin: "http://127.0.0.1:3000", "content-type": "application/json" } : {}) },
    ...(method === "POST" ? { body: JSON.stringify({ mode: "research_only" }) } : {}),
  }));
  expect(response.status).toBe(200);
  expect(fetch).toHaveBeenCalledTimes(1);
  const [url, init] = fetch.mock.calls[0] as unknown as [URL, RequestInit];
  expect(url.pathname).toBe("/internal/v1/paper/manual-requests");
  expect(init.method).toBe(method);
  expect(new Headers(init.headers).get("Idempotency-Key")).toBe("original-key");
  expect(await response.json()).toEqual({ data, meta });
});

it.each([
  ["write deadline", 504],
  ["body deadline", 504],
  ["upstream timeout", 504],
  ["transport error", 500],
  ["unrelated timeout exception", 500],
  ["upstream failure", 500],
  ["conflict", 409],
] as const)("maps %s on the real manual POST path to %i without replay", async (kind, status) => {
  vi.stubEnv("NEXUS_ENGINE_BASE_URL", "http://127.0.0.1:8000");
  vi.stubEnv("NEXUS_ENGINE_HMAC_CURRENT_SECRET", "isolated-test-secret");
  const deadline = new AbortController();
  const timeout = vi.spyOn(AbortSignal, "timeout").mockReturnValue(deadline.signal);
  const fetch = vi.fn(async () => {
    if (kind === "write deadline") {
      deadline.abort(new DOMException("private", "TimeoutError"));
      throw deadline.signal.reason;
    }
    if (kind === "body deadline") {
      return new Response(new ReadableStream({
        pull(controller) {
          deadline.abort(new DOMException("private", "TimeoutError"));
          controller.error(deadline.signal.reason);
        },
      }), { headers: { "content-type": "application/json" } });
    }
    if (kind === "transport error") throw new Error("private");
    if (kind === "unrelated timeout exception") throw new DOMException("private", "TimeoutError");
    if (kind === "upstream timeout") return new Response("private", { status: 504 });
    const code = kind === "conflict" ? "IDEMPOTENCY_CONFLICT" : "INTERNAL_ERROR";
    return Response.json({ error: { code, message: "private", request_id: id, details: {} } }, { status });
  });
  vi.stubGlobal("fetch", fetch);
  const response = await POST(new Request("http://127.0.0.1:3000/api/v1/paper/manual-requests", {
    method: "POST", headers: { "Idempotency-Key": "original-key", origin: "http://127.0.0.1:3000", "content-type": "application/json" },
    body: JSON.stringify({ mode: "research_only" }),
  }));
  expect(timeout.mock.calls).toEqual([[30_000]]);
  expect(fetch).toHaveBeenCalledOnce();
  expect(response.status).toBe(status);
  expect(await response.text()).not.toContain("private");
});
