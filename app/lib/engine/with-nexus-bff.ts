import "server-only";

import { WORKBENCH_OVERVIEW_TIMEOUT_MS } from "../request-timeouts";
import { NexusApiAuthError, requireNexusApiActor, type NexusActor } from "../auth/nexus-user";
import { NexusBffError, safeBffErrorResponse } from "./errors";
import { sanitizeAuditExportResponse, sanitizeEngineResponse } from "./client";

const BFF_ROUTE = Symbol("nexus-bff-route");
const MAX_REQUEST_BYTES = 64 * 1024;
export type NexusBffOptions = {
  requireIdempotencyKey?: boolean;
  requireVersion?: boolean;
  responseKind?: "json" | "audit-export";
  diagnoseRead?: "nexus_portfolio_read_failed" | "nexus_workbench_read_failed" | "nexus_workbench_overview_read_failed";
  noStore?: true;
};
type NexusBffHandler = (request: Request, actor: NexusActor) => Promise<Response>;
type MarkedRoute = ((request: Request) => Promise<Response>) & { [BFF_ROUTE]?: true };

export function withNexusBff(handler: NexusBffHandler, options: NexusBffOptions = {}): MarkedRoute {
  const wrapped: MarkedRoute = async (request) => {
    const started = options.diagnoseRead && request.method === "GET" ? performance.now() : null;
    let phase: "prepare" | "bff_response" | null = "prepare";
    let result: Response;
    try {
      const actor = await requireNexusApiActor(request);
      const safeRequest = await boundedRequest(request, options);
      const response = await handler(safeRequest, actor);
      // Engine failures already carry a single transport or response diagnostic.
      phase = response.status >= 500 ? null : "bff_response";
      result = options.responseKind === "audit-export"
        ? await sanitizeAuditExportResponse(response, safeRequest.url, undefined, safeRequest.method)
        : await sanitizeEngineResponse(response, safeRequest.url, undefined, safeRequest.method);
    } catch (error) {
      if (error instanceof NexusApiAuthError) {
        phase = null;
        result = safeBffErrorResponse(new NexusBffError(error.status, error.status === 401 ? "UNAUTHENTICATED" : "FORBIDDEN", error.message));
      } else result = safeBffErrorResponse(error);
    }
    if (started !== null && phase !== null && result.status >= 500) {
      console.warn(JSON.stringify({
        event: options.diagnoseRead,
        phase,
        elapsed_ms: Math.round(performance.now() - started),
        upstream_status: null,
      }));
    }
    // A successful response can still arrive after the browser stopped waiting.
    if (started !== null && options.diagnoseRead === "nexus_workbench_overview_read_failed" && result.status === 200) {
      const elapsed = performance.now() - started;
      if (elapsed >= WORKBENCH_OVERVIEW_TIMEOUT_MS) {
        const timing = result.headers.get("server-timing")?.match(/^(?:workbench;dur=([\d.]+), )?bff;dur=([\d.]+)$/);
        console.warn(JSON.stringify({
          event: "nexus_workbench_overview_slow",
          elapsed_ms: Math.round(elapsed),
          workbench_ms: timing?.[1] ? Number(timing[1]) : null,
          bff_ms: timing ? Number(timing[2]) : null,
        }));
      }
    }
    if (options.noStore) result.headers.set("Cache-Control", "no-store");
    return result;
  };
  Object.defineProperty(wrapped, BFF_ROUTE, { value: true });
  return wrapped;
}
export function isNexusBffRoute(value: unknown): value is MarkedRoute { return typeof value === "function" && (value as MarkedRoute)[BFF_ROUTE] === true; }

async function boundedRequest(request: Request, options: NexusBffOptions): Promise<Request> {
  const method = request.method.toUpperCase(); const isWrite = !["GET", "HEAD", "OPTIONS"].includes(method);
  if (isWrite) {
    if (request.headers.get("origin") !== new URL(request.url).origin) throw new NexusBffError(403, "FORBIDDEN", "Cross-origin writes are not permitted.");
    if ((options.requireIdempotencyKey ?? method !== "PUT") && !request.headers.get("idempotency-key")) throw new NexusBffError(400, "VALIDATION_ERROR", "Idempotency-Key is required.");
    if (options.requireVersion && !request.headers.get("if-match")) throw new NexusBffError(400, "VALIDATION_ERROR", "If-Match is required.");
  }
  const length = request.headers.get("content-length");
  if (length !== null && (!/^\d+$/.test(length) || Number(length) > MAX_REQUEST_BYTES)) throw new NexusBffError(400, "VALIDATION_ERROR", "Request body is too large.");
  const bytes = await readBounded(request, MAX_REQUEST_BYTES);
  const headers = new Headers(request.headers); headers.delete("content-length");
  // Keep the cancellation chain for read-only requests. An accepted write
  // must not be cancelled just because its browser stopped waiting.
  return new Request(request.url, { method: request.method, headers, signal: method === "GET" ? request.signal : undefined, body: bytes.byteLength && !["GET", "HEAD"].includes(method) ? bytes as unknown as BodyInit : undefined });
}
async function readBounded(request: Request, limit: number): Promise<Uint8Array> {
  if (!request.body) return new Uint8Array(); const reader = request.body.getReader(); const chunks: Uint8Array[] = []; let total = 0;
  while (true) { const { done, value } = await reader.read(); if (done) break; total += value.byteLength; if (total > limit) { void reader.cancel().catch(() => undefined); throw new NexusBffError(400, "VALIDATION_ERROR", "Request body is too large."); } chunks.push(value); }
  const all = new Uint8Array(total); let offset = 0; for (const chunk of chunks) { all.set(chunk, offset); offset += chunk.byteLength; } return all;
}
