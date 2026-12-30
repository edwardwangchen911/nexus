import "server-only";

import { v7 as uuidv7, validate as validateUuid } from "uuid";
import type { paths } from "../generated/schema";
import { integrationProviders } from "../integrations/providers";
import type { NexusActor } from "../auth/nexus-user";
import { ENGINE_DEFAULT_READ_TIMEOUT_MS, ENGINE_WRITE_TIMEOUT_MS } from "../request-timeouts";
import { errorResponse, isAllowedAuditExportEvent, NexusBffError, rebuildAllowedEngineResponse, SAFE_ENGINE_ERROR_MESSAGES } from "./errors";
import { createEngineHmacHeaders } from "./hmac";

const MAX_ENGINE_RESPONSE_BYTES = 64 * 1024;
const MAX_MARKET_RESPONSE_BYTES = 256 * 1024;
const MAX_PORTFOLIO_RESPONSE_BYTES = 4 * 1024 * 1024;
const MAX_ANALYSIS_RESPONSE_BYTES = 1024 * 1024;
const MAX_PAPER_RESPONSE_BYTES = 1024 * 1024;
const MAX_RISK_AUDIT_RESPONSE_BYTES = 1024 * 1024;
const MAX_AUDIT_EXPORT_BYTES = 32 * 1024 * 1024;
const MAX_AUDIT_EXPORT_ROWS = 100_000;
type InternalPath = Extract<keyof paths, `/internal/v1/${string}` | "/health/ready">;
type DynamicInternalPath = Extract<InternalPath, `${string}{${string}}${string}`>;
type QueryInternalPath = Extract<InternalPath, "/internal/v1/market" | "/internal/v1/overview" | "/internal/v1/paper/cycles" | "/internal/v1/paper/orders" | "/internal/v1/portfolios" | "/internal/v1/instruments/{instrument_id}/research" | "/internal/v1/instruments/{instrument_id}/research-admission" | "/internal/v1/portfolio-decision-runs/latest" | "/internal/v1/research-runs/{run_id}/sec-check" | "/internal/v1/risk-audit" | "/internal/v1/risk-audit/export" | "/internal/v1/strategy-evolution">;
type EngineBody = string | Uint8Array | ArrayBuffer;
type MethodFor<Path extends InternalPath> =
  | (Exclude<paths[Path]["get"], undefined> extends never ? never : "GET")
  | (Exclude<paths[Path]["post"], undefined> extends never ? never : "POST")
  | (Exclude<paths[Path]["put"], undefined> extends never ? never : "PUT")
  | (Exclude<paths[Path]["delete"], undefined> extends never ? never : "DELETE");
export type EngineTarget<Path extends InternalPath> = Path extends DynamicInternalPath
  ? Path extends QueryInternalPath
    ? { template: Path; path: string; query?: string }
    : { template: Path; path: string }
  : Path extends QueryInternalPath
    ? Path | { template: Path; path: Path; query?: string }
    : Path;
export type EngineRequestInit<Path extends InternalPath> = Omit<RequestInit, "body" | "method"> & { actor: NexusActor; body?: EngineBody; method?: MethodFor<Path> };
export type EngineResponse<Path extends InternalPath> = Response & { readonly nexusPath?: Path };

export async function engineFetch<Path extends InternalPath>(target: EngineTarget<Path>, init: EngineRequestInit<Path>): Promise<EngineResponse<Path>> {
  const config = engineConfig();
  const resolved = allowedTarget(target, config.baseUrl);
  if (!resolved) return internalFailure<Path>();
  const method = (init.method ?? "GET").toUpperCase();
  const body = exactBodyBytes(init.body);
  const headers = allowedCallerHeaders(init.headers);
  if (/^\/internal\/v1\/(research-runs(?:\/[^/?]+)?|instruments\/[^/?]+\/research)(?:\?|$)/.test(resolved.pathAndQuery)) {
    headers.set("X-Nexus-Monitor-View", method === "GET" ? "3" : "1");
    if (method === "GET") {
      headers.set("X-Nexus-SEC-Notice-View", "1");
      headers.set("X-Nexus-SEC-Notice-Permit-View", "1");
      headers.set("X-Nexus-SEC-Notice-Closeout-View", "1");
      headers.set("X-Nexus-SEC-Handset-View", "1");
      headers.set("X-Nexus-SEC-Research-View", "1");
      headers.set("X-Nexus-SEC-Event-Id-View", "1");
      headers.set("X-Nexus-SEC-Collection-View", "1");
      headers.set("X-Nexus-SEC-Preparation-View", "1");
      headers.set("X-Nexus-Daily-Monitoring-View", "1");
      headers.set("X-Nexus-Daily-Monitoring-Partition-View", "1");
      headers.set("X-Nexus-Daily-SEC-Input-View", "1");
      headers.set("X-Nexus-Daily-SEC-Review-View", "1");
      headers.set("X-Nexus-Bound-Daily-SEC-Review-View", "1");
    }
  }
  if (method === "GET" && /^\/internal\/v1\/paper\/management\/cycles\/[^/?]+$/.test(resolved.pathAndQuery)) {
    headers.set("X-Nexus-Synthesis-Reservation-View", "1");
  }
  const protectedHeaders = createEngineHmacHeaders({ keyId: config.keyId, secret: config.secret, method, pathAndQuery: resolved.pathAndQuery, timestamp: Math.floor(Date.now() / 1000), nonce: uuidv7(), actorId: init.actor.userId, requestId: init.actor.requestId || uuidv7(), body });
  for (const name of Object.keys(protectedHeaders)) headers.delete(name);
  for (const [name, value] of Object.entries(protectedHeaders)) headers.set(name, value);

  const researchDetail = method === "GET" && typeof target !== "string" && target.template === "/internal/v1/research-runs/{run_id}";
  const portfolioRead = method === "GET" && target === "/internal/v1/paper/management/portfolio";
  const overviewRead = method === "GET" && target === "/internal/v1/workbench/overview";
  const workbenchRead = overviewRead || (method === "GET" && target === "/internal/v1/workbench");
  const started = researchDetail || portfolioRead || workbenchRead ? performance.now() : null;
  let deadline: AbortSignal | undefined;
  let upstreamStatus: number | null = null;
  let result: EngineResponse<Path>;
  try {
    deadline = AbortSignal.timeout(timeoutForMethod(method, resolved.url.pathname));
    const response = await fetch(resolved.url, { ...init, method, headers, body: body.byteLength ? body as unknown as BodyInit : undefined, redirect: "manual", signal: AbortSignal.any(init.signal ? [init.signal, deadline] : [deadline]) });
    upstreamStatus = response.status;
    result = resolved.url.pathname === "/internal/v1/risk-audit/export"
      ? await sanitizeAuditExportResponse<Path>(response, resolved.url.toString(), resolved.url.pathname, method)
      : await sanitizeEngineResponse<Path>(response, resolved.url.toString(), resolved.url.pathname, method);
  } catch { result = internalFailure<Path>(); }

  if (method === "POST" && target === "/internal/v1/paper/manual-requests" && !init.signal?.aborted) {
    // Fetch and bounded body failures normally become 500. Distinguish a
    // gateway deadline from a known refusal, transport error or upstream 500.
    const timedOut = deadline?.aborted && result.status === 500
      && (upstreamStatus === null || (upstreamStatus >= 200 && upstreamStatus < 300));
    if (timedOut || upstreamStatus === 408 || upstreamStatus === 504) {
      throw new NexusBffError(504, "INTERNAL_ERROR", SAFE_ENGINE_ERROR_MESSAGES.INTERNAL_ERROR);
    }
  }

  if (started !== null && result.status >= 500) {
    let phase = upstreamStatus === null ? "transport" : "response";
    if ((portfolioRead || workbenchRead) && upstreamStatus !== null && upstreamStatus >= 500) phase = "upstream";
    if (deadline?.aborted) phase = "deadline";
    else if (init.signal?.aborted) phase = "caller_cancelled";
    console.warn(JSON.stringify({
      event: overviewRead ? "nexus_workbench_overview_read_failed"
        : workbenchRead ? "nexus_workbench_read_failed"
        : portfolioRead ? "nexus_portfolio_read_failed" : "nexus_research_detail_read_failed",
      phase,
      elapsed_ms: Math.round(performance.now() - started),
      upstream_status: upstreamStatus,
    }));
  }
  return result;
}

export async function sanitizeEngineResponse<Path extends InternalPath>(
  response: Response,
  requestUrl?: string,
  schemaPath?: string,
  requestMethod?: string,
): Promise<EngineResponse<Path>> {
  if (!response.headers.get("content-type")?.toLowerCase().startsWith("application/json")) return internalFailure<Path>();
  const bytes = await boundedResponseBytes(response, responseLimit(requestUrl, schemaPath));
  if (!bytes) return internalFailure<Path>();
  try {
    const safe = rebuildAllowedEngineResponse(response.status, JSON.parse(new TextDecoder().decode(bytes)), response.headers, requestUrl, schemaPath, requestMethod) ?? internalFailure<Path>();
    const timing = response.headers.get("server-timing");
    const isWorkbench = schemaPath === "/internal/v1/workbench" || schemaPath === "/internal/v1/workbench/overview"
      || schemaPath === "/internal/v1/workbench/review"
      || schemaPath === undefined && requestUrl !== undefined
        && ["/api/v1/workbench", "/api/v1/workbench/overview", "/api/v1/workbench/review"].includes(new URL(requestUrl).pathname);
    if (isWorkbench && safe.status === 200 && timing && /^(?:workbench;dur=\d{1,6}(?:\.\d{1,3})?(?:, bff;dur=\d{1,6}(?:\.\d{1,3})?)?|bff;dur=\d{1,6}(?:\.\d{1,3})?)$/.test(timing)) {
      safe.headers.set("Server-Timing", timing);
    }
    return safe as EngineResponse<Path>;
  } catch { return internalFailure<Path>(); }
}

export async function sanitizeAuditExportResponse<Path extends InternalPath>(
  response: Response,
  requestUrl?: string,
  schemaPath = "/internal/v1/risk-audit/export",
  requestMethod = "GET",
): Promise<EngineResponse<Path>> {
  if (response.status !== 200) {
    return sanitizeEngineResponse<Path>(response, requestUrl, schemaPath, requestMethod);
  }
  const mediaType = response.headers.get("content-type")?.split(";", 1)[0]?.trim().toLowerCase();
  const encoding = response.headers.get("content-encoding")?.trim().toLowerCase();
  const advertisedLength = response.headers.get("content-length");
  if (mediaType !== "application/x-ndjson" || encoding !== "gzip"
    || advertisedLength !== null && (!/^\d+$/.test(advertisedLength) || Number(advertisedLength) > MAX_AUDIT_EXPORT_BYTES)) {
    return internalFailure<Path>();
  }
  const bytes = await boundedResponseBytes(response, MAX_AUDIT_EXPORT_BYTES);
  if (!bytes) return internalFailure<Path>();
  const safeBytes = await normalizedAuditExportBytes(bytes);
  if (!safeBytes) return internalFailure<Path>();
  return new Response(safeBytes as unknown as BodyInit, {
    status: 200,
    headers: {
      "cache-control": "no-store",
      "content-disposition": 'attachment; filename="nexus-risk-audit.ndjson.gz"',
      "content-encoding": "gzip",
      "content-length": String(safeBytes.byteLength),
      "content-type": "application/x-ndjson",
    },
  }) as EngineResponse<Path>;
}

async function normalizedAuditExportBytes(bytes: Uint8Array): Promise<Uint8Array | null> {
  const isGzip = bytes.byteLength >= 2 && bytes[0] === 0x1f && bytes[1] === 0x8b;
  try {
    const decoded = isGzip
      ? await transformedResponseBytes(bytes, new DecompressionStream("gzip"))
      : bytes;
    if (!decoded || !validAuditNdjson(decoded)) return null;
    if (isGzip) return bytes;
    return transformedResponseBytes(decoded, new CompressionStream("gzip"));
  } catch {
    return null;
  }
}

async function transformedResponseBytes(
  bytes: Uint8Array,
  transform: GenericTransformStream,
): Promise<Uint8Array | null> {
  const body = new Response(bytes as unknown as BodyInit).body;
  if (!body) return null;
  return boundedResponseBytes(new Response(body.pipeThrough(transform)), MAX_AUDIT_EXPORT_BYTES);
}

function validAuditNdjson(bytes: Uint8Array): boolean {
  let text: string;
  try {
    text = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
  } catch {
    return false;
  }
  if (text === "") return true;
  if (!text.endsWith("\n")) return false;
  const lines = text.slice(0, -1).split("\n");
  if (lines.length > MAX_AUDIT_EXPORT_ROWS || lines.some((line) => line.length === 0)) return false;
  return lines.every((line) => {
    try {
      return isAllowedAuditExportEvent(JSON.parse(line));
    } catch {
      return false;
    }
  });
}

function responseLimit(requestUrl?: string, schemaPath?: string): number {
  if (schemaPath === "/internal/v1/instruments/{instrument_id}/news") return MAX_ANALYSIS_RESPONSE_BYTES;
  if (schemaPath === "/internal/v1/market") return MAX_MARKET_RESPONSE_BYTES;
  if (schemaPath === "/internal/v1/portfolios" || schemaPath?.includes("/snapshots/latest")) {
    return MAX_PORTFOLIO_RESPONSE_BYTES;
  }
  if (schemaPath && isAnalysisPath(schemaPath)) return MAX_ANALYSIS_RESPONSE_BYTES;
  if (schemaPath === "/internal/v1/workbench" || schemaPath === "/internal/v1/workbench/overview") return MAX_PAPER_RESPONSE_BYTES;
  if (schemaPath?.startsWith("/internal/v1/paper/")) return MAX_PAPER_RESPONSE_BYTES;
  if (schemaPath === "/internal/v1/risk-audit") return MAX_RISK_AUDIT_RESPONSE_BYTES;
  if (requestUrl) {
    try {
      const pathname = new URL(requestUrl).pathname;
      if (pathname === "/api/v1/market" || pathname === "/internal/v1/market") {
        return MAX_MARKET_RESPONSE_BYTES;
      }
      if (pathname === "/api/v1/portfolios" || pathname === "/internal/v1/portfolios" || pathname.includes("/snapshots/latest")) {
        return MAX_PORTFOLIO_RESPONSE_BYTES;
      }
      if (isAnalysisPath(pathname)) return MAX_ANALYSIS_RESPONSE_BYTES;
      if (["/api/v1/workbench", "/internal/v1/workbench", "/api/v1/workbench/overview", "/internal/v1/workbench/overview"].includes(pathname)) return MAX_PAPER_RESPONSE_BYTES;
      if (pathname.startsWith("/api/v1/paper/") || pathname.startsWith("/internal/v1/paper/")) return MAX_PAPER_RESPONSE_BYTES;
      if (pathname === "/api/v1/risk-audit" || pathname === "/internal/v1/risk-audit") return MAX_RISK_AUDIT_RESPONSE_BYTES;
    } catch {
      return MAX_ENGINE_RESPONSE_BYTES;
    }
  }
  return MAX_ENGINE_RESPONSE_BYTES;
}

async function boundedResponseBytes(response: Response, limit: number): Promise<Uint8Array | null> {
  if (!response.body) return null;
  const reader = response.body.getReader(); const chunks: Uint8Array[] = []; let total = 0;
  try { while (true) { const { done, value } = await reader.read(); if (done) break; total += value.byteLength; if (total > limit) { void reader.cancel().catch(() => undefined); return null; } chunks.push(value); } } catch { return null; }
  const all = new Uint8Array(total); let offset = 0; for (const chunk of chunks) { all.set(chunk, offset); offset += chunk.byteLength; } return all;
}

function internalFailure<Path extends InternalPath>(): EngineResponse<Path> { return errorResponse(500, "INTERNAL_ERROR", "The request could not be completed.") as EngineResponse<Path>; }
export function timeoutForMethod(method: string, path = ""): number {
  if (!["GET", "HEAD"].includes(method.toUpperCase())) return ENGINE_WRITE_TIMEOUT_MS;
  // Verified full research detail reads take 14–16s; preserve bounded read headroom.
  if (/^\/internal\/v1\/research-runs\/[^/?]+$/.test(path)) return 20_000;
  // Verified full workbench reads take about 15s; allow 5s transport/load
  // headroom below the page deadline. Writes and other reads are unchanged.
  return path === "/internal/v1/workbench" || path === "/internal/v1/workbench/review" ? 20_000 : ENGINE_DEFAULT_READ_TIMEOUT_MS;
}
function allowedTarget<Path extends InternalPath>(target: EngineTarget<Path>, baseUrl: string): { url: URL; pathAndQuery: string } | null {
  const dynamic = typeof target !== "string"
    ? target as { template: InternalPath; path: string; query?: string }
    : null;
  const template = dynamic?.template ?? target as InternalPath;
  const path = dynamic?.path ?? target as string;
  if (!matchesTemplate(template, path)) return null;

  const query = dynamic?.query;
  if (query !== undefined && template !== "/internal/v1/market" && template !== "/internal/v1/overview" && template !== "/internal/v1/paper/cycles" && template !== "/internal/v1/paper/orders" && template !== "/internal/v1/portfolios" && template !== "/internal/v1/instruments/{instrument_id}/research" && template !== "/internal/v1/instruments/{instrument_id}/research-admission" && template !== "/internal/v1/portfolio-decision-runs/latest" && template !== "/internal/v1/research-runs/{run_id}/sec-check" && template !== "/internal/v1/risk-audit" && template !== "/internal/v1/risk-audit/export" && template !== "/internal/v1/strategy-evolution") return null;
  const canonicalQuery = template === "/internal/v1/market"
    ? canonicalMarketQuery(query ?? "")
    : template === "/internal/v1/overview"
      ? canonicalOverviewQuery(query ?? "")
    : template === "/internal/v1/paper/cycles"
      ? canonicalPaperCycleQuery(query ?? "")
    : template === "/internal/v1/paper/orders"
      ? canonicalPaperOrderQuery(query ?? "")
    : template === "/internal/v1/portfolios"
      ? canonicalPortfolioQuery(query ?? "")
      : template === "/internal/v1/instruments/{instrument_id}/research" || template === "/internal/v1/instruments/{instrument_id}/research-admission"
        ? canonicalResearchQuery(query ?? "")
      : template === "/internal/v1/portfolio-decision-runs/latest"
        ? canonicalPortfolioDecisionQuery(query ?? "")
      : template === "/internal/v1/research-runs/{run_id}/sec-check"
        ? canonicalSecBucketQuery(query ?? "")
      : template === "/internal/v1/risk-audit"
        ? canonicalRiskAuditQuery(query ?? "", false)
      : template === "/internal/v1/risk-audit/export"
        ? canonicalRiskAuditQuery(query ?? "", true)
      : template === "/internal/v1/strategy-evolution"
        ? canonicalEvolutionQuery(query ?? "")
      : "";
  if (canonicalQuery === null) return null;

  try {
    const base = new URL(baseUrl);
    if (base.username || base.password || (process.env.NEXUS_ENV === "production" && base.protocol !== "https:")) return null;
    const pathAndQuery = canonicalQuery ? `${path}?${canonicalQuery}` : path;
    const url = new URL(pathAndQuery, base);
    if (url.origin !== base.origin || url.pathname !== path || url.hash || url.username || url.password) return null;
    if (url.search !== (canonicalQuery ? `?${canonicalQuery}` : "")) return null;
    return { url, pathAndQuery };
  } catch { return null; }
}

function matchesTemplate(template: InternalPath, path: string): boolean {
  const scenarioSelection = /^\/internal\/v1\/portfolio-scenarios\/([0-9a-f]{64})\/selection$/.exec(path);
  if (scenarioSelection) {
    return template === "/internal/v1/portfolio-scenarios/{scenario_result_hash}/selection";
  }
  const news = /^\/internal\/v1\/instruments\/([^/]+)\/news$/.exec(path);
  if (news && validateUuid(news[1])) return template === "/internal/v1/instruments/{instrument_id}/news";
  if (template === "/internal/v1/optimization-proposal-drafts") return path === template;
  if (["/health/ready", "/internal/v1/system-status", "/internal/v1/integrations", "/internal/v1/live-evaluation", "/internal/v1/market", "/internal/v1/overview", "/internal/v1/workbench", "/internal/v1/workbench/overview", "/internal/v1/workbench/review", "/internal/v1/paper/actual", "/internal/v1/paper/manual-requests", "/internal/v1/paper/economic-evidence", "/internal/v1/paper/cycles", "/internal/v1/paper/cycles/latest", "/internal/v1/paper/management/portfolio", "/internal/v1/paper/orders", "/internal/v1/paper/portfolio", "/internal/v1/portfolios", "/internal/v1/broker-sync-runs", "/internal/v1/broker-simulation", "/internal/v1/broker-simulation/intents", "/internal/v1/optimization-proposals", "/internal/v1/portfolio-scenarios/evaluate", "/internal/v1/portfolio-decision-runs", "/internal/v1/portfolio-decision-runs/latest", "/internal/v1/what-if/evaluate", "/internal/v1/research-runs", "/internal/v1/strategies", "/internal/v1/risk-audit", "/internal/v1/risk-audit/export", "/internal/v1/strategy-evolution", "/internal/v1/strategy-experiments", "/internal/v1/strategy-registry/control", "/internal/v1/strategy-registry/rollback"].includes(template)) {
    return path === template;
  }
  const integration = /^\/internal\/v1\/integrations\/([^/]+)\/(test|mode)$/.exec(path);
  if (integration && integrationProviders.includes(integration[1] as (typeof integrationProviders)[number])) {
    return template === `/internal/v1/integrations/{provider}/${integration[2]}`;
  }
  const portfolioDecision = /^\/internal\/v1\/portfolio-decision-runs\/([^/]+)$/.exec(path);
  if (portfolioDecision && validateUuid(portfolioDecision[1])) {
    return template === "/internal/v1/portfolio-decision-runs/{run_id}";
  }
  const watchlist = /^\/internal\/v1\/watchlist\/([^/]+)$/.exec(path);
  if (
    watchlist
      && validateUuid(watchlist[1])
      && template === "/internal/v1/watchlist/{instrument_id}"
  ) return true;
  const paperCancel = /^\/internal\/v1\/paper\/orders\/([^/]+)\/cancel$/.exec(path);
  if (paperCancel && validateUuid(paperCancel[1])) {
    return template === "/internal/v1/paper/orders/{order_id}/cancel";
  }
  const paperCancelResult = /^\/internal\/v1\/paper\/orders\/([^/]+)\/cancel-result$/.exec(path);
  if (paperCancelResult && validateUuid(paperCancelResult[1])) {
    return template === "/internal/v1/paper/orders/{order_id}/cancel-result";
  }
  const economicLane = /^\/internal\/v1\/paper\/economic-pairs\/([^/]+)\/lanes\/(incumbent|challenger)$/.exec(path);
  if (economicLane && validateUuid(economicLane[1])) {
    return template === "/internal/v1/paper/economic-pairs/{pair_slot_id}/lanes/{lane}";
  }
  const economicPair = /^\/internal\/v1\/paper\/economic-pairs\/([^/]+)$/.exec(path);
  if (economicPair && validateUuid(economicPair[1])) {
    return template === "/internal/v1/paper/economic-pairs/{pair_slot_id}";
  }
  const paperPlan = /^\/internal\/v1\/paper\/plans\/([^/]+)$/.exec(path);
  if (paperPlan && validateUuid(paperPlan[1])) {
    return template === "/internal/v1/paper/plans/{batch_id}";
  }
  const paperCycle = /^\/internal\/v1\/paper\/cycles\/([^/]+)$/.exec(path);
  if (paperCycle && validateUuid(paperCycle[1])) {
    return template === "/internal/v1/paper/cycles/{cycle_id}";
  }
  const paperManagementCycle = /^\/internal\/v1\/paper\/management\/cycles\/([^/]+)$/.exec(path);
  if (paperManagementCycle && validateUuid(paperManagementCycle[1])) {
    return template === "/internal/v1/paper/management/cycles/{cycle_id}";
  }
  const brokerIntent = /^\/internal\/v1\/broker-simulation\/intents\/([^/]+)\/(approve|reject)$/.exec(path);
  if (brokerIntent && validateUuid(brokerIntent[1])) {
    return template === `/internal/v1/broker-simulation/intents/{intent_id}/${brokerIntent[2]}`;
  }
  const brokerOrder = /^\/internal\/v1\/broker-simulation\/orders\/([^/]+)\/(modify|cancel)$/.exec(path);
  if (brokerOrder && validateUuid(brokerOrder[1])) {
    return template === `/internal/v1/broker-simulation/orders/{order_id}/${brokerOrder[2]}`;
  }
  const brokerReconciliation = /^\/internal\/v1\/broker-simulation\/reconciliation\/([^/]+)\/acknowledge$/.exec(path);
  if (brokerReconciliation && validateUuid(brokerReconciliation[1])) {
    return template === "/internal/v1/broker-simulation/reconciliation/{run_id}/acknowledge";
  }
  const jobRetry = /^\/internal\/v1\/jobs\/([^/]+)\/retry$/.exec(path);
  if (jobRetry && validateUuid(jobRetry[1])) {
    return template === "/internal/v1/jobs/{job_id}/retry";
  }
  const snapshot = /^\/internal\/v1\/portfolios\/([^/]+)\/snapshots\/latest$/.exec(path);
  if (snapshot && validateUuid(snapshot[1])) {
    return template === "/internal/v1/portfolios/{portfolio_id}/snapshots/latest";
  }
  const diagnostics = /^\/internal\/v1\/portfolios\/([^/]+)\/diagnostics\/latest$/.exec(path);
  if (diagnostics && validateUuid(diagnostics[1])) {
    return template === "/internal/v1/portfolios/{portfolio_id}/diagnostics/latest";
  }
  const proposal = /^\/internal\/v1\/optimization-proposals\/([^/]+)(?:\/(shadow|reject))?$/.exec(path);
  if (proposal && validateUuid(proposal[1])) {
    const expected = proposal[2]
      ? `/internal/v1/optimization-proposals/{group_id}/${proposal[2]}`
      : "/internal/v1/optimization-proposals/{group_id}";
    return template === expected;
  }
  const savedSecBucket = /^\/internal\/v1\/research-runs\/([^/]+)\/sec-check$/.exec(path);
  if (savedSecBucket && validateUuid(savedSecBucket[1])) {
    return template === "/internal/v1/research-runs/{run_id}/sec-check";
  }
  const researchRun = /^\/internal\/v1\/research-runs\/([^/]+)$/.exec(path);
  if (researchRun && validateUuid(researchRun[1])) {
    return template === "/internal/v1/research-runs/{run_id}";
  }
  const instrumentResearch = /^\/internal\/v1\/instruments\/([^/]+)\/research$/.exec(path);
  if (instrumentResearch && validateUuid(instrumentResearch[1])) {
    return template === "/internal/v1/instruments/{instrument_id}/research";
  }
  const researchAdmission = /^\/internal\/v1\/instruments\/([^/]+)\/research-admission$/.exec(path);
  if (researchAdmission && validateUuid(researchAdmission[1])) {
    return template === "/internal/v1/instruments/{instrument_id}/research-admission";
  }
  const brief = /^\/internal\/v1\/briefs\/(\d{4}-\d{2}-\d{2})$/.exec(path);
  if (brief && isIsoDate(brief[1])) {
    return template === "/internal/v1/briefs/{session_date}";
  }
  const strategyExperiment = /^\/internal\/v1\/strategy-experiments\/([^/]+)(?:\/(veto))?$/.exec(path);
  if (strategyExperiment && validateUuid(strategyExperiment[1])) {
    return template === (strategyExperiment[2]
      ? "/internal/v1/strategy-experiments/{experiment_id}/veto"
      : "/internal/v1/strategy-experiments/{experiment_id}");
  }
  const syncRun = /^\/internal\/v1\/broker-sync-runs\/([^/]+)$/.exec(path);
  return Boolean(syncRun && validateUuid(syncRun[1]) && template === "/internal/v1/broker-sync-runs/{run_id}");
}

function canonicalOverviewQuery(query: string): string | null {
  if (query.includes("?") || query.includes("#") || !hasValidPercentEscapes(query)) return null;
  const allowedKeys = new Set(["portfolio_id", "session_date"]);
  const seen = new Set<string>();
  const pairs: Array<[string, string]> = [];
  for (const [key, value] of new URLSearchParams(query)) {
    if (!allowedKeys.has(key) || seen.has(key)) return null;
    if (key === "portfolio_id" && !validateUuid(value)) return null;
    if (key === "session_date" && !isIsoDate(value)) return null;
    seen.add(key);
    pairs.push([strictPercentEncode(key), strictPercentEncode(value)]);
  }
  pairs.sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0);
  return pairs.map(([key, value]) => `${key}=${value}`).join("&");
}

function canonicalMarketQuery(query: string): string | null {
  if (query.includes("?") || query.includes("#") || !hasValidPercentEscapes(query)) return null;
  const allowedKeys = new Set(["cursor", "limit", "selected_instrument_id", "watchlist"]);
  const seen = new Set<string>();
  const pairs: Array<[string, string]> = [];
  for (const [key, value] of new URLSearchParams(query)) {
    if (!allowedKeys.has(key) || seen.has(key) || !isValidMarketQueryValue(key, value)) return null;
    seen.add(key);
    pairs.push([strictPercentEncode(key), strictPercentEncode(value)]);
  }
  pairs.sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0);
  return pairs.map(([key, value]) => `${key}=${value}`).join("&");
}

function canonicalPortfolioQuery(query: string): string | null {
  if (query.includes("?") || query.includes("#") || !hasValidPercentEscapes(query)) return null;
  const allowedKeys = new Set(["cursor", "kind", "limit"]);
  const kinds = new Set(["real_read_only", "internal_paper", "shadow"]);
  const seen = new Set<string>();
  const pairs: Array<[string, string]> = [];
  for (const [key, value] of new URLSearchParams(query)) {
    if (!allowedKeys.has(key) || seen.has(key)) return null;
    if (key === "limit" && (!/^\d+$/.test(value) || Number(value) < 1 || Number(value) > 50)) return null;
    if (key === "kind" && !kinds.has(value)) return null;
    if (key === "cursor" && (value.length < 1 || value.length > 2048)) return null;
    seen.add(key);
    pairs.push([strictPercentEncode(key), strictPercentEncode(value)]);
  }
  pairs.sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0);
  return pairs.map(([key, value]) => `${key}=${value}`).join("&");
}

function canonicalPaperOrderQuery(query: string): string | null {
  if (query.includes("?") || query.includes("#") || !hasValidPercentEscapes(query)) return null;
  const allowedKeys = new Set(["cursor", "limit", "status"]);
  const statuses = new Set(["proposed", "risk_rejected", "risk_approved", "awaiting_approval", "submitted", "partially_filled", "filled", "cancelled", "rejected", "reconciling"]);
  const seen = new Set<string>();
  const pairs: Array<[string, string]> = [];
  for (const [key, value] of new URLSearchParams(query)) {
    if (!allowedKeys.has(key) || seen.has(key)) return null;
    if (key === "limit" && (!/^\d+$/.test(value) || Number(value) < 1 || Number(value) > 50)) return null;
    if (key === "status" && !statuses.has(value)) return null;
    if (key === "cursor" && (value.length < 1 || value.length > 2048)) return null;
    seen.add(key);
    pairs.push([strictPercentEncode(key), strictPercentEncode(value)]);
  }
  pairs.sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0);
  return pairs.map(([key, value]) => `${key}=${value}`).join("&");
}

function canonicalPaperCycleQuery(query: string): string | null {
  if (query.includes("?") || query.includes("#") || !hasValidPercentEscapes(query)) return null;
  const allowedKeys = new Set(["decision_session", "limit"]);
  const seen = new Set<string>();
  const pairs: Array<[string, string]> = [];
  for (const [key, value] of new URLSearchParams(query)) {
    if (!allowedKeys.has(key) || seen.has(key)) return null;
    if (key === "limit" && (!/^\d+$/.test(value) || Number(value) < 1 || Number(value) > 20)) return null;
    if (key === "decision_session" && !isIsoDate(value)) return null;
    seen.add(key);
    pairs.push([strictPercentEncode(key), strictPercentEncode(value)]);
  }
  pairs.sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0);
  return pairs.map(([key, value]) => `${key}=${value}`).join("&");
}

export function canonicalSecBucketQuery(query: string): string | null {
  if (query.includes("?") || query.includes("#") || !hasValidPercentEscapes(query)) return null;
  const entries = [...new URLSearchParams(query).entries()];
  if (entries.length !== 1 || entries[0][0] !== "scheduled_at") return null;
  const value = entries[0][1];
  if (!isUtcIso(value) || !/:\d[05]:00(?:\.000)?Z$/.test(value)) return null;
  return `scheduled_at=${strictPercentEncode(value)}`;
}

function canonicalResearchQuery(query: string): string | null {
  if (query.includes("?") || query.includes("#") || !hasValidPercentEscapes(query)) return null;
  const entries = [...new URLSearchParams(query).entries()];
  if (entries.length !== 1 || entries[0][0] !== "as_of" || !isUtcIso(entries[0][1])) return null;
  return `as_of=${strictPercentEncode(entries[0][1])}`;
}

function canonicalPortfolioDecisionQuery(query: string): string | null {
  if (query.includes("?") || query.includes("#") || !hasValidPercentEscapes(query)) return null;
  const expected = new Set([
    "portfolio_snapshot_id",
    "diagnostic_report_id",
    "expected_scenario_result_hash",
  ]);
  const entries = [...new URLSearchParams(query).entries()];
  if (entries.length !== expected.size || new Set(entries.map(([key]) => key)).size !== expected.size) {
    return null;
  }
  for (const [key, value] of entries) {
    if (!expected.has(key)) return null;
    if (key === "expected_scenario_result_hash" ? !/^[0-9a-f]{64}$/.test(value) : !validateUuid(value)) {
      return null;
    }
  }
  entries.sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0);
  return entries.map(([key, value]) => `${strictPercentEncode(key)}=${strictPercentEncode(value)}`).join("&");
}

function canonicalRiskAuditQuery(query: string, exportRequest: boolean): string | null {
  if (query.includes("?") || query.includes("#") || !hasValidPercentEscapes(query)) return null;
  const allowedKeys = new Set(exportRequest ? ["from", "kind", "to"] : ["cursor", "from", "kind", "limit", "to"]);
  const kinds = new Set(["quality", "risk", "agent_cost", "job", "reconciliation", "audit"]);
  const seen = new Set<string>();
  const values = new Map<string, string>();
  const pairs: Array<[string, string]> = [];
  for (const [key, value] of new URLSearchParams(query)) {
    if (!allowedKeys.has(key) || seen.has(key)) return null;
    if (key === "limit" && (!/^\d+$/.test(value) || Number(value) < 1 || Number(value) > 100)) return null;
    if (key === "kind" && !kinds.has(value)) return null;
    if (key === "cursor" && (value.length < 1 || value.length > 2048)) return null;
    if ((key === "from" || key === "to") && !isUtcIso(value)) return null;
    seen.add(key);
    values.set(key, value);
    pairs.push([strictPercentEncode(key), strictPercentEncode(value)]);
  }
  if (exportRequest) {
    const from = values.get("from");
    const to = values.get("to");
    if (!from || !to) return null;
    const duration = Date.parse(to) - Date.parse(from);
    if (duration <= 0 || duration > 31 * 24 * 60 * 60 * 1000) return null;
  }
  pairs.sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0);
  return pairs.map(([key, value]) => `${key}=${value}`).join("&");
}

function canonicalEvolutionQuery(query: string): string | null {
  if (query.includes("?") || query.includes("#") || !hasValidPercentEscapes(query)) return null;
  const allowedKeys = new Set(["cursor", "limit"]);
  const seen = new Set<string>();
  const pairs: Array<[string, string]> = [];
  for (const [key, value] of new URLSearchParams(query)) {
    if (!allowedKeys.has(key) || seen.has(key)) return null;
    if (key === "limit" && (!/^\d+$/.test(value) || Number(value) < 1 || Number(value) > 100)) return null;
    if (key === "cursor" && (value.length < 1 || value.length > 2048)) return null;
    seen.add(key);
    pairs.push([strictPercentEncode(key), strictPercentEncode(value)]);
  }
  pairs.sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0);
  return pairs.map(([key, value]) => `${key}=${value}`).join("&");
}

function isValidMarketQueryValue(key: string, value: string): boolean {
  if (key === "limit") return /^\d+$/.test(value) && Number(value) >= 1 && Number(value) <= 100;
  if (key === "watchlist") return value === "true" || value === "false";
  if (key === "selected_instrument_id") return validateUuid(value);
  if (key === "cursor") return value.length >= 1 && value.length <= 2048;
  return false;
}

function hasValidPercentEscapes(value: string): boolean {
  for (let index = 0; index < value.length; index += 1) {
    if (value[index] === "%") {
      if (!/^[0-9a-fA-F]{2}$/.test(value.slice(index + 1, index + 3))) return false;
      index += 2;
    }
  }
  return true;
}

function strictPercentEncode(value: string): string {
  return encodeURIComponent(value).replace(/[!'()*]/g, (character) =>
    `%${character.charCodeAt(0).toString(16).toUpperCase()}`,
  );
}
function isIsoDate(value: string): boolean {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) return false;
  const date = new Date(`${value}T00:00:00Z`);
  return !Number.isNaN(date.valueOf()) && date.toISOString().slice(0, 10) === value;
}
function isUtcIso(value: string): boolean {
  if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z$/.test(value)) return false;
  const date = new Date(value);
  return !Number.isNaN(date.valueOf()) && date.toISOString().slice(0, 19) === value.slice(0, 19);
}
function isAnalysisPath(pathname: string): boolean {
  return pathname === "/api/v1/overview" || pathname === "/internal/v1/overview"
    || pathname.includes("/diagnostics/latest")
    || pathname.includes("/optimization-proposals")
    || pathname.includes("/optimization-proposal-drafts")
    || pathname.endsWith("/what-if/evaluate")
    || pathname.endsWith("/portfolio-scenarios/evaluate")
    || pathname.includes("/portfolio-decision-runs")
    || pathname.includes("/research-runs")
    || pathname.includes("/instruments/") && (pathname.endsWith("/research") || pathname.endsWith("/research-admission"))
    || pathname.includes("/briefs/")
    || pathname.includes("/strategy-evolution")
    || pathname.includes("/strategy-experiments")
    || pathname.includes("/strategy-registry/")
    || pathname.includes("/broker-simulation")
    || pathname.includes("/live-evaluation");
}
function engineConfig(): { baseUrl: string; keyId: string; secret: string } { const baseUrl = process.env.NEXUS_ENGINE_BASE_URL; const keyId = process.env.NEXUS_ENGINE_HMAC_CURRENT_KEY_ID ?? "current"; const secret = process.env.NEXUS_ENGINE_HMAC_CURRENT_SECRET ?? process.env.NEXUS_ENGINE_HMAC_SECRET; if (!baseUrl || !secret) throw new Error("NEXUS engine service configuration is incomplete"); return { baseUrl, keyId, secret }; }
function exactBodyBytes(body: EngineBody | undefined): Uint8Array { if (body === undefined) return new Uint8Array(); if (typeof body === "string") return new TextEncoder().encode(body); if (body instanceof Uint8Array) return body; if (body instanceof ArrayBuffer) return new Uint8Array(body); throw new TypeError("engine request bodies must have exact byte representation"); }
function allowedCallerHeaders(input?: HeadersInit): Headers {
  const source = new Headers(input);
  const headers = new Headers();
  for (const name of ["accept", "content-type", "idempotency-key", "if-match"]) {
    const value = source.get(name);
    if (value !== null) headers.set(name, value);
  }
  return headers;
}
