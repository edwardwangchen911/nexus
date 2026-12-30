"use client";

import { useWorkspaceIntegrations } from "../../lib/integrations/browser";
import { WORKBENCH_OVERVIEW_TIMEOUT_MS } from "../../lib/request-timeouts";
import { astraPause, astraPauseReasons, validAstraHeartbeat } from "../../lib/astra-research-pause";
import { EconomicContextBoundary } from "../../components/paper/economic-context-boundary";

import { RefreshCw } from "lucide-react";
import { useCallback, useEffect, useRef, useState } from "react";

import { ActivityReviewSummary, reviewMessage } from "../../components/workbench/activity-review";
import { type ActivityReview, atLeastAsRecent, validReview } from "../../lib/workbench-review";
import { ActivitySummary, validActivity } from "../../components/workbench/activity-summary";
import { LongbridgeObservations } from "../../components/workbench/longbridge-observations";
import { ManualPaperStart } from "../../components/workbench/manual-paper-start";
import { previewRestriction, RecentRequests } from "../../components/workbench/research-preview";
import { CurrentCash } from "../../components/workbench/current-cash";
import { AccountSummary } from "../../components/workbench/account-summary";
import { ManagementSummaryCard } from "../../components/paper/management-summary";
import { AttentionList } from "../../components/workbench/attention-list";
import { LatestDecision } from "../../components/workbench/latest-decision";
import { LatestSavedDecision } from "../../components/workbench/latest-saved-decision";
import { ModeStrip } from "../../components/workbench/mode-strip";
import { ReadinessSummary } from "../../components/workbench/readiness-summary";
import { OrderSummary } from "../../components/workbench/order-summary";
import { DataState } from "../../components/data-state";
import type { components } from "../../lib/generated/schema";

export type WorkbenchPayload = components["schemas"]["WorkbenchEnvelope"];
export type WorkbenchPageState = "loading" | "empty" | "ready" | "partial" | "stale" | "error" | "forbidden";

// Allow the 20s workbench read to return before the page's outer deadline.
const LOAD_TIMEOUT_MS = 25_000;
const stateCopy: Record<WorkbenchPageState, { label: string; title: string; detail: string }> = {
  loading: { label: "正在加载", title: "正在读取工作台", detail: "只读取已保存事实，不会触发 Agent、模型或交易。" },
  empty: { label: "暂无工作台事实", title: "尚无决策与账户事实", detail: "先通过现有运行入口生成并保存周期；刷新本页不会启动运行。" },
  ready: { label: "工作台已更新", title: "工作台已更新", detail: "当前显示服务端返回的最新已保存事实。" },
  partial: { label: "部分事实不可用", title: "工作台事实不完整", detail: "可用事实按原样显示；缺失内容不会从其他来源推断。" },
  stale: { label: "显示上次数据", title: "无法更新工作台", detail: "保留最后一次有效事实；请核对服务状态后再刷新。" },
  error: { label: "工作台加载失败", title: "无法建立工作台视图", detail: "响应缺失或格式无效，页面没有展示推测数据。" },
  forbidden: { label: "无权访问工作台", title: "当前会话不能读取工作台", detail: "已清除先前读取的工作台事实。" },
};

export default function WorkspacePage(): React.ReactElement {
  return <EconomicContextBoundary view="workspace"><DefaultWorkspacePage /></EconomicContextBoundary>;
}

type ReadState = WorkbenchPageState | "snapshot_stale";
type ActivityCheck = "unchecked" | "checking" | "failed" | "checked" | "reviewing" | "review_failed" | ActivityReview;
type ReadKind = "overview" | "verify" | "review";
const readPaths = { overview: "/api/v1/workbench/overview", verify: "/api/v1/workbench", review: "/api/v1/workbench/review" };

function DefaultWorkspacePage(): React.ReactElement {
  const [state, setState] = useState<ReadState>("loading");
  useWorkspaceIntegrations(state !== "loading" && state !== "forbidden");
  const [payload, setPayload] = useState<WorkbenchPayload | null>(null);
  const [refreshing, setRefreshing] = useState(false);
  const [activityCheck, setActivityCheck] = useState<ActivityCheck>("unchecked");
  const lastReview = useRef<string | null>(null);
  const [cardVersion, setCardVersion] = useState<object>();
  const activeRead = useRef<{ kind: ReadKind; controller: AbortController } | null>(null);

  const clear = useCallback((nextState: "forbidden" | "empty") => {
    activeRead.current?.controller.abort();
    activeRead.current = null;
    setRefreshing(false);
    setPayload(null);
    lastReview.current = null;
    setCardVersion(undefined);
    setActivityCheck("unchecked");
    setState(nextState);
  }, []);
  const denyAccess = useCallback(() => clear("forbidden"), [clear]);

  const read = useCallback(async (kind: ReadKind): Promise<void> => {
    const overview = kind === "overview";
    const review = kind === "review";
    const previous = activeRead.current;
    if (previous && (!overview || previous.kind === "overview")) return;
    previous?.controller.abort();
    const controller = new AbortController();
    activeRead.current = { kind, controller };
    const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(overview ? WORKBENCH_OVERVIEW_TIMEOUT_MS : LOAD_TIMEOUT_MS)]);
    // Revoke the preceding check immediately, even if this refresh later fails.
    setActivityCheck(overview ? "unchecked" : review ? "reviewing" : "checking");
    if (payload?.data.activity || payload?.data.research_preview) {
      setPayload({ ...payload, data: { ...payload.data, activity: null, research_preview: null } });
    }
    if (overview) {
      if (payload) setRefreshing(true);
      else setState("loading");
    }
    try {
      const response = await fetch(readPaths[kind], {
        cache: "no-store", signal,
      });
      signal.throwIfAborted();
      if (response.status === 401 || response.status === 403) return denyAccess();
      if (response.status === 404) return clear("empty");
      if (!response.ok) {
        if (!overview) setActivityCheck(review ? "review_failed" : "failed");
        else setState(payload ? "stale" : response.status === 409 || response.status === 422 ? "partial" : "error");
        return;
      }
      const value: unknown = await response.json();
      signal.throwIfAborted();
      if (review) {
        if (response.status !== 200 || !validReview(value) || !payload
          || value.data.portfolio_id !== payload.data.account?.portfolio_id
          || !atLeastAsRecent(value.data.observed_at, lastReview.current ?? payload.meta.as_of)) {
          throw new Error("invalid workbench review");
        }
        lastReview.current = value.data.observed_at;
        setActivityCheck(value.data);
        return;
      }
      if (!isWorkbenchPayload(value) || (overview && value.data.activity != null)) throw new Error("invalid workbench response");

      const changedAccount = payload?.data.account?.portfolio_id !== value.data.account?.portfolio_id;
      if (!changedAccount && lastReview.current && !atLeastAsRecent(value.meta.as_of, lastReview.current)) {
        throw new Error("outdated workbench response");
      }
      lastReview.current = null;
      if (overview || changedAccount || payload?.data.session.decision_session !== value.data.session.decision_session
        || payload?.data.latest_cycle?.cycle_id !== value.data.latest_cycle?.cycle_id) {
        setCardVersion(value);
      }
      setPayload(value);
      setActivityCheck(overview || changedAccount ? "unchecked" : "checked");
      setState(deriveState(value.data));
    } catch {
      if (controller.signal.aborted) return;
      if (overview) setState(payload ? "stale" : "error");
      else setActivityCheck(review ? "review_failed" : "failed");
    } finally {
      if (activeRead.current?.controller === controller) {
        activeRead.current = null;
        setRefreshing(false);
      }
    }
  }, [payload, clear, denyAccess]);

  function invalidateCheck() {
    if (activeRead.current && activeRead.current.kind !== "overview") {
      activeRead.current.controller.abort();
      activeRead.current = null;
    }
    setActivityCheck("unchecked");
  }

  const initialRead = useRef(read);
  useEffect(() => {
    const timer = globalThis.setTimeout(() => void initialRead.current("overview"), 0);
    return () => {
      globalThis.clearTimeout(timer);
      activeRead.current?.controller.abort();
      activeRead.current = null;
    };
  }, []);

  return <WorkbenchPanel state={state} payload={payload} refreshing={refreshing} activityCheck={activityCheck}
    cardVersion={cardVersion} onRefresh={() => void read("overview")} onVerify={() => void read("verify")} onReview={() => void read("review")}
    onInvalidate={invalidateCheck} onForbidden={denyAccess} />;
}

// Only gate the controls. The server rechecks admission for each actual submission.
function startRestriction(data: WorkbenchPayload["data"], asOf: string): string | null {
  const activity = data.activity;
  if (!validActivity(activity) || activity.read_status !== "complete" || activity.scopes.length !== 3
    || activity.scopes.some(scope => ["ambiguous", "unavailable"].includes(scope.selection)
      || scope.occupancy === "unverified" || scope.candidates.some(item => item.read_status !== "verified"))) {
    return "活动信息不完整，暂不能开始新研究。";
  }
  if (activity.scopes.some(scope => scope.occupancy === "unresolved"
    || scope.selection === "active" || scope.selection === "historical_unresolved")) {
    return "有进行中或尚未结清的活动，请先核对原请求。";
  }
  const pause = astraPause(data.loop);
  if (pause) return pause.restriction;
  if (data.loop.status !== "online" || data.compatibility?.status === "incompatible"
    || data.compatibility?.release_status === "mismatching") {
    return "研究服务当前不可用，请核对服务状态。";
  }
  return previewRestriction(data.research_preview, asOf);
}

function ActivityCheckBar({ stage, restriction, disabled, onVerify, onReview }: {
  stage: ActivityCheck; restriction: string | null; disabled: boolean; onVerify: () => void; onReview?: () => void;
}): React.ReactElement {
  const messages = {
    unchecked: "活动与研究限制尚未核验。查看占用可选增量复核，开始新研究需完整核验。",
    reviewing: "正在增量复核活动和执行占用。",
    review_failed: "增量复核失败，当前活动和占用状态待核对。暂不能开始新研究。",
    checking: "正在核验本轮活动和研究限制。",
    failed: "本轮活动暂时无法核验，暂不能开始新研究。请稍后重新核验。",
    checked: restriction ?? "已核验本轮活动。开始研究时，服务端会再次检查准入条件。",
  };
  const busy = disabled || stage === "checking" || stage === "reviewing";
  return <div id="workbench-prepare" className="workbench-panel workbench-check">
    <div className="workbench-check__copy">
      <h2>准备研究</h2>
      <p role="status">{typeof stage === "object" ? reviewMessage(stage) : messages[stage]}</p>
    </div>
    <div className="workbench-check__actions">
      {onReview && <button type="button" className="button button--primary" onClick={onReview} disabled={busy}>增量复核活动</button>}
      <button type="button" className="button button--quiet" onClick={onVerify} disabled={busy}>
        {stage === "checked" ? "重新核验活动与研究限制" : "核验活动与研究限制"}
      </button>
    </div>
    {typeof stage === "object" && <ActivityReviewSummary result={stage} />}
  </div>;
}

export function WorkbenchPanel({
  state: readState, payload, refreshing, onRefresh, activityCheck, cardVersion, onVerify, onReview, onInvalidate, onForbidden,
}: {
  state: ReadState;
  payload: WorkbenchPayload | null;
  refreshing: boolean;
  activityCheck?: ActivityCheck;
  onVerify?: () => void;
  onReview?: () => void;
  onInvalidate?: () => void;
  onForbidden?: () => void;
  cardVersion?: object;
  onRefresh: () => void;
}): React.ReactElement {
  // An old account snapshot can arrive in a successful, current response.
  // A failed refresh of that same payload must still show the request failure.
  const state = readState === "snapshot_stale" ? "stale" : readState;
  const copy = readState === "snapshot_stale"
    ? { label: "账户快照已过期", title: "账户快照已过期", detail: "本次读取成功，账户估值仍来自上次快照。" }
    : stateCopy[state];
  const checked = activityCheck === "checked" && !refreshing;
  const restriction = checked && payload ? startRestriction(payload.data, payload.meta.as_of) : null;
  const label = refreshing ? "正在刷新" : activityCheck === "failed" || activityCheck === "review_failed" ? "概览可用，活动核验失败"
    : state === "ready" && activityCheck && !checked ? "概览已就绪" : copy.label;
  return (
    <section className="workbench-page" data-state={state} aria-label="交易工作台页面">
      <header className="workbench-page__heading">
        <div>
          <h1>交易工作台</h1>
          <p className="workbench-announcement" role="status" aria-label="工作台状态" aria-live="polite" aria-atomic="true">
            <strong>{label}</strong>
            {!refreshing && payload && (state === "stale" || state === "partial") ? <span>{copy.detail}</span> : null}
          </p>
        </div>
        <button className="button button--quiet" type="button" onClick={onRefresh} disabled={state === "loading" || refreshing} aria-label="刷新工作台">
          <RefreshCw aria-hidden="true" size={17} />{refreshing ? "正在刷新…" : "刷新"}
        </button>
      </header>

      {payload ? <>
        <ModeStrip workbench={payload.data} />
        <div className="workbench-primary-grid">
          {payload.data.latest_cycle
            ? <LatestDecision cycle={payload.data.latest_cycle} orders={payload.data.active_orders} />
            : <LatestSavedDecision readVersion={cardVersion ?? payload} currentSession={payload.data.session.decision_session} />}
          <div className="workbench-primary-grid__side">
            <AttentionList items={payload.data.attention} />
            <ManagementSummaryCard compact readVersion={cardVersion ?? payload} />
          </div>
        </div>
        <ReadinessSummary workbench={payload.data} />
        <RecentRequests rows={payload.data.recent_requests} asOf={payload.meta.as_of} />
      </> : <>
        {state === "error" || state === "partial" ? <LatestSavedDecision readVersion={state} currentSession={null} /> : null}
        <DataState state={state} title={copy.title} detail={copy.detail} announce={false} />
      </>}

      {payload && activityCheck && onVerify && <ActivityCheckBar stage={activityCheck} restriction={restriction}
        disabled={refreshing} onVerify={onVerify} onReview={onReview} />}
      {state !== "forbidden" && state !== "loading" && <ManualPaperStart key={payload?.data.account?.portfolio_id}
        preview={checked ? payload?.data.research_preview : null} asOf={payload?.meta.as_of}
        canStart={!!payload && checked && !restriction} onInvalidate={onInvalidate} onForbidden={onForbidden} />}

      {payload ? <>
        <LongbridgeObservations rows={payload.data.longbridge_observations} asOf={payload.meta.as_of} readFailed={readState === "stale"} />
        <OrderSummary orders={payload.data.active_orders} latestCycle={payload.data.latest_cycle} />
        {(!activityCheck || checked) && <ActivitySummary activity={payload.data.activity} />}
        <CurrentCash readVersion={cardVersion ?? payload} />
        <AccountSummary account={payload.data.account} />
      </> : null}
    </section>
  );
}

function deriveState(workbench: WorkbenchPayload["data"]): ReadState {
  const activity = "activity" in workbench ? workbench.activity : undefined;
  if (activity != null && (!validActivity(activity) || activity.read_status === "partial")) return "partial";
  const hasActivity = validActivity(activity) && activity.scopes.some((scope) => scope.selection !== "none" || (scope.today_registered ?? 0) > 0 || (scope.today_started ?? 0) > 0);
  if (!hasActivity && !workbench.latest_cycle && !workbench.account && workbench.active_orders.length === 0 && workbench.attention.length === 0) return "empty";
  if (workbench.account?.data_state === "STALE") return "snapshot_stale";
  if (workbench.account?.data_state === "PARTIAL") return "partial";
  return "ready";
}

function isWorkbenchPayload(value: unknown): value is WorkbenchPayload {
  if (!isPlain(value) || !isPlain(value.data) || !isPlain(value.meta)) return false;
  const data = value.data;
  const degradedReasons = [...astraPauseReasons, "READ_PROBE_DEADLINE", "READ_PROBE_PAUSE_UNCONFIRMED", "READ_PROBE_OBJECT_SATURATED", "RESEARCH_SETTLEMENT_HOLD", "SYNTHESIS_TIMEOUT_WAITING", "SYNTHESIS_TIMEOUT_SEC_ONLY"];
  const offlineReasons = ["HEARTBEAT_STALE", "HEARTBEAT_INCOMPATIBLE", "SYNTHESIS_TIMEOUT_STOPPED"];
  const loopReasons = [null, "HEARTBEAT_MISSING", "HEARTBEAT_INVALID", ...offlineReasons, ...degradedReasons];
  if (data.mode !== "internal_paper" || data.execution_locked !== true
    || !isPlain(data.loop) || !["online", "offline", "unknown", "degraded"].includes(String(data.loop.status))
    || !loopReasons.includes(data.loop.reason_code as null | string)
    || (data.loop.status === "degraded" && !degradedReasons.includes(String(data.loop.reason_code)))
    || (data.loop.status === "online" && data.loop.reason_code !== null)
    || (data.loop.status === "unknown" && !["HEARTBEAT_MISSING", "HEARTBEAT_INVALID"].includes(String(data.loop.reason_code)))
    || (data.loop.status === "offline" && !offlineReasons.includes(String(data.loop.reason_code)))
    || !validAstraHeartbeat(data.loop)
    || data.loop.stale_after_seconds !== 30
    || !isNullableString(data.loop.started_at) || !isNullableString(data.loop.last_seen_at)
    || !isPlain(data.session) || data.session.execution_locked !== true
    || !Array.isArray(data.active_orders) || !Array.isArray(data.attention)
    || typeof value.meta.as_of !== "string" || typeof value.meta.request_id !== "string"
    || typeof value.meta.schema_version !== "string") return false;
  if (!validReadiness(data.readiness) || !validCompatibility(data.compatibility)) return false;
  if (!validSession(data.session)) return false;
  if (data.latest_cycle !== null && !validCycle(data.latest_cycle)) return false;
  if (!data.active_orders.every(validOrder) || !data.attention.every(validAttention)) return false;
  return data.account === null || validAccount(data.account);
}

function validSession(value: Record<string, unknown>): boolean {
  return isNullableString(value.decision_session)
    && ["calendar_unavailable", "not_started", "ready", "in_progress", "completed", "stopped", "closed", "historical"].includes(String(value.status))
    && Number.isInteger(value.cycle_count) && Number.isInteger(value.completed_count)
    && isNullableString(value.last_completed_decision_at) && isNullableString(value.next_eligible_at)
    && (value.latest_result_code === undefined || isNullableString(value.latest_result_code));
}

function validCycle(value: unknown): boolean {
  if (!isPlain(value) || value.execution_locked !== true || typeof value.cycle_id !== "string"
    || typeof value.decision_time !== "string" || !Array.isArray(value.candidates) || !Array.isArray(value.order_ids)
    || !value.candidates.every((candidate) => isPlain(candidate) && typeof candidate.instrument_id === "string" && typeof candidate.symbol === "string")
    || !value.order_ids.every((id) => typeof id === "string")) return false;
  return value.decision === null || isPlain(value.decision);
}

function validOrder(value: unknown): boolean {
  return isPlain(value) && typeof value.order_id === "string" && typeof value.symbol === "string"
    && ["buy", "sell"].includes(String(value.side)) && typeof value.quantity === "string"
    && typeof value.filled_quantity === "string" && typeof value.remaining_quantity === "string"
    && typeof value.status === "string" && Array.isArray(value.events) && Array.isArray(value.fills);
}

function validAttention(value: unknown): boolean {
  return isPlain(value) && ["data", "model", "risk", "execution", "service"].includes(String(value.kind))
    && ["info", "warning", "critical"].includes(String(value.severity))
    && typeof value.title_code === "string" && typeof value.reason_code === "string" && typeof value.href === "string"
    && ["view_evidence", "view_decision", "verify_original_result", "wait"].includes(String(value.safe_action));
}

function validAccount(value: unknown): boolean {
  return isPlain(value) && typeof value.portfolio_id === "string" && value.currency === "USD"
    && typeof value.initial_capital === "string" && ["EMPTY", "READY", "PARTIAL", "STALE"].includes(String(value.data_state))
    && ["as_of", "nav", "available_cash", "reserved_cash", "market_value", "realized_pnl", "unrealized_pnl"]
      .every((key) => isNullableString(value[key]));
}

function isPlain(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isNullableString(value: unknown): boolean {
  return value === null || typeof value === "string";
}

function validReadiness(value: unknown): boolean {
  if (value === undefined || value === null) return true;
  return isPlain(value)
    && ["window", "data", "agent", "risk", "execution", "recovery", "completed", "unknown"].includes(String(value.stage))
    && ["none", "data_missing", "stale", "unbound", "research_not_actionable", "risk_rejected", "result_unknown", "incompatible", "unknown"].includes(String(value.blocker))
    && typeof value.reason_code === "string" && isNullableString(value.previous_cycle_id)
    && (value.previous_result_code === undefined || isNullableString(value.previous_result_code))
    && Array.isArray(value.changes) && value.changes.every((key) => ["stage", "blocker", "result", "risk", "orders"].includes(key));
}

function validCompatibility(value: unknown): boolean {
  if (value === undefined || value === null) return true;
  return isPlain(value) && ["compatible", "incompatible", "unknown"].includes(String(value.status))
    && ["matching", "mismatching", "unknown"].includes(String(value.release_status))
    && typeof value.expected_process_version === "string" && typeof value.expected_migration_head === "string"
    && isNullableRevision(value.expected_release_revision) && isNullableRevision(value.reported_release_revision)
    && isNullableString(value.reported_process_version) && isNullableString(value.reported_migration_head)
    && Array.isArray(value.database_migration_heads) && value.database_migration_heads.every((head) => typeof head === "string");
}

function isNullableRevision(value: unknown): boolean {
  return value === null || (typeof value === "string" && /^[0-9a-f]{40}$/.test(value));
}
