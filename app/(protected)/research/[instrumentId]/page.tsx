"use client";

import { DailySecReviews, DurableSecDiscovery, states as discoveryStates } from "../../../components/durable-sec-discovery";

import { RefreshCw, ScanSearch } from "lucide-react";
import { useParams, useSearchParams } from "next/navigation";
import { useCallback, useEffect, useRef, useState } from "react";
import { validate as validateUuid } from "uuid";

import { DataState, dataStateLabels, type DataStateKind } from "../../../components/data-state";
import { DecisionCard } from "../../../components/decision-card";
import { ResearchDisclosureMonitoring } from "../../../components/research-disclosure-monitoring";
import { ResearchMonitoring, stateLabels } from "../../../components/research-monitoring";
import { DecisionPath } from "../../../components/decision-path";
import { ResearchInputs } from "../../../components/research-inputs";
import { formatDisplayTime } from "../../../lib/display-format";
import { Badge } from "../../../components/ui/badge";
import { Button } from "../../../components/ui/button";
import type { components } from "../../../lib/generated/schema";
import { sameUuid } from "../../../lib/optimization/uuid";

type Research = components["schemas"]["ResearchRunResponse"];
type ResearchEnvelope = components["schemas"]["ResearchRunEnvelope"];
type ResearchAdmission = components["schemas"]["ResearchAdmissionResponse"];
type ResearchAdmissionEnvelope = components["schemas"]["ResearchAdmissionEnvelope"];
type Notice = { kind: "error" | "success"; text: string } | null;

const dailyMonitoringGapReasons = {
  MONITOR_PENDING_OVERFLOW: "待复核事件超过单次冻结上限",
  MONITOR_CONTENT_MISSING: "冻结时缺少所需批次材料",
  MONITOR_CONTENT_INVALID: "冻结时批次材料未通过核验",
  MONITOR_CONTENT_CAPACITY: "批次材料超过本轮研究的输入容量",
  MONITOR_ORIGINAL_REVIEW_UNAVAILABLE: "原研究的逐事件复核证据不可用",
} satisfies Record<components["schemas"]["DailyEventGap"]["reason"], string>;

const dailySecGapReasons = {
  DURABLE_SEC_PENDING_OVERFLOW: "待复核公告超过单次冻结上限",
  DURABLE_SEC_PENDING_EVIDENCE_INVALID: "冻结时未能核验所需公告证据",
  DURABLE_SEC_PENDING_CAPACITY: "公告材料超过本轮研究的输入容量",
} satisfies Record<NonNullable<components["schemas"]["DailySecInputGap"]["reason"]>, string>;

const dailySecIssueReasons = {
  DURABLE_SEC_EVENT_CONFLICT: "公告元数据存在冲突",
  DURABLE_SEC_EVENT_EVIDENCE_UNAVAILABLE: "冻结时原件证据不可用",
} satisfies Record<components["schemas"]["DailySecInputIssue"]["reason"], string>;

type Props = {
  state: DataStateKind;
  research: Research | null;
  admission: ResearchAdmission | null;
  submitting: boolean;
  refreshing?: boolean;
  notice: Notice;
  onRefresh: () => void;
  onRun: () => void;
  replay?: boolean;
};

export default function ResearchPage(): React.ReactElement {
  const params = useParams<{ instrumentId: string }>();
  const search = useSearchParams();
  const instrumentId = params?.instrumentId ?? "";
  const asOf = search.get("as_of") ?? "";
  const runId = search.get("run_id");
  return <ResearchView key={JSON.stringify([instrumentId, asOf, runId])} instrumentId={instrumentId} asOf={asOf} runId={runId} />;
}

function ResearchView({ instrumentId, asOf, runId }: { instrumentId: string; asOf: string; runId: string | null }): React.ReactElement {
  const replay = runId !== null;
  const [state, setState] = useState<DataStateKind>(instrumentId && (replay || asOf) ? "loading" : "empty");
  const [research, setResearch] = useState<Research | null>(null);
  const [admission, setAdmission] = useState<ResearchAdmission | null>(null);
  const [submitting, setSubmitting] = useState(false);
  const [refreshing, setRefreshing] = useState(false);
  const [notice, setNotice] = useState<Notice>(null);
  const researchRef = useRef<Research | null>(null);
  const idempotencyKeys = useRef(new Map<string, string>());
  const pending = useRef<AbortController | "submit" | null>(null);

  const clearResearch = useCallback((next: "forbidden" | "error") => {
    researchRef.current = null;
    setResearch(null);
    setAdmission(null);
    setState(next);
  }, []);

  const refresh = useCallback(async () => {
    if (pending.current) return;
    if (!instrumentId || (!replay && !asOf)) { setResearch(null); setAdmission(null); setState("empty"); return; }
    if (replay && !runId) { setState("error"); return; }
    const controller = new AbortController();
    pending.current = controller;
    setRefreshing(true);
    setNotice(null);
    if (!researchRef.current) setState("loading");
    const denied = new Error("Research access denied");
    async function read(url: string) {
      // A network error on one read must not mask a permission denial on the other.
      const result = await fetch(url, { headers: { accept: "application/json" }, signal: controller.signal }).catch(() => null);
      if (result?.status === 401 || result?.status === 403) throw denied;
      return result;
    }
    try {
      const suffix = `?as_of=${encodeURIComponent(asOf)}`;
      const [response, admissionResponse] = await Promise.all([
        read(replay ? `/api/v1/research-runs/${encodeURIComponent(runId!)}` : `/api/v1/instruments/${encodeURIComponent(instrumentId)}/research${suffix}`),
        replay ? null : read(`/api/v1/instruments/${encodeURIComponent(instrumentId)}/research-admission${suffix}`),
      ]);
      if (controller.signal.aborted) return;
      if (!response || (!replay && !admissionResponse)) throw new Error("Research read failed");
      const nextAdmission = admissionResponse?.ok ? (await admissionResponse.json() as ResearchAdmissionEnvelope).data : null;
      const data = response.ok ? (await response.json() as ResearchEnvelope).data : null;
      if (controller.signal.aborted) return;
      if ((admissionResponse?.ok && !sameUuid(nextAdmission?.instrument_id, instrumentId))
        || (response.ok && (!sameUuid(data?.instrument_id, instrumentId) || (replay && !sameUuid(data?.run_id, runId))))) {
        clearResearch("error");
        return;
      }
      setAdmission(nextAdmission);
      if (response.status === 404) { researchRef.current = null; setResearch(null); setState(replay || admissionResponse?.ok ? "empty" : "error"); return; }
      if (!data) { setState(researchRef.current ? "stale" : response.status === 409 || response.status === 422 ? "partial" : "error"); return; }
      researchRef.current = data;
      setResearch(data);
      setState(classifyResearch(data));
    } catch (error) {
      if (controller.signal.aborted) return;
      if (error === denied) {
        controller.abort();
        clearResearch("forbidden");
        return;
      }
      setState(researchRef.current ? "stale" : "error");
      setNotice({ kind: "error", text: "研究读取失败；如有最后已知证据会继续保留，但不能创建策略目标。" });
    } finally {
      pending.current = null;
      setRefreshing(false);
    }
  }, [asOf, clearResearch, instrumentId, replay, runId]);

  useEffect(() => {
    const timer = globalThis.setTimeout(() => void refresh(), 0);
    return () => {
      globalThis.clearTimeout(timer);
      if (pending.current instanceof AbortController) pending.current.abort();
    };
  }, [refresh]);

  async function runFrozenResearch(): Promise<void> {
    if (replay || pending.current) return;
    const canRun = admission?.eligible === true && admission.data_snapshot_id !== null
      && (state === "empty" || state === "ready" && research?.status === "completed");
    if (!canRun) return;
    const body = JSON.stringify({ instrument_id: admission.instrument_id, data_snapshot_id: admission.data_snapshot_id, decision_time: admission.decision_time });
    const key = idempotencyKeys.current.get(body) ?? `research-${globalThis.crypto?.randomUUID?.() ?? Date.now().toString(36)}`;
    idempotencyKeys.current.set(body, key);
    pending.current = "submit";
    setSubmitting(true);
    setNotice(null);
    try {
      const response = await fetch("/api/v1/research-runs", { method: "POST", headers: { "content-type": "application/json", "idempotency-key": key }, body });
      if (response.status === 401 || response.status === 403) { clearResearch("forbidden"); return; }
      if (response.status === 409 || response.status === 429) {
        const code = (await response.json() as { error?: { code?: string } }).error?.code;
        if (code === "BUDGET_EXHAUSTED" || code === "DATA_PARTIAL") {
          setNotice({ kind: "error", text: "研究未创建：预算或时点证据不满足要求。" });
          return;
        }
      }
      if (response.status !== 202) throw new Error("Missing research receipt");
      const { data } = await response.json() as ResearchEnvelope;
      if (!validateUuid(data.run_id) || !sameUuid(data.instrument_id, admission.instrument_id)
        || !sameUuid(data.data_snapshot_id, admission.data_snapshot_id)
        || Date.parse(data.decision_time) !== Date.parse(admission.decision_time)) {
        throw new Error("Mismatched research receipt");
      }
      idempotencyKeys.current.delete(body);
      researchRef.current = data;
      setResearch(data);
      setState(classifyResearch(data));
      setNotice({ kind: "success", text: "冻结研究已登记；页面只展示可追溯的研究状态，不触发交易。" });
    } catch {
      setNotice({ kind: "error", text: "研究结果尚未确定。请先重新读取。在本页再次提交相同的冻结研究时会复用同一幂等键。" });
    } finally { pending.current = null; setSubmitting(false); }
  }

  return <ResearchPanel state={state} research={research} admission={admission} refreshing={refreshing} submitting={submitting} notice={notice} replay={replay} onRefresh={() => void refresh()} onRun={() => void runFrozenResearch()} />;
}

export function ResearchPanel({ state, research, admission, refreshing = false, submitting, notice, onRefresh, onRun, replay = false }: Props): React.ReactElement {
  const marketStateRef = useRef<HTMLElement>(null);
  const trace = research?.stage_trace;
  const marketRoles = trace?.status === "verified"
    ? trace.stages.filter((stage) => stage.stage === "research" && stage.status !== "unavailable")
      .flatMap((stage) => stage.roles.filter((role) => role.role === "market_state"))
    : [];
  const auditVotes = research?.role_votes.filter((vote) => vote.role === "evidence_audit") ?? [];
  function showMarketState(): void {
    const section = marketStateRef.current;
    const details = section?.closest("details");
    if (!section || !details) return;
    details.open = true;
    section.focus({ preventScroll: true });
    section.scrollIntoView?.({ block: "center" });
  }

  const hasData = research !== null && ["ready", "partial", "stale"].includes(state);
  const inputs = state !== "forbidden" && state !== "loading" ? (replay ? research?.inputs : admission?.inputs) : null;
  const inputsAsOf = replay ? research?.decision_time : admission?.decision_time;
  const differentInputSnapshot = !replay && hasData && inputs && admission?.data_snapshot_id
    && admission.data_snapshot_id.toLowerCase() !== research.data_snapshot_id.toLowerCase();
  const hasFundObservations = (inputs?.issuer_fund_observations ?? []).length > 0;
  const hasNavHistory = (inputs?.issuer_nav_histories ?? []).length > 0;
  const issuerKinds = [hasFundObservations, hasNavHistory, (inputs?.issuer_distributions ?? []).length > 0].filter(Boolean).length;
  const hasIssuerInputs = issuerKinds > 0;
  const hasActionInputs = (inputs?.corporate_action_observations ?? []).length > 0;
  const hasCompanyInputs = (inputs?.company_profiles ?? []).length > 0;
  const hasMacroInputs = (inputs?.macro_observations ?? []).length > 0;
  const hasTrendInputs = (inputs?.current_price_trends ?? []).length > 0;
  const hasProviderInputs = hasCompanyInputs || hasMacroInputs || hasTrendInputs;
  const hasObservationInputs = hasIssuerInputs || hasActionInputs || hasProviderInputs;
  const issuerInputsLabel = inputs && (inputs.filings.length > 0 || issuerKinds > 1)
    ? "研究资料" : hasNavHistory ? "发行商净值历史资料" : hasFundObservations ? "发行商分类与持仓资料" : "发行商现金分红资料";
  const observationInputsLabel = hasProviderInputs ? "研究资料" : hasActionInputs
    ? (hasIssuerInputs || (inputs?.filings.length ?? 0) > 0 ? "研究资料" : "公司行动资料") : issuerInputsLabel;
  const canRun = !replay && admission?.eligible === true && admission.data_snapshot_id !== null
    && (state === "empty" || state === "ready" && research?.status === "completed");
  return (
    <section className="page-stack research-page" aria-label="个股研究证据页" data-state={state}>
      <header className="page-heading">
        <div><p className="eyebrow">时点冻结研究</p><h1>个股研究证据页</h1><p>把委员会结论拆成论点、反证、失效条件和不可变证据；没有分数，也不提供交易动作。</p></div>
        <div className="page-actions">
          <Badge data-state={state}>{inputs && state === "empty" ? (hasObservationInputs ? "资料已冻结 · 研究待生成" : "财报已冻结 · 研究待生成") : dataStateLabels[state]}</Badge>
          <Button variant="outline" onClick={onRefresh} disabled={state === "loading" || refreshing || submitting}><RefreshCw aria-hidden="true" size={16} />重新读取</Button>
          {canRun ? <Button onClick={onRun} disabled={submitting || refreshing} aria-busy={submitting}><ScanSearch aria-hidden="true" size={16} />{submitting ? "正在登记研究" : state === "empty" ? "运行冻结研究" : "重新运行冻结研究"}</Button> : null}
        </div>
      </header>
      {hasData && research ? <nav className="research-coverage" aria-label="本版本监控状态">
        <strong>监控状态</strong>
        {research.durable_disclosure ? <a href="#research-standing-sec">
          长期 SEC 发现 · {discoveryStates[research.durable_disclosure.state]} ↓
        </a> : null}
        {([["price", "价格", research.monitoring, research.monitoring_applicability?.price],
          ["sec", "本轮 SEC 计划", research.disclosure_monitoring, research.monitoring_applicability?.disclosure]] as const)
          .map(([key, label, view, applicability]) => <a key={key} href={`#research-${key}-evidence`}>
            {label} · {view ? stateLabels[view.state] : applicability === "not_applicable" ? "未启用" : "待核验"} ↓
          </a>)}
      </nav> : null}
      <DecisionPath current="research" />
      {replay ? <p className="research-page__gate" role="note">正在回放指定的历史研究；重新读取不改选其他运行，也不创建新研究。</p> : null}
      {notice ? <p className="inline-notice" data-kind={notice.kind} role="status" aria-live="polite">{notice.text}</p> : null}
      {admission?.eligible === false ? <p className="research-page__gate" role="note">{researchAdmissionReason(admission.reason)}</p> : null}
      {inputs && inputsAsOf ? <ResearchInputs inputs={inputs} asOf={inputsAsOf} /> : null}
      {differentInputSnapshot ? <p className="research-page__gate" role="note">当前资料与下方研究使用不同冻结快照，不能把当前资料视为下方研究已经采用的完整输入；请分别核对两处截止时间与证据版本。</p> : null}
      {!hasData ? (inputs && state === "empty"
        ? <p className="research-page__gate" role="note">{hasObservationInputs ? `${observationInputsLabel}${hasActionInputs || hasProviderInputs ? "已冻结" : "已就绪"}，AI 研究尚未生成。可先核验数值、日期与来源；不代表具备历史回测或执行资格。` : admission?.inputs?.filings.some((filing) => ["6-K", "497K"].includes(filing.form)) ? "披露资料已就绪，AI 研究尚未生成。可先核验正文、时间与来源；文本不等于财务指标。" : "财报资料已就绪，AI 研究尚未生成。可先核验数值、期间与来源；模型配置可稍后补充。"}</p>
        : <DataState state={state} title={researchStateTitle(state)} detail={researchStateDetail(state)} />) : <>
        {state !== "ready" ? <p className="research-page__gate" role="note">当前数据为 {dataStateLabels[state]}；保留最后证据供核验，但禁止创建或重跑研究。</p> : null}
        <DecisionCard research={research} marketStateRef={marketStateRef} />
        {research.daily_monitoring_gap ? <p className="research-page__gate" role="note">
          本轮日研有 {research.daily_monitoring_gap.pending_count} 项监控触发未纳入复核。
          {dailyMonitoringGapReasons[research.daily_monitoring_gap.reason]}。
          冻结时点 <time dateTime={research.daily_monitoring_gap.observed_at}>
            {formatDisplayTime(research.daily_monitoring_gap.observed_at)}
          </time>
        </p> : null}
        {research.daily_monitoring_partition ? <div className="research-page__gate" role="note">
          <p>本轮纳入 {research.daily_monitoring_partition.included_trigger_ids.length} 项监控触发，已处理 {research.daily_monitoring_partition.consumed_trigger_ids.length} 项。</p>
          <p>冻结时点 <time dateTime={research.daily_monitoring_partition.observed_at}>
            {formatDisplayTime(research.daily_monitoring_partition.observed_at)}
          </time></p>
          <ul>{research.daily_monitoring_partition.deferred.map(batch => <li key={batch.batch_id}>
            {batch.trigger_ids.length} 项原触发待复核 · {dailyMonitoringGapReasons[batch.reason]}
          </li>)}</ul>
        </div> : null}
        {research.daily_sec_input_gap ? <div className="research-page__gate" role="note">
          <p>本轮日研有 {research.daily_sec_input_gap.pending_count} 项 SEC 公告未纳入复核。
            {research.daily_sec_input_gap.reason ? `${dailySecGapReasons[research.daily_sec_input_gap.reason]}。` : null}
            冻结时点 <time dateTime={research.daily_sec_input_gap.observed_at}>
              {formatDisplayTime(research.daily_sec_input_gap.observed_at)}
            </time>
          </p>
          {research.daily_sec_input_gap.issues.length > 0 ? <ul>
            {research.daily_sec_input_gap.issues.map(issue => <li key={issue.event_key}>
              {issue.event_key.split(":").at(-1)} · {dailySecIssueReasons[issue.reason]}
            </li>)}
          </ul> : null}
        </div> : null}
        {research.daily_sec_reviews?.length ? <DailySecReviews reviews={research.daily_sec_reviews} /> : null}
        {research.daily_sec_reviews === null && research.intent?.durable_sec_pending_proposal ?
          <p className="research-page__gate" role="note">本次日研逐事件依据待核验。</p> : null}
        {research.durable_disclosure ? <DurableSecDiscovery discovery={research.durable_disclosure} runId={research.run_id}
          dailyProposal={research.daily_sec_reviews === undefined ? research.intent?.durable_sec_pending_proposal : undefined} /> : null}
        {([["价格监控", research.monitoring, research.monitoring_applicability?.price],
          ["SEC 公告监控", research.disclosure_monitoring, research.monitoring_applicability?.disclosure]] as const).map(([label, view, applicability]) =>
          view ? null : <p key={label} tabIndex={-1} id={label === "价格监控" ? "research-price-evidence" : "research-sec-evidence"} className="research-page__gate">{label} · {applicability === "not_applicable"
            ? "此研究版本未启用这项监控。"
            : applicability === "applicable" ? "此版本支持监控，但计划记录暂不可核验。"
            : "缺少可核验的版本信息，监控适用性未知。"}</p>)}
        {research.disclosure_monitoring ? <div id="research-sec-evidence" tabIndex={-1}><ResearchDisclosureMonitoring monitoring={research.disclosure_monitoring} instrumentId={research.instrument_id} /></div> : null}
        {research.monitoring ? <div id="research-price-evidence" tabIndex={-1}><ResearchMonitoring windows={research.price_check_windows}
          monitoring={research.monitoring} instrumentId={research.instrument_id}
          marketReview={marketRoles.length === 1 && marketRoles[0].claims.length > 0 ? {
            open: showMarketState, auditVote: auditVotes.length === 1 ? auditVotes[0].vote : undefined,
          } : undefined} /></div> : null}
      </>}
    </section>
  );
}

function researchAdmissionReason(reason: ResearchAdmission["reason"]): string {
  if (reason === "instrument_not_found") return "研究准入失败：该标的不存在于服务端权威目录。";
  if (reason === "decision_time_in_future") return "研究准入失败：决策时点仍在未来。";
  if (reason === "data_snapshot_unavailable") return "研究准入失败：该时点没有可冻结的数据快照。";
  if (reason === "prompt_authority_unavailable") return "研究准入失败：委员会提示词版本尚未登记。";
  if (reason === "model_pricing_unavailable") return "研究准入失败：模型定价凭据已缺失或过期。";
  return "研究准入失败：服务端没有提供完整权威依据。";
}

function classifyResearch(research: Research): DataStateKind {
  return research.status === "completed" && research.intent !== null && research.quality_status === "complete" ? "ready" : "partial";
}

function researchStateTitle(state: DataStateKind): string {
  if (state === "empty") return "没有该时点的研究记录";
  if (state === "forbidden") return "无权读取研究记录";
  if (state === "loading") return "正在装订证据卷宗";
  return "研究记录暂时不可用";
}

function researchStateDetail(state: DataStateKind): string {
  return state === "empty" ? "请从市场或每日简报进入，并保留链接中的时点或研究运行编号。" : "系统不会从浏览器状态补造证据、结论或交易动作。";
}
