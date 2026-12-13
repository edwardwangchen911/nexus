import { ArrowRight, CalendarDays, SlidersHorizontal } from "lucide-react";
import { useId, useMemo, useState } from "react";

import { useSectionAnchor } from "../../lib/use-section-anchor";
import { formatDisplayTime } from "../../lib/display-format";
import { cycleDecisionPresentation, riskPresentation } from "../../lib/product-status";
import type { components } from "../../lib/generated/schema";

export type DecisionCycle = components["schemas"]["AgentPaperCycleResponse"];
type DecisionKey = "buy" | "sell" | "hold" | "watch" | "data_insufficient" | "model_failed" | "other";

const decisionOptions: Array<["" | DecisionKey, string]> = [
  ["", "全部类型"], ["buy", "买入"], ["sell", "减仓"], ["hold", "持有"], ["watch", "观察"],
  ["data_insufficient", "数据不足"], ["model_failed", "模型失败"], ["other", "其他"],
];
const statusOptions: Array<["" | DecisionCycle["status"], string]> = [
  ["", "全部状态"], ["prepared", "已准备"], ["researching", "研究中"], ["decision_recorded", "决策已记录"],
  ["risk_evaluated", "风控已评估"], ["awaiting_market", "等待行情"], ["partially_filled", "部分成交或待核对"],
  ["completed", "已完成"], ["unavailable", "数据不足"], ["failed", "模型失败"],
];

type Filters = { decisionType: "" | DecisionKey; status: "" | DecisionCycle["status"] };

export function readDecisionFilters(query: Pick<URLSearchParams, "get">) {
  const date = query.get("session") ?? "";
  const parsed = Date.parse(date);
  const session = /^\d{4}-\d{2}-\d{2}$/.test(date) && Number.isFinite(parsed)
    && new Date(parsed).toISOString().slice(0, 10) === date ? date : "";
  const decisionType = decisionOptions.find(([key]) => key === query.get("type"))?.[0] ?? "";
  const status = statusOptions.find(([key]) => key === query.get("status"))?.[0] ?? "";
  return { session, decisionType, status };
}

export function decisionQuery({ session, decisionType, status }: Filters & { session: string }): string {
  const params = new URLSearchParams();
  if (session) params.set("session", session);
  if (decisionType) params.set("type", decisionType);
  if (status) params.set("status", status);
  return params.size ? `?${params}` : "";
}

export function DecisionList({ cycles, session = "", onSessionChange = () => {}, detailQuery = "", initialFilters, fallback }: {
  cycles: DecisionCycle[];
  detailQuery?: string;
  session?: string;
  onSessionChange?: (session: string) => void;
  initialFilters?: Filters;
  fallback?: React.ReactNode;
}): React.ReactElement {
  const [filters, setFilters] = useState<Filters>(initialFilters ?? { decisionType: "", status: "" });
  const [expanded, setExpanded] = useState(false);
  const optionsId = useId();
  const { decisionType, status } = filters;
  const activeCount = Number(Boolean(decisionType)) + Number(Boolean(status));
  const query = initialFilters ? decisionQuery({ decisionType, status, session }) : detailQuery;
  useSectionAnchor(Boolean(initialFilters && !fallback), ".decision-row__open");
  function change(next: Filters, date = session) {
    setFilters(next);
    if (initialFilters) {
      const nextQuery = decisionQuery({ decisionType: next.decisionType, status: next.status, session: date });
      window.history.replaceState(window.history.state, "", `/decisions${nextQuery}`);
    }
    if (date !== session) onSessionChange(date);
  }
  const filtered = useMemo(() => cycles.filter((cycle) =>
    (!decisionType || decisionKeys(cycle).includes(decisionType))
    && (!status || cycle.status === status)), [cycles, decisionType, status]);

  return <section className="decision-records" aria-label="决策记录列表">
    <div className="decision-filters" aria-label="决策记录筛选">
      <label><span>决策日期</span><input type="date" value={session} onChange={(event) => change(filters, event.target.value)} /></label>
      <button type="button" className="button button--quiet decision-filters__toggle" aria-controls={optionsId}
        aria-expanded={expanded} onClick={() => setExpanded(!expanded)}>
        <SlidersHorizontal aria-hidden="true" size={16} />筛选（{activeCount}）
      </button>
      <div id={optionsId} className="decision-filters__options">
        <label><span>决策类型</span><select value={decisionType} onChange={(event) => change({ ...filters, decisionType: event.target.value as Filters["decisionType"] })}>{decisionOptions.map(([value, label]) => <option key={value || "all"} value={value}>{label}</option>)}</select></label>
        <label><span>最终状态</span><select value={status} onChange={(event) => change({ ...filters, status: event.target.value as Filters["status"] })}>{statusOptions.map(([value, label]) => <option key={value || "all"} value={value}>{label}</option>)}</select></label>
      </div>
    </div>
    {cycles.some((cycle) => cycle.candidates.length > 1) && <p className="decision-records__scope">筛选匹配本周期任一候选的研究观点。组合取舍、目标与执行结果请查看详情。</p>}
    <div className="decision-records__count">
      {!fallback && <span>当前筛选显示 <strong className="numeric-data">{filtered.length} / {cycles.length}</strong> 条已加载记录</span>}
      {activeCount > 0 && <button type="button" className="button button--quiet" onClick={() => change({ decisionType: "", status: "" })}>清除筛选</button>}
    </div>
    {fallback ?? (filtered.length ? <ul aria-label="决策记录">
      {filtered.map((cycle) => <DecisionRow key={cycle.cycle_id} cycle={cycle} detailQuery={query} />)}
    </ul> : <div className="decision-records__empty"><CalendarDays aria-hidden="true" size={22} /><p>当前筛选下没有已加载的决策记录。</p></div>)}
  </section>;
}

function DecisionRow({ cycle, detailQuery }: { cycle: DecisionCycle; detailQuery: string }): React.ReactElement {
  const decision = cycleDecisionPresentation(cycle);
  const risk = riskPresentation(cycle);
  const candidate = decision.candidates[0] ?? null;
  const final = finalPresentation(cycle, risk.label);
  return <li>
    <article className="decision-row" data-tone={final.tone}>
      <time className="numeric-data" dateTime={cycle.decision_time}>{formatDisplayTime(cycle.decision_time)}</time>
      <div className="decision-row__decision"><small>候选研究观点</small>
        {decision.candidates.length > 1 ? <>
          <strong>组合周期 · {decision.candidates.length} 个候选</strong>
          {decision.candidates.map((item) => <span key={item.instrumentId}>{item.symbol} · {item.label}</span>)}
        </> : <><strong>{candidate?.label ?? decision.summary.label}</strong><span>{candidate?.symbol ?? "无候选标的"}</span></>}
      </div>
      <div className="decision-row__result"><small>结果</small><strong>{final.label}</strong><code>{cycle.result_code}</code></div>
      <a id={`decision-${cycle.cycle_id}`} className="button button--quiet decision-row__open" href={`/decisions/${cycle.cycle_id}${detailQuery}`} aria-label={`查看决策 ${cycle.cycle_id.slice(0, 8)}`}>查看决策<ArrowRight aria-hidden="true" size={16} /></a>
    </article>
  </li>;
}

function decisionKeys(cycle: DecisionCycle): DecisionKey[] {
  const summary = cycleDecisionPresentation(cycle);
  if (summary.summary.key === "data_insufficient" || summary.summary.key === "model_failed") return [summary.summary.key];
  return summary.candidates.length ? summary.candidates.map((candidate) => candidate.key) : ["other"];
}

function finalPresentation(cycle: DecisionCycle, riskLabel: string): { label: string; tone: string } {
  if (cycle.status === "unavailable" && cycle.result_code === "RESEARCH_ADMISSION_UNAVAILABLE" && cycle.admission_failure) return { label: "研究准入未通过", tone: "warning" };
  if (cycle.result_code === "TARGET_ACTIVATION_BLOCKED") return { label: "提案未生效", tone: "warning" };
  if (cycle.result_code === "POLICY_UNCONFIRMED") return { label: "政策未确认", tone: "warning" };
  if (cycle.status === "unavailable" && cycle.result_code === "RESEARCH_OUTPUT_NOT_ACTIONABLE") {
    const summary = cycleDecisionPresentation(cycle).summary;
    return { label: summary.label, tone: summary.tone };
  }
  if (cycle.status === "unavailable") return { label: "数据不足", tone: "warning" };
  if (cycle.status === "failed") return { label: "模型失败", tone: "critical" };
  if (riskLabel === "风控拒绝") return { label: "风控拒绝", tone: "critical" };
  if (cycle.status === "partially_filled") return cycle.order_ids.length
    ? { label: "部分成交", tone: "warning" }
    : { label: "结果未知", tone: "critical" };
  if (cycle.status === "completed") return { label: "已完成", tone: "positive" };
  return { label: statusOptions.find(([value]) => value === cycle.status)?.[1] ?? "未知", tone: "neutral" };
}

export function isDecisionCycle(value: unknown): value is DecisionCycle {
  if (!isPlain(value) || typeof value.cycle_id !== "string" || typeof value.decision_time !== "string"
    || typeof value.decision_session !== "string" || value.execution_locked !== true
    || !["prepared", "researching", "decision_recorded", "risk_evaluated", "awaiting_market", "partially_filled", "completed", "unavailable", "failed"].includes(String(value.status))
    || typeof value.result_code !== "string" || !Array.isArray(value.candidates) || !Array.isArray(value.order_ids)
    || !value.order_ids.every((id) => typeof id === "string")) return false;
  if (!value.candidates.every((candidate) => isPlain(candidate) && typeof candidate.instrument_id === "string"
    && typeof candidate.symbol === "string" && Array.isArray(candidate.selection_reasons)
    && ["pending", "completed", "unavailable"].includes(String(candidate.research_status)))) return false;
  if (value.decision !== null && (!isPlain(value.decision) || !Array.isArray(value.decision.risk_outcomes))) return false;
  return isPlain(value.execution_market) && (value.decision_market === null || isPlain(value.decision_market));
}

function isPlain(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}
