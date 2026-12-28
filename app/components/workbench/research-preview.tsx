import { decimalDifference } from "../../lib/display-decimal";
import { formatDisplayTime } from "../../lib/display-format";
import type { components } from "../../lib/generated/schema";
import type { ManualMode } from "../../lib/paper/manual-receipt";

export type Preview = components["schemas"]["ResearchBudgetPreview"];
type SavedRequest = components["schemas"]["SavedRequestSummary"];
export const modeLabels = {
  research_only: "仅研究", research_and_monitor: "研究并持续监控", research_and_paper: "研究并内部模拟",
} satisfies Record<ManualMode, string>;
const effects = {
  research_only: "仅生成研究记录，不启动持续监控，不生成目标或订单。",
  research_and_monitor: "通过审计的条件可进入持续监控。命中时只复核受影响标的，后续增量另计，不生成目标或订单。",
  research_and_paper: "仅在美股常规交易时段受理，休市时不会排队到下次开盘。包括组合汇总，通过数据与风控检查后可能生成内部模拟计划和订单。",
};
const statuses = {
  queued: "已登记", preparing: "准备中", active: "处理中", completed: "处理完成",
  unavailable: "条件未满足", unknown: "结果待核对",
} satisfies Record<SavedRequest["status"], string>;

export function RecentRequests({ rows, asOf }: { rows?: SavedRequest[] | null; asOf: string }) {
  const records = Array.isArray(rows) && rows.length <= 6 && rows.every(r => r
    && typeof r.request_id === "string" && typeof r.requested_at === "string"
    && Object.hasOwn(modeLabels, r.mode) && Object.hasOwn(statuses, r.status)
    && (r.cycle_id === null || typeof r.cycle_id === "string")) ? rows : null;
  return <details className="workbench-panel workbench-history">
    <summary>查看历史活动<span>手动请求 · 读取于 {formatDisplayTime(asOf)}</span></summary>
    <p>最多展示最近六条登记及其最后保存状态。处理完成不代表费用已结清，未知费用仍保留预留。执行占用以主动核验为准。</p>
    {!records ? <p>暂时无法读取手动请求摘要。</p> : !records.length ? <p>尚无手动请求记录。</p> :
      <ol>{records.map(row => <li key={row.request_id}>
        <time dateTime={row.requested_at}>{formatDisplayTime(row.requested_at)}</time>
        <strong>{modeLabels[row.mode]}</strong><span>{statuses[row.status]}</span>
        {row.cycle_id && <a href={`/decisions/${encodeURIComponent(row.cycle_id)}`}>查看原周期</a>}
      </li>)}</ol>}
    {/* eslint-disable-next-line @next/next/no-html-link-for-pages */}
    <a className="portfolio-report__link" href="/decisions">按交易日查看全部决策</a>
  </details>;
}

function amount(value: unknown): value is string {
  return typeof value === "string" && /^(0|[1-9]\d*)(\.\d+)?$/.test(value) && value.length <= 40;
}

function positiveAmount(value: unknown): value is string {
  return amount(value) && /[1-9]/.test(value);
}

// Astra can use either transport. Only the legacy Terra preview can identify
// a subscription without an explicit billing mode.
export function isSubscriptionPreview(preview?: Preview | null): boolean {
  if (!preview || preview.research_max_usd !== "0" || preview.with_synthesis_max_usd !== "0") return false;
  if (preview.model === "gpt-5.6-terra") {
    return preview.billing_mode == null || preview.billing_mode === "codex_sdk";
  }
  return preview.model === "gpt-6.3-astra" && preview.billing_mode === "codex_sdk"
    && positiveAmount(preview.daily_limit_usd) && decimalDifference(preview.daily_limit_usd, "43") === "0";
}

function hasApiPricing(preview: Preview): boolean {
  return (preview.billing_mode == null || preview.billing_mode === "responses")
    && preview.model !== "gpt-5.6-terra"
    && positiveAmount(preview.research_max_usd) && positiveAmount(preview.with_synthesis_max_usd)
    && !decimalDifference(preview.with_synthesis_max_usd, preview.research_max_usd).startsWith("-");
}

// The API can establish a ceiling without being able to reconcile today's usage.
// Only explicit null represents an unknown balance, never a missing or malformed field.
export function previewRestriction(preview?: Preview | null, asOf?: string): string | null {
  // A null preview does not establish anything about the scheduled research path.
  if (preview === null) return "已核验活动。当前没有可用的手动研究预算预览，手动提交已禁用。定时研究由宿主单独核验。";
  if (preview === undefined) return "手动研究预算预览字段缺失，手动提交已禁用。";
  if (!Array.isArray(preview.symbols) || !preview.symbols.length
    || (preview.symbols.length > 5 && preview.billing_mode !== "responses")
    || !preview.symbols.every(s => typeof s === "string" && s.trim())
    || new Set(preview.symbols.map(s => s.trim().toUpperCase())).size !== preview.symbols.length
    || typeof preview.model !== "string" || !preview.model.trim() || preview.model.length > 80
    || !positiveAmount(preview.daily_limit_usd)
    || (!isSubscriptionPreview(preview) && !hasApiPricing(preview))
    || (preview.ledger_remaining_usd !== null && (!amount(preview.ledger_remaining_usd)
      || decimalDifference(preview.daily_limit_usd, preview.ledger_remaining_usd).startsWith("-")))
    || typeof asOf !== "string" || !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|\+00:00)$/.test(asOf)
    || !Number.isFinite(Date.parse(asOf)) || new Date(asOf).toISOString().slice(0, 19) !== asOf.slice(0, 19)
    || preview.budget_day !== asOf.slice(0, 10)) {
    return "手动研究预算预览格式无效，手动提交已禁用。";
  }
  return preview.budget_day === new Date().toISOString().slice(0, 10)
    ? null : "预算已跨 UTC 账日，尚未提交。请重新核验活动与研究限制。";
}

export function ResearchPreview({ preview, mode, asOf }: {
  preview?: Preview | null; mode: ManualMode; asOf?: string;
}) {
  const restriction = previewRestriction(preview, asOf);
  const paper = mode === "research_and_paper";
  return <>
    <p>{effects[mode]}</p>
    {preview && !restriction ? <dl className="research-estimate">
      <div><dt>已批准标的</dt><dd>{preview.symbols.join(" · ")}</dd></div>
      <div><dt>模型</dt><dd>{preview.model}</dd></div>
      <div><dt>本轮最高预留</dt><dd>USD {paper ? preview.with_synthesis_max_usd : preview.research_max_usd}</dd></div>
      <div><dt>每日上限</dt><dd>USD {preview.daily_limit_usd}</dd></div>
      <div><dt>账面剩余</dt><dd>{amount(preview.ledger_remaining_usd) ? `USD ${preview.ledger_remaining_usd}` : "待核对"}</dd></div>
      <div><dt>UTC 账日</dt><dd>{preview.budget_day}</dd></div>
    </dl> : <p className="research-estimate__notice">{restriction}</p>}
    {preview && !restriction && (isSubscriptionPreview(preview)
      ? <p>使用 Codex SDK 套餐额度，可能消耗已有积分。上方金额仅反映项目的美元预算。此处未核对套餐剩余额度，发送前由服务端核验。实盘保持锁定。</p>
      : <p>使用 API，可能产生模型费用。预留按上限计算，账面剩余未扣未来任务保护额度。服务端提交时重新核验，实盘保持锁定。</p>)}
    {asOf ? <small>核验快照 · {formatDisplayTime(asOf)}</small> : null}
  </>;
}
