import { formatDisplayTime } from "../../lib/display-format";
import type { ActivityReview } from "../../lib/workbench-review";
import { modeLabels } from "./research-preview";

type Scope = ActivityReview["scopes"][number];

const selectionLabels = {
  active: "活动中", historical_unresolved: "历史未决", today: "今日登记", historical: "历史记录",
  none: "未选中记录", ambiguous: "多个对象待核对", unavailable: "状态不可用",
} satisfies Record<Scope["selection"], string>;
const occupancyLabels = {
  unresolved: "占用未解除", released: "已解除执行占用", not_indicated: "未指示占用", unverified: "占用待核验",
} satisfies Record<Scope["occupancy"], string>;

function priority(scope: Scope): number {
  if (scope.occupancy === "unresolved" || scope.selection === "historical_unresolved") return 0;
  if (scope.selection === "active" || scope.occupancy === "unverified"
    || scope.selection === "ambiguous" || scope.selection === "unavailable") return 1;
  return 2;
}

export function reviewMessage(result: ActivityReview): string {
  if (result.mode === "full_required") return "需完整核验。没有可沿用的历史原件核验记录，请选择“核验活动与研究限制”。";
  if (result.scopes.some(scope => priority(scope) === 0)) return "存在未决活动或占用，请核对原请求。";
  if (result.scopes.some(scope => priority(scope) === 1)) return "存在进行中或状态待核对的活动，请先核对原请求。";
  return "本次仅复核活动。准备新研究前，请选择“核验活动与研究限制”。";
}

export function ActivityReviewSummary({ result }: { result: ActivityReview }) {
  const ordered = [...result.scopes].sort((a, b) => priority(a) - priority(b));
  return <section className="workbench-review" aria-label="增量复核结果">
    {result.mode === "incremental" && <ul>
      {ordered.map(scope => <li key={scope.mode} data-alert={priority(scope) < 2}>
        <strong>{modeLabels[scope.mode]}</strong>
        <span>{selectionLabels[scope.selection]} · {occupancyLabels[scope.occupancy]}</span>
      </li>)}
    </ul>}
    <dl>
      <div><dt>本次观察</dt><dd><time dateTime={result.observed_at}>{formatDisplayTime(result.observed_at)}</time></dd></div>
      <div><dt>沿用的历史原件完整核验</dt><dd>{result.originals_verified_at
        ? <time dateTime={result.originals_verified_at}>{formatDisplayTime(result.originals_verified_at)}</time> : "无可用记录"}</dd></div>
    </dl>
    <p>本次未重新读取全部历史原件，无法确认当前正文，不能据此启动新研究。</p>
  </section>;
}
