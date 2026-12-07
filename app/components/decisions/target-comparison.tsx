/* eslint-disable jsx-a11y/no-redundant-roles, jsx-a11y/no-interactive-element-to-noninteractive-role -- At the mobile breakpoint these rows and cells use block and flex layout. Explicit table roles preserve their semantics. */
import { formatPercent } from "../../lib/display-format";
import type { components } from "../../lib/generated/schema";

type Detail = components["schemas"]["AgentPaperManagementCycleResponse"];
type ProposedTarget = NonNullable<Detail["proposal"]>["targets"][number];

const allocationReasons: Readonly<Record<string, string>> = {
  INCLUDE: "提案新增配置",
  INCREASE: "提案提高权重",
  REDUCE: "提案降低权重",
  MAINTAIN: "提案维持原权重",
  DEFER: "暂缓调整",
  DEPENDENCY_NOT_APPLIED: "依赖的调整未纳入提案",
  ATOMIC_STEP_REQUIRED: "未达到最小调整幅度",
  SINGLE_NAME_CAP: "单只标的权重将超过上限",
  MAX_INCREASES: "本轮增加配置的标的数已达上限",
  CASH_FLOOR: "调整后现金比例将低于下限",
  TURNOVER_LIMIT: "本轮调整幅度将超过换手上限",
};

export function instrumentLabel(detail: Detail, id: string): string {
  return detail.cycle.candidates.find((item) => item.instrument_id === id)?.symbol ?? `标的 …${id.slice(-4)}`;
}

function allocationReason(target: ProposedTarget | undefined): string {
  if (!target) return "本轮无此项提案";
  if (target.reason_code === "INHERITED_TARGET") return "沿用原目标，本轮不更新研究有效期";
  if (target.exit) return "提案拟退出";
  return allocationReasons[target.reason_code] ?? "配置原因见原始记录";
}

function Weight({ value, fallback }: { value: string | undefined; fallback: string }): React.ReactElement {
  const label = value === undefined ? fallback : formatPercent(value);
  const ratio = value === undefined ? NaN : Number(value);
  return (
    <div className="portfolio-weight">
      <span className="numeric-data">{label}</span>
      {Number.isFinite(ratio) && ratio >= 0 && ratio <= 1 && label.endsWith("%") ? (
        <span aria-hidden="true" className="portfolio-weight__track">
          <span style={{ inlineSize: `${ratio * 100}%` }} />
        </span>
      ) : null}
    </div>
  );
}

export function TargetComparison({ detail }: { detail: Detail }): React.ReactElement {
  const { active_target: active, proposal } = detail;
  const currentTargets = new Map(active?.targets.map((row) => [row.instrument_id, row]));
  const proposedTargets = new Map(proposal?.targets.map((row) => [row.instrument_id, row]));
  const ids = [...new Set([...currentTargets.keys(), ...proposedTargets.keys()])];
  const currentLabel = active ? `当前目标 V${active.version_seq}` : "当前目标";
  const proposalLabel = "本轮提案";
  const currentFallback = active ? "未列入目标" : "目标未建立";
  const proposalFallback = proposal ? "未列入提案" : "提案未形成";

  return (
    <section className="pm-panel" aria-label="配置权重对比">
      <header className="pm-panel__heading"><h2>配置权重对比</h2></header>
      <table className="pm-table portfolio-weights" role="table" aria-label="确定性目标对照">
        <thead role="rowgroup"><tr role="row">
          <th scope="col" role="columnheader">标的</th>
          <th scope="col" role="columnheader">{currentLabel}</th>
          <th scope="col" role="columnheader">{proposalLabel}</th>
          <th scope="col" role="columnheader">为什么这样配置</th>
        </tr></thead>
        <tbody role="rowgroup">
          {ids.map((id) => {
            const current = currentTargets.get(id);
            const next = proposedTargets.get(id);
            return (
              <tr key={id} role="row">
                <th scope="row" role="rowheader" className="numeric-data" title={id}>{instrumentLabel(detail, id)}</th>
                <td role="cell" data-label={currentLabel}><Weight value={current?.target_weight} fallback={currentFallback} /></td>
                <td role="cell" data-label={proposalLabel}><Weight value={next?.target_weight} fallback={proposalFallback} /></td>
                <td role="cell" data-label="依据">{allocationReason(next)}</td>
              </tr>
            );
          })}
          <tr role="row">
            <th scope="row" role="rowheader">现金</th>
            <td role="cell" data-label={currentLabel}><Weight value={active?.cash_weight} fallback={currentFallback} /></td>
            <td role="cell" data-label={proposalLabel}><Weight value={proposal?.cash_weight} fallback={proposalFallback} /></td>
            <td role="cell" data-label="依据">目标中预留的现金比例</td>
          </tr>
        </tbody>
      </table>
      <p className="pm-footnote">每个方案的标的与现金权重合计为 100%。实际持仓和现金请查看账本或调整计划。</p>
    </section>
  );
}
