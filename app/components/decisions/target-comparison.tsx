import { decimalDifference } from "../../lib/display-decimal";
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
  SINGLE_NAME_CAP: "将超过单只标的权重上限",
  MAX_INCREASES: "增加配置的标的数已达上限",
  CASH_FLOOR: "调整后现金比例将低于下限",
  TURNOVER_LIMIT: "将超过本轮换手上限",
};

export function instrumentLabel(detail: Detail, id: string): string {
  return detail.cycle.candidates.find((item) => item.instrument_id === id)?.symbol ?? `标的 …${id.slice(-4)}`;
}

function allocationReason(target: ProposedTarget | undefined): string {
  if (!target) return "保留原目标事实";
  if (target.reason_code === "INHERITED_TARGET") return "本轮沿用现有目标，未重新研究，不更新研究有效期";
  if (target.reason_code === "EXIT" && target.exit && /^0(?:\.0+)?$/.test(target.target_weight)) {
    return "提案拟退出，实际持仓待核对";
  }
  return Object.hasOwn(allocationReasons, target.reason_code)
    ? allocationReasons[target.reason_code]
    : "配置原因见原始记录";
}

function validRatio(value: string | undefined): value is string {
  return value !== undefined && /^(?:0(?:\.\d+)?|1(?:\.0+)?)$/.test(value);
}

function weightChange(current?: string, proposed?: string): string {
  if (!validRatio(current) || !validRatio(proposed)) return "—";
  const delta = decimalDifference(proposed, current);
  if (delta === "0") return "持平";
  const amount = formatPercent(delta, true);
  return /^\d/.test(amount) ? `+${amount}` : amount.replace(/^-/, "−");
}

export function TargetComparison({ detail }: { detail: Detail }): React.ReactElement {
  const { active_target: active, proposal } = detail;
  const compare = active && proposal && active.target_version_id === proposal.baseline_target_version_id;
  const ids = [...new Set([...(active?.targets ?? []).map((row) => row.instrument_id), ...(proposal?.targets ?? []).map((row) => row.instrument_id)])];
  return <section className="pm-panel" aria-labelledby="target-comparison-title">
    <header className="pm-panel__heading"><h2 id="target-comparison-title">当前目标与提案对照</h2><p>系统按配置规则计算目标权重，变动以百分点表示。</p></header>
    <table className="pm-table" aria-label="确定性目标对照"><thead><tr>
      <th scope="col">标的</th>
      <th scope="col">当前生效目标{active ? ` V${active.version_seq}` : ""}</th>
      <th scope="col">本轮提案</th>
      {compare ? <th scope="col">提案变动</th> : null}
      <th scope="col">配置依据</th>
    </tr></thead><tbody>
      {ids.map((id) => {
        const current = active?.targets.find((row) => row.instrument_id === id);
        const next = proposal?.targets.find((row) => row.instrument_id === id);
        return <tr key={id}>
          <th scope="row" className="numeric-data" title={id}>{instrumentLabel(detail, id)}</th>
          <td data-label={active ? `目标 V${active.version_seq} · 生效` : "尚未建立目标"} className="numeric-data">{current ? formatPercent(current.target_weight) : "未列入目标"}</td>
          <td data-label="本轮提案 · 确定性配置" className="numeric-data">{next ? formatPercent(next.target_weight) : "未提供"}</td>
          {compare ? <td data-label="提案变动" className="numeric-data">
            {!current && next?.reason_code === "INCLUDE" ? "新增" : weightChange(current?.target_weight, next?.target_weight)}
          </td> : null}
          <td data-label="配置依据">{allocationReason(next)}</td>
        </tr>;
      })}
      <tr>
        <th scope="row">现金</th>
        <td data-label="生效目标现金" className="numeric-data">{active ? formatPercent(active.cash_weight) : "尚未建立目标"}</td>
        <td data-label="提案现金" className="numeric-data">{proposal ? formatPercent(proposal.cash_weight) : "暂不可用"}</td>
        {compare ? <td data-label="提案变动" className="numeric-data">{weightChange(active?.cash_weight, proposal?.cash_weight)}</td> : null}
        <td data-label="配置依据">目标现金按配置计算，实际现金另行核对</td>
      </tr>
    </tbody></table>
    <p className="pm-footnote">{active && proposal?.baseline_target_version_id && !compare ? "本轮提案基于另一版目标，无法直接计算变动。" : ""}各列权重均以对应版本的完整目标配置为分母。此处未提供实际持仓权重和金额。</p>
  </section>;
}
