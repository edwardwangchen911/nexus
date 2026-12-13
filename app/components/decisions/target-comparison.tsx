/* eslint-disable jsx-a11y/no-redundant-roles, jsx-a11y/no-interactive-element-to-noninteractive-role -- Explicit table roles preserve semantics when rows are visually rearranged on mobile. */
import { Layers3, Wallet } from "lucide-react";
import { decimalDifference } from "../../lib/display-decimal";
import { formatPercent } from "../../lib/display-format";
import type { components } from "../../lib/generated/schema";

type Detail = components["schemas"]["AgentPaperManagementCycleResponse"];
type ProposedTarget = NonNullable<Detail["proposal"]>["targets"][number];
type Allocation = { cash_weight: string; targets: { target_weight: string }[] };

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
  if (!target) return "本轮无此项提案";
  if (target.reason_code === "INHERITED_TARGET") return "沿用原目标，本轮不更新研究有效期";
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

function completeAllocation(allocation: Allocation): boolean {
  if (!validRatio(allocation.cash_weight)) return false;
  let remaining = decimalDifference("1", allocation.cash_weight);
  for (const { target_weight: weight } of allocation.targets) {
    if (!validRatio(weight)) return false;
    remaining = decimalDifference(remaining, weight);
  }
  return remaining === "0";
}

function AllocationMix({ label, allocation }: { label: string; allocation: Allocation }): React.ReactElement {
  if (!completeAllocation(allocation)) {
    return <div className="portfolio-mix__row"><strong>{label}</strong><p>配置明细不完整</p></div>;
  }
  const cash = allocation.cash_weight;
  const securities = decimalDifference("1", cash);
  return (
    <div className="portfolio-mix__row">
      <strong>{label}</strong>
      <dl className="portfolio-mix__values">
        <div><dt>标的</dt><dd className="numeric-data">{formatPercent(securities)}</dd></div>
        <div><dt>现金</dt><dd className="numeric-data">{formatPercent(cash)}</dd></div>
      </dl>
      <div className="portfolio-mix__bar" aria-hidden="true">
        <span style={{ inlineSize: `${Number(securities) * 100}%` }} />
      </div>
    </div>
  );
}

function Weight({ value, fallback }: { value?: string; fallback: string }): React.ReactElement {
  if (validRatio(value)) return <span className="portfolio-weight numeric-data">{formatPercent(value)}</span>;
  return <span className="portfolio-weight__missing">{value === undefined ? fallback : "权重待核对"}</span>;
}

function WeightChange({ current, proposed }: { current?: string; proposed?: string }): React.ReactElement {
  if (!validRatio(current) || !validRatio(proposed)) return <span className="portfolio-weight__missing">—</span>;
  const delta = decimalDifference(proposed, current);
  if (delta === "0") return <span className="portfolio-weight__missing">持平</span>;
  const amount = formatPercent(delta, true);
  const label = /^\d/.test(amount) ? `+${amount}` : amount.replace(/^-/, "−");
  return <span className="portfolio-weight__change numeric-data">{label}</span>;
}

export function TargetComparison({ detail }: { detail: Detail }): React.ReactElement {
  const { active_target: active, proposal } = detail;
  const currentTargets = new Map(active?.targets.map((row) => [row.instrument_id, row]));
  const proposedTargets = new Map(proposal?.targets.map((row) => [row.instrument_id, row]));
  const ids = [...new Set([...currentTargets.keys(), ...proposedTargets.keys()])];
  const currentLabel = active ? `当前目标 V${active.version_seq}` : "当前目标";
  const compare = active && proposal ? active.target_version_id === proposal.baseline_target_version_id : false;

  return (
    <section className="portfolio-report__panel portfolio-allocation" aria-label="配置权重对比">
      <header className="portfolio-report__heading">
        <Layers3 aria-hidden="true" size={19} />
        <h2>配置权重对比</h2>
      </header>
      <div className="portfolio-mix" role="group" aria-label="标的与现金配置" data-paired={Boolean(active && proposal)}>
        {active ? <AllocationMix label={currentLabel} allocation={active} /> : null}
        {proposal ? <AllocationMix label="本轮提案" allocation={proposal} /> : null}
      </div>
      <table className="pm-table portfolio-weights" role="table" aria-label="确定性目标对照">
        <thead role="rowgroup"><tr role="row">
          <th scope="col" role="columnheader">标的</th>
          {active ? <th scope="col" role="columnheader" data-weight="current">{currentLabel}</th> : null}
          {proposal ? <th scope="col" role="columnheader" data-weight="proposal">本轮提案</th> : null}
          {compare ? <th scope="col" role="columnheader">提案变动</th> : null}
          {proposal ? <th scope="col" role="columnheader">配置依据</th> : null}
        </tr></thead>
        <tbody role="rowgroup">
          {ids.map((id) => {
            const current = currentTargets.get(id);
            const next = proposedTargets.get(id);
            return (
              <tr key={id} role="row">
                <th scope="row" role="rowheader" className="numeric-data" title={id}>{instrumentLabel(detail, id)}</th>
                {active ? <td role="cell" data-label={currentLabel} data-weight="current"><Weight value={current?.target_weight} fallback="未列入目标" /></td> : null}
                {proposal ? <td role="cell" data-label="本轮提案" data-weight="proposal"><Weight value={next?.target_weight} fallback="未列入提案" /></td> : null}
                {compare ? (
                  <td role="cell" data-label="提案变动">
                    {!current && next?.reason_code === "INCLUDE" ? <span className="portfolio-weight__change">新增</span>
                      : <WeightChange current={current?.target_weight} proposed={next?.target_weight} />}
                  </td>
                ) : null}
                {proposal ? <td role="cell" data-label="配置依据">{allocationReason(next)}</td> : null}
              </tr>
            );
          })}
          <tr className="portfolio-weights__cash" role="row">
            <th scope="row" role="rowheader"><Wallet aria-hidden="true" size={15} />现金</th>
            {active ? <td role="cell" data-label={currentLabel} data-weight="current"><Weight value={active.cash_weight} fallback="未知" /></td> : null}
            {proposal ? <td role="cell" data-label="本轮提案" data-weight="proposal"><Weight value={proposal.cash_weight} fallback="未知" /></td> : null}
            {compare ? <td role="cell" data-label="提案变动"><WeightChange current={active?.cash_weight} proposed={proposal?.cash_weight} /></td> : null}
            {proposal ? <td role="cell" data-label="配置依据">方案中的现金比例</td> : null}
          </tr>
        </tbody>
      </table>
      <p className="portfolio-allocation__note">
        {active && proposal?.baseline_target_version_id && !compare ? "本轮提案基于另一版目标。 " : ""}
        实际持仓和现金请查看账本。
      </p>
    </section>
  );
}
