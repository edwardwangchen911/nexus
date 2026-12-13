"use client";

import { formatMetric, formatPercent } from "../lib/display-format";
import { statusLabel, reasonText, metricLabels } from "../lib/display-labels";
import { Calculator, TriangleAlert } from "lucide-react";
import { useMemo, useRef, useState } from "react";
import type { components } from "../lib/generated/schema";

type ProposalGroup = components["schemas"]["OptimizationProposalGroupResponse"];
type WhatIfRequest = components["schemas"]["WhatIfRequest"];
type WhatIfResponse = components["schemas"]["WhatIfResponse"];

type Props = {
  group: ProposalGroup;
  proposalId: string;
  actionsEnabled?: boolean;
  onEvaluate: (request: WhatIfRequest) => Promise<WhatIfResponse>;
};

export function WhatIfEditor({ group, proposalId, actionsEnabled = true, onEvaluate }: Props): React.ReactElement {
  const proposal = useMemo(
    () => group.proposals.find((candidate) => candidate.proposal_id === proposalId) ?? null,
    [group.proposals, proposalId],
  );
  if (!proposal) {
    return <section className="what-if-editor"><p role="alert">URL 中的方案不存在，无法开始情景试算。</p></section>;
  }
  if (proposal.positions.length > 30) {
    return <section className="what-if-editor"><p role="alert">方案仍可只读比较；情景试算最多支持 30 个标的。</p></section>;
  }

  return <WhatIfProposalEditor key={`${group.proposal_group_id}:${group.version}:${proposal.proposal_id}:${actionsEnabled}`} group={group} proposal={proposal} actionsEnabled={actionsEnabled} onEvaluate={onEvaluate} />;
}

function WhatIfProposalEditor({ group, proposal, actionsEnabled, onEvaluate }: { group: ProposalGroup; proposal: ProposalGroup["proposals"][number]; actionsEnabled: boolean; onEvaluate: Props["onEvaluate"] }): React.ReactElement {
  const [weights, setWeights] = useState<Record<string, string>>(() => Object.fromEntries(proposal.positions.map((position) => [position.instrument_id, position.target_weight])));
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [result, setResult] = useState<{ response: WhatIfResponse; positions: WhatIfRequest["positions"] } | null>(null);
  const revision = useRef(0);

  async function evaluate(): Promise<void> {
    const positions = proposal.positions.map((position) => ({
      instrument_id: position.instrument_id,
      weight: weights[position.instrument_id] ?? "",
    }));
    if (!actionsEnabled || pending) return;
    if (positions.some((position) => !isDecimalWeight(position.weight))) {
      setError("请输入 0 到 1 之间的十进制权重（最多 18 位小数）；不支持指数或 NaN。");
      setResult(null);
      return;
    }
    const submitted = revision.current;
    setPending(true); setError(null); setResult(null);
    try {
      const response = await onEvaluate({
        proposal_group_id: group.proposal_group_id,
        proposal_id: proposal.proposal_id,
        policy_version: "optimizer_v1",
        positions,
      });
      if (submitted !== revision.current) return;
      if (response.proposal_group_id !== group.proposal_group_id || response.proposal_id !== proposal.proposal_id
        || response.policy_version !== "optimizer_v1" || response.instrument_count !== positions.length) {
        setError("试算结果与当前方案不一致，已隐藏。请重新读取方案。");
        return;
      }
      setResult({ response, positions });
    } catch {
      if (submitted === revision.current) setError("未取得试算结果。输入尚未保存，请核对方案版本。");
    } finally {
      if (submitted === revision.current) setPending(false);
    }
  }

  return (
    <section className="what-if-editor" aria-labelledby="what-if-title">
      <header>
        <div>
          <p className="eyebrow">仅作情景分析</p>
          <h2 id="what-if-title">持仓权重试算</h2>
          <p>调整所选方案内的持仓权重；试算不会保存修改或生成订单。</p>
        </div>
        <span className="mode-badge">{statusLabel(proposal.variant)}</span>
      </header>
      <div className="what-if-editor__fields">
        {proposal.positions.map((position, index) => {
          const inputId = `what-if-weight-${position.instrument_id}`;
          const symbol = "display_symbol" in position && typeof position.display_symbol === "string" ? position.display_symbol : null;
          return (
            <div className="what-if-field" key={position.instrument_id}>
              <label htmlFor={inputId}>{symbol ?? `标的 ${index + 1}`} 目标权重（0–1）</label>
              {!symbol ? <small>证券名称未提供，请先核对方案中的标的。</small> : null}
              <details className="portfolio-disclosure"><summary>标的标识</summary><code>{position.instrument_id}</code></details>
              <input
                id={inputId}
                type="text"
                inputMode="decimal"
                maxLength={20}
                disabled={!actionsEnabled}
                value={weights[position.instrument_id] ?? ""}
                aria-describedby={`${inputId}-help`}
                onChange={(event) => {
                  const weight = event.target.value;
                  revision.current += 1;
                  setWeights((current) => ({ ...current, [position.instrument_id]: weight }));
                  setPending(false);
                  setError(null); setResult(null);
                }}
              />
              <small id={`${inputId}-help`}>当前 {formatPercent(position.current_weight)} · 方案 {formatPercent(position.target_weight)}。输入 0.2 表示 20%；输入值保留原精度。</small>
            </div>
          );
        })}
      </div>
      {!actionsEnabled ? <p className="inline-notice" role="status">当前数据状态不允许试算；已缓存权重仅供查看，请先重新读取方案。</p> : null}
      {error ? <p className="inline-notice inline-notice--error" role="alert"><TriangleAlert aria-hidden="true" size={17} />{error}</p> : null}
      {result ? <WhatIfResult result={result.response} positions={result.positions} proposal={proposal} /> : null}
      <button className="button button--primary" type="button" disabled={pending || !actionsEnabled} onClick={() => void evaluate()}>
        <Calculator aria-hidden="true" size={17} />{pending ? "正在评估" : "评估情景"}
      </button>
    </section>
  );
}

function WhatIfResult({ result, positions, proposal }: {
  result: WhatIfResponse;
  positions: WhatIfRequest["positions"];
  proposal: ProposalGroup["proposals"][number];
}): React.ReactElement {
  const violations = result.result.constraints.violation_count;
  const rows = [
    ...Object.entries(result.result.diagnostics).map(([name, metric]) => ({ group: "诊断", name, metric })),
    ...Object.entries(result.result.constraints).map(([name, metric]) => ({ group: "约束", name, metric })),
  ];
  return (
    <section className="what-if-result" aria-labelledby="what-if-result-title">
      <h3 id="what-if-result-title">情景试算结果</h3>
      <details className="portfolio-disclosure">
        <summary>本次试算权重（0–1）</summary>
        <ul>{positions.map((position, index) => <li key={position.instrument_id}>
          {proposal.positions[index].display_symbol || `标的 ${index + 1}`} · <span className="numeric-data">{position.weight}</span>
        </li>)}</ul>
      </details>
      <dl>
        <div><dt>标的数量</dt><dd className="numeric-data">{result.instrument_count}</dd></div>
        <div><dt>未满足约束数</dt><dd className="numeric-data">{violations.status === "known" ? formatMetric(violations.value, violations.unit) : reasonText(violations.reason)}</dd></div>
        <div><dt>策略</dt><dd>{result.policy_version}</dd></div>
      </dl>
      {/* The bounded scroll region must be keyboard-focusable on narrow screens. */}
      {/* eslint-disable-next-line jsx-a11y/no-noninteractive-tabindex */}
      <div className="table-scroll" role="region" aria-label="情景诊断与约束结果，可横向滚动" tabIndex={0}>
        <table className="what-if-result__table">
          <caption>后端返回的全部指标；未知项保留原因</caption>
          <thead><tr><th scope="col">分组</th><th scope="col">指标</th><th scope="col">结果</th></tr></thead>
          <tbody>{rows.map(({ group: metricGroup, name, metric }) => <tr key={`${metricGroup}:${name}`}><td>{metricGroup}</td><th scope="row"><span title={name}>{metricLabels[name] ?? name}</span></th><td className="numeric-data">{metric.status === "known" ? formatMetric(metric.value, metric.unit, name) : `未知 · ${reasonText(metric.reason)}`}</td></tr>)}</tbody>
        </table>
      </div>
      <p>结果仅存在于当前页面；离开页面即丢弃。</p>
    </section>
  );
}

function isDecimalWeight(value: string): boolean {
  return /^(?:0(?:\.\d{1,18})?|1(?:\.0{1,18})?)$/.test(value);
}
