import { ArrowRight, Bot, ChevronDown, ShieldCheck } from "lucide-react";

import { formatDisplayTime } from "../../lib/display-format";
import { cycleDecisionPresentation, executionPresentation, riskPresentation } from "../../lib/product-status";
import type { components } from "../../lib/generated/schema";

type Cycle = components["schemas"]["AgentPaperCycleResponse"];
type Order = components["schemas"]["PaperOrderResponse"];

export function LatestDecision({ cycle, orders }: { cycle: Cycle | null; orders: Order[] }): React.ReactElement {
  if (!cycle) {
    return <section className="workbench-panel workbench-decision workbench-panel--empty" aria-label="最新决策">
      <header><div><h2>最新决策</h2></div></header>
      <p>尚无已保存的 Agent 决策。页面刷新不会自动运行决策。</p>
    </section>;
  }
  const decision = cycleDecisionPresentation(cycle);
  const risk = riskPresentation(cycle);
  const linkedOrders = orders.filter((order) => cycle.order_ids.includes(order.order_id));
  const execution = executionPresentation(cycle, linkedOrders);
  return (
    <section className="workbench-panel workbench-decision" aria-label="最新决策">
      <header className="workbench-panel__heading">
        <div><h2>最新决策</h2></div>
        <time className="numeric-data" dateTime={cycle.decision_time}>{formatDisplayTime(cycle.decision_time)}</time>
      </header>
      <div className="workbench-decision__summary">
        <Bot aria-hidden="true" size={24} />
        <div><strong>{decision.summary.label}</strong><p>{decision.summary.detail}</p></div>
      </div>
      {decision.candidates.length > 0 ? (
        <ul className="workbench-candidates" aria-label="决策候选">
          {decision.candidates.map((candidate) => (
            <li key={candidate.instrumentId} data-tone={candidate.tone}>
              <details className="decision-disclosure workbench-candidate">
                <summary>
                  <span className="workbench-candidate__symbol numeric-data">{candidate.symbol}</span>
                  <span className="workbench-candidate__stance">{candidate.key === "buy" ? "拟增配" : candidate.key === "sell" ? "拟减配" : candidate.label}</span>
                  <ChevronDown aria-hidden="true" size={16} />
                </summary>
                <p>{candidate.detail}</p>
              </details>
            </li>
          ))}
        </ul>
      ) : null}
      <div className="workbench-decision__gates">
        <div data-tone={risk.tone}><ShieldCheck aria-hidden="true" size={18} /><span><small>风控检查</small><strong>{risk.label}</strong></span></div>
        <div data-tone={execution.tone}><ArrowRight aria-hidden="true" size={18} /><span><small>执行结果</small><strong>{execution.label}</strong></span></div>
      </div>
      <footer>
        <a className="button button--primary" href={`/decisions/${cycle.cycle_id}`}>查看完整决策<ArrowRight aria-hidden="true" size={17} /></a>
      </footer>
    </section>
  );
}
