import { ArrowRight, Bot, ChevronDown, ShieldCheck } from "lucide-react";

import { formatDisplayTime } from "../../lib/display-format";
import { cycleDecisionPresentation, executionPresentation, riskPresentation } from "../../lib/product-status";
import type { components } from "../../lib/generated/schema";

type Cycle = components["schemas"]["AgentPaperCycleResponse"];
type Order = components["schemas"]["PaperOrderResponse"];

export function LatestDecision({ cycle, orders, recordLabel, emptyLabel = "尚无已保存的决策记录" }: {
  cycle: Cycle | null;
  orders: Order[] | null;
  recordLabel?: "历史记录" | "已保存记录";
  emptyLabel?: string;
}): React.ReactElement {
  if (!cycle) {
    return <section className="workbench-panel workbench-decision workbench-panel--empty" aria-label="最新决策">
      <header className="workbench-panel__heading"><h2>最新决策</h2></header>
      <div className="workbench-decision__empty">
        <span>{emptyLabel}</span>
        {/* vinext routes use native anchors to avoid duplicate React instances. */}
        {/* eslint-disable-next-line @next/next/no-html-link-for-pages */}
        <a className="portfolio-report__link" href="/decisions">查看历史决策<ArrowRight aria-hidden="true" size={15} /></a>
      </div>
    </section>;
  }
  const decision = cycleDecisionPresentation(cycle);
  const risk = riskPresentation(cycle);
  const execution = orders ? executionPresentation(cycle, orders.filter((order) => cycle.order_ids.includes(order.order_id))) : null;
  const deferred = cycle.status === "completed" && cycle.result_code === "PORTFOLIO_ASSESSMENT_DEFERRED";
  const noOrderDeferred = deferred && execution?.key === "no_order";
  const tradeDay = /^\d{4}-\d{2}-\d{2}$/.test(cycle.decision_session) ? cycle.decision_session : "未核对";
  return (
    <section className="workbench-panel workbench-decision" aria-label="最新决策">
      <header className="workbench-panel__heading">
        <div className="workbench-decision__heading">
          <h2>最新决策</h2>
          {recordLabel ? <span className="mode-badge">{recordLabel}</span> : null}
        </div>
        <div className="workbench-decision__when">
          <span className="numeric-data">{`交易日 ${tradeDay}`}</span>
          <time className="numeric-data" dateTime={cycle.decision_time}>决策时间 {formatDisplayTime(cycle.decision_time)}</time>
        </div>
      </header>
      {deferred ? (
        <div className="workbench-decision__deferred">
          <div><small>本轮判断</small><strong>{decision.candidates.length ? `${decision.candidates.length} 只标的暂缓` : "暂缓决策"}</strong></div>
          <div><small>执行结果</small><strong>{noOrderDeferred ? "未生成模拟订单" : execution?.label ?? "暂不可核对"}</strong></div>
        </div>
      ) : <>
        <div className="workbench-decision__gates">
          <div data-tone={risk.tone}><ShieldCheck aria-hidden="true" size={18} /><span><small>风控检查</small><strong>{risk.label}</strong></span></div>
          <div data-tone={execution?.tone ?? "warning"}><ArrowRight aria-hidden="true" size={18} /><span><small>执行结果</small><strong>{execution?.label ?? "暂不可核对"}</strong></span></div>
        </div>
        {decision.summary.key === "decision_recorded" ? null : (
          <div className="workbench-decision__summary">
            <Bot aria-hidden="true" size={24} />
            <div><strong>{decision.summary.label}</strong><p>{decision.summary.detail}</p></div>
          </div>
        )}
      </>}
      {!deferred && decision.candidates.length > 0 ? (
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
      <footer>
        <a className="button button--primary" href={`/decisions/${cycle.cycle_id}`}>查看完整决策<ArrowRight aria-hidden="true" size={17} /></a>
      </footer>
    </section>
  );
}
