import { AlertTriangle, ArrowRight, CircleCheck } from "lucide-react";

import { attentionPresentation } from "../../lib/product-status";
import type { components } from "../../lib/generated/schema";

type Attention = components["schemas"]["WorkbenchAttentionResponse"];

const actionLabels: Record<Attention["safe_action"], string> = {
  view_evidence: "查看证据",
  view_decision: "查看决策",
  verify_original_result: "核对原操作结果",
  wait: "查看运行状态",
};

export function AttentionList({ items }: { items: Attention[] }): React.ReactElement {
  return (
    <section id="workbench-attention" className="workbench-panel workbench-attention" data-clear={items.length === 0} aria-label="需要处理">
      <header className="workbench-panel__heading">
        <h2>需要处理</h2>
        {items.length > 0 ? <span className="workbench-attention__count numeric-data">{items.length}</span> : null}
      </header>
      {items.length === 0 ? <div className="workbench-attention__clear">
        <CircleCheck aria-hidden="true" size={22} /><strong>待办清单为空</strong>
      </div> : <ul>
        {items.map((item, index) => {
          const view = attentionPresentation(item);
          return <li key={`${item.kind}-${item.reason_code}-${index}`} data-tone={view.tone}>
            <AlertTriangle aria-hidden="true" size={19} />
            <div><strong>{view.label}</strong><p>{view.detail}</p>
              <a href={view.href}>{actionLabels[item.safe_action]}<ArrowRight aria-hidden="true" size={15} /></a>
            </div>
          </li>;
        })}
      </ul>}
    </section>
  );
}
