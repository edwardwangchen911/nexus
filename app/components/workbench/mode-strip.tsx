import { Activity, LockKeyhole } from "lucide-react";

import { loopPresentation } from "../../lib/product-status";
import type { components } from "../../lib/generated/schema";

type Workbench = components["schemas"]["WorkbenchResponse"];

export function ModeStrip({ workbench }: { workbench: Workbench }): React.ReactElement {
  const loop = loopPresentation(workbench.loop, workbench.session);
  return (
    <section className="workbench-mode" aria-label="运行模式">
      <div className="workbench-mode__identity">
        <span className="workbench-mode__badge"><Activity aria-hidden="true" size={16} />内部模拟</span>
        <span className="workbench-mode__lock"><LockKeyhole aria-hidden="true" size={16} />实盘锁定</span>
      </div>
      <div className="workbench-mode__loop" data-tone={loop.tone}>
        <span className="workbench-status-dot" aria-hidden="true" />
        <strong>{loop.label}</strong>
      </div>
    </section>
  );
}
