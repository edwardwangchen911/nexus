"use client";
import { useEffect, useState } from "react";
import type { components } from "../../lib/generated/schema";
import { formatDisplayTime } from "../../lib/display-format";
export type ManagementSummary = components["schemas"]["PaperManagementSummaryResponse"];
export function ManagementSummaryCard({
  hideUnavailable = false, compact = false, readVersion,
}: { hideUnavailable?: boolean; compact?: boolean; readVersion?: object }): React.ReactElement | null {
  const [result, setResult] = useState<{ version: object | undefined; summary: ManagementSummary | null } | null>(null);
  useEffect(() => {
    const controller = new AbortController();
    void fetch("/api/v1/paper/management/portfolio", { cache: "no-store", signal: controller.signal }).then(async (response) => {
      if (!response.ok) throw new Error("summary unavailable");
      const value = await response.json() as { data?: ManagementSummary };
      if (!value.data?.read_as_of) throw new Error("invalid summary");
      if (!controller.signal.aborted) setResult({ version: readVersion, summary: value.data });
    }).catch(() => {
      if (!controller.signal.aborted) setResult({ version: readVersion, summary: null });
    });
    return () => controller.abort();
  }, [readVersion]);
  const current = result?.version === readVersion ? result : null;
  const summary = current?.summary;
  if (!summary) return hideUnavailable ? null : <p className="pm-summary-pending">{current ? "内部模拟目标与计划摘要暂不可用" : "正在读取内部模拟目标与计划"}</p>;
  const { current_target: target, occupying_plan: plan } = summary;
  const occupancy = plan?.occupation_state === "occupied" ? "资源仍占用"
    : plan?.occupation_state === "released" ? "资源已释放" : "资源尚未查明";
  return (
    <section className={compact ? "pm-panel pm-summary pm-summary--compact" : "pm-panel pm-summary"} aria-label="内部模拟目标与计划摘要">
      <div>
        <h2>{compact ? "组合目标与计划" : "内部模拟目标与计划"}</h2>
        {compact ? null : <p>独立于真实账户 · 实盘保持锁定</p>}
      </div>
      <div>
        <strong>{target ? `目标 V${target.version_seq} · 生效` : "尚未建立目标"}</strong>
        <p>{plan ? `当前计划：${occupancy}` : "暂无资源占用计划"}</p>
        <small>读取时点 {formatDisplayTime(summary.read_as_of)}</small>
      </div>
      <a className="button button--quiet" href={plan ? `/paper?plan=${encodeURIComponent(plan.batch_id)}` : "/paper"}>
        {plan ? "查看调整计划" : "查看目标/实际详情"}
      </a>
    </section>
  );
}
