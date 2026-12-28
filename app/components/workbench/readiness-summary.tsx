import { astraPause } from "../../lib/astra-research-pause";
import { CalendarClock, ChevronDown, CircleAlert, Gauge, ShieldCheck } from "lucide-react";
import { formatDisplayTime } from "../../lib/display-format";
import { loopPresentation } from "../../lib/product-status";
import type { components } from "../../lib/generated/schema";

type Workbench = components["schemas"]["WorkbenchResponse"];
type Readiness = components["schemas"]["WorkbenchReadinessResponse"];

const stages: Record<Readiness["stage"], string> = {
  window: "等待有效运行窗口", data: "等待数据采集 / 核对", agent: "等待 Agent",
  risk: "等待确定性风控", execution: "等待模拟执行", recovery: "等待恢复 / 核对原结果",
  completed: "本周期已完成", unknown: "阶段未知",
};
const blockers: Record<Readiness["blocker"], string> = {
  none: "未记录阻断", data_missing: "所需数据缺失", stale: "证据已过期",
  unbound: "所需权威未绑定或不匹配", research_not_actionable: "研究未通过交易准入",
  risk_rejected: "确定性风控拒绝", result_unknown: "原操作结果未知",
  incompatible: "服务 / 版本不兼容", unknown: "原因尚不能确定",
};
const changes: Record<Readiness["changes"][number], string> = {
  stage: "周期阶段", blocker: "阻断分类", result: "结果代码", risk: "风控结论", orders: "订单数量",
};
const nextReasons: Record<NonNullable<Workbench["session"]["next_eligible_reason"]>, string> = {
  CURRENT_SLOT: "当前定时启动区间", NEXT_SLOT: "下一定时启动区间", SESSION_OPEN: "本交易日定时启动时点",
  NEXT_SESSION: "下一交易日定时启动时点", CURRENT_CYCLE_IN_PROGRESS: "当前周期结束后再判断",
  CALENDAR_UNAVAILABLE: "等待交易日历证据",
};

function shortRevision(revision: string | null | undefined): string {
  return revision ? revision.slice(0, 12) : "未知";
}

export function runStage({ compatibility, readiness, loop, session }: Workbench) {
  const recovery = compatibility?.status === "incompatible"
    || (loop.status === "offline" && ["in_progress", "ready"].includes(session.status));
  return recovery ? stages.recovery : readiness ? stages[readiness.stage] : "当前服务尚未提供运行解释";
}

export function ReadinessSummary({ workbench }: { workbench: Workbench }): React.ReactElement {
  const { readiness, compatibility, session, loop } = workbench;
  const incompatible = compatibility?.status === "incompatible";
  const nextReason = session.next_eligible_reason ? nextReasons[session.next_eligible_reason] : "下一运行时间未知";
  const stage = runStage(workbench);
  const blocker = readiness ? blockers[readiness.blocker] : "原因尚不能确定";
  const loopStatus = loopPresentation(loop, session);
  const pause = astraPause(loop);
  const showLoopWarning = !!pause || loop.reason_code === "RESEARCH_SETTLEMENT_HOLD"
    || loop.reason_code === "SYNTHESIS_TIMEOUT_WAITING"
    || loop.reason_code === "SYNTHESIS_TIMEOUT_SEC_ONLY"
    || loop.reason_code === "SYNTHESIS_TIMEOUT_STOPPED";
  const quoteFailure = !workbench.latest_cycle && readiness?.reason_code === "SCHWAB_L1_INCOMPLETE";
  const warnings = [
    showLoopWarning && loopStatus.detail,
    pause?.detail,
    pause?.action,
    incompatible && (compatibility.release_status === "mismatching" ? "服务运行的代码提交与当前 API 不一致" : "服务 / 版本不兼容"),
    loop.reason_code === "READ_PROBE_PAUSE_UNCONFIRMED" && "宿主仍有心跳。暂停写入未获确认，付费研究和通知已禁止。SEC 五分钟检查以对应股票的已保存记录为准。",
    loop.reason_code === "READ_PROBE_OBJECT_SATURATED" && "对象读取名额暂满。宿主保持心跳，付费研究和通知已暂停。请查看各股票的五分钟 SEC 检查记录。",
    readiness?.blocker === "research_not_actionable" && "研究未达到交易准入要求，具体资料缺口待核对。",
    readiness?.reason_code === "OPEN_ORDER_EXISTS" && "已有订单尚未完成，等待原订单的执行结果。",
    quoteFailure && "自动启动时行情准备失败，本轮未创建研究周期。具体原因待核对。",
    !workbench.latest_cycle && readiness?.reason_code === "SCHWAB_L1_FRESHNESS_UNPROVEN" && "自然启动未能证明行情时效，尚未形成研究周期。",
    !workbench.latest_cycle && readiness?.reason_code === "RISK_INPUT_REQUIRED" && "本轮启动未能核验所需风控资料，尚未创建研究周期。",
    readiness?.blocker === "result_unknown" && "先核对原周期和订单结果。",
  ].filter((note): note is string => typeof note === "string");

  return (
    <section id="workbench-run" className="workbench-panel workbench-readiness" aria-label="运行就绪与阻断">
      <header className="workbench-overview__heading"><h2>本轮运行</h2></header>
      {warnings.length ? (
        <div className="workbench-overview__warning">
          <CircleAlert aria-hidden="true" size={18} />
          <div>{warnings.map((note) => <p key={note}>{note}</p>)}</div>
        </div>
      ) : null}
      <dl className="workbench-overview__metrics">
        <div>
          <dt><Gauge aria-hidden="true" size={16} />当前阶段</dt>
          <dd>{stage}</dd>
          {session.decision_session ? <dd className="workbench-overview__caption">{session.decision_session} 交易日</dd> : null}
        </div>
        <div data-attention={Boolean(readiness && readiness.blocker !== "none")}>
          <dt><ShieldCheck aria-hidden="true" size={16} />本周期阻断</dt>
          <dd>{blocker}</dd>
        </div>
        <div>
          <dt><CalendarClock aria-hidden="true" size={16} />下一可运行时段</dt>
          <dd>{nextReason}</dd>
          {session.next_eligible_at ? <dd className="workbench-overview__caption numeric-data">{formatDisplayTime(session.next_eligible_at)}</dd> : null}
        </div>
      </dl>
      <details className="decision-disclosure workbench-overview__details">
        <summary>查看版本与迁移证据<ChevronDown aria-hidden="true" size={15} /></summary>
        <dl className="workbench-readiness-facts">
          <div><dt>已保存阶段</dt><dd>{readiness ? <>{stages[readiness.stage]} · <code>{readiness.reason_code}</code></> : "未知"}</dd></div>
          <div><dt>最近心跳</dt><dd>{formatDisplayTime(loop.last_seen_at)}{showLoopWarning ? null : <><br />{loopStatus.detail}</>}</dd></div>
          <div><dt>服务兼容性</dt><dd>{incompatible ? "服务 / 版本不兼容" : compatibility?.status === "compatible" ? "代码提交、迁移与心跳报告匹配" : "兼容状态未知"}</dd></div>
          <div><dt>代码预期进程</dt><dd>{compatibility?.expected_process_version ?? "未知"}</dd></div>
          <div><dt>心跳报告进程</dt><dd>{compatibility?.reported_process_version ?? "未知"}</dd></div>
          <div><dt>API 代码提交</dt><dd title={compatibility?.expected_release_revision ?? undefined}>{shortRevision(compatibility?.expected_release_revision)}</dd></div>
          <div><dt>循环代码提交</dt><dd title={compatibility?.reported_release_revision ?? undefined}>{shortRevision(compatibility?.reported_release_revision)}</dd></div>
          <div><dt>代码预期迁移</dt><dd>{compatibility?.expected_migration_head ?? "未知"}</dd></div>
          <div><dt>数据库迁移</dt><dd>{compatibility?.database_migration_heads.join("、") || "未知"}</dd></div>
          <div><dt>心跳报告迁移</dt><dd>{compatibility?.reported_migration_head ?? "未知"}</dd></div>
        </dl>
        {quoteFailure ? <p>不能据此推断授权过期或行情源的具体原因。原失败请求保留，刷新只读取记录。</p> : null}
        {readiness?.previous_cycle_id ? <p>
          与本交易日上一周期相比：{readiness.changes.length ? `变化项为${readiness.changes.map((key) => changes[key]).join("、")}` : "阶段、阻断、结果、风控和订单数量均无变化"}。
          <a href={`/decisions/${readiness.previous_cycle_id}`}>查看上一周期</a>
        </p> : null}
        {readiness?.previous_result_code ? <p>上一周期 <code>{readiness.previous_result_code}</code> → 本周期 <code>{workbench.latest_cycle?.result_code ?? "未知"}</code></p> : null}
      </details>
    </section>
  );
}
