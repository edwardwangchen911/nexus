import { fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

vi.mock("next/navigation", () => ({
  useSearchParams: () => new URLSearchParams(window.location.search),
  useParams: () => ({ cycleId: "0198f7a0-1111-7777-8111-111111111120" }),
}));

import DecisionDetailPage, { DecisionDetailPanel } from "../../../app/(protected)/decisions/[cycleId]/page";
import DecisionsPage, { DecisionsPanel } from "../../../app/(protected)/decisions/page";
import type { DataStateKind } from "../../../app/components/data-state";
import type { components } from "../../../app/lib/generated/schema";
import { agentPaperCycle, cancellableOrder, meta } from "../paper/fixtures";
import { managementDetail, managementId } from "../paper/management-fixtures";

type Cycle = components["schemas"]["AgentPaperCycleResponse"];
type CyclePage = components["schemas"]["AgentPaperCyclePageResponse"];
type Detail = components["schemas"]["AgentPaperManagementCycleResponse"];

afterEach(() => {
  window.history.replaceState(null, "", "/");
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

function cycle(suffix: string, changes: Partial<Cycle>): Cycle {
  return { ...structuredClone(agentPaperCycle), cycle_id: `0198f7a0-1111-7777-8111-1111111111${suffix}`, ...changes };
}

function detail(cycle: Cycle, orders = [cancellableOrder]): Detail {
  return {
    cycle,
    orders,
    candidate_batch: null,
    security_research: [],
    synthesis: null,
    proposal: null,
    active_target: null,
    activation_result: null,
    blocker: null,
    blocking_plan: null,
    plan_summary: null,
  };
}

const cycles = (): Cycle[] => [
  cycle("20", { status: "completed", result_code: "NO_ORDER_REQUIRED", order_ids: [], candidates: [{ ...agentPaperCycle.candidates[0], stance: "hold", sizing_action: "maintain" }] }),
  cycle("21", { status: "completed", result_code: "NO_ORDER_REQUIRED", order_ids: [], candidates: [{ ...agentPaperCycle.candidates[0], stance: "watch", sizing_action: "none" }] }),
  cycle("22", { status: "unavailable", result_code: "RISK_INPUT_REQUIRED", decision: null, decision_market: null, order_ids: [], candidates: [] }),
  cycle("23", { status: "failed", result_code: "AGENT_DECISION_CONFLICT", decision: null, order_ids: [], candidates: [] }),
  cycle("24", { status: "risk_evaluated", result_code: "RISK_REJECTED", order_ids: [], decision: { ...agentPaperCycle.decision!, risk_outcomes: ["rejected"] } }),
  cycle("25", { status: "partially_filled", result_code: "PAPER_PARTIALLY_FILLED", order_ids: [cancellableOrder.order_id] }),
  cycle("26", { status: "partially_filled", result_code: "PAPER_RESULT_INCOMPLETE", order_ids: [] }),
];

const summary: CyclePage["summary"] = {
  decision_session: "2026-08-26", status: "completed", cycle_count: 7, completed_count: 2,
  last_completed_decision_at: agentPaperCycle.decision_time, next_eligible_at: null,
  next_eligible_reason: null, latest_result_code: "PAPER_RESULT_INCOMPLETE", execution_locked: true,
};

describe("decision records", () => {
  it.each([
    ["definition_selection", "研究配置选择"], ["definition_binding", "研究配置绑定"],
  ] as const)("renders the public %s phase without an action", (phase, label) => {
    render(<DecisionDetailPanel state="ready" detail={detail(cycle("20", {
      status: "unavailable", result_code: "RESEARCH_ADMISSION_UNAVAILABLE", decision: null,
      admission_failure: { phase, code: "UNKNOWN", instrument_id: null },
    }), [])} onRefresh={vi.fn()} />);
    const diagnostic = screen.getByRole("note", { name: "研究准入诊断" });
    expect(diagnostic).toHaveTextContent(label);
    expect(diagnostic).toHaveTextContent("原准入错误未能安全归类");
    expect(within(diagnostic).queryByRole("button")).not.toBeInTheDocument();
  });
  it("shows persisted admission phase and safe cause without granting a retry", () => {
    const failed = detail(cycle("20", {
      status: "unavailable", result_code: "RESEARCH_ADMISSION_UNAVAILABLE", decision: null,
      order_ids: [], admission_failure: { phase: "research_admission", code: "SINGLE_SOL_NATURAL_BUDGET_PROTECTED", instrument_id: agentPaperCycle.candidates[0].instrument_id },
    }), []);
    render(<DecisionDetailPanel state="ready" detail={failed} onRefresh={vi.fn()} />);
    const diagnostic = screen.getByRole("note", { name: "研究准入诊断" });
    expect(diagnostic).toHaveTextContent("研究与预算准入");
    expect(diagnostic).toHaveTextContent("原自然研究额度仍受保护");
    expect(diagnostic).toHaveTextContent("SINGLE_SOL_NATURAL_BUDGET_PROTECTED");
    expect(diagnostic).toHaveTextContent("此记录不授权重试或解除预算占用");
    expect(within(diagnostic).queryByRole("button")).not.toBeInTheDocument();
    render(<DecisionsPanel state="ready" page={{ items: [failed.cycle], summary, version_observation: null, version_history: [], version_evaluation: null }} onRefresh={vi.fn()} />);
    const row = screen.getByRole("list", { name: "决策记录" }).querySelector(".decision-row__result");
    expect(row).toHaveTextContent("研究准入未通过");
    expect(row).not.toHaveTextContent("数据不足");
  });
  it("does not infer a diagnostic for old unavailable cycles", () => {
    render(<DecisionDetailPanel state="ready" detail={detail(cycle("20", { status: "unavailable", result_code: "RESEARCH_ADMISSION_UNAVAILABLE", decision: null }), [])} onRefresh={vi.fn()} />);
    expect(screen.queryByRole("note", { name: "研究准入诊断" })).not.toBeInTheDocument();
  });
  it("labels failed research execution separately from missing data in the result column", () => {
    const failed = cycle("27", {
      status: "unavailable", result_code: "RESEARCH_OUTPUT_NOT_ACTIONABLE",
      decision: null, order_ids: [],
      candidates: [{ ...agentPaperCycle.candidates[0], research_job_status: "failed" }],
    });
    render(<DecisionsPanel state="ready" page={{ items: [failed], summary, version_observation: null, version_history: [], version_evaluation: null }} onRefresh={vi.fn()} />);
    const result = screen.getByRole("list", { name: "决策记录" }).querySelector(".decision-row__result");
    expect(result).toHaveTextContent("研究任务运行失败");
    expect(result).not.toHaveTextContent("数据不足");
  });
  it.each([false, true])("keeps a legacy unassociated order batch in the ledger (account target: %s)", (hasCurrentTarget) => {
    const legacy = detail(agentPaperCycle);
    legacy.active_target = hasCurrentTarget ? managementDetail.active_target : null;
    legacy.plan_summary = { ...managementDetail.blocking_plan!, target_version_id: null };
    render(<DecisionDetailPanel state="ready" detail={legacy} onRefresh={vi.fn()} />);
    expect(screen.getByRole("region", { name: "市场与研究证据" })).toBeVisible();
    expect(screen.getByRole("region", { name: "订单结论" })).toBeVisible();
    expect(screen.getByRole("region", { name: "执行结果" })).toBeVisible();
    expect(screen.queryByRole("heading", { name: "本轮组合取舍" })).not.toBeInTheDocument();
  });
  it("keeps a legacy cycle's research and execution ledger when the account has a current target", () => {
    const legacy = detail(agentPaperCycle);
    legacy.active_target = managementDetail.active_target;
    render(<DecisionDetailPanel state="ready" detail={legacy} onRefresh={vi.fn()} />);
    expect(screen.getByRole("region", { name: "市场与研究证据" })).toBeVisible();
    expect(screen.getByRole("region", { name: "订单结论" })).toBeVisible();
    expect(screen.getByRole("region", { name: "执行结果" })).toBeVisible();
    expect(screen.queryByRole("heading", { name: "本轮组合取舍" })).not.toBeInTheDocument();
  });
  it("uses the producer's blocked activation shape and links only the blocking plan", () => {
    expect(managementDetail.activation_result?.target_version_id).toBeNull();
    expect(managementDetail.activation_result?.batch_id).toBeNull();
    expect(managementDetail.blocking_plan?.batch_id).toBe(managementId(10));
  });
  it("does not call a resource-blocked proposal completed in the list", () => {
    render(<DecisionsPanel state="ready" page={{ items: [managementDetail.cycle], summary, version_observation: null, version_history: [], version_evaluation: null }} onRefresh={vi.fn()} />);
    expect(screen.getByRole("list", { name: "决策记录" })).toHaveTextContent("提案未生效");
  });
  it.each([
    ["DEFER", "暂缓调整"],
    ["CASH_FLOOR", "现金比例将低于下限"],
    ["REDUCE", "提案降低权重"],
    ["DEPENDENCY_NOT_APPLIED", "依赖的调整未纳入提案"],
    ["INHERITED_TARGET", "不更新研究有效期"],
    ["UNRECOGNIZED", "配置原因见原始记录"],
    ["EXIT", "提案拟退出，实际持仓待核对"],
  ])("uses the recorded reason for a zero proposal weight (%s)", (reason, expected) => {
    const value = structuredClone(managementDetail);
    const proposal = value.proposal!;
    const unheld = ["DEFER", "CASH_FLOOR", "DEPENDENCY_NOT_APPLIED"].includes(reason);
    const row = proposal.targets[unheld ? 1 : 0];
    proposal.targets = [{ ...row, target_weight: "0", exit: true, reason_code: reason }];
    proposal.cash_weight = "1";
    render(<DecisionDetailPanel state="ready" detail={value} onRefresh={vi.fn()} />);
    const table = screen.getByRole("table", { name: "确定性目标对照" });
    expect(table).toHaveTextContent(expected);
    if (reason !== "EXIT") expect(table).not.toHaveTextContent("退出");
  });
  it.each([["0.20", true], ["0", false]] as const)("does not assert an exit from contradictory fields (%s, %s)", (target_weight, exit) => {
    const value = structuredClone(managementDetail);
    Object.assign(value.proposal!.targets[0], { reason_code: "EXIT", target_weight, exit });
    render(<DecisionDetailPanel state="ready" detail={value} onRefresh={vi.fn()} />);
    const table = screen.getByRole("table", { name: "确定性目标对照" });
    expect(table).toHaveTextContent("配置原因见原始记录");
    expect(table).not.toHaveTextContent("退出");
  });
  it("labels the producer's inherited-target reason without renewing research", () => {
    const value = structuredClone(managementDetail);
    value.proposal!.targets[0].reason_code = "INHERITED_TARGET";
    render(<DecisionDetailPanel state="ready" detail={value} onRefresh={vi.fn()} />);
    expect(screen.getByRole("table", { name: "确定性目标对照" })).toHaveTextContent("不更新研究有效期");
  });
  it("compares matching target versions without treating newly included positions as zero", () => {
    render(<DecisionDetailPanel state="ready" detail={managementDetail} onRefresh={vi.fn()} />);
    const table = within(screen.getByRole("table", { name: "确定性目标对照" }));
    expect(table.getByRole("columnheader", { name: "提案变动" })).toBeVisible();
    expect(table.getByText("持平")).toBeVisible();
    expect(table.getByText("新增")).toBeVisible();
    expect(within(table.getByRole("row", { name: /现金/ })).getByText("−5 个百分点")).toBeVisible();
  });
  it.each([
    ["0.250", "0.75", "+5 个百分点", "−5 个百分点"],
    ["0.200000000001", "0.799999999999", "<0.001 个百分点", "(-0.001, 0) 个百分点"],
  ])("calculates proposal changes before display rounding for %s", (weight, cash, increase, decrease) => {
    const value = structuredClone(managementDetail);
    const proposal = value.proposal!;
    proposal.targets = [{ ...proposal.targets[0], target_weight: weight, reason_code: "INCREASE" }];
    proposal.cash_weight = cash;
    render(<DecisionDetailPanel state="ready" detail={value} onRefresh={vi.fn()} />);
    const table = within(screen.getByRole("table", { name: "确定性目标对照" }));
    expect(table.getByText(increase)).toBeVisible();
    expect(within(table.getByRole("row", { name: /现金/ })).getByText(decrease)).toBeVisible();
  });
  it.each([managementId(5), null])("omits changes for a different or absent baseline %s", (baseline) => {
    const value = structuredClone(managementDetail);
    value.proposal!.baseline_target_version_id = baseline;
    render(<DecisionDetailPanel state="ready" detail={value} onRefresh={vi.fn()} />);
    const table = within(screen.getByRole("table", { name: "确定性目标对照" }));
    expect(table.queryByRole("columnheader", { name: "提案变动" })).not.toBeInTheDocument();
    expect(table.getByText("75%")).toBeVisible();
    expect(table.getByText("80%")).toBeVisible();
    if (baseline) expect(screen.getByText(/本轮提案基于另一版目标/)).toBeVisible();
  });
  it("keeps a missing proposal weight distinct from a zero target", () => {
    const value = structuredClone(managementDetail);
    value.proposal!.targets = [value.proposal!.targets[1]];
    render(<DecisionDetailPanel state="ready" detail={value} onRefresh={vi.fn()} />);
    const table = within(screen.getByRole("table", { name: "确定性目标对照" }));
    expect(within(table.getByRole("row", { name: /未列入提案/ })).getByText("未列入提案")).toBeVisible();
  });
  it("separates blocked proposal, Agent judgment and deterministic target authority", () => {
    render(<DecisionDetailPanel state="ready" detail={managementDetail} onRefresh={vi.fn()} />);
    const conclusion = screen.getByRole("note", { name: "目标生效结论" });
    expect(conclusion).toHaveTextContent("未生效");
    expect(conclusion).toHaveTextContent("目标 V7 继续生效");
    expect(conclusion).toHaveTextContent("提案 …0008");
    expect(within(conclusion).getByTitle(managementId(8))).toHaveTextContent("…0008");
    expect(screen.getByRole("table", { name: "确定性目标对照" })).toHaveTextContent("标的 …0009");
    expect(screen.getAllByTitle(managementId(9)).length).toBeGreaterThan(0);
    const headings = screen.getAllByRole("heading", { level: 2 }).map((h) => h.textContent);
    expect(headings.indexOf("本轮投资判断")).toBeGreaterThanOrEqual(0);
    expect(headings.indexOf("本轮投资判断")).toBeLessThan(headings.indexOf("配置权重对比"));
    expect(screen.getByRole("table", { name: "确定性目标对照" })).toHaveTextContent("不更新研究有效期");
    expect(screen.getByRole("link", { name: "查看前序调整计划" })).toHaveAttribute("href", `/paper?plan=${managementId(10)}`);
    expect(screen.queryByRole("button", { name: /批准|立即生效/ })).not.toBeInTheDocument();
  });
  it("shows an unavailable portfolio cycle's saved research rejection in the visible conclusion", () => {
    const value = structuredClone(managementDetail);
    value.cycle = { ...value.cycle, status: "unavailable", result_code: "RESEARCH_OUTPUT_NOT_ACTIONABLE", decision: null, order_ids: [] };
    value.proposal = null;
    value.synthesis = null;
    value.blocker = null;
    value.activation_result = null;
    render(<DecisionDetailPanel state="ready" detail={value} onRefresh={vi.fn()} />);

    const conclusion = screen.getByRole("note", { name: "目标生效结论" });
    expect(conclusion).toHaveTextContent("研究未通过交易准入");
    expect(conclusion).toHaveTextContent("研究未形成符合交易准入条件的结论");
    expect(conclusion).toHaveTextContent("目标 V7 继续生效");
  });
  it.each(["initial", "unchanged", "policy"])("keeps %s target authority explicit", (variant) => {
    const value = structuredClone(managementDetail); value.blocker = null; value.blocking_plan = null;
    if (variant === "initial") { value.active_target = null; value.activation_result = null; }
    if (variant === "unchanged") value.activation_result = { ...value.activation_result!, result_code: "NO_ORDER_REQUIRED" };
    if (variant === "policy") { value.proposal = null; value.activation_result = null; value.blocker = { category: "policy_unconfirmed", code: "POLICY_UNCONFIRMED", source_stage: "policy", proposal_rejection_code: null, as_of: meta().as_of }; }
    render(<DecisionDetailPanel state="ready" detail={value} onRefresh={vi.fn()} />);
    expect(screen.getByRole("note", { name: "目标生效结论" })).toHaveTextContent(variant === "initial" ? "尚未建立目标" : variant === "policy" ? "政策未确认" : "目标 V7 继续生效");
  });
  it("renders one semantic row per cycle and keeps distinct product outcomes", () => {
    render(<DecisionsPanel state="ready" page={{ items: cycles(), summary, version_observation: null, version_history: [], version_evaluation: null }} onRefresh={vi.fn()} />);

    const records = screen.getByRole("list", { name: "决策记录" });
    expect(within(records).getAllByRole("listitem")).toHaveLength(7);
    for (const label of ["持有", "观察", "数据不足", "模型失败", "风控拒绝", "部分成交", "结果未知"]) {
      expect(within(records).getAllByText(label).length).toBeGreaterThan(0);
    }
    expect(screen.queryByRole("button", { name: /运行|停止|批准|下单/ })).not.toBeInTheDocument();
  });

  it("filters only the bounded loaded page without changing cycle identity", () => {
    render(<DecisionsPanel state="ready" page={{ items: cycles(), summary, version_observation: null, version_history: [], version_evaluation: null }} onRefresh={vi.fn()} />);
    fireEvent.change(screen.getByLabelText("决策类型"), { target: { value: "hold" } });

    const rows = screen.getByRole("list", { name: "决策记录" });
    expect(within(rows).getAllByRole("listitem")).toHaveLength(1);
    expect(within(rows).getByRole("link", { name: /查看决策/ })).toHaveAttribute("href", "/decisions/0198f7a0-1111-7777-8111-111111111120");
    expect(screen.getByText("当前筛选显示", { exact: false })).toHaveTextContent("当前筛选显示 1 / 7 条已加载记录");
  });

  it.each<[DataStateKind, string]>([
    ["loading", "正在读取决策记录"], ["empty", "暂无决策记录"], ["partial", "决策记录不完整"],
    ["stale", "显示上次决策记录"], ["error", "决策记录加载失败"], ["forbidden", "无权读取决策记录"],
  ])("renders the list %s state without inferred facts", (state, title) => {
    render(<DecisionsPanel state={state} page={null} onRefresh={vi.fn()} />);
    expect(screen.getByRole("heading", { name: title })).toBeVisible();
    expect(screen.queryByRole("list", { name: "决策记录" })).not.toBeInTheDocument();
  });

  it("renders every evidence-to-outcome stage in order", () => {
    render(<DecisionDetailPanel state="ready" detail={detail(agentPaperCycle)} onRefresh={vi.fn()} />);

    const headings = screen.getAllByRole("heading", { level: 2 }).map((heading) => heading.textContent);
    expect(headings).toEqual([
      "运行窗口", "市场与研究证据", "Agent 决策", "确定性仓位计算",
      "确定性风控", "订单结论", "执行结果", "后续表现",
    ]);
    expect(screen.getByRole("heading", { name: "买入 · AAPL" })).toBeVisible();
    expect(screen.getAllByText("部分成交").length).toBeGreaterThan(0);
    expect(screen.getByText(cancellableOrder.order_id)).toBeInTheDocument();
    expect(screen.getByText(/接口尚未提供该周期之后的统一表现归因/)).toBeVisible();
  });

  it("shows research task failures separately from missing decision admission", () => {
    const stopped = cycle("29", {
      status: "unavailable", result_code: "RESEARCH_OUTPUT_NOT_ACTIONABLE", decision: null, order_ids: [],
      candidates: [
        { ...agentPaperCycle.candidates[0], symbol: "AAPL", research_status: "pending", research_job_status: "succeeded", stance: null, sizing_action: null },
        { ...agentPaperCycle.candidates[0], instrument_id: "0198f7a0-1111-7777-8111-111111111124", symbol: "AVGO", research_status: "pending", research_job_status: "dead_letter", stance: null, sizing_action: null },
      ], candidate_count: 2,
    });
    render(<DecisionDetailPanel state="ready" detail={detail(stopped, [])} onRefresh={vi.fn()} />);

    const research = screen.getByRole("region", { name: "市场与研究证据" });
    expect(research).toHaveTextContent("AAPL · 任务成功 · 未纳入决策");
    expect(research).toHaveTextContent("AVGO · 任务失败 · 未纳入决策");
  });

  it("keeps missing stages visible as unknown with one safe action", () => {
    const unknown = cycle("27", {
      status: "partially_filled", result_code: "PAPER_RESULT_INCOMPLETE", decision: null,
      decision_market: null, order_ids: [], candidates: [],
    });
    render(<DecisionDetailPanel state="ready" detail={detail(unknown, [])} onRefresh={vi.fn()} />);

    expect(screen.getAllByText("未知").length).toBeGreaterThanOrEqual(4);
    expect(screen.getByRole("region", { name: "订单结论" })).toHaveTextContent("没有关联订单事实，无法证明订单结果");
    expect(screen.getByRole("link", { name: "核对原操作结果" })).toHaveAttribute("href", "/paper");
    expect(screen.queryByRole("button", { name: /重试|提交|批准/ })).not.toBeInTheDocument();
  });

  it("presents a completed no-order execution as a known terminal result", () => {
    const noOrder = cycle("28", {
      status: "completed", result_code: "NO_ORDER_REQUIRED", order_ids: [],
      candidates: [{ ...agentPaperCycle.candidates[0], stance: "watch", sizing_action: "none" }],
    });
    render(<DecisionDetailPanel state="ready" detail={detail(noOrder, [])} onRefresh={vi.fn()} />);

    const execution = screen.getByRole("region", { name: "执行结果" });
    expect(execution).toHaveTextContent("无需下单");
    expect(execution).not.toHaveTextContent("处理中");
  });

  it("loads list and exact detail using GET only", async () => {
    const calls: Array<{ path: string; method: string }> = [];
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const path = String(input);
      calls.push({ path, method: init?.method ?? "GET" });
      if (path === "/api/v1/paper/cycles/latest") return Response.json({ data: agentPaperCycle, meta: meta() });
      if (path === "/api/v1/paper/cycles?decision_session=2026-08-26&limit=20") return Response.json({ data: { items: cycles(), summary }, meta: { ...meta(), schema_version: "1" } });
      if (path.endsWith(agentPaperCycle.cycle_id)) return Response.json({ data: { cycle: agentPaperCycle, orders: [cancellableOrder] }, meta: { ...meta(), schema_version: "1" } });
      throw new Error(`unexpected path ${path}`);
    }));

    const list = render(<DecisionsPage />);
    expect(await screen.findByRole("list", { name: "决策记录" })).toBeVisible();
    list.unmount();
    render(<DecisionDetailPage />);
    await waitFor(() => expect(screen.getByRole("region", { name: "决策详情页面" })).toHaveAttribute("data-state", "ready"));
    expect(calls).toEqual([
      { path: "/api/v1/paper/cycles/latest", method: "GET" },
      { path: "/api/v1/paper/cycles?decision_session=2026-08-26&limit=20", method: "GET" },
      { path: `/api/v1/paper/management/cycles/${agentPaperCycle.cycle_id}`, method: "GET" },
    ]);
  });

  it("opens the latest saved session and loads a selected historical session", async () => {
    const calls: string[] = [];
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input);
      calls.push(path);
      if (path === "/api/v1/paper/cycles/latest") return Response.json({ data: agentPaperCycle, meta: meta() });
      if (path === "/api/v1/paper/cycles?decision_session=2026-08-26&limit=20") {
        return Response.json({ data: { items: cycles(), summary }, meta: meta() });
      }
      if (path === "/api/v1/paper/cycles?decision_session=2026-08-25&limit=20") {
        return Response.json({ data: { items: [cycle("29", { decision_session: "2026-08-25" })], summary: { ...summary, decision_session: "2026-08-25" } }, meta: meta() });
      }
      throw new Error(`unexpected path ${path}`);
    }));

    render(<DecisionsPage />);
    expect(await screen.findByRole("list", { name: "决策记录" })).toHaveTextContent("NO_ORDER_REQUIRED");
    expect(screen.getByLabelText("决策日期")).toHaveValue("2026-08-26");
    fireEvent.change(screen.getByLabelText("决策日期"), { target: { value: "2026-08-25" } });
    await waitFor(() => expect(screen.getByRole("link", { name: /查看决策/ })).toHaveAttribute("href", "/decisions/0198f7a0-1111-7777-8111-111111111129?session=2026-08-25"));
    expect(within(screen.getByRole("list", { name: "决策记录" })).getAllByRole("listitem")).toHaveLength(1);
    expect(calls).toEqual([
      "/api/v1/paper/cycles/latest",
      "/api/v1/paper/cycles?decision_session=2026-08-26&limit=20",
      "/api/v1/paper/cycles?decision_session=2026-08-25&limit=20",
    ]);
  });

  it("keeps filters available through a failed session read and restores a bounded record by its original identity", async () => {
    const item = cycle("21", { status: "completed" });
    const date = item.decision_session;
    const query = `?session=${date}&status=completed`;
    window.history.replaceState(null, "", `/decisions${query}#decision-${item.cycle_id}`);
    const fetcher = vi.fn()
      .mockResolvedValueOnce(new Response(null, { status: 502 }))
      .mockResolvedValueOnce(Response.json({ data: { items: [item], summary }, meta: meta() }));
    vi.stubGlobal("fetch", fetcher);
    render(<DecisionsPage />);
    expect(await screen.findByRole("heading", { name: "决策记录加载失败" })).toBeVisible();
    expect(screen.getByLabelText("决策日期")).toHaveValue(date);
    expect(screen.getByLabelText("最终状态")).toHaveValue("completed");
    fireEvent.click(screen.getByRole("button", { name: "刷新记录" }));
    const row = await screen.findByRole("link", { name: /查看决策/ });
    expect(row).toHaveFocus();
    expect(row).toHaveAttribute("href", `/decisions/${item.cycle_id}${query}`);
    fireEvent.click(screen.getByRole("button", { name: "清除筛选" }));
    expect(screen.getByLabelText("最终状态")).toHaveValue("");
    expect(window.location.search).toEqual(`?session=${date}`);
    expect(window.location.hash).toBe("");
    expect(fetcher.mock.calls.map(([path]) => path)).toEqual(Array(2).fill(`/api/v1/paper/cycles?decision_session=${date}&limit=20`));
  });

  it("does not use arbitrary query fields, invalid filters or a redirect as a return address", async () => {
    window.history.replaceState(null, "", "/decisions/id?session=2026-02-31&type=unknown&status=completed&return=https://example.invalid/");
    vi.stubGlobal("fetch", vi.fn(async () => new Response(null, { status: 404 })));
    render(<DecisionDetailPage />);
    await screen.findByRole("heading", { name: "没有这条决策记录" });
    expect(screen.getByRole("link", { name: "返回决策记录" })).toHaveAttribute("href", "/decisions?status=completed#decision-0198f7a0-1111-7777-8111-111111111120");
  });

  it("rejects malformed detail responses", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Response.json({ data: { cycle: agentPaperCycle, orders: [{}] }, meta: meta() })));
    render(<DecisionDetailPage />);

    await waitFor(() => expect(screen.getByRole("region", { name: "决策详情页面" })).toHaveAttribute("data-state", "error"));
    expect(screen.queryByText(agentPaperCycle.cycle_id)).not.toBeInTheDocument();
  });
});
