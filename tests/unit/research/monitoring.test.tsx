import { fireEvent, render, screen, within } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { ResearchPanel } from "../../../app/(protected)/research/[instrumentId]/page";
import { ResearchMonitoring, type PriceMonitoringView } from "../../../app/components/research-monitoring";
import { sanitizeEngineResponse } from "../../../app/lib/engine/client";
import { researchData, researchEnvelope, runId } from "./fixtures";

const instrumentId = "0198d500-1000-7000-8000-000000009001";
const replacement = "0198d500-1000-7000-8000-000000009011";
const at = "2026-10-24T11:30:00Z";

it("reports the frozen daily monitoring gap without claiming review or coverage", () => {
  const props = { state: "partial" as const, admission: null, submitting: false, notice: null, replay: true, onRefresh: vi.fn(), onRun: vi.fn() };
  const { rerender } = render(<ResearchPanel {...props} research={researchData()} />);
  expect(screen.queryByText(/本轮日研有 3 项监控触发未纳入复核/)).not.toBeInTheDocument();
  rerender(<ResearchPanel {...props} research={researchData({
    daily_monitoring_gap: {
      purpose: "daily_monitor_gap_v2", scope: "whole_stock_typed_v2", max_pending: 32,
      observed_at: at, pending_count: 3, reason: "MONITOR_CONTENT_MISSING",
    },
  })} />);
  const gap = screen.getByText(/本轮日研有 3 项监控触发未纳入复核/);
  expect(gap).toHaveTextContent("冻结时缺少所需批次材料");
  expect(gap).toHaveTextContent("2026-10-24 19:30:00 北京时间");
  expect(screen.queryByText("MONITOR_CONTENT_MISSING")).not.toBeInTheDocument();
});

it("identifies the SEC announcement skipped at the daily research cutoff", () => {
  render(<ResearchPanel state="ready" research={researchData({
    daily_sec_input_gap: {
      observed_at: at, pending_count: 1, reason: null,
      issues: [{ event_key: "sec:0001045810:0001045810-26-000090", reason: "DURABLE_SEC_EVENT_EVIDENCE_UNAVAILABLE" }],
    },
  })} admission={null} submitting={false} notice={null} replay onRefresh={vi.fn()} onRun={vi.fn()} />);
  expect(screen.getByText(/本轮日研有 1 项 SEC 公告未纳入复核/)).toHaveTextContent("2026-10-24 19:30:00 北京时间");
  expect(screen.getByText(/0001045810-26-000090/)).toHaveTextContent("冻结时原件证据不可用");
  expect(screen.queryByText(/监控触发未纳入复核/)).not.toBeInTheDocument();
});

function monitoring(overrides: Partial<PriceMonitoringView> = {}): PriceMonitoringView {
  return {
    coverage_reason: null,
    observed_at: at, state: "valid", plan_id: "plan-1", valid_until: "2026-10-25T12:00:00Z",
    review_due_at: "2026-10-25T10:00:00Z", replacement_run_id: null,
    condition: { currency: "USD", feed: "l1", max_age_seconds: 60, operator: "gte",
      price_basis: "unadjusted_bid_ask_midpoint", purpose: "review", signal: "schwab.l1.bid_ask_midpoint",
      source: "schwab", threshold: "123.4567", unit: "currency" },
    latest_check: null, triggers: [], trigger_count: 0, execution_locked: true, ...overrides,
  };
}

function trigger(overrides: Partial<PriceMonitoringView["triggers"][number]> = {}): PriceMonitoringView["triggers"][number] {
  return { trigger_id: "trigger-1", cause: "crossed", checked_at: at, status: "pending", blocked_reason: null,
    run_id: null, usage_status: "not_started", notification_status: "queued", ...overrides };
}

describe("a missing price plan and its original research", () => {
  const props = { state: "partial" as const, admission: null, submitting: false, notice: null, replay: true, onRefresh: vi.fn(), onRun: vi.fn() };
  const gap = monitoring({ state: "not_installed", plan_id: null, condition: null, valid_until: null, review_due_at: null, coverage_reason: "no_condition" });
  const claim = { text: "日线趋势不足以支持实时价格阈值。", evidence_refs: researchData().evidence };
  const role = { role: "market_state", claims: [claim], reviewed_claim_ids: [] };
  const stage = { stage: "research", status: "complete", roles: [role], input_tokens: 1, output_tokens: 1, input_hash: null, frozen_inputs_hash: null };
  const trace = { status: "verified", evidence_hash: "b".repeat(64), stages: [stage] };
  const action = "查看本轮市场状态分析";

  it.each([
    ["price_not_proposed", "没有提出价格复核条件", "not_installed"],
    ["price_rejected", "未通过审核", "not_installed"],
    ["price_not_adopted", "已通过双审，综合研究未采纳", "not_installed"],
    ["price_install_failed", "监控计划安装失败", "withdrawn"],
  ] as const)("shows the saved %s reason and opens the original analysis", async (coverage_reason, text, state) => {
    const data = researchData({ monitoring: { ...gap, coverage_reason, state }, stage_trace: trace });
    const response = await sanitizeEngineResponse(
      Response.json(researchEnvelope(data)), undefined, `/internal/v1/research-runs/${runId}`,
    );
    expect(response.status).toBe(200);
    render(<ResearchPanel {...props} research={(await response.json()).data} />);
    const price = within(screen.getByRole("region", { name: "价格监控记录" }));
    expect(price.getByText(new RegExp(text))).toBeVisible();
    expect(price.queryByText(coverage_reason)).not.toBeInTheDocument();
    expect(price.queryByText(/研究整体审计/)).not.toBeInTheDocument();
    fireEvent.click(price.getByRole("button", { name: action }));
    expect(screen.getByText(claim.text)).toBeVisible();
    expect(props.onRun).not.toHaveBeenCalled();
    expect(props.onRefresh).not.toHaveBeenCalled();
  });

  it.each([
    ["no_condition", "support", "支持"],
    ["audit_rejected", "abstain", "弃权"],
    ["audit_rejected", "oppose", "反对"],
  ])("opens the exact saved analysis for %s with %s, without reloading", (reason, vote, label) => {
    const research = researchData({
      monitoring: { ...gap, coverage_reason: reason }, stage_trace: trace,
      role_votes: [{ role: "evidence_audit", vote }],
    });
    render(<ResearchPanel {...props} research={research} />);
    const price = within(screen.getByRole("region", { name: "价格监控记录" }));
    expect(price.getByText(/研究整体审计/)).toHaveTextContent(label);
    expect(price.getByText(/研究整体审计/)).toHaveTextContent("价格提案的专项审查结果");
    expect(price.getByText(/本轮未建立五分钟价格检查/)).toBeVisible();
    const original = screen.getByText(claim.text);
    expect(original.closest("details")).not.toHaveAttribute("open");
    fireEvent.click(price.getByRole("button", { name: action }));
    expect(original.closest("details")).toHaveAttribute("open");
    expect(original).toBeVisible();
    expect(screen.getByRole("region", { name: "市场状态阶段论点" })).toHaveFocus();
    expect(props.onRun).not.toHaveBeenCalled();
    expect(props.onRefresh).not.toHaveBeenCalled();
  });

  it.each([
    { stage_trace: null },
    { stage_trace: { ...trace, status: "invalid" } },
    { stage_trace: { ...trace, stages: [{ ...stage, roles: [] }] } },
    { stage_trace: { ...trace, stages: [{ ...stage, roles: [{ ...role, claims: [] }] }] } },
    { monitoring: monitoring() },
    { monitoring: { ...gap, coverage_reason: "usage_unknown", state: "unknown" } },
    { monitoring: { ...gap, coverage_reason: "run_failed" } },
  ])("does not infer a price proposal or offer unavailable analysis %#", (overrides) => {
    render(<ResearchPanel {...props} research={researchData({ stage_trace: trace, monitoring: gap, ...overrides })} />);
    expect(screen.queryByRole("button", { name: action })).not.toBeInTheDocument();
    expect(screen.queryByText(/研究整体审计/)).not.toBeInTheDocument();
  });
});

describe("saved price monitoring readback", () => {
  it.each([
    ["not_installed", "尚未安装监控计划"], ["valid", "计划有效期内"],
    ["expired", "计划已过期"], ["superseded", "已由新研究替代"],
    ["withdrawn", "计划已撤回"], ["unknown", "计划状态未知"],
  ] as const)("preserves %s without asserting live monitoring", (state, label) => {
    render(<ResearchMonitoring instrumentId={instrumentId} monitoring={monitoring({ state })} />);
    expect(screen.getByText(label, { exact: true })).toBeVisible();
    expect(screen.getByText(/读取时点/)).toHaveTextContent("2026-10-24 19:30:00 北京时间");
    expect(screen.getByText(/不代表监控进程当前在线/)).toBeVisible();
    expect(screen.getByText(/交易保持锁定/)).toBeVisible();
    expect(screen.queryByText("正在持续监控")).not.toBeInTheDocument();
  });

  it("keeps missing checks distinct from a false condition and shows the price basis", () => {
    render(<ResearchMonitoring instrumentId={instrumentId} monitoring={monitoring()} />);
    expect(screen.getByText(/尚无已保存的检查/)).toHaveTextContent("不能据此认定条件未满足或没有触发");
    expect(screen.getByText(/买卖报价中间价/)).toHaveTextContent("未复权");
    expect(screen.getByText(/不低于/)).toHaveTextContent("123.457 USD");
    expect(screen.getByText(/60 秒/)).toBeVisible();
    expect(screen.getByText(/研究完成不等于触发影响已完成复核/)).toBeVisible();
  });

  it.each([
    ["audit_rejected", "研究审查未通过"], ["source_invalid", "监控所需来源未通过核验"],
    ["no_condition", "未提供可安装的价格复核条件"], ["run_failed", "研究运行失败"],
    ["usage_unknown", "预算继续保留"], ["awaiting_reconciliation", "研究结果仍待核对"],
    ["events_unresolved", "仍有事件尚未解决"], ["review_unverified", "事件处理提案未通过完整复核"],
    ["replacement_rejected", "监控计划接替未完成"],
  ] as const)("preserves the %s coverage gap without exposing internal codes", (coverage_reason, text) => {
    render(<ResearchMonitoring instrumentId={instrumentId} monitoring={monitoring({ state: "not_installed", condition: null, coverage_reason })} />);
    expect(screen.getByText(new RegExp(text))).toBeVisible();
    expect(screen.queryByText(coverage_reason)).not.toBeInTheDocument();
    expect(screen.queryByText(/不低于/)).not.toBeInTheDocument();
  });

  it("preserves the lower price direction and exact threshold without mutating its source", () => {
    const data = monitoring();
    data.condition = { ...data.condition!, operator: "lte" };
    const original = JSON.stringify(data);
    render(<ResearchMonitoring instrumentId={instrumentId} monitoring={data} />);
    expect(screen.getByText(/不高于/)).toHaveTextContent("123.457 USD");
    expect(screen.getByTitle("精确阈值：123.4567 USD")).toBeVisible();
    expect(JSON.stringify(data)).toBe(original);
  });

  it.each([
    ["true", "该次检查条件已满足"], ["false", "该次检查条件未满足"], ["unknown", "该次检查结果未知"],
  ] as const)("reports only the saved %s check result", (result, label) => {
    render(<ResearchMonitoring instrumentId={instrumentId} monitoring={monitoring({
      latest_check: { result, scheduled_at: at, checked_at: at, reason: result === "unknown" ? "time_unproven" : null },
    })} />);
    expect(screen.getByText(label)).toBeVisible();
    expect(screen.getByText("计划检查时间")).toBeVisible();
    expect(screen.getByText("实际检查时间")).toBeVisible();
    if (result === "unknown") expect(screen.getByText(/报价时间无法核验/)).toBeVisible();
  });

  it.each([
    ["observation_missing", "缺少已保存的观测"], ["authority_mismatch", "报价来源或标的不匹配"],
    ["time_unproven", "报价时间无法核验"], ["price_missing", "缺少可用价格"],
  ] as const)("explains %s in plain language", (reason, text) => {
    render(<ResearchMonitoring instrumentId={instrumentId} monitoring={monitoring({
      latest_check: { result: "unknown", scheduled_at: at, checked_at: at, reason },
    })} />);
    expect(screen.getByText(new RegExp(text))).toBeVisible();
    expect(screen.queryByText(reason)).not.toBeInTheDocument();
  });

  it("links to the exact replacement and triggered research without changing the historical run", () => {
    render(<ResearchMonitoring instrumentId={instrumentId} monitoring={monitoring({
      state: "superseded", replacement_run_id: replacement, trigger_count: 1,
      triggers: [trigger({ run_id: replacement, status: "completed", usage_status: "known", notification_status: "published" })],
    })} />);
    const href = `/research/${instrumentId}?run_id=${replacement}`;
    expect(screen.getByRole("link", { name: "查看替代研究" })).toHaveAttribute("href", href);
    fireEvent.click(screen.getByText(/查看最近/));
    expect(screen.getByRole("link", { name: "查看本次触发的研究" })).toHaveAttribute("href", href);
    expect(screen.getByText(/设备送达状态未知/)).toBeVisible();
    expect(screen.queryByText("设备已送达")).not.toBeInTheDocument();
  });

  it("preserves unknown usage and budget protection without fetches or write controls", () => {
    const fetchSpy = vi.spyOn(globalThis, "fetch");
    render(<ResearchMonitoring instrumentId={instrumentId} monitoring={monitoring({ trigger_count: 1,
      triggers: [trigger({ status: "blocked", blocked_reason: "budget", usage_status: "unknown", notification_status: "unknown" })],
    })} />);
    fireEvent.click(screen.getByText(/查看最近/));
    expect(screen.getByText(/预算不足或预算仍被占用/)).toBeVisible();
    expect(screen.getByText(/用量未知，预算继续保留/)).toBeVisible();
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
    expect(fetchSpy).not.toHaveBeenCalled();
    fetchSpy.mockRestore();
  });

  it.each([
    ["pending", "等待处理"], ["blocked", "处理受阻"], ["admitted", "研究已登记"],
    ["completed", "研究已完成"], ["failed", "研究失败"], ["unknown", "研究结果未知"],
    ["covered", "已由其他研究覆盖"],
  ] as const)("keeps research %s distinct from notification processing", (status, label) => {
    render(<ResearchMonitoring instrumentId={instrumentId} monitoring={monitoring({ trigger_count: 1,
      triggers: [trigger({ status, notification_status: "dead_letter" })],
    })} />);
    fireEvent.click(screen.getByText(/查看最近/));
    expect(screen.getByText(label, { exact: true })).toBeVisible();
    expect(screen.getByText("通知处理失败")).toBeVisible();
    expect(screen.getByText(/设备送达状态未知/)).toBeVisible();
  });

  it("shows only the five most recent triggers while retaining the total", () => {
    const triggers = Array.from({ length: 7 }, (_, index) => trigger({ trigger_id: `trigger-${index}`,
      checked_at: `2026-10-24T11:3${index}:00Z`, run_id: `run-${index}` }));
    render(<ResearchMonitoring instrumentId={instrumentId} monitoring={monitoring({ triggers, trigger_count: 7 })} />);
    expect(screen.getByText(/已记录 7 次触发/)).toBeVisible();
    fireEvent.click(screen.getByText(/查看最近/));
    const links = screen.getAllByRole("link", { name: "查看本次触发的研究" });
    expect(links).toHaveLength(5);
    expect(links[0]).toHaveAttribute("href", `/research/${instrumentId}?run_id=run-6`);
    expect(links[4]).toHaveAttribute("href", `/research/${instrumentId}?run_id=run-2`);
  });

  it("keeps legacy missing evidence separate from confirmed scope and from an unreadable plan", () => {
    const props = { state: "partial" as const, admission: null, submitting: false, notice: null, replay: true, onRefresh: vi.fn(), onRun: vi.fn() };
    const { rerender } = render(<ResearchPanel {...props} research={researchData()} />);
    expect(screen.getByText(/价格监控 · 缺少可核验的版本信息/)).toBeVisible();
    rerender(<ResearchPanel {...props} research={{ ...researchData(), monitoring_applicability: { price: "applicable", disclosure: "not_applicable" } }} />);
    expect(screen.getByText(/价格监控 · 此版本支持监控，但计划记录暂不可核验/)).toBeVisible();
    expect(screen.getByText(/SEC 公告监控 · 此研究版本未启用这项监控/)).toBeVisible();
  });

  it("mounts after frozen research when provided and leaves legacy payloads unchanged", () => {
    const research = { ...researchData(), monitoring: monitoring() };
    const props = { state: "partial" as const, admission: null, submitting: false, notice: null, replay: true, onRefresh: vi.fn(), onRun: vi.fn() };
    const { rerender } = render(<ResearchPanel {...props} research={research} />);
    expect(screen.getByRole("region", { name: "价格监控记录" })).toBeVisible();
    expect(within(screen.getByRole("region", { name: "价格监控记录" })).getByText(/冻结研究内容保持原样/)).toBeVisible();
    rerender(<ResearchPanel {...props} research={researchData()} />);
    expect(screen.queryByRole("region", { name: "价格监控记录" })).not.toBeInTheDocument();
  });
});

it("keeps the consumed one-time increment separate from input and budget gaps", () => {
  render(<ResearchMonitoring instrumentId={instrumentId} monitoring={monitoring({ trigger_count: 1,
    triggers: [trigger({ status: "blocked", blocked_reason: "one_time_limit", usage_status: "not_started" })],
  })} />);
  fireEvent.click(screen.getByText(/查看最近/));
  expect(screen.getByText("本次仅允许一笔增量研究，名额已使用。")).toBeVisible();
  expect(screen.queryByText("研究输入尚不满足要求。")).not.toBeInTheDocument();
});
