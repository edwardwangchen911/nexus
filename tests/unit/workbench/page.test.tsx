import { act, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import { IntegrationStatusProvider } from "../../../app/lib/integrations/browser";
import { GlobalSystemStatus } from "../../../app/components/global-system-status";
import WorkspacePage, {
  WorkbenchPanel,
  type WorkbenchPageState,
  type WorkbenchPayload,
} from "../../../app/(protected)/workspace/page";
import { agentPaperCycle, cancellableOrder, meta, paperPortfolio } from "../paper/fixtures";
import { managementSummary } from "../paper/management-fixtures";
import { researchPreview } from "../manual-paper/research-fixture";

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

const readyPayload = (): WorkbenchPayload => ({
  data: {
    mode: "internal_paper",
    execution_locked: true,
    loop: {
      status: "online",
      reason_code: null,
      started_at: "2026-08-26T19:20:00Z",
      last_seen_at: "2026-08-26T20:00:00Z",
      stale_after_seconds: 30,
    },
    session: {
      decision_session: "2026-08-26",
      status: "completed",
      cycle_count: 1,
      completed_count: 1,
      last_completed_decision_at: agentPaperCycle.decision_time,
      next_eligible_at: "2026-08-26T20:05:00Z",
      next_eligible_reason: "NEXT_SLOT",
      latest_result_code: "NO_ORDER_REQUIRED",
      execution_locked: true,
    },
    latest_cycle: {
      ...agentPaperCycle,
      status: "completed",
      result_code: "NO_ORDER_REQUIRED",
      order_ids: [],
      candidates: [{ ...agentPaperCycle.candidates[0], stance: "hold", sizing_action: "maintain" }],
    },
    active_orders: [],
    account: {
      portfolio_id: paperPortfolio.portfolio_id,
      currency: "USD",
      initial_capital: paperPortfolio.initial_capital,
      data_state: "READY",
      as_of: paperPortfolio.performance!.as_of,
      nav: paperPortfolio.performance!.nav,
      available_cash: paperPortfolio.performance!.available_cash,
      reserved_cash: paperPortfolio.performance!.reserved_cash,
      market_value: paperPortfolio.performance!.market_value,
      realized_pnl: paperPortfolio.performance!.realized_pnl,
      unrealized_pnl: paperPortfolio.performance!.unrealized_pnl,
    },
    attention: [],
  },
  meta: { ...meta(), schema_version: "1" as const },
});

function stubWorkbenchAndSummary() {
  const workbenchRead = vi.fn(async () => Response.json(readyPayload()));
  const summaryRead = vi.fn<(init?: RequestInit) => Promise<Response>>(async () =>
    Response.json({ data: managementSummary, meta: meta() }));
  vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
    if (String(input) === "/api/v1/workbench/overview") return workbenchRead();
    if (String(input) === "/api/v1/paper/management/portfolio") return summaryRead(init);
    return new Response(null, { status: 404 });
  }));
  return { workbenchRead, summaryRead };
}

const nextSummary = () => Response.json({
  data: {
    ...managementSummary,
    current_target: { ...managementSummary.current_target!, version_seq: 8 },
    occupying_plan: null,
  },
  meta: meta(),
});

const states: Array<[WorkbenchPageState, string]> = [
  ["loading", "正在加载"],
  ["empty", "暂无工作台事实"],
  ["ready", "工作台已更新"],
  ["partial", "部分事实不可用"],
  ["stale", "显示上次数据"],
  ["error", "工作台加载失败"],
  ["forbidden", "无权访问工作台"],
];

describe("decision-first trading workbench", () => {
  it("keeps target and plan in a compact read-only summary", async () => {
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => Response.json(String(input).includes("management/portfolio") ? { data: managementSummary, meta: meta() } : readyPayload())));
    render(<WorkspacePage />);
    const summary = await screen.findByRole("region", { name: "内部模拟目标与计划摘要" });
    await waitFor(() => expect(summary).toHaveTextContent("目标 V7"));
    expect(within(summary).getByRole("link", { name: "查看调整计划" })).toHaveAttribute("href", `/paper?plan=${managementSummary.occupying_plan!.batch_id}`);
    expect(within(summary).queryByRole("table")).not.toBeInTheDocument();
    expect(within(summary).queryByRole("button")).not.toBeInTheDocument();
  });
  it.each(states)("renders the %s state honestly", (state, label) => {
    const hasFacts = ["ready", "partial", "stale"].includes(state);
    render(<WorkbenchPanel state={state} payload={hasFacts ? readyPayload() : null} refreshing={false} onRefresh={vi.fn()} />);

    expect(screen.getByRole("region", { name: "交易工作台页面" })).toHaveAttribute("data-state", state);
    expect(screen.getByRole("status", { name: "工作台状态" })).toHaveTextContent(label);
    expect(screen.getAllByRole("status")).toHaveLength(1);
    if (!hasFacts) expect(screen.queryByText("AAPL")).not.toBeInTheDocument();
  });

  it("shows a completed cycle honestly after terminal orders leave the active list", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Response.json({ data: managementSummary, meta: meta() })));
    const payload = readyPayload();
    payload.data.latest_cycle!.result_code = "PAPER_CYCLE_COMPLETED";
    payload.data.latest_cycle!.order_ids = [cancellableOrder.order_id];
    render(<WorkbenchPanel state="ready" payload={payload} refreshing={false} onRefresh={vi.fn()} />);
    expect(within(screen.getByRole("region", { name: "最新决策" })).getByText("本周期订单已终态")).toBeVisible();
    const orders = screen.getByRole("region", { name: "活动订单" });
    expect(within(orders).getByText("本周期订单已终态")).toBeVisible();
    expect(within(orders).getByRole("link", { name: "查看全部订单" })).toHaveAttribute("href", "/paper#paper-orders-title");
    expect(screen.queryByText("已成交")).not.toBeInTheDocument();
    await waitFor(() => expect(screen.getByRole("region", { name: "内部模拟目标与计划摘要" })).toHaveTextContent("目标 V7"));
  });

  it("leads with the decision and exposes no write controls", () => {
    render(<WorkbenchPanel state="ready" payload={readyPayload()} refreshing={false} onRefresh={vi.fn()} />);

    expect(screen.getByRole("heading", { name: "交易工作台" })).toBeVisible();
    expect(screen.getByText("内部模拟")).toBeVisible();
    expect(screen.getByText("实盘锁定")).toBeVisible();
    expect(screen.getByRole("region", { name: "最新决策" })).toBeVisible();
    expect(screen.getByRole("region", { name: "需要处理" })).toBeVisible();
    expect(screen.getByRole("link", { name: "查看完整决策" })).toHaveAttribute(
      "href",
      `/decisions/${readyPayload().data.latest_cycle?.cycle_id}`,
    );
    expect(screen.queryByRole("button", { name: /运行|停止|批准/ })).not.toBeInTheDocument();
  });

  it("places the current outcome before the explicit activity check", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => new Response(null, { status: 404 })));
    render(<WorkbenchPanel state="ready" payload={readyPayload()} refreshing={false} onRefresh={vi.fn()}
      activityCheck="unchecked" onVerify={vi.fn()} />);
    const readiness = screen.getByRole("region", { name: "运行就绪与阻断" });
    const decision = screen.getByRole("region", { name: "最新决策" });
    const start = screen.getByRole("button", { name: "核验活动与研究限制" });

    expect(decision.compareDocumentPosition(readiness) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(decision.compareDocumentPosition(start) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(screen.queryByRole("region", { name: "开始研究与内部模拟" })).toBeNull();
    await screen.findByText("内部模拟目标与计划摘要暂不可用");
  });

  it("uses the latest saved cycle and its own orders when the current session has no cycle", async () => {
    const payload = readyPayload();
    payload.data.latest_cycle = null;
    const previous = {
      ...agentPaperCycle, decision_session: "2026-08-25", status: "completed", result_code: "PAPER_CYCLE_COMPLETED",
      order_ids: [cancellableOrder.order_id],
    };
    const filled = { ...cancellableOrder, status: "filled", filled_quantity: cancellableOrder.quantity, remaining_quantity: "0" };
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      switch (String(input)) {
        case "/api/v1/workbench/overview": return Response.json(payload);
        case "/api/v1/paper/cycles/latest": return Response.json({ data: previous, meta: meta() });
        case `/api/v1/paper/cycles/${previous.cycle_id}`: return Response.json({ data: { cycle: previous, orders: [filled] }, meta: meta() });
        default: return new Response(null, { status: 404 });
      }
    });
    vi.stubGlobal("fetch", fetchMock);
    render(<WorkspacePage />);
    const decision = within(await screen.findByRole("region", { name: "最新决策" }));
    expect(await decision.findByText("历史记录")).toBeVisible();
    expect(decision.getByText("交易日 2026-08-25")).toBeVisible();
    expect(decision.getByText("已成交")).toBeVisible();
    expect(decision.getByRole("link", { name: "查看完整决策" })).toHaveAttribute("href", `/decisions/${previous.cycle_id}`);
    expect(screen.getByRole("region", { name: "运行就绪与阻断" })).toHaveTextContent("2026-08-26 交易日");
  });

  it("leads with the saved trading day, the number deferred, and the absence of paper orders", async () => {
    const payload = readyPayload();
    payload.data.latest_cycle = null;
    const saved = {
      ...agentPaperCycle, decision_session: "2026-08-25", status: "completed",
      result_code: "PORTFOLIO_ASSESSMENT_DEFERRED", order_ids: [],
    };
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => String(input) === "/api/v1/workbench/overview"
      ? Response.json(payload)
      : String(input) === "/api/v1/paper/cycles/latest"
      ? Response.json({ data: saved, meta: meta() })
      : new Response(null, { status: 404 })));
    render(<WorkspacePage />);
    const decision = within(await screen.findByRole("region", { name: "最新决策" }));
    expect(await decision.findByText("1 只标的暂缓")).toBeVisible();
    expect(decision.getByText("交易日 2026-08-25")).toBeVisible();
    expect(decision.getByText("未生成模拟订单")).toBeVisible();
    expect(decision.queryByRole("list", { name: "决策候选" })).not.toBeInTheDocument();
  });

  it("reads saved history when the overview fails without masking its error", async () => {
    const saved = {
      ...agentPaperCycle, decision_session: "2026-08-25", status: "completed",
      result_code: "PORTFOLIO_ASSESSMENT_DEFERRED", order_ids: [],
    };
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => String(input) === "/api/v1/workbench/overview"
      ? new Response(null, { status: 500 })
      : String(input) === "/api/v1/paper/cycles/latest"
      ? Response.json({ data: saved, meta: meta() })
      : new Response(null, { status: 404 }));
    vi.stubGlobal("fetch", fetchMock);
    render(<WorkspacePage />);
    const decision = within(await screen.findByRole("region", { name: "最新决策" }));
    expect(await decision.findByText("交易日 2026-08-25")).toBeVisible();
    expect(decision.getByText("未生成模拟订单")).toBeVisible();
    expect(decision.getByText("已保存记录")).toBeVisible();
    expect(screen.getByRole("status", { name: "工作台状态" })).toHaveTextContent("工作台加载失败");
    expect(screen.queryByRole("region", { name: "运行就绪与阻断" })).not.toBeInTheDocument();
  });

  it.each([[404, "尚无已保存的决策记录"], [503, "最近决策暂不可读取"]] as const)(
    "distinguishes the archive response %s from a saved outcome",
    async (status, message) => {
      const payload = readyPayload();
      payload.data.latest_cycle = null;
      vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => String(input) === "/api/v1/workbench/overview"
        ? Response.json(payload)
        : new Response(null, { status: String(input) === "/api/v1/paper/cycles/latest" ? status : 404 })));
      render(<WorkspacePage />);
      const decision = within(await screen.findByRole("region", { name: "最新决策" }));
      expect(await decision.findByText(message, { exact: true })).toBeVisible();
      expect(decision.queryByRole("link", { name: "查看完整决策" })).not.toBeInTheDocument();
    },
  );

  it("distinguishes offline, unknown, no-order, and result-unknown states", () => {
    const offline = readyPayload();
    offline.data.loop.status = "offline";
    offline.data.loop.reason_code = "HEARTBEAT_STALE";
    offline.data.attention = [{
      kind: "service", severity: "warning", title_code: "AGENT_PAPER_LOOP_OFFLINE",
      reason_code: "HEARTBEAT_STALE", safe_action: "wait", href: "/settings",
    }];
    const { rerender } = render(<WorkbenchPanel state="ready" payload={offline} refreshing={false} onRefresh={vi.fn()} />);
    expect(screen.getAllByText("循环离线").length).toBeGreaterThan(0);
    expect(screen.getAllByText("无需下单").length).toBeGreaterThan(0);

    const unknown = readyPayload();
    unknown.data.loop.status = "unknown";
    unknown.data.loop.reason_code = "HEARTBEAT_MISSING";
    unknown.data.latest_cycle = { ...unknown.data.latest_cycle!, status: "partially_filled", order_ids: [] };
    unknown.data.attention = [{
      kind: "execution", severity: "critical", title_code: "PAPER_ORDER_RECONCILING",
      reason_code: "ORDER_RESULT_UNKNOWN", safe_action: "verify_original_result", href: "/paper",
      cycle_id: unknown.data.latest_cycle.cycle_id,
    }];
    rerender(<WorkbenchPanel state="ready" payload={unknown} refreshing={false} onRefresh={vi.fn()} />);
    expect(screen.getByText("循环状态未知")).toBeVisible();
    expect(screen.getAllByText("结果未知").length).toBeGreaterThan(0);
    expect(screen.getByRole("link", { name: "核对原操作结果" })).toHaveAttribute("href", "/paper");
    expect(screen.queryByRole("button", { name: /重试/ })).not.toBeInTheDocument();
  });

  it("loads through GET only", async () => {
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      void input;
      void init;
      return Response.json(readyPayload());
    });
    vi.stubGlobal("fetch", fetchMock);
    render(<WorkspacePage />);

    expect(await screen.findByText("概览已就绪")).toBeVisible();
    expect(fetchMock).toHaveBeenCalledWith("/api/v1/workbench/overview", expect.objectContaining({ cache: "no-store" }));
    for (const [, init] of fetchMock.mock.calls) {
      expect((init as RequestInit | undefined)?.method ?? "GET").toBe("GET");
      expect((init as RequestInit | undefined)?.signal).toBeInstanceOf(AbortSignal);
    }
  });

  it("blocks duplicate refreshes during the first read and permits refresh after failure", async () => {
    const firstRead = Promise.withResolvers<Response>();
    const workbenchRead = vi.fn()
      .mockReturnValueOnce(firstRead.promise)
      .mockResolvedValueOnce(Response.json(readyPayload()));
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) =>
      String(input) === "/api/v1/workbench/overview" ? workbenchRead() : new Response(null, { status: 404 })));
    render(<WorkspacePage />);
    const refresh = screen.getByRole("button", { name: "刷新工作台" });
    await waitFor(() => expect(workbenchRead).toHaveBeenCalledTimes(1));
    expect(refresh).toBeDisabled();
    fireEvent.click(refresh);
    expect(workbenchRead).toHaveBeenCalledTimes(1);
    firstRead.resolve(new Response(null, { status: 503 }));
    expect(await screen.findByText("工作台加载失败")).toBeVisible();
    expect(refresh).toBeEnabled();
    fireEvent.click(refresh);
    expect(await screen.findByText("概览已就绪")).toBeVisible();
    expect(workbenchRead).toHaveBeenCalledTimes(2);
  });

  const timeoutStates = [
    ["degraded", "SYNTHESIS_TIMEOUT_WAITING", "存活，暂停接单", "暂停研究、通知和 SEC 检查"],
    ["degraded", "SYNTHESIS_TIMEOUT_SEC_ONLY", "只读 SEC 监控", "研究接单与通知仍暂停"],
    ["offline", "SYNTHESIS_TIMEOUT_STOPPED", "循环离线", "已记录宿主结束，等待维护"],
  ] as const;

  it.each(timeoutStates)("shows the saved %s host state for %s", async (status, reason, label, detail) => {
    const payload = readyPayload();
    payload.data.loop.status = status;
    payload.data.loop.reason_code = reason;
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) =>
      String(input) === "/api/v1/workbench/overview" ? Response.json(payload) : new Response(null, { status: 404 })));
    render(<WorkspacePage />);
    expect(await screen.findByText("概览已就绪")).toBeVisible();
    expect(screen.getByRole("region", { name: "运行模式" })).toHaveTextContent(label);
    const readiness = screen.getByRole("region", { name: "运行就绪与阻断" });
    expect(within(readiness).getByText(detail, { exact: false })).toBeVisible();
    expect(readiness).toHaveTextContent("费用仍未知");
    expect(readiness).not.toHaveTextContent(/核验待处理请求后恢复接单|当前无法确认循环心跳/);
    expect(screen.getByText("实盘锁定")).toBeVisible();
  });

  it.each(timeoutStates.flatMap(([validStatus, reason]) =>
    (["online", "offline", "degraded", "unknown"] as const)
      .filter((status) => status !== validStatus)
      .map((status) => [status, reason] as const)
  ))("rejects incompatible host status %s for %s", async (status, reason) => {
    const payload = readyPayload();
    payload.data.loop.status = status;
    payload.data.loop.reason_code = reason;
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) =>
      String(input) === "/api/v1/workbench/overview" ? Response.json(payload) : new Response(null, { status: 404 })));
    render(<WorkspacePage />);
    expect(await screen.findByText("工作台加载失败")).toBeVisible();
    expect(screen.queryByRole("region", { name: "运行模式" })).not.toBeInTheDocument();
  });

  it("accepts a fresh capture-only host and displays its intake hold", async () => {
    const payload = readyPayload();
    payload.data.loop.status = "degraded";
    payload.data.loop.reason_code = "RESEARCH_SETTLEMENT_HOLD";
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => (
      String(input) === "/api/v1/workbench/overview"
        ? Response.json(payload)
        : Response.json({ data: managementSummary, meta: meta() })
    )));
    render(<WorkspacePage />);

    expect(await screen.findByText("只读 SEC 监控")).toBeVisible();
    expect(screen.getByText("宿主在线，按有效时段检查 SEC。付费研究暂停。新公告能否推送取决于单独的通知许可。")).toBeVisible();
    expect(screen.queryByText(/完整核验待处理请求后恢复接单|历史用量仍待结算/)).not.toBeInTheDocument();
    expect(screen.getByText("实盘锁定")).toBeVisible();
  });

  it("retains valid facts when refresh fails and marks them stale", async () => {
    const { workbenchRead, summaryRead } = stubWorkbenchAndSummary();
    render(<WorkspacePage />);
    expect(await screen.findByText("AAPL")).toBeVisible();
    await waitFor(() => expect(screen.getByRole("region", { name: "内部模拟目标与计划摘要" })).toHaveTextContent("目标 V7"));

    workbenchRead.mockResolvedValueOnce(Response.json({ error: { code: "UNAVAILABLE" } }, { status: 503 }));
    fireEvent.click(screen.getByRole("button", { name: "刷新工作台" }));
    await waitFor(() => expect(screen.getByRole("region", { name: "交易工作台页面" })).toHaveAttribute("data-state", "stale"));
    expect(workbenchRead).toHaveBeenCalledTimes(2);
    expect(summaryRead).toHaveBeenCalledTimes(1);
    expect(screen.getByText("目标 V7 · 生效")).toBeVisible();
    expect(screen.getByText("AAPL")).toBeVisible();
    expect(screen.getByRole("status", { name: "工作台状态" })).toHaveTextContent("显示上次数据");
  });

  it("distinguishes a stale saved account from a failed refresh and clears both on recovery", async () => {
    const { workbenchRead } = stubWorkbenchAndSummary();
    const snapshot = readyPayload();
    snapshot.data.account!.data_state = "STALE";
    workbenchRead.mockResolvedValueOnce(Response.json(snapshot))
      .mockResolvedValueOnce(new Response(null, { status: 503 }));
    render(<WorkspacePage />);
    const announcement = () => screen.getByRole("status", { name: "工作台状态" });
    const refresh = () => fireEvent.click(screen.getByRole("button", { name: "刷新工作台" }));
    expect(await screen.findByText("账户快照已过期")).toBeVisible();
    expect(announcement()).toHaveTextContent("本次读取成功，账户估值仍来自上次快照。");
    expect(announcement()).not.toHaveTextContent("请核对服务状态");
    expect(screen.getByRole("region", { name: "交易工作台页面" })).toHaveAttribute("data-state", "stale");
    refresh();
    await waitFor(() => expect(announcement()).toHaveTextContent("显示上次数据"));
    expect(announcement()).not.toHaveTextContent("本次读取成功");
    refresh();
    await waitFor(() => expect(announcement()).toHaveTextContent("概览已就绪"));
    expect(announcement()).not.toHaveTextContent("已过期");
    expect(workbenchRead).toHaveBeenCalledTimes(3);
  });

  it("replaces the target and plan only after the workbench refresh succeeds", async () => {
    const { workbenchRead, summaryRead } = stubWorkbenchAndSummary();
    const main = Promise.withResolvers<Response>();
    const summary = Promise.withResolvers<Response>();
    render(<WorkspacePage />);
    expect(await screen.findByText("目标 V7 · 生效")).toBeVisible();
    workbenchRead.mockReturnValueOnce(main.promise);
    summaryRead.mockReturnValueOnce(summary.promise);
    fireEvent.click(screen.getByRole("button", { name: "刷新工作台" }));
    expect(screen.getByText("目标 V7 · 生效")).toBeVisible();
    expect(summaryRead).toHaveBeenCalledTimes(1);
    main.resolve(Response.json(readyPayload()));
    expect(await screen.findByText("正在读取内部模拟目标与计划")).toBeVisible();
    expect(screen.queryByText("目标 V7 · 生效")).not.toBeInTheDocument();
    expect(screen.queryByRole("link", { name: "查看调整计划" })).not.toBeInTheDocument();
    summary.resolve(nextSummary());
    expect(await screen.findByText("目标 V8 · 生效")).toBeVisible();
    expect(screen.getByText("暂无资源占用计划")).toBeVisible();
    expect(summaryRead).toHaveBeenCalledTimes(2);
  });

  it("discards an unavailable target summary and recovers on the next successful refresh", async () => {
    const { summaryRead } = stubWorkbenchAndSummary();
    render(<WorkspacePage />);
    expect(await screen.findByText("目标 V7 · 生效")).toBeVisible();
    summaryRead.mockResolvedValueOnce(new Response(null, { status: 503 }));
    fireEvent.click(screen.getByRole("button", { name: "刷新工作台" }));
    expect(await screen.findByText("内部模拟目标与计划摘要暂不可用")).toBeVisible();
    expect(screen.queryByText("目标 V7 · 生效")).not.toBeInTheDocument();
    expect(screen.getByText("概览已就绪")).toBeVisible();
    summaryRead.mockResolvedValueOnce(nextSummary());
    fireEvent.click(screen.getByRole("button", { name: "刷新工作台" }));
    expect(await screen.findByText("目标 V8 · 生效")).toBeVisible();
    expect(summaryRead).toHaveBeenCalledTimes(3);
  });

  it("ignores a late target summary from a superseded workbench read", async () => {
    const { summaryRead } = stubWorkbenchAndSummary();
    const old = Promise.withResolvers<Response>();
    summaryRead.mockReturnValueOnce(old.promise).mockResolvedValueOnce(nextSummary());
    render(<WorkspacePage />);
    await waitFor(() => expect(summaryRead).toHaveBeenCalledTimes(1));
    fireEvent.click(screen.getByRole("button", { name: "刷新工作台" }));
    expect(await screen.findByText("目标 V8 · 生效")).toBeVisible();
    expect(summaryRead.mock.calls[0][0]?.signal?.aborted).toBe(true);
    await act(async () => { old.resolve(Response.json({ data: managementSummary, meta: meta() })); });
    expect(screen.getByText("目标 V8 · 生效")).toBeVisible();
    expect(screen.queryByText("目标 V7 · 生效")).not.toBeInTheDocument();
  });

  it("clears facts after a forbidden response", async () => {
    const { workbenchRead, summaryRead } = stubWorkbenchAndSummary();
    render(<WorkspacePage />);
    expect(await screen.findByText("AAPL")).toBeVisible();
    expect(await screen.findByText("目标 V7 · 生效")).toBeVisible();

    workbenchRead.mockResolvedValueOnce(Response.json({ error: { code: "FORBIDDEN" } }, { status: 403 }));
    fireEvent.click(screen.getByRole("button", { name: "刷新工作台" }));
    expect(await screen.findByText("无权访问工作台")).toBeVisible();
    expect(screen.queryByText("AAPL")).not.toBeInTheDocument();
    expect(screen.queryByRole("region", { name: "内部模拟目标与计划摘要" })).not.toBeInTheDocument();
    expect(summaryRead).toHaveBeenCalledTimes(1);
  });

  it("rejects malformed responses instead of guessing partial data", async () => {
    const malformed = readyPayload() as unknown as { data: Record<string, unknown>; meta: unknown };
    delete (malformed.data.loop as Record<string, unknown>).reason_code;
    vi.stubGlobal("fetch", vi.fn(async () => Response.json(malformed)));
    render(<WorkspacePage />);

    expect(await screen.findByText("工作台加载失败")).toBeVisible();
    expect(screen.queryByText("AAPL")).not.toBeInTheDocument();
  });

  it("shows active orders and account facts without hiding units", () => {
    const payload = readyPayload();
    payload.data.latest_cycle = agentPaperCycle;
    payload.data.active_orders = [cancellableOrder];
    render(<WorkbenchPanel state="ready" payload={payload} refreshing={false} onRefresh={vi.fn()} />);

    const orders = screen.getByRole("region", { name: "活动订单" });
    expect(within(orders).getByText("AAPL")).toBeVisible();
    expect(orders).toHaveTextContent("2 / 5");
    const account = screen.getByRole("region", { name: "账户概况（内部模拟）" });
    expect(account).toHaveTextContent("USD 10,000");
    expect(screen.getByRole("link", { name: "查看账户与持仓" })).toHaveAttribute("href", "/portfolio");
  });
});

it("explains readiness, compatibility, and adjacent-cycle changes without new actions", () => {
  const payload = readyPayload();
  payload.data.readiness = {
    stage: "agent", blocker: "research_not_actionable", reason_code: "RESEARCH_OUTPUT_NOT_ACTIONABLE",
    previous_cycle_id: agentPaperCycle.cycle_id, changes: ["blocker", "result"],
  };
  payload.data.compatibility = {
    status: "incompatible", expected_process_version: "agent-paper-loop-v1",
    release_status: "mismatching", expected_release_revision: "a".repeat(40),
    expected_migration_head: "0064_prompt_release_channel", reported_process_version: "old-loop",
    reported_release_revision: "b".repeat(40),
    reported_migration_head: "0061_agent_paper_job_isolation", database_migration_heads: ["0064_prompt_release_channel"],
  };
  render(<WorkbenchPanel state="ready" payload={payload} refreshing={false} onRefresh={vi.fn()} />);
  const readiness = screen.getByRole("region", { name: "运行就绪与阻断" });
  expect(readiness).toHaveTextContent("研究未通过交易准入");
  expect(readiness).toHaveTextContent("服务运行的代码提交与当前 API 不一致");
  expect(readiness).toHaveTextContent("aaaaaaaaaaaa");
  expect(readiness).toHaveTextContent("bbbbbbbbbbbb");
  expect(readiness).toHaveTextContent("old-loop");
  expect(readiness).toHaveTextContent("阻断分类、结果代码");
  expect(readiness).toHaveTextContent("下一可运行时段");
  expect(within(readiness).queryByRole("button")).not.toBeInTheDocument();
});

it("preserves unknown readiness for an older server and unknown next time", () => {
  const payload = readyPayload();
  payload.data.session.next_eligible_at = null;
  payload.data.session.next_eligible_reason = "CURRENT_CYCLE_IN_PROGRESS";
  render(<WorkbenchPanel state="ready" payload={payload} refreshing={false} onRefresh={vi.fn()} />);
  const readiness = screen.getByRole("region", { name: "运行就绪与阻断" });
  expect(readiness).toHaveTextContent("当前服务尚未提供运行解释");
  expect(readiness).toHaveTextContent("当前周期结束后再判断");
  expect(readiness).toHaveTextContent("兼容状态未知");
});

it("rejects malformed readiness instead of rendering an invented phase", async () => {
  const payload = readyPayload();
  Object.assign(payload.data, { readiness: { stage: "auto_trade", blocker: "none", changes: null } });
  vi.stubGlobal("fetch", vi.fn().mockResolvedValue(Response.json(payload)));
  render(<WorkspacePage />);
  await waitFor(() => expect(screen.getByRole("status", { name: "工作台状态" })).toHaveTextContent("工作台加载失败"));
  expect(screen.queryByRole("region", { name: "运行就绪与阻断" })).not.toBeInTheDocument();
});

const frozenActivity = () => ({ read_at: "2026-10-23T08:00:00Z", read_status: "complete", scopes: [{
  mode: "research_and_paper", today_registered: 1, today_started: 0, registration_date: "2026-10-23", decision_session: "2026-10-23",
  selection: "active", request_id: "00000000-0000-4000-8000-000000000001", cycle_id: null, requested_at: "2026-10-23T07:00:00Z",
  status: "preparing", reason_code: null, trigger: "manual", historical: false, occupancy: "not_indicated",
  portfolio_status: "awaiting_cycle", portfolio_reason_code: null, href: null, candidates: [],
}] });

it.each([
  ["CURRENT_SLOT", "当前定时启动区间"], ["NEXT_SLOT", "下一定时启动区间"], ["SESSION_OPEN", "本交易日定时启动时点"],
] as const)("describes %s as the producer's scheduled window", (reason, label) => {
  const payload = readyPayload();
  payload.data.session.next_eligible_reason = reason;
  render(<WorkbenchPanel state="ready" payload={payload} refreshing={false} onRefresh={vi.fn()} />);
  const readiness = screen.getByRole("region", { name: "运行就绪与阻断" });
  expect(readiness).toHaveTextContent(label);
  expect(readiness).not.toHaveTextContent("五分钟槽");
  expect(readiness).not.toHaveTextContent("开盘时间");
});

it("explains the saved precycle quote failure without inventing an OAuth cause or retry action", () => {
  const payload = readyPayload();
  payload.data.latest_cycle = null;
  payload.data.readiness = {
    stage: "data", blocker: "data_missing", reason_code: "SCHWAB_L1_INCOMPLETE",
    previous_cycle_id: null, changes: [],
  };
  render(<WorkbenchPanel state="ready" payload={payload} refreshing={false} onRefresh={vi.fn()} />);
  const readiness = screen.getByRole("region", { name: "运行就绪与阻断" });
  expect(within(readiness).getByText(/自动启动时行情准备失败，本轮未创建研究周期/)).toBeVisible();
  expect(readiness).toHaveTextContent("不能据此推断授权过期或行情源的具体原因");
  expect(within(readiness).queryByRole("button")).not.toBeInTheDocument();
  expect(readiness).not.toHaveTextContent("invalid_grant");
});

it("explains the saved precycle risk-input rejection without assuming a provider outcome", () => {
  const payload = readyPayload();
  payload.data.latest_cycle = null;
  payload.data.readiness = {
    stage: "unknown", blocker: "unknown", reason_code: "RISK_INPUT_REQUIRED",
    previous_cycle_id: null, changes: [],
  };
  render(<WorkbenchPanel state="ready" payload={payload} refreshing={false} onRefresh={vi.fn()} />);
  const readiness = screen.getByRole("region", { name: "运行就绪与阻断" });
  expect(readiness).toHaveTextContent("本轮启动未能核验所需风控资料，尚未创建研究周期。");
  expect(readiness).not.toHaveTextContent("Nasdaq");
  expect(within(readiness).queryByRole("button")).not.toBeInTheDocument();
});

describe("workbench on-demand activity", () => {
  function stage(preview: Response, full: Promise<Response>, receipt?: Response) {
    const summary = vi.fn(async () => Response.json({ data: managementSummary, meta: meta() }));
    const reads = vi.fn(() => full);
    const reviews = vi.fn(async () => new Response(null, { status: 503 }));
    const first = vi.fn(async () => preview);
    const fetchMock = vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
      if (init?.method && init.method !== "GET") throw new Error("Unexpected write");
      switch (String(input)) {
        case "/api/v1/paper/manual-requests": return Promise.resolve(receipt ?? new Response(null, { status: 404 }));
        case "/api/v1/workbench/overview": return first();
        case "/api/v1/workbench": return reads();
        case "/api/v1/workbench/review": return reviews();
        case "/api/v1/paper/management/portfolio": return summary();
        default: return Promise.resolve(new Response(null, { status: 404 }));
      }
    });
    vi.stubGlobal("fetch", fetchMock);
    const view = render(<WorkspacePage />);
    return { ...view, first, reads, reviews, summary, fetchMock };
  }

  const verify = async () => fireEvent.click(await screen.findByRole("button", { name: "核验活动与研究限制" }));
  const refresh = () => fireEvent.click(screen.getByRole("button", { name: "刷新工作台" }));
  const entry = () => screen.queryByRole("region", { name: "开始研究与内部模拟" });
  const idle = () => ({
    ...frozenActivity(),
    scopes: ["research_and_paper", "research_only", "research_and_monitor"].map(mode => ({
      ...frozenActivity().scopes[0], mode, selection: "none", request_id: null, requested_at: null, status: null, trigger: null,
    })),
  });
  function fullRead(activity: unknown, payload = readyPayload()) {
    return Response.json({ ...payload, data: { ...payload.data, activity } });
  }

  it.each([
    ["ASTRA_NO_RELOAD_UNCONFIRMED", "本机自动充值关闭证明缺失", "更新不会解封已领取的任务"],
    ["ASTRA_SUBSCRIPTION_UNCONFIRMED", "暂时无法确认 Astra 订阅", "登录状态和可用额度"],
  ] as const)("shows %s without replaying research", async (reason, detail, action) => {
    const payload = readyPayload();
    payload.data.loop.status = "degraded";
    payload.data.loop.reason_code = reason;
    const { fetchMock, reads } = stage(Response.json(payload), Promise.resolve(fullRead(idle(), payload)));
    expect(await screen.findByText("宿主心跳在线，研究暂停")).toBeVisible();
    const diagnostic = screen.getByRole("region", { name: "运行就绪与阻断" });
    expect(screen.getByText(content => content.includes(detail))).toBeVisible();
    expect(diagnostic).toHaveTextContent(action);
    expect(diagnostic).toHaveTextContent("行情和 SEC 监控仍按原规则运行，实际结果以回执为准");
    expect(diagnostic).toHaveTextContent("不会自动切换到 API，也不会重放旧任务");
    expect(diagnostic.textContent?.includes("核验自动充值.command")).toBe(reason === "ASTRA_NO_RELOAD_UNCONFIRMED");
    expect(screen.getByText("实盘锁定")).toBeVisible();
    expect(reads).not.toHaveBeenCalled();
    await verify();
    expect(await screen.findByText(/Astra 研究暂停。请查看本轮运行说明/)).toBeVisible();
    expect(entry()).toBeNull();
    expect(reads).toHaveBeenCalledTimes(1);
    expect(fetchMock.mock.calls.every(([, init]) => (init?.method ?? "GET") === "GET")).toBe(true);
  });

  it.each(["online", "unknown", "offline", "degraded"] as const)("requires a valid Astra paused heartbeat for %s", async status => {
    const payload = readyPayload();
    payload.data.loop.status = status;
    payload.data.loop.reason_code = "ASTRA_NO_RELOAD_UNCONFIRMED";
    if (status === "degraded") payload.data.loop.last_seen_at = null;
    vi.stubGlobal("fetch", vi.fn(async () => Response.json(payload)));
    render(<WorkspacePage />);
    expect(await screen.findByText("工作台加载失败")).toBeVisible();
    expect(screen.queryByText("宿主心跳在线，研究暂停")).not.toBeInTheDocument();
  });

  it("blocks new submissions after research process loss while keeping original readback", async () => {
    const key = "nexus-manual-paper-attempt-v1";
    const old = JSON.stringify({ key: "original-unknown", mode: "research_only" });
    sessionStorage.setItem(key, old);
    try {
      const payload = readyPayload();
      payload.meta.as_of = new Date().toISOString();
      payload.data.research_preview = researchPreview(payload.meta.as_of);
      payload.data.loop.status = "degraded";
      payload.data.loop.reason_code = "RESEARCH_PROCESS_UNAVAILABLE";
      payload.data.recent_requests = [{ request_id: "r1", mode: "research_only", status: "unknown", requested_at: payload.meta.as_of, cycle_id: null }];
      const { fetchMock, reads, reviews } = stage(Response.json(payload), Promise.resolve(fullRead(idle(), payload)), Response.json({ data: null }));
      expect(await screen.findByText("宿主心跳在线，研究暂停")).toBeVisible();
      const diagnostic = screen.getByRole("region", { name: "运行就绪与阻断" });
      expect(diagnostic).toHaveTextContent("研究进程失联");
      expect(diagnostic).toHaveTextContent("行情和 SEC 监控按原权限独立核验");
      expect(diagnostic).toHaveTextContent("在途研究结果尚未确认");
      expect(diagnostic).not.toHaveTextContent(/自动充值|订阅|重新提交|行情和 SEC 监控仍按原规则运行/);
      expect(screen.getByText("实盘锁定")).toBeVisible();
      await screen.findByText(/未读取到持久化回执/);
      reviews.mockResolvedValueOnce(reviewed({}, payload.meta.as_of));
      await review();
      await screen.findByRole("region", { name: "增量复核结果" });
      expect(screen.getByRole("button", { name: "核对原请求" })).toBeEnabled();
      expect(reads).not.toHaveBeenCalled();
      await verify();
      expect(await screen.findByText(/研究进程失联，已暂停新研究。仍可核对原请求/)).toBeVisible();
      expect(screen.getByRole("button", { name: "核对原请求" })).toBeEnabled();
      expect(screen.queryByRole("dialog")).toBeNull();
      for (const button of screen.queryAllByRole("button", { name: /^(仅研究|研究并持续监控|研究并内部模拟)$/ })) {
        expect(button).toBeDisabled();
      }
      fireEvent.click(screen.getByText("查看历史活动"));
      expect(screen.getByText("结果待核对")).toBeVisible();
      expect(reads).toHaveBeenCalledTimes(1);
      expect(fetchMock.mock.calls.every(([, init]) => (init?.method ?? "GET") === "GET")).toBe(true);
      expect(sessionStorage.getItem(key)).toBe(old);
    } finally {
      sessionStorage.removeItem(key);
    }
  });

  it("revokes a previously verified budget when the research process disconnects", async () => {
    const payload = readyPayload();
    payload.meta.as_of = new Date().toISOString();
    payload.data.research_preview = researchPreview(payload.meta.as_of);
    const lost = structuredClone(payload);
    lost.data.loop.status = "degraded";
    lost.data.loop.reason_code = "RESEARCH_PROCESS_UNAVAILABLE";
    const { fetchMock } = stage(Response.json(payload), Promise.resolve(fullRead(idle(), lost)));
    await verify();
    expect(await screen.findByText(/研究进程失联，已暂停新研究。仍可核对原请求/)).toBeVisible();
    expect(entry()).toBeNull();
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(fetchMock.mock.calls.every(([, init]) => (init?.method ?? "GET") === "GET")).toBe(true);
  });

  it("separates snapshot and request times without reading again on expand or collapse", async () => {
    const payload = readyPayload();
    payload.meta.as_of = "2026-08-26T20:00:01Z";
    const requestedAt = "2026-08-26T13:20:00Z";
    const rows = [{ request_id: "r1", mode: "research_only", status: "unknown", requested_at: requestedAt, cycle_id: null }];
    const { reads, fetchMock } = stage(Response.json({ ...payload, data: { ...payload.data, recent_requests: rows } }), Promise.resolve(fullRead(idle())));
    const summary = await screen.findByText("查看历史活动");
    expect(summary).toHaveTextContent("手动请求 · 读取于 2026-08-27 04:00:01 北京时间");
    expect(summary).not.toHaveTextContent("最近手动请求");
    const count = fetchMock.mock.calls.length;
    fireEvent.click(summary);
    const requestTime = screen.getByText("2026-08-26 21:20:00 北京时间");
    expect(requestTime).toBeVisible();
    expect(requestTime).toHaveAttribute("datetime", requestedAt);
    expect(screen.getByText("结果待核对")).toBeVisible();
    expect(screen.queryByRole("link", { name: "查看原周期" })).toBeNull();
    fireEvent.click(summary);
    expect(fetchMock.mock.calls.length).toBe(count);
    expect(reads).not.toHaveBeenCalled();
    expect(entry()).toBeNull();
  });

  const review = async () => fireEvent.click(await screen.findByRole("button", { name: "增量复核活动" }));
  const result = () => screen.queryByRole("region", { name: "增量复核结果" });
  const reviewed = (changes: object = {}, asOf = meta().as_of) => Response.json({
    data: {
      portfolio_id: paperPortfolio.portfolio_id, mode: "incremental", observed_at: asOf,
      originals_verified_at: "2026-08-25T14:37:23Z", historical_originals_rechecked: false,
      execution_locked: true, can_start: false, scopes: [
        { mode: "research_and_paper", selection: "historical", occupancy: "released" },
        { mode: "research_only", selection: "ambiguous", occupancy: "unverified" },
        { mode: "research_and_monitor", selection: "historical_unresolved", occupancy: "unresolved" },
      ], ...changes,
    }, meta: { ...meta(), as_of: asOf },
  });

  it("shows unresolved scopes first, separates observation and historical verification, and makes one read", async () => {
    const pending = Promise.withResolvers<Response>();
    const { reviews, reads, fetchMock, summary } = stage(Response.json(readyPayload()), Promise.resolve(fullRead(idle())));
    reviews.mockReturnValueOnce(pending.promise);
    await screen.findByText("概览已就绪");
    expect(reviews).not.toHaveBeenCalled();
    await review();
    await review();
    expect(screen.getByRole("button", { name: "核验活动与研究限制" })).toBeDisabled();
    expect(reviews).toHaveBeenCalledTimes(1);
    expect(fetchMock).toHaveBeenCalledWith("/api/v1/workbench/review", expect.objectContaining({ cache: "no-store" }));
    pending.resolve(reviewed());
    const panel = await screen.findByRole("region", { name: "增量复核结果" });
    const rows = within(panel).getAllByRole("listitem");
    expect(rows[0]).toHaveTextContent("历史未决 · 占用未解除");
    expect(rows[1]).toHaveTextContent("多个对象待核对 · 占用待核验");
    expect(rows[2]).toHaveTextContent("已解除执行占用");
    expect(panel).toHaveTextContent("本次观察2026-08-27 04:00:01 北京时间");
    expect(panel).toHaveTextContent("沿用的历史原件完整核验2026-08-25 22:37:23 北京时间");
    expect(panel).toHaveTextContent("无法确认当前正文，不能据此启动新研究");
    expect(reads).not.toHaveBeenCalled();
    expect(summary).toHaveBeenCalledTimes(1);
    expect(entry()).toBeNull();
  });

  it("asks for a separate full check when the historical verification is unavailable", async () => {
    const { reviews, reads } = stage(Response.json(readyPayload()), Promise.resolve(fullRead(idle())));
    reviews.mockResolvedValueOnce(reviewed({ mode: "full_required", scopes: [], originals_verified_at: null }));
    await review();
    expect(await screen.findByText(/需完整核验。没有可沿用/)).toBeVisible();
    expect(result()).toHaveTextContent("无可用记录");
    expect(result()?.querySelector("ul")).toBeNull();
    expect(reads).not.toHaveBeenCalled();
    expect(entry()).toBeNull();
    await verify();
    expect(result()).toBeNull();
    expect(await screen.findByRole("region", { name: "本轮运行与研究限制" })).toBeVisible();
    expect(reads).toHaveBeenCalledTimes(1);
  });

  it.each(["success", "refusal", "assertion", "expired", "wrong account", "full body"] as const)(
    "immediately discards full authority and activity when reviewing, including %s", async outcome => {
      const payload = readyPayload();
      payload.meta.as_of = new Date().toISOString();
      payload.data.research_preview = researchPreview(payload.meta.as_of);
      const { reviews, reads } = stage(Response.json(readyPayload()), Promise.resolve(fullRead(idle(), payload)));
      await verify();
      await waitFor(() => expect(screen.getByRole("button", { name: "研究并持续监控" })).toBeEnabled());
      const pending = Promise.withResolvers<Response>();
      reviews.mockReturnValueOnce(pending.promise);
      await review();
      expect(entry()).toBeNull();
      expect(screen.queryByRole("region", { name: "本轮运行与研究限制" })).toBeNull();
      const changes = outcome === "wrong account" ? { portfolio_id: "0198f7a0-1111-7777-8111-111111111122" }
        : outcome === "assertion" ? { can_start: true } : {
          scopes: idle().scopes.map(({ mode }) => ({ mode, selection: "historical", occupancy: "released" })),
        };
      pending.resolve(outcome === "refusal" ? new Response(null, { status: 503 })
        : outcome === "full body" ? fullRead(idle(), payload)
          : reviewed(changes, outcome === "expired" ? "2026-08-25T15:00:00Z" : payload.meta.as_of));
      if (outcome === "success") {
        const panel = await screen.findByRole("region", { name: "增量复核结果" });
        expect(panel).not.toHaveTextContent(/无未决|允许启动/);
        expect(screen.getByText(/本次仅复核活动/)).toBeVisible();
      } else expect(await screen.findByText(/增量复核失败/)).toBeVisible();
      expect(entry()).toBeNull();
      expect(screen.queryByRole("region", { name: "本轮运行与研究限制" })).toBeNull();
      expect(reads).toHaveBeenCalledTimes(1);
    },
  );

  it("rejects a successful response older than the last review, even on the full route", async () => {
    const { reviews } = stage(Response.json(readyPayload()), Promise.resolve(fullRead(idle())));
    reviews.mockResolvedValueOnce(reviewed({}, "2026-08-26T20:00:01.000001Z"));
    await review();
    await screen.findByRole("region", { name: "增量复核结果" });
    await verify();
    await screen.findByText(/本轮活动暂时无法核验/);
    expect(result()).toBeNull();
    expect(entry()).toBeNull();
  });

  it("does not restore a late successful review over a failed refresh", async () => {
    const pending = Promise.withResolvers<Response>();
    const { reviews, first, fetchMock } = stage(Response.json(readyPayload()), Promise.resolve(fullRead(idle())));
    reviews.mockReturnValueOnce(pending.promise);
    await review();
    const signal = fetchMock.mock.calls.find(([url]) => url === "/api/v1/workbench/review")?.[1]?.signal;
    first.mockResolvedValueOnce(new Response(null, { status: 503 }));
    refresh();
    await screen.findByText("显示上次数据");
    expect(signal?.aborted).toBe(true);
    await act(async () => pending.resolve(reviewed()));
    expect(result()).toBeNull();
    expect(entry()).toBeNull();
    expect(screen.getByText("显示上次数据")).toBeVisible();
  });

  it.each([401, 403, 404])("clears the whole snapshot on lost review access (%s)", async status => {
    const { reviews, reads } = stage(Response.json(readyPayload()), Promise.resolve(fullRead(idle())));
    reviews.mockResolvedValueOnce(new Response(null, { status }));
    await review();
    await waitFor(() => expect(screen.queryByText("实盘锁定")).toBeNull());
    expect(result()).toBeNull();
    expect(entry()).toBeNull();
    expect(reads).not.toHaveBeenCalled();
  });

  it("reads only the overview until an explicit check, shares one pending read and reuses unchanged cards", async () => {
    const pending = Promise.withResolvers<Response>();
    const { first, reads, summary } = stage(Response.json(readyPayload()), pending.promise);
    expect(await screen.findByText("概览已就绪")).toBeVisible();
    expect(screen.getByText(/活动与研究限制尚未核验/)).toBeVisible();
    expect(entry()).toBeNull();
    expect(reads).not.toHaveBeenCalled();
    await verify();
    await verify();
    expect(screen.getByText("正在核验本轮活动和研究限制。")).toBeVisible();
    expect(entry()).toBeNull();
    const offline = readyPayload();
    offline.data.loop.status = "offline";
    offline.data.loop.reason_code = "HEARTBEAT_STALE";
    pending.resolve(fullRead(idle(), offline));
    expect(await screen.findByText("循环离线")).toBeVisible();
    expect(screen.queryByText("概览已就绪")).toBeNull();
    expect(entry()).toBeNull();
    expect(summary).toHaveBeenCalledTimes(1);
    first.mockResolvedValueOnce(Response.json(readyPayload()));
    refresh();
    await waitFor(() => expect(summary).toHaveBeenCalledTimes(2));
    expect(first).toHaveBeenCalledTimes(2);
    expect(reads).toHaveBeenCalledTimes(1);
  });

  it.each([401, 403, 404, 503])("does not fall back to activity for overview HTTP %s", async status => {
    const { reads } = stage(new Response(null, { status }), Promise.resolve(fullRead(idle())));
    const state = status === 404 ? "empty" : status === 503 ? "error" : "forbidden";
    await waitFor(() => expect(screen.getByRole("region", { name: "交易工作台页面" })).toHaveAttribute("data-state", state));
    expect(reads).not.toHaveBeenCalled();
    expect(entry()).toBeNull();
  });

  it.each([401, 403, 404])("clears the overview when full access disappears (%s)", async status => {
    stage(Response.json(readyPayload()), Promise.resolve(new Response(null, { status })));
    await verify();
    await waitFor(() => expect(screen.getByRole("region", { name: "交易工作台页面" })).toHaveAttribute("data-state", status === 404 ? "empty" : "forbidden"));
    expect(screen.queryByText("实盘锁定")).toBeNull();
    expect(entry()).toBeNull();
  });

  it("keeps the overview on activity timeout without claiming an actionable state or retrying", async () => {
    const pending = Promise.withResolvers<Response>();
    const { reads } = stage(Response.json(readyPayload()), pending.promise);
    const timeout = vi.spyOn(AbortSignal, "timeout");
    await verify();
    pending.reject(new DOMException("Timeout", "TimeoutError"));
    expect(await screen.findByText(/本轮活动暂时无法核验/)).toBeVisible();
    expect(screen.getByText("实盘锁定")).toBeVisible();
    expect(entry()).toBeNull();
    expect(reads).toHaveBeenCalledTimes(1);
    expect(timeout).toHaveBeenCalledWith(25_000);
  });

  it("recognizes a preparing request without a cycle, clearing it on lost access", async () => {
    const payload = readyPayload();
    payload.data.latest_cycle = null;
    payload.data.account = null;
    const { first } = stage(Response.json(payload), Promise.resolve(fullRead(frozenActivity(), payload)));
    await verify();
    expect(await screen.findByText(/正在准备；尚未创建周期/)).toBeVisible();
    expect(screen.getByRole("region", { name: "交易工作台页面" })).toHaveAttribute("data-state", "ready");
    expect(entry()).toBeNull();
    first.mockResolvedValueOnce(new Response(null, { status: 403 }));
    refresh();
    expect(await screen.findByText("无权访问工作台")).toBeVisible();
    expect(screen.queryByText(/正在准备；尚未创建周期/)).toBeNull();
  });

  it("isolates malformed activity without discarding other valid facts", async () => {
    stage(Response.json(readyPayload()), Promise.resolve(fullRead({ ...idle(), scopes: "malformed" })));
    await verify();
    expect(await screen.findByText("本轮摘要格式不可核验；未展示未核验正文。")).toBeVisible();
    expect(screen.getByRole("region", { name: "最新决策" })).toHaveTextContent("AAPL");
    expect(screen.getByRole("region", { name: "交易工作台页面" })).toHaveAttribute("data-state", "partial");
    expect(entry()).toBeNull();
  });

  it.each([
    ["missing", null], ["partial", { ...idle(), read_status: "partial" }],
    ["missing mode", { ...idle(), scopes: idle().scopes.slice(1) }],
    ["unresolved", { ...idle(), scopes: idle().scopes.map(s => ({ ...s, occupancy: "unresolved" })) }],
    ["active", { ...idle(), scopes: idle().scopes.map(s => ({ ...s, selection: "active" })) }],
  ])("does not offer starts for %s activity", async (_, activity) => {
    stage(Response.json(readyPayload()), Promise.resolve(fullRead(activity)));
    await verify();
    await screen.findByRole("button", { name: "重新核验活动与研究限制" });
    expect(entry()).toBeNull();
  });

  it.each([
    ["unavailable", null, "已核验活动。当前没有可用的手动研究预算预览，手动提交已禁用。定时研究由宿主单独核验。"],
    ["missing", undefined, "手动研究预算预览字段缺失，手动提交已禁用。"],
    ["invalid", { ...researchPreview(meta().as_of), model: "" }, "手动研究预算预览格式无效，手动提交已禁用。"],
    ["expired", researchPreview(meta().as_of), "预算已跨 UTC 账日，尚未提交。请重新核验活动与研究限制。"],
  ] as const)("blocks %s estimates after a successful activity check without discarding the overview", async (_, preview, message) => {
    const payload = readyPayload();
    payload.data.research_preview = preview;
    const { reads, fetchMock } = stage(Response.json(readyPayload()), Promise.resolve(fullRead(idle(), payload)));
    await verify();
    expect(await screen.findByText(message)).toBeVisible();
    expect(screen.queryByText(/已核验本轮活动。开始研究|选择模式后先查看标的|当前模型不支持/)).toBeNull();
    expect(screen.getByRole("region", { name: "最新决策" })).toHaveTextContent("AAPL");
    expect(screen.getByRole("button", { name: "重新核验活动与研究限制" })).toBeEnabled();
    expect(entry()).toBeNull();
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(reads).toHaveBeenCalledTimes(1);
    expect(fetchMock.mock.calls.some(([url]) => url === "/api/v1/paper/manual-requests")).toBe(false);
  });

  it("keeps original readback and history available without a manual budget preview", async () => {
    const key = "nexus-manual-paper-attempt-v1";
    const old = JSON.stringify({ key: "old-unknown", mode: "research_only" });
    sessionStorage.setItem(key, old);
    try {
      const payload = readyPayload();
      payload.data.research_preview = null;
      payload.data.recent_requests = [{ request_id: "r1", mode: "research_only", status: "unknown", requested_at: payload.meta.as_of, cycle_id: null }];
      const { fetchMock, reads, reviews } = stage(Response.json(payload), Promise.resolve(fullRead(idle(), payload)), Response.json({ data: null }));
      await screen.findByText(/未读取到持久化回执/);
      reviews.mockResolvedValueOnce(reviewed({}, payload.meta.as_of));
      await review();
      await screen.findByRole("region", { name: "增量复核结果" });
      expect(screen.getByRole("button", { name: "核对原请求" })).toBeEnabled();
      expect(reads).not.toHaveBeenCalled();
      await verify();
      expect(await screen.findByText(/当前没有可用的手动研究预算预览/)).toBeVisible();
      expect(screen.getByRole("button", { name: "核对原请求" })).toBeEnabled();
      expect(screen.queryByText(/选择模式后先查看标的/)).toBeNull();
      expect(screen.getByText("实盘锁定")).toBeVisible();
      fireEvent.click(screen.getByText("查看历史活动"));
      expect(screen.getByText("结果待核对")).toBeVisible();
      const original = fetchMock.mock.calls.filter(([url]) => url === "/api/v1/paper/manual-requests");
      expect(original.map(([, init]) => [init?.method, new Headers(init?.headers).get("Idempotency-Key")])).toEqual([["GET", "old-unknown"]]);
      expect(reads).toHaveBeenCalledTimes(1);
      expect(sessionStorage.getItem(key)).toBe(old);
    } finally {
      sessionStorage.removeItem(key);
    }
  });

  it("revokes a released historical check immediately, even if refreshing fails", async () => {
    const history = { ...idle(), scopes: idle().scopes.map(s => ({ ...s, selection: "historical", historical: true, status: "unknown", occupancy: "released" })) };
    const payload = readyPayload();
    payload.meta.as_of = new Date().toISOString();
    payload.data.research_preview = researchPreview(payload.meta.as_of);
    const { first, reads } = stage(Response.json(readyPayload()), Promise.resolve(fullRead(history, payload)));
    await verify();
    await waitFor(() => expect(screen.getByRole("button", { name: "研究并持续监控" })).toBeEnabled());
    expect(screen.getByRole("button", { name: "仅研究" })).toBeDisabled();
    const pending = Promise.withResolvers<Response>();
    first.mockReturnValueOnce(pending.promise);
    refresh();
    expect(entry()).toBeNull();
    expect(screen.queryByRole("region", { name: "本轮运行与研究限制" })).toBeNull();
    pending.resolve(new Response(null, { status: 503 }));
    expect(await screen.findByText("显示上次数据")).toBeVisible();
    expect(screen.getByText("实盘锁定")).toBeVisible();
    expect(entry()).toBeNull();
    expect(reads).toHaveBeenCalledTimes(1);
  });

  it("does not carry verification across portfolios", async () => {
    const next = readyPayload();
    next.data.account!.portfolio_id = "other";
    const { summary } = stage(Response.json(readyPayload()), Promise.resolve(fullRead(idle(), next)));
    await verify();
    await waitFor(() => expect(summary).toHaveBeenCalledTimes(2));
    expect(entry()).toBeNull();
    expect(screen.getByText(/活动与研究限制尚未核验/)).toBeVisible();
  });

  it("ignores a full response arriving after a newer overview", async () => {
    const pending = Promise.withResolvers<Response>();
    const { first, fetchMock } = stage(Response.json(readyPayload()), pending.promise);
    await verify();
    const signal = fetchMock.mock.calls.find(([url]) => url === "/api/v1/workbench")?.[1]?.signal;
    first.mockResolvedValueOnce(Response.json(readyPayload()));
    refresh();
    await screen.findByText("概览已就绪");
    expect(signal?.aborted).toBe(true);
    await act(async () => pending.resolve(fullRead(idle())));
    expect(entry()).toBeNull();
    expect(screen.getByText(/活动与研究限制尚未核验/)).toBeVisible();
  });

  it("keeps the original request read-only and invalidates a pending check on reset", async () => {
    const key = "nexus-manual-paper-attempt-v1";
    sessionStorage.setItem(key, JSON.stringify({ key: "old-unknown", mode: "research_only" }));
    try {
      const pending = Promise.withResolvers<Response>();
      const { fetchMock, reads } = stage(Response.json(readyPayload()), pending.promise, Response.json({ data: {
        request_id: "0198f7a0-1111-7777-8111-111111111111", mode: "research_only", requested_at: "2026-10-09T14:00:00Z",
        status: "unknown", code: "MANUAL_RESULT_UNKNOWN", preparation_disposition: "unknown_acknowledged",
        cycle_id: null, execution_locked: true,
      } }));
      const reset = await screen.findByRole("button", { name: "开始新的请求" });
      expect(reads).not.toHaveBeenCalled();
      expect(screen.getByRole("button", { name: "仅研究" })).toBeDisabled();
      await verify();
      fireEvent.click(reset);
      await act(async () => pending.resolve(fullRead(idle())));
      expect(sessionStorage.getItem(key)).toBeNull();
      expect(entry()).toBeNull();
      expect(screen.getByText(/活动与研究限制尚未核验/)).toBeVisible();
      const original = fetchMock.mock.calls.filter(([url]) => url === "/api/v1/paper/manual-requests");
      expect(original.map(([, init]) => [init?.method, new Headers(init?.headers).get("Idempotency-Key")])).toEqual([["GET", "old-unknown"]]);
    } finally {
      sessionStorage.removeItem(key);
    }
  });

  it("clears stale identity data on denied original receipt without losing the idempotency key", async () => {
    const key = "nexus-manual-paper-attempt-v1";
    const stored = JSON.stringify({ key: "old", mode: "research_only" });
    sessionStorage.setItem(key, stored);
    try {
      const { reads } = stage(Response.json(readyPayload()), Promise.resolve(fullRead(idle())), new Response(null, { status: 403 }));
      expect(await screen.findByText("无权访问工作台")).toBeVisible();
      expect(screen.queryByText("实盘锁定")).toBeNull();
      expect(sessionStorage.getItem(key)).toBe(stored);
      expect(reads).not.toHaveBeenCalled();
    } finally {
      sessionStorage.removeItem(key);
    }
  });

  it("cancels the pending complete read when leaving the workspace", async () => {
    const { unmount, fetchMock } = stage(Response.json(readyPayload()), new Promise<Response>(() => {}));
    await verify();
    const signal = fetchMock.mock.calls.find(([url]) => url === "/api/v1/workbench")?.[1]?.signal;
    unmount();
    expect(signal?.aborted).toBe(true);
  });
});

describe("Longbridge research observations", () => {
  const card = {
    symbol: "ONE", cutoff: "2026-08-26T20:00:00Z", received_at: "2026-08-26T20:00:01Z",
    status: "observed" as const, summary: "纽约时间 16:00，最近一分钟收于100美元。",
    change: "五分钟上涨1.00%。", volume_revisions: 2,
  };

  it("reads the existing overview, labels the previous close and hides prices after a failed refresh", async () => {
    const payload = readyPayload();
    payload.data.longbridge_observations = [
      card, { ...card, symbol: "TWO", status: "previous_close", change: null, volume_revisions: null,
        cutoff: "2026-08-25T20:00:00Z", received_at: "2026-08-25T20:00:05Z" },
    ];
    const { workbenchRead } = stubWorkbenchAndSummary();
    workbenchRead.mockResolvedValueOnce(Response.json(payload)).mockResolvedValueOnce(new Response(null, { status: 503 }));
    render(<WorkspacePage />);
    const panel = await screen.findByRole("region", { name: "长桥日内观察" });
    expect(panel).toHaveTextContent("正式定价与模拟成交仍使用嘉信");
    const [one, two] = within(panel).getAllByRole("listitem");
    expect(one).toHaveTextContent("已观测");
    expect(one).toHaveTextContent("五分钟上涨1.00%");
    expect(one).toHaveTextContent("2 根分钟线的成交量被修订");
    expect(two).toHaveTextContent("上一交易日收盘");
    expect(two).toHaveTextContent("2026-08-26 04:00:00 北京时间");
    expect(two).toHaveTextContent("未计算五分钟变化");
    expect(within(panel).queryByRole("button")).not.toBeInTheDocument();
    expect(vi.mocked(fetch).mock.calls.some(([url]) => String(url).includes("longbridge"))).toBe(false);
    fireEvent.click(screen.getByRole("button", { name: "刷新工作台" }));
    await waitFor(() => expect(panel).toHaveTextContent("已隐藏上次行情"));
    expect(panel).not.toHaveTextContent("100美元");
  });

  it("redacts unavailable or future observations and keeps older workbench responses usable", async () => {
    const payload = readyPayload();
    const view = () => <WorkbenchPanel state="ready" payload={payload} refreshing={false} onRefresh={vi.fn()} />;
    const { rerender } = render(view());
    expect(screen.queryByRole("region", { name: "长桥日内观察" })).toBeNull();
    payload.data.longbridge_observations = [
      { ...card, status: "expired" },
      { ...card, status: "unknown", symbol: "TWO", received_at: null },
    ];
    rerender(view());
    const panel = screen.getByRole("region", { name: "长桥日内观察" });
    expect(panel).toHaveTextContent("已过期");
    expect(panel).toHaveTextContent("未知");
    expect(panel).not.toHaveTextContent("100美元");
    expect(panel).not.toHaveTextContent("五分钟上涨");
    expect(panel).not.toHaveTextContent("成交量被修订");
    payload.data.longbridge_observations = [{ ...card, received_at: "2026-08-26T20:00:01.000001Z" }];
    rerender(view());
    expect(panel).toHaveTextContent("暂无可核验的长桥观察记录");
    expect(screen.getByRole("region", { name: "最新决策" })).toBeVisible();
    await screen.findByText("内部模拟目标与计划摘要暂不可用");
  });
});

describe("workspace first read", () => {
  afterEach(() => window.history.replaceState({}, "", "/"));

  it.each([200, 403, 500])("waits for overview %i before loading integrations and never repeats on refresh", async (status) => {
    window.history.replaceState({}, "", "/workspace");
    const first = Promise.withResolvers<Response>();
    const overview = vi.fn().mockReturnValueOnce(first.promise).mockResolvedValueOnce(Response.json(readyPayload()));
    const integrations = vi.fn(async () => Response.json({ data: [] }));
    const timeout = vi.spyOn(AbortSignal, "timeout");
    vi.stubGlobal("fetch", async (input: RequestInfo | URL) => {
      if (input === "/api/v1/workbench/overview") return overview();
      if (input === "/api/v1/integrations") return integrations();
      return new Response(null, { status: 404 });
    });
    render(<IntegrationStatusProvider><WorkspacePage /></IntegrationStatusProvider>);
    await waitFor(() => expect(overview).toHaveBeenCalledTimes(1));
    expect(timeout).toHaveBeenCalledWith(3000);
    expect(integrations).not.toHaveBeenCalled();
    first.resolve(Response.json(readyPayload(), { status }));
    await screen.findByText(status === 403 ? "无权访问工作台" : status === 500 ? "工作台加载失败" : "概览已就绪");
    expect(integrations).toHaveBeenCalledTimes(status === 403 ? 0 : 1);
    fireEvent.click(screen.getByRole("button", { name: "刷新工作台" }));
    await waitFor(() => expect(overview).toHaveBeenCalledTimes(2));
    await screen.findByText("概览已就绪");
    expect(integrations).toHaveBeenCalledTimes(1);
  });

  it("preserves an explicit global refresh while the first overview is pending", async () => {
    window.history.replaceState({}, "", "/workspace/");
    const first = Promise.withResolvers<Response>();
    const integrations = vi.fn(async () => new Response(null, { status: 403 }));
    vi.stubGlobal("fetch", async (input: RequestInfo | URL) => {
      if (input === "/api/v1/workbench/overview") return first.promise;
      if (input === "/api/v1/integrations") return integrations();
      return new Response(null, { status: 404 });
    });
    render(<IntegrationStatusProvider><GlobalSystemStatus /><WorkspacePage /></IntegrationStatusProvider>);
    fireEvent.click(screen.getByRole("button", { name: "刷新状态" }));
    const global = screen.getByRole("status", { name: "全局系统状态" });
    await waitFor(() => expect(global).toHaveAttribute("data-state", "forbidden"));
    first.resolve(Response.json(readyPayload()));
    await screen.findByText("概览已就绪");
    expect(integrations).toHaveBeenCalledTimes(1);
    expect(global).toHaveAttribute("data-state", "forbidden");
  });

  it("does not wait for a default overview on a paired workspace", async () => {
    window.history.replaceState({}, "", "/workspace?lane=invalid");
    const read = vi.fn(async () => Response.json({ data: [] }));
    vi.stubGlobal("fetch", read);
    render(<IntegrationStatusProvider><WorkspacePage /></IntegrationStatusProvider>);
    await screen.findByText("配对上下文无效");
    expect(read).toHaveBeenCalledTimes(1);
    expect(read).toHaveBeenCalledWith("/api/v1/integrations", expect.objectContaining({ method: "GET" }));
  });
});
