import { act, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import IntegrationsPage, { IntegrationsPanel } from "../../../app/(protected)/integrations/page";
import LiveApprovalsPage from "../../../app/(protected)/live-approvals/page";
import { GlobalSystemStatus, GlobalSystemStatusView,
  type IntegrationStatus,
} from "../../../app/components/global-system-status";
import type { DataStateKind } from "../../../app/components/data-state";
import { IntegrationStatusProvider } from "../../../app/lib/integrations/browser";

const fosunFixture: IntegrationStatus = {
  provider: "fosun",
  mode: "fixture",
  quality: "PASS",
  as_of: "2026-08-22T12:00:00Z",
  capability_expires_at: null,
  contract_hash: null,
  next_action: "Read-only admission is required.",
  version: 1,
};

const stateLabels: Array<[DataStateKind, string]> = [
  ["loading", "正在加载"],
  ["empty", "暂无数据"],
  ["ready", "数据已就绪"],
  ["partial", "数据不完整"],
  ["stale", "显示上次数据"],
  ["error", "加载失败"],
  ["forbidden", "无权访问"],
];

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

describe("Astra pricing", () => {
  const rates = { input: "8", output: "40", cached_input: "0.4", cache_write_30m: "10", cache_write_12h: "20" };
  const sol = { ...rates, input: "2", cache_write_30m: "2.5" };
  const quote: NonNullable<IntegrationStatus["astra_pricing"]> = {
    status: "verified",
    verified_at: "2026-12-13T00:01:29Z",
    prices: { short_context: rates, long_context: { ...rates, input: "16" } },
    last_check_failed: false,
    configured_price_expires_at: "2026-12-20T00:01:29Z",
    configured_price_status: "valid",
  };

  function renderQuote(astra: typeof quote) {
    const status: IntegrationStatus = {
      ...fosunFixture,
      provider: "openai",
      mode: "disabled",
      next_action: "Provider is disabled.",
      sol_pricing: { status: "verified", prices: { short_context: sol, long_context: sol } },
      astra_pricing: astra,
    };
    render(<IntegrationsPanel state="ready" integrations={[status]} pendingAction={null} notice={null} onTest={vi.fn()} onModeChange={vi.fn()} />);
    expect(screen.queryByText("Sol 官方费率")).not.toBeInTheDocument();
    expect(screen.queryByText("$2.5")).not.toBeInTheDocument();
    return within(screen.getByRole("region", { name: "GPT-6.3 Astra 官方费率" }));
  }

  it("shows only the selected model's short-context prices and separate quote and expiry times", () => {
    const card = renderQuote(quote);
    expect(card.getByText("Standard 短上下文 · 美元／百万 token")).toBeVisible();
    for (const price of ["$8", "$40", "$0.4", "$10"]) expect(card.getByText(price)).toBeVisible();
    expect(card.queryByText("$16")).not.toBeInTheDocument();
    expect(card.getByText("最近核验 2026-12-13 08:01:29 北京时间")).toBeVisible();
    expect(card.getByText("已选价档到期时间 2026-12-20 08:01:29 北京时间")).toBeVisible();
    expect(card.queryByText(/SDK/)).not.toBeInTheDocument();
    expect(card.queryByRole("button")).not.toBeInTheDocument();
  });

  it.each(["verified", "stale"] as const)("separates a %s public quote from SDK billing", (status) => {
    const card = renderQuote({
      ...quote, status, configured_price_status: "unconfirmed", configured_price_expires_at: null,
    });
    expect(card.getByText(/SDK 订阅/)).toBeVisible();
    expect(card.getByText(/API 公开费率/)).toBeVisible();
    expect(card.getByText("$8")).toBeVisible();
    expect(card.queryByText(/已选价档|准入通过|可用额度/)).not.toBeInTheDocument();
    expect(screen.queryByText(/Provider is disabled/)).not.toBeInTheDocument();
    if (status === "stale") expect(card.getByText(/超过 24 小时/)).toBeVisible();
  });

  it.each([
    ["expired", "已选价档已到期。"],
    ["changed", "官方费率与已选价档不符，需重新核对。"],
    ["unconfirmed", "暂时无法确认已选价档。"],
  ] as const)("distinguishes %s from the last observed Astra rates", (configured_price_status, message) => {
    const card = renderQuote({ ...quote, configured_price_status, last_check_failed: true });
    expect(card.getByText(message)).toBeVisible();
    expect(card.getByText("本次核验失败，显示最近成功核验的费率。")).toBeVisible();
    expect(card.getByText("$8")).toBeVisible();
  });

  it("does not substitute Sol prices when Astra has no usable quote", () => {
    const card = renderQuote({
      ...quote, status: "unavailable", prices: null, verified_at: null, last_check_failed: true,
      configured_price_status: "unconfirmed", configured_price_expires_at: null,
    });
    expect(card.getByText("暂时无法核验官方费率。")).toBeVisible();
    expect(card.queryByText(/SDK 订阅/)).not.toBeInTheDocument();
    expect(card.queryByText(/美元／百万 token/)).not.toBeInTheDocument();
    expect(card.queryByText(/最近核验/)).not.toBeInTheDocument();
  });
});

describe("integrations vertical slice", () => {
  it("keeps the last official Sol quote visible when a new observation fails", () => {
    const rates = { input: "2", output: "10", cached_input: "0.1", cache_write_30m: "2.5", cache_write_12h: "5" };
    const status: IntegrationStatus = {
      ...fosunFixture,
      provider: "openai",
      mode: "disabled",
      sol_pricing: {
        status: "stale",
        verified_at: "2026-08-22T12:00:00Z",
        failure_code: "SOL_PRICE_SOURCE_UNAVAILABLE",
        prices: { short_context: rates, long_context: rates },
      },
    };
    render(<IntegrationsPanel state="partial" integrations={[status]} pendingAction={null} notice={null} onTest={vi.fn()} onModeChange={vi.fn()} />);
    const quote = within(screen.getByRole("region", { name: "Sol 官方费率" }));
    expect(quote.getByText("本次核验失败，显示最近成功核验的费率。")).toBeVisible();
    expect(quote.getByText("$2.5")).toBeVisible();
    expect(quote.queryByRole("button")).not.toBeInTheDocument();
  });
  it.each(["fixture", "read_only"] as const)("does not label %s status time as market cutoff", (mode) => {
    render(<GlobalSystemStatusView state="ready" integrations={[{ ...fosunFixture, mode }]} refreshing={false} onRefresh={vi.fn()} />);
    fireEvent.click(screen.getByText("查看系统证据"));
    expect(screen.getAllByText(mode === "fixture" ? /样例时间/ : /最近成功核验/).length).toBe(2);
    expect(screen.getByText(/不是行情或账户快照截止/)).toBeVisible();
    expect(screen.queryByText("数据截止")).not.toBeInTheDocument();
  });
  it.each([
    ["A successful read-only connectivity check is required.", "需先通过只读连接检查"],
    ["A valid capability admission is required.", "需先完成有效的能力准入核验"],
    ["Read-only admission is required.", "需先完成只读准入核验"],
    [null, "无需操作"],
    ["future_action", "尚无中文说明（future_action）"],
  ])("explains the next action %s for the real read-only mode", (next_action, label) => {
    const status = { ...fosunFixture, mode: "read_only" as const, next_action };
    render(<IntegrationsPanel state="ready" integrations={[status]} pendingAction={null} notice={null} onTest={vi.fn()} onModeChange={vi.fn()} />);
    expect(screen.getByText("只读")).toBeVisible();
    expect(screen.getByText(label)).toBeVisible();
    expect(screen.queryByRole("button", { name: "测试非交易连接" })).not.toBeInTheDocument();
  });
  it("distinguishes stale data-source evidence from the displayed snapshot", () => {
    render(<GlobalSystemStatusView state="stale" integrations={[fosunFixture]} refreshing={false} onRefresh={vi.fn()} />);
    expect(screen.getByText("数据源：显示上次数据")).toBeVisible();
    expect(screen.getByText("数据源证据已过期；页面仍可展示已存快照，不代表当前决策条件已满足。")).toBeVisible();
  });
  it("uses the same next-step wording in the shared system evidence", () => {
    render(<GlobalSystemStatusView state="ready" integrations={[fosunFixture]} refreshing={false} onRefresh={vi.fn()} />);
    fireEvent.click(screen.getByText("查看系统证据"));
    expect(screen.getByText("下一步：需先完成只读准入核验")).toBeVisible();
    expect(screen.queryByText(/Read-only admission/)).not.toBeInTheDocument();
  });
  it.each(stateLabels)("renders the visible %s data state", (state, label) => {
    render(
      <IntegrationsPanel
        state={state}
        integrations={state === "ready" || state === "partial" || state === "stale" ? [fosunFixture] : []}
        pendingAction={null}
        notice={null}
        onTest={vi.fn()}
        onModeChange={vi.fn()}
      />,
    );

    expect(screen.getAllByText(label).length).toBeGreaterThan(0);
    expect(screen.getByRole("region", { name: "数据与能力状态页面" })).toHaveAttribute(
      "data-state",
      state,
    );
  });

  it("renders only the generated safe fields and labels fixture as read-only, not disabled", () => {
    const poisoned = {
      ...fosunFixture,
      api_key: "ak_must_never_render",
      account_id: "account-must-never-render",
      endpoint: "https://internal.invalid",
    } as IntegrationStatus;

    render(
      <IntegrationsPanel
        state="ready"
        integrations={[poisoned]}
        pendingAction={null}
        notice={null}
        onTest={vi.fn()}
        onModeChange={vi.fn()}
      />,
    );

    const card = screen.getByRole("region", { name: "fosun 集成（只读）" });
    expect(screen.getByText("系统能力 · 集成状态")).toBeVisible();
    expect(card).toHaveAttribute("data-read-only", "true");
    expect(card).not.toHaveAttribute("disabled");
    expect(screen.getByText("离线示例")).toBeVisible();
    expect(screen.queryByText(/ak_must|account-must|internal\.invalid/)).not.toBeInTheDocument();
    expect(screen.getByRole("link", { name: "复星模拟盘验证" })).toHaveClass("button");
    expect(screen.getByRole("link", { name: "查看实盘锁定条件" })).toHaveClass("button");
  });

  it("locks the provider while reconciling an unknown timeout result", () => {
    render(
      <IntegrationsPanel
        state="ready"
        integrations={[fosunFixture]}
        pendingAction="fosun:reconcile"
        notice={{ kind: "error", text: "请求结果仍未知。当前快照仅供参考，相关操作保持锁定；请继续确认原操作结果。" }}
        unresolvedProvider="fosun"
        onTest={vi.fn()}
        onModeChange={vi.fn()}
      />,
    );

    expect(screen.getByRole("button", { name: "正在核对连接状态" })).toBeDisabled();
    expect(screen.getByText("请求结果仍未知。当前快照仅供参考，相关操作保持锁定；请继续确认原操作结果。")).toBeVisible();
    expect(screen.getByRole("button", { name: "禁用复星数据源" })).toBeDisabled();
    expect(screen.getByRole("button", { name: "继续确认原操作结果" })).toBeEnabled();
  });

  it("shares one integration source so a mutation updates the global status and page together", async () => {
    const disabled = { ...fosunFixture, mode: "disabled" as const, quality: "PARTIAL" as const, version: 2 };
    const fetchMock = vi.fn(async (_input: RequestInfo | URL, init?: RequestInit) =>
      init?.method === "POST"
        ? Response.json({ data: disabled, meta: responseMeta() })
        : Response.json({ data: [fosunFixture], meta: responseMeta() }));
    vi.stubGlobal("fetch", fetchMock);

    render(
      <IntegrationStatusProvider>
        <GlobalSystemStatus />
        <IntegrationsPage />
      </IntegrationStatusProvider>,
    );

    expect(await screen.findByText("FOSUN · FIXTURE")).toBeVisible();
    fireEvent.click(screen.getByRole("button", { name: "禁用复星数据源" }));
    expect(await screen.findByText("FOSUN · DISABLED")).toBeVisible();
    expect(screen.getByRole("region", { name: "fosun 集成（已禁用）" })).toBeVisible();
    expect(fetchMock.mock.calls.filter(([, init]) => init?.method !== "POST")).toHaveLength(1);
  });

  it("shows the selected healthy source without blaming it for disabled integrations", async () => {
    const fosun = { ...fosunFixture, mode: "read_only" as const, as_of: new Date().toISOString() };
    const disabled = { ...fosunFixture, provider: "alpaca" as const, mode: "disabled" as const, quality: "PARTIAL" as const, as_of: null };
    vi.stubGlobal("fetch", vi.fn(async () => Response.json({ data: [fosun, disabled], meta: responseMeta() })));

    render(<IntegrationStatusProvider><GlobalSystemStatus /><IntegrationsPage /></IntegrationStatusProvider>);

    expect(await screen.findByText("FOSUN · READ_ONLY")).toBeVisible();
    expect(screen.getByRole("status", { name: "全局系统状态" })).toHaveAttribute("data-state", "ready");
    expect(screen.getByText("数据源：数据已就绪")).toBeVisible();
    expect(screen.getByRole("region", { name: "数据与能力状态页面" })).toHaveAttribute("data-state", "partial");
  });

  it("treats an aborted mutation as unknown and reconciles before enabling another action", async () => {
    const disabled = { ...fosunFixture, mode: "disabled" as const, quality: "PARTIAL" as const, version: 2 };
    let getCount = 0;
    let postCount = 0;
    const idempotencyKeys: Array<string | null> = [];
    const fetchMock = vi.fn((_: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
      if (init?.method !== "POST") {
        getCount += 1;
        return Promise.resolve(Response.json({
          data: [fosunFixture],
          meta: responseMeta(),
        }));
      }
      postCount += 1;
      idempotencyKeys.push(new Headers(init.headers).get("idempotency-key"));
      if (postCount > 2) return Promise.resolve(Response.json({ data: disabled, meta: responseMeta() }));
      return new Promise((_resolve, reject) => {
        init.signal?.addEventListener("abort", () => reject(new DOMException("Aborted", "AbortError")));
      });
    });
    vi.stubGlobal("fetch", fetchMock);

    render(<IntegrationStatusProvider><IntegrationsPage /></IntegrationStatusProvider>);
    expect(await screen.findByRole("button", { name: "禁用复星数据源" })).toBeVisible();
    vi.useFakeTimers();
    fireEvent.click(screen.getByRole("button", { name: "禁用复星数据源" }));

    await act(async () => {
      await vi.advanceTimersByTimeAsync(70_000);
    });

    expect(screen.getByText("请求结果仍未知。当前快照仅供参考，相关操作保持锁定；请继续确认原操作结果。")).toBeVisible();
    expect(screen.getByRole("region", { name: "fosun 集成（只读）" })).toBeVisible();
    expect(screen.getByRole("button", { name: "正在核对连接状态" })).toBeDisabled();
    expect(screen.getByRole("button", { name: "禁用复星数据源" })).toBeDisabled();
    expect(postCount).toBe(2);
    expect(getCount).toBe(2);
    expect(new Set(idempotencyKeys).size).toBe(1);

    await act(async () => {
      fireEvent.click(screen.getByRole("button", { name: "继续确认原操作结果" }));
      await Promise.resolve();
    });

    expect(screen.getByRole("region", { name: "fosun 集成（已禁用）" })).toBeVisible();
    expect(postCount).toBe(3);
    expect(new Set(idempotencyKeys).size).toBe(1);
    expect(screen.queryByText(/未更改 Provider 模式/)).not.toBeInTheDocument();
  });

  it("treats a BFF INTERNAL_ERROR as unknown and confirms with the same idempotency key", async () => {
    const disabled = { ...fosunFixture, mode: "disabled" as const, quality: "PARTIAL" as const, version: 2 };
    const idempotencyKeys: Array<string | null> = [];
    let postCount = 0;
    const fetchMock = vi.fn((_input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
      if (init?.method !== "POST") {
        return Promise.resolve(Response.json({ data: [fosunFixture], meta: responseMeta() }));
      }
      postCount += 1;
      idempotencyKeys.push(new Headers(init.headers).get("idempotency-key"));
      return Promise.resolve(postCount === 1
        ? Response.json({
          error: {
            code: "INTERNAL_ERROR",
            message: "The request could not be completed.",
            request_id: responseMeta().request_id,
            details: {},
          },
        }, { status: 500 })
        : Response.json({ data: disabled, meta: responseMeta() }));
    });
    vi.stubGlobal("fetch", fetchMock);

    render(<IntegrationStatusProvider><IntegrationsPage /></IntegrationStatusProvider>);
    fireEvent.click(await screen.findByRole("button", { name: "禁用复星数据源" }));
    expect(await screen.findByText("上次结果未知；现已确认原操作的最终结果。")).toBeVisible();

    expect(screen.getByRole("region", { name: "fosun 集成（已禁用）" })).toBeVisible();
    expect(postCount).toBe(2);
    expect(new Set(idempotencyKeys).size).toBe(1);
  });

  it("uses one atomic polite live region for global refresh without moving focus", () => {
    const onRefresh = vi.fn();
    render(
      <GlobalSystemStatusView
        state="partial"
        integrations={[fosunFixture]}
        refreshing={false}
        onRefresh={onRefresh}
      />,
    );

    const liveRegion = screen.getByRole("status", { name: "全局系统状态" });
    expect(liveRegion).toHaveAttribute("aria-live", "polite");
    expect(liveRegion).toHaveAttribute("aria-atomic", "true");
    expect(screen.getAllByRole("status")).toHaveLength(1);
    expect(screen.getByText("FOSUN · FIXTURE")).toBeVisible();
    expect(screen.getByText("复星 · 演示数据")).toBeVisible();
    expect(screen.getByText("查看系统证据")).toBeVisible();
    const details = liveRegion.querySelector("details")!;
    expect(details).not.toHaveAttribute("open");
    details.open = true;
    fireEvent(details, new Event("toggle"));
    expect(details).toHaveAttribute("open");
    fireEvent.click(screen.getByRole("button", { name: "刷新状态" }));
    expect(onRefresh).toHaveBeenCalledOnce();
  });

  it.each([
    ["error", null],
    ["forbidden", null],
    ["partial", "状态证据需要人工核对。"],
  ] as const)("keeps %s evidence expanded when the system requires attention", (state, notice) => {
    render(
      <GlobalSystemStatusView
        state={state}
        integrations={[fosunFixture]}
        refreshing
        onRefresh={vi.fn()}
        notice={notice}
      />,
    );

    expect(screen.getByRole("status", { name: "全局系统状态" }).querySelector("details")).toHaveAttribute("open");
    expect(screen.getByRole("button", { name: "正在刷新" })).toBeDisabled();
  });

  it("keeps the live approval route visibly locked with no submit surface", () => {
    render(<LiveApprovalsPage />);
    expect(screen.getByText("实盘锁定条件 · 只读")).toBeVisible();
    expect(screen.getByText("实盘交易未启用")).toBeVisible();
    expect(screen.queryByRole("form")).not.toBeInTheDocument();
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
    expect(screen.getByRole("link", { name: "返回集成状态" })).toHaveClass("button");
  });

  it("reads persisted live-evaluation gates while keeping execution locked", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Response.json({
      data: {
        status: "not_ready",
        execution_locked: true,
        live_write: false,
        user_decision_required: true,
        gates: [
          { key: "internal_paper_execution", status: "not_ready", reason_code: "AGENT_PAPER_EXECUTION_EVIDENCE_MISSING", evidence: [{ key: "agent_orders", count: 0 }] },
          { key: "oos_agent_version", status: "not_ready", reason_code: "AGENT_VERSION_PASS_MISSING", evidence: [{ key: "pass_decisions", count: 0 }] },
          { key: "broker_simulation_lifecycle", status: "not_ready", reason_code: "BROKER_SIMULATION_LIFECYCLE_MISSING", evidence: [{ key: "completed_intents", count: 0 }] },
          { key: "broker_fee_variance", status: "unknown", reason_code: "BROKER_FEE_EVIDENCE_UNSUPPORTED", evidence: [{ key: "broker_fee_observations", count: 0 }] },
          { key: "broker_recovery_drill", status: "not_ready", reason_code: "BROKER_RECOVERY_EVIDENCE_MISSING", evidence: [{ key: "reconciled_unknown_commands", count: 0 }] },
        ],
      },
      meta: { request_id: "0198f7a0-1111-7777-8111-111111111114", schema_version: "1", as_of: "2026-09-17T01:00:00Z" },
    })));

    render(<LiveApprovalsPage />);

    expect(await screen.findByRole("heading", { name: "实盘评估门禁" })).toBeVisible();
    expect(screen.getByText("尚未具备实盘评估条件")).toBeVisible();
    for (const label of ["内部模拟成交证据", "样本外版本验证", "券商模拟生命周期", "费用与偏差证据", "异常恢复演练"]) {
      expect(screen.getByRole("heading", { name: label })).toBeVisible();
    }
    expect(screen.getByText("执行锁定 · 实盘写入关闭")).toBeVisible();
    expect(screen.queryByRole("form")).not.toBeInTheDocument();
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
  });
});

function responseMeta() {
  return { request_id: "0198f7a0-1111-7777-8111-111111111114", schema_version: "1", as_of: "2026-08-22T12:00:00Z" };
}
