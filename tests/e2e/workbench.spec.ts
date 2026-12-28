import { expect, test, type Page } from "@playwright/test";

import type { components } from "../../app/lib/generated/schema";
import { agentPaperCycle, cancellableOrder, meta, paperPortfolio } from "../unit/paper/fixtures";
import { assertReleaseAccessibility } from "./helpers/accessibility";
import { managementSummary } from "../unit/paper/management-fixtures";
import { astraSdkPreview, researchPreview } from "../unit/manual-paper/research-fixture";

test("workbench portfolio management is only a summary", async ({ page }) => {
  await installFixtures(page, readyWorkbench(), []);
  await page.route("**/api/v1/paper/management/portfolio", (route) => route.fulfill({ json: { data: managementSummary, meta: meta() } }));
  await page.goto("/workspace");
  const summary = page.getByRole("region", { name: "内部模拟目标与计划摘要" });
  await expect(summary).toContainText("目标 V7");
  await expect(summary.getByRole("table")).toHaveCount(0);
  await expect(summary.getByRole("link", { name: "查看调整计划" })).toBeVisible();
});

type WorkbenchPayload = components["schemas"]["WorkbenchEnvelope"];

const readyWorkbench = (asOf = new Date().toISOString()): WorkbenchPayload => ({
  data: {
    mode: "internal_paper",
    execution_locked: true,
    loop: { status: "online", reason_code: null, started_at: "2026-08-26T19:20:00Z", last_seen_at: "2026-08-26T20:00:00Z", stale_after_seconds: 30 },
    session: {
      decision_session: "2026-08-26", status: "completed", cycle_count: 1, completed_count: 1,
      latest_result_code: "NO_ORDER_REQUIRED", last_completed_decision_at: agentPaperCycle.decision_time,
      next_eligible_at: "2026-08-26T20:05:00Z", next_eligible_reason: "NEXT_SLOT", execution_locked: true,
    },
    latest_cycle: {
      ...agentPaperCycle, status: "completed", result_code: "NO_ORDER_REQUIRED", order_ids: [],
      candidates: [{ ...agentPaperCycle.candidates[0], stance: "hold", sizing_action: "maintain" }],
    },
    active_orders: [],
    account: {
      portfolio_id: paperPortfolio.portfolio_id, currency: "USD", initial_capital: paperPortfolio.initial_capital,
      data_state: "READY", as_of: paperPortfolio.performance!.as_of, nav: paperPortfolio.performance!.nav,
      available_cash: paperPortfolio.performance!.available_cash, reserved_cash: paperPortfolio.performance!.reserved_cash,
      market_value: paperPortfolio.performance!.market_value, realized_pnl: paperPortfolio.performance!.realized_pnl,
      unrealized_pnl: paperPortfolio.performance!.unrealized_pnl,
    },
    readiness: { stage: "completed", blocker: "none", reason_code: "NO_ORDER_REQUIRED", previous_cycle_id: null, changes: [] },
    compatibility: { status: "compatible", release_status: "matching", expected_process_version: "agent-paper-loop-v1", expected_release_revision: "a".repeat(40), expected_migration_head: "0064_prompt_release_channel", reported_process_version: "agent-paper-loop-v1+a" + "a".repeat(39), reported_release_revision: "a".repeat(40), reported_migration_head: "0064_prompt_release_channel", database_migration_heads: ["0064_prompt_release_channel"] },
    attention: [],
    research_preview: researchPreview(asOf),
    activity: {
      read_at: "2026-08-26T20:00:00Z", read_status: "complete",
      scopes: (["research_and_paper", "research_only", "research_and_monitor"] as const).map(mode => ({
        mode, today_registered: 0, today_started: 0, registration_date: "2026-08-26",
        decision_session: mode === "research_and_paper" ? "2026-08-26" : null,
        selection: "none", request_id: null, cycle_id: null, requested_at: null, status: null,
        reason_code: null, trigger: null, historical: false, occupancy: "not_indicated",
        portfolio_status: mode === "research_and_paper" ? null : "not_applicable",
        portfolio_reason_code: null, href: null, candidates: [],
      })),
    },
  },
  meta: { ...meta(), as_of: asOf, schema_version: "1" as const },
});

for (const viewport of [{ name: "desktop", width: 1440, height: 1000 }, { name: "mobile", width: 390, height: 844 }]) {
  test(`${viewport.name} workbench keeps the decision first and stays read-only`, async ({ page }) => {
    await page.setViewportSize({ width: viewport.width, height: viewport.height });
    await page.emulateMedia({ reducedMotion: "reduce" });
    const methods: string[] = [];
    await installFixtures(page, readyWorkbench(), methods);
    await page.route("**/api/v1/paper/management/portfolio", (route) => route.fulfill({ json: { data: managementSummary, meta: meta() } }));
    await page.goto("/workspace");

    await expect(page.getByRole("region", { name: "交易工作台页面" })).toHaveAttribute("data-state", "ready", { timeout: 15_000 });
    await expect(page.getByRole("heading", { name: "交易工作台" })).toBeVisible();
    await expect(page.getByText("内部模拟", { exact: true })).toBeVisible();
    await expect(page.getByText("实盘锁定")).toBeVisible();
    const source = page.getByRole("status", { name: "全局系统状态" });
    const sourceDetails = source.locator("summary").filter({ hasText: "数据源证据" });
    await expect(sourceDetails.getByText("显示上次数据", { exact: true })).toBeVisible();
    await expect(source.getByText("权限到期")).toBeHidden();
    const compactBox = await source.boundingBox();
    expect(compactBox!.height).toBeLessThanOrEqual(48);
    const execution = page.getByRole("region", { name: "最新决策" }).getByText("无需下单", { exact: true });
    await expect(execution).toBeInViewport({ ratio: 1 });

    await sourceDetails.focus();
    await page.keyboard.press("Enter");
    await expect(source.getByText("样例时间", { exact: true })).toBeVisible();
    await expect(source.getByText(/数据源证据已过期/)).toBeVisible();
    await page.keyboard.press("Enter");
    await expect(source.getByText("样例时间", { exact: true })).toBeHidden();

    const readiness = page.getByRole("region", { name: "运行就绪与阻断" });
    await expect(readiness.getByText("本周期已完成", { exact: true })).toBeVisible();
    await expect(readiness).toContainText("下一定时启动区间");
    await readiness.getByText("查看版本与迁移证据", { exact: true }).click();
    await expect(readiness.getByText("代码预期迁移", { exact: true })).toBeVisible();
    await readiness.getByText("查看版本与迁移证据", { exact: true }).click();
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
    const decision = page.getByRole("region", { name: "最新决策" });
    const attention = page.getByRole("region", { name: "需要处理" });
    await expect(page.getByRole("region", { name: "内部模拟目标与计划摘要" })).toContainText("目标 V7");
    await expect(decision.getByText("AAPL")).toBeVisible();
    await expect(decision.getByRole("link", { name: "查看完整决策" })).toHaveAttribute("href", `/decisions/${agentPaperCycle.cycle_id}`);
    await expect(page.getByRole("button", { name: /运行|停止|批准/ })).toHaveCount(0);

    await page.evaluate(() => window.scrollTo(0, 0));
    const decisionBox = await decision.boundingBox();
    const verifyBox = await verifyButton(page).boundingBox();
    const readinessBox = await page.getByRole("link", { name: "运行诊断 · 本周期已完成" }).boundingBox();
    expect(decisionBox!.y).toBeLessThan(viewport.height);
    expect(readinessBox!.y + readinessBox!.height).toBeLessThan(viewport.height);
    expect(decisionBox!.y).toBeLessThan(verifyBox!.y);
    const attentionBox = await attention.boundingBox();
    if (viewport.name === "desktop") {
      expect(decisionBox!.x).toBeLessThan(attentionBox!.x);
      expect(decisionBox!.width).toBeGreaterThan(attentionBox!.width);
    } else {
      expect(attentionBox!.y).toBeGreaterThan(decisionBox!.y + decisionBox!.height - 1);
    }

    await page.getByRole("button", { name: "刷新工作台" }).click();
    await expect(page.getByRole("status", { name: "工作台状态" })).toContainText("概览已就绪");
    await expect(verifyButton(page)).toBeEnabled();
    await expect(startButtons(page)).toHaveCount(0);
    expect(methods).toEqual(["GET overview", "GET overview"]);
    await assertReleaseAccessibility(page);
    await page.evaluate(() => window.scrollTo(0, 0));
    await page.screenshot({ path: `test-results/workbench-${viewport.name}.png` });
  });
}

test("home shows the last saved trading day and confirms execution from the exact history record", async ({ page }) => {
  const payload = readyWorkbench();
  payload.data.latest_cycle = null;
  payload.data.readiness = { stage: "data", blocker: "data_missing", reason_code: "SCHWAB_L1_INCOMPLETE", previous_cycle_id: null, changes: [] };
  const prior = {
    ...agentPaperCycle, decision_session: "2026-08-25", decision_time: "2026-08-25T19:30:00Z",
    status: "completed", result_code: "PAPER_CYCLE_COMPLETED", order_ids: [cancellableOrder.order_id],
  };
  const filled = { ...cancellableOrder, status: "filled", filled_quantity: cancellableOrder.quantity, remaining_quantity: "0" };
  const reads: string[] = [];
  await installFixtures(page, payload, reads);
  await page.route("**/api/v1/paper/cycles/latest", (route) => {
    reads.push(`${route.request().method()} latest`);
    return route.fulfill({ json: { data: prior, meta: meta() } });
  });
  await page.route(`**/api/v1/paper/cycles/${prior.cycle_id}`, (route) => {
    reads.push(`${route.request().method()} cycle`);
    return route.fulfill({ json: { data: { cycle: prior, orders: [filled] }, meta: meta() } });
  });
  await page.goto("/workspace");
  const decision = page.getByRole("region", { name: "最新决策" });
  await expect(decision.getByText("历史记录", { exact: true })).toBeVisible();
  await expect(decision.getByText("交易日 2026-08-25", { exact: true })).toBeVisible();
  await expect(decision.getByText("已成交", { exact: true })).toBeInViewport({ ratio: 1 });
  await expect(decision.getByRole("link", { name: "查看完整决策" })).toHaveAttribute("href", `/decisions/${prior.cycle_id}`);
  await expect(page.getByRole("region", { name: "运行就绪与阻断" })).toContainText("2026-08-26 交易日");
  await expect(page.getByText(/自动启动时行情准备失败/)).toBeVisible();
  expect(reads).toEqual(["GET overview", "GET latest", "GET cycle"]);

  await page.route(`**/api/v1/paper/cycles/${prior.cycle_id}`, (route) => {
    reads.push(`${route.request().method()} cycle`);
    return route.fulfill({ json: { data: { cycle: prior, orders: [] }, meta: meta() } });
  });
  await page.getByRole("button", { name: "刷新工作台" }).click();
  await expect(decision.getByText("暂不可核对", { exact: true })).toBeVisible();
  await expect(decision.getByText("交易日 2026-08-25", { exact: true })).toBeVisible();
  await expect(decision.getByText("已成交", { exact: true })).toHaveCount(0);
  expect(reads).toEqual(["GET overview", "GET latest", "GET cycle", "GET overview", "GET latest", "GET cycle"]);
});

test("workbench presents offline and unknown results as distinct safe states", async ({ page }) => {
  const payload = readyWorkbench();
  payload.data.loop.status = "offline";
  payload.data.loop.reason_code = "HEARTBEAT_STALE";
  payload.data.latest_cycle = { ...agentPaperCycle, status: "partially_filled", order_ids: [] };
  payload.data.active_orders = [];
  payload.data.readiness = { stage: "recovery", blocker: "result_unknown", reason_code: "ORDER_RESULT_UNKNOWN", previous_cycle_id: null, changes: [] };
  payload.data.attention = [{
    kind: "execution", severity: "critical", title_code: "PAPER_ORDER_RECONCILING", reason_code: "ORDER_RESULT_UNKNOWN",
    safe_action: "verify_original_result", href: "/paper", cycle_id: agentPaperCycle.cycle_id,
  }];
  await installFixtures(page, payload, []);
  await page.goto("/workspace");

  await expect(page.getByText("循环离线")).toBeVisible();
  await expect(page.getByRole("region", { name: "最新决策" }).getByText("结果未知")).toBeVisible();
  await expect(page.getByRole("link", { name: "核对原操作结果" })).toHaveAttribute("href", "/paper");
  await expect(page.getByRole("button", { name: /重试|批准|提交/ })).toHaveCount(0);
});

function verifyButton(page: Page) {
  return page.getByRole("button", { name: "核验活动与研究限制", exact: true });
}

function startButtons(page: Page) {
  return page.getByRole("button", { name: /^(仅研究|研究并持续监控|研究并内部模拟)$/ });
}

async function installFixtures(page: Page, payload: WorkbenchPayload, methods: string[]): Promise<void> {
  page.on("request", request => {
    const path = new URL(request.url()).pathname;
    if (path === "/api/v1/workbench/overview") methods.push(`${request.method()} overview`);
    if (path === "/api/v1/workbench") methods.push(`${request.method()} full`);
  });
  await page.route("**/api/v1/integrations", async (route) => route.fulfill({
    status: 200, contentType: "application/json", body: JSON.stringify({
      data: [{ provider: "fosun", mode: "fixture", quality: "PASS", as_of: meta().as_of, capability_expires_at: null, contract_hash: null, next_action: "只读研究模式。", version: 1 }],
      meta: meta(),
    }),
  }));
  await page.route("**/api/v1/workbench/overview", route =>
    route.fulfill({ json: { ...payload, data: { ...payload.data, activity: null, research_preview: null } } }));
  await page.route("**/api/v1/workbench", route => route.fulfill({ json: payload }));
}

test("workbench distinguishes the send hold from saved SEC checks", async ({ page }) => {
  const payload = readyWorkbench();
  const online = payload.data.loop;
  payload.data.loop = { ...online, status: "degraded", reason_code: "READ_PROBE_PAUSE_UNCONFIRMED" };
  const methods: string[] = [];
  await installFixtures(page, payload, methods);
  await page.goto("/workspace");

  const readiness = page.getByRole("region", { name: "运行就绪与阻断" });
  await expect(readiness).toContainText("宿主仍有心跳");
  await expect(readiness).toContainText("暂停写入未获确认，付费研究和通知已禁止");
  await expect(readiness).toContainText("SEC 五分钟检查以对应股票的已保存记录为准");
  await expect(readiness).not.toContainText("SEC 五分钟检查已暂停");

  payload.data.loop = online;
  await page.getByRole("button", { name: "刷新工作台", exact: true }).click();
  await expect(readiness).not.toContainText("暂停写入未获确认");
  expect(methods).toEqual(["GET overview", "GET overview"]);
});

test("daily single-study refusal is specific and never automatically resubmits", async ({ page }) => {
  await installFixtures(page, readyWorkbench(), []);
  const methods: string[] = [];
  await page.route("**/api/v1/paper/manual-requests", async (route) => {
    methods.push(route.request().method());
    await route.fulfill({ status: 409, json: { error: { code: "PROPOSAL_NOT_EXECUTABLE",
      message: "private material", details: { reason_code: "SINGLE_SOL_BUDGET_SCOPE_ALREADY_EXISTS" } } } });
  });
  await page.goto("/workspace");
  await verifyButton(page).click();
  await page.getByRole("button", { name: "研究并持续监控", exact: true }).click();
  await page.getByRole("button", { name: "确认提交研究" }).click();
  const panel = page.getByRole("region", { name: "开始研究与内部模拟", exact: true });
  await expect(panel.getByText("当日单股研究额度已登记，不能再次申请；原请求费用与预算按原记录保留。", { exact: true })).toBeVisible();
  await expect(panel.getByText(/提交结果尚未确认|private material/)).toHaveCount(0);
  expect(methods).toEqual(["POST"]);
  await expect(panel.getByRole("button", { name: "仅研究", exact: true })).toBeDisabled();
  await expect(panel.getByRole("button", { name: "研究并持续监控", exact: true })).toBeDisabled();
  await expect(panel.getByRole("button", { name: "开始新的请求", exact: true })).toBeVisible();
  await expect(panel.getByRole("button", { name: "核对原请求" })).toHaveCount(0);
  await page.reload();
  await expect(verifyButton(page)).toBeVisible();
  await expect(startButtons(page)).toHaveCount(0);
  await verifyButton(page).click();
  await expect(panel.getByRole("button", { name: "研究并持续监控", exact: true })).toBeEnabled();
  expect(methods).toEqual(["POST"]);
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
});

test("manual start survives refresh as a readonly original-request lookup", async ({ page }) => {
  const reads: string[] = [];
  await installFixtures(page, readyWorkbench(), reads);
  const calls: { method: string; key: string | undefined }[] = [];
  const receipt = { request_id: "0198f7a0-1111-7777-8111-111111111111", mode: "research_and_monitor", research_contract: "independent_monitor_research_v1", requested_at: "2026-10-09T14:00:00Z", status: "queued", code: "MANUAL_REQUEST_QUEUED", cycle_id: null, execution_locked: true };
  await page.route("**/api/v1/paper/manual-requests", async (route) => {
    const request = route.request();
    calls.push({ method: request.method(), key: request.headers()["idempotency-key"] });
    if (request.method() === "POST") expect(request.postDataJSON()).toEqual({ mode: "research_and_monitor" });
    await route.fulfill({ json: { data: receipt, meta: meta() } });
  });
  await page.goto("/workspace");
  await verifyButton(page).click();
  await expect(page.getByRole("button", { name: "研究并持续监控", exact: true })).toBeEnabled();
  expect(calls).toHaveLength(0);
  await page.getByRole("button", { name: "研究并持续监控", exact: true }).click();
  await page.getByRole("button", { name: "确认提交研究" }).click();
  await expect(page.getByText("已登记，等待宿主处理", { exact: true })).toBeVisible();
  await expect(page.getByRole("button", { name: "研究并内部模拟", exact: true })).toBeDisabled();
  await page.reload();
  await expect(page.getByText("已登记，等待宿主处理", { exact: true })).toBeVisible();
  expect(calls.filter((call) => call.method === "POST")).toHaveLength(1);
  expect(reads).toEqual(["GET overview", "GET full", "GET overview"]);
  await expect(startButtons(page)).toHaveCount(3);
  for (const button of await startButtons(page).all()) await expect(button).toBeDisabled();
  expect(calls.length).toBeGreaterThan(1);
  expect(calls.slice(1).every((call) => call.method === "GET" && call.key === calls[0].key)).toBe(true);
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
});

for (const viewport of [{ name: "desktop", width: 1440, height: 1000 }, { name: "mobile", width: 390, height: 844 }]) {
  test(`${viewport.name} acknowledged unknown resets locally and a new start uses a new key`, async ({ page }) => {
    await page.setViewportSize({ width: viewport.width, height: viewport.height });
    await installFixtures(page, readyWorkbench(), []);
    await page.addInitScript(() => sessionStorage.setItem("nexus-manual-paper-attempt-v1", JSON.stringify({ key: "old-unknown", mode: "research_only" })));
    const calls: { method: string; key: string | undefined }[] = [];
    const unknown = { request_id: "0198f7a0-1111-7777-8111-111111111111", mode: "research_only", requested_at: "2026-10-09T14:00:00Z", status: "unknown", code: "MANUAL_RESULT_UNKNOWN", cycle_id: null, execution_locked: true, preparation_disposition: "unknown_acknowledged" };
    await page.route("**/api/v1/paper/manual-requests", async (route) => {
      const request = route.request();
      calls.push({ method: request.method(), key: request.headers()["idempotency-key"] });
      if (request.method() === "GET") await route.fulfill({ json: { data: unknown, meta: meta() } });
      else {
        expect(request.postDataJSON()).toEqual({ mode: "research_and_monitor" });
        expect(request.headers()["idempotency-key"]).not.toBe("old-unknown");
        await route.fulfill({ json: { data: { ...unknown, mode: "research_and_monitor", research_contract: "independent_monitor_research_v1", request_id: "0198f7a0-2222-7777-8111-111111111111", status: "queued", code: "MANUAL_REQUEST_QUEUED", preparation_disposition: null }, meta: meta() } });
      }
    });
    await page.goto("/workspace");
    const panel = page.getByRole("region", { name: "开始研究与内部模拟" });
    await expect(panel.getByText("周期结果尚未确认", { exact: true })).toBeVisible();
    await expect(panel).toContainText("历史调用、费用和预算保持原样");
    await page.reload();
    await expect(panel.getByRole("button", { name: "开始新的请求" })).toBeVisible();
    expect(calls.every((call) => call.method === "GET" && call.key === "old-unknown")).toBe(true);
    await panel.screenshot({ path: `test-results/acknowledged-unknown-${viewport.name}.png` });
    await panel.getByRole("button", { name: "开始新的请求" }).click();
    expect(await page.evaluate(() => sessionStorage.getItem("nexus-manual-paper-attempt-v1"))).toBeNull();
    await expect(startButtons(page)).toHaveCount(0);
    await verifyButton(page).click();
    await expect(panel.getByRole("button", { name: "研究并持续监控", exact: true })).toBeEnabled();
    expect(calls.every((call) => call.method === "GET")).toBe(true);
    await panel.getByRole("button", { name: "研究并持续监控", exact: true }).click();
    await page.getByRole("button", { name: "确认提交研究" }).click();
    await expect(panel.getByText("已登记，等待宿主处理", { exact: true })).toBeVisible();
    expect(calls.filter((call) => call.method === "POST")).toHaveLength(1);
  });
}

test("unknown reset requires a confirmed disposition and loses it after failed readback", async ({ page }) => {
  await installFixtures(page, readyWorkbench(), []);
  await page.addInitScript(() => sessionStorage.setItem("nexus-manual-paper-attempt-v1", JSON.stringify({ key: "old-unknown", mode: "research_only" })));
  let stage = "unaccepted";
  const methods: string[] = [];
  await page.route("**/api/v1/paper/manual-requests", async (route) => {
    methods.push(route.request().method());
    if (stage === "failed") return route.fulfill({ status: 409, json: { error: { details: { reason_code: "MANUAL_PREPARATION_ACK_BLOCKED" } } } });
    await route.fulfill({ json: { data: { request_id: "0198f7a0-1111-7777-8111-111111111111", mode: "research_only", requested_at: "2026-10-09T14:00:00Z", status: "unknown", code: "MANUAL_RESULT_UNKNOWN", cycle_id: null, execution_locked: true, ...(stage === "accepted" ? { preparation_disposition: "unknown_acknowledged" } : {}) }, meta: meta() } });
  });
  await page.goto("/workspace");
  const panel = page.getByRole("region", { name: "开始研究与内部模拟" });
  await expect(panel.getByText("周期结果尚未确认", { exact: true })).toBeVisible();
  await expect(panel.getByRole("button", { name: "开始新的请求" })).toHaveCount(0);
  stage = "accepted";
  await panel.getByRole("button", { name: "核对原请求" }).click();
  await expect(panel.getByRole("button", { name: "开始新的请求" })).toBeVisible();
  stage = "failed";
  await panel.getByRole("button", { name: "核对原请求" }).click();
  await expect(panel.getByRole("status")).toContainText("提交结果尚未确认");
  await expect(panel.getByRole("button", { name: "开始新的请求" })).toHaveCount(0);
  await expect(panel.getByRole("button", { name: "仅研究", exact: true })).toBeDisabled();
  expect(methods.every((method) => method === "GET")).toBe(true);
});

for (const kind of ["cancelled_before_call", "unknown_preserved", "cycle_reconciled"] as const) {
  test(`current preparation recovery ${kind} stays read-only and revokes stale proof`, async ({ page }) => {
    await installFixtures(page, readyWorkbench(), []);
    await page.addInitScript(() => sessionStorage.setItem("nexus-manual-paper-attempt-v1", JSON.stringify({ key: "interrupted", mode: "research_only" })));
    let failed = false;
    const methods: string[] = [];
    const cycle = "0198f7a0-2222-7777-8111-111111111111";
    const cancelled = kind === "cancelled_before_call";
    await page.route("**/api/v1/paper/manual-requests", async (route) => {
      methods.push(route.request().method());
      if (failed) return route.fulfill({ status: 409, json: { error: { details: { reason_code: "MANUAL_PREPARATION_RECOVERY_BLOCKED" } } } });
      await route.fulfill({ json: { data: {
        request_id: "0198f7a0-1111-7777-8111-111111111111", mode: "research_only", requested_at: "2026-10-09T14:00:00Z",
        status: cancelled ? "unavailable" : "unknown", code: cancelled ? "MANUAL_PREPARATION_CANCELLED" : "MANUAL_RESULT_UNKNOWN", cycle_id: null, execution_locked: true,
        preparation_recovery: { disposition: kind, external_effects: cancelled ? "not_started" : kind === "cycle_reconciled" ? "cycle_recorded" : "unknown", cycle_id: kind === "cycle_reconciled" ? cycle : null },
      }, meta: meta() } });
    });
    await page.goto("/workspace");
    const panel = page.getByRole("region", { name: "开始研究与内部模拟" });
    await expect(panel).toContainText(cancelled ? "未开始外部操作" : kind === "unknown_preserved" ? "费用和预算继续保留" : "已找回原周期");
    await expect(panel.getByRole("button", { name: "开始新的请求" })).toHaveCount(cancelled ? 1 : 0);
    if (kind === "cycle_reconciled") await expect(panel.getByRole("link", { name: "查看原周期决策" })).toHaveAttribute("href", `/decisions/${cycle}`);
    await panel.screenshot({ path: `test-results/preparation-recovery-${kind}.png` });
    failed = true;
    await panel.getByRole("button", { name: "核对原请求" }).click();
    await expect(panel.getByRole("status")).toContainText("提交结果尚未确认");
    await expect(panel.getByRole("button", { name: "开始新的请求" })).toHaveCount(0);
    await expect(panel.getByRole("link", { name: "查看原周期决策" })).toHaveCount(0);
    expect(methods.every((method) => method === "GET")).toBe(true);
  });
}

for (const width of [390, 1440]) {
  test(`pure three-stock research readback at width ${width} stays read-only`, async ({ page }) => {
    const { researchReceipt } = await import("../unit/manual-paper/research-fixture");
    await page.setViewportSize({ width, height: 1000 });
    await installFixtures(page, readyWorkbench(), []);
    await page.addInitScript(() => sessionStorage.setItem("nexus-manual-paper-attempt-v1", JSON.stringify({ key: "pure-new", mode: "research_only" })));
    const methods: string[] = [];
    await page.route("**/api/v1/paper/manual-requests", async (route) => {
      methods.push(route.request().method());
      await route.fulfill({ json: { data: researchReceipt, meta: meta() } });
    });
    await page.goto("/workspace");
    const panel = page.getByRole("region", { name: "开始研究与内部模拟" });
    await expect(panel.getByText("研究处理已完成", { exact: true })).toBeVisible();
    await expect(panel.getByText("内容受限", { exact: true })).toHaveCount(2);
    await expect(panel).toContainText("远端最新状态未核实");
    await expect(panel).toContainText("正式决策仍须重新核验当时资料与风控");
    const links = panel.getByRole("link", { name: /查看第.*只证券研究/ });
    await expect(links).toHaveCount(3);
    for (const [index, member] of researchReceipt.research.members.entries()) {
      await expect(links.nth(index)).toHaveAttribute("href", `/research/${member.instrument_id}?run_id=${member.run_id}`);
    }
    await page.reload();
    await expect(panel.getByText("研究处理已完成", { exact: true })).toBeVisible();
    expect(methods.length).toBeGreaterThan(1);
    expect(methods.every((method) => method === "GET")).toBe(true);
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
    await panel.screenshot({ path: `test-results/pure-research-${width}.png` });
  });
}

for (const viewport of [{ name: "desktop", width: 1440, height: 1000 }, { name: "mobile", width: 390, height: 844 }]) {
  test(`${viewport.name} frozen activity keeps sources and modes until a refresh invalidates it`, async ({ page }) => {
    await page.setViewportSize({ width: viewport.width, height: viewport.height });
    await page.emulateMedia({ reducedMotion: "reduce" });
    const payload = readyWorkbench();
    const id = "00000000-0000-4000-8000-000000000001";
    const instrument = "00000000-0000-4000-8000-000000000002";
    const run = "00000000-0000-4000-8000-000000000003";
    Object.assign(payload.data, { activity: {
      read_at: "2026-10-23T08:00:00Z", read_status: "complete", scopes: [{
        mode: "research_and_paper", today_registered: 1, today_started: 1, registration_date: "2026-10-23", decision_session: "2026-10-23",
        selection: "today", request_id: id, cycle_id: agentPaperCycle.cycle_id, requested_at: "2026-10-23T07:00:00Z", status: "completed",
        reason_code: "RESEARCH_OUTPUT_NOT_ACTIONABLE", trigger: "manual", historical: false, occupancy: "not_indicated",
        portfolio_status: "deferred", portfolio_reason_code: "RESEARCH_OUTPUT_NOT_ACTIONABLE", href: `/decisions/${agentPaperCycle.cycle_id}`,
        candidates: [{ instrument_id: instrument, symbol: "AAPL", run_id: run, snapshot_id: id, research_as_of: "2026-10-23T07:30:00Z",
          run_status: "completed", job_status: "succeeded", quality: "partial", read_status: "verified", reason_code: "RESEARCH_OUTPUT_NOT_ACTIONABLE",
          href: `/research/${instrument}?run_id=${run}`, has_more: false, limitations: [
            { source: "system", kind: "reason", text: "研究未通过交易准入", impact: null, truncated: false },
            { source: "model", kind: "missing_evidence", text: "历史分母适用范围仍需核对", impact: "估值判断受限", truncated: true },
            { source: "model", kind: "uncertainties", text: "未来需求仍存在不确定性", impact: null, truncated: false },
          ] },
        { instrument_id: id, symbol: "NVDA", run_id: null, snapshot_id: null, research_as_of: null, run_status: null, job_status: "queued", quality: null,
          read_status: "unavailable", reason_code: null, href: null, limitations: [], has_more: false }],
      }, { mode: "research_only", today_registered: 0, today_started: 0, registration_date: "2026-10-23", decision_session: null,
        selection: "none", request_id: null, cycle_id: null, requested_at: null, status: null, reason_code: null, trigger: null,
        historical: false, occupancy: "not_indicated", portfolio_status: "not_applicable", portfolio_reason_code: null, href: null, candidates: [] }],
    } });
    const methods: string[] = [];
    await installFixtures(page, payload, methods);
    await page.goto("/workspace");
    await expect(verifyButton(page)).toBeEnabled();
    expect(methods).toEqual(["GET overview"]);
    const initialRead = page.waitForResponse((response) =>
      new URL(response.url()).pathname === "/api/v1/workbench"
      && response.request().method() === "GET");
    await verifyButton(page).click();
    expect((await initialRead).status()).toBe(200);
    await expect(page.getByRole("region", { name: "交易工作台页面" })).toHaveAttribute("data-state", "ready");
    const summary = page.getByRole("region", { name: "本轮运行与研究限制" });
    await expect(summary).toContainText("组合判断暂缓");
    await expect(summary.getByRole("region", { name: "纯研究" })).toContainText("今日手动未登记");
    await expect(summary.getByRole("article", { name: "AAPL 本轮研究" })).toContainText("研究已完成 · 结论受限");
    await expect(summary.getByRole("article", { name: "NVDA 本轮研究" })).toContainText("等待执行");
    const expand = summary.getByText("展开更多已保存限制", { exact: true });
    await expand.focus();
    await page.keyboard.press("Enter");
    await expect(summary.getByText("未来需求仍存在不确定性", { exact: true })).toBeVisible();
    await expect(summary).toContainText("模型所述限制不等于系统已独立证实");
    await expect(summary.getByRole("link", { name: "查看 AAPL 原研究" })).toHaveAttribute("href", `/research/${instrument}?run_id=${run}`);
    await summary.getByText("查看本轮对象信息", { exact: true }).click();
    await expect(summary.locator("details").filter({ has: page.getByText("查看本轮对象信息", { exact: true }) }).getByText(id, { exact: true })).toBeVisible();
    await assertReleaseAccessibility(page);
    await summary.screenshot({ path: `test-results/workbench-activity-${viewport.name}.png` });
    await expect(startButtons(page)).toHaveCount(0);
    await page.route("**/api/v1/workbench/overview", route => route.fulfill({ status: 503, json: { error: { code: "UNAVAILABLE" } } }));
    await page.getByRole("button", { name: "刷新工作台" }).click();
    await expect(page.getByRole("region", { name: "交易工作台页面" })).toHaveAttribute("data-state", "stale");
    const decision = page.getByRole("region", { name: "最新决策" });
    await expect(decision.getByText("AAPL")).toBeVisible();
    await expect(summary.getByRole("article", { name: "AAPL 本轮研究" })).toHaveCount(0);
    await expect(summary.getByRole("link", { name: "查看 AAPL 原研究" })).toHaveCount(0);
    await expect(startButtons(page)).toHaveCount(0);
    expect(methods).toEqual(["GET overview", "GET full", "GET overview"]);
    await page.route("**/api/v1/workbench/overview", route => route.fulfill({ status: 403, json: { error: { code: "FORBIDDEN" } } }));
    await page.getByRole("button", { name: "刷新工作台" }).click();
    await expect(page.getByRole("region", { name: "交易工作台页面" })).toHaveAttribute("data-state", "forbidden");
    await expect(summary).toHaveCount(0);
    await expect(decision).toHaveCount(0);
    expect(methods).toEqual(["GET overview", "GET full", "GET overview", "GET overview"]);
  });
}

for (const width of [390, 1440]) {
  test(`precycle quote failure stays read-only at ${width}`, async ({ page }) => {
    await page.setViewportSize({ width, height: 1000 });
    const payload = readyWorkbench();
    payload.data.latest_cycle = null;
    payload.data.session.status = "stopped";
    payload.data.session.cycle_count = 0;
    payload.data.session.completed_count = 0;
    payload.data.session.latest_result_code = null;
    payload.data.readiness = { stage: "data", blocker: "data_missing", reason_code: "SCHWAB_L1_INCOMPLETE", previous_cycle_id: null, changes: [] };
    const methods: string[] = [];
    await installFixtures(page, payload, methods);
    await page.goto("/workspace");
    const region = page.getByRole("region", { name: "运行就绪与阻断" });
    const quoteFailure = region.getByText(/自动启动时行情准备失败，本轮未创建研究周期/);
    await expect(quoteFailure).toBeInViewport();
    await expect(region).toContainText("不能据此推断授权过期或行情源的具体原因");
    await expect(region.getByRole("button")).toHaveCount(0);
    await expect(page.getByText("实盘锁定", { exact: true })).toBeVisible();
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
    await page.getByRole("button", { name: "刷新工作台", exact: true }).click();
    await expect(region).toContainText("SCHWAB_L1_INCOMPLETE");
    await expect.poll(() => methods).toEqual(["GET overview", "GET overview"]);
    await page.screenshot({ path: `test-results/precycle-quote-${width}.png`, fullPage: true });
  });
}

for (const width of [390, 1280]) {
  for (const independent_disposition of ["unknown_acknowledged", "recheck_required"]) {
    test(`independent disposition ${independent_disposition} at width ${width} is read-only`, async ({ page }) => {
      const { independentUnknownReceipt } = await import("../unit/manual-paper/research-fixture");
      await page.setViewportSize({ width, height: 900 });
      await installFixtures(page, readyWorkbench(), []);
      await page.addInitScript(() => sessionStorage.setItem("nexus-manual-paper-attempt-v1", JSON.stringify({ key: "independent-unknown", mode: "research_and_monitor" })));
      const methods: string[] = [];
      await page.route("**/api/v1/paper/manual-requests", async (route) => {
        methods.push(route.request().method());
        await route.fulfill({ json: { data: { ...independentUnknownReceipt, independent_disposition }, meta: meta() } });
      });
      await page.goto("/workspace");
      await expect(page.getByText(independent_disposition === "unknown_acknowledged" ? /独立研究未知影响已明确接受/ : /独立研究的接受记录需要重新核验/)).toBeVisible();
      await expect(page.getByText("研究结果尚未确认", { exact: true })).toBeVisible();
      await expect(page.getByRole("button", { name: "研究并持续监控", exact: true })).toBeDisabled();
      await expect(page.getByText("用量未知，保留预算占用", { exact: true })).toBeVisible();
      expect(methods).toEqual(["GET"]);
      await page.screenshot({ path: `test-results/independent-disposition-${independent_disposition}-${width}.png`, fullPage: true });
      if (independent_disposition === "unknown_acknowledged") {
        await page.getByRole("button", { name: "开始新的请求", exact: true }).click();
        await expect(startButtons(page)).toHaveCount(0);
        await verifyButton(page).click();
        await expect(page.getByRole("button", { name: "研究并持续监控", exact: true })).toBeEnabled();
        expect(methods).toEqual(["GET"]);
      } else {
        await expect(page.getByRole("button", { name: "开始新的请求", exact: true })).toHaveCount(0);
      }
    });
  }
}

for (const [reason, message] of [
  ["INDEPENDENT_HISTORY_SCOPE_UNSUPPORTED", "本独立请求不适用已接受的历史例外，旧身份不会升级。"],
  ["INDEPENDENT_HISTORY_PROOF_INVALID", "绑定的历史处置证明缺失或已变更，暂不能继续发送。"],
  ["INDEPENDENT_NATURAL_BUDGET_PROTECTED", "扣除原预留及自然研究所需额度后，本次独立研究预算不足。"],
  ["INDEPENDENT_NATURAL_WINDOW_PROTECTED", "剩余时间不足以完成独立研究及清理，须保留自然调度窗口。"],
  ["INDEPENDENT_ECONOMIC_SCOPE_CONFLICT", "当前已有经济预算保护，本独立研究不能同时准入。"],
  ["INDEPENDENT_RECHECK_UNAVAILABLE", "本次派发复验未通过，未获得新的发送许可。"],
]) {
  test(`independent history refusal ${reason} is precise and never resubmits`, async ({ page }) => {
    await installFixtures(page, readyWorkbench(), []);
    const methods: string[] = [];
    await page.route("**/api/v1/paper/manual-requests", async (route) => {
      methods.push(route.request().method());
      expect(route.request().postDataJSON()).toEqual({ mode: "research_and_monitor" });
      await route.fulfill({ status: 409, json: { error: { code: "PROPOSAL_NOT_EXECUTABLE",
        message: "private material", details: { reason_code: reason } } } });
    });
    await page.goto("/workspace");
    await verifyButton(page).click();
    await page.getByRole("button", { name: "研究并持续监控", exact: true }).click();
    await page.getByRole("button", { name: "确认提交研究" }).click();
    const panel = page.getByRole("region", { name: "开始研究与内部模拟", exact: true });
    await expect(panel.getByText(message, { exact: true })).toBeVisible();
    await expect(panel.getByText(/提交结果尚未确认|private material/)).toHaveCount(0);
    expect(methods).toEqual(["POST"]);
    await expect(panel.getByRole("button", { name: "研究并持续监控", exact: true })).toBeDisabled();
  });
}

test("overview, refocus, refresh and failures never request activity or submit", async ({ page }) => {
  const reads: string[] = [];
  const writes: string[] = [];
  await installFixtures(page, readyWorkbench(), reads);
  await page.route("**/api/**", route => {
    if (route.request().method() === "GET") return route.fallback();
    writes.push(route.request().method());
    return route.abort();
  });
  const workspace = page.getByRole("region", { name: "交易工作台页面" });
  const refresh = page.getByRole("button", { name: "刷新工作台" });
  const status = page.getByRole("status", { name: "工作台状态" });
  await page.goto("/workspace");
  await expect(status).toContainText("概览已就绪");
  await expect(verifyButton(page)).toBeEnabled();
  await expect(startButtons(page)).toHaveCount(0);
  expect(reads).toEqual(["GET overview"]);
  await page.evaluate(() => {
    window.dispatchEvent(new Event("blur"));
    document.dispatchEvent(new Event("visibilitychange"));
    window.dispatchEvent(new Event("focus"));
    window.dispatchEvent(new PageTransitionEvent("pageshow", { persisted: true }));
  });
  await refresh.click();
  await expect(status).toContainText("概览已就绪");
  await expect(startButtons(page)).toHaveCount(0);
  expect(reads).toEqual(["GET overview", "GET overview"]);

  await page.route("**/api/v1/workbench/overview", route => route.fulfill({ status: 503, json: { error: { code: "UNAVAILABLE" } } }));
  await refresh.click();
  await expect(workspace).toHaveAttribute("data-state", "stale");
  await expect(page.getByRole("region", { name: "最新决策" })).toBeVisible();
  await expect(startButtons(page)).toHaveCount(0);
  await page.reload();
  await expect(workspace).toHaveAttribute("data-state", "error");
  await expect(startButtons(page)).toHaveCount(0);
  expect(reads).toEqual(["GET overview", "GET overview", "GET overview", "GET overview"]);
  expect(writes).toEqual([]);
});

test("an unavailable manual budget preview hides starts until a valid estimate is returned", async ({ page }) => {
  const payload = readyWorkbench();
  payload.data.research_preview = null;
  const reads: string[] = [];
  const manual: string[] = [];
  await installFixtures(page, payload, reads);
  await page.route("**/api/v1/paper/manual-requests", route => {
    manual.push(route.request().method());
    return route.abort();
  });
  await page.goto("/workspace");
  await verifyButton(page).click();
  await expect(page.getByText("已核验活动。当前没有可用的手动研究预算预览，手动提交已禁用。定时研究由宿主单独核验。")).toBeVisible();
  await expect(startButtons(page)).toHaveCount(0);
  await expect(page.getByRole("dialog")).toHaveCount(0);
  await expect(page.getByText(/已核验本轮活动。开始研究|选择模式后先查看标的/)).toHaveCount(0);
  payload.data.research_preview = researchPreview(payload.meta.as_of);
  await page.getByRole("button", { name: "重新核验活动与研究限制" }).click();
  await page.getByRole("button", { name: "研究并内部模拟", exact: true }).click();
  await expect(page.getByRole("dialog")).toContainText("USD 8.40");
  await expect(page.getByRole("dialog")).toContainText("待核对");
  await page.getByRole("button", { name: "取消" }).click();
  expect(reads).toEqual(["GET overview", "GET full", "GET full"]);
  expect(manual).toEqual([]);
});

test("Astra SDK preview separates subscription usage from reserved dollars and never submits on cancel", async ({ page }) => {
  const payload = readyWorkbench();
  payload.data.research_preview = astraSdkPreview(payload.meta.as_of);
  const reads: string[] = [];
  const manual: string[] = [];
  await page.route("**/api/v1/**", route => route.fulfill({ status: 404 }));
  await installFixtures(page, payload, reads);
  await page.route("**/api/v1/paper/manual-requests", route => {
    manual.push(route.request().method());
    return route.abort();
  });
  await page.goto("/workspace");
  await verifyButton(page).click();
  for (const name of ["仅研究", "研究并持续监控", "研究并内部模拟"]) {
    await page.getByRole("button", { name, exact: true }).click();
    const dialog = page.getByRole("dialog", { name: `确认${name}` });
    await expect(dialog).toContainText("gpt-6.3-astra");
    await expect(dialog).toContainText("USD 0");
    await expect(dialog).toContainText("USD 43");
    await expect(dialog).toContainText("已有积分");
    await expect(dialog).toContainText("未核对套餐剩余额度");
    await expect(dialog.getByRole("button", { name: "取消" })).toBeFocused();
    expect(await dialog.evaluate(node => node.scrollWidth <= node.clientWidth)).toBe(true);
    await dialog.getByRole("button", { name: "取消" }).click();
  }
  expect(reads).toEqual(["GET overview", "GET full"]);
  expect(manual).toEqual([]);
});

test("one explicit check enables only the two supported batch modes until the next overview", async ({ page }) => {
  const reads: string[] = [];
  const manual: string[] = [];
  await installFixtures(page, readyWorkbench(), reads);
  await page.route("**/api/v1/paper/manual-requests", route => {
    manual.push(route.request().method());
    return route.abort();
  });
  await page.goto("/workspace");
  await verifyButton(page).click();
  const scope = page.getByRole("region", { name: "独立研究与持续监控" });
  await expect(scope).toContainText("今日手动未登记");
  await expect(startButtons(page)).toHaveCount(3);
  await expect(page.getByRole("button", { name: "仅研究", exact: true })).toBeDisabled();
  await expect(page.getByRole("button", { name: "研究并持续监控", exact: true })).toBeEnabled();
  await expect(page.getByRole("button", { name: "研究并内部模拟", exact: true })).toBeEnabled();
  await expect(page.getByText("实盘执行保持锁定。浏览和刷新不会开始新请求。", { exact: true })).toBeVisible();
  const decisionBox = await page.getByRole("region", { name: "最新决策" }).boundingBox();
  const manualStartBox = await page.getByRole("region", { name: "开始研究与内部模拟" }).boundingBox();
  expect(decisionBox!.y).toBeLessThan(manualStartBox!.y);
  expect(reads).toEqual(["GET overview", "GET full"]);
  await page.getByRole("button", { name: "刷新工作台" }).click();
  await expect(page.getByRole("status", { name: "工作台状态" })).toContainText("概览已就绪");
  await expect(verifyButton(page)).toBeEnabled();
  await expect(scope).toHaveCount(0);
  await expect(startButtons(page)).toHaveCount(0);
  expect(reads).toEqual(["GET overview", "GET full", "GET overview"]);
  expect(manual).toEqual([]);
});

test("an explicit check keeps the overview readable and replaces it with one offline snapshot", async ({ page }) => {
  const reads: string[] = [];
  await installFixtures(page, readyWorkbench(), reads);
  const release = Promise.withResolvers<void>();
  const after = readyWorkbench();
  after.data.loop = { ...after.data.loop, status: "offline", reason_code: "HEARTBEAT_STALE" };
  await page.route("**/api/v1/workbench", async route => {
    await release.promise;
    await route.fulfill({ json: after });
  });
  await page.route("**/api/v1/paper/management/portfolio", route => route.fulfill({ json: { data: managementSummary, meta: meta() } }));
  await page.goto("/workspace");
  const refresh = page.getByRole("button", { name: "刷新工作台" });
  try {
    await expect(page.getByText("概览已就绪")).toBeVisible();
    await verifyButton(page).click();
    await expect.poll(() => reads).toEqual(["GET overview", "GET full"]);
    await expect(page.getByRole("region", { name: "最新决策" })).toBeVisible();
    await expect(page.getByRole("region", { name: "内部模拟目标与计划摘要" })).toContainText("目标 V7");
    await expect(page.getByRole("region", { name: "开始研究与内部模拟" })).toHaveCount(0);
    await expect(refresh).toBeEnabled();
  } finally {
    release.resolve();
  }
  await expect(page.getByText("循环离线").first()).toBeVisible();
  await expect(page.getByText("概览已就绪")).toHaveCount(0);
  await expect(startButtons(page)).toHaveCount(0);
  expect(reads).toEqual(["GET overview", "GET full"]);
});

test("refresh aborts a pending activity check and the old response cannot restore entry", async ({ page }) => {
  const reads: string[] = [];
  const payload = readyWorkbench();
  await installFixtures(page, payload, reads);
  const release = Promise.withResolvers<void>();
  await page.route("**/api/v1/workbench", async route => {
    await release.promise;
    await route.fulfill({ json: readyWorkbench() });
  });
  await page.goto("/workspace");
  const failed: string[] = [];
  page.on("requestfailed", request => {
    if (new URL(request.url()).pathname === "/api/v1/workbench") failed.push(request.method());
  });
  try {
    await verifyButton(page).click();
    await expect.poll(() => reads).toEqual(["GET overview", "GET full"]);
    payload.data.loop = { ...payload.data.loop, status: "offline", reason_code: "HEARTBEAT_STALE" };
    await page.getByRole("button", { name: "刷新工作台" }).click();
    await expect(page.getByText("循环离线").first()).toBeVisible();
  } finally {
    release.resolve();
  }
  await expect.poll(() => failed).toEqual(["GET"]);
  await expect(verifyButton(page)).toBeEnabled();
  await expect(page.getByText("循环离线").first()).toBeVisible();
  await expect(startButtons(page)).toHaveCount(0);
  expect(reads).toEqual(["GET overview", "GET full", "GET overview"]);
});
