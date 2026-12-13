import { expect, test } from "@playwright/test";

import { overviewData } from "../unit/optimize/fixtures";
import { agentPaperCycle, meta } from "../unit/paper/fixtures";

const expectedNavigation = [
  ["交易工作台", "/workspace"],
  ["决策记录", "/decisions"],
  ["账户与交易", "/portfolio"],
  ["复盘", "/paper#paper-comparison-title"],
  ["设置与运行", "/integrations"],
];

test("mobile drawer keeps both navigation groups nested and enforces the hit-area contract", async ({ page }) => {
  // This test asserts a clean console across both routes without a running engine.
  await page.route("**/api/v1/integrations", route => route.fulfill({ json: { data: [], meta: meta() } }));
  await page.route("**/api/v1/overview**", route => route.fulfill({ json: { data: overviewData(), meta: meta() } }));
  await page.route("**/api/v1/paper/cycles/latest", route => route.fulfill({ json: { data: agentPaperCycle, meta: meta() } }));
  await page.route("**/api/v1/paper/cycles?**", route => route.fulfill({ json: {
    data: {
      items: [agentPaperCycle],
      summary: {
        decision_session: agentPaperCycle.decision_session, status: "completed", cycle_count: 1, completed_count: 1,
        last_completed_decision_at: agentPaperCycle.decision_time, next_eligible_at: null, next_eligible_reason: null,
        latest_result_code: agentPaperCycle.result_code, execution_locked: true,
      },
      version_observation: null, version_history: [], version_evaluation: null,
    }, meta: meta(),
  } }));
  const browserErrors: string[] = [];
  page.on("console", (message) => { if (message.type() === "error") browserErrors.push(message.text()); });
  await page.goto("/overview");

  const drawer = page.locator(".app-shell__drawer");
  const navigationGroups = drawer.locator(":scope > .app-shell__navigation-groups");
  const primaryNavigation = drawer.locator('nav[aria-label="移动主导航"]');
  const systemNavigation = drawer.locator('nav[aria-label="系统（移动）"]');

  await expect(drawer).toBeVisible();
  await expect(navigationGroups).toHaveCount(1);
  await expect(primaryNavigation).toHaveCount(1);
  await expect(systemNavigation).toHaveCount(1);
  await expect(primaryNavigation.locator("..")).toHaveClass("app-shell__navigation-groups");
  await expect(systemNavigation.locator("..")).toHaveClass("app-shell__navigation-groups");

  await drawer.locator("summary").click();
  await expect(primaryNavigation).toBeVisible();
  await expect(systemNavigation).toBeVisible();

  const geometry = await navigationGroups.evaluate((group) => ({
    groupGap: getComputedStyle(group).gap,
    controls: [...group.querySelectorAll<HTMLElement>(".app-shell__navigation-control")].map((control) => {
      const style = getComputedStyle(control);
      const rectangle = control.getBoundingClientRect();
      return {
        minBlockSize: style.minBlockSize,
        minInlineSize: style.minInlineSize,
        height: rectangle.height,
        width: rectangle.width,
      };
    }),
  }));

  expect(geometry.groupGap).toBe("8px");
  expect(geometry.controls).toHaveLength(5);
  for (const control of geometry.controls) {
    expect(control.minBlockSize).toBe("44px");
    expect(control.minInlineSize).toBe("44px");
    expect(control.height).toBeGreaterThanOrEqual(44);
    expect(control.width).toBeGreaterThanOrEqual(44);
  }

  const links = await navigationGroups.getByRole("link").evaluateAll((items) => items.map((item) => [item.textContent?.trim(), item.getAttribute("href")]));
  expect(links).toEqual(expectedNavigation);

  await primaryNavigation.getByRole("link", { name: "决策记录" }).click();
  await expect(page).toHaveURL(/\/decisions$/);
  await expect(drawer).not.toHaveAttribute("open", "");
  expect(browserErrors).toEqual([]);
});

test("root opens the trading workbench", async ({ page }) => {
  await page.goto("/");
  await expect(page).toHaveURL(/\/workspace$/);
});

test("desktop skip link renders above the fixed sidebar", async ({ page }) => {
  await page.setViewportSize({ width: 1024, height: 768 });
  await page.goto("/overview");
  await page.keyboard.press("Tab");

  const skipLink = page.getByRole("link", { name: "跳到主要内容" });
  await expect(skipLink).toBeFocused();
  await expect(skipLink).toBeVisible();
  const geometry = await skipLink.evaluate((link) => {
    const rectangle = link.getBoundingClientRect();
    const sidebar = document.querySelector<HTMLElement>(".app-shell__sidebar");
    const topElement = document.elementFromPoint(rectangle.left + rectangle.width / 2, rectangle.top + rectangle.height / 2);
    return {
      linkZIndex: Number.parseInt(getComputedStyle(link).zIndex, 10),
      sidebarZIndex: sidebar ? Number.parseInt(getComputedStyle(sidebar).zIndex, 10) : 0,
      topElementIsLink: topElement === link || link.contains(topElement),
    };
  });
  expect(geometry.linkZIndex).toBeGreaterThan(geometry.sidebarZIndex);
  expect(geometry.topElementIsLink).toBe(true);
});
