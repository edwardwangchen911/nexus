import fs from "node:fs";
import path from "node:path";
import { expect, test } from "@playwright/test";

const directory = process.env.NEXUS_TEST_MONITOR_BROWSER_DIR;
test.skip(!directory, "requires the isolated SEC daily receipt fixture");

test("the daily research page shows the exact recorded and unresolved SEC events", async ({ page }) => {
  const ready = JSON.parse(fs.readFileSync(path.join(directory!, "ready.json"), "utf8"));
  const writes: string[] = [];
  const errors: string[] = [];
  page.on("request", request => {
    if (request.url().includes("/api/") && request.method() !== "GET") writes.push(request.method());
  });
  page.on("pageerror", error => errors.push(String(error)));
  await page.route("**/*", route =>
    ["127.0.0.1", "localhost"].includes(new URL(route.request().url()).hostname)
      ? route.continue()
      : route.abort(),
  );

  const responsePending = page.waitForResponse(response =>
    new URL(response.url()).pathname === `/api/v1/research-runs/${ready.run_id}`,
  );
  await page.goto(`/research/${ready.instrument_id}?run_id=${ready.run_id}`);
  const response = await responsePending;
  expect(response.status()).toBe(200);
  const data = (await response.json()).data;
  expect(data.run_id).toBe(ready.run_id);
  expect(data.daily_sec_reviews).toEqual(ready.reviews);

  const reviews = page.getByRole("region", { name: "本次日研 SEC 逐事件复核" });
  const cards = reviews.getByRole("article");
  await expect(cards).toHaveCount(2);
  const recorded = cards.filter({ hasText: ready.recorded_event_key.split(":").at(-1) });
  await expect(recorded).toContainText("本次日研判断 · 已回答");
  await expect(recorded).toContainText("本次日研已保存处理回执。");
  const stored = ready.reviews.find((review: { event_key: string }) => review.event_key === ready.recorded_event_key);
  await expect(recorded.locator("time")).toHaveAttribute("datetime", stored.receipt_at);

  const unresolved = cards.filter({ hasText: ready.unresolved_event_key.split(":").at(-1) });
  await expect(unresolved).toContainText("本次日研判断 · 未决");
  await expect(unresolved).toContainText("本次日研暂无处理回执。");
  await expect(unresolved.locator("time")).toHaveCount(0);
  expect(writes).toEqual([]);
  expect(errors).toEqual([]);
});
