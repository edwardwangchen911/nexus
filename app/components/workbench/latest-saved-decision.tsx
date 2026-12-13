"use client";

import { useEffect, useState } from "react";
import { isDecisionCycle, type DecisionCycle } from "../decisions/decision-list";
import { isPaperOrder } from "../decisions/decision-timeline";
import type { components } from "../../lib/generated/schema";
import { LatestDecision } from "./latest-decision";

type Order = components["schemas"]["PaperOrderResponse"];
type ReadVersion = object | "error" | "partial";
type SavedDecision =
  | { status: "empty" | "unavailable" }
  | { status: "ready"; cycle: DecisionCycle; orders: Order[] | null };

function responseData(value: unknown): unknown {
  return value && typeof value === "object" && "data" in value ? value.data : undefined;
}

async function readSavedDecision(signal: AbortSignal): Promise<SavedDecision> {
  const options = { cache: "no-store" as const, signal };
  const latest = await fetch("/api/v1/paper/cycles/latest", options);
  if (latest.status === 404) return { status: "empty" };
  if (!latest.ok) return { status: "unavailable" };

  const cycle = responseData(await latest.json());
  if (!isDecisionCycle(cycle)) return { status: "unavailable" };
  if (cycle.order_ids.length === 0) return { status: "ready", cycle, orders: [] };

  // Historical execution needs the exact linked orders, including terminal ones.
  const unverified: SavedDecision = { status: "ready", cycle, orders: null };
  try {
    const response = await fetch(`/api/v1/paper/cycles/${encodeURIComponent(cycle.cycle_id)}`, options);
    if ([401, 403, 404].includes(response.status)) return { status: "unavailable" };
    if (!response.ok) return unverified;
    const detail = responseData(await response.json());
    if (!detail || typeof detail !== "object" || !("cycle" in detail) || !("orders" in detail)
      || !isDecisionCycle(detail.cycle) || detail.cycle.cycle_id !== cycle.cycle_id
      || detail.cycle.decision_session !== cycle.decision_session
      || !Array.isArray(detail.orders) || !detail.orders.every(isPaperOrder)) return unverified;

    const expectedIds = new Set(detail.cycle.order_ids);
    const actualIds = new Set(detail.orders.map((order) => order.order_id));
    if (expectedIds.size !== detail.cycle.order_ids.length || actualIds.size !== detail.orders.length
      || actualIds.size !== expectedIds.size || [...actualIds].some((id) => !expectedIds.has(id))) return unverified;

    return { status: "ready", cycle: detail.cycle, orders: detail.orders };
  } catch {
    return unverified;
  }
}

export function LatestSavedDecision({ readVersion, currentSession }: {
  readVersion: ReadVersion;
  currentSession: string | null;
}): React.ReactElement {
  const [read, setRead] = useState<{ version: ReadVersion; result: SavedDecision } | null>(null);
  useEffect(() => {
    const controller = new AbortController();
    const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(10_000)]);
    function publish(result: SavedDecision): void {
      if (!controller.signal.aborted) setRead({ version: readVersion, result });
    }
    void readSavedDecision(signal).then(publish, () => publish({ status: "unavailable" }));
    return () => controller.abort();
  }, [readVersion]);

  const result = read?.version === readVersion ? read.result : null;
  if (result?.status === "ready") {
    const recordLabel = currentSession === null ? "已保存记录"
      : result.cycle.decision_session !== currentSession ? "历史记录" : undefined;
    return <LatestDecision cycle={result.cycle} orders={result.orders} recordLabel={recordLabel} />;
  }

  const emptyLabel = !result ? "正在读取最近的已保存决策"
    : result.status === "empty" ? "尚无已保存的决策记录" : "最近决策暂不可读取";
  return <LatestDecision cycle={null} orders={null} emptyLabel={emptyLabel} />;
}
