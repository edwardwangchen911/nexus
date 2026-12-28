import type { components } from "./generated/schema";

type Loop = components["schemas"]["WorkbenchLoopResponse"];

const sdkPause = {
  detail: "行情和 SEC 监控仍按原规则运行，实际结果以回执为准。系统不会自动切换到 API，也不会重放旧任务。",
  restriction: "Astra 研究暂停。请查看本轮运行说明，仍可核对原请求。",
};

const reasons = {
  RESEARCH_PROCESS_UNAVAILABLE: {
    reason: "研究进程失联，已暂停新研究调度。",
    detail: "行情和 SEC 监控按原权限独立核验，实际结果以回执为准。",
    action: "在途研究结果尚未确认。请核对原请求及已保存的回执，勿重复提交。",
    restriction: "研究进程失联，已暂停新研究。仍可核对原请求。",
  },
  ASTRA_NO_RELOAD_UNCONFIRMED: {
    ...sdkPause,
    reason: "本机自动充值关闭证明缺失、过期或未通过账号核验。",
    action: "请先在 Codex 用量与账单页核对同一账号。确认自动充值已关闭后，双击本机「核验自动充值.command」更新证明。更新不会解封已领取的任务。",
  },
  ASTRA_SUBSCRIPTION_UNCONFIRMED: {
    ...sdkPause,
    reason: "暂时无法确认 Astra 订阅是否可用。",
    action: "请核对当前 SDK 的登录状态和可用额度。仅凭这条记录无法判断额度是否用尽。",
  },
} satisfies Partial<Record<NonNullable<Loop["reason_code"]>, { reason: string; action: string } & typeof sdkPause>>;

export const astraPauseReasons = Object.keys(reasons);

export function astraPause(loop?: Loop) {
  const code = loop?.reason_code;
  return loop?.status === "degraded" && code && Object.hasOwn(reasons, code)
    ? reasons[code as keyof typeof reasons]
    : null;
}

// Compare canonical UTC timestamps without losing the backend's microseconds.
function heartbeatInstant(value: unknown): string | null {
  if (typeof value !== "string") return null;
  const match = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,6}))?Z$/.exec(value);
  if (!match || !Number.isFinite(Date.parse(value)) || new Date(value).toISOString().slice(0, 19) !== match[1]) return null;
  return match[1] + (match[2] ?? "").padEnd(6, "0");
}

export function validAstraHeartbeat(loop: Record<string, unknown>): boolean {
  if (typeof loop.reason_code !== "string" || !astraPauseReasons.includes(loop.reason_code)) return true;
  const start = heartbeatInstant(loop.started_at);
  const last = heartbeatInstant(loop.last_seen_at);
  return loop.status === "degraded" && start !== null && last !== null && start <= last;
}
