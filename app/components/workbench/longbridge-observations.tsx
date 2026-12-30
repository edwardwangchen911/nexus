import { formatDisplayTime } from "../../lib/display-format";
import type { components } from "../../lib/generated/schema";
import { atLeastAsRecent } from "../../lib/workbench-review";

type Card = components["schemas"]["LongbridgeCard"];
const labels = {
  observed: "已观测", previous_close: "上一交易日收盘", expired: "已过期", unknown: "未知",
} satisfies Record<Card["status"], string>;

function validCard(row: Card, asOf: string): boolean {
  if (!row || typeof row.symbol !== "string" || !/^[A-Z][A-Z0-9.-]*$/.test(row.symbol)
    || typeof row.status !== "string" || !Object.hasOwn(labels, row.status)
    || !atLeastAsRecent(asOf, row.cutoff)
    || (row.received_at !== null && !atLeastAsRecent(asOf, row.received_at))) return false;
  if (row.status === "unknown" || row.status === "expired") return true;
  return row.received_at !== null && atLeastAsRecent(row.received_at, row.cutoff)
    && typeof row.summary === "string" && !!row.summary.trim()
    && (row.change === null || typeof row.change === "string")
    && (row.volume_revisions === null || (Number.isSafeInteger(row.volume_revisions) && row.volume_revisions >= 0));
}

export function LongbridgeObservations({ rows, asOf, readFailed }: {
  rows?: Card[] | null; asOf: string; readFailed: boolean;
}) {
  if (rows === undefined) return null;
  const available = Array.isArray(rows) && rows.length > 0 && rows.every(row => validCard(row, asOf))
    && new Set(rows.map(row => row.symbol)).size === rows.length;
  return <section className="workbench-panel workbench-observations" aria-label="长桥日内观察">
    <header className="workbench-panel__heading">
      <h2>长桥日内观察</h2>
      <time dateTime={asOf}>工作台读取于 {formatDisplayTime(asOf)}</time>
    </header>
    <p className="workbench-muted">每五分钟观察美股常规时段已结束的分钟线，价格不复权。仅供研究和监控，正式定价与模拟成交仍使用嘉信。</p>
    {readFailed ? <p>本次刷新失败，已隐藏上次行情。</p>
      : !available ? <p>暂无可核验的长桥观察记录。</p>
        : <ul>{rows.map(row => {
          const priced = row.status === "observed" || row.status === "previous_close";
          return <li key={row.symbol}>
            <h3>{row.symbol}<span data-status={row.status}>{labels[row.status]}</span></h3>
            {priced ? <>
              <p>{row.summary}</p>
              <p>{row.change || "缺少可比的上次记录，未计算五分钟变化。"}</p>
              {row.volume_revisions !== null && row.volume_revisions > 0 &&
                <small>有 {row.volume_revisions} 根分钟线的成交量被修订，仅供核对。</small>}
            </> : <p>{row.status === "expired" ? "记录超出有效期，已隐藏行情。" : "缺少可核验的分钟线，无法判断走势。"}</p>}
            <small>观察截止 <time dateTime={row.cutoff}>{formatDisplayTime(row.cutoff)}</time></small>
            {row.received_at && <small>接收时间 <time dateTime={row.received_at}>{formatDisplayTime(row.received_at)}</time></small>}
          </li>;
        })}</ul>}
  </section>;
}
