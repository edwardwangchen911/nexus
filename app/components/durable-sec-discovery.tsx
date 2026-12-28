import { useEffect, useRef, useState, type FormEvent } from "react";
import type { components } from "../lib/generated/schema";
import { formatDisplayTime } from "../lib/display-format";
import { Badge } from "./ui/badge";

type View = components["schemas"]["DurableSecView"];
type DailyProposal = components["schemas"]["DurableSecPendingProposal"];
type Notice = components["schemas"]["DurableSecNoticeView"];
type ResearchStatus = NonNullable<components["schemas"]["DurableSecEventView"]["research_status"]>;
export const states = { active: "规则已启用", paused: "规则已暂停", revoked: "规则已撤销", unknown: "规则状态待核验" } as const;
const coverage = { complete: "完整覆盖", partial: "部分覆盖", unknown: "覆盖范围未知" } as const;
const results = { true: "发现规则生效后由 SEC 受理的新公告", false: "本次完整覆盖区间未发现新公告", unknown: "本次检查无法确认是否有新公告" } as const;
const reasons = {
  evidence_unverified: "检查依据尚未核验完整。",
  coverage_incomplete: "覆盖依据尚不完整；独立可证的新增仍会单独核验，其余保持未知。",
  accepted_cutoff_unproven: "SEC 索引未标明截至何时受理的公告已全部列出。后续检查仍可发现补列的公告。",
  coverage_conflict: "覆盖记录或公告元数据存在矛盾，受影响部分保持未知。",
  source_stale: "此前留存的原件已超过新鲜度要求。",
  collection_failed: "本轮 SEC 原件采集失败，暂时无法确认是否有新公告。",
  source_invalid: "原件或发行人身份未通过核验。",
  time_invalid: "原件接收时间或核对区间未通过核验。",
  history_invalid: "既有公告身份记录未通过核验。",
  rule_inactive: "本次检查时规则未生效。",
} as const;
const noticeStatuses = {
  queued: "等待领取",
  delivering: "已领取，等待结果",
  published: "已记录响应",
  dead_letter: "发送尝试已结束",
} satisfies Record<Notice["status"], string>;
const researchStatuses = {
  observation_only: "已记录公告发现，未取得研究处理资格。",
  no_receipt: "暂无逐事件处理回执。",
  bound: "已关联增量材料，暂无逐事件处理回执。",
  increment_failed: "原增量研究失败，暂无逐事件处理回执。",
  addressed_increment: "已保存增量研究的逐事件处理回执。",
  addressed_daily: "已保存日研的逐事件处理回执。",
  unverified: "逐事件处理证据待核验。",
} satisfies Record<ResearchStatus, string>;
const dailyReceiptLabels = {
  recorded: "本次日研已保存处理回执。",
  not_recorded: "本次日研暂无处理回执。",
  unverified: "本次日研的处理回执待核验。",
} satisfies Record<components["schemas"]["DailySecReviewItem"]["receipt_status"], string>;
const serverResults = {
  accepted: "Bark 已接受",
  http_error: "收到非成功 HTTP 响应",
  unconfirmed: "待核验",
} satisfies Record<Notice["server_result"], string>;
export const noticeFailureLabels = {
  UNKNOWN: "原始失败原因待核验",
  PAYLOAD_INVALID: "通知内容校验未通过",
  EVENT_UNSUPPORTED: "通知类型校验未通过",
  ENCRYPTION_INVALID: "通知加密配置校验未通过",
  ENCRYPTION_FAILED: "通知加密失败",
  CONNECT_TIMEOUT: "连接 Bark 超时",
  READ_TIMEOUT: "等待 Bark 响应超时",
  WRITE_TIMEOUT: "向 Bark 提交请求超时",
  POOL_TIMEOUT: "等待可用连接超时",
  TRANSPORT_ERROR: "Bark 连接发生错误",
  HTTP_REJECTED: "Bark 返回非成功响应",
  RESPONSE_DECODE: "无法核验 Bark 响应",
  PROVIDER_REJECTED: "Bark 的响应未能确认接受",
} satisfies Record<components["schemas"]["FailureReason"], string>;
export const noticeLeaseExpiryLabel = "发送尝试已过期，结果尚未确认。";
const unsentNoticeLabels = {
  permit_revoked: "发送许可已撤销",
  permit_expired: "发送许可已到期",
  notice_expired: "本条通知已到期",
} satisfies Record<Exclude<NonNullable<Notice["closeout_reason"]>, "lease_expired">, string>;

function NoticeReceipt({ notice }: { notice: Notice }): React.ReactElement {
  const handset = notice.handset_receipt;
  const closeout = notice.closeout_reason;
  const unsent = notice.status === "queued" && notice.attempt_count === 0
    && closeout && closeout !== "lease_expired"
    ? unsentNoticeLabels[closeout]
    : null;
  return <>
    <dl className="decision-card__versions">
      <div><dt>通知记录</dt><dd>{unsent ?? noticeStatuses[notice.status]} · {notice.attempt_count} 次尝试</dd></div>
      <div><dt>通知服务结果</dt><dd>{unsent ? "未发送" : serverResults[notice.server_result]}</dd></div>
      <div><dt>手机实收</dt><dd>{unsent ? "无本次投递" : handset?.status === "confirmed" ? "用户确认收到"
        : handset?.status === "unverified" ? "确认记录无法核验" : "待核验"}</dd></div>
      {handset?.confirmed_at ? <div><dt>用户确认时间</dt>
        <dd>{formatDisplayTime(handset.confirmed_at)}</dd></div> : null}
    </dl>
    {notice.failure_reason ? <p>{noticeFailureLabels[notice.failure_reason]}</p> : null}
    {notice.closeout_reason === "lease_expired" ? <p>{noticeLeaseExpiryLabel}</p> : null}
    <details>
      <summary>通知编号与时间</summary>
      <dl className="decision-card__versions">
        <div><dt>通知编号</dt><dd>{notice.outbox_id}</dd></div>
        {notice.attempted_at ? <div><dt>开始时间</dt><dd>{formatDisplayTime(notice.attempted_at)}</dd></div> : null}
        {notice.finished_at ? <div><dt>结束时间</dt><dd>{formatDisplayTime(notice.finished_at)}</dd></div> : null}
      </dl>
    </details>
  </>;
}

const collectionStatuses = {
  archived: "SEC 索引原件已归档",
  failed: "采集失败",
  unknown: "采集结果待核验",
} as const;

export function DailySecReviews({ reviews }: { reviews: components["schemas"]["DailySecReviewItem"][] }): React.ReactElement {
  return <section className="decision-card" aria-label="本次日研 SEC 逐事件复核">
    <h2>本次日研 SEC 逐事件复核</h2>
    {reviews.map((review) => <article className="decision-card__section" key={review.event_id}>
      <h3>{review.event_key.split(":").at(-1)}</h3>
      <p>本次日研判断 · {review.judgment === "unresolved" ? "未决" : "已回答"}</p>
      <p>{review.rationale}</p>
      <p>{dailyReceiptLabels[review.receipt_status]}{review.receipt_at ? <>
        回执时间 <time dateTime={review.receipt_at}>{formatDisplayTime(review.receipt_at)}</time>
      </> : null}</p>
    </article>)}
  </section>;
}

function CollectionCard({ collection, historical = false }: { collection: NonNullable<View["latest_collection"]>; historical?: boolean }) {
  return <section className="decision-card__section" aria-label={historical ? "本桶 SEC 采集回执" : "最近 SEC 采集回执"}>
      <h3>{historical ? "本桶 SEC 采集回执" : "最近 SEC 采集回执"}</h3>
      <p>{collectionStatuses[collection.status]}</p>
      {collection.status === "archived" ? <p>回执只确认此次归档，无法证明公告已列齐。</p> : null}
      <dl className="decision-card__versions">
        <div><dt>计划采集时间</dt><dd><time dateTime={collection.scheduled_at}>{formatDisplayTime(collection.scheduled_at)}</time></dd></div>
        <div><dt>领取时间</dt><dd>{formatDisplayTime(collection.claimed_at)}</dd></div>
        {collection.finished_at ? <div><dt>回执时间</dt><dd><time dateTime={collection.finished_at}>{formatDisplayTime(collection.finished_at)}</time></dd></div> : null}
      </dl>
    </section>;
}

function CheckCard({ check, historical = false }: { check: NonNullable<View["latest_check"]>; historical?: boolean }) {
  const unprovenCutoff = check.evaluation_version === "accepted_cutoff_v1"
    && check.coverage === "partial" && check.accepted_complete_through_at == null
    && (check.result === "true" || check.reason === "accepted_cutoff_unproven");
  const summary = unprovenCutoff && check.result === "unknown"
    ? "本次索引中没有可确认的新增公告"
    : results[check.result];
  const staleOriginals = check.reason === "source_stale";
  const invalidRows = check.coverage_details?.invalid_rows ?? 0;
  const rowIssue = staleOriginals
    ? `此前留存的原件中有 ${invalidRows} 行存在问题`
    : `${invalidRows} 行原件存在问题`;

  return <section className="decision-card__section" aria-label={historical ? "本桶公告发现检查" : "最近公告发现检查"}>
      <h3>{historical ? "本桶保存的检查" : "最近已保存检查"}</h3>
      {!check.evaluation_version && check.coverage === "complete" ? <>
        <p>{check.result === "false" ? "历史记录（按旧口径）· 当时保存为完整覆盖、未发现新公告" : "历史记录（按旧口径）· 当时保存为完整覆盖"}</p>
        <p>{historical ? "本桶完整受理覆盖仍未知。" : "当前受理区间完整性未知，等待按新口径完成下一次常规检查。"}</p>
      </> : <p>{summary} · {coverage[check.coverage]}</p>}
      {!check.evaluation_version && check.interval_start && check.interval_end ? <p>历史记录区间：{formatDisplayTime(check.interval_start)} 至 {formatDisplayTime(check.interval_end)}。</p> : null}
      <dl className="decision-card__versions">
        <div><dt>计划检查时间</dt><dd><time dateTime={check.scheduled_at}>{formatDisplayTime(check.scheduled_at)}</time></dd></div>
        {check.source_received_at ? <div><dt>SEC 原件收到时间</dt><dd><time dateTime={check.source_received_at}>{formatDisplayTime(check.source_received_at)}</time></dd></div> : null}
        <div><dt>实际检查时间</dt><dd><time dateTime={check.checked_at}>{formatDisplayTime(check.checked_at)}</time></dd></div>
        {unprovenCutoff ? <div><dt>受理覆盖截止</dt><dd>未证实</dd></div> : null}
      </dl>
      <p>这是当时的保存结果，不代表当前资料仍然新鲜。</p>
      {check.result === "true" && check.coverage !== "complete" ? <p>已独立确认的新增公告仍成立。未覆盖部分保持未知。</p> : null}
      {unprovenCutoff && check.result === "true" ? <p>{reasons.accepted_cutoff_unproven}</p> : null}
      {check.result === "unknown" ? <p>{reasons[check.reason ?? "evidence_unverified"]}不按“没有公告”处理。</p> : null}
      {check.coverage_details ? <div>
        {check.coverage_details.unread_history_files ? <p>另有 {check.coverage_details.unread_history_files} 份历史分片未纳入本次核验。历史分片只影响可查的历史范围。</p> : null}
        <p>{invalidRows ? `${rowIssue}，受影响记录保持未知。` : staleOriginals
          ? "此前留存的原件核验时未发现坏行。"
          : "已核验原件没有发现坏行。"}</p>
        {!check.coverage_details.coverage_start_known ? <p>本次覆盖起点尚未核验。</p> : null}
      </div> : null}
    </section>;
}

type SavedBucket = components["schemas"]["SavedSecBucketView"];

function SavedBucketLookup({ runId, ruleId }: { runId: string; ruleId: string }) {
  const [time, setTime] = useState("");
  const [request, setRequest] = useState<{ slot: string; status: "pending" | "failed"; result?: never } | { slot: string; status: "ready"; result: SavedBucket } | null>(null);
  const pending = useRef<AbortController | null>(null);
  useEffect(() => () => pending.current?.abort(), []);

  function reset(next: string) {
    pending.current?.abort();
    setRequest(null);
    setTime(next);
  }

  async function lookup(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const chosen = new Date(`${time}:00+08:00`);
    if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$/.test(time) || !Number.isFinite(chosen.getTime())) return;
    const slot = chosen.toISOString();
    pending.current?.abort();
    const controller = new AbortController();
    pending.current = controller;
    setRequest({ slot, status: "pending" });
    try {
      const query = new URLSearchParams({ scheduled_at: slot });
      const reply = await fetch(`/api/v1/research-runs/${encodeURIComponent(runId)}/sec-check?${query}`, {
        headers: { accept: "application/json" }, signal: controller.signal,
      });
      if (!reply.ok) throw new Error("SEC bucket read failed");
      const { data }: { data: SavedBucket } = await reply.json();
      if (data.rule_id !== ruleId || Date.parse(data.scheduled_at) !== chosen.getTime()) {
        throw new Error("SEC bucket identity mismatch");
      }
      if (!controller.signal.aborted) setRequest({ slot, status: "ready", result: data });
    } catch {
      if (!controller.signal.aborted) setRequest({ slot, status: "failed" });
    }
  }

  const result = request?.result;
  return <section className="decision-card__section" aria-label="历史 SEC 检查">
    <h3>历史 SEC 检查</h3>
    <form onSubmit={lookup}>
      <label>五分钟时段（北京时间） <input type="datetime-local" value={time} step={300} required
        onChange={event => reset(event.currentTarget.value)} /></label>
      <button type="submit">查看该时段</button>
      {request ? <button type="button" onClick={() => reset("")}>返回最新</button> : null}
    </form>
    {request ? <p>所选时段：<time dateTime={request.slot}>{formatDisplayTime(request.slot)}</time></p> : null}
    {request?.status === "pending" ? <p role="status">正在读取原时段记录。</p> : null}
    {request?.status === "failed" ? <p role="alert">无法读取该时段。请核对交易日和五分钟时点。</p> : null}
    {result && !result.window_verified ? <p>历史交易窗口未核验。</p> : null}
    {result?.window_verified ? <>
      {result.collection ? <CollectionCard collection={result.collection} historical />
        : <p>{result.collection_unconfirmed ? "本桶采集回执待核验。" : "本桶没有可核验的采集回执。"}</p>}
      {result.check ? <CheckCard check={result.check} historical />
        : <p>{result.check_status === "missing" ? "本桶未保存检查，无法确认公告情况。" : "本桶检查依据待核验。"}</p>}
      {result.check_origin === "restricted" ? <p>本桶检查来自受限只读监控。</p> : null}
    </> : null}
  </section>;
}

export function DurableSecDiscovery({ discovery, dailyProposal, runId }: {
  discovery: View;
  dailyProposal?: DailyProposal | null;
  runId?: string;
}): React.ReactElement {
  const check = discovery.latest_check;
  const collection = discovery.latest_collection;
  const permit = discovery.notice_permit;
  const collectionSlot = Date.parse(collection?.scheduled_at ?? "");
  const checkSlot = Date.parse(check?.scheduled_at ?? "");
  const differentSlots = Number.isFinite(collectionSlot) && Number.isFinite(checkSlot) && collectionSlot !== checkSlot;
  const dailyReviews = new Map(dailyProposal?.items.map((item) => [item.event_id, item]));
  return <section id="research-standing-sec" tabIndex={-1} className="decision-card" aria-label="长期 SEC 公告发现">
    <header className="decision-card__heading"><div><p className="eyebrow">独立于研究有效期 · 只读记录</p><h2>长期 SEC 公告发现</h2></div><Badge>{states[discovery.state]}</Badge></header>
    <p>公告发现规则不随旧研究计划到期；规则已启用不代表宿主当前在线。</p>
    <dl className="decision-card__versions">
      <div><dt>规则生效时间</dt><dd>{formatDisplayTime(discovery.effective_at)}</dd></div>
      <div><dt>公告和通知读取时点</dt><dd>{formatDisplayTime(discovery.observed_at)}</dd></div>
      <div><dt>公告类型</dt><dd>{discovery.forms.length ? discovery.forms.join(" · ") : "待核验"}</dd></div>
      {permit !== undefined ? <div><dt>SEC 公告推送许可</dt><dd>{permit === null ? "许可状态待核验"
        : !permit.active ? "当前无有效许可"
        : permit.expires_at ? <>许可有效至 <time dateTime={permit.expires_at}>{formatDisplayTime(permit.expires_at)}</time></>
        : "持续有效，直到撤销"}</dd></div> : null}
    </dl>
    {collection ? <CollectionCard collection={collection} /> : null}
    {differentSlots ? <p role="note">最近采集回执与最近检查属于不同五分钟时段。</p> : null}
    {check ? <CheckCard check={check} /> : <p>尚无可核验的已保存检查；不表示没有公告。</p>}
    {runId ? <SavedBucketLookup key={`${runId}:${discovery.rule_id}`} runId={runId} ruleId={discovery.rule_id} /> : null}
    <p>共保存 {discovery.event_count} 项新增公告{discovery.event_count > 5 ? "，仅显示最近 5 项" : ""}。首次发现时间不等于公告发布时间；生效前的旧公告不作为新增。</p>
    {discovery.events.map((event) => {
      const review = event.event_id ? dailyReviews.get(event.event_id) : undefined;
      return <article className="decision-card__section" key={event.event_key}>
        <h3>{event.form} · {event.event_key.split(":").at(-1)}</h3>
        <dl className="decision-card__versions"><div><dt>SEC 接受时间</dt><dd>{formatDisplayTime(event.accepted_at)}</dd></div><div><dt>首次发现时间</dt><dd>{formatDisplayTime(event.first_seen_at)}</dd></div></dl>
        {event.metadata_status === "conflict" ? <p>公告元数据出现冲突，后续处理状态待核验。</p> : null}
        {event.research_status !== "observation_only" && review && (review.status === "unresolved" || review.status === "addressed") ? <>
          <p>本次日研判断 · {review.status === "unresolved" ? "未决" : "已回答"}</p>
          <p>{review.rationale}</p>
        </> : null}
        {event.preparation_rejection ? <>
          <p>原增量在准备阶段被拒，未创建研究任务。</p>
          <p>{event.preparation_rejection.reason === "account_unavailable"
            ? "当时账户占用或结算状态未核验通过。"
            : "原回执未记录具体拦截条件。"}</p>
          <p>原拒绝时间：<time dateTime={event.preparation_rejection.rejected_at}>
            {formatDisplayTime(event.preparation_rejection.rejected_at)}
          </time></p>
        </> : event.research_status ? <p>{researchStatuses[event.research_status]}</p> : null}
        {event.notice ? <NoticeReceipt notice={event.notice} />
          : event.research_status !== "observation_only" ? <p>暂无可核验通知记录。</p> : null}
      </article>;
    })}
    <p role="note">公告发现不代表通知已送达或研究已完成。研究有效期、旧事件一次限制、每日增量名额与未知费用仍独立核验；本区不表示可以发起研究或交易，交易保持锁定。</p>
  </section>;
}
