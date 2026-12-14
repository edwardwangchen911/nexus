import { act, fireEvent, render, screen, within } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { DurableSecDiscovery } from "../../../app/components/durable-sec-discovery";
import { ResearchPanel } from "../../../app/(protected)/research/[instrumentId]/page";
import { researchData } from "./fixtures";
import { disclosureMonitoring, disclosureTrigger } from "./disclosure-monitoring-fixture";
import type { components } from "../../../app/lib/generated/schema";
import { runtimeContractSchemas } from "../../../app/lib/generated/runtime-contract";
const at = "2026-11-17T03:00:00Z";
const view: components["schemas"]["DurableSecView"] = {
  observed_at: at, rule_id: "00000000-0000-4000-8000-000000000001", state: "active",
  effective_at: "2026-11-17T00:00:00Z", forms: ["8-K", "8-K/A"], execution_locked: true,
  latest_check: { scheduled_at: at, checked_at: at, result: "true", coverage: "partial", interval_start: "2026-11-17T00:00:00Z", interval_end: at, reason: null, coverage_details: null },
  event_count: 1, events: [{ event_key: "sec:0000123456:0000123456-26-000099", form: "8-K",
    accepted_at: "2026-11-17T01:00:00Z", first_seen_at: at, metadata_status: "recorded" }],
};
describe("durable SEC discovery facts", () => {
  it("shows the current SEC notice permit independently of the discovery rule", () => {
    const { rerender } = render(<DurableSecDiscovery discovery={view} />);
    expect(screen.queryByText("SEC 公告推送许可")).toBeNull();

    rerender(<DurableSecDiscovery discovery={{ ...view, notice_permit: { active: false, expires_at: null } }} />);
    expect(screen.getByText("规则已启用")).toBeVisible();
    expect(screen.getByText("当前无有效许可")).toBeVisible();

    rerender(<DurableSecDiscovery discovery={{ ...view, notice_permit: { active: true, expires_at: null } }} />);
    expect(screen.getByText("持续有效，直到撤销")).toBeVisible();
    expect(screen.queryByText("当前无有效许可")).toBeNull();

    const expiresAt = "2026-11-17T03:15:00Z";
    rerender(<DurableSecDiscovery discovery={{ ...view, notice_permit: { active: true, expires_at: expiresAt } }} />);
    expect(screen.getByText(/许可有效至/).querySelector("time")).toHaveAttribute("datetime", expiresAt);

    rerender(<DurableSecDiscovery discovery={{ ...view, state: "unknown", notice_permit: null }} />);
    expect(screen.getByText("许可状态待核验")).toBeVisible();
  });

  it("keeps the latest check separate and ignores a late result after choosing a missing bucket", async () => {
    const runId = "00000000-0000-4000-8000-000000000003";
    const older = "2026-11-17T02:55:00Z";
    let finishOld!: (response: Response) => void;
    const fetch = vi.spyOn(globalThis, "fetch")
      .mockImplementationOnce(() => new Promise(resolve => { finishOld = resolve; }))
      .mockResolvedValueOnce(Response.json({ data: {
        rule_id: view.rule_id, scheduled_at: "2026-11-17T03:05:00Z",
        observed_at: "2026-11-17T03:10:00Z", window_verified: true, check_status: "missing",
        check_origin: null, check: null, collection: null, collection_unconfirmed: false,
        execution_locked: true,
      } }));
    try {
      render(<DurableSecDiscovery discovery={view} runId={runId} />);
      const history = within(screen.getByRole("region", { name: "历史 SEC 检查" }));
      const field = history.getByLabelText("五分钟时段（北京时间）");
      const submit = history.getByRole("button", { name: "查看该时段" });
      fireEvent.change(field, { target: { value: "2026-11-17T10:55" } });
      fireEvent.click(submit);
      const [url, first] = fetch.mock.calls[0];
      expect(url).toContain(`/research-runs/${runId}/sec-check?scheduled_at=2026-11-17T02%3A55%3A00.000Z`);
      fireEvent.change(field, { target: { value: "2026-11-17T11:05" } });
      fireEvent.click(submit);
      expect(first?.signal?.aborted).toBe(true);
      expect(await history.findByText("本桶未保存检查，无法确认公告情况。")).toBeVisible();
      await act(async () => finishOld(Response.json({ data: {
        rule_id: view.rule_id, scheduled_at: older, check: view.latest_check,
      } })));
      expect(history.getByText("本桶没有可核验的采集回执。")).toBeVisible();
      expect(history.queryByRole("region", { name: "本桶公告发现检查" })).not.toBeInTheDocument();
      expect(within(screen.getByRole("region", { name: "最近公告发现检查" }))
        .getByText(/新公告 · 部分覆盖/)).toBeVisible();
    } finally {
      fetch.mockRestore();
    }
  });

  it("shows capture failure without changing the previously saved discovery", () => {
    const discovery = { ...view, observed_at: "2026-11-17T03:06:00Z", latest_collection: {
      scheduled_at: "2026-11-17T03:05:00Z", claimed_at: "2026-11-17T03:05:01Z",
      finished_at: "2026-11-17T03:05:31Z", status: "failed" as const,
    } };
    expect(runtimeContractSchemas.DurableSecView.required).not.toContain("latest_collection");
    render(<DurableSecDiscovery discovery={discovery} />);
    const collection = within(screen.getByRole("region", { name: "最近 SEC 采集回执" }));
    const check = within(screen.getByRole("region", { name: "最近公告发现检查" }));
    expect(collection.getByText("采集失败")).toBeVisible();
    expect(collection.getByText("计划采集时间").nextElementSibling?.querySelector("time"))
      .toHaveAttribute("datetime", discovery.latest_collection.scheduled_at);
    expect(check.getByText(/新公告 · 部分覆盖/)).toBeVisible();
    expect(check.getByText("计划检查时间").nextElementSibling?.querySelector("time"))
      .toHaveAttribute("datetime", at);
    expect(screen.getByText("最近采集回执与最近检查属于不同五分钟时段。")).toBeVisible();
  });

  it.each([
    { invalidRows: 0, coverageCopy: "此前留存的原件核验时未发现坏行。" },
    { invalidRows: 2, coverageCopy: "此前留存的原件中有 2 行存在问题，受影响记录保持未知。" },
  ])("labels stale originals when the latest collection failed ($invalidRows invalid rows)", ({ invalidRows, coverageCopy }) => {
    render(<DurableSecDiscovery discovery={{
      ...view,
      latest_collection: { scheduled_at: at, claimed_at: at, finished_at: at, status: "failed" },
      latest_check: {
        scheduled_at: at, checked_at: at, result: "unknown", coverage: "unknown",
        interval_start: null, interval_end: null, reason: "source_stale",
        coverage_details: { unread_history_files: 0, invalid_rows: invalidRows, coverage_start_known: true },
      },
    }} />);
    const collection = within(screen.getByRole("region", { name: "最近 SEC 采集回执" }));
    const check = within(screen.getByRole("region", { name: "最近公告发现检查" }));
    expect(collection.getByText("采集失败")).toBeVisible();
    expect(collection.queryByText(/回执只确认此次归档/)).not.toBeInTheDocument();
    expect(check.getByText(/此前留存的原件已超过新鲜度要求/)).toBeVisible();
    expect(check.getByText(coverageCopy)).toBeVisible();
    expect(check.getByText(/无法确认是否有新公告 · 覆盖范围未知/)).toBeVisible();
  });

  it("does not distinguish equivalent timestamps as separate check periods", () => {
    render(<DurableSecDiscovery discovery={{ ...view, latest_collection: {
      scheduled_at: "2026-11-17T11:00:00+08:00", claimed_at: at, finished_at: at,
      status: "archived",
    } }} />);
    expect(screen.queryByText("最近采集回执与最近检查属于不同五分钟时段。")).not.toBeInTheDocument();
  });

  it("accepts discovery events from an engine without notification readback", () => {
    expect(runtimeContractSchemas.DurableSecEventView.required).not.toContain("notice");
    expect(runtimeContractSchemas.DurableSecEventView.required).not.toContain("event_id");
    render(<DurableSecDiscovery discovery={view} />);
    expect(screen.getByText("暂无可核验通知记录。")).toBeVisible();
  });
  it("distinguishes an unavailable notification permit readback from an inactive permit", () => {
    const { rerender } = render(<DurableSecDiscovery discovery={view} />);
    expect(screen.queryByText("SEC 公告推送许可")).not.toBeInTheDocument();
    rerender(<DurableSecDiscovery discovery={{ ...view, notice_permit: null }} />);
    expect(screen.getByText("许可状态待核验")).toBeVisible();
    rerender(<DurableSecDiscovery discovery={{ ...view, notice_permit: { active: false, expires_at: null } }} />);
    expect(screen.getByText("当前无有效许可")).toBeVisible();
    const expiresAt = "2026-11-17T05:00:00Z";
    rerender(<DurableSecDiscovery discovery={{ ...view, notice_permit: { active: true, expires_at: expiresAt } }} />);
    expect(screen.getByText(/许可有效至/).querySelector("time")).toHaveAttribute("datetime", expiresAt);
  });

  it("explains unread history separately from bad rows without inventing a negative", () => {
    render(<DurableSecDiscovery discovery={{ ...view, latest_check: { ...view.latest_check!, result: "unknown", reason: "coverage_incomplete", coverage_details: { unread_history_files: 1, invalid_rows: 0, coverage_start_known: true } } }} />);
    expect(screen.getByText(/另有 1 份历史分片未纳入本次核验/)).toBeVisible();
    expect(screen.getByText(/已核验原件没有发现坏行/)).toBeVisible();
    expect(screen.getByText(/独立可证的新增仍会单独核验/)).toBeVisible();
    expect(screen.queryByText(/完整覆盖区间未发现新公告/)).not.toBeInTheDocument();
  });
  it("keeps the receipt, source arrival and unproven acceptance cutoff distinct", () => {
    const received = "2026-11-17T03:00:06Z";
    const finished = "2026-11-17T03:00:09Z";
    render(<DurableSecDiscovery discovery={{ ...view, observed_at: "2026-11-17T03:00:12Z",
      latest_collection: { status: "archived", scheduled_at: at, claimed_at: at, finished_at: finished },
      latest_check: {
        ...view.latest_check!, result: "unknown", reason: "accepted_cutoff_unproven",
        evaluation_version: "accepted_cutoff_v1", accepted_complete_through_at: null,
        interval_end: received, source_received_at: received, checked_at: "2026-11-17T03:00:11Z",
        coverage_details: { unread_history_files: 0, invalid_rows: 0, coverage_start_known: true },
      },
    }} />);
    expect(screen.getByText(/回执只确认此次归档/)).toBeVisible();
    expect(screen.getByText("回执时间").nextElementSibling?.querySelector("time")).toHaveAttribute("datetime", finished);
    expect(screen.getByText("本次索引中没有可确认的新增公告 · 部分覆盖")).toBeVisible();
    expect(screen.getByText("SEC 原件收到时间").nextElementSibling?.querySelector("time")).toHaveAttribute("datetime", received);
    expect(screen.getByText("受理覆盖截止").nextElementSibling).toHaveTextContent("未证实");
    expect(screen.getByText(/SEC 索引未标明截至何时受理的公告已全部列出/)).toHaveTextContent("后续检查仍可发现补列的公告");
    expect(screen.getByText(/不按“没有公告”处理/)).toBeVisible();
    expect(screen.queryByText(/完整覆盖区间未发现新公告/)).not.toBeInTheDocument();
  });
  it("keeps the cutoff unknown for a positive historical check without a collection receipt", async () => {
    const bucket: components["schemas"]["SavedSecBucketView"] = {
      scheduled_at: at, observed_at: "2026-11-17T03:05:00Z", rule_id: view.rule_id,
      check: { ...view.latest_check!, evaluation_version: "accepted_cutoff_v1", source_received_at: at,
        accepted_complete_through_at: null,
        coverage_details: { unread_history_files: 1, invalid_rows: 2, coverage_start_known: true } },
      check_origin: "restricted", check_status: "recorded", collection: null, collection_unconfirmed: true,
      window_verified: true, execution_locked: true,
    };
    const fetch = vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(Response.json({ data: bucket }));
    try {
      render(<DurableSecDiscovery discovery={{ ...view, latest_check: null }} runId="00000000-0000-4000-8000-000000000003" />);
      const history = within(screen.getByRole("region", { name: "历史 SEC 检查" }));
      fireEvent.change(history.getByLabelText("五分钟时段（北京时间）"), { target: { value: "2026-11-17T11:00" } });
      fireEvent.click(history.getByRole("button", { name: "查看该时段" }));
      expect(await history.findByText("本桶采集回执待核验。")).toBeVisible();
      expect(history.getByText(/受理的新公告 · 部分覆盖/)).toBeVisible();
      expect(history.getByText("受理覆盖截止").nextElementSibling).toHaveTextContent("未证实");
      expect(history.getByText(/后续检查仍可发现补列的公告/)).toBeVisible();
      expect(history.getByText(/2 行原件存在问题/)).toBeVisible();
      expect(history.getByText(/另有 1 份历史分片/)).toBeVisible();
      expect(history.queryByText(/已归档|不按“没有公告”处理|没有发现坏行/)).not.toBeInTheDocument();
      expect(fetch).toHaveBeenCalledTimes(1);
    } finally {
      fetch.mockRestore();
    }
  });
  it.each(["coverage_conflict", "collection_failed"] as const)("does not recast %s as a missing cutoff", (reason) => {
    render(<DurableSecDiscovery discovery={{ ...view, latest_check: {
      ...view.latest_check!, result: "unknown", reason, evaluation_version: "accepted_cutoff_v1",
      coverage: reason === "collection_failed" ? "unknown" : "partial", accepted_complete_through_at: null,
    } }} />);
    expect(screen.getByText(reason === "collection_failed" ? /原件采集失败/ : /公告元数据存在矛盾/)).toBeVisible();
    expect(screen.queryByText(/后续检查仍可发现补列的公告|受理覆盖截止/)).not.toBeInTheDocument();
  });
  it("labels a historical negative without presenting it as current coverage", () => {
    render(<DurableSecDiscovery discovery={{ ...view, latest_check: {
      ...view.latest_check!, result: "false", coverage: "complete",
    } }} />);
    expect(screen.getByText(/历史记录（按旧口径）/)).toBeVisible();
    expect(screen.getByText(/当前受理区间完整性未知/)).toBeVisible();
    expect(screen.queryByText("受理覆盖截止")).not.toBeInTheDocument();
  });
  it("mounts active discovery beside an expired research plan without granting admission", () => {
    render(<ResearchPanel state="partial" admission={null} submitting={false} notice={null} replay={true} onRefresh={vi.fn()} onRun={vi.fn()}
      research={researchData({ durable_disclosure: view, disclosure_monitoring: disclosureMonitoring({ state: "expired" }) })} />);
    expect(screen.getByRole("region", { name: "长期 SEC 公告发现" })).toBeVisible();
    expect(screen.getByText("规则已启用")).toBeVisible();
    expect(screen.getByText("计划已过期")).toBeVisible();
    expect(screen.queryByRole("button", { name: "重新运行冻结研究" })).not.toBeInTheDocument();
  });
  it.each([["active", "规则已启用"], ["paused", "规则已暂停"], ["revoked", "规则已撤销"], ["unknown", "规则状态待核验"]] as const)("shows %s independently of research expiry", (state, label) => {
    render(<DurableSecDiscovery discovery={{ ...view, state }} />);
    expect(screen.getByText(label)).toBeVisible();
    expect(screen.getByText(/不随旧研究计划到期/)).toBeVisible();
    expect(screen.getByText(/每日增量名额与未知费用仍独立核验/)).toBeVisible();
  });
  it("retains partial positive and distinct acceptance/first-discovery times with no calls", () => {
    const fetch = vi.spyOn(globalThis, "fetch");
    render(<DurableSecDiscovery discovery={view} />);
    expect(screen.getByText(/新公告 · 部分覆盖/)).toBeVisible();
    expect(screen.getByText("SEC 接受时间")).toBeVisible();
    expect(screen.getByText("首次发现时间")).toBeVisible();
    expect(screen.getByText(/未覆盖部分保持未知/)).toBeVisible();
    expect(fetch).not.toHaveBeenCalled(); fetch.mockRestore();
  });
  it("does not contradict a confirmed handset receipt in the matching plan history", () => {
    const event = view.events[0];
    const notice: components["schemas"]["DurableSecNoticeView"] = {
      outbox_id: "00000000-0000-4000-8000-000000000099", status: "published", attempt_count: 1,
      attempted_at: at, finished_at: at, server_result: "accepted",
      device_result: "unknown", failure_reason: null,
      handset_receipt: { status: "confirmed", confirmed_at: at },
    };
    render(<ResearchPanel state="partial" admission={null} submitting={false} notice={null}
      replay={true} onRefresh={vi.fn()} onRun={vi.fn()} research={researchData({
        durable_disclosure: { ...view, events: [{ ...event, notice }] },
        disclosure_monitoring: disclosureMonitoring({ triggers: [
          disclosureTrigger({ event_key: event.event_key, notification_status: "published" }),
        ] }),
      })} />);
    fireEvent.click(screen.getByText(/查看最近.*项披露事件/));
    const discovery = within(screen.getByRole("region", { name: "长期 SEC 公告发现" }));
    const plan = within(screen.getByRole("region", { name: "SEC 披露监控记录" }));
    expect(discovery.getByText("用户确认收到")).toBeVisible();
    expect(plan.getByText("通知发布处理已完成")).toBeVisible();
    expect(plan.queryByText(/设备送达状态未知/)).not.toBeInTheDocument();
  });
  it("does not infer no events from a missing check", () => {
    render(<DurableSecDiscovery discovery={{ ...view, latest_check: null }} />);
    expect(screen.getByText(/尚无可核验的已保存检查；不表示没有公告/)).toBeVisible();
    expect(screen.queryByText(/完整覆盖区间未发现/)).not.toBeInTheDocument();
  });
  it("keeps metadata conflict visible", () => {
    render(<DurableSecDiscovery discovery={{ ...view, events: [{ ...view.events[0], metadata_status: "conflict" }] }} />);
    expect(screen.getByText(/公告元数据出现冲突/)).toBeVisible();
  });
  it.each([["unresolved", "未决"], ["addressed", "已回答"]] as const)("shows the original %s daily review on its exact event", (status, label) => {
    const eventId = "00000000-0000-4000-8000-000000000099";
    const otherId = "00000000-0000-4000-8000-000000000098";
    const rationale = "调查的经营和财务影响仍缺乏证据。";
    const review = { context_hash: "a".repeat(64), items: [{ event_id: eventId, status, rationale, evidence_refs: [] }] };
    const event = view.events[0];
    const discovery: components["schemas"]["DurableSecView"] = { ...view, event_count: 3, events: [
      { ...event, event_id: otherId, event_key: "sec:0000123456:0000123456-26-000098" },
      { ...event, event_id: eventId, research_status: "bound" },
      { ...event, event_key: "sec:0000123456:0000123456-26-000097" },
    ] };
    const research = researchData({ intent: { ...researchData().intent, durable_sec_pending_proposal: review }, durable_disclosure: discovery });
    render(<ResearchPanel state="ready" admission={null} submitting={false} notice={null} replay={true} onRefresh={vi.fn()} onRun={vi.fn()} research={research} />);
    const card = screen.getByRole("heading", { name: "8-K · 0000123456-26-000099" }).closest("article")!;
    expect(within(card).getByText(`本次日研判断 · ${label}`)).toBeVisible();
    expect(within(card).getByText(rationale)).toBeVisible();
    expect(within(card).getByText("已关联增量材料，暂无逐事件处理回执。")).toBeVisible();
    expect(screen.getAllByText(rationale)).toHaveLength(1);
  });
  it("shows all decisions of the selected daily run after its filings leave the recent list", () => {
    const olderEvent = "sec:0000123456:0000123456-26-000091";
    const secondOlderEvent = "sec:0000123456:0000123456-26-000092";
    const recent = Array.from({ length: 5 }, (_, index) => ({
      ...view.events[0], event_key: `sec:0000123456:0000123456-26-00010${index}`,
    }));
    const research = {
      ...researchData({ durable_disclosure: { ...view, event_count: 7, events: recent } }),
      daily_sec_reviews: [
        { event_id: "00000000-0000-4000-8000-000000000091", event_key: olderEvent, judgment: "addressed" as const, rationale: "影响已经核定。", receipt_status: "recorded" as const, receipt_at: at },
        { event_id: "00000000-0000-4000-8000-000000000092", event_key: secondOlderEvent, judgment: "unresolved" as const, rationale: "仍缺后续依据。", receipt_status: "not_recorded" as const, receipt_at: null },
      ],
    };
    render(<ResearchPanel state="ready" admission={null} submitting={false} notice={null} replay={true} onRefresh={vi.fn()} onRun={vi.fn()} research={research} />);
    const review = within(screen.getByRole("region", { name: "本次日研 SEC 逐事件复核" }));
    const first = within(review.getByRole("heading", { name: "0000123456-26-000091" }).closest("article")!);
    const second = within(review.getByRole("heading", { name: "0000123456-26-000092" }).closest("article")!);
    expect(first.getByText("本次日研判断 · 已回答")).toBeVisible();
    expect(first.getByText(/^本次日研已保存处理回执。/)).toBeVisible();
    expect(first.getByText(/北京时间/)).toHaveAttribute("datetime", at);
    expect(second.getByText("本次日研判断 · 未决")).toBeVisible();
    expect(second.getByText("本次日研暂无处理回执。")).toBeVisible();
    expect(within(screen.getByRole("region", { name: "长期 SEC 公告发现" })).getAllByRole("article")).toHaveLength(5);
  });
  it.each([
    ["increment_failed", "原增量研究失败，暂无逐事件处理回执。"],
    ["addressed_daily", "已保存日研的逐事件处理回执。"],
    ["addressed_increment", "已保存增量研究的逐事件处理回执。"],
  ] as const)("shows %s on the original event without an action", (research_status, label) => {
    render(<DurableSecDiscovery discovery={{ ...view, events: [{ ...view.events[0], research_status }] }} />);
    expect(screen.getByText(label)).toBeVisible();
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
  });
  it("shows restricted discovery as observation only with no action or notice", () => {
    render(<DurableSecDiscovery discovery={{ ...view, events: [
      { ...view.events[0], research_status: "observation_only" },
    ] }} />);
    expect(screen.getByText("已记录公告发现，未取得研究处理资格。")).toBeVisible();
    expect(screen.queryByText("暂无可核验通知记录。")).not.toBeInTheDocument();
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
  });
  it("shows the notice receipt independently of restricted research", () => {
    render(<DurableSecDiscovery discovery={{ ...view, events: [
      { ...view.events[0], research_status: "observation_only",
        notice: { outbox_id: "00000000-0000-4000-8000-000000000099", status: "queued",
          attempt_count: 0, server_result: "unconfirmed", device_result: "unknown",
          attempted_at: null, finished_at: null, failure_reason: null } },
    ] }} />);
    expect(screen.getByText("已记录公告发现，未取得研究处理资格。")).toBeVisible();
    expect(screen.getByText("等待领取 · 0 次尝试")).toBeVisible();
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
  });
  it("shows the original preparation rejection without claiming a failed model run", () => {
    const event = { ...view.events[0], research_status: "bound" as const,
      preparation_rejection: { rejected_at: at, reason: "ineligible" as const } };
    render(<DurableSecDiscovery discovery={{ ...view, events: [event] }} />);
    expect(screen.getByText("原增量在准备阶段被拒，未创建研究任务。")).toBeVisible();
    expect(screen.getByText("原回执未记录具体拦截条件。")).toBeVisible();
    expect(screen.queryByText("已关联增量材料，暂无逐事件处理回执。")).not.toBeInTheDocument();
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
  });
  it("shows the original timeout as an unconfirmed server result with one attempt", () => {
    const id = "00000000-0000-4000-8000-000000000099";
    render(<DurableSecDiscovery discovery={{ ...view, events: [{ ...view.events[0], notice: {
      outbox_id: id, status: "dead_letter", attempt_count: 1, attempted_at: at, finished_at: at,
      server_result: "unconfirmed", device_result: "unknown", failure_reason: "READ_TIMEOUT",
    } }] }} />);
    expect(screen.getByText("发送尝试已结束 · 1 次尝试")).toBeVisible();
    expect(screen.getByText("等待 Bark 响应超时")).toBeVisible();
    expect(screen.getByText("手机实收")).toBeVisible();
    expect(screen.getAllByText("待核验")).toHaveLength(2);
    expect(screen.queryByText("Bark 已接受")).not.toBeInTheDocument();
    expect(screen.getByText(id)).toBeInTheDocument();
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
  });
  it("shows a Bark acknowledgment without treating it as device receipt", () => {
    render(<DurableSecDiscovery discovery={{ ...view, events: [{ ...view.events[0], notice: {
      outbox_id: "00000000-0000-4000-8000-000000000099", status: "published", attempt_count: 1,
      attempted_at: at, finished_at: at, server_result: "accepted", device_result: "unknown",
      failure_reason: null,
    } }] }} />);
    expect(screen.getByText("Bark 已接受")).toBeVisible();
    expect(screen.getByText("手机实收")).toBeVisible();
    expect(screen.getByText("待核验")).toBeVisible();
  });
  it("shows the user's independent confirmation without changing the original timeout", () => {
    const notice = {
      outbox_id: "00000000-0000-4000-8000-000000000099", status: "dead_letter" as const,
      attempt_count: 1 as const, attempted_at: at, finished_at: at, server_result: "unconfirmed" as const,
      device_result: "unknown" as const, failure_reason: "READ_TIMEOUT" as const,
      handset_receipt: { status: "confirmed" as const, confirmed_at: at },
    };
    render(<DurableSecDiscovery discovery={{ ...view, events: [{ ...view.events[0], notice }] }} />);
    expect(screen.getByText("用户确认收到")).toBeVisible();
    expect(screen.getByText("用户确认时间")).toBeInTheDocument();
    expect(screen.getByText("等待 Bark 响应超时")).toBeVisible();
    expect(screen.queryByText("Bark 已接受")).not.toBeInTheDocument();
  });
  it("explains an expired attempt while keeping server and device results unconfirmed", () => {
    render(<DurableSecDiscovery discovery={{ ...view, events: [{ ...view.events[0], notice: {
      outbox_id: "00000000-0000-4000-8000-000000000099", status: "dead_letter", attempt_count: 1,
      attempted_at: at, finished_at: at, server_result: "unconfirmed", device_result: "unknown",
      failure_reason: null, closeout_reason: "lease_expired",
    } }] }} />);
    expect(screen.getByText("发送尝试已过期，结果尚未确认。")).toBeVisible();
    expect(screen.getAllByText("待核验")).toHaveLength(2);
    expect(screen.queryByText("Bark 已接受")).not.toBeInTheDocument();
  });

  it.each([
    ["notice_expired", "本条通知已到期"],
    ["permit_expired", "发送许可已到期"],
    ["permit_revoked", "发送许可已撤销"],
  ] as const)("shows an unclaimed notice as unsent for %s", (closeout, label) => {
    render(<DurableSecDiscovery discovery={{ ...view, notice_permit: { active: closeout === "notice_expired", expires_at: null }, events: [{ ...view.events[0], notice: {
      outbox_id: "00000000-0000-4000-8000-000000000099", status: "queued", attempt_count: 0,
      attempted_at: null, finished_at: null, failure_reason: null,
      server_result: "unconfirmed", device_result: "unknown", closeout_reason: closeout,
    } }] }} />);
    expect(screen.getByText(`${label} · 0 次尝试`)).toBeVisible();
    if (closeout === "notice_expired") expect(screen.getByText("持续有效，直到撤销")).toBeVisible();
    expect(screen.getByText("未发送")).toBeVisible();
    expect(screen.getByText("无本次投递")).toBeVisible();
    expect(screen.queryByText(/等待领取/)).not.toBeInTheDocument();
    expect(screen.queryByText("Bark 已接受")).not.toBeInTheDocument();
  });
});
