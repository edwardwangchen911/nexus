import { act, fireEvent, render, screen, waitFor, cleanup } from "@testing-library/react";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { ManualPaperStart } from "../../../app/components/workbench/manual-paper-start";
import { astraSdkPreview, independentUnknownReceipt, researchPreview, researchReceipt } from "./research-fixture";
const id = "0198f7a0-1111-7777-8111-111111111111";
const receipt = { request_id: id, mode: "research_only", requested_at: "2026-10-09T14:00:00Z", status: "queued", code: "MANUAL_REQUEST_QUEUED", cycle_id: null, execution_locked: true };
const fetchMock = vi.fn();
const asOf = "2026-09-01T15:30:00Z";
const preview = researchPreview(asOf);
const astra = astraSdkPreview(asOf);
const ready = { preview, asOf };
const storageKey = "nexus-manual-paper-attempt-v1";
const queued = { ...receipt, mode: "research_and_monitor", research_contract: "independent_monitor_research_v1" };
const refusal = (reason_code = "MANUAL_HOST_NOT_READY", code = "PROPOSAL_NOT_EXECUTABLE", status = 409) =>
  Response.json({ error: { code, message: "private", details: { reason_code } } }, { status });

beforeEach(() => {
  vi.useFakeTimers({ toFake: ["Date"] });
  vi.setSystemTime(new Date(asOf));
  sessionStorage.clear();
  fetchMock.mockReset();
  vi.stubGlobal("fetch", fetchMock);
});
afterEach(() => { cleanup(); vi.useRealTimers(); vi.restoreAllMocks(); vi.unstubAllGlobals(); });
it("explains an existing daily single-study scope without retrying or claiming unknown usage", async () => {
  fetchMock.mockResolvedValue(refusal("SINGLE_SOL_BUDGET_SCOPE_ALREADY_EXISTS"));
  render(<ManualPaperStart canStart {...ready} />);
  await waitFor(() => expect(screen.getByRole("button", { name: "研究并持续监控" })).toBeEnabled());
  fireEvent.click(screen.getByRole("button", { name: "研究并持续监控" }));
  fireEvent.click(screen.getByRole("button", { name: "确认提交研究" }));
  await screen.findByText("当日单股研究额度已登记，不能再次申请；原请求费用与预算按原记录保留。");
  expect(screen.queryByText(/提交结果尚未确认/)).not.toBeInTheDocument();
  expect(screen.queryByText("private")).not.toBeInTheDocument();
  expect(fetchMock).toHaveBeenCalledTimes(1);
});
it("mounts without writes, starts only the explicit mode, and prevents duplicate clicks", async () => {
  fetchMock.mockResolvedValue(Response.json({ data: queued }));
  render(<ManualPaperStart canStart {...ready} />);
  await waitFor(() => expect(screen.getByRole("button", { name: "研究并持续监控" })).toBeEnabled());
  expect(fetchMock).not.toHaveBeenCalled();
  fireEvent.click(screen.getByRole("button", { name: "研究并持续监控" }));
  expect(fetchMock).not.toHaveBeenCalled();
  expect(sessionStorage.length).toBe(0);
  const confirm = screen.getByRole("button", { name: "确认提交研究" });
  fireEvent.click(confirm);
  fireEvent.click(confirm);
  await screen.findByText("已登记，等待宿主处理");
  expect(fetchMock).toHaveBeenCalledTimes(1);
  expect(fetchMock.mock.calls[0][1]).toMatchObject({ method: "POST", body: '{"mode":"research_and_monitor"}' });
  expect(screen.getByRole("button", { name: "研究并内部模拟" })).toBeDisabled();
});
it.each([6, 10])("confirms all %i API symbols in one independent request only", async count => {
  const symbols = Array.from({ length: count }, (_, i) => `SYM${i}`);
  fetchMock.mockResolvedValue(Response.json({ data: queued }));
  render(<ManualPaperStart canStart preview={{ ...preview, symbols, billing_mode: "responses" }} asOf={asOf} />);
  const monitor = screen.getByRole("button", { name: "研究并持续监控" });
  await waitFor(() => expect(monitor).toBeEnabled());
  expect(screen.getByRole("button", { name: "研究并内部模拟" })).toBeDisabled();
  expect(screen.getByRole("button", { name: "仅研究" })).toBeDisabled();
  fireEvent.click(monitor);
  expect(screen.getByText(symbols.join(" · "))).toBeVisible();
  expect(fetchMock).not.toHaveBeenCalled();
  fireEvent.click(screen.getByRole("button", { name: "确认提交研究" }));
  await screen.findByText("已登记，等待宿主处理");
  expect(fetchMock).toHaveBeenCalledTimes(1);
  expect(fetchMock.mock.calls[0][1]).toMatchObject({ method: "POST", body: '{"mode":"research_and_monitor"}' });
});
it("keeps an uncertain key across refresh and only queries it, without retrying POST", async () => {
  fetchMock.mockRejectedValueOnce(new Error("lost"));
  const view = render(<ManualPaperStart canStart {...ready} />);
  await waitFor(() => expect(screen.getByRole("button", { name: "研究并持续监控" })).toBeEnabled());
  fireEvent.click(screen.getByRole("button", { name: "研究并持续监控" }));
  fireEvent.click(screen.getByRole("button", { name: "确认提交研究" }));
  await screen.findByText(/提交结果尚未确认/);
  const key = fetchMock.mock.calls[0][1].headers["Idempotency-Key"];
  view.unmount();
  fetchMock.mockResolvedValue(Response.json({ data: queued }));
  render(<ManualPaperStart canStart {...ready} />);
  await screen.findByText("已登记，等待宿主处理");
  expect(fetchMock.mock.calls[1][1]).toMatchObject({ method: "GET", headers: { "Idempotency-Key": key } });
  expect(fetchMock.mock.calls.filter((c) => c[1].method === "POST")).toHaveLength(1);
});
it("does not unlock new starts when the original lookup is missing or malformed", async () => {
  fetchMock.mockRejectedValueOnce(new Error("lost"));
  render(<ManualPaperStart canStart {...ready} />);
  await waitFor(() => expect(screen.getByRole("button", { name: "研究并持续监控" })).toBeEnabled());
  fireEvent.click(screen.getByRole("button", { name: "研究并持续监控" }));
  fireEvent.click(screen.getByRole("button", { name: "确认提交研究" }));
  await screen.findByText(/提交结果尚未确认/);
  fetchMock.mockResolvedValue(Response.json({ data: null }));
  fireEvent.click(screen.getByRole("button", { name: "核对原请求" }));
  await screen.findByText(/未读取到持久化回执/);
  expect(screen.getByRole("button", { name: "仅研究" })).toBeDisabled();
  expect(screen.getByRole("button", { name: "研究并持续监控" })).toBeDisabled();
  expect(fetchMock.mock.calls.filter((c) => c[1].method === "POST")).toHaveLength(1);
});
it("rejects mismatched mode and ignores untrusted raw errors", async () => {
  fetchMock.mockResolvedValue(Response.json({ data: { ...receipt, mode: "research_and_paper" } }));
  render(<ManualPaperStart canStart {...ready} />);
  await waitFor(() => expect(screen.getByRole("button", { name: "研究并持续监控" })).toBeEnabled());
  fireEvent.click(screen.getByRole("button", { name: "研究并持续监控" }));
  fireEvent.click(screen.getByRole("button", { name: "确认提交研究" }));
  await waitFor(() => expect(screen.getByText(/提交结果尚未确认/)).toBeVisible());
  expect(screen.queryByText("已登记，等待宿主处理")).not.toBeInTheDocument();
});
it("submits internal paper explicitly and allows a new request only after a confirmed terminal receipt", async () => {
  const cycle = "0198f7a0-2222-7777-8111-111111111111";
  fetchMock.mockResolvedValue(Response.json({ data: { ...receipt, mode: "research_and_paper", status: "completed", code: "MANUAL_PAPER_COMPLETED", cycle_id: cycle } }));
  render(<ManualPaperStart canStart {...ready} />);
  await waitFor(() => expect(screen.getByRole("button", { name: "研究并内部模拟" })).toBeEnabled());
  fireEvent.click(screen.getByRole("button", { name: "研究并内部模拟" }));
  fireEvent.click(screen.getByRole("button", { name: "确认提交研究" }));
  await screen.findByText("周期已完成");
  expect(fetchMock.mock.calls[0][1].body).toBe('{"mode":"research_and_paper"}');
  expect(screen.getByRole("link", { name: "查看周期决策" })).toHaveAttribute("href", `/decisions/${cycle}`);
  fireEvent.click(screen.getByRole("button", { name: "开始新的请求" }));
  expect(screen.getByRole("button", { name: "研究并持续监控" })).toBeEnabled();
  expect(fetchMock).toHaveBeenCalledTimes(1);
});
it("allows an explicit new selection after a known refusal but hides raw error material", async () => {
  fetchMock.mockResolvedValue(refusal());
  render(<ManualPaperStart canStart {...ready} />);
  await waitFor(() => expect(screen.getByRole("button", { name: "研究并持续监控" })).toBeEnabled());
  fireEvent.click(screen.getByRole("button", { name: "研究并持续监控" }));
  fireEvent.click(screen.getByRole("button", { name: "确认提交研究" }));
  await screen.findByText("同版本宿主尚未就绪。");
  expect(screen.queryByRole("button", { name: "核对原请求" })).toBeNull();
  expect(sessionStorage.getItem(storageKey)).toBeNull();
  expect(screen.queryByText("private")).not.toBeInTheDocument();
  fireEvent.click(screen.getByRole("button", { name: "开始新的请求" }));
  expect(screen.getByRole("button", { name: "研究并持续监控" })).toBeEnabled();
  expect(fetchMock).toHaveBeenCalledTimes(1);
});

it("keeps acknowledged unknown visible and resets only local reference without replay", async () => {
  sessionStorage.setItem("nexus-manual-paper-attempt-v1", JSON.stringify({ key: "old-unknown", mode: "research_only" }));
  fetchMock.mockResolvedValue(Response.json({ data: { ...receipt, status: "unknown", code: "MANUAL_RESULT_UNKNOWN", preparation_disposition: "unknown_acknowledged" } }));
  render(<ManualPaperStart canStart {...ready} />);
  await screen.findByText("周期结果尚未确认");
  expect(screen.getByText(/历史调用、费用和预算保持原样/)).toBeVisible();
  expect(fetchMock.mock.calls[0][1]).toMatchObject({ method: "GET", headers: { "Idempotency-Key": "old-unknown" } });
  fireEvent.click(screen.getByRole("button", { name: "开始新的请求" }));
  expect(sessionStorage.getItem("nexus-manual-paper-attempt-v1")).toBeNull();
  expect(screen.getByRole("button", { name: "研究并持续监控" })).toBeEnabled();
  expect(fetchMock).toHaveBeenCalledTimes(1);
});

it("does not clear an unacknowledged unknown or keep a stale acknowledgement after failed GET", async () => {
  sessionStorage.setItem("nexus-manual-paper-attempt-v1", JSON.stringify({ key: "old-unknown", mode: "research_only" }));
  fetchMock.mockResolvedValueOnce(Response.json({ data: { ...receipt, status: "unknown", code: "MANUAL_RESULT_UNKNOWN" } }));
  render(<ManualPaperStart canStart {...ready} />);
  await screen.findByText("周期结果尚未确认");
  expect(screen.queryByRole("button", { name: "开始新的请求" })).not.toBeInTheDocument();
  fetchMock.mockResolvedValueOnce(Response.json({ data: { ...receipt, status: "unknown", code: "MANUAL_RESULT_UNKNOWN", preparation_disposition: "unknown_acknowledged" } }));
  fireEvent.click(screen.getByRole("button", { name: "核对原请求" }));
  await screen.findByRole("button", { name: "开始新的请求" });
  fetchMock.mockRejectedValueOnce(new Error("audit unavailable"));
  fireEvent.click(screen.getByRole("button", { name: "核对原请求" }));
  await screen.findByText(/提交结果尚未确认/);
  expect(screen.queryByRole("button", { name: "开始新的请求" })).not.toBeInTheDocument();
  expect(sessionStorage.getItem("nexus-manual-paper-attempt-v1")).not.toBeNull();
  expect(fetchMock.mock.calls.every((call) => call[1].method === "GET")).toBe(true);
});

it("shows verified current preparation cancellation, and revokes it when readback fails", async () => {
  sessionStorage.setItem("nexus-manual-paper-attempt-v1", JSON.stringify({ key: "interrupted", mode: "research_only" }));
  fetchMock.mockResolvedValueOnce(Response.json({ data: { ...receipt, status: "unavailable", code: "MANUAL_PREPARATION_CANCELLED", preparation_recovery: { disposition: "cancelled_before_call", external_effects: "not_started", cycle_id: null } } }));
  render(<ManualPaperStart canStart {...ready} />);
  await screen.findByText(/已确认未开始外部操作/);
  expect(screen.getByRole("button", { name: "开始新的请求" })).toBeEnabled();
  fetchMock.mockRejectedValueOnce(new Error("recovery proof unavailable"));
  fireEvent.click(screen.getByRole("button", { name: "核对原请求" }));
  await screen.findByText(/提交结果尚未确认/);
  expect(screen.queryByText(/已确认未开始外部操作/)).not.toBeInTheDocument();
  expect(screen.queryByRole("button", { name: "开始新的请求" })).not.toBeInTheDocument();
  expect(fetchMock.mock.calls.every((call) => call[1].method === "GET")).toBe(true);
});

it("keeps uncertain preparation blocked after maintenance and links a reconciled original cycle", async () => {
  sessionStorage.setItem("nexus-manual-paper-attempt-v1", JSON.stringify({ key: "uncertain", mode: "research_only" }));
  fetchMock.mockResolvedValueOnce(Response.json({ data: { ...receipt, status: "unknown", code: "MANUAL_RESULT_UNKNOWN", preparation_recovery: { disposition: "unknown_preserved", external_effects: "unknown", cycle_id: null } } }));
  render(<ManualPaperStart canStart {...ready} />);
  await screen.findByText(/费用和预算继续保留/);
  expect(screen.queryByRole("button", { name: "开始新的请求" })).not.toBeInTheDocument();
});

it("shows completed processing separately from per-stock quality and frozen research limitations", async () => {
  sessionStorage.setItem("nexus-manual-paper-attempt-v1", JSON.stringify({ key: "pure-research", mode: "research_only" }));
  fetchMock.mockImplementation(async () => Response.json({ data: researchReceipt }));
  render(<ManualPaperStart canStart {...ready} />);
  await screen.findByText("研究处理已完成");
  expect(screen.getAllByText("内容受限")).toHaveLength(2);
  expect(screen.getByText(/历史观察资料/)).toBeVisible();
  expect(screen.getByText(/远端最新状态未核实/)).toBeVisible();
  expect(screen.getByText(/不构成正式决策/)).toBeVisible();
  expect(screen.getByText(researchReceipt.research.research_as_of)).toHaveAttribute("dateTime", researchReceipt.research.research_as_of);
  const links = screen.getAllByRole("link", { name: /查看第.*只证券研究/ });
  expect(links).toHaveLength(3);
  for (const [index, member] of researchReceipt.research.members.entries()) {
    expect(links[index]).toHaveAttribute("href", `/research/${member.instrument_id}?run_id=${member.run_id}`);
  }
  expect(screen.queryByRole("link", { name: /周期决策/ })).not.toBeInTheDocument();
  fireEvent.click(screen.getByRole("button", { name: "核对原请求" }));
  await screen.findByText("研究处理已完成");
  expect(fetchMock.mock.calls.every((call) => call[1].method === "GET")).toBe(true);
});

it("retains unknown usage and blocks a new start after pure research closeout", async () => {
  sessionStorage.setItem("nexus-manual-paper-attempt-v1", JSON.stringify({ key: "pure-unknown", mode: "research_only" }));
  fetchMock.mockResolvedValue(Response.json({ data: {
    ...researchReceipt, status: "unknown", code: "MANUAL_RESULT_UNKNOWN",
    research: { ...researchReceipt.research, members: researchReceipt.research.members.map((member, index) => index === 1 ? { ...member, status: "failed", quality: null, usage_known: false } : member) },
  } }));
  render(<ManualPaperStart canStart {...ready} />);
  await screen.findByText("研究结果尚未确认");
  expect(screen.getByText("用量未知，保留预算占用")).toBeVisible();
  expect(screen.getByText("内容质量未知")).toBeVisible();
  expect(screen.queryByRole("button", { name: "开始新的请求" })).not.toBeInTheDocument();
  expect(screen.getByRole("button", { name: "仅研究" })).toBeDisabled();
  expect(fetchMock.mock.calls[0][1].method).toBe("GET");
});

it("does not present request time as the frozen cutoff while pure research is queued", async () => {
  sessionStorage.setItem("nexus-manual-paper-attempt-v1", JSON.stringify({ key: "pure-queued", mode: "research_only" }));
  fetchMock.mockResolvedValue(Response.json({ data: {
    ...researchReceipt, status: "queued", code: "MANUAL_REQUEST_QUEUED", research: null,
  } }));
  render(<ManualPaperStart canStart {...ready} />);
  await screen.findByText("已登记，等待宿主处理");
  expect(screen.getByText(/研究资料尚未冻结/)).toBeVisible();
  expect(screen.queryByText(researchReceipt.research.research_as_of)).not.toBeInTheDocument();
  expect(screen.queryByRole("link")).not.toBeInTheDocument();
  expect(screen.queryByRole("button", { name: "开始新的请求" })).not.toBeInTheDocument();
  expect(fetchMock.mock.calls[0][1].method).toBe("GET");
});

it("renders unrecognized member state and quality as unknown without exposing raw strings", async () => {
  sessionStorage.setItem("nexus-manual-paper-attempt-v1", JSON.stringify({ key: "pure-active", mode: "research_only" }));
  fetchMock.mockResolvedValue(Response.json({ data: {
    ...researchReceipt, status: "active", code: "MANUAL_RESEARCH_STARTED",
    research: { ...researchReceipt.research, members: [{ ...researchReceipt.research.members[0], status: "private-status", quality: "private-quality" }] },
  } }));
  render(<ManualPaperStart canStart {...ready} />);
  await screen.findByText("研究正在处理");
  expect(screen.getByText("处理状态未知")).toBeVisible();
  expect(screen.getByText("内容质量未知")).toBeVisible();
  expect(screen.queryByText(/private/)).not.toBeInTheDocument();
  expect(screen.queryByRole("button", { name: "开始新的请求" })).not.toBeInTheDocument();
});

it("starts independent research once and retains unknown identity across refresh", async () => {
  const independent = { ...researchReceipt, mode: "research_and_monitor", research_contract: "independent_monitor_research_v1", status: "unknown", code: "MANUAL_RESULT_UNKNOWN" };
  fetchMock.mockResolvedValue(Response.json({ data: independent }));
  const view = render(<ManualPaperStart canStart {...ready} />);
  await waitFor(() => expect(screen.getByRole("button", { name: "研究并持续监控" })).toBeEnabled());
  expect(fetchMock).not.toHaveBeenCalled();
  fireEvent.click(screen.getByRole("button", { name: "研究并持续监控" }));
  fireEvent.click(screen.getByRole("button", { name: "确认提交研究" }));
  await screen.findByText(/通过审计的条件可进入持续监控/);
  expect(fetchMock.mock.calls[0][1].body).toBe('{"mode":"research_and_monitor"}');
  expect(screen.queryByRole("button", { name: "开始新的请求" })).not.toBeInTheDocument();
  expect(screen.queryByRole("link", { name: "查看周期决策" })).not.toBeInTheDocument();
  view.unmount(); render(<ManualPaperStart canStart {...ready} />);
  await waitFor(() => expect(fetchMock).toHaveBeenCalledTimes(2));
  expect(fetchMock.mock.calls[1][1].method).toBe("GET");
  expect(screen.getByRole("button", { name: "研究并持续监控" })).toBeDisabled();
});

it.each(["unknown_acknowledged", "recheck_required"])("shows independent disposition %s without releasing an unknown attempt", async (independent_disposition) => {
  sessionStorage.setItem("nexus-manual-paper-attempt-v1", JSON.stringify({ key: "independent-unknown", mode: "research_and_monitor" }));
  fetchMock.mockResolvedValue(Response.json({ data: { ...independentUnknownReceipt, independent_disposition } }));
  render(<ManualPaperStart canStart {...ready} />);
  await screen.findByText(independent_disposition === "unknown_acknowledged" ? /独立研究未知影响已明确接受/ : /独立研究的接受记录需要重新核验/);
  expect(screen.getByText("研究结果尚未确认")).toBeVisible();
  expect(screen.getByRole("button", { name: "研究并持续监控" })).toBeDisabled();
  expect(fetchMock).toHaveBeenCalledTimes(1);
  expect(fetchMock.mock.calls[0][1].method).toBe("GET");
  if (independent_disposition === "unknown_acknowledged") {
    fireEvent.click(screen.getByRole("button", { name: "开始新的请求" }));
    expect(sessionStorage.getItem("nexus-manual-paper-attempt-v1")).toBeNull();
    expect(screen.getByRole("button", { name: "研究并持续监控" })).toBeEnabled();
    expect(fetchMock).toHaveBeenCalledTimes(1);
  } else {
    expect(screen.queryByRole("button", { name: "开始新的请求" })).toBeNull();
  }
});

it("reviews mode-specific ceilings and unknown balance without writing on cancel or UTC rollover", async () => {
  const invalidated = vi.fn();
  const view = render(<ManualPaperStart canStart {...ready} onInvalidate={invalidated} />);
  const launch = screen.getByRole("button", { name: "研究并内部模拟" });
  await waitFor(() => expect(launch).toBeEnabled());
  expect(screen.getByRole("button", { name: "仅研究" })).toBeDisabled();
  fireEvent.click(launch);
  expect(screen.getByText("USD 8.40")).toBeVisible();
  expect(screen.getByText("待核对")).toBeVisible();
  expect(screen.getByText("AAA · BBB · CCC")).toBeVisible();
  fireEvent.click(screen.getByRole("button", { name: "取消" }));
  expect(fetchMock).not.toHaveBeenCalled();
  fireEvent.click(screen.getByRole("button", { name: "研究并持续监控" }));
  expect(screen.getByText("USD 6.30")).toBeVisible();
  vi.setSystemTime(new Date("2026-09-02T00:00:01Z"));
  fireEvent.click(screen.getByRole("button", { name: "确认提交研究" }));
  expect(invalidated).toHaveBeenCalledOnce();
  view.rerender(<ManualPaperStart canStart={false} asOf={asOf} />);
  expect(screen.getByText(/已跨 UTC 账日/)).toBeVisible();
  const next = new Date().toISOString();
  view.rerender(<ManualPaperStart canStart preview={researchPreview(next)} asOf={next} />);
  expect(screen.queryByText(/已跨 UTC 账日/)).toBeNull();
  expect(screen.getByRole("button", { name: "研究并内部模拟" })).toBeEnabled();
  expect(fetchMock).not.toHaveBeenCalled();
  expect(sessionStorage.length).toBe(0);
});

it.each([
  ["absent", undefined], ["null", null], ["empty symbol", { ...preview, symbols: ["  "] }],
  ["duplicate symbol", { ...preview, symbols: ["AAA", "AAA"] }], ["empty model", { ...preview, model: "  " }],
  ["large SDK", { ...astra, symbols: ["A", "B", "C", "D", "E", "F"] }],
  ["large without billing mode", { ...preview, symbols: ["A", "B", "C", "D", "E", "F"] }],
  ["invalid cap", { ...preview, daily_limit_usd: "-1" }], ["zero fee", { ...preview, research_max_usd: "0.00" }],
  ["Astra without billing mode", { ...astra, billing_mode: undefined }],
  ["Astra null billing mode", { ...astra, billing_mode: null }],
  ["Astra API zeroes", { ...astra, billing_mode: "responses" as const }],
  ["Astra wrong cap", { ...astra, daily_limit_usd: "43.00000000000000001" }],
  ["Astra nonzero synthesis", { ...astra, with_synthesis_max_usd: "0.00001" }],
  ["Astra positive SDK prices", { ...astra, research_max_usd: "15", with_synthesis_max_usd: "20" }],
  ["unknown SDK", { ...astra, model: "test-model" }],
  ["Terra API zeroes", { ...astra, model: "gpt-5.6-terra", billing_mode: "responses" as const }],
  ["native zeroes", { ...preview, research_max_usd: "0", with_synthesis_max_usd: "0" }],
  ["subscription with native fees", { ...preview, model: "gpt-5.6-terra" }],
  ["missing synthesis", { ...preview, with_synthesis_max_usd: "" }],
  ["inverted fees", { ...preview, with_synthesis_max_usd: "6.299999999999999999" }],
  ["invalid balance", { ...preview, ledger_remaining_usd: "unavailable" }],
  ["day mismatch", { ...preview, budget_day: "2026-09-02" }],
  ["missing balance", { ...preview, ledger_remaining_usd: undefined } as unknown as typeof preview],
])("blocks every mode for %s preview without writing or claiming unsupported capabilities", async (_, value) => {
  const view = render(<ManualPaperStart canStart {...ready} />);
  await waitFor(() => expect(screen.getByRole("button", { name: "研究并内部模拟" })).toBeEnabled());
  fireEvent.click(screen.getByRole("button", { name: "研究并内部模拟" }));
  const confirm = screen.getByRole("button", { name: "确认提交研究" });
  view.rerender(<ManualPaperStart canStart preview={value} asOf={asOf} />);
  const reason = value === null ? /当前没有可用的手动研究预算预览/
    : value === undefined ? /手动研究预算预览字段缺失/ : /手动研究预算预览格式无效/;
  expect(screen.getByText(reason)).toBeVisible();
  expect(screen.queryByText(/当前模型不支持|选择模式后先查看标的/)).toBeNull();
  expect(screen.queryByRole("button")).toBeNull();
  expect(screen.queryByRole("dialog")).toBeNull();
  fireEvent.click(confirm);
  expect(fetchMock).not.toHaveBeenCalled();
  expect(sessionStorage.getItem(storageKey)).toBeNull();
});

it("revokes the open confirmation if the reviewed estimate changes under the same timestamp", async () => {
  const view = render(<ManualPaperStart canStart {...ready} />);
  const launch = screen.getByRole("button", { name: "研究并内部模拟" });
  await waitFor(() => expect(launch).toBeEnabled());
  fireEvent.click(launch);
  const oldConfirm = screen.getByRole("button", { name: "确认提交研究" });
  view.rerender(<ManualPaperStart canStart preview={{ ...preview, model: "changed" }} asOf={asOf} />);
  expect(screen.queryByRole("dialog")).toBeNull();
  fireEvent.click(oldConfirm);
  expect(fetchMock).not.toHaveBeenCalled();
  expect(sessionStorage.getItem(storageKey)).toBeNull();
});

it.each([
  ["MANUAL_RESULT_UNKNOWN"], ["MANUAL_IDEMPOTENCY_CONFLICT"], ["MANUAL_NOT_FOUND"], ["FUTURE_CODE"],
  ["MANUAL_PREPARATION_RECOVERY_BLOCKED"], ["MANUAL_HOST_NOT_READY", "IDEMPOTENCY_CONFLICT"],
  ["MANUAL_HOST_NOT_READY", "PROPOSAL_NOT_EXECUTABLE", 503],
])("retains the original key for %s / %s / %s across reload and failed readback", async (reason, code?: string, status?: number) => {
  fetchMock.mockResolvedValueOnce(refusal(reason, code, status)).mockResolvedValueOnce(refusal());
  const view = render(<ManualPaperStart canStart {...ready} />);
  const launch = screen.getByRole("button", { name: "研究并内部模拟" });
  await waitFor(() => expect(launch).toBeEnabled());
  fireEvent.click(launch);
  fireEvent.click(screen.getByRole("button", { name: "确认提交研究" }));
  await screen.findByText(/提交结果尚未确认/);
  const key = fetchMock.mock.calls[0][1].headers["Idempotency-Key"];
  view.unmount();
  render(<ManualPaperStart canStart={false} preview={null} />);
  await screen.findByText(/提交结果尚未确认/);
  expect(screen.getByRole("button", { name: "核对原请求" })).toBeEnabled();
  expect(screen.queryByRole("button", { name: "开始新的请求" })).toBeNull();
  expect(fetchMock.mock.calls.map(([, init]) => [init.method, init.headers["Idempotency-Key"]])).toEqual([["POST", key], ["GET", key]]);
  expect(JSON.parse(sessionStorage.getItem(storageKey)!)).toEqual({ key, mode: "research_and_paper" });
});

it.each(["abort", "replacement", "unmount"])("ignores a late refusal after %s", async cause => {
  const pending = Promise.withResolvers<Response>();
  fetchMock.mockReturnValueOnce(pending.promise);
  const controller = new AbortController();
  vi.spyOn(AbortSignal, "timeout").mockReturnValue(controller.signal);
  const view = render(<ManualPaperStart canStart {...ready} />);
  const launch = screen.getByRole("button", { name: "研究并持续监控" });
  await waitFor(() => expect(launch).toBeEnabled());
  fireEvent.click(launch);
  fireEvent.click(screen.getByRole("button", { name: "确认提交研究" }));
  if (cause === "abort") controller.abort();
  if (cause === "replacement") sessionStorage.setItem(storageKey, JSON.stringify({ key: "new-key", mode: "research_and_paper" }));
  if (cause === "unmount") view.unmount();
  const stored = sessionStorage.getItem(storageKey);
  expect(stored).not.toBeNull();
  await act(async () => pending.resolve(refusal()));
  expect(screen.queryByRole("button", { name: "开始新的请求" })).toBeNull();
  expect(sessionStorage.getItem(storageKey)).toBe(stored);
  expect(fetchMock).toHaveBeenCalledTimes(1);
});

async function submitAstra(onForbidden?: () => void) {
  const view = render(<ManualPaperStart canStart asOf={asOf} preview={{ ...astra, daily_limit_usd: "43.00" }} onForbidden={onForbidden} />);
  const launch = screen.getByRole("button", { name: "研究并持续监控" });
  await waitFor(() => expect(launch).toBeEnabled());
  fireEvent.click(launch);
  fireEvent.click(screen.getByRole("button", { name: "确认提交研究" }));
  expect(fetchMock).toHaveBeenCalledOnce();
  return view;
}

async function startWithClock() {
  vi.useRealTimers();
  vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
  vi.setSystemTime(new Date(asOf));
  vi.spyOn(AbortSignal, "timeout").mockImplementation(ms => {
    const deadline = new AbortController();
    setTimeout(() => deadline.abort(new DOMException("Expired", "TimeoutError")), ms);
    return deadline.signal;
  });
  const view = render(<ManualPaperStart canStart asOf={asOf} preview={astra} />);
  await advance(0);
  fireEvent.click(screen.getByRole("button", { name: "研究并持续监控" }));
  fireEvent.click(screen.getByRole("button", { name: "确认提交研究" }));
  expect(fetchMock).toHaveBeenCalledOnce();
  return view;
}

async function advance(ms: number) {
  await act(async () => { await vi.advanceTimersByTimeAsync(ms); });
}

it("shows progress at 10s and accepts the original POST after 28.57s without a lookup", async () => {
  const post = Promise.withResolvers<Response>();
  fetchMock.mockReturnValueOnce(post.promise);
  await startWithClock();
  await advance(9_999);
  expect(screen.queryByText(/仍在等待提交回执/)).toBeNull();
  await advance(1);
  expect(screen.getByText(/仍在等待提交回执.*30 秒/)).toBeVisible();
  expect(screen.getByRole("button", { name: "正在提交…" })).toBeDisabled();
  await advance(18_570);
  expect(fetchMock.mock.calls[0][1].signal.aborted).toBe(false);
  await act(async () => post.resolve(Response.json({ data: queued })));
  await advance(12_000);
  expect(screen.getByText("已登记，等待宿主处理")).toBeVisible();
  expect(screen.queryByText(/仍在等待提交回执/)).toBeNull();
  expect(fetchMock).toHaveBeenCalledOnce();
});

it("waits for the full write deadline and only checks the same key once for 10s", async () => {
  fetchMock.mockImplementation(() => new Promise<Response>(() => {}));
  await startWithClock();
  const saved = sessionStorage.getItem(storageKey)!;
  await advance(29_999);
  expect(fetchMock).toHaveBeenCalledOnce();
  await advance(1);
  expect(screen.getByText(/提交超时，正在按原编号核对/)).toBeVisible();
  expect(screen.getByRole("button", { name: "正在核对…" })).toBeDisabled();
  expect(screen.queryByText(/仍在等待提交回执/)).toBeNull();
  const { key } = JSON.parse(saved);
  expect(fetchMock.mock.calls.map(([, init]) => [init.method, init.headers["Idempotency-Key"]])).toEqual([["POST", key], ["GET", key]]);
  await advance(9_999);
  expect(fetchMock.mock.calls[1][1].signal.aborted).toBe(false);
  await advance(1);
  expect(fetchMock.mock.calls[1][1].signal.aborted).toBe(true);
  expect(screen.getByText(/提交结果尚未确认/)).toBeVisible();
  await advance(30_000);
  expect(fetchMock).toHaveBeenCalledTimes(2);
  expect(sessionStorage.getItem(storageKey)).toBe(saved);
});

it.each([1_000, 16_000])("does not start a lookup after leaving at %i ms", async ms => {
  const post = Promise.withResolvers<Response>();
  fetchMock.mockReturnValueOnce(post.promise);
  const view = await startWithClock();
  const saved = sessionStorage.getItem(storageKey)!;
  await advance(ms);
  view.unmount();
  expect(fetchMock.mock.calls[0][1].signal.aborted).toBe(true);
  await advance(45_000);
  await act(async () => post.resolve(refusal()));
  expect(fetchMock).toHaveBeenCalledOnce();
  expect(sessionStorage.getItem(storageKey)).toBe(saved);
});

it("does not look up an ordinary 500, overwrite its message or discard the key", async () => {
  const json = vi.fn(() => new Promise<unknown>(() => {}));
  fetchMock.mockResolvedValueOnce({ ok: false, status: 500, json });
  await startWithClock();
  await advance(45_000);
  expect(json).not.toHaveBeenCalled();
  expect(fetchMock).toHaveBeenCalledOnce();
  expect(screen.getByText(/提交结果尚未确认/)).toBeVisible();
  expect(screen.queryByRole("button", { name: "开始新的请求" })).toBeNull();
  expect(sessionStorage.getItem(storageKey)).not.toBeNull();
});

it("queries the same key once at the POST deadline and ignores a late refusal", async () => {
  const post = Promise.withResolvers<Response>();
  const get = Promise.withResolvers<Response>();
  const deadline = new AbortController();
  const timeout = vi.spyOn(AbortSignal, "timeout").mockReturnValueOnce(deadline.signal);
  fetchMock.mockReturnValueOnce(post.promise).mockReturnValueOnce(get.promise);
  await submitAstra();
  const saved = sessionStorage.getItem(storageKey)!;
  const { key } = JSON.parse(saved);
  await act(async () => deadline.abort(new DOMException("Expired", "TimeoutError")));
  expect(screen.getByText(/提交超时，正在按原编号核对/)).toBeVisible();
  expect(timeout.mock.calls).toEqual([[30_000], [10_000]]);
  expect(fetchMock.mock.calls.map(([, init]) => [init.method, init.headers["Idempotency-Key"]])).toEqual([["POST", key], ["GET", key]]);
  expect(fetchMock.mock.calls[1][1].body).toBeUndefined();
  await act(async () => get.resolve(Response.json({ data: queued })));
  await act(async () => post.resolve(refusal()));
  expect(screen.getByText("已登记，等待宿主处理")).toBeVisible();
  expect(screen.queryByRole("button", { name: "开始新的请求" })).toBeNull();
  expect(sessionStorage.getItem(storageKey)).toBe(saved);
});

it.each(["missing", "lookup timeout", "mismatched mode", "lookup refusal"])("retains the original key after a timed out POST and %s", async kind => {
  fetchMock.mockResolvedValueOnce(new Response(null, { status: 504 }));
  if (kind === "lookup timeout") fetchMock.mockRejectedValueOnce(new DOMException("Expired", "TimeoutError"));
  else if (kind === "lookup refusal") fetchMock.mockResolvedValueOnce(refusal());
  else fetchMock.mockResolvedValueOnce(Response.json({ data: kind === "missing" ? null : receipt }));
  await submitAstra();
  const saved = sessionStorage.getItem(storageKey);
  const button = await screen.findByRole("button", { name: "核对原请求" });
  expect(button).toBeEnabled();
  expect(screen.getByText(kind === "missing" ? /未读取到持久化回执/ : /提交结果尚未确认/)).toBeVisible();
  expect(screen.queryByRole("button", { name: "开始新的请求" })).toBeNull();
  expect(fetchMock.mock.calls.map(([, init]) => init.method)).toEqual(["POST", "GET"]);
  fetchMock.mockResolvedValueOnce(Response.json({ data: queued }));
  fireEvent.click(button);
  await screen.findByText("已登记，等待宿主处理");
  expect(fetchMock.mock.calls.map(([, init]) => init.method)).toEqual(["POST", "GET", "GET"]);
  expect(sessionStorage.getItem(storageKey)).toBe(saved);
});

it("revokes access on a forbidden timeout lookup and ignores the original slow body", async () => {
  const body = Promise.withResolvers<unknown>();
  const deadline = new AbortController();
  vi.spyOn(AbortSignal, "timeout").mockReturnValueOnce(deadline.signal);
  const json = vi.fn(() => body.promise);
  fetchMock.mockResolvedValueOnce({ status: 200, ok: true, json }).mockResolvedValueOnce(new Response(null, { status: 403 }));
  const onForbidden = vi.fn();
  await submitAstra(onForbidden);
  await waitFor(() => expect(json).toHaveBeenCalledOnce());
  const saved = sessionStorage.getItem(storageKey);
  await act(async () => deadline.abort(new DOMException("Expired", "TimeoutError")));
  expect(onForbidden).toHaveBeenCalledOnce();
  await act(async () => body.resolve({ data: queued }));
  expect(fetchMock.mock.calls.map(([, init]) => init.method)).toEqual(["POST", "GET"]);
  expect(screen.queryByText("已登记，等待宿主处理")).toBeNull();
  expect(sessionStorage.getItem(storageKey)).toBe(saved);
});

it.each(["unmount before", "replace before", "unmount during", "replace during"])("guards timeout readback on %s lookup", async kind => {
  const post = Promise.withResolvers<Response>();
  const get = Promise.withResolvers<Response>();
  const deadline = new AbortController();
  vi.spyOn(AbortSignal, "timeout").mockReturnValueOnce(deadline.signal);
  fetchMock.mockReturnValueOnce(post.promise).mockReturnValueOnce(get.promise);
  const view = await submitAstra();
  const saved = sessionStorage.getItem(storageKey)!;
  const replacement = JSON.stringify({ key: "changed", mode: "research_only" });
  const unmount = kind.startsWith("unmount");
  function cancel() {
    if (unmount) view.unmount();
    else sessionStorage.setItem(storageKey, replacement);
  }
  if (kind.endsWith("before")) cancel();
  await act(async () => deadline.abort(new DOMException("Expired", "TimeoutError")));
  if (kind.endsWith("during")) cancel();
  expect(fetchMock).toHaveBeenCalledTimes(kind.endsWith("before") ? 1 : 2);
  if (unmount) expect(fetchMock.mock.calls.at(-1)![1].signal.aborted).toBe(true);
  await act(async () => get.resolve(Response.json({ data: queued })));
  await act(async () => post.resolve(refusal()));
  expect(screen.queryByText("已登记，等待宿主处理")).toBeNull();
  expect(sessionStorage.getItem(storageKey)).toBe(unmount ? saved : replacement);
});

it.each([
  ["研究并内部模拟", true],
  ["仅研究", false],
  ["研究并持续监控", false],
] as const)("explains the session requirement before confirming %s", async (mode, paper) => {
  render(<ManualPaperStart canStart asOf={asOf} preview={astra} />);
  const button = screen.getByRole("button", { name: mode });
  await waitFor(() => expect(button).toBeEnabled());
  fireEvent.click(button);
  const dialog = await screen.findByRole("dialog");
  expect(dialog.textContent?.includes("仅在美股常规交易时段受理")).toBe(paper);
  expect(dialog.textContent?.includes("休市时不会排队到下次开盘")).toBe(paper);
  expect(fetchMock).not.toHaveBeenCalled();
});

it("shows the SDK quota separately from a proven zero dollar reservation", async () => {
  const sdk = { ...preview, model: "gpt-5.6-terra", research_max_usd: "0", with_synthesis_max_usd: "0" };
  render(<ManualPaperStart canStart asOf={asOf} preview={sdk} />);
  const button = screen.getByRole("button", { name: "研究并内部模拟" });
  await waitFor(() => expect(button).toBeEnabled());
  expect(screen.getByRole("button", { name: "仅研究" })).toBeEnabled();
  fireEvent.click(button);
  expect(await screen.findByRole("dialog")).toHaveTextContent("使用 Codex SDK 套餐额度");
  expect(screen.getByRole("dialog")).toHaveTextContent("未核对套餐剩余额度");
  expect(fetchMock).not.toHaveBeenCalled();
});

it("keeps Astra SDK credits separate from the USD ledger and submits only after confirmation", async () => {
  fetchMock.mockResolvedValue(Response.json({ data: { ...receipt, research_contract: "research_only_v2" } }));
  render(<ManualPaperStart canStart asOf={asOf} preview={{ ...astra, ledger_remaining_usd: "34.51232" }} />);
  const launch = screen.getByRole("button", { name: "仅研究" });
  await waitFor(() => expect(launch).toBeEnabled());
  fireEvent.click(launch);
  const dialog = await screen.findByRole("dialog");
  expect(dialog).toHaveTextContent("使用 Codex SDK 套餐额度");
  expect(dialog).toHaveTextContent("已有积分");
  expect(dialog).toHaveTextContent("未核对套餐剩余额度");
  expect(dialog).toHaveTextContent("USD 34.51232");
  expect(dialog).toHaveTextContent("USD 0");
  expect(dialog).not.toHaveTextContent("可能产生模型费用");
  expect(fetchMock).not.toHaveBeenCalled();
  expect(sessionStorage.getItem(storageKey)).toBeNull();
  fireEvent.click(screen.getByRole("button", { name: "确认提交研究" }));
  await screen.findByText("已登记，等待宿主处理");
  expect(fetchMock).toHaveBeenCalledTimes(1);
  expect(fetchMock.mock.calls[0][1]).toMatchObject({ method: "POST", body: '{"mode":"research_only"}' });
});

it("revokes an Astra SDK confirmation when the same model changes to Responses API", async () => {
  const view = render(<ManualPaperStart canStart asOf={asOf} preview={astra} />);
  const launch = screen.getByRole("button", { name: "研究并持续监控" });
  await waitFor(() => expect(launch).toBeEnabled());
  fireEvent.click(launch);
  const confirm = screen.getByRole("button", { name: "确认提交研究" });
  const api = { ...astra, billing_mode: "responses" as const, research_max_usd: "25.46304", with_synthesis_max_usd: "33.95072" };
  view.rerender(<ManualPaperStart canStart asOf={asOf} preview={api} />);
  expect(screen.queryByRole("dialog")).toBeNull();
  fireEvent.click(confirm);
  expect(screen.getByRole("button", { name: "仅研究" })).toBeDisabled();
  fireEvent.click(screen.getByRole("button", { name: "研究并内部模拟" }));
  const dialog = await screen.findByRole("dialog");
  expect(dialog).toHaveTextContent("USD 33.95072");
  expect(dialog).toHaveTextContent("可能产生模型费用");
  expect(dialog).not.toHaveTextContent("套餐额度");
  expect(fetchMock).not.toHaveBeenCalled();
});
