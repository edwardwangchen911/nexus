import { act, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import ResearchPage from "../../../app/(protected)/research/[instrumentId]/page";
import {
  dataSnapshotId, decisionTime, instrumentId, researchAdmissionEnvelope,
  researchData, researchEnvelope, runId,
} from "./fixtures";

let selected = instrumentId;
let query = new URLSearchParams();
vi.mock("next/navigation", () => ({
  useParams: () => ({ instrumentId: selected }),
  useSearchParams: () => query,
}));

beforeEach(() => {
  selected = instrumentId;
  query = new URLSearchParams({ as_of: decisionTime });
});
afterEach(() => vi.unstubAllGlobals());

const otherInstrument = "0198d600-1000-7000-8000-000000001533";
const reload = () => screen.getByRole("button", { name: "重新读取" });
const current = (url: string) => Response.json(url.includes("research-admission") ? researchAdmissionEnvelope() : researchEnvelope());
const receipt = () => Response.json(researchEnvelope(), { status: 202 });

function pendingResponse() {
  let resolve!: (response: Response) => void;
  const response = new Promise<Response>((done) => { resolve = done; });
  return { response, resolve };
}

describe("frozen research requests", () => {
  it.each([
    ["truncated receipt", () => new Response('{"data":', { status: 202 })],
    ["network failure", () => { throw new Error("disconnected"); }],
    ["wrong snapshot", () => Response.json(researchEnvelope(researchData({ data_snapshot_id: otherInstrument })), { status: 202 })],
    ["unexpected success", () => Response.json(researchEnvelope())],
    ["conflicting key", () => Response.json({ error: { code: "IDEMPOTENCY_CONFLICT" } }, { status: 409 })],
    ["client error", () => new Response(null, { status: 422 })],
    ["server error", () => new Response(null, { status: 503 })],
  ] as const)("retains the key after %s until an explicit retry gets its matching receipt", async (_, first) => {
    const requests: RequestInit[] = [];
    vi.stubGlobal("fetch", async (url: string, init: RequestInit) => {
      if (init.method !== "POST") return current(url);
      requests.push(init);
      return requests.length === 1 ? first() : receipt();
    });
    render(<ResearchPage />);
    const run = await screen.findByRole("button", { name: "重新运行冻结研究" });
    fireEvent.click(run);
    await screen.findByText(/研究结果尚未确定/);
    expect(requests).toHaveLength(1);
    expect(JSON.parse(String(requests[0].body))).toEqual({
      instrument_id: instrumentId, data_snapshot_id: dataSnapshotId, decision_time: decisionTime,
    });
    fireEvent.click(run);
    await screen.findByText(/冻结研究已登记/);
    fireEvent.click(run);
    await screen.findByText(/冻结研究已登记/);
    const keys = requests.map(({ headers }) => new Headers(headers).get("idempotency-key"));
    expect(keys).toHaveLength(3);
    expect(keys[0]).toBeTruthy();
    expect(keys[1]).toBe(keys[0]);
    expect(keys[2]).not.toBe(keys[1]);
  });

  it.each(["BUDGET_EXHAUSTED", "DATA_PARTIAL"])("reports a definite %s rejection without replay", async (code) => {
    const fetch = vi.fn(async (url: string, init: RequestInit) => init.method === "POST"
      ? Response.json({ error: { code } }, { status: 409 }) : current(url));
    vi.stubGlobal("fetch", fetch);
    render(<ResearchPage />);
    fireEvent.click(await screen.findByRole("button", { name: "重新运行冻结研究" }));
    await screen.findByText(/研究未创建/);
    expect(fetch.mock.calls.filter(([, init]) => init.method === "POST")).toHaveLength(1);
  });

  it("keeps reads parallel but excludes repeated clicks and overlapping refresh and submit", async () => {
    const initial = pendingResponse();
    const refresh = pendingResponse();
    const submit = pendingResponse();
    const fetch = vi.fn(async (url: string, init: RequestInit) => {
      if (init.method === "POST") return submit.response;
      if (url.includes("research-admission")) return current(url);
      return fetch.mock.calls.length === 1 ? initial.response : refresh.response;
    });
    vi.stubGlobal("fetch", fetch);
    render(<ResearchPage />);
    await waitFor(() => expect(fetch).toHaveBeenCalledTimes(2));
    expect(reload()).toBeDisabled();
    fireEvent.click(reload());
    await act(async () => initial.resolve(new Response(null, { status: 404 })));
    fireEvent.click(screen.getByRole("button", { name: "运行冻结研究" }));
    const submitting = screen.getByRole("button", { name: "正在登记研究" });
    expect(submitting).toBeDisabled();
    expect(reload()).toBeDisabled();
    fireEvent.click(submitting);
    fireEvent.click(reload());
    expect(fetch).toHaveBeenCalledTimes(3);
    await act(async () => submit.resolve(receipt()));
    fireEvent.click(reload());
    const rerun = screen.getByRole("button", { name: "重新运行冻结研究" });
    expect(rerun).toBeDisabled();
    fireEvent.click(rerun);
    fireEvent.click(reload());
    expect(fetch).toHaveBeenCalledTimes(5);
    await act(async () => refresh.resolve(current("research")));
    expect(rerun).toBeEnabled();
  });

  it.each([
    ["research", 401], ["admission", 403], ["history", 401], ["submit", 403],
  ] as const)("clears evidence and admission on %s permission loss even if the sibling read fails", async (source, status) => {
    if (source === "history") query = new URLSearchParams({ run_id: runId });
    let denied = false;
    const fetch = vi.fn(async (url: string, init: RequestInit) => {
      if (!denied) return current(url);
      if (source === "submit" && init.method !== "POST") throw new Error("unexpected read");
      if (source === "research" && url.includes("admission") || source === "admission" && !url.includes("admission")) {
        throw new Error("unavailable");
      }
      return new Response(null, { status });
    });
    vi.stubGlobal("fetch", fetch);
    render(<ResearchPage />);
    await screen.findByRole("article");
    denied = true;
    fireEvent.click(source === "submit" ? screen.getByRole("button", { name: "重新运行冻结研究" }) : reload());
    await screen.findByText("无权读取研究记录");
    expect(screen.queryByRole("article")).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /运行冻结研究/ })).not.toBeInTheDocument();
    expect(fetch.mock.calls.filter(([, init]) => init.method === "POST")).toHaveLength(source === "submit" ? 1 : 0);
  });

  it("ignores delayed reads for another instrument and never accepts its admission", async () => {
    const old = pendingResponse();
    const fetch = vi.fn<(url: string, init: RequestInit) => Promise<Response>>(async (url) => {
      if (url.includes(instrumentId)) return old.response;
      if (url.includes("admission")) return Response.json(researchAdmissionEnvelope());
      return new Response(null, { status: 404 });
    });
    vi.stubGlobal("fetch", fetch);
    const view = render(<ResearchPage />);
    await waitFor(() => expect(fetch).toHaveBeenCalledTimes(2));
    selected = otherInstrument;
    view.rerender(<ResearchPage />);
    await waitFor(() => expect(fetch).toHaveBeenCalledTimes(4));
    await act(async () => old.resolve(Response.json(researchEnvelope())));
    expect(screen.queryByRole("article")).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /运行冻结研究/ })).not.toBeInTheDocument();
    expect(fetch.mock.calls[0][1].signal?.aborted).toBe(true);
  });
});
