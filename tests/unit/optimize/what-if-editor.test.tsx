import { act, fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { WhatIfEditor } from "../../../app/components/what-if-editor";
import { proposalGroup, proposalIds } from "./fixtures";

const evaluation = {
  proposal_group_id: proposalGroup().proposal_group_id,
  proposal_id: proposalIds.minimum_change,
  policy_version: "optimizer_v1",
  instrument_count: 2,
  result: {
    diagnostics: {
      volatility: { status: "unknown", value: null, unit: "basis_points", reason: "VOLATILITY_REQUIRES_PRICE_HISTORY" },
    },
    constraints: { violation_count: { status: "known", value: 0, unit: "count", reason: null } },
  },
};

describe("what-if analysis", () => {
  it.each(["success", "error"])("ignores a late %s after an edit, including an edit back to the original input", async (outcome) => {
    let finish!: () => void;
    const first = new Promise((resolve, reject) => {
      finish = () => outcome === "success" ? resolve(evaluation) : reject(new Error("offline"));
    });
    const onEvaluate = vi.fn().mockReturnValueOnce(first).mockResolvedValue(evaluation);
    render(<WhatIfEditor group={proposalGroup()} proposalId={proposalIds.minimum_change} onEvaluate={onEvaluate} />);
    const button = screen.getByRole("button", { name: "评估情景" });
    const input = screen.getAllByRole("textbox")[0] as HTMLInputElement;
    const original = input.value;
    fireEvent.click(button);
    expect(button).toBeDisabled();
    fireEvent.change(input, { target: { value: "0.12" } });
    fireEvent.change(input, { target: { value: original } });
    await act(async () => { finish(); });
    expect(screen.queryByText("情景试算结果")).not.toBeInTheDocument();
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
    expect(onEvaluate).toHaveBeenCalledTimes(1);
    fireEvent.click(button);
    expect(await screen.findByText("情景试算结果")).toBeVisible();
  });

  it("keeps a new evaluation pending while an earlier response arrives and rejects a mismatched receipt", async () => {
    let finishOld!: () => void;
    let finishNew!: () => void;
    const onEvaluate = vi.fn()
      .mockReturnValueOnce(new Promise((resolve) => { finishOld = () => resolve(evaluation); }))
      .mockReturnValueOnce(new Promise((resolve) => { finishNew = () => resolve({ ...evaluation, proposal_id: proposalIds.hold_current }); }));
    render(<WhatIfEditor group={proposalGroup()} proposalId={proposalIds.minimum_change} onEvaluate={onEvaluate} />);
    const button = screen.getByRole("button", { name: "评估情景" });
    fireEvent.click(button);
    fireEvent.change(screen.getAllByRole("textbox")[0], { target: { value: "0.12" } });
    fireEvent.click(button);
    await act(async () => { finishOld(); });
    expect(button).toBeDisabled();
    expect(screen.queryByText("情景试算结果")).not.toBeInTheDocument();
    await act(async () => { finishNew(); });
    expect(screen.getByRole("alert")).toHaveTextContent("试算结果与当前方案不一致");
    expect(screen.queryByText("情景试算结果")).not.toBeInTheDocument();
  });
  it("uses the trusted display symbol and retains a missing-name fallback", () => {
    const group = proposalGroup();
    Object.assign(group.proposals[1].positions[0], { display_symbol: "AAPL" });
    Object.assign(group.proposals[1].positions[1], { display_symbol: null });
    render(<WhatIfEditor group={group} proposalId={proposalIds.minimum_change} onEvaluate={vi.fn()} />);
    expect(screen.getByRole("textbox", { name: "AAPL 目标权重（0–1）" })).toBeVisible();
    expect(screen.getByRole("textbox", { name: "标的 2 目标权重（0–1）" })).toBeVisible();
    expect(screen.getByText("证券名称未提供，请先核对方案中的标的。")).toBeVisible();
  });
  it("submits Decimal strings for only the selected proposal universe", async () => {
    const group = proposalGroup();
    let finish!: () => void;
    const onEvaluate = vi.fn().mockReturnValueOnce(new Promise((resolve) => {
      finish = () => resolve(evaluation);
    }));
    render(<WhatIfEditor group={group} proposalId={proposalIds.minimum_change} onEvaluate={onEvaluate} />);

    const weightInputs = screen.getAllByRole("textbox", { name: /目标权重/ });
    expect(weightInputs).toHaveLength(2);
    fireEvent.change(weightInputs[0], { target: { value: "0.1400" } });
    fireEvent.click(screen.getByRole("button", { name: "评估情景" }));

    expect(onEvaluate).toHaveBeenCalledTimes(1);
    expect(screen.queryByText("情景试算结果")).not.toBeInTheDocument();
    expect(onEvaluate.mock.calls[0][0]).toEqual({
      proposal_group_id: group.proposal_group_id,
      proposal_id: proposalIds.minimum_change,
      policy_version: "optimizer_v1",
      positions: [
        { instrument_id: group.proposals[1].positions[0].instrument_id, weight: "0.1400" },
        { instrument_id: group.proposals[1].positions[1].instrument_id, weight: "0.10" },
      ],
    });
    expect(screen.getByText(/试算不会保存修改或生成订单/)).toBeVisible();
    finish();
    expect(await screen.findByText(/VOLATILITY_REQUIRES_PRICE_HISTORY/)).toBeVisible();
    fireEvent.click(screen.getByText("本次试算权重（0–1）"));
    expect(screen.getByText("0.1400")).toBeVisible();
    expect(screen.queryByText(/下单|交易/)).not.toBeInTheDocument();
  });

  it("rejects malformed decimals locally without calculating risk", () => {
    const onEvaluate = vi.fn();
    render(<WhatIfEditor group={proposalGroup()} proposalId={proposalIds.minimum_change} onEvaluate={onEvaluate} />);

    fireEvent.change(screen.getAllByRole("textbox", { name: /目标权重/ })[0], { target: { value: "NaN" } });
    fireEvent.click(screen.getByRole("button", { name: "评估情景" }));

    expect(screen.getByRole("alert")).toHaveTextContent("请输入 0 到 1 之间的十进制权重");
    expect(onEvaluate).not.toHaveBeenCalled();
  });

  it("uses the same eighteen-decimal limit as the BFF", () => {
    const onEvaluate = vi.fn();
    render(<WhatIfEditor group={proposalGroup()} proposalId={proposalIds.minimum_change} actionsEnabled onEvaluate={onEvaluate} />);

    fireEvent.change(screen.getAllByRole("textbox", { name: /目标权重/ })[0], { target: { value: "0.1234567890123456789" } });
    fireEvent.click(screen.getByRole("button", { name: "评估情景" }));

    expect(screen.getByRole("alert")).toHaveTextContent("最多 18 位小数");
    expect(onEvaluate).not.toHaveBeenCalled();
  });

  it("keeps a proposal with more than thirty positions readable but disables what-if", () => {
    const group = proposalGroup();
    const minimumChange = group.proposals[1];
    minimumChange.positions = Array.from({ length: 31 }, (_, index) => ({
      ...minimumChange.positions[0],
      instrument_id: `0198d500-1000-7000-8000-${String(index + 1).padStart(12, "0")}`,
    }));

    render(<WhatIfEditor group={group} proposalId={proposalIds.minimum_change} actionsEnabled onEvaluate={vi.fn()} />);

    expect(screen.getByText(/试算最多支持 30 个标的/)).toBeVisible();
    expect(screen.queryByRole("textbox", { name: /目标权重/ })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "评估情景" })).not.toBeInTheDocument();
  });
});
