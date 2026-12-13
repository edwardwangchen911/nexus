import { fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import { PortfolioDecisionDetail } from "../../../app/components/decisions/portfolio-decision-detail";
import { managementDetail, managementId } from "../paper/management-fixtures";

it("leads with the reason a proposal did not take effect and preserves the existing target", () => {
  render(<PortfolioDecisionDetail detail={managementDetail} />);
  const conclusion = within(screen.getByRole("note", { name: "目标生效结论" }));

  expect(conclusion.getByRole("heading")).toHaveTextContent("本轮提案未生效");
  expect(conclusion.getByText(/上一份调整计划仍在占用资金或持仓/)).toBeInTheDocument();
  expect(conclusion.getByText("目标 V7")).toBeInTheDocument();
  expect(conclusion.getByRole("link", { name: "查看前序调整计划" })).toBeInTheDocument();
});

it("distinguishes a historical cycle's target from the target currently in effect", () => {
  const detail = structuredClone(managementDetail);
  detail.blocker = null;
  detail.blocking_plan = null;
  detail.proposal!.baseline_target_version_id = null;
  detail.activation_result!.result_code = "NO_ORDER_REQUIRED";
  detail.activation_result!.target_version_id = detail.active_target!.previous_target_version_id;
  render(<PortfolioDecisionDetail detail={detail} />);
  const conclusion = within(screen.getByRole("note", { name: "目标生效结论" }));

  expect(conclusion.getByRole("heading")).toHaveTextContent("本轮曾采用目标，当前为另一版本");
  expect(conclusion.getByText("目标 V7")).toBeInTheDocument();
  expect(conclusion.getByText("本轮无需下单")).toBeInTheDocument();
});

it("shows the portfolio mix, the exact cash weight change and the research risks at a glance", () => {
  render(<PortfolioDecisionDetail detail={managementDetail} />);
  const mix = within(screen.getByRole("group", { name: "标的与现金配置" }));
  const cash = within(screen.getByRole("row", { name: /现金/ }));

  expect(mix.getByText("80%")).toBeVisible();
  expect(mix.getByText("75%")).toBeVisible();
  expect(cash.getByText("−5 个百分点")).toBeVisible();
  expect(screen.getByText("估值可能回落。")).toBeVisible();
  expect(screen.getByText("证据到期后重新校验。")).toBeVisible();
});

it("keeps incomplete allocation weights visible without drawing a complete mix", () => {
  const detail = structuredClone(managementDetail);
  detail.active_target!.targets = [];
  render(<PortfolioDecisionDetail detail={detail} />);

  const mix = within(screen.getByRole("group", { name: "标的与现金配置" }));
  expect(mix.getByText("配置明细不完整")).toBeVisible();
  expect(mix.queryByText("80%")).not.toBeInTheDocument();
  expect(within(screen.getByRole("row", { name: /现金/ })).getByText("80%")).toBeVisible();
});

it("does not calculate proposal changes against a different target version", () => {
  const detail = structuredClone(managementDetail);
  detail.proposal!.baseline_target_version_id = detail.active_target!.previous_target_version_id;
  render(<PortfolioDecisionDetail detail={detail} />);

  const table = within(screen.getByRole("table", { name: "确定性目标对照" }));
  expect(table.queryByRole("columnheader", { name: "提案变动" })).not.toBeInTheDocument();
  expect(table.getByText("75%")).toBeVisible();
});


afterEach(() => vi.unstubAllGlobals());

function deferredDetail() {
  const detail = structuredClone(managementDetail);
  const choice = detail.synthesis!.choices[0];
  choice.action = "defer";
  detail.cycle.result_code = "PORTFOLIO_ASSESSMENT_DEFERRED";
  detail.cycle.decision_session = "2026-12-04";
  detail.cycle.candidates = [{ ...detail.cycle.candidates[0], instrument_id: choice.instrument_id, symbol: "AVGO" }];
  detail.cycle.order_ids = [];
  detail.orders = [];
  detail.active_target = null;
  detail.proposal = null;
  detail.activation_result = null;
  detail.blocking_plan = null;
  detail.blocker = null;
  detail.security_research = [{
    instrument_id: choice.instrument_id, research_run_id: managementId(12), research_output_id: managementId(13),
    as_of: detail.synthesis!.as_of, status: "completed", stance: "watch", quality_status: "partial",
    intent_hash: "a".repeat(64), content_hash: "a".repeat(64),
  }];
  return detail;
}

it("shows the saved gap and its impact on the matching stock and folds the remaining research evidence", async () => {
  const detail = deferredDetail();
  const binding = detail.security_research[0];
  const read = vi.fn(async () => Response.json({ data: {
    run_id: binding.research_run_id, instrument_id: binding.instrument_id,
    status: "completed", quality_status: "partial",
    intent: { instrument_id: binding.instrument_id, stance: "watch", quality_status: "partial",
      synthesis_assessment: { reviews: [
        { resolved: true, missing_evidence: ["已解决的疑问"], prevented_conclusion: null },
        { resolved: false, missing_evidence: ["本季实际业绩"], prevented_conclusion: "判断指引是否兑现" },
        { resolved: false, missing_evidence: ["同口径估值基准"], prevented_conclusion: "判断相对估值" },
      ] },
    },
  } }));
  vi.stubGlobal("fetch", read);
  render(<PortfolioDecisionDetail detail={detail} />);
  const judgment = within(screen.getByRole("region", { name: "本轮投资判断" }));
  expect(await judgment.findByText("本季实际业绩")).toBeVisible();
  expect(judgment.getByText("判断指引是否兑现")).toBeVisible();
  expect(judgment.getByText("证据到期后重新校验。")).toBeVisible();
  expect(screen.getByText("交易日 2026-12-04")).toBeVisible();
  expect(judgment.getByText("同口径估值基准")).not.toBeVisible();
  expect(judgment.queryByText("已解决的疑问")).not.toBeInTheDocument();
  expect(judgment.getByRole("link", { name: "查看原研究 AVGO" })).toHaveAttribute("href", `/research/${binding.instrument_id}?run_id=${binding.research_run_id}`);
  const disclosure = judgment.getByText("查看研究依据和其余缺口");
  fireEvent.click(disclosure);
  expect(judgment.getByText("同口径估值基准")).toBeVisible();
  expect(judgment.getByText("估值可能回落。")).toBeVisible();
  expect(read).toHaveBeenCalledWith(`/api/v1/research-runs/${binding.research_run_id}`, expect.objectContaining({ cache: "no-store" }));
});

it("keeps the saved cycle and does not borrow gaps from a different research run", async () => {
  const detail = deferredDetail();
  const binding = detail.security_research[0];
  vi.stubGlobal("fetch", vi.fn(async () => Response.json({ data: {
    run_id: managementId(99), instrument_id: binding.instrument_id, status: "completed",
    intent: { synthesis_assessment: { reviews: [
      { resolved: false, missing_evidence: ["另一轮的证据"], prevented_conclusion: "另一轮的判断" },
    ] } },
  } })));
  render(<PortfolioDecisionDetail detail={detail} />);
  const judgment = within(screen.getByRole("region", { name: "本轮投资判断" }));
  expect(await judgment.findByText("原研究缺口暂不可核对")).toBeVisible();
  expect(judgment.queryByText("另一轮的证据")).not.toBeInTheDocument();
  expect(screen.getByText("未生成模拟订单")).toBeVisible();
});
