import { render, screen, within } from "@testing-library/react";
import { expect, it } from "vitest";
import { PortfolioDecisionDetail } from "../../../app/components/decisions/portfolio-decision-detail";
import { managementDetail } from "../paper/management-fixtures";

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
