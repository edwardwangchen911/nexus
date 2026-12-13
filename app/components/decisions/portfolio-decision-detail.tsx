import { ArrowRight, ChevronDown, CircleAlert, CircleCheck, CircleMinus, ClipboardList, Layers3, ScanSearch, Wallet } from "lucide-react";
import { formatDisplayTime } from "../../lib/display-format";
import { cycleDecisionPresentation, executionPresentation } from "../../lib/product-status";
import type { components } from "../../lib/generated/schema";
import { Badge } from "../ui/badge";
import { DeferredResearch } from "./deferred-research";
import { instrumentLabel, TargetComparison } from "./target-comparison";

type Detail = components["schemas"]["AgentPaperManagementCycleResponse"];
type Outcome = { title: string; detail?: string; tone: "warning" | "positive" | "neutral" };

const failurePhases = { pre_send: "发送前检查", send: "发送请求", headers: "读取响应头", stream: "读取响应流", response_validation: "校验响应", publication: "保存结果", cleanup: "清理连接" };
const failureKinds = { local_guard: "本地检查拒绝", http_status: "服务端拒绝", stream_protocol: "响应流无效", timeout: "超时", connection: "连接失败", transport_protocol: "传输协议错误", cancelled: "已取消", output_validation: "输出校验失败", persistence: "结果保存失败", cleanup: "清理失败", unexpected: "原因未识别" };
const actions = { include: "拟纳入", increase: "拟提高权重", reduce: "拟降低权重", exit: "拟退出", maintain: "建议维持", defer: "暂缓判断" };
const proposalRejectionReasons = {
  EXIT_TURNOVER_CONFLICT: "拟退出的仓位超过本轮换手上限。",
  REDUCTION_TURNOVER_CONFLICT: "拟减仓的幅度超过本轮换手上限。",
  PORTFOLIO_DEPENDENCY_CONFLICT: "一项调整所依赖的其他调整未获通过。",
};
const outcomeIcons = { warning: CircleAlert, positive: CircleCheck, neutral: CircleMinus };

function decisionOutcome(detail: Detail): Outcome {
  const { active_target: active, proposal, activation_result: activation, blocker, cycle } = detail;

  if (blocker?.category === "resource_occupied") {
    return {
      title: "本轮提案未生效",
      detail: "上一份调整计划仍在占用资金或持仓。等计划结清、订单和账本核对一致且无未知结果后，才能按最新情况重新校验。",
      tone: "warning",
    };
  }
  if (blocker?.category === "policy_unconfirmed") {
    return { title: "配置政策未确认", detail: "必要的投资政策参数尚未确认，本轮未生成目标配置。", tone: "warning" };
  }
  if (blocker?.category === "proposal_rejected") {
    const reason = blocker.proposal_rejection_code;
    return { title: "本轮提案未通过校验", detail: reason ? proposalRejectionReasons[reason] : "具体原因待核对。", tone: "warning" };
  }
  if (blocker?.category === "provider_capacity") {
    return { title: "研究输入超出容量", detail: "本轮未形成完整的组合提案。", tone: "warning" };
  }
  if (activation?.result_code === "TARGET_ACTIVATION_BLOCKED") {
    return { title: "本轮提案未生效", detail: "生效条件未通过，具体原因待核对。", tone: "warning" };
  }
  if (activation?.target_version_id) {
    if (active?.target_version_id === activation.target_version_id) {
      return { title: `本轮采用目标 V${active.version_seq}`, tone: "positive" };
    }
    if (active) {
      return { title: "本轮曾采用目标，当前为另一版本", tone: "neutral" };
    }
    return { title: "本轮曾采用目标", detail: "当前没有可确认的生效目标。", tone: "neutral" };
  }
  if (cycle.status === "unavailable" || cycle.status === "failed" || cycle.result_code === "PORTFOLIO_ASSESSMENT_DEFERRED") {
    const summary = cycleDecisionPresentation(cycle).summary;
    return { title: summary.label, detail: summary.detail, tone: "warning" };
  }
  return { title: proposal ? "本轮提案尚无生效记录" : "本轮尚无完整提案", tone: "neutral" };
}

function OriginalResearchLink({ detail, instrumentId }: { detail: Detail; instrumentId: string }) {
  const matches = detail.security_research?.filter((item) => item.instrument_id === instrumentId);
  const binding = matches?.length === 1 ? matches[0] : null;
  if (!binding?.research_run_id) return <small>同轮原研究待核对</small>;
  return <a className="portfolio-report__link" aria-label={`查看原研究 ${instrumentLabel(detail, instrumentId)}`}
    href={`/research/${encodeURIComponent(instrumentId)}?run_id=${encodeURIComponent(binding.research_run_id)}`}>查看原研究<ArrowRight aria-hidden="true" size={15} /></a>;
}

export function PortfolioDecisionDetail({ detail, paperHref }: { detail: Detail; paperHref?: string }): React.ReactElement {
  const { active_target: active, proposal, synthesis, activation_result: activation } = detail;
  const usage = synthesis?.responses_usage;
  const reservation = detail.synthesis_usage_disposition?.reservation;
  const plan = detail.blocking_plan ?? detail.plan_summary;
  const outcome = decisionOutcome(detail);
  const OutcomeIcon = outcomeIcons[outcome.tone];
  const execution = executionPresentation(detail.cycle, detail.orders);
  const executionLabel = execution.key === "unknown" ? "结果未知" : execution.label;
  const noOrderDeferred = detail.cycle.result_code === "PORTFOLIO_ASSESSMENT_DEFERRED" && execution.key === "no_order";
  const orderLabel = noOrderDeferred ? "未生成模拟订单"
    : activation?.target_version_id && activation.result_code === "NO_ORDER_REQUIRED" ? "本轮无需下单"
    : activation?.result_code === "TARGET_ACTIVATION_BLOCKED" ? "未建立调整计划"
    : detail.historical_source ? "归档记录，仅供回看" : executionLabel;
  const planLink = detail.blocking_plan ? "查看前序调整计划" : "查看调整计划";
  const proposalState = !proposal ? "未形成"
    : activation?.target_version_id ? "已关联目标"
    : activation?.result_code === "TARGET_ACTIVATION_BLOCKED" || detail.blocker?.category === "resource_occupied" ? "未生效" : "已记录";
  const choices = synthesis?.choices ?? [];
  const deferred = choices.filter((choice) => choice.action === "defer");
  const otherChoices = choices.filter((choice) => choice.action !== "defer");
  const cashRationale = synthesis?.cash_rationale;

  return (
    <div className="portfolio-decision portfolio-report">
      <section className="portfolio-decision__outcome" data-tone={outcome.tone} role="note" aria-label="目标生效结论">
        <div className="portfolio-decision__headline">
          <span className="portfolio-decision__signal"><OutcomeIcon aria-hidden="true" size={25} /></span>
          <div>
            <h2>{outcome.title}</h2>
            {outcome.detail ? <p>{outcome.detail}</p> : null}
          </div>
        </div>
        <dl className="portfolio-decision__facts">
          <div>
            <dt><Layers3 aria-hidden="true" size={16} />当前生效目标</dt>
            <dd data-version={Boolean(active)}>{active ? <><span>目标 V{active.version_seq}</span>{!activation?.target_version_id ? " 继续生效" : null}</> : "尚未建立目标"}</dd>
          </div>
          <div>
            <dt><ClipboardList aria-hidden="true" size={16} />本轮提案{proposal?.strategy_decision_id ? <span title={proposal.strategy_decision_id}> …{proposal.strategy_decision_id.slice(-4)}</span> : null}</dt>
            <dd>{proposalState}</dd>
          </div>
          <div>
            <dt><ScanSearch aria-hidden="true" size={16} />本轮模拟执行</dt>
            <dd>{orderLabel}</dd>
          </div>
        </dl>
        <footer className="portfolio-decision__context">
          <span className="numeric-data">交易日 {detail.cycle.decision_session}</span>
          <span>决策时间 <time dateTime={detail.cycle.decision_time}>{formatDisplayTime(detail.cycle.decision_time)}</time></span>
          {plan ? (
            <span className="portfolio-decision__plan">
              <span>{plan.occupation_state === "occupied" ? "计划仍有占用" : plan.occupation_state === "released" ? "计划占用已释放" : "计划占用待核对"}</span>
              <a className="portfolio-report__link" href={paperHref ?? `/paper?plan=${encodeURIComponent(plan.batch_id)}`}>{planLink}<ArrowRight aria-hidden="true" size={15} /></a>
            </span>
          ) : null}
        </footer>
      </section>

      {detail.synthesis_usage_disposition ? (
        <aside className="portfolio-decision__usage-warning" role="note" aria-label="组合用量历史处置">
          <strong>组合失败／用量未知／未执行</strong>
          <p>{({ accepted: "历史未知已接受，预算保留", not_accepted: "历史未知尚未接受，预算保留", invalid: "历史接受证明失效，预算保留" })[detail.synthesis_usage_disposition.status]}。后续周期仍须独立通过准入校验。</p>
          {reservation ? <p>原预留 USD {reservation.reserved_usd.replace(/(\.\d*?)0+$/, "$1").replace(/\.$/, "")}
            {" · UTC 账日 "}<time dateTime={reservation.business_date}>{reservation.business_date}</time></p> : null}
        </aside>
      ) : null}

      {usage?.settled_cost_usd === null && !detail.synthesis_usage_disposition ? (
        <aside className="portfolio-decision__usage-warning" role="note" aria-label="模型费用状态">
          <strong>模型费用金额未知，预算仍保留</strong>
        </aside>
      ) : null}

      {detail.historical_source ? (
        <aside className="portfolio-decision__usage-warning" role="note" aria-label="历史归档来源">
          <strong>历史研究归档 · 仅暂缓展示，不可执行</strong>
          <p>保留原研究缺口。本次接入只读取归档。</p>
        </aside>
      ) : null}

      <section className={deferred.length ? "portfolio-judgment portfolio-judgment--deferred" : "portfolio-judgment"} aria-label="本轮投资判断">
        <h2>本轮投资判断</h2>
        {otherChoices.length ? (
          <ul>
            {otherChoices.map((choice) => (
              <li key={choice.instrument_id}>
                <strong>{instrumentLabel(detail, choice.instrument_id)}</strong>
                <Badge variant="secondary">{actions[choice.action]}</Badge>
                <OriginalResearchLink detail={detail} instrumentId={choice.instrument_id} />
              </li>
            ))}
          </ul>
        ) : deferred.length ? null : <p>{synthesis ? "本轮未记录逐只标的的判断。" : "本轮没有可展示的组合层面研究判断。"}</p>}
        {deferred.map((choice) => {
          const matches = detail.security_research?.filter((item) => item.instrument_id === choice.instrument_id);
          const binding = matches?.length === 1 ? matches[0] : undefined;
          return <DeferredResearch key={`${detail.cycle.cycle_id}:${choice.instrument_id}:${binding?.research_run_id ?? ""}`} binding={binding} choice={choice} symbol={instrumentLabel(detail, choice.instrument_id)} />;
        })}
      </section>

      {active || proposal ? <TargetComparison detail={detail} /> : null}

      {otherChoices.length || cashRationale ? (
        <section className="portfolio-report__panel portfolio-evidence" aria-label="投资依据与风险">
          <header className="portfolio-report__heading">
            <ScanSearch aria-hidden="true" size={19} />
            <h2>投资依据与风险</h2>
          </header>
          {otherChoices.map((choice) => (
            <article className="portfolio-evidence__item" key={choice.instrument_id}>
              <header>
                <h3>{instrumentLabel(detail, choice.instrument_id)}</h3>
                <Badge variant="secondary">{actions[choice.action]}</Badge>
              </header>
              <dl className="portfolio-evidence__facts">
                <div className="portfolio-evidence__reason">
                  <dt>判断依据</dt><dd>{choice.thesis}</dd>
                </div>
                <div className="portfolio-evidence__risk">
                  <dt>反面证据</dt><dd>{choice.counter_thesis}</dd>
                </div>
                <div className="portfolio-evidence__review">
                  <dt>何时需要复核</dt><dd>{choice.invalidation}</dd>
                </div>
                {choice.replaces_instrument_id ? <div><dt>拟替换</dt><dd>{instrumentLabel(detail, choice.replaces_instrument_id)}</dd></div> : null}
                {choice.depends_on_instrument_ids.length ? <div><dt>依赖的其他标的</dt><dd>{choice.depends_on_instrument_ids.map((id) => instrumentLabel(detail, id)).join("、")}</dd></div> : null}
              </dl>
            </article>
          ))}
          {cashRationale ? (
            <div className="portfolio-evidence__cash">
              <Wallet aria-hidden="true" size={17} />
              <div><h3>现金安排</h3><p>{cashRationale}</p></div>
            </div>
          ) : null}
        </section>
      ) : null}

      <details className="pm-panel decision-disclosure portfolio-decision__record">
        <summary>查看政策版本与原始记录<ChevronDown aria-hidden="true" size={16} /></summary>
        <dl className="pm-evidence">
          <div><dt>周期 ID</dt><dd>{detail.cycle.cycle_id}</dd></div>
          <div><dt>提案 ID</dt><dd>{proposal?.strategy_decision_id ?? "未提供"}</dd></div>
          <div><dt>政策哈希</dt><dd>{proposal?.policy_hash ?? "未提供"}</dd></div>
          <div><dt>提案有效期</dt><dd>{proposal ? formatDisplayTime(proposal.expires_at) : "未提供"}</dd></div>
          {activation?.target_version_id ? <div><dt>本轮采用的目标</dt><dd>{activation.target_version_id}</dd></div> : null}
          {plan ? <div><dt>关联计划 ID</dt><dd>{plan.batch_id}</dd></div> : null}
          {plan?.target_version_id ? <div><dt>计划所依据的目标</dt><dd>{plan.target_version_id}</dd></div> : null}
          <div><dt>当前目标 ID</dt><dd>{active?.target_version_id ?? "尚未建立"}</dd></div>
          <div><dt>当前目标生效时间</dt><dd>{active ? formatDisplayTime(active.as_of) : "尚未建立"}</dd></div>
          <div><dt>记录代码</dt><dd>{detail.blocker?.code ?? activation?.result_code ?? detail.cycle.result_code}</dd></div>
          {detail.blocker?.proposal_rejection_code ? <div><dt>提案拒绝代码</dt><dd>{detail.blocker.proposal_rejection_code}</dd></div> : null}
          {detail.historical_source ? <>
            <div><dt>原研究证据时间</dt><dd>{formatDisplayTime(detail.historical_source.evidence_at)}</dd></div>
            <div><dt>原观察完成时间</dt><dd>{formatDisplayTime(detail.historical_source.observed_finished_at)}</dd></div>
            <div><dt>归档接入时间</dt><dd>{formatDisplayTime(detail.historical_source.imported_at)}</dd></div>
          </> : null}
          {synthesis?.choices.map((choice) => (
            <div key={choice.instrument_id}><dt>{instrumentLabel(detail, choice.instrument_id)}完整标识</dt><dd>{choice.instrument_id}</dd></div>
          ))}
          {proposal?.targets.map((target) => (
            <div key={target.instrument_id}><dt>{instrumentLabel(detail, target.instrument_id)}配置代码</dt><dd>{target.reason_code}</dd></div>
          ))}
        </dl>
      </details>

      {usage ? (
        <details className="pm-panel decision-disclosure portfolio-decision__record">
          <summary>查看模型用量与费用<ChevronDown aria-hidden="true" size={16} /></summary>
          <dl className="pm-evidence">
            <div><dt>请求模型</dt><dd>Responses API · {usage.requested_model}</dd></div>
            <div><dt>回执模型</dt><dd>{usage.reported_model ?? "未知"}</dd></div>
            {usage.failure_phase && usage.failure_kind ? (
              <div><dt>请求故障</dt><dd>{failurePhases[usage.failure_phase]} · {failureKinds[usage.failure_kind]}</dd></div>
            ) : null}
            <div><dt>费用</dt><dd>{usage.settled_cost_usd === null ? "金额未知，预算保留" : `已结算 USD ${usage.settled_cost_usd}`}</dd></div>
          </dl>
        </details>
      ) : null}
    </div>
  );
}
