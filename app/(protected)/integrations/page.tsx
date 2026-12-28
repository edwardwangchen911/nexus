"use client";

import { statusLabel, integrationNextActionLabel } from "../../lib/display-labels";

import { formatDisplayTime } from "../../lib/display-format";

import { FlaskConical, LockKeyhole, Power, ShieldCheck } from "lucide-react";
import { useState } from "react";
import { DataState, dataStateLabels, type DataStateKind } from "../../components/data-state";
import { useIntegrationStatuses } from "../../lib/integrations/browser";
import type { IntegrationMutationEnvelope, IntegrationStatus } from "../../lib/integrations/providers";

type PendingAction = `${IntegrationStatus["provider"]}:${"test" | "mode" | "reconcile"}` | null;
type Notice = { kind: "error" | "success"; text: string } | null;
type MutationAction = "test" | "mode";
type PendingMutation = {
  status: IntegrationStatus;
  action: MutationAction;
  mode?: "disabled" | "fixture";
  idempotencyKey: string;
  body: string;
};
type IntegrationsPanelProps = {
  state: DataStateKind;
  integrations: IntegrationStatus[];
  pendingAction: PendingAction;
  notice: Notice;
  unresolvedProvider?: IntegrationStatus["provider"] | null;
  onTest: (status: IntegrationStatus) => void;
  onModeChange: (status: IntegrationStatus, mode: "disabled" | "fixture") => void;
  onResolveUnknown?: () => void;
};

const MUTATION_CONFIRM_TIMEOUT_MS = 35_000;

const providerLabels: Record<IntegrationStatus["provider"], string> = {
  fosun: "复星",
  alpaca: "Alpaca",
  sec: "SEC EDGAR",
  fred: "FRED / ALFRED",
  openai: "OpenAI",
};

export default function IntegrationsPage(): React.ReactElement {
  const resource = useIntegrationStatuses();
  const [pendingAction, setPendingAction] = useState<PendingAction>(null);
  const [notice, setNotice] = useState<Notice>(null);
  const [unresolved, setUnresolved] = useState<PendingMutation | null>(null);

  async function confirmMutation(mutation: PendingMutation) {
    setPendingAction(`${mutation.status.provider}:${mutation.action}`);
    setUnresolved(null);
    setNotice(null);
    for (let attempt = 0; attempt < 2; attempt += 1) {
      try {
        const envelope = await requestIntegrationMutation(mutation);
        resource.replaceStatus(envelope.data);
        setPendingAction(null);
        setNotice({
          kind: "success",
          text: attempt === 0
            ? mutation.action === "test" ? "非交易连接测试已完成。" : "数据源模式已更新。"
            : "上次结果未知；现已确认原操作的最终结果。",
        });
        return;
      } catch (error) {
        if (error instanceof KnownMutationError) {
          setPendingAction(null);
          setNotice({
            kind: "error",
            text: `操作未完成（${error.code}）。状态保持安全默认值，请刷新后重试。`,
          });
          return;
        }
        setPendingAction(`${mutation.status.provider}:reconcile`);
        if (attempt === 0) {
          setNotice({ kind: "error", text: "请求结果未知；正在核对原操作的最终结果，不会重复操作。" });
          continue;
        }
        await resource.refresh();
        setUnresolved(mutation);
        setNotice({
          kind: "error",
          text: "请求结果仍未知。当前快照仅供参考，相关操作保持锁定；请继续确认原操作结果。",
        });
        return;
      }
    }
  }

  function runAction(status: IntegrationStatus, action: MutationAction, mode?: "disabled" | "fixture") {
    const mutation: PendingMutation = {
      status,
      action,
      mode,
      idempotencyKey: crypto.randomUUID(),
      body: action === "test" ? "{}" : JSON.stringify({ mode }),
    };
    void confirmMutation(mutation);
  }

  return (
    <IntegrationsPanel
      state={resource.state}
      integrations={resource.integrations}
      pendingAction={pendingAction}
      notice={notice ?? resource.notice}
      unresolvedProvider={unresolved?.status.provider}
      onTest={(status) => void runAction(status, "test")}
      onModeChange={(status, mode) => void runAction(status, "mode", mode)}
      onResolveUnknown={() => { if (unresolved) void confirmMutation(unresolved); }}
    />
  );
}

export function IntegrationsPanel({ state, integrations, pendingAction, notice, unresolvedProvider = null, onTest, onModeChange, onResolveUnknown = () => undefined }: IntegrationsPanelProps): React.ReactElement {
  const hasData = ["ready", "partial", "stale"].includes(state) && integrations.length > 0;
  return (
    <section className="page-stack integrations-page" aria-label="数据与能力状态页面" data-state={state}>
      <header className="page-heading">
        <div>
          <p className="eyebrow">系统能力 · 集成状态</p>
          <h1>数据与能力状态</h1>
          <p>复星优先，补充源按数据域启用。这里只能测试非交易连接、切换安全模式，不会显示凭据或开启写能力。</p>
        </div>
        <span className="state-chip" data-state={state}>{dataStateLabels[state]}</span>
      </header>

      {notice ? <p className={`inline-notice inline-notice--${notice.kind}`}>{notice.text}</p> : null}
      {unresolvedProvider ? (
        <button className="button button--primary" type="button" onClick={onResolveUnknown}>
          继续确认原操作结果
        </button>
      ) : null}

      {!hasData ? (
        <DataState state={state} title="集成状态" detail={stateDetail(state)} announce={false} />
      ) : (
        <div className="integration-grid">
          {integrations.map((status) => (
            <IntegrationCard
              key={status.provider}
              status={status}
              pendingAction={pendingAction}
              onTest={onTest}
              onModeChange={onModeChange}
            />
          ))}
        </div>
      )}

      <aside className="locked-links" aria-label="后续阶段入口">
        <LockKeyhole aria-hidden="true" size={18} />
        <div>
          <p>以下路由已存在，但当前阶段保持锁定。</p>
          <ul className="locked-links__actions">
            <li><a className="button button--quiet" href="/broker-simulation">复星模拟盘验证</a></li>
            <li><a className="button button--quiet" href="/live-approvals">查看实盘锁定条件</a></li>
          </ul>
        </div>
      </aside>
    </section>
  );
}

class KnownMutationError extends Error {
  constructor(readonly code: string) { super(code); }
}

async function requestIntegrationMutation(mutation: PendingMutation): Promise<IntegrationMutationEnvelope> {
  const controller = new AbortController();
  const timeout = globalThis.setTimeout(() => controller.abort(), MUTATION_CONFIRM_TIMEOUT_MS);
  try {
    const response = await fetch(`/api/v1/integrations/${mutation.status.provider}/${mutation.action}`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "idempotency-key": mutation.idempotencyKey,
        "if-match": `"${mutation.status.version}"`,
      },
      body: mutation.body,
      signal: controller.signal,
    });
    const payload = await response.json();
    if (!response.ok) {
      const code = typeof payload?.error?.code === "string" ? payload.error.code : "INTERNAL_ERROR";
      if (code === "INTERNAL_ERROR") throw new Error("Mutation result is unknown");
      throw new KnownMutationError(code);
    }
    return payload as IntegrationMutationEnvelope;
  } finally {
    globalThis.clearTimeout(timeout);
  }
}

function IntegrationCard({ status, pendingAction, onTest, onModeChange }: Omit<IntegrationsPanelProps, "state" | "integrations" | "notice"> & { status: IntegrationStatus }): React.ReactElement {
  const readOnly = status.mode !== "disabled";
  const reconciling = pendingAction === `${status.provider}:reconcile`;
  const testing = pendingAction === `${status.provider}:test` || reconciling;
  const changing = pendingAction === `${status.provider}:mode` || reconciling;
  const label = providerLabels[status.provider];
  return (
    <section className="integration-card" aria-label={`${status.provider} 集成（${readOnly ? "只读" : "已禁用"}）`} data-read-only={readOnly ? "true" : "false"}>
      <div className="integration-card__heading">
        <div><p className="eyebrow">{status.provider.toUpperCase()}</p><h2>{label}</h2></div>
        <span className="mode-badge"><ShieldCheck aria-hidden="true" size={15} />{statusLabel(status.mode)}</span>
      </div>
      <dl className="integration-card__facts">
        <Fact term="质量" value={statusLabel(status.quality)} />
        <Fact term="最后成功" value={formatDate(status.as_of)} />
        <Fact term="权限到期" value={formatDate(status.capability_expires_at)} />
        <Fact term="接入配置摘要" value={status.contract_hash ?? "未准入"} />
        <Fact term="资源版本" value={String(status.version)} />
      </dl>
      <p className="integration-card__next">{integrationNextActionLabel(status.next_action)}</p>
      {status.provider === "openai" ? <ModelPricing integration={status} /> : null}
      <div className="integration-card__actions">
        {status.provider === "fosun" && status.mode === "fixture" ? (
          <button className={`button ${reconciling ? "button--quiet" : "button--primary"}`} type="button" onClick={() => onTest(status)} disabled={testing}>
            <FlaskConical aria-hidden="true" size={17} />
            {reconciling ? "正在核对连接状态" : testing ? "正在测试复星非交易连接" : "测试非交易连接"}
          </button>
        ) : null}
        {status.provider === "fosun" ? (
          <button className="button button--quiet" type="button" onClick={() => onModeChange(status, status.mode === "disabled" ? "fixture" : "disabled")} disabled={changing} aria-label={status.mode === "disabled" ? "启用复星离线示例" : "禁用复星数据源"}>
            <Power aria-hidden="true" size={17} />
            {reconciling ? "正在对账" : changing ? "正在更新" : status.mode === "disabled" ? "启用离线示例" : "禁用数据源"}
          </button>
        ) : null}
      </div>
    </section>
  );
}

function ModelPricing({ integration }: { integration: IntegrationStatus }): React.ReactElement | null {
  const astra = integration.astra_pricing;
  const sol = astra ? null : integration.sol_pricing;
  const status = astra ?? sol;
  if (!status) return null;
  const title = astra ? "GPT-6.3 Astra 官方费率" : "Sol 官方费率";
  const short = status.prices?.short_context;
  // The API always includes its bound expiry for a usable paid quote.
  // A missing profile alone (e.g. a failed lookup) cannot identify SDK use.
  const sdkQuote = astra?.configured_price_expires_at === null
    && astra.configured_price_status === "unconfirmed"
    && (astra.status === "verified" || astra.status === "stale")
    && astra.verified_at && short;
  return (
    <section aria-label={title}>
      <h3>{title}</h3>
      {sdkQuote ? <p>研究配置采用 SDK 订阅。下方为 API 公开费率，订阅额度和 API 调用资格需另行核验。</p> : null}
      {status.verified_at ? <p>最近核验 {formatDate(status.verified_at)}</p> : null}
      {astra?.last_check_failed || sol?.failure_code || status.status === "unavailable" ? (
        <p>{short ? "本次核验失败，显示最近成功核验的费率。" : "暂时无法核验官方费率。"}</p>
      ) : status.status === "stale" ? (
        <p>官方费率已超过 24 小时未核验。</p>
      ) : status.status === "not_checked" ? (
        <p>等待首次官方费率核验。</p>
      ) : null}
      {astra?.configured_price_expires_at ? <p>已选价档到期时间 {formatDate(astra.configured_price_expires_at)}</p> : null}
      {astra?.configured_price_status === "expired" ? <p>已选价档已到期。</p> : null}
      {astra?.configured_price_status === "changed" ? <p>官方费率与已选价档不符，需重新核对。</p> : null}
      {astra?.configured_price_status === "unconfirmed" && !sdkQuote ? <p>暂时无法确认已选价档。</p> : null}
      {sol?.rate_change === "changed" ? <p>官网费率与上次不同，付费配置需单独核对。</p> : null}
      {sol?.configured_price_age_warning ? <p>已选价档已超过原核验期限。付费准入仍会检查适用费率和剩余预算。</p> : null}
      {short ? (
        <>
          <p>Standard 短上下文 · 美元／百万 token</p>
          <dl className="integration-card__facts">
            <Fact term="输入" value={`$${short.input}`} />
            <Fact term="输出" value={`$${short.output}`} />
            <Fact term="缓存读" value={`$${short.cached_input}`} />
            <Fact term="30 分钟缓存写" value={`$${short.cache_write_30m}`} />
          </dl>
        </>
      ) : null}
      <a href="https://developers.openai.com/api/docs/pricing">OpenAI 官方价目表</a>
    </section>
  );
}

function Fact({ term, value }: { term: string; value: string }): React.ReactElement { return <div><dt>{term}</dt><dd className="numeric-data">{value}</dd></div>; }
function formatDate(value: string | null | undefined): string { return formatDisplayTime(value); }
function stateDetail(state: DataStateKind): string { const details: Record<DataStateKind, string> = { loading: "正在读取引擎的脱敏数据源状态。", empty: "尚无可展示的数据源状态。", ready: "数据源状态已就绪。", partial: "部分数据源尚未启用或能力未准入。", stale: "显示最后已知状态；截止时间已过，请刷新。", error: "状态读取失败；未开启任何额外能力。", forbidden: "当前身份无权读取集成状态。" }; return details[state]; }
