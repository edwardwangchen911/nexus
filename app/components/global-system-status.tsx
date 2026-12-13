"use client";

import { integrationNextActionLabel } from "../lib/display-labels";

import { formatDisplayTime } from "../lib/display-format";

import { useEffect, useRef } from "react";
import { usePathname } from "next/navigation";
import { Activity, ChevronDown, RefreshCw } from "lucide-react";
import { dataStateLabels, type DataStateKind } from "./data-state";
import { classifyIntegrationState, useIntegrationStatuses } from "../lib/integrations/browser";
import type { IntegrationStatus as GeneratedIntegrationStatus } from "../lib/integrations/providers";

export type IntegrationStatus = GeneratedIntegrationStatus;

type GlobalSystemStatusViewProps = {
  state: DataStateKind;
  integrations: IntegrationStatus[];
  refreshing: boolean;
  onRefresh: () => void;
  notice?: string | null;
  compact?: boolean;
};

export function GlobalSystemStatus(): React.ReactElement {
  const pathname = usePathname();
  const compact = ["/workspace", "/workspace/", "/decisions", "/decisions/"].includes(pathname ?? "");
  const resource = useIntegrationStatuses();
  const selected = resource.integrations.find((integration) => integration.provider === "fosun") ?? resource.integrations[0];
  const state = selected && ["ready", "partial", "stale"].includes(resource.state)
    ? classifyIntegrationState([selected])
    : resource.state;
  return (
    <GlobalSystemStatusView
      state={state}
      integrations={resource.integrations}
      refreshing={resource.refreshing}
      onRefresh={() => void resource.refresh()}
      notice={resource.notice?.text}
      compact={compact}
    />
  );
}

export function GlobalSystemStatusView({ state, integrations, refreshing, onRefresh, notice = null, compact = false }: GlobalSystemStatusViewProps): React.ReactElement {
  const selected = integrations.find((integration) => integration.provider === "fosun") ?? integrations[0];
  const sourceCode = selected ? `${selected.provider.toUpperCase()} · ${selected.mode.toUpperCase()}` : "NO SOURCE";
  const sourceLabel = selected ? `${providerLabel(selected.provider)} · ${modeLabel(selected.mode)}` : "尚未连接数据源";
  const evidenceTimeLabel = selected?.mode === "fixture" ? "样例时间" : "最近成功核验";
  const shouldOpenEvidence = !compact && (state === "error" || state === "forbidden" || Boolean(notice));
  const detailsRef = useRef<HTMLDetailsElement>(null);

  useEffect(() => {
    if (shouldOpenEvidence && detailsRef.current) detailsRef.current.open = true;
  }, [shouldOpenEvidence]);

  const source = (
    <p className="global-status__source">
      <span>{sourceLabel}</span>
      <code>{sourceCode}</code>
    </p>
  );
  const notices = <>
    {state === "stale" ? <p className="global-status__scope">数据源证据已过期；页面仍可展示已存快照，不代表当前决策条件已满足。</p> : null}
    {notice ? <p className="inline-notice inline-notice--error">{notice}</p> : null}
  </>;

  return (
    <section
      className={compact ? "global-status global-status--compact" : "global-status"}
      role="status"
      aria-label="全局系统状态"
      aria-live="polite"
      aria-atomic="true"
      data-state={state}
    >
      {compact ? null : <>
        <div className="global-status__summary">
          <div className="global-status__identity">
            <span className="global-status__indicator" aria-hidden="true"><Activity size={17} strokeWidth={2} /></span>
            <div>
              <p className="eyebrow">数据源证据</p>
              {source}
            </div>
          </div>
          <div className="global-status__headline-facts">
            <span className="state-chip" data-state={state}>数据源：{dataStateLabels[state]}</span>
            <span>{evidenceTimeLabel} {formatTimestamp(selected?.as_of)}</span>
          </div>
        </div>
        {notices}
      </>}
      <details
        key={compact ? "compact" : "full"}
        ref={detailsRef}
        className="global-status__details"
        suppressHydrationWarning
        onToggle={(event) => {
          if (shouldOpenEvidence && !event.currentTarget.open) {
            event.currentTarget.open = true;
          }
        }}
      >
        <summary>
          <span>{compact ? "数据源证据" : "查看系统证据"}</span>
          {compact ? <span className="state-chip" data-state={state}>{dataStateLabels[state]}</span> : null}
          <ChevronDown aria-hidden="true" size={17} strokeWidth={1.8} />
        </summary>
        <div className="global-status__details-body">
          {compact ? <>{source}{notices}</> : null}
          <p>此处显示当前数据源状态；其他来源在设置与运行页面单独查看。该时间不是行情或账户快照截止。资产快照质量与决策准入在具体页面单独标明。</p>
          <div className="global-status__details-heading">
            <p>状态证据与权限边界</p>
            <button className="button button--quiet" type="button" onClick={onRefresh} disabled={refreshing}>
              <RefreshCw aria-hidden="true" size={16} />
              {refreshing ? "正在刷新" : "刷新状态"}
            </button>
          </div>
          <dl className="global-status__facts">
            <StatusFact term="数据状态" value={dataStateLabels[state]} />
            <StatusFact term="执行模式" value={<><span>仅研究</span> <code>RESEARCH_ONLY</code></>} />
            <StatusFact term="质量" value={<><span>{qualityLabel(selected?.quality)}</span> <code>{selected?.quality ?? "UNKNOWN"}</code></>} />
            <StatusFact term={evidenceTimeLabel} value={formatTimestamp(selected?.as_of)} />
            <StatusFact term="权限到期" value={formatTimestamp(selected?.capability_expires_at)} />
            <StatusFact term="契约哈希" value={selected?.contract_hash ?? "未准入"} />
          </dl>
          {selected?.next_action ? <p className="global-status__next">下一步：{integrationNextActionLabel(selected.next_action)}</p> : null}
        </div>
      </details>
    </section>
  );
}

function StatusFact({ term, value }: { term: string; value: React.ReactNode }): React.ReactElement {
  return <div><dt>{term}</dt><dd className="numeric-data">{value}</dd></div>;
}

function providerLabel(provider: string): string {
  return provider === "fosun" ? "复星" : provider.toUpperCase();
}

function modeLabel(mode: IntegrationStatus["mode"]): string {
  if (mode === "read_only") return "只读";
  if (mode === "fixture") return "演示数据";
  return "已禁用";
}

function qualityLabel(quality: IntegrationStatus["quality"] | undefined): string {
  if (quality === "PASS") return "通过";
  if (quality === "PARTIAL") return "不完整";
  if (quality === "FAIL") return "未通过";
  return "未知";
}

function formatTimestamp(value: string | null | undefined): string { return formatDisplayTime(value); }
