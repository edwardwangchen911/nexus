"use client";

import { RefreshCw } from "lucide-react";
import { useParams } from "next/navigation";
import { useCallback, useEffect, useRef, useState } from "react";

import { DataState, dataStateLabels, type DataStateKind } from "../../../components/data-state";
import { DecisionPath } from "../../../components/decision-path";
import { ProposalComparison } from "../../../components/proposal-comparison";
import { ShadowPerformance } from "../../../components/shadow-performance";
import { sameUuid } from "../../../lib/optimization/uuid";
import type { components } from "../../../lib/generated/schema";

type Group = components["schemas"]["OptimizationProposalGroupResponse"];
type GroupEnvelope = components["schemas"]["OptimizationProposalGroupEnvelope"];
type LifecycleEnvelope = components["schemas"]["OptimizationLifecycleEnvelope"];
type Shadow = components["schemas"]["ShadowGroupResponse"];
type ShadowEnvelope = components["schemas"]["ShadowGroupEnvelope"];
type ShadowStartEnvelope = components["schemas"]["ShadowStartEnvelope"];
export type ShadowLoadState = "loading" | "not-started" | "ready" | "partial" | "stale" | "error";

type Props = {
  groupState: DataStateKind;
  shadowState: ShadowLoadState;
  group: Group | null;
  shadow: Shadow | null;
  shadowRequestId: string | null;
  onRefresh: () => void;
  pending?: boolean;
  uncertainVersion?: number | null;
  onStartShadow: (groupId: string, version: number) => Promise<void>;
  onReject: (groupId: string, version: number) => Promise<void>;
};

export default function ProposalGroupPage(): React.ReactElement {
  const params = useParams<{ proposalGroupId: string }>();
  const groupId = params?.proposalGroupId ?? "";
  return <ProposalSession key={groupId} groupId={groupId} />;
}

function ProposalSession({ groupId }: { groupId: string }): React.ReactElement {
  const [groupState, setGroupState] = useState<DataStateKind>("loading");
  const [shadowState, setShadowState] = useState<ShadowLoadState>("loading");
  const [group, setGroup] = useState<Group | null>(null);
  const [shadow, setShadow] = useState<Shadow | null>(null);
  const [shadowRequestId, setShadowRequestId] = useState<string | null>(null);
  const [pending, setPending] = useState(false);
  const [uncertainVersion, setUncertainVersion] = useState<number | null>(null);
  const storageKey = `nexus-proposal-pending:${groupId.toLowerCase()}`;
  const submitting = useRef(false);
  const groupRef = useRef<Group | null>(null);
  const shadowRef = useRef<Shadow | null>(null);

  const applyShadowResponse = useCallback(async (response: Response): Promise<void> => {
    if (response.status === 404) {
      shadowRef.current = null;
      setShadow(null);
      setShadowRequestId(null);
      setShadowState("not-started");
      return;
    }
    if (!response.ok) {
      setShadowRequestId(await safeRequestId(response));
      if (response.status === 409 || response.status === 422) {
        setShadowState("partial");
      } else {
        setShadowState(shadowRef.current ? "stale" : "error");
      }
      return;
    }
    try {
      const envelope = await response.json() as ShadowEnvelope;
      if (!sameUuid(groupId, envelope.data.proposal_group_id)) throw new Error("MISMATCH");
      const state = envelope.data.freshness.status === "current" ? "ready" : "stale";
      shadowRef.current = envelope.data;
      setShadow(envelope.data);
      setShadowRequestId(envelope.meta.request_id);
      setShadowState(state);
    } catch {
      setShadowState(shadowRef.current ? "stale" : "error");
    }
  }, [groupId]);

  const refreshShadow = useCallback(async (): Promise<void> => {
    if (!groupId) return;
    if (!shadowRef.current) setShadowState("loading");
    try {
      const response = await fetch(
        `/api/v1/optimization-proposals/${encodeURIComponent(groupId)}/shadow`,
        { cache: "no-store", headers: { accept: "application/json" } },
      );
      await applyShadowResponse(response);
    } catch {
      setShadowState(shadowRef.current ? "stale" : "error");
    }
  }, [applyShadowResponse, groupId]);

  const refresh = useCallback(async (): Promise<void> => {
    if (!groupId) {
      setGroupState("empty");
      setShadowState("not-started");
      return;
    }
    setGroupState("loading");
    // A same-version read may race the original commit. Only a newer version retires the hold.
    const pendingVersion = readPendingVersion(storageKey);
    if (pendingVersion !== null) setUncertainVersion(pendingVersion);
    if (!shadowRef.current) setShadowState("loading");
    const groupUrl = `/api/v1/optimization-proposals/${encodeURIComponent(groupId)}`;
    const shadowUrl = `${groupUrl}/shadow`;
    const [groupResult, shadowResult] = await Promise.allSettled([
      fetch(groupUrl, { cache: "no-store", headers: { accept: "application/json" } }),
      fetch(shadowUrl, { cache: "no-store", headers: { accept: "application/json" } }),
    ]);

    if (groupResult.status === "rejected") {
      setGroupState(groupRef.current ? "stale" : "error");
    } else {
      const response = groupResult.value;
      if (response.status === 403) {
        groupRef.current = null;
        setGroup(null);
        setGroupState("forbidden");
      } else if (response.status === 404) {
        groupRef.current = null;
        setGroup(null);
        setGroupState("empty");
      } else if (!response.ok) {
        setGroupState(response.status === 409 || response.status === 422
          ? "partial"
          : groupRef.current ? "stale" : "error");
      } else {
        try {
          const { data } = await response.json() as GroupEnvelope;
          if (!sameUuid(groupId, data.proposal_group_id) || !Number.isSafeInteger(data.version)
            || (groupRef.current && data.version < groupRef.current.version)) throw new Error("MISMATCH");
          groupRef.current = data;
          setGroup(data);
          setGroupState("ready");
          if (pendingVersion !== null && data.version > pendingVersion) clearPendingVersion(storageKey, pendingVersion);
          setUncertainVersion((version) => version !== null && data.version > version ? null : version);
        } catch {
          setGroupState(groupRef.current ? "stale" : "error");
        }
      }
    }

    if (shadowResult.status === "rejected") {
      setShadowState(shadowRef.current ? "stale" : "error");
    } else {
      await applyShadowResponse(shadowResult.value);
    }
  }, [applyShadowResponse, groupId, storageKey]);

  useEffect(() => {
    const timer = globalThis.setTimeout(() => void refresh(), 0);
    return () => globalThis.clearTimeout(timer);
  }, [refresh]);

  async function submit(action: "shadow" | "reject", id: string, version: number): Promise<void> {
    if (submitting.current || uncertainVersion !== null || groupRef.current?.version !== version || !sameUuid(id, groupId)) {
      throw new Error("VERSION_CONFLICT");
    }
    submitting.current = true;
    setPending(true);
    // Persist only the version guard, never the request body or an account snapshot.
    try { sessionStorage.setItem(storageKey, String(version)); } catch { /* In-memory guard remains active. */ }
    try {
      const response = await fetch(`/api/v1/optimization-proposals/${encodeURIComponent(id)}/${action}`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": newIdempotencyKey(action),
          "if-match": `"${version}"`,
        },
        body: JSON.stringify({ version }),
      });
      if (!response.ok) {
        const code = await safeErrorCode(response);
        if ([400, 401, 403, 404, 409, 422, 429].includes(response.status)
          && code !== "REQUEST_FAILED" && code !== "IDEMPOTENCY_CONFLICT") {
          clearPendingVersion(storageKey, version);
          throw new Error(code === "VERSION_CONFLICT" ? code : "LIFECYCLE_DECLINED");
        }
        throw new Error("UNCONFIRMED");
      }
      const { data } = await response.json() as LifecycleEnvelope | ShadowStartEnvelope;
      const current = groupRef.current;
      if (!sameUuid(id, data.proposal_group_id) || data.version !== version + 1
        || data.status !== (action === "shadow" ? "shadowing" : "rejected")) throw new Error("UNCONFIRMED");
      clearPendingVersion(storageKey, version);
      groupRef.current = { ...current, status: data.status, version: data.version };
      setGroup(groupRef.current);
      if (action === "shadow" || current.status === "shadowing") await refreshShadow();
    } catch (error) {
      if (!(error instanceof Error && ["VERSION_CONFLICT", "LIFECYCLE_DECLINED"].includes(error.message))) {
        setUncertainVersion(version);
        await refresh();
        throw new Error("LIFECYCLE_READBACK");
      }
      throw error;
    } finally {
      submitting.current = false;
      setPending(false);
    }
  }

  return (
    <ProposalGroupPanel
      groupState={groupState}
      shadowState={shadowState}
      group={group}
      shadow={shadow}
      shadowRequestId={shadowRequestId}
      onRefresh={() => void refresh()}
      pending={pending}
      uncertainVersion={uncertainVersion}
      onStartShadow={(id, version) => submit("shadow", id, version)}
      onReject={(id, version) => submit("reject", id, version)}
    />
  );
}

export function ProposalGroupPanel({
  groupState,
  shadowState,
  group,
  shadow,
  shadowRequestId,
  onRefresh,
  pending,
  uncertainVersion = null,
  onStartShadow,
  onReject,
}: Props): React.ReactElement {
  const hasGroup = group !== null && ["ready", "partial", "stale"].includes(groupState);
  const healthyGroup = groupState === "ready";
  const canStartShadow = uncertainVersion === null && healthyGroup && group?.status === "compared" && shadowState === "not-started";
  const canReject = uncertainVersion === null && healthyGroup && group !== null && ["draft", "compared", "shadowing"].includes(group.status);
  const minimumChange = group?.proposals.find((proposal) => proposal.variant === "minimum_change");

  return (
    <section className="page-stack proposal-page" aria-label="三方案比较页面" data-state={groupState}>
      <header className="page-heading">
        <div>
          <p className="eyebrow">同一基线 · 三种方案</p>
          <h1>三方案比较</h1>
          <p>固定顺序展示保持现状、最小调整与策略目标；未知值不参与优劣排序。</p>
        </div>
        <div className="page-actions">
          <span className="state-chip" data-state={groupState}>方案：{dataStateLabels[groupState]}</span>
          <span className="state-chip" data-state={shadowState === "not-started" ? "empty" : shadowState}>
            Shadow：{shadowStateLabel(shadowState)}
          </span>
          <button className="button button--quiet" type="button" disabled={pending || groupState === "loading"} onClick={onRefresh}>
            <RefreshCw aria-hidden="true" size={17} />重新加载方案
          </button>
        </div>
      </header>
      <DecisionPath current="diagnose" />
      {uncertainVersion !== null ? (
        <p role="status" className="inline-notice">
          方案组版本 {uncertainVersion} 的操作结果待核对。请通过“重新加载方案”查询原记录，避免重复提交。
        </p>
      ) : null}

      {!hasGroup ? (
        <DataState
          state={groupState}
          title={groupState === "empty" ? "方案组不存在" : "方案组暂时不可用"}
          detail="不会从 URL 或浏览器状态构造方案。"
        />
      ) : (
        <>
          <ProposalComparison
            group={group}
            startShadowEnabled={canStartShadow}
            rejectEnabled={canReject}
            onStartShadow={onStartShadow}
            onReject={onReject}
          />
          {healthyGroup && minimumChange && minimumChange.positions.length <= 30 ? (
            <nav className="proposal-context-links" aria-label="方案上下文动作">
              <a className="button button--quiet" href={`/what-if?proposal_group_id=${group.proposal_group_id}&proposal_id=${minimumChange.proposal_id}`}>
                试算最小调整权重
              </a>
            </nav>
          ) : null}
          {healthyGroup && minimumChange && minimumChange.positions.length > 30 ? (
            <p className="inline-notice">方案可继续只读比较；情景试算最多支持 30 个标的。</p>
          ) : null}
          <ShadowPanel state={shadowState} shadow={shadow} requestId={shadowRequestId} />
        </>
      )}
    </section>
  );
}

function ShadowPanel({ state, shadow, requestId }: { state: ShadowLoadState; shadow: Shadow | null; requestId: string | null }): React.ReactElement {
  if (state === "not-started") {
    return (
      <section className="shadow-state-empty" aria-labelledby="shadow-not-started-title">
        <h2 id="shadow-not-started-title">尚未启动影子验证</h2>
        <p>满足资格并经人工确认后，可启动纯观察的 63 会话前向比较；不会创建订单。</p>
      </section>
    );
  }
  if (shadow && (state === "ready" || state === "partial" || state === "stale")) {
    return (
      <>
        {state === "ready" ? null : (
          <p className="shadow-state-notice" role="status">
            保留最近一次已验证曲线；当前刷新{state === "partial" ? "只返回部分事实" : "失败或数据已滞后"}，不可据此启动新的生命周期操作。
          </p>
        )}
        <ShadowPerformance shadow={shadow} />
      </>
    );
  }
  const dataState = state === "loading" ? "loading" : state === "partial" ? "partial" : "error";
  return (
    <DataState
      state={dataState}
      title={state === "loading" ? "正在读取影子绩效" : "影子绩效暂时不可用"}
      detail={`${state === "partial" ? "后端未返回可验证的完整曲线。" : "未使用浏览器缓存构造曲线。"}${requestId ? ` 请求 ID：${requestId}` : ""}`}
      announce={false}
    />
  );
}

function shadowStateLabel(state: ShadowLoadState): string {
  if (state === "not-started") return "尚未启动";
  return dataStateLabels[state];
}

function readPendingVersion(key: string): number | null {
  try {
    const value = sessionStorage.getItem(key);
    return value !== null && Number.isSafeInteger(Number(value)) ? Number(value) : null;
  } catch { return null; }
}

function clearPendingVersion(key: string, version: number): void {
  try {
    if (readPendingVersion(key) === version) sessionStorage.removeItem(key);
  } catch { /* Readback still checks the persisted group version. */ }
}

function newIdempotencyKey(action: string): string {
  return `proposal-${action}-${globalThis.crypto?.randomUUID?.() ?? Date.now().toString(36)}`;
}

async function safeErrorCode(response: Response): Promise<string> {
  try {
    return ((await response.json()) as { error?: { code?: string } }).error?.code ?? "REQUEST_FAILED";
  } catch {
    return "REQUEST_FAILED";
  }
}

async function safeRequestId(response: Response): Promise<string | null> {
  try {
    return ((await response.json()) as { error?: { request_id?: string } }).error?.request_id ?? null;
  } catch {
    return null;
  }
}
