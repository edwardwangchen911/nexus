"use client";

import { ArrowRight, ChevronDown } from "lucide-react";
import { useEffect, useState } from "react";
import type { components } from "../../lib/generated/schema";
import { Badge } from "../ui/badge";

type Binding = components["schemas"]["AgentPaperSecurityResearchResponse"];
type Choice = components["schemas"]["AgentPaperSynthesisChoiceResponse"];
type Gap = { missing: string[]; impact: string | null };
type Read = { gaps: Gap[] } | "unavailable";

async function readGaps(binding: Binding, signal: AbortSignal): Promise<Read> {
  const response = await fetch(`/api/v1/research-runs/${encodeURIComponent(binding.research_run_id)}`, { cache: "no-store", signal });
  if (!response.ok) return "unavailable";

  const { data } = await response.json() as { data?: components["schemas"]["ResearchRunResponse"] };
  const intent = data?.intent;
  if (data?.run_id !== binding.research_run_id || data.instrument_id !== binding.instrument_id
    || data.status !== binding.status || data.quality_status !== binding.quality_status
    || intent?.instrument_id !== binding.instrument_id || intent.stance !== binding.stance
    || intent.quality_status !== binding.quality_status) return "unavailable";

  const gaps = (intent.synthesis_assessment?.reviews ?? [])
    .filter((review) => review.resolved === false)
    .map((review) => ({
      missing: review.missing_evidence.filter((text) => text.trim()),
      impact: review.prevented_conclusion?.trim() || null,
    }))
    .filter((gap) => gap.missing.length > 0 || gap.impact !== null);
  return { gaps };
}

export function DeferredResearch({ binding, choice, symbol }: {
  binding?: Binding;
  choice: Choice;
  symbol: string;
}): React.ReactElement {
  const [read, setRead] = useState<Read | null>(null);
  useEffect(() => {
    if (!binding) return;
    const controller = new AbortController();
    const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(10_000)]);
    function publish(result: Read): void {
      if (!controller.signal.aborted) setRead(result);
    }
    void readGaps(binding, signal).then(publish, () => publish("unavailable"));
    return () => controller.abort();
  }, [binding]);

  const [primary, ...rest] = read && read !== "unavailable" ? read.gaps : [];
  const missing = primary?.missing.join("、") || (read === "unavailable" ? "原研究缺口暂不可核对"
    : binding && read === null ? "正在读取已保存的缺口" : "原记录未列出具体缺口");
  const impact = primary?.impact ?? (binding && read === null ? "读取中"
    : read === "unavailable" ? "待核对原研究" : "原记录未明确受影响的判断");

  return (
    <article className="deferred-research">
      <header><h3>{symbol}</h3><Badge variant="secondary">暂缓判断</Badge></header>
      <dl className="deferred-research__summary">
        <div><dt>缺少的证据</dt><dd>{missing}</dd></div>
        <div><dt>影响的判断</dt><dd>{impact}</dd></div>
        <div><dt>复核条件</dt><dd>{choice.invalidation}</dd></div>
      </dl>
      <div className="deferred-research__actions">
        <details className="decision-disclosure">
          <summary>{rest.length ? "查看研究依据和其余缺口" : "查看研究依据"}<ChevronDown aria-hidden="true" size={15} /></summary>
          <dl className="portfolio-evidence__facts">
            <div><dt>组合判断依据</dt><dd>{choice.thesis}</dd></div>
            <div><dt>反面证据</dt><dd>{choice.counter_thesis}</dd></div>
          </dl>
          {rest.length ? <ul className="deferred-research__gaps" aria-label="其余缺口">{rest.map((gap, index) => (
            <li key={index}>
              {gap.missing.length ? <strong>{gap.missing.join("、")}</strong> : null}
              <span>{gap.impact ?? "原记录未明确受影响的判断"}</span>
            </li>
          ))}</ul> : null}
        </details>
        {binding ? <a className="portfolio-report__link deferred-research__source" aria-label={`查看原研究 ${symbol}`} href={`/research/${encodeURIComponent(binding.instrument_id)}?run_id=${encodeURIComponent(binding.research_run_id)}`}>查看原研究<ArrowRight aria-hidden="true" size={15} /></a> : <small>同轮原研究待核对</small>}
      </div>
    </article>
  );
}
