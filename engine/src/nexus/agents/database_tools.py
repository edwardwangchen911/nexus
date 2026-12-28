"""Strict database-backed tools bound to one frozen Agent research run."""

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, localcontext
from typing import cast
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from nexus.agents.execution_authority import MAX_FROZEN_EVIDENCE, load_frozen_evidence
from nexus.agents.paper_context import (
    SNAPSHOT_SCHEMA,
    SNAPSHOT_SOURCE,
    AgentPaperResearchContext,
    frozen_price_review_basis,
    read_agent_paper_research_context,
)
from nexus.agents.paper_context import SOURCE as PAPER_CONTEXT_SOURCE
from nexus.agents.portfolio_context import (
    ContextDiagnostic,
    PortfolioResearchContext,
    read_portfolio_context,
)
from nexus.agents.price_features import compute_price_features, raw_close_history
from nexus.agents.proposal_context import assess_frozen_comparison
from nexus.agents.tools import ReadOnlyTools, ToolExecutor, ToolInputError
from nexus.market.price_bar_authority import (
    HASH_VERSION,
    HASH_VERSION_V2,
    POLICY_VERSION,
    POLICY_VERSION_V2,
    SOURCE_POLICY_ID,
    SOURCE_POLICY_V2_ID,
    prepare_price_bar_set,
)
from nexus.monitoring.contracts import PRICE_REVIEW_BASIS
from nexus.monitoring.disclosure_context import DISCLOSURE_REVIEW_TARGET, DisclosureReviewTarget
from nexus.persistence.models.agents import (
    AgentDataSnapshotEvidenceRecord,
    AgentResearchRunRecord,
)
from nexus.persistence.models.data import (
    DataArtifact,
    DataSnapshot,
    MacroObservation,
    PriceBarRecord,
    PriceBarSetAuthority,
    PriceSeriesManifest,
)
from nexus.persistence.models.data import (
    SourcePolicy as SourcePolicyRecord,
)
from nexus.persistence.models.research import Filing, FinancialFactRecord, ResearchEvidenceRef
from nexus.quality.source_policy import (
    SOURCE_POLICY_KEY,
    SOURCE_POLICY_PAYLOAD,
    SOURCE_POLICY_V2_PAYLOAD,
    SOURCE_POLICY_V2_VERSION,
    SOURCE_POLICY_VERSION,
)
from nexus.research.alpaca_actions import action_status
from nexus.research.alpaca_actions_storage import action_tool_payload, read_action_observations
from nexus.research.current_identity_storage import CAPACITY_REASON, read_identity_bindings
from nexus.research.current_identity_storage import SOURCE as RESEARCH_IDENTITY_SOURCE
from nexus.research.current_price_trends_storage import read_current_price_trends
from nexus.research.fmp_profile_storage import read_company_profiles
from nexus.research.fosun_security_classification import SOURCE as FOSUN_CLASSIFICATION_SOURCE
from nexus.research.fosun_security_classification_storage import (
    read_security_classifications,
)
from nexus.research.fred_observations import SCHEMA as FRED_SCHEMA
from nexus.research.fred_storage import FredResearchObservation, read_fred_observations
from nexus.research.news_evidence import news_tool_payload, read_news_evidence
from nexus.research.sec_disclosures import read_disclosures
from nexus.research.ssga_distributions import read_distributions
from nexus.research.ssga_fund_observations import read_fund_observations
from nexus.research.ssga_nav_storage import nav_tool_payload, read_nav_histories


def _cash_flow_comparison(
    records: tuple[FinancialFactRecord, ...],
    *,
    amendment_ids: tuple[UUID, ...] = (),
    comparative: bool = False,
) -> dict[str, object] | None:
    """Keep arithmetic separate from the amendment review of reported facts."""
    if amendment_ids and not comparative:
        return None  # Reproduce the original frozen input.
    latest = max((r.period_end for r in records), default=None)
    rows = [r for r in records if r.period_end == latest]
    cash = [r for r in rows if r.canonical_fact == "operating_cash_flow"]
    if len(cash) != 1:
        return None
    flow = cash[0]
    income = [
        r for r in rows if r.canonical_fact == "net_income" and r.period_start == flow.period_start
    ]
    if len(income) != 1 or flow.period_start is None:
        return None
    profit = income[0]
    if (
        flow.filing_id != profit.filing_id
        or flow.evidence_ref_id != profit.evidence_ref_id
        or flow.revision != profit.revision
        or flow.unit != "USD"
        or profit.unit != "USD"
    ):
        return None
    with localcontext() as ctx:
        ctx.prec = 50
        gap = flow.value - profit.value
    comparison: dict[str, object] = {
        "evidence_ref_id": str(flow.evidence_ref_id),
        "period_start": flow.period_start.isoformat(),
        "period_end": flow.period_end.isoformat(),
        "operating_cash_flow_minus_net_income_usd": format(gap, "f"),
        "basis": "Same filing, as disclosed. Difference only, not a reconciliation or cause.",
    }
    if amendment_ids:
        comparison.update(
            amendment_review_status="unverified",
            amendment_evidence_ref_ids=[str(ref) for ref in amendment_ids],
            accounting_limitations=(
                "As disclosed only, for all periods and changes. Amendment effects on cash flows "
                "remain unverified. EPS review does not cover these amounts. Arithmetic cannot "
                "establish the cause or persistence of changes."
            ),
        )
    return comparison


def _review_cash_flow(
    details: dict[str, object],
    rows: tuple[FinancialFactRecord, ...],
    amendment_ids: tuple[UUID, ...],
    reviews: dict[UUID, dict[str, object]],
) -> None:
    """Only cover the actual source amounts, including each comparative-period input."""
    from nexus.research.accounting_adoption import fact_review_fields

    refs: set[str] = set()
    statuses: set[str] = set()
    periods = [details]
    prior = details.get("prior_year")
    if isinstance(prior, dict):
        periods.append(prior)
    for period in periods:
        adjustments = period.get("adjustments")
        if not isinstance(adjustments, dict):
            return
        amounts = {tag: item["reported_usd"] for tag, item in adjustments.items()}
        amounts["NetIncomeLoss"] = period["net_income_usd"]
        amounts["NetCashProvidedByUsedInOperatingActivities"] = period["operating_cash_flow_usd"]
        for tag, value in amounts.items():
            exact = [
                r
                for r in rows
                if r.raw_taxonomy == "us-gaap"
                and r.raw_tag == tag
                and str(r.evidence_ref_id) == details["evidence_ref_id"]
                and r.period_start
                and r.period_start.isoformat() == period["period_start"]
                and r.period_end.isoformat() == period["period_end"]
                and r.unit == "USD"
            ]
            if len(exact) != 1 or exact[0].value != Decimal(str(value)):
                statuses.add("unverified")
                continue
            fields = fact_review_fields(exact[0].id, amendment_ids, reviews)
            statuses.add(str(fields["amendment_review_status"]))
            refs.update(cast(list[str], fields["accounting_review_evidence_ref_ids"]))
    if "conflict" in statuses:
        details["amendment_review_status"] = "conflict"
    elif statuses == {"as_disclosed_not_replaced"} and refs:
        details.update(
            amendment_review_status="as_disclosed_not_replaced",
            accounting_review_evidence_ref_ids=sorted(refs),
            accounting_limitations=(
                "Reviewed amendments did not replace the exact disclosed net income, operating "
                "cash flows or listed adjustments in the periods shown. Changes are arithmetic "
                "only. No audit assurance, timing clearance or exclusion of economic effects."
            ),
        )


async def database_read_only_tools(
    session: AsyncSession,
    run: AgentResearchRunRecord,
    *,
    allow_fixture_evidence: bool,
    allow_fixture_price_evidence: bool = False,
) -> ReadOnlyTools:
    """Build all fixed executors from immutable run authority, never caller authority."""
    tools, _ = await database_tools_with_evidence(
        session,
        run,
        allow_fixture_evidence=allow_fixture_evidence,
        allow_fixture_price_evidence=allow_fixture_price_evidence,
    )
    return tools


async def database_tools_with_evidence(
    session: AsyncSession,
    run: AgentResearchRunRecord,
    *,
    allow_fixture_evidence: bool,
    allow_fixture_price_evidence: bool = False,
) -> tuple[ReadOnlyTools, tuple[ResearchEvidenceRef, ...]]:
    """Return the exact evidence checked for this set of bound tools."""
    frozen_evidence = _frozen_evidence_authority(run, allow_fixture_evidence=allow_fixture_evidence)
    if frozen_evidence is None:
        raise ToolInputError("frozen evidence authority is unavailable")
    evidence = await load_frozen_evidence(
        session, run, allow_fixture_evidence=allow_fixture_evidence
    )
    bound = _BoundDatabaseExecutors(
        session,
        run,
        frozen_evidence,
        evidence,
        allow_fixture_price_evidence=allow_fixture_price_evidence,
        portfolio_context=await read_portfolio_context(
            session,
            run.data_snapshot_id,
            run.instrument_id,
            run.decision_time,
        ),
    )
    amendment_bound = bool(
        await session.scalar(
            select(Filing.id)
            .where(
                Filing.instrument_id == run.instrument_id,
                Filing.evidence_ref_id.in_(tuple(ref.id for ref in evidence)),
                Filing.form == "8-K/A",
                Filing.accepted_at <= run.decision_time,
                Filing.created_at <= run.decision_time,
            )
            .limit(1)
        )
    )
    return ReadOnlyTools(executors=bound.executors, allow_sec_amendments=amendment_bound), evidence


@dataclass(frozen=True)
class _FrozenEvidenceAuthority:
    id: UUID
    source: str
    provider_object_id: str
    revision: str
    available_at: datetime
    location: str
    content_hash: str


def _context_payload(context: PortfolioResearchContext, *, exclude: set[str]) -> dict[str, object]:
    payload = context.model_dump(mode="json", exclude=exclude)
    comparison = payload.get("proposal_comparison")
    if isinstance(comparison, dict) and context.proposal_comparison is not None:
        comparison["economic_comparison"] = assess_frozen_comparison(context.proposal_comparison)
    return payload


def _paper_monitor_model_view(context: AgentPaperResearchContext) -> dict[str, object]:
    value = context.model_dump(mode="json")
    if context.pending_monitoring_v2 is not None:
        from nexus.monitoring.daily_v2_view import daily_context_model_view

        value["pending_monitoring_v2"] = daily_context_model_view(
            value["pending_monitoring_v2"],
            frozen_context_hash=context.pending_monitoring_v2.content_hash,
        )
    return value


class _BoundDatabaseExecutors:
    def __init__(
        self,
        session: AsyncSession,
        run: AgentResearchRunRecord,
        frozen_evidence: tuple[_FrozenEvidenceAuthority, ...],
        evidence: tuple[ResearchEvidenceRef, ...],
        *,
        allow_fixture_price_evidence: bool,
        portfolio_context: PortfolioResearchContext | None,
    ) -> None:
        self._session = session
        self._run_id = run.id
        self._instrument_id = run.instrument_id
        self._snapshot_id = run.data_snapshot_id
        self._decision_time = run.decision_time
        self._evidence_hash = run.evidence_hash
        self._frozen_evidence = frozen_evidence
        self._current_evidence_valid = bool(evidence)
        self._evidence_ids = tuple(record.id for record in evidence)
        self._evidence = evidence
        self._allow_fixture_price_evidence = allow_fixture_price_evidence
        self._portfolio_context = portfolio_context

    @property
    def executors(self) -> Mapping[str, ToolExecutor]:
        return {
            "get_security_snapshot": self.security_snapshot,
            "get_financial_facts": self.financial_facts,
            "search_filing_evidence": self.filing_evidence,
            "get_price_features": self.price_features,
            "get_macro_snapshot": self.macro_snapshot,
            "get_portfolio_exposure": self.portfolio_exposure,
            "get_portfolio_diagnostics": self.portfolio_diagnostics,
            "get_proposal_comparison": self.proposal_comparison,
        }

    async def security_snapshot(self, payload: Mapping[str, object]) -> Mapping[str, object]:
        await self._require_snapshot_scope(payload)
        if not await self._current_evidence_authority_valid():
            return self._invalid_frozen_evidence_authority("get_security_snapshot")
        distributions = await read_distributions(
            self._session,
            instrument_id=self._instrument_id,
            as_of=self._decision_time,
            evidence_ids=self._evidence_ids,
        )
        observations = await read_fund_observations(
            self._session,
            instrument_id=self._instrument_id,
            as_of=self._decision_time,
            evidence_ids=self._evidence_ids,
        )
        nav = await read_nav_histories(
            self._session,
            instrument_id=self._instrument_id,
            as_of=self._decision_time,
            evidence_ids=self._evidence_ids,
        )
        actions = await read_action_observations(
            self._session,
            instrument_id=self._instrument_id,
            as_of=self._decision_time,
            evidence_ids=self._evidence_ids,
        )
        profiles = await read_company_profiles(
            self._session,
            instrument_id=self._instrument_id,
            as_of=self._decision_time,
            evidence_ids=self._evidence_ids,
        )
        classifications = await read_security_classifications(
            self._session,
            instrument_id=self._instrument_id,
            as_of=self._decision_time,
            evidence_ids=self._evidence_ids,
        )
        frozen_classification_ids = {
            record.id for record in self._evidence if record.source == FOSUN_CLASSIFICATION_SOURCE
        }
        if frozen_classification_ids != classifications.keys():
            return self._invalid_frozen_evidence_authority("get_security_snapshot")
        identities = await read_identity_bindings(
            self._session,
            instrument_id=self._instrument_id,
            as_of=self._decision_time,
            evidence_ids=self._evidence_ids,
        )
        if {
            ref.id for ref in self._evidence if ref.source == RESEARCH_IDENTITY_SOURCE
        } != identities.keys():
            return self._invalid_frozen_evidence_authority("get_security_snapshot")
        observation_bindings = {}
        observation_ids = tuple(
            ref.id for ref in self._evidence if ref.source == "research_observation_identity"
        )
        if observation_ids:
            from nexus.research.observation_identity_storage import (
                read_observation_identity_bindings,
            )

            observation_bindings = await read_observation_identity_bindings(
                self._session,
                instrument_id=self._instrument_id,
                as_of=self._decision_time,
                evidence_ids=observation_ids,
            )
            if len(observation_ids) != 1 or set(observation_ids) != observation_bindings.keys():
                return self._invalid_frozen_evidence_authority("get_security_snapshot")
        news = await read_news_evidence(
            self._session,
            instrument_id=self._instrument_id,
            as_of=self._decision_time,
            evidence_ids=self._evidence_ids,
        )
        paper_context = await read_agent_paper_research_context(
            self._session,
            snapshot_id=self._snapshot_id,
            instrument_id=self._instrument_id,
            as_of=self._decision_time,
        )
        paper_context_value = paper_context[0] if paper_context is not None else None
        paper_context_id = paper_context[1].id if paper_context is not None else None
        snapshot = await self._session.get(DataSnapshot, self._snapshot_id)
        monitor_refs = tuple(
            ref
            for ref in self._evidence
            if ref.source in {"nexus_price_monitor_increment", "nexus_monitor_increment_v2"}
        )
        monitor_context = None
        if monitor_refs or (
            snapshot is not None
            and snapshot.payload.get("purpose")
            in {"price_monitor_increment_v1", "monitor_increment_v2"}
        ):
            from nexus.monitoring.context import read_monitor_context

            monitor_context = await read_monitor_context(
                self._session,
                snapshot_id=self._snapshot_id,
                instrument_id=self._instrument_id,
                as_of=self._decision_time,
            )
            if (
                monitor_context is None
                or len(monitor_refs) != 1
                or monitor_refs[0].id != monitor_context[1].id
                or paper_context is not None
            ):
                return self._invalid_frozen_evidence_authority("get_security_snapshot")
        from nexus.monitoring.independent_storage import archived_release, read_independent_context

        independent = (
            await read_independent_context(
                self._session,
                snapshot_id=self._snapshot_id,
                instrument_id=self._instrument_id,
                as_of=self._decision_time,
            )
            if any(r.source == "nexus_independent_monitor_research" for r in self._evidence)
            else None
        )
        if (
            any(r.source == "nexus_independent_monitor_research" for r in self._evidence)
            and independent is None
        ):
            return self._invalid_frozen_evidence_authority("get_security_snapshot")
        filing = None
        if independent and independent[0].archived_filing:
            verified = await archived_release(self._session, independent[0].disclosure_monitoring)
            if (
                verified is None
                or (verified.snapshot_id, verified.canonical_hash) != independent[0].archived_filing
            ):
                return self._invalid_frozen_evidence_authority("get_security_snapshot")
            filing = verified.archive.model_dump(
                mode="json",
                include={
                    "issuer_cik",
                    "entry",
                    "documents",
                    "accounting_revision_status",
                    "amendment_relation_status",
                },
            )
        result = self._result(
            "get_security_snapshot",
            [
                {
                    "evidence_ref_id": str(record.id),
                    "source": record.source,
                    "provider_object_id": record.provider_object_id,
                    "revision": record.revision,
                    "available_at": _timestamp(record.available_at),
                    "content_hash": record.content_hash,
                    **(
                        {"archived_filing": filing}
                        if filing and independent and record.id == independent[1].id
                        else {}
                    ),
                    **(
                        {"issuer_distribution": distributions[record.id].model_dump(mode="json")}
                        if record.id in distributions
                        else {}
                    ),
                    **(
                        {"issuer_fund_observation": observations[record.id].model_dump(mode="json")}
                        if record.id in observations
                        else {}
                    ),
                    **(
                        {"issuer_nav_history": nav_tool_payload(nav[record.id])}
                        if record.id in nav
                        else {}
                    ),
                    **(
                        {"corporate_action_observation": action_tool_payload(actions[record.id])}
                        if record.id in actions
                        else {}
                    ),
                    **(
                        {"company_profile": profiles[record.id].model_dump(mode="json")}
                        if record.id in profiles
                        else {}
                    ),
                    **(
                        {
                            "research_observation_identity_binding": observation_bindings[
                                record.id
                            ].model_dump(mode="json")
                        }
                        if record.id in observation_bindings
                        else {}
                    ),
                    **(
                        {"research_identity_binding": identities[record.id].model_dump(mode="json")}
                        if record.id in identities
                        else {}
                    ),
                    **(
                        {
                            "provider_security_classification": classifications[
                                record.id
                            ].tool_payload()
                        }
                        if record.id in classifications
                        else {}
                    ),
                    **(
                        {"news_observation": news_tool_payload(news[record.id])}
                        if record.id in news
                        else {}
                    ),
                    **(
                        {"agent_paper_context": _paper_monitor_model_view(paper_context_value)}
                        if record.source == PAPER_CONTEXT_SOURCE
                        and record.id == paper_context_id
                        and paper_context_value is not None
                        else {}
                    ),
                    **(
                        {"monitor_context": monitor_context[0].model_dump(mode="json")}
                        if monitor_context is not None and record.id == monitor_context[1].id
                        else {}
                    ),
                }
                for record in self._evidence
            ],
        )
        if snapshot is not None and snapshot.payload.get("disclosure_context_citation") is True:
            result = {**result, "disclosure_context_citation": True}
        if snapshot is not None and snapshot.payload.get("raw_close_window_sessions") == 20:
            result = {**result, "raw_close_window_sessions": 20}
            if "corporate_action_window" in snapshot.payload:
                action = next(iter(actions.values()), None)
                result = {
                    **result,
                    "corporate_action_window": {
                        "requested_process_dates": snapshot.payload["corporate_action_window"],
                        "status": action_status(action, self._decision_time),
                        "source_completeness": "unknown",
                        "bound_events": len(action.events) if action else None,
                        "unbound_events": action.unbound_event_count if action else None,
                    },
                }
        if (
            snapshot is not None
            and paper_context is not None
            and paper_context_id in self._evidence_ids
            and (snapshot.source, snapshot.schema_version) == (SNAPSHOT_SOURCE, SNAPSHOT_SCHEMA)
        ):
            basis = frozen_price_review_basis(
                paper_context[0],
                paper_context[1].content_hash,
                snapshot.payload.get(PRICE_REVIEW_BASIS),
            )
            if basis is not None:
                result = {**result, PRICE_REVIEW_BASIS: basis}
        if (
            snapshot is not None
            and paper_context_value is not None
            and paper_context_id in self._evidence_ids
            and paper_context_value.disclosure_monitoring is not None
            and paper_context_value.disclosure_monitoring.ready
            and DISCLOSURE_REVIEW_TARGET in snapshot.payload
        ):
            try:
                target = DisclosureReviewTarget.model_validate(
                    snapshot.payload[DISCLOSURE_REVIEW_TARGET]
                )
            except ValidationError:
                pass
            else:
                if target.next_market_open_at > self._decision_time:
                    result = {
                        **result,
                        DISCLOSURE_REVIEW_TARGET: target.model_dump(mode="json", exclude_none=True),
                    }
        if monitor_context is not None:
            from nexus.monitoring.mixed_context import MixedMonitorContext, model_view

            result = {
                **result,
                "purpose": "monitor_increment_v2"
                if isinstance(monitor_context[0], MixedMonitorContext)
                else "price_monitor_increment_v1",
            }
            from nexus.monitoring.mixed_context import MixedMonitorContext

            if isinstance(monitor_context[0], MixedMonitorContext):
                items = result.get("items")
                if not isinstance(items, list):
                    return self._invalid_frozen_evidence_authority("get_security_snapshot")
                for item in items:
                    if (
                        isinstance(item, dict)
                        and item.get("source") == "nexus_monitor_increment_v2"
                    ):
                        item["monitor_context"] = model_view(monitor_context[0])
        if independent is not None:
            result = {
                **result,
                "purpose": "independent_monitor_research_v1",
                "portfolio_context_status": "not_applicable",
                "independent_monitor_context": independent[0].model_dump(mode="json"),
            }
        if snapshot is not None and snapshot.payload.get("purpose") == "research_only_v2":
            if not observation_bindings:
                return self._invalid_frozen_evidence_authority("get_security_snapshot")
            result = {
                **result,
                "purpose": "research_only_v2",
                "portfolio_context_status": "not_applicable",
            }
        diagnostic = {"status": "unknown", "reason": CAPACITY_REASON}
        if (
            not identities
            and snapshot is not None
            and snapshot.payload.get("research_identity_diagnostic") == diagnostic
        ):
            return {**result, "research_identity_diagnostic": diagnostic}
        return result

    async def financial_facts(self, payload: Mapping[str, object]) -> Mapping[str, object]:
        await self._require_snapshot_scope(payload)
        if not await self._current_evidence_authority_valid():
            return self._invalid_frozen_evidence_authority("get_financial_facts")
        amendment_ids = tuple(
            await self._session.scalars(
                select(Filing.evidence_ref_id).where(
                    Filing.instrument_id == self._instrument_id,
                    Filing.evidence_ref_id.in_(self._evidence_ids),
                    Filing.form == "8-K/A",
                    Filing.accepted_at <= self._decision_time,
                    Filing.created_at <= self._decision_time,
                )
            )
        )
        if amendment_ids:
            verified = await read_disclosures(
                self._session,
                instrument_id=self._instrument_id,
                evidence_ids=amendment_ids,
                as_of=self._decision_time,
            )
            if set(verified) != set(amendment_ids):
                return self._invalid_frozen_evidence_authority("get_financial_facts")
        fields = cast(tuple[str, ...], payload["fields"])
        # Rank within each requested field before applying the shared output cap.
        # Alphabetical truncation can hide all revenue while earlier fields fill it.
        ranked = (
            select(
                FinancialFactRecord,
                func.row_number()
                .over(
                    partition_by=FinancialFactRecord.canonical_fact,
                    order_by=(FinancialFactRecord.period_end.desc(), FinancialFactRecord.id),
                )
                .label("field_rank"),
            )
            .where(
                FinancialFactRecord.instrument_id == self._instrument_id,
                FinancialFactRecord.evidence_ref_id.in_(self._evidence_ids),
                FinancialFactRecord.accepted_at <= self._decision_time,
                FinancialFactRecord.created_at <= self._decision_time,
                FinancialFactRecord.canonical_fact.in_(fields),
            )
            .subquery()
        )
        fact = aliased(FinancialFactRecord, ranked)
        records = tuple(
            await self._session.scalars(
                select(fact).order_by(ranked.c.field_rank, fact.canonical_fact).limit(50)
            )
        )
        from nexus.research.accounting_adoption import (
            EPS_CONTRACT,
            USD_CONTRACT,
            fact_review_fields,
        )
        from nexus.research.accounting_adoption import SOURCE as REVIEW_SOURCE
        from nexus.research.accounting_adoption_storage import read_adoptions

        review_ids = tuple(ref.id for ref in self._evidence if ref.source == REVIEW_SOURCE)
        try:
            reviews = await read_adoptions(
                self._session,
                instrument_id=self._instrument_id,
                as_of=self._decision_time,
                evidence_ids=review_ids,
            )
        except ValueError:
            return self._invalid_frozen_evidence_authority("get_financial_facts")
        snapshot = await self._session.get(DataSnapshot, self._snapshot_id)
        detailed = snapshot is not None and snapshot.payload.get("raw_close_window_sessions") == 20
        scope = snapshot.payload.get("financial_fact_scope") if snapshot is not None else None
        comparative = scope == "comparative_periods"
        filing_period = comparative or scope == "filing_period"
        result = self._result(
            "get_financial_facts",
            [
                {
                    "evidence_ref_id": str(record.evidence_ref_id),
                    "fact": record.canonical_fact,
                    **(
                        {"form": record.form, "fiscal_period": record.fiscal_period}
                        if detailed and record.canonical_fact == "diluted_eps"
                        else {}
                    ),
                    "raw_taxonomy": record.raw_taxonomy,
                    "raw_tag": record.raw_tag,
                    "value": format(record.value, "f"),
                    "unit": record.unit,
                    "period_end": record.period_end.isoformat(),
                    "period_start": record.period_start.isoformat()
                    if record.period_start
                    else None,
                    "period_kind": record.period_kind,
                    "accepted_at": _timestamp(record.accepted_at),
                    "revision": record.revision,
                    **(
                        {
                            "amendment_review_status": "unverified",
                            "amendment_evidence_ref_ids": [str(ref) for ref in amendment_ids],
                            "accounting_limitations": (
                                "Amendments do not verify replacement accounting facts; "
                                "affected values require reconciliation."
                            ),
                        }
                        if amendment_ids
                        else {}
                    ),
                    **(
                        fact_review_fields(
                            record.id, amendment_ids, reviews, filing_period=filing_period
                        )
                        if reviews
                        else {}
                    ),
                }
                for record in records
            ],
        )

        if detailed and (
            details := _cash_flow_comparison(
                records, amendment_ids=amendment_ids, comparative=comparative
            )
        ):
            if filing_period:
                from nexus.research.sec_exhibit_storage import configured_exhibit_store
                from nexus.research.sec_fact_projection import cash_flow_adjustments

                ref = next(r for r in self._evidence if str(r.id) == details["evidence_ref_id"])
                pair = {
                    row.canonical_fact: row
                    for row in records
                    if row.evidence_ref_id == ref.id
                    and row.period_start is not None
                    and row.period_start.isoformat() == details["period_start"]
                    and row.period_end.isoformat() == details["period_end"]
                }
                if ref.source == "sec" and pair["operating_cash_flow"].form in {"10-K", "10-Q"}:
                    raw = await configured_exhibit_store(self._session).read_evidence(
                        f"evidence/sec/{ref.provider_object_id}/{ref.content_hash}.json",
                        uri=ref.location,
                    )
                    if bridge := cash_flow_adjustments(
                        raw,
                        ref,
                        pair["operating_cash_flow"],
                        pair["net_income"],
                        comparative_records=records if comparative else None,
                    ):
                        details.update(bridge)
                        amounts = {
                            k: v for k, v in reviews.items() if v["contract"] == USD_CONTRACT
                        }
                        if comparative and amendment_ids and amounts:
                            source = pair["operating_cash_flow"]
                            rows = tuple(
                                await self._session.scalars(
                                    select(FinancialFactRecord).where(
                                        FinancialFactRecord.instrument_id == self._instrument_id,
                                        FinancialFactRecord.filing_id == source.filing_id,
                                        FinancialFactRecord.evidence_ref_id == ref.id,
                                        FinancialFactRecord.revision == ref.revision,
                                        FinancialFactRecord.accepted_at <= self._decision_time,
                                        FinancialFactRecord.created_at <= self._decision_time,
                                    )
                                )
                            )
                            _review_cash_flow(details, rows, amendment_ids, amounts)
            result = {**result, "cash_flow_comparison": details}
        return (
            {**result, "accounting_review_contract": EPS_CONTRACT}
            if any(v["contract"] == EPS_CONTRACT for v in reviews.values())
            else result
        )

    async def filing_evidence(self, payload: Mapping[str, object]) -> Mapping[str, object]:
        await self._require_snapshot_scope(payload)
        if not await self._current_evidence_authority_valid():
            return self._invalid_frozen_evidence_authority("search_filing_evidence")
        forms = cast(tuple[str, ...], payload["forms"])
        filed_from = payload["filed_from"]
        filed_to = payload["filed_to"]
        records = tuple(
            await self._session.scalars(
                select(Filing)
                .where(
                    Filing.instrument_id == self._instrument_id,
                    Filing.evidence_ref_id.in_(self._evidence_ids),
                    Filing.accepted_at <= self._decision_time,
                    Filing.form.in_(forms),
                    Filing.filed_at
                    >= datetime.combine(
                        cast(date, filed_from),
                        datetime.min.time(),
                        tzinfo=self._decision_time.tzinfo,
                    ),
                    Filing.filed_at
                    < datetime.combine(
                        cast(date, filed_to),
                        datetime.max.time(),
                        tzinfo=self._decision_time.tzinfo,
                    ),
                )
                .order_by(Filing.accepted_at.desc(), Filing.id)
                .limit(20)
            )
        )
        disclosures = await read_disclosures(
            self._session,
            instrument_id=self._instrument_id,
            evidence_ids=tuple(record.evidence_ref_id for record in records),
            as_of=self._decision_time,
        )
        required_amendments = {
            record.evidence_ref_id for record in records if record.form == "8-K/A"
        }
        if not required_amendments.issubset(disclosures):
            return self._invalid_frozen_evidence_authority("search_filing_evidence")
        return self._result(
            "search_filing_evidence",
            [
                {
                    "evidence_ref_id": str(record.evidence_ref_id),
                    "accession_number": record.accession_number,
                    "form": record.form,
                    "filed_at": _timestamp(record.filed_at),
                    "accepted_at": _timestamp(record.accepted_at),
                    "revision": record.revision,
                    **(
                        {"disclosure": disclosures[record.evidence_ref_id].model_dump(mode="json")}
                        if record.evidence_ref_id in disclosures
                        else {}
                    ),
                }
                for record in records
            ],
        )

    async def price_features(self, payload: Mapping[str, object]) -> Mapping[str, object]:
        await self._require_snapshot_scope(payload)
        expected_price_evidence = tuple(
            record
            for record in self._frozen_evidence
            if record.provider_object_id.startswith("price-bar-set:")
            and record.location.startswith("db://price-bar-set/")
        )
        expected_trends = tuple(
            record for record in self._frozen_evidence if record.source == "alpaca_current_trends"
        )
        requested = cast(tuple[str, ...], payload["features"])
        # Split observations answer trend questions, never the existing raw market-price authority.
        if expected_trends and (
            not expected_price_evidence or any(name != "close" for name in requested)
        ):
            return await self._current_trend_features(
                requested, tuple(row.id for row in expected_trends)
            )
        if not expected_price_evidence:
            return self._result(
                "get_price_features",
                [],
                status="unavailable",
                reason="no_frozen_price_authority",
            )
        if len(expected_price_evidence) != 1:
            return self._invalid_price_authority()
        expected = expected_price_evidence[0]

        fosun_source = and_(
            PriceSeriesManifest.source == "fosun",
            PriceSeriesManifest.feed == "l1",
            PriceSeriesManifest.delivery_mode.in_(("real_time", "delayed")),
            PriceSeriesManifest.adjustment == "raw",
            PriceSeriesManifest.interval == "1Day",
            PriceSeriesManifest.provider_capability_id.is_not(None),
            PriceSeriesManifest.provider_status_id.is_not(None),
            PriceSeriesManifest.provider_status_version.is_not(None),
            PriceSeriesManifest.provider_contract_hash.is_not(None),
            PriceSeriesManifest.provider_authorized_at.is_not(None),
            PriceSeriesManifest.provider_authorized_at
            <= AgentDataSnapshotEvidenceRecord.selected_at,
        )
        fixture_source = and_(
            PriceSeriesManifest.source == "fixture",
            PriceSeriesManifest.feed != "",
            PriceSeriesManifest.delivery_mode == "fixture",
            PriceSeriesManifest.interval == "1Day",
        )
        historical_alpaca_source = and_(
            PriceSeriesManifest.source == "alpaca",
            PriceSeriesManifest.feed == "sip",
            PriceSeriesManifest.delivery_mode == "delayed",
            PriceSeriesManifest.interval == "1Day",
        )
        fosun_v2_protocol = and_(
            fosun_source,
            PriceBarSetAuthority.source_policy_id == SOURCE_POLICY_V2_ID,
            PriceBarSetAuthority.hash_version == HASH_VERSION_V2,
            PriceBarSetAuthority.policy_version == POLICY_VERSION_V2,
            SourcePolicyRecord.id == SOURCE_POLICY_V2_ID,
            SourcePolicyRecord.key == SOURCE_POLICY_KEY,
            SourcePolicyRecord.version == SOURCE_POLICY_V2_VERSION,
            SourcePolicyRecord.schema_version == "2",
            SourcePolicyRecord.payload == SOURCE_POLICY_V2_PAYLOAD,
        )
        fixture_v1_protocol = and_(
            fixture_source,
            PriceBarSetAuthority.source_policy_id == SOURCE_POLICY_ID,
            PriceBarSetAuthority.hash_version == HASH_VERSION,
            PriceBarSetAuthority.policy_version == POLICY_VERSION,
            SourcePolicyRecord.id == SOURCE_POLICY_ID,
            SourcePolicyRecord.key == SOURCE_POLICY_KEY,
            SourcePolicyRecord.version == SOURCE_POLICY_VERSION,
            SourcePolicyRecord.schema_version == "1",
            SourcePolicyRecord.payload == SOURCE_POLICY_PAYLOAD,
        )
        historical_alpaca_v1_protocol = and_(
            historical_alpaca_source,
            PriceBarSetAuthority.source_policy_id == SOURCE_POLICY_ID,
            PriceBarSetAuthority.hash_version == HASH_VERSION,
            PriceBarSetAuthority.policy_version == POLICY_VERSION,
            SourcePolicyRecord.id == SOURCE_POLICY_ID,
            SourcePolicyRecord.key == SOURCE_POLICY_KEY,
            SourcePolicyRecord.version == SOURCE_POLICY_VERSION,
            SourcePolicyRecord.schema_version == "1",
            SourcePolicyRecord.payload == SOURCE_POLICY_PAYLOAD,
        )
        price_protocol = or_(fosun_v2_protocol, historical_alpaca_v1_protocol)
        if self._allow_fixture_price_evidence:
            price_protocol = or_(price_protocol, fixture_v1_protocol)
        authority_rows = tuple(
            (
                await self._session.execute(
                    select(
                        PriceBarSetAuthority,
                        ResearchEvidenceRef,
                        PriceSeriesManifest,
                        AgentDataSnapshotEvidenceRecord,
                    )
                    .join(
                        ResearchEvidenceRef,
                        ResearchEvidenceRef.id == AgentDataSnapshotEvidenceRecord.evidence_ref_id,
                    )
                    .join(
                        PriceBarSetAuthority,
                        PriceBarSetAuthority.evidence_ref_id == ResearchEvidenceRef.id,
                    )
                    .join(
                        PriceSeriesManifest,
                        PriceSeriesManifest.id == PriceBarSetAuthority.price_series_manifest_id,
                    )
                    .join(
                        SourcePolicyRecord,
                        SourcePolicyRecord.id == PriceBarSetAuthority.source_policy_id,
                    )
                    .where(
                        AgentDataSnapshotEvidenceRecord.data_snapshot_id == self._snapshot_id,
                        AgentDataSnapshotEvidenceRecord.instrument_id == self._instrument_id,
                        AgentDataSnapshotEvidenceRecord.authority_kind == "price",
                        AgentDataSnapshotEvidenceRecord.evidence_ref_id == expected.id,
                        AgentDataSnapshotEvidenceRecord.selected_at.is_not(None),
                        AgentDataSnapshotEvidenceRecord.selected_at <= self._decision_time,
                        AgentDataSnapshotEvidenceRecord.source == expected.source,
                        AgentDataSnapshotEvidenceRecord.provider_object_id
                        == expected.provider_object_id,
                        AgentDataSnapshotEvidenceRecord.revision == expected.revision,
                        AgentDataSnapshotEvidenceRecord.available_at == expected.available_at,
                        AgentDataSnapshotEvidenceRecord.location == expected.location,
                        AgentDataSnapshotEvidenceRecord.content_hash == expected.content_hash,
                        AgentDataSnapshotEvidenceRecord.source == ResearchEvidenceRef.source,
                        AgentDataSnapshotEvidenceRecord.provider_object_id
                        == ResearchEvidenceRef.provider_object_id,
                        AgentDataSnapshotEvidenceRecord.revision == ResearchEvidenceRef.revision,
                        AgentDataSnapshotEvidenceRecord.available_at
                        == ResearchEvidenceRef.available_at,
                        AgentDataSnapshotEvidenceRecord.location == ResearchEvidenceRef.location,
                        AgentDataSnapshotEvidenceRecord.content_hash
                        == ResearchEvidenceRef.content_hash,
                        ResearchEvidenceRef.id == expected.id,
                        ResearchEvidenceRef.source == expected.source,
                        ResearchEvidenceRef.provider_object_id == expected.provider_object_id,
                        ResearchEvidenceRef.revision == expected.revision,
                        ResearchEvidenceRef.available_at == expected.available_at,
                        ResearchEvidenceRef.location == expected.location,
                        ResearchEvidenceRef.content_hash == expected.content_hash,
                        price_protocol,
                        PriceBarSetAuthority.source == ResearchEvidenceRef.source,
                        PriceBarSetAuthority.provider_object_id
                        == ResearchEvidenceRef.provider_object_id,
                        PriceBarSetAuthority.revision == ResearchEvidenceRef.revision,
                        PriceBarSetAuthority.revision == PriceBarSetAuthority.content_hash,
                        PriceBarSetAuthority.available_at == ResearchEvidenceRef.available_at,
                        PriceBarSetAuthority.content_hash == ResearchEvidenceRef.content_hash,
                        PriceBarSetAuthority.byte_length == ResearchEvidenceRef.byte_length,
                        SourcePolicyRecord.created_at
                        <= AgentDataSnapshotEvidenceRecord.selected_at,
                        PriceSeriesManifest.instrument == str(self._instrument_id),
                        PriceSeriesManifest.source == PriceBarSetAuthority.source,
                        PriceSeriesManifest.row_count == PriceBarSetAuthority.bar_count,
                        PriceBarSetAuthority.available_at
                        <= AgentDataSnapshotEvidenceRecord.selected_at,
                        ResearchEvidenceRef.available_at
                        <= AgentDataSnapshotEvidenceRecord.selected_at,
                        PriceSeriesManifest.end_at <= AgentDataSnapshotEvidenceRecord.selected_at,
                    )
                    .limit(2)
                    .execution_options(populate_existing=True)
                )
            ).all()
        )
        if len(authority_rows) != 1:
            return self._invalid_price_authority()
        authority, evidence, manifest, binding = authority_rows[0]
        if (
            self._price_evidence(authority, evidence, manifest, expected) is None
            or binding.selected_at is None
            or binding.source != evidence.source
            or binding.provider_object_id != evidence.provider_object_id
            or binding.revision != evidence.revision
            or binding.available_at != evidence.available_at
            or binding.location != evidence.location
            or binding.content_hash != evidence.content_hash
        ):
            return self._invalid_price_authority()

        requested_features = cast(tuple[str, ...], payload["features"])
        if manifest.adjustment == "raw" and any(
            feature != "close" for feature in requested_features
        ):
            return self._result(
                "get_price_features",
                [],
                status="unavailable",
                reason="adjusted_price_authority_unavailable",
            )

        flagged_bar = await self._session.scalar(
            select(PriceBarRecord.id)
            .where(
                PriceBarRecord.price_series_manifest_id == manifest.id,
                PriceBarRecord.quality_flags != [],
            )
            .limit(1)
        )
        if flagged_bar is not None:
            return self._result(
                "get_price_features",
                [],
                status="unavailable",
                reason="flagged_price_bars",
            )

        prepared = await prepare_price_bar_set(
            self._session,
            manifest.id,
            as_of=binding.selected_at,
        )
        if prepared is None or (
            prepared.content_hash,
            prepared.byte_length,
            prepared.bar_count,
            prepared.first_session,
            prepared.last_session,
            prepared.available_at,
        ) != (
            authority.content_hash,
            authority.byte_length,
            authority.bar_count,
            authority.first_session,
            authority.last_session,
            authority.available_at,
        ):
            return self._invalid_price_authority()

        descending_bars = tuple(
            await self._session.scalars(
                select(PriceBarRecord)
                .where(PriceBarRecord.price_series_manifest_id == manifest.id)
                .order_by(
                    PriceBarRecord.session.desc(),
                    PriceBarRecord.observed_at.desc(),
                )
                .limit(200)
            )
        )
        if not descending_bars:
            return self._invalid_price_authority()
        bars = tuple(reversed(descending_bars))
        features = compute_price_features(bars, requested_features)
        item: dict[str, object] = {
            "evidence_ref_id": str(evidence.id),
            "source": manifest.source,
            "feed": manifest.feed,
            "adjustment": manifest.adjustment,
            "as_of_session": max(bar.session for bar in bars).isoformat(),
            "features": features.values,
        }
        if manifest.source == "fosun" and manifest.adjustment == "raw":
            snapshot = await self._session.get(DataSnapshot, self._snapshot_id)
            if snapshot is not None and "instrument_currency" in snapshot.payload:
                if (
                    snapshot.payload.get("instrument_id") != str(self._instrument_id)
                    or snapshot.available_at > self._decision_time
                    or snapshot.observed_at > self._decision_time
                    or snapshot.payload["instrument_currency"] != "USD"
                    or snapshot.revision
                    != hashlib.sha256(
                        json.dumps(snapshot.payload, sort_keys=True).encode()
                    ).hexdigest()
                ):
                    return self._invalid_price_authority()
                item["currency"] = snapshot.payload["instrument_currency"]
                item["currency_source"] = "instruments.currency"
                if snapshot.payload.get("raw_close_window_sessions") == 20:
                    actions = await read_action_observations(
                        self._session,
                        instrument_id=self._instrument_id,
                        as_of=self._decision_time,
                        evidence_ids=self._evidence_ids,
                    )
                    current = "corporate_action_window" in snapshot.payload
                    doc = next(iter(actions.values()), None)
                    cash = bool(
                        current
                        and doc
                        and action_status(doc, self._decision_time) == "queried"
                        and not doc.unbound_event_count
                    )
                    item["raw_close_history"] = raw_close_history(
                        bars,
                        action_dates=(
                            event.ex_date
                            for observation in actions.values()
                            for event in observation.events
                            if not cash or event.category != "cash_dividends"
                        ),
                        cash_dates=(
                            event.ex_date
                            for observation in actions.values()
                            for event in observation.events
                            if cash and event.category == "cash_dividends"
                        ),
                        unbound=bool(current and doc and doc.unbound_event_count),
                        as_of=self._decision_time.date(),
                    )
        if features.missing:
            item["missing_features"] = list(features.missing)
        return self._result(
            "get_price_features",
            [item],
            status="ok" if not features.missing else "partial",
            reason=None if not features.missing else "insufficient_price_history",
        )

    async def _current_trend_features(
        self,
        requested: tuple[str, ...],
        evidence_ids: tuple[UUID, ...],
    ) -> Mapping[str, object]:
        documents = await read_current_price_trends(
            self._session,
            instrument_id=self._instrument_id,
            as_of=self._decision_time,
            evidence_ids=evidence_ids,
        )
        if len(evidence_ids) != 1 or set(documents) != set(evidence_ids):
            return self._result(
                "get_price_features",
                [],
                status="unavailable",
                reason="current_price_trends_invalid",
            )
        evidence_id = evidence_ids[0]
        document = documents[evidence_id]
        item = document.model_dump(mode="json", exclude={"originals", "calendar", "purpose_policy"})
        item["research_trend_eligible"] = True
        item["evidence_ref_id"] = str(evidence_id)
        item["revision"] = item["content_hash"] = document.content_hash
        item["as_of_session"] = item["last_observed_on"]
        item["features"] = {name: document.features[name] for name in requested}
        missing = [name for name in requested if document.features[name] is None]
        item["missing_features"] = missing
        return self._result(
            "get_price_features",
            [item],
            status="partial" if missing else "ok",
            reason="insufficient_price_history" if missing else None,
        )

    def _price_evidence(
        self,
        authority: PriceBarSetAuthority,
        evidence: ResearchEvidenceRef,
        manifest: PriceSeriesManifest,
        expected: _FrozenEvidenceAuthority,
    ) -> ResearchEvidenceRef | None:
        return (
            evidence
            if evidence.id == expected.id == authority.evidence_ref_id
            and evidence.source == expected.source == authority.source == manifest.source
            and evidence.provider_object_id
            == expected.provider_object_id
            == authority.provider_object_id
            == f"price-bar-set:{manifest.id}"
            and evidence.revision
            == expected.revision
            == authority.revision
            == authority.content_hash
            and evidence.available_at == expected.available_at == authority.available_at
            and evidence.location
            == expected.location
            == f"db://price-bar-set/{manifest.id}@sha256:{authority.content_hash}"
            and evidence.content_hash == expected.content_hash == authority.content_hash
            and evidence.byte_length == authority.byte_length
            else None
        )

    def _invalid_price_authority(self) -> Mapping[str, object]:
        return self._result(
            "get_price_features",
            [],
            status="unavailable",
            reason="invalid_price_bar_set_authority",
        )

    async def macro_snapshot(self, payload: Mapping[str, object]) -> Mapping[str, object]:
        await self._require_common_scope(payload)
        if payload["data_snapshot_id"] != self._snapshot_id:
            raise ToolInputError("tool request exceeds frozen snapshot authority")
        if not await self._current_evidence_authority_valid():
            return self._invalid_frozen_evidence_authority("get_macro_snapshot")
        observations = await read_fred_observations(
            self._session, as_of=self._decision_time, evidence_ids=self._evidence_ids
        )
        hashes = [record.content_hash for record in self._evidence]
        new_hashes = set(
            await self._session.scalars(
                select(DataSnapshot.revision)
                .where(
                    DataSnapshot.schema_version == FRED_SCHEMA, DataSnapshot.revision.in_(hashes)
                )
                .union(
                    select(DataArtifact.sha256).where(
                        DataArtifact.schema_version == FRED_SCHEMA, DataArtifact.sha256.in_(hashes)
                    )
                )
            )
        )
        new_format_ids = {
            record.id for record in self._evidence if record.content_hash in new_hashes
        }
        series = cast(tuple[str, ...], payload["series"])
        records = tuple(
            await self._session.scalars(
                select(MacroObservation)
                .where(
                    MacroObservation.available_at <= self._decision_time,
                    MacroObservation.observed_at <= self._decision_time,
                    MacroObservation.authority_version == "research_macro_v1",
                    MacroObservation.series.in_(series),
                    MacroObservation.evidence_ref_id.in_(self._evidence_ids),
                    MacroObservation.calendar_evidence_ref_id.in_(self._evidence_ids),
                )
                .order_by(MacroObservation.series, MacroObservation.observed_at.desc())
                .limit(50)
            )
        )
        items: list[dict[str, object]] = [
            {
                "series": record.series,
                "value": format(record.value, "f"),
                "unit": record.unit,
                "observed_at": _timestamp(record.observed_at),
                "available_at": _timestamp(record.available_at),
                "revision": record.revision,
                "evidence_ref_id": (
                    None if record.evidence_ref_id is None else str(record.evidence_ref_id)
                ),
                **(
                    {
                        "vintage": observations[record.evidence_ref_id].vintage.isoformat(),
                        "received_at": _timestamp(observations[record.evidence_ref_id].received_at),
                        "calendar_evidence_ref_id": str(record.calendar_evidence_ref_id),
                        "execution_locked": True,
                    }
                    if record.evidence_ref_id in observations
                    else {}
                ),
            }
            for record in records
            if _macro_record_valid(record, observations, new_format_ids)
        ]
        return self._result(
            "get_macro_snapshot",
            items,
            status="ok" if items else "unavailable",
            reason=None if items else "no_frozen_macro_authority",
        )

    async def portfolio_exposure(self, payload: Mapping[str, object]) -> Mapping[str, object]:
        await self._require_common_scope(payload)
        context = await self._require_portfolio_scope(payload)
        if context is None:
            return self._capability_unavailable("get_portfolio_exposure")
        return self._result(
            "get_portfolio_exposure",
            [
                _context_payload(
                    context,
                    exclude={
                        "diagnostics",
                        "diagnostic_input_hash",
                        "optimization_need",
                        "diagnostics_truncated",
                    },
                )
            ],
        )

    async def portfolio_diagnostics(self, payload: Mapping[str, object]) -> Mapping[str, object]:
        await self._require_common_scope(payload)
        context = await self._require_portfolio_scope(payload)
        if context is None or context.diagnostic_run_id is None:
            return self._capability_unavailable("get_portfolio_diagnostics")
        if payload["diagnostic_run_id"] != context.diagnostic_run_id:
            raise ToolInputError("tool request exceeds frozen diagnostic authority")
        item = _context_payload(
            context,
            exclude={
                "position_weight",
                "cash_weight",
                "valuation_reason",
            },
        )
        diagnostics, narrowed = _focused_diagnostics(
            context.diagnostics, instrument_id=self._instrument_id
        )
        item["diagnostics"] = [value.model_dump(mode="json") for value in diagnostics]
        item["diagnostics_truncated"] = context.diagnostics_truncated or narrowed
        return self._result(
            "get_portfolio_diagnostics",
            [item],
        )

    async def _require_portfolio_scope(
        self,
        payload: Mapping[str, object],
    ) -> PortfolioResearchContext | None:
        context = await read_portfolio_context(
            self._session,
            self._snapshot_id,
            self._instrument_id,
            self._decision_time,
        )
        if (
            context is None
            or not await self._current_evidence_authority_valid()
            or context.evidence_ref_id not in self._evidence_ids
        ):
            return None
        if payload["portfolio_snapshot_id"] != context.portfolio_snapshot_id or payload.get(
            "instrument_id"
        ) not in (None, self._instrument_id):
            raise ToolInputError("tool request exceeds frozen portfolio authority")
        return context

    async def proposal_comparison(self, payload: Mapping[str, object]) -> Mapping[str, object]:
        await self._require_common_scope(payload)
        context = await read_portfolio_context(
            self._session,
            self._snapshot_id,
            self._instrument_id,
            self._decision_time,
        )
        if (
            context is None
            or context.proposal_comparison is None
            or not await self._current_evidence_authority_valid()
            or context.evidence_ref_id not in self._evidence_ids
        ):
            return self._capability_unavailable("get_proposal_comparison")
        comparison = context.proposal_comparison
        if payload["proposal_group_id"] != comparison.proposal_group_id:
            raise ToolInputError("tool request exceeds frozen proposal authority")
        return self._result(
            "get_proposal_comparison",
            [
                {
                    **comparison.model_dump(mode="json"),
                    "economic_comparison": assess_frozen_comparison(comparison),
                    "evidence_ref_id": str(context.evidence_ref_id),
                    "content_hash": context.content_hash,
                }
            ],
        )

    async def _require_snapshot_scope(self, payload: Mapping[str, object]) -> None:
        await self._require_common_scope(payload)
        if (
            payload["instrument_id"] != self._instrument_id
            or payload["data_snapshot_id"] != self._snapshot_id
        ):
            raise ToolInputError("tool request exceeds frozen instrument snapshot authority")

    async def _require_common_scope(self, payload: Mapping[str, object]) -> None:
        if payload["as_of"] != self._decision_time:
            raise ToolInputError("tool request exceeds frozen decision-time authority")
        current_id = await self._session.scalar(
            select(AgentResearchRunRecord.id).where(
                AgentResearchRunRecord.id == self._run_id,
                AgentResearchRunRecord.instrument_id == self._instrument_id,
                AgentResearchRunRecord.data_snapshot_id == self._snapshot_id,
                AgentResearchRunRecord.decision_time == self._decision_time,
                AgentResearchRunRecord.evidence_hash == self._evidence_hash,
            )
        )
        if current_id is None:
            raise ToolInputError("frozen run authority is unavailable")

    def _capability_unavailable(self, tool: str) -> Mapping[str, object]:
        return self._result(
            tool,
            [],
            status="unavailable",
            reason="authority_not_frozen_for_research_run",
        )

    async def _current_evidence_authority_valid(self) -> bool:
        if not self._current_evidence_valid:
            return False
        rows = (
            await self._session.execute(
                select(
                    ResearchEvidenceRef.id,
                    ResearchEvidenceRef.source,
                    ResearchEvidenceRef.provider_object_id,
                    ResearchEvidenceRef.revision,
                    ResearchEvidenceRef.available_at,
                    ResearchEvidenceRef.location,
                    ResearchEvidenceRef.content_hash,
                ).where(
                    ResearchEvidenceRef.id.in_(tuple(record.id for record in self._frozen_evidence))
                )
            )
        ).all()
        current = {row.id: row for row in rows}
        self._current_evidence_valid = len(current) == len(self._frozen_evidence) and all(
            (row := current.get(expected.id)) is not None
            and row.source == expected.source
            and row.provider_object_id == expected.provider_object_id
            and row.revision == expected.revision
            and row.available_at == expected.available_at
            and row.location == expected.location
            and row.content_hash == expected.content_hash
            for expected in self._frozen_evidence
        )
        if not self._current_evidence_valid:
            self._evidence_ids = ()
            self._evidence = ()
        return self._current_evidence_valid

    def _invalid_frozen_evidence_authority(self, tool: str) -> Mapping[str, object]:
        return self._result(
            tool,
            [],
            status="unavailable",
            reason="invalid_frozen_evidence_authority",
        )

    def _result(
        self,
        tool: str,
        items: list[dict[str, object]],
        *,
        status: str = "ok",
        reason: str | None = None,
    ) -> Mapping[str, object]:
        context = self._portfolio_context
        scope = (
            {
                "portfolio_scope": {
                    "portfolio_snapshot_id": str(context.portfolio_snapshot_id),
                    "diagnostic_run_id": str(context.diagnostic_run_id)
                    if context.diagnostic_run_id
                    else None,
                }
            }
            if context and context.evidence_ref_id in self._evidence_ids
            else {}
        )
        return {
            **scope,
            "schema_version": "agent_read_only_tool_result_v1",
            "tool": tool,
            "instrument_id": str(self._instrument_id),
            "data_snapshot_id": str(self._snapshot_id),
            "as_of": _timestamp(self._decision_time),
            "evidence_hash": self._evidence_hash,
            "status": status,
            "reason": reason,
            "items": items,
        }


def _focused_diagnostics(
    diagnostics: tuple[ContextDiagnostic, ...], *, instrument_id: UUID
) -> tuple[tuple[ContextDiagnostic, ...], bool]:
    """Keep portfolio/category facts and only this security's per-instrument facts."""
    selected: list[ContextDiagnostic] = []
    for item in diagnostics:
        suffix = item.code.rsplit(":", 1)[-1]
        try:
            scoped_instrument = UUID(suffix)
        except ValueError:
            selected.append(item)
        else:
            if scoped_instrument == instrument_id:
                selected.append(item)
    return tuple(selected), len(selected) != len(diagnostics)


def _macro_record_valid(
    record: MacroObservation,
    observations: dict[UUID, FredResearchObservation],
    new_format_ids: set[UUID],
) -> bool:
    if not record.revision.startswith("local-") and record.evidence_ref_id not in new_format_ids:
        return True  # Existing FX/legacy protocol is unchanged.
    verified = observations.get(record.evidence_ref_id) if record.evidence_ref_id else None
    return verified is not None and verified.observation_id == record.id


def _timestamp(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def _frozen_evidence_authority(
    run: AgentResearchRunRecord,
    *,
    allow_fixture_evidence: bool,
) -> tuple[_FrozenEvidenceAuthority, ...] | None:
    manifest = run.evidence_manifest
    if (
        not isinstance(manifest, list)
        or not manifest
        or len(manifest) > MAX_FROZEN_EVIDENCE
        or hashlib.sha256(
            json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        != run.evidence_hash
    ):
        return None
    records: list[_FrozenEvidenceAuthority] = []
    required_fields = {
        "id",
        "source",
        "provider_object_id",
        "revision",
        "available_at",
        "location",
        "content_hash",
    }
    try:
        for item in manifest:
            if not isinstance(item, dict) or set(item) != required_fields:
                return None
            string_values = tuple(item[field] for field in required_fields - {"id"})
            if not all(isinstance(value, str) for value in string_values):
                return None
            available_at = datetime.fromisoformat(
                cast(str, item["available_at"]).replace("Z", "+00:00")
            )
            record = _FrozenEvidenceAuthority(
                id=UUID(cast(str, item["id"])),
                source=cast(str, item["source"]),
                provider_object_id=cast(str, item["provider_object_id"]),
                revision=cast(str, item["revision"]),
                available_at=available_at,
                location=cast(str, item["location"]),
                content_hash=cast(str, item["content_hash"]),
            )
            if (
                record.available_at.tzinfo is None
                or record.available_at > run.decision_time
                or (record.source == "fixture" and not allow_fixture_evidence)
                or len(record.content_hash) != 64
                or any(character not in "0123456789abcdef" for character in record.content_hash)
            ):
                return None
            records.append(record)
    except (TypeError, ValueError, AttributeError):
        return None
    if len({record.id for record in records}) != len(records):
        return None
    return tuple(records)
