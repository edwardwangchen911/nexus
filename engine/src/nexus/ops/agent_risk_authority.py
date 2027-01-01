"""Collect bounded Nasdaq instrument risk proofs without model or trading effects."""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import sys
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from typing import Any, Never
from uuid import UUID
from zoneinfo import ZoneInfo

import httpx
from pydantic import Field, SecretStr
from sqlalchemy import select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from nexus.ops.alpaca_actions_local import collect_actions
from nexus.ops.fosun_local import load_local_environment
from nexus.ops.local_recovery import write_private
from nexus.ops.preparation_diagnostics import exception_code
from nexus.persistence.models.backtest import (
    ExchangeCalendarAuthorityRecord,
    ExchangeCalendarSessionRecord,
)
from nexus.persistence.models.paper import (
    PAPER_DECISION_SOURCE_POLICY_ID,
    PAPER_SCHWAB_DECISION_SOURCE_POLICY_ID,
)
from nexus.providers.corporate_actions.alpaca_http import (
    CorporateActionsRequest,
    parse_corporate_actions_page,
)
from nexus.providers.http import (
    AllowedOrigin,
    FixedOriginHttpClient,
    HttpPolicyError,
    HttpRequestPolicy,
)
from nexus.providers.news import validate_symbol
from nexus.research.alpaca_actions_archive import ValidatedActionArchive, load_action_collection
from nexus.risk.authority import (
    canonical_query_authority_hash,
    require_schwab_execution_scope_capacity,
)
from nexus.risk.query_authority_producer import (
    RiskSourceProof,
    inspect_query_authority_scope,
    parse_nasdaq_halt_feed,
    parse_nasdaq_listing_directory,
    persist_query_authorities,
)
from nexus.settings import EngineSettings

_NASDAQ_ORIGIN = AllowedOrigin(scheme="https", host="www.nasdaqtrader.com")
_LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1"}


@dataclass(frozen=True)
class RiskCandidate:
    symbol: str
    instrument_id: UUID

    def __post_init__(self) -> None:
        validate_symbol(self.symbol)
        if not isinstance(self.instrument_id, UUID):
            raise ValueError("AGENT_RISK_CANDIDATE_INVALID")


@dataclass(frozen=True)
class _SharedNasdaqSources:
    listing: bytes
    listing_received: datetime
    halt: bytes
    halt_received: datetime
    transport: str
    listing_proof: RiskSourceProof
    halt_proof: RiskSourceProof


def _nasdaq_proxy(port: str | None) -> str | None:
    if port is None:
        return None
    if (
        not 1 <= len(port) <= 5
        or not port.isascii()
        or not port.isdecimal()
        or port.startswith("0")
        or int(port) > 65535
    ):
        raise ValueError("AGENT_RISK_NASDAQ_PROXY_INVALID")
    return f"http://127.0.0.1:{port}"


def _nasdaq_http(proxy: str | None) -> httpx.AsyncClient:
    return httpx.AsyncClient(follow_redirects=False, timeout=30, trust_env=False, proxy=proxy)


def _listing_proof(
    raw: bytes, *, symbol: str, decision_session: date, received: datetime
) -> RiskSourceProof:
    listing = parse_nasdaq_listing_directory(
        raw, symbol=symbol, decision_session=decision_session, fetched_at=received
    )
    return RiskSourceProof("delisting", listing.blocked, sha256(raw).hexdigest(), received)


def _halt_proof(raw: bytes, *, symbol: str, received: datetime) -> RiskSourceProof:
    halt = parse_nasdaq_halt_feed(raw, symbol=symbol, fetched_at=received)
    return RiskSourceProof("suspension", halt.blocked, sha256(raw).hexdigest(), halt.published_at)


def _record_batch_failure(output_dir: Path, stage: str, error: BaseException) -> None:
    http_error = error if isinstance(error, HttpPolicyError) else None
    receipt = {
        "schema": "nexus_risk_source_failure_v1",
        "observed_at": datetime.now(UTC).isoformat(),
        "stage": stage,
        "failure_code": exception_code(error),
        "http_status": http_error.http_status if http_error is not None else None,
        "timeout_phase": http_error.timeout_phase if http_error is not None else None,
    }
    try:
        write_private(output_dir / "risk-source-failure.json", _json_bytes(receipt))
    except OSError:
        # Failure to archive a diagnostic must not replace the original error.
        pass


async def collect_source_proofs_batch(
    *,
    candidates: tuple[RiskCandidate, ...],
    max_instruments: int = 5,
    decision_session: date,
    key_id: SecretStr,
    secret: SecretStr,
    output_dir: Path,
    cutoff_at: datetime | None,
    nasdaq_proxy_port: str | None = None,
) -> dict[UUID, tuple[RiskSourceProof, ...]]:
    """Collect shared Nasdaq bytes once and bounded actions for each exact candidate."""
    require_schwab_execution_scope_capacity(
        tuple(candidate.instrument_id for candidate in candidates),
        max_instruments=max_instruments,
    )
    if len({c.instrument_id for c in candidates}) != len(candidates) or len(
        {c.symbol for c in candidates}
    ) != len(candidates):
        raise ValueError("AGENT_RISK_CANDIDATE_INVALID")
    try:
        output_dir.mkdir(mode=0o700)
    except OSError as error:
        raise ValueError("AGENT_RISK_NEW_OUTPUT_REQUIRED") from error
    stage = "nasdaq_transport_config"
    try:
        proxy = _nasdaq_proxy(nasdaq_proxy_port)
        transport = "loopback_proxy" if proxy is not None else "direct"
        stage = "nasdaq_listing_fetch"
        async with _nasdaq_http(proxy) as http:
            client = FixedOriginHttpClient(
                provider_name="nasdaq_trader",
                origin=_NASDAQ_ORIGIN,
                policy=HttpRequestPolicy(max_attempts=1, max_response_bytes=8 * 1024 * 1024),
                client=http,
            )
            listing = await client.get_bytes(("dynamic", "SymDir", "nasdaqlisted.txt"), (), ())
            listing_received = datetime.now(UTC)
            stage = "nasdaq_listing_archive"
            write_private(output_dir / "nasdaqlisted.txt", listing)
            write_private(
                output_dir / "nasdaqlisted.receipt.json",
                _receipt(
                    source="nasdaq_trader",
                    path="/dynamic/SymDir/nasdaqlisted.txt",
                    raw=listing,
                    received_at=listing_received,
                    transport=transport,
                ),
            )
            if cutoff_at is not None and listing_received > cutoff_at:
                stage = "nasdaq_cutoff"
                raise ValueError("AGENT_RISK_COLLECTION_WINDOW_INVALID")
            stage = "nasdaq_listing_validate"
            listing_proofs = {
                candidate.instrument_id: _listing_proof(
                    listing,
                    symbol=candidate.symbol,
                    decision_session=decision_session,
                    received=listing_received,
                )
                for candidate in candidates
            }
            stage = "nasdaq_halt_fetch"
            halt = await client.get_bytes(("rss.aspx",), (("feed", "tradehalts"),), ())
            halt_received = datetime.now(UTC)
            stage = "nasdaq_halt_archive"
            write_private(output_dir / "tradehalts.xml", halt)
            write_private(
                output_dir / "tradehalts.receipt.json",
                _receipt(
                    source="nasdaq_trader",
                    path="/rss.aspx?feed=tradehalts",
                    raw=halt,
                    received_at=halt_received,
                    transport=transport,
                ),
            )
        stage = "nasdaq_cutoff"
        if cutoff_at is not None and halt_received > cutoff_at:
            raise ValueError("AGENT_RISK_COLLECTION_WINDOW_INVALID")
        stage = "nasdaq_halt_validate"
        halt_proofs = {
            candidate.instrument_id: _halt_proof(
                halt, symbol=candidate.symbol, received=halt_received
            )
            for candidate in candidates
        }
        result = {}
        stage = "instrument_risk_proofs"
        for candidate in sorted(candidates, key=lambda c: c.instrument_id.int):
            shared = _SharedNasdaqSources(
                listing,
                listing_received,
                halt,
                halt_received,
                transport,
                listing_proofs[candidate.instrument_id],
                halt_proofs[candidate.instrument_id],
            )
            result[candidate.instrument_id] = await collect_source_proofs(
                symbol=candidate.symbol,
                instrument_id=candidate.instrument_id,
                decision_session=decision_session,
                key_id=key_id,
                secret=secret,
                output_dir=output_dir / str(candidate.instrument_id),
                cutoff_at=cutoff_at,
                _shared_sources=shared,
            )
        return result
    except (Exception, KeyboardInterrupt) as error:
        _record_batch_failure(output_dir, stage, error)
        if isinstance(error, ValueError) and str(error) == "AGENT_RISK_COLLECTION_WINDOW_INVALID":
            raise
        raise ValueError("AGENT_RISK_SOURCE_COLLECTION_FAILED") from error


class AgentRiskSettings(EngineSettings):
    alpaca_key: SecretStr = Field(validation_alias="ALPACA_API_KEY_ID")
    alpaca_secret: SecretStr = Field(validation_alias="ALPACA_API_SECRET_KEY")


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> Never:
        raise ValueError("AGENT_RISK_ARGUMENT_INVALID")


def _utc_datetime(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None or parsed.utcoffset() != UTC.utcoffset(parsed):
            raise ValueError
        return parsed
    except (TypeError, ValueError) as error:
        raise argparse.ArgumentTypeError from error


def _json_bytes(value: object) -> bytes:
    return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()


def _receipt(*, source: str, path: str, raw: bytes, received_at: datetime, transport: str) -> bytes:
    return _json_bytes(
        {
            "schema": "nexus_agent_risk_source_receipt_v1",
            "source": source,
            "path": path,
            "sha256": sha256(raw).hexdigest(),
            "byte_length": len(raw),
            "received_at": received_at.isoformat(),
            "transport": transport,
        }
    )


# Additional event fields may change the meaning of a payment. Inspect the
# provider bytes from the validated archive, never a later fetch or a default.
_PAYMENT_FIELDS = frozenset(
    {
        "id",
        "symbol",
        "cusip",
        "special",
        "foreign",
        "rate",
        "currency",
        "process_date",
        "ex_date",
        "record_date",
        "payable_date",
        "declaration_date",
    }
)


def _ordinary_payment(archive: ValidatedActionArchive, session: date) -> bool:
    doc = archive.document
    if doc.total_event_count != 1 or len(doc.events) != 1 or doc.unbound_event_count:
        return False
    event = doc.events[0]
    if not (
        event.category == "cash_dividends"
        and event.symbol == doc.symbol
        and event.ex_date is not None
        and event.record_date is not None
        and event.ex_date <= event.record_date < session
        and (event.declaration_date is None or event.declaration_date <= event.ex_date)
        and event.process_date == event.payable_date == session
        and event.rate is not None
        and event.rate.is_finite()
        and event.rate > 0
        and event.currency in (None, "USD")
    ):
        return False
    page = doc.pages[event.page_number - 1]
    original = next(
        (o for o in archive.originals if o.name == f"page-{event.page_number:03}.json"), None
    )
    if original is None or sha256(original.content).hexdigest() != page.raw_content_hash:
        return False
    raw_events = parse_corporate_actions_page(original.content).events
    if len(raw_events) != 1 or raw_events[0].category != event.category:
        return False
    fields = raw_events[0].fields
    cusip = fields.get("cusip")
    return (
        fields.keys() <= _PAYMENT_FIELDS
        and fields.get("id") == event.provider_event_id
        and bool(event.provider_event_id.strip())
        and fields.get("symbol") == event.symbol
        and isinstance(cusip, str)
        and re.fullmatch(r"[0-9A-Z]{9}", cusip) is not None
        and fields.get("special") is False
        and fields.get("foreign") is False
    )


def _action_proof(
    archive: ValidatedActionArchive, *, symbol: str, instrument_id: UUID, session: date
) -> RiskSourceProof:
    doc = archive.document
    if (
        doc.symbol != symbol
        or doc.instrument_id != instrument_id
        or doc.query_start != session
        or doc.query_end != session
    ):
        raise ValueError("AGENT_RISK_ACTION_SCOPE_INVALID")
    paid_only = _ordinary_payment(archive, session)
    # The collection manifest only names its files. Bind the exception to the
    # rule version and the canonical document including raw and receipt hashes.
    watermark = (
        sha256(b"ordinary-us-cash-payment-v1\0" + doc.canonical_bytes()).hexdigest()
        if paid_only
        else doc.manifest_content_hash
    )
    return RiskSourceProof(
        "corporate_action", doc.total_event_count > 0 and not paid_only, watermark, doc.available_at
    )


async def collect_source_proofs(
    *,
    symbol: str,
    instrument_id: UUID,
    decision_session: date,
    key_id: SecretStr,
    secret: SecretStr,
    output_dir: Path,
    cutoff_at: datetime | None,
    nasdaq_proxy_port: str | None = None,
    _shared_sources: _SharedNasdaqSources | None = None,
) -> tuple[RiskSourceProof, ...]:
    """Archive exact provider bytes and reject receipts after an explicit cutoff."""
    try:
        output_dir.mkdir(mode=0o700)
        actions_dir = output_dir / "actions"
        actions_dir.mkdir(mode=0o700)
    except OSError as error:
        raise ValueError("AGENT_RISK_NEW_OUTPUT_REQUIRED") from error

    proofs: list[RiskSourceProof] = []
    try:
        proxy = _nasdaq_proxy(nasdaq_proxy_port)
        transport = "loopback_proxy" if proxy is not None else "direct"
        if _shared_sources is not None:
            transport = _shared_sources.transport
        result = await collect_actions(
            CorporateActionsRequest(symbol, decision_session, decision_session),
            key_id=key_id,
            secret=secret,
            output_dir=actions_dir,
            max_pages=10,
        )
        if (
            result.get("status") != "collected"
            or result.get("pagination_exhausted") is not True
            or result.get("source_completeness") != "unknown"
            or result.get("execution_locked") is not True
            or result.get("historical_backtest_eligible") is not False
        ):
            raise ValueError
        action_archive = load_action_collection(
            actions_dir,
            instrument_id=instrument_id,
            symbol=symbol,
            now=datetime.now(UTC),
        )
        if cutoff_at is not None and action_archive.document.available_at > cutoff_at:
            raise ValueError("AGENT_RISK_COLLECTION_WINDOW_INVALID")
        proofs.append(
            _action_proof(
                action_archive, symbol=symbol, instrument_id=instrument_id, session=decision_session
            )
        )

        async with _nasdaq_http(proxy) as http:
            client = FixedOriginHttpClient(
                provider_name="nasdaq_trader",
                origin=_NASDAQ_ORIGIN,
                policy=HttpRequestPolicy(max_attempts=1, max_response_bytes=8 * 1024 * 1024),
                client=http,
            )
            listing_raw = (
                _shared_sources.listing
                if _shared_sources is not None
                else await client.get_bytes(("dynamic", "SymDir", "nasdaqlisted.txt"), (), ())
            )
            listing_received = (
                _shared_sources.listing_received
                if _shared_sources is not None
                else datetime.now(UTC)
            )
            write_private(output_dir / "nasdaqlisted.txt", listing_raw)
            write_private(
                output_dir / "nasdaqlisted.receipt.json",
                _receipt(
                    source="nasdaq_trader",
                    path="/dynamic/SymDir/nasdaqlisted.txt",
                    raw=listing_raw,
                    received_at=listing_received,
                    transport=transport,
                ),
            )
            proofs.append(
                _shared_sources.listing_proof
                if _shared_sources is not None
                else _listing_proof(
                    listing_raw,
                    symbol=symbol,
                    decision_session=decision_session,
                    received=listing_received,
                )
            )

            halt_raw = (
                _shared_sources.halt
                if _shared_sources is not None
                else await client.get_bytes(("rss.aspx",), (("feed", "tradehalts"),), ())
            )
            halt_received = (
                _shared_sources.halt_received if _shared_sources is not None else datetime.now(UTC)
            )
            write_private(output_dir / "tradehalts.xml", halt_raw)
            write_private(
                output_dir / "tradehalts.receipt.json",
                _receipt(
                    source="nasdaq_trader",
                    path="/rss.aspx?feed=tradehalts",
                    raw=halt_raw,
                    received_at=halt_received,
                    transport=transport,
                ),
            )
            if cutoff_at is not None and halt_received > cutoff_at:
                raise ValueError("AGENT_RISK_COLLECTION_WINDOW_INVALID")
            proofs.append(
                _shared_sources.halt_proof
                if _shared_sources is not None
                else _halt_proof(halt_raw, symbol=symbol, received=halt_received)
            )
        ordered = tuple(sorted(proofs, key=lambda proof: proof.kind))
        write_private(
            output_dir / "manifest.json",
            _json_bytes(
                {
                    "schema": "nexus_agent_risk_collection_v1",
                    "status": "collected",
                    "symbol": symbol,
                    "decision_session": decision_session.isoformat(),
                    "proofs": [
                        {
                            "kind": proof.kind,
                            "blocked": proof.blocked,
                            "source_watermark_hash": proof.source_watermark_hash,
                            "available_at": proof.available_at.isoformat(),
                        }
                        for proof in ordered
                    ],
                    "execution_locked": True,
                    "model_called": False,
                }
            ),
        )
        return ordered
    except (Exception, KeyboardInterrupt) as error:
        try:
            write_private(
                output_dir / "manifest.json",
                _json_bytes(
                    {
                        "schema": "nexus_agent_risk_collection_v1",
                        "status": "failed",
                        "symbol": symbol,
                        "decision_session": decision_session.isoformat(),
                        "execution_locked": True,
                        "model_called": False,
                    }
                ),
            )
        except OSError:
            pass
        if isinstance(error, ValueError) and str(error) == "AGENT_RISK_COLLECTION_WINDOW_INVALID":
            raise
        raise ValueError("AGENT_RISK_SOURCE_COLLECTION_FAILED") from error


def _verified_result(
    records: tuple[Any, ...], *, instrument_id: UUID, decision_time: datetime
) -> dict[str, object]:
    kinds = {"corporate_action", "suspension", "delisting"}
    if (
        len(records) != 3
        or {record.kind for record in records} != kinds
        or any(
            not record.complete
            or record.required_instrument_ids != [instrument_id]
            or not set(record.blocked_instrument_ids) <= {instrument_id}
            or record.available_at > decision_time
            or (
                record.kind == "suspension"
                and decision_time - record.available_at > timedelta(minutes=2)
            )
            or canonical_query_authority_hash(
                source_policy_id=record.source_policy_id,
                universe_snapshot_id=record.universe_snapshot_id,
                decision_session=record.decision_session,
                kind=record.kind,
                required_instrument_ids=record.required_instrument_ids,
                blocked_instrument_ids=record.blocked_instrument_ids,
                complete=record.complete,
                source_watermark_hash=record.source_watermark_hash,
                available_at=record.available_at,
            )
            != record.content_hash
            for record in records
        )
    ):
        raise ValueError("RISK_QUERY_AUTHORITY_CONFLICT")
    return {
        "status": "verified",
        "authority_count": 3,
        "blocked_kinds": sorted(record.kind for record in records if record.blocked_instrument_ids),
        "execution_locked": True,
        "model_called": False,
    }


async def run_once(
    settings: AgentRiskSettings,
    *,
    decision_session: date,
    decision_time: datetime,
    output_dir: Path,
    now: datetime | None = None,
    source_policy_id: UUID = PAPER_DECISION_SOURCE_POLICY_ID,
) -> dict[str, object]:
    current = now or datetime.now(UTC)
    if (
        current.tzinfo is None
        or current.utcoffset() != UTC.utcoffset(current)
        or decision_time.tzinfo is None
        or decision_time.utcoffset() != UTC.utcoffset(decision_time)
        or decision_time.astimezone(ZoneInfo("America/New_York")).date() != decision_session
        or source_policy_id
        not in {PAPER_DECISION_SOURCE_POLICY_ID, PAPER_SCHWAB_DECISION_SOURCE_POLICY_ID}
        or not settings.database_url
    ):
        raise ValueError("AGENT_RISK_SESSION_INVALID")
    database = make_url(settings.database_url)
    if (
        database.drivername != "postgresql+asyncpg"
        or database.host not in _LOCAL_HOSTS
        or bool(set(database.query) & {"host", "hostaddr", "port", "dsn", "database", "dbname"})
    ):
        raise ValueError("AGENT_RISK_DATABASE_NOT_LOCAL")
    engine = create_async_engine(settings.database_url)
    try:
        factory = async_sessionmaker(engine, expire_on_commit=False)
        async with factory() as session:
            calendar_query = (
                select(ExchangeCalendarAuthorityRecord.id)
                .join(
                    ExchangeCalendarSessionRecord,
                    ExchangeCalendarSessionRecord.calendar_authority_id
                    == ExchangeCalendarAuthorityRecord.id,
                )
                .where(
                    ExchangeCalendarAuthorityRecord.exchange == "XNYS",
                    ExchangeCalendarAuthorityRecord.completeness_status == "complete",
                    ExchangeCalendarAuthorityRecord.published_at <= decision_time,
                    ExchangeCalendarSessionRecord.session == decision_session,
                )
            )
            if source_policy_id == PAPER_DECISION_SOURCE_POLICY_ID:
                calendar_query = calendar_query.where(
                    ExchangeCalendarSessionRecord.decision_at == decision_time
                )
            else:
                local_decision = decision_time.astimezone(ZoneInfo("America/New_York"))
                if not 7 <= local_decision.hour < 16:
                    raise ValueError("AGENT_RISK_SESSION_INVALID")
            calendar_authority_id = await session.scalar(
                calendar_query.order_by(
                    ExchangeCalendarAuthorityRecord.published_at.desc(),
                    ExchangeCalendarAuthorityRecord.id.desc(),
                ).limit(1)
            )
            if calendar_authority_id is None:
                raise ValueError("AGENT_RISK_SESSION_INVALID")
            scope = await inspect_query_authority_scope(
                session,
                decision_session=decision_session,
                symbol="AAPL",
                as_of=current,
                source_policy_id=source_policy_id,
            )
            if scope.existing:
                return _verified_result(
                    scope.existing,
                    instrument_id=scope.instrument_id,
                    decision_time=decision_time,
                )
        if not current <= decision_time <= current + timedelta(minutes=2):
            raise ValueError("AGENT_RISK_COLLECTION_WINDOW_INVALID")
        proofs = await collect_source_proofs(
            symbol="AAPL",
            instrument_id=scope.instrument_id,
            decision_session=decision_session,
            key_id=settings.alpaca_key,
            secret=settings.alpaca_secret,
            output_dir=output_dir,
            cutoff_at=decision_time,
            nasdaq_proxy_port=settings.nasdaq_public_proxy_port,
        )
        suspension = next(proof for proof in proofs if proof.kind == "suspension")
        if any(
            proof.available_at > decision_time for proof in proofs
        ) or decision_time - suspension.available_at > timedelta(minutes=2):
            raise ValueError("AGENT_RISK_COLLECTION_WINDOW_INVALID")
        async with factory.begin() as session:
            records = await persist_query_authorities(
                session,
                universe_snapshot_id=scope.universe_snapshot_id,
                decision_session=decision_session,
                symbol="AAPL",
                proofs=proofs,
                source_policy_id=source_policy_id,
            )
        return _verified_result(
            records,
            instrument_id=scope.instrument_id,
            decision_time=decision_time,
        )
    finally:
        await engine.dispose()


def main(argv: list[str] | None = None) -> int:
    parser = _Parser(prog="nexus-engine-agent-risk-authority")
    parser.add_argument("--decision-session", type=date.fromisoformat, required=True)
    parser.add_argument("--decision-time", type=_utc_datetime, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--same-session-schwab", action="store_true")
    try:
        args = parser.parse_args(argv)
        settings = AgentRiskSettings.model_validate(load_local_environment(Path.cwd(), {}))
        source_policy_id = (
            PAPER_SCHWAB_DECISION_SOURCE_POLICY_ID
            if args.same_session_schwab
            else PAPER_DECISION_SOURCE_POLICY_ID
        )
        result = asyncio.run(
            run_once(
                settings,
                decision_session=args.decision_session,
                decision_time=args.decision_time,
                output_dir=args.output_dir,
                source_policy_id=source_policy_id,
            )
        )
    except (Exception, KeyboardInterrupt) as error:
        allowed = {
            "AGENT_RISK_DATABASE_NOT_LOCAL",
            "AGENT_RISK_ARGUMENT_INVALID",
            "AGENT_RISK_COLLECTION_WINDOW_INVALID",
            "AGENT_RISK_NEW_OUTPUT_REQUIRED",
            "AGENT_RISK_SESSION_INVALID",
            "AGENT_RISK_SOURCE_COLLECTION_FAILED",
            "RISK_QUERY_AUTHORITY_CONFLICT",
            "RISK_QUERY_AUTHORITY_SCOPE_INVALID",
        }
        code = str(error) if str(error) in allowed else "AGENT_RISK_RESULT_UNKNOWN"
        print(json.dumps({"error_code": code}, sort_keys=True, separators=(",", ":")))
        return 1
    print(json.dumps(result, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    sys.exit(main())
