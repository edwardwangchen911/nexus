"""Mac-local entry for the existing provider worker and protected configuration."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import subprocess
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from nexus.agents.price_authority import research_closes_ready
from nexus.jobs.daily_payloads import FosunDailyPublishPayload
from nexus.jobs.daily_pipeline import schedule_due_daily_pipeline
from nexus.jobs.daily_profiles import RESEARCH_PRICES_PROFILE
from nexus.jobs.models import JobType
from nexus.ops.fosun_local import load_local_environment
from nexus.persistence.models.backtest import ExchangeCalendarSessionRecord
from nexus.persistence.models.runtime import Job
from nexus.provider_worker import run_provider_worker
from nexus.providers.market.schwab_oauth import (
    SchwabOAuthError,
    load_schwab_app_config,
    load_schwab_token,
)
from nexus.providers.settings import (
    IntradayMonitorMode,
    IntradayProvider,
    ProviderSettings,
    ProviderWorkerSettings,
)

_STORAGE_ALIASES = {
    "PROVIDER_DATABASE_URL": "DATABASE_URL",
    "PROVIDER_OBJECT_STORE_ENDPOINT": "OBJECT_STORE_ENDPOINT",
    "PROVIDER_OBJECT_STORE_REGION": "OBJECT_STORE_REGION",
    "PROVIDER_OBJECT_STORE_BUCKET": "OBJECT_STORE_BUCKET",
    "PROVIDER_OBJECT_STORE_ACCESS_KEY_ID": "OBJECT_STORE_ACCESS_KEY_ID",
    "PROVIDER_OBJECT_STORE_SECRET_ACCESS_KEY": "OBJECT_STORE_SECRET_ACCESS_KEY",
}


class LocalProviderWorkerConfigurationError(RuntimeError):
    """Value-free local startup rejection."""


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-root", type=Path, required=True)
    parser.add_argument(
        "--research-prices",
        action="store_true",
        help="Collect only daily bars for the configured research batch, then exit.",
    )
    return parser


def load_local_provider_worker_settings(
    repo_root: Path,
    process_environment: Mapping[str, str],
) -> tuple[ProviderWorkerSettings, ProviderSettings]:
    """Load ignored local config without mutating the process environment."""
    root = repo_root.resolve()
    environment = load_local_environment(root, process_environment)
    for provider_name, common_name in _STORAGE_ALIASES.items():
        if not environment.get(provider_name) and environment.get(common_name):
            environment[provider_name] = environment[common_name]
    environment.setdefault("PROVIDER_OBJECT_STORE_PREFIX", "provider/market")
    try:
        runtime = ProviderWorkerSettings.model_validate(environment)
        provider = ProviderSettings.model_validate(environment)
    except ValidationError:
        raise LocalProviderWorkerConfigurationError(
            "LOCAL_PROVIDER_WORKER_CONFIGURATION_INVALID"
        ) from None
    if (
        provider.intraday_monitor_mode is IntradayMonitorMode.PRODUCTION
        and provider.selected_intraday_provider is IntradayProvider.SCHWAB
    ):
        try:
            load_schwab_app_config(root, environment)
            load_schwab_token(root)
        except SchwabOAuthError:
            raise LocalProviderWorkerConfigurationError("LOCAL_SCHWAB_AUTH_REQUIRED") from None
    return runtime, provider


async def _research_price_jobs(
    environment: Mapping[str, str], *, expected_day: date | None = None
) -> tuple[UUID, ...]:
    """Schedule in the host role. The provider receives only the exact queue IDs."""
    from nexus.ops.agent_paper_once import _validate_local_database
    from nexus.paper.candidate_batch import validate_agent_paper_candidate_batch

    url = environment["DATABASE_URL"]
    _validate_local_database(url)
    engine = create_async_engine(url, hide_parameters=True)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with factory.begin() as session:
            now = datetime.now(UTC)
            batch, _ = await validate_agent_paper_candidate_batch(
                session,
                account_id=UUID(environment["NEXUS_AGENT_PAPER_ACCOUNT_ID"]),
                batch_id=UUID(environment["NEXUS_AGENT_PAPER_CANDIDATE_BATCH_ID"]),
                as_of=now,
            )
            root = await schedule_due_daily_pipeline(
                session,
                now=now,
                profile_id=RESEARCH_PRICES_PROFILE,
                research_universe_id=batch.universe_snapshot_id,
            )
            if root is None:
                raise ValueError("RESEARCH_PRICE_SESSION_UNAVAILABLE")
            if expected_day is not None and root.payload["session"] != expected_day.isoformat():
                raise ValueError("RESEARCH_PRICE_SESSION_MISMATCH")
        async with asyncio.timeout(60):
            while True:
                async with factory() as session:
                    status = await session.scalar(select(Job.status).where(Job.id == root.id))
                    if status not in {"queued", "running"}:
                        break
                await asyncio.sleep(0.5)
        async with factory() as session:
            publisher = (
                await session.scalars(
                    select(Job).where(
                        Job.payload["root_job_id"].as_string() == str(root.id),
                        Job.job_type == JobType.PUBLISH_FOSUN_DAILY.value,
                    )
                )
            ).one_or_none()
            if status != "succeeded" or publisher is None:
                raise ValueError("RESEARCH_PRICE_JOBS_UNAVAILABLE")
            payload = FosunDailyPublishPayload.model_validate(publisher.payload)
            if (
                payload.universe_snapshot_id != str(batch.universe_snapshot_id)
                or tuple(UUID(child.instrument_id) for child in payload.children)
                != batch.instrument_ids
            ):
                raise ValueError("RESEARCH_PRICE_SCOPE_INVALID")
            jobs = (*(UUID(child.job_id) for child in payload.children), publisher.id)
            if expected_day is not None:
                states = (await session.scalars(select(Job.status).where(Job.id.in_(jobs)))).all()
                if len(states) != len(jobs) or "running" in states:
                    raise RuntimeError("RESEARCH_PRICE_JOB_UNCONFIRMED")
                if publisher.status != "queued" or not set(states) <= {"queued", "succeeded"}:
                    raise LocalProviderWorkerConfigurationError("RESEARCH_PRICE_JOB_NOT_PENDING")
            return jobs
    finally:
        await engine.dispose()


def _gateway(root: Path, action: str) -> str:
    # Only the existing gateway service owns the SDK and its credentials.
    result = subprocess.run(
        [str(root / ".venv/bin/nexus-fosun-gateway-service"), action, "--repo-root", str(root)],
        env={k: os.environ[k] for k in ("PATH", "HOME", "USER", "TMPDIR") if k in os.environ},
        capture_output=True,
        timeout=100,
        check=False,
    )
    reply = json.loads(result.stdout)
    if result.returncode:
        if (
            action == "status"
            or reply.get("error_code") == "LOCAL_GATEWAY_SERVICE_PREFLIGHT_FAILED"
        ):
            raise LocalProviderWorkerConfigurationError("RESEARCH_PRICE_GATEWAY_UNAVAILABLE")
        raise RuntimeError("RESEARCH_PRICE_GATEWAY_UNCONFIRMED")
    return str(reply["status"])


@asynccontextmanager
async def _opening_gateway(root: Path) -> AsyncIterator[None]:
    state = await asyncio.to_thread(_gateway, root, "status")
    if state in {"stopped", "inactive"}:
        state = await asyncio.to_thread(_gateway, root, "start")
    if state not in {"ready", "running", "started"}:
        raise LocalProviderWorkerConfigurationError("RESEARCH_PRICE_GATEWAY_UNAVAILABLE")
    # The service atomically replaces this file on every new registration.
    registration = root / ".secrets/nexus-fosun-local/service.plist"
    owned = registration.stat() if state == "started" else None
    try:
        yield
    finally:
        if owned is not None and os.path.samestat(owned, registration.stat()):
            if await asyncio.to_thread(_gateway, root, "stop") != "stopped":
                raise RuntimeError("RESEARCH_PRICE_GATEWAY_UNCONFIRMED")


async def prepare_opening_prices(
    root: Path,
    *,
    database_url: str,
    account_id: UUID,
    batch_id: UUID,
    calendar_id: UUID,
    instruments: tuple[UUID, ...],
    market_open: datetime,
    decision_slot: datetime,
) -> None:
    """One optional batch in the existing opening preparation, outside account locks."""
    engine = create_async_engine(database_url, hide_parameters=True)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with factory() as session:
            now = datetime.now(UTC)
            previous = await session.scalar(
                select(ExchangeCalendarSessionRecord)
                .where(
                    ExchangeCalendarSessionRecord.calendar_authority_id == calendar_id,
                    ExchangeCalendarSessionRecord.market_close_at < market_open,
                    ExchangeCalendarSessionRecord.created_at <= now,
                )
                .order_by(ExchangeCalendarSessionRecord.session.desc())
                .limit(1)
            )
            # A weekend request may arrive before the daily pipeline is due.
            if previous is None or previous.market_close_at + timedelta(minutes=30) > now:
                raise LocalProviderWorkerConfigurationError("RESEARCH_PRICE_SESSION_UNAVAILABLE")
            day = previous.session
            if await research_closes_ready(session, instruments, day=day, now=now):
                return
        # Keep the normal slot free even on a late start. Allow the existing
        # 60s queue wait, gateway start and 45s for each child and publication.
        if (decision_slot - datetime.now(UTC)).total_seconds() <= 60 + 100 + 45 * (
            len(instruments) + 1
        ):
            raise LocalProviderWorkerConfigurationError("RESEARCH_PRICE_SESSION_UNAVAILABLE")
        environment = load_local_environment(root, {})
        runtime, provider = load_local_provider_worker_settings(root, {})
        owner, worker = make_url(database_url), make_url(runtime.database_url)
        if (
            environment.get("NEXUS_AGENT_PAPER_ACCOUNT_ID") != str(account_id)
            or environment.get("NEXUS_AGENT_PAPER_CANDIDATE_BATCH_ID") != str(batch_id)
            or make_url(environment["DATABASE_URL"]) != owner
            or (worker.host, worker.port, worker.database)
            != (owner.host, owner.port, owner.database)
            or provider.market_provider != "fosun"
            or provider.runtime_mode.value != "production"
        ):
            raise LocalProviderWorkerConfigurationError("RESEARCH_PRICE_SCOPE_INVALID")
        try:
            jobs = await _research_price_jobs(environment, expected_day=day)
        except ValueError as error:
            if str(error) not in {
                "RESEARCH_PRICE_AUTHORITY_UNAVAILABLE",
                "RESEARCH_PRICE_JOBS_UNAVAILABLE",
            }:
                raise
            raise LocalProviderWorkerConfigurationError(str(error)) from error
        async with _opening_gateway(root):
            remaining = (decision_slot - datetime.now(UTC)).total_seconds()
            if remaining <= 0:
                raise LocalProviderWorkerConfigurationError("RESEARCH_PRICE_SESSION_UNAVAILABLE")
            try:
                async with asyncio.timeout(remaining):
                    await run_provider_worker(runtime, provider, research_jobs=jobs, repo_root=root)
            except ValueError as error:
                if str(error) != "RESEARCH_PRICE_JOB_TERMINAL":
                    raise
                raise LocalProviderWorkerConfigurationError(str(error)) from error
        async with factory() as session:
            if not await research_closes_ready(
                session, instruments, day=day, now=datetime.now(UTC)
            ):
                raise RuntimeError("RESEARCH_PRICE_READBACK_MISMATCH")
    finally:
        await engine.dispose()


async def run_local_provider_worker(
    repo_root: Path,
    *,
    process_environment: Mapping[str, str] | None = None,
    runner: Callable[..., Awaitable[None]] = run_provider_worker,
    research_prices: bool = False,
) -> None:
    if research_prices:
        runtime, provider = load_local_provider_worker_settings(repo_root, {})
        if provider.market_provider != "fosun" or provider.runtime_mode.value != "production":
            raise LocalProviderWorkerConfigurationError("RESEARCH_PRICE_PROVIDER_UNAVAILABLE")
        jobs = await _research_price_jobs(load_local_environment(repo_root, {}))
        await runner(runtime, provider, research_jobs=jobs, repo_root=repo_root.resolve())
        return
    runtime, provider = load_local_provider_worker_settings(
        repo_root,
        os.environ if process_environment is None else process_environment,
    )
    await runner(runtime, provider, run_forever=True, repo_root=repo_root.resolve())


def main() -> None:
    parser = build_parser()
    arguments = parser.parse_args()
    try:
        asyncio.run(
            run_local_provider_worker(
                arguments.repo_root, research_prices=arguments.research_prices
            )
        )
    except LocalProviderWorkerConfigurationError as error:
        parser.error(str(error))
    except KeyboardInterrupt:
        pass
    except Exception:
        if arguments.research_prices:
            parser.error("RESEARCH_PRICE_COLLECTION_UNAVAILABLE")
        raise
