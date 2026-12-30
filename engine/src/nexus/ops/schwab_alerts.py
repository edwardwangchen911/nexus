"""Opt-in Schwab operational alerts. Local observer, operator and restricted Bark sender."""

import argparse
import asyncio
import json
import logging
from collections.abc import Mapping
from pathlib import Path
from typing import Any
from uuid import UUID

import httpx
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from nexus.notifications import schwab_alert, schwab_grant
from nexus.notifications.bark import BarkPublisher
from nexus.notifications.bark_sec_permits import BarkSecConsumer
from nexus.notifications.worker import BarkSecWorkerSettings, load_bark_credentials
from nexus.ops.agent_paper_once import _validate_local_database
from nexus.ops.bark_sec import load_config
from nexus.ops.fosun_local import load_local_environment, local_read_settings
from nexus.ops.schwab_alert_probe import observe
from nexus.persistence.models.runtime import OutboxEvent
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(allow_abbrev=False)
    commands = p.add_subparsers(dest="command", required=True)
    for command in ("issue", "revoke", "status", "watch", "send"):
        cmd = commands.add_parser(command, allow_abbrev=False)
        cmd.add_argument("--grant-id", type=UUID, required=True)
        if command == "watch":
            cmd.add_argument("--repo-root", type=Path, required=True)
        else:
            cmd.add_argument("--config", type=Path, required=True)
        if command == "issue":
            cmd.add_argument("--cover-hold", type=UUID, action="append", required=True)
        if command in {"watch", "send"}:
            cmd.add_argument("--once", action="store_true")
    return p


async def inspect_once(
    factory: async_sessionmaker[AsyncSession],
    *,
    grant_id: UUID,
    root: Path,
    environment: Mapping[str, str],
) -> str:
    """Use read-only credentials/quotes. No OAuth exchange, probe, model or publication."""
    async with factory.begin() as session:
        await session.execute(text("SET LOCAL lock_timeout='1s'"))
        await session.execute(text("SET LOCAL statement_timeout='5s'"))
        await schwab_alert._serialize(session, grant_id)
        original = await schwab_alert.latest(session, grant_id)
        account_id = UUID(environment["NEXUS_AGENT_PAPER_ACCOUNT_ID"])
        if (
            await schwab_grant.read_status(session, grant_id=grant_id, account_id=account_id)
            != "issued"
        ):
            raise ValueError(schwab_alert.INVALID)
        opened_at = (
            original.observed_at
            if original and original.kind not in {"closed", "recovered"}
            else None
        )
        reading = await observe(
            session,
            root=root,
            environment=environment,
            account_id=account_id,
            now=await schwab_alert._now(session),
            opened_at=opened_at,
            accepted_existing=original is not None and original.kind == "invalid",
        )
        if reading.kind == "clear" or (reading.kind == "pending" and reading.evidence_at is None):
            return reading.kind
        # Keep slow evidence reads out of the authority and host send fences.
        grant = await schwab_grant.require_live(session, grant_id=grant_id)
        if account_id != grant.account_id:
            raise ValueError(schwab_alert.INVALID)
        event_id = await schwab_alert.record(
            session, grant_id=grant_id, kind=reading.kind, evidence_at=reading.evidence_at
        )
        return "queued" if event_id is not None else "no_new_notice"


async def send_once(
    factory: async_sessionmaker[AsyncSession],
    *,
    grant_id: UUID,
    config: Path,
    worker: BarkSecWorkerSettings,
    client: httpx.AsyncClient,
) -> str:
    identity = worker.identity()

    def verify() -> None:
        if load_config(config, "worker") != worker:
            raise ValueError(schwab_alert.INVALID)

    verify()
    async with factory.begin() as session:
        event = await schwab_alert.latest(session, grant_id)
        if event is None or event.kind == "closed":
            return "idle"
        row = await schwab_alert._read(session, event)
        if row.status != "queued":
            return "idle"
    credentials = load_bark_credentials(worker)
    publisher = BarkPublisher(
        client=client,
        server_url=worker.server_url,
        device_key=credentials.device_key,
        encryption_key=credentials.encryption_key,
    )
    attempted = await schwab_alert.dispatch(
        factory,
        grant_id=grant_id,
        event_id=event.event_id,
        consumer=identity,
        publisher=publisher.publish_schwab_alert,
        verify_config=verify,
    )
    if not attempted:
        return "held"
    async with factory.begin() as session:
        state = await session.scalar(
            select(OutboxEvent.status).where(OutboxEvent.id == event.event_id)
        )
        return "provider_accepted" if state == "published" else "outcome_unknown"


async def manage(args: argparse.Namespace) -> dict[str, Any]:
    operator = load_config(args.config, "operator")
    factory = session_factory(EngineSettings(database_url=operator.database_url.get_secret_value()))
    try:
        async with factory.begin() as session:
            if args.command == "issue":
                await schwab_grant.issue(
                    session,
                    grant_id=args.grant_id,
                    account_id=operator.account_id,
                    consumer=BarkSecConsumer(operator.recipient_digest, operator.consumer_digest),
                    hold_ids=tuple(sorted(args.cover_hold)),
                )
                return {"status": "issued"}
            if args.command == "revoke":
                await schwab_grant.revoke(
                    session, grant_id=args.grant_id, account_id=operator.account_id
                )
                return {"status": "revoked"}
            await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            status = await schwab_grant.read_status(
                session, grant_id=args.grant_id, account_id=operator.account_id
            )
            if status == "not_found":
                return {"status": status}
            last = await schwab_alert.latest(session, args.grant_id)
            report: dict[str, Any] = {
                "status": status,
                "latest": "none" if last is None else last.kind,
            }
            if last is not None and last.kind != "closed":
                row = await schwab_alert._read(session, last)
                report.update(
                    observed_at=last.observed_at.isoformat(),
                    delivery=row.status,
                    attempts=row.attempt_count,
                    handset="not_verified",
                )
            return report
    finally:
        await factory.kw["bind"].dispose()


async def run(args: argparse.Namespace) -> None:
    if args.command not in {"watch", "send"}:
        print(json.dumps(await manage(args)))
        return
    timeout = 3.0
    env: dict[str, str] = {}
    if args.command == "watch":
        root = args.repo_root.resolve()
        env = load_local_environment(root, {})
        _validate_local_database(env["DATABASE_URL"])
        settings = local_read_settings(env)
    else:
        initial = load_config(args.config, "worker")
        if initial.database_url is None:
            raise ValueError(schwab_alert.INVALID)
        settings = EngineSettings(database_url=initial.database_url.get_secret_value())
        timeout = initial.request_timeout_seconds
    factory = session_factory(settings)
    try:
        async with httpx.AsyncClient(
            timeout=timeout, trust_env=False, follow_redirects=False
        ) as client:
            previous = None
            while True:
                try:
                    if args.command == "watch":
                        current = load_local_environment(root, {})
                        if current != env:
                            raise ValueError(schwab_alert.INVALID)
                        outcome = await inspect_once(
                            factory, grant_id=args.grant_id, root=root, environment=env
                        )
                    else:
                        outcome = await send_once(
                            factory,
                            grant_id=args.grant_id,
                            config=args.config,
                            worker=initial,
                            client=client,
                        )
                except Exception:
                    if args.once:
                        raise
                    outcome = "check_unavailable"
                if previous != outcome:
                    print(json.dumps({"status": outcome}), flush=True)
                    previous = outcome
                if args.once:
                    return
                await asyncio.sleep(30 if args.command == "watch" else 5)
    finally:
        await factory.kw["bind"].dispose()


def main() -> int:
    args = parser().parse_args()
    logging.disable(logging.CRITICAL)
    try:
        asyncio.run(run(args))
    except Exception:
        print('{"status":"operation_unconfirmed"}')
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
