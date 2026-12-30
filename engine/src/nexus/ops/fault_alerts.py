"""Independent, exact-device fault observer and single-attempt sender."""

import argparse
import asyncio
import json
import logging
from pathlib import Path
from typing import Any
from uuid import UUID

import httpx
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from nexus.notifications import fault_alert, fault_grant, fault_probe
from nexus.notifications.bark import BarkPublisher
from nexus.notifications.bark_sec_permits import BarkSecConsumer
from nexus.notifications.worker import BarkSecWorkerSettings, load_bark_credentials
from nexus.ops.bark_sec import load_config
from nexus.persistence.models.runtime import OutboxEvent
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(allow_abbrev=False)
    commands = p.add_subparsers(dest="command", required=True)
    for name in ("issue", "revoke", "status", "run", "maintenance"):
        cmd = commands.add_parser(name, allow_abbrev=False)
        cmd.add_argument("--grant-id", type=UUID, required=True)
        cmd.add_argument("--config", type=Path, required=True)
        if name == "issue":
            for key in ("batch", "calendar", "schwab"):
                cmd.add_argument("--" + key + "-id", type=UUID, required=True)
            cmd.add_argument("--cover-hold", type=UUID, action="append", required=True)
        if name == "run":
            cmd.add_argument("--once", action="store_true")
    return p


async def manage(args: argparse.Namespace) -> dict[str, Any]:
    operator = load_config(args.config, "operator")
    factory = session_factory(EngineSettings(database_url=operator.database_url.get_secret_value()))
    identity = BarkSecConsumer(operator.recipient_digest, operator.consumer_digest)
    try:
        async with factory.begin() as session:
            if args.command == "status":
                await session.execute(text("SET TRANSACTION READ ONLY"))
                pair = await fault_grant._read(session, args.grant_id)
                if pair is None:
                    return {"status": "not_found"}
                if pair[0].account_id != operator.account_id:
                    raise ValueError(fault_alert.INVALID)
                if pair[1]:
                    return {"status": "revoked"}
                await fault_grant.require_live(session, args.grant_id, identity)
                report: dict[str, Any] = {"status": "issued", "handset": "not_verified"}
                for family in fault_probe.FAMILIES:
                    notice = await fault_alert.latest(session, args.grant_id, family)
                    if notice is None or notice.kind == "closed":
                        report[family] = "none" if not notice else "closed"
                        continue
                    row = await session.get(OutboxEvent, notice.event_id)
                    if row is None:
                        raise ValueError(fault_alert.INVALID)
                    report[family] = dict(
                        kind=notice.kind,
                        at=notice.observed_at.isoformat(),
                        status=row.status,
                        attempts=row.attempt_count,
                    )
                return report
            if args.command == "revoke":
                await fault_grant.revoke(
                    session, grant_id=args.grant_id, account_id=operator.account_id
                )
                return {"status": "revoked"}
            if args.command == "maintenance":
                permit = await fault_grant.require_live(session, args.grant_id, identity)
                if permit.account_id != operator.account_id:
                    raise ValueError(fault_alert.INVALID)
                await fault_probe.mark_maintenance(session, permit)
                return {"status": "planned_stop", "minutes": 10}
            if args.command != "issue":
                raise ValueError(fault_alert.INVALID)
            await fault_grant.issue(
                session,
                grant_id=args.grant_id,
                account_id=operator.account_id,
                batch_id=args.batch_id,
                calendar_id=args.calendar_id,
                schwab_id=args.schwab_id,
                consumer=identity,
                hold_ids=tuple(args.cover_hold),
            )
            return {"status": "issued"}
    finally:
        await factory.kw["bind"].dispose()


async def run_once(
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
            raise ValueError(fault_alert.INVALID)

    verify()
    creds = load_bark_credentials(worker)
    publisher = BarkPublisher(
        client=client,
        server_url=worker.server_url,
        device_key=creds.device_key,
        encryption_key=creds.encryption_key,
    )
    results = []
    for family in fault_probe.FAMILIES:
        try:
            verify()
            await fault_alert.inspect_family(
                factory, grant_id=grant_id, consumer=identity, family=family
            )
            async with factory.begin() as session:
                pending = await fault_alert.pending(session, grant_id, (family,))
            for event_id in pending:
                claimed = await fault_alert.dispatch(
                    factory,
                    grant_id=grant_id,
                    event_id=event_id,
                    consumer=identity,
                    publisher=publisher.publish_fault_alert,
                    verify_config=verify,
                )
                async with factory.begin() as session:
                    row = await session.get(OutboxEvent, event_id)
                    results.append(bool(claimed and row and row.status == "published"))
        except Exception:
            # A broken market-data query cannot suppress the host alarm or vice versa.
            results.append(False)
    await fault_alert.retire_expired(factory, grant_id)
    if not results:
        return "idle"
    return "provider_accepted" if all(results) else "unconfirmed"


async def run(args: argparse.Namespace) -> None:
    if args.command != "run":
        print(json.dumps(await manage(args)))
        return
    worker = load_config(args.config, "worker")
    if worker.database_url is None:
        raise ValueError(fault_alert.INVALID)
    factory = session_factory(EngineSettings(database_url=worker.database_url.get_secret_value()))
    try:
        async with httpx.AsyncClient(
            timeout=worker.request_timeout_seconds, trust_env=False, follow_redirects=False
        ) as client:
            previous = None
            while True:
                try:
                    outcome = await run_once(
                        factory,
                        grant_id=args.grant_id,
                        config=args.config,
                        worker=worker,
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
                await asyncio.sleep(15)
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
