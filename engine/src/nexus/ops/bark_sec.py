"""Manage or run the dedicated SEC-only Bark sender with a private role-specific file."""

import argparse
import asyncio
import json
import os
import stat
from datetime import datetime
from pathlib import Path
from typing import Literal, Self, overload
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, SecretStr, model_validator
from sqlalchemy import select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.domain.time import require_utc
from nexus.notifications.bark_sec_permits import issue_permit, read_active_permit, revoke_permit
from nexus.notifications.worker import (
    BarkSecWorkerSettings,
    BarkWorkerConfigurationError,
    run_bark_sec_worker,
)
from nexus.persistence.models.runtime import AuditEvent
from nexus.persistence.models.sec_monitor import (
    BarkSecNoticePermit,
    BarkSecNoticeRevocation,
    SecMonitorRule,
)
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings

CONFIG_INVALID = "BARK_SEC_CONFIG_INVALID"
RESULT_UNKNOWN = "BARK_SEC_OPERATION_RESULT_UNKNOWN"


class OperatorSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    database_url: SecretStr = Field(validation_alias="DATABASE_URL", repr=False)
    account_id: UUID
    rule_ids: frozenset[UUID] = Field(min_length=1)
    recipient_digest: str = Field(pattern=r"^[a-f0-9]{64}$")
    consumer_digest: str = Field(pattern=r"^[a-f0-9]{64}$")


class ProtectedWorkerSettings(BarkSecWorkerSettings):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    @model_validator(mode="after")
    def reject_legacy_switches(self) -> Self:
        if self.model_fields_set & {"enabled", "activated_at"}:
            raise ValueError(CONFIG_INVALID)
        return self


def _unique_settings(pairs: list[tuple[str, object]]) -> dict[str, object]:
    values = dict(pairs)
    if len(values) != len(pairs):
        raise ValueError(CONFIG_INVALID)
    return values


@overload
def load_config(path: Path, role: Literal["worker"]) -> BarkSecWorkerSettings: ...


@overload
def load_config(path: Path, role: Literal["operator"]) -> OperatorSettings: ...


def load_config(
    path: Path, role: Literal["worker", "operator"]
) -> BarkSecWorkerSettings | OperatorSettings:
    try:
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
        with os.fdopen(os.open(path, flags), "r", encoding="utf-8") as stream:
            info = os.fstat(stream.fileno())
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.getuid()
                or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_nlink != 1
                or not 0 < info.st_size <= 16384
            ):
                raise ValueError(CONFIG_INVALID)
            raw = json.load(stream, object_pairs_hook=_unique_settings)
        if not isinstance(raw, dict) or raw.pop("role", None) != role:
            raise ValueError(CONFIG_INVALID)
        return (
            ProtectedWorkerSettings.model_validate(raw)
            if role == "worker"
            else OperatorSettings.model_validate(raw)
        )
    except (OSError, ValueError) as error:
        raise ValueError(CONFIG_INVALID) from error


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    worker = commands.add_parser("run", help="poll for SEC notices with committed permits")
    worker.add_argument("--once", action="store_true")
    commands.add_parser("identity", help="show the local consumer and recipient digests")
    issue = commands.add_parser("issue", help="append one forward SEC notice permit")
    issue.add_argument("--operation-id", type=UUID, required=True)
    issue.add_argument("--rule-id", type=UUID, required=True)
    issue.add_argument("--cover-hold", type=UUID, action="append", required=True)
    issue.add_argument("--expires-at", type=datetime.fromisoformat, required=True)
    revoke = commands.add_parser("revoke", help="append a revocation")
    revoke.add_argument("--operation-id", type=UUID, required=True)
    revoke.add_argument("--permit-id", type=UUID, required=True)
    status = commands.add_parser("status", help="read the original permit and revocation")
    status.add_argument("--permit-id", type=UUID, required=True)
    return parser


async def _require_rule(session: AsyncSession, settings: OperatorSettings, rule_id: UUID) -> None:
    rule = await session.get(SecMonitorRule, rule_id)
    if rule is None or rule.account_id != settings.account_id or rule.id not in settings.rule_ids:
        raise ValueError("BARK_SEC_PERMIT_SCOPE_INVALID")


async def _write_operation(
    session: AsyncSession, settings: OperatorSettings, args: argparse.Namespace
) -> None:
    if args.command == "issue":
        await _require_rule(session, settings, args.rule_id)
        await issue_permit(
            session,
            operation_id=args.operation_id,
            account_id=settings.account_id,
            rule_id=args.rule_id,
            recipient_digest=settings.recipient_digest,
            consumer_digest=settings.consumer_digest,
            covered_hold_ids=tuple(args.cover_hold),
            expires_at=require_utc(args.expires_at),
        )
    else:
        permit = await session.get(BarkSecNoticePermit, args.permit_id)
        if permit is None:
            raise ValueError("BARK_SEC_PERMIT_SCOPE_INVALID")
        await _require_rule(session, settings, permit.rule_id)
        await revoke_permit(session, permit_id=args.permit_id, operation_id=args.operation_id)


async def _read_status(
    session: AsyncSession, settings: OperatorSettings, args: argparse.Namespace
) -> dict[str, object]:
    permit_id = args.operation_id if args.command == "issue" else args.permit_id
    permit = await session.get(BarkSecNoticePermit, permit_id)
    if permit is None:
        raise ValueError(
            RESULT_UNKNOWN if args.command != "status" else "BARK_SEC_PERMIT_NOT_FOUND"
        )
    await _require_rule(session, settings, permit.rule_id)
    revoked = await session.scalar(
        select(BarkSecNoticeRevocation).where(BarkSecNoticeRevocation.permit_id == permit.id)
    )
    if args.command == "issue":
        events = (
            await session.scalars(
                select(AuditEvent)
                .where(
                    AuditEvent.action == "notification.bark_sec_permit_issued",
                    AuditEvent.payload["permit_id"].astext == str(permit_id),
                )
                .limit(2)
            )
        ).all()
        expected = {
            "permit_id": str(permit_id),
            "account_id": str(settings.account_id),
            "rule_id": str(args.rule_id),
            "covered_hold_ids": sorted(str(value) for value in args.cover_hold),
            "recipient_digest": settings.recipient_digest,
            "consumer_digest": settings.consumer_digest,
            "effective_at": permit.effective_at.isoformat(),
            "expires_at": require_utc(args.expires_at).isoformat(),
        }
        if len(events) != 1 or events[0].payload != expected:
            raise ValueError(RESULT_UNKNOWN)
    if args.command == "revoke" and (revoked is None or revoked.id != args.operation_id):
        raise ValueError(RESULT_UNKNOWN)
    active = await read_active_permit(session, rule_id=permit.rule_id)
    return {
        "permit_id": str(permit.id),
        "active": active is not None and active.id == permit.id,
        "effective_at": permit.effective_at.isoformat(),
        "expires_at": permit.expires_at.isoformat(),
        "revocation_id": str(revoked.id) if revoked is not None else None,
    }


async def _manage(settings: OperatorSettings, args: argparse.Namespace) -> dict[str, object]:
    factory = session_factory(EngineSettings(database_url=settings.database_url.get_secret_value()))
    try:
        if args.command != "status":
            try:
                async with asyncio.timeout(8), factory.begin() as session:
                    await session.execute(text("SET LOCAL statement_timeout='4s'"))
                    await _write_operation(session, settings, args)
            except (SQLAlchemyError, TimeoutError):
                # Read back the same operation. A second write cannot resolve an unknown commit.
                pass
        async with asyncio.timeout(8), factory.begin() as session:
            await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            await session.execute(text("SET LOCAL statement_timeout='4s'"))
            return await _read_status(session, settings, args)
    finally:
        await factory.kw["bind"].dispose()


def main() -> None:
    parser = _parser()
    args = parser.parse_args()
    try:
        if args.command == "identity":
            identity = load_config(args.config, "worker").identity()
            print(
                json.dumps(
                    {
                        "recipient_digest": identity.recipient_digest,
                        "consumer_digest": identity.consumer_digest,
                    }
                )
            )
        elif args.command == "run":
            settings = load_config(args.config, "worker")

            def verify_config() -> None:
                if load_config(args.config, "worker") != settings:
                    raise ValueError(CONFIG_INVALID)

            asyncio.run(
                run_bark_sec_worker(
                    settings, run_forever=not args.once, verify_config=verify_config
                )
            )
        else:
            print(json.dumps(asyncio.run(_manage(load_config(args.config, "operator"), args))))
    except (SQLAlchemyError, TimeoutError):
        parser.error(RESULT_UNKNOWN)
    except BarkWorkerConfigurationError:
        parser.error(CONFIG_INVALID)
    except ValueError as error:
        known_errors = {
            CONFIG_INVALID,
            RESULT_UNKNOWN,
            "BARK_SEC_PERMIT_SCOPE_INVALID",
            "BARK_SEC_SEND_FENCE_BUSY",
            "BARK_SEC_PERMIT_NOT_FOUND",
        }
        parser.error(str(error) if str(error) in known_errors else CONFIG_INVALID)


if __name__ == "__main__":
    main()
