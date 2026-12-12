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
from sqlalchemy import func, select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.api.durable_sec import _audited, _read_notice
from nexus.domain.time import require_utc
from nexus.notifications.bark_diagnostic import (
    DiagnosticScope,
    issue_diagnostic,
    read_diagnostic_authority,
    revoke_diagnostic,
)
from nexus.notifications.bark_sec_permits import (
    enable_observation_notices,
    issue_permit,
    read_active_permit,
    revoke_permit,
)
from nexus.notifications.handset_receipts import (
    CONFLICT,
    NOT_ELIGIBLE,
    UNVERIFIED,
    HandsetApproval,
    append_handset_confirmation,
    eligible_attempt,
    read_registered_operation,
)
from nexus.notifications.worker import (
    BarkSecWorkerSettings,
    BarkWorkerConfigurationError,
    run_bark_diagnostic_worker,
    run_bark_sec_worker,
)
from nexus.persistence.models.runtime import AuditEvent, OutboxDeliveryAttempt, OutboxEvent
from nexus.persistence.models.sec_monitor import (
    BarkSecNoticePermit,
    BarkSecNoticeRevocation,
    BarkSecObservationEnable,
    SecDiscoveryEvent,
    SecMonitorRule,
)
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings

CONFIG_INVALID = "BARK_SEC_CONFIG_INVALID"
RESULT_UNKNOWN = "BARK_SEC_OPERATION_RESULT_UNKNOWN"
RECEIPT_NOT_AUTHORIZED = "BARK_SEC_RECEIPT_NOT_AUTHORIZED"


class OperatorSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    database_url: SecretStr = Field(validation_alias="DATABASE_URL", repr=False)
    account_id: UUID
    rule_ids: frozenset[UUID] = Field(min_length=1)
    recipient_digest: str = Field(pattern=r"^[a-f0-9]{64}$")
    consumer_digest: str = Field(pattern=r"^[a-f0-9]{64}$")


class ReceiptOperatorSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    database_url: SecretStr = Field(validation_alias="DATABASE_URL", repr=False)
    account_id: UUID
    rule_ids: frozenset[UUID] = Field(min_length=1)
    approval: HandsetApproval


class DiagnosticOperatorSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    database_url: SecretStr = Field(validation_alias="DATABASE_URL", repr=False)
    scope: DiagnosticScope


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


@overload
def load_config(path: Path, role: Literal["receipt_operator"]) -> ReceiptOperatorSettings: ...


@overload
def load_config(path: Path, role: Literal["diagnostic_operator"]) -> DiagnosticOperatorSettings: ...


def load_config(
    path: Path, role: Literal["worker", "operator", "receipt_operator", "diagnostic_operator"]
) -> (
    BarkSecWorkerSettings | OperatorSettings | ReceiptOperatorSettings | DiagnosticOperatorSettings
):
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
        if role == "worker":
            return ProtectedWorkerSettings.model_validate(raw)
        if role == "receipt_operator":
            return ReceiptOperatorSettings.model_validate(raw)
        if role == "diagnostic_operator":
            return DiagnosticOperatorSettings.model_validate(raw)
        return OperatorSettings.model_validate(raw)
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
    validity = issue.add_mutually_exclusive_group(required=True)
    validity.add_argument("--expires-at", type=datetime.fromisoformat)
    validity.add_argument("--until-revoked", action="store_true")
    revoke = commands.add_parser("revoke", help="append a revocation")
    revoke.add_argument("--operation-id", type=UUID, required=True)
    revoke.add_argument("--permit-id", type=UUID, required=True)
    status = commands.add_parser("status", help="read the original permit and revocation")
    status.add_argument("--permit-id", type=UUID, required=True)
    enable = commands.add_parser(
        "enable-observations", help="enable future monitor-only discoveries on an existing permit"
    )
    enable.add_argument("--permit-id", type=UUID, required=True)
    enable.add_argument("--effective-at", type=datetime.fromisoformat, required=True)
    status = commands.add_parser("observation-status", help="read the original observation enable")
    status.add_argument("--permit-id", type=UUID, required=True)
    receipt = commands.add_parser("record-receipt", help="append one approved user receipt")
    receipt.add_argument("--operation-id", type=UUID, required=True)
    receipt_status = commands.add_parser("receipt-status", help="read back the original receipt")
    receipt_status.add_argument("--operation-id", type=UUID, required=True)
    diag_issue = commands.add_parser(
        "diagnostic-issue", help="authorize the configured diagnostic once"
    )
    diag_issue.add_argument("--expires-at", type=datetime.fromisoformat, required=True)
    commands.add_parser("diagnostic-status", help="read the configured diagnostic and its grant")
    commands.add_parser("diagnostic-revoke", help="revoke the configured diagnostic grant")
    diag_run = commands.add_parser(
        "diagnostic-run", help="dispatch only one explicitly authorized diagnostic"
    )
    diag_run.add_argument("--test-id", type=UUID, required=True)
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
            expires_at=None if args.until_revoked else require_utc(args.expires_at),
        )
    else:
        permit = await session.get(BarkSecNoticePermit, args.permit_id)
        if permit is None:
            raise ValueError("BARK_SEC_PERMIT_SCOPE_INVALID")
        await _require_rule(session, settings, permit.rule_id)
        if args.command == "enable-observations":
            if (settings.recipient_digest, settings.consumer_digest) != (
                permit.recipient_digest,
                permit.consumer_digest,
            ):
                raise ValueError("BARK_SEC_PERMIT_SCOPE_INVALID")
            await enable_observation_notices(
                session, permit_id=permit.id, effective_at=require_utc(args.effective_at)
            )
        else:
            await revoke_permit(session, permit_id=args.permit_id, operation_id=args.operation_id)


async def _read_status(
    session: AsyncSession, settings: OperatorSettings, args: argparse.Namespace
) -> dict[str, object]:
    permit_id = args.operation_id if args.command == "issue" else args.permit_id
    permit = await session.get(BarkSecNoticePermit, permit_id)
    if permit is None:
        raise ValueError(
            "BARK_SEC_PERMIT_NOT_FOUND"
            if args.command in {"status", "observation-status"}
            else RESULT_UNKNOWN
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
            "expires_at": None if args.until_revoked else require_utc(args.expires_at).isoformat(),
        }
        if len(events) != 1 or events[0].payload != expected:
            raise ValueError(RESULT_UNKNOWN)
    if args.command == "revoke" and (revoked is None or revoked.id != args.operation_id):
        raise ValueError(RESULT_UNKNOWN)
    active = await read_active_permit(session, rule_id=permit.rule_id)
    result = {
        "permit_id": str(permit.id),
        "active": active is not None and active.id == permit.id,
        "effective_at": permit.effective_at.isoformat(),
        "expires_at": permit.expires_at.isoformat() if permit.expires_at is not None else None,
        "until_revoked": permit.expires_at is None,
        "revocation_id": str(revoked.id) if revoked is not None else None,
    }
    if args.command in {"observation-status", "enable-observations"}:
        grant = await session.get(BarkSecObservationEnable, permit.id)
        if args.command == "enable-observations" and (
            grant is None or grant.effective_at != require_utc(args.effective_at)
        ):
            raise ValueError(RESULT_UNKNOWN)
        result["observation_effective_at"] = grant.effective_at.isoformat() if grant else None
        result["observation_enabled"] = (
            grant is not None
            and result["active"] is True
            and await session.scalar(select(func.pg_catalog.clock_timestamp() > grant.effective_at))
            is True
        )
    return result


async def _manage(settings: OperatorSettings, args: argparse.Namespace) -> dict[str, object]:
    factory = session_factory(EngineSettings(database_url=settings.database_url.get_secret_value()))
    try:
        if args.command not in {"status", "observation-status"}:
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


async def _manage_diagnostic(
    settings: DiagnosticOperatorSettings, args: argparse.Namespace
) -> dict[str, object]:
    factory = session_factory(EngineSettings(database_url=settings.database_url.get_secret_value()))
    try:
        if args.command != "diagnostic-status":
            try:
                async with asyncio.timeout(8), factory.begin() as session:
                    await session.execute(text("SET LOCAL statement_timeout='4s'"))
                    if args.command == "diagnostic-issue":
                        await issue_diagnostic(session, settings.scope, args.expires_at)
                    else:
                        await revoke_diagnostic(session, settings.scope)
            except (SQLAlchemyError, TimeoutError):
                # Do not repeat a write after an uncertain commit.
                pass
        async with asyncio.timeout(8), factory.begin() as session:
            await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            await session.execute(text("SET LOCAL statement_timeout='4s'"))
            result = await read_diagnostic_authority(session, settings.scope)
            if (
                args.command == "diagnostic-issue"
                and result.get("expires_at") != require_utc(args.expires_at).isoformat()
            ):
                raise ValueError(RESULT_UNKNOWN)
            if args.command == "diagnostic-revoke" and result.get("grant_status") != "revoked":
                raise ValueError(RESULT_UNKNOWN)
            return result
    finally:
        await factory.kw["bind"].dispose()


async def _receipt_original(
    session: AsyncSession,
    settings: ReceiptOperatorSettings,
    as_of: datetime,
) -> tuple[SecDiscoveryEvent, OutboxEvent, OutboxDeliveryAttempt]:
    approval = settings.approval
    event = await session.get(SecDiscoveryEvent, approval.event_id)
    if (
        event is None
        or event.account_id != settings.account_id
        or event.rule_id != approval.rule_id
        or event.observation_receipt_id is not None
        or not await _audited(session, event, as_of)
    ):
        raise ValueError(NOT_ELIGIBLE)
    notice = await _read_notice(session, event, as_of)
    outbox = await session.get(OutboxEvent, approval.outbox_id)
    attempt = await session.get(OutboxDeliveryAttempt, approval.attempt_id)
    if (
        notice is None
        or notice.outbox_id != approval.outbox_id
        or not eligible_attempt(notice.server_result, notice.failure_reason)
        or outbox is None
        or outbox.aggregate_id != event.id
        or attempt is None
        or attempt.outbox_event_id != outbox.id
        or attempt.attempt_no != 1
    ):
        raise ValueError(NOT_ELIGIBLE)
    return event, outbox, attempt


async def _manage_receipt(
    settings: ReceiptOperatorSettings,
    args: argparse.Namespace,
) -> dict[str, object]:
    approval = settings.approval
    if args.operation_id != approval.operation_id or approval.rule_id not in settings.rule_ids:
        raise ValueError(RECEIPT_NOT_AUTHORIZED)
    factory = session_factory(EngineSettings(database_url=settings.database_url.get_secret_value()))
    try:
        if args.command == "record-receipt":
            accepted = True
            try:
                async with asyncio.timeout(8), factory.begin() as session:
                    await session.execute(text("SET LOCAL statement_timeout='4s'"))
                    now = await session.scalar(text("SELECT pg_catalog.clock_timestamp()"))
                    assert isinstance(now, datetime)
                    original = await _receipt_original(session, settings, now)
                    accepted = await append_handset_confirmation(session, *original, approval, now)
            except (SQLAlchemyError, TimeoutError):
                # Read the same operation even when the commit acknowledgement was lost.
                pass
            if not accepted:
                raise ValueError(CONFLICT)
        async with asyncio.timeout(8), factory.begin() as session:
            await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            await session.execute(text("SET LOCAL statement_timeout='4s'"))
            now = await session.scalar(text("SELECT pg_catalog.clock_timestamp()"))
            assert isinstance(now, datetime)
            original = await _receipt_original(session, settings, now)
            confirmed_at = await read_registered_operation(session, *original, approval, now)
            if confirmed_at is None:
                raise ValueError(RESULT_UNKNOWN)
            return {
                "operation_id": str(approval.operation_id),
                "outbox_id": str(approval.outbox_id),
                "status": "confirmed",
                "confirmed_at": confirmed_at.isoformat(),
            }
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
        elif args.command in {"run", "diagnostic-run"}:
            settings = load_config(args.config, "worker")

            def verify_config() -> None:
                if load_config(args.config, "worker") != settings:
                    raise ValueError(CONFIG_INVALID)

            if args.command == "diagnostic-run":
                asyncio.run(
                    run_bark_diagnostic_worker(
                        settings, test_id=args.test_id, verify_config=verify_config
                    )
                )
            else:
                asyncio.run(
                    run_bark_sec_worker(
                        settings, run_forever=not args.once, verify_config=verify_config
                    )
                )
        elif args.command in {"diagnostic-issue", "diagnostic-status", "diagnostic-revoke"}:
            print(
                json.dumps(
                    asyncio.run(
                        _manage_diagnostic(load_config(args.config, "diagnostic_operator"), args)
                    )
                )
            )
        elif args.command in {"record-receipt", "receipt-status"}:
            print(
                json.dumps(
                    asyncio.run(_manage_receipt(load_config(args.config, "receipt_operator"), args))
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
            CONFLICT,
            NOT_ELIGIBLE,
            RECEIPT_NOT_AUTHORIZED,
            UNVERIFIED,
            "BARK_SEC_PERMIT_SCOPE_INVALID",
            "BARK_SEC_SEND_FENCE_BUSY",
            "BARK_SEC_PERMIT_NOT_FOUND",
            "BARK_DIAGNOSTIC_SCOPE_INVALID",
            "BARK_DIAGNOSTIC_SEND_UNAVAILABLE",
        }
        parser.error(str(error) if str(error) in known_errors else CONFIG_INVALID)


if __name__ == "__main__":
    main()
