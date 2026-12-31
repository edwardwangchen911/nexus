"""Recheck durable monitor activity under the same account lock used for new claims."""

import asyncio
import os
import stat
from collections import defaultdict
from collections.abc import AsyncIterator
from contextlib import ExitStack, asynccontextmanager
from datetime import datetime
from hashlib import sha256
from itertools import batched
from pathlib import Path
from uuid import UUID

from sqlalchemy import Select, func, select, text
from sqlalchemy.ext.asyncio import AsyncScalarResult, AsyncSession

from nexus.audit.canonical import AuditChainInput, audit_event_hash, canonical_audit_event
from nexus.jobs.models import job_input_hash
from nexus.monitoring.original_occupancy import active_monitor_runs
from nexus.ops import monitor_batch_prepare as material
from nexus.ops import monitor_disclosure_refresh as disclosure
from nexus.ops import monitor_market_prepare as market
from nexus.ops import monitor_price_refresh as price
from nexus.ops.pending_probe import PauseCheck
from nexus.persistence.models.monitoring import MonitorObservationBatch
from nexus.persistence.models.runtime import AuditEvent

INVALID = "HOST_READ_PROBE_STATE_INVALID"
_AUDIT_PAGE_SIZE = 128
_MATERIAL_BATCH_SIZE = 64


def _idle_rejection(check: PauseCheck) -> ValueError:
    error = ValueError(INVALID)
    setattr(error, "_nexus_monitor_idle_check", check)
    return error


def _valid_request_count(count: object) -> bool:
    return type(count) is int and count >= 0


# NEXUS-SEC-PROBE-LEGACY-TWO-20261119-R1: pinned original claim/result/receipt
# bindings from the b10c441a deployment. Its directory failure terminated the
# local operation before the listed-history collector could run.
_DIRECTORY_FAILURE_RECEIPT_SHA256 = (
    "42e9824fd911c53bb6a2dabf8114b48d9e445f8e3b79eca73fa2ca70047cae58"
)
_REVIEWED_DIRECTORY_FAILURES = frozenset(
    {
        "9658482770a35824e41035296b28b06f39eebbe14fe8e76a2d7b98158859a696",
        "eac447814ee3322e2c72cf577e42889dd30fefed888d8fea045ae7a97fca1c9c",
    }
)


def _original_directory_failure_binding(
    repo_root: Path, claim: AuditEvent, terminal: AuditEvent
) -> str | None:
    if (
        claim.payload.get("listed_history") is not True
        or claim.payload.get("issuer_cik") != "0001045810"
        or terminal.payload.get("status") != "failed"
        or terminal.payload.get("reason") != "SEC_INDEX_REFRESH_FAILED"
        or "provider_requests" not in terminal.payload
        or terminal.payload["provider_requests"] is not None
    ):
        return None
    binding = job_input_hash(
        {
            "claim_id": str(claim.id),
            "claim_hash": claim.event_hash,
            "result_id": str(terminal.id),
            "result_hash": terminal.event_hash,
            "original_receipt_sha256": _DIRECTORY_FAILURE_RECEIPT_SHA256,
        }
    )
    if binding not in _REVIEWED_DIRECTORY_FAILURES:
        return None
    operation = claim.payload.get("operation_id")
    if not isinstance(operation, str):
        return None
    try:
        if str(UUID(operation)) != operation:
            return None
        directories = (".secrets", "research-monitor-collections", f"index-0001045810-{operation}")
        if claim.payload.get("archive_dir") != str(repo_root.joinpath(*directories)):
            return None
        directory_flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_DIRECTORY
        with ExitStack() as checked:
            parent_fd = os.open(repo_root, directory_flags)
            checked.callback(os.close, parent_fd)
            for directory in directories:
                parent_fd = os.open(directory, directory_flags, dir_fd=parent_fd)
                checked.callback(os.close, parent_fd)
                metadata = os.fstat(parent_fd)
                if metadata.st_uid != os.getuid() or stat.S_IMODE(metadata.st_mode) != 0o700:
                    return None
            if os.listdir(parent_fd) != ["result.json"]:
                return None
            descriptor = os.open(
                "result.json", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent_fd
            )
            checked.callback(os.close, descriptor)
            metadata = os.fstat(descriptor)
            if (
                not stat.S_ISREG(metadata.st_mode)
                or metadata.st_uid != os.getuid()
                or stat.S_IMODE(metadata.st_mode) != 0o600
                or metadata.st_size != 157
            ):
                return None
            raw = os.read(descriptor, 158)
        # This fixed digest identifies the exact closed v1 fields, including
        # directory stage and a single local attempt. It confers no SEC coverage.
        if len(raw) == 157 and sha256(raw).hexdigest() == _DIRECTORY_FAILURE_RECEIPT_SHA256:
            return binding
    except (OSError, ValueError):
        pass
    return None


async def require_held_disclosure_closed(session: AsyncSession, account: UUID) -> None:
    """An observation under a durable hold closes only with its exact persisted check."""
    # A matching receipt necessarily has the same restricted_probe_total key.
    # Select this small set once, even when the planner lacks JSON statistics.
    incomplete = await session.scalar(
        text("""
        WITH held AS MATERIALIZED (
          SELECT id, event_seq, actor_id, action, schema_version, payload
          FROM public.audit_events
          WHERE action IN (:claim, :result)
            AND payload->>'account_id'=:account
            AND payload ? 'restricted_probe_total'
        ), checked_receipts AS MATERIALIZED (
          SELECT receipt.id, receipt.event_seq, receipt.payload
          FROM held receipt
          JOIN public.sec_discovery_checks checked
            ON checked.observation->>'observation_receipt_id'=receipt.id::text
           AND checked.rule_id::text=receipt.payload->>'rule_id'
          JOIN public.sec_monitor_rules rule
            ON rule.id=checked.rule_id AND rule.account_id::text=:account
          WHERE receipt.actor_id='research-monitor' AND receipt.schema_version=:schema
            AND receipt.action=:result
            AND jsonb_typeof(receipt.payload->'provider_requests')='number'
            AND receipt.payload->>'provider_requests' ~ '^[0-9]+$'
            AND checked.scheduled_at=(receipt.payload->>'scheduled_at')::timestamptz
        )
        SELECT EXISTS (
          SELECT FROM held fact
          WHERE NOT EXISTS (
            SELECT FROM checked_receipts receipt
            WHERE receipt.payload->>'operation_id'=fact.payload->>'operation_id'
              AND ((fact.action=:result AND receipt.id=fact.id)
                OR (fact.action=:claim AND receipt.event_seq>fact.event_seq
                  AND receipt.payload-ARRAY[
                    'status','snapshot_id','snapshot_hash','reason','provider_requests'
                  ]=fact.payload))
          )
        )
        """),
        {
            "claim": disclosure.CLAIM,
            "result": disclosure.RESULT,
            "schema": disclosure.SCHEMA,
            "account": str(account),
        },
    )
    if incomplete is not False:
        raise _idle_rejection(PauseCheck.DISCLOSURE_HELD_RECEIPT)


@asynccontextmanager
async def _audit_stream(
    session: AsyncSession, statement: Select[tuple[AuditEvent]]
) -> AsyncIterator[AsyncScalarResult[AuditEvent]]:
    items = await session.stream_scalars(statement.execution_options(yield_per=_AUDIT_PAGE_SIZE))
    cancelled = None
    try:
        yield items
    except asyncio.CancelledError as error:
        cancelled = error
        raise
    finally:
        try:
            await items.close()
        except Exception as cleanup_error:
            # A close failure must not turn external cancellation into an
            # ordinary publication failure eligible for denial readback.
            if cancelled is not None:
                raise cancelled from cleanup_error
            raise


async def _material_states(
    session: AsyncSession, account: UUID, batches: set[UUID]
) -> AsyncIterator[tuple[bool, dict[str, object] | None]]:
    """Bound round trips under the account lock without trusting the account projection."""
    for group in batched(batches, _MATERIAL_BATCH_SIZE):
        await asyncio.sleep(0)
        records = await session.scalars(
            select(MonitorObservationBatch).where(MonitorObservationBatch.id.in_(group))
        )
        by_id = {batch.id: batch for batch in records}
        if by_id.keys() != set(group) or any(
            batch.account_id != account for batch in by_id.values()
        ):
            raise _idle_rejection(PauseCheck.MATERIAL_HISTORY)
        # As in material._history, a claim/result under the wrong account must
        # still be found by its batch ID and rejected by the shared validator.
        histories: dict[str, list[AuditEvent]] = {str(key): [] for key in group}
        statement = (
            select(AuditEvent)
            .where(
                AuditEvent.action.in_((material.CLAIM, material.RESULT)),
                AuditEvent.payload["batch_id"].astext.in_(tuple(histories)),
            )
            .order_by(AuditEvent.event_seq)
        )
        async with _audit_stream(session, statement) as items:
            async for page in items.partitions(_AUDIT_PAGE_SIZE):
                for event in page:
                    key = event.payload.get("batch_id")
                    if not isinstance(key, str) or key not in histories:
                        raise _idle_rejection(PauseCheck.MATERIAL_HISTORY)
                    histories[key].append(event)
                await asyncio.sleep(0)
        for batch_id in group:
            await asyncio.sleep(0)
            yield material._history_state(by_id[batch_id], histories[str(batch_id)])


async def has_null_disclosure_requests(session: AsyncSession, account: UUID) -> bool:
    """Positive evidence against ordinary pause only. A miss never proves idle."""
    null_requests = await session.scalar(
        text("""
        SELECT EXISTS (
          SELECT FROM public.audit_events
          WHERE action=:result AND payload->>'account_id'=:account
            AND jsonb_typeof(payload->'provider_requests')='null'
        )
        """),
        {"result": disclosure.RESULT, "account": str(account)},
    )
    return null_requests is True


async def require_monitor_probe_idle(
    session: AsyncSession,
    account: UUID,
    *,
    continuation_repo_root: Path | None = None,
    accept_historical_capture_close: bool = False,
    accept_quiesced_captures: bool = False,
) -> dict[str, object] | None:
    acknowledged = None
    if accept_historical_capture_close:
        from nexus.paper.sec_capture_close import read_approved_capture_close

        acknowledged = await read_approved_capture_close(session, account, writing=True)
    now = await session.scalar(select(func.clock_timestamp()))
    if not isinstance(now, datetime) or await active_monitor_runs(
        session, account_id=account, now=now
    ):
        raise _idle_rejection(PauseCheck.MONITOR_ACTIVITY)
    if (
        continuation_repo_root is None
        and not accept_historical_capture_close
        and not accept_quiesced_captures
    ):
        # An explicit JSON null can never pass ordinary disclosure validation.
        # Report it before other history errors if several defects coexist.
        # Only a hit rejects. A miss proves nothing at READ COMMITTED, so the
        # full check below still reads and verifies every applicable event.
        if await has_null_disclosure_requests(session, account):
            raise _idle_rejection(PauseCheck.DISCLOSURE_PROVIDER_REQUESTS)
    # One ordered statement under the existing account lock. Bound the work
    # between cancellation points without splitting the history across snapshots.
    statement = (
        select(AuditEvent)
        .where(
            AuditEvent.payload["account_id"].astext == str(account),
            AuditEvent.action.in_(
                (
                    price._ACTION,
                    market._ACTION,
                    material.CLAIM,
                    material.RESULT,
                    disclosure.CLAIM,
                    disclosure.RESULT,
                )
            ),
        )
        .order_by(AuditEvent.event_seq)
    )
    by_price: dict[str, list[AuditEvent]] = defaultdict(list)
    by_market: dict[str, list[AuditEvent]] = defaultdict(list)
    by_disclosure: dict[str, list[AuditEvent]] = defaultdict(list)
    batches: set[UUID] = set()
    async with _audit_stream(session, statement) as items:
        async for page in items.partitions(_AUDIT_PAGE_SIZE):
            for item in page:
                payload = item.payload
                if item.action == price._ACTION:
                    by_price[str(payload.get("scheduled_at"))].append(item)
                elif item.action == market._ACTION:
                    by_market[str(payload.get("batch_id"))].append(item)
                elif item.action in (material.CLAIM, material.RESULT):
                    if item.action == material.RESULT and payload.get("status") == "unknown":
                        raise _idle_rejection(PauseCheck.MATERIAL_HISTORY)
                    batches.add(UUID(str(payload["batch_id"])))
                else:
                    by_disclosure[str(payload.get("operation_id"))].append(item)
            await asyncio.sleep(0)

    # These validators can hash many groups without any asynchronous I/O.
    for events in by_price.values():
        await asyncio.sleep(0)
        result = price._prior(tuple(events))
        if (
            result is None
            or result.get("status") not in {"prepared", "blocked"}
            or not _valid_request_count(result.get("provider_requests"))
        ):
            raise _idle_rejection(PauseCheck.PRICE_HISTORY)
    for events in by_market.values():
        await asyncio.sleep(0)
        if market._history_state(tuple(events), account_id=account) not in {"prepared", "blocked"}:
            raise _idle_rejection(PauseCheck.MARKET_HISTORY)
    async for open_claim, latest in _material_states(session, account, batches):
        if (
            open_claim
            or latest is None
            or latest.get("status") not in {"prepared", "blocked", "preparing"}
        ):
            raise _idle_rejection(PauseCheck.MATERIAL_HISTORY)
    reviewed: dict[str, str] = {}
    from nexus.paper.sec_capture_quiescence import quiesced_operations, read_quiescence

    quiesced = await quiesced_operations(session)
    for operation, events in by_disclosure.items():
        if operation in quiesced:
            if (
                not accept_quiesced_captures
                or len(events) != 1
                or events[0].action != disclosure.CLAIM
            ):
                raise _idle_rejection(PauseCheck.DISCLOSURE_QUIESCENCE)
            closure = await read_quiescence(session, events[0])
            if closure is None or closure.occurred_at > now:
                raise _idle_rejection(PauseCheck.DISCLOSURE_QUIESCENCE)
            continue
        if len(events) == 1 and acknowledged is not None and events[0].id == acknowledged.id:
            continue
        if len(events) != 2:
            raise _idle_rejection(PauseCheck.DISCLOSURE_EVENT_COUNT)
        claim, terminal = events
        if (
            claim.action != disclosure.CLAIM
            or terminal.action != disclosure.RESULT
            or any(terminal.payload.get(k) != v for k, v in claim.payload.items())
            or terminal.payload.get("status") not in {"refreshed", "failed"}
        ):
            raise _idle_rejection(PauseCheck.DISCLOSURE_PAIR)
        await asyncio.sleep(0)
        for event in events:
            canonical = canonical_audit_event(
                AuditChainInput(
                    event_seq=event.event_seq,
                    occurred_at=event.occurred_at,
                    actor_id=event.actor_id,
                    action=event.action,
                    schema_version=event.schema_version,
                    payload=event.payload,
                )
            )
            if (
                event.actor_id != "research-monitor"
                or event.schema_version != disclosure.SCHEMA
                or event.canonical_event != canonical
                or event.event_hash != audit_event_hash(event.previous_hash, canonical)
            ):
                raise _idle_rejection(PauseCheck.DISCLOSURE_AUDIT)
        count = terminal.payload.get("provider_requests")
        if not _valid_request_count(count):
            if (
                continuation_repo_root is None
                or count is not None
                or "provider_requests" not in terminal.payload
            ):
                raise _idle_rejection(PauseCheck.DISCLOSURE_PROVIDER_REQUESTS)
            binding = _original_directory_failure_binding(continuation_repo_root, claim, terminal)
            if binding is None:
                raise ValueError(INVALID)
            for event in (claim, terminal):
                previous = (
                    "0" * 64
                    if event.event_seq == 1
                    else await session.scalar(
                        select(AuditEvent.event_hash).where(
                            AuditEvent.event_seq == event.event_seq - 1
                        )
                    )
                )
                if (
                    event.occurred_at > now
                    or event.chain_version != "audit_jcs_sha256_v1"
                    or previous != event.previous_hash
                ):
                    raise ValueError(INVALID)
            reviewed[binding] = str(terminal.id)
    await require_held_disclosure_closed(session, account)
    if not reviewed:
        return None
    if reviewed.keys() != _REVIEWED_DIRECTORY_FAILURES:
        raise ValueError(INVALID)
    return {
        "proof_version": "sec_directory_failure_closure_v1",
        "archive_sha256": _DIRECTORY_FAILURE_RECEIPT_SHA256,
        "result_bindings": reviewed,
    }
