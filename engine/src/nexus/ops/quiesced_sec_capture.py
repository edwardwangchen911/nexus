"""Close one ordinary SEC execution using the original managed exit."""

import asyncio
import json
import os
import re
import stat
import subprocess
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.api.durable_sec_collection import read_saved_sec_collection
from nexus.monitoring.storage import lock_security
from nexus.paper.host_probe_state import ResearchOnlyState, latest_probe_state
from nexus.paper.sec_capture_close import BLOCKED
from nexus.paper.sec_capture_quiescence import (
    POLICY,
    append_quiescence,
    check_digest,
    lock_capture_outcome,
    ordinary_capture_bucket,
    original_markers,
    read_quiescence,
    require_no_capture_after_owner_exits,
    unique_unprojected_snapshot,
)
from nexus.paper.target_service import try_lock_portfolio_account
from nexus.persistence.migrations import CURRENT_MIGRATION_HEAD, SCHEMA_ADMISSION_LOCK_KEY
from nexus.persistence.models.runtime import AuditEvent, WorkerHeartbeat
from nexus.persistence.models.sec_monitor import SecDiscoveryCheck, SecMonitorRule
from nexus.persistence.session import session_factory
from nexus.research.durable_sec_index_storage import read_durable_index_capture
from nexus.research.sec_exhibit_storage import _read_identity, configured_exhibit_store
from nexus.settings import EngineSettings


def require_capture_processes_quiescent() -> None:
    """Check for the old loop or independent SEC entry without logging arguments."""
    rows = subprocess.run(
        ("/bin/ps", "-axww", "-o", "pid=,command="),
        capture_output=True,
        text=True,
        check=True,
        timeout=5,
    ).stdout
    if not rows.strip():
        raise ValueError(BLOCKED)
    for row in rows.splitlines():
        parts = row.strip().split(None, 1)
        if len(parts) != 2 or not parts[0].isdigit():
            raise ValueError(BLOCKED)
        pid, command = parts
        if int(pid) == os.getpid():
            continue
        if re.search(
            r"(?:^|[ /])(?:nexus-engine-research-monitor|nexus-engine-agent-paper-loop|"
            r"nexus\.ops\.(?:research_monitor|agent_paper_loop|durable_sec_index_local))"
            r"(?:$|\s)",
            command,
        ):
            raise ValueError(BLOCKED)


def _identity(info: os.stat_result) -> tuple[int, ...]:
    return (
        info.st_dev,
        info.st_ino,
        info.st_size,
        info.st_mtime_ns,
        info.st_ctime_ns,
        info.st_uid,
        info.st_mode,
        info.st_nlink,
    )


def _archive(
    folder: Path, names: tuple[str, ...]
) -> tuple[dict[str, tuple[int, ...]], dict[str, str]]:
    if folder.resolve(strict=True) != folder:
        raise ValueError(BLOCKED)
    descriptor = os.open(folder, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        directory = os.fstat(descriptor)
        if directory.st_uid != os.getuid() or stat.S_IMODE(directory.st_mode) != 0o700:
            raise ValueError(BLOCKED)
        identities = {"": _identity(directory)}
        hashes = {}
        for name in names:
            fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=descriptor)
            with os.fdopen(fd, "rb") as stream:
                info = os.fstat(stream.fileno())
                if (
                    not stat.S_ISREG(info.st_mode)
                    or info.st_uid != os.getuid()
                    or stat.S_IMODE(info.st_mode) != 0o600
                    or info.st_nlink != 1
                    or not 0 < info.st_size <= 8 * 1024 * 1024
                ):
                    raise ValueError(BLOCKED)
                body = stream.read(info.st_size + 1)
                if len(body) != info.st_size or _identity(os.fstat(stream.fileno())) != _identity(
                    info
                ):
                    raise ValueError(BLOCKED)
            identities[name] = _identity(info)
            hashes[name] = sha256(body).hexdigest()
            if name == "result.json":
                summary = json.loads(body)
                if (
                    not isinstance(summary, dict)
                    or summary.get("status") != "archived"
                    or summary.get("authority_registered") is not False
                    or summary.get("execution_locked") is not True
                    or type(summary.get("requests")) is not int
                ):
                    raise ValueError(BLOCKED)
        return identities, hashes
    finally:
        os.close(descriptor)


def _verify_archive_state(folder: Path, identities: dict[str, tuple[int, ...]]) -> None:
    if folder.resolve(strict=True) != folder or any(
        _identity((folder / name).lstat()) != identity for name, identity in identities.items()
    ):
        raise ValueError(BLOCKED)


async def _no_other_writes(session: AsyncSession) -> None:
    await session.execute(text("SELECT pg_stat_clear_snapshot()"))
    if (
        await session.scalar(
            text("""
        SELECT EXISTS (
            SELECT FROM pg_stat_activity
            WHERE datname=current_database() AND pid<>pg_backend_pid()
              AND backend_type='client backend'
              AND (xact_start IS NOT NULL OR state IS DISTINCT FROM 'idle')
        ) OR EXISTS (
            SELECT FROM pg_prepared_xacts WHERE database=current_database()
        ) OR EXISTS (
            SELECT FROM outbox_delivery_attempts WHERE outcome='delivering'
        )
    """)
        )
        is not False
    ):
        raise ValueError(BLOCKED)


async def _source(
    session: AsyncSession,
    settings: EngineSettings,
    account: UUID,
    attempt: dict[str, object],
    exited: datetime,
    operation: UUID,
    *,
    clean_stop: bool = False,
) -> tuple[AuditEvent, AuditEvent | None, SecMonitorRule, SecDiscoveryCheck | None]:
    from nexus.ops.agent_paper_loop import agent_paper_host_identity

    claim, result = await original_markers(session, str(operation))
    slot = ordinary_capture_bucket(claim, account)
    revision = str(attempt["revision"])
    attempt_id = str(attempt["id"])
    worker, version = agent_paper_host_identity(
        settings.model_copy(update={"release_revision": revision}),
        worker_id=f"agent-paper-loop-{attempt_id}",
        account_id=account,
    )
    state = await latest_probe_state(session, account)
    heartbeat = await session.scalar(
        select(WorkerHeartbeat)
        .where(
            WorkerHeartbeat.queue == "agent_paper",
            WorkerHeartbeat.worker_id == worker,
        )
        .execution_options(populate_existing=True)
    )
    if (
        not isinstance(state, ResearchOnlyState)
        or (state.operation_id, state.worker, state.version, state.sealed_history)
        != (attempt_id, worker, version, attempt["clean_monitor_seal"])
        or heartbeat is None
        or heartbeat.process_version != version
        or heartbeat.migration_head != CURRENT_MIGRATION_HEAD
        or heartbeat.started_at != datetime.fromisoformat(state.started)
        or not heartbeat.started_at <= claim.occurred_at < exited
        or not heartbeat.started_at <= heartbeat.seen_at < exited
    ):
        raise ValueError(BLOCKED)
    if clean_stop and (
        type(state) is not ResearchOnlyState
        or state.pause_outcome
        or "managed_capture" not in claim.payload
    ):
        raise ValueError(BLOCKED)
    if "managed_capture" in claim.payload and claim.payload["managed_capture"] != {
        "activation": attempt_id,
        "worker": worker,
        "started_at": state.started,
        "process_version": version,
    }:
        raise ValueError(BLOCKED)
    rule = await session.get(SecMonitorRule, UUID(str(claim.payload["rule_id"])))
    if rule is None or (str(rule.account_id), str(rule.instrument_id), rule.issuer_cik) != (
        str(account),
        claim.payload["instrument_id"],
        claim.payload["issuer_cik"],
    ):
        raise ValueError(BLOCKED)
    if clean_stop and result is not None:
        raise ValueError(BLOCKED)
    if result is not None:
        now = await session.scalar(text("SELECT clock_timestamp()"))
        if not isinstance(now, datetime):
            raise ValueError(BLOCKED)
        archived = await read_saved_sec_collection(session, rule, now=now, scheduled_at=slot)
        if archived is None or archived.view.status not in {"archived", "failed"}:
            raise ValueError(BLOCKED)
        return claim, result, rule, None
    check = await session.scalar(
        select(SecDiscoveryCheck)
        .where(
            SecDiscoveryCheck.rule_id == rule.id,
            SecDiscoveryCheck.scheduled_at == slot,
        )
        .execution_options(populate_existing=True)
    )
    if clean_stop and check is None:
        raise ValueError(BLOCKED)
    if check is not None and (
        check.capture_id is None
        or not (claim.occurred_at <= check.checked_at < min(slot + timedelta(minutes=5), exited))
    ):
        raise ValueError(BLOCKED)
    return claim, result, rule, check


def _check_facts(check: SecDiscoveryCheck) -> tuple[object, ...]:
    if "observation_receipt_id" in check.observation:
        raise ValueError(BLOCKED)
    return (
        check.id,
        check.capture_id,
        check.rule_id,
        check.scheduled_at,
        check.checked_at,
        check.result,
        check.coverage,
        check.observation,
        check.reason,
    )


async def quiesce_capture(
    settings: EngineSettings,
    root: Path,
    operation: UUID,
    *,
    attempt: dict[str, object],
    exited: datetime,
    exit_hash: str,
    revalidate: Callable[[], None],
    check_only: bool,
    clean_stop: bool = False,
) -> dict[str, object]:
    """Valid only with continuous local maintenance and lifecycle locks."""
    account = settings.agent_paper_account_id
    if (
        account is None
        or urlsplit(settings.object_store_endpoint or "").hostname
        not in {
            "localhost",
            "127.0.0.1",
            "::1",
        }
        or re.fullmatch(r"[a-f0-9]{64}", exit_hash) is None
    ):
        raise ValueError(BLOCKED)
    from nexus.ops.agent_paper_once import _validate_local_database

    _validate_local_database(settings.database_url)
    factory = session_factory(settings)
    commit_started = False
    expected: AuditEvent | None = None
    try:
        async with asyncio.timeout(15), factory.begin() as reader:
            await reader.execute(text("SET TRANSACTION READ ONLY"))
            claim, result, rule, check = await _source(
                reader, settings, account, attempt, exited, operation, clean_stop=clean_stop
            )
            if result is None:
                if check is not None and (
                    check.result != "unknown"
                    or check.coverage not in {"partial", "unknown"}
                    or check.capture_id is None
                ):
                    raise ValueError(BLOCKED)
                check_facts = None if check is None else _check_facts(check)
                now = await reader.scalar(text("SELECT clock_timestamp()"))
                if not isinstance(now, datetime):
                    raise ValueError(BLOCKED)
                folder = (
                    root
                    / ".secrets/research-monitor-collections"
                    / f"index-{rule.issuer_cik}-{operation}"
                )
                if claim.payload["archive_dir"] != str(folder):
                    raise ValueError(BLOCKED)
                store = configured_exhibit_store(reader)
                if check is None:
                    sources = [
                        p.name
                        for p in folder.iterdir()
                        if re.fullmatch(r"[A-Z0-9.\-]+-submissions.json", p.name)
                    ]
                    if len(sources) != 1:
                        raise ValueError(BLOCKED)
                    raw_names = (
                        "directory.json",
                        "directory-receipt.json",
                        sources[0],
                        sources[0].removesuffix(".json") + "-receipt.json",
                    )
                    _, raw_hashes = _archive(folder, (*raw_names, "result.json"))
                    original = await unique_unprojected_snapshot(reader, claim, raw_hashes, exited)
                    snapshot_id = original.id
                else:
                    assert check.capture_id is not None
                    snapshot_id = check.capture_id
                _, capture = await read_durable_index_capture(
                    reader,
                    store,
                    snapshot_id=snapshot_id,
                    as_of=now,
                )
                snapshot_rev = sha256(capture.canonical()).hexdigest()
                if (
                    capture.index.issuer_cik != rule.issuer_cik
                    or capture.index.instrument_id != rule.instrument_id
                    or str(capture.index.identity_snapshot_id)
                    != claim.payload["identity_snapshot_id"]
                    or (
                        check is None
                        and capture.index.received_at
                        >= min(
                            ordinary_capture_bucket(claim, account) + timedelta(minutes=5), exited
                        )
                    )
                    or not claim.occurred_at
                    <= capture.index.received_at
                    <= (
                        min(ordinary_capture_bucket(claim, account) + timedelta(minutes=5), exited)
                        if check is None
                        else check.checked_at
                    )
                ):
                    raise ValueError(BLOCKED)
                identity = await _read_identity(
                    reader, store, snapshot_id=capture.index.identity_snapshot_id, as_of=now
                )
                symbol = identity.identity.symbol
                if re.fullmatch(r"[A-Z0-9.\-]+", symbol) is None:
                    raise ValueError(BLOCKED)
                names = (
                    "directory.json",
                    "directory-receipt.json",
                    f"{symbol}-submissions.json",
                    f"{symbol}-submissions-receipt.json",
                )
                identities, hashes = _archive(folder, (*names, "result.json"))
                if tuple(hashes[name] for name in names) != tuple(
                    item.sha256 for item in capture.originals
                ):
                    raise ValueError(BLOCKED)

        revalidate()
        async with asyncio.timeout(10), factory.begin() as session:
            await session.execute(text("SET LOCAL statement_timeout='5s'"))
            await session.execute(text("SET LOCAL lock_timeout='1s'"))
            if (
                await session.scalar(
                    text("SELECT pg_try_advisory_xact_lock_shared(hashtextextended(:key,0))"),
                    {"key": SCHEMA_ADMISSION_LOCK_KEY},
                )
                is not True
            ):
                raise ValueError(BLOCKED)
            await session.execute(text("LOCK TABLE public.alembic_version IN SHARE MODE"))
            if await session.scalar(
                text("SELECT version_num FROM alembic_version")
            ) != CURRENT_MIGRATION_HEAD or not await try_lock_portfolio_account(session, account):
                raise ValueError(BLOCKED)
            await lock_security(session, account_id=account, instrument_id=rule.instrument_id)
            await lock_capture_outcome(session, str(operation))
            current, terminal, _, current_check = await _source(
                session, settings, account, attempt, exited, operation, clean_stop=clean_stop
            )
            if current.event_hash != claim.event_hash:
                raise ValueError(BLOCKED)
            prior = await read_quiescence(session, current)
            if terminal is not None:
                return {"status": "original_capture_result_confirmed", "audit_id": str(terminal.id)}
            for key in (
                f"sec-index-current:{rule.instrument_id}",
                f"sec-durable-index:{rule.instrument_id}:{hashes[names[-1]]}",
            ):
                if (
                    await session.scalar(
                        text("SELECT pg_try_advisory_xact_lock(hashtextextended(:key,0))"),
                        {"key": key},
                    )
                    is not True
                ):
                    raise ValueError(BLOCKED)
            # Re-read after the final source locks: the earlier ORM object may
            # predate a writer that committed while these locks were acquired.
            current, terminal, _, current_check = await _source(
                session, settings, account, attempt, exited, operation, clean_stop=clean_stop
            )
            if terminal is not None or current.event_hash != claim.event_hash:
                raise ValueError(BLOCKED)
            if (
                result is not None
                or (None if current_check is None else _check_facts(current_check)) != check_facts
            ):
                raise ValueError(BLOCKED)
            from nexus.persistence.models.data import DataSnapshot

            stored = await session.get(DataSnapshot, snapshot_id, populate_existing=True)
            if stored is None or stored.revision != snapshot_rev:
                raise ValueError(BLOCKED)
            if clean_stop:
                managed = current.payload["managed_capture"]
                if not isinstance(managed, dict):
                    raise ValueError(BLOCKED)
                await require_no_capture_after_owner_exits(
                    session, account, ((managed["worker"], UUID(managed["activation"]), exited),)
                )
            await _no_other_writes(session)
            _verify_archive_state(folder, identities)
            now = await session.scalar(text("SELECT clock_timestamp()"))
            if not isinstance(now, datetime) or now < max(
                exited,
                ordinary_capture_bucket(claim, account) + timedelta(minutes=5),
                capture.index.received_at + timedelta(minutes=5),
            ):
                raise ValueError(BLOCKED)
            evidence = {
                "source_attempt": str(attempt["id"]),
                "source_seal": attempt["clean_monitor_seal"],
                "exit_at": exited.astimezone(UTC).isoformat(),
                "exit_hash": exit_hash,
                "producer": claim.payload.get("managed_capture", "unattributed"),
                "snapshot_id": str(snapshot_id),
                "snapshot_revision": snapshot_rev,
                "originals": hashes,
                **(
                    {"projection": "absent"}
                    if check is None
                    else {"check_id": str(check.id), "check_hash": check_digest(check)}
                ),
                "policy": POLICY,
            }
            expected = await append_quiescence(
                session, current, evidence, now=now, check_only=check_only
            )
            revalidate()
            _verify_archive_state(folder, identities)
            await _no_other_writes(session)
            commit_started = not check_only and prior is None
        if check_only:
            return {
                "status": "capture_quiescence_eligible",
                "audit_id": None if prior is None else str(prior.id),
            }
    except Exception:
        if not commit_started or expected is None:
            raise
        # Confirm the identical audit below after the connection exits. Do not
        # issue another write if the first commit acknowledgement was lost.
    finally:
        await factory.kw["bind"].dispose()

    reader_factory = session_factory(settings)
    try:
        async with asyncio.timeout(5), reader_factory.begin() as reader:
            await lock_capture_outcome(reader, str(operation))
            confirmed = await read_quiescence(reader, claim)
            if expected is None or confirmed is None or confirmed.event_hash != expected.event_hash:
                raise ValueError("SEC_CAPTURE_QUIESCENCE_COMMIT_UNCONFIRMED")
            return {"status": "capture_quiesced", "audit_id": str(confirmed.id)}
    finally:
        await reader_factory.kw["bind"].dispose()
