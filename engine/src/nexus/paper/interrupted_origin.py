"""Bound retired SDK owner behind the first clean v5 monitor stop."""

from datetime import UTC, datetime, timedelta
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.jobs.models import job_input_hash
from nexus.paper.host_probe_state import (
    INVALID,
    AstraIntakeHold,
    MonitorSynthesisAncestry,
    _archived_probe_state,
    _monitor_only_origin_hash,
)

_REVISION = "2eee0a36c4876186173ae2e2881804052ce6dd58"
_LAST = datetime(2026, 12, 21, 17, 50, tzinfo=UTC)


def interrupted_source(root: MonitorSynthesisAncestry) -> bool:
    # Recognize the reviewed incident from the manager archive, never by
    # testing whether the original certificate still exists.
    return root.root_version.endswith(
        "+" + _REVISION
    ) and _LAST <= root.root_exited_at < _LAST + timedelta(minutes=5)


async def bind_interrupted_origin(
    session: AsyncSession,
    *,
    account: UUID,
    source: MonitorSynthesisAncestry,
    monitor: UUID,
    stopped: datetime | None,
    schema: str | None,
    seal: str | None,
    direct: str,
) -> str:
    from nexus.ops.split_exit_evidence import INTERRUPTED, idle_origin, load_idle_exit

    if (
        not interrupted_source(source)
        or schema != "0162_sdk_astra_budget"
        or not seal
        or stopped is None
        or source.root_exited_at >= stopped
        or source.first_activation != monitor
        or source.root_attempt == monitor
        or source.root_attempt != source.parent_source
        or source.root_digest != source.parent_digest
        or source.root_origin != source.parent_origin
        or not source.root_exit_hash
    ):
        raise ValueError(INVALID)
    proof = load_idle_exit(
        account=account,
        attempt=source.root_attempt,
        revision=_REVISION,
        exit_hash=source.root_exit_hash,
        exited_at=source.root_exited_at,
        binding_seal=seal,
    )
    if proof is None or proof.get("contract") != INTERRUPTED:
        raise ValueError(INVALID)
    state = await _archived_probe_state(session, account, source.root_worker)
    if type(state) is not AstraIntakeHold or state.model_dump(mode="json") != proof.get("held"):
        raise ValueError(INVALID)
    # Historical mode checks the old worker's own pulse, quiescences and
    # completed as well as pending late claims, without freezing later jobs.
    parent = await _monitor_only_origin_hash(
        session,
        account_id=account,
        state=state,
        worker=source.root_worker,
        operation_id=source.root_attempt,
        version=source.root_version,
        source_schema=schema,
        exited_at=source.root_exited_at,
        source_is_research=True,
        source_seal=seal,
        source_exit_hash=source.root_exit_hash,
        historical=True,
    )
    if idle_origin(parent, proof) != source.root_origin:
        raise ValueError(INVALID)
    # A result can arrive after its owner exited even for a timely claim.
    late = await session.scalar(
        text("""
        SELECT EXISTS (
          SELECT FROM audit_events r
          WHERE r.action='research.monitor.disclosure_refresh_result'
            AND r.occurred_at > :exited
            AND r.payload->>'account_id' = :account
            AND (r.payload->'managed_capture'->>'activation' = :owner
              OR r.payload->'managed_capture'->>'worker' = :worker
              OR r.payload->>'restricted_worker' = :worker
              OR r.payload->>'operation_id' IN (
                 SELECT c.payload->>'operation_id' FROM audit_events c
                 WHERE c.action='research.monitor.disclosure_refresh_claimed'
                   AND c.payload->>'account_id' = :account
                   AND (c.payload->'managed_capture'->>'activation' = :owner
                     OR c.payload->'managed_capture'->>'worker' = :worker
                     OR c.payload->>'restricted_worker' = :worker)
              ))
        )
        """),
        {
            "exited": source.root_exited_at,
            "account": str(account),
            "owner": str(source.root_attempt),
            "worker": source.root_worker,
        },
    )
    if late is not False:
        raise ValueError(INVALID)
    return job_input_hash(
        {
            "monitor_origin": direct,
            "interrupted_origin": source.root_origin,
            "archive": source.root_digest,
            "consumer": str(monitor),
        }
    )
