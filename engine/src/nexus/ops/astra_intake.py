"""Pre-dispatch SDK denials belong to research, not to the observation clock."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from nexus.agents import astra_sdk_runtime as runtime
from nexus.ops.astra_subscription import _confirmation, refresh_subscription
from nexus.paper.host_probe_state import (
    ASTRA_SCHEMA,
    INVALID,
    RESEARCH_SCHEMA,
    AstraIntakeHold,
    ResearchOnlyState,
    _store_state,
    latest_probe_state,
    split_admission_paused,
    verify_research_only_binding,
)
from nexus.paper.manual_host_exit import host_drain_scope
from nexus.paper.target_service import lock_portfolio_account
from nexus.settings import EngineSettings

NO_RELOAD = "ASTRA_NO_RELOAD_UNCONFIRMED"
SUBSCRIPTION = "ASTRA_SUBSCRIPTION_UNCONFIRMED"


class AdmissionDenied(ValueError):
    """Created only by the read-only probe before any business action."""


async def check_admission(
    settings: EngineSettings,
    probe: Callable[[EngineSettings], Awaitable[None]] = refresh_subscription,
) -> None:
    with host_drain_scope() as drain:
        try:
            await probe(settings)
        except ValueError as error:
            if not drain.confirmed:
                runtime.invalidate_allowance()
                raise RuntimeError("ASTRA_PROBE_EXIT_UNCONFIRMED") from None
            if error.args in ((NO_RELOAD,), (SUBSCRIPTION,)):
                raise AdmissionDenied(*error.args) from None
            raise
        if not drain.confirmed:
            runtime.invalidate_allowance()
            raise RuntimeError("ASTRA_PROBE_EXIT_UNCONFIRMED")


def local_confirmation() -> runtime.NoReloadConfirmation | None:
    """Offline status only. Never describes the current remote switch or grants access."""
    try:
        return _confirmation()[0]
    except ValueError:
        return None


@dataclass
class Intake:
    account: UUID
    worker: str
    started: datetime
    version: str
    settings: EngineSettings = field(repr=False)
    held: AstraIntakeHold | None = field(default=None, repr=False)
    attempted: datetime | None = None
    verified: runtime.NoReloadConfirmation | None = field(default=None, init=False, repr=False)

    async def _current(self, db: AsyncSession) -> ResearchOnlyState:
        state = await latest_probe_state(db, self.account)
        if (
            not isinstance(state, ResearchOnlyState)
            or state.worker != self.worker
            or state.started != self.started.astimezone(UTC).isoformat()
            or state.version != self.version
        ):
            raise ValueError(INVALID)
        await verify_research_only_binding(db, state)
        return state

    async def publish(
        self,
        factory: async_sessionmaker[AsyncSession],
        *,
        reason: str | None,
        new_slot: bool = False,
        verified: runtime.NoReloadConfirmation | None = None,
    ) -> None:
        """Serialize with claims and the final send fence. Never infer commit on disconnect."""
        async with factory.begin() as db:
            await lock_portfolio_account(db, self.account)
            old = await self._current(db)
            now = await db.scalar(select(func.clock_timestamp()))
            if not isinstance(now, datetime):
                raise ValueError(INVALID)
            expected: ResearchOnlyState
            if reason is not None:
                if (
                    self.held
                    or type(old) is not ResearchOnlyState
                    or old.consecutive
                    or old.pause_outcome
                ):
                    raise ValueError(INVALID)
                expected = AstraIntakeHold.model_validate(
                    {
                        **old.model_dump(),
                        "prior": old,
                        "total": old.total + 1,
                        "consecutive": 1,
                        "stage": "astra_admission",
                        "reason": reason,
                        "held_at": now.astimezone(UTC).isoformat(),
                        "next_slot_only": new_slot,
                    }
                )
            else:
                if (
                    not isinstance(old, AstraIntakeHold)
                    or old != self.held
                    or not old.next_slot_only
                    or verified is None
                    or verified != local_confirmation()
                    or verified.observed_at != self.attempted
                    or not datetime.fromisoformat(old.held_at) < verified.observed_at <= now
                    or not verified.covers(now.timestamp())
                ):
                    raise ValueError(INVALID)
                expected = old.prior
            await _store_state(
                db,
                self.account,
                expected,
                ASTRA_SCHEMA if reason else RESEARCH_SCHEMA,
                same=True,
                expected=old,
            )
            # A child may have queued before revocation. Check again while
            # holding the exclusive marker fence, before committing a hold or release.
            if split_admission_paused(old) or split_admission_paused(expected):
                from nexus.ops.split_process import require_executor

                require_executor(old.split_identity)
        async with factory.begin() as db:
            if await self._current(db) != expected:
                raise ValueError(INVALID)
        self.held = expected if isinstance(expected, AstraIntakeHold) else None

    def new_observation(self, slot: datetime) -> bool:
        if not self.held or not self.held.next_slot_only:
            return False
        cutoff = datetime.fromisoformat(self.held.held_at)
        if slot <= cutoff:
            return False
        proof = local_confirmation()
        return proof is not None and proof.observed_at > (self.attempted or cutoff)

    async def change(self, *, reason: str | None, new_slot: bool = False) -> None:
        from nexus.persistence.session import session_factory

        factory = session_factory(self.settings)
        try:
            await self.publish(factory, reason=reason, new_slot=new_slot, verified=self.verified)
        finally:
            self.verified = None
            await factory.kw["bind"].dispose()

    async def recheck(self) -> None:
        """At most one account check per fresh observation, never a model turn."""
        settings = self.settings
        proof = local_confirmation()
        if (
            not self.held
            or not self.held.next_slot_only
            or not proof
            or proof.observed_at <= (self.attempted or datetime.fromisoformat(self.held.held_at))
        ):
            return None
        self.attempted = proof.observed_at
        try:
            await check_admission(settings)
            runtime.require_included_subscription(settings, datetime.now(UTC))
            if runtime.require_no_reload() == proof and local_confirmation() == proof:
                self.verified = proof
        except AdmissionDenied:
            return
        except ValueError as error:
            # A changed local file after the successful probe never releases the hold.
            if error.args not in ((NO_RELOAD,), (SUBSCRIPTION,)):
                raise
            return
        finally:
            runtime.invalidate_allowance()
        return None
