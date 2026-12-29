"""New-send permission only; never used by observation, usage verification or cleanup."""

from asyncio import get_running_loop
from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack
from typing import Any
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.monitoring.durable_sec_send_inputs import verify_send_inputs
from nexus.settings import EngineSettings


async def durable_batch(session: AsyncSession, run_id: UUID) -> UUID | None:
    present = await session.scalar(
        text("SELECT to_regclass('public.sec_event_research_bindings') IS NOT NULL")
    )
    if not present:
        return None
    value = await session.scalar(
        text(
            "SELECT m.batch_id FROM public.research_monitor_increments m "
            "JOIN public.research_monitor_batches b ON b.id=m.batch_id "
            "WHERE m.run_id=:run AND b.routing_version='durable_research_v2'"
        ),
        {"run": run_id},
    )
    if value is not None and not isinstance(value, UUID):
        raise ValueError("SEC_RESEARCH_PERMISSION_INVALID")
    return value


async def has_sec_dependencies(session: AsyncSession, run_id: UUID) -> bool:
    present = await session.scalar(
        text("SELECT to_regclass('public.sec_monitor_rules') IS NOT NULL")
    )
    if not present:
        return False
    result = await session.scalar(
        text("SELECT public.sec_research_run_has_dependencies(:run)"), {"run": run_id}
    )
    if type(result) is not bool:
        raise ValueError("SEC_RESEARCH_PERMISSION_INVALID")
    return result


async def require_new_send(session: AsyncSession, run_id: UUID) -> bool:
    if not await has_sec_dependencies(session, run_id):
        return False
    try:
        await session.execute(
            text("SELECT public.sec_research_require_send_run(:run)"), {"run": run_id}
        )
        await verify_send_inputs(session, run_id)
    except DBAPIError as error:
        code = getattr(error.orig, "sqlstate", None)
        if code in {"23514", "55P03"}:
            raise ValueError(
                "SEC_RESEARCH_PERMISSION_BUSY"
                if code == "55P03"
                else "SEC_RESEARCH_PERMISSION_INVALID"
            ) from None
        raise
    return True


class SecRequestFence:
    """Hold request-send locks until headers, before observation or budget verification."""

    def __init__(
        self,
        factory: Any,
        run_id: UUID | None,
        *,
        account_id: UUID | None = None,
        price_check: Callable[[AsyncSession], Awaitable[None]] | None = None,
        native_research: bool = False,
        dispatch_guard: Callable[[], None] | None = None,
        turn_settings: EngineSettings | None = None,
    ):
        self.factory, self.run_id = factory, run_id
        self.account_id = account_id
        self.price_check = price_check
        self.native_research = native_research
        self.dispatch_guard = dispatch_guard
        self._turn_settings = turn_settings
        self._turn = AsyncExitStack()
        self._independent_scope: UUID | None = None
        self.session: AsyncSession | None = None
        self.work_deadline: float | None = None

    async def _validate(self, session: AsyncSession) -> bool:
        from nexus.monitoring.original_occupancy import require_for_account_send, require_for_send

        if self.native_research:
            from nexus.paper.independent_unknown_acceptance import (
                require_independent_execution_open,
            )

            if self.run_id is not None:
                # A sibling may be committing its observation under FOR UPDATE.
                # Wait within the existing send deadline and check the locked row.
                result = await session.execute(
                    text(
                        "SELECT r.scope_id, s.stopped FROM research_stage_route r "
                        "JOIN research_stage_scope s ON s.id=r.scope_id "
                        "WHERE r.run_id=:run AND r.kind='independent' FOR SHARE OF s"
                    ),
                    {"run": self.run_id},
                )
                self._require_deadline()
                scope = result.one_or_none()
                if self._independent_scope is not None and (
                    scope is None or scope[0] != self._independent_scope
                ):
                    raise ValueError("PLATFORM_NATIVE_ROUTE_INVALID")
                if scope is not None:
                    original_request, stopped = scope
                    self._independent_scope = original_request
                    if stopped:
                        raise ValueError("PLATFORM_NATIVE_ROUTE_INVALID")
                    await require_independent_execution_open(session, request_id=original_request)
        if self.price_check is not None:
            await self.price_check(session)
        if self.run_id is None:
            return await require_for_account_send(session, self.account_id, fenced_transport=True)
        occupancy = await require_for_send(
            session, self.run_id, fenced_transport=True, hold_original=True
        )
        sec = await require_new_send(session, self.run_id)
        return sec or occupancy

    async def acquire(self, request: Any) -> None:
        from nexus.agents.research_stages.routes import stage_send_account
        from nexus.paper.account_transaction_turn import account_transaction_turn
        from nexus.paper.host_probe_state import check_host_send_state, require_host_send

        try:
            # Formal and incremental native calls pin the same old jobs as
            # authorization. Queue before taking any DB resources, through
            # request headers only. The response does not own the turn.
            if self._turn_settings is not None:
                await self._turn.enter_async_context(account_transaction_turn(self._turn_settings))
                self._require_deadline()
            session = self.factory()
            self.session = session
            await session.begin()
            active = await self._validate(session)
            account = (
                self.account_id
                if self.run_id is None
                else await stage_send_account(session, self.run_id)
            )
            if account is not None:
                await require_host_send(session, account, native_research=self.native_research)
            if not active and account is None and self.price_check is None:
                await self.release()
                return
            original = request.extensions.get("trace")
            request_method = getattr(request, "method", None)
            proxy_connect_headers = False

            async def traced(name: str, info: dict[str, Any]) -> None:
                nonlocal proxy_connect_headers
                # Run other hooks before the final permission/deadline boundary.
                try:
                    if original is not None:
                        await original(name, info)
                finally:
                    if name in {
                        "http11.send_request_headers.complete",
                        "http2.send_request_headers.complete",
                        "http11.send_request_headers.failed",
                        "http2.send_request_headers.failed",
                    }:
                        if not proxy_connect_headers or name.endswith(".failed"):
                            await self.release()
                        elif self._independent_scope is not None:
                            # The tunnel is open. No model bytes until the next
                            # headers.started, which reacquires every permission.
                            await session.rollback()
                if name == "connection.connect_tcp.started" and self._independent_scope is not None:
                    # Only a traced native connection may release the fence.
                    # Other transports keep their original transaction.
                    await session.rollback()
                if name in {
                    "http11.send_request_headers.started",
                    "http2.send_request_headers.started",
                }:
                    # httpcore shares this trace with the proxy's CONNECT.
                    # Only the application request leaves the send fence.
                    proxy_connect_headers = (
                        request_method not in ("CONNECT", b"CONNECT")
                        and getattr(info.get("request"), "method", None) == b"CONNECT"
                    )
                    if self.session is None:
                        raise ValueError("SEC_RESEARCH_PERMISSION_INVALID")
                    self._require_deadline()
                    fresh = self._independent_scope is not None and not session.in_transaction()
                    if fresh:
                        await session.begin()
                    await self._validate(session)
                    if fresh:
                        if (
                            self.run_id is None
                            or account is None
                            or (await stage_send_account(session, self.run_id) != account)
                        ):
                            raise ValueError("PLATFORM_NATIVE_ROUTE_INVALID")
                        await require_host_send(session, account, native_research=True)
                    elif account is not None:
                        await check_host_send_state(
                            session, account, native_research=self.native_research
                        )
                    if self._independent_scope is not None and self.dispatch_guard is not None:
                        self.dispatch_guard()
                    self._require_deadline()

            request.extensions["trace"] = traced
        except BaseException:
            await self.release()
            raise

    def _require_deadline(self) -> None:
        if self.work_deadline is not None and get_running_loop().time() >= self.work_deadline:
            raise TimeoutError("RESPONSES_WORK_DEADLINE")

    async def release(self) -> None:
        session, self.session = self.session, None
        try:
            if session is not None:
                try:
                    await session.rollback()
                finally:
                    await session.close()
        finally:
            await self._turn.aclose()
