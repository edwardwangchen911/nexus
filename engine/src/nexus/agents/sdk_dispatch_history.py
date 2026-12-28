"""Short-lived readback inside an existing SDK submission fence."""

from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession


async def recheck_sdk_dispatch(session: AsyncSession, *, account: UUID) -> None:
    from nexus.paper.sdk_crossday import pin_dispatch_scope, require_dispatch_clear

    # Keep old jobs and their audit keys pinned in the outer send transaction.
    # The shared portfolio, budget and audit-chain locks are only for readback.
    await pin_dispatch_scope(session, account=account)
    async with session.begin_nested() as proof:
        await require_dispatch_clear(session, account=account)
        await proof.rollback()
