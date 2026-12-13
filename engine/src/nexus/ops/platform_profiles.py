"""Normal local Sol price observation, profile registration and historical inspection.

Public price checks use an unauthenticated documentation request. Existing
profile registration still uses the operator's archived document. No model
credential access, research creation or budget release.
"""

import argparse
import asyncio
import json
from pathlib import Path
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import make_url

from nexus.agents.platform_pricing import sol_price_record
from nexus.agents.platform_profile import (
    read_sol_business_profile,
    register_sol_business_profile,
    sol_business_units_version,
)
from nexus.agents.platform_schema import (
    COMPACT_PLATFORM_UNITS_VERSION,
    CURRENT_PLATFORM_UNITS_VERSION,
)
from nexus.ops.openai_local import local_settings
from nexus.ops.platform_credentials import _private_bytes
from nexus.ops.sol_pricing_refresh import (
    _utc_database_clock,
    read_sol_pricing_status,
    refresh_sol_prices,
)
from nexus.persistence.session import session_factory


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("PLATFORM_PRICE_RECORD_INVALID")
        result[key] = value
    return result


async def profile_command(root: Path, args: argparse.Namespace) -> dict[str, object]:
    settings = local_settings(root, load_model_key=False)
    if settings.database_url is None:
        raise ValueError("PLATFORM_PROFILE_LOCAL_DATABASE_REQUIRED")
    url = make_url(settings.database_url)
    if url.host not in {"127.0.0.1", "localhost", "::1"} or set(url.query) & {
        "host",
        "hostaddr",
        "port",
        "dsn",
        "database",
        "dbname",
    }:
        raise ValueError("PLATFORM_PROFILE_LOCAL_DATABASE_REQUIRED")
    if args.action in {"refresh-sol-prices", "inspect-sol-prices"}:
        factory = session_factory(settings)
        try:
            if args.action == "refresh-sol-prices":
                return await refresh_sol_prices(factory)
            async with factory.begin() as session:
                await session.execute(text("SET TRANSACTION READ ONLY"))
                now = await _utc_database_clock(session)
                return (await read_sol_pricing_status(session, now=now)).model_dump(mode="json")
        finally:
            await factory.kw["bind"].dispose()
    inspecting = args.action == "inspect-sol-profile"
    record, source = None, b""
    if not inspecting and args.action != "register-astra-profile":
        record = sol_price_record(
            json.loads(_private_bytes(args.price_record, 16 * 1024), object_pairs_hook=_unique)
        )
        source = _private_bytes(args.source_evidence, 2 * 1024 * 1024)
    factory = session_factory(settings)
    receipt: dict[str, object] = {
        "inspection_only": inspecting,
        "dispatch_authority": False,
        "model_requests": 0,
        "provider_requests": 0,
        "execution_locked": True,
    }
    committed = False
    try:
        async with factory() as session:
            transaction = await session.begin()
            if inspecting:
                await session.execute(text("SET TRANSACTION READ ONLY"))
            await session.execute(text("SET LOCAL statement_timeout='5s'"))
            await session.execute(text("SET LOCAL lock_timeout='1s'"))
            if inspecting:
                model = await read_sol_business_profile(
                    session, model_config_id=args.model_config_id
                )
                receipt["database_writes"] = 0
            elif args.action == "register-astra-profile":
                from nexus.agents.astra_profile import register_astra_profile

                model = await register_astra_profile(session)
                receipt["registration_requested"] = True
            else:
                model = await register_sol_business_profile(
                    session,
                    price_record=record,
                    source_evidence=source,
                    units_version=(
                        COMPACT_PLATFORM_UNITS_VERSION
                        if args.output_format == "compact-v3"
                        else CURRENT_PLATFORM_UNITS_VERSION
                    ),
                )
                receipt["registration_requested"] = True
            receipt["status"] = "profile_not_registered" if model is None else "profile_registered"
            if model is not None:
                receipt.update(
                    model_config_id=str(model.id),
                    config_hash=model.config_hash,
                    version=model.version,
                    model=model.model_id,
                    output_format=(
                        "compact-v3"
                        if sol_business_units_version(model) == COMPACT_PLATFORM_UNITS_VERSION
                        else "structured-v2"
                    ),
                )
            try:
                await transaction.commit()
            except BaseException:
                if inspecting:
                    raise
                # Keep the prepared receipt so the only follow-up is exact-ID
                # readback. Do not renew, retry or report this as a rejection.
                receipt.update(
                    status="unknown", code="PLATFORM_PROFILE_REGISTRATION_RESULT_UNKNOWN"
                )
            else:
                committed = True
            return receipt
    except BaseException:
        if inspecting or not (committed or receipt.get("status") == "unknown"):
            raise
        receipt["cleanup_code"] = "PLATFORM_PROFILE_CONNECTION_CLEANUP_UNCONFIRMED"
        return receipt
    finally:
        try:
            async with asyncio.timeout(1):
                await factory.kw["bind"].dispose()
        except BaseException:
            if inspecting or not (committed or receipt.get("status") == "unknown"):
                raise
            receipt["cleanup_code"] = "PLATFORM_PROFILE_CONNECTION_CLEANUP_UNCONFIRMED"
