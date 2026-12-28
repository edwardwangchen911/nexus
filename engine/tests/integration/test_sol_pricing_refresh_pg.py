"""Official-price observations never change a model binding or reserve funds."""

import asyncio
import hashlib
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from helpers.durable_test_clock import DisposableClock
from integration.test_integrations_api import _headers, _settings
from nexus.agents import sol_official_prices as source
from nexus.api.routes import integrations as integration_routes
from nexus.main import create_engine_app
from nexus.ops import sol_pricing_refresh as pricing
from nexus.persistence.session import session_factory
from nexus.settings import EngineSettings
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSessionTransaction

_HEADER = (
    "| Model | Short context input | Short context output | Short context cached input |"
    " Short context 30m write | Short context 12h write | Long context input |"
    " Long context output | Long context cached input | Long context 30m write |"
    " Long context 12h write |\n"
    "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |"
)
_ROW = (
    "| gpt-6.1-sol | $2.00 | $10.00 | $0.10 | $2.50 | $5.00 |"
    " $4.00 | $15.00 | $0.20 | $5.00 | $10.00 |"
)
_DOCUMENT = f"""# Pricing
Flagship models
Prices per 1M tokens.
### Standard pricing data
{_HEADER}
{_ROW}

### Flex pricing data
{_HEADER}
{_ROW.replace("$2.00", "$1.00")}
Short context: ≤272K input tokens. Long context: >272K input tokens.
"""


@pytest.mark.parametrize(
    "source",
    [
        _DOCUMENT.replace("### Standard pricing data", "### Fast pricing data"),
        _DOCUMENT.replace("Short context 30m write", "Short context 12h write", 1),
        _DOCUMENT.replace(_ROW, _ROW + "\n" + _ROW),
        _DOCUMENT.replace(_ROW, _ROW.replace("gpt-6.1-sol", "gpt-6.2-sol")),
        _DOCUMENT.replace(_ROW, _ROW.replace("$2.50", "-")),
        _DOCUMENT.replace("272K", "128K"),
    ],
)
def test_rejects_ambiguous_or_changed_official_shape(source):
    with pytest.raises(ValueError, match="SOL_PRICE_SOURCE_UNRECOGNIZED"):
        pricing.parse_standard_prices(source)


def test_exact_standard_model_and_cache_columns():
    result = pricing.parse_standard_prices(_DOCUMENT)
    assert result.short_context.input == "2"
    assert result.short_context.cache_write_30m == "2.5"
    assert result.long_context.output == "15"
    assert result.long_context.cache_write_12h == "10"


@pytest.mark.asyncio
@pytest.mark.parametrize("cached", [False, True])
async def test_astra_context_change_preserves_archive_and_original_expiry(
    migrated_database_url, monkeypatch, cached
):
    from nexus.agents.astra_profile import register_astra_profile
    from nexus.ops.astra_pricing_status import read_astra_pricing_status
    from nexus.persistence.models.agents import AgentModelConfigRecord
    from unit.agents.test_pricing_context import CACHED, CURRENT, ORIGINAL

    updated = CACHED if cached else CURRENT

    url = DisposableClock.uncached_url(migrated_database_url)
    factory = session_factory(EngineSettings(database_url=url))
    clock = DisposableClock(url)
    document = ORIGINAL

    async def fetch():
        return document

    monkeypatch.setattr(pricing, "_read_official_document", fetch)
    try:
        async with factory.begin() as session:
            base = await session.scalar(text("SELECT clock_timestamp()"))
            await clock.set(session, base, running=False)
        assert (await pricing.refresh_sol_prices(factory))["status"] == "verified"
        async with factory.begin() as session:
            profile = await register_astra_profile(session)
            model_id, expiry = profile.id, profile.pricing_expires_at
        async with factory.begin() as session:
            await clock.set(session, base + timedelta(days=1), running=False)
        document = updated.replace("272,000", "128,000")
        rejected = await pricing.refresh_sol_prices(factory)
        assert rejected["failure_code"] == "SOL_PRICE_SOURCE_UNRECOGNIZED"
        document = updated
        assert (await pricing.refresh_sol_prices(factory))["public_source_requests"] == 0
        async with factory.begin() as session:
            model = await session.get(AgentModelConfigRecord, model_id)
            blocked = await read_astra_pricing_status(session, model, now=clock.now())
            assert blocked.configured_price_status == "unconfirmed"
            assert blocked.last_check_failed
            await clock.set(session, base + timedelta(days=2), running=False)
        assert (await pricing.refresh_sol_prices(factory))["status"] == "verified"
        assert (await pricing.refresh_sol_prices(factory))["public_source_requests"] == 0
        async with factory() as session:
            model = await session.get(AgentModelConfigRecord, model_id)
            result = await read_astra_pricing_status(session, model, now=clock.now())
            assert result.configured_price_status == "valid"
            assert result.configured_price_expires_at == expiry
            assert result.prices.short_context.input == "8"
            archived = (
                await session.scalars(
                    text(
                        "SELECT payload FROM audit_events "
                        "WHERE action='platform.sol_standard_price_checked' ORDER BY event_seq"
                    )
                )
            ).all()
            assert len(archived) == 3
            assert archived[1]["failure_code"] == "SOL_PRICE_SOURCE_UNRECOGNIZED"
            assert [(a["source_document"], a["source_sha256"]) for a in archived[::2]] == [
                (d, hashlib.sha256(d.encode()).hexdigest()) for d in (ORIGINAL, updated)
            ]
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("cached", [False, True])
async def test_paid_astra_context_validates_raw_documents_across_migration(
    migrated_database_url, monkeypatch, cached
):
    from alembic import command
    from alembic.config import Config
    from nexus.agents.astra_profile import register_astra_profile
    from nexus.audit.service import append_audit_event
    from unit.agents.test_pricing_context import (
        ASTRA_ROW,
        BAD_SCOPE,
        CACHED,
        CURRENT,
        MISPLACED,
        ORIGINAL,
    )

    factory = session_factory(EngineSettings(database_url=migrated_database_url))

    async def fetch():
        return CACHED if cached else CURRENT

    async def paid(session):
        return await session.scalar(
            text("SELECT public.nexus_sol_paid_price_status(:id,clock_timestamp(),NULL)"),
            {"id": model_id},
        )

    monkeypatch.setattr(pricing, "_read_official_document", fetch)
    try:
        assert (await pricing.refresh_sol_prices(factory))["status"] == "verified"
        async with factory.begin() as session:
            model_id = (await register_astra_profile(session)).id
        # A rollback retains the evidence but the old reader must reject the new wording.
        cfg = Config("engine/alembic.ini")
        old_head = "0159_pricing_context" if cached else "0158_astra_budget"
        await asyncio.to_thread(command.downgrade, cfg, old_head)
        async with factory() as session:
            assert await paid(session) == "PLATFORM_PRICE_SCOPE_UNCONFIRMED"
        await asyncio.to_thread(command.upgrade, cfg, "0160_pricing_cached_context")
        async with factory() as session:
            assert await paid(session) == "ok"
        # Challenge the SQL authority independently of the Python publication parser.
        cases = [(d, "PLATFORM_PRICE_SCOPE_UNCONFIRMED") for d in BAD_SCOPE.values()]
        cases.extend(
            [
                (ORIGINAL, "ok"),
                (CURRENT, "ok"),
                (CACHED, "ok"),
                (CACHED.replace("\n", "\r\n"), "ok"),
                (MISPLACED, "PLATFORM_PRICE_SCOPE_UNCONFIRMED"),
                (CACHED.replace(ASTRA_ROW + "\n", "") + ASTRA_ROW, "ok"),
                (CACHED + ASTRA_ROW, "PLATFORM_PRICE_SCOPE_UNCONFIRMED"),
                (CACHED.replace("$8.00", "$9.00"), "PLATFORM_PRICE_CHANGED"),
                (CURRENT + ASTRA_ROW, "PLATFORM_PRICE_SCOPE_UNCONFIRMED"),
                (CURRENT.replace("$8.00", "$9.00"), "PLATFORM_PRICE_CHANGED"),
            ]
        )
        for doc, expected in cases:
            async with factory() as session:
                await append_audit_event(
                    session,
                    actor_id="local:platform-profile",
                    action="platform.sol_standard_price_checked",
                    schema_version="sol_official_prices_v1",
                    occurred_at=await session.scalar(text("SELECT clock_timestamp()")),
                    payload={
                        "source_document": doc,
                        "source_sha256": hashlib.sha256(doc.encode()).hexdigest(),
                        "source_url": source.OFFICIAL_PRICE_URL,
                        "failure_code": None,
                    },
                )
                assert await paid(session) == expected
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("status, content_range", [(206, None), (200, "bytes 0-100/200")])
async def test_even_parseable_partial_http_document_is_rejected(monkeypatch, status, content_range):
    client = httpx.AsyncClient

    def serve(_request):
        headers = {"content-type": "text/markdown"}
        if content_range is not None:
            headers["content-range"] = content_range
        return httpx.Response(status, text=_DOCUMENT, headers=headers)

    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        lambda **options: client(transport=httpx.MockTransport(serve), **options),
    )
    assert pricing.parse_standard_prices(_DOCUMENT).short_context.input == "2"
    with pytest.raises(ValueError, match="SOL_PRICE_SOURCE_UNRECOGNIZED"):
        await source.read_official_document()


@pytest.mark.asyncio
async def test_paid_price_uses_applicable_rates_and_remembers_last_authoritative_result(
    migrated_database_url, monkeypatch
):
    from integration.test_sol_native_stage_pg import archived_price
    from nexus.agents.sol_price_authority import require_sol_paid_price

    url = DisposableClock.uncached_url(migrated_database_url)
    factory = session_factory(EngineSettings(database_url=url))
    clock = DisposableClock(url)
    document = _DOCUMENT.replace("$15.00", "$18.00")

    async def fetch():
        if document is None:
            raise httpx.ConnectError("synthetic price refresh outage")
        return document

    monkeypatch.setattr(pricing, "_read_official_document", fetch)
    try:
        model_id = await archived_price(factory)
        async with factory() as session:
            base = await session.scalar(text("SELECT clock_timestamp()"))
        for day, body, expected in (
            (1, document, None),
            (2, None, None),
            (3, "synthetic ambiguous table", "PLATFORM_PRICE_SCOPE_UNCONFIRMED"),
            (4, None, "PLATFORM_PRICE_SCOPE_UNCONFIRMED"),
            (5, _DOCUMENT, None),
        ):
            document = body
            at = base + timedelta(days=day)
            async with factory.begin() as session:
                await clock.set(session, at, running=False)
            await pricing.refresh_sol_prices(factory)
            async with factory() as session:
                if expected is None:
                    await require_sol_paid_price(session, model_id=model_id, now=at)
                else:
                    with pytest.raises(ValueError, match=expected):
                        await require_sol_paid_price(session, model_id=model_id, now=at)
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_price_publication_lock_orders_sender_and_even_legacy_writer(migrated_database_url):
    from integration.test_sol_native_stage_pg import archived_price
    from nexus.agents.sol_price_authority import require_final_sol_price
    from nexus.audit.service import append_audit_event

    factory = session_factory(EngineSettings(database_url=migrated_database_url))
    key = "hashtextextended('nexus:sol-price-publication',0)"
    try:
        model_id = await archived_price(factory)
        async with factory() as session:
            now = await session.scalar(text("SELECT clock_timestamp()"))
            before_policy = now - timedelta(days=3)
        async with factory.begin() as sender:
            await require_final_sol_price(sender, model_id=model_id, owner_created_at=before_policy)
            async with factory.begin() as writer:
                assert (
                    await writer.scalar(text(f"SELECT pg_try_advisory_xact_lock({key})")) is False
                )
                with pytest.raises(DBAPIError, match="SOL_PRICE_PUBLICATION_BUSY"):
                    async with writer.begin_nested():
                        await append_audit_event(
                            writer,
                            actor_id="local:platform-profile",
                            action="platform.sol_standard_price_checked",
                            schema_version="sol_official_prices_v1",
                            occurred_at=now,
                            payload={},
                        )
        async with factory.begin() as writer, factory.begin() as sender:
            assert await writer.scalar(text(f"SELECT pg_try_advisory_xact_lock({key})")) is True
            with pytest.raises(ValueError, match="PLATFORM_PRICE_SCOPE_UNCONFIRMED"):
                await require_final_sol_price(
                    sender, model_id=model_id, owner_created_at=before_policy
                )
    finally:
        await factory.kw["bind"].dispose()


@pytest.mark.asyncio
async def test_refresh_retains_last_success_and_never_changes_frozen_models(
    migrated_database_url, monkeypatch
):
    url = DisposableClock.uncached_url(migrated_database_url)
    factory = session_factory(EngineSettings(database_url=url))
    clock = DisposableClock(url)
    at = datetime(2026, 11, 29, 12, 5, tzinfo=UTC)
    document = _DOCUMENT
    calls = 0

    async def fetch():
        nonlocal calls
        calls += 1
        if document is None:
            raise httpx.ConnectError("synthetic pricing network failure")
        return document

    monkeypatch.setattr(pricing, "_read_official_document", fetch)

    async def set_clock(day):
        async with factory.begin() as session:
            await clock.set(session, at + timedelta(days=day), running=False)

    async def read_status():
        async with factory.begin() as session:
            return await pricing.read_sol_pricing_status(session, now=clock.now())

    async def counts():
        async with factory.begin() as session:
            return tuple(
                [
                    await session.scalar(text(f"SELECT count(*) FROM {table}"))
                    for table in ("agent_model_configs", "agent_daily_budget_reservations", "jobs")
                ]
            )

    try:
        await set_clock(0)
        before = await counts()
        await asyncio.gather(*[pricing.refresh_sol_prices(factory) for _ in range(2)])
        assert calls == 1
        first = await read_status()
        assert first.status == "verified" and first.verified_at == at
        assert first.rate_change == "initial"
        assert first.prices is not None and first.prices.short_context.output == "10"
        async with factory.begin() as session:
            evidence = await session.scalar(
                text("""
                SELECT payload FROM audit_events WHERE action='platform.sol_standard_price_checked'
            """)
            )
        assert evidence["source_document"] == _DOCUMENT
        assert evidence["publisher_effective_at"] is None
        assert first.source_sha256 == hashlib.sha256(_DOCUMENT.encode()).hexdigest()

        await set_clock(1)
        await pricing.refresh_sol_prices(factory)
        assert calls == 2
        same = await read_status()
        assert same.verified_at == at + timedelta(days=1) and same.prices == first.prices
        assert same.rate_change == "unchanged"

        await set_clock(2)
        document = None
        await pricing.refresh_sol_prices(factory)
        after_error = await read_status()
        assert after_error.failure_code == "SOL_PRICE_SOURCE_UNAVAILABLE"
        assert after_error.verified_at == same.verified_at and after_error.prices == same.prices

        await set_clock(3)
        document = _DOCUMENT.replace(_ROW, _ROW.replace("$2.50", "$2.75"))
        await pricing.refresh_sol_prices(factory)
        changed = await read_status()
        assert changed.failure_code is None and changed.prices is not None
        assert changed.prices.short_context.cache_write_30m == "2.75"
        assert changed.rate_change == "changed"

        await set_clock(4)
        commit = AsyncSessionTransaction.commit

        async def lost_ack(transaction):
            await commit(transaction)
            raise SQLAlchemyError("synthetic lost commit acknowledgement")

        with monkeypatch.context() as patch:
            patch.setattr(AsyncSessionTransaction, "commit", lost_ack)
            uncertain = await pricing.refresh_sol_prices(factory)
        assert uncertain["status"] == "unknown"
        assert (await read_status()).verified_at == at + timedelta(days=4)
        duplicate = await pricing.refresh_sol_prices(factory)
        assert duplicate == {"status": "already_checked", "public_source_requests": 0}
        assert calls == 5
        assert await counts() == before

        app = create_engine_app(
            _settings(url).model_copy(update={"sol_pricing_refresh_enabled": True})
        )
        app.state.utc_clock = clock.now
        path = "/internal/v1/integrations"
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://testserver"
            ) as client:
                response = await client.get(path, headers=_headers("GET", path))
            assert response.status_code == 200
            sources = response.json()["data"]
            sol = next(row for row in sources if row["provider"] == "openai")["sol_pricing"]
            assert sol["status"] == "verified" and "source_document" not in sol
            assert sol["prices"]["short_context"]["cache_write_30m"] == "2.75"
            assert all("sol_pricing" not in row for row in sources if row["provider"] != "openai")
            assert calls == 5

            async def query_timeout(session, **_):
                await session.execute(text("SELECT pg_sleep(10)"))

            async def invalidated_connection(session, **_):
                connection = await session.connection()
                await connection.invalidate()
                raise SQLAlchemyError("synthetic error after physical connection invalidation")

            for failure in (query_timeout, invalidated_connection):
                with monkeypatch.context() as patch:
                    patch.setattr(integration_routes, "read_sol_pricing_status", failure)
                    async with httpx.AsyncClient(
                        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
                    ) as client:
                        response = await client.get(path, headers=_headers("GET", path))
                assert response.status_code == 200
                providers = {row["provider"]: row for row in response.json()["data"]}
                assert providers["openai"]["sol_pricing"]["status"] == "unavailable"
                assert providers["fosun"]["mode"] == "fixture"
        finally:
            await app.state.session_factory.kw["bind"].dispose()
    finally:
        await factory.kw["bind"].dispose()
