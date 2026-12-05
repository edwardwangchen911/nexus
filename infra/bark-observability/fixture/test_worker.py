"""Run the normal one-shot worker, durable grant and exact attempt against patched Bark."""

import json
import os
from datetime import timedelta

import httpx
import pytest
from integration.test_bark_diagnostic_pg import diagnostic_context
from nexus.notifications.bark_diagnostic import (
    issue_diagnostic,
    read_diagnostic_authority,
)
from nexus.notifications.worker import BarkSecWorkerSettings, run_bark_diagnostic_worker
from nexus.outbox.failure import FailureReason
from verify import BarkFixture, validate_rows


@pytest.mark.asyncio
async def test_real_bark_late_acceptance_keeps_one_durable_attempt(
    migrated_database_url, monkeypatch, tmp_path
):
    factory, original_worker, _, original_scope, now = await diagnostic_context(
        migrated_database_url, monkeypatch, tmp_path
    )
    try:
        with BarkFixture(os.environ["NEXUS_BARK_FIXTURE_BINARY"]) as fixture:
            config = fixture.config
            worker = BarkSecWorkerSettings.model_validate(
                {
                    "DATABASE_URL": migrated_database_url,
                    "NEXUS_BARK_SERVER_URL": config["bark"],
                    "NEXUS_BARK_DEVICE_KEY": config["fixture_only_keys"]["late"],
                    "NEXUS_BARK_ENCRYPTION_KEY": original_worker.encryption_key,
                    "NEXUS_BARK_SEC_CONSUMER_KEY": original_worker.consumer_key,
                    "NEXUS_BARK_REQUEST_TIMEOUT_SECONDS": 3,
                }
            )
            identity = worker.identity()
            scope = original_scope.model_copy(
                update={
                    "recipient_digest": identity.recipient_digest,
                    "consumer_digest": identity.consumer_digest,
                }
            )
            async with factory.begin() as db:
                await issue_diagnostic(db, scope, now + timedelta(minutes=4))
            async with httpx.AsyncClient(
                timeout=3, trust_env=False, follow_redirects=False
            ) as client:
                kwargs = {
                    "test_id": scope.test_id,
                    "verify_config": lambda: None,
                    "client": client,
                }
                assert await run_bark_diagnostic_worker(worker, **kwargs)
                rows = await fixture.wait_for_rows(str(scope.test_id), 2)
                validate_rows(rows, str(scope.test_id), "apns_accepted", 200)
                assert rows[1]["elapsed_ms"] >= 3_000
                # Check the same ID without granting a new attempt or entering transport.
                assert not await run_bark_diagnostic_worker(worker, **kwargs)
                counts = (await client.get(config["apple"] + "/fixture-counts")).json()
                assert counts == {"late": 1}
            async with factory.begin() as db:
                status = await read_diagnostic_authority(db, scope)
                assert status["attempt_count"] == 1
                assert status["status"] == "unknown"
                assert status["device_delivery"] == "unverified"
                assert status["failure"] == {
                    "stage": "transport",
                    "reason": FailureReason.READ_TIMEOUT,
                }
            print(
                json.dumps(
                    {
                        "fixture_apns_posts": counts["late"],
                        "correlated_bark_logs": rows,
                        "persisted_outbox_attempts": status["attempt_count"],
                        "persisted_outbox_status": status["status"],
                        "persisted_failure": status["failure"],
                        "actual_external_requests": 0,
                    }
                )
            )
    finally:
        await factory.kw["bind"].dispose()
