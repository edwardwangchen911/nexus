import asyncio
import importlib
import json
import stat
from datetime import UTC, datetime
from functools import partial
from hashlib import sha256

import httpx
import pytest


def payloads():
    return {
        "/files/company_tickers_exchange.json": {
            "fields": ["cik", "name", "ticker", "exchange"],
            "data": [[320193, "Synthetic issuer", "AAPL", "Nasdaq"]],
        },
        "/submissions/CIK0000320193.json": {
            "cik": "320193",
            "tickers": ["AAPL"],
            "exchanges": ["Nasdaq"],
        },
    }


@pytest.mark.asyncio
async def test_collect_archives_exact_originals_and_receipts_without_authority(tmp_path):
    module = importlib.import_module("nexus.ops.research_identity_local")
    seen = []
    bodies = payloads()

    def respond(request):
        seen.append(request.url.path)
        return httpx.Response(200, json=bodies[request.url.path])

    out = tmp_path / "new"
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        result = await module.collect_identity_sources(
            symbols=("AAPL",), contact="test@example.invalid", output_dir=out, client=client
        )
    assert result["status"] == "archived"
    assert result["authority_registered"] is False
    assert result["requests"] == 2
    assert seen == list(bodies)
    archive = importlib.import_module("nexus.research.current_identity_archive")
    verified = archive.load_identity_source_archive(
        out, symbol="AAPL", cik="0000320193", exchange="XNAS", decision_time=datetime.now(UTC)
    )
    assert verified.symbol == "AAPL" and len(verified.originals) == 4
    assert stat.S_IMODE(out.stat().st_mode) == 0o700
    for name in ("directory", "AAPL-submissions"):
        raw = (out / f"{name}.json").read_bytes()
        receipt = json.loads((out / f"{name}-receipt.json").read_bytes())
        assert receipt["sha256"] == sha256(raw).hexdigest()
        assert receipt["byte_length"] == len(raw)
        assert receipt["received_at"]
        assert stat.S_IMODE((out / f"{name}.json").stat().st_mode) == 0o600
    with pytest.raises(ValueError, match="IDENTITY_COLLECTION_DIRECTORY_INVALID"):
        await module.collect_identity_sources(
            symbols=("AAPL",), contact="test@example.invalid", output_dir=out
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault", ["duplicate_ticker", "wrong_cik", "duplicate_submission_ticker", "http_failure"]
)
async def test_collection_failure_preserves_archive_and_never_retries(tmp_path, fault):
    module = importlib.import_module("nexus.ops.research_identity_local")
    bodies = payloads()
    if fault == "duplicate_ticker":
        bodies[next(iter(bodies))]["data"] *= 2
    elif fault == "wrong_cik":
        bodies["/submissions/CIK0000320193.json"]["cik"] = "42"
    elif fault == "duplicate_submission_ticker":
        bodies["/submissions/CIK0000320193.json"]["tickers"] *= 2
        bodies["/submissions/CIK0000320193.json"]["exchanges"] *= 2
    seen = []

    def respond(request):
        seen.append(request.url.path)
        return httpx.Response(
            503 if fault == "http_failure" else 200, json=bodies[request.url.path]
        )

    out = tmp_path / "new"
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(ValueError, match="IDENTITY_COLLECTION_FAILED"):
            await module.collect_identity_sources(
                symbols=("AAPL",), contact="test@example.invalid", output_dir=out, client=client
            )
    failure = json.loads((out / "result.json").read_bytes())
    assert failure["status"] == "unavailable"
    assert failure["authority_registered"] is False
    assert len(seen) == (2 if fault in {"wrong_cik", "duplicate_submission_ticker"} else 1)
    assert "test@example.invalid" not in json.dumps(failure)


def test_duplicate_json_fields_cannot_shadow_issuer():
    module = importlib.import_module("nexus.ops.research_identity_local")
    with pytest.raises(ValueError, match="IDENTITY_COLLECTION_JSON_INVALID"):
        module._document(b'{"cik": 42, "cik": 320193}')


@pytest.mark.asyncio
async def test_shared_parent_permissions_rejected_before_any_request(tmp_path):
    module = importlib.import_module("nexus.ops.research_identity_local")
    tmp_path.chmod(0o755)
    with pytest.raises(ValueError, match="IDENTITY_COLLECTION_DIRECTORY_INVALID"):
        await module.collect_identity_sources(
            symbols=("AAPL",), contact="test@example.invalid", output_dir=tmp_path / "new"
        )
    assert not (tmp_path / "new").exists()


@pytest.mark.asyncio
async def test_reflected_contact_never_enters_archive(tmp_path):
    module = importlib.import_module("nexus.ops.research_identity_local")
    out = tmp_path / "new"
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, text="test@example.invalid")
        )
    ) as client:
        with pytest.raises(ValueError, match="IDENTITY_COLLECTION_FAILED"):
            await module.collect_identity_sources(
                symbols=("AAPL",), contact="test@example.invalid", output_dir=out, client=client
            )
    assert not (out / "directory.json").exists()
    assert "test@example.invalid" not in (out / "result.json").read_text()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [204, 206])
@pytest.mark.parametrize("stage", ["directory", "submissions"])
async def test_non_200_success_never_becomes_complete_source_receipt(tmp_path, status, stage):
    module = importlib.import_module("nexus.ops.research_identity_local")
    bodies, seen = payloads(), []

    def respond(request):
        seen.append(request.url.path)
        current = "directory" if request.url.host == "www.sec.gov" else "submissions"
        return httpx.Response(status if current == stage else 200, json=bodies[request.url.path])

    out = tmp_path / "rejected"
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(ValueError, match="IDENTITY_COLLECTION_FAILED"):
            await module.collect_identity_sources(
                symbols=("AAPL",), contact="test@example.invalid", output_dir=out, client=client
            )
    assert out.is_dir()
    failure = json.loads((out / "result.json").read_bytes())
    assert failure["status"] == "unavailable" and failure["stage"] == stage
    assert failure["requests"] == len(seen) == (1 if stage == "directory" else 2)
    stem = "directory" if stage == "directory" else "AAPL-submissions"
    assert not (out / f"{stem}.json").exists()
    assert not (out / f"{stem}-receipt.json").exists()
    if stage == "submissions":
        assert json.loads((out / "directory-receipt.json").read_bytes())["http_status"] == 200


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "stall_phase,timeout_phase,bytes_received",
    [
        ("headers", "before_response_headers", None),
        ("first_byte", "response_stream", 0),
        ("body", "response_stream", 2),
        ("close", "response_stream", 2),
    ],
)
@pytest.mark.parametrize(
    "timeout_type,code",
    [(TimeoutError, "DEADLINE_EXCEEDED"), (httpx.ReadTimeout, "RETRY_BUDGET_EXHAUSTED")],
)
async def test_timeout_phase_reaches_sec_receipt_and_refresh_log(
    tmp_path, capsys, monkeypatch, stall_phase, timeout_phase, bytes_received, timeout_type, code
):
    module = importlib.import_module("nexus.ops.research_identity_local")
    refresh = importlib.import_module("nexus.ops.monitor_disclosure_refresh")
    canary = "test@example.invalid"
    calls = []
    if timeout_type is TimeoutError:
        request_policy = module.HttpRequestPolicy
        monkeypatch.setattr(
            module, "HttpRequestPolicy", partial(request_policy, deadline_seconds=1)
        )

    async def stall():
        if timeout_type is TimeoutError:
            await asyncio.Event().wait()
        raise timeout_type(canary)

    class InterruptedBody(httpx.AsyncByteStream):
        async def __aiter__(self):
            if stall_phase == "first_byte":
                await stall()
            yield b"{}"
            if stall_phase == "body":
                await stall()

        async def aclose(self):
            if stall_phase == "close":
                await stall()

    async def respond(request):
        calls.append(request.url.path)
        if stall_phase == "headers":
            await stall()
        return httpx.Response(200, stream=InterruptedBody())

    out = tmp_path / "deadline"
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(module.IdentityCollectionFailure) as caught:
            await module.collect_identity_sources(
                symbols=("AAPL",), contact=canary, output_dir=out, client=client
            )
    assert caught.value.attempted_requests == 1
    assert calls == ["/files/company_tickers_exchange.json"]
    assert sorted(item.name for item in out.iterdir()) == ["result.json"]
    raw = (out / "result.json").read_text()
    assert canary not in raw
    receipt = json.loads(raw)
    assert (receipt["stage"], receipt["failure_phase"], receipt["failure_code"]) == (
        "directory",
        "request",
        code,
    )
    assert receipt["http_timeout_phase"] == timeout_phase
    progress = {}
    if bytes_received is not None:
        headers_elapsed_ms = receipt["http_response_headers_elapsed_ms"]
        assert type(headers_elapsed_ms) is int and 0 <= headers_elapsed_ms <= receipt["elapsed_ms"]
        progress = {
            "http_response_headers_elapsed_ms": headers_elapsed_ms,
            "http_response_bytes_received": bytes_received,
        }
        assert {key: receipt[key] for key in progress} == progress
    else:
        assert "http_response_headers_elapsed_ms" not in receipt
        assert "http_response_bytes_received" not in receipt

    bucket = datetime(2026, 11, 24, 14, 40, tzinfo=UTC)
    refresh._report_refresh_failure(bucket, "collect", caught.value)
    log = capsys.readouterr().err
    assert canary not in log
    assert json.loads(log) == {
        "event": "research.monitor.disclosure_refresh_failed",
        "scheduled_at": bucket.isoformat(),
        "failure_point": "collect",
        "failure_code": "VALIDATION_REJECTED",
        "sec_failure_code": code,
        "sec_stage": "directory",
        "http_timeout_phase": timeout_phase,
        **progress,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault,expected,phase,status",
    [
        ("read_timeout", "RETRY_BUDGET_EXHAUSTED", "request", None),
        ("deadline", "DEADLINE_EXCEEDED", "request", None),
        ("http_403", "STATUS_REJECTED", "request", 403),
        ("invalid_json", "IDENTITY_COLLECTION_JSON_INVALID", "parse", None),
        ("wrong_issuer", "IDENTITY_COLLECTION_ISSUER_INVALID", "binding", None),
        ("unsafe_code", "IDENTITY_COLLECTION_UNEXPECTED", "request", None),
    ],
)
async def test_failure_receipt_preserves_safe_phase_without_retry_or_private_error(
    tmp_path, monkeypatch, fault, expected, phase, status
):
    module = importlib.import_module("nexus.ops.research_identity_local")
    bodies, calls = payloads(), []

    def respond(request):
        calls.append(request.url.path)
        if fault == "read_timeout":
            raise httpx.ReadTimeout("secret test@example.invalid https://private.invalid/token")
        if fault == "http_403":
            return httpx.Response(403, text="secret test@example.invalid")
        if fault == "invalid_json":
            return httpx.Response(200, text="invalid-json")
        if fault == "wrong_issuer" and request.url.host == "data.sec.gov":
            return httpx.Response(
                200, json={"cik": "42", "tickers": ["AAPL"], "exchanges": ["Nasdaq"]}
            )
        return httpx.Response(200, json=bodies[request.url.path])

    if fault in {"deadline", "unsafe_code"}:

        async def rejected(*args, **kwargs):
            if fault == "deadline":
                raise module.HttpPolicyError("DEADLINE_EXCEEDED")
            raise ValueError("secret test@example.invalid https://private.invalid/token")

        monkeypatch.setattr(module._Exact200Client, "get_bytes", rejected)
    out = tmp_path / "diagnostic"
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(ValueError, match="^IDENTITY_COLLECTION_FAILED$"):
            await module.collect_identity_sources(
                symbols=("AAPL",), contact="test@example.invalid", output_dir=out, client=client
            )
    receipt = json.loads((out / "result.json").read_bytes())
    assert receipt["failure_code"] == expected
    assert receipt["failure_phase"] == phase
    assert receipt.get("http_status") == status
    assert type(receipt["elapsed_ms"]) is int and receipt["elapsed_ms"] >= 0
    assert receipt["requests"] == (2 if fault == "wrong_issuer" else 1)
    assert len(calls) <= receipt["requests"]
    assert receipt["authority_registered"] is False
    assert "secret" not in json.dumps(receipt) and "test@example.invalid" not in json.dumps(receipt)
    assert "private.invalid" not in json.dumps(receipt)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("case", "first_requests", "second_requests"),
    [
        ("ordinary", 2, 1),
        ("first-submissions-failed", 2, 1),
        ("first-directory-failed", 1, 2),
        ("second-identity-changed", 2, 2),
        ("left-bucket", 2, 2),
    ],
)
async def test_directory_reuse_keeps_exact_per_issuer_receipts_and_bounds(
    tmp_path, monkeypatch, case, first_requests, second_requests
):
    from datetime import timedelta

    module = importlib.import_module("nexus.ops.research_identity_local")
    started = datetime(2026, 11, 18, 18, 45, tzinfo=UTC)
    now = started + timedelta(seconds=4)
    calls = []
    directory_path = "/files/company_tickers_exchange.json"
    first_path = "/submissions/CIK0000320193.json"
    second_path = "/submissions/CIK0001045810.json"
    bodies = payloads()
    bodies[directory_path]["data"].append([1045810, "Other disclosed issuer", "NVDA", "Nasdaq"])
    bodies[second_path] = {"cik": 1045810, "tickers": ["NVDA"], "exchanges": ["Nasdaq"]}

    class SourceClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz)

    monkeypatch.setattr(module, "datetime", SourceClock)
    shared = module.SecDirectoryInBucket(started)

    def respond(request):
        path = request.url.path
        calls.append(path)
        if (case == "first-directory-failed" and calls == [directory_path]) or (
            case == "first-submissions-failed" and calls == [directory_path, first_path]
        ):
            return httpx.Response(503)
        if case == "second-identity-changed" and calls == [directory_path]:
            return httpx.Response(
                200,
                json=dict(
                    bodies[directory_path],
                    data=[
                        bodies[directory_path]["data"][0],
                        [1045810, "Other disclosed issuer", "NVDA", "NYSE"],
                    ],
                ),
            )
        return httpx.Response(200, json=bodies[path])

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:

        async def collect(symbol, cik):
            return await module.collect_identity_sources(
                symbols=(symbol,),
                contact="test@example.invalid",
                output_dir=tmp_path / symbol,
                client=client,
                directory_in_bucket=shared,
                expected_directory_binding=(cik, "XNAS"),
            )

        if case in {"first-directory-failed", "first-submissions-failed"}:
            with pytest.raises(ValueError, match="IDENTITY_COLLECTION_FAILED"):
                await collect("AAPL", "0000320193")
        else:
            assert (await collect("AAPL", "0000320193"))["requests"] == first_requests
        assert len(calls) == first_requests
        now += timedelta(minutes=5) if case == "left-bucket" else timedelta(seconds=2)
        assert (await collect("NVDA", "0001045810"))["requests"] == second_requests
    assert calls[-1] == second_path
    assert len(calls) == first_requests + second_requests
    nvda = tmp_path / "NVDA"
    if second_requests == 1:
        apple = tmp_path / "AAPL"
        for name in ("directory.json", "directory-receipt.json"):
            assert (nvda / name).read_bytes() == (apple / name).read_bytes()
    else:
        assert calls[-2] == directory_path
    receipt = json.loads((nvda / "NVDA-submissions-receipt.json").read_bytes())
    assert receipt["received_at"] == now.isoformat()
    assert receipt["source_url"].endswith(second_path)
