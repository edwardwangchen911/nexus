"""Archive current SEC identity sources only; no database or research authority writes."""

import argparse
import asyncio
import json
import os
import stat
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from time import monotonic
from typing import NoReturn

import httpx

from nexus.ops.fosun_local import load_local_environment
from nexus.ops.local_recovery import write_private
from nexus.providers.fmp_profile import validate_symbol
from nexus.providers.http import (
    AllowedOrigin,
    FixedOriginHttpClient,
    HttpPolicyError,
    HttpRequestPolicy,
)
from nexus.research.identity_sources import (
    directory_binding as _binding,
)
from nexus.research.identity_sources import (
    parse_identity_source as _document,
)
from nexus.research.identity_sources import (
    require_submissions_binding as _require_submissions,
)
from nexus.research.sec_index_storage import DIRECTORY_URL, _receipt


class IdentityCollectionFailure(ValueError):
    """Terminal identity failure with the diagnostics recorded by this invocation."""

    def __init__(
        self,
        attempted_requests: int,
        *,
        stage: str,
        failure_code: str,
        http_timeout_diagnostics: dict[str, str | int],
    ) -> None:
        super().__init__("IDENTITY_COLLECTION_FAILED")
        self.attempted_requests = attempted_requests
        self.stage = stage
        self.failure_code = failure_code
        self.http_timeout_diagnostics = http_timeout_diagnostics


@dataclass
class SecDirectoryInBucket:
    """One refresh pass may share exact originals, never a later pass or bucket."""

    scheduled_at: datetime
    original: tuple[bytes, bytes] | None = None

    def current(self, now: datetime) -> tuple[bytes, bytes] | None:
        if self.original is None or not self.scheduled_at <= now < (
            self.scheduled_at + timedelta(minutes=5)
        ):
            return None
        received = _receipt(*self.original, source_url=DIRECTORY_URL, now=now)
        if received < self.scheduled_at:
            return None
        return self.original


class _Exact200Client(FixedOriginHttpClient):
    async def _read_bounded(self, response: httpx.Response) -> bytes:
        # SEC's complete-original receipt must not relabel partial/empty 2xx as 200.
        if response.status_code != 200:
            raise HttpPolicyError("STATUS_REJECTED", http_status=response.status_code)
        return await super()._read_bounded(response)


async def collect_identity_sources(
    *,
    symbols: tuple[str, ...],
    contact: str,
    output_dir: Path,
    client: httpx.AsyncClient | None = None,
    directory_in_bucket: SecDirectoryInBucket | None = None,
    expected_directory_binding: tuple[str, str] | None = None,
) -> dict[str, object]:
    if not 1 <= len(symbols) <= 5 or len(set(symbols)) != len(symbols):
        raise ValueError("IDENTITY_COLLECTION_REQUEST_INVALID")
    for symbol in symbols:
        validate_symbol(symbol)
    if directory_in_bucket is not None and (
        len(symbols) != 1 or expected_directory_binding is None
    ):
        raise ValueError("IDENTITY_COLLECTION_REQUEST_INVALID")
    if (
        not contact
        or contact != contact.strip()
        or "@" not in contact
        or len(contact.encode()) > 254
        or any(ord(c) < 32 for c in contact)
    ):
        raise ValueError("IDENTITY_COLLECTION_REQUEST_INVALID")
    parent = output_dir.parent
    if (
        parent.is_symlink()
        or parent.stat().st_uid != os.getuid()
        or stat.S_IMODE(parent.stat().st_mode) != 0o700
        or output_dir.exists()
        or output_dir.is_symlink()
    ):
        raise ValueError("IDENTITY_COLLECTION_DIRECTORY_INVALID")
    output_dir.mkdir(mode=0o700)
    owned = client is None
    transport = client or httpx.AsyncClient(follow_redirects=False, timeout=30)
    requests = 0
    stage = "directory"
    phase = "request"
    started = monotonic()

    def archive(name: str, original: tuple[bytes, bytes]) -> None:
        nonlocal phase
        phase = "archive"
        raw, receipt = original
        write_private(output_dir / f"{name}.json", raw)
        write_private(output_dir / f"{name}-receipt.json", receipt)

    async def get(host: str, parts: tuple[str, ...], name: str) -> tuple[bytes, bytes]:
        nonlocal requests, phase
        requests += 1
        phase = "request"
        fixed = _Exact200Client(
            provider_name="sec",
            origin=AllowedOrigin("https", host),
            policy=HttpRequestPolicy(max_attempts=1),
            client=transport,
        )
        raw = await fixed.get_bytes(parts, (), (("User-Agent", f"NEXUS {contact}"),))
        received = datetime.now(UTC)
        phase = "binding"
        if contact.encode() in raw:
            raise ValueError("IDENTITY_COLLECTION_CONTACT_REFLECTION")
        receipt = {
            "schema": "sec_identity_source_receipt_v1",
            "source_url": "https://" + host + "/" + "/".join(parts),
            "http_status": 200,
            "received_at": received.isoformat(),
            "sha256": sha256(raw).hexdigest(),
            "byte_length": len(raw),
        }
        original = raw, json.dumps(receipt, sort_keys=True).encode()
        archive(name, original)
        return original

    try:
        async with asyncio.timeout(60):
            reused = None
            if directory_in_bucket is not None:
                candidate = directory_in_bucket.current(datetime.now(UTC))
                if candidate is not None:
                    try:
                        # The original may name a different current listing. In that
                        # case this issuer gets its own normal directory observation.
                        if _binding(_document(candidate[0]), symbols[0]) == (
                            expected_directory_binding
                        ):
                            reused = candidate
                    except ValueError:
                        pass
            if reused is None:
                directory = await get(
                    "www.sec.gov", ("files", "company_tickers_exchange.json"), "directory"
                )
            else:
                archive("directory", reused)
                directory = reused
            phase = "parse"
            mapping = _document(directory[0])
            phase = "binding"
            bindings = {symbol: _binding(mapping, symbol) for symbol in symbols}
            if directory_in_bucket is not None:
                if bindings[symbols[0]] != expected_directory_binding:
                    raise ValueError("IDENTITY_COLLECTION_MAPPING_INVALID")
                # A newer verified directory can replace the previous original
                # after a listing mismatch. A submissions failure cannot change it.
                if reused is None:
                    directory_in_bucket.original = directory
            for symbol, (cik, exchange) in bindings.items():
                stage = "submissions"
                submissions = await get(
                    "data.sec.gov", ("submissions", f"CIK{cik}.json"), f"{symbol}-submissions"
                )
                phase = "parse"
                document = _document(submissions[0])
                phase = "binding"
                _require_submissions(document, symbol, cik, exchange)
        result: dict[str, object] = {
            "status": "archived",
            "requests": requests,
            "authority_registered": False,
            "execution_locked": True,
        }
        phase = "archive"
        write_private(output_dir / "result.json", json.dumps(result).encode())
        return result
    except Exception as error:
        # Closed, value-free diagnostics only. Never serialize exception text,
        # request URLs, headers, contact identity or raw provider responses.
        failure_code = _failure_code(error)
        http_timeout_diagnostics: dict[str, str | int] = {}
        if isinstance(error, HttpPolicyError) and error.timeout_phase is not None:
            http_timeout_diagnostics["http_timeout_phase"] = error.timeout_phase
            if error.response_headers_elapsed_ms is not None:
                http_timeout_diagnostics["http_response_headers_elapsed_ms"] = (
                    error.response_headers_elapsed_ms
                )
            if error.response_bytes_received is not None:
                http_timeout_diagnostics["http_response_bytes_received"] = (
                    error.response_bytes_received
                )
        result = {
            "status": "unavailable",
            "code": "IDENTITY_COLLECTION_FAILED",
            "stage": stage,
            "failure_phase": phase,
            "failure_code": failure_code,
            "elapsed_ms": max(0, int((monotonic() - started) * 1000)),
            "requests": requests,
            "authority_registered": False,
            "execution_locked": True,
        }
        if isinstance(error, HttpPolicyError) and error.http_status is not None:
            result["http_status"] = error.http_status
        result.update(http_timeout_diagnostics)
        write_private(output_dir / "result.json", json.dumps(result).encode())
        raise IdentityCollectionFailure(
            requests,
            stage=stage,
            failure_code=failure_code,
            http_timeout_diagnostics=http_timeout_diagnostics,
        ) from None
    finally:
        if owned:
            await transport.aclose()


def _failure_code(error: Exception) -> str:
    if isinstance(error, TimeoutError):
        return "IDENTITY_COLLECTION_DEADLINE_EXCEEDED"
    if isinstance(error, json.JSONDecodeError | UnicodeDecodeError):
        return "IDENTITY_COLLECTION_JSON_INVALID"
    if isinstance(error, HttpPolicyError | ValueError):
        code = str(error)
        if code in {
            "DEADLINE_EXCEEDED",
            "RETRY_BUDGET_EXHAUSTED",
            "STATUS_REJECTED",
            "REDIRECT_REJECTED",
            "RESPONSE_TOO_LARGE",
            "IDENTITY_COLLECTION_JSON_INVALID",
            "IDENTITY_COLLECTION_MAPPING_INVALID",
            "IDENTITY_COLLECTION_ISSUER_INVALID",
            "IDENTITY_COLLECTION_CONTACT_REFLECTION",
        }:
            return code
    if isinstance(error, OSError):
        return "IDENTITY_COLLECTION_ARCHIVE_UNAVAILABLE"
    return "IDENTITY_COLLECTION_UNEXPECTED"


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        raise ValueError("IDENTITY_COLLECTION_REQUEST_INVALID")


def main() -> None:
    parser = _Parser(description=__doc__)
    parser.add_argument("--repo-root", type=Path, default=Path.cwd())
    parser.add_argument("--symbol", action="append", required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    try:
        args = parser.parse_args()
        environment = load_local_environment(args.repo_root, os.environ)
        result = asyncio.run(
            collect_identity_sources(
                symbols=tuple(args.symbol),
                contact=environment.get("SEC_CONTACT", ""),
                output_dir=args.output_dir,
            )
        )
        print(json.dumps(result))
    except Exception:
        print(json.dumps({"status": "unavailable", "code": "IDENTITY_COLLECTION_FAILED"}))
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
