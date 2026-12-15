"""Manually diagnose three US symbols. Never install or select a production provider."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import logging
import os
import re
import socket
import subprocess
import tempfile
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

from sqlalchemy import func, select, text

from nexus.ops.agent_paper_once import _validate_local_database
from nexus.ops.fosun_local import load_local_environment, local_read_settings
from nexus.ops.local_stack import _validate_local_env
from nexus.paper.candidate_batch import validate_agent_paper_candidate_batch
from nexus.persistence.session import session_factory

APP = Path("/Applications/Futu_OpenD.app")
REQUIREMENT = (
    'identifier "cn.futu.FutuOpenDGUI" and anchor apple generic '
    'and certificate leaf[subject.OU] = "6HE4ZULJ45"'
)
MAX_RECEIPT = 16 * 1024 * 1024


def checked_scope(bindings: dict[str, UUID], expected: list[UUID]) -> list[str]:
    if (
        len(bindings) != 3
        or len(expected) != 3
        or len(set(expected)) != 3
        or set(bindings.values()) != set(expected)
        or not all(re.fullmatch("[A-Z]{1,5}", s) for s in bindings)
    ):
        raise ValueError("scope")
    return sorted(bindings)


async def scope(root: Path) -> dict[str, UUID]:
    _validate_local_env(root, root / "infra/.env.local")
    env = load_local_environment(root, {})
    settings = local_read_settings(env)
    _validate_local_database(settings.database_url)
    factory = session_factory(settings)
    try:
        async with factory() as session, session.begin():
            await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            await session.execute(text("SET LOCAL statement_timeout='6s'"))
            await session.execute(text("SET LOCAL lock_timeout='1s'"))
            at = await session.scalar(select(func.clock_timestamp()))
            if at is None or abs((datetime.now(UTC) - at).total_seconds()) > 5:
                raise ValueError("clock")
            batch, items = await validate_agent_paper_candidate_batch(
                session,
                account_id=UUID(env["NEXUS_AGENT_PAPER_ACCOUNT_ID"]),
                batch_id=UUID(env["NEXUS_AGENT_PAPER_CANDIDATE_BATCH_ID"]),
                as_of=at,
            )
            bindings = {item.symbol: item.instrument_id for item in items}
            checked_scope(bindings, list(batch.instrument_ids))
            return bindings
    finally:
        await factory.kw["bind"].dispose()


def listener(peer_port: int | None = None) -> bool:
    """Fail closed if another process or a non-loopback listener owns the port."""
    result = subprocess.run(
        ["/usr/sbin/lsof", "-nP", "-iTCP:11111", "-sTCP:LISTEN", "-Fpn"],
        capture_output=True,
        text=True,
        timeout=5,
    )
    if result.returncode or not re.fullmatch(
        r"p[0-9]+\n(?:f[0-9]+\n)?n127\.0\.0\.1:11111\n", result.stdout
    ):
        return False
    pid = result.stdout.splitlines()[0][1:]
    if peer_port is not None:
        # The listening PID alone could be stale. Match the exact server side
        # of this live socket before disclosing even the three stock codes.
        peers = subprocess.run(
            ["/usr/sbin/lsof", "-nP", "-a", "-p", pid, "-iTCP:11111", "-sTCP:ESTABLISHED", "-Fpn"],
            capture_output=True,
            text=True,
            timeout=5,
        )
        expected = f"n127.0.0.1:11111->127.0.0.1:{peer_port}"
        if peers.returncode or expected not in peers.stdout.splitlines():
            return False
    path = subprocess.check_output(
        ["/bin/ps", "-p", pid, "-o", "comm="], text=True, stderr=subprocess.DEVNULL, timeout=5
    ).strip()
    if Path(path) != APP / "Contents/MacOS/Futu_OpenD":
        return False
    return (
        subprocess.run(
            ["/usr/bin/codesign", "--verify", "--strict", "--deep", "-R=" + REQUIREMENT, str(APP)],
            capture_output=True,
            timeout=15,
        ).returncode
        == 0
    )


def invoke(python: Path, mode: str, request: dict[str, Any]) -> dict[str, Any]:
    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        args = [str(python), "-IB", str(Path(__file__).with_name("_futu_opend.py")), mode]
        passed: tuple[int, ...] = ()
        if mode == "probe":
            sock = stack.enter_context(socket.create_connection(("127.0.0.1", 11111), timeout=3))
            if not listener(sock.getsockname()[1]):
                raise ValueError("peer")
            passed = (sock.fileno(),)
            args.append(str(sock.fileno()))
        result = subprocess.run(
            args,
            pass_fds=passed,
            input=json.dumps(request).encode(),
            capture_output=True,
            cwd=directory,
            env={"PATH": "/usr/bin:/bin", "HOME": directory, "TMPDIR": directory},
            timeout=100 if mode == "probe" else 15,
            check=True,
        )
    if len(result.stdout) > MAX_RECEIPT:
        raise ValueError("size")
    value = json.loads(result.stdout)
    if not isinstance(value, dict):
        raise ValueError("schema")
    return value


def save(directory: Path, name: str, data: bytes) -> None:
    with (directory / name).open("xb") as f:
        os.fchmod(f.fileno(), 0o600)
        f.write(data)
        f.flush()
        os.fsync(f.fileno())


def record(directory: Path, python: Path, bindings: dict[str, UUID]) -> None:
    symbols = checked_scope(bindings, list(bindings.values()))
    directory.mkdir(mode=0o700)
    # Never resume or retry a previously started probe, even after a timeout.
    raw = json.dumps({s: str(bindings[s]) for s in symbols}, sort_keys=True).encode()
    save(directory, "scope.json", raw)
    archive = invoke(python, "probe", {"symbols": symbols})
    if archive.get("symbols") != symbols:
        raise ValueError("identity")
    payload = json.dumps(archive, sort_keys=True, allow_nan=False).encode()
    save(directory, "market.json", payload)
    save(directory, "sha256", hashlib.sha256(raw + b"\n" + payload).hexdigest().encode())


def read(directory: Path, python: Path) -> dict[str, Any]:
    if directory.is_symlink() or directory.stat().st_mode & 0o077:
        raise ValueError("private_directory")
    files = [directory / name for name in ("scope.json", "market.json", "sha256")]
    if any(
        p.is_symlink()
        or not p.is_file()
        or p.stat().st_size > MAX_RECEIPT
        or p.stat().st_mode & 0o077
        for p in files
    ):
        raise ValueError("receipt")
    raw, payload, checksum = [p.read_bytes() for p in files]
    if hashlib.sha256(raw + b"\n" + payload).hexdigest().encode() != checksum:
        raise ValueError("checksum")
    bindings = {s: UUID(i) for s, i in json.loads(raw).items()}
    archive = json.loads(payload)
    if archive["symbols"] != checked_scope(bindings, list(bindings.values())):
        raise ValueError("identity")
    return invoke(python, "read", archive)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("check", "probe", "read"))
    parser.add_argument("--repo-root", type=Path, default=Path.cwd())
    parser.add_argument("--sdk-python", type=Path, required=True)
    parser.add_argument("--run", required=True)
    args = parser.parse_args()
    logging.disable(logging.CRITICAL)
    stage = "setup"
    try:
        if not re.fullmatch("[a-z0-9-]{1,48}", args.run):
            raise ValueError("run")
        root = args.repo_root.resolve()
        parent = root / "outputs/acceptance"
        if parent.resolve() != parent:
            raise ValueError("path")
        directory = parent / ("futu-" + args.run)
        python = args.sdk_python.absolute()
        if args.mode != "read":
            stage = "batch"
            bindings = asyncio.run(scope(root))
            stage = "gateway"
            ready = listener()
            if args.mode == "check" or not ready:
                print(
                    json.dumps(
                        {
                            "bound": len(bindings),
                            "verified_listener": ready,
                            "production_eligible": False,
                            "submitted": False,
                        }
                    )
                )
                return 0 if ready else 2
            stage = "probe"
            parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            record(directory, python, bindings)
        stage = "receipt"
        result = read(directory, python)
        print(json.dumps(result, sort_keys=True))
        return 0 if result["sample_complete"] else 2
    except Exception:
        print(json.dumps({"status": "blocked", "stage": stage, "production_eligible": False}))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
