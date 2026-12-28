"""A blocked reconciliation keeps its exact result and one safe cause on stderr."""

import asyncio
import json
import runpy
import subprocess
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from nexus.ops import agent_paper_recovery as recovery
from nexus.paper import split_idle as idle
from sqlalchemy.exc import DBAPIError

_BLOCKED = {
    "status": "blocked",
    "blocking_codes": ["AGENT_PAPER_EXIT_RECONCILIATION_BUSINESS_BLOCKED"],
    "execution_locked": True,
    "current_eligible": False,
    "external_requests": 0,
}
_EVENT = "agent_paper.recovery_check_rejected"


@pytest.mark.parametrize(
    ("state", "expected"),
    [
        ("57014", "RECOVERY_QUERY_CANCELLED"),
        ("55P03", "RECOVERY_DB_LOCK_UNAVAILABLE"),
        ("other", "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"),
        (None, "MANUAL_ACCOUNT_BUSY_OR_UNKNOWN"),
    ],
)
def test_wrapped_table_failure_only_refines_the_log(monkeypatch, state, expected):
    account = UUID(int=1)
    cfg = idle.EngineSettings(
        database_url="postgresql+asyncpg://local@127.0.0.1/test",
        agent_paper_account_id=account,
        agent_paper_manual_enabled=True,
        agent_paper_cycle_enabled=True,
        formal_budget_protection_enabled=False,
    )
    source = SimpleNamespace(worker="worker", version="version")
    counts = {name: (0, "") for name in idle.multi._APPEND}
    info = SimpleNamespace(
        current=counts,
        prior=counts,
        started=None,
        exited=None,
        frozen=None,
        window=True,
        calendar=None,
    )
    changes = {name: set() for name in counts}
    if state:
        driver = RuntimeError("private-driver-canary")
        driver.sqlstate = state
        failure = DBAPIError("private-statement-canary", {"key": "private-param-canary"}, driver)
    else:
        changes.clear()  # Genuine verification mismatch, not a database exception.
        failure = AssertionError("unexpected stream")
    db = SimpleNamespace(
        info={"engine_settings": cfg},
        new=[],
        dirty=[],
        deleted=[],
        in_transaction=lambda: True,
        in_nested_transaction=lambda: False,
        execute=AsyncMock(),
        scalar=AsyncMock(return_value=True),
        scalars=AsyncMock(return_value=counts),
        stream=AsyncMock(),
    )
    monkeypatch.setattr(idle, "sdk_configured", lambda _: True)
    monkeypatch.setattr(idle, "_evidence", lambda _: info)
    monkeypatch.setattr(idle.multi, "additional_fences", AsyncMock())
    monkeypatch.setattr(idle, "_identity", AsyncMock())

    async def observations(*_):
        # Fail the first table read, independently of page/stream implementation.
        db.execute.side_effect = db.stream.side_effect = failure
        return changes

    monkeypatch.setattr(idle.multi, "verify_observations", observations)
    with pytest.raises(ValueError, match="^MANUAL_ACCOUNT_BUSY_OR_UNKNOWN$") as exc:
        asyncio.run(idle.require_idle_split(db, account=account, source=source, read_only=True))
    detail = recovery._readiness_rejection(exc.value, "account_occupancy", idle._BLOCK)
    assert detail["stage"] == "account_occupancy"
    assert detail["safe_code"] == expected
    assert "verify_tables" in [frame["function"] for frame in detail["checks"]]
    assert detail["checks"][-1]["module"] == "split_held_observed.py"
    assert "canary" not in json.dumps(detail)
    assert isinstance(exc.value.__context__, DBAPIError if state else ValueError)


def _cli(monkeypatch, capsys, tmp_path, *, reply, stderr, rc=1, check=True):
    service = Path(__file__).resolve().parents[4] / "scripts/macos/agent-paper-loop-service.py"
    main = runpy.run_path(str(service))["main"]
    env = tmp_path / "unused"
    for name, value in (
        ("_validate_config", (tmp_path, env)),
        ("_runtime_executable", "unused"),
        ("_engine_environment", {}),
        ("_engine_arguments", []),
    ):
        monkeypatch.setitem(main.__globals__, name, lambda *args, value=value: value)
    output = json.dumps(dict(reply, check_only=check)) + "\n"
    calls = []

    def engine(argv, **kwargs):
        calls.append(argv[3])
        return subprocess.CompletedProcess(argv, rc, output, stderr)

    monkeypatch.setattr(subprocess, "run", engine)
    args = [
        "reconcile-exit",
        "--repo-root",
        str(tmp_path),
        "--env-file",
        str(env),
        "--project-name",
        "nexus-test",
    ]
    assert main(args + (["--check-only"] if check else [])) == rc
    assert calls == ["check" if check else "apply"]
    assert not list(tmp_path.iterdir())
    captured = capsys.readouterr()
    assert captured.out == output
    return captured.err


@pytest.mark.parametrize("check", [True, False])
def test_official_cli_relays_only_the_first_fixed_detail(monkeypatch, tmp_path, capsys, check):
    frame = {"module": "split_held_observed.py", "function": "verify_tables", "line": 268}
    first = {"event": _EVENT, "stage": "account_occupancy", "safe_code": "RECOVERY_QUERY_CANCELLED"}
    raw = [
        "private-canary",
        json.dumps(
            dict(
                first,
                message="private-canary",
                checks=[
                    dict(frame, module="private-canary"),
                    dict(frame, function="private-canary"),
                    dict(frame, line=True),
                    dict(frame, line=100001),
                    dict(frame, sql="private-canary"),
                ],
            )
        ),
        json.dumps(dict(first, safe_code="RECOVERY_DB_LOCK_UNAVAILABLE")),
    ]
    err = _cli(monkeypatch, capsys, tmp_path, reply=_BLOCKED, stderr="\n".join(raw), check=check)
    assert json.loads(err) == dict(first, checks=[frame])


@pytest.mark.parametrize("scenario", ["success", "other", "stage", "code", "noise", "invalid"])
def test_official_cli_suppresses_untrusted_diagnostics(monkeypatch, tmp_path, capsys, scenario):
    row = {"event": _EVENT, "stage": "account_occupancy", "safe_code": "RECOVERY_QUERY_CANCELLED"}
    reply, rc = _BLOCKED, 1
    if scenario == "success":
        reply, rc = {"status": "eligible_at_check"}, 0
    elif scenario == "other":
        reply = dict(_BLOCKED, blocking_codes=["AGENT_PAPER_EXIT_RECONCILIATION_SCOPE_INVALID"])
    elif scenario == "stage":
        row["stage"] = "private-canary"
    elif scenario == "code":
        row["safe_code"] = "private-canary"
    elif scenario == "invalid":
        row["safe_code"] = []
    raw = "private-canary" if scenario == "noise" else json.dumps(row)
    assert _cli(monkeypatch, capsys, tmp_path, reply=reply, stderr=raw, rc=rc) == ""
