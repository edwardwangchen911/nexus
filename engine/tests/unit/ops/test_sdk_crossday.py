"""Direct v6 -> v8 -> clean monitor stop, with immutable source and commit fences."""

import asyncio
import hashlib
import json
import sys
from contextlib import asynccontextmanager, contextmanager
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from nexus.jobs.models import job_input_hash
from nexus.ops import managed_exit_reconciliation as adapter
from nexus.ops import sdk_crossday as cli
from nexus.paper.host_probe_state import MonitorOnlyState
from nexus.paper.sdk_execution_loss import BLOCKED

from engine.tests.unit.ops import test_sdk_astra_managed_exit as managed

sdk_exit = managed.sdk_exit
sdk_monitor = managed.sdk_monitor


@pytest.fixture
def stopped(sdk_monitor, tmp_path, monkeypatch):
    monkeypatch.setattr(cli, "CURRENT_MIGRATION_HEAD", managed.SDK_SCHEMA)
    case = sdk_monitor
    result = adapter.reconcile_managed_exit(case.settings, check_only=False, **case.args)
    assert result["status"] == "reconciled"
    state = case.manager.read(tmp_path)
    parent = state["active_attempt"]
    pointer = state["exit_reconciliation"]
    owner = {"pid": 444, "started": "third"}
    attempt = {
        "id": str(UUID(int=95)),
        "boot": parent["boot"],
        "at": 400.0,
        "revision": "c" * 40,
        "generation": str(UUID(int=91)),
        "old_instance": state["instance"],
        "old_exit": 1,
        "runtime_mode": "monitor_only",
        "exit_reconciliation_sha256": pointer["evidence_sha256"],
    }
    pointer.update(enable_generation=attempt["generation"], consumed_by=attempt["id"])
    state.update(revision=attempt["revision"], generation=attempt["generation"])
    state["attempts"].append(attempt)
    case.helper.archive_consumed(
        tmp_path,
        state,
        attempt,
        reason="SUCCESSOR_ACTIVATED",
        observed_at=405.0,
        confirmed_instance=owner,
    )
    state.update(
        active_attempt=attempt,
        instance=owner,
        desired="disabled",
        stopped_confirmed=True,
        stop_proof={"boot": attempt["boot"], "instance": owner, "exit": 0},
    )
    case.manager.write(tmp_path, state)
    receipt = {
        **{key: attempt[key] for key in ("boot", "generation", "revision")},
        "version": 1,
        "attempt_id": attempt["id"],
        "phase": "exited",
        "reason": "stop_requested",
        "pid": owner["pid"],
        "process_started": owner["started"],
    }
    path = case.proof.parent / f"recovery-activation-{attempt['id']}.json"
    case.helper._publish(path, receipt)
    monkeypatch.setattr(case.service, "_launchctl_inspection", lambda *_: ("stopped", None))

    def git_run(argv, **kwargs):
        assert argv[0] == "git" and argv[3] == "diff"
        return SimpleNamespace(returncode=0)

    def git_show(argv, **kwargs):
        assert argv[0] == "git" and argv[3] == "show" and argv[-1].startswith("c" * 40 + ":")
        return f"CURRENT_MIGRATION_HEAD = {managed.SDK_SCHEMA!r}"

    monkeypatch.setattr(adapter, "subprocess", SimpleNamespace(run=git_run, check_output=git_show))
    case.state = state
    case.monitor = UUID(attempt["id"])
    case.path = path
    case.call = (case.service, tmp_path, case.args["env_file"], case.settings, case.monitor)
    return case


def test_stopped_direct_successor_replays_both_files_read_only(stopped):
    handoff, chain = cli._capture(*stopped.call)
    research, parent, current = stopped.state["attempts"]
    research_receipt = stopped.path.parent / f"recovery-activation-{research['id']}.json"
    assert handoff.monitor == UUID(current["id"])
    assert handoff.parent == UUID(parent["id"])
    assert handoff.source.host == UUID(research["id"])
    assert handoff.source.revision == research["revision"]
    assert handoff.source.receipt == hashlib.sha256(research_receipt.read_bytes()).hexdigest()
    assert handoff.source.exited_at == datetime.fromtimestamp(research_receipt.stat().st_mtime, UTC)
    assert handoff.seal == research["clean_monitor_seal"]
    assert handoff.lineage == job_input_hash(
        {
            "purpose": "sdk_crossday_v1",
            "monitor": current["id"],
            "v6": hashlib.sha256(stopped.previous_proof.read_bytes()).hexdigest(),
            "v8": hashlib.sha256(stopped.proof.read_bytes()).hexdigest(),
        }
    )
    assert cli._capture(*stopped.call) == (handoff, chain)
    assert handoff.fields()["stop"] == handoff.stop
    assert stopped.manager.read(stopped.call[1]) == stopped.state


@pytest.mark.parametrize(
    "change",
    [
        "v6",
        "v8",
        "source_receipt",
        "monitor_receipt",
        "stop_receipt",
        "pending",
        "config",
        "boot",
        "branch",
        "archived",
        "host",
        "stop",
        "scope",
        "successor",
    ],
)
def test_rejects_changed_chain_or_missing_stop(stopped, change):
    state = stopped.state
    research, parent, current = state["attempts"]
    call = stopped.call
    if change in {"v6", "v8", "source_receipt", "monitor_receipt", "stop_receipt"}:
        path = {
            "v6": stopped.previous_proof,
            "v8": stopped.proof,
            "source_receipt": stopped.path.parent / f"recovery-activation-{research['id']}.json",
            "monitor_receipt": stopped.path.parent / f"recovery-activation-{parent['id']}.json",
            "stop_receipt": stopped.path,
        }[change]
        if change == "stop_receipt":
            path.unlink()
        else:
            path.write_bytes(path.read_bytes() + b" ")
    elif change == "pending":
        stopped.path.with_suffix(".write-pending").touch()
    elif change == "config":
        call[2].write_bytes(b"NEXUS_BARK_ENABLED=true\n")
    elif change == "boot":
        state["boot"] = str(UUID(int=99))
    elif change == "branch":
        state["attempts"].insert(2, dict(parent, id=str(UUID(int=99))))
    elif change == "archived":
        state["exit_reconciliation_history"][0]["consumed_by"] = current["id"]
    elif change == "host":
        state["desired"] = "enabled"
        state["stopped_confirmed"] = False
    elif change == "stop":
        state["stop_proof"]["exit"] = 1
    elif change == "scope":
        call = (
            *call[:3],
            call[3].model_copy(update={"agent_paper_candidate_batch_id": UUID(int=55)}),
            call[-1],
        )
    else:
        call = (*call[:4], UUID(parent["id"]))
    stopped.manager.write(call[1], state)
    if change == "host":
        assert cli._chain(*call).monitor == stopped.monitor
    with pytest.raises((ValueError, OSError)):
        cli._capture(*call)


def test_formal_manifest_cannot_reopen_legacy_sdk_chain(stopped, monkeypatch):
    monkeypatch.setattr(cli, "CURRENT_MIGRATION_HEAD", "0168_formal_manifest")
    with pytest.raises(ValueError, match=BLOCKED):
        cli._capture(*stopped.call)


@pytest.fixture
def ledger(stopped, monkeypatch):
    original = cli._capture(*stopped.call)
    work = SimpleNamespace(
        release=AsyncMock(return_value=("released", "f" * 64)),
        read=AsyncMock(return_value=True),
        sessions=[],
        disconnect=False,
        commits=0,
        disposed=0,
        original=original,
        settings=stopped.settings,
        cycle=UUID(int=134),
        proof="f" * 64,
        capture=lambda: original,
    )

    @asynccontextmanager
    async def begin():
        db = SimpleNamespace(execute=AsyncMock(), rollback=AsyncMock())
        work.sessions.append(db)
        yield db
        if not db.rollback.await_count and work.release.await_count and len(work.sessions) == 1:
            work.commits += 1
            if work.disconnect:
                raise work.disconnect

    async def dispose():
        work.disposed += 1

    factory = SimpleNamespace(begin=begin, kw={"bind": SimpleNamespace(dispose=dispose)})
    account = stopped.settings.agent_paper_account_id
    worker, version = cli.agent_paper_host_identity(
        stopped.settings, worker_id=f"agent-paper-loop-{stopped.monitor}", account_id=account
    )
    work.probe = MonitorOnlyState.model_construct(
        operation_id=str(stopped.monitor), worker=worker, version=version, admitting=False
    )

    async def read_probe(db, account_id):
        assert db in work.sessions and account_id == account
        return work.probe

    monkeypatch.setattr(cli, "session_factory", lambda settings: factory)
    monkeypatch.setattr(cli, "latest_probe_state", read_probe)
    monkeypatch.setattr(cli, "release", work.release)
    monkeypatch.setattr(cli, "read_release", work.read)
    return work


@pytest.mark.asyncio
async def test_check_only_never_commits(ledger):
    ledger.release.return_value = ("eligible", ledger.proof)
    result = await cli._run(ledger.settings, ledger.cycle, None, ledger.capture)
    assert result == {"status": "eligible", "precondition": ledger.proof}
    ledger.sessions[0].rollback.assert_awaited_once()
    ledger.read.assert_not_awaited()
    assert ledger.commits == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("disconnected", [ConnectionError, asyncio.CancelledError, False])
@pytest.mark.parametrize("visible", [True, False])
async def test_lost_commit_only_reads_exact_proof(disconnected, visible, ledger):
    ledger.disconnect = disconnected
    ledger.read.return_value = visible
    call = cli._run(ledger.settings, ledger.cycle, ledger.proof, ledger.capture)
    if visible:
        assert await call == {"status": "confirmed", "usage": "unknown"}
    else:
        with pytest.raises(RuntimeError, match=cli.UNKNOWN):
            await call
    assert ledger.commits == 1 and ledger.disposed == 2
    first, second = ledger.sessions
    expected = dict(
        cycle=ledger.cycle,
        handoff=ledger.original[0],
        expected=ledger.proof,
        account=ledger.settings.agent_paper_account_id,
    )
    ledger.release.assert_awaited_once_with(first, **expected)
    ledger.read.assert_awaited_once_with(second, **expected)
    assert str(second.execute.await_args_list[0].args[0]) == "SET TRANSACTION READ ONLY"


@pytest.mark.asyncio
async def test_read_only_skips_release_even_when_missing(ledger):
    ledger.read.return_value = False
    with pytest.raises(RuntimeError, match=cli.UNKNOWN):
        await cli._run(ledger.settings, ledger.cycle, ledger.proof, ledger.capture, read_only=True)
    ledger.release.assert_not_awaited()
    ledger.read.assert_awaited_once()
    assert ledger.commits == 0


@pytest.mark.asyncio
async def test_idempotent_release_requires_independent_readback(ledger):
    ledger.release.return_value = ("already_released", ledger.proof)
    answer = await cli._run(ledger.settings, ledger.cycle, ledger.proof, ledger.capture)
    assert answer["status"] == "already_released" and ledger.commits == 0
    ledger.sessions[0].rollback.assert_awaited_once()
    ledger.read.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        "worker",
        "version",
        "attempt",
        "admitting",
        "generation",
        "digest",
        "write_in_check",
        "bad_status",
    ],
)
async def test_changed_precondition_cannot_commit(ledger, change):
    expected = ledger.proof
    if change in {"worker", "version", "attempt", "admitting"}:
        key = "operation_id" if change == "attempt" else change
        ledger.probe = ledger.probe.model_copy(
            update={key: True if change == "admitting" else "other"}
        )
    elif change == "generation":
        handoff, chain = ledger.original
        captures = iter([ledger.original, (handoff, replace(chain, generation="other"))])
        ledger.capture = lambda: next(captures)
    elif change == "digest":
        expected = "1" * 64
    elif change == "write_in_check":
        expected = None
    elif change == "bad_status":
        ledger.release.return_value = ("eligible", ledger.proof)
    with pytest.raises(ValueError, match=BLOCKED):
        await cli._run(ledger.settings, ledger.cycle, expected, ledger.capture)
    ledger.read.assert_not_awaited()
    assert ledger.commits == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("proof,reading", [("", False), ("0" * 63, True), (None, True)])
async def test_ambiguous_or_malformed_proof_cannot_begin(proof, reading):
    def unexpected():
        pytest.fail("invalid proof reached the lifecycle")

    with pytest.raises(ValueError, match=BLOCKED):
        await cli._run(
            SimpleNamespace(agent_paper_account_id=UUID(int=5)),
            UUID(int=3),
            proof,
            unexpected,
            read_only=reading,
        )


@pytest.mark.parametrize("unsafe", [False, True])
def test_read_proof_cli_keeps_locks_and_checks_through_independent_read(
    ledger, stopped, monkeypatch, capsys, unsafe
):
    held = []

    @contextmanager
    def lock(name):
        held.append(name)
        try:
            yield
        finally:
            assert held.pop() == name

    checks = []

    def check(label):
        assert held == ["service", "host"]
        checks.append(label)
        if unsafe and label == "bark":
            raise ValueError("private detail")

    monkeypatch.setattr(
        sys,
        "argv",
        [
            "crossday",
            "--repo-root",
            str(stopped.call[1]),
            "--attempt",
            str(stopped.monitor),
            "--cycle",
            str(ledger.cycle),
            "--read-proof",
            ledger.proof,
        ],
    )
    monkeypatch.setattr(cli, "_checkout_revision", lambda _: "d" * 40)
    monkeypatch.setattr(cli, "_validate_local_env", lambda *_: stopped.call[2])
    monkeypatch.setattr(cli, "_verify_code", lambda *_: None)
    monkeypatch.setattr(cli, "load_agent_paper_service_environment", lambda *a, **k: {})
    monkeypatch.setattr(
        cli, "_FileEngineSettings", SimpleNamespace(model_validate=lambda _: ledger.settings)
    )
    monkeypatch.setattr(cli, "_load_service", lambda _: stopped.service)
    monkeypatch.setattr(stopped.service, "_service_control_lock", lambda: lock("service"))
    monkeypatch.setattr(cli, "acquire_agent_paper_lock", lambda: lock("host"))
    monkeypatch.setattr(cli.recovery, "require_research_bark_disabled", lambda _: check("bark"))
    monkeypatch.setattr(
        cli.recovery, "require_monitor_replacement_process_quiescence", lambda: check("monitor")
    )
    monkeypatch.setattr(
        cli, "require_research_intake_processes_quiescent", lambda _: check("research")
    )
    assert cli.main() == (2 if unsafe else 0)
    answer = json.loads(capsys.readouterr().out)
    assert not held and answer["execution_locked"] and answer["external_requests"] == 0
    ledger.release.assert_not_awaited()
    if unsafe:
        assert answer["status"] == "blocked" and "private detail" not in str(answer)
        ledger.read.assert_not_awaited()
    else:
        assert answer["status"] == "confirmed" and answer["usage"] == "unknown"
        ledger.read.assert_awaited_once()
        assert checks == ["bark", "monitor", "research"] * 2
