"""One non-restartable research process per managed observation host.

The original service owns both the activation and the observation clock. No
business objects, credentials or commands are accepted over the control channel.
The channel carries only liveness and scheduling hints. Database claims and
send fences remain authoritative.
"""

from __future__ import annotations

import asyncio
import errno
import hashlib
import json
import multiprocessing as mp
import os
import signal
import socket
import stat
import struct
import subprocess
import time
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import UUID

from nexus.ops.heartbeat_diagnostics import ActivationStep, activation_step
from nexus.ops.split_process_diagnostics import (
    ChildStage,
    LinkFailure,
    report_child_failure,
    report_loss,
)
from nexus.settings import EngineSettings

if TYPE_CHECKING:
    from nexus.ops.agent_paper_loop import AgentPaperLoopAction
    from nexus.ops.agent_paper_recovery_activation import RecoveryActivation

FAILED = "RESEARCH_PROCESS_UNAVAILABLE"
_FRAME = struct.Struct("!cQdq")
_MAX_AGE = 8.0
_PULSE_LIMIT = 23.0


class Link:
    """Private preconnected stream. An ambiguous send never gets replayed."""

    def __init__(self, peer: socket.socket, receive: Callable[[bytes, int], None]) -> None:
        self.peer = peer
        self.receive = receive
        self.tx = self.rx = 0
        self.buffer = bytearray()
        self.failed = asyncio.Event()
        self.failure: LinkFailure | None = None
        self.last_sent: float | None = None
        self.last_pulse: float | None = None
        self.loop = asyncio.get_running_loop()
        self.last_seen = time.monotonic()
        peer.setblocking(False)
        self.loop.add_reader(peer, self._read)

    def close(self, reason: LinkFailure | None = None) -> None:
        if not self.failed.is_set():
            self.failure = reason
        self.failed.set()
        if self.peer.fileno() >= 0:
            self.loop.remove_reader(self.peer)
            self.peer.close()

    def send(self, event: bytes, value: int = 0) -> None:
        if self.failed.is_set():
            return
        self.tx += 1
        try:
            sent = time.monotonic()
            if self.peer.send(_FRAME.pack(event, self.tx, sent, value)) != _FRAME.size:
                self.close(LinkFailure.SHORT_WRITE)
                return
            self.last_sent = sent
            if event == b"H":
                self.last_pulse = sent
        except OSError:
            self.close(LinkFailure.WRITE)

    def _read(self) -> None:
        try:
            data = self.peer.recv(2048)
        except OSError as error:
            # A readiness notification may have no bytes yet. Keep waiting on
            # the original deadline. Do not advance the sequence or liveness.
            if error.errno not in (errno.EAGAIN, errno.EWOULDBLOCK):
                self.close(LinkFailure.READ)
            return
        try:
            if not data:
                self.close(LinkFailure.TRUNCATED if self.buffer else LinkFailure.EOF)
                return
            self.buffer.extend(data)
            while len(self.buffer) >= _FRAME.size:
                event, seq, sent, value = _FRAME.unpack_from(self.buffer)
                del self.buffer[: _FRAME.size]
                if seq != self.rx + 1:
                    self.close(LinkFailure.SEQUENCE)
                    return
                age = time.monotonic() - sent
                if not 0 <= age < _MAX_AGE:
                    self.close(LinkFailure.EXPIRED if age >= _MAX_AGE else LinkFailure.CLOCK)
                    return
                self.rx, self.last_seen = seq, sent
                self.receive(event, value)
        except (OSError, ValueError, OverflowError, RuntimeError):
            self.close(LinkFailure.REJECTED)

    @property
    def fresh(self) -> bool:
        return not self.failed.is_set() and 0 <= time.monotonic() - self.last_seen < _MAX_AGE


def _start(pid: int) -> str:
    return subprocess.check_output(
        ["/bin/ps", "-p", str(pid), "-o", "lstart="], text=True, timeout=2
    ).strip()


@dataclass(frozen=True)
class Spec:
    activation: RecoveryActivation
    settings: EngineSettings
    account: UUID
    calendar: UUID
    started: datetime
    parent: int

    @property
    def path(self) -> Path:
        return self.activation.directory / f"research-process-{self.activation.attempt_id}.json"

    def binding(self, child: int) -> dict[str, object]:
        guard = self.activation
        receipt = guard.receipt
        if not receipt or receipt.get("pid") != self.parent or self.parent == child or child <= 1:
            raise ValueError(FAILED)
        parent_start, child_start = _start(self.parent), _start(child)
        if (
            not parent_start
            or not child_start
            or not receipt.get("boot")
            or not guard.loaded_config_hash
        ):
            raise ValueError(FAILED)
        return dict(
            attempt=guard.attempt_id,
            generation=guard.generation,
            boot=receipt["boot"],
            parent=self.parent,
            child=child,
            parent_start=parent_start,
            child_start=child_start,
            revision=self.settings.release_revision,
            config=guard.loaded_config_hash,
            account=str(self.account),
            calendar=str(self.calendar),
            started=self.started.isoformat(),
        )


def digest(value: dict[str, object]) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def _save(path: Path, payload: dict[str, object], *, first: bool = False) -> None:
    info = path.parent.lstat()
    if stat.S_ISLNK(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o022:
        raise ValueError(FAILED)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with os.fdopen(
        os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600), "w"
    ) as file:
        json.dump(payload, file, sort_keys=True, separators=(",", ":"))
        file.flush()
        os.fsync(file.fileno())
    if first:
        os.link(temporary, path)
        temporary.unlink()
    else:
        os.replace(temporary, path)


class ResearchLink:
    def __init__(self, spec: Spec, sock: socket.socket) -> None:
        self.spec = spec
        self.start = asyncio.Event()
        self.shutdown = asyncio.Event()
        self.stop_received = False
        self.stage = ChildStage.START
        self.result: AgentPaperLoopAction | None = None
        self.busy = True
        self.pause_confirmed = False
        self.last_bucket: datetime | None = None
        self.link = Link(sock, self.receive)
        self.binding = spec.binding(os.getpid())
        self.identity = digest(self.binding)

    def stop(self) -> None:
        from nexus.paper.account_transaction_turn import revoke_remote_disclosure

        self.shutdown.set()
        revoke_remote_disclosure()

    def receive(self, event: bytes, value: int) -> None:
        from nexus.paper.account_transaction_turn import set_remote_disclosure

        if event == b"S" and not self.start.is_set() and value == os.getpid():
            self.start.set()
        elif event == b"X" and value == 0:
            self.stop_received = True
            self.stop()
        elif event in (b"P", b"E") and value == 0:
            set_remote_disclosure(event == b"P")
        elif event in (b"B", b"Q", b"U") and value >= 0:
            self.busy = event == b"B"
            self.pause_confirmed = event == b"Q"
            if value:
                bucket = datetime.fromtimestamp(value, UTC)
                if (
                    bucket.second
                    or bucket.minute % 5
                    or (self.last_bucket and self.last_bucket > bucket)
                ):
                    raise ValueError(FAILED)
                self.last_bucket = bucket
        else:
            raise ValueError(FAILED)

    def require(self, identity: str, *, expected_status: os.stat_result | None = None) -> None:
        from nexus.ops.agent_paper_recovery_activation import _read

        with activation_step(ActivationStep.PROCESS_LINK):
            if (
                not self.start.is_set()
                or identity != self.identity
                or os.getppid() != self.spec.parent
                or not self.link.fresh
            ):
                raise ValueError(FAILED)
        with activation_step(ActivationStep.PROCESS_STATUS):
            status = _read(self.spec.path, rolling=True, expected=expected_status)
            if (
                status.get("state") != "running"
                or status.get("version") != 1
                or status.get("child_pid") != os.getpid()
                or status.get("parent_pid") != os.getppid()
                or status.get("attempt_id") != self.spec.activation.attempt_id
                or status.get("revision") != self.spec.settings.release_revision
                or not 0
                <= time.time() - datetime.fromisoformat(status["updated_at"]).timestamp()
                < 20
            ):
                raise ValueError(FAILED)
        with activation_step(ActivationStep.PROCESS_BINDING):
            if digest(_read(self.spec.path.with_suffix(".binding"))) != identity:
                raise ValueError(FAILED)

    async def watch(self) -> None:
        while self.link.fresh and os.getppid() == self.spec.parent:
            self.link.send(b"V")
            try:
                await asyncio.wait_for(self.link.failed.wait(), timeout=1)
            except TimeoutError:
                continue
        self.link.close(
            LinkFailure.PARENT if os.getppid() != self.spec.parent else LinkFailure.STALE
        )
        self.stop()


# Never inherited by a newly spawned child. Other processes have no research capability.
_child: ResearchLink | None = None


def activation_owner(*, expected_status: os.stat_result | None = None) -> int:
    if _child is None:
        if expected_status is not None:
            raise ValueError(FAILED)
        return os.getpid()
    _child.require(_child.identity, expected_status=expected_status)
    return _child.spec.parent


def require_executor(identity: str | None) -> None:
    if identity is None and _child is None:
        return
    if _child is None or identity is None or _child.shutdown.is_set():
        raise ValueError(FAILED)
    _child.require(identity)


def check_child_intake(identity: str | None) -> None:
    """Validate research-side claims without turning the monitor into a sender."""
    if _child is not None:
        require_executor(identity)


async def _research(spec: Spec, peer: socket.socket) -> bool:
    global _child
    from nexus.ops.agent_paper_loop import AgentPaperLoopAction, run_research_child

    remote = ResearchLink(spec, peer)
    _child = remote
    for sig in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(sig, remote.stop)
    watcher = asyncio.create_task(remote.watch())
    try:
        remote.link.send(b"R", os.getpid())
        while not remote.start.is_set() and not remote.shutdown.is_set():
            await asyncio.sleep(0.05)
        if remote.shutdown.is_set():
            return False
        remote.stage = ChildStage.ACTIVATION
        remote.require(remote.identity)
        await asyncio.to_thread(spec.activation.verify_research_runtime)
        remote.stage = ChildStage.LOOP
        result = await run_research_child(spec, remote)
        remote.result = result
        return (
            result == AgentPaperLoopAction.STOP_REQUESTED
            and remote.stop_received
            and remote.link.fresh
        )
    finally:
        watcher.cancel()
        with suppress(asyncio.CancelledError):
            await watcher


def _child_main(spec: Spec, peer: socket.socket) -> None:
    """Return clean only after asyncio drained tasks, connections and default executor."""
    try:
        if os.getppid() == spec.parent and asyncio.run(_research(spec, peer)):
            if _child is None or os.getppid() != spec.parent:
                raise ValueError(FAILED)
            # A zero process exit alone is not a successful drain.
            _child.stage = ChildStage.DRAIN
            _child.link.send(b"C", os.getpid())
            if not _child.link.failed.is_set():
                return
    except BaseException as error:
        report_child_failure(_child, error)
    else:
        report_child_failure(_child, None)
    raise SystemExit(1)


class Supervisor:
    def __init__(self, spec: Spec) -> None:
        self.spec = spec
        self.ready = asyncio.Event()
        self._launch_attempted = False
        self.pid = 0
        self.identity = ""
        self.last_progress = time.monotonic()
        self.pulse_received = False
        self.published = False
        self.closed = False
        self.stop_requested = False
        self.drain_received = False
        self.poisoned = False
        self.active = False
        self.bucket = 0
        self.busy = b"B"
        self.progress = asyncio.Event()
        self.floor_only = False
        self.restricted = False
        self.requested_at = 0
        self.last_report = 0.0
        self._ticker: asyncio.Task[None] | None = None
        self.link: Link
        self.proc: mp.process.BaseProcess

    def receive(self, event: bytes, value: int) -> None:
        if event == b"R" and not self.ready.is_set() and value == self.pid:
            self.ready.set()
        elif (
            event == b"C" and self.stop_requested and not self.drain_received and value == self.pid
        ):
            self.drain_received = True
        elif event == b"V" and self.ready.is_set() and value == 0:
            return
        elif event == b"H" and self.active and value == 0:
            # The reader may run before the watchdog after a stalled loop.
            # A late frame cannot revive an expired or revoked writer.
            if (
                self.poisoned
                or self.link.last_seen < self.last_progress
                or not 0 <= time.monotonic() - self.last_progress < _PULSE_LIMIT
            ):
                return
            self.last_progress = self.link.last_seen
            self.pulse_received = True
        elif event in (b"K", b"D", b"F") and self.active and value > 0:
            if value >= self.requested_at:
                self.requested_at = value
                self.floor_only = event == b"F"
                self.restricted = event == b"D"
                self.progress.set()
        else:
            raise ValueError(FAILED)

    def report(self, state: str) -> None:
        _save(
            self.spec.path,
            dict(
                version=1,
                attempt_id=self.spec.activation.attempt_id,
                revision=self.spec.settings.release_revision,
                parent_pid=os.getpid(),
                child_pid=self.pid,
                state=state,
                updated_at=datetime.now(UTC).isoformat(),
            ),
            first=not self.published,
        )
        self.published = True
        self.last_report = time.monotonic()

    async def _beat(self) -> None:
        while self.link.fresh:
            self.link.send(self.busy, self.bucket)
            await asyncio.sleep(1)
        self.link.close(LinkFailure.STALE)

    async def launch(self) -> None:
        # Claim this supervisor's sole attempt before creating any handles.
        # Even an interrupted spawn cannot prove that a child never existed.
        if self._launch_attempted or self.poisoned or self.stop_requested or self.closed:
            raise ValueError(FAILED)
        self._launch_attempted = True
        ours, theirs = socket.socketpair()
        try:
            self.link = Link(ours, self.receive)
        except BaseException:
            ours.close()
            theirs.close()
            raise
        try:
            try:
                self.proc = mp.get_context("spawn").Process(
                    target=_child_main, name="nexus-managed-research", args=(self.spec, theirs)
                )
                self.proc.start()
            finally:
                theirs.close()
            if not self.proc.pid:
                raise ValueError(FAILED)
            self.pid = self.proc.pid
            # Never enqueue a status frame while the interpreter is importing.
            # The liveness clock starts with the child's own ready message.
            async with asyncio.timeout(15):
                while not self.ready.is_set():
                    if self.proc.exitcode is not None or self.link.failed.is_set():
                        raise ValueError(FAILED)
                    await asyncio.sleep(0.05)
            self._ticker = asyncio.create_task(self._beat())
            binding = await asyncio.to_thread(self.spec.binding, self.pid)
            self.identity = digest(binding)
            _save(self.spec.path.with_suffix(".binding"), binding, first=True)
            self.report("starting")
        except BaseException:
            self.link.close()
            raise

    def start(self) -> None:
        if (
            self.poisoned
            or self.stop_requested
            or self.closed
            or not self.identity
            or self.proc.exitcode is not None
            or not self.link.fresh
            or self.active
        ):
            raise ValueError(FAILED)
        self.last_progress = time.monotonic()
        self.report("running")
        self.active = True
        self.link.send(b"S", self.pid)

    @property
    def healthy(self) -> bool:
        return (
            self.active
            and not self.poisoned
            and self.proc.exitcode is None
            and self.link.fresh
            and time.monotonic() - self.last_progress < _PULSE_LIMIT
        )

    def state(self, *, busy: bool, quiet: bool, bucket: datetime | None) -> None:
        status = b"B" if busy else (b"Q" if quiet else b"U")
        value = int(bucket.timestamp()) if bucket else 0
        if (status, value) != (self.busy, self.bucket):
            self.busy, self.bucket = status, value
            self.link.send(status, value)

    def priority(self, active: bool) -> None:
        self.link.send(b"P" if active else b"E")

    def revoke(self) -> None:
        self.poisoned = True
        at, last_report = time.monotonic(), self.last_report
        # Capture before revocation itself can make the child exit.
        exit_code = self.proc.exitcode
        try:
            self.report("unknown")
        finally:
            self.link.close()
            report_loss(
                self,
                at=at,
                last_report=last_report,
                exit_code=exit_code,
                max_age=_MAX_AGE,
                pulse_limit=_PULSE_LIMIT,
            )

    def request_stop(self) -> None:
        if not self.stop_requested:
            self.stop_requested = True
            self.stopping_from_healthy = self.healthy
            self.link.send(b"X")

    async def stop(self) -> bool:
        if self.closed:
            return False
        self.closed = True
        self.request_stop()
        normal = self.stopping_from_healthy
        deadline = time.monotonic() + 30
        if self._ticker is not None:
            self._ticker.cancel()
            with suppress(asyncio.CancelledError):
                await self._ticker
        try:
            # Do not kill an unidentified descendant or mistake a signal for a drain.
            while self.proc.exitcode is None:
                if time.monotonic() >= deadline:
                    if self.published:
                        self.report("unknown")
                    return False
                self.link.send(self.busy, self.bucket)
                if (
                    self.published
                    and time.monotonic() - self.last_report >= 5
                    and normal
                    and self.link.fresh
                ):
                    self.report("running")
                await asyncio.sleep(0.5)
            self.proc.join(timeout=0)
            clean = normal and self.drain_received and self.proc.exitcode == 0
            if self.published:
                self.report("stopped" if clean else "unknown")
            return clean
        except BaseException:
            if self.published:
                self.report("unknown")
            raise
        finally:
            self.link.close()
