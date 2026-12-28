import hashlib
import json
import os
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from nexus.ops.split_exit_evidence import idle_origin, load_idle_exit


def _put(path, obj):
    data = json.dumps(obj).encode()
    path.write_bytes(data)
    path.chmod(0o600)
    return hashlib.sha256(data).hexdigest()


@pytest.fixture
def original(tmp_path, monkeypatch):
    root = tmp_path.resolve()
    folder = root / ".secrets/nexus-agent-paper"
    folder.mkdir(parents=True)
    (root / "infra").mkdir()
    config = _put(root / "infra/.env.local", {})
    account, attempt = uuid4(), uuid4()
    revision = "c" * 40
    end = datetime.now(UTC) - timedelta(minutes=2)

    def when(shift):
        return (end + timedelta(seconds=shift)).isoformat()

    active = dict(
        attempt_id=str(attempt),
        phase="activated",
        reason="READY",
        revision=revision,
        generation=1,
        pid=12345,
        process_started="start",
        boot="boot",
    )
    inactive = dict(
        active,
        phase="exited",
        reason="unclassified",
        exit_stage="host_loop",
        exit_code="AGENT_PAPER_LOOP_RESULT_UNKNOWN",
    )
    file = folder / f"recovery-activation-{attempt}.json"
    exit_hash = _put(file, inactive)
    os.utime(file, (end.timestamp(), end.timestamp()))
    exited_at = datetime.fromtimestamp(file.stat().st_mtime, UTC)
    binding = _put(
        folder / f"research-process-{attempt}.binding",
        dict(
            attempt=str(attempt),
            revision=revision,
            generation=1,
            boot="boot",
            account=str(account),
            calendar=str(uuid4()),
            parent=12345,
            parent_start="start",
            child=12346,
            config=config,
            started=when(-90),
        ),
    )
    child = _put(
        folder / f"research-process-{attempt}.json",
        dict(
            attempt_id=str(attempt),
            revision=revision,
            parent_pid=12345,
            child_pid=12346,
            state="unknown",
            updated_at=when(-1),
        ),
    )

    def saved(name, shift, **kwargs):
        directory = root / "outputs/backups" / name
        directory.mkdir(parents=True)
        tables = _put(directory / "table-digests.json", {"events": "test"})
        manifest = _put(
            directory / "deployment-manifest.json",
            dict(
                schema="0162_sdk_astra_budget",
                snapshot_utc=when(shift),
                table_count=1,
                table_digests_sha256=tables,
                source_revision=revision,
                split_binding_sha256=binding,
                healthy_sha256="heartbeat",
                **kwargs,
            ),
        )
        receipt = json.dumps(
            dict(
                snapshot_utc=when(shift),
                manifest_sha256=manifest,
                table_content_exact=True,
                object_references_exact=True,
            )
        )
        return dict(
            directory=name,
            manifest=manifest,
            readback=receipt,
            restore=hashlib.sha256(receipt.encode()).hexdigest(),
        )

    before = saved("before", -120)
    prior = hashlib.sha256(json.dumps(active).encode()).hexdigest()
    frozen = saved(
        "frozen",
        -60,
        source_backup_sha256=before["manifest"],
        source_restore_receipt_sha256=before["restore"],
        activation_receipt_sha256=prior,
    )
    stopped = saved("stopped", 60, activation_receipt_sha256=exit_hash)
    token = dict(
        contract="published_idle_v1",
        prior_seal="seal",
        binding=binding,
        child=child,
        exit=exit_hash,
        active=json.dumps(active),
        active_receipt=prior,
        before=before,
        frozen=frozen,
        stopped=stopped,
    )

    def gone(pid, sig):
        assert pid in (12345, 12346) and sig == 0
        raise ProcessLookupError

    monkeypatch.setattr(os, "kill", gone)
    params = dict(
        root=root,
        account=account,
        attempt=attempt,
        revision=revision,
        exit_hash=exit_hash,
        exited_at=exited_at,
        binding_seal="seal",
    )
    return params, folder / f"split-idle-{attempt}.json", token


def test_absence_uses_existing_loss_check_and_origin_binds_proof(original):
    params, path, token = original
    assert load_idle_exit(**params) is None
    digest = _put(path, token)
    proof = load_idle_exit(**params)
    assert proof and proof["proof"] == digest
    assert idle_origin("x", proof) != idle_origin("x", dict(proof, proof="y"))


@pytest.mark.parametrize(
    "fault",
    [
        "parent",
        "child",
        "corrupt",
        "link",
        "permission",
        "restore",
        "active",
        "exit",
        "binding",
        "seal",
        "account",
        "time",
        "database",
        "config",
        "revision",
    ],
)
def test_invalid_proof_cannot_fall_back(original, monkeypatch, fault):
    params, path, token = original
    _put(path, token)
    if fault in ("parent", "child"):

        def alive(pid, sig):
            if pid == (12345 if fault == "parent" else 12346):
                return
            raise ProcessLookupError

        monkeypatch.setattr(os, "kill", alive)
    elif fault == "link":
        path.symlink_to(path.rename(path.with_suffix(".old")))
    elif fault == "permission":
        path.chmod(0o644)
    elif fault == "corrupt":
        path.write_text("x")
    elif fault == "restore":
        token["stopped"]["restore"] = "wrong"
        _put(path, token)
    elif fault in ("active", "exit", "binding"):
        _put(path, dict(token, **{fault: "{}"}))
    elif fault == "seal":
        params["binding_seal"] = "other"
    elif fault == "account":
        params["account"] = uuid4()
    elif fault == "time":
        params["exited_at"] += timedelta(seconds=1)
    elif fault == "database":
        _put(params["root"] / "outputs/backups/before/table-digests.json", {})
    elif fault == "config":
        _put(params["root"] / "infra/.env.local", {"other": True})
    else:
        params["revision"] = "f" * 40
    with pytest.raises(ValueError, match="AGENT_PAPER_RECOVERY_SCOPE_INVALID"):
        load_idle_exit(**params)


@pytest.mark.parametrize(
    "fault",
    [
        "ok",
        "digest",
        "second",
        "running",
        "uid",
        "pid",
        "child",
        "status",
        "stop75",
        "pending75",
        "mismatch75",
        "active",
        "other",
        "newer",
        "pulse",
    ],
)
def test_held_exit_requires_both_original_pre_exit_observations(original, fault):
    params, path, token = original
    root = params["root"]
    attempt = str(params["attempt"])
    version = params["revision"]

    def at(n):
        return (params["exited_at"] + timedelta(seconds=n)).isoformat()

    # Use the exact stored timestamp representation from the original binding.
    binding = json.loads((path.parent / f"research-process-{attempt}.binding").read_bytes())
    prior = dict(
        stage="research_only_startup",
        reason="RESEARCH_ONLY_ACTIVE",
        consecutive=0,
        total=0,
        pause_outcome=None,
        notifications_allowed=False,
        split_identity=token["binding"],
        operation_id=attempt,
        sealed_history=token["prior_seal"],
        started=binding["started"],
        recorded_at=at(-84),
        version="paper+" + version,
    )
    hold = dict(
        prior,
        stage="astra_admission",
        prior=prior,
        reason="RESEARCH_PROCESS_UNAVAILABLE",
        consecutive=1,
        total=1,
        held_at=at(-77),
        next_slot_only=False,
    )

    def observation(n):
        return dict(
            receipt=dict(
                version=1,
                attempt_id=attempt,
                revision=version,
                parent_pid=12345,
                child_pid=12346,
                state="held",
                updated_at=at(n - 1),
            ),
            checked_at=at(n),
            first_pulse="e" * 64,
            identity=token["binding"],
            observed=[12346, 12345, os.getuid(), "Z"],
            direct_descendants=0,
        )

    first = observation(-66)
    second = observation(-44)
    if fault == "second":
        second = first
    if fault == "running":
        second["receipt"]["state"] = "running"
    if fault == "uid":
        first["observed"][2] += 1
    if fault == "pid":
        second["observed"][0] += 1
    if fault == "child":
        second["direct_descendants"] = 1
    if fault == "active":
        hold["consecutive"] = 0
    if fault == "other":
        hold["reason"] = "ASTRA_NO_RELOAD_UNCONFIRMED"
    if fault == "newer":
        second["checked_at"] = at(1)
    if fault == "pulse":
        second["first_pulse"] = "b" * 64
    token.update(
        contract="published_held_v2",
        held=json.dumps(hold),
        held_process=json.dumps(first),
        held_after=json.dumps(second),
    )
    if fault.endswith("75"):
        receipt = path.parent / f"recovery-activation-{attempt}.json"
        old = json.loads(receipt.read_bytes())
        del old["exit_stage"], old["exit_code"]
        token["exit"] = params["exit_hash"] = _put(receipt, old)
        ts = params["exited_at"].timestamp()
        os.utime(receipt, (ts, ts))
        if fault == "pending75":
            receipt.with_suffix(".write-pending").touch()
    for name in ("frozen", "stopped"):
        obj = token[name]
        manifest = root / "outputs/backups" / obj["directory"] / "deployment-manifest.json"
        doc = json.loads(manifest.read_bytes())
        for key in ("held", "held_process", "held_after"):
            doc[key + "_sha256"] = hashlib.sha256(token[key].encode()).hexdigest()
        if name == "frozen":
            doc.update(source_receipt_kind="research_only_held_before_stop")
        else:
            doc.update(
                source_receipt_kind="research_only_held_after_stop",
                activation_receipt_sha256=token["exit"],
                exit_status=75 if fault in ("status", "stop75", "pending75") else 1,
                child_exit_sha256=token["child"],
            )
        obj["manifest"] = _put(manifest, doc)
        obj["readback"] = json.dumps(
            dict(json.loads(obj["readback"]), manifest_sha256=obj["manifest"])
        )
        obj["restore"] = hashlib.sha256(obj["readback"].encode()).hexdigest()
    if fault == "digest":
        token["held"] += " "
    _put(path, token)
    if fault in ("ok", "stop75"):
        proof = load_idle_exit(**params)
        if fault == "stop75":
            from nexus.ops.split_exit_evidence import load_held_stop_75

            assert proof["exit_status"] == 75
            producer = dict(
                active_attempt=dict(
                    runtime_mode="research_only",
                    id=attempt,
                    revision=version,
                    clean_monitor_seal=token["prior_seal"],
                    generation=1,
                    boot="boot",
                ),
                boot="boot",
                instance=dict(pid=12345, started="start"),
                receipt_sha256=token["exit"],
            )
            assert load_held_stop_75(root, producer) == proof["proof"]
            with pytest.raises(ValueError):
                load_held_stop_75(root, dict(producer, boot="other"))
        assert proof["contract"] == "published_held_v2"
        assert proof["held"] == hold
    else:
        with pytest.raises(ValueError, match="AGENT_PAPER_RECOVERY_SCOPE_INVALID"):
            load_idle_exit(**params)


def test_observed_contract_cannot_relabel_a_pre_stop_witness(original):
    from nexus.ops.split_exit_evidence import OBSERVED

    params, path, token = original
    _put(path, dict(token, contract=OBSERVED))
    with pytest.raises(ValueError, match="AGENT_PAPER_RECOVERY_SCOPE_INVALID"):
        load_idle_exit(**params)


def _observed_held(original, fault):
    from nexus.ops.split_exit_evidence import HELD_OBSERVED

    params, path, token = original
    root = params["root"]
    revision = params["revision"]
    end = params["exited_at"]

    def uid():
        return str(uuid4())

    def at(n):
        return (end + timedelta(seconds=n)).isoformat()

    def ts(n):
        return (end + timedelta(seconds=n)).timestamp()

    def ns(n):
        return int(ts(n) * 1_000_000_000)

    def compact(obj):
        return json.dumps(obj, sort_keys=True, separators=(",", ":"))

    def digest(data):
        return hashlib.sha256(data.encode()).hexdigest()

    def store(key, doc):
        token[key] = compact(doc)
        return digest(token[key])

    def raw(doc):
        return json.dumps(doc, sort_keys=True) + "\n"

    def identity(number, when, encoded):
        return [1, number, ns(when), ns(when), len(encoded.encode())]

    token.update(contract=HELD_OBSERVED, prior_seal="4" * 64, monitor_started_at=at(-254))
    params["binding_seal"] = token["prior_seal"]
    name = str(params["attempt"])
    activation = path.parent / f"recovery-activation-{name}.json"
    actor = dict(json.loads(token["active"]), version=1, generation=uid(), boot=uid())
    active_raw = raw(actor)
    token.update(active=active_raw, active_receipt=digest(active_raw))
    exit_raw = raw(
        dict(
            json.loads(activation.read_bytes()),
            **{key: actor[key] for key in ("version", "generation", "boot")},
        )
    )
    activation.write_text(exit_raw)
    os.utime(activation, (end.timestamp(), end.timestamp()))
    token["exit"] = params["exit_hash"] = digest(exit_raw)
    if fault == "pending":
        activation.with_suffix(".write-pending").touch()
    binding_path = path.parent / f"research-process-{name}.binding"
    binding = dict(
        json.loads(binding_path.read_bytes()),
        generation=actor["generation"],
        boot=actor["boot"],
        calendar=uid(),
        child_start="child",
    )
    token["binding"] = _put(binding_path, binding)
    prior_actor, monitor_actor = uid(), uid()
    old, limited_owner, live_owner = (
        dict(pid=12340, started="source"),
        dict(pid=12341, started="monitor"),
        dict(pid=12345, started="start"),
    )
    previous = dict(
        id=prior_actor,
        generation=uid(),
        boot=actor["boot"],
        revision="a" * 40,
        runtime_mode="research_only",
    )
    seal, proof, pin = token["prior_seal"], "3" * 64, "1" * 64
    limited = dict(
        id=monitor_actor,
        generation=uid(),
        boot=actor["boot"],
        revision=revision,
        at=ts(-270),
        old_instance=old,
        runtime_mode="monitor_only",
        exit_reconciliation_sha256=proof,
    )

    def receipt(attempt, owner):
        return dict(
            version=1,
            attempt_id=attempt["id"],
            pid=owner["pid"],
            process_started=owner["started"],
            boot=attempt["boot"],
            generation=attempt["generation"],
            revision=attempt["revision"],
            phase="exited",
        )

    previous_hash = store(
        "previous",
        dict(
            receipt(previous, old),
            reason="unclassified",
            exit_stage="host_loop",
            exit_code="AGENT_PAPER_LOOP_RESULT_UNKNOWN",
        ),
    )
    monitor = dict(receipt(limited, limited_owner), reason="stop_requested")
    monitor_hash = store("monitor", monitor)
    file_id = identity(2, -212, token["monitor"])
    stop_proof = dict(boot=actor["boot"], instance=limited_owner, generation=uid(), exit=0)
    stop = digest(
        json.dumps([limited, stop_proof, monitor, file_id, actor["boot"]], sort_keys=True)
    )
    active = dict(
        id=name,
        generation=actor["generation"],
        boot=actor["boot"],
        revision=revision,
        runtime_mode="research_only",
        old_instance=limited_owner,
        at=ts(-164),
        clean_monitor_stop=stop,
        clean_monitor_stop_hold="2" * 64,
        clean_monitor_seal=seal,
    )
    archive = dict(
        consumed_by=monitor_actor,
        attempt_id=prior_actor,
        evidence_sha256=proof,
        archive_reason="SUCCESSOR_ACTIVATED",
        consumer_attempt=limited,
        enable_generation=limited["generation"],
        confirmed_instance=limited_owner,
        archived_at=ts(-252),
    )
    if fault == "consumed":
        archive["consumed_by"] = name
    if fault == "intervening":
        archive["consumer_attempt"] = previous
    before = dict(
        attempts=[dict(id=uid()) for _ in range(372)] + [previous],
        boot=actor["boot"],
        revision=previous["revision"],
        generation=previous["generation"],
        desired="enabled",
        reason="EXIT_UNCLASSIFIED",
        stopped_confirmed=False,
        root="development",
        env_file="settings",
        project="nexus-fosun-live",
        schema="0162_sdk_astra_budget",
        config_hash=binding["config"],
        sdk_astra_config_hash=binding["config"],
        active_attempt=previous,
        instance=old,
    )
    old_hash = store("previous_manager", before)
    live = dict(
        before,
        attempts=before["attempts"] + [limited, active],
        active_attempt=active,
        instance=live_owner,
        generation=active["generation"],
        revision=revision,
        exit_reconciliation_history=[archive],
        reason="DEGRADED_INTAKE_BLOCKED",
        stop_proof=stop_proof,
        checked_at=ts(-40),
    )
    if fault == "history":
        live["attempts"][34] = {"id": uid()}
    if fault == "stop":
        live["stop_proof"]["generation"] = uid()
    frozen_hash = store("frozen_manager", live)
    disabled = dict(live, desired="disabled", generation=uid(), checked_at=ts(-15))
    token["disabled_generation"] = disabled["generation"]
    closed = dict(disabled, desired="maintenance", generation=uid())
    if fault == "relabel":
        closed["reason"] = "EXIT_UNCLASSIFIED"
    stopped_hash = store("manager", closed)
    quiet = dict.fromkeys(
        (
            "parent_absent",
            "child_absent",
            "descendants_absent",
            "service_inactive",
            "no_runner",
            "no_loaded_agent_work",
        ),
        True,
    )
    if fault == "descendant":
        quiet["descendants_absent"] = False
    capture = store(
        "capture",
        dict(
            manager=digest(raw(closed)),
            desired="maintenance",
            observed_at=at(0),
            exit_status=1,
            binding=token["binding"],
            child=token["child"],
            activation=token["exit"],
            receipt_identity=identity(4, 0, exit_raw),
            quiescence=quiet,
            checked_at=at(14 if fault == "early" else 35),
        ),
    )
    source = dict(
        operation_id=name,
        version="paper+" + revision,
        started=binding["started"],
        recorded_at=at(-84),
        stage="research_only_startup",
        reason="RESEARCH_ONLY_ACTIVE",
        total=0,
        consecutive=0,
        split_identity=token["binding"],
        notifications_allowed=False,
        pause_outcome=None,
        sealed_history=seal,
        clean_stop=stop,
        source_hold=active["clean_monitor_stop_hold"],
    )
    hold = dict(
        source,
        stage="astra_admission",
        reason="RESEARCH_PROCESS_UNAVAILABLE",
        total=1,
        consecutive=1,
        prior=source,
        held_at=at(-41),
        next_slot_only=False,
    )
    pair = digest(
        compact(
            [
                [name, revision, 12345, 12346, "running"],
                dict(pid=12346, started="child"),
                live_owner,
            ]
        )
    )
    process = digest(compact([active, live_owner, binding["started"], pair]))
    first = store("first_pulse", dict(at=ts(-80), seen=at(-81), child=at(-82), process=process))

    def observed(n):
        return dict(
            identity=token["binding"],
            first_pulse=first,
            receipt=dict(
                version=1,
                attempt_id=name,
                revision=revision,
                parent_pid=12345,
                child_pid=12346,
                state="held",
                updated_at=at(n),
            ),
            checked_at=at(n + 1),
            observed=[12346, 12345, os.getuid(), "Z"],
            direct_descendants=0,
        )

    observed_monitor = dict(
        at=ts(-250),
        seen=at(-251),
        child=None,
        process=digest(compact([limited, limited_owner, at(-254), None])),
    )
    accepted = dict(
        revision=revision,
        pin=pin,
        proof=proof,
        process=process,
        advanced=True,
        distinct_research_child=True,
        child_report_advanced=True,
    )
    if fault == "mix":
        accepted.update(process=observed_monitor["process"])
    if fault == "monitor":
        observed_monitor.update(process=process)
    if fault == "file":
        file_id[1] += 1
    token.update(
        monitor_file_identity=file_id, activation_file_identity=identity(3, -89, active_raw)
    )
    common = dict(
        authority_digest="7" * 64,
        monitor_started_at=token["monitor_started_at"],
        monitor_file_identity=file_id,
        activation_file_identity=token["activation_file_identity"],
        source_proof_v6_sha256=proof,
        plan_sha256=pin,
        split_binding_sha256=token["binding"],
        previous_research_exit_sha256=previous_hash,
        consumed_monitor_exit_sha256=monitor_hash,
        first_pulse_sha256=first,
        held_sha256=store("held", hold),
        held_process_sha256=store("held_process", observed(-39)),
        held_after_sha256=store("held_after", observed(-39 if fault == "reuse" else -18)),
        accepted_readback_sha256=store("accepted", accepted),
        accepted_mtime_ns=ns(-38 if fault == "late" else -49),
        observed_monitor_sha256=store("observed_monitor", observed_monitor),
        admitted_sha256=store(
            "admitted", dict(manager="f" * 64, pin=pin, at=ts(-170), stop=stop, seal=seal)
        ),
        drain_sha256=store(
            "drain",
            dict(time=ts(-243 if fault == "short" else -215), op="stop", script="e" * 64, pin=pin),
        ),
        drained_sha256=store("drained", dict(exit=0, status="stopped")),
        resume_sha256=store(
            "resume", dict(time=ts(-169), op="start", script="e" * 64, pin=pin, manager="f" * 64)
        ),
    )

    def update(which, shift, **data):
        item = token[which]
        document = root / "outputs/backups" / which / "deployment-manifest.json"
        manifest = dict(json.loads(document.read_bytes()), **data, snapshot_utc=at(shift))
        item["manifest"] = _put(document, manifest)
        item["readback"] = compact(
            dict(
                json.loads(item["readback"]),
                manifest_sha256=item["manifest"],
                snapshot_utc=at(shift),
            )
        )
        item["restore"] = digest(item["readback"])

    update(
        "before",
        -300,
        authority_digest="7" * 64,
        source_receipt_kind="research_only_373_exit1_post_only",
        exit_status=1,
        post_only=True,
        explicit_prestop_snapshot=False,
        source_revision=previous["revision"],
        source_receipt_sha256=old_hash,
        activation_receipt_sha256=previous_hash,
        activation_mtime_ns=ns(-330),
    )
    update(
        "frozen",
        -30,
        **common,
        source_receipt_kind="research_only_held_before_stop",
        source_backup_sha256=token["before"]["manifest"],
        source_restore_receipt_sha256=token["before"]["restore"],
        source_receipt_sha256=frozen_hash,
        source_desired="enabled",
        activation_receipt_sha256=token["active_receipt"],
    )
    update(
        "stopped",
        60,
        **common,
        source_receipt_kind="research_only_held_after_stop",
        source_backup_sha256=token["frozen"]["manifest"],
        source_restore_receipt_sha256=token["before" if fault == "bypass" else "frozen"]["restore"],
        source_receipt_sha256=stopped_hash,
        source_desired="maintenance",
        activation_receipt_sha256=token["exit"],
        disabled_checked_at=disabled["checked_at"],
        disabled_manager_sha256=digest(raw(disabled)),
        manager_original_sha256=digest(raw(closed)),
        exit_capture_sha256=capture,
        exit_status=1,
        child_exit_sha256=token["child"],
    )
    if fault == "downgrade":
        token["contract"] = "published_held_v2"
    _put(path, token)
    return params, previous, limited


@pytest.mark.parametrize(
    "fault",
    [
        "ok",
        "consumed",
        "intervening",
        "history",
        "stop",
        "relabel",
        "descendant",
        "early",
        "mix",
        "monitor",
        "file",
        "late",
        "reuse",
        "short",
        "pending",
        "downgrade",
        "bypass",
    ],
)
def test_held_observed_requires_complete_lineage_and_quiescence(original, fault):
    from nexus.ops.split_exit_evidence import HELD_OBSERVED

    params, previous, limited = _observed_held(original, fault)
    if fault != "ok":
        with pytest.raises(ValueError, match="AGENT_PAPER_RECOVERY_SCOPE_INVALID"):
            load_idle_exit(**params)
        return
    result = load_idle_exit(**params)
    assert result["contract"] == HELD_OBSERVED
    assert result["predecessor"] == previous["id"] and result["previous"] == limited["id"]
    assert result["monitor_started_at"] < result["monitor_exited_at"] < result["started_at"]
    assert (
        result["started_at"]
        <= result["activated_at"]
        < result["snapshot_at"]
        < result["stopped_at"]
    )
    assert idle_origin("direct", result) != idle_origin(
        "direct", dict(result, contract="published_held_v2")
    )


@pytest.mark.parametrize(
    "fault",
    [
        "ok",
        "status",
        "descendant",
        "boot",
        "wrong_version",
        "fake_stop",
        "before_exit",
        "reused_capture",
        "incident",
        "source_files",
        "handler",
        "stale_manager",
        "stale_process",
        "downgrade",
        "mixed",
        "other_index",
        "changed_receipt",
        "signal",
        "activated",
        "late_child",
        "rebooted",
        "manager_instance",
        "timestamp",
        "ambiguous",
    ],
)
def test_one_interrupted_host_needs_live_witness_and_two_real_post_exit_reads(
    original, monkeypatch, fault
):
    from nexus.ops import split_held_observed as multi
    from nexus.ops.split_exit_evidence import INTERRUPTED

    params, path, token = original
    _observed_held(original, "ok")
    monkeypatch.setattr(multi, "_SOURCE_375", params["revision"])

    def at(n):
        return params["exited_at"] + timedelta(seconds=n)

    def store(key, doc):
        token[key] = json.dumps(doc, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(token[key].encode()).hexdigest()

    token.update(
        contract=INTERRUPTED,
        incident_sha256=multi._INCIDENT,
        activation_confirmed_by=json.loads(token["held"])["prior"]["recorded_at"],
    )
    for k in ("activation_file_identity", "disabled_generation", "held_after"):
        token.pop(k)
    active = dict(json.loads(token["frozen_manager"]), failure_streak=2)
    before = store("initial_manager", active)
    capture = json.loads(token["capture"])
    for i, (name, manager, proof) in enumerate(
        (("frozen", "frozen_manager", "first_capture"), ("stopped", "manager", "capture")), 1
    ):
        item = token[name]
        f = params["root"] / "outputs/backups" / name / "deployment-manifest.json"
        post = dict(
            active, reason="EXIT_UNCLASSIFIED", failure_streak=0, checked_at=at(31 * i).timestamp()
        )
        if fault == "stale_manager" and i == 2:
            post["generation"] = str(uuid4())
        if fault == "rebooted":
            post["boot"] = str(uuid4())
        current = store(manager, post)
        checked = at(32 * i).isoformat()
        stamp = at(38 * i).isoformat()
        if fault == "before_exit" and i == 1:
            stamp = at(-1).isoformat()
        if fault == "reused_capture" and i == 2:
            checked = at(32).isoformat()
        cap = dict(
            capture,
            manager=multi._manager_hash(post),
            desired="enabled",
            checked_at=checked,
            source_revision=params["revision"],
            source_code_sha256=multi._SOURCE_FILES,
            managed_clean=True,
            active_receipt_sha256=token["active_receipt"],
            job_last_exit_code=1,
            job_pid=None,
            status="inactive",
            label="com.nexus.agent-paper-loop",
            boot=active["boot"],
            instance=active["instance"],
        )
        if fault == "descendant":
            cap["quiescence"]["descendants_absent"] = False
        if fault == "status":
            cap["exit_status"] = 75
        if fault == "signal":
            cap["job_last_exit_code"] = 75
        if fault == "boot":
            cap["boot"] = str(uuid4())
        if fault == "manager_instance":
            cap["instance"] = None
        if fault == "changed_receipt" and i == 2:
            cap["receipt_identity"][1] += 1
        if fault == "source_files":
            cap["source_code_sha256"] = "0" * 64
        if fault == "handler":
            cap["managed_clean"] = False
        if fault == "stale_process":
            cap["job_pid"] = 12345
        if fault == "wrong_version":
            cap["source_revision"] = "2" * 40
        document = json.loads(f.read_bytes())
        for k in (
            "disabled_checked_at",
            "disabled_manager_sha256",
            "activation_file_identity",
            "held_after_sha256",
        ):
            document.pop(k, None)
        parent = token["before" if i == 1 else "frozen"]
        document.update(
            source_receipt_kind="research_only_375_exit1_post_only",
            source_backup_sha256=parent["manifest"],
            source_restore_receipt_sha256=parent["restore"],
            source_desired="enabled",
            activation_receipt_sha256=token["exit"],
            active_receipt_sha256=token["active_receipt"],
            source_receipt_sha256=current,
            post_only=True,
            post_index=i,
            explicit_prestop_snapshot=False,
            exit_status=1,
            child_exit_sha256=token["child"],
            manager_original_sha256=cap["manager"],
            source_code_sha256=multi._SOURCE_FILES,
            incident_sha256=multi._INCIDENT,
            initial_manager_sha256=before,
            activation_confirmed_by=token["activation_confirmed_by"],
            exit_capture_sha256=store(proof, cap),
            snapshot_utc=stamp,
        )
        if fault == "mixed" and i == 1:
            document["source_receipt_kind"] = "research_only_held_before_stop"
        if fault == "other_index" and i == 2:
            document["post_index"] = 1
        item["manifest"] = _put(f, document)
        item["restore"] = hashlib.sha256(
            json.dumps(
                dict(
                    json.loads(item["readback"]),
                    manifest_sha256=item["manifest"],
                    snapshot_utc=stamp,
                )
            ).encode()
        ).hexdigest()
        item["readback"] = json.dumps(
            dict(json.loads(item["readback"]), manifest_sha256=item["manifest"], snapshot_utc=stamp)
        )
    token["manager_checked_at"] = json.loads(token["manager"])["checked_at"]
    if fault != "ambiguous":
        del token["manager"]
    if fault == "timestamp":
        token["manager_checked_at"] += 1.0
    if fault == "fake_stop":
        token["disabled_generation"] = str(uuid4())
    if fault == "activated":
        token["activation_file_identity"] = [1, 2, 3, 4, 5]
    if fault == "incident":
        token["incident_sha256"] = "1" * 64
    if fault == "downgrade":
        token["contract"] = "published_held_observed_v4"
    if fault == "late_child":
        token["held_after"] = token["held_process"]
    _put(path, token)
    if fault != "ok":
        with pytest.raises(ValueError):
            load_idle_exit(**params)
        return
    value = load_idle_exit(**params)
    assert value["contract"] == INTERRUPTED and "activated_at" not in value
    assert value["activation_confirmed_by"] == token["activation_confirmed_by"]
    assert params["exited_at"].isoformat() < value["snapshot_at"] < value["stopped_at"]
