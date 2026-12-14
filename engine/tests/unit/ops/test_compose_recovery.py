"""Use synthetic files and a fake Docker CLI, never a running local deployment."""

import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

SOURCE = Path(__file__).resolve().parents[4] / "scripts/macos/compose-recovery.py"
spec = importlib.util.spec_from_file_location("compose_recovery", SOURCE)
tool = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tool)
REV = "1" * 40
IMAGE = "sha256:" + "a" * 64
TAG = "nexus-test:local"
MARKER = "synthetic-sensitive-setting"


def patch(target, rev=REV, **extra):
    obj = {"image": IMAGE if target == tool.SEC else TAG, **extra}
    if target != tool.SEC:
        obj["environment"] = {tool.RELEASE: rev}
    return {"services": {target: obj}}


@pytest.fixture
def stack(tmp_path, monkeypatch):
    root = tmp_path.resolve()
    monkeypatch.setenv("HOME", str(root))
    infra = root / "infra"
    infra.mkdir()
    (root / "outputs").mkdir()
    temp = root / "temporary"
    temp.mkdir()
    env = infra / ".env.local"
    for key, path in dict(
        INFRA=infra, ENV=env, ARCHIVES=root / "outputs" / "compose-recovery", TEMP=temp
    ).items():
        monkeypatch.setattr(tool, key, path)

    def fixture(path, data):
        tool.write(path, data)
        return str(path)

    fixture(env, {"private": MARKER})
    base = fixture(infra / "compose.yaml", {"services": {"api": {"private": MARKER}}})
    extra = fixture(root / ".permanent.override.json", {"services": {"api": {"secret": MARKER}}})
    api = fixture(temp / "api.json", patch("api"))
    first = fixture(temp / "first.json", patch("api", rev="a" * 40))
    activation = fixture(
        temp / "worker.json",
        patch(
            "worker",
            rev="a" * 40,
            init=True,
            stop_signal="SIGINT",
            labels={tool.ACTIVATION: "f" * 32},
        ),
    )
    worker = fixture(temp / "final.json", patch("worker"))
    sender = fixture(infra / "sender.yaml", {"services": {tool.SEC: {"private": MARKER}}})
    permanent = fixture(root / "outputs" / "sender.json", {"services": {tool.SEC: {}}})
    sec = fixture(temp / "sender.json", patch(tool.SEC))
    chains = {
        "api": [base, extra, first, api],
        "worker": [base, extra, first, activation, worker],
        tool.SEC: [base, sender, permanent, sec],
    }
    state = dict(chains=chains, commands=[], image=IMAGE, revision=REV)

    def docker(*args):
        state["commands"].append(args)
        if args[0] == "inspect":
            name = args[-1].removeprefix(tool.PROJECT + "-").removesuffix("-1")
            return "\n".join(
                [
                    "1" * 64,
                    IMAGE,
                    IMAGE if name == tool.SEC else TAG,
                    "true",
                    "0",
                    state["revision"] if name == "worker" else REV,
                    tool.PROJECT,
                    name,
                    str(infra),
                    str(env),
                    ",".join(chains[name]),
                ]
            ).encode()
        if args[:2] == ("image", "inspect"):
            return state["image"].encode()
        assert args[0] == "compose" and args[-3:] == ("config", "--format", "json")
        services = {}
        files = [Path(args[i + 1]) for i, arg in enumerate(args) if arg == "-f"]
        for file in files:
            for s, overlay in json.loads(file.read_text())["services"].items():
                services.setdefault(s, {}).update(overlay)
        if state.get("drift") and files[-1].is_relative_to(tool.ARCHIVES):
            services["unrelated"] = {"fixture": MARKER}
        if state.get("change_env"):
            env.write_text("drift")
        return json.dumps({"services": services}).encode()

    monkeypatch.setattr(tool, "docker", docker)
    return state


def test_independent_recovery_and_private_manifest(stack):
    pin = tool.export("fixture")
    folder = tool.ARCHIVES / "fixture"
    assert folder.stat().st_mode & 0o777 == 0o700
    assert len(list(folder.iterdir())) == 4
    for file in folder.iterdir():
        assert file.stat().st_mode & 0o777 == 0o600
        assert MARKER not in file.read_text() and str(tool.TEMP) not in file.read_text()
    manifest = json.loads((folder / "manifest.json").read_text())
    assert manifest["services"]["worker"]["source_count"] == 5
    worker = json.loads((folder / "worker.override.json").read_text())["services"]
    assert set(worker) == {"api", "worker"}
    assert worker["api"]["environment"][tool.RELEASE] == "a" * 40
    assert worker["worker"]["environment"][tool.RELEASE] == REV
    assert worker["worker"]["init"] and worker["worker"]["stop_signal"] == "SIGINT"
    assert worker["worker"]["labels"][tool.ACTIVATION] == "f" * 32
    for file in tool.TEMP.iterdir():
        file.unlink()
    stack["commands"].clear()
    tool.verify("fixture", pin, rerender=False)
    assert not stack["commands"]
    tool.verify("fixture", pin, rerender=True)
    assert sum(cmd[0] == "compose" for cmd in stack["commands"]) == 3
    stack["image"] = "changed"
    with pytest.raises(tool.Refused, match="image_drift"):
        tool.verify("fixture", pin, rerender=True)


@pytest.mark.parametrize("key", ["drift", "revision", "change_env"])
def test_mismatch_does_not_publish(stack, key):
    stack[key] = "2" * 40
    with pytest.raises(tool.Refused):
        tool.export("fixture")
    assert not (tool.ARCHIVES / "fixture/manifest.json").exists()


@pytest.mark.parametrize("target", ["manifest", "extra", "base", "env", "output", "pin", "mode"])
def test_pin_and_all_dependencies_required(stack, target):
    pin = tool.export("fixture")
    folder = tool.ARCHIVES / "fixture"
    if target == "mode":
        folder.chmod(0o755)
    elif target == "pin":
        pin = "f" * 64
    else:
        files = dict(
            manifest=folder / "manifest.json",
            extra=Path(stack["chains"]["api"][1]),
            base=tool.INFRA / "compose.yaml",
            env=tool.ENV,
            output=folder / "api.override.json",
        )
        files[target].write_bytes(b"changed")
    with pytest.raises(tool.Refused):
        tool.verify("fixture", pin, rerender=False)


def test_no_overwrite_or_symlink(stack):
    pin = tool.export("fixture")
    with pytest.raises(FileExistsError):
        tool.export("fixture")
    tool.verify("fixture", pin, rerender=False)
    (tool.ARCHIVES / "link").symlink_to(tool.ARCHIVES / "fixture")
    with pytest.raises(tool.Refused):
        tool.verify("link", pin, rerender=False)
    with pytest.raises(tool.Refused):
        tool.export("../fixture")


def test_unknown_sensitive_field_never_copied(stack):
    path = tool.TEMP / "api.json"
    malformed = patch("api")
    malformed["services"]["api"]["environment"]["PRIVATE"] = MARKER
    path.write_text(json.dumps(malformed))
    with pytest.raises(tool.Refused):
        tool.export("fixture")
    assert not list((tool.ARCHIVES / "fixture").iterdir())
    with pytest.raises(tool.Refused, match="duplicate"):
        tool.merge_overlay(b'{"services":{},"services":{}}', "api", {})


def test_command_failure_does_not_print_raw_data(stack, monkeypatch, capsys):
    def fail(*args):
        raise subprocess.CalledProcessError(1, [MARKER], stderr=MARKER)

    monkeypatch.setattr(tool, "docker", fail)
    monkeypatch.setattr(sys, "argv", ["script", "export", "fixture"])
    assert tool.main() == 1
    captured = capsys.readouterr()
    assert captured.out == "" and captured.err == "failed_closed\n"


def test_reject_foreign_static_file_before_render(stack):
    stack["chains"]["api"][1] = str(tool.INFRA / "other.json")
    with pytest.raises(tool.Refused, match="unexpected_private_file"):
        tool.export("fixture")
    assert not any(command[0] == "compose" for command in stack["commands"])


def test_reexport_compacted_chains_has_no_previous_bundle_dependency(stack):
    tool.export("first")
    old = tool.ARCHIVES / "first"
    receipt = json.loads((old / "manifest.json").read_text())
    for service, member in receipt["services"].items():
        stack["chains"][service] = member["files"]
    pin = tool.export("second")
    old.rename(tool.ARCHIVES / "moved")
    tool.verify("second", pin, rerender=True)
