"""Run the real local Web launcher against a protected fixture configuration."""

import json
import os
import socket
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[4] / "scripts/macos/web-local-service.py"


@pytest.fixture
def local_web(tmp_path):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    (tmp_path / ".gitignore").write_text("infra/.env*\n")
    (tmp_path / "infra").mkdir()
    config = tmp_path / "infra/.env.local"
    config.write_text(
        "NEXUS_ENV=development\nNEXUS_ENGINE_BASE_URL=http://127.0.0.1:8000\n"
        "NEXUS_ENGINE_HMAC_CURRENT_SECRET=file-secret-canary\n"
        "NEXUS_ENGINE_HMAC_CURRENT_KEY_ID=current\nALPACA_API_KEY_ID=broker-canary\n"
    )
    config.chmod(0o600)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    npm = bin_dir / "npm"
    npm.write_text(
        f"#!{sys.executable}\nimport os,json,sys\n"
        'print(json.dumps({"argv":sys.argv[1:],"cwd":os.getcwd(),'
        '"business":{k:v for k,v in os.environ.items() '
        'if k.startswith(("NEXUS_","ALPACA_","OPENAI_","DATABASE"))}}))\n'
    )
    npm.chmod(0o700)
    env = dict(
        HOME=str(tmp_path),
        PATH=str(bin_dir) + os.pathsep + os.environ["PATH"],
        NEXUS_ENGINE_BASE_URL="https://process.invalid",
        NEXUS_ENGINE_HMAC_CURRENT_SECRET="process-secret-canary",
        OPENAI_API_KEY="model-canary",
        ALPACA_API_KEY_ID="process-broker-canary",
    )
    return tmp_path, config, env


def run(local_web, *args):
    root, _, env = local_web
    return subprocess.run(
        [sys.executable, str(SCRIPT), "--repo-root", str(root), *args],
        env=env,
        capture_output=True,
        text=True,
    )


def test_protected_file_is_authority_and_only_bff_credentials_reach_web(local_web):
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    result = run(local_web, "--port", str(port))
    assert result.returncode == 0, result.stderr
    data = json.loads(result.stdout)
    assert data["cwd"] == str(local_web[0])
    assert data["argv"] == ["run", "dev", "--", "--host", "127.0.0.1", "--port", str(port)]
    assert data["business"] == {
        "NEXUS_ENV": "development",
        "NEXUS_ENGINE_BASE_URL": "http://127.0.0.1:8000",
        "NEXUS_ENGINE_HMAC_CURRENT_SECRET": "file-secret-canary",
        "NEXUS_ENGINE_HMAC_CURRENT_KEY_ID": "current",
    }


@pytest.mark.parametrize(
    "url",
    [
        "https://remote.invalid",
        "http://user:password@127.0.0.1:8000",
        "http://127.0.0.1:8000/?secret=canary",
        "http://127.0.0.1:bad",
        "http://127.0.0.1:65536",
        "http://127.0.0.1:0",
    ],
)
def test_nonlocal_or_credential_bearing_engine_target_is_rejected(local_web, url):
    _, config, _ = local_web
    config.write_text(f"NEXUS_ENGINE_BASE_URL={url}\nNEXUS_ENGINE_HMAC_SECRET=canary\n")
    result = run(local_web, "--check")
    assert result.returncode == 2
    assert json.loads(result.stdout)["code"] == "LOCAL_WEB_ENGINE_TARGET_INVALID"
    assert "canary" not in result.stdout + result.stderr


def test_configuration_error_is_redacted_and_does_not_start_npm(local_web):
    local_web[1].write_text("NEXUS_ENGINE_BASE_URL=http://127.0.0.1:8000\n")
    result = run(local_web)
    assert result.returncode == 2
    assert json.loads(result.stdout)["code"] == "LOCAL_WEB_BFF_CONFIG_REQUIRED"
    assert "canary" not in result.stdout + result.stderr


def test_insecure_file_is_rejected_without_printing_contents(local_web):
    local_web[1].chmod(0o644)
    result = run(local_web, "--check")
    assert result.returncode == 2
    assert json.loads(result.stdout)["code"] == "LOCAL_ENV_UNSAFE"
    assert "canary" not in result.stdout + result.stderr


def test_check_is_zero_launch_and_occupied_port_does_not_start_second_web(local_web):
    result = run(local_web, "--check")
    assert result.returncode == 0
    assert json.loads(result.stdout)["code"] == "LOCAL_WEB_CONFIG_READY"
    assert "canary" not in result.stdout + result.stderr
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        result = run(local_web, "--port", str(listener.getsockname()[1]))
    assert result.returncode == 2
    assert json.loads(result.stdout)["code"] == "LOCAL_WEB_PORT_IN_USE"


@pytest.mark.parametrize("current", [False, True])
def test_legacy_secret_is_normalized_to_real_worker_binding(local_web, current):
    _, config, _ = local_web
    config.write_text(
        "NEXUS_ENGINE_BASE_URL=http://127.0.0.1:8000\n"
        "NEXUS_ENGINE_HMAC_SECRET=legacy-canary\n"
        + ("NEXUS_ENGINE_HMAC_CURRENT_SECRET=current-canary\n" if current else "")
    )
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    result = run(local_web, "--port", str(port))
    assert result.returncode == 0, result.stderr
    business = json.loads(result.stdout)["business"]
    assert business["NEXUS_ENGINE_HMAC_CURRENT_SECRET"] == (
        "current-canary" if current else "legacy-canary"
    )
    assert "NEXUS_ENGINE_HMAC_SECRET" not in business
