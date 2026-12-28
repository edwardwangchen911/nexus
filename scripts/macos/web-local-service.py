"""Start the loopback Web with only its protected BFF configuration."""

import argparse
import json
import os
import shutil
import socket
import stat
from pathlib import Path
from urllib.parse import urlsplit

from dotenv import dotenv_values
from nexus.ops.local_stack import LocalStackConfigurationError, _validate_local_env

BFF_KEYS = (
    "NEXUS_ENV",
    "NEXUS_ENGINE_BASE_URL",
    "NEXUS_ENGINE_HMAC_CURRENT_KEY_ID",
    "NEXUS_ENGINE_HMAC_CURRENT_SECRET",
)
RUNTIME_KEYS = (
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "SHELL",
    "TMPDIR",
    "LANG",
    "LC_ALL",
    "SSL_CERT_FILE",
    "NODE_EXTRA_CA_CERTS",
)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-root", type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument("--env-file", type=Path, default=Path("infra/.env.local"))
    parser.add_argument("--port", type=int, default=3000)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    try:
        root = args.repo_root.resolve()
        path = args.env_file if args.env_file.is_absolute() else root / args.env_file
        path = _validate_local_env(root, path)
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
        with os.fdopen(descriptor) as stream:
            info = os.fstat(stream.fileno())
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.getuid()
                or stat.S_IMODE(info.st_mode) != 0o600
            ):
                raise LocalStackConfigurationError("LOCAL_ENV_UNSAFE")
            config = dotenv_values(stream=stream, interpolate=False)
        try:
            base = urlsplit(config.get("NEXUS_ENGINE_BASE_URL") or "")
            engine_port = base.port
        except ValueError:
            raise LocalStackConfigurationError("LOCAL_WEB_ENGINE_TARGET_INVALID") from None
        if (
            base.scheme not in {"http", "https"}
            or base.hostname not in {"localhost", "127.0.0.1", "::1"}
            or engine_port == 0
            or base.username
            or base.password
            or base.query
            or base.fragment
            or base.path not in {"", "/"}
        ):
            raise LocalStackConfigurationError("LOCAL_WEB_ENGINE_TARGET_INVALID")
        secret = config.get("NEXUS_ENGINE_HMAC_CURRENT_SECRET") or config.get(
            "NEXUS_ENGINE_HMAC_SECRET"
        )
        if not secret:
            raise LocalStackConfigurationError("LOCAL_WEB_BFF_CONFIG_REQUIRED")
        if not 1 <= args.port <= 65535:
            raise LocalStackConfigurationError("LOCAL_WEB_PORT_INVALID")
        npm = shutil.which("npm")
        if npm is None:
            raise LocalStackConfigurationError("LOCAL_WEB_NPM_REQUIRED")
        if args.check:
            print(json.dumps({"code": "LOCAL_WEB_CONFIG_READY", "external_requests": 0}))
            return 0
        with socket.socket() as probe:
            try:
                probe.bind(("127.0.0.1", args.port))
            except OSError:
                raise LocalStackConfigurationError("LOCAL_WEB_PORT_IN_USE") from None
        environment = {key: os.environ[key] for key in RUNTIME_KEYS if key in os.environ}
        environment.update({key: value for key in BFF_KEYS if (value := config.get(key))})
        environment["NEXUS_ENGINE_HMAC_CURRENT_SECRET"] = secret
        os.chdir(root)
        os.execve(
            npm,
            [npm, "run", "dev", "--", "--host", "127.0.0.1", "--port", str(args.port)],
            environment,
        )
    except LocalStackConfigurationError as error:
        print(json.dumps({"code": str(error)}))
        return 2
    except (OSError, ValueError):
        print(json.dumps({"code": "LOCAL_WEB_START_FAILED"}))
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
