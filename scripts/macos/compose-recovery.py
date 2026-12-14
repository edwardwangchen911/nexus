"""Archive the local Compose overlay chains without writing to Docker.

Run export NAME once, retain the printed SHA-256 separately, then use verify
NAME --sha256 PIN offline or check NAME --sha256 PIN to also re-render and
verify local image IDs. Neither command starts containers. Keep the original
private dependencies in place. The archive is not a credential or image backup.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import stat
import subprocess
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
INFRA = ROOT / "infra"
ENV = INFRA / ".env.local"
ARCHIVES = ROOT / "outputs" / "compose-recovery"
TEMP = Path("/private/tmp")
PROJECT = "nexus-fosun-live"
SEC = "bark-sec-notifications"
SERVICES = ("api", "worker", SEC)
RELEASE = "NEXUS_RELEASE_REVISION"
ACTIVATION = "nexus.general.activation"
PROFILES = {
    "api": ["app"],
    "worker": ["app"],
    SEC: ["notifications", "sec-notifications"],
}
IMAGE = r"(?:nexus[a-z0-9._-]*:[a-zA-Z0-9._-]+|sha256:[0-9a-f]{64})"


class Refused(Exception):
    """Only fixed, non-sensitive error codes are suitable for display."""


def require(value: object, reason: str) -> None:
    if not value:
        raise Refused(reason)


def canonical(data: object) -> bytes:
    return json.dumps(data, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def secure(path: Path, *, directory: bool = False, private: bool = False) -> None:
    mode = path.lstat()
    require(
        path.resolve() == path
        and mode.st_uid == os.getuid()
        and (stat.S_ISDIR if directory else stat.S_ISREG)(mode.st_mode)
        and not mode.st_mode & (0o077 if private else 0o022),
        "unsafe_path",
    )


def fingerprint(path: Path) -> str:
    secure(path, private=path == ENV or path.is_relative_to(ARCHIVES))
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def write(path: Path, data: object) -> None:
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as stream:
        stream.write(canonical(data) + b"\n")
        stream.flush()
        os.fsync(stream.fileno())


def docker(*args: str) -> bytes:
    result = subprocess.run(
        ["docker", *args], capture_output=True, stdin=subprocess.DEVNULL, timeout=45
    )
    require(result.returncode == 0, "docker_read_failed")
    return result.stdout.strip()


def inventory() -> dict[str, Any]:
    fields = [
        ".Id",
        ".Image",
        ".Config.Image",
        ".State.Running",
        ".RestartCount",
        'index .Config.Labels "org.opencontainers.image.revision"',
        *(
            f'index .Config.Labels "com.docker.compose.{key}"'
            for key in (
                "project",
                "service",
                "project.working_dir",
                "project.environment_file",
                "project.config_files",
            )
        ),
    ]
    template = "\n".join("{{" + value + "}}" for value in fields)
    cohort = {}
    for s in SERVICES:
        raw = docker("inspect", "--type", "container", "--format", template, f"{PROJECT}-{s}-1")
        cid, image, tag, up, restarts, rev, project, svc, cwd, env, chain = (
            raw.decode().splitlines()
        )
        require(
            (project, svc, cwd, env, up, restarts)
            == (PROJECT, s, str(INFRA), str(ENV), "true", "0")
            and re.fullmatch(r"[a-f0-9]{64}", cid)
            and re.fullmatch(r"sha256:[a-f0-9]{64}", image)
            and re.fullmatch(r"[a-f0-9]{40}", rev)
            and re.fullmatch(IMAGE, tag),
            "unexpected_container",
        )
        cohort[s] = dict(id=cid, image=image, revision=rev, tag=tag, files=chain.split(","))
    require(len({(v["image"], v["revision"]) for v in cohort.values()}) == 1, "mixed_cohort")
    return cohort


def unique(items: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(items)
    require(len(items) == len(result), "duplicate_field")
    return result


def merge_overlay(data: bytes, service: str, merged: dict[str, Any]) -> None:
    require(len(data) <= 8192, "oversize_overlay")
    raw = json.loads(data, object_pairs_hook=unique)
    require(set(raw) == {"services"} and raw["services"], "unknown_overlay")
    for target, patch in raw["services"].items():
        require(
            target == service or (service == "worker" and target == "api"),
            "wrong_service",
        )
        require(re.fullmatch(IMAGE, patch["image"]), "unknown_image")
        keys = {"image"}
        if target != SEC:
            keys.add("environment")
            env = patch["environment"]
            require(
                set(env) == {RELEASE} and re.fullmatch("[a-f0-9]{40}", env[RELEASE]),
                "env",
            )
        if target == "worker" and "init" in patch:
            keys.update({"init", "stop_signal", "labels"})
            require(
                patch["init"] is True
                and patch["stop_signal"] == "SIGINT"
                and set(patch["labels"]) == {ACTIVATION}
                and re.fullmatch("[a-f0-9]{32}", patch["labels"][ACTIVATION]),
                "unsafe_worker_overlay",
            )
        require(set(patch) == keys, "unknown_overlay_field")
        merged.setdefault(target, {}).update(patch)


def validate_paths(service: str, files: list[Path]) -> None:
    require(files and files[0] == INFRA / "compose.yaml", "unexpected_base")
    if service == SEC:
        require(
            len(files) >= 4
            and files[1].is_relative_to(INFRA)
            and files[1].suffix == ".yaml"
            and files[2].is_relative_to(ARCHIVES.parent)
            and files[2].suffix == ".json"
            and not files[2].is_relative_to(ARCHIVES),
            "unexpected_sender_files",
        )
        start = 3
    else:
        require(
            len(files) >= 3
            and files[1].is_relative_to(Path.home())
            and files[1].relative_to(Path.home()).parts[0].startswith(".")
            and files[1].name.endswith(".override.json"),
            "unexpected_private_file",
        )
        start = 2
    for path in files[start:]:
        require(
            (path.is_relative_to(TEMP) or path.is_relative_to(ARCHIVES))
            and path.suffix == ".json"
            and path.stat().st_size <= 8192,
            "unknown_overlay",
        )


def collapse(service: str, files: list[Path]) -> tuple[list[Path], dict[str, Any]]:
    keep: list[Path] = []
    merged: dict[str, Any] = {}
    for path in files:
        secure(path)
        if path.is_relative_to(TEMP) or path.is_relative_to(ARCHIVES):
            merge_overlay(path.read_bytes(), service, merged)
        else:
            require(not merged and path.is_relative_to(Path.home()), "unexpected_dependency")
            keep.append(path)
    require(
        service in merged and (service != "worker" or merged[service].get("init")),
        "incomplete",
    )
    return keep, {"services": merged}


def render(service: str, files: list[Path], member: dict[str, Any]) -> str:
    args = [
        "compose",
        "-p",
        PROJECT,
        "--project-directory",
        str(INFRA),
        "--env-file",
        str(ENV),
    ]
    for path in files:
        args.extend(["-f", str(path)])
    for profile in PROFILES[service]:
        args.extend(["--profile", profile])
    parsed = json.loads(docker(*args, "config", "--format", "json"), object_pairs_hook=unique)
    spec = parsed["services"][service]
    require(
        spec["image"] == member["tag"]
        and (service == SEC or spec["environment"][RELEASE] == member["revision"]),
        "render_identity",
    )
    return digest(canonical(parsed))


def check_image(member: dict[str, Any]) -> None:
    actual = docker("image", "inspect", "--format", "{{.Id}}", member["tag"])
    require(actual.decode() == member["image"], "image_drift")


def archive(name: str, create: bool) -> Path:
    require(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}", name), "invalid_name")
    secure(ARCHIVES.parent, directory=True)
    if create:
        ARCHIVES.mkdir(mode=0o700, exist_ok=True)
    secure(ARCHIVES, directory=True, private=True)
    folder = ARCHIVES / name
    if create:
        folder.mkdir(mode=0o700)
    secure(folder, directory=True, private=True)
    return folder


def export(name: str) -> str:
    cohort = inventory()
    source = {ENV: fingerprint(ENV)}
    for service, member in cohort.items():
        paths = list(map(Path, member["files"]))
        validate_paths(service, paths)
        for path in paths:
            if path not in source:
                source[path] = fingerprint(path)
    folder = archive(name, True)
    services = {}
    dependencies = {str(ENV): source[ENV]}
    for s, member in cohort.items():
        check_image(member)
        old = list(map(Path, member["files"]))
        keep, overlay = collapse(s, old)
        output = folder / f"{s}.override.json"
        write(output, overlay)
        new = [*keep, output]
        for path in keep:
            dependencies[str(path)] = source[path]
        dependencies[str(output)] = fingerprint(output)
        expected = render(s, old, member)
        require(render(s, new, member) == expected, "render_changed")
        services[s] = {
            **member,
            "files": list(map(str, new)),
            "source_count": len(old),
            "render_sha256": expected,
            "profiles": PROFILES[s],
        }
    require(inventory() == cohort, "cohort_changed")
    for path, expected in source.items():
        require(fingerprint(path) == expected, "source_changed")
    for filename, expected in dependencies.items():
        require(fingerprint(Path(filename)) == expected, "dependency_changed")
    receipt = folder / "manifest.json"
    write(
        receipt,
        dict(
            version=1,
            project=PROJECT,
            directory=str(INFRA),
            env_file=str(ENV),
            dependencies=dependencies,
            services=services,
        ),
    )
    return fingerprint(receipt)


def verify(name: str, pin: str, *, rerender: bool) -> None:
    folder = archive(name, False)
    receipt = folder / "manifest.json"
    secure(receipt, private=True)
    raw = receipt.read_bytes()
    require(digest(raw) == pin, "manifest_changed")
    doc = json.loads(raw, object_pairs_hook=unique)
    require(
        doc["version"] == 1
        and doc["project"] == PROJECT
        and doc["directory"] == str(INFRA)
        and doc["env_file"] == str(ENV)
        and set(doc["services"]) == set(SERVICES),
        "manifest_identity",
    )
    paths = {ENV}
    for s, member in doc["services"].items():
        files = list(map(Path, member["files"]))
        validate_paths(s, files)
        require(
            files[0] == INFRA / "compose.yaml"
            and files[-1] == folder / f"{s}.override.json"
            and member["profiles"] == PROFILES[s]
            and all(not path.is_relative_to(TEMP) for path in files),
            "invalid_chain",
        )
        paths.update(files)
    require(set(map(str, paths)) == set(doc["dependencies"]), "missing_dependency")
    for path in paths:
        require(fingerprint(path) == doc["dependencies"][str(path)], "dependency_changed")
    if rerender:
        for s, member in doc["services"].items():
            check_image(member)
            actual = render(s, list(map(Path, member["files"])), member)
            require(actual == member["render_sha256"], "render_changed")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    for action in ("export", "verify", "check"):
        command = sub.add_parser(action)
        command.add_argument("name")
        if action != "export":
            command.add_argument("--sha256", required=True)
    args = parser.parse_args()
    try:
        if args.action == "export":
            print("manifest_sha256=" + export(args.name))
        else:
            verify(args.name, args.sha256, rerender=args.action == "check")
            print("verified=" + args.action)
    except Exception as error:
        print(
            str(error) if isinstance(error, Refused) else "failed_closed",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
