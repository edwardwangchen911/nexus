"""Compare the current checkout with the primary NEXUS instructions, without writes."""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

BASE = ("AGENTS.md", "docs/HANDOFF.md")
DELIVERY = ("docs/runbooks/ci-release-gates.md", "docs/runbooks/local-deployment-readiness.md")
SKILLS = ("nexus-delivery", "nexus-runtime-check", "nexus-workbench-profile")
LABELS = {"match": "一致", "different": "不同", "missing_or_unsafe": "缺失或非普通文件"}


def primary_path(listing: bytes) -> Path:
    first = listing.split(b"\0\0", 1)[0].split(b"\0")
    root = Path(os.fsdecode(first[0].removeprefix(b"worktree ")))
    if not first[0].startswith(b"worktree ") or not root.is_absolute() or b"bare" in first:
        raise ValueError("no primary checkout")
    return root


def compare(
    root: Path, current: Path, *, delivery: bool, skills: tuple[str, ...] = ()
) -> tuple[dict[str, str], dict[str, str]]:
    statuses, contents = {}, {}
    if not set(skills).issubset(SKILLS):
        raise ValueError("unknown project skill")
    selected = tuple(f".agents/skills/{name}/SKILL.md" for name in dict.fromkeys(skills))
    for relative in BASE + (DELIVERY if delivery else ()) + selected:
        source = root / relative
        if not source.is_file() or source.resolve() != source:
            raise ValueError("invalid primary document")
        body = source.read_bytes()
        contents[relative] = body.decode("utf-8").rstrip()
        if not contents[relative]:
            raise ValueError("empty primary document")
        local = current / relative
        if not local.is_file() or local.resolve() != local:
            statuses[relative] = "missing_or_unsafe"
        else:
            statuses[relative] = "match" if local.read_bytes() == body else "different"
    return statuses, contents


def describe(
    root: Path,
    current: Path,
    *,
    show: bool,
    documents: tuple[dict[str, str], dict[str, str]] | None = None,
) -> str:
    statuses, contents = documents or compare(root, current, delivery=False)
    lines = [f"主工作区 {root}", f"当前工作区 {current}"]
    for relative, status in statuses.items():
        lines.append(f"{relative}  {LABELS[status]}")
        if show:
            lines.append(contents[relative])
    return "\n".join(lines)


def revision(path: Path, ref: str) -> str | None:
    result = subprocess.run(
        ["git", "-C", path, "rev-parse", "--verify", "--quiet", ref],
        capture_output=True,
        check=False,
    )
    if result.returncode == 1 and ref == "refs/remotes/origin/main":
        return None
    result.check_returncode()
    return result.stdout.decode("ascii").strip()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    output = parser.add_mutually_exclusive_group()
    output.add_argument("--show", action="store_true", help="附上主工作区原文")
    output.add_argument("--json", action="store_true", help="只输出 JSON 摘要")
    parser.add_argument("--check", action="store_true", help="所选文件不一致时返回 2")
    parser.add_argument("--delivery", action="store_true", help="加查 CI 与部署手册")
    parser.add_argument(
        "--skill", choices=SKILLS, action="append", default=[], help="只加查指定的项目技能，可重复"
    )
    args = parser.parse_args(argv)
    try:
        listing = subprocess.check_output(["git", "worktree", "list", "--porcelain", "-z"])
        root = primary_path(listing)
        top = subprocess.check_output(["git", "rev-parse", "--show-toplevel"])
        current = Path(os.fsdecode(top.removesuffix(b"\n")))
        statuses, contents = compare(
            root, current, delivery=args.delivery, skills=tuple(args.skill)
        )
        matched = all(status == "match" for status in statuses.values())
        revisions = {}
        if args.json or args.check or args.delivery:
            revisions = {
                "primary": revision(root, "HEAD"),
                "current": revision(current, "HEAD"),
                "origin_main_local": revision(root, "refs/remotes/origin/main"),
            }
    except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError):
        if args.json:
            print(json.dumps({"error": "context_unavailable"}))
        else:
            print("无法确认主工作区规则与交接，请核对 Git 工作区和原文件。", file=sys.stderr)
        return 1

    if args.json:
        print(
            json.dumps(
                {
                    "primary": str(root),
                    "current": str(current),
                    "revisions": revisions,
                    "documents": statuses,
                    "documents_match": matched,
                },
                ensure_ascii=False,
            )
        )
    else:
        print(describe(root, current, show=args.show, documents=(statuses, contents)))
        if revisions:
            print("版本仅供核对", *(f"{k}={v or '未知'}" for k, v in revisions.items()))
    return 2 if args.check and not matched else 0


if __name__ == "__main__":
    raise SystemExit(main())
