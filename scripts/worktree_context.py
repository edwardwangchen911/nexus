"""Compare the current checkout with the primary NEXUS instructions, without writes."""

import argparse
import os
import subprocess
from pathlib import Path


def primary_path(listing: bytes) -> Path:
    first = listing.split(b"\0\0", 1)[0].split(b"\0")
    root = Path(os.fsdecode(first[0].removeprefix(b"worktree ")))
    if not first[0].startswith(b"worktree ") or not root.is_absolute() or b"bare" in first:
        raise ValueError("no primary checkout")
    return root


def describe(root: Path, current: Path, *, show: bool) -> str:
    lines = [f"主工作区 {root}", f"当前工作区 {current}"]
    for relative in ("AGENTS.md", "docs/HANDOFF.md"):
        source = root / relative
        if not source.is_file() or source.resolve() != source or not source.stat().st_size:
            raise ValueError("invalid primary document")
        body = source.read_bytes()
        local = current / relative
        if not local.is_file() or local.resolve() != local:
            status = "缺失或非普通文件"
        else:
            status = "一致" if local.read_bytes() == body else "不同"
        lines.append(f"{relative}  {status}")
        if show:
            lines.append(body.decode("utf-8").rstrip())
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--show", action="store_true", help="读取主工作区规则和当前交接")
    args = parser.parse_args()
    try:
        listing = subprocess.check_output(["git", "worktree", "list", "--porcelain", "-z"])
        root = primary_path(listing)
        top = subprocess.check_output(["git", "rev-parse", "--show-toplevel"])
        current = Path(os.fsdecode(top.removesuffix(b"\n")))
        print(describe(root, current, show=args.show))
    except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError):
        parser.exit(1, "无法确认主工作区规则与交接，请核对 Git 工作区和原文件。\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
