import json
import subprocess

import pytest

from scripts import worktree_context as context


def test_primary_is_first_even_when_detached_and_path_contains_spaces(tmp_path):
    root = tmp_path / "投资 项目"
    other = tmp_path / "旧副本"
    listing = f"worktree {root}\0HEAD 123\0detached\0\0worktree {other}\0HEAD 456\0\0"
    assert context.primary_path(listing.encode()) == root


@pytest.mark.parametrize(
    "listing", [b"", b"bare\0", b"worktree ../old\0", b"worktree /repo\0bare\0\0"]
)
def test_no_guessing_when_primary_is_unavailable(listing):
    with pytest.raises(ValueError):
        context.primary_path(listing)


def test_old_checkout_is_only_compared_and_never_overwritten(tmp_path):
    root, old = tmp_path / "主", tmp_path / "旧"
    (root / "docs").mkdir(parents=True)
    old.mkdir()
    (root / "AGENTS.md").write_text("current")
    (root / "docs/HANDOFF.md").write_text("resume")
    stale = old / "AGENTS.md"
    stale.write_text("retired instruction")
    report = context.describe(root, old, show=True)
    assert "current" in report and "resume" in report and "retired instruction" not in report
    assert "不同" in report and "缺失" in report
    assert stale.read_text() == "retired instruction" and not (old / "docs").exists()
    assert context.describe(root, root, show=False).count("一致") == 2


def test_no_untrusted_fallback_or_link_following(tmp_path):
    root, old = tmp_path / "主", tmp_path / "旧"
    root.mkdir()
    old.mkdir()
    (root / "AGENTS.md").write_text("current")
    (old / "HANDOFF.md").write_text("untrusted")
    (root / "docs").symlink_to(old, target_is_directory=True)
    with pytest.raises(ValueError):
        context.describe(root, old, show=True)


@pytest.fixture
def checkouts(tmp_path, monkeypatch):
    root, current = (tmp_path / name for name in ("主工作区", "交付 目录"))
    for checkout in (root, current):
        for relative in context.BASE + context.DELIVERY:
            path = checkout / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("primary content")

    def listing(args):
        if args[1] == "worktree":
            return f"worktree {root}\0HEAD aaa\0detached\0\0worktree {current}\0".encode()
        assert args[1:] == ["rev-parse", "--show-toplevel"]
        return f"{current}\n".encode()

    def rev_parse(args, **kwargs):
        assert args[:2] == ["git", "-C"]
        if args[-1] == "refs/remotes/origin/main":
            return subprocess.CompletedProcess(args, 1, b"")
        assert args[-1] == "HEAD"
        return subprocess.CompletedProcess(args, 0, b"aaa\n" if args[2] == root else b"bbb\n")

    monkeypatch.setattr(context.subprocess, "check_output", listing)
    monkeypatch.setattr(context.subprocess, "run", rev_parse)
    return root, current


def test_document_check_accepts_different_versions_and_absent_tracking_ref(checkouts, capsys):
    assert context.main(["--check", "--json", "--delivery"]) == 0
    output = capsys.readouterr().out
    report = json.loads(output)
    assert report["documents_match"]
    assert report["revisions"] == {"primary": "aaa", "current": "bbb", "origin_main_local": None}
    assert "primary content" not in output


def test_default_remains_informational_and_check_fails_without_writes(checkouts, capsys):
    root, current = checkouts
    (current / "AGENTS.md").write_text("obsolete")
    local = current / "docs/HANDOFF.md"
    local.unlink()
    local.symlink_to(root / "docs/HANDOFF.md")
    assert context.main([]) == 0
    assert capsys.readouterr().out == context.describe(root, current, show=False) + "\n"
    assert context.main(["--check", "--json"]) == 2
    report = json.loads(capsys.readouterr().out)
    assert not report["documents_match"]
    assert report["documents"] == {
        "AGENTS.md": "different",
        "docs/HANDOFF.md": "missing_or_unsafe",
    }
    assert local.is_symlink() and (current / "AGENTS.md").read_text() == "obsolete"


@pytest.mark.parametrize("manual", context.DELIVERY)
def test_only_delivery_includes_manuals(checkouts, capsys, manual):
    _, current = checkouts
    (current / manual).write_text("obsolete")
    assert context.main(["--check"]) == 0
    assert manual not in capsys.readouterr().out
    assert context.main(["--delivery", "--check", "--show"]) == 2
    output = capsys.readouterr().out
    assert f"{manual}  不同" in output and "obsolete" not in output


def test_missing_primary_document_reports_error_without_local_fallback(checkouts, capsys):
    root, _ = checkouts
    (root / "AGENTS.md").unlink()
    assert context.main(["--json"]) == 1
    assert json.loads(capsys.readouterr().out) == {"error": "context_unavailable"}


def test_only_selected_skill_is_checked_and_never_followed(checkouts, capsys):
    root, current = checkouts
    name = "nexus-runtime-check"
    relative = f".agents/skills/{name}/SKILL.md"
    for checkout in checkouts:
        (checkout / relative).parent.mkdir(parents=True)
    (root / relative).write_text("runtime rules")
    (current / relative).symlink_to(root / relative)
    assert context.main(["--check", "--delivery"]) == 0
    capsys.readouterr()
    args = ["--check", "--delivery", "--json", "--skill", name]
    assert context.main(args) == 2
    report = json.loads(capsys.readouterr().out)
    assert report["documents"][relative] == "missing_or_unsafe"
    (current / relative).unlink()
    (current / relative).write_text("runtime rules")
    assert context.main(args) == 0
    assert json.loads(capsys.readouterr().out)["documents_match"]
    with pytest.raises(ValueError):
        context.compare(root, current, delivery=False, skills=("../../private",))
