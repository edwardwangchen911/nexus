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
