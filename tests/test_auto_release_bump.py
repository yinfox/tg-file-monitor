import json
from pathlib import Path

import pytest

from scripts import auto_release_bump as arb


def test_bump_patch_skips_4_and_7():
    assert arb.bump_patch("0.13.32") == "0.13.33"
    assert arb.bump_patch("0.13.33") == "0.13.35"
    assert arb.bump_patch("0.13.36") == "0.13.38"
    assert arb.bump_patch("0.13.39") == "0.13.50"
    assert arb.bump_patch("0.13.69") == "0.13.80"
    assert arb.bump_patch("0.13.99") == "0.15.00"


def test_resolve_next_version_skips_existing_tags():
    tags = ["v0.13.32", "v0.13.33", "v0.13.35"]
    assert arb.resolve_next_version("0.13.32", tags) == "0.13.36"


def test_resolve_next_version_validates_requested_version():
    assert arb.resolve_next_version("0.13.32", ["v0.13.32"], requested_version="v0.13.35") == "0.13.35"
    with pytest.raises(ValueError):
        arb.resolve_next_version("0.13.32", [], requested_version="0.13.34")
    with pytest.raises(ValueError):
        arb.resolve_next_version("0.13.32", [], requested_version="0.13.37")
    with pytest.raises(ValueError):
        arb.resolve_next_version("0.13.32", ["v0.13.33"], requested_version="0.13.33")


def test_write_app_version_and_update_release_history(tmp_path: Path):
    app_file = tmp_path / "app.py"
    app_file.write_text('import os\nVERSION = "0.13.32"\nDEBUG = False\n', encoding="utf-8")

    history_file = tmp_path / "release_history.json"
    history_file.write_text(
        json.dumps([{"version": "0.13.32", "date": "2026-12-16", "url": "u", "changes": ["old"]}], indent=2) + "\n",
        encoding="utf-8",
    )

    assert arb.read_app_version(app_file) == "0.13.32"
    arb.write_app_version(app_file, "0.13.33")
    assert arb.read_app_version(app_file) == "0.13.33"

    entry = arb.update_release_history(
        history_file,
        "0.13.33",
        ["fix: 修复推荐榜电影年份误配"],
        repo="yinfox/tg-file-monitor",
        release_date="2026-12-17",
    )
    assert entry["version"] == "0.13.33"
    assert entry["url"] == "https://github.com/yinfox/tg-file-monitor/releases/tag/v0.13.33"

    loaded = json.loads(history_file.read_text(encoding="utf-8"))
    assert len(loaded) == 2
    assert loaded[0]["version"] == "0.13.33"
    assert loaded[1]["version"] == "0.13.32"


def test_format_change_with_pr_credit_and_skip_release_strip():
    assert (
        arb.format_change_with_pr_credit("fix: 修复电影年份误配", ("3", "ALight777"))
        == "fix: 修复电影年份误配（感谢 PR #3 @ALight777）"
    )
    assert (
        arb.format_change_with_pr_credit("refactor: 拆分模块 [skip release]", None)
        == "refactor: 拆分模块"
    )
    # Already credited should not duplicate
    already = "fix: 修复追剧大名单（感谢 PR #2 @ALight777）"
    assert arb.format_change_with_pr_credit(already, ("2", "ALight777")) == already
