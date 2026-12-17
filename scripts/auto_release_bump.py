#!/usr/bin/env python3
"""Automate patch version bump, app/app.py VERSION update, release_history.json entry,
and GitHub Release notes generation for GitHub Actions auto-release.

Version rules (consistent with scripts/docker_release.sh):
- SemVer-like X.Y.ZZ (patch zero-padded to 2 digits, 00-99).
- Neither minor nor patch may contain the digits '4' or '7'.
- Skips any version whose git tag `v<version>` or `<version>` already exists.
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Iterable, List, Optional, Sequence, Set, Tuple

ROOT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_APP_FILE = ROOT_DIR / "app" / "app.py"
DEFAULT_HISTORY_FILE = ROOT_DIR / "app" / "release_history.json"
DEFAULT_REPO = "yinfox/tg-file-monitor"

_VERSION_RE = re.compile(r'^(VERSION\s*=\s*")([^"]+)(")', re.MULTILINE)
_SEMVER_RE = re.compile(r"^(\d+)\.(\d+)\.(\d+)$")
_SKIP_RELEASE_PREFIXES = ("chore(release):", "release:")
_MERGE_PR_RE = re.compile(r"^Merge pull request #(\d+) from ([^/\s]+)/", re.IGNORECASE)
_SQUASH_PR_RE = re.compile(r"\(#(\d+)\)\s*$")


def version_digits_allowed(version: str) -> bool:
    """Return True if X.Y.Z has no '4' or '7' in minor or patch segments."""
    m = _SEMVER_RE.match(version.strip())
    if not m:
        return False
    _major, minor, patch = m.groups()
    return ("4" not in minor and "7" not in minor and "4" not in patch and "7" not in patch)


def bump_patch(version: str) -> str:
    """Increment patch version while skipping any minor/patch containing 4 or 7."""
    m = _SEMVER_RE.match(version.strip())
    if not m:
        raise ValueError(f"Unsupported version format: {version!r}")
    major = int(m.group(1))
    minor = int(m.group(2))
    patch = int(m.group(3))

    while True:
        patch += 1
        if patch > 99:
            minor += 1
            patch = 0
        candidate = f"{major}.{minor}.{patch:02d}"
        if version_digits_allowed(candidate):
            return candidate


def resolve_next_version(
    current_version: str,
    existing_tags: Iterable[str],
    requested_version: str = "",
) -> str:
    """Compute the next valid, unused version string."""
    tag_set: Set[str] = set()
    for t in existing_tags:
        s = str(t or "").strip()
        if s:
            tag_set.add(s)
            if s.startswith("v"):
                tag_set.add(s[1:])

    req = (requested_version or "").strip().lstrip("v")
    if req:
        if not version_digits_allowed(req):
            raise ValueError(f"Requested version {req!r} violates project version rules (no 4 or 7).")
        if req in tag_set or f"v{req}" in tag_set:
            raise ValueError(f"Requested version {req!r} already exists as a git tag.")
        return req

    candidate = bump_patch(current_version)
    for _ in range(300):
        if candidate not in tag_set and f"v{candidate}" not in tag_set:
            return candidate
        candidate = bump_patch(candidate)
    raise RuntimeError(f"Unable to find an unused version starting from {current_version!r}")


def read_app_version(app_file: Path = DEFAULT_APP_FILE) -> str:
    text = app_file.read_text(encoding="utf-8")
    m = _VERSION_RE.search(text)
    if not m:
        raise RuntimeError(f"VERSION assignment not found in {app_file}")
    return m.group(2).strip()


def write_app_version(app_file: Path, new_version: str) -> None:
    text = app_file.read_text(encoding="utf-8")
    updated, count = _VERSION_RE.subn(rf'\g<1>{new_version}\g<3>', text, count=1)
    if count != 1:
        raise RuntimeError(f"VERSION assignment not found in {app_file}")
    app_file.write_text(updated, encoding="utf-8")


def _run_git(args: Sequence[str], cwd: Path = ROOT_DIR) -> str:
    proc = subprocess.run(
        ["git", *args],
        cwd=str(cwd),
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        return ""
    return proc.stdout.strip()


def list_git_tags(cwd: Path = ROOT_DIR) -> List[str]:
    out = _run_git(["tag", "-l"], cwd=cwd)
    return [line.strip() for line in out.splitlines() if line.strip()]


def find_latest_version_tag(cwd: Path = ROOT_DIR) -> str:
    return _run_git(["describe", "--tags", "--abbrev=0", "--match", "v[0-9]*"], cwd=cwd)


def _collect_pr_credits_since(ref: str, *, owner: str = "", cwd: Path = ROOT_DIR) -> dict:
    """Map commit SHAs merged via external PRs to `(pr_number, author)` credits.

    Inspects `Merge pull request #N from <author>/<branch>` commits in `ref..HEAD`
    and attributes every commit on the PR's second-parent side (`M^1..M^2`).
    """
    rev_range = f"{ref}..HEAD" if ref else "HEAD~20..HEAD"
    raw = _run_git(["log", rev_range, "--merges", "--pretty=format:%H\t%s"], cwd=cwd)
    if not raw:
        return {}

    owner_low = (owner or "").strip().lower()
    sha_to_credit: dict = {}
    for line in raw.splitlines():
        parts = line.split("\t", 1)
        if len(parts) != 2:
            continue
        merge_sha, subj = parts[0].strip(), parts[1].strip()
        m = _MERGE_PR_RE.match(subj)
        if not m:
            continue
        pr_num, pr_author = m.group(1), m.group(2).strip()
        if owner_low and pr_author.lower() == owner_low:
            continue
        pr_commits = _run_git(["rev-list", f"{merge_sha}^1..{merge_sha}^2"], cwd=cwd)
        for csha in pr_commits.splitlines():
            csha = csha.strip()
            if csha and csha not in sha_to_credit:
                sha_to_credit[csha] = (pr_num, pr_author)
    return sha_to_credit


def format_change_with_pr_credit(subject: str, pr_credit: Optional[Tuple[str, str]] = None) -> str:
    """Append `（感谢 PR #N @author）` to a release-note line when not already credited."""
    subj = re.sub(r"\s*\[skip release\]\s*", " ", str(subject or ""), flags=re.IGNORECASE).strip()
    if not subj or not pr_credit:
        return subj
    pr_num, author = pr_credit
    if f"#{pr_num}" in subj or f"@{author}" in subj:
        return subj
    return f"{subj}（感谢 PR #{pr_num} @{author}）"


def collect_changes_since(ref: str, cwd: Path = ROOT_DIR, *, repo: str = DEFAULT_REPO) -> List[str]:
    """Collect deduplicated, human-readable commit subjects since `ref` (exclusive),
    automatically crediting external PR contributors."""
    rev_range = f"{ref}..HEAD" if ref else "HEAD~10..HEAD"
    raw = _run_git(["log", rev_range, "--no-merges", "--pretty=format:%H\t%s"], cwd=cwd)
    if not raw:
        return []

    owner = (repo or DEFAULT_REPO).split("/", 1)[0]
    pr_credits = _collect_pr_credits_since(ref, owner=owner, cwd=cwd)

    changes: List[str] = []
    seen: Set[str] = set()
    for line in raw.splitlines():
        parts = line.split("\t", 1)
        if len(parts) != 2:
            continue
        sha, subj = parts[0].strip(), parts[1].strip()
        if not subj:
            continue
        low = subj.lower()
        if any(low.startswith(prefix) for prefix in _SKIP_RELEASE_PREFIXES):
            continue
        formatted = format_change_with_pr_credit(subj, pr_credits.get(sha))
        if not formatted or formatted in seen:
            continue
        seen.add(formatted)
        changes.append(formatted)
    return changes


def update_release_history(
    history_file: Path,
    new_version: str,
    changes: Sequence[str],
    *,
    repo: str = DEFAULT_REPO,
    release_date: Optional[str] = None,
) -> dict:
    """Prepend a new release entry to app/release_history.json (indent=2)."""
    if not release_date:
        tz_cn = _dt.timezone(_dt.timedelta(hours=8))
        release_date = _dt.datetime.now(tz_cn).strftime("%Y-%m-%d")

    history = json.loads(history_file.read_text(encoding="utf-8"))
    if not isinstance(history, list):
        raise ValueError(f"Expected JSON list in {history_file}")

    # Replace existing top entry only if identical version; otherwise prepend.
    entry = {
        "version": new_version,
        "date": release_date,
        "url": f"https://github.com/{repo}/releases/tag/v{new_version}",
        "changes": list(changes) if changes else [f"维护性更新与常规发布（v{new_version}）"],
    }
    history = [item for item in history if not (isinstance(item, dict) and item.get("version") == new_version)]
    history.insert(0, entry)
    history_file.write_text(json.dumps(history, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return entry


def build_release_notes_markdown(
    version: str,
    changes: Sequence[str],
    *,
    prev_tag: str = "",
    repo: str = DEFAULT_REPO,
) -> str:
    lines = [f"## v{version} 更新内容", ""]
    for item in changes:
        lines.append(f"- {item}")
    if prev_tag:
        lines.extend([
            "",
            f"**完整变更对比**: https://github.com/{repo}/compare/{prev_tag}...v{version}",
        ])
    return "\n".join(lines) + "\n"


def _write_github_output(pairs: Sequence[Tuple[str, str]]) -> None:
    out_path = os.environ.get("GITHUB_OUTPUT", "").strip()
    if not out_path:
        return
    with open(out_path, "a", encoding="utf-8") as f:
        for key, value in pairs:
            f.write(f"{key}={value}\n")


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Auto-bump version & release history for CI release.")
    parser.add_argument("--app-file", type=Path, default=DEFAULT_APP_FILE)
    parser.add_argument("--history-file", type=Path, default=DEFAULT_HISTORY_FILE)
    parser.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY") or DEFAULT_REPO)
    parser.add_argument("--version", default="", help="Optional explicit target version (without leading v)")
    parser.add_argument("--notes-file", type=Path, default=Path("/tmp/release_notes.md"))
    parser.add_argument("--force", action="store_true", help="Release even if no non-release commits since last tag")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)

    current_version = read_app_version(args.app_file)
    tags = list_git_tags()
    prev_tag = find_latest_version_tag()
    changes = collect_changes_since(prev_tag, repo=args.repo)

    if not changes and not args.force:
        print(f"[INFO] No new non-release commits since {prev_tag or '(none)'}; skipping release.")
        _write_github_output([("should_release", "false")])
        return 0

    next_version = resolve_next_version(current_version, tags, requested_version=args.version)
    next_tag = f"v{next_version}"
    effective_changes = changes or [f"手动触发发布（{next_tag}）"]

    notes = build_release_notes_markdown(
        next_version,
        effective_changes,
        prev_tag=prev_tag,
        repo=args.repo,
    )

    if args.dry_run:
        print(f"[DRY-RUN] {current_version} -> {next_version} (prev_tag={prev_tag or 'none'})")
        print(notes)
        return 0

    write_app_version(args.app_file, next_version)
    update_release_history(args.history_file, next_version, effective_changes, repo=args.repo)
    args.notes_file.parent.mkdir(parents=True, exist_ok=True)
    args.notes_file.write_text(notes, encoding="utf-8")

    print(f"[INFO] Prepared release {next_tag} (from {current_version}, {len(effective_changes)} change(s))")
    _write_github_output([
        ("should_release", "true"),
        ("version", next_version),
        ("tag", next_tag),
        ("prev_tag", prev_tag),
        ("notes_file", str(args.notes_file)),
    ])
    return 0


if __name__ == "__main__":
    sys.exit(main())
