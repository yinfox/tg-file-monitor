"""CloudFS mount verification, staging reclaim, persistence confirmation, atomic directory publish, and sync move helpers.

Extracted from ``file_monitor.py`` while preserving full symbol compatibility via
re-exports in ``file_monitor.py``.
"""

from __future__ import annotations

import errno
import os
import re
import shutil
import sys
import uuid


def _fm():
    mod = sys.modules.get("file_monitor")
    if mod is None:
        mod = sys.modules.get("__main__")
        if mod is None or not hasattr(mod, "log_message"):
            import file_monitor as mod
    return mod


class CloudFSMountUnavailable(OSError):
    """Raised when a configured CloudNAS destination is not mounted by FUSE."""


_MOUNTINFO_PATH = "/proc/self/mountinfo"
_MOUNTINFO_OCTAL_RE = re.compile(rb"\\([0-7]{3})")


def _decode_mountinfo_field(value):
    """Decode the octal escaping used for paths in ``/proc/*/mountinfo``."""
    raw_bytes = str(value or "").encode("utf-8", "surrogateescape")
    decoded = _MOUNTINFO_OCTAL_RE.sub(lambda match: bytes([int(match.group(1), 8)]), raw_bytes)
    return decoded.decode("utf-8", "surrogateescape")


def _read_mountinfo(path=None):
    """Return ``(mountpoint, fstype)`` entries from Linux mountinfo.

    Keeping this parser separate makes the safety gate deterministic in unit
    tests and, more importantly, avoids treating an ordinary ext4 bind mount
    at ``/CloudNAS`` as a live CloudDrive mount after the FUSE process died.
    """
    if path is None:
        path = _fm()._MOUNTINFO_PATH
    entries = []
    try:
        with open(path, "r", encoding="utf-8", errors="surrogateescape") as handle:
            lines = handle
            for line in lines:
                left_right = line.rstrip("\n").split(" - ", 1)
                if len(left_right) != 2:
                    continue
                left, right = left_right
                left_fields = left.split()
                right_fields = right.split()
                if len(left_fields) < 5 or not right_fields:
                    continue
                mountpoint = _fm()._decode_mountinfo_field(left_fields[4])
                fstype = _fm()._decode_mountinfo_field(right_fields[0])
                entries.append((os.path.normpath(mountpoint), fstype))
    except (OSError, UnicodeError):
        return []
    return entries


def _is_fuse_filesystem(fstype):
    value = str(fstype or "").strip().casefold()
    return value.startswith("fuse")


def _cloudfs_mount_root(path):
    """Return the deepest FUSE mount containing *path*, or ``""``.

    A path outside ``/CloudNAS/<mount>`` is a normal local destination and is
    intentionally left unrestricted.  For CloudNAS paths, callers must use
    the returned mount root for staging/rename operations so a directory
    publish stays on one CloudDrive filesystem.
    """
    if not _fm()._cloudfs_mount_key(path):
        return ""
    candidate = os.path.normpath(os.path.abspath(str(path)))
    matches = []
    for mountpoint, fstype in _fm()._read_mountinfo():
        if not _fm()._is_fuse_filesystem(fstype):
            continue
        if candidate == mountpoint or candidate.startswith(mountpoint.rstrip("/") + os.sep):
            matches.append(mountpoint)
    if not matches:
        return ""
    return max(matches, key=len)


def _cloudfs_destination_status(path):
    """Validate a destination before any mkdir/copy/rename can touch it."""
    if not _fm()._cloudfs_mount_key(path):
        return True, ""
    candidate = os.path.normpath(os.path.abspath(str(path)))
    mount_root = _fm()._cloudfs_mount_root(candidate)
    if mount_root:
        return True, mount_root
    return False, (
        f"CloudNAS 目标未检测到 FUSE/CloudFS 挂载: {candidate}；"
        "为避免写入未挂载时的本地 ext4，已保留源文件并等待挂载恢复"
    )


def _ensure_cloudfs_destination_ready(path):
    ready, detail = _fm()._cloudfs_destination_status(path)
    if not ready:
        raise _fm().CloudFSMountUnavailable(detail, str(path))
    return detail


def _flush_file_to_mount(path):
    """Flush a staged file before the directory-level publish rename."""
    try:
        with open(path, "rb") as handle:
            os.fsync(handle.fileno())
    except (OSError, ValueError):
        # Some FUSE implementations do not expose fsync.  The closed copy is
        # still valid; the later rename remains the transaction boundary.
        return


def _extract_remote_directory_id(response):
    """Extract a directory CID from the varying ``fs_dir_getid`` responses."""
    if not isinstance(response, dict):
        return ""
    candidates = []
    for key in ("cid", "id", "file_id", "folder_id"):
        value = response.get(key)
        if value not in (None, "", 0, "0"):
            candidates.append(value)
    data = response.get("data")
    if isinstance(data, dict):
        for key in ("cid", "id", "file_id", "folder_id"):
            value = data.get(key)
            if value not in (None, "", 0, "0"):
                candidates.append(value)
        for key in ("data", "result", "info"):
            nested = data.get(key)
            if isinstance(nested, dict):
                nested_id = _fm()._extract_remote_directory_id(nested)
                if nested_id:
                    candidates.append(nested_id)
    for value in candidates:
        text = str(value or "").strip()
        if text and text not in ("0", "None"):
            return text
    return ""


def _remote_persistence_path(mount_root, local_path):
    try:
        relative = os.path.relpath(os.path.abspath(local_path), os.path.abspath(mount_root))
    except (OSError, ValueError):
        return ""
    if relative in (".", "") or relative == ".." or relative.startswith(".." + os.sep):
        return ""
    return "/" + relative.replace(os.sep, "/")


def _cloudfs_staging_shard(name):
    """Return the digest shard a staged entry belongs to.

    Two hex characters give 256 buckets, so 13788 leftovers spread over about
    54 entries per directory instead of one directory CloudDrive cannot list.
    """
    text = str(name or "")
    for prefix in _fm()._CLOUDFS_STAGING_ENTRY_PREFIXES:
        if text.startswith(prefix):
            tail = text[len(prefix):]
            if len(tail) >= 2:
                return tail[:2].lower()
            break
    return "00"


def _cloudfs_staging_entry_paths(staging_root, name, shard=None):
    """Candidate locations for one staged entry, current layout first.

    Sharding keeps any single directory small enough for CloudDrive to
    enumerate quickly and stops one sick shard from taking the whole queue
    with it.  The flat layout written by older versions is still probed, so an
    upgrade reuses the uploads it already published instead of queueing them
    again.
    """
    root = os.path.normpath(str(staging_root or ""))
    if not root:
        return []
    bucket = _fm()._cloudfs_staging_shard(name) if shard is None else str(shard or "")
    paths = []
    if bucket:
        paths.append(os.path.join(root, bucket, name))
    paths.append(os.path.join(root, name))
    return paths


def _resolve_cloudfs_staging_entry(staging_root, name, shard=None):
    """Existing staged entry when there is one, otherwise the sharded path."""
    candidates = _fm()._cloudfs_staging_entry_paths(staging_root, name, shard)
    for candidate in candidates:
        try:
            if os.path.isdir(candidate):
                return candidate
        except OSError:
            continue
    return candidates[0] if candidates else ""


def _is_dir_empty(path):
    try:
        with os.scandir(path) as iterator:
            return not any(iterator)
    except OSError:
        return False


def _remove_empty_staging_dirs(staging_root, stage_path=None):
    """Drop the stage shell, shard, and root left behind once published.

    Without removing ``stage_path`` itself, single-file publications leave an
    empty ``file-<key>`` directory inside the shard forever, keeping the shard
    and staging root non-empty as well.
    """
    candidates = []
    norm_root = os.path.normpath(str(staging_root or ""))
    if stage_path:
        norm_stage = os.path.normpath(str(stage_path))
        if norm_root and norm_stage != norm_root and norm_stage.startswith(norm_root + os.sep):
            candidates.append(norm_stage)
        stage_parent = os.path.dirname(norm_stage)
        if not norm_root or stage_parent == norm_root or stage_parent.startswith(norm_root + os.sep):
            candidates.append(stage_parent)
    candidates.append(norm_root)
    seen = set()
    for candidate in candidates:
        if not candidate or candidate in seen:
            continue
        seen.add(candidate)
        try:
            if os.path.isdir(candidate) and _is_dir_empty(candidate):
                os.rmdir(candidate)
        except OSError:
            continue


def _cloudfs_staging_ttl_seconds():
    try:
        hours = float(str(os.environ.get(_fm().CLOUDFS_STAGING_TTL_ENV) or "").strip())
    except (TypeError, ValueError):
        hours = _fm()._CLOUDFS_STAGING_TTL_HOURS_DEFAULT
    if hours <= 0:
        hours = _fm()._CLOUDFS_STAGING_TTL_HOURS_DEFAULT
    return hours * 3600.0


def _cloudfs_staging_max_entries():
    try:
        value = int(str(os.environ.get(_fm().CLOUDFS_STAGING_MAX_ENTRIES_ENV) or "").strip())
    except (TypeError, ValueError):
        value = _fm()._CLOUDFS_STAGING_MAX_ENTRIES_DEFAULT
    return value if value > 0 else _fm()._CLOUDFS_STAGING_MAX_ENTRIES_DEFAULT


def _cloudfs_staging_reclaim_enabled():
    raw = str(os.environ.get(_fm().CLOUDFS_STAGING_RECLAIM_ENV) or "").strip().lower()
    return raw not in ("0", "false", "no", "off")


def _cloudfs_staging_roots(dirname=None):
    """Every account's staging root below the CloudNAS mount point."""
    name = dirname or _fm()._cloudfs_staging_dirname()
    roots = []
    try:
        entries = sorted(os.listdir(_fm().CLOUDFS_MOUNT_BASE))
    except OSError:
        return roots
    for entry in entries:
        candidate = os.path.join(_fm().CLOUDFS_MOUNT_BASE, entry, name)
        try:
            if os.path.isdir(candidate):
                roots.append(candidate)
        except OSError:
            continue
    return roots


def _cloudfs_staging_reclaim_once(now=None):
    """Delete staged copies that outlived their usefulness.

    Only the happy path used to clean up, which is exactly how tens of
    thousands of leftovers accumulated.  A stage is kept for the whole TTL so
    a retry still resumes the same cloud objects; past that the source file is
    untouched and the entry only costs mount health.
    """
    now = _fm().time.time() if now is None else float(now)
    ttl = _fm()._cloudfs_staging_ttl_seconds()
    budget = _fm()._CLOUDFS_STAGING_RECLAIM_MAX_DELETES_PER_RUN
    stats = {"scanned": 0, "deleted": 0, "bytes": 0, "truncated": False}
    for root in _fm()._cloudfs_staging_roots():
        pending = [(root, 0)]
        while pending:
            directory, depth = pending.pop()
            try:
                with os.scandir(directory) as iterator:
                    children = list(iterator)
            except OSError:
                continue
            for child in children:
                name = child.name
                if name.startswith("."):
                    continue
                if not name.startswith(_fm()._CLOUDFS_STAGING_ENTRY_PREFIXES):
                    # Exactly one shard level; anything deeper is not ours.
                    if depth == 0:
                        try:
                            if child.is_dir(follow_symlinks=False):
                                pending.append((child.path, depth + 1))
                        except OSError:
                            continue
                    continue
                stats["scanned"] += 1
                try:
                    info = child.stat(follow_symlinks=False)
                except OSError:
                    continue
                age = now - float(info.st_mtime)
                if age < _fm()._CLOUDFS_STAGING_MIN_AGE_SECONDS:
                    continue
                try:
                    is_dir = child.is_dir(follow_symlinks=False)
                    empty = is_dir and _is_dir_empty(child.path)
                except OSError:
                    continue
                # Empty shells go as soon as they are provably abandoned; a
                # stage that still holds a copy is kept until the TTL expires
                # so a retry can resume it without another upload.
                if not empty and age < ttl:
                    continue
                if budget <= 0:
                    stats["truncated"] = True
                    continue
                try:
                    if is_dir:
                        shutil.rmtree(child.path)
                        _fm()._atomic_stage_forget_metadata(child.path)
                    else:
                        os.remove(child.path)
                except OSError:
                    continue
                budget -= 1
                stats["deleted"] += 1
                if not is_dir:
                    try:
                        stats["bytes"] += int(info.st_size)
                    except (TypeError, ValueError, AttributeError):
                        pass
        _fm()._prune_empty_staging_shards(root)
    _fm()._cloudfs_staging_warn_if_crowded(stats["scanned"])
    return stats


def _confirm_cloudfs_staging_persistence(client_115, mount_root, staging_path, expected_files):
    """Confirm staged files through 115 metadata before deleting local source."""
    if not mount_root:
        # Local destinations have no remote backend to query.
        return True, "local destination"
    if not _fm()._cloudfs_mount_is_115(mount_root):
        # 123云盘 / 大猫玩 / PikPak 等挂载没有对应客户端，115 API 永远查不到
        # 这些路径，必须改用挂载级校验。
        return _fm()._confirm_cloudfs_mount_staging_persistence(staging_path, expected_files)
    if client_115 is None:
        # 115 挂载但本实例没有 115 Cookie：API 确认不可用，退化为挂载视图校验，
        # 否则这类部署的同步会永远停在“等待云端上传完成”。
        return _fm()._confirm_cloudfs_mount_staging_persistence(staging_path, expected_files)
    # fs_files 被 115 风控（405）冷却期内，改走挂载视图校验，不再刷读目录接口。
    cooling = getattr(client_115, "fs_files_cooling_down", None)
    if callable(cooling) and cooling():
        return _fm()._confirm_cloudfs_mount_staging_persistence(staging_path, expected_files)
    remote_path = _fm()._remote_persistence_path(mount_root, staging_path)
    if not remote_path:
        return False, "无法把 CloudFS 暂存路径转换为 115 目录路径"

    # Tests/integrations may provide a stronger backend-specific checker.  It
    # receives the exact relative paths and sizes expected under staging.
    custom_checker = getattr(client_115, "confirm_remote_persistence", None)
    if callable(custom_checker):
        try:
            result = custom_checker(remote_path, dict(expected_files))
            if isinstance(result, tuple):
                return bool(result[0]), str(result[1] or "")
            return bool(result), "自定义后端确认"
        except Exception as exc:
            return False, f"后端确认异常: {exc}"

    raw_client = getattr(client_115, "p115_client", None)
    getid = getattr(raw_client, "fs_dir_getid", None)
    if not callable(getid):
        return False, "115 客户端不支持 fs_dir_getid，无法确认后端持久化"
    metadata_call = getattr(client_115, "_call_p115_metadata", None)
    def resolve_path(path):
        if callable(metadata_call):
            return metadata_call(getid, {"path": path})
        return getid({"path": path})

    try:
        response = resolve_path(remote_path)
        cid = _fm()._extract_remote_directory_id(response)
        if not cid:
            # Some deployments accept a path without a leading slash.
            response = resolve_path(remote_path.lstrip("/"))
            cid = _fm()._extract_remote_directory_id(response)
        if not cid:
            return False, f"115 尚未返回暂存目录 CID: {remote_path}"

        pending = {}
        for path, expected in (expected_files or {}).items():
            if isinstance(expected, dict):
                try:
                    expected_size = int(expected.get("size") or 0)
                except (TypeError, ValueError):
                    expected_size = 0
                expected_sha1 = str(expected.get("sha1") or "").strip().upper()
            else:
                try:
                    expected_size = int(expected or 0)
                except (TypeError, ValueError):
                    expected_size = 0
                expected_sha1 = ""
            pending[str(path).replace(os.sep, "/")] = {
                "size": expected_size,
                "sha1": expected_sha1,
            }
        stack = [(cid, "")]
        visited = set()
        while stack and pending:
            current_cid, prefix = stack.pop()
            if current_cid in visited:
                continue
            visited.add(current_cid)
            offset = 0
            while True:
                listed = client_115.list_folder_items(current_cid, offset=offset, limit=1150)
                if not listed.get("success"):
                    return False, listed.get("message") or "115 暂存目录列表失败"
                items = listed.get("items") or []
                for item in items:
                    name = str(item.get("name") or "")
                    relative = f"{prefix}/{name}".strip("/")
                    if item.get("is_dir"):
                        stack.append((str(item.get("id") or ""), relative))
                        continue
                    if relative not in pending:
                        continue
                    expected = pending[relative]
                    expected_size = int(expected.get("size") or 0)
                    expected_sha1 = str(expected.get("sha1") or "").upper()
                    try:
                        actual_size = int(item.get("size") or 0)
                    except (TypeError, ValueError):
                        actual_size = 0
                    actual_sha1 = str(item.get("sha1") or "").strip().upper()
                    size_matches = expected_size <= 0 or actual_size == expected_size
                    sha1_matches = not expected_sha1 or actual_sha1 == expected_sha1
                    if size_matches and sha1_matches:
                        pending.pop(relative, None)
                if len(items) < 1150:
                    break
                offset += len(items)
        if pending:
            return False, f"115 暂存目录仍缺少 {len(pending)} 个文件"
        return True, f"115 已确认暂存目录持久化: {remote_path}"
    except Exception as exc:
        return False, f"115 持久化确认异常: {exc}"


def _wait_for_cloudfs_staging_persistence(
    client_115,
    mount_root,
    staging_path,
    expected_files,
    *,
    timeout_seconds=_fm()._CLOUDFS_PERSISTENCE_CONFIRM_TIMEOUT_SECONDS,
    poll_seconds=_fm()._CLOUDFS_PERSISTENCE_CONFIRM_POLL_SECONDS,
):
    """Poll 115 until every staged file, size, and SHA1 is visible."""
    try:
        timeout = min(
            _fm()._CLOUDFS_PERSISTENCE_CONFIRM_TIMEOUT_SECONDS,
            max(0.0, float(timeout_seconds)),
        )
    except (TypeError, ValueError):
        timeout = float(_fm()._CLOUDFS_PERSISTENCE_CONFIRM_TIMEOUT_SECONDS)
    try:
        poll = min(60.0, max(0.0, float(poll_seconds)))
    except (TypeError, ValueError):
        poll = float(_fm()._CLOUDFS_PERSISTENCE_CONFIRM_POLL_SECONDS)

    deadline = _fm().time.monotonic() + timeout
    attempt = 0
    last_detail = "后端确认尚未执行"
    while True:
        attempt += 1
        confirmed, last_detail = _fm()._confirm_cloudfs_staging_persistence(
            client_115,
            mount_root,
            staging_path,
            expected_files,
        )
        if confirmed:
            return True, f"{last_detail}（第 {attempt} 次确认）"
        # These cannot recover merely by waiting for an asynchronous upload.
        # client_115 is None now falls back to mount-view confirmation, which
        # can legitimately flip to visible after a poll, so keep waiting.
        if "不支持 fs_dir_getid" in last_detail:
            return False, last_detail
        remaining = deadline - _fm().time.monotonic()
        if remaining <= 0:
            return False, f"等待 115 后端持久化超时（{attempt} 次）: {last_detail}"
        if attempt == 1 or attempt % 6 == 0:
            _fm().log_message(
                f"⏳ 等待 CloudDrive 后端完成整剧暂存（第 {attempt} 次）: {last_detail}"
            )
        _fm().time.sleep(min(poll, remaining))


def _merge_replaced_directory_into_final(backup_path, final_path, display_name=""):
    """Move files unique to a replaced destination directory into the new one.

    An incremental Huangguo batch republishes a series directory that only
    contains the latest episodes.  Without this merge the overwrite policy
    would delete every episode published by earlier batches (they end up in
    the 115 recycle bin via the CloudFS mount).  Files already present in the
    new build (poster/NFO refreshed by the latest batch) stay in the backup
    and are discarded with it.
    """
    if not os.path.isdir(backup_path) or not os.path.isdir(final_path):
        return
    merged = 0
    for root, dirs, files in os.walk(backup_path, topdown=False):
        dirs[:] = sorted(d for d in dirs if not d.startswith("."))
        for name in sorted(files):
            if name.startswith("."):
                continue
            source_path = os.path.join(root, name)
            relative = os.path.relpath(source_path, backup_path)
            target_path = os.path.join(final_path, relative)
            if os.path.exists(target_path):
                continue
            _fm()._ensure_parent_dir(target_path)
            os.rename(source_path, target_path)
            merged += 1
    if merged:
        _fm().log_message(
            f"🔀 已将上一批旧目录中的 {merged} 个文件合并回新剧目录: {display_name or os.path.basename(final_path)}"
        )


def _atomic_publish_directory(
    source_dir,
    filename,
    destination_dir,
    handle_duplicate,
    *,
    extension_whitelist=None,
    extension_filter_mode="whitelist",
    sync_min_file_size_bytes=0,
    remove_source=False,
    client_115=None,
    persistence_confirmed=False,
    persistence_timeout_seconds=_fm()._CLOUDFS_PERSISTENCE_CONFIRM_TIMEOUT_SECONDS,
    persistence_poll_seconds=_fm()._CLOUDFS_PERSISTENCE_CONFIRM_POLL_SECONDS,
):
    """Copy a complete series into hidden staging, then publish it by rename.

    The staging root is outside the organizer's watched destination whenever
    the target is CloudNAS.  No final-name directory exists until every
    eligible file has been copied and verified, so a poster/NFO cannot trigger
    the downstream organizer while episode files are still queued.
    """
    mount_root = _fm()._ensure_cloudfs_destination_ready(destination_dir)
    final_path = _fm().resolve_destination_path(destination_dir, filename, handle_duplicate)
    if os.path.exists(final_path) and handle_duplicate == "skip":
        _fm().log_message(f"⏭️  目标目录已存在，按重复策略跳过整部剧: {filename} -> {final_path}")
        return {
            "target_path": final_path,
            "copied_items": [],
            "skipped": True,
            "source_removed": False,
        }

    staging_base = mount_root or destination_dir
    staging_root = os.path.join(staging_base, _fm()._cloudfs_staging_dirname())
    _fm()._ensure_parent_dir(os.path.join(staging_root, ".keep"))
    os.makedirs(staging_root, exist_ok=True)
    stage_digest = _fm()._atomic_staging_digest(source_dir, destination_dir, filename)
    stage_path = _fm()._resolve_cloudfs_staging_entry(
        staging_root,
        f"series-{stage_digest}",
        stage_digest[:2],
    )
    # Migrate stages created by older versions, which used a random UUID. If
    # one has exactly the current source manifest, reuse it instead of adding
    # yet another upload batch after an upgrade or restart.
    if not os.path.isdir(stage_path):
        source_manifest = _fm()._atomic_media_manifest(
            source_dir,
            extension_whitelist,
            extension_filter_mode,
        )
        if source_manifest:
            try:
                candidates = sorted(
                    path
                    for path in _fm().glob.glob(os.path.join(staging_root, "series-*"))
                    if os.path.isdir(path)
                )
            except OSError:
                candidates = []
            for candidate in candidates:
                if _fm()._atomic_stage_manifest(candidate) == source_manifest:
                    stage_path = candidate
                    _fm().log_message(
                        f"♻️ 复用旧版黄果暂存目录，避免重复上传: {os.path.basename(candidate)}"
                    )
                    break
    copied_items = []
    expected_files = {}
    backup_path = ""
    stage_ready = False
    try:
        # Reuse a stage left by a previous process or a timed-out persistence
        # check.  Recreating it with a new UUID would enqueue the same files a
        # second time in CloudFS.
        os.makedirs(stage_path, exist_ok=True)
        suffixes, is_blacklist = _fm()._compile_extension_filter(
            extension_whitelist,
            extension_filter_mode,
        )
        has_video = False
        expected_relative_paths = set()
        for root, dirs, files in os.walk(source_dir):
            dirs[:] = sorted(d for d in dirs if not d.startswith("."))
            for name in list(files):
                if _fm()._is_incomplete_download_name(name) and _fm()._remove_orphan_fragment_file(root, name):
                    files.remove(name)
            if any(
                name in {".huangguo-downloading.part", ".huangguo-video-missing"}
                or _fm()._is_incomplete_download_name(name)
                for name in files
            ):
                raise RuntimeError("剧目录仍有下载锁/临时文件，已取消整目录发布")
            for name in sorted(files):
                if name.startswith(".") or _fm()._is_incomplete_download_name(name):
                    continue
                if not _fm()._name_passes_compiled_filter(name, suffixes, is_blacklist):
                    continue
                source_path = os.path.join(root, name)
                if not os.path.isfile(source_path):
                    continue
                if not _fm()._file_meets_sync_size(
                    source_path,
                    {"sync_min_file_size_bytes": sync_min_file_size_bytes},
                ):
                    continue
                rel_path = _fm()._normalize_destination_relative_path(os.path.relpath(source_path, source_dir))
                target_path = os.path.join(stage_path, rel_path)
                expected_relative_paths.add(rel_path)
                verified = False
                detail = ""
                verified_metadata = {}
                if os.path.isfile(target_path):
                    cached_metadata = _fm()._atomic_stage_cached_metadata(
                        stage_path,
                        rel_path,
                        source_path,
                        target_path,
                    )
                    if cached_metadata:
                        # Reading a staged CloudFS file back for a full SHA1 on
                        # every retry is what wedged workers inside the mount.
                        verified = True
                        detail = "复用本次运行已验证的暂存清单"
                        verified_metadata = cached_metadata
                    else:
                        verified, detail, verified_metadata = _fm()._verify_file_integrity_with_metadata_once(
                            source_path,
                            target_path,
                        )
                if not verified:
                    _fm()._copy_file_for_sync(source_path, target_path, overwrite=True)
                    _fm()._flush_file_to_mount(target_path)
                    verified, detail, verified_metadata = _fm().verify_file_integrity_with_metadata(
                        source_path,
                        target_path,
                        attempts=_fm()._POST_COPY_VERIFY_ATTEMPTS,
                        retry_delay=_fm()._POST_COPY_VERIFY_RETRY_DELAY_SECONDS,
                    )
                if not verified:
                    raise RuntimeError(f"整剧暂存校验失败: {rel_path}: {detail}")
                _fm()._atomic_stage_remember_metadata(
                    stage_path,
                    rel_path,
                    source_path,
                    target_path,
                    verified_metadata,
                )
                copied_items.append(source_path)
                expected_files[rel_path.replace(os.sep, "/")] = verified_metadata
                if os.path.splitext(name)[1].lower() in _fm()._ATOMIC_PUBLISH_VIDEO_EXTENSIONS:
                    has_video = True
        # A source directory can change while a previous attempt is waiting
        # for CloudFS. Remove stage entries no longer present in the source so
        # a retry cannot publish deleted episodes or sidecars.
        for root, dirs, files in os.walk(stage_path, topdown=False):
            for name in files:
                staged = os.path.join(root, name)
                relative = os.path.relpath(staged, stage_path)
                if relative not in expected_relative_paths:
                    try:
                        os.remove(staged)
                    except OSError:
                        pass
            for name in dirs:
                directory = os.path.join(root, name)
                try:
                    if not os.listdir(directory):
                        os.rmdir(directory)
                except OSError:
                    pass
        if not copied_items or not has_video:
            raise RuntimeError("剧目录没有可发布的视频文件，已保留源目录")
        # From this point onward the stage is a complete, verified publication
        # candidate. Keep it when persistence or rename fails so a retry can
        # resume the same CloudFS objects.
        stage_ready = True

        if not persistence_confirmed:
            persisted, persistence_detail = _fm()._wait_for_cloudfs_staging_persistence(
                client_115,
                mount_root,
                stage_path,
                expected_files,
                timeout_seconds=persistence_timeout_seconds,
                poll_seconds=persistence_poll_seconds,
            )
            if not persisted:
                raise RuntimeError(f"整剧暂存未获 115 后端确认，已保留源目录: {persistence_detail}")

        final_parent = os.path.dirname(final_path)
        _fm()._ensure_cloudfs_destination_ready(final_parent)
        os.makedirs(final_parent, exist_ok=True)
        if os.path.exists(final_path):
            if handle_duplicate != "overwrite":
                # ``resolve_destination_path`` normally handles rename; this
                # protects against a concurrent organizer creating the name.
                raise RuntimeError(f"目标目录已存在: {final_path}")
            backup_path = os.path.join(
                staging_root,
                f"backup-{uuid.uuid4().hex}",
            )
            os.rename(final_path, backup_path)
        try:
            os.rename(stage_path, final_path)
        except OSError as exc:
            # CloudFS can return a stale negative exists() result and then
            # reject the publish with EEXIST. The destination is authoritative
            # in this case; replace that directory and publish the already
            # verified stage instead of copying/uploading the source again.
            if exc.errno != errno.EEXIST or handle_duplicate != "overwrite":
                raise
            # CloudFS may keep reporting EEXIST after a local delete because
            # the remote directory already exists. Treat that as an idempotent
            # completion: discard this verified staging copy and remove the
            # local source, avoiding another upload attempt on every scan.
            try:
                if os.path.isdir(stage_path):
                    shutil.rmtree(stage_path)
            except OSError:
                pass
            _fm()._atomic_stage_forget_metadata(stage_path)
            if backup_path and not os.path.exists(final_path) and os.path.exists(backup_path):
                try:
                    os.rename(backup_path, final_path)
                except OSError:
                    pass
            if remove_source:
                for source_path in copied_items:
                    if os.path.exists(source_path):
                        os.remove(source_path)
                _fm()._remove_empty_directory_tree(source_dir)
            source_removed = not os.path.exists(source_dir)
            _fm().log_message(f"⏭️  目标目录已存在，按幂等策略收敛: {filename} -> {final_path}")
            return {
                "target_path": final_path,
                "copied_items": copied_items,
                "skipped": True,
                "source_removed": source_removed,
            }
        _fm()._atomic_stage_forget_metadata(stage_path)
        if backup_path:
            # Overwrite publish must not destroy episodes from earlier
            # batches: the local source only carries the newly downloaded
            # files, so the replaced destination is the sole copy of every
            # previously published episode.  Merge anything the new build
            # lacks back into the final directory (same-mount rename, no
            # re-upload) and only discard true duplicates afterwards.
            try:
                _fm()._merge_replaced_directory_into_final(backup_path, final_path, filename)
            except OSError as exc:
                _fm().log_message(
                    f"⚠️ 合并旧剧目录失败，已保留备份目录待人工处理: {backup_path}: {exc}",
                    level="ERROR",
                )
                backup_path = ""
            _fm()._atomic_stage_forget_metadata(stage_path)
        if backup_path:
                if os.path.isdir(backup_path):
                    shutil.rmtree(backup_path)
                elif os.path.exists(backup_path):
                    os.remove(backup_path)
        source_removed = False
        if remove_source:
            # Remove only files that were copied and verified.  Filtered
            # sidecars or a newly-created downloader marker stay in the source
            # directory instead of being lost as a side effect of publishing.
            for source_path in copied_items:
                if os.path.exists(source_path):
                    os.remove(source_path)
            _fm()._remove_empty_directory_tree(source_dir)
            source_removed = not os.path.exists(source_dir)
        _fm().log_message(f"✅ 已按整剧事务发布: {filename} -> {final_path}")
        return {
            "target_path": final_path,
            "copied_items": copied_items,
            "skipped": False,
            "source_removed": source_removed,
        }
    except Exception:
        # A failed copy/verification never removes the source. Restore an
        # overwritten destination if the final rename did not complete.
        if backup_path and not os.path.exists(final_path) and os.path.exists(backup_path):
            try:
                os.rename(backup_path, final_path)
            except OSError:
                pass
        try:
            if os.path.isdir(stage_path) and not stage_ready:
                shutil.rmtree(stage_path)
                _fm()._atomic_stage_forget_metadata(stage_path)
        except OSError:
            pass
        raise
    finally:
        try:
            _fm()._remove_empty_staging_dirs(staging_root, stage_path)
        except OSError:
            pass


def _move_file_for_sync(source_path, target_path, overwrite=False, display_name=""):
    _fm()._ensure_parent_dir(target_path)
    same_cloudfs_mount = bool(
        _fm()._cloudfs_mount_key(source_path)
        and _fm()._cloudfs_mount_key(source_path) == _fm()._cloudfs_mount_key(target_path)
    )
    try:
        if overwrite:
            if os.path.exists(target_path):
                try:
                    os.remove(target_path)
                except OSError as remove_exc:
                    if remove_exc.errno != errno.ENOENT:
                        raise
            os.rename(source_path, target_path)
        else:
            os.rename(source_path, target_path)
        _fm().log_message(f"⚡ 已通过文件系统快速移动: {display_name or os.path.basename(source_path)} -> {target_path}")
        return
    except OSError as exc:
        if overwrite and exc.errno == errno.EEXIST:
            # CloudFS can report a stale negative exists() result, then reject
            # the rename because the destination is actually present. Honor
            # the overwrite policy by removing that stale target and retrying.
            try:
                os.remove(target_path)
            except OSError as remove_exc:
                if remove_exc.errno == errno.ENOENT:
                    raise OSError(
                        errno.EAGAIN,
                        "CloudFS 目标冲突状态尚未刷新，已保留源文件等待重试",
                        target_path,
                    ) from remove_exc
                if remove_exc.errno != errno.ENOENT:
                    raise
            try:
                os.rename(source_path, target_path)
                _fm().log_message(
                    f"⚡ 已清理冲突目标并完成移动: {display_name or os.path.basename(source_path)} -> {target_path}"
                )
                return
            except OSError as retry_exc:
                if retry_exc.errno == errno.EEXIST:
                    raise OSError(
                        errno.EAGAIN,
                        "CloudFS 目标持续冲突，已保留源文件等待重试",
                        target_path,
                    ) from retry_exc
                if retry_exc.errno != errno.EXDEV:
                    raise
        if exc.errno != errno.EXDEV:
            raise
        if same_cloudfs_mount:
            raise OSError(
                errno.EXDEV,
                "同一 CloudDrive 挂载内 rename 失败，已禁止回退本地复制以避免整文件下载",
                source_path,
            ) from exc

    _fm().log_message(f"⚠️ 跨文件系统移动，回退到复制校验: {display_name or os.path.basename(source_path)}")
    _fm()._copy_file_for_sync(source_path, target_path, overwrite=overwrite)
    verified, detail = _fm().verify_file_integrity(
        source_path,
        target_path,
        attempts=_fm()._POST_COPY_VERIFY_ATTEMPTS,
        retry_delay=_fm()._POST_COPY_VERIFY_RETRY_DELAY_SECONDS,
    )
    if not verified:
        raise Exception(f"移动前校验失败，已取消删除源文件: {detail}")
    _fm().log_message(f"✅ 移动前校验通过（大小+SHA1）: {display_name or os.path.basename(source_path)} | {detail}")
    os.remove(source_path)
    if os.path.exists(source_path):
        raise Exception(f"源文件删除失败: {source_path}")


__all__ = [
    "CloudFSMountUnavailable",
    "_MOUNTINFO_PATH",
    "_atomic_publish_directory",
    "_cloudfs_destination_status",
    "_cloudfs_mount_root",
    "_cloudfs_staging_entry_paths",
    "_cloudfs_staging_max_entries",
    "_cloudfs_staging_reclaim_enabled",
    "_cloudfs_staging_reclaim_once",
    "_cloudfs_staging_roots",
    "_cloudfs_staging_shard",
    "_cloudfs_staging_ttl_seconds",
    "_confirm_cloudfs_staging_persistence",
    "_decode_mountinfo_field",
    "_ensure_cloudfs_destination_ready",
    "_extract_remote_directory_id",
    "_flush_file_to_mount",
    "_is_fuse_filesystem",
    "_merge_replaced_directory_into_final",
    "_move_file_for_sync",
    "_read_mountinfo",
    "_remote_persistence_path",
    "_remove_empty_staging_dirs",
    "_resolve_cloudfs_staging_entry",
    "_wait_for_cloudfs_staging_persistence",
]
