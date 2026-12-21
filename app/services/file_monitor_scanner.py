"""File monitor hidden/incomplete/orphan detection, recursive directory/file iterators, atomic manifests, and extension whitelist filters.

Extracted from ``file_monitor.py`` while preserving full symbol compatibility via
re-exports in ``file_monitor.py``.
"""

from __future__ import annotations

import os
import re
import stat as _stat_mod
import sys


def _fm():
    mod = sys.modules.get("file_monitor")
    if mod is None:
        mod = sys.modules.get("__main__")
        if mod is None or not hasattr(mod, "log_message"):
            import file_monitor as mod
    return mod


_INCOMPLETE_DOWNLOAD_RE = re.compile(
    r"(?:\.part(?:-|$)|\.tmp$|\.download$|\.crdownload$|\.ytdl$|\.aria2$|\.!qb$)",
    re.IGNORECASE,
)


def _has_hidden_path_part(rel_path):
    return any(part.startswith(".") for part in str(rel_path or "").replace("\\", "/").split("/") if part)


_ORPHAN_FRAG_RE = re.compile(r"^(?P<base>.+)\.part-frag\d+(?:\.part)?$", re.IGNORECASE)


def _remove_orphan_fragment_file(root, name):
    """Remove a yt-dlp concurrent-fragment temp file whose final file exists.

    Concurrent HLS downloads write `<target>.part-FragNN[.part]` next to the
    target.  If the download later completed (the final file is present) the
    leftover fragment is orphaned and must not block the directory from
    syncing.  Returns True when `name` is an orphan that was deleted.
    """
    match = _fm()._ORPHAN_FRAG_RE.match(str(name or ""))
    if not match:
        return False
    if not os.path.isfile(os.path.join(root, match.group("base"))):
        return False
    try:
        os.remove(os.path.join(root, name))
        _fm().log_message(f"清理孤儿分片临时文件: {os.path.join(root, name)}", "INFO")
        return True
    except OSError:
        return False


def _is_incomplete_download_name(filename):
    return bool(_fm()._INCOMPLETE_DOWNLOAD_RE.search(str(filename or "")))


def _scandir_sorted(directory_path):
    """Yield (dirs, files) sorted by name using a single os.scandir pass.

    Filters out dot-prefixed subdirectories so traversal order and hidden-dir
    pruning match ``os.walk`` with ``dirs[:] = sorted(d for d in dirs if not d.startswith('.'))``.
    """
    dirs = []
    files = []
    with os.scandir(directory_path) as iterator:
        for entry in iterator:
            try:
                if entry.is_dir(follow_symlinks=False):
                    if not entry.name.startswith("."):
                        dirs.append(entry)
                else:
                    files.append(entry)
            except OSError:
                continue
    dirs.sort(key=lambda item: item.name)
    files.sort(key=lambda item: item.name)
    return dirs, files


def _compile_extension_filter(extension_whitelist, filter_mode="whitelist"):
    normalized = _fm()._normalize_extension_whitelist(extension_whitelist)
    suffixes = tuple(f".{ext}" for ext in normalized)
    is_blacklist = str(filter_mode or "whitelist").lower() == "blacklist"
    return suffixes, is_blacklist


def _name_passes_compiled_filter(filename, suffixes, is_blacklist):
    if not suffixes:
        return True
    matched = str(filename or "").lower().endswith(suffixes)
    return not matched if is_blacklist else matched


def _directory_has_incomplete_download(directory_path):
    """Return whether a directory still contains a downloader temp/lock file."""
    stack = [directory_path]
    try:
        while stack:
            current = stack.pop()
            with os.scandir(current) as iterator:
                for entry in iterator:
                    name = entry.name
                    try:
                        if entry.is_dir(follow_symlinks=False):
                            stack.append(entry.path)
                            continue
                    except OSError:
                        return True
                    if not _fm()._is_incomplete_download_name(name):
                        continue
                    # Orphaned yt-dlp fragment from an attempt that later
                    # completed: delete it instead of blocking the sync.
                    if _fm()._remove_orphan_fragment_file(current, name):
                        continue
                    # Huangguo creates a directory lock before fetching a video.
                    # Do not let a lock left by a crashed process block a folder
                    # forever; normal yt-dlp temp files remain protected until
                    # explicitly removed by the downloader.
                    if name == ".huangguo-downloading.part":
                        try:
                            st = entry.stat(follow_symlinks=False)
                            if _fm().time.time() - st.st_mtime > 24 * 3600:
                                os.remove(entry.path)
                                continue
                        except OSError:
                            return True
                    return True
    except OSError:
        return True
    return False


def _directory_has_complete_media_file(directory_path):
    """Return whether a directory has a finished video beside temp files."""
    media_extensions = {".mp4", ".mkv", ".webm", ".mov", ".avi", ".ts", ".m2ts"}
    stack = [directory_path]
    try:
        while stack:
            current = stack.pop()
            with os.scandir(current) as iterator:
                for entry in iterator:
                    try:
                        if entry.is_dir(follow_symlinks=False):
                            stack.append(entry.path)
                            continue
                        name = entry.name
                        if (
                            name.startswith(".")
                            or _fm()._is_incomplete_download_name(name)
                            or os.path.splitext(name)[1].lower() not in media_extensions
                        ):
                            continue
                        if entry.is_file() and entry.stat().st_size > 0:
                            return True
                    except OSError:
                        continue
    except OSError:
        return False
    return False


def resolve_destination_path(destination_dir, filename, handle_duplicate="rename", group_recordings_by_prefix=False):
    target_dir = destination_dir
    if group_recordings_by_prefix:
        recording_folder = _fm()._recording_folder_name_from_filename(filename)
        if recording_folder:
            recording_folder = _fm()._shorten_sync_name(recording_folder)
            target_dir = os.path.join(destination_dir, recording_folder)
            os.makedirs(target_dir, exist_ok=True)

    rel_filename = _fm()._normalize_destination_relative_path(filename)
    base, ext = os.path.splitext(rel_filename)
    candidate = os.path.join(target_dir, rel_filename)
    if not os.path.exists(candidate):
        return candidate
    if handle_duplicate != "rename":
        return candidate
    index = 1
    while True:
        new_name = _fm()._normalize_destination_relative_path(f"{base} ({index}){ext}")
        candidate = os.path.join(target_dir, new_name)
        if not os.path.exists(candidate):
            return candidate
        index += 1


def _extract_target_cid(target):
    raw = str(target or '').strip()
    if not raw:
        return ''
    if raw.startswith('U_'):
        parts = raw.split('_')
        return parts[-1] if parts else ''
    return raw


def _normalize_extension_whitelist(raw):
    return _fm()._shared_normalize_extension_whitelist(raw)


def _iter_recursive_sync_files(
    source_dir,
    extension_whitelist,
    filter_mode="whitelist",
    require_video_for_poster=False,
):
    suffixes, is_blacklist = _compile_extension_filter(extension_whitelist, filter_mode)
    video_exts = {".mp4", ".mkv", ".webm", ".mov", ".avi", ".ts"}
    poster_exts = {".jpg", ".jpeg", ".png", ".webp"}
    stack = [source_dir]
    while stack:
        root = stack.pop()
        try:
            dirs, files = _scandir_sorted(root)
        except OSError:
            continue
        file_names = {entry.name for entry in files}
        # Huangguo creates this marker in the item directory before writing
        # its poster and keeps it until the video attempt finishes.  Recursive
        # sync processes individual files (rather than the directory), so the
        # directory-level incomplete-download guard in ``process_stable_item``
        # is otherwise bypassed and the poster can be moved on its own.
        # Once a marker is present at this root, do not expose any file below
        # it during this scan.  Skipping ``dirs`` also protects nested files
        # without repeatedly walking the same subtree.
        if ".huangguo-downloading.part" in file_names or ".huangguo-video-missing" in file_names:
            continue
        has_video = (
            any(
                not _fm()._is_incomplete_download_name(name)
                and os.path.splitext(name)[1].lower() in video_exts
                for name in file_names
            )
            if require_video_for_poster
            else False
        )
        for entry in files:
            file = entry.name
            if file.startswith(".") or _fm()._is_incomplete_download_name(file):
                continue
            if (
                require_video_for_poster
                and os.path.splitext(file)[1].lower() in poster_exts
                and not has_video
            ):
                continue
            if not _name_passes_compiled_filter(file, suffixes, is_blacklist):
                continue
            try:
                if not entry.is_file():
                    continue
            except OSError:
                continue
            file_path = entry.path
            rel_path = os.path.relpath(file_path, source_dir)
            if _fm()._has_hidden_path_part(rel_path):
                continue
            yield file_path, rel_path
        # Reverse so stack pop preserves sorted DFS traversal order.
        for d_entry in reversed(dirs):
            stack.append(d_entry.path)


_ATOMIC_PUBLISH_VIDEO_EXTENSIONS = frozenset({
    ".mp4", ".mkv", ".webm", ".mov", ".avi", ".ts", ".m2ts",
})


def _recursive_filter_allows(filename, extension_whitelist, filter_mode="whitelist"):
    suffixes, is_blacklist = _compile_extension_filter(extension_whitelist, filter_mode)
    return _name_passes_compiled_filter(filename, suffixes, is_blacklist)


def _iter_recursive_sync_directories(source_dir, extension_whitelist, filter_mode="whitelist"):
    """Yield complete media directories for one-shot recursive publication.

    Huangguo stores one series per directory.  A directory is eligible only
    after its downloader marker is gone and at least one allowed video exists;
    poster/NFO files therefore can never become an independent transfer job.
    """
    source_root = os.path.normpath(os.path.abspath(str(source_dir)))
    suffixes, is_blacklist = _compile_extension_filter(extension_whitelist, filter_mode)
    video_exts = _fm()._ATOMIC_PUBLISH_VIDEO_EXTENSIONS
    stack = [source_root]
    while stack:
        root = stack.pop()
        try:
            dirs, files = _scandir_sorted(root)
        except OSError:
            continue
        if any(
            entry.name in {".huangguo-downloading.part", ".huangguo-video-missing"}
            or _fm()._is_incomplete_download_name(entry.name)
            for entry in files
        ):
            continue
        if os.path.normpath(root) != source_root:
            has_allowed_video = False
            for entry in files:
                name = entry.name
                if (
                    name.startswith(".")
                    or _fm()._is_incomplete_download_name(name)
                    or os.path.splitext(name)[1].lower() not in video_exts
                    or not _name_passes_compiled_filter(name, suffixes, is_blacklist)
                ):
                    continue
                try:
                    if entry.is_file():
                        has_allowed_video = True
                        break
                except OSError:
                    continue
            if has_allowed_video:
                rel_path = os.path.relpath(root, source_root)
                if _fm()._has_hidden_path_part(rel_path):
                    continue
                # This directory is the series boundary.  Do not also schedule a
                # nested child as a second transaction.
                yield root, rel_path
                continue
        for d_entry in reversed(dirs):
            stack.append(d_entry.path)


def _atomic_directory_state(directory_path, extension_whitelist, filter_mode="whitelist"):
    """Build a stable-state snapshot in the background scanner worker."""
    try:
        latest_mtime = os.path.getmtime(directory_path)
    except OSError:
        return None
    suffixes, is_blacklist = _compile_extension_filter(extension_whitelist, filter_mode)
    file_count = 0
    total_size = 0
    incomplete = False
    stack = [directory_path]
    try:
        while stack:
            root = stack.pop()
            dirs, files = _scandir_sorted(root)
            for entry in files:
                name = entry.name
                if name.startswith(".") or _fm()._is_incomplete_download_name(name):
                    if _fm()._remove_orphan_fragment_file(root, name):
                        continue
                    if name in {".huangguo-downloading.part", ".huangguo-video-missing"} or _fm()._is_incomplete_download_name(name):
                        incomplete = True
                    continue
                if not _name_passes_compiled_filter(name, suffixes, is_blacklist):
                    continue
                try:
                    stat_result = entry.stat()
                except OSError:
                    return None
                latest_mtime = max(latest_mtime, stat_result.st_mtime)
                total_size += stat_result.st_size
                file_count += 1
            for d_entry in reversed(dirs):
                stack.append(d_entry.path)
    except OSError:
        return None
    return {
        "mtime": latest_mtime,
        "file_count": file_count,
        "total_size": total_size,
        "incomplete": incomplete,
        "is_dir": True,
    }


def _atomic_media_manifest(directory_path, extension_whitelist=None, filter_mode="whitelist"):
    """Return the eligible relative files and sizes for stage recovery."""
    suffixes, is_blacklist = _compile_extension_filter(extension_whitelist, filter_mode)
    manifest = {}
    stack = [directory_path]
    try:
        while stack:
            root = stack.pop()
            dirs, files = _scandir_sorted(root)
            if any(
                entry.name in {".huangguo-downloading.part", ".huangguo-video-missing"}
                or _fm()._is_incomplete_download_name(entry.name)
                for entry in files
            ):
                return None
            for entry in files:
                name = entry.name
                if (
                    name.startswith(".")
                    or _fm()._is_incomplete_download_name(name)
                    or not _name_passes_compiled_filter(name, suffixes, is_blacklist)
                ):
                    continue
                try:
                    st = entry.stat()
                except OSError:
                    continue
                if not _stat_mod.S_ISREG(st.st_mode):
                    continue
                relative = _fm()._normalize_destination_relative_path(os.path.relpath(entry.path, directory_path))
                manifest[relative] = st.st_size
            for d_entry in reversed(dirs):
                stack.append(d_entry.path)
    except OSError:
        return None
    return manifest


def _atomic_stage_manifest(directory_path):
    """Return a stage manifest without following hidden paths."""
    manifest = {}
    stack = [directory_path]
    try:
        while stack:
            root = stack.pop()
            dirs, files = _scandir_sorted(root)
            for entry in files:
                if entry.name.startswith("."):
                    continue
                try:
                    st = entry.stat()
                except OSError:
                    continue
                if _stat_mod.S_ISREG(st.st_mode):
                    relative = os.path.relpath(entry.path, directory_path)
                    manifest[relative] = st.st_size
            for d_entry in reversed(dirs):
                stack.append(d_entry.path)
    except OSError:
        return None
    return manifest


def _atomic_stage_cache_key(stage_path):
    return os.path.normpath(str(stage_path or ""))


def _atomic_stage_forget_metadata(stage_path):
    """Drop cached verification fingerprints for a published or removed stage."""
    key = _fm()._atomic_stage_cache_key(stage_path)
    if not key:
        return
    with _fm()._atomic_stage_metadata_cache_lock:
        _fm()._atomic_stage_metadata_cache.pop(key, None)


def _atomic_stage_cached_metadata(stage_path, rel_path, source_path, target_path):
    key = _fm()._atomic_stage_cache_key(stage_path)
    with _fm()._atomic_stage_metadata_cache_lock:
        entry = dict((_fm()._atomic_stage_metadata_cache.get(key) or {}).get(rel_path) or {})
    if not entry:
        return {}
    try:
        expected_size = int(entry.get("size") or 0)
        if expected_size <= 0:
            return {}
        source_st = os.stat(source_path)
        if expected_size != source_st.st_size:
            return {}
        if int(entry.get("source_mtime_ns") or -1) != source_st.st_mtime_ns:
            return {}
        if expected_size != os.path.getsize(target_path):
            return {}
    except (OSError, TypeError, ValueError):
        return {}
    sha1 = str(entry.get("sha1") or "")
    if not sha1:
        return {}
    return {"size": expected_size, "sha1": sha1}


def _atomic_stage_remember_metadata(stage_path, rel_path, source_path, target_path, metadata):
    if not isinstance(metadata, dict):
        return
    sha1 = str(metadata.get("sha1") or "")
    try:
        size = int(metadata.get("size") or 0)
    except (TypeError, ValueError):
        return
    if not sha1 or size <= 0:
        return
    try:
        if os.path.getsize(target_path) != size:
            return
        source_mtime_ns = os.stat(source_path).st_mtime_ns
    except OSError:
        return
    key = _fm()._atomic_stage_cache_key(stage_path)
    with _fm()._atomic_stage_metadata_cache_lock:
        cache = _fm()._atomic_stage_metadata_cache
        limit = max(1, int(_fm()._ATOMIC_STAGE_METADATA_CACHE_LIMIT))
        while len(cache) >= limit and key not in cache:
            cache.pop(next(iter(cache)), None)
        cache.setdefault(key, {})[rel_path] = {
            "size": size,
            "sha1": sha1,
            "source_mtime_ns": source_mtime_ns,
        }


def _recursive_scan_components(
    source_dir,
    extension_whitelist,
    filter_mode,
    require_video_for_poster,
    atomic_directory_publish,
):
    if atomic_directory_publish:
        iterator = iter(
            _fm()._iter_recursive_sync_directories(
                source_dir,
                extension_whitelist,
                filter_mode,
            )
        )

        def state_loader(path):
            return _fm()._atomic_directory_state(path, extension_whitelist, filter_mode)

        return iterator, state_loader
    return (
        iter(
            _fm()._iter_recursive_sync_files(
                source_dir,
                extension_whitelist,
                filter_mode,
                require_video_for_poster,
            )
        ),
        None,
    )


def _recursive_scan_batch(iterator, max_items=64, state_loader=None):
    """Advance a recursive scanner off the monitor thread.

    CloudFS/FUSE directory reads can block in the kernel for a long time.  The
    file monitor must therefore never call ``next(os.walk(...))`` on its main
    scheduling thread.  This helper performs the potentially blocking stat in
    the scanner worker as well and returns a bounded batch for the scheduler
    to process without touching the mount.
    """
    items = []
    try:
        limit = max(1, int(max_items or 1))
    except (TypeError, ValueError):
        limit = 64
    while len(items) < limit:
        try:
            filepath, filename = next(iterator)
        except StopIteration:
            return items, True
        if state_loader is not None:
            try:
                current_state = state_loader(filepath)
            except OSError:
                continue
            if current_state is None:
                continue
        else:
            try:
                stat = os.stat(filepath)
            except OSError:
                continue
            current_state = {"size": stat.st_size, "mtime": stat.st_mtime}
        items.append(
            (
                filepath,
                filename,
                current_state,
            )
        )
    return items, False


def _format_extension_whitelist(extension_whitelist):
    normalized = _fm()._normalize_extension_whitelist(extension_whitelist)
    return ", ".join(f".{ext}" for ext in normalized)


def _filename_matches_extension_whitelist(filename, extension_whitelist):
    normalized = _fm()._normalize_extension_whitelist(extension_whitelist)
    if not normalized:
        return True
    suffixes = tuple(f".{ext}" for ext in normalized)
    return str(filename or "").lower().endswith(suffixes)

def _filename_passes_extension_filter(filename, extensions, mode="whitelist"):
    normalized = _fm()._normalize_extension_whitelist(extensions)
    if not normalized:
        return True
    matched = _fm()._filename_matches_extension_whitelist(filename, normalized)
    return not matched if str(mode or "whitelist").lower() == "blacklist" else matched


__all__ = [
    "_ATOMIC_PUBLISH_VIDEO_EXTENSIONS",
    "_INCOMPLETE_DOWNLOAD_RE",
    "_ORPHAN_FRAG_RE",
    "_atomic_directory_state",
    "_atomic_media_manifest",
    "_atomic_stage_cache_key",
    "_atomic_stage_cached_metadata",
    "_atomic_stage_forget_metadata",
    "_atomic_stage_manifest",
    "_atomic_stage_remember_metadata",
    "_compile_extension_filter",
    "_name_passes_compiled_filter",
    "_scandir_sorted",
    "_directory_has_complete_media_file",
    "_directory_has_incomplete_download",
    "_extract_target_cid",
    "_filename_matches_extension_whitelist",
    "_filename_passes_extension_filter",
    "_format_extension_whitelist",
    "_has_hidden_path_part",
    "_is_incomplete_download_name",
    "_iter_recursive_sync_directories",
    "_iter_recursive_sync_files",
    "_normalize_extension_whitelist",
    "_recursive_filter_allows",
    "_recursive_scan_batch",
    "_recursive_scan_components",
    "_remove_orphan_fragment_file",
    "resolve_destination_path",
]
