"""Unified logging utilities shared across Web, Monitor, Bot, and Worker processes.

Provides:
- Cross-process locked, atomic tail-trimming with newline alignment so active
  business logs (including ``.jsonl``) never grow unbounded or get half-written.
- Nanosecond + inode-aware file cache keys so same-second writes/clears are
  never missed by Web UI polling.
- Credential/token redaction for log viewing and exporting without touching
  normal share extract codes (such as 115 ``?password=abcd``).
"""

from __future__ import annotations

import os
import re
import threading
import time
from typing import Optional

try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX fallback
    fcntl = None

DEFAULT_LOG_MAX_BYTES = 50 * 1024 * 1024
DEFAULT_LOG_TRIM_BYTES = 5 * 1024 * 1024
DEFAULT_LOG_CHECK_INTERVAL = 15.0

_TRIM_THROTTLE_LOCK = threading.Lock()
_TRIM_LAST_CHECK: dict[str, float] = {}
_TRIM_PATH_LOCKS: dict[str, threading.Lock] = {}

# Precompiled credential redaction regexes (order matters: more specific first)
_TELEGRAM_BOT_URL_RE = re.compile(
    r"(https?://api\.telegram\.org/bot)\d+:[A-Za-z0-9_-]{10,}",
    re.IGNORECASE,
)
_PROXY_BASIC_AUTH_RE = re.compile(
    r"((?:https?|socks5h?|socks4a?)://[^/\s:@]+:)([^@\s/]+)(@)",
    re.IGNORECASE,
)
_SENSITIVE_QUERY_PARAM_RE = re.compile(
    r"([?&](?:api_key|apikey|access_token|refresh_token|client_secret|bot_token|"
    r"x-emby-token|x-mediabrowser-token|emby_api_key|tmdb_api_key)=)([^&\s\"'<>]+)",
    re.IGNORECASE,
)
_SENSITIVE_AUTH_HEADER_RE = re.compile(
    r"(\b(?:Authorization|Proxy-Authorization)\s*[:=]\s*(?:Bearer|Basic|Token)\s+)([^\s\"',;]+)",
    re.IGNORECASE,
)
_SENSITIVE_TOKEN_HEADER_RE = re.compile(
    r"(\b(?:X-Emby-Token|X-MediaBrowser-Token|X-Api-Key)\s*[:=]\s*)([^\s\"',;]+)",
    re.IGNORECASE,
)
_SENSITIVE_115_COOKIE_RE = re.compile(
    r"(\b(?:CID|SEID|KID)=)([A-Za-z0-9_-]{8,})",
)
_SENSITIVE_QUICK_CHECK_RE = re.compile(
    r"(?:api\.telegram\.org/bot|api_key=|apikey=|access_token=|refresh_token=|"
    r"client_secret=|bot_token=|x-emby-token|x-mediabrowser-token|x-api-key|"
    r"authorization|://[^/\s:@]+:[^@\s/]+@|\b(?:CID|SEID|KID)=)",
    re.IGNORECASE,
)


def _get_path_lock(norm_path: str) -> threading.Lock:
    with _TRIM_THROTTLE_LOCK:
        lock = _TRIM_PATH_LOCKS.get(norm_path)
        if lock is None:
            lock = threading.Lock()
            _TRIM_PATH_LOCKS[norm_path] = lock
        return lock


def trim_log_file_if_needed(
    path: str,
    *,
    max_bytes: int = DEFAULT_LOG_MAX_BYTES,
    trim_bytes: int = DEFAULT_LOG_TRIM_BYTES,
    check_interval: float = DEFAULT_LOG_CHECK_INTERVAL,
    force: bool = False,
) -> bool:
    """Atomically tail-trim *path* to *trim_bytes* (newline-aligned) when > *max_bytes*.

    Uses a per-path throttle, a per-path thread lock, and a non-blocking POSIX
    ``flock`` on the target file so concurrent writers across processes never
    deadlock or corrupt lines during truncation.
    Returns ``True`` if the file was actually trimmed, ``False`` otherwise.
    """
    if not path:
        return False
    norm_path = os.path.abspath(str(path))
    now = time.monotonic()
    if not force:
        with _TRIM_THROTTLE_LOCK:
            last = _TRIM_LAST_CHECK.get(norm_path, 0.0)
            if (now - last) < float(check_interval):
                return False
            _TRIM_LAST_CHECK[norm_path] = now

    path_lock = _get_path_lock(norm_path)
    if not path_lock.acquire(blocking=force):
        return False

    tmp_path = ""
    try:
        try:
            st = os.stat(norm_path)
        except OSError:
            return False
        if st.st_size <= max_bytes:
            return False

        keep_bytes = min(max(1024, int(trim_bytes)), st.st_size)
        with open(norm_path, "rb") as f:
            if fcntl is not None:
                try:
                    fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError:
                    return False
            try:
                cur_size = os.fstat(f.fileno()).st_size
                if cur_size <= max_bytes:
                    return False
                keep_bytes = min(max(1024, int(trim_bytes)), cur_size)
                if keep_bytes < cur_size:
                    f.seek(-keep_bytes, os.SEEK_END)
                data = f.read()
                if keep_bytes < cur_size:
                    nl = data.find(b"\n")
                    if 0 <= nl < len(data) - 1:
                        data = data[nl + 1 :]
                    elif nl == len(data) - 1:
                        data = b""

                tmp_path = f"{norm_path}.{os.getpid()}.{threading.get_ident()}.trim.tmp"
                with open(tmp_path, "wb") as out:
                    out.write(data)
                os.replace(tmp_path, norm_path)
                tmp_path = ""
                return True
            finally:
                if fcntl is not None:
                    try:
                        fcntl.flock(f.fileno(), fcntl.LOCK_UN)
                    except OSError:
                        pass
    except Exception:
        return False
    finally:
        if tmp_path:
            try:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except OSError:
                pass
        path_lock.release()


def reset_trim_throttle(path: Optional[str] = None) -> None:
    """Reset per-file trim throttle (useful in tests or after manual clear)."""
    with _TRIM_THROTTLE_LOCK:
        if path is None:
            _TRIM_LAST_CHECK.clear()
        else:
            _TRIM_LAST_CHECK.pop(os.path.abspath(str(path)), None)


def file_log_cache_key(path: str, max_lines: int, max_bytes: int) -> str:
    """Return a high-precision cache key capturing mtime_ns, size, and inode."""
    try:
        st = os.stat(path)
        return f"{st.st_mtime_ns}:{st.st_size}:{st.st_ino}:{max_lines}:{max_bytes}"
    except OSError:
        return f"missing:{max_lines}:{max_bytes}"


def sanitize_log_text(text: str) -> str:
    """Mask sensitive credentials/tokens in log text with a fast-path check."""
    if not text:
        return "" if text is None else text
    raw = str(text)
    if not _SENSITIVE_QUICK_CHECK_RE.search(raw):
        return raw
    masked = _TELEGRAM_BOT_URL_RE.sub(r"\1***", raw)
    masked = _PROXY_BASIC_AUTH_RE.sub(r"\1***\3", masked)
    masked = _SENSITIVE_QUERY_PARAM_RE.sub(r"\1***", masked)
    masked = _SENSITIVE_AUTH_HEADER_RE.sub(r"\1***", masked)
    masked = _SENSITIVE_TOKEN_HEADER_RE.sub(r"\1***", masked)
    masked = _SENSITIVE_115_COOKIE_RE.sub(r"\1***", masked)
    return masked


def has_sensitive_log_content(text: str) -> bool:
    """Quickly test whether *text* may contain sensitive credential patterns."""
    return bool(text and _SENSITIVE_QUICK_CHECK_RE.search(text))
