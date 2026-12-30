"""115 auto-share service: receive Emby / Symedia / Jellyfin arrival webhooks,
debounce & deduplicate via SQLite, rate-limit & circuit-break 115 share creation,
and push share links to Telegram.

Reuses the existing ``115_cookie`` / ``Client115`` and ``bot.token`` configuration
from ``tg-file-monitor`` so users do not need a second cookie or separate container.
"""

from __future__ import annotations

import hashlib
import html
import json
import os
import posixpath
import re
import sqlite3
import sys
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

from app.proxy_helpers import requests_get, requests_post


_AUTO_SHARE_115_STOP_EVENT = threading.Event()
_AUTO_SHARE_115_THREAD: Optional[threading.Thread] = None
_AUTO_SHARE_115_THREAD_LOCK = threading.Lock()
_AUTO_SHARE_115_CLIENT_LOCK = threading.Lock()
_AUTO_SHARE_115_CLIENT_CACHE: Dict[str, Any] = {"cookie_hash": "", "client": None}
_AUTO_SHARE_115_RUN_LOCK = threading.Lock()

_VIDEO_OR_STRM_EXTS = frozenset({
    ".strm", ".mkv", ".mp4", ".avi", ".mov", ".wmv", ".flv", ".ts", ".m2ts",
    ".iso", ".rmvb", ".webm", ".m4v", ".mpg", ".mpeg", ".vob",
})

_SEASON_DIR_RE = re.compile(
    r"^(?:season[\s._-]*\d+|s\d{1,2}|specials|extras|featurettes|ova|sp|第[0-9一二三四五六七八九十百]+[季部])$",
    re.IGNORECASE,
)

_EPISODE_FILE_RE = re.compile(
    r"[.\s_-](?:s(\d{1,2})e(\d{1,4})|ep?(\d{1,4}))(?:\b|[.\s_-])",
    re.IGNORECASE,
)

_DEFAULT_EMBY_NEW_EVENTS = frozenset({
    "library.new",
    "itemadded",
    "item.added",
    "media.added",
    "archive.completed",
    "organize.completed",
    "symedia.archive.completed",
    "symedia.organize.completed",
})


def _app():
    mod = sys.modules.get("app.app")
    if mod is None:
        import app.app as mod
    return mod


def _parse_bool(value: Any, default: bool = False) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return default
    text = str(value).strip().lower()
    if text in ("1", "true", "yes", "on"):
        return True
    if text in ("0", "false", "no", "off", ""):
        return False
    return default


def _parse_int(value: Any, default: int, *, min_value: int, max_value: int) -> int:
    try:
        num = int(str(value).strip()) if isinstance(value, str) else int(value)
    except Exception:
        num = default
    return max(min_value, min(max_value, num))


def default_auto_share_115_config() -> dict:
    return {
        "enabled": False,
        "webhook_token": "",
        "path_map": "",
        "debounce_seconds": 60,
        "series_debounce_seconds": 600,
        "series_rebuild_cooldown_seconds": 1800,
        "series_edit_recent_message": False,
        "series_edit_window_seconds": 7200,
        "series_delete_old_message": False,
        "min_interval_seconds": 60,
        "max_per_hour": 10,
        "max_per_day": 40,
        "share_duration_days": -1,
        "custom_receive_code": "",
        "notify_on_movie_upgrade": False,
        "series_rebuild_on_update": True,
        "series_cancel_old_share": False,
        "require_approval": False,
        "include_poster": True,
        "include_overview": True,
        "custom_template": "",
        "footer_text": "",
        "filter_include_keywords": "",
        "filter_exclude_keywords": "",
        "filter_min_height": 0,
        "filter_max_air_age_days": 0,
        "tg_bot_token": "",
        "tg_share_chat_id": "",
        "tg_admin_chat_id": "",
        "risk_pause_minutes": 180,
        "poll_interval_seconds": 10,
        "emby_poll_enabled": True,
        "detect_share_upgrades": True,
        "emby_poll_interval_seconds": 60,
        "db_path": "",
    }


def normalize_auto_share_115_config(raw: Any) -> dict:
    base = default_auto_share_115_config()
    src = raw if isinstance(raw, dict) else {}
    raw_duration = src.get("share_duration_days", base["share_duration_days"])
    try:
        duration_days = int(raw_duration)
    except Exception:
        duration_days = -1
    if duration_days != -1 and duration_days <= 0:
        duration_days = -1
    if duration_days > 3650:
        duration_days = 3650

    recv_code = str(src.get("custom_receive_code") or "").strip()
    if recv_code and len(recv_code) > 8:
        recv_code = recv_code[:8]

    return {
        "enabled": _parse_bool(src.get("enabled"), default=False),
        "webhook_token": str(src.get("webhook_token") or "").strip(),
        "path_map": str(src.get("path_map") or "").strip(),
        "debounce_seconds": _parse_int(src.get("debounce_seconds"), 60, min_value=0, max_value=3600),
        "series_debounce_seconds": _parse_int(src.get("series_debounce_seconds"), 600, min_value=0, max_value=86400),
        "series_rebuild_cooldown_seconds": _parse_int(src.get("series_rebuild_cooldown_seconds"), 1800, min_value=0, max_value=86400),
        "series_edit_recent_message": _parse_bool(src.get("series_edit_recent_message"), default=False),
        "series_edit_window_seconds": _parse_int(src.get("series_edit_window_seconds"), 7200, min_value=60, max_value=172800),
        "series_delete_old_message": _parse_bool(src.get("series_delete_old_message"), default=False),
        "min_interval_seconds": _parse_int(src.get("min_interval_seconds"), 60, min_value=10, max_value=3600),
        "max_per_hour": _parse_int(src.get("max_per_hour"), 10, min_value=1, max_value=200),
        "max_per_day": _parse_int(src.get("max_per_day"), 40, min_value=1, max_value=500),
        "share_duration_days": duration_days,
        "custom_receive_code": recv_code,
        "notify_on_movie_upgrade": _parse_bool(src.get("notify_on_movie_upgrade"), default=False),
        "series_rebuild_on_update": _parse_bool(src.get("series_rebuild_on_update"), default=True),
        "series_cancel_old_share": _parse_bool(src.get("series_cancel_old_share"), default=False),
        "require_approval": _parse_bool(src.get("require_approval"), default=False),
        "include_poster": _parse_bool(src.get("include_poster"), default=True),
        "include_overview": _parse_bool(src.get("include_overview"), default=True),
        "custom_template": str(src.get("custom_template") or "").strip(),
        "footer_text": str(src.get("footer_text") or "").strip(),
        "filter_include_keywords": str(src.get("filter_include_keywords") or "").strip(),
        "filter_exclude_keywords": str(src.get("filter_exclude_keywords") or "").strip(),
        "filter_min_height": _parse_int(src.get("filter_min_height"), 0, min_value=0, max_value=4320),
        "filter_max_air_age_days": _parse_int(src.get("filter_max_air_age_days"), 0, min_value=0, max_value=3650),
        "tg_bot_token": str(src.get("tg_bot_token") or "").strip(),
        "tg_share_chat_id": str(src.get("tg_share_chat_id") or "").strip(),
        "tg_admin_chat_id": str(src.get("tg_admin_chat_id") or "").strip(),
        "risk_pause_minutes": _parse_int(src.get("risk_pause_minutes"), 180, min_value=5, max_value=10080),
        "poll_interval_seconds": _parse_int(src.get("poll_interval_seconds"), 10, min_value=3, max_value=300),
        "emby_poll_enabled": _parse_bool(src.get("emby_poll_enabled"), default=True),
        "detect_share_upgrades": _parse_bool(src.get("detect_share_upgrades"), default=True),
        "emby_poll_interval_seconds": _parse_int(src.get("emby_poll_interval_seconds"), 60, min_value=15, max_value=3600),
        "db_path": str(src.get("db_path") or "").strip(),
    }


def mask_auto_share_115_config(cfg: dict) -> dict:
    norm = normalize_auto_share_115_config(cfg)
    masked = dict(norm)
    masked["webhook_token_configured"] = bool(norm["webhook_token"])
    masked["webhook_token"] = "***" if norm["webhook_token"] else ""
    masked["tg_bot_token_configured"] = bool(norm["tg_bot_token"])
    masked["tg_bot_token"] = "***" if norm["tg_bot_token"] else ""
    return masked


def resolve_auto_share_db_path(cfg: dict, config_dir: Optional[str] = None) -> str:
    custom = str((cfg or {}).get("db_path") or "").strip()
    if custom:
        return custom
    base_dir = config_dir or getattr(_app(), "CONFIG_DIR", os.path.join(os.getcwd(), "config"))
    return os.path.join(base_dir, "auto_share_115.db")


def _resolve_effective_tg_bot_token(config: dict, share_cfg: dict) -> str:
    direct = str((share_cfg or {}).get("tg_bot_token") or "").strip()
    if direct:
        return direct
    bot_cfg = config.get("bot") if isinstance(config.get("bot"), dict) else {}
    return (
        str(bot_cfg.get("token") or "").strip()
        or str(os.environ.get("TELEGRAM_BOT_TOKEN") or "").strip()
    )


def _normalize_posix_path(raw: str) -> str:
    text = str(raw or "").strip().replace("\\", "/")
    if not text:
        return ""
    norm = posixpath.normpath(text)
    if not norm.startswith("/"):
        norm = "/" + norm
    return norm if norm == "/" else norm.rstrip("/")


def parse_path_map(raw_path_map: str) -> List[Tuple[str, str]]:
    """Parse multi-line or comma-separated ``local_prefix:p115_prefix`` rules.

    Also accepts ``=>`` or ``=`` as separator. Sorted by longest local prefix first.
    """
    rules: List[Tuple[str, str]] = []
    text = str(raw_path_map or "").strip()
    if not text:
        return rules
    for chunk in re.split(r"[\r\n,;]+", text):
        line = chunk.strip()
        if not line or line.startswith("#"):
            continue
        sep = "=>" if "=>" in line else ("=" if "=" in line else ":")
        if sep not in line:
            continue
        local_raw, remote_raw = line.split(sep, 1)
        local_prefix = _normalize_posix_path(local_raw)
        remote_prefix = _normalize_posix_path(remote_raw)
        if local_prefix and remote_prefix:
            rules.append((local_prefix, remote_prefix))
    rules.sort(key=lambda pair: len(pair[0]), reverse=True)
    return rules


def _looks_like_media_file(path: str) -> bool:
    _, ext = posixpath.splitext(str(path or "").lower())
    return ext in _VIDEO_OR_STRM_EXTS


def _derive_share_dir_path(full_path: str, media_type: str) -> str:
    """For movies share the movie folder; for series share the show root folder."""
    norm = _normalize_posix_path(full_path)
    if not norm or norm == "/":
        return ""
    if _looks_like_media_file(norm):
        norm = _normalize_posix_path(posixpath.dirname(norm))
    if media_type == "series":
        parts = [p for p in norm.split("/") if p]
        while len(parts) > 1 and _SEASON_DIR_RE.match(parts[-1]):
            parts.pop()
        return "/" + "/".join(parts)
    return norm


def map_local_path_to_115(
    local_path: str,
    media_type: str,
    path_map_raw: str,
    *,
    is_already_115_path: bool = False,
) -> Tuple[str, str]:
    """Map an Emby/STRM path into a 115 folder path using whitelist prefix rules.

    Returns ``(p115_dir_path, error_message)``.
    """
    norm_input = _normalize_posix_path(local_path)
    if not norm_input:
        return "", "缺少媒体路径"

    if is_already_115_path:
        rules = parse_path_map(path_map_raw)
        if rules:
            allowed_remote_prefixes = [remote for _, remote in rules]
            if not any(
                norm_input == prefix or norm_input.startswith(prefix + "/")
                for prefix in allowed_remote_prefixes
            ):
                return "", f"115 路径不在允许的分享白名单内: {norm_input}"
        return _derive_share_dir_path(norm_input, media_type), ""

    rules = parse_path_map(path_map_raw)
    if not rules:
        return "", "未配置 path_map（路径映射同时作为分享白名单）"

    for local_prefix, remote_prefix in rules:
        if norm_input == local_prefix or norm_input.startswith(local_prefix + "/"):
            suffix = norm_input[len(local_prefix):].lstrip("/")
            mapped = f"{remote_prefix}/{suffix}".rstrip("/") if suffix else remote_prefix
            return _derive_share_dir_path(mapped, media_type), ""
    return "", f"路径未命中任何 path_map 白名单前缀: {norm_input}"


def _format_episode_code(season: Any, episode: Any) -> str:
    try:
        s_num = int(season)
    except Exception:
        s_num = None
    try:
        e_num = int(episode)
    except Exception:
        e_num = None
    if s_num is not None and e_num is not None and e_num > 0:
        return f"S{max(0, s_num):02d}E{e_num:02d}"
    if e_num is not None and e_num > 0:
        return f"E{e_num:02d}"
    return ""


def _infer_episode_from_path(path: str) -> str:
    base = posixpath.basename(str(path or ""))
    match = _EPISODE_FILE_RE.search(base)
    if not match:
        return ""
    if match.group(1) and match.group(2):
        return _format_episode_code(match.group(1), match.group(2))
    if match.group(3):
        return _format_episode_code(1, match.group(3))
    return ""


def _normalize_media_type(raw_type: Any) -> str:
    t = str(raw_type or "").strip().lower()
    if t in ("movie", "film", "电影"):
        return "movie"
    if t in ("episode", "season", "series", "tv", "show", "剧集", "电视剧", "动漫", "anime"):
        return "series"
    return ""


def _build_media_key(media_type: str, tmdb_id: str, target_path: str) -> str:
    clean_tmdb = str(tmdb_id or "").strip()
    if clean_tmdb:
        return f"{media_type}:tmdb:{clean_tmdb}"
    digest = hashlib.sha1(str(target_path or "").strip().lower().encode("utf-8")).hexdigest()[:16]
    return f"{media_type}:path:{digest}"


def parse_auto_share_webhook_request(req) -> Tuple[Optional[dict], str]:
    """Parse JSON, form-urlencoded, or Emby multipart/form-data webhook payloads."""
    raw_body = req.get_data(cache=True)
    if not raw_body:
        return None, "请求体为空"
    if len(raw_body) > 512 * 1024:
        return None, "Webhook 请求体过大（上限 512KB）"

    content_type = str(req.headers.get("content-type") or "").strip().lower()
    parsed = None

    if "multipart/form-data" in content_type or "application/x-www-form-urlencoded" in content_type:
        for field in ("data", "payload", "json"):
            val = str(req.form.get(field) or "").strip()
            if val:
                try:
                    parsed = json.loads(val)
                    break
                except Exception as exc:
                    return None, f"{field} 字段不是合法 JSON: {exc}"
        if parsed is None:
            parsed = dict(req.form or {})
    else:
        parsed = req.get_json(silent=True)
        if parsed is None:
            try:
                parsed = json.loads(raw_body.decode("utf-8", errors="ignore"))
            except Exception as exc:
                return None, f"请求体不是合法 JSON: {exc}"

    if not isinstance(parsed, dict):
        return None, "请求体不是对象 JSON"
    return parsed, ""


_PATH_TMDB_RE = re.compile(r"\{tmdb[-_](\d+)\}", re.IGNORECASE)


def _extract_tmdb_id_from_path(path: str) -> str:
    m = _PATH_TMDB_RE.search(str(path or ""))
    return m.group(1) if m else ""


def _extract_tmdb_id(payload: dict, item: dict) -> str:
    for source in (
        item.get("ProviderIds") if isinstance(item, dict) else None,
        item.get("providerIds") if isinstance(item, dict) else None,
        payload.get("ProviderIds") if isinstance(payload, dict) else None,
        payload.get("provider_ids") if isinstance(payload, dict) else None,
    ):
        if isinstance(source, dict):
            for key in ("Tmdb", "tmdb", "TMDB", "tmdb_id"):
                val = str(source.get(key) or "").strip()
                if val:
                    return val
    for candidate in (
        item.get("tmdb_id") if isinstance(item, dict) else "",
        item.get("tmdbId") if isinstance(item, dict) else "",
        payload.get("tmdb_id") if isinstance(payload, dict) else "",
        payload.get("tmdbId") if isinstance(payload, dict) else "",
        payload.get("Provider_tmdb") if isinstance(payload, dict) else "",
    ):
        val = str(candidate or "").strip()
        if val:
            return val
    return ""


def parse_media_event(payload: dict, source_hint: str = "auto") -> Tuple[Optional[dict], str]:
    """Normalize Emby, Jellyfin, or Symedia/generic JSON webhook into a unified event dict.

    Returns ``(event_dict, ignore_or_error_reason)``. When event is ignored cleanly,
    ``event_dict`` is ``None``.
    """
    if not isinstance(payload, dict):
        return None, "请求体不是字典"

    source = str(source_hint or "auto").strip().lower()
    if source == "auto":
        if "NotificationType" in payload or "ItemType" in payload:
            source = "jellyfin"
        elif isinstance(payload.get("Item"), dict) or "Event" in payload:
            source = "emby"
        else:
            source = "symedia"

    event_name = str(
        payload.get("Event")
        or payload.get("NotificationType")
        or payload.get("event")
        or payload.get("type")
        or ""
    ).strip()
    event_lower = event_name.lower()

    if source in ("emby", "jellyfin") and event_lower and event_lower not in _DEFAULT_EMBY_NEW_EVENTS:
        return None, f"忽略非入库事件: {event_name}"
    if source == "symedia" and event_lower and event_lower not in _DEFAULT_EMBY_NEW_EVENTS:
        if "delete" in event_lower or "remove" in event_lower or "play" in event_lower:
            return None, f"忽略非入库事件: {event_name}"

    item = payload.get("Item") if isinstance(payload.get("Item"), dict) else {}

    raw_type = (
        item.get("Type")
        or payload.get("ItemType")
        or payload.get("media_type")
        or payload.get("mediaType")
        or (payload.get("type") if _normalize_media_type(payload.get("type")) else "")
        or ""
    )
    media_type = _normalize_media_type(raw_type)
    if not media_type:
        return None, f"不支持或无法识别的媒体类型: {raw_type or '-'}"

    raw_path = str(
        item.get("Path")
        or payload.get("path")
        or payload.get("file_path")
        or payload.get("dest_path")
        or payload.get("target_path")
        or ""
    ).strip()
    p115_path = str(payload.get("p115_path") or payload.get("115_path") or "").strip()
    p115_cid = str(payload.get("p115_cid") or payload.get("cid") or "").strip()

    if not raw_path and not p115_path and not p115_cid:
        return None, "事件缺少 path / p115_path / p115_cid"

    if media_type == "series":
        title = str(
            item.get("SeriesName")
            or payload.get("SeriesName")
            or payload.get("series_name")
            or payload.get("title")
            or payload.get("name")
            or item.get("Name")
            or ""
        ).strip()
    else:
        title = str(
            item.get("Name")
            or payload.get("Name")
            or payload.get("title")
            or payload.get("name")
            or ""
        ).strip()

    if not title:
        fallback_path = p115_path or raw_path
        title = posixpath.basename(_derive_share_dir_path(fallback_path, media_type)) or "未命名媒体"

    raw_year = item.get("ProductionYear") or payload.get("Year") or payload.get("year")
    try:
        year = int(raw_year) if raw_year not in (None, "", 0, "0") else None
    except Exception:
        year = None

    tmdb_id = _extract_tmdb_id(payload, item) or _extract_tmdb_id_from_path(p115_path or raw_path)

    episodes: List[str] = []
    if media_type == "series":
        raw_eps = payload.get("episodes")
        if isinstance(raw_eps, list):
            for ep in raw_eps:
                clean = str(ep or "").strip().upper()
                if clean and clean not in episodes:
                    episodes.append(clean)
        elif isinstance(raw_eps, str) and raw_eps.strip():
            for ep in re.split(r"[\s,;]+", raw_eps.strip()):
                clean = ep.upper()
                if clean and clean not in episodes:
                    episodes.append(clean)
        if not episodes:
            ep_code = _format_episode_code(
                item.get("ParentIndexNumber") or payload.get("SeasonNumber") or payload.get("season"),
                item.get("IndexNumber") or payload.get("EpisodeNumber") or payload.get("episode"),
            ) or _infer_episode_from_path(raw_path or p115_path)
            if ep_code:
                episodes.append(ep_code)

    item_id = str(item.get("Id") or payload.get("item_id") or payload.get("ItemId") or "").strip()
    series_id = str(item.get("SeriesId") or payload.get("series_id") or payload.get("SeriesId") or "").strip()
    premiere_date = str(item.get("PremiereDate") or payload.get("PremiereDate") or payload.get("premiere_date") or "").strip()

    return {
        "source": source,
        "event_name": event_name or "manual",
        "media_type": media_type,
        "title": title,
        "year": year,
        "tmdb_id": tmdb_id,
        "item_id": item_id,
        "series_id": series_id,
        "premiere_date": premiere_date,
        "local_path": raw_path,
        "p115_path": p115_path,
        "p115_cid": p115_cid,
        "episodes": episodes,
    }, ""


def _sort_episodes(episodes: List[str]) -> List[str]:
    def _key(code: str):
        m = re.match(r"^S(\d+)E(\d+)$", code, re.IGNORECASE)
        if m:
            return (0, int(m.group(1)), int(m.group(2)), code)
        m2 = re.match(r"^E(\d+)$", code, re.IGNORECASE)
        if m2:
            return (1, 0, int(m2.group(1)), code)
        return (2, 0, 0, code)

    deduped = []
    seen = set()
    for ep in episodes or []:
        clean = str(ep or "").strip().upper()
        if clean and clean not in seen:
            seen.add(clean)
            deduped.append(clean)
    return sorted(deduped, key=_key)


class AutoShareStore:
    """Thread-safe SQLite store for debounce queue, share dedup, rate limiting, and circuit breaker."""

    def __init__(self, db_path: str):
        self.db_path = db_path
        self._lock = threading.Lock()
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        parent = os.path.dirname(os.path.abspath(self.db_path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        conn = sqlite3.connect(self.db_path, timeout=15)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=10000")
        return conn

    def _init_schema(self) -> None:
        with self._lock:
            with self._connect() as conn:
                conn.executescript(
                    """
                    CREATE TABLE IF NOT EXISTS pending_events (
                        media_key     TEXT PRIMARY KEY,
                        media_type    TEXT NOT NULL,
                        title         TEXT NOT NULL,
                        year          INTEGER,
                        tmdb_id       TEXT,
                        target_path   TEXT NOT NULL,
                        target_cid    TEXT DEFAULT '',
                        episodes_json TEXT DEFAULT '[]',
                        source        TEXT DEFAULT '',
                        first_seen_at INTEGER NOT NULL,
                        ready_at      INTEGER NOT NULL
                    );

                    CREATE TABLE IF NOT EXISTS shares (
                        media_key    TEXT PRIMARY KEY,
                        media_type   TEXT NOT NULL,
                        title        TEXT NOT NULL,
                        year         INTEGER,
                        tmdb_id      TEXT,
                        p115_cid     TEXT NOT NULL,
                        p115_path    TEXT NOT NULL,
                        share_code   TEXT DEFAULT '',
                        share_url    TEXT NOT NULL,
                        receive_code TEXT DEFAULT '',
                        last_episode TEXT DEFAULT '',
                        created_at   INTEGER NOT NULL,
                        updated_at   INTEGER NOT NULL
                    );

                    CREATE TABLE IF NOT EXISTS pending_approvals (
                        media_key     TEXT PRIMARY KEY,
                        media_type    TEXT NOT NULL,
                        title         TEXT NOT NULL,
                        year          INTEGER,
                        tmdb_id       TEXT,
                        target_path   TEXT NOT NULL,
                        target_cid    TEXT DEFAULT '',
                        episodes_json TEXT DEFAULT '[]',
                        created_at    INTEGER NOT NULL,
                        updated_at    INTEGER NOT NULL
                    );

                    CREATE TABLE IF NOT EXISTS share_ops (
                        id         INTEGER PRIMARY KEY AUTOINCREMENT,
                        media_key  TEXT NOT NULL,
                        status     TEXT NOT NULL,
                        detail     TEXT DEFAULT '',
                        created_at INTEGER NOT NULL
                    );

                    CREATE INDEX IF NOT EXISTS idx_share_ops_created_at
                        ON share_ops(created_at DESC);

                    CREATE TABLE IF NOT EXISTS runtime_state (
                        key   TEXT PRIMARY KEY,
                        value TEXT NOT NULL
                    );
                    """
                )
                for alter_sql in (
                    "ALTER TABLE pending_events ADD COLUMN premiere_date TEXT DEFAULT ''",
                    "ALTER TABLE shares ADD COLUMN tg_chat_id TEXT DEFAULT ''",
                    "ALTER TABLE shares ADD COLUMN tg_message_id INTEGER DEFAULT 0",
                    "ALTER TABLE shares ADD COLUMN tg_message_is_photo INTEGER DEFAULT 0",
                    "ALTER TABLE shares ADD COLUMN tg_message_ts INTEGER DEFAULT 0",
                ):
                    try:
                        conn.execute(alter_sql)
                    except Exception:
                        pass

    def get_state(self, key: str, default: str = "") -> str:
        with self._lock:
            with self._connect() as conn:
                row = conn.execute("SELECT value FROM runtime_state WHERE key = ?", (key,)).fetchone()
                return str(row["value"]) if row else default

    def set_state(self, key: str, value: str) -> None:
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    "INSERT INTO runtime_state(key, value) VALUES(?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    (key, str(value)),
                )

    def upsert_pending_event(
        self,
        *,
        media_key: str,
        media_type: str,
        title: str,
        year: Optional[int],
        tmdb_id: str,
        target_path: str,
        target_cid: str,
        episodes: List[str],
        source: str,
        premiere_date: str = "",
        debounce_seconds: int,
        now_ts: Optional[int] = None,
    ) -> dict:
        now = int(now_ts if now_ts is not None else time.time())
        ready_at = now + max(0, int(debounce_seconds))
        with self._lock:
            with self._connect() as conn:
                existing = conn.execute(
                    "SELECT * FROM pending_events WHERE media_key = ?", (media_key,)
                ).fetchone()
                if existing:
                    try:
                        prev_eps = json.loads(existing["episodes_json"] or "[]")
                    except Exception:
                        prev_eps = []
                    merged_eps = _sort_episodes(list(prev_eps) + list(episodes or []))
                    first_seen = int(existing["first_seen_at"])
                    use_cid = target_cid or str(existing["target_cid"] or "")
                    use_path = target_path or str(existing["target_path"] or "")
                    conn.execute(
                        "UPDATE pending_events SET title=?, year=?, tmdb_id=?, target_path=?, "
                        "target_cid=?, episodes_json=?, source=?, premiere_date=?, ready_at=? WHERE media_key=?",
                        (
                            title or existing["title"],
                            year if year is not None else existing["year"],
                            tmdb_id or existing["tmdb_id"],
                            use_path,
                            use_cid,
                            json.dumps(merged_eps, ensure_ascii=False),
                            source or existing["source"],
                            max(str(premiere_date or ""), str(existing["premiere_date"] or "")) if "premiere_date" in existing.keys() else str(premiere_date or ""),
                            ready_at,
                            media_key,
                        ),
                    )
                else:
                    merged_eps = _sort_episodes(list(episodes or []))
                    first_seen = now
                    conn.execute(
                        "INSERT INTO pending_events("
                        "media_key, media_type, title, year, tmdb_id, target_path, target_cid, "
                        "episodes_json, source, premiere_date, first_seen_at, ready_at"
                        ") VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            media_key,
                            media_type,
                            title,
                            year,
                            tmdb_id,
                            target_path,
                            target_cid,
                            json.dumps(merged_eps, ensure_ascii=False),
                            source,
                            str(premiere_date or ""),
                            first_seen,
                            ready_at,
                        ),
                    )
        return {
            "media_key": media_key,
            "media_type": media_type,
            "title": title,
            "target_path": target_path,
            "episodes": merged_eps,
            "first_seen_at": first_seen,
            "ready_at": ready_at,
        }

    def list_due_pending_events(self, *, now_ts: Optional[int] = None, force_all: bool = False, limit: int = 20) -> List[dict]:
        now = int(now_ts if now_ts is not None else time.time())
        with self._lock:
            with self._connect() as conn:
                if force_all:
                    rows = conn.execute(
                        "SELECT * FROM pending_events ORDER BY ready_at ASC LIMIT ?", (limit,)
                    ).fetchall()
                else:
                    rows = conn.execute(
                        "SELECT * FROM pending_events WHERE ready_at <= ? ORDER BY ready_at ASC LIMIT ?",
                        (now, limit),
                    ).fetchall()
        result = []
        for row in rows:
            d = dict(row)
            try:
                d["episodes"] = _sort_episodes(json.loads(d.get("episodes_json") or "[]"))
            except Exception:
                d["episodes"] = []
            result.append(d)
        return result

    def delete_pending_event(self, media_key: str) -> None:
        with self._lock:
            with self._connect() as conn:
                conn.execute("DELETE FROM pending_events WHERE media_key = ?", (media_key,))

    def get_share(self, media_key: str) -> Optional[dict]:
        with self._lock:
            with self._connect() as conn:
                row = conn.execute("SELECT * FROM shares WHERE media_key = ?", (media_key,)).fetchone()
                return dict(row) if row else None

    def upsert_share(self, record: dict, now_ts: Optional[int] = None) -> None:
        now = int(now_ts if now_ts is not None else time.time())
        with self._lock:
            with self._connect() as conn:
                existing = conn.execute(
                    "SELECT created_at FROM shares WHERE media_key = ?", (record["media_key"],)
                ).fetchone()
                created_at = int(existing["created_at"]) if existing else now
                conn.execute(
                    "INSERT INTO shares("
                    "media_key, media_type, title, year, tmdb_id, p115_cid, p115_path, "
                    "share_code, share_url, receive_code, last_episode, created_at, updated_at"
                    ") VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?) "
                    "ON CONFLICT(media_key) DO UPDATE SET "
                    "title=excluded.title, year=excluded.year, tmdb_id=excluded.tmdb_id, "
                    "p115_cid=excluded.p115_cid, p115_path=excluded.p115_path, "
                    "share_code=excluded.share_code, share_url=excluded.share_url, "
                    "receive_code=excluded.receive_code, last_episode=excluded.last_episode, "
                    "updated_at=excluded.updated_at",
                    (
                        record["media_key"],
                        record["media_type"],
                        record["title"],
                        record.get("year"),
                        record.get("tmdb_id") or "",
                        str(record["p115_cid"]),
                        record["p115_path"],
                        record.get("share_code") or "",
                        record["share_url"],
                        record.get("receive_code") or "",
                        record.get("last_episode") or "",
                        created_at,
                        now,
                    ),
                )

    def delete_share(self, media_key: str) -> bool:
        with self._lock:
            with self._connect() as conn:
                cur = conn.execute("DELETE FROM shares WHERE media_key = ?", (media_key,))
                return cur.rowcount > 0

    def update_share_last_episode(self, media_key: str, last_episode: str, now_ts: Optional[int] = None) -> None:
        now = int(now_ts if now_ts is not None else time.time())
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    "UPDATE shares SET last_episode=?, updated_at=? WHERE media_key=?",
                    (last_episode, now, media_key),
                )

    def defer_pending_event(self, media_key: str, ready_at: int) -> None:
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    "UPDATE pending_events SET ready_at=? WHERE media_key=?",
                    (int(ready_at), media_key),
                )

    def update_share_tg_message(
        self,
        media_key: str,
        *,
        chat_id: str,
        message_id: int,
        is_photo: bool,
        message_ts: Optional[int] = None,
    ) -> None:
        if not message_id:
            return
        ts = int(message_ts if message_ts is not None else time.time())
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    "UPDATE shares SET tg_chat_id=?, tg_message_id=?, tg_message_is_photo=?, tg_message_ts=? "
                    "WHERE media_key=?",
                    (str(chat_id or ""), int(message_id), 1 if is_photo else 0, ts, media_key),
                )

    def upsert_pending_approval(self, event: dict, now_ts: Optional[int] = None) -> None:
        now = int(now_ts if now_ts is not None else time.time())
        with self._lock:
            with self._connect() as conn:
                existing = conn.execute(
                    "SELECT created_at, episodes_json FROM pending_approvals WHERE media_key = ?",
                    (event["media_key"],),
                ).fetchone()
                if existing:
                    try:
                        prev_eps = json.loads(existing["episodes_json"] or "[]")
                    except Exception:
                        prev_eps = []
                    merged_eps = _sort_episodes(list(prev_eps) + list(event.get("episodes") or []))
                    created_at = int(existing["created_at"])
                else:
                    merged_eps = _sort_episodes(list(event.get("episodes") or []))
                    created_at = now
                conn.execute(
                    "INSERT INTO pending_approvals("
                    "media_key, media_type, title, year, tmdb_id, target_path, target_cid, "
                    "episodes_json, created_at, updated_at"
                    ") VALUES(?,?,?,?,?,?,?,?,?,?) "
                    "ON CONFLICT(media_key) DO UPDATE SET "
                    "title=excluded.title, year=excluded.year, tmdb_id=excluded.tmdb_id, "
                    "target_path=excluded.target_path, target_cid=excluded.target_cid, "
                    "episodes_json=excluded.episodes_json, updated_at=excluded.updated_at",
                    (
                        event["media_key"],
                        event["media_type"],
                        event["title"],
                        event.get("year"),
                        event.get("tmdb_id") or "",
                        event["target_path"],
                        event.get("target_cid") or "",
                        json.dumps(merged_eps, ensure_ascii=False),
                        created_at,
                        now,
                    ),
                )

    def get_pending_approval(self, media_key: str) -> Optional[dict]:
        with self._lock:
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT * FROM pending_approvals WHERE media_key = ?", (media_key,)
                ).fetchone()
        if not row:
            return None
        d = dict(row)
        try:
            d["episodes"] = _sort_episodes(json.loads(d.get("episodes_json") or "[]"))
        except Exception:
            d["episodes"] = []
        return d

    def delete_pending_approval(self, media_key: str) -> None:
        with self._lock:
            with self._connect() as conn:
                conn.execute("DELETE FROM pending_approvals WHERE media_key = ?", (media_key,))

    def record_op(self, media_key: str, status: str, detail: str = "", now_ts: Optional[int] = None) -> None:
        now = int(now_ts if now_ts is not None else time.time())
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    "INSERT INTO share_ops(media_key, status, detail, created_at) VALUES(?,?,?,?)",
                    (media_key, status, str(detail or "")[:1000], now),
                )

    def check_rate_limit(
        self,
        *,
        min_interval_seconds: int,
        max_per_hour: int,
        max_per_day: int,
        now_ts: Optional[int] = None,
    ) -> Tuple[bool, str]:
        now = int(now_ts if now_ts is not None else time.time())
        counted_statuses = ("ok", "risk_control", "failed")
        placeholders = ",".join("?" for _ in counted_statuses)
        with self._lock:
            with self._connect() as conn:
                last_row = conn.execute(
                    f"SELECT created_at FROM share_ops WHERE status IN ({placeholders}) "
                    "ORDER BY created_at DESC LIMIT 1",
                    counted_statuses,
                ).fetchone()
                if last_row:
                    elapsed = now - int(last_row["created_at"])
                    if elapsed < int(min_interval_seconds):
                        return False, f"冷却中（距上次建链 {elapsed}s < {min_interval_seconds}s）"
                hour_count = conn.execute(
                    f"SELECT COUNT(*) AS cnt FROM share_ops WHERE status IN ({placeholders}) AND created_at >= ?",
                    (*counted_statuses, now - 3600),
                ).fetchone()["cnt"]
                if int(hour_count) >= int(max_per_hour):
                    return False, f"已达每小时上限（{hour_count}/{max_per_hour}）"
                day_count = conn.execute(
                    f"SELECT COUNT(*) AS cnt FROM share_ops WHERE status IN ({placeholders}) AND created_at >= ?",
                    (*counted_statuses, now - 86400),
                ).fetchone()["cnt"]
                if int(day_count) >= int(max_per_day):
                    return False, f"已达每日上限（{day_count}/{max_per_day}）"
        return True, ""

    def list_shares(self, limit: int = 50) -> List[dict]:
        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    "SELECT * FROM shares ORDER BY updated_at DESC LIMIT ?", (max(1, min(500, limit)),)
                ).fetchall()
                return [dict(r) for r in rows]

    def list_pending_approvals(self, limit: int = 50) -> List[dict]:
        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    "SELECT * FROM pending_approvals ORDER BY updated_at DESC LIMIT ?", (max(1, min(200, limit)),)
                ).fetchall()
        out = []
        for row in rows:
            d = dict(row)
            try:
                d["episodes"] = _sort_episodes(json.loads(d.get("episodes_json") or "[]"))
            except Exception:
                d["episodes"] = []
            out.append(d)
        return out

    def list_recent_ops(self, limit: int = 30) -> List[dict]:
        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    "SELECT * FROM share_ops ORDER BY created_at DESC LIMIT ?", (max(1, min(200, limit)),)
                ).fetchall()
                return [dict(r) for r in rows]

    def get_summary(self, now_ts: Optional[int] = None) -> dict:
        now = int(now_ts if now_ts is not None else time.time())
        paused_until_raw = self.get_state("paused_until", "0")
        try:
            paused_until = int(float(paused_until_raw or 0))
        except Exception:
            paused_until = 0
        with self._lock:
            with self._connect() as conn:
                pending_count = conn.execute("SELECT COUNT(*) AS cnt FROM pending_events").fetchone()["cnt"]
                approval_count = conn.execute("SELECT COUNT(*) AS cnt FROM pending_approvals").fetchone()["cnt"]
                shares_count = conn.execute("SELECT COUNT(*) AS cnt FROM shares").fetchone()["cnt"]
                hour_ops = conn.execute(
                    "SELECT COUNT(*) AS cnt FROM share_ops WHERE status IN ('ok','risk_control','failed') AND created_at >= ?",
                    (now - 3600,),
                ).fetchone()["cnt"]
                day_ops = conn.execute(
                    "SELECT COUNT(*) AS cnt FROM share_ops WHERE status IN ('ok','risk_control','failed') AND created_at >= ?",
                    (now - 86400,),
                ).fetchone()["cnt"]
        return {
            "paused": paused_until > now,
            "paused_until": paused_until if paused_until > now else 0,
            "pause_reason": self.get_state("pause_reason", "") if paused_until > now else "",
            "last_error": self.get_state("last_error", ""),
            "last_run_at": self.get_state("last_run_at", ""),
            "emby_poll_last_date": self.get_state("emby_poll_last_date", ""),
            "emby_poll_last_at": self.get_state("emby_poll_last_at", ""),
            "pending_count": int(pending_count),
            "pending_approval_count": int(approval_count),
            "shares_count": int(shares_count),
            "hour_ops": int(hour_ops),
            "day_ops": int(day_ops),
        }


def _get_115_client_for_config(config: dict):
    app_mod = _app()
    cookie = app_mod._get_115_cookie(config)
    if not cookie:
        return None, "未配置主 115 Cookie（请在系统设置中配置 115_cookie）"
    client_cls = getattr(app_mod, "Client115", None)
    if client_cls is None:
        return None, "Client115 不可用"
    cookie_hash = hashlib.sha256(cookie.encode("utf-8")).hexdigest()
    with _AUTO_SHARE_115_CLIENT_LOCK:
        cached = _AUTO_SHARE_115_CLIENT_CACHE
        if cached.get("client") is not None and cached.get("cookie_hash") == cookie_hash:
            return cached["client"], ""
        client = client_cls(cookie=cookie)
        cached["cookie_hash"] = cookie_hash
        cached["client"] = client
        return client, ""


def _extract_tg_message_id(data: Any) -> int:
    if isinstance(data, dict):
        result = data.get("result")
        if isinstance(result, dict):
            try:
                return int(result.get("message_id") or 0)
            except Exception:
                return 0
    return 0


def send_telegram_html_with_meta(
    config: dict,
    share_cfg: dict,
    chat_id: str,
    text_html: str,
    *,
    post_fn: Optional[Callable[..., Any]] = None,
) -> Tuple[bool, str, dict]:
    token = _resolve_effective_tg_bot_token(config, share_cfg)
    target_chat = str(chat_id or "").strip()
    if not token:
        return False, "未配置 Telegram Bot Token", {}
    if not target_chat:
        return False, "未配置目标 Telegram Chat ID", {}
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = {
        "chat_id": target_chat,
        "text": text_html,
        "parse_mode": "HTML",
        "disable_web_page_preview": False,
    }
    sender = post_fn or requests_post
    try:
        resp = sender(
            url,
            json=payload,
            timeout=15,
            config=config,
            proxy_scope="telegram",
        )
        status_code = getattr(resp, "status_code", 0)
        data = resp.json() if hasattr(resp, "json") else {}
        if status_code == 200 and isinstance(data, dict) and data.get("ok"):
            return True, "", {"chat_id": target_chat, "message_id": _extract_tg_message_id(data), "is_photo": False}
        desc = (data.get("description") if isinstance(data, dict) else "") or f"HTTP {status_code}"
        return False, f"Telegram 推送失败: {desc}", {}
    except Exception as exc:
        return False, f"Telegram 推送异常: {exc}", {}


def send_telegram_html(
    config: dict,
    share_cfg: dict,
    chat_id: str,
    text_html: str,
    *,
    post_fn: Optional[Callable[..., Any]] = None,
) -> Tuple[bool, str]:
    ok, err, _meta = send_telegram_html_with_meta(config, share_cfg, chat_id, text_html, post_fn=post_fn)
    return ok, err




def _human_size(num_bytes: Any) -> str:
    try:
        size = float(num_bytes or 0)
    except Exception:
        return ""
    if size <= 0:
        return ""
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if size < 1024 or unit == "TiB":
            return f"{size:.2f} {unit}" if unit not in ("B", "KiB") else f"{size:.0f} {unit}"
        size /= 1024.0
    return ""


def _infer_category_from_path(target_path: str) -> str:
    """Extract sub-library category like 国产剧 / 港台电影 / 日漫 from path like /电视剧/国产剧/剧名."""
    parts = [p for p in str(target_path or "").replace("\\", "/").split("/") if p]
    if len(parts) >= 3:
        return parts[1]
    return ""


def _build_specs_line(item: dict) -> str:
    if not isinstance(item, dict):
        return ""
    sources = item.get("MediaSources")
    src0 = sources[0] if isinstance(sources, list) and sources and isinstance(sources[0], dict) else {}
    streams = src0.get("MediaStreams") if isinstance(src0.get("MediaStreams"), list) else []
    video_bits: List[str] = []
    audio_bits: List[str] = []
    for st in streams:
        if not isinstance(st, dict):
            continue
        stype = str(st.get("Type") or "").lower()
        if stype == "video" and not video_bits:
            w = int(st.get("Width") or 0)
            if w >= 3200:
                video_bits.append("4K")
            elif w >= 1700:
                video_bits.append("1080P")
            elif w >= 1100:
                video_bits.append("720P")
            vrange = str(st.get("VideoRangeType") or st.get("VideoRange") or "").strip()
            if vrange and vrange.upper() not in ("SDR", "UNKNOWN"):
                video_bits.append(vrange.upper().replace("DOVIWITHHDR10", "DV HDR10").replace("DOVI", "DV"))
            codec = str(st.get("Codec") or "").strip().upper()
            if codec in ("HEVC", "H265"):
                video_bits.append("HEVC")
            elif codec in ("H264", "AVC"):
                video_bits.append("H.264")
            elif codec:
                video_bits.append(codec)
        elif stype == "audio" and not audio_bits:
            acodec = str(st.get("Codec") or "").strip().upper()
            ch = st.get("Channels")
            if acodec:
                ch_label = {2: "2.0", 6: "5.1", 8: "7.1"}.get(int(ch) if ch else 0, "")
                audio_bits.append(f"{acodec} {ch_label}".strip())
    return " ".join(video_bits + audio_bits).strip()


def _extract_rich_metadata(raw_item: dict, target_path: str, media_type: str) -> dict:
    meta: dict = {}
    if not isinstance(raw_item, dict):
        return meta
    category = _infer_category_from_path(target_path)
    if category:
        meta["category"] = category
    if media_type == "series":
        raw_status = str(raw_item.get("Status") or "").strip().lower()
        if raw_status == "ended":
            meta["series_status"] = "已完结"
        elif raw_status in ("continuing", "returning", "returning series", "airing"):
            meta["series_status"] = "更新中"
    genres = [str(g).strip() for g in (raw_item.get("Genres") or []) if str(g).strip()]
    if genres:
        meta["genres"] = genres[:4]
    people = raw_item.get("People") or []
    actors: List[str] = []
    for person in people:
        if not isinstance(person, dict):
            continue
        if str(person.get("Type") or "").lower() in ("actor", ""):
            name = str(person.get("Name") or "").strip()
            if name and name not in actors:
                actors.append(name)
        if len(actors) >= 5:
            break
    if actors:
        meta["cast"] = actors
    overview = str(raw_item.get("Overview") or "").strip()
    if overview:
        meta["overview"] = overview
    specs = _build_specs_line(raw_item)
    if specs:
        meta["specs"] = specs
    try:
        srcs = raw_item.get("MediaSources") or []
        streams = (srcs[0].get("MediaStreams") or []) if srcs and isinstance(srcs[0], dict) else []
        for st in streams:
            if isinstance(st, dict) and str(st.get("Type") or "").lower() == "video":
                h = int(st.get("Height") or 0)
                if h > 0:
                    meta["video_height"] = h
                break
    except Exception:
        pass
    sources = raw_item.get("MediaSources")
    if isinstance(sources, list) and sources and isinstance(sources[0], dict):
        size_str = _human_size(sources[0].get("Size"))
        if size_str:
            meta["size_text"] = size_str
            meta["file_count"] = 1
    poster_item_id = ""
    if media_type == "series" and str(raw_item.get("SeriesId") or "").strip():
        poster_item_id = str(raw_item.get("SeriesId") or "").strip()
    else:
        poster_item_id = str(raw_item.get("Id") or "").strip()
    if poster_item_id:
        meta["poster_item_id"] = poster_item_id
    return meta




def _format_episode_ranges(ep_pairs: List[Tuple[int, int]]) -> str:
    if not ep_pairs:
        return ""
    by_season: Dict[int, List[int]] = {}
    for s_num, e_num in sorted(set(ep_pairs)):
        by_season.setdefault(s_num, []).append(e_num)
    parts: List[str] = []
    total = 0
    for s_num in sorted(by_season.keys()):
        nums = sorted(by_season[s_num])
        total += len(nums)
        # Compress consecutive runs: 1,2,3,5 -> S01E01-S01E03、S01E05
        runs: List[str] = []
        start = prev = nums[0]
        for n in nums[1:]:
            if n == prev + 1:
                prev = n
            else:
                runs.append(
                    f"S{s_num:02d}E{start:02d}-S{s_num:02d}E{prev:02d}" if prev > start else f"S{s_num:02d}E{start:02d}"
                )
                start = prev = n
        runs.append(
            f"S{s_num:02d}E{start:02d}-S{s_num:02d}E{prev:02d}" if prev > start else f"S{s_num:02d}E{start:02d}"
        )
        parts.extend(runs)
    range_str = "、".join(parts[:6])
    if len(parts) > 6:
        range_str += " 等"
    if total > 1:
        return f"{range_str}（共 {total} 集）"
    return range_str


def _fetch_series_episode_summary(
    config: dict,
    series_item_id: str,
    *,
    target_path: str = "",
    get_fn: Optional[Callable[..., Any]] = None,
) -> dict:
    clean_id = str(series_item_id or "").strip()
    if not clean_id:
        return {}
    base_url, api_key = _resolve_emby_connection(config)
    if not base_url or not api_key:
        return {}
    fetcher = get_fn or requests_get
    try:
        resp = fetcher(
            f"{base_url}/emby/Items",
            params={
                "ParentId": clean_id,
                "IncludeItemTypes": "Episode",
                "Recursive": "true",
                "Fields": "Path,MediaSources,MediaStreams",
                "Limit": "500",
                "api_key": api_key,
            },
            timeout=12,
            config=config,
            proxy_scope="service",
        )
        if getattr(resp, "status_code", 0) != 200:
            return {}
        items = (resp.json() or {}).get("Items") or []
    except Exception:
        return {}

    pairs: List[Tuple[int, int]] = []
    special_pairs: List[Tuple[int, int]] = []
    total_size = 0
    file_count = 0
    latest_spec = ""
    latest_ep_key = (-1, -1)
    share_cfg = normalize_auto_share_115_config((config or {}).get("auto_share_115"))
    want_target = _normalize_posix_path(target_path) if target_path else ""
    path_map_raw = share_cfg.get("path_map") or ""
    for ep in items:
        if not isinstance(ep, dict):
            continue
        ep_path = str(ep.get("Path") or "").strip()
        if ep_path and (want_target or path_map_raw):
            mapped_ep_dir, ep_map_err = map_local_path_to_115(
                ep_path, "series", path_map_raw, is_already_115_path=False
            )
            if ep_map_err:
                continue
            if want_target and _normalize_posix_path(mapped_ep_dir) != want_target:
                continue
        file_count += 1
        sources = ep.get("MediaSources")
        if isinstance(sources, list) and sources and isinstance(sources[0], dict):
            try:
                total_size += int(sources[0].get("Size") or 0)
            except Exception:
                pass
        try:
            s_num = int(ep.get("ParentIndexNumber") if ep.get("ParentIndexNumber") is not None else 1)
        except Exception:
            s_num = 1
        try:
            e_num = int(ep.get("IndexNumber") or 0)
        except Exception:
            e_num = 0
        if e_num > 0:
            if s_num == 0:
                special_pairs.append((0, e_num))
            else:
                pairs.append((s_num, e_num))
        ep_key = (s_num, e_num)
        spec = _build_specs_line(ep)
        if spec and ep_key >= latest_ep_key:
            latest_ep_key = ep_key
            latest_spec = spec

    use_pairs = pairs if pairs else special_pairs
    summary_text = _format_episode_ranges(use_pairs)
    last_ep = ""
    if use_pairs:
        s_last, e_last = sorted(set(use_pairs))[-1]
        last_ep = f"S{s_last:02d}E{e_last:02d}"
    result: dict = {}
    if summary_text:
        result["episode_summary"] = summary_text
    if last_ep:
        result["last_episode"] = last_ep
    if file_count > 0:
        result["file_count"] = file_count
    size_str = _human_size(total_size)
    if size_str:
        result["size_text"] = size_str
    if latest_spec:
        result["specs"] = latest_spec
    return result


def _enrich_event_metadata_from_emby(
    config: dict,
    event: dict,
    *,
    get_fn: Optional[Callable[..., Any]] = None,
) -> dict:
    enriched = dict(event or {})
    meta = dict(enriched.get("meta") or {}) if isinstance(enriched.get("meta"), dict) else {}
    target_path = str(enriched.get("target_path") or "").strip()
    if target_path and not meta.get("category"):
        cat = _infer_category_from_path(target_path)
        if cat:
            meta["category"] = cat

    base_url, api_key = _resolve_emby_connection(config)
    if not base_url or not api_key:
        enriched["meta"] = meta
        return enriched

    fetcher = get_fn or requests_get
    media_type = str(enriched.get("media_type") or "series")
    lookup_id = str(
        (enriched.get("series_id") if media_type == "series" and enriched.get("series_id") else "")
        or enriched.get("item_id")
        or ""
    ).strip()
    raw_item = None
    try:
        if lookup_id:
            resp = fetcher(
                f"{base_url}/emby/Items",
                params={
                    "Ids": lookup_id,
                    "Fields": "Path,ProviderIds,ProductionYear,Overview,Genres,People,MediaSources,MediaStreams,Status",
                    "api_key": api_key,
                },
                timeout=10,
                config=config,
                proxy_scope="service",
            )
            if getattr(resp, "status_code", 0) == 200:
                items = (resp.json() or {}).get("Items") or []
                if items and isinstance(items[0], dict):
                    raw_item = items[0]
        if raw_item is None and enriched.get("title"):
            resp = fetcher(
                f"{base_url}/emby/Items",
                params={
                    "SearchTerm": str(enriched.get("title")),
                    "IncludeItemTypes": "Movie" if media_type == "movie" else "Series",
                    "Recursive": "true",
                    "Fields": "Path,ProviderIds,ProductionYear,Overview,Genres,People,MediaSources,MediaStreams,Status",
                    "Limit": "5",
                    "api_key": api_key,
                },
                timeout=10,
                config=config,
                proxy_scope="service",
            )
            if getattr(resp, "status_code", 0) == 200:
                tmdb_want = str(enriched.get("tmdb_id") or "").strip()
                candidates = (resp.json() or {}).get("Items") or []
                share_cfg_enrich = normalize_auto_share_115_config((config or {}).get("auto_share_115"))
                pm_enrich = share_cfg_enrich.get("path_map") or ""
                norm_target_enrich = _normalize_posix_path(target_path) if target_path else ""
                whitelisted_cands = []
                for cand in candidates:
                    if not isinstance(cand, dict):
                        continue
                    c_path = str(cand.get("Path") or "").strip()
                    mapped_c, c_err = map_local_path_to_115(c_path, media_type, pm_enrich, is_already_115_path=False) if pm_enrich and c_path else ("", "")
                    if not c_err:
                        if norm_target_enrich and mapped_c and _normalize_posix_path(mapped_c) == norm_target_enrich:
                            whitelisted_cands.insert(0, cand)
                        else:
                            whitelisted_cands.append(cand)
                pool = whitelisted_cands or [c for c in candidates if isinstance(c, dict)]
                for cand in pool:
                    if tmdb_want and _extract_tmdb_id({}, cand) == tmdb_want:
                        raw_item = cand
                        break
                if raw_item is None and pool:
                    raw_item = pool[0]
    except Exception:
        raw_item = None

    if raw_item is not None:
        extracted = _extract_rich_metadata(raw_item, target_path or str(raw_item.get("Path") or ""), media_type)
        for k, v in extracted.items():
            if v and not meta.get(k):
                meta[k] = v
        if not enriched.get("year") and raw_item.get("ProductionYear"):
            try:
                enriched["year"] = int(raw_item.get("ProductionYear"))
            except Exception:
                pass
        if not enriched.get("tmdb_id"):
            found_tmdb = _extract_tmdb_id({}, raw_item)
            if found_tmdb:
                enriched["tmdb_id"] = found_tmdb

    if media_type == "series":
        series_lookup = str(meta.get("poster_item_id") or enriched.get("series_id") or lookup_id or "").strip()
        if series_lookup and (not enriched.get("episodes") or not meta.get("specs") or not meta.get("size_text")):
            ep_info = _fetch_series_episode_summary(config, series_lookup, target_path=target_path, get_fn=fetcher)
            if ep_info:
                if ep_info.get("episode_summary") and not meta.get("episode_summary"):
                    meta["episode_summary"] = ep_info["episode_summary"]
                if ep_info.get("last_episode") and not meta.get("last_episode"):
                    meta["last_episode"] = ep_info["last_episode"]
                if ep_info.get("specs") and not meta.get("specs"):
                    meta["specs"] = ep_info["specs"]
                if ep_info.get("size_text") and not meta.get("size_text"):
                    meta["size_text"] = ep_info["size_text"]
                    meta["file_count"] = ep_info.get("file_count") or 1

    enriched["meta"] = meta
    return enriched


def _fetch_emby_poster_bytes(
    config: dict,
    poster_item_id: str,
    *,
    get_fn: Optional[Callable[..., Any]] = None,
) -> Optional[Tuple[bytes, str]]:
    clean_id = str(poster_item_id or "").strip()
    if not clean_id:
        return None
    base_url, api_key = _resolve_emby_connection(config)
    if not base_url or not api_key:
        return None
    fetcher = get_fn or requests_get
    try:
        resp = fetcher(
            f"{base_url}/emby/Items/{clean_id}/Images/Primary",
            params={"maxWidth": "1000", "quality": "85", "api_key": api_key},
            timeout=12,
            config=config,
            proxy_scope="service",
        )
        if getattr(resp, "status_code", 0) != 200:
            return None
        content = getattr(resp, "content", b"") or b""
        if not content or len(content) > 10 * 1024 * 1024:
            return None
        ctype = str((getattr(resp, "headers", None) or {}).get("Content-Type") or "image/jpeg").split(";")[0].strip()
        if not ctype.startswith("image/"):
            ctype = "image/jpeg"
        return content, ctype
    except Exception:
        return None


def _strip_html_len(text_html: str) -> int:
    return len(re.sub(r"<[^>]+>", "", str(text_html or "")))


def send_telegram_card_with_meta(
    config: dict,
    share_cfg: dict,
    chat_id: str,
    text_html: str,
    *,
    poster_item_id: str = "",
    get_fn: Optional[Callable[..., Any]] = None,
    post_fn: Optional[Callable[..., Any]] = None,
) -> Tuple[bool, str, dict]:
    token = _resolve_effective_tg_bot_token(config, share_cfg)
    target_chat = str(chat_id or "").strip()
    if not token:
        return False, "未配置 Telegram Bot Token", {}
    if not target_chat:
        return False, "未配置目标 Telegram Chat ID", {}

    use_poster = bool((share_cfg or {}).get("include_poster", True)) and bool(poster_item_id)
    if use_poster:
        poster = _fetch_emby_poster_bytes(config, poster_item_id, get_fn=get_fn)
        if poster is not None and _strip_html_len(text_html) <= 1020:
            img_bytes, ctype = poster
            ext = "png" if "png" in ctype else ("webp" if "webp" in ctype else "jpg")
            url = f"https://api.telegram.org/bot{token}/sendPhoto"
            sender = post_fn or requests_post
            try:
                resp = sender(
                    url,
                    data={
                        "chat_id": target_chat,
                        "caption": text_html,
                        "parse_mode": "HTML",
                    },
                    files={"photo": (f"poster.{ext}", img_bytes, ctype)},
                    timeout=20,
                    config=config,
                    proxy_scope="telegram",
                )
                status_code = getattr(resp, "status_code", 0)
                data = resp.json() if hasattr(resp, "json") else {}
                if status_code == 200 and isinstance(data, dict) and data.get("ok"):
                    return True, "", {"chat_id": target_chat, "message_id": _extract_tg_message_id(data), "is_photo": True}
            except Exception:
                # Fallback to text sendMessage below so share link is never lost.
                pass

    return send_telegram_html_with_meta(config, share_cfg, target_chat, text_html, post_fn=post_fn)


def send_telegram_card(
    config: dict,
    share_cfg: dict,
    chat_id: str,
    text_html: str,
    *,
    poster_item_id: str = "",
    get_fn: Optional[Callable[..., Any]] = None,
    post_fn: Optional[Callable[..., Any]] = None,
) -> Tuple[bool, str]:
    ok, err, _meta = send_telegram_card_with_meta(
        config, share_cfg, chat_id, text_html, poster_item_id=poster_item_id, get_fn=get_fn, post_fn=post_fn
    )
    return ok, err


def edit_telegram_card(
    config: dict,
    share_cfg: dict,
    chat_id: str,
    message_id: int,
    text_html: str,
    *,
    is_photo: bool = False,
    post_fn: Optional[Callable[..., Any]] = None,
) -> Tuple[bool, str]:
    token = _resolve_effective_tg_bot_token(config, share_cfg)
    target_chat = str(chat_id or "").strip()
    if not token:
        return False, "未配置 Telegram Bot Token"
    if not target_chat or not message_id:
        return False, "缺少可编辑的 Telegram 消息标识"
    if is_photo and _strip_html_len(text_html) > 1020:
        return False, "图片说明超长，无法原地编辑"
    method = "editMessageCaption" if is_photo else "editMessageText"
    url = f"https://api.telegram.org/bot{token}/{method}"
    payload: Dict[str, Any] = {
        "chat_id": target_chat,
        "message_id": int(message_id),
        "parse_mode": "HTML",
    }
    if is_photo:
        payload["caption"] = text_html
    else:
        payload["text"] = text_html
        payload["disable_web_page_preview"] = False
    sender = post_fn or requests_post
    try:
        resp = sender(url, json=payload, timeout=15, config=config, proxy_scope="telegram")
        status_code = getattr(resp, "status_code", 0)
        data = resp.json() if hasattr(resp, "json") else {}
        if status_code == 200 and isinstance(data, dict) and data.get("ok"):
            return True, ""
        desc = (data.get("description") if isinstance(data, dict) else "") or f"HTTP {status_code}"
        if "message is not modified" in desc.lower():
            return True, ""
        return False, f"Telegram 编辑失败: {desc}"
    except Exception as exc:
        return False, f"Telegram 编辑异常: {exc}"




def delete_telegram_message(
    config: dict,
    share_cfg: dict,
    chat_id: str,
    message_id: int,
    *,
    post_fn: Optional[Callable[..., Any]] = None,
) -> Tuple[bool, str]:
    """Best-effort delete an old channel message (Telegram bots can delete within 48h)."""
    token = _resolve_effective_tg_bot_token(config, share_cfg)
    target_chat = str(chat_id or "").strip()
    if not token:
        return False, "未配置 Telegram Bot Token"
    if not target_chat or not message_id:
        return False, "缺少可删除的 Telegram 消息标识"
    url = f"https://api.telegram.org/bot{token}/deleteMessage"
    sender = post_fn or requests_post
    try:
        resp = sender(
            url,
            json={"chat_id": target_chat, "message_id": int(message_id)},
            timeout=15,
            config=config,
            proxy_scope="telegram",
        )
        status_code = getattr(resp, "status_code", 0)
        data = resp.json() if hasattr(resp, "json") else {}
        if status_code == 200 and isinstance(data, dict) and data.get("ok"):
            return True, ""
        desc = (data.get("description") if isinstance(data, dict) else "") or f"HTTP {status_code}"
        if "message to delete not found" in desc.lower():
            return True, ""
        return False, f"Telegram 删除旧消息失败: {desc}"
    except Exception as exc:
        return False, f"Telegram 删除旧消息异常: {exc}"


def _split_keywords(raw: str) -> List[str]:
    return [tok.strip().lower() for tok in re.split(r"[\r\n,;]+", str(raw or "")) if tok.strip()]


def _check_auto_share_filters(share_cfg: dict, event: dict, *, now_ts: Optional[int] = None) -> Tuple[bool, str]:
    haystack = f"{event.get('title') or ''} {event.get('target_path') or ''}".lower()
    exclude_kws = _split_keywords(share_cfg.get("filter_exclude_keywords") or "")
    for kw in exclude_kws:
        if kw in haystack:
            return False, f"命中排除关键词: {kw}"
    include_kws = _split_keywords(share_cfg.get("filter_include_keywords") or "")
    if include_kws and not any(kw in haystack for kw in include_kws):
        return False, "未命中包含关键词白名单"
    min_h = int(share_cfg.get("filter_min_height") or 0)
    if min_h > 0:
        meta = event.get("meta") if isinstance(event.get("meta"), dict) else {}
        actual_h = int(meta.get("video_height") or 0)
        if actual_h <= 0:
            specs = str(meta.get("specs") or "").upper()
            if "4K" in specs or "2160" in specs:
                actual_h = 2160
            elif "1080" in specs:
                actual_h = 1080
            elif "720" in specs:
                actual_h = 720
        if 0 < actual_h < min_h:
            return False, f"分辨率 {actual_h}p 低于最小要求 {min_h}p"
    max_age_days = int(share_cfg.get("filter_max_air_age_days") or 0)
    if max_age_days > 0:
        import datetime as _dt
        now = float(now_ts if now_ts is not None else time.time())
        premiere_raw = str(event.get("premiere_date") or "").strip()
        if not premiere_raw and isinstance(event.get("meta"), dict):
            premiere_raw = str(event["meta"].get("premiere_date") or "").strip()
        if premiere_raw:
            prem_ts = _parse_emby_iso_ts(premiere_raw)
            if prem_ts > 0:
                age_days = (now - prem_ts) / 86400.0
                if age_days > max_age_days:
                    return False, f"首播/上映日期 {premiere_raw[:10]} 已超过 {max_age_days} 天（老集/老片跳过）"
        else:
            # Missing PremiereDate: fall back to ProductionYear or folder year (e.g., (2023))
            yr = event.get("year")
            if not yr:
                m_yr = re.search(r"\((\d{4})\)", str(event.get("target_path") or ""))
                if m_yr:
                    yr = int(m_yr.group(1))
            try:
                yr_int = int(yr) if yr else 0
            except Exception:
                yr_int = 0
            now_year = _dt.datetime.fromtimestamp(now, tz=_dt.timezone.utc).year
            if yr_int > 0 and yr_int < now_year and max_age_days < (now_year - yr_int) * 365:
                return False, f"无首播日期且年份 {yr_int} 早于当前 {now_year}（老集/老片跳过）"
    return True, ""


def _render_custom_template(
    template: str,
    event: dict,
    share_url: str,
    receive_code: str,
    *,
    is_update: bool,
    include_overview: bool,
    footer_text: str = "",
) -> str:
    media_type = str(event.get("media_type") or "series")
    meta = event.get("meta") if isinstance(event.get("meta"), dict) else {}
    year = event.get("year")
    episodes = event.get("episodes") or []
    is_upgrade = str(event.get("source") or "").strip() == "strm_upgrade"
    if episodes:
        ep_text = "、".join(episodes[:12])
        if len(episodes) > 12:
            ep_text += f" 等 {len(episodes)} 集"
        if is_upgrade:
            ep_display = f"洗版：{ep_text}"
        else:
            ep_display = ("更新至 " if is_update else "") + ep_text
    elif meta.get("episode_summary"):
        ep_display = ("更新至：" if is_update else "已收录：") + str(meta["episode_summary"])
    else:
        ep_display = ""
    tmdb_id = str(event.get("tmdb_id") or "").strip()
    tmdb_url = f"https://www.themoviedb.org/{'movie' if media_type == 'movie' else 'tv'}/{tmdb_id}" if tmdb_id else ""
    overview_raw = re.sub(r"\s+", " ", str(meta.get("overview") or "")).strip() if include_overview else ""
    if len(overview_raw) > 260:
        overview_raw = overview_raw[:259].rstrip() + "…"

    values = {
        "type_tag": "电影" if media_type == "movie" else "剧集",
        "series_status": html.escape(str(meta.get("series_status") or "")) if media_type == "series" else "",
        "title": html.escape(str(event.get("title") or "未命名媒体")),
        "year": html.escape(str(year)) if year else "",
        "year_str": f" ({year})" if year else "",
        "episodes": html.escape(ep_display),
        "specs": html.escape(str(meta.get("specs") or "")),
        "file_count": str(meta.get("file_count") or ""),
        "size_text": html.escape(str(meta.get("size_text") or "")),
        "category": html.escape(str(meta.get("category") or "")),
        "genres": html.escape(", ".join(str(g) for g in (meta.get("genres") or []))),
        "tmdb_id": html.escape(tmdb_id),
        "tmdb_url": html.escape(tmdb_url, quote=True),
        "cast": html.escape(", ".join(str(a) for a in (meta.get("cast") or []))),
        "overview": html.escape(overview_raw),
        "share_url": html.escape(share_url, quote=True),
        "receive_code": html.escape(receive_code),
        "footer": html.escape(footer_text) if footer_text else "",
    }

    class _SafeMap(dict):
        def __missing__(self, key):
            return ""

    rendered = str(template).format_map(_SafeMap(values))
    # Collapse 3+ consecutive newlines cleanly
    rendered = re.sub(r"\n{3,}", "\n\n", rendered).strip()
    if footer_text and "{footer}" not in template:
        rendered = f"{rendered}\n\n{html.escape(footer_text)}"
    return rendered


def _format_share_message(event: dict, share_url: str, receive_code: str, *, is_update: bool = False, include_overview: bool = True, custom_template: str = "", footer_text: str = "") -> str:
    if str(custom_template or "").strip():
        return _render_custom_template(custom_template, event, share_url, receive_code, is_update=is_update, include_overview=include_overview, footer_text=footer_text)
    title = html.escape(str(event.get("title") or "未命名媒体"))
    year = event.get("year")
    year_str = f" ({year})" if year else ""
    media_type = str(event.get("media_type") or "series")
    type_tag = "电影" if media_type == "movie" else "剧集"
    meta = event.get("meta") if isinstance(event.get("meta"), dict) else {}

    series_status = str(meta.get("series_status") or "").strip() if media_type == "series" else ""
    status_suffix = f" · {html.escape(series_status)}" if series_status else ""
    head_lines: List[str] = [f"<b>[{type_tag}]: {title}{year_str}{status_suffix}</b>"]
    episodes = event.get("episodes") or []
    is_upgrade = str(event.get("source") or "").strip() == "strm_upgrade"
    if episodes:
        ep_text = "、".join(episodes[:12])
        if len(episodes) > 12:
            ep_text += f" 等 {len(episodes)} 集"
        if is_upgrade:
            head_lines.append(f"洗版：{html.escape(ep_text)}")
            if meta.get("episode_summary"):
                head_lines.append(f"已收录：{html.escape(str(meta['episode_summary']))}")
        else:
            prefix = "更新至 " if is_update else ""
            head_lines.append(f"{prefix}{html.escape(ep_text)}")
    elif meta.get("episode_summary"):
        prefix = "已收录：" if not is_update else "更新至："
        head_lines.append(f"{prefix}{html.escape(str(meta['episode_summary']))}")

    quote_lines: List[str] = []
    if meta.get("specs"):
        quote_lines.append(html.escape(str(meta["specs"])))
    if meta.get("size_text"):
        fcount = int(meta.get("file_count") or 1)
        quote_lines.append(f"文件：{fcount} 个  |  大小：{html.escape(str(meta["size_text"]))}")
    if quote_lines:
        head_lines.append("<blockquote>" + "\n".join(quote_lines) + "</blockquote>")

    info_lines: List[str] = []
    if meta.get("category"):
        info_lines.append(f"📂 分类：{html.escape(str(meta["category"]))}")
    genres = meta.get("genres") or []
    if genres:
        info_lines.append(f"🎭 类型：{html.escape(", ".join(str(g) for g in genres))}")
    tmdb_id = str(event.get("tmdb_id") or "").strip()
    if tmdb_id:
        tmdb_kind = "movie" if media_type == "movie" else "tv"
        tmdb_url = f"https://www.themoviedb.org/{tmdb_kind}/{tmdb_id}"
        info_lines.append(f"🍿 TMDB ID：<a href=\"{html.escape(tmdb_url, quote=True)}\">{html.escape(tmdb_id)}</a>")
    cast = meta.get("cast") or []
    if cast:
        info_lines.append(f"👥 主演：{html.escape(", ".join(str(a) for a in cast))}")

    footer_lines: List[str] = [
        f"🔗 链接：<a href=\"{html.escape(share_url, quote=True)}\">{html.escape(share_url)}</a>"
    ]
    if receive_code:
        footer_lines.append(f"🔑 提取码：<code>{html.escape(receive_code)}</code>")

    overview_line = ""
    if include_overview and meta.get("overview"):
        raw_ov = re.sub(r"\s+", " ", str(meta["overview"])).strip()
        base_text = "\n".join(head_lines + ([""] + info_lines if info_lines else []) + [""] + footer_lines)
        budget = max(0, 960 - _strip_html_len(base_text))
        if budget >= 24:
            if len(raw_ov) > budget:
                raw_ov = raw_ov[: max(10, budget - 1)].rstrip() + "…"
            overview_line = f"📝 简介：{html.escape(raw_ov)}"

    parts: List[str] = list(head_lines)
    if info_lines:
        parts.append("")
        parts.extend(info_lines)
    if overview_line:
        parts.append("")
        parts.append(overview_line)
    parts.append("")
    parts.extend(footer_lines)
    if str(footer_text or "").strip():
        parts.append("")
        parts.append(html.escape(str(footer_text).strip()))
    return "\n".join(parts)


def _format_approval_message(event: dict) -> str:
    title = html.escape(str(event.get("title") or "未命名媒体"))
    year = event.get("year")
    year_str = f" ({year})" if year else ""
    media_label = "电影" if event.get("media_type") == "movie" else "剧集"
    lines = [
        f"⏸ <b>待确认 115 分享（{media_label}）</b>",
        f"<b>{title}{year_str}</b>",
    ]
    episodes = event.get("episodes") or []
    if episodes:
        lines.append(f"集数：<code>{html.escape('、'.join(episodes[:12]))}</code>")
    lines.append(f"115 路径：<code>{html.escape(str(event.get('target_path') or event.get('target_cid') or '-'))}</code>")
    lines.append(f"Key：<code>{html.escape(str(event.get('media_key') or ''))}</code>")
    lines.append("请调用管理接口 approve / skip 确认后再创建分享。")
    return "\n".join(lines)


def get_store_from_config(config: dict) -> AutoShareStore:
    share_cfg = normalize_auto_share_115_config((config or {}).get("auto_share_115"))
    return AutoShareStore(resolve_auto_share_db_path(share_cfg))


def enqueue_webhook_event(
    config: dict,
    payload: dict,
    *,
    source_hint: str = "auto",
    store: Optional[AutoShareStore] = None,
    now_ts: Optional[int] = None,
) -> dict:
    share_cfg = normalize_auto_share_115_config((config or {}).get("auto_share_115"))
    event, err = parse_media_event(payload, source_hint=source_hint)
    if event is None:
        return {"success": True, "status": "ignored", "message": err}

    if event.get("p115_path"):
        target_path, map_err = map_local_path_to_115(
            event["p115_path"],
            event["media_type"],
            share_cfg["path_map"],
            is_already_115_path=True,
        )
    elif event.get("p115_cid"):
        target_path, map_err = "", ""
    else:
        target_path, map_err = map_local_path_to_115(
            event["local_path"],
            event["media_type"],
            share_cfg["path_map"],
            is_already_115_path=False,
        )
    if map_err:
        return {"success": True, "status": "ignored", "message": map_err}

    media_key = _build_media_key(
        event["media_type"],
        event.get("tmdb_id") or "",
        target_path or event.get("p115_cid") or "",
    )
    active_store = store or get_store_from_config(config)
    queued = active_store.upsert_pending_event(
        media_key=media_key,
        media_type=event["media_type"],
        title=event["title"],
        year=event.get("year"),
        tmdb_id=event.get("tmdb_id") or "",
        target_path=target_path,
        target_cid=event.get("p115_cid") or "",
        episodes=event.get("episodes") or [],
        source=event.get("source") or "",
        premiere_date=event.get("premiere_date") or "",
        debounce_seconds=(
            share_cfg["series_debounce_seconds"]
            if event["media_type"] == "series"
            else share_cfg["debounce_seconds"]
        ),
        now_ts=now_ts,
    )
    return {
        "success": True,
        "status": "queued",
        "message": "已加入防抖队列等待处理",
        "event": queued,
    }


def _trip_risk_breaker(
    store: AutoShareStore,
    config: dict,
    share_cfg: dict,
    reason: str,
    *,
    now_ts: int,
    send_fn: Callable[..., Tuple[bool, str]],
) -> None:
    paused_until = now_ts + share_cfg["risk_pause_minutes"] * 60
    store.set_state("paused_until", str(paused_until))
    store.set_state("pause_reason", reason)
    store.set_state("last_error", reason)
    admin_chat = share_cfg["tg_admin_chat_id"]
    if admin_chat:
        alert_html = (
            "🚨 <b>115 自动分享已触发熔断暂停</b>\n"
            f"原因：{html.escape(reason)}\n"
            f"预计暂停：{share_cfg['risk_pause_minutes']} 分钟（也可调用 /api/auto-share/resume 手动恢复）"
        )
        send_fn(config, share_cfg, admin_chat, alert_html)


def _create_and_publish_share(
    *,
    store: AutoShareStore,
    config: dict,
    share_cfg: dict,
    event: dict,
    client: Any,
    now_ts: int,
    send_fn: Callable[..., Tuple[bool, str]],
    is_update: bool = False,
    old_share_code: str = "",
    edit_target: Optional[dict] = None,
    delete_target: Optional[dict] = None,
) -> dict:
    media_key = event["media_key"]
    cid = str(event.get("target_cid") or "").strip()
    target_path = str(event.get("target_path") or "").strip()

    allowed, limit_reason = store.check_rate_limit(
        min_interval_seconds=share_cfg["min_interval_seconds"],
        max_per_hour=share_cfg["max_per_hour"],
        max_per_day=share_cfg["max_per_day"],
        now_ts=now_ts,
    )
    if not allowed:
        return {"status": "rate_limited", "message": limit_reason}

    if not cid:
        dir_res = client.get_dir_id_by_path(target_path)
        if not dir_res.get("success"):
            msg = str(dir_res.get("message") or "获取 115 目录 ID 失败")
            is_risk = bool(dir_res.get("risk_control"))
            store.record_op(media_key, "risk_control" if is_risk else "failed", msg, now_ts=now_ts)
            store.set_state("last_error", msg)
            if is_risk:
                _trip_risk_breaker(store, config, share_cfg, msg, now_ts=now_ts, send_fn=send_fn)
                return {"status": "risk_control", "message": msg}
            return {"status": "failed", "message": msg}
        cid = str(dir_res["cid"])

    share_res = client.create_share_link(
        cid,
        share_duration=share_cfg["share_duration_days"],
        receive_code=share_cfg["custom_receive_code"],
    )
    if not share_res.get("success"):
        msg = str(share_res.get("message") or "创建 115 分享失败")
        is_risk = bool(share_res.get("risk_control"))
        store.record_op(media_key, "risk_control" if is_risk else "failed", msg, now_ts=now_ts)
        store.set_state("last_error", msg)
        if is_risk:
            _trip_risk_breaker(store, config, share_cfg, msg, now_ts=now_ts, send_fn=send_fn)
            return {"status": "risk_control", "message": msg}
        return {"status": "failed", "message": msg}

    share_url = str(share_res["share_url"])
    receive_code = str(share_res.get("receive_code") or "")
    share_code = str(share_res.get("share_code") or "")
    episodes = event.get("episodes") or []
    last_ep = episodes[-1] if episodes else ""

    store.upsert_share(
        {
            "media_key": media_key,
            "media_type": event["media_type"],
            "title": event["title"],
            "year": event.get("year"),
            "tmdb_id": event.get("tmdb_id") or "",
            "p115_cid": cid,
            "p115_path": target_path,
            "share_code": share_code,
            "share_url": share_url,
            "receive_code": receive_code,
            "last_episode": last_ep,
        },
        now_ts=now_ts,
    )
    detail_note = share_res.get("warning") or share_url
    store.record_op(media_key, "ok", detail_note, now_ts=now_ts)
    store.set_state("last_error", "")

    rich_event = _enrich_event_metadata_from_emby(config, event) if send_fn is send_telegram_html else event
    poster_id = str(((rich_event.get("meta") or {}).get("poster_item_id")) or rich_event.get("item_id") or "")
    msg_html = _format_share_message(
        rich_event,
        share_url,
        receive_code,
        is_update=is_update,
        include_overview=bool(share_cfg.get("include_overview", True)),
        custom_template=str(share_cfg.get("custom_template") or ""),
        footer_text=str(share_cfg.get("footer_text") or ""),
    )
    edited_in_place = False
    if send_fn is send_telegram_html:
        target_chat = str(share_cfg.get("tg_share_chat_id") or "").strip()
        if (
            isinstance(edit_target, dict)
            and int(edit_target.get("message_id") or 0) > 0
            and str(edit_target.get("chat_id") or "").strip() == target_chat
        ):
            notify_ok, notify_err = edit_telegram_card(
                config,
                share_cfg,
                target_chat,
                int(edit_target["message_id"]),
                msg_html,
                is_photo=bool(edit_target.get("is_photo")),
            )
            if notify_ok:
                edited_in_place = True
                store.update_share_tg_message(
                    media_key,
                    chat_id=target_chat,
                    message_id=int(edit_target["message_id"]),
                    is_photo=bool(edit_target.get("is_photo")),
                    message_ts=now_ts,
                )
            else:
                # Fallback to posting a fresh card if Telegram rejected the edit
                notify_ok, notify_err, tg_meta = send_telegram_card_with_meta(
                    config, share_cfg, target_chat, msg_html, poster_item_id=poster_id
                )
                if notify_ok and tg_meta.get("message_id"):
                    store.update_share_tg_message(
                        media_key,
                        chat_id=str(tg_meta.get("chat_id") or target_chat),
                        message_id=int(tg_meta["message_id"]),
                        is_photo=bool(tg_meta.get("is_photo")),
                        message_ts=now_ts,
                    )
        else:
            notify_ok, notify_err, tg_meta = send_telegram_card_with_meta(
                config, share_cfg, target_chat, msg_html, poster_item_id=poster_id
            )
            if notify_ok and tg_meta.get("message_id"):
                store.update_share_tg_message(
                    media_key,
                    chat_id=str(tg_meta.get("chat_id") or target_chat),
                    message_id=int(tg_meta["message_id"]),
                    is_photo=bool(tg_meta.get("is_photo")),
                    message_ts=now_ts,
                )
    else:
        notify_ok, notify_err = send_fn(config, share_cfg, share_cfg["tg_share_chat_id"], msg_html)
    if not notify_ok and share_cfg["tg_admin_chat_id"]:
        send_fn(
            config,
            share_cfg,
            share_cfg["tg_admin_chat_id"],
            f"⚠️ 115 分享已创建但频道推送失败\n标题：{html.escape(event['title'])}\n原因：{html.escape(notify_err)}",
        )
    old_msg_deleted = False
    delete_warning = ""
    if (
        send_fn is send_telegram_html
        and notify_ok
        and not edited_in_place
        and isinstance(delete_target, dict)
        and int(delete_target.get("message_id") or 0) > 0
        and str(delete_target.get("chat_id") or "").strip() == str(share_cfg.get("tg_share_chat_id") or "").strip()
    ):
        old_mid = int(delete_target["message_id"])
        latest_share = store.get_share(media_key) or {}
        new_mid = int(latest_share.get("tg_message_id") or 0)
        if new_mid <= 0 or old_mid != new_mid:
            del_ok, del_err = delete_telegram_message(
                config, share_cfg, str(delete_target["chat_id"]).strip(), old_mid
            )
            if del_ok:
                old_msg_deleted = True
            else:
                delete_warning = del_err

    old_code = str(old_share_code or "").strip()
    cancel_warning = ""
    if is_update and share_cfg.get("series_cancel_old_share") and old_code and old_code != share_code:
        canceler = getattr(client, "cancel_share_link", None)
        if callable(canceler):
            try:
                c_res = canceler(old_code)
                if not (isinstance(c_res, dict) and c_res.get("success")):
                    cancel_warning = f"旧分享 {old_code} 取消失败: {(c_res or {}).get('message', '')}"
            except Exception as exc:
                cancel_warning = f"旧分享 {old_code} 取消异常: {exc}"
    combined_warning = "；".join(w for w in (share_res.get("warning") or "", cancel_warning, delete_warning) if w)
    return {
        "status": "series_rebuilt" if is_update else "shared",
        "share_url": share_url,
        "receive_code": receive_code,
        "p115_cid": cid,
        "notify_ok": notify_ok,
        "notify_error": notify_err,
        "edited_in_place": edited_in_place,
        "old_msg_deleted": old_msg_deleted,
        "warning": combined_warning,
    }


def process_due_events_once(
    config: dict,
    *,
    store: Optional[AutoShareStore] = None,
    client: Any = None,
    send_fn: Optional[Callable[..., Tuple[bool, str]]] = None,
    force_all: bool = False,
    now_ts: Optional[int] = None,
) -> dict:
    """Process due events from SQLite debounce queue (single-flight guarded)."""
    if not _AUTO_SHARE_115_RUN_LOCK.acquire(blocking=False):
        return {"success": True, "status": "busy", "processed": 0, "results": []}
    try:
        share_cfg = normalize_auto_share_115_config((config or {}).get("auto_share_115"))
        active_store = store or get_store_from_config(config)
        now = int(now_ts if now_ts is not None else time.time())
        active_store.set_state("last_run_at", str(now))
        sender = send_fn or send_telegram_html

        summary = active_store.get_summary(now_ts=now)
        if summary["paused"]:
            return {
                "success": True,
                "status": "paused",
                "message": summary["pause_reason"] or "处于熔断暂停状态",
                "processed": 0,
                "results": [],
            }

        due_events = active_store.list_due_pending_events(now_ts=now, force_all=force_all, limit=20)
        if not due_events:
            return {"success": True, "status": "idle", "processed": 0, "results": []}

        active_client = client
        results: List[dict] = []
        for event in due_events:
            media_key = event["media_key"]
            filter_event = _enrich_event_metadata_from_emby(config, event) if int(share_cfg.get("filter_min_height") or 0) > 0 else event
            passed, filter_reason = _check_auto_share_filters(share_cfg, filter_event, now_ts=now)
            if not passed:
                active_store.record_op(media_key, "filtered", filter_reason, now_ts=now)
                active_store.delete_pending_event(media_key)
                results.append({"media_key": media_key, "status": "filtered", "message": filter_reason})
                continue

            existing = active_store.get_share(media_key)
            if existing:
                if event["media_type"] == "movie":
                    if share_cfg["notify_on_movie_upgrade"] and share_cfg["tg_share_chat_id"]:
                        sender(
                            config,
                            share_cfg,
                            share_cfg["tg_share_chat_id"],
                            _format_share_message(
                                event, existing["share_url"], existing.get("receive_code") or "", is_update=True
                            ),
                        )
                        results.append({"media_key": media_key, "status": "movie_reused_notified"})
                    else:
                        results.append({"media_key": media_key, "status": "skipped_duplicate"})
                    active_store.delete_pending_event(media_key)
                    continue

                # Series already shared: 115 folder shares are creation-time snapshots,
                # so rebuild by default when new episodes arrive (optional legacy reuse).
                if share_cfg.get("series_rebuild_on_update", True):
                    rebuild_cooldown = int(share_cfg.get("series_rebuild_cooldown_seconds") or 0)
                    last_updated_ts = int(existing.get("updated_at") or 0)
                    if not force_all and rebuild_cooldown > 0 and last_updated_ts > 0:
                        elapsed = now - last_updated_ts
                        if elapsed < rebuild_cooldown:
                            next_ready = last_updated_ts + rebuild_cooldown
                            active_store.defer_pending_event(media_key, next_ready)
                            wait_sec = rebuild_cooldown - elapsed
                            results.append({
                                "media_key": media_key,
                                "status": "deferred_cooldown",
                                "message": f"同剧重建冷却中，合并等待 {wait_sec}s 后统一重建",
                            })
                            continue
                    if active_client is None:
                        active_client, client_err = _get_115_client_for_config(config)
                        if active_client is None:
                            active_store.set_state("last_error", client_err)
                            results.append({"media_key": media_key, "status": "failed", "message": client_err})
                            break
                    # Reuse cached cid when target_path matches to save an extra fs_dir_getid call
                    rebuild_event = dict(event)
                    if not rebuild_event.get("target_cid") and existing.get("p115_cid"):
                        old_path_norm = _normalize_posix_path(existing.get("p115_path") or "")
                        new_path_norm = _normalize_posix_path(rebuild_event.get("target_path") or "")
                        if not new_path_norm or old_path_norm == new_path_norm:
                            rebuild_event["target_cid"] = str(existing["p115_cid"])
                    edit_target = None
                    if share_cfg.get("series_edit_recent_message", False):
                        edit_window = int(share_cfg.get("series_edit_window_seconds") or 7200)
                        msg_id = int(existing.get("tg_message_id") or 0)
                        msg_ts = int(existing.get("tg_message_ts") or 0)
                        msg_chat = str(existing.get("tg_chat_id") or "").strip()
                        if msg_id > 0 and msg_chat and (msg_ts <= 0 or (now - msg_ts) <= edit_window):
                            edit_target = {
                                "chat_id": msg_chat,
                                "message_id": msg_id,
                                "is_photo": bool(existing.get("tg_message_is_photo")),
                            }
                    delete_target = None
                    if not edit_target and share_cfg.get("series_delete_old_message", False):
                        d_mid = int(existing.get("tg_message_id") or 0)
                        d_chat = str(existing.get("tg_chat_id") or "").strip()
                        if d_mid > 0 and d_chat:
                            delete_target = {"chat_id": d_chat, "message_id": d_mid}
                    res = _create_and_publish_share(
                        store=active_store,
                        config=config,
                        share_cfg=share_cfg,
                        event=rebuild_event,
                        client=active_client,
                        now_ts=now,
                        send_fn=sender,
                        is_update=True,
                        old_share_code=str(existing.get("share_code") or ""),
                        edit_target=edit_target,
                        delete_target=delete_target,
                    )
                    results.append({"media_key": media_key, **res})
                    if res["status"] in ("rate_limited", "risk_control"):
                        break
                    active_store.delete_pending_event(media_key)
                    continue

                episodes = event.get("episodes") or []
                last_ep = episodes[-1] if episodes else existing.get("last_episode") or ""
                active_store.update_share_last_episode(media_key, last_ep, now_ts=now)
                rich_event = _enrich_event_metadata_from_emby(config, event) if sender is send_telegram_html else event
                poster_id = str(((rich_event.get("meta") or {}).get("poster_item_id")) or rich_event.get("item_id") or "")
                msg_html = _format_share_message(
                    rich_event,
                    existing["share_url"],
                    existing.get("receive_code") or "",
                    is_update=True,
                    include_overview=bool(share_cfg.get("include_overview", True)),
                    custom_template=str(share_cfg.get("custom_template") or ""),
                    footer_text=str(share_cfg.get("footer_text") or ""),
                )
                if sender is send_telegram_html:
                    notify_ok, notify_err = send_telegram_card(
                        config, share_cfg, share_cfg["tg_share_chat_id"], msg_html, poster_item_id=poster_id
                    )
                else:
                    notify_ok, notify_err = sender(config, share_cfg, share_cfg["tg_share_chat_id"], msg_html)
                active_store.delete_pending_event(media_key)
                results.append({
                    "media_key": media_key,
                    "status": "series_updated",
                    "share_url": existing["share_url"],
                    "notify_ok": notify_ok,
                    "notify_error": notify_err,
                })
                continue

            if share_cfg["require_approval"]:
                active_store.upsert_pending_approval(event, now_ts=now)
                active_store.delete_pending_event(media_key)
                if share_cfg["tg_admin_chat_id"]:
                    sender(config, share_cfg, share_cfg["tg_admin_chat_id"], _format_approval_message(event))
                results.append({"media_key": media_key, "status": "awaiting_approval"})
                continue

            if active_client is None:
                active_client, client_err = _get_115_client_for_config(config)
                if active_client is None:
                    active_store.set_state("last_error", client_err)
                    results.append({"media_key": media_key, "status": "failed", "message": client_err})
                    break

            res = _create_and_publish_share(
                store=active_store,
                config=config,
                share_cfg=share_cfg,
                event=event,
                client=active_client,
                now_ts=now,
                send_fn=sender,
            )
            results.append({"media_key": media_key, **res})
            if res["status"] == "rate_limited":
                # Keep pending event in queue for next cycle and stop looping.
                break
            if res["status"] == "risk_control":
                # Keep pending event so user can resume later after resolving risk control.
                break
            if res["status"] == "shared":
                active_store.delete_pending_event(media_key)
            elif res["status"] == "failed":
                # Remove permanently failing item from hot loop to avoid burning quota;
                # operators can inspect share_ops and re-trigger via webhook.
                active_store.delete_pending_event(media_key)

        return {"success": True, "status": "ok", "processed": len(results), "results": results}
    finally:
        _AUTO_SHARE_115_RUN_LOCK.release()


def approve_pending_share(
    config: dict,
    media_key: str,
    *,
    store: Optional[AutoShareStore] = None,
    client: Any = None,
    send_fn: Optional[Callable[..., Tuple[bool, str]]] = None,
    now_ts: Optional[int] = None,
) -> dict:
    share_cfg = normalize_auto_share_115_config((config or {}).get("auto_share_115"))
    active_store = store or get_store_from_config(config)
    now = int(now_ts if now_ts is not None else time.time())
    pending = active_store.get_pending_approval(media_key)
    if not pending:
        return {"success": False, "status": "not_found", "message": f"未找到待确认记录: {media_key}"}

    active_client = client
    if active_client is None:
        active_client, client_err = _get_115_client_for_config(config)
        if active_client is None:
            return {"success": False, "status": "failed", "message": client_err}

    res = _create_and_publish_share(
        store=active_store,
        config=config,
        share_cfg=share_cfg,
        event=pending,
        client=active_client,
        now_ts=now,
        send_fn=send_fn or send_telegram_html,
    )
    if res["status"] == "shared":
        active_store.delete_pending_approval(media_key)
        return {"success": True, **res}
    return {"success": False, **res}


def skip_pending_share(
    config: dict,
    media_key: str,
    *,
    store: Optional[AutoShareStore] = None,
    now_ts: Optional[int] = None,
) -> dict:
    active_store = store or get_store_from_config(config)
    pending = active_store.get_pending_approval(media_key)
    if not pending:
        return {"success": False, "status": "not_found", "message": f"未找到待确认记录: {media_key}"}
    active_store.delete_pending_approval(media_key)
    active_store.record_op(media_key, "approved_skip", "人工跳过分享", now_ts=now_ts)
    return {"success": True, "status": "skipped", "media_key": media_key}


def pause_auto_share(config: dict, minutes: int = 180, reason: str = "手动暂停", *, store: Optional[AutoShareStore] = None) -> dict:
    active_store = store or get_store_from_config(config)
    mins = max(1, min(10080, int(minutes or 180)))
    paused_until = int(time.time()) + mins * 60
    active_store.set_state("paused_until", str(paused_until))
    active_store.set_state("pause_reason", reason)
    return {"success": True, "paused_until": paused_until, "pause_reason": reason}


def resume_auto_share(config: dict, *, store: Optional[AutoShareStore] = None) -> dict:
    active_store = store or get_store_from_config(config)
    active_store.set_state("paused_until", "0")
    active_store.set_state("pause_reason", "")
    return {"success": True, "paused": False}


def get_auto_share_status(config: dict, *, store: Optional[AutoShareStore] = None) -> dict:
    share_cfg = normalize_auto_share_115_config((config or {}).get("auto_share_115"))
    active_store = store or get_store_from_config(config)
    summary = active_store.get_summary()
    return {
        "success": True,
        "config": mask_auto_share_115_config(share_cfg),
        "runtime": summary,
        "has_115_cookie": bool(_app()._get_115_cookie(config)),
        "has_tg_bot_token": bool(_resolve_effective_tg_bot_token(config, share_cfg)),
        "pending_approvals": active_store.list_pending_approvals(limit=20),
        "recent_shares": active_store.list_shares(limit=20),
        "recent_ops": active_store.list_recent_ops(limit=20),
    }


def send_auto_share_test_message(
    config: dict,
    *,
    target: str = "admin",
    post_fn: Optional[Callable[..., Any]] = None,
) -> dict:
    share_cfg = normalize_auto_share_115_config((config or {}).get("auto_share_115"))
    chat_id = share_cfg["tg_share_chat_id"] if target == "share" else (share_cfg["tg_admin_chat_id"] or share_cfg["tg_share_chat_id"])
    ok, err = send_telegram_html(
        config,
        share_cfg,
        chat_id,
        "✅ <b>tg-file-monitor 115 自动分享测试消息</b>\n通知通道连接正常。",
        post_fn=post_fn,
    )
    if ok:
        return {"success": True, "message": "测试消息已发送", "target": target, "chat_id": chat_id}
    return {"success": False, "message": err, "target": target, "chat_id": chat_id}




def _parse_emby_iso_ts(raw: str) -> float:
    text = str(raw or "").strip()
    if not text:
        return 0.0
    try:
        import datetime as _dt
        norm = re.sub(r"(\.\d{6})\d+", r"\1", text.replace("Z", "+00:00"))
        dt = _dt.datetime.fromisoformat(norm)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=_dt.timezone.utc)
        return dt.timestamp()
    except Exception:
        return 0.0


def poll_emby_new_items_once(
    config: dict,
    *,
    store: Optional[AutoShareStore] = None,
    get_fn: Optional[Callable[..., Any]] = None,
    now_ts: Optional[int] = None,
    force: bool = False,
) -> dict:
    """Poll Emby latest added Movies/Episodes by DateCreated and enqueue unseen whitelist items.

    Solves Emby 4.10 + Symedia refresh workflows where library.new webhooks never fire.
    First run establishes a baseline watermark without flooding existing media.
    """
    share_cfg = normalize_auto_share_115_config((config or {}).get("auto_share_115"))
    if not share_cfg["emby_poll_enabled"] and not force:
        return {"success": True, "status": "disabled", "enqueued": 0}

    base_url, api_key = _resolve_emby_connection(config)
    if not base_url or not api_key:
        return {"success": True, "status": "no_emby", "enqueued": 0}

    active_store = store or get_store_from_config(config)
    now = int(now_ts if now_ts is not None else time.time())
    if not force:
        try:
            last_poll = int(float(active_store.get_state("emby_poll_last_at", "0") or 0))
        except Exception:
            last_poll = 0
        if last_poll > 0 and (now - last_poll) < share_cfg["emby_poll_interval_seconds"]:
            return {"success": True, "status": "interval_skip", "enqueued": 0}

    active_store.set_state("emby_poll_last_at", str(now))
    fetcher = get_fn or requests_get
    try:
        resp = fetcher(
            f"{base_url}/emby/Items",
            params={
                "Recursive": "true",
                "IncludeItemTypes": "Movie,Episode",
                "SortBy": "DateCreated",
                "SortOrder": "Descending",
                "Fields": "Path,ProviderIds,ProductionYear,DateCreated,PremiereDate,SeriesId,SeriesName",
                "Limit": "50",
                "api_key": api_key,
            },
            timeout=15,
            config=config,
            proxy_scope="service",
        )
        if getattr(resp, "status_code", 0) != 200:
            return {"success": False, "status": "http_error", "enqueued": 0, "message": f"Emby HTTP {getattr(resp, 'status_code', 0)}"}
        raw_items = (resp.json() or {}).get("Items") or []
    except Exception as exc:
        return {"success": False, "status": "error", "enqueued": 0, "message": str(exc)}

    initialized = active_store.get_state("emby_poll_initialized", "0") == "1"
    last_date_str = active_store.get_state("emby_poll_last_date", "")
    last_date_ts = _parse_emby_iso_ts(last_date_str)
    try:
        seen_ids = set(json.loads(active_store.get_state("emby_poll_seen_ids", "[]") or "[]"))
    except Exception:
        seen_ids = set()

    # Build ordered list with parsed timestamps
    parsed_items = []
    for it in raw_items:
        if not isinstance(it, dict):
            continue
        item_id = str(it.get("Id") or "").strip()
        dc_str = str(it.get("DateCreated") or "").strip()
        dc_ts = _parse_emby_iso_ts(dc_str)
        if not item_id or not dc_ts:
            continue
        parsed_items.append((dc_ts, dc_str, item_id, it))

    if not parsed_items:
        if not initialized:
            active_store.set_state("emby_poll_initialized", "1")
        return {"success": True, "status": "empty", "enqueued": 0}

    newest_ts, newest_str = max(((t, s) for t, s, _, _ in parsed_items), key=lambda pair: pair[0])

    if not initialized:
        init_seen = [iid for _, _, iid, _ in parsed_items][:500]
        active_store.set_state("emby_poll_last_date", newest_str)
        active_store.set_state("emby_poll_seen_ids", json.dumps(init_seen))
        active_store.set_state("emby_poll_initialized", "1")
        return {"success": True, "status": "baseline_initialized", "enqueued": 0, "watermark": newest_str}

    new_items = []
    for dc_ts, dc_str, item_id, it in parsed_items:
        if item_id in seen_ids:
            continue
        if dc_ts > last_date_ts or (dc_ts == last_date_ts and dc_ts > 0):
            new_items.append((dc_ts, dc_str, item_id, it))

    # Process oldest -> newest so episodes remain ordered
    new_items.sort(key=lambda tup: (tup[0], tup[2]))

    enqueued = 0
    ignored = 0
    for dc_ts, dc_str, item_id, it in new_items:
        payload = {"Event": "library.new", "Item": it}
        res = enqueue_webhook_event(config, payload, source_hint="emby", store=active_store, now_ts=now)
        if res.get("status") == "queued":
            enqueued += 1
        else:
            ignored += 1
        seen_ids.add(item_id)

    # Advance watermark & keep recent seen_ids bounded
    if newest_ts >= last_date_ts:
        active_store.set_state("emby_poll_last_date", newest_str)
    for _, _, iid, _ in parsed_items:
        seen_ids.add(iid)
    recent_seen = list(seen_ids)
    if len(recent_seen) > 500:
        # Preserve IDs from latest batch first
        latest_batch = [iid for _, _, iid, _ in parsed_items]
        extra = [iid for iid in recent_seen if iid not in set(latest_batch)]
        recent_seen = (latest_batch + extra)[:500]
    active_store.set_state("emby_poll_seen_ids", json.dumps(recent_seen))

    return {
        "success": True,
        "status": "ok",
        "enqueued": enqueued,
        "ignored": ignored,
        "watermark": newest_str if newest_ts >= last_date_ts else last_date_str,
    }



def _map_115_path_to_local_strm_dirs(p115_path: str, raw_path_map: str) -> List[str]:
    """Reverse-map a 115 path to local non-FUSE (non-/CloudNAS) directories."""
    norm_remote = _normalize_posix_path(p115_path)
    if not norm_remote:
        return []
    matches: List[str] = []
    for local_prefix, remote_prefix in parse_path_map(raw_path_map):
        if not local_prefix or not remote_prefix:
            continue
        # Never scan CloudDrive2 FUSE mounts during periodic upgrade polling.
        if local_prefix.lower().startswith("/cloudnas"):
            continue
        if norm_remote == remote_prefix:
            cand = local_prefix
        elif norm_remote.startswith(remote_prefix.rstrip("/") + "/"):
            rel = norm_remote[len(remote_prefix.rstrip("/")) + 1:]
            cand = posixpath.join(local_prefix, rel)
        else:
            continue
        if cand not in matches and os.path.isdir(cand):
            matches.append(cand)
    return matches


def _scan_recent_strm_mtimes(base_dir: str, min_mtime: int) -> Tuple[int, List[str]]:
    """Fast local os.scandir over depth 0-2 looking for .strm files newer than min_mtime."""
    max_mtime = 0
    episodes: List[str] = []

    def _visit(directory: str, depth: int) -> None:
        nonlocal max_mtime
        try:
            with os.scandir(directory) as it:
                for entry in it:
                    if entry.is_dir(follow_symlinks=False):
                        if depth < 2:
                            _visit(entry.path, depth + 1)
                        continue
                    if not entry.name.lower().endswith(".strm"):
                        continue
                    try:
                        mt = int(entry.stat(follow_symlinks=False).st_mtime)
                    except OSError:
                        continue
                    if mt > min_mtime:
                        if mt > max_mtime:
                            max_mtime = mt
                        ep = _infer_episode_from_path(entry.name)
                        if ep and ep not in episodes:
                            episodes.append(ep)
        except OSError:
            return

    _visit(base_dir, 0)
    return max_mtime, _sort_episodes(episodes)


def poll_share_upgrades_once(
    config: dict,
    *,
    store: Optional[AutoShareStore] = None,
    now_ts: Optional[int] = None,
    force: bool = False,
) -> dict:
    """Detect upgraded (洗版) episodes for already-shared series via local .strm mtime.

    Emby keeps the same Item Id and DateCreated when a .strm is overwritten in place,
    so DateCreated polling alone misses upgrades. Scanning local .strm files avoids
    any CloudDrive2/115/Emby API load and feeds hits straight into the existing
    series debounce + rebuild cooldown pipeline.
    """
    share_cfg = normalize_auto_share_115_config((config or {}).get("auto_share_115"))
    if not share_cfg.get("detect_share_upgrades", True) and not force:
        return {"success": True, "status": "disabled", "enqueued": 0}
    if not share_cfg.get("series_rebuild_on_update", True):
        return {"success": True, "status": "rebuild_disabled", "enqueued": 0}

    active_store = store or get_store_from_config(config)
    now = int(now_ts if now_ts is not None else time.time())
    if not force:
        try:
            last_poll = int(float(active_store.get_state("upgrade_poll_last_at", "0") or 0))
        except Exception:
            last_poll = 0
        if last_poll > 0 and (now - last_poll) < share_cfg["emby_poll_interval_seconds"]:
            return {"success": True, "status": "interval_skip", "enqueued": 0}

    active_store.set_state("upgrade_poll_last_at", str(now))
    baseline_raw = active_store.get_state("upgrade_poll_baseline_ts", "")
    if not baseline_raw:
        active_store.set_state("upgrade_poll_baseline_ts", str(now))
        return {"success": True, "status": "baseline_initialized", "enqueued": 0}
    try:
        baseline_ts = int(float(baseline_raw or 0))
    except Exception:
        baseline_ts = now

    try:
        seen_mtimes = json.loads(active_store.get_state("upgrade_poll_seen_mtimes", "{}") or "{}")
        if not isinstance(seen_mtimes, dict):
            seen_mtimes = {}
    except Exception:
        seen_mtimes = {}

    cutoff_floor = now - 86400
    enqueued = 0
    seen_dirty = False
    for share in active_store.list_shares(limit=500):
        if share.get("media_type") != "series":
            continue
        media_key = str(share.get("media_key") or "").strip()
        p115_path = str(share.get("p115_path") or "").strip()
        if not media_key or not p115_path:
            continue
        local_dirs = _map_115_path_to_local_strm_dirs(p115_path, share_cfg.get("path_map") or "")
        if not local_dirs:
            continue
        updated_at = int(share.get("updated_at") or 0)
        prev_seen = int(seen_mtimes.get(media_key) or 0)
        min_mtime = max(updated_at + 10, prev_seen, baseline_ts, cutoff_floor)

        best_mtime = 0
        hit_eps: List[str] = []
        for ldir in local_dirs:
            mt, eps = _scan_recent_strm_mtimes(ldir, min_mtime)
            if mt > best_mtime:
                best_mtime = mt
            for ep in eps:
                if ep not in hit_eps:
                    hit_eps.append(ep)
        if best_mtime <= min_mtime:
            continue

        seen_mtimes[media_key] = best_mtime
        seen_dirty = True
        active_store.upsert_pending_event(
            media_key=media_key,
            media_type="series",
            title=str(share.get("title") or ""),
            year=share.get("year"),
            tmdb_id=str(share.get("tmdb_id") or ""),
            target_path=p115_path,
            target_cid=str(share.get("p115_cid") or ""),
            episodes=_sort_episodes(hit_eps),
            source="strm_upgrade",
            premiere_date="",
            debounce_seconds=share_cfg["series_debounce_seconds"],
            now_ts=now,
        )
        enqueued += 1

    if seen_dirty:
        # Keep map bounded to recent 500 keys
        if len(seen_mtimes) > 500:
            items_sorted = sorted(seen_mtimes.items(), key=lambda kv: int(kv[1] or 0), reverse=True)[:500]
            seen_mtimes = dict(items_sorted)
        active_store.set_state("upgrade_poll_seen_mtimes", json.dumps(seen_mtimes, ensure_ascii=False))

    return {"success": True, "status": "ok", "enqueued": enqueued}


def _auto_share_115_scheduler_loop() -> None:
    while not _AUTO_SHARE_115_STOP_EVENT.is_set():
        poll_seconds = 10
        try:
            config = _app().load_config()
            share_cfg = normalize_auto_share_115_config((config or {}).get("auto_share_115"))
            poll_seconds = share_cfg["poll_interval_seconds"]
            if share_cfg["enabled"]:
                if share_cfg["emby_poll_enabled"]:
                    poll_emby_new_items_once(config)
                if share_cfg.get("detect_share_upgrades", True):
                    poll_share_upgrades_once(config)
                process_due_events_once(config)
        except Exception as exc:
            try:
                _app().app.logger.warning("[AutoShare115] 后台轮询异常: %s", exc)
            except Exception:
                pass
        _AUTO_SHARE_115_STOP_EVENT.wait(timeout=max(3, poll_seconds))


def start_auto_share_115_scheduler() -> Optional[threading.Thread]:
    global _AUTO_SHARE_115_THREAD
    with _AUTO_SHARE_115_THREAD_LOCK:
        if _AUTO_SHARE_115_THREAD is not None and _AUTO_SHARE_115_THREAD.is_alive():
            return _AUTO_SHARE_115_THREAD
        _AUTO_SHARE_115_STOP_EVENT.clear()
        _AUTO_SHARE_115_THREAD = threading.Thread(
            target=_auto_share_115_scheduler_loop,
            name="auto-share-115-scheduler",
            daemon=True,
        )
        _AUTO_SHARE_115_THREAD.start()
        return _AUTO_SHARE_115_THREAD




def _resolve_emby_connection(config: dict) -> Tuple[str, str]:
    drama_cfg = (config or {}).get("drama_calendar") if isinstance((config or {}).get("drama_calendar"), dict) else {}
    egf = drama_cfg.get("emby_gap_fill") if isinstance(drama_cfg.get("emby_gap_fill"), dict) else {}
    base_url = str(egf.get("base_url") or egf.get("emby_url") or egf.get("server_url") or "").strip().rstrip("/")
    api_key = str(egf.get("api_key") or egf.get("emby_api_key") or "").strip()
    return base_url, api_key


def search_emby_media_for_share(
    config: dict,
    query: str,
    *,
    limit: int = 20,
    store: Optional[AutoShareStore] = None,
    get_fn: Optional[Callable[..., Any]] = None,
) -> dict:
    """Search Emby Movies/Series for manual 115 sharing, enriched with whitelist and share status."""
    keyword = str(query or "").strip()
    if not keyword:
        return {"success": False, "message": "请输入片名或剧名关键词", "items": []}

    base_url, api_key = _resolve_emby_connection(config)
    if not base_url or not api_key:
        return {"success": False, "message": "尚未在 Emby 管理中配置 base_url / api_key", "items": []}

    share_cfg = normalize_auto_share_115_config((config or {}).get("auto_share_115"))
    active_store = store or get_store_from_config(config)
    safe_limit = max(1, min(50, int(limit or 20)))

    url = f"{base_url}/emby/Items"
    params = {
        "SearchTerm": keyword,
        "IncludeItemTypes": "Movie,Series",
        "Recursive": "true",
        "Fields": "Path,ProviderIds,ProductionYear",
        "Limit": str(safe_limit),
        "api_key": api_key,
    }
    fetcher = get_fn or requests_get
    try:
        resp = fetcher(url, params=params, timeout=15, config=config, proxy_scope="service")
        status_code = getattr(resp, "status_code", 0)
        if status_code != 200:
            return {"success": False, "message": f"Emby 搜索失败: HTTP {status_code}", "items": []}
        data = resp.json() if hasattr(resp, "json") else {}
    except Exception as exc:
        return {"success": False, "message": f"Emby 搜索异常: {exc}", "items": []}

    raw_items = data.get("Items") if isinstance(data, dict) else []
    results: List[dict] = []
    for raw in raw_items or []:
        if not isinstance(raw, dict):
            continue
        media_type = _normalize_media_type(raw.get("Type"))
        if not media_type:
            continue
        local_path = str(raw.get("Path") or "").strip()
        tmdb_id = _extract_tmdb_id({}, raw)
        title = str(raw.get("Name") or "").strip() or posixpath.basename(local_path) or "未命名媒体"
        raw_year = raw.get("ProductionYear")
        try:
            year = int(raw_year) if raw_year not in (None, "", 0, "0") else None
        except Exception:
            year = None

        target_path, map_err = map_local_path_to_115(
            local_path,
            media_type,
            share_cfg["path_map"],
            is_already_115_path=False,
        )
        media_key = _build_media_key(media_type, tmdb_id, target_path or local_path)
        existing = active_store.get_share(media_key)
        results.append({
            "item_id": str(raw.get("Id") or "").strip(),
            "media_key": media_key,
            "media_type": media_type,
            "title": title,
            "year": year,
            "tmdb_id": tmdb_id,
            "local_path": local_path,
            "target_path": target_path,
            "in_whitelist": not bool(map_err),
            "map_error": map_err,
            "already_shared": bool(existing),
            "share_url": str(existing.get("share_url") or "") if existing else "",
            "receive_code": str(existing.get("receive_code") or "") if existing else "",
            "last_episode": str(existing.get("last_episode") or "") if existing else "",
        })
    return {"success": True, "items": results, "total": len(results)}


def manual_share_media(
    config: dict,
    payload: dict,
    *,
    store: Optional[AutoShareStore] = None,
    client: Any = None,
    send_fn: Optional[Callable[..., Tuple[bool, str]]] = None,
    now_ts: Optional[int] = None,
) -> dict:
    """Manually create (or resend existing) 115 share link and push to TG share channel."""
    src = payload if isinstance(payload, dict) else {}
    share_cfg = normalize_auto_share_115_config((config or {}).get("auto_share_115"))
    active_store = store or get_store_from_config(config)
    now = int(now_ts if now_ts is not None else time.time())
    sender = send_fn or send_telegram_html

    media_type = _normalize_media_type(src.get("media_type") or src.get("type") or "series") or "series"
    title = str(src.get("title") or src.get("name") or "").strip()
    tmdb_id = str(src.get("tmdb_id") or "").strip()
    raw_year = src.get("year")
    try:
        year = int(raw_year) if raw_year not in (None, "", 0, "0") else None
    except Exception:
        year = None

    local_path = str(src.get("local_path") or "").strip()
    p115_path = str(src.get("p115_path") or "").strip()
    p115_cid = str(src.get("p115_cid") or src.get("cid") or "").strip()
    episodes: List[str] = []
    raw_eps = src.get("episodes")
    if isinstance(raw_eps, list):
        episodes = _sort_episodes([str(e) for e in raw_eps if str(e).strip()])
    elif isinstance(raw_eps, str) and raw_eps.strip():
        episodes = _sort_episodes(re.split(r"[\s,;]+", raw_eps.strip()))

    if p115_cid:
        target_path = _derive_share_dir_path(p115_path, media_type) if p115_path else ""
        map_err = ""
    elif p115_path:
        target_path, map_err = map_local_path_to_115(
            p115_path,
            media_type,
            share_cfg["path_map"],
            is_already_115_path=True,
        )
    elif local_path:
        target_path, map_err = map_local_path_to_115(
            local_path,
            media_type,
            share_cfg["path_map"],
            is_already_115_path=False,
        )
    else:
        return {"success": False, "status": "bad_request", "message": "缺少媒体路径或 115 目录 CID"}

    if map_err:
        return {"success": False, "status": "blocked", "message": map_err}

    if not title:
        title = posixpath.basename(target_path) if target_path else f"115-{p115_cid}"

    media_key = str(src.get("media_key") or "").strip() or _build_media_key(
        media_type, tmdb_id, target_path or p115_cid
    )
    event = {
        "media_key": media_key,
        "media_type": media_type,
        "title": title,
        "year": year,
        "tmdb_id": tmdb_id,
        "item_id": str(src.get("item_id") or "").strip(),
        "series_id": str(src.get("series_id") or "").strip(),
        "target_path": target_path,
        "target_cid": p115_cid,
        "episodes": episodes,
    }

    resend_if_exists = _parse_bool(src.get("resend_if_exists"), default=True)
    existing = active_store.get_share(media_key)
    if existing and resend_if_exists:
        rich_event = _enrich_event_metadata_from_emby(config, event) if sender is send_telegram_html else event
        poster_id = str(((rich_event.get("meta") or {}).get("poster_item_id")) or rich_event.get("item_id") or "")
        msg_html = _format_share_message(
            rich_event,
            existing["share_url"],
            existing.get("receive_code") or "",
            is_update=bool(episodes),
            include_overview=bool(share_cfg.get("include_overview", True)),
            custom_template=str(share_cfg.get("custom_template") or ""),
            footer_text=str(share_cfg.get("footer_text") or ""),
        )
        if sender is send_telegram_html:
            notify_ok, notify_err = send_telegram_card(
                config, share_cfg, share_cfg["tg_share_chat_id"], msg_html, poster_item_id=poster_id
            )
        else:
            notify_ok, notify_err = sender(config, share_cfg, share_cfg["tg_share_chat_id"], msg_html)
        if not notify_ok:
            return {
                "success": False,
                "status": "notify_failed",
                "message": notify_err or "重发原链接到 TG 频道失败",
                "share_url": existing["share_url"],
                "receive_code": existing.get("receive_code") or "",
            }
        return {
            "success": True,
            "status": "resent",
            "message": "已复用原有分享链接并重发到 TG 频道",
            "media_key": media_key,
            "share_url": existing["share_url"],
            "receive_code": existing.get("receive_code") or "",
            "notify_ok": True,
        }

    summary = active_store.get_summary(now_ts=now)
    if summary["paused"]:
        return {
            "success": False,
            "status": "paused",
            "message": f"当前处于熔断/暂停状态：{summary["pause_reason"] or "请先恢复后再试"}",
        }

    active_client = client
    if active_client is None:
        active_client, client_err = _get_115_client_for_config(config)
        if active_client is None:
            return {"success": False, "status": "failed", "message": client_err}

    res = _create_and_publish_share(
        store=active_store,
        config=config,
        share_cfg=share_cfg,
        event=event,
        client=active_client,
        now_ts=now,
        send_fn=sender,
    )
    if res["status"] == "shared":
        active_store.delete_pending_event(media_key)
        active_store.delete_pending_approval(media_key)
        return {
            "success": True,
            "media_key": media_key,
            "message": "已创建 115 分享并推送到 TG 频道" if res.get("notify_ok") else f"已创建 115 分享，但 TG 推送失败: {res.get("notify_error")}",
            **res,
        }
    return {"success": False, "media_key": media_key, **res}




def delete_share_record(config: dict, media_key: str, *, store: Optional[AutoShareStore] = None) -> dict:
    active_store = store or get_store_from_config(config)
    deleted = active_store.delete_share(media_key)
    if not deleted:
        return {"success": False, "status": "not_found", "message": f"未找到分享记录: {media_key}"}
    return {"success": True, "status": "deleted", "media_key": media_key, "message": "已删除分享记录（可重新创建分享）"}


def resend_share_record(
    config: dict,
    media_key: str,
    *,
    store: Optional[AutoShareStore] = None,
    send_fn: Optional[Callable[..., Tuple[bool, str]]] = None,
) -> dict:
    active_store = store or get_store_from_config(config)
    existing = active_store.get_share(media_key)
    if not existing:
        return {"success": False, "status": "not_found", "message": f"未找到分享记录: {media_key}"}
    return manual_share_media(
        config,
        {
            "media_key": existing["media_key"],
            "media_type": existing["media_type"],
            "title": existing["title"],
            "year": existing.get("year"),
            "tmdb_id": existing.get("tmdb_id") or "",
            "p115_path": existing.get("p115_path") or "",
            "p115_cid": existing.get("p115_cid") or "",
            "resend_if_exists": True,
        },
        store=active_store,
        send_fn=send_fn,
    )


__all__ = [
    "AutoShareStore",
    "_AUTO_SHARE_115_STOP_EVENT",
    "approve_pending_share",
    "default_auto_share_115_config",
    "delete_share_record",
    "delete_telegram_message",
    "enqueue_webhook_event",
    "get_auto_share_status",
    "manual_share_media",
    "map_local_path_to_115",
    "mask_auto_share_115_config",
    "normalize_auto_share_115_config",
    "parse_auto_share_webhook_request",
    "parse_media_event",
    "parse_path_map",
    "pause_auto_share",
    "poll_emby_new_items_once",
    "poll_share_upgrades_once",
    "process_due_events_once",
    "resend_share_record",
    "resume_auto_share",
    "search_emby_media_for_share",
    "send_auto_share_test_message",
    "send_telegram_html",
    "skip_pending_share",
    "start_auto_share_115_scheduler",
]
