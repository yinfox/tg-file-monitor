from app.poster_scan import PosterScan
from app import drama_subscriptions
from app import drama_library
from app.poster_guard import ACTIVE_POSTER_GUARD, PosterGuard, PosterPaused, PosterWait, POLICY_FIELDS, normalize_poster_policy
# app/app.py
import os
import json
import base64
import io
import hashlib
import secrets
import asyncio
import subprocess
import multiprocessing
import queue
import threading
import html # Import for escaping HTML
import inspect # Import for iscoroutinefunction
import sys
import logging
import uuid
import time
import re
import unicodedata
import datetime
import shutil
import requests
import copy
from concurrent.futures import ThreadPoolExecutor, as_completed, TimeoutError as FuturesTimeoutError
from urllib.parse import parse_qs, quote_plus, quote, urlencode, unquote, urljoin, urlsplit, urlunsplit
from typing import Tuple, Optional, List, Callable
from flask import Flask, Response, render_template, request, redirect, url_for, flash, jsonify, session, send_file, has_request_context
from werkzeug.security import generate_password_hash, check_password_hash
from functools import wraps
from contextlib import contextmanager
from dotenv import load_dotenv


class _QuietStatusPollingAccessFilter(logging.Filter):
    def filter(self, record) -> bool:
        try:
            return "/api/avdb/status" not in record.getMessage()
        except Exception:
            return True


logging.getLogger("werkzeug").addFilter(_QuietStatusPollingAccessFilter())

# Add current directory to path so we can import modules from app/
sys.path.append(os.path.dirname(os.path.abspath(__file__)))
try:
    from .proxy_helpers import (
        build_proxy_url_from_scope_config as _build_proxy_url_from_scope_cfg,
        build_requests_proxies_from_scope_config as _build_requests_proxies_from_scope_cfg,
        build_telethon_proxy_from_scope_config as _build_telethon_proxy_from_scope_cfg,
        normalize_proxy_scope as _shared_normalize_proxy_scope,
        requests_request as _shared_requests_request,
        sanitize_proxy_scope_config as _sanitize_proxy_scope_config,
    )
    from . import config_utils as _config_utils
    from . import drama_env_utils as _drama_env_utils
    from . import hdhive_openapi as _hdhive_openapi
    from . import transfer_log as _transfer_log
except ImportError:
    from proxy_helpers import (
        build_proxy_url_from_scope_config as _build_proxy_url_from_scope_cfg,
        build_requests_proxies_from_scope_config as _build_requests_proxies_from_scope_cfg,
        build_telethon_proxy_from_scope_config as _build_telethon_proxy_from_scope_cfg,
        normalize_proxy_scope as _shared_normalize_proxy_scope,
        requests_request as _shared_requests_request,
        sanitize_proxy_scope_config as _sanitize_proxy_scope_config,
    )
    import config_utils as _config_utils
    import drama_env_utils as _drama_env_utils
    import hdhive_openapi as _hdhive_openapi
    import transfer_log as _transfer_log


def _get_downloader():
    obj = globals().get("downloader")
    if obj is None:
        from downloader_module import downloader as _downloader
        globals()["downloader"] = _downloader
        obj = _downloader
    return obj


def __getattr__(name: str):
    if name == "TelegramClient":
        from telethon.sync import TelegramClient as _TelegramClient
        globals()["TelegramClient"] = _TelegramClient
        return _TelegramClient
    if name in ("SessionPasswordNeededError", "PhoneCodeExpiredError", "PhoneCodeInvalidError"):
        from telethon import errors as _telethon_errors
        for err_name in ("SessionPasswordNeededError", "PhoneCodeExpiredError", "PhoneCodeInvalidError"):
            globals()[err_name] = getattr(_telethon_errors, err_name)
        return globals()[name]
    if name == "downloader":
        return _get_downloader()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def _release_python_memory() -> None:
    try:
        import gc
        gc.collect()
    except Exception:
        pass
    if sys.platform.startswith("linux"):
        try:
            import ctypes
            libc = ctypes.CDLL("libc.so.6")
            trim = getattr(libc, "malloc_trim", None)
            if trim is not None:
                trim(0)
        except Exception:
            pass
try:
    from .huangguo_module import (
        HUANGGUO_DEFAULT_CATEGORY_URL,
        HUANGGUO_AI_HUANLIAN_CATEGORY_URL,
        HUANGGUO_AI_MOGAI_CATEGORY_URL,
        HUANGGUO_AI_MANJU_CATEGORY_URL,
        HuangguoEpisode,
        HuangguoSeries,
        iter_page_urls,
        normalize_category_url,
        parse_category_page,
        parse_detail_cover_url,
        parse_detail_episodes,
        parse_next_page,
        decrypt_cover_bytes,
        resolve_playback_stream_url,
    )
except ImportError:
    from huangguo_module import (
        HUANGGUO_DEFAULT_CATEGORY_URL,
        HUANGGUO_AI_HUANLIAN_CATEGORY_URL,
        HUANGGUO_AI_MOGAI_CATEGORY_URL,
        HUANGGUO_AI_MANJU_CATEGORY_URL,
        HuangguoEpisode,
        HuangguoSeries,
        iter_page_urls,
        normalize_category_url,
        parse_category_page,
        parse_detail_cover_url,
        parse_detail_episodes,
        parse_next_page,
        decrypt_cover_bytes,
        resolve_playback_stream_url,
    )
try:
    from api_115 import Client115
except Exception:
    Client115 = None
try:
    from .api_guangya import ClientGuangya, guangya_send_sms_code, guangya_login_sms
except Exception:
    try:
        from api_guangya import ClientGuangya, guangya_send_sms_code, guangya_login_sms
    except Exception:
        ClientGuangya = None
        guangya_send_sms_code = None
        guangya_login_sms = None
try:
    from .avdb_module import (
        AvdbClient,
        append_avdb_log,
        extract_section_options,
        extract_torrent_candidates,
        load_avdb_state,
        normalize_avdb_config,
        parse_section_whitelist,
        parse_whitelist_keywords,
        extract_rar_archives_in_directory,
        reset_avdb_state,
        run_avdb_automation,
    )
except ImportError:
    from avdb_module import (
        AvdbClient,
        append_avdb_log,
        extract_section_options,
        extract_torrent_candidates,
        load_avdb_state,
        normalize_avdb_config,
        parse_section_whitelist,
        parse_whitelist_keywords,
        extract_rar_archives_in_directory,
        reset_avdb_state,
        run_avdb_automation,
    )

VERSION = "0.13.33"


def _load_release_history() -> tuple:
    history_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "release_history.json")
    try:
        with open(history_path, "r", encoding="utf-8") as history_file:
            raw_history = json.load(history_file)
        history = []
        for raw_release in raw_history if isinstance(raw_history, list) else []:
            if not isinstance(raw_release, dict):
                continue
            version = str(raw_release.get("version") or "").strip()
            changes = tuple(
                str(change).strip()
                for change in (raw_release.get("changes") or [])
                if str(change).strip()
            )
            if version and changes:
                history.append({
                    "version": version,
                    "date": str(raw_release.get("date") or "").strip(),
                    "url": str(raw_release.get("url") or "").strip(),
                    "changes": changes,
                })
        if history and history[0].get("version") == VERSION:
            return tuple(history)
        # 镜像先于 release metadata 提交构建时，文件顶端版本会落后于 VERSION。
        # 旧逻辑直接退回一条硬编码的上古文案（日期还对不上），界面显示
        # 「牛头不对马嘴」；有真实历史就展示真实历史，哪怕缺最新一条。
        if history:
            return tuple(history)
    except (OSError, ValueError, TypeError):
        pass
    return ({
        "version": VERSION,
        "date": "",
        "url": f"https://github.com/yinfox/tg-file-monitor/releases/tag/v{VERSION}",
        "changes": ("当前镜像未附带版本更新记录，请查看 GitHub Release 获取更新说明。",),
    },)


RELEASE_HISTORY = _load_release_history()
CURRENT_RELEASE_NOTES = RELEASE_HISTORY[0]
VERSION_CHECK_TTL_SECONDS = 6 * 60 * 60
VERSION_CHECK_TIMEOUT_SECONDS = 4
VERSION_CHECK_DEFAULT_GITHUB_REPO = "yinfox/tg-file-monitor"
VERSION_CHECK_DEFAULT_DOCKER_REPO = "y1nf0x/tg-file-monitor"
ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.append(ROOT_DIR)

# --- Configuration Management ---
# CONFIG_DIR 必须是绝对路径：
#   1) 各模块按进程 cwd 打开日志/状态文件时落在仓库根的 config/；
#   2) Flask 的 send_file() 却把「相对路径」按 app.root_path（<repo>/app）拼接，
#      两者基准不一致，会导致日志文件明明存在、下载时却 404→500
#      （FileNotFoundError: .../app/config/logs/xxx.log）。
# 与 telegram_monitor.py / file_monitor.py / bot_monitor.py 保持同一基准。
_CONFIG_DIR_ENV = (os.environ.get("TG_CONFIG_DIR") or "").strip()
CONFIG_DIR = os.path.abspath(_CONFIG_DIR_ENV) if _CONFIG_DIR_ENV else os.path.join(ROOT_DIR, "config")
SECRET_KEY_FILE = os.path.join(CONFIG_DIR, ".flask_secret_key")
DRAMA_CALENDAR_SCRIPT = os.path.join(ROOT_DIR, 'scripts', 'update_drama_calendar_env.py')


def _load_flask_secret_key() -> str:
    """Use a deployment secret instead of a public hard-coded Flask signing key."""
    env_key = (
        os.environ.get("FLASK_SECRET_KEY")
        or os.environ.get("TG_FILE_MONITOR_SECRET_KEY")
        or ""
    ).strip()
    if env_key:
        return env_key

    try:
        os.makedirs(CONFIG_DIR, exist_ok=True)
        if os.path.exists(SECRET_KEY_FILE):
            with open(SECRET_KEY_FILE, "r", encoding="utf-8") as f:
                stored_key = f.read().strip()
            if stored_key:
                return stored_key

        generated_key = secrets.token_urlsafe(48)
        fd = os.open(SECRET_KEY_FILE, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(generated_key)
        return generated_key
    except Exception:
        # Last-resort fallback keeps the app bootable, but sessions will rotate on restart.
        return secrets.token_urlsafe(48)


app = Flask(__name__)
app.secret_key = _load_flask_secret_key()
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = os.environ.get("SESSION_COOKIE_SAMESITE", "Lax")
app.config["SESSION_COOKIE_SECURE"] = (
    os.environ.get("SESSION_COOKIE_SECURE", "0").strip().lower()
    in {"1", "true", "yes", "on"}
)
app.config["TEMPLATES_AUTO_RELOAD"] = True
app.jinja_env.auto_reload = True


@app.before_request
def _enforce_same_origin_for_state_changing_requests():
    """针对浏览器会话态写操作校验 Origin/Referer 同源，防范跨站请求伪造（CSRF）。"""
    if request.method not in ("POST", "PUT", "PATCH", "DELETE"):
        return None
    # 外部 API Key / Bearer Token 或 Webhook 入口不受浏览器同源限制
    if request.headers.get("Authorization") or request.headers.get("X-API-Key"):
        return None
    path = request.path or ""
    if path.startswith(("/api/open/", "/api/v1/webhook/", "/webhook/")):
        return None

    origin = (request.headers.get("Origin") or "").strip()
    referer = (request.headers.get("Referer") or "").strip()
    if not origin and not referer:
        return None

    allowed_hosts = set()
    for candidate in (
        request.host,
        (request.headers.get("X-Forwarded-Host") or "").split(",")[0].strip(),
    ):
        if candidate:
            allowed_hosts.add(candidate.lower())

    source = origin or referer
    if source.lower() == "null":
        if request.path.startswith("/api/") or request.is_json:
            return jsonify({"success": False, "error": "跨站请求被拒绝（CSRF 防护）"}), 403
        return "Forbidden: cross-origin request rejected", 403

    try:
        from urllib.parse import urlparse as _csrf_urlparse
        source_host = (_csrf_urlparse(source).netloc or "").strip().lower()
    except Exception:
        source_host = ""

    if not source_host or source_host not in allowed_hosts:
        if request.path.startswith("/api/") or request.is_json:
            return jsonify({"success": False, "error": "跨站请求被拒绝（CSRF 防护）"}), 403
        return "Forbidden: cross-origin request rejected", 403
    return None


@app.after_request
def _add_no_cache_for_html(response):
    """HTML 页面强制不缓存（避免升级后沿用旧版页面 JS），并补充基础安全响应头。"""
    if response.mimetype == "text/html":
        response.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
        response.headers["Pragma"] = "no-cache"
        response.headers["Expires"] = "0"
    elif (request.path or "").startswith("/static/") and request.args.get("v"):
        response.headers["Cache-Control"] = "public, max-age=31536000, immutable"
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("X-Frame-Options", "SAMEORIGIN")
    response.headers.setdefault("Referrer-Policy", "same-origin")
    return response


def _jinja_cid_alias_lines(value) -> str:
    if isinstance(value, str):
        return value
    if not isinstance(value, dict):
        return ""
    return "\n".join(f"{k}={v}" for k, v in value.items() if str(k).strip())


app.jinja_env.filters['cid_alias_lines'] = _jinja_cid_alias_lines

CONFIG_FILE = os.path.join(CONFIG_DIR, 'config.json')
LOG_DIR = os.path.join(CONFIG_DIR, 'logs')
DOWNLOAD_RISK_STATS_FILE = os.path.join(CONFIG_DIR, 'download_risk_stats.json')
DOWNLOAD_QUEUE_STATS_FILE = os.path.join(CONFIG_DIR, 'download_queue_stats.json')
DRAMA_CALENDAR_LOG_FILE = os.path.join(LOG_DIR, 'drama_calendar.log')
DRAMA_CALENDAR_STATE_FILE = os.path.join(CONFIG_DIR, 'drama_calendar_state.json')
DRAMA_LIBRARY_FILE = os.path.join(CONFIG_DIR, 'drama_library.json')
EMBY_GAP_FILL_LOG_FILE = os.path.join(LOG_DIR, 'emby_gap_fill.log')
EMBY_MANAGE_LOG_FILE = os.path.join(LOG_DIR, 'emby_manage.log')
HDHIVE_RELAY_BRIDGE_LOG_FILE = os.path.join(LOG_DIR, 'hdhive_relay_bridge.log')
TRANSFER_LOG_FILE = os.path.join(LOG_DIR, 'transfer_records.jsonl')
EMBY_GAP_FILL_STATE_FILE = os.path.join(CONFIG_DIR, 'emby_gap_fill_state.json')
EMBY_DUPLICATE_SCAN_STATE_FILE = os.path.join(CONFIG_DIR, 'emby_duplicate_scan_state.json')
EMBY_LIBRARY_NOTIFY_STATE_FILE = os.path.join(CONFIG_DIR, 'emby_library_notify_state.json')
EMBY_ROLE_LOCALIZATION_AUTO_STATE_FILE = os.path.join(CONFIG_DIR, 'emby_role_localization_auto_state.json')
EMBY_ROLE_LOCALIZATION_FAILURES_FILE = os.path.join(CONFIG_DIR, 'emby_role_localization_failures.json')
AVDB_STATE_FILE = os.path.join(CONFIG_DIR, 'avdb_state.json')
AVDB_LOG_FILE = os.path.join(LOG_DIR, 'avdb.log')
HUANGGUO_SHORT_DRAMA_STATE_FILE = os.path.join(CONFIG_DIR, 'huangguo_short_drama_state.json')
HUANGGUO_SHORT_DRAMA_LOG_FILE = os.path.join(LOG_DIR, 'huangguo_short_drama.log')
HUANGGUO_AI_HUANLIAN_STATE_FILE = os.path.join(CONFIG_DIR, 'huangguo_ai_huanlian_state.json')
HUANGGUO_AI_HUANLIAN_LOG_FILE = os.path.join(LOG_DIR, 'huangguo_ai_huanlian.log')
HUANGGUO_AI_MOGAI_STATE_FILE = os.path.join(CONFIG_DIR, 'huangguo_ai_mogai_state.json')
HUANGGUO_AI_MOGAI_LOG_FILE = os.path.join(LOG_DIR, 'huangguo_ai_mogai.log')
EMBY_POSTER_PREVIEW_DIR = os.path.abspath(os.path.join(CONFIG_DIR, 'emby_poster_previews'))
EMBY_POSTER_PREVIEW_TTL_SECONDS = 2 * 60 * 60
EMBY_POSTER_WIDTH = 1000
EMBY_POSTER_HEIGHT = 1500
EMBY_POSTER_LANDSCAPE_WIDTH = 1920
EMBY_POSTER_LANDSCAPE_HEIGHT = 1080
EMBY_POSTER_SMART_CANDIDATE_COUNT = 4
EMBY_POSTER_PREVIEW_MAX_SECONDS = 30
_POSTER_VISION_SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "poster_vision.py")
HDHIVE_OPEN_API_RELAY_STATE_FILE = os.path.join(CONFIG_DIR, 'hdhive_openapi_relay_state.json')
HDHIVE_SYMEDIA_BRIDGE_RELAY_STATE_FILE = os.path.join(CONFIG_DIR, 'hdhive_symedia_relay_state.json')
TV_CHANNEL_FILTERS_FILE = os.path.join(CONFIG_DIR, 'tvchannel_filters.json')
TV_FILTERS_STATE_KEY = 'tvchannel_filters.json'
TV_FILTERS_HISTORY_SOURCE_TAG = 'source_history'
DRAMA_RUN_BUSY_MESSAGE = '当前已有追剧任务在运行（可能是自动调度），请稍后重试。'
MESSAGE_QUEUE_FILE = os.path.join(CONFIG_DIR, 'message_queue.json')
SELF_SERVICE_LOG_FILE = os.path.join(LOG_DIR, 'self_service.log')
SELF_SERVICE_RESULT_FILE = os.path.join(CONFIG_DIR, 'self_service_results.json')
HDHIVE_LEGACY_CONFIG_KEYS = (
    *(f"hdhive_{suffix}" for suffix in (
        "cookie",
        "auth",
        "cookie_monitor",
        "checkin",
        "auto_unlock_points_threshold",
    )),
    "self_service_" + "cookie_check_mode",
)

# Log performance safeguards
LOG_TAIL_LINES = 200
LOG_TAIL_MAX_BYTES = 2 * 1024 * 1024
LOG_FILE_MAX_BYTES = 50 * 1024 * 1024
LOG_FILE_TRIM_BYTES = 5 * 1024 * 1024
LOG_FILE_SIZE_CHECK_INTERVAL = 15
LOG_REFRESH_INTERVAL_DEFAULT = 10
# 日志保留天数（按时间清理，0 = 不按时间清理）；单文件大小另有 50MB 截断兜底
LOG_RETENTION_DAYS_DEFAULT = 15
TRANSFER_LOG_QUERY_MAX_LINES = 10000
TRANSFER_LOG_QUERY_MAX_BYTES = 64 * 1024 * 1024
TRANSFER_LOG_PAGE_SIZE_DEFAULT = 20


def _tail_file_lines(path: str, max_lines: int = LOG_TAIL_LINES, max_bytes: int = LOG_TAIL_MAX_BYTES) -> list:
    try:
        file_path = str(path or "")
        if not file_path or not os.path.exists(file_path):
            return []
        try:
            line_limit = max(1, int(max_lines or LOG_TAIL_LINES))
        except Exception:
            line_limit = LOG_TAIL_LINES
        try:
            byte_limit = max(1024, int(max_bytes or LOG_TAIL_MAX_BYTES))
        except Exception:
            byte_limit = LOG_TAIL_MAX_BYTES

        file_size = os.path.getsize(file_path)
        start = max(0, file_size - byte_limit)
        with open(file_path, "rb") as f:
            if start > 0:
                f.seek(start)
                f.readline()
            raw = f.read()
        lines = raw.decode("utf-8", errors="replace").splitlines()
        return lines[-line_limit:]
    except Exception:
        return []


def _file_log_cache_key(path: str, max_lines: int = LOG_TAIL_LINES, max_bytes: int = LOG_TAIL_MAX_BYTES) -> str:
    try:
        st = os.stat(path)
        return f"{int(st.st_mtime)}:{st.st_size}:{max_lines}:{max_bytes}"
    except Exception:
        return f"missing:{max_lines}:{max_bytes}"


SELF_SERVICE_RESULT_TTL_SECONDS = None
SELF_SERVICE_RESULT_MAX_ITEMS = 200
SELF_SERVICE_RECENT_DISPLAY_LIMIT = 8
SELF_SERVICE_PUBLIC_EMBY_AUTH_TTL_SECONDS = 24 * 60 * 60
TMDB_SEARCH_CACHE_TTL_SECONDS = 1800
TMDB_TV_DETAIL_CACHE_TTL_SECONDS = 6 * 60 * 60
WATCH_CALENDAR_CACHE_TTL_SECONDS = 5 * 60
OPEN_API_RESOURCES_CACHE_TTL_SECONDS = 24 * 60 * 60
OPEN_API_RESOURCES_NEGATIVE_CACHE_TTL_SECONDS = 2 * 60 * 60
HDHIVE_UNLOCK_RESULT_CACHE_TTL_SECONDS = 2 * 60 * 60
HDHIVE_UNLOCK_INFLIGHT_WAIT_SECONDS = 180
SELF_SERVICE_OPEN_API_SEARCH_CACHE_TTL_SECONDS = 6 * 60 * 60
SELF_SERVICE_OPEN_API_SEARCH_MISS_CACHE_TTL_SECONDS = 5 * 60
RELAY_BRIDGE_RESOURCE_META_CACHE_TTL_SECONDS = 24 * 60 * 60
RELAY_BRIDGE_115_SHARE_TITLE_CACHE_TTL_SECONDS = 24 * 60 * 60
RELAY_BRIDGE_115_SHARE_TITLE_NEGATIVE_CACHE_TTL_SECONDS = 5 * 60
RELAY_BRIDGE_115_SHARE_TITLE_LOOKUP_TIMEOUT_SECONDS = 10
RELAY_BRIDGE_115_SHARE_TITLE_RENDER_LOOKUP_LIMIT = 4
_TMDB_SEARCH_CACHE_MAX_ITEMS = 1024
_TMDB_TV_DETAIL_CACHE_MAX_ITEMS = 512
_WATCH_CALENDAR_CACHE_MAX_ITEMS = 24
_OPEN_API_RESOURCES_CACHE_MAX_ITEMS = 2048
_OPEN_API_RESOURCES_NEGATIVE_CACHE_MAX_ITEMS = 2048
_HDHIVE_UNLOCK_RESULT_CACHE_MAX_ITEMS = 2048
_SELF_SERVICE_OPEN_API_SEARCH_CACHE_MAX_ITEMS = 1024
_RELAY_BRIDGE_RESOURCE_META_CACHE_MAX_ITEMS = 4096
_RELAY_BRIDGE_115_SHARE_TITLE_CACHE_MAX_ITEMS = 2048

_MESSAGE_QUEUE_LOCK = threading.Lock()
_SELF_SERVICE_RESULT_LOCK = threading.Lock()
_TMDB_SEARCH_CACHE_LOCK = threading.Lock()
_TMDB_TV_DETAIL_CACHE_LOCK = threading.Lock()
_WATCH_CALENDAR_CACHE_LOCK = threading.Lock()
_OPEN_API_RESOURCES_CACHE_LOCK = threading.Lock()
_OPEN_API_RESOURCES_NEGATIVE_CACHE_LOCK = threading.Lock()
_HDHIVE_UNLOCK_RESULT_CACHE_LOCK = threading.Lock()
_HDHIVE_UNLOCK_INFLIGHT_LOCK = threading.Lock()
_SELF_SERVICE_OPEN_API_SEARCH_CACHE_LOCK = threading.Lock()
_RELAY_BRIDGE_RESOURCE_META_CACHE_LOCK = threading.Lock()
_RELAY_BRIDGE_115_SHARE_TITLE_CACHE_LOCK = threading.Lock()
_EMBY_POSTER_PREVIEW_LOCK = threading.Lock()
_PUBLIC_RATE_LIMIT_LOCK = threading.Lock()
_EMBY_DUPLICATE_SCAN_LOCK = threading.Lock()
_EMBY_DUPLICATE_SCAN_THREAD = None
_EMBY_DUPLICATE_SCAN_STOP_EVENT = threading.Event()
_EMBY_ROLE_LOCALIZATION_LOCK = threading.Lock()
_EMBY_ROLE_LOCALIZATION_THREAD = None
_EMBY_ROLE_LOCALIZATION_STOP_EVENT = threading.Event()
_EMBY_ROLE_LOCALIZATION_FAILURES_LOCK = threading.Lock()
_EMBY_ROLE_LOCALIZATION_STATE = {
    "running": False,
    "last_status": "idle",
    "last_message": "",
    "last_run_at": "",
    "updated_at": 0,
    "summary": {},
}
_EMBY_SUBTITLE_CHECK_LOCK = threading.Lock()
_EMBY_SUBTITLE_CHECK_THREAD = None
_EMBY_SUBTITLE_CHECK_STOP_EVENT = threading.Event()
_EMBY_SUBTITLE_CHECK_STATE = {
    "running": False,
    "last_status": "idle",
    "last_message": "",
    "last_run_at": "",
    "updated_at": 0,
    "summary": {},
    "series_reports": [],
    "episode_reports": [],
}
_PUBLIC_RATE_LIMIT_CACHE = {}
_TMDB_SEARCH_CACHE = {}
_TMDB_TV_DETAIL_CACHE = {}
_WATCH_CALENDAR_CACHE = {}
_DRAMA_SUBSCRIPTIONS_CACHE = {}
_DRAMA_SUBSCRIPTIONS_CACHE_LOCK = threading.Lock()
# 杂项缓存（MP 订阅卡片 / TMDB 搜索候选）独立存放：_cache_set 超 max_items 会按 ts
# 全局裁剪整张表，混用共享 dict 时小 max_items 写入会把角标/海报缓存整体裁掉。
_DRAMA_MISC_CACHE = {}
_DRAMA_MISC_CACHE_LOCK = threading.Lock()
_DRAMA_POSTER_CACHE_FILE = os.path.join(CONFIG_DIR, 'drama_poster_cache.json')
_DRAMA_POSTER_CACHE_LOADED = False
_DRAMA_POSTER_CACHE_DIRTY = False
_DRAMA_POSTER_CACHE_LAST_SAVE = 0.0
_DRAMA_POSTER_PREFETCH_QUEUE = queue.Queue()
_DRAMA_POSTER_PREFETCH_PENDING = set()
_DRAMA_POSTER_PREFETCH_LOCK = threading.Lock()
_DRAMA_POSTER_PREFETCH_STARTED = False
_EMBY_STATUS_PREFETCH_QUEUE = queue.Queue()
_EMBY_STATUS_PREFETCH_PENDING = set()
_EMBY_STATUS_PREFETCH_LOCK = threading.Lock()
_EMBY_STATUS_PREFETCH_STARTED = False
# 集号空洞复核：已安排过短延时复核的角标缓存键，防止同一空洞反复触发复核打 Emby。
_EMBY_GAP_RECHECKED = set()
_EMBY_GAP_RECHECK_LOCK = threading.Lock()
_OPEN_API_RESOURCES_CACHE = {}
_OPEN_API_RESOURCES_NEGATIVE_CACHE = {}
_HDHIVE_UNLOCK_RESULT_CACHE = {}
_HDHIVE_UNLOCK_INFLIGHT = {}
_SELF_SERVICE_OPEN_API_SEARCH_CACHE = {}
_RELAY_BRIDGE_RESOURCE_META_CACHE = {}
_RELAY_BRIDGE_115_SHARE_TITLE_CACHE = {}
_RELAY_BRIDGE_115_SHARE_TITLE_INFLIGHT = set()
_RELAY_BRIDGE_115_SHARE_TITLE_CACHE_REV = 0
_HDHIVE_OPEN_API_RATE_LIMIT_LOCK = threading.Lock()
_HDHIVE_OPEN_API_RATE_LIMIT_CACHE = {}
_HDHIVE_OPEN_API_RATE_LIMIT_WINDOW_SECONDS = 60
_HDHIVE_OPEN_API_RATE_LIMIT_CODES = frozenset({
    "GLOBAL_RATE_LIMIT_EXCEEDED",
    "OPENAPI_COOLDOWN",
    "APP_RATE_LIMIT_EXCEEDED",
    "USER_RATE_LIMIT_EXCEEDED",
    "IP_COUNT_EXCEEDED",
    "RATE_LIMIT_EXCEEDED",
    "ENDPOINT_QUOTA_EXCEEDED",
    "QUOTA_EXCEEDED",
})
_HDHIVE_OPEN_API_BACKOFF_LOCK = threading.Lock()
_HDHIVE_OPEN_API_BACKOFF_CACHE = {}
_HDHIVE_OPEN_API_BACKOFF_MAX_SECONDS = 10 * 60
_HDHIVE_OPEN_API_TOKEN_LOCK = threading.Lock()
_HDHIVE_OPEN_API_RELAY_LOCK = threading.Lock()
_HDHIVE_SYMEDIA_BRIDGE_RELAY_LOCK = threading.Lock()
_HDHIVE_SYMEDIA_BRIDGE_TOKEN_LOCK = threading.Lock()
_HDHIVE_SYMEDIA_BRIDGE_TOKEN_CACHE = {}
_HDHIVE_SYMEDIA_BRIDGE_TOKEN_TTL_SECONDS = 20 * 60
_HDHIVE_OPEN_API_RELAY_PENDING_TTL_SECONDS = 10 * 60
_HDHIVE_OPEN_API_RELAY_MAX_PENDING = 200
_HDHIVE_OPEN_API_RELAY_MAX_CLIENTS = 1000
_HDHIVE_SYMEDIA_BRIDGE_RELAY_MAX_CLIENTS = 1000
_HDHIVE_UNLOCK_SHARED_CACHE_RECENT_REUSE_SECONDS = 7 * 24 * 60 * 60
_DANMU_AUTO_DOWNLOAD_CACHE_LOCK = threading.Lock()
_DANMU_AUTO_DOWNLOAD_SUCCESS_CACHE = {}
_DANMU_AUTO_DOWNLOAD_CACHE_MAX_ITEMS = 4096
_VERSION_CHECK_LOCK = threading.Lock()
_VERSION_CHECK_CACHE = {"expires_at": 0.0, "payload": None}
_VERSION_PATTERN = re.compile(r'v?(\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?)', re.IGNORECASE)
_HDHIVE_OPEN_API_RELAY_STATUS_CACHE_LOCK = threading.Lock()
_HDHIVE_OPEN_API_RELAY_STATUS_CACHE = {}


class EmbyTaskCancelled(Exception):
    pass

# Load environment variables from config/.env
try:
    load_dotenv(os.path.join(CONFIG_DIR, '.env'))
except Exception:
    pass

TELEGRAM_SESSION_NAME = "telegram_monitor" # This must match what telegram_monitor.py uses

@app.context_processor
def inject_version():
    return dict(
        version=VERSION,
        current_release=CURRENT_RELEASE_NOTES,
        release_history=RELEASE_HISTORY,
    )


from app.services.config_defaults import (
    HDHIVE_OPEN_API_RELAY_STATUS_INTERVAL_DEFAULT_MINUTES,
    HUANGGUO_BUILTIN_CATEGORY_URLS,
    HUANGGUO_CATEGORY_KEYS,
    HUANGGUO_CATEGORY_LABELS,
    _DRAMA_SHORT_DRAMA_KEYWORDS,
    _HDHIVE_OPEN_API_RATE_LIMIT_MAX_REQUESTS,
    _apply_huangguo_category_selection,
    _compose_calendar_blacklist_keywords,
    _default_danmu_auto_download_config,
    _default_emby_gap_fill_config,
    _default_emby_library_notify_config,
    _default_emby_role_localization_config,
    _default_emby_subtitle_check_config,
    _default_huangguo_ai_huanlian_config,
    _default_huangguo_ai_mogai_config,
    _default_huangguo_short_drama_config,
    _default_moviepilot_sync_config,
    _default_playback_proxy_config,
    _default_wxpusher_config,
    _emby_duplicate_source_rules_text,
    _emby_poster_path_mappings_text,
    _huangguo_category_key,
    _normalize_cron_expr,
    _normalize_danmu_auto_download_config,
    _normalize_emby_duplicate_source_rules,
    _normalize_emby_gap_fill_config,
    _normalize_emby_library_notify_config,
    _normalize_emby_poster_path_mappings,
    _normalize_emby_role_localization_config,
    _normalize_emby_role_localization_mode,
    _normalize_emby_subtitle_check_config,
    _normalize_hdhive_auto_unlock_max_points,
    _normalize_hdhive_open_api_relay_status_interval_minutes,
    _normalize_huangguo_ai_huanlian_config,
    _normalize_huangguo_ai_mogai_config,
    _normalize_huangguo_category_urls,
    _normalize_huangguo_config_by_key,
    _normalize_huangguo_enabled_categories,
    _normalize_huangguo_short_drama_config,
    _normalize_huangguo_source_config,
    _normalize_self_service_open_api_rate_limit_per_minute,
    _normalize_self_service_resource_provider,
    _normalize_self_service_storage_mode,
    _normalize_wxpusher_config,
    _parse_config_bool,
    _parse_csv_tokens,
    _parse_emby_library_ids,
    _parse_emby_path_prefixes,
    _parse_wxpusher_topic_ids,
    _sanitize_danmu_api_base_url,
    _self_service_request_type_to_media_type,
)

def _refresh_huangguo_runtime_paths(
    initial_cfg: dict,
    config_key: str,
    *,
    log_file: str = None,
    task_label: str = "黄果短剧",
    previous_paths=None,
) -> tuple[dict, tuple]:
    """Read current persisted settings and return only the latest save paths.

    A running task intentionally keeps its discovery/download limits from the
    initial snapshot.  Save directories are refreshed per episode so a web
    configuration change takes effect without waiting for the next scheduler
    run.
    """
    current_cfg = initial_cfg
    try:
        latest_config = load_config()
        latest_raw = (latest_config or {}).get(config_key)
        if isinstance(latest_raw, dict):
            current_cfg = _normalize_huangguo_config_by_key(latest_raw, config_key)
    except Exception:
        # A transient config read failure should not interrupt an active run.
        current_cfg = initial_cfg

    paths = current_cfg.get("category_save_paths") if isinstance(current_cfg, dict) else None
    path_signature = (
        str(current_cfg.get("save_path") or "").strip(),
        tuple(sorted((paths or {}).items())) if isinstance(paths, dict) else (),
    )
    if previous_paths is not None and path_signature != previous_paths:
        _append_huangguo_short_drama_log(
            "INFO", f"{task_label}保存目录已更新", file_path=log_file,
            save_path=path_signature[0], category_save_paths=dict(paths or {}),
        )
    return current_cfg, path_signature


def _apply_drama_calendar_default_migration(drama_cfg: dict) -> None:
    """旧版默认值一次性迁移（2026-10-20）：追剧来源统一新默认。

    只对「仍等于旧版默认值、说明用户没动过」的字段生效，手动改过的字段不碰。
    - post_url 为空且 home_url 仍是旧默认首页 -> 填两个固定文章地址
    - mp_ranking_air_statuses 仍是旧默认 airing,upcoming -> 清空（不过滤）
    """
    # 历史默认域名迁移已清理，不再硬编码私有博客地址
    if str(drama_cfg.get("mp_ranking_air_statuses") or "").strip() == "airing,upcoming":
        drama_cfg["mp_ranking_air_statuses"] = ""


_LOAD_CONFIG_CACHE_LOCK = threading.Lock()
_LOAD_CONFIG_CACHE = {"signature": None, "config": None}


def load_config():
    """带 mtime 缓存的配置读取：config.json 未变时直接返回上次解析结果的深拷贝。

    后台有 ~10 个调度/轮询线程每 2~5 秒调用一次本函数，此前每次都整文件读盘 +
    json 解析 + 构建巨大默认配置，造成持续的磁盘 IO 与 CPU 浪费。
    环境变量覆盖在进程生命周期内是静态的，save_config 落盘后 mtime/size 必变，
    因此按 (mtime_ns, size) 签名缓存是安全的。
    """
    try:
        st = os.stat(CONFIG_FILE)
        signature = (st.st_mtime_ns, st.st_size)
    except Exception:
        signature = ("missing",)
    with _LOAD_CONFIG_CACHE_LOCK:
        cached = _LOAD_CONFIG_CACHE.get("config")
        if cached is not None and _LOAD_CONFIG_CACHE.get("signature") == signature:
            try:
                return copy.deepcopy(cached)
            except Exception:
                pass
    config = _load_config_uncached()
    try:
        cached_copy = copy.deepcopy(config)
    except Exception:
        cached_copy = None
    if cached_copy is not None:
        with _LOAD_CONFIG_CACHE_LOCK:
            _LOAD_CONFIG_CACHE["signature"] = signature
            _LOAD_CONFIG_CACHE["config"] = cached_copy
    return config


def invalidate_load_config_cache():
    """保存配置后主动失效缓存（兜底，正常靠 mtime 签名即可感知变化）。"""
    with _LOAD_CONFIG_CACHE_LOCK:
        _LOAD_CONFIG_CACHE["signature"] = None
        _LOAD_CONFIG_CACHE["config"] = None


def _load_config_uncached():
    """Loads configuration from config.json with environment variable overrides."""
    from app.services.config_loader import load_config_uncached
    return load_config_uncached(sys.modules[__name__])


def _normalize_proxy_scope(scope: Optional[str]) -> str:
    return _shared_normalize_proxy_scope(scope)


def _proxy_scope_label(scope: Optional[str]) -> str:
    normalized = _normalize_proxy_scope(scope)
    labels = {
        "telegram": "Telegram 代理",
        "service": "HDHive / TMDB 代理",
        "downloader": "下载器代理",
    }
    return labels.get(normalized, "代理")


def _empty_proxy_scope_config() -> dict:
    return {
        "addr": "",
        "port": "",
        "username": "",
        "password": "",
    }


def _ensure_proxy_config_structure(config: dict) -> dict:
    if not isinstance(config, dict):
        return {
            "telegram": _empty_proxy_scope_config(),
            "service": _empty_proxy_scope_config(),
            "downloader": _empty_proxy_scope_config(),
        }

    proxy_cfg = config.get("proxy", {})
    if not isinstance(proxy_cfg, dict):
        proxy_cfg = {}

    legacy_keys = {"addr", "port", "username", "password"}
    if legacy_keys & set(proxy_cfg.keys()):
        legacy_proxy = _sanitize_proxy_scope_config(proxy_cfg)
        normalized = {
            "telegram": dict(legacy_proxy),
            "service": dict(legacy_proxy),
            "downloader": _empty_proxy_scope_config(),
        }
        config["proxy"] = normalized
        return normalized

    normalized = {
        "telegram": _empty_proxy_scope_config(),
        "service": _empty_proxy_scope_config(),
        "downloader": _empty_proxy_scope_config(),
    }
    for scope in ("telegram", "service", "downloader"):
        scope_cfg = proxy_cfg.get(scope)
        if not isinstance(scope_cfg, dict):
            continue
        normalized[scope] = _sanitize_proxy_scope_config(scope_cfg)
    config["proxy"] = normalized
    return normalized


def _get_proxy_scope_config(config: Optional[dict] = None, scope: Optional[str] = None) -> dict:
    cfg = config if isinstance(config, dict) else load_config()
    if isinstance(cfg, dict):
        proxy_cfg = _ensure_proxy_config_structure(cfg)
    else:
        proxy_cfg = {}
    normalized_scope = _normalize_proxy_scope(scope)
    scoped_cfg = proxy_cfg.get(normalized_scope, {})
    return _sanitize_proxy_scope_config(scoped_cfg)


def _set_proxy_scope(config: dict, scope: Optional[str], *, addr: str = "", port: str = "", username: str = "", password: str = "") -> str:
    proxy_cfg = _ensure_proxy_config_structure(config)
    normalized_scope = _normalize_proxy_scope(scope)
    proxy_cfg[normalized_scope] = {
        "addr": str(addr or "").strip(),
        "port": str(port or "").strip(),
        "username": str(username or "").strip(),
        "password": str(password or "").strip(),
    }
    config["proxy"] = proxy_cfg
    return normalized_scope


def _clear_proxy_scope(config: dict, scope: Optional[str]) -> str:
    proxy_cfg = _ensure_proxy_config_structure(config)
    normalized_scope = _normalize_proxy_scope(scope)
    proxy_cfg[normalized_scope] = _empty_proxy_scope_config()
    config["proxy"] = proxy_cfg
    return normalized_scope


def _build_proxy_url_from_config(config: Optional[dict] = None, scope: Optional[str] = None) -> Optional[str]:
    proxy_cfg = _get_proxy_scope_config(config, scope)
    return _build_proxy_url_from_scope_cfg(proxy_cfg)


def _build_requests_proxies(config: Optional[dict] = None, scope: Optional[str] = None) -> Optional[dict]:
    proxy_cfg = _get_proxy_scope_config(config, scope)
    return _build_requests_proxies_from_scope_cfg(proxy_cfg)


def _build_telethon_proxy_from_config(config: Optional[dict] = None) -> Optional[tuple]:
    proxy_cfg = _get_proxy_scope_config(config, "telegram")
    return _build_telethon_proxy_from_scope_cfg(proxy_cfg)


def _requests_request(method: str, url: str, *, config: Optional[dict] = None, proxy_scope: Optional[str] = None, session=None, **kwargs):
    return _shared_requests_request(
        method,
        url,
        config=config,
        proxy_scope=proxy_scope,
        session=session,
        proxies_resolver=_build_requests_proxies,
        **kwargs,
    )


def _requests_get(url: str, *, config: Optional[dict] = None, proxy_scope: Optional[str] = None, **kwargs):
    return _requests_request("GET", url, config=config, proxy_scope=proxy_scope, **kwargs)


def _requests_post(url: str, *, config: Optional[dict] = None, proxy_scope: Optional[str] = None, **kwargs):
    return _requests_request("POST", url, config=config, proxy_scope=proxy_scope, **kwargs)


def _extract_version_candidate(value) -> str:
    if value is None:
        return ""
    if isinstance(value, dict):
        for key in ("latest_version", "version", "tag_name", "name"):
            candidate = _extract_version_candidate(value.get(key))
            if candidate:
                return candidate
        return ""
    text = str(value or "").strip()
    if not text:
        return ""
    match = _VERSION_PATTERN.search(text)
    if match:
        return match.group(1).strip()
    return text[1:].strip() if text.lower().startswith("v") else text


def _version_key(version: str) -> tuple:
    candidate = _extract_version_candidate(version)
    if not candidate:
        return ()
    main = re.split(r'[-+]', candidate, maxsplit=1)[0]
    parts = main.split(".")
    if len(parts) < 3:
        return ()
    numbers = []
    for part in parts[:4]:
        match = re.match(r'\d+', part)
        if not match:
            return ()
        numbers.append(int(match.group(0)))
    while len(numbers) < 4:
        numbers.append(0)
    return tuple(numbers)


def _compare_versions(left: str, right: str) -> int:
    left_key = _version_key(left)
    right_key = _version_key(right)
    if not left_key or not right_key:
        return 0
    if left_key == right_key:
        return 0
    return 1 if left_key > right_key else -1


def _version_check_disabled() -> bool:
    raw = os.environ.get("TG_VERSION_CHECK_DISABLED") or os.environ.get("VERSION_CHECK_DISABLED") or ""
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _version_check_sources() -> list:
    sources = ["github_release", "docker", "github_raw"]
    raw = (os.environ.get("TG_VERSION_CHECK_SOURCES") or "").strip()
    if raw:
        sources = [item.strip().lower() for item in re.split(r'[\s,]+', raw) if item.strip()]
    if (os.environ.get("TG_VERSION_CHECK_URL") or "").strip() and "custom" not in sources:
        sources.insert(0, "custom")
    return sources


def _fetch_version_url(url: str, config: Optional[dict] = None, timeout: Optional[int] = None):
    headers = {
        "Accept": "application/json,text/plain,*/*",
        "User-Agent": f"tg-file-monitor/{VERSION}",
    }
    resp = _requests_get(
        url,
        config=config,
        proxy_scope="service",
        timeout=timeout or VERSION_CHECK_TIMEOUT_SECONDS,
        headers=headers,
    )
    if getattr(resp, "status_code", 0) >= 400:
        return None, f"HTTP {resp.status_code}"
    try:
        return resp.json(), ""
    except Exception:
        return getattr(resp, "text", "") or "", ""


def _read_version_from_custom_url(config: Optional[dict] = None) -> tuple:
    url = (os.environ.get("TG_VERSION_CHECK_URL") or "").strip()
    if not url:
        return None, "未配置自定义版本地址"
    data, err = _fetch_version_url(url, config=config)
    if err:
        return None, err
    version = _extract_version_candidate(data)
    if not version:
        return None, "自定义版本地址未返回版本号"
    return {
        "latest_version": version,
        "source": "custom",
        "detail_url": url,
    }, ""


def _read_version_from_github_release(config: Optional[dict] = None) -> tuple:
    repo = (os.environ.get("TG_VERSION_CHECK_GITHUB_REPO") or VERSION_CHECK_DEFAULT_GITHUB_REPO).strip()
    if not repo or "/" not in repo:
        return None, "GitHub 仓库配置无效"
    url = f"https://api.github.com/repos/{repo}/releases/latest"
    data, err = _fetch_version_url(url, config=config)
    if err:
        return None, err
    version = _extract_version_candidate(data)
    if not version:
        return None, "GitHub Release 未返回版本号"
    detail_url = data.get("html_url") if isinstance(data, dict) else ""
    return {
        "latest_version": version,
        "source": "github_release",
        "detail_url": detail_url or f"https://github.com/{repo}/releases",
    }, ""


def _read_version_from_docker_tags(config: Optional[dict] = None) -> tuple:
    repo = (os.environ.get("TG_VERSION_CHECK_DOCKER_REPO") or VERSION_CHECK_DEFAULT_DOCKER_REPO).strip()
    if not repo or "/" not in repo:
        return None, "Docker 仓库配置无效"
    url = f"https://hub.docker.com/v2/repositories/{repo}/tags?page_size=100"
    data, err = _fetch_version_url(url, config=config)
    if err:
        return None, err
    results = data.get("results") if isinstance(data, dict) else []
    candidates = []
    for item in results or []:
        tag_name = item.get("name") if isinstance(item, dict) else item
        version = _extract_version_candidate(tag_name)
        if version and _version_key(version):
            candidates.append(version)
    if not candidates:
        return None, "Docker Tags 未找到版本号"
    latest = max(candidates, key=_version_key)
    return {
        "latest_version": latest,
        "source": "docker",
        "detail_url": f"https://hub.docker.com/r/{repo}/tags",
    }, ""


def _read_version_from_github_raw(config: Optional[dict] = None) -> tuple:
    repo = (os.environ.get("TG_VERSION_CHECK_GITHUB_REPO") or VERSION_CHECK_DEFAULT_GITHUB_REPO).strip()
    if not repo or "/" not in repo:
        return None, "GitHub 仓库配置无效"
    raw_branch = (os.environ.get("TG_VERSION_CHECK_GITHUB_BRANCH") or "").strip()
    branches = [raw_branch] if raw_branch else ["main", "master"]
    last_err = ""
    for branch in branches:
        url = f"https://raw.githubusercontent.com/{repo}/{branch}/app/app.py"
        data, err = _fetch_version_url(url, config=config)
        if err:
            last_err = err
            continue
        text = data if isinstance(data, str) else json.dumps(data, ensure_ascii=False)
        match = re.search(r'^VERSION\s*=\s*[\'"]([^\'"]+)[\'"]', text, flags=re.MULTILINE)
        version = _extract_version_candidate(match.group(1) if match else text)
        if version and _version_key(version):
            return {
                "latest_version": version,
                "source": "github_raw",
                "detail_url": f"https://github.com/{repo}",
            }, ""
        last_err = "源码版本文件未找到 VERSION"
    return None, last_err or "GitHub 源码版本读取失败"


def _fetch_latest_version_info(config: Optional[dict] = None) -> dict:
    readers = {
        "custom": _read_version_from_custom_url,
        "github_release": _read_version_from_github_release,
        "docker": _read_version_from_docker_tags,
        "github_raw": _read_version_from_github_raw,
    }
    candidates = []
    errors = []

    episode_name_re = re.compile(
        r"^(?P<title>.+?)\s*(?:[-–—_]\s*)?第\s*0*(?P<number>\d{1,4})\s*集"
        r"(?:\s*\[[^\]]+\])?\s*$",
        re.IGNORECASE,
    )
    for source in _version_check_sources():
        reader = readers.get(source)
        if not reader:
            continue
        try:
            info, err = reader(config=config)
        except requests.RequestException as exc:
            info, err = None, str(exc)
        except Exception as exc:
            info, err = None, str(exc)
        if info and _version_key(info.get("latest_version")):
            candidates.append(info)
        elif err:
            errors.append(f"{source}: {err}")
    if not candidates:
        return {
            "latest_version": "",
            "source": "",
            "detail_url": "",
            "error": "；".join(errors[:3]) or "未找到可用的版本检查源",
        }
    latest = max(candidates, key=lambda item: _version_key(item.get("latest_version")))
    latest["candidates"] = [
        {"source": item.get("source", ""), "version": item.get("latest_version", "")}
        for item in candidates
    ]
    return latest


def _build_version_check_payload(latest_info: Optional[dict] = None, *, current_version: Optional[str] = None) -> dict:
    current = _extract_version_candidate(current_version or VERSION) or (current_version or VERSION)
    info = latest_info if isinstance(latest_info, dict) else {}
    latest = _extract_version_candidate(info.get("latest_version")) if info else ""
    update_available = bool(latest and _compare_versions(current, latest) < 0)
    success = bool(latest)
    if update_available:
        message = f"发现新版本 v{latest}，当前版本 v{current}，建议更新。"
    elif success:
        message = f"当前版本 v{current} 已是最新或高于已发布版本。"
    else:
        message = info.get("error") or "暂时无法检查最新版本。"
    return {
        "success": success,
        "current_version": current,
        "latest_version": latest,
        "update_available": update_available,
        "source": info.get("source") or "",
        "detail_url": info.get("detail_url") or "",
        "message": message,
        "checked_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        "error": "" if success else (info.get("error") or message),
    }


def _get_version_check_result(force: bool = False) -> dict:
    now = time.time()
    with _VERSION_CHECK_LOCK:
        cached = _VERSION_CHECK_CACHE.get("payload")
        expires_at = float(_VERSION_CHECK_CACHE.get("expires_at") or 0)
        if not force and cached and expires_at > now:
            return copy.deepcopy(cached)

    if _version_check_disabled():
        payload = {
            "success": False,
            "current_version": _extract_version_candidate(VERSION) or VERSION,
            "latest_version": "",
            "update_available": False,
            "source": "",
            "detail_url": "",
            "message": "版本检查已关闭。",
            "checked_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
            "error": "disabled",
        }
    else:
        config = load_config()
        payload = _build_version_check_payload(_fetch_latest_version_info(config=config))

    with _VERSION_CHECK_LOCK:
        _VERSION_CHECK_CACHE["payload"] = copy.deepcopy(payload)
        _VERSION_CHECK_CACHE["expires_at"] = now + VERSION_CHECK_TTL_SECONDS
    return payload


def _build_tmdb_proxy_env(config: Optional[dict] = None) -> dict:
    env = os.environ.copy()
    proxy_url = _build_proxy_url_from_config(config, "service")
    if proxy_url:
        env["DRAMA_TMDB_PROXY_URL"] = proxy_url
    else:
        env.pop("DRAMA_TMDB_PROXY_URL", None)
    return env


def _atomic_write_json(path: str, data: dict, *, indent: int = 4) -> None:
    _config_utils.atomic_write_json(path, data, indent=indent)


def save_config(config):
    """Saves configuration to config.json."""
    if isinstance(config, dict):
        for legacy_key in HDHIVE_LEGACY_CONFIG_KEYS:
            config.pop(legacy_key, None)
    _atomic_write_json(CONFIG_FILE, config, indent=4)
    invalidate_load_config_cache()


def _parse_env_files(raw_env_files: str):
    if not raw_env_files:
        return []
    result = []
    for p in re.split(r'[\n,]+', raw_env_files):
        item = (p or '').strip()
        if item:
            result.append(item)
    return result


def _parse_env_keys(raw_env_key: str):
    return _drama_env_utils.parse_env_keys(raw_env_key)


DRAMA_SOURCE_CHOICES = (
    'calendar',
    'maoyan',
    'maoyan_web_movie',
    'douban',
    'douban_asia',
    'douban_domestic',
    'douban_variety',
    'douban_animation',
    'mp_ranking',
    'all',
)


# Drama calendar, MoviePilot sync/gap-download, and TMDB matching service.
# (extracted to app/services/drama_calendar_service.py; re-exported here for compatibility).
from app.services.drama_calendar_service import (
    _normalize_drama_sources,
    _drama_sources_csv,
    _parse_drama_form_int,
    _drama_linkage_cfg_from_form,
    _load_drama_calendar_state,
    _save_drama_calendar_state,
    _merge_regex_values,
    _label_for_source_tag,
    _short_source_label,
    _is_custom_source_tag,
    _normalize_custom_source_tag,
    _default_tv_channel_filters,
    _collect_state_source_norms,
    _load_tv_filters_source_map_from_state,
    _apply_tv_filters_source_norms,
    _backfill_tv_filters_source_titles_from_map,
    _build_tv_filters_edit_view,
    _build_drama_library_merged_view,
    _collect_removed_titles,
    _collect_added_titles,
    _normalize_moviepilot_base_url,
    _resolve_moviepilot_sync_runtime,
    _moviepilot_torrent_episode_coverage,
    _moviepilot_normalize_media_title,
    _moviepilot_acceptable_titles,
    _moviepilot_tmdb_enriched_titles,
    _moviepilot_tmdb_accepted_years,
    _moviepilot_tmdb_season_episode_count,
    _moviepilot_pack_file_selection_enabled,
    _moviepilot_identity_label,
    _moviepilot_filter_identity,
    MOVIEPILOT_DOWNLOADER_DEFAULT,
    _moviepilot_search_and_download_missing_episodes,
    MOVIEPILOT_PACK_VIDEO_EXTS,
    _MOVIEPILOT_PACK_EPISODE_RE,
    _moviepilot_pack_normalize_name,
    _moviepilot_pack_names_match,
    _moviepilot_pack_file_episode,
    _moviepilot_qb_downloader_config,
    _moviepilot_pack_file_selection_worker,
    _moviepilot_maybe_start_pack_file_selection,
    _moviepilot_parse_speed_kbps,
    _track_moviepilot_gap_download,
    _moviepilot_stall_watchdog,
    _is_moviepilot_tv_type,
    _is_moviepilot_media_type,
    _sync_added_titles_to_moviepilot,
    _sync_removed_titles_to_moviepilot,
    _ensure_custom_tv_titles_kept,
    _clear_drama_calendar_tv_filters,
    _estimate_drama_run_timeout,
    _decode_subprocess_output,
    _summarize_drama_output_lines,
    _extract_drama_count,
    _build_drama_summary_items,
    _append_drama_calendar_log,
    _reset_drama_calendar_log,
    _prune_tv_filters_finished_titles,
    _read_drama_calendar_log_lines,
    _drama_calendar_log_cache_key,
    _run_drama_calendar_update,
    _run_drama_calendar_source_map,
)


def _normalize_douban_collection_url(raw_url: str, fallback_url: str = 'https://m.douban.com/subject_collection/tv_american') -> str:
    return _drama_env_utils.normalize_douban_collection_url(raw_url, fallback_url=fallback_url)


def _strip_env_quotes(v: str) -> str:
    return _drama_env_utils.strip_env_quotes(v)


def _detect_env_quote_style(v: str) -> str:
    return _drama_env_utils.detect_env_quote_style(v)


def _format_env_value(value: str, style: str) -> str:
    return _drama_env_utils.format_env_value(value, style)


def _extract_env_value_by_key(env_content: str, key: str) -> str:
    return _drama_env_utils.extract_env_value_by_key(env_content, key)


def _normalize_title_for_match(title: str) -> str:
    return _drama_env_utils.normalize_title_for_match(title)


_SEASON_TOKEN_RE = re.compile(
    r'(?:\bS(?:eason)?\s*0*(\d{1,2})\b)|(?:第\s*([一二三四五六七八九十百零两0-9]{1,3})\s*季)',
    re.IGNORECASE,
)
_SEASON_RANGE_RE = re.compile(
    r'(?:\bS(?:eason)?\s*0*(\d{1,2})\s*[-~–—〜～至到]\s*(?:S(?:eason)?\s*)?0*(\d{1,2})\b)'
    r'|(?:第\s*([一二三四五六七八九十百零两0-9]{1,3})\s*[-~–—〜～至到]\s*([一二三四五六七八九十百零两0-9]{1,3})\s*季)',
    re.IGNORECASE,
)
_SEASON_PLAIN_RANGE_WITH_SUFFIX_RE = re.compile(
    r'(?<![0-9Ee])(\d{1,2})\s*[-~–—〜～至到]\s*(\d{1,2})\s*季',
    re.IGNORECASE,
)
_SEASON_ZH_RANGE_WITH_SUFFIX_RE = re.compile(
    r'([一二三四五六七八九十百零两0-9]{1,3})\s*[-~–—〜～至到]\s*([一二三四五六七八九十百零两0-9]{1,3})\s*季',
    re.IGNORECASE,
)
_SEASON_TOTAL_RE = re.compile(
    r'(?:全\s*([一二三四五六七八九十百零两0-9]{1,3})\s*季)'
    r'|(?:([一二三四五六七八九十百零两0-9]{1,3})\s*季\s*全)',
    re.IGNORECASE,
)
_SEASON_OPEN_RANGE_RE = re.compile(
    r'\bS(?:eason)?\s*0*(\d{1,2})\s*[-~–—〜～至到]\s*S(?:eason)?\s*(?:完结(?:季)?|全(?:季|集|部)?|END|FINAL)',
    re.IGNORECASE,
)
_SEASON_PLAIN_RANGE_RE = re.compile(r'(?<![0-9Ee])(\d{1,2})\s*[-~–—〜～至到]\s*(\d{1,2})(?!\d)')
_SEASON_PLAIN_TOKEN_RE = re.compile(r'(?<![0-9Ee])(\d{1,2})(?!\d)')
_SEASON_RELAXED_RE = re.compile(
    r'(?<![A-Za-z])S(?:eason)?\s*0*(\d{1,2})(?=[^0-9]|$)',
    re.IGNORECASE,
)
_SEASON_EP_RE = re.compile(
    r'S(?:eason)?\s*0*(\d{1,2})\s*[^0-9A-Za-z]*\s*E\s*\d{1,3}',
    re.IGNORECASE,
)
_EPISODE_TOKEN_RE = re.compile(
    r'(?:\bE(?:pisode)?\s*0*(\d{1,4})\b)|(?:第\s*([0-9]{1,4})\s*集)',
    re.IGNORECASE,
)


def _chinese_numeral_to_int(text: str) -> Optional[int]:
    if not text:
        return None
    text = str(text).strip()
    if not text:
        return None
    if text.isdigit():
        try:
            return int(text)
        except Exception:
            return None
    num_map = {'零': 0, '一': 1, '二': 2, '两': 2, '三': 3, '四': 4, '五': 5, '六': 6, '七': 7, '八': 8, '九': 9}
    total = 0
    num = 0
    for ch in text:
        if ch in num_map:
            num = num_map[ch]
        elif ch == '十':
            if num == 0:
                num = 1
            total += num * 10
            num = 0
        elif ch == '百':
            if num == 0:
                num = 1
            total += num * 100
            num = 0
    total += num
    return total if total > 0 else None


def _coerce_season_int(value) -> Optional[int]:
    try:
        num = int(value)
    except Exception:
        return None
    if 1 <= num <= 99:
        return num
    return None


def _coerce_episode_int(value) -> Optional[int]:
    try:
        num = int(value)
    except Exception:
        return None
    if 1 <= num <= 5000:
        return num
    return None


def _extract_episode_index_from_name(text: str) -> Optional[int]:
    raw = str(text or "").strip()
    if not raw:
        return None
    match = _EPISODE_TOKEN_RE.search(raw)
    if not match:
        return None
    return _coerce_episode_int(match.group(1) or match.group(2))


def _extract_season_candidates(text: str) -> list:
    raw = (text or '').strip()
    if not raw:
        return []
    found = []
    seen = set()

    def _add(val: Optional[int]) -> None:
        if not isinstance(val, int):
            return
        if val <= 0 or val > 99:
            return
        if val in seen:
            return
        seen.add(val)
        found.append(val)

    for match in _SEASON_RANGE_RE.finditer(raw):
        s_start = match.group(1)
        s_end = match.group(2)
        zh_start = match.group(3)
        zh_end = match.group(4)
        if s_start and s_end:
            start = _coerce_season_int(s_start)
            end = _coerce_season_int(s_end)
        else:
            start = _coerce_season_int(_chinese_numeral_to_int(zh_start))
            end = _coerce_season_int(_chinese_numeral_to_int(zh_end))
        if not start or not end:
            continue
        low, high = (start, end) if start <= end else (end, start)
        for val in range(low, high + 1):
            _add(val)

    for match in _SEASON_PLAIN_RANGE_WITH_SUFFIX_RE.finditer(raw):
        start = _coerce_season_int(match.group(1))
        end = _coerce_season_int(match.group(2))
        if not start or not end:
            continue
        low, high = (start, end) if start <= end else (end, start)
        for val in range(low, high + 1):
            _add(val)

    for match in _SEASON_ZH_RANGE_WITH_SUFFIX_RE.finditer(raw):
        start = _coerce_season_int(_chinese_numeral_to_int(match.group(1)))
        end = _coerce_season_int(_chinese_numeral_to_int(match.group(2)))
        if not start or not end:
            continue
        low, high = (start, end) if start <= end else (end, start)
        for val in range(low, high + 1):
            _add(val)

    for match in _SEASON_TOKEN_RE.finditer(raw):
        s_token = match.group(1)
        zh_token = match.group(2)
        if s_token:
            _add(_coerce_season_int(s_token))
            continue
        if zh_token:
            _add(_coerce_season_int(_chinese_numeral_to_int(zh_token)))

    for match in _SEASON_TOTAL_RE.finditer(raw):
        token = match.group(1) or match.group(2)
        total = _coerce_season_int(token)
        if not total and token:
            total = _coerce_season_int(_chinese_numeral_to_int(token))
        if not total:
            continue
        for val in range(1, total + 1):
            _add(val)

    if not found:
        for match in _SEASON_EP_RE.finditer(raw):
            _add(_coerce_season_int(match.group(1)))
    if not found:
        for match in _SEASON_RELAXED_RE.finditer(raw):
            _add(_coerce_season_int(match.group(1)))

    return found


def _parse_season_input(raw) -> list:
    if raw is None:
        return []
    if isinstance(raw, (list, tuple, set)):
        raw_str = " ".join([str(x) for x in raw if x is not None])
    else:
        raw_str = str(raw)
    raw_str = raw_str.strip()
    if not raw_str:
        return []
    found = []
    seen = set()

    def _add(val) -> None:
        val = _coerce_season_int(val)
        if not val:
            return
        if val in seen:
            return
        seen.add(val)
        found.append(val)

    for match in _SEASON_PLAIN_RANGE_RE.finditer(raw_str):
        start = _coerce_season_int(match.group(1))
        end = _coerce_season_int(match.group(2))
        if not start or not end:
            continue
        low, high = (start, end) if start <= end else (end, start)
        for val in range(low, high + 1):
            _add(val)

    for val in _extract_season_candidates(raw_str):
        _add(val)

    for match in _SEASON_PLAIN_TOKEN_RE.finditer(raw_str):
        _add(match.group(1))

    return found


def _format_season_label(seasons: list) -> str:
    if not seasons:
        return ""
    seen = set()
    labels = []
    for val in seasons:
        try:
            num = int(val)
        except Exception:
            continue
        if num <= 0:
            continue
        if num in seen:
            continue
        seen.add(num)
        labels.append(f"S{num:02d}")
    return "/".join(labels)


def _extract_season_request(text: str) -> Optional[int]:
    raw = (text or '').strip()
    if not raw:
        return None
    for match in _SEASON_TOKEN_RE.finditer(raw):
        s_token = match.group(1)
        zh_token = match.group(2)
        if s_token:
            try:
                return int(s_token)
            except Exception:
                continue
        if zh_token:
            val = _chinese_numeral_to_int(zh_token)
            if val:
                return val
    return None


def _strip_season_tokens(text: str) -> str:
    raw = (text or '').strip()
    if not raw:
        return ""
    cleaned = _SEASON_TOKEN_RE.sub(' ', raw)
    cleaned = re.sub(r'\s+', ' ', cleaned).strip()
    return cleaned


def _resource_match_season(item: dict, season: int) -> Optional[bool]:
    if not isinstance(season, int) or season <= 0:
        return None
    if not isinstance(item, dict):
        return None
    season_values = set()
    season_fields = ("season", "season_number", "season_num")
    for key in season_fields:
        if key not in item:
            continue
        val = item.get(key)
        if isinstance(val, (list, tuple, set)):
            for entry in val:
                entry_season = _coerce_season_int(entry)
                if entry_season:
                    season_values.add(entry_season)
                elif isinstance(entry, str):
                    season_values.update(_extract_season_candidates(entry))
        else:
            entry_season = _coerce_season_int(val)
            if entry_season:
                season_values.add(entry_season)
            elif isinstance(val, str):
                season_values.update(_extract_season_candidates(val))

    text_bits = []
    for key in ("title", "name", "resource_title", "resource_name", "subtitle", "release_name", "description"):
        val = item.get(key)
        if val:
            if isinstance(val, (list, tuple, set)):
                text_bits.extend([str(x) for x in val if x])
            else:
                text_bits.append(str(val))

    def _collect_text_strings(obj, out: list, *, max_items: int = 200, depth: int = 3) -> None:
        if len(out) >= max_items or depth < 0:
            return
        if obj is None:
            return
        if isinstance(obj, str):
            if obj:
                out.append(obj)
            return
        if isinstance(obj, (list, tuple, set)):
            for entry in obj:
                if len(out) >= max_items:
                    break
                _collect_text_strings(entry, out, max_items=max_items, depth=depth - 1)
            return
        if isinstance(obj, dict):
            for entry in obj.values():
                if len(out) >= max_items:
                    break
                _collect_text_strings(entry, out, max_items=max_items, depth=depth - 1)
            return

    if not text_bits:
        _collect_text_strings(item, text_bits)
    else:
        extra_text_bits = []
        _collect_text_strings(item, extra_text_bits)
        if extra_text_bits:
            text_bits.extend(extra_text_bits)

    if text_bits:
        joined_text = " ".join(text_bits)
        season_values.update(_extract_season_candidates(joined_text))
    else:
        joined_text = ""

    if season in season_values:
        return True

    if season_values:
        for match in _SEASON_OPEN_RANGE_RE.finditer(joined_text):
            start = _coerce_season_int(match.group(1))
            if start and season >= start:
                # Open-ended pack marker (for example: S01-S完结季): treat as
                # unknown coverage instead of a hard mismatch.
                return None
        return False

    if not season_values:
        return None
    return False


def _resource_match_seasons(item: dict, seasons: list) -> Optional[bool]:
    if not seasons:
        return None
    season_list = [s for s in seasons if isinstance(s, int) and s > 0]
    if not season_list:
        return None
    saw_false = False
    for season in season_list:
        res = _resource_match_season(item, season)
        if res is True:
            return True
        if res is False:
            saw_false = True
    if saw_false:
        return False
    return None


def _resource_has_season_info(item: dict) -> bool:
    if not isinstance(item, dict):
        return False
    season_fields = ("season", "season_number", "season_num")
    for key in season_fields:
        if key not in item:
            continue
        val = item.get(key)
        if isinstance(val, (list, tuple, set)):
            for entry in val:
                if _coerce_season_int(entry):
                    return True
                if isinstance(entry, str) and _extract_season_candidates(entry):
                    return True
        else:
            if _coerce_season_int(val):
                return True
            if isinstance(val, str) and _extract_season_candidates(val):
                return True

    text_bits = []
    for key in ("title", "name", "resource_title", "resource_name", "subtitle", "release_name", "description"):
        val = item.get(key)
        if val:
            if isinstance(val, (list, tuple, set)):
                text_bits.extend([str(x) for x in val if x])
            else:
                text_bits.append(str(val))
    if not text_bits:
        def _collect_text_strings(obj, out: list, *, max_items: int = 200, depth: int = 3) -> None:
            if len(out) >= max_items or depth < 0:
                return
            if obj is None:
                return
            if isinstance(obj, str):
                if obj:
                    out.append(obj)
                return
            if isinstance(obj, (list, tuple, set)):
                for entry in obj:
                    if len(out) >= max_items:
                        break
                    _collect_text_strings(entry, out, max_items=max_items, depth=depth - 1)
                return
            if isinstance(obj, dict):
                for entry in obj.values():
                    if len(out) >= max_items:
                        break
                    _collect_text_strings(entry, out, max_items=max_items, depth=depth - 1)
                return
        _collect_text_strings(item, text_bits)
    if text_bits and _extract_season_candidates(" ".join(text_bits)):
        return True
    return False


def _build_season_miss_reason(seasons, items: Optional[list] = None) -> tuple:
    season_list = []
    if isinstance(seasons, int):
        season_list = [seasons]
    elif isinstance(seasons, (list, tuple, set)):
        for s in seasons:
            try:
                season_list.append(int(s))
            except Exception:
                continue
    label = _format_season_label(season_list)
    reason = f"说明: 未找到所选季 ({label})" if label else "说明: 未找到所选季"
    hint = ""
    if isinstance(items, list):
        has_info = any(_resource_has_season_info(item) for item in items if isinstance(item, dict))
        if not has_info:
            reason += "，资源未标注季"
            hint = "提示: 资源未标注季时可不填季或改用直链"
    return reason, hint


def _clean_extracted_title(title: str) -> str:
    return _drama_env_utils.clean_extracted_title(title, require_space_before_season=True)


def _extract_titles_from_regex_value(regex_value: str) -> list:
    return _drama_env_utils.extract_titles_from_regex_value(regex_value)


def _escape_title_for_regex(title: str) -> str:
    return _drama_env_utils.escape_title_for_regex(title)


def _build_regex_from_titles(titles: list) -> str:
    return _drama_env_utils.build_regex_from_titles(titles)


# Watch calendar view builder, subscription loader, and Emby episode state service.
# (extracted to app/services/watch_calendar_service.py; re-exported here for compatibility).
from app.services.watch_calendar_service import (
    _watch_calendar_month,
    _watch_calendar_subscription_items,
    _watch_calendar_local_titles,
    _watch_calendar_local_subscription_items,
    _drama_emby_library_states,
    _watch_calendar_emby_episode_map,
    _watch_calendar_int,
    _watch_calendar_episode_numbers,
    _watch_calendar_relative_time,
    _watch_calendar_episode_label,
    _watch_calendar_library_meta,
    _watch_calendar_build_event,
    _build_watch_calendar_view,
)


BUSINESS_LOG_MAX_BYTES = 10 * 1024 * 1024   # 业务日志超过 10MB 触发截尾
BUSINESS_LOG_TRIM_BYTES = 5 * 1024 * 1024   # 截尾后保留末尾 5MB
_BUSINESS_LOG_TRIM_STATE = {}
_BUSINESS_LOG_TRIM_LOCK = threading.Lock()


def _trim_business_log_file_if_needed(path: str) -> None:
    """业务日志按大小截尾：_sweep_old_log_files 只按 mtime 清理旧文件，
    持续追加中的活跃日志 mtime 永远是新的、永远扫不掉，会无限增大。
    这里在追加后顺路检查（每文件 15s 节流），超限则只保留末尾 N MB。"""
    now = time.monotonic()
    with _BUSINESS_LOG_TRIM_LOCK:
        last = float(_BUSINESS_LOG_TRIM_STATE.get(path) or 0)
        if now - last < 15:
            return
        _BUSINESS_LOG_TRIM_STATE[path] = now
    try:
        size = os.path.getsize(path)
    except Exception:
        return
    if size <= BUSINESS_LOG_MAX_BYTES:
        return
    keep_bytes = min(BUSINESS_LOG_TRIM_BYTES, size)
    try:
        with open(path, 'rb') as f:
            if keep_bytes < size:
                f.seek(-keep_bytes, os.SEEK_END)
            data = f.read()
        # 对齐到换行，避免首行残缺
        nl = data.find(b'\n')
        if 0 <= nl < len(data) - 1:
            data = data[nl + 1:]
        with open(path, 'wb') as f:
            f.write(data)
    except Exception:
        pass


def _append_emby_manage_log(lines) -> None:
    try:
        os.makedirs(LOG_DIR, exist_ok=True)
        with open(EMBY_MANAGE_LOG_FILE, 'a', encoding='utf-8') as f:
            for line in (lines or []):
                f.write(str(line).rstrip('\n') + '\n')
        _trim_business_log_file_if_needed(EMBY_MANAGE_LOG_FILE)
    except Exception:
        pass


def _emby_manage_log_line(level: str, action: str, message: str, **fields) -> str:
    def _clean(value) -> str:
        return re.sub(r"\s+", " ", str("" if value is None else value)).strip()

    ts = _format_scheduler_ts(time.time())
    parts = [f"[{ts}]", f"[{str(level or 'INFO').upper()}]", "[EMBY-MANAGE]", _clean(action) or "-"]
    text = _clean(message)
    if text:
        parts.append(text)
    for key, value in fields.items():
        if value in (None, ""):
            continue
        parts.append(f"{key}={_clean(value)}")
    return " ".join(parts)


def _read_emby_manage_log_lines(max_lines: int = 2000, max_bytes: int = LOG_TAIL_MAX_BYTES):
    try:
        if not os.path.exists(EMBY_MANAGE_LOG_FILE):
            return []
        return _tail_file_lines(EMBY_MANAGE_LOG_FILE, max_lines=max_lines, max_bytes=max_bytes)
    except Exception:
        return []


def _emby_manage_log_cache_key(max_lines: int = LOG_TAIL_LINES, max_bytes: int = LOG_TAIL_MAX_BYTES) -> str:
    try:
        st = os.stat(EMBY_MANAGE_LOG_FILE)
        return f"{int(st.st_mtime)}:{st.st_size}:{max_lines}:{max_bytes}"
    except Exception:
        return f"missing:{max_lines}:{max_bytes}"


def _format_emby_manage_log_line_for_view(line: str) -> str:
    raw = str(line or "").rstrip("\n")
    if "[EMBY-MANAGE]" not in raw:
        return raw
    match = re.match(
        r"^\[(?P<ts>[^\]]+)\]\s+\[(?P<level>[A-Z]+)\]\s+\[EMBY-MANAGE\]\s+(?P<body>.*)$",
        raw,
    )
    if not match:
        return raw
    ts_raw = str(match.group("ts") or "").strip()
    level = str(match.group("level") or "INFO").strip().upper()
    body = str(match.group("body") or "").strip()
    if not body:
        ts_display = ts_raw.split(" ", 1)[1] if " " in ts_raw else ts_raw
        return f"[{ts_display}] [{level}] ➜"

    field_pattern = re.compile(r"(^|\s)([A-Za-z_][A-Za-z0-9_]*)=")
    matches = list(field_pattern.finditer(body))
    message_part = body
    fields = []
    if matches:
        first_field_pos = matches[0].start(1)
        message_part = body[:first_field_pos].rstrip()
        for idx, m in enumerate(matches):
            key = str(m.group(2) or "").strip()
            value_start = m.end(2) + 1  # skip '='
            value_end = matches[idx + 1].start(1) if idx + 1 < len(matches) else len(body)
            value = body[value_start:value_end].strip()
            if key and value:
                fields.append((key, value))

    action = ""
    message = message_part
    if message_part:
        parts = message_part.split(None, 1)
        action = parts[0]
        message = parts[1].strip() if len(parts) > 1 else ""

    action_label_map = {
        "settings": "Emby 配置",
        "scan": "媒体扫描",
        "gap_fill": "查漏补缺",
        "gap_item": "单项补缺",
        "role_localization": "角色中文化",
        "role_localization_auto": "自动中文化",
        "bulk_delete": "批量删除",
        "delete_item": "条目删除",
        "delete_alternate": "拆分版本删除",
        "delete_auth": "删除认证",
        "delete_request": "删除请求",
        "danmu_auto": "弹幕自动下载",
    }
    label_map = {
        "trigger": "触发方式",
        "mode": "执行模式",
        "title": "标题",
        "subject": "豆瓣ID",
        "item_id": "条目ID",
        "source_id": "源ID",
        "series_id": "剧集ID",
        "season": "季",
        "missing": "缺失数",
        "max_items": "扫描上限",
        "libraries": "媒体库",
        "library": "媒体库",
        "model": "模型",
        "ai_timeout_seconds": "AI超时秒",
        "ai_retry_times": "AI重试次数",
        "timeout_seconds": "超时秒",
        "attempt": "尝试",
        "wait_seconds": "等待秒",
        "english_strategy": "英文策略",
        "prefix_mode": "前缀策略",
        "item_delay_ms": "条目间隔ms",
        "fetched": "已拉取",
        "total": "总数",
        "progress": "进度",
        "updated": "已更新",
        "roles": "角色数",
        "skipped": "跳过数",
        "no_roles": "无角色数",
        "matches": "命中数",
        "candidates": "候选数",
        "overview_candidates": "简介候选数",
        "ai_failed": "AI失败数",
        "write_failed": "写回失败数",
        "douban_roles": "豆瓣命中角色",
        "count": "数量",
        "success": "成功数",
        "errors": "错误",
        "err": "异常",
        "note": "说明",
        "username": "用户名",
        "user_id": "用户ID",
        "token_type": "认证方式",
        "tab": "标签页",
        "name": "名称",
        "event": "事件",
        "source": "来源",
        "type": "类型",
        "action": "动作",
        "samples": "样例",
        "items": "条目数",
        "pending": "待处理",
        "scanned": "扫描数",
        "last_item_titles": "最近条目",
    }
    field_order = [
        "trigger", "mode", "title", "progress", "scanned", "updated", "roles",
        "matches", "candidates", "overview_candidates", "ai_failed", "write_failed",
        "items", "count", "success", "pending", "max_items", "libraries", "library",
        "model", "ai_timeout_seconds", "ai_retry_times", "attempt", "timeout_seconds", "wait_seconds",
        "english_strategy", "prefix_mode", "item_delay_ms",
        "subject", "series_id", "season", "missing", "item_id", "source_id",
        "username", "user_id", "token_type", "tab", "name", "event", "source", "type",
        "samples", "errors", "err", "note", "last_item_titles", "action",
    ]
    order_map = {key: idx for idx, key in enumerate(field_order)}

    def _split_field_value(key: str, value: str) -> list:
        text = str(value or "").strip()
        if not text:
            return []
        if key in ("libraries", "library") and "," in text:
            return [part.strip() for part in text.split(",") if part.strip()]
        if key in ("samples", "titles", "last_item_titles", "errors", "err", "note"):
            if " | " in text:
                return [part.strip() for part in text.split(" | ") if part.strip()]
            if "|" in text:
                return [part.strip() for part in text.split("|") if part.strip()]
        if "；" in text and key in ("errors", "err"):
            return [part.strip() for part in text.split("；") if part.strip()]
        return [text]

    sorted_fields = [
        entry for _, entry in sorted(
            enumerate(fields),
            key=lambda iv: (order_map.get(iv[1][0], 999), iv[0]),
        )
    ]

    ts_display = ts_raw.split(" ", 1)[1] if " " in ts_raw else ts_raw
    action_label = action_label_map.get(action, action)
    headline = message or action_label or action or body
    out_lines = [f"[{ts_display}] [{level}] ➜ {headline}"]
    if action and message:
        if action_label and action_label != action:
            out_lines.append(f"    ↳ 模块: {action_label} ({action})")
        else:
            out_lines.append(f"    ↳ 模块: {action}")
    for key, value in sorted_fields:
        label = label_map.get(key, key)
        chunks = _split_field_value(key, value)
        if not chunks:
            continue
        if len(chunks) == 1:
            out_lines.append(f"    ↳ {label}: {chunks[0]}")
            continue
        out_lines.append(f"    ↳ {label}:")
        display_chunks = chunks[:12]
        for item in display_chunks:
            out_lines.append(f"      · {item}")
        if len(chunks) > len(display_chunks):
            out_lines.append(f"      · ... 其余 {len(chunks) - len(display_chunks)} 项")
    return "\n".join(out_lines)


def _render_emby_manage_log_output(lines: list, empty_text: str = "暂无 Emby 管理日志。") -> str:
    rendered = [_format_emby_manage_log_line_for_view(line) for line in (lines or [])]
    colored = [colorize_log_line(line) for line in rendered]
    return "\n".join(reversed(colored)) if colored else empty_text


# Relay bridge logging, metadata cache, 115 title lookup, and log rendering
# (extracted to app/services/relay_bridge_service.py; re-exported here for compatibility).
from app.services.relay_bridge_service import (
    _append_relay_bridge_log,
    _relay_bridge_clean_log_value,
    _MEDIA_TITLE_META_BOUNDARY_RE,
    _MEDIA_TITLE_TYPE_PREFIX_RE,
    _MEDIA_TITLE_SEASON_TOKEN_RE,
    _MEDIA_TITLE_EPISODE_TOKEN_RE,
    _relay_bridge_compact_title_text,
    _RELAY_BRIDGE_TITLE_KEYS,
    _RELAY_BRIDGE_URL_KEYS,
    _is_generic_hdhive_title,
    _relay_bridge_is_title_value,
    _relay_bridge_title_from_mapping,
    _relay_bridge_meta_cache_keys_from_value,
    _relay_bridge_meta_cache_keys_from_mapping,
    _relay_bridge_remember_resource_meta,
    _relay_bridge_lookup_resource_meta,
    _relay_bridge_115_share_title_cache_keys,
    _relay_bridge_cached_115_share_title,
    _relay_bridge_115_share_title_cache_rev,
    _relay_bridge_remember_115_share_title,
    _relay_bridge_title_from_share_items,
    _relay_bridge_115_transfer_log_lookup_keys,
    _relay_bridge_transfer_log_record_urls,
    _RELAY_BRIDGE_115_URL_RE,
    _relay_bridge_clean_url_candidate,
    _relay_bridge_extract_115_urls_from_text,
    _relay_bridge_iter_transfer_log_strings,
    _relay_bridge_transfer_log_record_all_urls,
    _relay_bridge_transfer_log_title_from_raw,
    _relay_bridge_raw_transfer_log_records,
    _relay_bridge_raw_transfer_log_lines,
    _relay_bridge_115_share_codes_from_text,
    _relay_bridge_transfer_log_title_from_json_line,
    _relay_bridge_transfer_log_title_by_share_code_scan,
    _relay_bridge_transfer_log_share_code_title_index,
    _relay_bridge_transfer_log_title_index,
    _relay_bridge_transfer_log_title_for_share,
    _relay_bridge_fetch_115_share_title,
    _relay_bridge_schedule_115_share_title_lookup,
    _relay_bridge_unlock_log_fields,
    _relay_bridge_client_ip,
    _relay_bridge_log_line,
    _relay_bridge_status_from_result,
    _relay_bridge_payload_success,
    _log_relay_bridge_call,
    _relay_bridge_action_from_path,
    _log_relay_bridge_client_call,
    _read_relay_bridge_log_lines,
    _relay_bridge_log_cache_key,
    _transfer_log_cache_key,
    _RELAY_BRIDGE_ACTION_LABELS,
    _relay_bridge_display_value,
    _parse_relay_bridge_log_line,
    _format_relay_bridge_duration,
    _relay_bridge_status_tone,
    _relay_bridge_log_items_from_lines,
    _relay_bridge_item_ts,
    _relay_bridge_item_status,
    _relay_bridge_item_is_slow,
    _relay_bridge_enrich_items_with_115_titles,
    _relay_bridge_filters_from_args,
    _relay_bridge_filter_key,
    _relay_bridge_item_matches_filters,
    _relay_bridge_distinct_options,
    _relay_bridge_first_present_field,
    _relay_bridge_media_title_from_fields,
    _relay_bridge_points_from_fields,
    _render_relay_bridge_log_card,
    _render_relay_bridge_items_output,
    _render_relay_bridge_log_output,
    _query_relay_bridge_log_view,
)


# Transfer log normalization, querying, and 115 transfer attempt recording service.
# (extracted to app/services/transfer_log_service.py; re-exported here for compatibility).
from app.services.transfer_log_service import (
    _TRANSFER_LOG_STATUS_LABELS,
    _transfer_log_clean_text,
    _transfer_log_items_summary,
    _transfer_log_is_probable_link,
    _transfer_log_is_noisy_title,
    _transfer_log_title_from_release_name,
    _transfer_log_pick_title,
    _transfer_log_status_label,
    _transfer_log_status_class,
    _append_transfer_log_record,
    _normalize_transfer_log_record,
    _read_transfer_log_records,
    _parse_transfer_log_date,
    _transfer_log_distinct_options,
    _query_transfer_log_records,
    _record_115_transfer_attempt,
)


_DRAMA_SCHEDULER_STOP_EVENT = threading.Event()
_DRAMA_SCHEDULER_THREAD = None
_DRAMA_SCHEDULER_LOCK = threading.Lock()
_DRAMA_RUN_LOCK = threading.Lock()
_EMBY_GAP_FILL_SCHEDULER_STOP_EVENT = threading.Event()
_EMBY_GAP_FILL_SCHEDULER_THREAD = None
_EMBY_GAP_FILL_SCHEDULER_LOCK = threading.Lock()
_EMBY_GAP_FILL_RUN_LOCK = threading.Lock()
_EMBY_GAP_FILL_STATE_LOCK = threading.Lock()
_EMBY_GAP_FILL_PAUSE_EVENT = threading.Event()
_EMBY_GAP_FILL_PAUSE_LOCK = threading.Lock()
_EMBY_ROLE_LOCALIZATION_AUTO_STOP_EVENT = threading.Event()
_EMBY_ROLE_LOCALIZATION_AUTO_THREAD = None
_EMBY_ROLE_LOCALIZATION_AUTO_LOCK = threading.Lock()
_EMBY_ROLE_LOCALIZATION_AUTO_STATE_LOCK = threading.Lock()
_EMBY_LIBRARY_NOTIFY_STOP_EVENT = threading.Event()
_EMBY_LIBRARY_NOTIFY_THREAD = None
_EMBY_LIBRARY_NOTIFY_LOCK = threading.Lock()
_EMBY_LIBRARY_NOTIFY_STATE_LOCK = threading.Lock()
_AVDB_SCHEDULER_STOP_EVENT = threading.Event()
_AVDB_SCHEDULER_THREAD = None
_AVDB_SCHEDULER_LOCK = threading.Lock()
_AVDB_RUN_LOCK = threading.Lock()
_HUANGGUO_SHORT_DRAMA_SCHEDULER_STOP_EVENT = threading.Event()
_HUANGGUO_SHORT_DRAMA_SCHEDULER_THREAD = None
_HUANGGUO_SHORT_DRAMA_SCHEDULER_LOCK = threading.Lock()
_HUANGGUO_SHORT_DRAMA_RUN_LOCK = threading.Lock()
_HUANGGUO_AI_HUANLIAN_SCHEDULER_STOP_EVENT = threading.Event()
_HUANGGUO_AI_HUANLIAN_SCHEDULER_THREAD = None
_HUANGGUO_AI_HUANLIAN_SCHEDULER_LOCK = threading.Lock()
_HUANGGUO_AI_HUANLIAN_RUN_LOCK = threading.Lock()
_HUANGGUO_AI_MOGAI_SCHEDULER_STOP_EVENT = threading.Event()
_HUANGGUO_AI_MOGAI_SCHEDULER_THREAD = None
_HUANGGUO_AI_MOGAI_SCHEDULER_LOCK = threading.Lock()
_HUANGGUO_AI_MOGAI_RUN_LOCK = threading.Lock()
# Serializes state-file writes/clears so a running task cannot resurrect
# records removed by the download-record cleanup action.
_HUANGGUO_STATE_FILE_LOCK = threading.RLock()
# Manual run control (pause / resume / stop) keyed by huangguo config_key.
# In-memory only: a restarted app always starts in "running" and each new
# run resets its key, so a stale "stopped" can never block future rounds.
_HUANGGUO_DOWNLOAD_CONTROL_LOCK = threading.Lock()
_HUANGGUO_DOWNLOAD_CONTROL = {}


class _HuangguoDownloadAbort(Exception):
    """Raised inside yt-dlp progress hooks to abort a manually stopped transfer."""
_HUANGGUO_SHORT_DRAMA_STATE = {
    'enabled': False,
    'running': False,
    'next_run_at': '未启用',
    'last_run_at': '',
    'last_status': '',
    'last_message': '',
    'last_error': '',
    'last_summary': {
        'pages': 0,
        'series': 0,
        'discovered': 0,
        'candidates': 0,
        'covers_downloaded': 0,
        'covers_failed': 0,
        'downloaded': 0,
        'skipped': 0,
        'failed': 0,
    },
    # Volatile, in-memory progress exposed by the status API while a run is
    # active.  It deliberately is not written to the download-record JSON:
    # that file is a compact completed-item index and may be edited/cleaned
    # concurrently.
    'progress': {
        'phase': 'idle',
        'total': 0,
        'processed': 0,
        'completed': 0,
        'skipped': 0,
        'failed': 0,
        'current_index': 0,
        'current_title': '',
        'current_percent': 0.0,
        'downloaded_bytes': 0,
        'total_bytes': 0,
        'speed': '',
        'eta': '',
        'last_error': '',
        'started_at': '',
        'updated_at': '',
        'stale_markers_removed': 0,
    },
    'schedule_mode': 'interval',
}
_HUANGGUO_AI_HUANLIAN_STATE = copy.deepcopy(_HUANGGUO_SHORT_DRAMA_STATE)
_HUANGGUO_AI_MOGAI_STATE = copy.deepcopy(_HUANGGUO_SHORT_DRAMA_STATE)
_EMBY_POSTER_SCHEDULER_STOP_EVENT = threading.Event()
_EMBY_POSTER_SCHEDULER_THREAD = None
_EMBY_POSTER_SCHEDULER_LOCK = threading.Lock()
_EMBY_POSTER_RUN_LOCK = threading.Lock()
_DRAMA_SCHEDULER_STATE = {
    'enabled': False,
    'running': False,
    'next_run_at': '未启用',
    'last_run_at': '',
    'last_status': '',
    'last_message': '',
    'last_summary': {
        'extract': '',
        'removed': '',
        'result': '',
    },
    'last_prune_items': [],
    'last_prune_count': 0,
    'last_prune_mode': '',
    'last_prune_status': '',
    'last_prune_message': '',
    'last_prune_at': '',
    'schedule_mode': 'interval',
}
_EMBY_GAP_FILL_SCHEDULER_STATE = {
    'enabled': False,
    'running': False,
    'paused': False,
    'pause_requested': False,
    'task_kind': '',
    'next_run_at': '未启用',
    'last_run_at': '',
    'last_status': '',
    'last_message': '',
    'last_summary': {
        'scanned': '0',
        'missing': '0',
        'series_with_missing': '0',
        'missing_episodes': '0',
        'submitted': '0',
        'pending': '0',
    },
    'last_missing_items': [],
    'schedule_mode': 'interval',
}
_EMBY_ROLE_LOCALIZATION_AUTO_STATE = {
    'enabled': False,
    'running': False,
    'next_check_at': '未启用',
    'last_check_at': '',
    'last_run_at': '',
    'last_status': '',
    'last_message': '',
    'last_detected_count': 0,
    'last_item_titles': [],
}
_EMBY_LIBRARY_NOTIFY_SCHEDULER_STATE = {
    'enabled': False,
    'running': False,
    'next_check_at': '未启用',
    'last_check_at': '',
    'last_status': '',
    'last_message': '',
    'last_detected_count': 0,
    'last_notified_count': 0,
    'last_item_titles': [],
}
_AVDB_SCHEDULER_STATE = {
    'enabled': False,
    'running': False,
    'next_run_at': '未启用',
    'last_run_at': '',
    'last_status': '',
    'last_message': '',
    'last_summary': {
        'checked': 0,
        'matched': 0,
        'submitted': 0,
        'skipped': 0,
        'failed': 0,
    },
}
_EMBY_POSTER_SCHEDULER_STATE = {
    'enabled': False, 'running': False, 'next_run_at': '未启用',
    'last_run_at': '', 'last_status': '', 'last_message': '',
    'last_summary': {'scanned': 0, 'candidates': 0, 'succeeded': 0, 'failed': 0},
    'schedule_mode': 'interval',
}


def _format_scheduler_ts(ts: float) -> str:
    if not ts or ts <= 0:
        return ''
    return time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(ts))


def _set_drama_scheduler_state(**kwargs):
    with _DRAMA_SCHEDULER_LOCK:
        _DRAMA_SCHEDULER_STATE.update(kwargs)


def get_drama_scheduler_state() -> dict:
    _ensure_drama_scheduler_started()
    with _DRAMA_SCHEDULER_LOCK:
        return dict(_DRAMA_SCHEDULER_STATE)


def _set_emby_gap_fill_scheduler_state(**kwargs):
    with _EMBY_GAP_FILL_SCHEDULER_LOCK:
        _EMBY_GAP_FILL_SCHEDULER_STATE.update(kwargs)


def get_emby_gap_fill_scheduler_state() -> dict:
    _ensure_emby_gap_fill_scheduler_started()
    with _EMBY_GAP_FILL_SCHEDULER_LOCK:
        return dict(_EMBY_GAP_FILL_SCHEDULER_STATE)


def _emby_gap_fill_pause_checkpoint(stage: str = "当前进度") -> bool:
    if not _EMBY_GAP_FILL_PAUSE_EVENT.is_set():
        return False
    with _EMBY_GAP_FILL_PAUSE_LOCK:
        if not _EMBY_GAP_FILL_PAUSE_EVENT.is_set():
            return False
        stage_text = str(stage or "当前进度").strip() or "当前进度"
        _set_emby_gap_fill_scheduler_state(
            running=True,
            paused=True,
            pause_requested=False,
            last_status="paused",
            last_message=f"任务已暂停：{stage_text}。点击继续后从此处恢复。",
        )
        _append_emby_gap_fill_log([
            f"[{_format_scheduler_ts(time.time())}] [INFO] 查漏任务已暂停 stage={stage_text}"
        ])
        while _EMBY_GAP_FILL_PAUSE_EVENT.is_set():
            time.sleep(0.2)
        _set_emby_gap_fill_scheduler_state(
            running=True,
            paused=False,
            pause_requested=False,
            last_status="running",
            last_message=f"后台继续执行：{stage_text}...",
        )
        _append_emby_gap_fill_log([
            f"[{_format_scheduler_ts(time.time())}] [INFO] 查漏任务已继续 stage={stage_text}"
        ])
        return True


def _set_emby_role_localization_auto_state(**kwargs):
    with _EMBY_ROLE_LOCALIZATION_AUTO_LOCK:
        _EMBY_ROLE_LOCALIZATION_AUTO_STATE.update(kwargs)


def get_emby_role_localization_auto_state() -> dict:
    _ensure_emby_role_localization_auto_scheduler_started()
    with _EMBY_ROLE_LOCALIZATION_AUTO_LOCK:
        return copy.deepcopy(_EMBY_ROLE_LOCALIZATION_AUTO_STATE)


def _set_emby_library_notify_scheduler_state(**kwargs):
    with _EMBY_LIBRARY_NOTIFY_LOCK:
        _EMBY_LIBRARY_NOTIFY_SCHEDULER_STATE.update(kwargs)


def get_emby_library_notify_scheduler_state() -> dict:
    _ensure_emby_library_notify_scheduler_started()
    with _EMBY_LIBRARY_NOTIFY_LOCK:
        return copy.deepcopy(_EMBY_LIBRARY_NOTIFY_SCHEDULER_STATE)


def _set_avdb_scheduler_state(**kwargs):
    with _AVDB_SCHEDULER_LOCK:
        _AVDB_SCHEDULER_STATE.update(kwargs)


def get_avdb_scheduler_state() -> dict:
    _ensure_avdb_scheduler_started()
    with _AVDB_SCHEDULER_LOCK:
        return copy.deepcopy(_AVDB_SCHEDULER_STATE)

def _set_emby_poster_scheduler_state(**kwargs):
    with _EMBY_POSTER_SCHEDULER_LOCK:
        _EMBY_POSTER_SCHEDULER_STATE.update(kwargs)


def _ensure_drama_scheduler_started():
    if _DRAMA_SCHEDULER_THREAD and _DRAMA_SCHEDULER_THREAD.is_alive():
        return
    try:
        config = load_config()
        cfg = config.get('drama_calendar', {}) if isinstance(config, dict) else {}
        enabled = bool(cfg.get('auto_sync_enabled', False))
        cron_expr = _normalize_cron_expr(str(cfg.get('auto_sync_cron_expr', '') or ''))
        if enabled:
            start_drama_scheduler()
            _set_drama_scheduler_state(
                enabled=True,
                running=False,
                schedule_mode=('cron' if cron_expr else 'interval'),
                next_run_at='即将启动',
            )
        else:
            _set_drama_scheduler_state(enabled=False, running=False, schedule_mode='interval', next_run_at='未启用')
    except Exception:
        pass


def _ensure_emby_gap_fill_scheduler_started():
    if _EMBY_GAP_FILL_SCHEDULER_THREAD and _EMBY_GAP_FILL_SCHEDULER_THREAD.is_alive():
        return
    try:
        config = load_config()
        drama_cfg = config.get("drama_calendar", {}) if isinstance(config, dict) else {}
        if not isinstance(drama_cfg, dict):
            drama_cfg = {}
        emby_cfg = _normalize_emby_gap_fill_config(drama_cfg.get("emby_gap_fill"))
        enabled = bool(emby_cfg.get("enabled", False))
        cron_expr = _normalize_cron_expr(str(emby_cfg.get("auto_sync_cron_expr") or ""))
        if enabled:
            start_emby_gap_fill_scheduler()
            _set_emby_gap_fill_scheduler_state(
                enabled=True,
                running=False,
                schedule_mode=("cron" if cron_expr else "interval"),
                next_run_at="即将启动",
            )
        else:
            _set_emby_gap_fill_scheduler_state(
                enabled=False,
                running=False,
                schedule_mode="interval",
                next_run_at="未启用",
            )
    except Exception:
        pass


def _ensure_emby_role_localization_auto_scheduler_started():
    if _EMBY_ROLE_LOCALIZATION_AUTO_THREAD and _EMBY_ROLE_LOCALIZATION_AUTO_THREAD.is_alive():
        return
    try:
        config = load_config()
        drama_cfg = config.get("drama_calendar", {}) if isinstance(config, dict) else {}
        if not isinstance(drama_cfg, dict):
            drama_cfg = {}
        role_cfg = _normalize_emby_role_localization_config(
            drama_cfg.get("emby_role_localization"),
            drama_cfg.get("emby_gap_fill"),
        )
        enabled = bool(role_cfg.get("auto_enabled", False))
        if enabled:
            start_emby_role_localization_auto_scheduler()
            _set_emby_role_localization_auto_state(
                enabled=True,
                running=False,
                next_check_at="即将启动",
            )
        else:
            _set_emby_role_localization_auto_state(
                enabled=False,
                running=False,
                next_check_at="未启用",
            )
    except Exception:
        pass


def _ensure_emby_library_notify_scheduler_started():
    if _EMBY_LIBRARY_NOTIFY_THREAD and _EMBY_LIBRARY_NOTIFY_THREAD.is_alive():
        return
    try:
        config = load_config()
        drama_cfg = config.get("drama_calendar", {}) if isinstance(config, dict) else {}
        if not isinstance(drama_cfg, dict):
            drama_cfg = {}
        notify_cfg = _normalize_emby_library_notify_config(drama_cfg.get("emby_library_notify"))
        if bool(notify_cfg.get("enabled", False)):
            start_emby_library_notify_scheduler()
            _set_emby_library_notify_scheduler_state(
                enabled=True,
                running=False,
                next_check_at="即将启动",
            )
        else:
            _set_emby_library_notify_scheduler_state(
                enabled=False,
                running=False,
                next_check_at="未启用",
            )
    except Exception:
        pass


def _ensure_avdb_scheduler_started():
    if _AVDB_SCHEDULER_THREAD and _AVDB_SCHEDULER_THREAD.is_alive():
        return
    try:
        config = load_config()
        avdb_cfg = normalize_avdb_config(config.get('avdb') if isinstance(config, dict) else {})
        if avdb_cfg.get('enabled'):
            start_avdb_scheduler()
            _set_avdb_scheduler_state(enabled=True, running=False, next_run_at='即将启动')
        else:
            _set_avdb_scheduler_state(enabled=False, running=False, next_run_at='未启用')
    except Exception as exc:
        app.logger.warning("[Scheduler] 检查 AVdb 定时任务状态失败: %s", exc)

def _ensure_emby_poster_scheduler_started():
    if _EMBY_POSTER_SCHEDULER_THREAD and _EMBY_POSTER_SCHEDULER_THREAD.is_alive():
        return
    try:
        cfg = _normalize_emby_gap_fill_config((load_config().get('drama_calendar') or {}).get('emby_gap_fill'))
        if cfg.get('poster_scheduler_enabled'):
            start_emby_poster_scheduler()
        else:
            _set_emby_poster_scheduler_state(enabled=False, running=False, next_run_at='未启用')
    except Exception as exc:
        app.logger.warning("[Scheduler] 检查 Emby 海报定时任务状态失败: %s", exc)


def _cache_get(cache: dict, lock: threading.Lock, key, ttl_seconds: int):
    now = time.time()
    with lock:
        entry = cache.get(key)
        if not isinstance(entry, dict):
            return None
        ts = float(entry.get("ts") or 0)
        entry_ttl = entry.get("ttl")
        try:
            entry_ttl = float(entry_ttl) if entry_ttl else 0
        except Exception:
            entry_ttl = 0
        effective_ttl = entry_ttl if entry_ttl > 0 else ttl_seconds
        if effective_ttl > 0 and now - ts > effective_ttl:
            cache.pop(key, None)
            return None
        try:
            return copy.deepcopy(entry.get("value"))
        except Exception:
            return entry.get("value")


def _cache_set(cache: dict, lock: threading.Lock, key, value, max_items: int = 1024, ttl: int = 0) -> None:
    with lock:
        entry = {"ts": time.time(), "value": value}
        try:
            if int(ttl or 0) > 0:
                entry["ttl"] = int(ttl)
        except Exception:
            pass
        cache[key] = entry
        if isinstance(max_items, int) and max_items > 0 and len(cache) > max_items:
            try:
                items = sorted(cache.items(), key=lambda kv: float((kv[1] or {}).get("ts") or 0), reverse=True)
                cache.clear()
                for k, v in items[:max_items]:
                    cache[k] = v
            except Exception:
                while len(cache) > max_items:
                    try:
                        cache.pop(next(iter(cache)))
                    except Exception:
                        break


def _hdhive_unlock_slug_lookup_keys(slug: str) -> list:
    clean_slug = _normalize_hdhive_test_slug(slug)
    if not clean_slug:
        return []
    keys = []
    slug_text = str(clean_slug or "").strip()
    if slug_text:
        keys.append(slug_text)
    compact_slug = slug_text.replace("-", "")
    if re.fullmatch(r"[0-9A-Za-z]{16,64}", compact_slug or ""):
        compact_key = compact_slug.lower()
        if compact_key not in keys:
            keys.append(compact_key)
    return keys


def _hdhive_unlock_cache_key(base_url: str, slug: str):
    slug_keys = _hdhive_unlock_slug_lookup_keys(slug)
    if not slug_keys:
        return None
    slug_key = slug_keys[-1]
    base = str(base_url or "https://re0.me").strip().rstrip("/").lower() or "https://re0.me"
    return (base, slug_key)


def _hdhive_cached_unlock_marker_from_hint(
    *,
    episode_hint_text: str = "",
    requested_seasons: Optional[list] = None,
) -> str:
    hint_text = str(episode_hint_text or "").strip()
    marker = ""
    if hint_text:
        try:
            import telegram_monitor as tg_monitor
            marker = str(tg_monitor._extract_hdhive_episode_marker(hint_text) or "").strip()
        except Exception:
            marker = ""
    if not marker:
        marker = _format_season_label(requested_seasons or [])
    return str(marker or "").strip()


def _get_hdhive_cached_unlocked_url(
    slug: str,
    *,
    episode_hint_text: str = "",
    requested_seasons: Optional[list] = None,
) -> str:
    slug_keys = _hdhive_unlock_slug_lookup_keys(slug)
    if not slug_keys:
        return ""
    try:
        import telegram_monitor as tg_monitor
    except Exception:
        return ""
    hint_marker = _hdhive_cached_unlock_marker_from_hint(
        episode_hint_text=episode_hint_text,
        requested_seasons=requested_seasons,
    ).lower()
    for key in slug_keys:
        try:
            entry = tg_monitor._get_hdhive_unlock_episode_entry(key)
        except Exception:
            entry = {}
        if not isinstance(entry, dict):
            continue
        resolved = str(entry.get("resolved_url") or "").strip()
        if not resolved.startswith(("http://", "https://")):
            continue
        saved_marker = str(entry.get("episode_marker") or "").strip().lower()
        if saved_marker:
            if not hint_marker:
                continue
            if saved_marker != hint_marker:
                continue
        return resolved
    return ""


def _hdhive_unlock_response_reusable_url(resp: dict) -> str:
    if not isinstance(resp, dict) or resp.get("success") is not True:
        return ""
    data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
    full_url = ""
    build = globals().get("_build_hdhive_full_url")
    if callable(build):
        try:
            full_url = str(build(data) or "").strip()
        except Exception:
            full_url = ""
    if not full_url:
        extractor = globals().get("_symedia_bridge_extract_115_share_url")
        if callable(extractor):
            try:
                full_url = str(extractor(resp) or "").strip()
            except Exception:
                full_url = ""
    return full_url


def _remember_hdhive_unlock_response(cache_key, slug: str, resp: dict) -> None:
    if not isinstance(resp, dict) or resp.get("success") is not True:
        return
    cached_resp = copy.deepcopy(resp)
    data = cached_resp.get("data") if isinstance(cached_resp.get("data"), dict) else {}
    if isinstance(data, dict) and slug and not str(data.get("slug") or "").strip():
        data["slug"] = _normalize_hdhive_test_slug(slug)
        cached_resp["data"] = data
    _cache_set(
        _HDHIVE_UNLOCK_RESULT_CACHE,
        _HDHIVE_UNLOCK_RESULT_CACHE_LOCK,
        cache_key,
        cached_resp,
        max_items=_HDHIVE_UNLOCK_RESULT_CACHE_MAX_ITEMS,
    )
    reusable_url = _hdhive_unlock_response_reusable_url(resp)
    if not reusable_url:
        return
    remember = globals().get("_remember_hdhive_cached_unlocked_url")
    if callable(remember):
        try:
            unlock_points = _hdhive_open_api_extract_unlock_points(resp)
            resolve_note = str(resp.get("message") or resp.get("description") or "").strip()
            remember(
                slug,
                reusable_url,
                unlock_points=unlock_points,
                resolve_note=resolve_note,
            )
        except Exception:
            pass


def _hdhive_unlock_response_once(base_url: str, slug: str, producer: Callable[[], dict]) -> dict:
    cache_key = _hdhive_unlock_cache_key(base_url, slug)
    clean_slug = _normalize_hdhive_test_slug(slug)
    if cache_key is None or not clean_slug:
        return producer()

    cached = _cache_get(
        _HDHIVE_UNLOCK_RESULT_CACHE,
        _HDHIVE_UNLOCK_RESULT_CACHE_LOCK,
        cache_key,
        HDHIVE_UNLOCK_RESULT_CACHE_TTL_SECONDS,
    )
    if isinstance(cached, dict):
        cached["cached"] = True
        cached["local_cache_hit"] = True
        return cached

    with _HDHIVE_UNLOCK_INFLIGHT_LOCK:
        existing = _HDHIVE_UNLOCK_INFLIGHT.get(cache_key)
        if isinstance(existing, dict):
            entry = existing
            owner = False
        else:
            entry = {"event": threading.Event(), "result": None}
            _HDHIVE_UNLOCK_INFLIGHT[cache_key] = entry
            owner = True

    if not owner:
        event = entry.get("event")
        if isinstance(event, threading.Event):
            event.wait(HDHIVE_UNLOCK_INFLIGHT_WAIT_SECONDS)
        result = entry.get("result")
        if isinstance(result, dict):
            result["cached"] = True
            result["local_cache_hit"] = True
            return copy.deepcopy(result)
        cached = _cache_get(
            _HDHIVE_UNLOCK_RESULT_CACHE,
            _HDHIVE_UNLOCK_RESULT_CACHE_LOCK,
            cache_key,
            HDHIVE_UNLOCK_RESULT_CACHE_TTL_SECONDS,
        )
        if isinstance(cached, dict):
            cached["cached"] = True
            cached["local_cache_hit"] = True
            return cached
        return {
            "success": False,
            "code": "HDHIVE_UNLOCK_IN_PROGRESS",
            "message": "同一资源正在解锁中，请稍后重试",
            "local_dedup": True,
        }

    result = None
    try:
        result = producer()
        if isinstance(result, dict):
            _remember_hdhive_unlock_response(cache_key, clean_slug, result)
        return result
    except Exception as e:
        result = {"success": False, "code": "NETWORK_ERROR", "message": f"HDHive 解锁异常: {type(e).__name__}: {e}"}
        raise
    finally:
        with _HDHIVE_UNLOCK_INFLIGHT_LOCK:
            entry["result"] = copy.deepcopy(result) if isinstance(result, dict) else result
            event = entry.get("event")
            if isinstance(event, threading.Event):
                event.set()
            if _HDHIVE_UNLOCK_INFLIGHT.get(cache_key) is entry:
                _HDHIVE_UNLOCK_INFLIGHT.pop(cache_key, None)


def _self_service_open_api_search_cache_get(key):
    now = time.time()
    with _SELF_SERVICE_OPEN_API_SEARCH_CACHE_LOCK:
        entry = _SELF_SERVICE_OPEN_API_SEARCH_CACHE.get(key)
        if not isinstance(entry, dict):
            return None
        ts = float(entry.get("ts") or 0)
        hit = bool(entry.get("hit"))
        ttl = (
            SELF_SERVICE_OPEN_API_SEARCH_CACHE_TTL_SECONDS
            if hit else
            SELF_SERVICE_OPEN_API_SEARCH_MISS_CACHE_TTL_SECONDS
        )
        if ttl > 0 and (now - ts) > ttl:
            _SELF_SERVICE_OPEN_API_SEARCH_CACHE.pop(key, None)
            return None
        try:
            return copy.deepcopy(entry)
        except Exception:
            return dict(entry)


def _self_service_open_api_search_cache_set(
    key,
    *,
    hit: bool,
    resources: list,
    tmdb_ids: list,
    tmdb_calls: int,
    keyword_slug_count: int,
    diagnostics: Optional[list] = None,
) -> None:
    entry = {
        "ts": time.time(),
        "hit": bool(hit),
        "resources": list(resources or []),
        "tmdb_ids": [str(x) for x in (tmdb_ids or []) if str(x).strip()],
        "tmdb_calls": int(tmdb_calls or 0),
        "keyword_slug_count": max(0, int(keyword_slug_count or 0)),
        "diagnostics": [str(x).strip() for x in (diagnostics or []) if str(x).strip()][:5],
    }
    with _SELF_SERVICE_OPEN_API_SEARCH_CACHE_LOCK:
        _SELF_SERVICE_OPEN_API_SEARCH_CACHE[key] = entry
        if len(_SELF_SERVICE_OPEN_API_SEARCH_CACHE) > _SELF_SERVICE_OPEN_API_SEARCH_CACHE_MAX_ITEMS:
            try:
                items = sorted(
                    _SELF_SERVICE_OPEN_API_SEARCH_CACHE.items(),
                    key=lambda kv: float((kv[1] or {}).get("ts") or 0),
                    reverse=True,
                )
                _SELF_SERVICE_OPEN_API_SEARCH_CACHE.clear()
                for k, v in items[:_SELF_SERVICE_OPEN_API_SEARCH_CACHE_MAX_ITEMS]:
                    _SELF_SERVICE_OPEN_API_SEARCH_CACHE[k] = v
            except Exception:
                while len(_SELF_SERVICE_OPEN_API_SEARCH_CACHE) > _SELF_SERVICE_OPEN_API_SEARCH_CACHE_MAX_ITEMS:
                    try:
                        _SELF_SERVICE_OPEN_API_SEARCH_CACHE.pop(next(iter(_SELF_SERVICE_OPEN_API_SEARCH_CACHE)))
                    except Exception:
                        break


def _tmdb_search_ids(api_key: str, query: str, year: str, media_type: str, language: str = "zh-CN") -> list:
    api_key = (api_key or '').strip()
    if not api_key or not query:
        return []
    cache_key = (
        media_type,
        str(language or "").strip().lower(),
        str(query or "").strip().lower(),
        str(year or "").strip(),
    )
    cached = _cache_get(_TMDB_SEARCH_CACHE, _TMDB_SEARCH_CACHE_LOCK, cache_key, TMDB_SEARCH_CACHE_TTL_SECONDS)
    if isinstance(cached, list):
        return [int(x) for x in cached if str(x).strip().isdigit()]
    base = "https://api.themoviedb.org/3/search"
    url = f"{base}/{media_type}"
    params = {"api_key": api_key, "query": query, "language": language}
    if year:
        if media_type == "movie":
            params["year"] = year
        else:
            params["first_air_date_year"] = year
    try:
        resp = _requests_get(url, params=params, timeout=20, proxy_scope="service")
        data = resp.json() if resp.status_code == 200 else None
    except Exception:
        data = None
    if not isinstance(data, dict):
        return []
    results = data.get("results") if isinstance(data.get("results"), list) else []
    ids = []
    for item in results:
        if isinstance(item, dict) and item.get("id"):
            ids.append(int(item.get("id")))
    _cache_set(_TMDB_SEARCH_CACHE, _TMDB_SEARCH_CACHE_LOCK, cache_key, ids, max_items=_TMDB_SEARCH_CACHE_MAX_ITEMS)
    return ids


def _build_tmdb_query_candidates(*parts: str, max_items: int = 4) -> list:
    candidates = []
    for raw in parts:
        text = str(raw or "").strip()
        if not text:
            continue
        text = re.sub(r"\b(tv|movie)\b", " ", text, flags=re.I)
        text = re.sub(r"(电视剧|电影|剧集|影片|资源|自助观影)", " ", text)
        text = _strip_season_tokens(text)
        text = re.sub(r"\s+", " ", text).strip()
        if not text or text in candidates:
            continue
        candidates.append(text)
        if len(candidates) >= max(1, int(max_items)):
            break
    return candidates


def _compact_tmdb_tv_detail(data: dict) -> dict:
    seasons = []
    for season in data.get("seasons") or []:
        if not isinstance(season, dict):
            continue
        seasons.append({
            "season_number": season.get("season_number"),
            "air_date": season.get("air_date"),
            "episode_count": season.get("episode_count"),
            "poster_path": season.get("poster_path"),
        })
    return {
        "id": data.get("id"),
        "name": data.get("name"),
        "original_name": data.get("original_name"),
        "first_air_date": data.get("first_air_date"),
        "last_air_date": data.get("last_air_date"),
        "poster_path": data.get("poster_path"),
        "number_of_seasons": data.get("number_of_seasons"),
        "seasons": seasons,
    }


def _compact_tmdb_tv_season_detail(data: dict) -> dict:
    episodes = []
    for ep in data.get("episodes") or []:
        if not isinstance(ep, dict):
            continue
        episodes.append({
            "episode_number": ep.get("episode_number"),
            "air_date": ep.get("air_date"),
            "name": ep.get("name"),
            "runtime": ep.get("runtime"),
        })
    compact = {
        "id": data.get("id"),
        "season_number": data.get("season_number"),
        "air_date": data.get("air_date"),
        "poster_path": data.get("poster_path"),
        "episodes": episodes,
    }
    if "episode_count" in data:
        compact["episode_count"] = data.get("episode_count")
    return compact


def _tmdb_fetch_tv_detail(api_key: str, tv_id: str, language: str = "zh-CN") -> Optional[dict]:
    key = (api_key or "").strip()
    if not key:
        return None
    try:
        tv_id_int = int(tv_id)
    except Exception:
        return None
    if tv_id_int <= 0:
        return None
    lang = str(language or "zh-CN").strip() or "zh-CN"
    cache_key = ("tv", str(tv_id_int), lang)
    cached = _cache_get(_TMDB_TV_DETAIL_CACHE, _TMDB_TV_DETAIL_CACHE_LOCK, cache_key, TMDB_TV_DETAIL_CACHE_TTL_SECONDS)
    if isinstance(cached, dict):
        return cached
    url = f"https://api.themoviedb.org/3/tv/{tv_id_int}"
    params = {"api_key": key, "language": lang}
    try:
        resp = _requests_get(url, params=params, timeout=20, proxy_scope="service")
        data = resp.json() if int(getattr(resp, "status_code", 0) or 0) == 200 else None
    except Exception:
        data = None
    if not isinstance(data, dict):
        return None
    compact = _compact_tmdb_tv_detail(data)
    _cache_set(_TMDB_TV_DETAIL_CACHE, _TMDB_TV_DETAIL_CACHE_LOCK, cache_key, compact, max_items=_TMDB_TV_DETAIL_CACHE_MAX_ITEMS)
    return compact


def _tmdb_fetch_tv_season_detail(api_key: str, tv_id: str, season: int, language: str = "zh-CN") -> Optional[dict]:
    key = (api_key or "").strip()
    if not key:
        return None
    try:
        tv_id_int = int(tv_id)
        season_int = int(season)
    except Exception:
        return None
    if tv_id_int <= 0 or season_int <= 0:
        return None
    lang = str(language or "zh-CN").strip() or "zh-CN"
    cache_key = ("tv-season", str(tv_id_int), str(season_int), lang)
    cached = _cache_get(_TMDB_TV_DETAIL_CACHE, _TMDB_TV_DETAIL_CACHE_LOCK, cache_key, TMDB_TV_DETAIL_CACHE_TTL_SECONDS)
    if isinstance(cached, dict):
        return cached
    url = f"https://api.themoviedb.org/3/tv/{tv_id_int}/season/{season_int}"
    params = {"api_key": key, "language": lang}
    try:
        resp = _requests_get(url, params=params, timeout=20, proxy_scope="service")
        data = resp.json() if int(getattr(resp, "status_code", 0) or 0) == 200 else None
    except Exception:
        data = None
    if not isinstance(data, dict):
        return None
    compact = _compact_tmdb_tv_season_detail(data)
    _cache_set(_TMDB_TV_DETAIL_CACHE, _TMDB_TV_DETAIL_CACHE_LOCK, cache_key, compact, max_items=_TMDB_TV_DETAIL_CACHE_MAX_ITEMS)
    return compact


def _parse_tmdb_date(raw: str) -> Optional[datetime.date]:
    text = str(raw or "").strip()
    if not text:
        return None
    try:
        return datetime.date.fromisoformat(text)
    except Exception:
        return None


def _tmdb_expected_episode_count_for_season(season_detail: Optional[dict], *, only_aired: bool = True) -> Optional[int]:
    if not isinstance(season_detail, dict):
        return None
    episodes = season_detail.get("episodes")
    if isinstance(episodes, list):
        episode_list = [ep for ep in episodes if isinstance(ep, dict)]
        if not only_aired:
            return len(episode_list)
        today = datetime.datetime.now(datetime.timezone.utc).date()
        aired_count = 0
        has_known_air_date = False
        for ep in episode_list:
            air_date = _parse_tmdb_date(ep.get("air_date") or "")
            if air_date is not None:
                has_known_air_date = True
            if air_date and air_date <= today:
                aired_count += 1
        if has_known_air_date:
            return aired_count
        season_air = _parse_tmdb_date(season_detail.get("air_date") or "")
        if season_air and season_air > today:
            return 0
        return None

    episode_count = season_detail.get("episode_count")
    try:
        episode_count = int(episode_count)
    except Exception:
        episode_count = None
    if episode_count is None:
        return None
    if not only_aired:
        return max(0, episode_count)
    season_air = _parse_tmdb_date(season_detail.get("air_date") or "")
    if season_air and season_air > datetime.datetime.now(datetime.timezone.utc).date():
        return 0
    return None


def _merge_tmdb_ids(tv_ids: list, movie_ids: list, limit: int = 30) -> list:
    tv_list = [str(x) for x in (tv_ids or []) if str(x)]
    movie_list = [str(x) for x in (movie_ids or []) if str(x)]
    merged = []
    seen = set()
    max_len = max(len(tv_list), len(movie_list))
    for idx in range(max_len):
        if idx < len(tv_list):
            tid = tv_list[idx]
            if tid not in seen:
                seen.add(tid)
                merged.append(tid)
                if limit > 0 and len(merged) >= limit:
                    break
        if idx < len(movie_list):
            mid = movie_list[idx]
            if mid not in seen:
                seen.add(mid)
                merged.append(mid)
                if limit > 0 and len(merged) >= limit:
                    break
    return merged


def _normalize_hdhive_test_slug(raw: str) -> str:
    text = (raw or '').strip()
    if not text:
        return ""
    try:
        import telegram_monitor as tg_monitor
        slug = tg_monitor._extract_hdhive_slug(text)
        if slug:
            return slug
    except Exception:
        pass
    try:
        if '://' in text:
            from urllib.parse import urlparse
            parsed = urlparse(text)
            path = parsed.path or ""
            if path:
                return path.rstrip('/').split('/')[-1]
    except Exception:
        pass
    return text.rstrip('/').split('/')[-1]


def _remember_hdhive_cached_unlocked_url(
    slug: str,
    resolved_url: str,
    *,
    requested_seasons: Optional[list] = None,
    title: str = "",
    episode_hint_text: str = "",
    unlock_points=None,
    resolve_note: str = "",
) -> None:
    slug = _normalize_hdhive_test_slug(slug or "")
    normalized_url = str(resolved_url or "").strip()
    if normalized_url and not normalized_url.startswith("http"):
        normalized_url = ""
    if not slug or not normalized_url:
        return
    try:
        import telegram_monitor as tg_monitor
        title_text = str(title or "").strip()
        hint_text = str(episode_hint_text or "").strip()
        marker = ""
        for marker_source in (title_text, hint_text):
            if not marker_source:
                continue
            try:
                marker = str(tg_monitor._extract_hdhive_episode_marker(marker_source) or "").strip()
            except Exception:
                marker = ""
            if marker:
                break
        if not marker:
            marker = _format_season_label(requested_seasons or [])
        if not marker and title_text:
            marker = _format_season_label(_extract_season_candidates(title_text))
        saved_keys = _hdhive_unlock_slug_lookup_keys(slug) or [slug]
        for key in saved_keys:
            tg_monitor._set_hdhive_unlock_episode_entry(
                key,
                episode_marker=marker,
                title=title_text,
                resolved_url=normalized_url,
                unlock_points=unlock_points,
                resolve_note=resolve_note,
            )
    except Exception:
        return




def _parse_target_user_ids(raw) -> list:
    if raw is None:
        return []
    items = []
    if isinstance(raw, (list, tuple, set)):
        items = list(raw)
    else:
        text = str(raw)
        items = re.split(r'[\n,]+', text)
    result = []
    for item in items:
        s = str(item or '').strip()
        if not s:
            continue
        if s.lstrip('-').isdigit():
            try:
                result.append(int(s))
                continue
            except Exception:
                pass
        result.append(s)
    return result


def _resolve_client_ip(req) -> str:
    try:
        forwarded = (req.headers.get('X-Forwarded-For') or '').strip()
        if forwarded:
            return forwarded.split(',')[0].strip() or (req.remote_addr or 'unknown')
        return req.remote_addr or 'unknown'
    except Exception:
        return 'unknown'


def _check_public_rate_limit(req, cfg: dict) -> Tuple[bool, int]:
    if not isinstance(cfg, dict):
        return True, 0
    enabled = bool(cfg.get("enabled", True))
    if not enabled:
        return True, 0
    try:
        window_seconds = int(cfg.get("window_seconds", 300) or 300)
    except Exception:
        window_seconds = 300
    try:
        max_requests = int(cfg.get("max_requests", 3) or 3)
    except Exception:
        max_requests = 3

    window_seconds = max(10, min(window_seconds, 24 * 60 * 60))
    max_requests = max(1, min(max_requests, 100))

    ip = _resolve_client_ip(req)
    now = time.time()
    cutoff = now - window_seconds

    with _PUBLIC_RATE_LIMIT_LOCK:
        history = _PUBLIC_RATE_LIMIT_CACHE.get(ip, [])
        history = [ts for ts in history if ts >= cutoff]
        if len(history) >= max_requests:
            oldest = min(history) if history else now
            retry_after = int(max(1, window_seconds - (now - oldest)))
            _PUBLIC_RATE_LIMIT_CACHE[ip] = history
            return False, retry_after
        history.append(now)
        _PUBLIC_RATE_LIMIT_CACHE[ip] = history
        # 有界化：先顺路清理窗口内已无任何请求的 IP 键，再对总量兜底，
        # 防止公开端点被大量不同 IP 访问时键无限增长。
        if len(_PUBLIC_RATE_LIMIT_CACHE) > 4096:
            for stale_ip, stale_history in list(_PUBLIC_RATE_LIMIT_CACHE.items()):
                if not stale_history or stale_history[-1] < cutoff:
                    _PUBLIC_RATE_LIMIT_CACHE.pop(stale_ip, None)
            while len(_PUBLIC_RATE_LIMIT_CACHE) > 4096:
                try:
                    _PUBLIC_RATE_LIMIT_CACHE.pop(next(iter(_PUBLIC_RATE_LIMIT_CACHE)))
                except Exception:
                    break

    return True, 0


# HDHive OpenAPI, Relay Server/Client, and Symedia Bridge helpers
# (extracted to app/services/hdhive_bridge_service.py; re-exported here for compatibility).
from app.services.hdhive_bridge_service import (
    _reserve_hdhive_open_api_slot,
    _wait_for_hdhive_open_api_slot,
    _hdhive_open_api_backoff_key,
    _get_hdhive_open_api_backoff_seconds,
    _set_hdhive_open_api_backoff,
    _parse_retry_after_seconds,
    _open_api_resource_query_negative_cacheable,
    _describe_hdhive_open_api_failure,
    _hdhive_open_api_failure_is_transient,
    _dedupe_detail_lines,
    _get_hdhive_open_api_tokens,
    _persist_hdhive_open_api_tokens,
    _hdhive_open_api_base_from_url,
    _extract_hdhive_open_api_token_pair,
    _HDHIVE_OPEN_API_META_PATHS,
    _hdhive_open_api_requires_user_token,
    _hdhive_open_api_missing_secret_response,
    _hdhive_open_api_user_required_response,
    _hdhive_open_api_refresh_access_token,
    _hdhive_open_api_request,
    _normalize_hdhive_open_api_resource_query,
    _hdhive_open_api_resources,
    _hdhive_open_api_ping,
    _hdhive_open_api_unlock,
    _hdhive_open_api_check_resource,
    _hdhive_open_api_exchange_authorization_code,
    _hdhive_open_api_revoke_refresh_token,
    _hdhive_open_api_relay_time_label,
    _hdhive_open_api_relay_token_hash,
    _normalize_hdhive_open_api_relay_scope,
    _normalize_hdhive_open_api_relay_state,
    _load_hdhive_open_api_relay_state,
    _save_hdhive_open_api_relay_state,
    _hdhive_open_api_relay_public_base_url,
    _hdhive_open_api_relay_callback_url,
    _hdhive_open_api_relay_server_enabled,
    _hdhive_open_api_relay_client_config,
    _hdhive_open_api_relay_status_interval_minutes,
    _hdhive_open_api_relay_status_cache_key,
    _get_hdhive_open_api_relay_cached_status,
    _set_hdhive_open_api_relay_cached_status,
    _clear_hdhive_open_api_relay_status_cache,
    _hdhive_symedia_bridge_relay_time_label,
    _hdhive_symedia_bridge_relay_token_hash,
    _normalize_hdhive_symedia_bridge_relay_scope,
    _normalize_hdhive_symedia_bridge_relay_state,
    _load_hdhive_symedia_bridge_relay_state,
    _save_hdhive_symedia_bridge_relay_state,
    _hdhive_symedia_bridge_relay_server_enabled,
    _hdhive_symedia_bridge_relay_public_base_url,
    _normalize_hdhive_symedia_bridge_relay_base_url,
    _hdhive_symedia_bridge_relay_client_config,
    _hdhive_symedia_bridge_relay_extract_token,
    _hdhive_symedia_bridge_relay_find_client,
    _hdhive_symedia_bridge_relay_has_scope,
    _hdhive_symedia_bridge_relay_mark_client_revoked,
    _create_hdhive_symedia_bridge_relay_client,
    _get_hdhive_symedia_bridge_relay_stats,
    _normalize_symedia_bridge_cloud_type,
    _normalize_symedia_bridge_transfer_mode,
    _symedia_bridge_storage_from_cloud_type,
    _symedia_bridge_api_base,
    _symedia_bridge_client_config,
    _build_hdhive_symedia_bridge_payload,
    _build_hdhive_symedia_bridge_direct_payload,
    _symedia_bridge_token_cache_key,
    _symedia_bridge_login,
    _HDHIVE_SYMEDIA_BRIDGE_RELAY_RETRY_DELAYS,
    _is_hdhive_symedia_bridge_relay_retryable_request,
    _is_hdhive_symedia_bridge_relay_retryable_exception,
    _hdhive_symedia_bridge_relay_network_error_response,
    _hdhive_symedia_bridge_relay_client_request,
    _symedia_bridge_request,
    _is_hdhive_resource_url,
    _is_hdhive_host,
    _symedia_bridge_storage_from_url,
    _resource_is_symedia_bridge_item,
    _symedia_bridge_resource_url_for_item,
    _symedia_bridge_normalize_resource_item,
    _symedia_bridge_search_resources,
    _test_hdhive_symedia_bridge_api,
    _symedia_bridge_normalize_api_path,
    _symedia_bridge_share_resolve_paths,
    _symedia_bridge_extract_115_share_url,
    _symedia_bridge_response_message,
    _symedia_bridge_payload_title,
    _symedia_bridge_add_title_fields,
    _symedia_bridge_resolve_115_share_url,
    _unpack_symedia_bridge_resolve_result,
    _symedia_bridge_resolve_115_share_response,
    _hdhive_resolve_115_via_configured_open_api,
    _hdhive_transfer_note_allows_resolution_retry,
    _symedia_bridge_transfer_url,
    _hdhive_open_api_relay_extract_token,
    _hdhive_open_api_relay_find_client,
    _hdhive_open_api_relay_update_client_tokens,
    _hdhive_open_api_relay_mark_client_revoked,
    _hdhive_open_api_relay_has_scope,
    _hdhive_open_api_relay_status_code,
    _normalize_hdhive_open_api_relay_base_url,
    _hdhive_open_api_relay_client_request,
    _hdhive_open_api_relay_resources,
    _hdhive_open_api_relay_unlock,
    _hdhive_open_api_relay_status,
    _get_hdhive_open_api_relay_stats,
)


from app.routes.hdhive_relay_routes import (
    _hdhive_open_api_relay_html,
    _hdhive_symedia_bridge_relay_status_code,
    _resolve_hdhive_relay_effective_max_score,
    _resolve_hdhive_symedia_relay_effective_max_score,
    build_hdhive_open_api_relay_auth_context as _build_hdhive_open_api_relay_auth_context,
    build_hdhive_symedia_bridge_relay_auth_context as _build_hdhive_symedia_bridge_relay_auth_context,
    register_hdhive_relay_routes,
)


def _hdhive_open_api_relay_auth_context(required_scope: str = "") -> tuple[dict, str, dict, Optional[tuple]]:
    return _build_hdhive_open_api_relay_auth_context(sys.modules[__name__], required_scope)


def _hdhive_symedia_bridge_relay_auth_context(required_scope: str = "") -> tuple[dict, str, dict, Optional[tuple]]:
    return _build_hdhive_symedia_bridge_relay_auth_context(sys.modules[__name__], required_scope)


register_hdhive_relay_routes(app, sys.modules[__name__])


def _coerce_hdhive_unlock_points(value) -> Optional[int]:
    return _hdhive_openapi.coerce_hdhive_unlock_points(value)


def _hdhive_open_api_extract_unlock_points(data: dict) -> Optional[int]:
    return _hdhive_openapi.hdhive_open_api_extract_unlock_points(data)


def _resource_unlock_points(item: dict) -> Optional[int]:
    if not isinstance(item, dict):
        return None
    pts = item.get("unlock_points")
    if pts is None:
        return None
    try:
        return int(pts)
    except Exception:
        return None


def _sort_hdhive_resources(resources: list, *, resolution_preference: str = "") -> list:
    if not resources:
        return []

    def _score(item):
        points = _resource_unlock_points(item)
        unlocked = bool(item.get("is_unlocked", False))
        official = bool(item.get("is_official", False))
        resolution_match = _resource_match_resolution(item, resolution_preference) if resolution_preference else None
        resolution_rank = 0 if resolution_match is True else (1 if resolution_match is None else 2)
        pack_rank = _resource_pack_sort_key(item)
        return (
            0 if unlocked else 1,
            resolution_rank,
            *pack_rank,
            0 if official else 1,
            points if points is not None else 999999,
        )

    return sorted(resources, key=_score)


def _prioritize_hdhive_candidates(
    candidates: list,
    *,
    base_url: str,
    open_api_key: str = "",
    season: Optional[int] = None,
    season_strict: bool = False,
    resolution_preference: str = "",
    max_items: int = 10,
) -> list:
    if not candidates:
        return []
    seen = set()
    uniq = []
    for item in candidates:
        if item in seen:
            continue
        seen.add(item)
        uniq.append(item)
    candidates = uniq

    season_list = []
    if isinstance(season, int):
        season_list = [season]
    elif isinstance(season, (list, tuple, set)):
        for s in season:
            try:
                s_val = int(s)
            except Exception:
                continue
            if s_val > 0:
                season_list.append(s_val)
    scored = []
    limit = min(len(candidates), max(1, int(max_items)))
    for idx, cand in enumerate(candidates):
        official = None
        unlocked = None
        points = None
        season_match = None
        resolution_match = None
        if idx < limit:
            slug = _normalize_hdhive_test_slug(cand)
            if slug:
                if isinstance(cand, dict):
                    official = bool(cand.get("is_official", False))
                    unlocked = bool(cand.get("already_owned") or cand.get("is_unlocked"))
                    points = _hdhive_open_api_extract_unlock_points(cand)
                    if season_list:
                        season_match = _resource_match_seasons(cand, season_list)
                    if resolution_preference:
                        resolution_match = _resource_match_resolution(cand, resolution_preference)
        if resolution_match is None and resolution_preference:
            resolution_match = _text_match_resolution(cand, resolution_preference)
        scored.append((idx, cand, official, unlocked, points, season_match, resolution_match))

    def _score(item):
        idx, _cand, official, unlocked, points, season_match, resolution_match = item
        official_rank = 0 if official is True else (1 if official is False else 2)
        unlocked_rank = 0 if unlocked is True else (1 if unlocked is False else 2)
        season_rank = 0 if season_match is True else (1 if season_match is None else 2)
        resolution_rank = 0 if resolution_match is True else (1 if resolution_match is None else 2)
        points_rank = points if isinstance(points, int) else 999999
        return (unlocked_rank, season_rank, resolution_rank, official_rank, points_rank, idx)

    if season_list:
        matched = [item for item in scored if item[5] is True]
        if matched:
            scored = matched
        elif season_strict:
            # When resources have no season metadata at all, keep them as a
            # soft fallback instead of hard-failing the whole request.
            unknown = [item for item in scored if item[5] is None]
            if unknown:
                scored = unknown
            else:
                return []
    if resolution_preference:
        matched = [item for item in scored if item[6] is True]
        if matched:
            scored = matched
    scored.sort(key=_score)
    return [item[1] for item in scored]


def _format_resource_line(item: dict) -> str:
    title = item.get("title") or "-"
    points = _resource_unlock_points(item)
    unlocked = "已解锁" if item.get("is_unlocked") else (f"{points}积分" if points is not None else "未知积分")
    official = "官方" if item.get("is_official") else "普通"
    resolution = ",".join(item.get("video_resolution") or [])
    parts = [title, unlocked, official]
    if resolution:
        parts.append(resolution)
    size_text = _resource_size_text(item)
    if size_text:
        parts.append(size_text)
    return " | ".join(parts)


def _resource_display_text(value, max_len: int = 160) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        text = value.strip()
    elif isinstance(value, (list, tuple, set)):
        parts = [_resource_display_text(item, max_len=max_len) for item in value]
        text = " / ".join([part for part in parts if part])
    elif isinstance(value, dict):
        text = ""
    else:
        text = str(value).strip()
    if max_len > 0 and len(text) > max_len:
        text = text[: max_len - 3] + "..."
    return text


_RESOURCE_SIZE_TOKEN_RE = re.compile(
    r"(?<![A-Za-z0-9])(\d+(?:\.\d+)?)\s*(KIB|KB|MIB|MB|GIB|GB|TIB|TB|PIB|PB|字节|兆|B|M|G|T)(?![A-Za-z0-9])",
    re.IGNORECASE,
)
_RESOURCE_SIZE_TEXT_KEYS = (
    "title", "resource_title", "name", "resource_name", "release_name", "subtitle",
    "description", "remark", "remarks", "summary", "overview", "content", "desc",
    "intro", "introduction", "note", "notes", "resource_desc", "resource_description",
    "tags", "video_tags",
)
_RESOURCE_SIZE_EXPLICIT_KEYS = (
    "size_text", "file_size_text", "filesize_text", "resource_size_text", "total_size_text",
    "size_label", "file_size_label", "filesize_label", "resource_size_label", "total_size_label",
    "size", "file_size", "filesize", "fileSize", "file_size_bytes", "size_bytes",
    "total_size", "totalSize", "total_size_bytes", "resource_size", "resourceSize",
    "resource_size_bytes", "share_size", "shareSize", "bytes", "length",
)


def _format_resource_size_bytes(value) -> str:
    try:
        size = float(value or 0)
    except Exception:
        return ""
    if size <= 0:
        return ""
    units = ("B", "KB", "MB", "GB", "TB", "PB")
    idx = 0
    while size >= 1024 and idx < len(units) - 1:
        size /= 1024
        idx += 1
    if idx == 0:
        return f"{int(size)} {units[idx]}"
    if size >= 100:
        number = f"{size:.0f}"
    elif size >= 10:
        number = f"{size:.1f}"
    else:
        number = f"{size:.2f}"
    return f"{number.rstrip('0').rstrip('.')} {units[idx]}"


def _format_resource_size_amount(number_text: str, unit_text: str) -> str:
    try:
        value = float(str(number_text or "").strip())
    except Exception:
        return ""
    if value <= 0:
        return ""
    unit_norm = str(unit_text or "").strip().upper()
    unit_map = {
        "B": "B",
        "字节": "B",
        "KB": "KB",
        "KIB": "KB",
        "M": "MB",
        "MB": "MB",
        "MIB": "MB",
        "兆": "MB",
        "G": "GB",
        "GB": "GB",
        "GIB": "GB",
        "T": "TB",
        "TB": "TB",
        "TIB": "TB",
        "PB": "PB",
        "PIB": "PB",
    }
    unit = unit_map.get(unit_norm)
    if not unit:
        return ""
    number = f"{value:.2f}".rstrip("0").rstrip(".")
    return f"{number} {unit}"


def _resource_find_size_token(text: str) -> str:
    cleaned = html.unescape(str(text or "")).strip()
    if not cleaned:
        return ""
    for match in _RESOURCE_SIZE_TOKEN_RE.finditer(cleaned):
        size_text = _format_resource_size_amount(match.group(1), match.group(2))
        if size_text:
            return size_text
    return ""


def _resource_size_value_text(value, *, key_name: str = "", depth: int = 0) -> str:
    if value is None or depth > 3:
        return ""
    if isinstance(value, bool):
        return ""
    if isinstance(value, (int, float)):
        return _format_resource_size_bytes(value)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return ""
        size_text = _resource_find_size_token(text)
        if size_text:
            return size_text
        numeric_text = text.replace(",", "")
        if re.fullmatch(r"\d+(?:\.\d+)?", numeric_text):
            try:
                numeric_value = float(numeric_text)
            except Exception:
                numeric_value = 0
            if "byte" in str(key_name or "").lower() or numeric_value >= 1024:
                return _format_resource_size_bytes(numeric_value)
        return ""
    if isinstance(value, (list, tuple, set)):
        for item in value:
            size_text = _resource_size_value_text(item, key_name=key_name, depth=depth + 1)
            if size_text:
                return size_text
        return ""
    if isinstance(value, dict):
        return _resource_size_text(value, depth=depth + 1)
    return _resource_find_size_token(str(value))


def _resource_size_text(item, *, depth: int = 0) -> str:
    if not isinstance(item, dict) or depth > 3:
        return ""
    for key in _RESOURCE_SIZE_EXPLICIT_KEYS:
        if key not in item:
            continue
        size_text = _resource_size_value_text(item.get(key), key_name=key, depth=depth + 1)
        if size_text:
            return _resource_display_text(size_text, max_len=80)

    for key, value in item.items():
        key_lower = str(key or "").lower()
        if "size" not in key_lower and key_lower not in {"file", "files", "resource", "resources", "detail", "details", "data"}:
            continue
        if not isinstance(value, (dict, list, tuple, set)):
            continue
        size_text = _resource_size_value_text(value, key_name=key_lower, depth=depth + 1)
        if size_text:
            return _resource_display_text(size_text, max_len=80)

    for key in _RESOURCE_SIZE_TEXT_KEYS:
        if key not in item:
            continue
        text = _resource_display_text(item.get(key), max_len=420)
        size_text = _resource_find_size_token(text)
        if size_text:
            return _resource_display_text(size_text, max_len=80)
    return ""


def _resource_title(item: dict) -> str:
    if not isinstance(item, dict):
        return ""
    for key in ("title", "resource_title", "name", "resource_name", "release_name", "subtitle"):
        text = _resource_display_text(item.get(key), max_len=220)
        if text:
            return text
    return ""


def _resource_source_label(item: dict) -> str:
    if not isinstance(item, dict):
        return ""
    provider = str(item.get("provider") or item.get("_provider") or "").strip().lower()
    source_marker = str(item.get("_source") or "").strip().lower()
    source = _resource_display_text(
        item.get("source")
        or item.get("source_title")
        or item.get("channel")
        or item.get("plugin"),
        max_len=80,
    )
    source_norm = source.strip().lower()
    if provider == "symedia" or source_marker == "symedia_hdhive" or bool(item.get("_symedia_bridge")):
        return "影巢"
    if provider == "hdhive" or source_marker in {"hdhive", "hdhive_site", "tmdb", "keyword", "open_api"}:
        return "影巢"
    return source


def _resource_query_match_score(item: dict, query_texts: list) -> int:
    if not isinstance(item, dict):
        return 0
    title_norm = _normalize_title_for_match(_resource_title(item))
    if not title_norm:
        return 0
    best = 0
    for text in query_texts or []:
        norm = _normalize_title_for_match(text)
        if not norm:
            continue
        if norm == title_norm:
            best = max(best, 4)
            continue
        if norm in title_norm:
            best = max(best, 3)
            continue
    return best


def _resource_collect_meta_text(
    item: dict,
    *,
    exact_keys=(),
    contains_tokens=(),
    max_items: int = 4,
    max_len: int = 320,
) -> str:
    if not isinstance(item, dict):
        return ""

    exact = {str(key or "").strip().lower() for key in (exact_keys or ()) if str(key or "").strip()}
    contains = tuple(str(token or "").strip().lower() for token in (contains_tokens or ()) if str(token or "").strip())
    found = []
    seen = set()

    def _add(value) -> None:
        text = _resource_display_text(value, max_len=max_len)
        if not text:
            return
        norm = text.strip().lower()
        if not norm or norm in seen:
            return
        seen.add(norm)
        found.append(text)

    def _match_key(key_name: str) -> bool:
        key = str(key_name or "").strip().lower()
        if not key:
            return False
        if key in exact:
            return True
        return any(token and token in key for token in contains)

    def _walk(node) -> None:
        if len(found) >= max_items:
            return
        if isinstance(node, dict):
            for child_key, child_value in node.items():
                key = str(child_key or "").strip().lower()
                if _match_key(key):
                    if isinstance(child_value, dict):
                        for nested_value in child_value.values():
                            _add(nested_value)
                    elif isinstance(child_value, (list, tuple, set)):
                        for nested_value in child_value:
                            _add(nested_value)
                    else:
                        _add(child_value)
                _walk(child_value)
                if len(found) >= max_items:
                    return
        elif isinstance(node, (list, tuple, set)):
            for child in node:
                _walk(child)
                if len(found) >= max_items:
                    return

    _walk(item)
    return "\n".join(found[:max_items])


def _build_hdhive_full_url(data: dict) -> str:
    return _hdhive_openapi.build_hdhive_full_url(data)


_DETAIL_NESTED_115_CACHE_LOCK = threading.Lock()
_DETAIL_NESTED_115_CACHE = {}
_DETAIL_NESTED_115_CACHE_TTL_SECONDS = 30 * 60


def _extract_115_urls_from_text(text: str) -> list:
    raw = str(text or "")
    if not raw:
        return []
    candidates = [
        raw,
        html.unescape(raw),
        unquote(raw),
        html.unescape(unquote(raw)),
    ]
    normalized_chunks = []
    for candidate in candidates:
        chunk = str(candidate or "")
        if not chunk:
            continue
        chunk = chunk.replace("\\/", "/").replace("\\u0026", "&").replace("\\u003d", "=")
        normalized_chunks.append(chunk)

    urls = []
    seen = set()
    pattern = re.compile(r"https?://[^\s\"'<>\\]+", re.IGNORECASE)
    for chunk in normalized_chunks:
        for match in pattern.finditer(chunk):
            url = html.unescape(unquote(match.group(0))).strip().rstrip(".,;，。；)")
            url = re.split(r"\s+", url, maxsplit=1)[0].strip()
            if not _is_115_url(url):
                continue
            if url in seen:
                continue
            seen.add(url)
            urls.append(url)
    return urls


def _extract_detail_page_candidates(base_url: str, html_text: str) -> list:
    text = str(html_text or "")
    candidates = []
    seen = set()

    anchor_re = re.compile(
        r"<a\b[^>]*href=[\"']([^\"']+)[\"'][^>]*>(.*?)</a>",
        re.IGNORECASE | re.DOTALL,
    )
    for href, label_html in anchor_re.findall(text):
        label = re.sub(r"<[^>]+>", "", html.unescape(label_html or "")).strip()
        href = html.unescape(href or "").strip()
        if not href or href.startswith(("#", "javascript:", "mailto:")):
            continue
        if (
            "查看链接" not in label
            and "查看资源" not in label
            and "点击跳转" not in label
            and "跳转" not in label
            and "115" not in label
            and not _is_115_url(href)
        ):
            continue
        absolute = urljoin(base_url, href)
        if absolute in seen:
            continue
        seen.add(absolute)
        candidates.append(absolute)

    for url in _extract_115_urls_from_text(text):
        if url not in seen:
            seen.add(url)
            candidates.append(url)
    return candidates[:8]


def _plain_text_from_html(html_text: str) -> str:
    text = str(html_text or "")
    if not text:
        return ""
    text = re.sub(r"(?is)<(script|style)\b.*?</\1>", " ", text)
    text = re.sub(r"(?i)<br\s*/?>", "\n", text)
    text = re.sub(r"(?i)</(?:p|div|h[1-6]|li|tr)>", "\n", text)
    text = re.sub(r"<[^>]+>", " ", text)
    text = html.unescape(unquote(text))
    text = re.sub(r"\s+", " ", text)
    return text.strip()


def _clean_detail_title(text: str, fallback: str = "") -> str:
    raw = html.unescape(unquote(str(text or ""))).strip()
    raw = re.sub(r"\s+", " ", raw)
    raw = re.sub(r"\s*[-_]+\s*", " ", raw)
    raw = raw.strip(" -_/\t\r\n")
    if not raw:
        return str(fallback or "").strip()
    return raw[:220]


def _detail_title_from_url(url: str, fallback: str = "") -> str:
    text = str(url or "").strip()
    if not text:
        return str(fallback or "").strip()
    text = text.split("?", 1)[0].split("#", 1)[0].rstrip("/")
    slug = text.rsplit("/", 1)[-1] if "/" in text else text
    return _clean_detail_title(slug, fallback=fallback)


def _detail_title_from_html(html_text: str, fallback: str = "") -> str:
    text = str(html_text or "")
    for pattern in (
        r"(?is)<h1\b[^>]*>(.*?)</h1>",
        r"(?is)<title\b[^>]*>(.*?)</title>",
        r"(?is)<meta\b[^>]*(?:property|name)=[\"'](?:og:title|twitter:title|title)[\"'][^>]*content=[\"']([^\"']+)[\"']",
    ):
        match = re.search(pattern, text)
        if not match:
            continue
        title = _clean_detail_title(re.sub(r"<[^>]+>", " ", match.group(1) or ""), fallback="")
        if title:
            return title
    return _detail_title_from_url(fallback, fallback=fallback) if fallback else ""


def _get_cached_detail_meta(url: str) -> dict:
    key = str(url or "").strip()
    if not key:
        return {}
    with _DETAIL_NESTED_115_CACHE_LOCK:
        cached = _DETAIL_NESTED_115_CACHE.get(key)
        if not isinstance(cached, dict):
            return {}
        if (time.time() - float(cached.get("ts") or 0)) >= _DETAIL_NESTED_115_CACHE_TTL_SECONDS:
            return {}
        return dict(cached)


def _remember_detail_meta(url: str, *, title: str = "", size_text: str = "", urls=None) -> None:
    key = str(url or "").strip()
    if not key:
        return
    now = time.time()
    title = str(title or "").strip()
    size_text = _resource_display_text(size_text, max_len=80)
    with _DETAIL_NESTED_115_CACHE_LOCK:
        cached = _DETAIL_NESTED_115_CACHE.get(key)
        if not isinstance(cached, dict):
            cached = {}
        merged = dict(cached)
        merged["ts"] = now
        if title:
            merged["title"] = title
        if size_text:
            merged["size_text"] = size_text
        if urls is not None:
            merged["urls"] = list(urls or [])
        _DETAIL_NESTED_115_CACHE[key] = merged
        if len(_DETAIL_NESTED_115_CACHE) > 256:
            oldest = sorted(
                _DETAIL_NESTED_115_CACHE.items(),
                key=lambda kv: float((kv[1] or {}).get("ts") or 0),
            )[:64]
            for old_key, _ in oldest:
                _DETAIL_NESTED_115_CACHE.pop(old_key, None)


def _resource_pack_sort_key_from_text(text: str) -> tuple:
    blob = _clean_detail_title(text)
    compact = re.sub(r"\s+", "", blob).lower()
    complete = bool(
        re.search(r"(?:全|全集|完结|已完结)\d{1,3}集", compact)
        or re.search(r"(?:全集|完结|已完结)", compact)
    )
    updating = bool(re.search(r"更新(?:至|到)?\d{1,3}", compact) or re.search(r"更新\d{1,3}", compact))
    episode_score = 0
    for pattern in (
        r"全(\d{1,3})集",
        r"更新(?:至|到)?(\d{1,3})集",
        r"更新(\d{1,3})(?:至|到)(\d{1,3})集",
        r"(\d{1,3})[\/／](\d{1,3})集",
    ):
        for match in re.finditer(pattern, compact):
            nums = []
            for group in match.groups():
                try:
                    nums.append(int(group))
                except Exception:
                    pass
            if nums:
                episode_score = max(episode_score, max(nums))
    quality = 0
    if "4k" in compact:
        quality -= 2
    if "hdr" in compact:
        quality -= 1
    if "60帧" in compact or "60fps" in compact:
        quality -= 1
    size_score = 0
    for match in re.finditer(r"(\d+(?:\.\d+)?)\s*(t|tb|g|gb)\b", blob, re.IGNORECASE):
        try:
            value = float(match.group(1))
        except Exception:
            continue
        unit = match.group(2).lower()
        if unit in ("t", "tb"):
            value *= 1024
        size_score = max(size_score, int(value * 100))
    return (
        0 if complete else 1,
        1 if updating else 0,
        -episode_score,
        quality,
        -size_score,
        compact,
    )


def _resource_pack_sort_key(item) -> tuple:
    if isinstance(item, dict):
        text = " ".join(
            str(item.get(key) or "")
            for key in ("title", "resource_title", "release_name", "description", "full_url", "url")
        )
    else:
        text = str(item or "")
    return _resource_pack_sort_key_from_text(text)


def _resolve_nested_115_urls(url: str, *, timeout: int = 10, expected_title: str = "") -> list:
    target = str(url or "").strip()
    if not target.startswith(("http://", "https://")):
        return []
    cache_key = target
    now = time.time()
    with _DETAIL_NESTED_115_CACHE_LOCK:
        cached = _DETAIL_NESTED_115_CACHE.get(cache_key)
        if (
            cached
            and (now - float(cached.get("ts") or 0)) < _DETAIL_NESTED_115_CACHE_TTL_SECONDS
            and "urls" in cached
        ):
            return list(cached.get("urls") or [])

    urls = []
    seen = set()

    def _remember(candidate: str) -> None:
        candidate = str(candidate or "").strip()
        if not _is_115_url(candidate) or candidate in seen:
            return
        seen.add(candidate)
        urls.append(candidate)

    try:
        resp = _requests_get(
            target,
            allow_redirects=True,
            timeout=timeout,
            headers={
                "User-Agent": "Mozilla/5.0 (compatible; tg-file-monitor/1.0)",
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            },
            proxy_scope="service",
        )
    except Exception:
        resp = None

    if resp is not None:
        _remember(getattr(resp, "url", ""))
        text = getattr(resp, "text", "") or ""
        detail_title = _detail_title_from_html(text, fallback=target)
        detail_plain = _plain_text_from_html(text)
        detail_size = _resource_find_size_token(detail_title) or _resource_find_size_token(detail_plain)
        for found in _extract_115_urls_from_text(text):
            _remember(found)
        if not urls:
            for candidate in _extract_detail_page_candidates(getattr(resp, "url", target) or target, text):
                if _is_115_url(candidate):
                    _remember(candidate)
                    continue
                try:
                    nested = _requests_get(
                        candidate,
                        allow_redirects=True,
                        timeout=timeout,
                        headers={"User-Agent": "Mozilla/5.0 (compatible; tg-file-monitor/1.0)"},
                        proxy_scope="service",
                    )
                except Exception:
                    continue
                _remember(getattr(nested, "url", ""))
                nested_text = getattr(nested, "text", "") or ""
                if not detail_size:
                    detail_size = _resource_find_size_token(_plain_text_from_html(nested_text))
                for found in _extract_115_urls_from_text(nested_text):
                    _remember(found)
                if urls:
                    break
    else:
        detail_title = _detail_title_from_url(target)
        detail_size = _resource_find_size_token(detail_title)

    _remember_detail_meta(
        cache_key,
        title=detail_title,
        size_text=detail_size,
        urls=list(urls),
    )
    return urls


def _resource_guess_storage_mode(item) -> str:
    hits = set()

    def _walk(value, key_name: str = "") -> None:
        if isinstance(value, dict):
            for child_key, child_value in value.items():
                _walk(child_value, str(child_key or "").lower())
            return
        if isinstance(value, (list, tuple, set)):
            for child in value:
                _walk(child, key_name)
            return
        if value is None:
            return
        text = str(value).strip()
        if not text:
            return
        lower = text.lower()
        if _is_115_url(lower) or lower in {"115", "115网盘", "115云盘"}:
            hits.add("115")
        if _is_123_url(lower) or lower in {"123", "123pan", "123网盘", "123云盘"}:
            hits.add("123")
        if "115网盘" in lower or "115云盘" in lower:
            hits.add("115")
        if "123pan" in lower or "123网盘" in lower or "123云盘" in lower:
            hits.add("123")
        # Known non-target providers; mark as "other" so we can skip expensive
        # detail probing when storage mode is strict (e.g. only 115).
        if (
            "quark" in lower or "夸克" in lower or
            "uc" == lower or "uc网盘" in lower or
            "189" in lower or "天翼" in lower or
            "aliyun" in lower or "alipan" in lower or "阿里云盘" in lower or
            "baidu" in lower or "百度网盘" in lower or
            "xunlei" in lower or "迅雷" in lower or
            "pikpak" in lower
        ):
            hits.add("other")
        if key_name in {"storage", "pan", "drive", "provider", "source", "cloud", "netdisk", "storage_type"}:
            if "115" in lower:
                hits.add("115")
            if "123" in lower:
                hits.add("123")
            if (
                "quark" in lower or "夸克" in lower or
                "uc" == lower or "uc网盘" in lower or
                "189" in lower or "天翼" in lower or
                "aliyun" in lower or "alipan" in lower or "阿里云盘" in lower or
                "baidu" in lower or "百度网盘" in lower or
                "xunlei" in lower or "迅雷" in lower or
                "pikpak" in lower
            ):
                hits.add("other")

    _walk(item)
    if "115" in hits and "123" in hits:
        return "115_123"
    if "115" in hits:
        return "115"
    if "123" in hits:
        return "123"
    if "other" in hits:
        return "other"
    return ""


def _storage_guess_matches_mode(guess: str, mode: str) -> bool:
    guess = (guess or "").lower()
    mode = (mode or "any").lower()
    if not guess or mode == "any":
        return True
    if mode == "115":
        return guess in {"115", "115_123"}
    if mode == "123":
        return guess in {"123", "115_123"}
    if mode == "115_123":
        return guess in {"115", "123", "115_123"}
    return True


def _storage_guess_label(guess: str) -> str:
    guess = (guess or "").lower()
    if guess == "115":
        return "115"
    if guess == "123":
        return "123"
    if guess == "115_123":
        return "115/123"
    if guess == "other":
        return "其它网盘"
    return "待解析"


def _match_state_label(value, true_label: str, false_label: str, unknown_label: str = "待判断") -> str:
    if value is True:
        return true_label
    if value is False:
        return false_label
    return unknown_label


def _build_self_service_interactive_resources(
    resources: list,
    *,
    base_url: str,
    open_api_key: str,
    requested_seasons: list,
    resolution_preference: str,
    dolby_preference: str,
    storage_mode: str,
    open_api_local_rate_limit_per_minute: Optional[int] = None,
) -> tuple[list, int, int]:
    built = []
    filtered_out = 0
    # Count of resources filtered out because target storage cannot be determined.
    unknown_storage_count = 0
    seen = set()

    for index, raw_item in enumerate(resources or [], start=1):
        if not isinstance(raw_item, dict):
            continue
        base_item = dict(raw_item)
        is_symedia_item = _resource_is_symedia_bridge_item(base_item)
        slug = str(base_item.get("slug") or "").strip()
        title = _resource_title(base_item)
        full_url_for_key = _build_hdhive_full_url(base_item)
        uniq_key = slug or full_url_for_key or f"{index}:{title}"
        if uniq_key in seen:
            continue
        seen.add(uniq_key)

        merged = dict(base_item)

        full_url = _build_hdhive_full_url(merged)
        url_storage_guess = ""
        if full_url:
            if _is_115_url(full_url):
                url_storage_guess = "115"
            elif _is_123_url(full_url):
                url_storage_guess = "123"
            elif is_symedia_item and _is_hdhive_resource_url(full_url):
                url_storage_guess = _symedia_bridge_storage_from_url(full_url)

        storage_guess = _resource_guess_storage_mode(merged)
        if not storage_guess and url_storage_guess:
            storage_guess = url_storage_guess
        if url_storage_guess and not _storage_guess_matches_mode(url_storage_guess, storage_mode):
            filtered_out += 1
            continue
        if storage_guess and not _storage_guess_matches_mode(storage_guess, storage_mode):
            filtered_out += 1
            continue
        if not storage_guess and storage_mode != "any":
            unknown_storage_count += 1
            filtered_out += 1
            continue

        title = _resource_title(merged) or title or f"资源 {index}"
        points = _resource_unlock_points(merged)
        unlocked = bool(merged.get("already_owned") or merged.get("is_unlocked"))
        official = bool(merged.get("is_official"))
        resolution_text = _resource_display_text(merged.get("video_resolution"))
        size_text = _resource_size_text(merged)
        tags_text = _resource_display_text(merged.get("tags") or merged.get("video_tags"))
        subtitle_text = _resource_display_text(merged.get("subtitle"))
        release_name = _resource_display_text(merged.get("release_name"))
        description = _resource_display_text(merged.get("description"), max_len=220)
        hdhive_url = _resource_display_text(merged.get("hdhive_url"), max_len=220)
        note_text = _resource_collect_meta_text(
            merged,
            exact_keys=(
                "description", "remark", "remarks", "summary", "overview", "content",
                "desc", "intro", "introduction", "note", "notes", "resource_desc",
                "resource_description", "resource_summary", "resource_overview",
                "resource_intro", "resource_note",
            ),
            contains_tokens=("remark", "summary", "overview", "description", "desc", "intro", "note", "content"),
            max_items=6,
            max_len=420,
        ) or description
        source_label = _resource_source_label(merged)
        season_match = _resource_match_seasons(merged, requested_seasons) if requested_seasons else None
        resolution_match = _resource_match_resolution(merged, resolution_preference) if resolution_preference else None
        is_dolby = _resource_is_dolby(merged)
        if dolby_preference == "exclude" and is_dolby:
            continue

        detail = _build_self_service_detail([
            f"状态: {'已拥有/已解锁' if unlocked else (f'{points} 积分' if points is not None else '积分未知')}",
            f"官方: {'是' if official else '否'}",
            f"来源: {source_label}" if source_label else "",
            f"网盘: {_storage_guess_label(storage_guess)}",
            f"分辨率: {resolution_text}" if resolution_text else "",
            f"体积: {size_text}" if size_text else "",
            f"标签: {tags_text}" if tags_text else "",
            f"季匹配: {_match_state_label(season_match, '匹配', '不匹配')}" if requested_seasons else "",
            f"分辨率匹配: {_match_state_label(resolution_match, '匹配', '不匹配')}" if resolution_preference else "",
            f"杜比: {'是' if is_dolby else '否'}",
            f"备注: {note_text}" if note_text else "",
            f"副标题: {subtitle_text}" if subtitle_text else "",
            f"发布名: {release_name}" if release_name else "",
            f"链接: {full_url}" if full_url else "",
            f"影巢: {hdhive_url}" if hdhive_url else "",
            f"Slug: {slug}" if slug else "",
        ], max_lines=15, max_line_len=420)

        built.append({
            "slug": slug,
            "title": title,
            "summary": _format_resource_line(merged),
            "detail": detail,
            "note_text": note_text,
            "official": official,
            "unlocked": unlocked,
            "unlock_points": points,
            "resolution_text": resolution_text,
            "size_text": size_text,
            "tags_text": tags_text,
            "season_match": season_match,
            "resolution_match": resolution_match,
            "is_dolby": is_dolby,
            "storage_guess": storage_guess,
            "storage_guess_label": _storage_guess_label(storage_guess),
            "source_label": source_label,
            "full_url": full_url,
            "hdhive_url": hdhive_url,
            "last_action_status": "",
            "last_action_note": "",
            "last_action_at": 0,
        })

    if dolby_preference == "prefer" and built:
        built.sort(key=lambda item: (0 if item.get("is_dolby") else 1))

    return built, filtered_out, unknown_storage_count


def _is_115_url(url: str) -> bool:
    if not url:
        return False
    lower = str(url).lower()
    return ("115.com" in lower) or ("115cdn" in lower)


def _is_123_url(url: str) -> bool:
    if not url:
        return False
    lower = str(url).lower()
    return ("123pan.com" in lower) or ("123pan.cn" in lower)


def _build_self_service_detail(lines: list, max_lines: int = 8, max_line_len: int = 240) -> str:
    cleaned = []
    for item in (lines or []):
        text = str(item or '').strip()
        if not text:
            continue
        if len(text) > max_line_len:
            text = text[: max_line_len - 3] + "..."
        cleaned.append(text)
        if len(cleaned) >= max_lines:
            break
    return "\n".join(cleaned)


def _self_service_notify_result(target_ids: list, success: bool, detail: str = "", resolved: bool = False) -> None:
    if success:
        msg = "✅ 资源已入库，请等待3-5分钟后进入服务器观看。"
    elif resolved:
        msg = "⚠️ 已解析到资源链接，但入库失败。"
    else:
        msg = "❌ 资源未找到，请联系管理员。"
    detail = (detail or '').strip()
    if detail:
        msg = msg + "\n" + detail
    for tid in target_ids:
        _enqueue_message(tid, msg)
    return msg


def _self_service_notify_submit(target_ids: list, detail: str = "") -> None:
    msg = "📩 自助观影申请已提交，后台处理中。"
    detail = (detail or '').strip()
    if detail:
        msg = msg + "\n" + detail
    for tid in target_ids:
        _enqueue_message(tid, msg)
    return msg


def _self_service_notify_interactive_ready(target_ids: list, detail: str = "") -> None:
    msg = "🧩 已找到候选资源，请在页面手动选择转存。"
    detail = (detail or "").strip()
    if detail:
        msg = msg + "\n" + detail
    for tid in target_ids:
        _enqueue_message(tid, msg)
    return msg


def _get_self_service_notify_targets(config: dict) -> list:
    targets = _parse_target_user_ids(config.get("self_service_target_user_ids", ""))
    notify_targets = _parse_target_user_ids(config.get("self_service_notify_user_ids", ""))
    return notify_targets or targets


def _get_115_cookie(data: Optional[dict]) -> str:
    if not isinstance(data, dict):
        return ""
    return str(
        data.get("115_cookie")
        or data.get("web_115_cookie")
        or data.get("cookie_115")
        or ""
    ).strip()


def _set_115_cookie(config: dict, cookie: str) -> None:
    if not isinstance(config, dict):
        return
    value = str(cookie or "").strip()
    config["115_cookie"] = value
    config["web_115_cookie"] = value


def _get_115_target_cid(data: Optional[dict]) -> str:
    if not isinstance(data, dict):
        return ""
    return str(data.get("115_target_cid") or data.get("target_115_cid") or "").strip()


def _parse_115_cid_aliases_form(raw: str) -> dict:
    """解析配置页 115 目录别名 textarea：每行 '别名=CID'。

    兼容冒号/全角等号冒号分隔；值支持 '主CID|副CID'（任一侧可留空），
    各段允许 U_ 前缀；无法解析为数字段的行跳过。
    """
    aliases: dict = {}
    for line in str(raw or "").splitlines():
        line = line.strip()
        if not line or line.startswith('#'):
            continue
        line = line.replace('＝', '=').replace('：', ':')
        name = ""
        cid = ""
        for sep in ('=', ':'):
            if sep in line:
                name, _, cid = line.partition(sep)
                break
        name = name.strip()
        cid = cid.strip().replace('｜', '|')
        parts = [p.strip() for p in cid.split('|')]
        if len(parts) > 2:
            continue
        normed = []
        valid = True
        for part in parts:
            if part.upper().startswith('U_'):
                part = part.split('_')[-1]
            if part and not part.isdigit():
                valid = False
                break
            normed.append(part)
        if not valid or not any(normed):
            continue
        value = '|'.join(normed) if len(normed) == 2 else normed[0]
        if name:
            aliases[name] = value
    return aliases


def _build_115_transfer_payload(config: dict) -> dict:
    payload = {
        "115_cookie": _get_115_cookie(config),
        "115_target_cid": _get_115_target_cid(config),
    }
    payload.update(_build_hdhive_symedia_bridge_payload(config))
    return payload


def _build_emby_gap_self_service_queries(title: str, year: str = "") -> str:
    clean_title = str(title or "").strip()
    clean_year = str(year or "").strip()
    return " ".join(part for part in (clean_title, clean_year, "电视剧") if part)


def _get_self_service_runtime(config: dict) -> dict:
    targets = _parse_target_user_ids(config.get("self_service_target_user_ids", ""))
    notify_targets = _parse_target_user_ids(config.get("self_service_notify_user_ids", ""))
    effective_targets = notify_targets or targets
    try:
        max_results = int(config.get("self_service_search_max_results", 5) or 5)
    except Exception:
        max_results = 5
    max_results = max(1, min(max_results, 20))
    open_api_local_rate_limit = _normalize_self_service_open_api_rate_limit_per_minute(
        config.get("self_service_open_api_rate_limit_per_minute"),
        default=_HDHIVE_OPEN_API_RATE_LIMIT_MAX_REQUESTS,
    )
    base_url = (config.get("hdhive_base_url") or "https://re0.me").strip() or "https://re0.me"
    tmdb_key = ""
    try:
        tmdb_key = (config.get("drama_calendar", {}).get("tmdb_api_key") or "").strip()
    except Exception:
        tmdb_key = ""
    hdhive_api_key = (config.get("hdhive_open_api_key") or "").strip()
    hdhive_access_token, hdhive_refresh_token = _get_hdhive_open_api_tokens(config)
    hdhive_relay = _hdhive_open_api_relay_client_config(config)
    hdhive_symedia_bridge = _symedia_bridge_client_config(config)
    use_open_api = _parse_config_bool(config.get("self_service_use_open_api"), default=False)
    resource_provider = _normalize_self_service_resource_provider(config.get("self_service_resource_provider"))
    hdhive_open_api_direct_ready = bool(hdhive_api_key and (hdhive_access_token or hdhive_refresh_token))
    hdhive_open_api_ready = bool(
        hdhive_open_api_direct_ready
        or hdhive_relay.get("ready")
        or hdhive_symedia_bridge.get("ready")
    )
    if resource_provider == "hdhive":
        use_open_api = True
    return {
        "enabled": bool(config.get("self_service_enabled", False)),
        "targets": targets,
        "notify_targets": notify_targets,
        "effective_targets": effective_targets,
        "max_results": max_results,
        "hdhive_api_key": hdhive_api_key,
        "hdhive_open_api_access_token": hdhive_access_token,
        "hdhive_open_api_refresh_token": hdhive_refresh_token,
        "hdhive_open_api_relay_enabled": bool(hdhive_relay.get("enabled")),
        "hdhive_open_api_relay_base_url": hdhive_relay.get("base_url") or "",
        "hdhive_open_api_relay_token": hdhive_relay.get("token") or "",
        "hdhive_open_api_relay_ready": bool(hdhive_relay.get("ready")),
        "hdhive_open_api_direct_ready": hdhive_open_api_direct_ready,
        "hdhive_symedia_bridge_enabled": bool(hdhive_symedia_bridge.get("enabled")),
        "hdhive_symedia_bridge_base_url": hdhive_symedia_bridge.get("base_url") or "",
        "hdhive_symedia_bridge_username": hdhive_symedia_bridge.get("username") or "",
        "hdhive_symedia_bridge_password": hdhive_symedia_bridge.get("password") or "",
        "hdhive_symedia_bridge_relay_enabled": bool(hdhive_symedia_bridge.get("relay_enabled")),
        "hdhive_symedia_bridge_relay_base_url": hdhive_symedia_bridge.get("relay_base_url") or "",
        "hdhive_symedia_bridge_relay_token": hdhive_symedia_bridge.get("relay_token") or "",
        "hdhive_symedia_bridge_relay_ready": bool(hdhive_symedia_bridge.get("relay_ready")),
        "hdhive_symedia_bridge_cloud_type": hdhive_symedia_bridge.get("cloud_type") or "channel_115",
        "hdhive_symedia_bridge_transfer_mode": hdhive_symedia_bridge.get("transfer_mode") or "local_115",
        "hdhive_symedia_bridge_share_resolve_path": hdhive_symedia_bridge.get("share_resolve_path") or "",
        "hdhive_symedia_bridge_115_parent_id": hdhive_symedia_bridge.get("parent_id") or "",
        "hdhive_symedia_bridge_115_parent_name": hdhive_symedia_bridge.get("parent_name") or "",
        "hdhive_symedia_bridge_ready": bool(hdhive_symedia_bridge.get("ready")),
        "hdhive_symedia_bridge_transfer_ready": bool(hdhive_symedia_bridge.get("transfer_ready")),
        "use_open_api": use_open_api,
        "resource_provider": resource_provider,
        "open_api_local_rate_limit_per_minute": open_api_local_rate_limit,
        "open_api_no_site_fallback": _parse_config_bool(config.get("self_service_open_api_no_site_fallback"), default=True),
        "allow_open_api_direct": _parse_config_bool(config.get("hdhive_open_api_direct_unlock"), default=False),
        "storage_mode": _normalize_self_service_storage_mode(config.get("self_service_storage_mode", "any")),
        "base_url": base_url,
        "tmdb_api_key": tmdb_key,
    }


def _runtime_hdhive_open_api_ready(runtime: dict) -> bool:
    if not isinstance(runtime, dict):
        return False
    readiness_keys = (
        "hdhive_open_api_direct_ready",
        "hdhive_open_api_relay_ready",
        "hdhive_symedia_bridge_ready",
    )
    if any(key in runtime for key in readiness_keys):
        return bool(
            runtime.get("hdhive_open_api_direct_ready")
            or runtime.get("hdhive_open_api_relay_ready")
            or runtime.get("hdhive_symedia_bridge_ready")
        )
    return bool(runtime.get("hdhive_api_key") or runtime.get("hdhive_open_api_key"))


def _normalize_self_service_requester_account(raw) -> str:
    text = str(raw or "").strip()
    if not text:
        return ""
    # Keep the account concise and stable for matching/logging.
    text = re.sub(r"\s+", " ", text)
    if len(text) > 64:
        text = text[:64]
    return text


def _resolve_self_service_emby_runtime(config: dict) -> dict:
    drama_cfg = config.get("drama_calendar") if isinstance(config.get("drama_calendar"), dict) else {}
    emby_cfg = _normalize_emby_gap_fill_config(drama_cfg.get("emby_gap_fill"))
    base_url = str(emby_cfg.get("base_url") or "").strip().rstrip("/")
    api_key = str(emby_cfg.get("api_key") or "").strip()
    return {
        "base_url": base_url,
        "api_key": api_key,
    }


def _resolve_self_service_emby_binding(config: dict, requester_account: str) -> tuple[dict, str]:
    account = _normalize_self_service_requester_account(requester_account)
    if not account:
        return {}, "请填写 Emby 账户。"

    binding = {
        "account": account,
        "name": account,
        "id": "",
        "verified": False,
    }

    emby_runtime = _resolve_self_service_emby_runtime(config)
    base_url = emby_runtime.get("base_url") or ""
    api_key = emby_runtime.get("api_key") or ""

    # If Emby runtime is not configured, keep textual account binding only.
    if not base_url or not api_key:
        return binding, ""

    ok, payload, err = _emby_request_json(
        base_url,
        api_key,
        "/Users/Query",
        params={"Limit": "200"},
        timeout=20,
    )
    if not ok:
        return {}, f"Emby 用户校验失败：{err or '请求失败'}"

    items = payload.get("Items") if isinstance(payload, dict) else None
    if not isinstance(items, list) or not items:
        return {}, "Emby 用户校验失败：用户列表为空"

    account_norm = _normalize_title_for_match(account)
    account_lower = account.lower()

    matched = None
    for item in items:
        if not isinstance(item, dict):
            continue
        user_id = str(item.get("Id") or item.get("id") or "").strip()
        user_name = str(
            item.get("Name")
            or item.get("name")
            or item.get("UserName")
            or item.get("username")
            or ""
        ).strip()
        user_name_norm = _normalize_title_for_match(user_name)
        user_id_lower = user_id.lower()
        user_name_lower = user_name.lower()
        if account and user_id and (account == user_id or account_lower == user_id_lower):
            matched = item
            break
        if account and user_name and account_lower == user_name_lower:
            matched = item
            break
        if account_norm and user_name_norm and account_norm == user_name_norm:
            matched = item
            break

    if not isinstance(matched, dict):
        return {}, f"未找到对应 Emby 用户：{account}"

    binding["id"] = str(matched.get("Id") or matched.get("id") or "").strip()
    binding["name"] = str(
        matched.get("Name")
        or matched.get("name")
        or matched.get("UserName")
        or matched.get("username")
        or account
    ).strip() or account
    binding["verified"] = True
    return binding, ""


def _format_self_service_emby_binding_label(binding: dict) -> str:
    if not isinstance(binding, dict):
        return ""
    name = str(binding.get("name") or binding.get("account") or "").strip()
    user_id = str(binding.get("id") or "").strip()
    verified = bool(binding.get("verified"))
    if not name:
        return ""
    if user_id:
        return f"{name} ({user_id})"
    if verified:
        return name
    return f"{name}（未校验）"


_SELF_SERVICE_PUBLIC_EMBY_SESSION_KEY = "self_service_public_emby_auth"
_SELF_SERVICE_PUBLIC_ACCESS_SESSION_KEY = "self_service_public_access_granted"


def _self_service_public_access_digest(raw_key: str) -> str:
    token = str(raw_key or "").strip()
    if not token:
        return ""
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _set_self_service_public_access_granted(raw_key: str) -> None:
    digest = _self_service_public_access_digest(raw_key)
    if not digest:
        return
    session[_SELF_SERVICE_PUBLIC_ACCESS_SESSION_KEY] = {
        "digest": digest,
        "at": time.time(),
    }


def _has_self_service_public_access_granted(raw_key: str) -> bool:
    token = str(raw_key or "").strip()
    if not token:
        return True
    info = session.get(_SELF_SERVICE_PUBLIC_ACCESS_SESSION_KEY)
    if not isinstance(info, dict):
        return False
    digest = str(info.get("digest") or "").strip()
    return bool(digest and digest == _self_service_public_access_digest(token))


def _clear_self_service_public_access_granted() -> None:
    session.pop(_SELF_SERVICE_PUBLIC_ACCESS_SESSION_KEY, None)


def _set_self_service_public_emby_session(binding: dict) -> None:
    if not isinstance(binding, dict):
        return
    account = _normalize_self_service_requester_account(binding.get("account") or binding.get("name") or "")
    if not account:
        return
    session[_SELF_SERVICE_PUBLIC_EMBY_SESSION_KEY] = {
        "account": account,
        "name": str(binding.get("name") or account).strip() or account,
        "id": str(binding.get("id") or "").strip(),
        "verified": bool(binding.get("verified")),
        "at": time.time(),
    }


def _get_self_service_public_emby_session() -> dict:
    raw = session.get(_SELF_SERVICE_PUBLIC_EMBY_SESSION_KEY)
    if not isinstance(raw, dict):
        return {}

    account = _normalize_self_service_requester_account(raw.get("account") or raw.get("name") or "")
    if not account:
        session.pop(_SELF_SERVICE_PUBLIC_EMBY_SESSION_KEY, None)
        return {}

    try:
        login_ts = float(raw.get("at") or 0)
    except Exception:
        login_ts = 0
    ttl = int(SELF_SERVICE_PUBLIC_EMBY_AUTH_TTL_SECONDS or 0)
    if ttl > 0 and login_ts and (time.time() - login_ts > ttl):
        session.pop(_SELF_SERVICE_PUBLIC_EMBY_SESSION_KEY, None)
        return {}

    binding = {
        "account": account,
        "name": str(raw.get("name") or account).strip() or account,
        "id": str(raw.get("id") or "").strip(),
        "verified": bool(raw.get("verified")),
    }
    return binding


def _clear_self_service_public_emby_session() -> None:
    session.pop(_SELF_SERVICE_PUBLIC_EMBY_SESSION_KEY, None)


def _clear_self_service_public_auth_session() -> None:
    _clear_self_service_public_emby_session()
    _clear_self_service_public_access_granted()


def _emby_authenticate_public_user(base_url: str, username: str, password: str, timeout: int = 20) -> tuple[dict, str]:
    normalized_base = str(base_url or "").strip().rstrip("/")
    account = _normalize_self_service_requester_account(username)
    passwd = str(password or "")
    if not normalized_base:
        return {}, "Emby 未配置（请先在 Emby 管理中设置 Emby 地址）。"
    if not account:
        return {}, "请填写 Emby 账户。"
    if not passwd:
        return {}, "请填写 Emby 密码。"

    try:
        timeout_seconds = max(5, int(timeout or 20))
    except Exception:
        timeout_seconds = 20

    auth_header = (
        'MediaBrowser Client="tg-file-monitor", '
        'Device="SelfServicePublic", DeviceId="tg-file-monitor-self-service-public", Version="1.0.0"'
    )
    headers = {
        "User-Agent": "tg-file-monitor/self-service-public",
        "Accept": "application/json",
        "Content-Type": "application/json",
        "X-Emby-Authorization": auth_header,
    }
    payload = {
        "Username": account,
        "Pw": passwd,
    }

    paths = ["/Users/AuthenticateByName"]
    if "/emby" not in normalized_base.lower():
        paths.append("/emby/Users/AuthenticateByName")

    errors = []
    for path in paths:
        url = f"{normalized_base}{path}"
        try:
            resp = requests.post(url, headers=headers, json=payload, timeout=timeout_seconds)
        except Exception as e:
            errors.append(f"{path}: {e}")
            continue

        resp_payload = None
        try:
            resp_payload = resp.json()
        except Exception:
            resp_payload = None

        if resp.status_code >= 400:
            detail = ""
            if isinstance(resp_payload, dict):
                detail = str(
                    resp_payload.get("Message")
                    or resp_payload.get("message")
                    or resp_payload.get("error")
                    or resp_payload.get("ErrorMessage")
                    or ""
                ).strip()
            if not detail:
                detail = (resp.text or "").strip()[:200]
            if not detail:
                detail = f"HTTP {resp.status_code}"
            errors.append(f"{path}: {detail}")
            continue

        data = resp_payload if isinstance(resp_payload, dict) else {}
        user = data.get("User") if isinstance(data.get("User"), dict) else {}
        user_id = str(user.get("Id") or user.get("id") or "").strip()
        user_name = str(
            user.get("Name")
            or user.get("name")
            or user.get("UserName")
            or user.get("username")
            or account
        ).strip() or account
        binding = {
            "account": account,
            "name": user_name,
            "id": user_id,
            "access_token": str(data.get("AccessToken") or data.get("AccessToken".lower()) or "").strip(),
            "verified": True,
        }
        return binding, ""

    if errors:
        return {}, f"Emby 登录失败：{errors[-1]}"
    return {}, "Emby 登录失败。"


def _submit_self_service_request(
    config: dict,
    runtime: dict,
    *,
    source_label: str,
    endpoint: str,
    disabled_message: str,
    missing_targets_message: str,
    requester_binding_override: Optional[dict] = None,
):
    if not runtime.get("enabled"):
        flash(disabled_message, "warning")
        return redirect(url_for(endpoint))

    resource_provider = _normalize_self_service_resource_provider(runtime.get("resource_provider"))
    wants_hdhive = resource_provider == "hdhive"
    effective_use_open_api = bool(runtime.get("use_open_api") or wants_hdhive)
    if wants_hdhive:
        if not _runtime_hdhive_open_api_ready(runtime):
            flash("未配置 HDHive Open API 应用 Secret + OAuth Token、中转站或 Symedia 桥接，无法使用影巢搜索。", "error")
            return redirect(url_for(endpoint))

    if not runtime.get("effective_targets"):
        flash(missing_targets_message, "error")
        return redirect(url_for(endpoint))

    title = (request.form.get("title") or "").strip()
    if not title:
        flash("请填写影片或剧集名称。", "warning")
        return redirect(url_for(endpoint))

    request_type = (request.form.get("type") or "").strip()
    if wants_hdhive and effective_use_open_api and not _self_service_request_type_to_media_type(request_type):
        flash("Open API 模式下请先选择类型：电影/电视剧（避免电影/电视剧双搜以减少 API 调用）。", "error")
        return redirect(url_for(endpoint))
    request_year = (request.form.get("year") or "").strip()
    requester_account = _normalize_self_service_requester_account(request.form.get("requester_account") or "")
    requester_binding = {}
    requester_label = ""
    if isinstance(requester_binding_override, dict) and requester_binding_override:
        binding_account = _normalize_self_service_requester_account(
            requester_binding_override.get("account")
            or requester_binding_override.get("name")
            or requester_account
            or ""
        )
        if not binding_account:
            flash("请先使用 Emby 账号登录。", "error")
            return redirect(url_for(endpoint))
        requester_binding = {
            "account": binding_account,
            "name": str(requester_binding_override.get("name") or binding_account).strip() or binding_account,
            "id": str(requester_binding_override.get("id") or "").strip(),
            "verified": bool(requester_binding_override.get("verified")),
        }
        requester_account = binding_account
        requester_label = _format_self_service_emby_binding_label(requester_binding)
    elif requester_account:
        requester_binding, requester_error = _resolve_self_service_emby_binding(config, requester_account)
        if requester_error:
            flash(requester_error, "error")
            return redirect(url_for(endpoint))
        requester_label = _format_self_service_emby_binding_label(requester_binding)

    request_note = ""
    if requester_label:
        request_note = f"requester={requester_label}"
    dolby_preference = (request.form.get("dolby_preference") or "any").strip().lower()
    if dolby_preference not in ("any", "prefer", "exclude"):
        dolby_preference = "any"
    advanced_mode = (request.form.get("advanced_mode") or "off").strip().lower() == "on"
    season_raw = (request.form.get("season") or "").strip()
    season_val = season_raw or None
    resolution_pref = _normalize_resolution_pref(request.form.get("resolution") or "")

    query_parts = [title]
    if request_year:
        query_parts.append(request_year)
    if request_type:
        query_parts.append(request_type)
    query = " ".join([p for p in query_parts if p])

    request_id = uuid.uuid4().hex
    payload = {
        "query": query,
        "title": title,
        "targets": runtime.get("targets") or [],
        "notify_targets": runtime.get("effective_targets") or [],
        "max_results": runtime.get("max_results", 5),
        "base_url": runtime.get("base_url") or "https://re0.me",
        "type": request_type,
        "year": request_year,
        "note": request_note,
        "hdhive_url": "",
        "tmdb_api_key": runtime.get("tmdb_api_key") or "",
        "tmdb_id": "",
        "use_open_api": effective_use_open_api,
        "resource_provider": resource_provider,
        "open_api_local_rate_limit_per_minute": int(runtime.get("open_api_local_rate_limit_per_minute") or _HDHIVE_OPEN_API_RATE_LIMIT_MAX_REQUESTS),
        "open_api_no_site_fallback": bool(runtime.get("open_api_no_site_fallback", True)),
        "hdhive_open_api_key": runtime.get("hdhive_api_key") or "",
        "hdhive_open_api_access_token": runtime.get("hdhive_open_api_access_token") or "",
        "hdhive_open_api_refresh_token": runtime.get("hdhive_open_api_refresh_token") or "",
        "hdhive_open_api_relay_enabled": bool(runtime.get("hdhive_open_api_relay_enabled")),
        "hdhive_open_api_relay_base_url": runtime.get("hdhive_open_api_relay_base_url") or "",
        "hdhive_open_api_relay_token": runtime.get("hdhive_open_api_relay_token") or "",
        "hdhive_symedia_bridge_enabled": bool(runtime.get("hdhive_symedia_bridge_enabled")),
        "hdhive_symedia_bridge_base_url": runtime.get("hdhive_symedia_bridge_base_url") or "",
        "hdhive_symedia_bridge_username": runtime.get("hdhive_symedia_bridge_username") or "",
        "hdhive_symedia_bridge_password": runtime.get("hdhive_symedia_bridge_password") or "",
        "hdhive_symedia_bridge_relay_enabled": bool(runtime.get("hdhive_symedia_bridge_relay_enabled")),
        "hdhive_symedia_bridge_relay_base_url": runtime.get("hdhive_symedia_bridge_relay_base_url") or "",
        "hdhive_symedia_bridge_relay_token": runtime.get("hdhive_symedia_bridge_relay_token") or "",
        "hdhive_symedia_bridge_cloud_type": runtime.get("hdhive_symedia_bridge_cloud_type") or "channel_115",
        "hdhive_symedia_bridge_transfer_mode": runtime.get("hdhive_symedia_bridge_transfer_mode") or "local_115",
        "hdhive_symedia_bridge_share_resolve_path": runtime.get("hdhive_symedia_bridge_share_resolve_path") or "",
        "hdhive_symedia_bridge_115_parent_id": runtime.get("hdhive_symedia_bridge_115_parent_id") or "",
        "hdhive_symedia_bridge_115_parent_name": runtime.get("hdhive_symedia_bridge_115_parent_name") or "",
        "open_api_direct_unlock": bool(runtime.get("allow_open_api_direct")),
        "unlock_threshold": 0,
        "storage_mode": runtime.get("storage_mode") or "any",
        "dolby_preference": dolby_preference,
        "season": season_val,
        "resolution": resolution_pref,
        "advanced_mode": advanced_mode,
        "request_id": request_id,
        "requester_account": requester_account,
        "emby_user_name": str(requester_binding.get("name") or requester_account or "").strip(),
        "emby_user_id": str(requester_binding.get("id") or "").strip(),
        "emby_user_verified": bool(requester_binding.get("verified")),
    }
    payload.update(_build_115_transfer_payload(config))

    processing_detail = _build_self_service_detail([
        f"Emby用户: {requester_label}" if requester_label else "",
        f"片名: {title}" if title else "",
        f"年份: {request_year}" if request_year else "",
    ])
    _set_self_service_result(
        request_id,
        "processing",
        "正在解析中，请稍候。",
        processing_detail,
        extras={
            "requester_account": requester_account,
            "emby_user_name": str(requester_binding.get("name") or requester_account or "").strip(),
            "emby_user_id": str(requester_binding.get("id") or "").strip(),
            "emby_user_verified": bool(requester_binding.get("verified")),
            "request_title": title,
            "request_year": request_year,
            "request_type": request_type,
            "request_season": season_val or "",
            "request_resolution": resolution_pref or "",
        },
    )
    submit_detail = _build_self_service_detail([
        f"来源: {source_label}",
        f"Emby用户: {requester_label}" if requester_label else "",
        f"片名: {title}" if title else "",
        f"类型: {request_type}" if request_type else "",
        f"年份: {request_year}" if request_year else "",
        f"模式: {'高级交互' if advanced_mode else '自动入库'}",
        f"杜比: {_dolby_preference_label(dolby_preference)}" if dolby_preference != "any" else "",
        f"RID: {request_id}",
    ])
    _self_service_notify_submit(runtime.get("effective_targets") or [], submit_detail)
    threading.Thread(target=_run_self_service_request, args=(payload,), daemon=True).start()
    flash("已提交申请，后台处理中。结果将在页面内展示。", "success")
    return redirect(url_for(endpoint, rid=request_id))


def _try_local_115_share_transfer(real_url: str, payload: dict) -> tuple[bool, str]:
    if not real_url or not _is_115_url(real_url):
        return False, "not_115_url"
    cookie = _get_115_cookie(payload)
    target_cid = _get_115_target_cid(payload)
    if not cookie or not target_cid:
        return False, "missing_115_config"
    if not Client115:
        return False, "client_missing"
    try:
        client = Client115(cookie=cookie)
    except Exception as e:
        return False, f"client_init:{e}"

    timeout_seconds = 90
    try:
        raw_timeout = payload.get("115_transfer_timeout_seconds") or payload.get("transfer_115_timeout_seconds")
        if raw_timeout:
            timeout_seconds = max(20, min(300, int(raw_timeout)))
    except Exception:
        timeout_seconds = 90

    api_timeout_seconds = max(10, min(30, timeout_seconds - 10))
    try:
        raw_api_timeout = payload.get("115_share_api_timeout_seconds") or payload.get("share_115_api_timeout_seconds")
        if raw_api_timeout:
            api_timeout_seconds = max(10, min(600, int(raw_api_timeout)))
    except Exception:
        api_timeout_seconds = max(10, min(30, timeout_seconds - 10))

    def _receive_once():
        return client.receive_share_link(
            real_url,
            target_cid=target_cid,
            accept_all=True,
            api_timeout_seconds=api_timeout_seconds,
        )

    try:
        executor = ThreadPoolExecutor(max_workers=1)
        future = executor.submit(_receive_once)
        try:
            result = future.result(timeout=timeout_seconds)
        finally:
            executor.shutdown(wait=False, cancel_futures=True)
        if isinstance(result, dict) and result.get("success"):
            return True, "transfer_ok"
        if isinstance(result, dict):
            return False, result.get("message") or "transfer_failed"
        return False, "transfer_failed"
    except FuturesTimeoutError:
        return False, f"115 转存超时（{timeout_seconds}秒），链接已解析，可稍后重试或手动转存"
    except Exception as e:
        return False, str(e)


def _try_115_share_transfer(real_url: str, payload: dict, log_context: Optional[dict] = None) -> tuple[bool, str]:
    started_at = time.time()
    transfer_link = str(real_url or "").strip()
    effective_payload = dict(payload) if isinstance(payload, dict) else {}
    context = log_context if isinstance(log_context, dict) else {}
    context_title = _transfer_log_pick_title(
        context.get("title"),
        context.get("content"),
        context.get("movie_title"),
        context.get("media_title"),
        context.get("query"),
    )
    if context_title:
        effective_payload.setdefault("title", context_title)
        effective_payload.setdefault("request_title", context_title)
        effective_payload.setdefault("content", context_title)
    if real_url and _is_hdhive_resource_url(real_url):
        symedia_result = _symedia_bridge_transfer_url(real_url, effective_payload, return_link=True)
        if isinstance(symedia_result, tuple) and len(symedia_result) >= 3:
            symedia_ok, symedia_note, symedia_link = symedia_result[:3]
        else:
            symedia_ok, symedia_note = symedia_result
            symedia_link = ""
        if symedia_link:
            transfer_link = symedia_link
        if symedia_ok or symedia_note not in ("symedia_not_configured", "not_hdhive_resource_url"):
            _record_115_transfer_attempt(
                real_url,
                effective_payload,
                symedia_ok,
                symedia_note,
                started_at=started_at,
                log_context=log_context,
                transfer_link=transfer_link,
            )
            return symedia_ok, symedia_note
    local_ok, local_note = _try_local_115_share_transfer(real_url, effective_payload)
    _record_115_transfer_attempt(
        real_url,
        effective_payload,
        local_ok,
        local_note,
        started_at=started_at,
        log_context=log_context,
        transfer_link=transfer_link,
    )
    return local_ok, local_note


def _storage_mode_label(mode: str) -> str:
    if mode == "115":
        return "115"
    if mode == "123":
        return "123"
    if mode == "115_123":
        return "115/123"
    return "不限"


def _match_storage_mode(url: str, mode: str) -> bool:
    mode = (mode or "any").lower()
    if mode == "any":
        return True
    if mode == "115":
        return _is_115_url(url)
    if mode == "123":
        return _is_123_url(url)
    if mode == "115_123":
        return _is_115_url(url) or _is_123_url(url)
    return True


_DOLBY_DV_TOKEN_RE = re.compile(r'\bDV\b', re.IGNORECASE)


def _dolby_preference_label(pref: str) -> str:
    pref = (pref or "any").lower()
    if pref == "prefer":
        return "首选杜比"
    if pref == "exclude":
        return "排除杜比"
    return "不指定"


def _normalize_resolution_pref(raw: str) -> str:
    s = (raw or "").strip().lower()
    if not s or s in ("any", "不限", "不指定"):
        return ""
    if s in ("4k", "2160", "2160p", "uhd"):
        return "2160p"
    if s in ("1080", "1080p", "fhd"):
        return "1080p"
    if s in ("720", "720p", "hd"):
        return "720p"
    if s in ("480", "480p", "sd"):
        return "480p"
    return ""


def _resolution_preference_label(pref: str) -> str:
    pref = _normalize_resolution_pref(pref)
    if pref == "2160p":
        return "4K/2160P"
    if pref == "1080p":
        return "1080P"
    if pref == "720p":
        return "720P"
    if pref == "480p":
        return "480P"
    return "不指定"


_RESOLUTION_PATTERNS = {
    "2160p": re.compile(r'(2160p|4k|uhd)', re.IGNORECASE),
    "1080p": re.compile(r'(1080p|1080)', re.IGNORECASE),
    "720p": re.compile(r'(720p|720)', re.IGNORECASE),
    "480p": re.compile(r'(480p|480)', re.IGNORECASE),
}


def _text_match_resolution(text: str, pref: str) -> Optional[bool]:
    pref = _normalize_resolution_pref(pref)
    if not text or not pref:
        return None
    hay = str(text)
    pref_pat = _RESOLUTION_PATTERNS.get(pref)
    if pref_pat and pref_pat.search(hay):
        return True
    for key, pat in _RESOLUTION_PATTERNS.items():
        if key == pref:
            continue
        if pat.search(hay):
            return False
    return None


def _resource_match_resolution(item: dict, pref: str) -> Optional[bool]:
    pref = _normalize_resolution_pref(pref)
    if not pref or not isinstance(item, dict):
        return None
    resolutions = item.get("video_resolution")
    if isinstance(resolutions, (list, tuple)):
        found_other = False
        for res in resolutions:
            res_str = str(res).lower()
            if pref in res_str:
                return True
            if _text_match_resolution(res_str, pref) is False:
                found_other = True
        if found_other:
            return False
    for key in ("title", "name", "resource_title", "resource_name", "subtitle", "release_name", "description"):
        val = item.get(key)
        if val:
            match = _text_match_resolution(str(val), pref)
            if match is not None:
                return match
    return None


def _text_has_dolby(text: str) -> bool:
    if not text:
        return False
    if "杜比" in text or "全景声" in text:
        return True
    lower = text.lower()
    if "dolby" in lower or "atmos" in lower or "dovi" in lower:
        return True
    if _DOLBY_DV_TOKEN_RE.search(text):
        return True
    return False


def _resource_is_dolby(item: dict) -> bool:
    if not isinstance(item, dict):
        return False
    parts = []
    for key in ("title", "name", "resource_title", "resource_name", "subtitle", "release_name", "description"):
        value = item.get(key)
        if isinstance(value, str) and value.strip():
            parts.append(value.strip())
    for key in ("tags", "video_resolution", "video_tags"):
        value = item.get(key)
        if isinstance(value, (list, tuple)):
            parts.extend([str(v).strip() for v in value if str(v).strip()])
        elif isinstance(value, str) and value.strip():
            parts.append(value.strip())
    text = " ".join(parts)
    if not text:
        try:
            text = json.dumps(item, ensure_ascii=False)
        except Exception:
            text = ""
    return _text_has_dolby(text)


def _normalize_hdhive_url(url: str, base_url: str) -> str:
    url = (url or "").strip()
    if not url:
        return ""
    if url.startswith("http"):
        return url
    base_url = (base_url or "https://re0.me").rstrip("/")
    slug = url.strip('/')
    return f"{base_url}/resource/115/{slug}"


def _build_hdhive_site_resource_item(url: str, *, base_url: str, title: str = "", index: int = 1) -> dict:
    hdhive_url = _normalize_hdhive_url(url, base_url)
    slug = _normalize_hdhive_test_slug(hdhive_url)
    title_text = str(title or "").strip() or f"影巢候选 {index}"
    return {
        "slug": slug,
        "title": title_text,
        "resource_title": title_text,
        "release_name": title_text,
        "provider": "hdhive",
        "_source": "hdhive_site",
        "source": "影巢站点搜索",
        "storage_type": "115",
        "tags": ["影巢", "站点搜索", "115"],
        "description": f"影巢页面: {hdhive_url}" if hdhive_url else "",
        "hdhive_url": hdhive_url,
    }


def _hdhive_url_is_dolby(url: str, base_url: str, cache: Optional[dict] = None) -> Optional[bool]:
    if not url:
        return None
    url = _normalize_hdhive_url(url, base_url)
    if cache is not None and url in cache:
        return cache[url]
    if _text_has_dolby(url):
        if cache is not None:
            cache[url] = True
        return True
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
        "Referer": f"{(base_url or 'https://re0.me').rstrip('/')}/",
    }
    try:
        resp = _requests_get(url, timeout=12, headers=headers, proxy_scope="service")
        html_text = resp.text or ""
    except Exception:
        html_text = ""
    if not html_text:
        if cache is not None:
            cache[url] = None
        return None
    result = _text_has_dolby(html_text)
    if cache is not None:
        cache[url] = result
    return result


def _enqueue_message(chat_id, text: str) -> bool:
    if not chat_id or not text:
        return False
    record = {"chat_id": chat_id, "text": text}
    with _MESSAGE_QUEUE_LOCK:
        pending = []
        try:
            if os.path.exists(MESSAGE_QUEUE_FILE):
                with open(MESSAGE_QUEUE_FILE, 'r', encoding='utf-8') as f:
                    data = json.load(f)
                if isinstance(data, list):
                    pending = data
        except Exception:
            pending = []
        pending.append(record)
        tmp_path = MESSAGE_QUEUE_FILE + '.tmp'
        try:
            os.makedirs(os.path.dirname(MESSAGE_QUEUE_FILE) or '.', exist_ok=True)
            with open(tmp_path, 'w', encoding='utf-8') as f:
                json.dump(pending, f, ensure_ascii=False, indent=2)
            os.replace(tmp_path, MESSAGE_QUEUE_FILE)
            return True
        except Exception:
            try:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except Exception:
                pass
    return False


def _append_self_service_log(lines):
    try:
        os.makedirs(LOG_DIR, exist_ok=True)
        with open(SELF_SERVICE_LOG_FILE, 'a', encoding='utf-8') as f:
            for line in (lines or []):
                f.write(str(line).rstrip('\n') + '\n')
        _trim_business_log_file_if_needed(SELF_SERVICE_LOG_FILE)
    except Exception:
        pass


def _extract_next_data_json(html_text: str):
    if not html_text:
        return None
    try:
        m = re.search(
            r'<script[^>]+id=["\']__NEXT_DATA__["\'][^>]*>(.*?)</script>',
            html_text,
            flags=re.S | re.IGNORECASE,
        )
        if not m:
            return None
        raw = m.group(1).strip()
        if not raw:
            return None
        return json.loads(raw)
    except Exception:
        return None


def _load_self_service_results() -> dict:
    if not os.path.exists(SELF_SERVICE_RESULT_FILE):
        return {}
    try:
        with open(SELF_SERVICE_RESULT_FILE, 'r', encoding='utf-8') as f:
            data = json.load(f)
        if isinstance(data, dict):
            return data
    except Exception:
        pass
    return {}


def _save_self_service_results(data: dict) -> None:
    tmp_path = SELF_SERVICE_RESULT_FILE + '.tmp'
    try:
        os.makedirs(os.path.dirname(SELF_SERVICE_RESULT_FILE) or '.', exist_ok=True)
        with open(tmp_path, 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.replace(tmp_path, SELF_SERVICE_RESULT_FILE)
    except Exception:
        try:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
        except Exception:
            pass


def _prune_self_service_results(data: dict, return_changed: bool = False):
    changed = False
    if not isinstance(data, dict):
        return ({}, True) if return_changed else {}
    now = time.time()
    ttl = SELF_SERVICE_RESULT_TTL_SECONDS
    for key, value in list(data.items()):
        if not isinstance(value, dict):
            data.pop(key, None)
            changed = True
            continue
        ts = value.get("updated_at") or value.get("created_at") or 0
        try:
            ts_val = float(ts)
        except Exception:
            ts_val = 0
        if isinstance(ttl, (int, float)) and ttl > 0:
            if ts_val and now - ts_val > ttl:
                data.pop(key, None)
                changed = True

    if len(data) > SELF_SERVICE_RESULT_MAX_ITEMS:
        def _score(item):
            value = item[1]
            ts = value.get("updated_at") or value.get("created_at") or 0
            try:
                return float(ts)
            except Exception:
                return 0
        ordered = sorted(data.items(), key=_score, reverse=True)
        data = dict(ordered[:SELF_SERVICE_RESULT_MAX_ITEMS])
        changed = True
    return (data, changed) if return_changed else data


def _extract_self_service_requester_from_entry(entry: dict) -> dict:
    if not isinstance(entry, dict):
        return {}
    account = _normalize_self_service_requester_account(
        entry.get("requester_account")
        or entry.get("emby_user_name")
        or ""
    )
    user_name = str(entry.get("emby_user_name") or account or "").strip()
    user_id = str(entry.get("emby_user_id") or "").strip()
    verified = bool(entry.get("emby_user_verified"))
    if not account and not user_name and not user_id:
        return {}
    return {
        "account": account or _normalize_self_service_requester_account(user_name),
        "name": user_name or account,
        "id": user_id,
        "verified": verified,
    }


def _self_service_entry_belongs_to_binding(entry: dict, binding: dict) -> bool:
    if not isinstance(entry, dict) or not isinstance(binding, dict):
        return False

    bind_id = str(binding.get("id") or "").strip().lower()
    bind_account = _normalize_self_service_requester_account(
        binding.get("account")
        or binding.get("name")
        or ""
    )
    bind_account_norm = _normalize_title_for_match(bind_account)

    owner = _extract_self_service_requester_from_entry(entry)
    owner_id = str(owner.get("id") or "").strip().lower()
    owner_account = _normalize_self_service_requester_account(
        owner.get("account")
        or owner.get("name")
        or ""
    )
    owner_account_norm = _normalize_title_for_match(owner_account)

    if bind_id and owner_id:
        return bind_id == owner_id
    if bind_account_norm and owner_account_norm:
        return bind_account_norm == owner_account_norm
    return False


def _set_self_service_result(request_id: str, status: str, message: str, detail: str = "", extras: Optional[dict] = None) -> None:
    rid = (request_id or "").strip()
    if not rid:
        return
    with _SELF_SERVICE_RESULT_LOCK:
        data = _load_self_service_results()
        data = _prune_self_service_results(data)
        now = time.time()
        entry = data.get(rid) if isinstance(data, dict) else None
        if not isinstance(entry, dict):
            entry = {"created_at": now}
        entry.update({
            "status": status,
            "message": message,
            "detail": detail,
            "updated_at": now,
        })
        if isinstance(extras, dict):
            for key, value in extras.items():
                entry[key] = value
        data[rid] = entry
        _save_self_service_results(data)


def _get_self_service_result(request_id: str) -> dict:
    rid = (request_id or "").strip()
    if not rid:
        return {}
    with _SELF_SERVICE_RESULT_LOCK:
        data = _load_self_service_results()
        data, changed = _prune_self_service_results(data, return_changed=True)
        if changed:
            _save_self_service_results(data)
        entry = data.get(rid) if isinstance(data, dict) else None
        return entry if isinstance(entry, dict) else {}


def _format_ts(ts_val) -> str:
    try:
        return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(float(ts_val)))
    except Exception:
        return ""


def _self_service_status_counts_as_record(status: str) -> bool:
    normalized = str(status or "").strip().lower()
    # 申请记录仅保留已入库成功（以及后续删除成功记录）。
    return normalized in {"success", "deleted"}


def _list_self_service_results(limit: int = 30) -> list:
    with _SELF_SERVICE_RESULT_LOCK:
        data = _load_self_service_results()
        data, changed = _prune_self_service_results(data, return_changed=True)
        if changed:
            _save_self_service_results(data)
    if not isinstance(data, dict):
        return []
    items = []
    for rid, entry in data.items():
        if not isinstance(entry, dict):
            continue
        status = str(entry.get("status") or "").strip().lower()
        if not _self_service_status_counts_as_record(status):
            continue
        ts = entry.get("updated_at") or entry.get("created_at") or 0
        items.append({
            "request_id": rid,
            "status": status,
            "message": entry.get("message") or "",
            "detail": entry.get("detail") or "",
            "updated_at": ts,
            "updated_at_str": _format_ts(ts),
        })
    try:
        items.sort(key=lambda x: float(x.get("updated_at") or 0), reverse=True)
    except Exception:
        pass
    if isinstance(limit, int) and limit > 0:
        items = items[:limit]
    return items


def _list_self_service_results_for_binding(binding: dict, limit: int = 30) -> list:
    if not isinstance(binding, dict) or not binding:
        return []
    with _SELF_SERVICE_RESULT_LOCK:
        data = _load_self_service_results()
        data, changed = _prune_self_service_results(data, return_changed=True)
        if changed:
            _save_self_service_results(data)
    if not isinstance(data, dict):
        return []
    items = []
    for rid, entry in data.items():
        if not isinstance(entry, dict):
            continue
        status = str(entry.get("status") or "").strip().lower()
        if not _self_service_status_counts_as_record(status):
            continue
        if not _self_service_entry_belongs_to_binding(entry, binding):
            continue
        ts = entry.get("updated_at") or entry.get("created_at") or 0
        items.append({
            "request_id": rid,
            "status": status,
            "message": entry.get("message") or "",
            "detail": entry.get("detail") or "",
            "updated_at": ts,
            "updated_at_str": _format_ts(ts),
        })
    try:
        items.sort(key=lambda x: float(x.get("updated_at") or 0), reverse=True)
    except Exception:
        pass
    if isinstance(limit, int) and limit > 0:
        items = items[:limit]
    return items


def _get_self_service_result_for_context(request_id: str) -> dict:
    result = _get_self_service_result(request_id)
    if not result:
        return {}
    if session.get("logged_in"):
        return result
    binding = _get_self_service_public_emby_session()
    if not binding:
        return {}
    if not _self_service_entry_belongs_to_binding(result, binding):
        return {}
    return result


def _extract_self_service_request_meta(entry: dict) -> dict:
    if not isinstance(entry, dict):
        return {"title": "", "year": "", "type": "", "season": "", "resolution": ""}

    title = str(entry.get("request_title") or "").strip()
    year = str(entry.get("request_year") or "").strip()
    req_type = str(entry.get("request_type") or "").strip()
    season = str(entry.get("request_season") or "").strip()
    resolution = str(entry.get("request_resolution") or "").strip()

    detail = str(entry.get("detail") or "")
    if detail:
        for line in detail.splitlines():
            text = str(line or "").strip()
            if not text:
                continue
            if not title and text.startswith("片名:"):
                title = text.split(":", 1)[1].strip()
            elif not year and text.startswith("年份:"):
                year = text.split(":", 1)[1].strip()
            elif not req_type and text.startswith("类型:"):
                req_type = text.split(":", 1)[1].strip()
            elif not season and text.startswith("季:"):
                season = text.split(":", 1)[1].strip()
            elif not resolution and text.startswith("分辨率:"):
                resolution = text.split(":", 1)[1].strip()

    return {
        "title": title,
        "year": year,
        "type": req_type,
        "season": season,
        "resolution": resolution,
    }


def _emby_item_type_matches_request(item: dict, request_type: str) -> bool:
    req = str(request_type or "").strip().lower()
    if not req:
        return True
    item_type = str((item or {}).get("Type") or "").strip().lower()
    if not item_type:
        return True
    if req in ("电影", "movie"):
        return item_type == "movie"
    if req in ("电视剧", "tv", "series"):
        return item_type in ("series", "tvseries")
    if req in ("综艺", "动画", "纪录片"):
        return item_type in ("series", "tvseries", "movie")
    return True


def _emby_item_year(item: dict) -> str:
    if not isinstance(item, dict):
        return ""
    year = str(item.get("ProductionYear") or "").strip()
    if year.isdigit():
        return year
    premiere = str(item.get("PremiereDate") or "").strip()
    m = re.match(r"^(\d{4})", premiere)
    if m:
        return m.group(1)
    return ""


def _emby_search_user_items_for_delete(
    base_url: str,
    api_key: str,
    user_id: str,
    title: str,
    request_type: str,
) -> Tuple[list, str]:
    title_text = str(title or "").strip()
    if not title_text:
        return [], "片名为空"
    uid = str(user_id or "").strip()
    if not uid:
        return [], "Emby 用户为空"

    include_item_types = "Movie,Series"
    req = str(request_type or "").strip().lower()
    if req in ("电影", "movie"):
        include_item_types = "Movie"
    elif req in ("电视剧", "tv", "series", "综艺", "动画", "纪录片"):
        include_item_types = "Series"

    path = f"/Users/{quote(uid, safe='')}/Items"
    params = {
        "SearchTerm": title_text,
        "Recursive": "true",
        "Limit": "80",
        "IncludeItemTypes": include_item_types,
        "Fields": "ProductionYear,PremiereDate,DateCreated,ProviderIds,Path",
        "SortBy": "DateCreated,SortName",
        "SortOrder": "Descending",
    }
    ok, payload, err = _emby_request_json(base_url, api_key, path, params=params, timeout=25)
    if not ok or not isinstance(payload, dict):
        return [], err or "查询 Emby 资源失败"
    items = payload.get("Items")
    if not isinstance(items, list):
        return [], "Emby 返回结果异常"
    return items, ""


def _select_emby_delete_candidate(items: list, *, title: str, year: str, request_type: str) -> Tuple[Optional[dict], str]:
    title_norm = _normalize_title_for_match(title)
    if not title_norm:
        return None, "片名为空"

    year_text = str(year or "").strip()
    year_num = year_text if year_text.isdigit() and len(year_text) == 4 else ""

    exact_name_matches = []
    for item in (items or []):
        if not isinstance(item, dict):
            continue
        name = str(item.get("Name") or "").strip()
        if not name:
            continue
        if _normalize_title_for_match(name) != title_norm:
            continue
        if not _emby_item_type_matches_request(item, request_type):
            continue
        exact_name_matches.append(item)

    if not exact_name_matches:
        return None, "未在 Emby 媒体库找到同名资源"

    if year_num:
        exact_year_matches = [item for item in exact_name_matches if _emby_item_year(item) == year_num]
        if len(exact_year_matches) == 1:
            return exact_year_matches[0], ""
        if len(exact_year_matches) > 1:
            sample = []
            for item in exact_year_matches[:3]:
                sample.append(str(item.get("Name") or "").strip())
            hint = "、".join([s for s in sample if s]) or "多个同名资源"
            return None, f"命中多个同名同年份资源：{hint}"
        return None, f"未找到年份为 {year_num} 的同名资源"

    if len(exact_name_matches) == 1:
        return exact_name_matches[0], ""

    sample = []
    for item in exact_name_matches[:5]:
        sample_name = str(item.get("Name") or "").strip()
        sample_year = _emby_item_year(item)
        sample_type = str(item.get("Type") or "").strip()
        line = sample_name
        if sample_year:
            line += f"({sample_year})"
        if sample_type:
            line += f"[{sample_type}]"
        if line:
            sample.append(line)
    hint = "、".join(sample) if sample else "多个同名资源"
    return None, f"命中多个同名资源，请补充年份再删除：{hint}"


def _emby_delete_item(base_url: str, api_key: str, item_id: str, timeout: int = 25, user_id: str = "") -> Tuple[bool, str]:
    iid = str(item_id or "").strip()
    if not iid:
        return False, "资源 ID 为空"
    base = str(base_url or "").strip().rstrip("/")
    token = str(api_key or "").strip()
    if not base:
        return False, "Emby 地址为空"
    if not token:
        return False, "Emby API Key 为空"

    uid = str(user_id or "").strip()
    auth_value = (
        f'MediaBrowser Client="tg-file-monitor", Device="tg-file-monitor", '
        f'DeviceId="tg-file-monitor", Version="{VERSION}", Token="{token}"'
        + (f', UserId="{uid}"' if uid else "")
    )
    headers = {
        "Accept": "application/json",
        "X-Emby-Token": token,
        "X-MediaBrowser-Token": token,
        "User-Agent": "tg-file-monitor/self-service-delete",
        "X-Emby-Authorization": auth_value,
        "Authorization": auth_value,
    }
    params = {"api_key": token}

    attempts = []
    if uid:
        attempts.extend([
            ("DELETE", f"{base}/Items", {"Ids": iid}),
            ("DELETE", f"{base}/emby/Items", {"Ids": iid}),
            ("DELETE", f"{base}/Users/{quote(uid, safe='')}/Items", {"Ids": iid}),
            ("DELETE", f"{base}/emby/Users/{quote(uid, safe='')}/Items", {"Ids": iid}),
            ("POST", f"{base}/Items/Delete", {"Ids": iid, "UserId": uid}),
            ("POST", f"{base}/emby/Items/Delete", {"Ids": iid, "UserId": uid}),
        ])
    attempts.extend([
        ("DELETE", f"{base}/Items/{quote(iid, safe='')}"),
        ("DELETE", f"{base}/emby/Items/{quote(iid, safe='')}"),
        ("DELETE", f"{base}/Items", {"Ids": iid, "api_key": token}),
        ("DELETE", f"{base}/emby/Items", {"Ids": iid, "api_key": token}),
    ])
    last_err = ""
    for attempt in attempts:
        if len(attempt) == 3:
            method, url, attempt_params = attempt
        else:
            method, url = attempt
            attempt_params = params
        try:
            resp = _requests_request(
                method,
                url,
                params=attempt_params,
                headers=headers,
                timeout=timeout,
                proxy_scope="service",
            )
        except Exception as e:
            last_err = f"{type(e).__name__}: {e}"
            continue

        status = int(getattr(resp, "status_code", 0) or 0)
        if status in (200, 202, 204):
            _append_emby_gap_fill_log([
                f"[{_format_scheduler_ts(time.time())}] [INFO] Emby 删除请求成功 method={method} url={url} item_id={iid}"
            ])
            return True, ""

        body = ""
        try:
            payload = resp.json()
            if isinstance(payload, dict):
                body = str(
                    payload.get("Message")
                    or payload.get("message")
                    or payload.get("error")
                    or payload.get("ErrorMessage")
                    or ""
                ).strip()
        except Exception:
            body = ""
        if not body:
            body = (resp.text or "").strip()[:200]
        if status == 404:
            last_err = "资源不存在或已删除"
        elif body:
            last_err = f"HTTP {status}: {body}"
        else:
            last_err = f"HTTP {status}"
        _append_emby_gap_fill_log([
            f"[{_format_scheduler_ts(time.time())}] [WARN] Emby 删除请求失败 method={method} url={url} item_id={iid} err={last_err}"
        ])
        _append_emby_manage_log([
            _emby_manage_log_line("WARN", "delete_request", "Emby 删除请求失败", method=method, item_id=iid, err=last_err)
        ])
    return False, last_err or "删除 Emby 资源失败"


def _delete_emby_version_via_emby(
    config: dict,
    *,
    action: str,
    item_id: str,
    source_id: str = "",
) -> Tuple[bool, str]:
    drama_cfg = config.get("drama_calendar") or {}
    emby_cfg = _normalize_emby_gap_fill_config(drama_cfg.get("emby_gap_fill"))
    base_url = emby_cfg.get("base_url") or ""
    api_key = emby_cfg.get("delete_access_token") or emby_cfg.get("api_key") or ""
    user_id = emby_cfg.get("delete_user_id") or emby_cfg.get("user_id") or ""
    if not user_id:
        user_id, _ = _emby_resolve_user_id(base_url, api_key, "")

    _append_emby_gap_fill_log([
        (
            f"[{_format_scheduler_ts(time.time())}] [INFO] Emby 删除动作收到 "
            f"action={action} item_id={item_id or '-'} source_id={source_id or '-'} "
            f"user_id={user_id or '-'} token_type={'user' if emby_cfg.get('delete_access_token') else 'api_key'}"
        )
    ])
    _append_emby_manage_log([
        _emby_manage_log_line(
            "INFO",
            "delete",
            "删除动作收到",
            delete_action=action,
            item_id=item_id or "-",
            source_id=source_id or "-",
            user_id=user_id or "-",
            token_type="user" if emby_cfg.get("delete_access_token") else "api_key",
        )
    ])

    if action == "item":
        ok, err = _emby_delete_item(base_url, api_key, item_id, timeout=25, user_id=user_id)
    elif action == "alternate":
        ok, err = _emby_delete_item(base_url, api_key, item_id, timeout=25, user_id=user_id)
    else:
        ok, err = False, "未知删除动作"
    return ok, err


def _emby_delete_media_for_result(config: dict, result_entry: dict) -> dict:
    emby_runtime = _resolve_self_service_emby_runtime(config)
    base_url = emby_runtime.get("base_url") or ""
    api_key = emby_runtime.get("api_key") or ""
    if not base_url or not api_key:
        return {"ok": False, "message": "未配置 Emby 地址或 API Key。"}

    meta = _extract_self_service_request_meta(result_entry)
    title = str(meta.get("title") or "").strip()
    year = str(meta.get("year") or "").strip()
    request_type = str(meta.get("type") or "").strip()
    if not title:
        return {"ok": False, "message": "该记录缺少片名，无法定位 Emby 实体资源。"}

    preferred_user_id = ""
    try:
        preferred_user_id = str(
            ((config.get("drama_calendar") or {}).get("emby_gap_fill") or {}).get("user_id")
            or ""
        ).strip()
    except Exception:
        preferred_user_id = ""

    user_id, user_err = _emby_resolve_user_id(base_url, api_key, preferred_user_id)
    if not user_id:
        return {"ok": False, "message": f"解析 Emby 用户失败：{user_err or '未知错误'}"}

    items, search_err = _emby_search_user_items_for_delete(
        base_url,
        api_key,
        user_id,
        title,
        request_type,
    )
    if search_err:
        return {"ok": False, "message": search_err}

    picked, pick_err = _select_emby_delete_candidate(
        items,
        title=title,
        year=year,
        request_type=request_type,
    )
    if not isinstance(picked, dict):
        return {"ok": False, "message": pick_err or "未匹配到可删除资源"}

    item_id = str(picked.get("Id") or "").strip()
    item_name = str(picked.get("Name") or title).strip() or title
    item_year = _emby_item_year(picked)
    ok, delete_err = _emby_delete_item(base_url, api_key, item_id, timeout=25)
    if not ok:
        return {"ok": False, "message": delete_err or "删除失败"}

    return {
        "ok": True,
        "item_id": item_id,
        "item_name": item_name,
        "item_year": item_year,
        "title": title,
        "year": year,
        "type": request_type,
    }


def _collect_hdhive_urls_from_text(text: str, base_url: str, results: list, max_results: int) -> None:
    if not text:
        return
    pattern_full = re.compile(r"/resource/(?:115/)?[0-9A-Za-z]{16,64}", re.IGNORECASE)
    slug_pattern = re.compile(r"resource[^0-9A-Za-z]{0,20}([0-9A-Za-z]{16,64})", re.IGNORECASE)
    json_slug_pattern = re.compile(r'"(?:slug|resourceId|resource_id|id)"\s*:\s*"([0-9A-Za-z]{16,64})"', re.IGNORECASE)

    def _add_url(path: str):
        full_url = path if str(path).lower().startswith(("http://", "https://")) else f"{base_url}{path}"
        if full_url not in results:
            results.append(full_url)


    for path in pattern_full.findall(text):
        _add_url(path)
        if len(results) >= max_results:
            return
    for slug in slug_pattern.findall(text):
        _add_url(f"/resource/{slug}")
        if len(results) >= max_results:
            return
        _add_url(f"/resource/115/{slug}")
        if len(results) >= max_results:
            return
    for slug in json_slug_pattern.findall(text):
        _add_url(f"/resource/{slug}")
        if len(results) >= max_results:
            return
        _add_url(f"/resource/115/{slug}")
        if len(results) >= max_results:
            return


def _walk_json_for_hdhive_urls(obj, base_url: str, results: list, max_results: int) -> None:
    if isinstance(obj, dict):
        for v in obj.values():
            _walk_json_for_hdhive_urls(v, base_url, results, max_results)
    elif isinstance(obj, list):
        for v in obj:
            _walk_json_for_hdhive_urls(v, base_url, results, max_results)
    elif isinstance(obj, str):
        if '/resource/115/' in obj or len(obj) >= 16:
            _collect_hdhive_urls_from_text(obj, base_url, results, max_results)


def _collect_from_next_f(html_text: str, base_url: str, results: list, max_results: int) -> None:
    if not html_text:
        return
    try:
        parts = re.findall(r'self\.__next_f\.push\(\[1,"([\s\S]*?)"\]\)', html_text)
        if not parts:
            parts = re.findall(r'__next_f\.push\(\[\d+,\\\"(.*?)\\\"\\]\)', html_text)
        if not parts:
            return
        joined = "\n".join(parts)
        try:
            joined = joined.encode("utf-8").decode("unicode_escape")
        except Exception:
            pass
        _collect_hdhive_urls_from_text(joined, base_url, results, max_results)
    except Exception:
        return


def _collect_tmdb_urls_from_text(text: str, base_url: str, tmdb_urls: list, max_results: int) -> None:
    if not text:
        return
    pattern = re.compile(r"/tmdb/(movie|tv)/(\d+)", re.IGNORECASE)
    for m in pattern.finditer(text):
        path = m.group(0)
        full_url = f"{base_url}{path}"
        if full_url not in tmdb_urls:
            tmdb_urls.append(full_url)
            if len(tmdb_urls) >= max_results:
                return


def _collect_tmdb_ids_from_json(obj, tmdb_ids: list, max_results: int) -> None:
    if len(tmdb_ids) >= max_results:
        return
    if isinstance(obj, dict):
        tmdb_id = obj.get("tmdbId") or obj.get("tmdb_id") or obj.get("tmdbID")
        media_type = obj.get("mediaType") or obj.get("media_type") or obj.get("type")
        if tmdb_id:
            try:
                tmdb_id = int(tmdb_id)
            except Exception:
                tmdb_id = None
        if tmdb_id:
            mt = str(media_type or "").lower()
            if mt in ("tv", "series", "电视剧", "tvshow"):
                mt = "tv"
            elif mt in ("movie", "film", "电影"):
                mt = "movie"
            else:
                mt = "tv"
            key = f"{mt}:{tmdb_id}"
            if key not in tmdb_ids:
                tmdb_ids.append(key)
                if len(tmdb_ids) >= max_results:
                    return
        for v in obj.values():
            _collect_tmdb_ids_from_json(v, tmdb_ids, max_results)
    elif isinstance(obj, list):
        for v in obj:
            _collect_tmdb_ids_from_json(v, tmdb_ids, max_results)


def _fetch_hdhive_urls_from_url(
    url: str,
    headers: dict,
    base_url: str,
    results: list,
    max_results: int,
    debug_info: list,
    tmdb_urls: list = None,
    tmdb_ids: list = None,
    request_timeout: int = 20,
) -> None:
    try:
        resp = _requests_get(url, timeout=request_timeout, headers=headers, proxy_scope="service")
    except Exception as e:
        debug_info.append(f"url={url} error={type(e).__name__}")
        return
    debug_info.append(f"url={url} status={getattr(resp, 'status_code', 'NA')}")
    if resp.status_code != 200 or not resp.text:
        return
    _collect_hdhive_urls_from_text(resp.text, base_url, results, max_results)
    if tmdb_urls is not None:
        _collect_tmdb_urls_from_text(resp.text, base_url, tmdb_urls, max_results)
    if tmdb_ids is not None:
        _collect_tmdb_ids_from_json(resp.text, tmdb_ids, max_results)
    if len(results) >= max_results:
        return
    _collect_from_next_f(resp.text, base_url, results, max_results)
    if tmdb_urls is not None:
        _collect_tmdb_urls_from_text(resp.text, base_url, tmdb_urls, max_results)
    if tmdb_ids is not None:
        _collect_tmdb_ids_from_json(resp.text, tmdb_ids, max_results)
    if len(results) >= max_results:
        return
    next_data = _extract_next_data_json(resp.text)
    if next_data:
        _walk_json_for_hdhive_urls(next_data, base_url, results, max_results)
        if len(results) >= max_results:
            return
    try:
        if resp.headers.get('Content-Type', '').startswith('application/json') or resp.text.strip().startswith('{'):
            data = resp.json()
            _walk_json_for_hdhive_urls(data, base_url, results, max_results)
            if tmdb_urls is not None:
                try:
                    _collect_tmdb_urls_from_text(json.dumps(data, ensure_ascii=False), base_url, tmdb_urls, max_results)
                except Exception:
                    pass
            if tmdb_ids is not None:
                _collect_tmdb_ids_from_json(data, tmdb_ids, max_results)
    except Exception:
        pass


def _search_hdhive_resource_urls(
    query: str,
    max_results: int = 5,
    base_url: str = "https://re0.me",
    request_timeout: int = 20,
):
    query = (query or "").strip()
    if not query:
        return [], [], [], []
    base_url = (base_url or "https://re0.me").rstrip('/')
    encoded = quote_plus(query)
    search_urls = [
        f"{base_url}/search?keyword={encoded}",
        f"{base_url}/search?q={encoded}",
        f"{base_url}/search?query={encoded}",
        f"{base_url}/?keyword={encoded}",
        f"{base_url}/?q={encoded}",
        f"{base_url}/search/{encoded}",
    ]
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
        "Referer": f"{base_url}/",
    }
    json_headers = dict(headers)
    json_headers["Accept"] = "application/json, text/plain, */*"

    debug_info = []

    results = []
    tmdb_urls = []
    tmdb_ids = []
    for url in search_urls:
        _fetch_hdhive_urls_from_url(
            url,
            headers,
            base_url,
            results,
            max_results,
            debug_info,
            tmdb_urls=tmdb_urls,
            tmdb_ids=tmdb_ids,
            request_timeout=request_timeout,
        )
        if len(results) >= max_results:
            return results, debug_info, tmdb_urls, tmdb_ids

        try:
            html_text = _requests_get(url, timeout=request_timeout, headers=headers, proxy_scope="service").text
        except Exception:
            html_text = ""
        next_data = _extract_next_data_json(html_text)
        if next_data:
            debug_info.append("next_data=found")
            _walk_json_for_hdhive_urls(next_data, base_url, results, max_results)
        else:
            debug_info.append("next_data=missing")
        if len(results) >= max_results:
            return results, debug_info, tmdb_urls, tmdb_ids

        # Try Next.js data endpoint
        try:
            build_id = None
            page_path = "/search"
            if isinstance(next_data, dict):
                build_id = next_data.get("buildId") or next_data.get("build_id")
                page_path = next_data.get("page") or page_path
            if not build_id and html_text:
                build_id_match = re.search(r'"buildId"\s*:\s*"([^"]+)"', html_text)
                if build_id_match:
                    build_id = build_id_match.group(1)
            if build_id:
                debug_info.append(f"build_id={build_id}")
                if not str(page_path).startswith("/"):
                    page_path = f"/{page_path}"
                data_urls = [
                    f"{base_url}/_next/data/{build_id}{page_path}.json?keyword={encoded}",
                    f"{base_url}/_next/data/{build_id}{page_path}.json?q={encoded}",
                    f"{base_url}/_next/data/{build_id}{page_path}.json?query={encoded}",
                ]
                for durl in data_urls:
                    try:
                        dresp = _requests_get(durl, timeout=request_timeout, headers=headers, proxy_scope="service")
                    except Exception:
                        continue
                    debug_info.append(f"data_url={durl} status={getattr(dresp, 'status_code', 'NA')}")
                    if dresp.status_code != 200 or not dresp.text:
                        continue
                    raw = dresp.text.strip()
                    if raw.startswith(")]}'"):
                        raw = raw.split("\n", 1)[-1]
                    try:
                        data = json.loads(raw)
                    except Exception:
                        data = None
                    if data is not None:
                        _walk_json_for_hdhive_urls(data, base_url, results, max_results)
                        _collect_tmdb_urls_from_text(raw, base_url, tmdb_urls, max_results)
                        _collect_tmdb_ids_from_json(data, tmdb_ids, max_results)
                        if len(results) >= max_results:
                            return results, debug_info, tmdb_urls, tmdb_ids
        except Exception:
            pass

        # Try x-nextjs-data header for JSON payload
        try:
            headers_json = dict(headers)
            headers_json["x-nextjs-data"] = "1"
            jresp = _requests_get(url, timeout=request_timeout, headers=headers_json, proxy_scope="service")
            debug_info.append(f"nextjs_data={getattr(jresp, 'status_code', 'NA')}")
            if jresp.status_code == 200 and jresp.text:
                raw = jresp.text.strip()
                if raw.startswith(")]}'"):
                    raw = raw.split("\n", 1)[-1]
                try:
                    data = json.loads(raw)
                except Exception as json_err:
                    data = None
                    debug_info.append(f"nextjs_json=err:{type(json_err).__name__}")
                if data is not None:
                    debug_info.append("nextjs_json=ok")
                    _walk_json_for_hdhive_urls(data, base_url, results, max_results)
                    _collect_tmdb_urls_from_text(raw, base_url, tmdb_urls, max_results)
                    _collect_tmdb_ids_from_json(data, tmdb_ids, max_results)
                    if len(results) >= max_results:
                        return results, debug_info, tmdb_urls, tmdb_ids
        except Exception:
            pass

        # Try common JSON API endpoints (best-effort)
        api_urls = [
            f"{base_url}/api/search?keyword={encoded}",
            f"{base_url}/api/search?q={encoded}",
            f"{base_url}/api/search?query={encoded}",
            f"{base_url}/api/resources/search?keyword={encoded}",
            f"{base_url}/api/resource/search?keyword={encoded}",
            f"{base_url}/go-api/search?keyword={encoded}",
            f"{base_url}/go-api/search?q={encoded}",
        ]
        for api_url in api_urls:
            try:
                aresp = _requests_get(api_url, timeout=request_timeout, headers=json_headers, proxy_scope="service")
            except Exception:
                continue
            debug_info.append(f"api_url={api_url} status={getattr(aresp, 'status_code', 'NA')}")
            if aresp.status_code != 200 or not aresp.text:
                continue
            raw = aresp.text.strip()
            if raw.startswith(")]}'"):
                raw = raw.split("\n", 1)[-1]
            try:
                data = json.loads(raw)
            except Exception as json_err:
                debug_info.append(f"api_json=err:{type(json_err).__name__}")
                data = None
            if data is not None:
                debug_info.append("api_json=ok")
                _walk_json_for_hdhive_urls(data, base_url, results, max_results)
                _collect_tmdb_urls_from_text(raw, base_url, tmdb_urls, max_results)
                _collect_tmdb_ids_from_json(data, tmdb_ids, max_results)
                if len(results) >= max_results:
                    return results, debug_info, tmdb_urls, tmdb_ids

        # Try RSC parameter (some pages require _rsc)
        try:
            rsc_url = f"{url}{'&' if '?' in url else '?'}_rsc={int(time.time() * 1000)}"
            rresp = _requests_get(rsc_url, timeout=request_timeout, headers=headers, proxy_scope="service")
            debug_info.append(f"rsc_url={rsc_url} status={getattr(rresp, 'status_code', 'NA')}")
            if rresp.status_code == 200 and rresp.text:
                _collect_hdhive_urls_from_text(rresp.text, base_url, results, max_results)
                _collect_from_next_f(rresp.text, base_url, results, max_results)
                _collect_tmdb_urls_from_text(rresp.text, base_url, tmdb_urls, max_results)
                if len(results) >= max_results:
                    return results, debug_info, tmdb_urls, tmdb_ids
        except Exception:
            pass

        if not results and (tmdb_urls or tmdb_ids):
            for tmdb_url in tmdb_urls[:10]:
                _fetch_hdhive_urls_from_url(
                    tmdb_url,
                    headers,
                    base_url,
                    results,
                    max_results,
                    debug_info,
                    request_timeout=request_timeout,
                )
                if len(results) >= max_results:
                    return results, debug_info, tmdb_urls, tmdb_ids
            for key in tmdb_ids[:10]:
                try:
                    mt, tid = key.split(":", 1)
                except Exception:
                    continue
                tmdb_url = f"{base_url}/tmdb/{mt}/{tid}?_rsc={int(time.time() * 1000)}"
                _fetch_hdhive_urls_from_url(
                    tmdb_url,
                    headers,
                    base_url,
                    results,
                    max_results,
                    debug_info,
                    request_timeout=request_timeout,
                )
                if len(results) >= max_results:
                    return results, debug_info, tmdb_urls, tmdb_ids

        if results:
            break
    return results, debug_info, tmdb_urls, tmdb_ids


def _run_self_service_request(payload: dict) -> None:
    from app.services.self_service_runner import run_self_service_request
    return run_self_service_request(sys.modules[__name__], payload)


_LOG_RETENTION_SWEEP_INTERVAL = 6 * 60 * 60
_last_log_retention_sweep = 0.0


def _resolve_log_retention_days(cfg: dict) -> int:
    try:
        days = int(cfg.get("log_retention_days", LOG_RETENTION_DAYS_DEFAULT))
    except Exception:
        days = LOG_RETENTION_DAYS_DEFAULT
    return max(0, min(days, 365))


def _sweep_old_log_files(force: bool = False) -> int:
    """按时间清理 LOG_DIR 下的旧日志（含滚动备份 *.log.1 等）。

    - 保留天数取配置 log_retention_days（默认 15 天，0 = 不按时间清理）
    - 大小限制另有各写入端兜底（服务日志 50MB 截断、播放代理 5MB×3 滚动）
    - 最多每 6 小时扫一次，避免频繁 stat
    """
    global _last_log_retention_sweep
    now = time.time()
    if not force and now - _last_log_retention_sweep < _LOG_RETENTION_SWEEP_INTERVAL:
        return 0
    _last_log_retention_sweep = now
    try:
        days = _resolve_log_retention_days(load_config())
    except Exception:
        days = LOG_RETENTION_DAYS_DEFAULT
    if days <= 0:
        return 0
    cutoff = now - days * 86400
    removed = 0
    try:
        for name in os.listdir(LOG_DIR):
            if not (name.endswith(".log") or re.search(r"\.log\.\d+$", name)):
                continue
            path = os.path.join(LOG_DIR, name)
            try:
                if os.path.isfile(path) and os.path.getmtime(path) < cutoff:
                    os.remove(path)
                    removed += 1
            except Exception:
                continue
    except Exception:
        pass
    if removed:
        app.logger.info("[LogRetention] 已清理 %d 个超过 %d 天的旧日志文件", removed, days)
    return removed


def _resolve_log_view_config(cfg: dict):
    interval = cfg.get("log_refresh_interval_seconds", LOG_REFRESH_INTERVAL_DEFAULT)
    try:
        interval = int(interval or LOG_REFRESH_INTERVAL_DEFAULT)
    except Exception:
        interval = LOG_REFRESH_INTERVAL_DEFAULT
    interval = max(2, min(interval, 60))

    auto_refresh = bool(cfg.get("log_auto_refresh_enabled", False))

    max_lines = cfg.get("log_tail_lines", LOG_TAIL_LINES)
    try:
        max_lines = int(max_lines or LOG_TAIL_LINES)
    except Exception:
        max_lines = LOG_TAIL_LINES
    max_lines = max(50, min(max_lines, 2000))

    max_bytes = cfg.get("log_tail_max_bytes", LOG_TAIL_MAX_BYTES)
    try:
        max_bytes = int(max_bytes or LOG_TAIL_MAX_BYTES)
    except Exception:
        max_bytes = LOG_TAIL_MAX_BYTES
    max_bytes = max(256 * 1024, min(max_bytes, 10 * 1024 * 1024))

    return interval, auto_refresh, max_lines, max_bytes


# Emby HTTP/TTL cache, gap-fill detection, bulk item fetchers, task submit/control, and poster scheduler service.
# (extracted to app/services/emby_gap_service.py; re-exported here for compatibility).
from app.services.emby_gap_service import (
    _emby_episode_path_allowed,
    _emby_filter_items_by_path_prefixes,
    _parse_emby_gap_ignore_list,
    _emby_gap_ignore_match,
    _append_emby_gap_fill_log,
    _cleanup_emby_gap_fill_state,
    _load_emby_gap_fill_state_data,
    _save_emby_gap_fill_state_data,
    _parse_emby_datetime,
    _extract_emby_missing_seasons,
    _extract_emby_missing_seasons_by_index_gap,
    _extract_emby_missing_seasons_from_season_items,
    _normalize_episode_numbers,
    _format_episode_number,
    _format_episode_numbers,
    _format_emby_missing_episode_detail,
    _extract_emby_missing_episode_numbers,
    _extract_emby_missing_episode_numbers_by_index_gap,
    _extract_emby_missing_episode_numbers_from_index,
    _count_emby_present_episode_numbers_by_season,
    _tmdb_expected_episode_numbers_for_season,
    _extract_emby_tmdb_id,
    _detect_emby_missing_whole_seasons,
    _count_emby_present_episodes_by_season,
    _refresh_gap_missing_cooldown_flags,
    _filter_visible_gap_missing_items,
    _build_emby_gap_key,
    _extract_emby_gap_item_key,
    _prune_emby_gap_missing_items,
    _remove_emby_gap_item_from_scheduler_state,
    _emby_request_json,
    _emby_request_json_impl,
    _emby_cache_token_sig,
    _emby_ttl_cache_get,
    _emby_ttl_cache_set,
    _emby_request_json_cached,
    _emby_post_json,
    _emby_resolve_user_id,
    _emby_fetch_series_items,
    _emby_fetch_episode_items,
    _emby_missing_marker_fields_state,
    _emby_fetch_missing_episode_items,
    _emby_fetch_episode_index_bulk,
    _emby_fetch_missing_episode_items_bulk,
    _emby_fetch_season_items,
    _run_emby_gap_fill_once,
    _submit_emby_gap_item,
    _should_preserve_previous_emby_missing_items,
    _update_emby_gap_fill_state_from_result,
    _start_emby_gap_fill_background_task,
    _pause_emby_gap_fill_task,
    _resume_emby_gap_fill_task,
    _start_emby_gap_item_background_task,
    _run_emby_poster_scheduler_once,
    _run_emby_poster_scheduler_protected,
    _EMBY_DEAD_MEDIA_ERROR_RE,
    _emby_dead_media_error,
    _is_terminal_poster_candidate_error,
    _process_scheduled_poster_candidate,
    _run_emby_poster_scheduler_now,
    _emby_poster_scheduler_loop,
)

_EMBY_SHORT_CACHE = {}
_EMBY_SHORT_CACHE_LOCK = threading.Lock()


_CJK_RE = re.compile(r"[\u3400-\u9fff]")
_LATIN_RE = re.compile(r"[A-Za-z]")
_DOUBAN_ROLE_CACHE = {}
_DOUBAN_ROLE_CACHE_LOCK = threading.Lock()
_DOUBAN_SUBJECT_SEARCH_CACHE = {}
_DOUBAN_SUBJECT_SEARCH_CACHE_LOCK = threading.Lock()
_DOUBAN_ROLE_RATE_LIMIT_LOCK = threading.Lock()
_DOUBAN_ROLE_LAST_REQUEST_AT = 0.0
_DOUBAN_ROLE_BACKOFF_UNTIL = 0.0
_DOUBAN_ROLE_FAILURE_COUNT = 0
_DOUBAN_ROLE_MIN_INTERVAL_SECONDS = 3.0
_DOUBAN_ROLE_BACKOFF_BASE_SECONDS = 60.0
_DOUBAN_ROLE_BACKOFF_MAX_SECONDS = 30 * 60.0


# Emby role localization, Douban celebrity role scraper/challenge solver, overview matching, and AI translation service.
# (extracted to app/services/emby_role_localization_service.py; re-exported here for compatibility).
from app.services.emby_role_localization_service import (
    _contains_cjk,
    _contains_latin,
    _strip_trailing_latin_alias,
    _strip_role_descriptive_prefix,
    _format_localized_emby_role_name,
    _strip_emby_role_actor_prefix,
    _strip_role_narrative_tail,
    _localized_role_has_narrative_tail,
    _is_suspicious_cjk_role_name,
    _is_generic_actor_role,
    _is_low_quality_localized_role,
    _extract_douban_subject_id_from_item,
    _normalize_douban_title_key,
    _extract_douban_year_value,
    _douban_subject_suggest_score,
    _search_douban_subject_id_by_title,
    _resolve_douban_subject_id_from_item,
    _normalize_douban_role_text,
    _normalize_douban_person_key,
    _extract_douban_celebrity_roles_from_html,
    _extract_douban_sec_challenge_fields,
    _looks_like_douban_sec_challenge_page,
    _solve_douban_sec_challenge_nonce,
    _fetch_douban_html_with_sec_solver,
    _fetch_douban_celebrity_roles,
    _match_douban_roles_to_emby_candidates,
    _emby_role_localization_state,
    get_emby_role_localization_state,
    _emby_subtitle_check_state,
    _stop_emby_subtitle_check,
    _raise_if_emby_subtitle_check_cancelled,
    _stop_emby_role_localization,
    _raise_if_emby_role_localization_cancelled,
    _load_emby_role_localization_auto_state_data,
    _save_emby_role_localization_auto_state_data,
    _normalize_emby_role_localization_failure_entry,
    _load_emby_role_localization_failure_data,
    _save_emby_role_localization_failure_data,
    get_emby_role_localization_failure_items,
    _upsert_emby_role_localization_failure,
    _remove_emby_role_localization_failures,
    _clear_emby_role_localization_failures,
    _resolve_role_localization_ai_config,
    _extract_json_object_from_text,
    _extract_role_name_candidates_from_overview,
    _COMMON_CHINESE_SURNAMES,
    _COMPOUND_CHINESE_SURNAMES,
    _OVERVIEW_NAME_BAD_PREFIX_CHARS,
    _OVERVIEW_NAME_BAD_SUFFIX_CHARS,
    _normalize_latin_role_key,
    _candidate_chinese_pinyin_keys,
    _looks_like_chinese_name,
    _trim_overview_name_edges,
    _extract_name_like_fragments,
    _overview_name_quality_score,
    _sanitize_overview_matched_name,
    _match_roles_from_overview_candidates,
    _correct_cjk_role_from_overview_candidates,
    _RoleLocalizationAIJSONResponse,
    _role_localization_ai_requires_stream,
    _role_localization_ai_content_to_text,
    _decode_role_localization_ai_stream_line,
    _parse_role_localization_ai_stream_response,
    _is_tls_certificate_error,
    _post_role_localization_ai_request,
    _ai_translate_emby_roles,
    _test_role_localization_ai_translation,
    _emby_fetch_role_localization_items,
    _emby_fetch_recent_role_localization_items,
    _emby_item_role_candidates,
    _emby_fetch_role_item_detail,
    _emby_detail_error_means_item_gone,
    _emby_fetch_series_identity,
    _emby_fetch_series_tmdb_id,
    _emby_check_items_exist,
    _emby_update_item_people_roles,
    _emby_actor_from_domestic_media_path,
    _emby_backfill_domestic_actor,
    _run_emby_role_localization_once,
)

def _douban_role_rate_limit_before_request() -> str:
    global _DOUBAN_ROLE_LAST_REQUEST_AT
    with _DOUBAN_ROLE_RATE_LIMIT_LOCK:
        now = time.time()
        if now < _DOUBAN_ROLE_BACKOFF_UNTIL:
            wait_seconds = int(max(1, _DOUBAN_ROLE_BACKOFF_UNTIL - now))
            return f"豆瓣演员表抓取退避中，约 {wait_seconds}s 后恢复"
        wait_seconds = _DOUBAN_ROLE_MIN_INTERVAL_SECONDS - (now - _DOUBAN_ROLE_LAST_REQUEST_AT)
        if wait_seconds > 0:
            time.sleep(wait_seconds)
        _DOUBAN_ROLE_LAST_REQUEST_AT = time.time()
    return ""


def _douban_role_record_request_result(status_code: int = 0, err: str = "") -> None:
    global _DOUBAN_ROLE_BACKOFF_UNTIL, _DOUBAN_ROLE_FAILURE_COUNT
    with _DOUBAN_ROLE_RATE_LIMIT_LOCK:
        transient_failure = bool(err) or int(status_code or 0) in (403, 418, 429, 500, 502, 503, 504)
        if not transient_failure:
            _DOUBAN_ROLE_FAILURE_COUNT = 0
            return
        _DOUBAN_ROLE_FAILURE_COUNT += 1
        if int(status_code or 0) in (403, 418, 429) or _DOUBAN_ROLE_FAILURE_COUNT >= 3:
            backoff = min(
                _DOUBAN_ROLE_BACKOFF_MAX_SECONDS,
                _DOUBAN_ROLE_BACKOFF_BASE_SECONDS * (2 ** max(0, _DOUBAN_ROLE_FAILURE_COUNT - 1)),
            )
            _DOUBAN_ROLE_BACKOFF_UNTIL = max(_DOUBAN_ROLE_BACKOFF_UNTIL, time.time() + backoff)


# Emby library arrival notification, episode grouping, and WxPusher delivery service.
# (extracted to app/services/emby_library_notify_service.py; re-exported here for compatibility).
from app.services.emby_library_notify_service import (
    _load_emby_library_notify_state_data,
    _save_emby_library_notify_state_data,
    _normalize_emby_library_notify_pending_groups,
    _emby_library_notify_pending_item_ids,
    _emby_library_notify_pending_logical_keys,
    _build_wxpusher_message_payload,
    _wxpusher_send_message,
    _emby_library_notify_item_key,
    _dedupe_string_list,
    _emby_library_notify_logical_key,
    _emby_library_notify_logical_keys_for_items,
    _emby_library_notify_legacy_episode_title_keys_from_title,
    _emby_library_notify_legacy_episode_title_key,
    _emby_library_notify_notified_title_keys,
    _emby_library_notify_year_text,
    _emby_library_notify_add_year_to_title,
    _emby_library_notify_item_title,
    _emby_library_notify_item_type_label,
    _emby_library_notify_resolution_label,
    _emby_library_notify_size_text,
    _emby_library_notify_size_bytes,
    _emby_library_notify_media_summary,
    _emby_library_notify_date_text,
    _emby_library_notify_cover_item_id,
    _emby_library_notify_cover_url,
    _emby_library_notify_html_from_lines,
    _format_emby_library_notify_message,
    _emby_library_notify_episode_group_key,
    _emby_library_notify_episode_number,
    _emby_library_notify_episode_range_label,
    _emby_library_notify_group_title,
    _emby_library_notify_group_items,
    _emby_library_notify_group_date_text,
    _format_emby_library_notify_group_message,
    _emby_fetch_recent_library_notify_items,
    _emby_library_notify_effective_library_ids,
    _run_emby_library_notify_once,
)


def _start_emby_role_localization_background(
    config: dict,
    selected_library_ids: Optional[list] = None,
    candidate_items: Optional[list] = None,
    trigger: str = "manual",
    mode_override: Optional[str] = None,
) -> bool:
    global _EMBY_ROLE_LOCALIZATION_THREAD
    drama_cfg = (config or {}).get("drama_calendar") or {}
    role_cfg = _normalize_emby_role_localization_config(
        drama_cfg.get("emby_role_localization"),
        drama_cfg.get("emby_gap_fill"),
    )
    effective_mode = _normalize_emby_role_localization_mode(
        mode_override if mode_override is not None else role_cfg.get("mode"),
        default="incremental",
    )
    mode_label = "全量" if effective_mode == "full" else "增量"
    _EMBY_ROLE_LOCALIZATION_STOP_EVENT.clear()
    with _EMBY_ROLE_LOCALIZATION_LOCK:
        if _EMBY_ROLE_LOCALIZATION_THREAD and _EMBY_ROLE_LOCALIZATION_THREAD.is_alive():
            return False
        _EMBY_ROLE_LOCALIZATION_STATE.update({
            "running": True,
            "last_status": "running",
            "last_message": (
                f"正在以{mode_label}模式调用 AI 中文化角色名（入库自动检测：{len(candidate_items or [])} 个条目）"
                if isinstance(candidate_items, list)
                else f"正在以{mode_label}模式调用 AI 中文化角色名（媒体库：{len(selected_library_ids or [])} 个）"
                if selected_library_ids
                else f"正在以{mode_label}模式调用 AI 中文化角色名（全部媒体库）"
            ),
            "last_run_at": _format_scheduler_ts(time.time()),
            "updated_at": time.time(),
            "summary": {},
        })

    def _worker():
        try:
            result = _run_emby_role_localization_once(
                copy.deepcopy(config),
                selected_library_ids=list(selected_library_ids or []),
                candidate_items=copy.deepcopy(candidate_items) if isinstance(candidate_items, list) else None,
                trigger=trigger,
                mode_override=effective_mode,
            )
            _emby_role_localization_state(
                running=False,
                last_status="success" if result.get("success") else "error",
                last_message=result.get("message") or "",
                summary=result.get("summary") or {},
            )
            _EMBY_ROLE_LOCALIZATION_STOP_EVENT.clear()
        except EmbyTaskCancelled:
            _emby_role_localization_state(
                running=False,
                last_status="stopped",
                last_message="角色中文化已停止。",
            )
            _append_emby_manage_log([
                _emby_manage_log_line("INFO", "role_localization", "角色中文化已停止")
            ])
            _EMBY_ROLE_LOCALIZATION_STOP_EVENT.clear()
        except Exception as e:
            err = f"{type(e).__name__}: {e}"
            _append_emby_manage_log([
                _emby_manage_log_line("ERROR", "role_localization", f"后台任务异常 {err}")
            ])
            _emby_role_localization_state(
                running=False,
                last_status="error",
                last_message=err,
                summary={},
            )
            _EMBY_ROLE_LOCALIZATION_STOP_EVENT.clear()
        finally:
            _release_python_memory()

    _EMBY_ROLE_LOCALIZATION_THREAD = threading.Thread(
        target=_worker,
        name="emby-role-localization",
        daemon=True,
    )
    _EMBY_ROLE_LOCALIZATION_THREAD.start()
    return True


# Emby webhook parsing, cooldown management, and Danmu auto-download service.
# (extracted to app/services/emby_danmu_service.py; re-exported here for compatibility).
from app.services.emby_danmu_service import (
    _normalize_event_token,
    _event_token_set,
    _event_name_matches_tokens,
    _coerce_year_int,
    _parse_year_from_text,
    _coerce_progress_percent,
    _coerce_ticks,
    _extract_danmu_progress_percent,
    _parse_webhook_payload,
    _extract_provider_ids_from_webhook_payload,
    _extract_danmu_media_info_from_webhook,
    _classify_danmu_trigger_kind,
    _build_danmu_cooldown_key,
    _build_danmu_tv_identity_key,
    _build_danmu_tv_season_cooldown_key,
    _build_danmu_tv_episode_cooldown_key,
    _danmu_cooldown_should_skip,
    _danmu_cooldown_mark_success,
    _call_danmu_auto_import,
    _build_danmu_auto_import_queries,
    _resolve_series_seasons_for_danmu,
    _resolve_next_episode_for_danmu,
    _trigger_danmu_auto_download,
    _enrich_danmu_media_info_with_emby_detail,
    _match_danmu_excluded_library,
)

# Emby media-version analysis, library enrichment, primary image upload/verify, manage forms, playback/reporting stats, and context builder service.
# (extracted to app/services/emby_manage_service.py; re-exported here for compatibility).
from app.services.emby_manage_service import (
    _emby_version_group_key,
    _emby_media_source_paths,
    _emby_split_media_sources,
    _format_bytes_human,
    _format_bitrate_human,
    _emby_pick_stream,
    _emby_video_flags,
    _emby_media_source_details,
    _emby_media_display_path,
    _emby_item_has_inline_media_versions,
    _emby_duplicate_candidate_items,
    _emby_is_strm_path,
    _emby_detail_is_strm,
    _emby_path_stem_key,
    _emby_path_dir_and_stem,
    _emby_detail_has_media_traits,
    _emby_collapse_strm_proxy_versions,
    _emby_media_version_title,
    _emby_fetch_library_locations,
    _emby_fetch_library_items,
    _emby_upload_primary_image,
    _emby_verify_primary_image_download,
    _emby_fetch_primary_image_info,
    _emby_primary_image_is_media_sidecar,
    _emby_scan_option_int,
    _emby_year_filter_request_params,
    _emby_fetch_media_items_for_dedupe,
    _emby_fetch_episodes_for_series_versions,
    _emby_fetch_item_detail_for_versions,
    _emby_fetch_additional_parts_for_versions,
    _emby_enrich_items_with_version_details,
    _emby_library_ids_by_type,
    _build_emby_organize_groups,
    _build_emby_low_rating_rows,
    _emby_gap_cfg_from_form,
    _wxpusher_cfg_from_form,
    _emby_library_notify_cfg_from_form,
    _danmu_auto_download_cfg_from_form,
    _emby_subtitle_check_cfg_from_form,
    _emby_gap_fill_cfg_from_form,
    _emby_role_localization_cfg_from_form,
    _form_has_emby_role_localization_settings,
    _emby_role_localization_cfg_from_payload,
    _format_emby_ticks,
    _build_emby_playback_stats,
    _as_int,
    _as_float,
    _emby_reporting_row_value,
    _emby_reporting_usage_series,
    _emby_reporting_prepare_trend,
    _emby_reporting_top_rows,
    _emby_reporting_enrich_media_rows,
    _build_emby_reporting_stats,
    _emby_reporting_days_from_request,
    _build_emby_manage_context,
)

_EMBY_SUBTITLE_IMAGE_CODECS = {
    "pgs",
    "hdmv_pgs_subtitle",
    "dvdsub",
    "dvb_subtitle",
    "vobsub",
    "xsub",
    "sup",
}
_EMBY_SUBTITLE_TEXT_CODECS = {
    "srt",
    "subrip",
    "ass",
    "ssa",
    "vtt",
    "webvtt",
    "ttml",
    "dfxp",
}
_EMBY_SUBTITLE_CHINESE_LANG_CODES = {
    "zh",
    "zh-cn",
    "zh-sg",
    "zh-tw",
    "zh-hk",
    "chi",
    "zho",
    "chs",
    "cht",
    "cmn",
}


# Emby subtitle stream inspection, remote subtitle search/download, and batch subtitle check service.
# (extracted to app/services/emby_subtitle_service.py; re-exported here for compatibility).
from app.services.emby_subtitle_service import (
    _parse_emby_subtitle_languages,
    _emby_collect_subtitle_streams_from_episode,
    _emby_subtitle_stream_type_label,
    _emby_is_chinese_subtitle_stream,
    _emby_episode_subtitle_snapshot,
    _emby_remote_subtitle_score,
    _emby_pick_best_remote_subtitle,
    _emby_request_post,
    _emby_search_remote_subtitles,
    _emby_download_remote_subtitle,
    _emby_episode_label,
    _run_emby_subtitle_check_once,
)

def _start_emby_subtitle_check_background(
    config: dict,
    *,
    selected_library_ids: Optional[list] = None,
    trigger: str = "manual",
) -> bool:
    global _EMBY_SUBTITLE_CHECK_THREAD
    selected_ids = _parse_emby_library_ids(selected_library_ids or [])
    _EMBY_SUBTITLE_CHECK_STOP_EVENT.clear()
    with _EMBY_SUBTITLE_CHECK_LOCK:
        if _EMBY_SUBTITLE_CHECK_THREAD and _EMBY_SUBTITLE_CHECK_THREAD.is_alive():
            return False
        _EMBY_SUBTITLE_CHECK_STATE.update({
            "running": True,
            "last_status": "running",
            "last_message": (
                f"正在检查电视剧字幕（媒体库：{len(selected_ids)} 个）"
                if selected_ids
                else "正在检查电视剧字幕（全部媒体库）"
            ),
            "last_run_at": _format_scheduler_ts(time.time()),
            "updated_at": time.time(),
            "summary": {},
            "series_reports": [],
            "episode_reports": [],
        })

    def _worker():
        try:
            result = _run_emby_subtitle_check_once(
                copy.deepcopy(config),
                selected_library_ids=selected_ids,
                trigger=trigger,
            )
            summary = result.get("summary") if isinstance(result.get("summary"), dict) else {}
            _append_emby_manage_log([
                _emby_manage_log_line(
                    "INFO" if result.get("success") else "ERROR",
                    "subtitle_check",
                    result.get("message") or "字幕检查完成",
                    episodes=summary.get("episodes_scanned"),
                    missing=summary.get("episodes_missing_chinese"),
                    download_ok=summary.get("downloads_ok"),
                    download_failed=summary.get("downloads_failed"),
                )
            ])
            _emby_subtitle_check_state(
                running=False,
                last_status="stopped" if result.get("stopped") else ("success" if result.get("success") else "error"),
                last_message=result.get("message") or "",
                summary=result.get("summary") or {},
                series_reports=result.get("series_reports") or [],
                episode_reports=result.get("episode_reports") or [],
            )
            _EMBY_SUBTITLE_CHECK_STOP_EVENT.clear()
        except EmbyTaskCancelled:
            _emby_subtitle_check_state(
                running=False,
                last_status="stopped",
                last_message="字幕检查已停止。",
            )
            _append_emby_manage_log([
                _emby_manage_log_line("INFO", "subtitle_check", "字幕检查已停止")
            ])
            _EMBY_SUBTITLE_CHECK_STOP_EVENT.clear()
        except Exception as e:
            err = f"{type(e).__name__}: {e}"
            _append_emby_manage_log([
                _emby_manage_log_line("ERROR", "subtitle_check", f"后台任务异常 {err}")
            ])
            _emby_subtitle_check_state(
                running=False,
                last_status="error",
                last_message=err,
                summary={},
                series_reports=[],
                episode_reports=[],
            )
            _EMBY_SUBTITLE_CHECK_STOP_EVENT.clear()
        finally:
            _release_python_memory()

    _EMBY_SUBTITLE_CHECK_THREAD = threading.Thread(
        target=_worker,
        name="emby-subtitle-check",
        daemon=True,
    )
    _EMBY_SUBTITLE_CHECK_THREAD.start()
    return True


# Emby poster extraction, smart frame scoring, preview, and sidecar service.
# (extracted to app/services/emby_poster_service.py; re-exported here for compatibility).
from app.services.emby_poster_service import (
    _normalize_emby_poster_item_id,
    _emby_item_has_primary_image,
    _emby_item_has_image_type,
    _normalize_emby_poster_image_mode,
    _resolve_emby_poster_image_mode,
    _emby_poster_image_spec,
    _emby_poster_image_specs,
    _emby_poster_runtime_seconds,
    _emby_poster_item_summary,
    _emby_video_orientation,
    _emby_poster_orientation,
    _emby_folder_has_image_file,
    _emby_folder_has_poster_file,
    _emby_fetch_poster_candidates,
    _emby_fetch_poster_item_detail,
    _emby_enrich_poster_storage_detail,
    _emby_poster_source_is_playable,
    _emby_select_series_poster_source,
    _emby_select_folder_poster_source,
    _emby_poster_read_strm_target,
    _emby_poster_stream_urls,
    _emby_poster_media_inputs,
    _emby_poster_storage_path,
    _emby_poster_path_remainder,
    _emby_poster_join_mapped_path,
    _emby_poster_sidecar_candidates,
    _emby_poster_auto_local_only,
    _emby_poster_auto_local_candidates,
    _resolve_emby_poster_sidecar_directory,
    _emby_file_sha256,
    _find_emby_poster_sidecar,
    _save_emby_poster_sidecar,
    _emby_random_poster_position,
    _emby_poster_candidate_positions,
    _emby_score_poster_candidate,
    _format_emby_poster_position,
    _emby_find_ffmpeg_executable,
    _emby_validate_poster_image,
    _emby_sanitize_ffmpeg_error,
    _emby_poster_error_is_unplayable,
    _emby_extract_poster_frame,
    _emby_extract_poster_frame_impl,
    _emby_poster_preview_paths,
    _prune_emby_poster_previews,
    _emby_poster_server_signature,
    _store_emby_poster_preview,
    _load_emby_poster_preview,
    _update_emby_poster_preview_metadata,
    _delete_emby_poster_preview,
    _create_emby_poster_preview,
)


# Emby duplicate scan, background worker, and version cleanup service.
# (extracted to app/services/emby_duplicate_service.py; re-exported here for compatibility).
from app.services.emby_duplicate_service import (
    _normalize_emby_duplicate_year,
    _emby_duplicate_year_options,
    _parse_emby_duplicate_excluded_years,
    _emby_duplicate_year_filter_from_request_args,
    _emby_duplicate_year_filter_from_form,
    _emby_duplicate_year_filter_label,
    _filter_emby_duplicate_groups_by_year,
    _emby_item_year_text,
    _emby_path_year_text,
    _emby_item_display_year_text,
    _emby_episode_group_meta_from_path,
    _emby_episode_year_filter_key,
    _filter_emby_items_by_year,
    _normalize_emby_organize_filter,
    _emby_organize_filter_from_form,
    _emby_organize_filter_from_request_args,
    _emby_organize_filter_active,
    _emby_duplicate_scan_query,
    _emby_redirect_to_duplicate_scan,
    _emby_duplicate_scan_key,
    _load_emby_duplicate_scan_state,
    _save_emby_duplicate_scan_state,
    _emby_duplicate_scan_process_alive,
    _emby_duplicate_scan_thread_alive_for_state,
    _update_emby_duplicate_scan_progress,
    _emby_duplicate_scan_stop_requested,
    _raise_if_emby_duplicate_scan_cancelled,
    _stop_emby_duplicate_scan,
    _get_matching_emby_duplicate_scan_state,
    _parse_emby_human_size_gb,
    _parse_emby_human_bitrate_mbps,
    _parse_emby_resolution_height,
    _emby_source_matches_organize_filter,
    _filter_emby_items_by_organize_rules,
    _build_emby_duplicate_scan_result,
    _run_emby_duplicate_scan_background,
    _start_emby_duplicate_scan_background,
    _wants_json_response,
    _emby_media_delete_exception_message,
    _emby_media_delete_exception_response,
    _emby_delete_selected_versions,
    _emby_episode_group_meta,
    _build_emby_duplicate_groups,
)


def _tail_lines_by_bytes(lines: list, max_bytes: int) -> list:
    if not lines:
        return []
    if not max_bytes or max_bytes <= 0:
        return list(lines)
    total = 0
    kept = []
    for line in reversed(lines):
        try:
            size = len((str(line) + '\n').encode('utf-8'))
        except Exception:
            size = len(str(line) + '\n')
        if kept and total + size > max_bytes:
            break
        kept.append(line)
        total += size
        if total >= max_bytes:
            break
    return list(reversed(kept))


def _downloader_log_cache_key(max_lines: int, max_bytes: int) -> str:
    try:
        import hashlib
        dl = _get_downloader()
        logs = dl.download_logs or []
        tail = logs[-1] if logs else ''
        summary = dl.get_last_download_summary() or {}
        summary_sig = f"{summary.get('file_path','')}|{summary.get('title','')}|{summary.get('resolution','')}"
        raw = f"{len(logs)}|{tail}|{summary_sig}|{max_lines}|{max_bytes}"
        return hashlib.md5(raw.encode('utf-8', errors='ignore')).hexdigest()
    except Exception:
        return f"downloader:{max_lines}:{max_bytes}"


def _downloader_log_output(max_lines: int, max_bytes: int) -> str:
    logs = list(_get_downloader().download_logs or [])
    if max_lines:
        logs = logs[-max_lines:]
    if max_bytes:
        logs = _tail_lines_by_bytes(logs, max_bytes)
    if not logs:
        return "暂无日志。"
    colored = [colorize_log_line(str(line)) for line in logs]
    return "\n".join(reversed(colored))


def _drama_scheduler_loop():
    next_run_ts = 0.0
    last_signature = None

    while not _DRAMA_SCHEDULER_STOP_EVENT.is_set():
        config = load_config()
        cfg = config.get('drama_calendar', {}) if isinstance(config, dict) else {}
        enabled = bool(cfg.get('auto_sync_enabled', False))
        try:
            interval_minutes = int(cfg.get('auto_sync_interval_minutes', 60) or 60)
        except Exception:
            interval_minutes = 60
        interval_minutes = max(1, interval_minutes)
        cron_expr = _normalize_cron_expr(str(cfg.get('auto_sync_cron_expr', '') or ''))
        use_cron = bool(cron_expr)

        signature = (
            enabled,
            interval_minutes,
            cron_expr,
            _drama_sources_csv(cfg.get('source', 'calendar')),
            str(cfg.get('env_key', 'DRAMA_CALENDAR_REGEX')),
            str(cfg.get('env_files', '')),
            bool(cfg.get('include_maoyan_web_heat', True)),
            int(cfg.get('maoyan_top_n', 0) or 0),
            int(cfg.get('maoyan_web_heat_top_n', 0) or 0),
        )

        if signature != last_signature:
            last_signature = signature
            if enabled:
                next_run_ts = time.time() + 5

        if not enabled:
            _set_drama_scheduler_state(enabled=False, running=False, next_run_at='未启用', schedule_mode='interval')
            _DRAMA_SCHEDULER_STOP_EVENT.wait(2)
            continue

        if use_cron and not _cron_expr_valid(cron_expr):
            _set_drama_scheduler_state(
                enabled=True,
                running=False,
                schedule_mode='cron',
                last_status='error',
                last_message=f'Cron 表达式无效: {cron_expr}',
                next_run_at='Cron 表达式无效',
            )
            _DRAMA_SCHEDULER_STOP_EVENT.wait(5)
            continue

        now = time.time()
        if next_run_ts <= 0:
            if use_cron:
                next_run_ts = _next_run_by_cron(cron_expr, now)
            else:
                next_run_ts = now + 5

        if now < next_run_ts:
            _set_drama_scheduler_state(
                enabled=True,
                running=False,
                schedule_mode=('cron' if use_cron else 'interval'),
                next_run_at=_format_scheduler_ts(next_run_ts),
            )
            _DRAMA_SCHEDULER_STOP_EVENT.wait(min(5, max(1, int(next_run_ts - now))))
            continue

        _set_drama_scheduler_state(enabled=True, running=True)
        try:
            ok, out, err = _run_drama_calendar_update(cfg, dry_run=False, trigger='scheduler')
            output_lines = [ln for ln in (out or '').splitlines() if ln.strip()]
            err_lines = [ln for ln in (err or '').splitlines() if ln.strip()]
            summary_items = _build_drama_summary_items(output_lines, err_lines, ok=ok, dry_run=False)
            prune_items = []
            prune_count = 0
            prune_mode = ''
            prune_status = ''
            prune_message = ''
            prune_at = ''
            if ok:
                summary = _summarize_drama_output_lines(output_lines, prefer_write=True, max_parts=4) or '自动执行成功'
                status = 'success'
                prune_info = _prune_tv_filters_finished_titles(cfg, trigger='scheduler')
                removed_auto = int(prune_info.get('removed') or 0)
                prune_items = prune_info.get('items') or []
                prune_count = removed_auto
                prune_status = prune_info.get('status') or ''
                prune_message = prune_info.get('message') or ''
                if prune_status == 'skipped':
                    prune_mode = 'skipped'
                else:
                    prune_mode = 'apply'
                    prune_at = _format_scheduler_ts(time.time())
                if removed_auto > 0:
                    prune_text = f"自动清理 {removed_auto}"
                    current_removed = summary_items.get('removed') if isinstance(summary_items, dict) else ''
                    if current_removed and current_removed != '无':
                        summary_items['removed'] = f"{current_removed} / {prune_text}"
                    else:
                        summary_items['removed'] = prune_text
                    summary = f"{summary} / {prune_text}"
                # 角标只在调度时刷新（页面接口已改纯缓存读）：跑完一轮全量重查 Emby 入库状态
                try:
                    _queue_emby_badge_refresh_all(force=True)
                except Exception:
                    pass
            elif (err or '').strip() == DRAMA_RUN_BUSY_MESSAGE:
                summary = '已有任务在运行，已跳过本次自动调度'
                status = 'success'
                summary_items = {'extract': '', 'removed': '', 'result': '已有任务运行，已跳过'}
            else:
                summary_out = ' | '.join(output_lines[:3]) if output_lines else ''
                summary_err = ' | '.join(err_lines[:3]) if err_lines else '未知错误'
                summary = (summary_out + ' ' + summary_err).strip()
                status = 'error'
        except Exception as exc:
            # 收尾段异常不能杀死线程：否则 running 卡 True，页面每次打开都会重启线程并立即再跑一轮。
            ts = time.strftime('%Y-%m-%d %H:%M:%S')
            _append_drama_calendar_log([
                f'[{ts}] [ERROR] [DRAMA] 调度收尾异常: {exc}',
            ])
            summary = f'调度收尾异常: {exc}'
            status = 'error'
            summary_items = {'extract': '', 'removed': '', 'result': '收尾异常'}
            prune_items = []
            prune_count = 0
            prune_mode = ''
            prune_status = ''
            prune_message = str(exc)
            prune_at = ''

        if use_cron:
            next_run_ts = _next_run_by_cron(cron_expr, time.time())
        else:
            next_run_ts = time.time() + interval_minutes * 60
        _set_drama_scheduler_state(
            enabled=True,
            running=False,
            last_run_at=_format_scheduler_ts(time.time()),
            last_status=status,
            last_message=summary,
            last_summary=summary_items,
            last_prune_items=prune_items,
            last_prune_count=prune_count,
            last_prune_mode=prune_mode,
            last_prune_status=prune_status,
            last_prune_message=prune_message,
            last_prune_at=prune_at,
            schedule_mode=('cron' if use_cron else 'interval'),
            next_run_at=_format_scheduler_ts(next_run_ts),
        )

    _set_drama_scheduler_state(running=False, next_run_at='已停止')


def start_drama_scheduler():
    global _DRAMA_SCHEDULER_THREAD
    if _DRAMA_SCHEDULER_THREAD and _DRAMA_SCHEDULER_THREAD.is_alive():
        return
    _DRAMA_SCHEDULER_STOP_EVENT.clear()
    _DRAMA_SCHEDULER_THREAD = threading.Thread(
        target=_drama_scheduler_loop,
        name='drama-calendar-scheduler',
        daemon=True,
    )
    _DRAMA_SCHEDULER_THREAD.start()


def _emby_gap_fill_scheduler_loop():
    next_run_ts = 0.0
    last_signature = None
    last_watchdog_ts = 0.0

    while not _EMBY_GAP_FILL_SCHEDULER_STOP_EVENT.is_set():
        config = load_config()
        drama_cfg = config.get("drama_calendar", {}) if isinstance(config, dict) else {}
        if not isinstance(drama_cfg, dict):
            drama_cfg = {}
        emby_cfg = _normalize_emby_gap_fill_config(drama_cfg.get("emby_gap_fill"))
        enabled = bool(emby_cfg.get("enabled", False))
        interval_minutes = int(emby_cfg.get("auto_sync_interval_minutes") or 360)
        interval_minutes = max(1, interval_minutes)
        cron_expr = _normalize_cron_expr(str(emby_cfg.get("auto_sync_cron_expr") or ""))
        use_cron = bool(cron_expr)

        signature = (
            enabled,
            interval_minutes,
            cron_expr,
            str(emby_cfg.get("base_url") or ""),
            bool(emby_cfg.get("api_key")),
            str(emby_cfg.get("user_id") or ""),
            str(emby_cfg.get("gap_fill_library_ids") or ""),
            int(emby_cfg.get("max_series") or 0),
            int(emby_cfg.get("max_missing_requests") or 3),
            int(emby_cfg.get("request_cooldown_hours", 24)),
            bool(emby_cfg.get("only_aired", True)),
        )
        if signature != last_signature:
            last_signature = signature
            if enabled:
                next_run_ts = time.time() + 5

        if _EMBY_GAP_FILL_RUN_LOCK.locked():
            _EMBY_GAP_FILL_SCHEDULER_STOP_EVENT.wait(2)
            continue

        # 低速死种看门狗每 5 分钟巡检一次（不受查漏 enabled 开关影响：
        # 已提交的下载即便在暂停查漏时也需要盯着换种）。
        watchdog_now = time.time()
        if watchdog_now - last_watchdog_ts >= 300:
            last_watchdog_ts = watchdog_now
            try:
                _moviepilot_stall_watchdog(drama_cfg)
            except Exception:
                pass

        if not enabled:
            _set_emby_gap_fill_scheduler_state(
                enabled=False,
                running=False,
                next_run_at="未启用",
                schedule_mode="interval",
            )
            _EMBY_GAP_FILL_SCHEDULER_STOP_EVENT.wait(2)
            continue

        if use_cron and not _cron_expr_valid(cron_expr):
            _set_emby_gap_fill_scheduler_state(
                enabled=True,
                running=False,
                schedule_mode="cron",
                last_status="error",
                last_message=f"Cron 表达式无效: {cron_expr}",
                next_run_at="Cron 表达式无效",
            )
            _EMBY_GAP_FILL_SCHEDULER_STOP_EVENT.wait(5)
            continue

        now = time.time()
        if next_run_ts <= 0:
            if use_cron:
                next_run_ts = _next_run_by_cron(cron_expr, now)
            else:
                next_run_ts = now + 5

        if now < next_run_ts:
            _set_emby_gap_fill_scheduler_state(
                enabled=True,
                running=False,
                schedule_mode=("cron" if use_cron else "interval"),
                next_run_at=_format_scheduler_ts(next_run_ts),
            )
            _EMBY_GAP_FILL_SCHEDULER_STOP_EVENT.wait(min(5, max(1, int(next_run_ts - now))))
            continue

        _EMBY_GAP_FILL_PAUSE_EVENT.clear()
        _set_emby_gap_fill_scheduler_state(
            enabled=True,
            running=True,
            paused=False,
            pause_requested=False,
            task_kind="apply",
        )
        try:
            result = _run_emby_gap_fill_once(config, trigger="scheduler")
        except Exception as e:
            err_ts = _format_scheduler_ts(time.time())
            _append_emby_gap_fill_log([
                f"[{err_ts}] [ERROR] trigger=scheduler mode=apply 调度任务异常: {type(e).__name__}: {e}"
            ])
            result = {
                "ok": False,
                "status": "error",
                "message": f"调度任务异常：{type(e).__name__}: {e}",
                "summary": {
                    "scanned": 0,
                    "missing": 0,
                    "submitted": 0,
                    "pending": 0,
                },
                "missing_items": [],
            }
        status = str(result.get("status") or "error").strip().lower()
        message = str(result.get("message") or "").strip() or "执行完成"
        summary = result.get("summary") if isinstance(result.get("summary"), dict) else {}
        summary_state = {
            "scanned": str(summary.get("scanned", 0) or 0),
            "missing": str(summary.get("missing", 0) or 0),
            "series_with_missing": str(summary.get("series_with_missing", 0) or 0),
            "missing_episodes": str(summary.get("missing_episodes", 0) or 0),
            "submitted": str(summary.get("submitted", 0) or 0),
            "pending": str(summary.get("pending", 0) or 0),
            "ignored": str(summary.get("ignored", 0) or 0),
        }
        missing_items_state = result.get("missing_items") if isinstance(result.get("missing_items"), list) else []
        submitted_items_state = result.get("submitted_items") if isinstance(result.get("submitted_items"), list) else []
        if missing_items_state and submitted_items_state:
            missing_items_state, _ = _prune_emby_gap_missing_items(missing_items_state, submitted_items_state)
        current_state = get_emby_gap_fill_scheduler_state()
        previous_missing_items = current_state.get("last_missing_items") if isinstance(current_state.get("last_missing_items"), list) else []
        if _should_preserve_previous_emby_missing_items(result, previous_missing_items):
            missing_items_state = list(previous_missing_items)
            if "已保留上次缺失列表" not in message:
                message = f"{message}（本次查漏结果为空，已保留上次缺失列表）"
            if status == "success":
                status = "warning"
            _append_emby_gap_fill_log([
                f"[{_format_scheduler_ts(time.time())}] [WARN] trigger=scheduler mode=apply 本次查漏结果为空，沿用上次缺失列表 count={len(missing_items_state)}"
            ])

        if use_cron:
            next_run_ts = _next_run_by_cron(cron_expr, time.time())
        else:
            next_run_ts = time.time() + interval_minutes * 60

        _set_emby_gap_fill_scheduler_state(
            enabled=True,
            running=False,
            paused=False,
            pause_requested=False,
            task_kind="",
            last_run_at=_format_scheduler_ts(time.time()),
            last_status=status,
            last_message=message,
            last_summary=summary_state,
            last_missing_items=missing_items_state,
            schedule_mode=("cron" if use_cron else "interval"),
            next_run_at=_format_scheduler_ts(next_run_ts),
        )

    _EMBY_GAP_FILL_PAUSE_EVENT.clear()
    _set_emby_gap_fill_scheduler_state(
        running=False,
        paused=False,
        pause_requested=False,
        task_kind="",
        next_run_at="已停止",
    )


def start_emby_gap_fill_scheduler():
    global _EMBY_GAP_FILL_SCHEDULER_THREAD
    if _EMBY_GAP_FILL_SCHEDULER_THREAD and _EMBY_GAP_FILL_SCHEDULER_THREAD.is_alive():
        return
    _EMBY_GAP_FILL_SCHEDULER_STOP_EVENT.clear()
    _EMBY_GAP_FILL_SCHEDULER_THREAD = threading.Thread(
        target=_emby_gap_fill_scheduler_loop,
        name="emby-gap-fill-scheduler",
        daemon=True,
    )
    _EMBY_GAP_FILL_SCHEDULER_THREAD.start()


def _emby_role_localization_auto_scheduler_loop():
    last_signature = None
    next_check_ts = 0.0

    while not _EMBY_ROLE_LOCALIZATION_AUTO_STOP_EVENT.is_set():
        config = load_config()
        drama_cfg = config.get("drama_calendar", {}) if isinstance(config, dict) else {}
        if not isinstance(drama_cfg, dict):
            drama_cfg = {}
        emby_cfg = _normalize_emby_gap_fill_config(drama_cfg.get("emby_gap_fill"))
        role_cfg = _normalize_emby_role_localization_config(
            drama_cfg.get("emby_role_localization"),
            drama_cfg.get("emby_gap_fill"),
        )
        enabled = bool(role_cfg.get("auto_enabled", False))
        interval_minutes = int(role_cfg.get("auto_interval_minutes") or 5)
        recent_limit = int(role_cfg.get("auto_recent_limit") or 30)
        library_ids = _parse_emby_library_ids(emby_cfg.get("library_ids"))
        excluded_library_ids = set(_parse_emby_library_ids(role_cfg.get("auto_excluded_library_ids")))
        auto_library_ids = [lib_id for lib_id in library_ids if lib_id not in excluded_library_ids]
        signature = (
            enabled,
            interval_minutes,
            recent_limit,
            str(emby_cfg.get("base_url") or ""),
            bool(emby_cfg.get("api_key")),
            str(emby_cfg.get("user_id") or ""),
            ",".join(auto_library_ids),
        )
        if signature != last_signature:
            last_signature = signature
            next_check_ts = time.time() + 5 if enabled else 0

        if not enabled:
            _set_emby_role_localization_auto_state(
                enabled=False,
                running=False,
                next_check_at="未启用",
            )
            _EMBY_ROLE_LOCALIZATION_AUTO_STOP_EVENT.wait(2)
            continue

        now = time.time()
        if next_check_ts <= 0:
            next_check_ts = now + 5
        if now < next_check_ts:
            _set_emby_role_localization_auto_state(
                enabled=True,
                running=False,
                next_check_at=_format_scheduler_ts(next_check_ts),
            )
            _EMBY_ROLE_LOCALIZATION_AUTO_STOP_EVENT.wait(min(5, max(1, int(next_check_ts - now))))
            continue

        next_check_ts = time.time() + max(1, interval_minutes) * 60
        now_str = _format_scheduler_ts(time.time())
        _set_emby_role_localization_auto_state(
            enabled=True,
            running=True,
            last_check_at=now_str,
            next_check_at=_format_scheduler_ts(next_check_ts),
        )

        base_url = str(emby_cfg.get("base_url") or "").strip().rstrip("/")
        api_key = str(emby_cfg.get("api_key") or "").strip()
        ai_cfg = _resolve_role_localization_ai_config(role_cfg)
        if not base_url or not api_key:
            _set_emby_role_localization_auto_state(
                running=False,
                last_status="error",
                last_message="未配置 Emby 地址或 API Key",
            )
            _EMBY_ROLE_LOCALIZATION_AUTO_STOP_EVENT.wait(2)
            continue
        if not ai_cfg.get("api_key"):
            _set_emby_role_localization_auto_state(
                running=False,
                last_status="error",
                last_message="未配置 AI API Key",
            )
            _EMBY_ROLE_LOCALIZATION_AUTO_STOP_EVENT.wait(2)
            continue

        user_id, user_err = _emby_resolve_user_id(base_url, api_key, emby_cfg.get("user_id") or "")
        if not user_id:
            _set_emby_role_localization_auto_state(
                running=False,
                last_status="error",
                last_message=user_err or "未找到 Emby 用户 ID",
            )
            _EMBY_ROLE_LOCALIZATION_AUTO_STOP_EVENT.wait(2)
            continue

        recent_items, fetch_err = _emby_fetch_recent_role_localization_items(
            base_url,
            api_key,
            user_id,
            auto_library_ids,
            recent_limit,
        )
        with _EMBY_ROLE_LOCALIZATION_AUTO_STATE_LOCK:
            state_data = _load_emby_role_localization_auto_state_data()
            seen_ids = [str(v or "").strip() for v in state_data.get("seen_item_ids") or [] if str(v or "").strip()]
            seen_set = set(seen_ids)
            recent_ids = [str((item or {}).get("Id") or "").strip() for item in recent_items if str((item or {}).get("Id") or "").strip()]
            if not seen_ids:
                state_data["seen_item_ids"] = recent_ids
                state_data["last_seen_date_created"] = str((recent_items[0] or {}).get("DateCreated") or "").strip() if recent_items else ""
                _save_emby_role_localization_auto_state_data(state_data)
                _set_emby_role_localization_auto_state(
                    running=False,
                    last_status="success" if not fetch_err else "warning",
                    last_message=(f"已建立入库检测基线：{len(recent_ids)} 个最近条目" + (f"；{fetch_err}" if fetch_err else "")),
                    last_detected_count=0,
                    last_item_titles=[],
                )
                continue

            new_items = [item for item in recent_items if str((item or {}).get("Id") or "").strip() not in seen_set]
            if not new_items:
                state_data["seen_item_ids"] = (recent_ids + seen_ids)[:1000]
                if recent_items:
                    state_data["last_seen_date_created"] = str((recent_items[0] or {}).get("DateCreated") or "").strip()
                _save_emby_role_localization_auto_state_data(state_data)
                _set_emby_role_localization_auto_state(
                    running=False,
                    last_status="success" if not fetch_err else "warning",
                    last_message=("未发现新入库条目" + (f"；{fetch_err}" if fetch_err else "")),
                    last_detected_count=0,
                    last_item_titles=[],
                )
                continue

            started = _start_emby_role_localization_background(
                config,
                selected_library_ids=auto_library_ids,
                candidate_items=new_items,
                trigger="auto_new_item",
                mode_override="incremental",
            )
            if started:
                state_data["seen_item_ids"] = (recent_ids + seen_ids)[:1000]
                state_data["last_seen_date_created"] = str((recent_items[0] or {}).get("DateCreated") or "").strip()
                _save_emby_role_localization_auto_state_data(state_data)
                titles = [str((item or {}).get("Name") or (item or {}).get("Id") or "").strip() for item in new_items[:10]]
                _append_emby_manage_log([
                    _emby_manage_log_line(
                        "INFO",
                        "role_localization_auto",
                        "发现新入库条目，已提交角色中文化",
                        count=len(new_items),
                        titles=" | ".join(titles),
                    )
                ])
                _set_emby_role_localization_auto_state(
                    running=False,
                    last_run_at=now_str,
                    last_status="success",
                    last_message=f"发现 {len(new_items)} 个新入库条目，已提交角色中文化",
                    last_detected_count=len(new_items),
                    last_item_titles=titles,
                )
            else:
                _set_emby_role_localization_auto_state(
                    running=False,
                    last_status="warning",
                    last_message=f"发现 {len(new_items)} 个新入库条目，但角色中文化任务正在运行，稍后重试",
                    last_detected_count=len(new_items),
                    last_item_titles=[str((item or {}).get("Name") or (item or {}).get("Id") or "").strip() for item in new_items[:10]],
                )

    _set_emby_role_localization_auto_state(running=False, next_check_at="已停止")


def start_emby_role_localization_auto_scheduler():
    global _EMBY_ROLE_LOCALIZATION_AUTO_THREAD
    if _EMBY_ROLE_LOCALIZATION_AUTO_THREAD and _EMBY_ROLE_LOCALIZATION_AUTO_THREAD.is_alive():
        return
    _EMBY_ROLE_LOCALIZATION_AUTO_STOP_EVENT.clear()
    _EMBY_ROLE_LOCALIZATION_AUTO_THREAD = threading.Thread(
        target=_emby_role_localization_auto_scheduler_loop,
        name="emby-role-localization-auto",
        daemon=True,
    )
    _EMBY_ROLE_LOCALIZATION_AUTO_THREAD.start()


def _emby_library_notify_scheduler_loop():
    last_signature = None
    next_check_ts = 0.0

    while not _EMBY_LIBRARY_NOTIFY_STOP_EVENT.is_set():
        config = load_config()
        drama_cfg = config.get("drama_calendar", {}) if isinstance(config, dict) else {}
        if not isinstance(drama_cfg, dict):
            drama_cfg = {}
        emby_cfg = _normalize_emby_gap_fill_config(drama_cfg.get("emby_gap_fill"))
        notify_cfg = _normalize_emby_library_notify_config(drama_cfg.get("emby_library_notify"))
        wxpusher_cfg = _normalize_wxpusher_config(config.get("wxpusher"))
        enabled = bool(notify_cfg.get("enabled", False))
        interval_seconds = int(notify_cfg.get("interval_seconds") or 60)
        interval_seconds = max(15, min(interval_seconds, 3600))
        library_ids = _emby_library_notify_effective_library_ids(notify_cfg, emby_cfg)
        signature = (
            enabled,
            interval_seconds,
            int(notify_cfg.get("recent_limit") or 50),
            str(notify_cfg.get("item_types") or ""),
            ",".join(library_ids),
            str(emby_cfg.get("base_url") or ""),
            bool(emby_cfg.get("api_key")),
            str(emby_cfg.get("user_id") or ""),
            bool(wxpusher_cfg.get("enabled")),
            bool(wxpusher_cfg.get("app_token")),
            str(wxpusher_cfg.get("uids") or ""),
            str(wxpusher_cfg.get("topic_ids") or ""),
        )
        if signature != last_signature:
            last_signature = signature
            next_check_ts = time.time() + 5 if enabled else 0

        if not enabled:
            _set_emby_library_notify_scheduler_state(
                enabled=False,
                running=False,
                next_check_at="未启用",
            )
            _EMBY_LIBRARY_NOTIFY_STOP_EVENT.wait(2)
            continue

        now = time.time()
        if next_check_ts <= 0:
            next_check_ts = now + 5
        if now < next_check_ts:
            _set_emby_library_notify_scheduler_state(
                enabled=True,
                running=False,
                next_check_at=_format_scheduler_ts(next_check_ts),
            )
            _EMBY_LIBRARY_NOTIFY_STOP_EVENT.wait(min(5, max(1, int(next_check_ts - now))))
            continue

        next_check_ts = time.time() + interval_seconds
        now_str = _format_scheduler_ts(time.time())
        _set_emby_library_notify_scheduler_state(
            enabled=True,
            running=True,
            last_check_at=now_str,
            next_check_at=_format_scheduler_ts(next_check_ts),
        )
        try:
            result = _run_emby_library_notify_once(config, trigger="scheduler")
        except Exception as e:
            result = {
                "ok": False,
                "status": "error",
                "message": f"入库通知调度异常：{type(e).__name__}: {e}",
                "summary": {"fetched": 0, "new": 0, "notified": 0, "failed": 0},
                "items": [],
            }
            _append_emby_manage_log([
                _emby_manage_log_line(
                    "ERROR",
                    "library_notify",
                    "入库通知调度异常",
                    err=f"{type(e).__name__}: {e}",
                )
            ])
        summary = result.get("summary") if isinstance(result.get("summary"), dict) else {}
        _set_emby_library_notify_scheduler_state(
            enabled=True,
            running=False,
            last_check_at=now_str,
            last_status=str(result.get("status") or ("success" if result.get("ok") else "error")),
            last_message=str(result.get("message") or ""),
            last_detected_count=int(summary.get("new") or 0),
            last_notified_count=int(summary.get("notified") or 0),
            last_item_titles=result.get("items") if isinstance(result.get("items"), list) else [],
            next_check_at=_format_scheduler_ts(next_check_ts),
        )

    _set_emby_library_notify_scheduler_state(running=False, next_check_at="已停止")


def start_emby_library_notify_scheduler():
    global _EMBY_LIBRARY_NOTIFY_THREAD
    if _EMBY_LIBRARY_NOTIFY_THREAD and _EMBY_LIBRARY_NOTIFY_THREAD.is_alive():
        return
    _EMBY_LIBRARY_NOTIFY_STOP_EVENT.clear()
    _EMBY_LIBRARY_NOTIFY_THREAD = threading.Thread(
        target=_emby_library_notify_scheduler_loop,
        name="emby-library-notify",
        daemon=True,
    )
    _EMBY_LIBRARY_NOTIFY_THREAD.start()


# AVdb child-process runner and scheduler service.
# (extracted to app/services/avdb_service.py; re-exported here for compatibility).
from app.services.avdb_service import (
    _avdb_child_entry,
    _run_avdb_in_child_process,
    _execute_avdb_run,
    _start_avdb_background_task,
    _avdb_scheduler_loop,
)



def start_avdb_scheduler():
    global _AVDB_SCHEDULER_THREAD
    if _AVDB_SCHEDULER_THREAD and _AVDB_SCHEDULER_THREAD.is_alive():
        return
    _AVDB_SCHEDULER_STOP_EVENT.clear()
    _AVDB_SCHEDULER_THREAD = threading.Thread(
        target=_avdb_scheduler_loop,
        name='avdb-auto-download',
        daemon=True,
    )
    _AVDB_SCHEDULER_THREAD.start()


# Huangguo runtime state, Emby inventory compare, cover/NFO helpers, and schedulers.
# (extracted to app/services/huangguo_service.py; re-exported here for compatibility).
from app.services.huangguo_service import (
    _set_huangguo_short_drama_state,
    get_huangguo_short_drama_state,
    _get_huangguo_download_control,
    _set_huangguo_download_control,
    _set_huangguo_progress,
    _set_huangguo_ai_huanlian_state,
    get_huangguo_ai_huanlian_state,
    _set_huangguo_ai_mogai_state,
    get_huangguo_ai_mogai_state,
    _append_huangguo_short_drama_log,
    _load_huangguo_short_drama_state,
    _save_huangguo_short_drama_state,
    _huangguo_record_category_key,
    _clear_huangguo_download_records,
    _resolve_huangguo_save_path,
    _resolve_huangguo_episode_save_path,
    _resolve_huangguo_series_save_path,
    _huangguo_emby_compare_config,
    _huangguo_fetch_emby_inventory,
    _huangguo_fetch_full_emby_inventory,
    _huangguo_emby_item_is_missing,
    _huangguo_emby_presence,
    _huangguo_download_lock_path,
    _huangguo_video_missing_marker_path,
    HUANGGUO_STALE_MARKER_SECONDS,
    _HUANGGUO_ORPHAN_FRAG_RE,
    _cleanup_stale_huangguo_markers,
    _huangguo_progress_callback,
    _ensure_huangguo_tvshow_nfo,
    _huangguo_output_template,
    _rename_huangguo_download_if_needed,
    _download_huangguo_series_cover,
    _huangguo_category_label,
    _fetch_huangguo_short_drama_episodes,
    _run_huangguo_short_drama_once,
    _huangguo_category_selected,
    _huangguo_category_selection_guard,
    _run_huangguo_ai_huanlian_once,
    _run_huangguo_ai_mogai_once,
    _run_huangguo_short_drama_now,
    _run_huangguo_ai_huanlian_now,
    _run_huangguo_ai_mogai_now,
    _huangguo_short_drama_scheduler_loop,
    _huangguo_ai_huanlian_scheduler_loop,
    _huangguo_ai_mogai_scheduler_loop,
)



def start_huangguo_short_drama_scheduler():
    global _HUANGGUO_SHORT_DRAMA_SCHEDULER_THREAD
    if _HUANGGUO_SHORT_DRAMA_SCHEDULER_THREAD and _HUANGGUO_SHORT_DRAMA_SCHEDULER_THREAD.is_alive():
        return
    _HUANGGUO_SHORT_DRAMA_SCHEDULER_STOP_EVENT.clear()
    _HUANGGUO_SHORT_DRAMA_SCHEDULER_THREAD = threading.Thread(
        target=_huangguo_short_drama_scheduler_loop,
        name="huangguo-short-drama-scheduler",
        daemon=True,
    )
    _HUANGGUO_SHORT_DRAMA_SCHEDULER_THREAD.start()


def _ensure_huangguo_short_drama_scheduler_started():
    if _HUANGGUO_SHORT_DRAMA_SCHEDULER_THREAD and _HUANGGUO_SHORT_DRAMA_SCHEDULER_THREAD.is_alive():
        return
    try:
        cfg = _normalize_huangguo_short_drama_config(load_config().get("huangguo_short_drama"))
        if cfg.get("enabled"):
            start_huangguo_short_drama_scheduler()
            _set_huangguo_short_drama_state(enabled=True, running=False, next_run_at="即将启动")
        else:
            _set_huangguo_short_drama_state(enabled=False, running=False, next_run_at="未启用")
    except Exception:
        pass


def _ensure_huangguo_ai_huanlian_scheduler_started():
    # Kept as a compatibility shim for old callers; all Huangguo sources now
    # run through the unified short-drama scheduler and configuration.
    _set_huangguo_ai_huanlian_state(enabled=False, running=False, next_run_at="已并入黄果内容任务")


def _ensure_huangguo_ai_mogai_scheduler_started():
    # Compatibility shim; handled by the unified scheduler.
    _set_huangguo_ai_mogai_state(enabled=False, running=False, next_run_at="已并入黄果内容任务")

def start_emby_poster_scheduler():
    global _EMBY_POSTER_SCHEDULER_THREAD
    if _EMBY_POSTER_SCHEDULER_THREAD and _EMBY_POSTER_SCHEDULER_THREAD.is_alive(): return
    _EMBY_POSTER_SCHEDULER_STOP_EVENT.clear()
    _EMBY_POSTER_SCHEDULER_THREAD = threading.Thread(target=_emby_poster_scheduler_loop, name='emby-poster-scheduler', daemon=True)
    _EMBY_POSTER_SCHEDULER_THREAD.start()


def load_download_risk_stats():
    default_stats = {
        "blocked_total": 0,
        "reasons": {},
        "last_blocked_reason": "",
        "last_blocked_at": ""
    }
    try:
        if not os.path.exists(DOWNLOAD_RISK_STATS_FILE):
            return default_stats
        with open(DOWNLOAD_RISK_STATS_FILE, 'r', encoding='utf-8') as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return default_stats
        merged = default_stats.copy()
        merged.update(data)
        if not isinstance(merged.get('reasons'), dict):
            merged['reasons'] = {}
        return merged
    except Exception:
        return default_stats


def _download_risk_block_is_recent(stats: dict, window_minutes: int, now_ts: Optional[float] = None) -> bool:
    """Return whether the last risk-control block is still inside the alert window."""
    try:
        effective_window = int(window_minutes or 0)
    except (TypeError, ValueError):
        effective_window = 0
    if effective_window <= 0:
        effective_window = 5
    effective_window = min(effective_window, 1440)

    raw_blocked_at = (stats or {}).get("last_blocked_at")
    if raw_blocked_at is None or raw_blocked_at == "":
        return False

    blocked_ts = None
    try:
        blocked_ts = float(raw_blocked_at)
        if blocked_ts > 10_000_000_000:
            blocked_ts /= 1000
    except (TypeError, ValueError):
        blocked_text = str(raw_blocked_at).strip()
        try:
            parsed_at = datetime.datetime.fromisoformat(blocked_text.replace("Z", "+00:00"))
            blocked_ts = parsed_at.timestamp()
        except (TypeError, ValueError, OverflowError, OSError):
            return False

    try:
        current_ts = time.time() if now_ts is None else float(now_ts)
        age_seconds = current_ts - float(blocked_ts)
    except (TypeError, ValueError, OverflowError):
        return False
    return 0 <= age_seconds <= effective_window * 60


def load_download_queue_stats():
    default_stats = {
        "queue_size": 0,
        "maxsize": 0,
        "queued_total": 0,
        "dropped_total": 0,
        "last_queued_at": "",
        "last_dropped_at": "",
        "last_drop_reason": "",
        "last_alert_at": "",
        "config_concurrency": 0,
        "effective_concurrency": 0,
        "throttle_active": False,
        "throttle_target_concurrency": 0,
        "throttle_threshold": 0,
        "throttle_recover_threshold": 0,
        "last_throttle_at": "",
        "last_throttle_reason": "",
        "updated_at": ""
    }
    try:
        if not os.path.exists(DOWNLOAD_QUEUE_STATS_FILE):
            return default_stats
        with open(DOWNLOAD_QUEUE_STATS_FILE, 'r', encoding='utf-8') as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return default_stats
        merged = default_stats.copy()
        merged.update(data)
        return merged
    except Exception:
        return default_stats


def clear_download_risk_stats():
    try:
        data = {
            "blocked_total": 0,
            "reasons": {},
            "last_blocked_reason": "",
            "last_blocked_at": ""
        }
        os.makedirs(CONFIG_DIR, exist_ok=True)
        with open(DOWNLOAD_RISK_STATS_FILE, 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        return True
    except Exception:
        return False

# Global Telethon client instance for authentication process in Flask
# This will be short-lived for auth and not the long-running monitor
phone_number_for_auth = None # To store phone number between code request and verification
code_hash_for_auth = None # To store code hash between code request and verification

# --- Web Authentication Decorator ---
def login_required(f):
    is_async_func = inspect.iscoroutinefunction(f)

    @wraps(f)
    async def decorated_function(*args, **kwargs):
        if not session.get('logged_in'):
            flash('请先登录以访问此页面。', 'warning')
            return redirect(url_for('web_login'))

        if is_async_func:
            return await f(*args, **kwargs)
        else:
            # If f is synchronous, call it directly.
            # Flask's async context will handle the Response object.
            return f(*args, **kwargs)

    return decorated_function

# --- Process Management Logic ---
class ProcessManager:
    def __init__(self, script_path, name, log_buffer_size=200):
        self.script_path = script_path
        self.name = name
        self.process = None
        self.start_time = None
        # Whether the process is expected to stay up.  This distinguishes an
        # unexpected crash (for example, a transient network outage) from a
        # deliberate stop made in the web UI.
        self.desired_running = False
        self.log_buffer = []
        self.log_buffer_size = log_buffer_size
        self.log_file_path = os.path.join(LOG_DIR, f"{self.name.replace(' ', '_')}.log")
        self._log_file_lock = threading.Lock()
        self._log_cache_mtime = None
        self._log_cache_size = None
        self._log_cache_lines = None
        self._log_cache_max_lines = LOG_TAIL_LINES
        self._log_cache_max_bytes = LOG_TAIL_MAX_BYTES
        self._render_cache_key = None
        self._render_cache_output = None
        self._last_size_check = 0.0

    def _append_to_log_file(self, entry):
        try:
            os.makedirs(LOG_DIR, exist_ok=True)
            with self._log_file_lock:
                with open(self.log_file_path, 'a', encoding='utf-8') as f:
                    f.write(entry + "\n")
                self._trim_log_file_if_needed()
        except Exception:
            pass

    def _trim_log_file_if_needed(self):
        now = time.monotonic()
        if now - self._last_size_check < LOG_FILE_SIZE_CHECK_INTERVAL:
            return
        self._last_size_check = now
        try:
            size = os.path.getsize(self.log_file_path)
        except Exception:
            return
        if size <= LOG_FILE_MAX_BYTES:
            return

        keep_bytes = min(LOG_FILE_TRIM_BYTES, size)
        try:
            with open(self.log_file_path, 'rb') as f:
                if keep_bytes < size:
                    f.seek(-keep_bytes, os.SEEK_END)
                data = f.read()
            with open(self.log_file_path, 'wb') as f:
                f.write(data)
            self._log_cache_mtime = None
            self._log_cache_size = None
            self._log_cache_lines = None
        except Exception:
            pass

    def _current_log_cache_key(self):
        try:
            if os.path.exists(self.log_file_path):
                mtime = os.path.getmtime(self.log_file_path)
                size = os.path.getsize(self.log_file_path)
                return ("file", int(mtime * 1000), size)
        except Exception:
            pass
        return ("buffer", len(self.log_buffer))

    def get_log_cache_key(self, max_lines: int = LOG_TAIL_LINES, max_bytes: int = LOG_TAIL_MAX_BYTES) -> str:
        key = self._current_log_cache_key()
        return f"{key[0]}:{key[1]}:{key[2] if len(key) > 2 else ''}:{max_lines}:{max_bytes}"

    def get_full_log_lines(self, max_lines: int = LOG_TAIL_LINES, max_bytes: int = LOG_TAIL_MAX_BYTES):
        """读取日志，进度行只保留最新一条"""
        lines = []
        try:
            if os.path.exists(self.log_file_path):
                mtime = os.path.getmtime(self.log_file_path)
                size = os.path.getsize(self.log_file_path)
                if (
                    self._log_cache_lines is not None
                    and self._log_cache_mtime == mtime
                    and self._log_cache_size == size
                    and self._log_cache_max_lines == max_lines
                    and self._log_cache_max_bytes == max_bytes
                ):
                    lines = list(self._log_cache_lines)
                else:
                    self._trim_log_file_if_needed()
                    lines = _tail_file_lines(self.log_file_path, max_lines=max_lines, max_bytes=max_bytes)
                    self._log_cache_mtime = mtime
                    self._log_cache_size = size
                    self._log_cache_lines = list(lines)
                    self._log_cache_max_lines = max_lines
                    self._log_cache_max_bytes = max_bytes
        except Exception:
            pass
        if not lines:
            lines = list(self.log_buffer)

        # 合并连续的进度日志，只保留最新一条
        result = []
        for line in lines:
            is_progress = '下载进度' in line
            if is_progress and result and '下载进度' in result[-1]:
                result[-1] = line  # 替换上一条进度
            else:
                result.append(line)
        return result

    def get_colored_log_output(self, colorizer, empty_text: str = "暂无日志。", max_lines: int = LOG_TAIL_LINES, max_bytes: int = LOG_TAIL_MAX_BYTES) -> str:
        cache_key = self._current_log_cache_key()

        render_key = (cache_key, max_lines, max_bytes)
        if self._render_cache_key == render_key and self._render_cache_output is not None:
            return self._render_cache_output

        lines = self.get_full_log_lines(max_lines=max_lines, max_bytes=max_bytes)
        if not lines:
            output = empty_text
        else:
            colored_log_lines = [colorizer(line) for line in lines]
            output = "\n".join(reversed(colored_log_lines))

        self._render_cache_key = render_key
        self._render_cache_output = output
        return output

    def clear_logs(self):
        self.log_buffer.clear()
        try:
            if os.path.exists(self.log_file_path):
                with open(self.log_file_path, 'w', encoding='utf-8') as f:
                    f.write('')
        except Exception:
            pass

    def start(self):
        if self.process and self.process.poll() is None:
            return True
        try:
            self.desired_running = True
            self.log_buffer.clear()
            launch_cmd = [sys.executable, '-u', self.script_path]
            if self.script_path == 'app/bot_monitor.py':
                launch_cmd = [sys.executable, '-u', '-m', 'app.bot_monitor']
            self.process = subprocess.Popen(
                launch_cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                bufsize=1,
                cwd=ROOT_DIR,
            )
            self.start_time = time.time()
            threading.Thread(target=self._read_output, args=(self.process.stdout, False), daemon=True).start()
            threading.Thread(target=self._read_output, args=(self.process.stderr, True), daemon=True).start()
            print(f"{self.name} 已启动。")
            return True
        except Exception as e:
            print(f"启动 {self.name} 失败: {e}")
            return False

    def stop(self):
        self.desired_running = False
        if self.process and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
            self.process = None
            self.start_time = None
            return True
        return False

    def status(self):
        if not self.process: return "未启动"
        ret = self.process.poll()
        if ret is None: return "运行中"
        return f"已停止 (Exit Code: {ret})"

    def ensure_running(self):
        """Restart an unexpectedly exited child process."""
        if self.desired_running and (not self.process or self.process.poll() is not None):
            self.start()

    def _read_output(self, pipe, is_error):
        for line in iter(pipe.readline, ''):
            if line:
                entry = f"ERROR: {line.strip()}" if is_error else line.strip()
                if self.script_path == 'app/bot_monitor.py':
                    from downloader_module import downloader
                    downloader.log(line.strip())

                # 检测是否为进度日志（单行更新）
                is_progress_log = '下载进度' in entry or '下载完成' in entry

                if is_progress_log and len(self.log_buffer) > 0:
                    # 检查最后一条是否也是进度日志
                    last_entry = self.log_buffer[-1]
                    if '下载进度' in last_entry:
                        # 替换最后一条进度日志
                        self.log_buffer[-1] = entry
                    else:
                        # 最后一条不是进度，正常追加
                        self.log_buffer.append(entry)
                else:
                    # 非进度日志或 buffer 为空，正常追加
                    self.log_buffer.append(entry)

                # 写入文件时始终追加（保留完整历史）
                self._append_to_log_file(entry)

                if len(self.log_buffer) > self.log_buffer_size:
                    self.log_buffer.pop(0)
        pipe.close()

# Initialize managers
tg_monitor_mgr = ProcessManager('telegram_monitor.py', 'Telegram 监控程序')
file_monitor_mgr = ProcessManager('file_monitor.py', '文件监控程序')
bot_monitor_mgr = ProcessManager('app/bot_monitor.py', 'Bot 监控程序')

def _bot_credentials_configured():
    """Check whether the bot child has enough credentials to start.

    Returns True when unsure (e.g. config unreadable) so we do not block
    legitimate restarts; the child itself will refuse to run without creds.
    """
    try:
        cfg = load_config()
    except Exception:
        return True
    telegram_cfg = (cfg or {}).get('telegram', {}) or {}
    bot_cfg = (cfg or {}).get('bot', {}) or {}
    api_id = os.environ.get('TELEGRAM_API_ID') or telegram_cfg.get('api_id')
    api_hash = os.environ.get('TELEGRAM_API_HASH') or telegram_cfg.get('api_hash')
    bot_token = (bot_cfg.get('token') or '').strip() or (os.environ.get('TELEGRAM_BOT_TOKEN') or '').strip()
    return bool(api_id and api_hash and bot_token)


def _bot_monitor_watchdog():
    """Keep the bot child alive after transient Telegram/network failures.

    Two guards against crash-loop CPU burn:
    1. Skip restarts entirely while bot credentials are missing (the child
       exits immediately in that case; re-check each loop so adding creds
       via the config page takes effect without a restart).
    2. Exponential backoff (20s -> 300s cap) when the child keeps dying
       within 30s of launch.
    """
    backoff_seconds = 0
    missing_creds_warned_at = 0.0
    while True:
        try:
            if bot_monitor_mgr.desired_running and (
                not bot_monitor_mgr.process or bot_monitor_mgr.process.poll() is not None
            ):
                if not _bot_credentials_configured():
                    now = time.time()
                    if now - missing_creds_warned_at >= 3600:
                        print("Bot 监控程序凭证缺失（API ID/Hash/Token），看门狗暂停自动重启，直至配置补齐。")
                        missing_creds_warned_at = now
                else:
                    start_time = bot_monitor_mgr.start_time or 0
                    fast_exit = bot_monitor_mgr.process is not None and (time.time() - start_time) < 30
                    if fast_exit:
                        backoff_seconds = min(backoff_seconds * 2 if backoff_seconds else 20, 300)
                        print(f"Bot 监控程序启动后 30 秒内退出，看门狗退避 {backoff_seconds} 秒后重试。")
                        time.sleep(backoff_seconds)
                    else:
                        backoff_seconds = 0
                    bot_monitor_mgr.ensure_running()
        except Exception as exc:
            print(f"Bot watchdog error: {exc}")
        time.sleep(10)

threading.Thread(target=_bot_monitor_watchdog, name="bot-monitor-watchdog", daemon=True).start()


def _telegram_credentials_configured():
    """telegram_monitor 子进程至少需要 api_id + api_hash，缺失时子进程会立即退出。"""
    try:
        cfg = load_config()
    except Exception:
        return True
    telegram_cfg = (cfg or {}).get('telegram', {}) or {}
    api_id = os.environ.get('TELEGRAM_API_ID') or telegram_cfg.get('api_id')
    api_hash = os.environ.get('TELEGRAM_API_HASH') or telegram_cfg.get('api_hash')
    return bool(api_id and api_hash)


def _monitor_children_watchdog():
    """telegram_monitor / file_monitor 子进程看门狗。

    此前只有 bot_monitor 有看门狗；这两个子进程崩溃后 Web 只显示"已停止"，
    监控静默中断。这里沿用 bot 看门狗的成熟策略：
    1. 仅在 desired_running（管理端期望其运行）且任务仍存在时拉起；
    2. telegram 凭证缺失时暂停重启（每小时提示一次）；
    3. 启动后 30 秒内退出视为闪崩，指数退避 20s -> 300s。
    """
    backoff = {"tg": 0, "file": 0}
    warned_at = {"tg": 0.0}
    time.sleep(15)  # 等模块级定义就绪，也给子进程首轮自然启动留时间
    while True:
        try:
            cfg = load_config()
        except Exception:
            cfg = {}
        # --- telegram_monitor ---
        try:
            mgr = tg_monitor_mgr
            if mgr.desired_running and (
                not mgr.process or mgr.process.poll() is not None
            ) and _has_telegram_monitor_tasks(cfg):
                if not _telegram_credentials_configured():
                    now = time.time()
                    if now - warned_at["tg"] >= 3600:
                        print("Telegram 监控程序凭证缺失（API ID/Hash），看门狗暂停自动重启，直至配置补齐。")
                        warned_at["tg"] = now
                else:
                    start_time = mgr.start_time or 0
                    fast_exit = mgr.process is not None and (time.time() - start_time) < 30
                    if fast_exit:
                        backoff["tg"] = min(backoff["tg"] * 2 if backoff["tg"] else 20, 300)
                        print(f"Telegram 监控程序启动后 30 秒内退出，看门狗退避 {backoff['tg']} 秒后重试。")
                        time.sleep(backoff["tg"])
                    else:
                        backoff["tg"] = 0
                    print("看门狗检测到 Telegram 监控程序已退出，正在自动拉起。")
                    mgr.ensure_running()
        except Exception as exc:
            print(f"Telegram monitor watchdog error: {exc}")
        # --- file_monitor ---
        try:
            mgr = file_monitor_mgr
            if mgr.desired_running and (
                not mgr.process or mgr.process.poll() is not None
            ) and _has_file_monitor_tasks(cfg):
                start_time = mgr.start_time or 0
                fast_exit = mgr.process is not None and (time.time() - start_time) < 30
                if fast_exit:
                    backoff["file"] = min(backoff["file"] * 2 if backoff["file"] else 20, 300)
                    print(f"文件监控程序启动后 30 秒内退出，看门狗退避 {backoff['file']} 秒后重试。")
                    time.sleep(backoff["file"])
                else:
                    backoff["file"] = 0
                print("看门狗检测到文件监控程序已退出，正在自动拉起。")
                mgr.ensure_running()
        except Exception as exc:
            print(f"File monitor watchdog error: {exc}")
        time.sleep(10)


threading.Thread(target=_monitor_children_watchdog, name="monitor-children-watchdog", daemon=True).start()

# Define buffers and processes for backward compatibility with templates and routes
monitor_log_buffer = tg_monitor_mgr.log_buffer
file_monitor_log_buffer = file_monitor_mgr.log_buffer

def _has_file_monitor_tasks(cfg: dict) -> bool:
    tasks = (cfg or {}).get('file_monitoring_tasks', [])
    has_sync_tasks = False
    if isinstance(tasks, list):
        for task in tasks:
            if isinstance(task, dict) and task.get('enabled', True) is not False and (task.get('source_dir') or task.get('destination_dir')):
                has_sync_tasks = True
                break

    if has_sync_tasks:
        return True

    cleanup_enabled = bool((cfg or {}).get("115_auto_cleanup_enabled", False))
    cleanup_cid = str((cfg or {}).get("115_auto_cleanup_cid") or (cfg or {}).get("115_target_cid") or "").strip()
    if cleanup_enabled and cleanup_cid:
        return True

    jav_rename_enabled = bool((cfg or {}).get("115_jav_rename_enabled", False))
    jav_rename_cid = str((cfg or {}).get("115_jav_rename_cid") or "").strip()
    if jav_rename_enabled and jav_rename_cid:
        return True

    return False

def _has_telegram_monitor_tasks(cfg: dict) -> bool:
    channels = (cfg or {}).get('restricted_channels', [])
    restricted_active = any(
        isinstance(entry, dict)
        and entry.get('enabled', True) is not False
        and entry.get('channel_id') is not None
        for entry in channels
    ) if isinstance(channels, list) else False
    forwarding = (cfg or {}).get('channels_to_forward', [])
    forwarding_active = any(
        isinstance(entry, dict) and entry.get('enabled', True) is not False
        for entry in forwarding
    ) if isinstance(forwarding, list) else False
    return restricted_active or forwarding_active

def start_monitor_process():
    if not _has_telegram_monitor_tasks(load_config()):
        if tg_monitor_mgr.process and tg_monitor_mgr.process.poll() is None:
            tg_monitor_mgr.stop()
        return False
    return tg_monitor_mgr.start()
def stop_monitor_process():
    if tg_monitor_mgr.stop():
        flash("Telegram 监控程序已停止。", "info")
        return True
    return False
def get_monitor_status(): return tg_monitor_mgr.status()

def start_file_monitor_process():
    cfg = load_config()
    if not _has_file_monitor_tasks(cfg):
        # No tasks: keep process stopped to save CPU.
        if file_monitor_mgr.process and file_monitor_mgr.process.poll() is None:
            file_monitor_mgr.stop()
        return False
    return file_monitor_mgr.start()
def stop_file_monitor_process():
    if file_monitor_mgr.stop():
        flash("文件监控程序已停止。", "info")
        return True
    return False
def get_file_monitor_status(): return file_monitor_mgr.status()

def start_bot_monitor_process(): return bot_monitor_mgr.start()
def stop_bot_monitor_process():
    if bot_monitor_mgr.stop():
        flash("Bot 监控程序已停止。", "info")
        return True
    return False
def get_bot_monitor_status(): return bot_monitor_mgr.status()


def _truncate_text(value: str, max_len: int = 120) -> str:
    if not value:
        return ""
    if len(value) <= max_len:
        return value
    if max_len <= 3:
        return value[:max_len]
    return value[: max_len - 3] + "..."


_ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")


def _parse_log_line(line: str) -> Tuple[str, str, str]:
    """Parse bracketed or Python logging lines into (timestamp, level, message)."""
    if not line:
        return "", "", ""
    raw = _ANSI_ESCAPE_RE.sub("", str(line)).strip()
    if raw.startswith("ERROR: "):
        raw = raw[len("ERROR: "):].strip()
    ts = ""
    level = ""
    msg = raw
    if raw.startswith("[") and "]" in raw:
        first = raw.find("]")
        ts = raw[1:first]
        rest = raw[first + 1:].strip()
        if rest.startswith("[") and "]" in rest:
            second = rest.find("]")
            level = rest[1:second]
            msg = rest[second + 1:].strip()
        else:
            msg = rest
    else:
        python_log = re.match(
            r"^(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2}(?:[,.]\d{1,6})?)"
            r"\s+-\s+[^-]+?\s+-\s+([A-Z]+)\s+-\s+(.*)$",
            raw,
        )
        if python_log:
            ts = python_log.group(1)
            level = python_log.group(2)
            msg = python_log.group(3).strip()
    return ts, level, msg


def _log_activity_timestamps(log_lines, *, max_scan: int = 4000) -> list:
    if not log_lines:
        return []
    try:
        scan_limit = max(1, int(max_scan or 4000))
    except (TypeError, ValueError):
        scan_limit = 4000
    lines = list(log_lines)
    scan = lines[-scan_limit:]
    timestamps = []
    for item in scan:
        raw = str(item or "").strip()
        if not raw:
            continue
        ts_text, _level, _message = _parse_log_line(raw)
        parsed = _parse_log_ts(ts_text)
        if parsed is not None:
            timestamps.append(parsed)
    return timestamps


def _telegram_forward_activity_timestamps(log_lines, *, max_scan: int = 4000) -> list:
    """Return timestamps for successful monitored-message forwards only.

    New structured log lines carry the source channel/message IDs, allowing a
    single monitored message forwarded to several targets to count once.
    Legacy success lines remain countable as individual deliveries.
    """
    if not log_lines:
        return []
    try:
        scan_limit = max(1, int(max_scan or 4000))
    except (TypeError, ValueError):
        scan_limit = 4000
    scan = list(log_lines)[-scan_limit:]
    timestamps = []
    seen_messages = set()
    for item in scan:
        raw = str(item or "").strip()
        if not raw:
            continue
        ts_text, _level, message = _parse_log_line(raw)
        if "成功发送/转发消息" not in message:
            continue
        parsed = _parse_log_ts(ts_text)
        if parsed is None:
            continue
        source_match = re.search(r"\bch=(-?\d+)\s+msg=(\d+)\b", message)
        if source_match:
            source_key = (source_match.group(1), source_match.group(2))
            if source_key in seen_messages:
                continue
            seen_messages.add(source_key)
        timestamps.append(parsed)
    return timestamps


def _bot_message_activity_timestamps(log_lines, *, max_scan: int = 4000) -> list:
    """Return timestamps for user messages actually handled by the Bot."""
    if not log_lines:
        return []
    try:
        scan_limit = max(1, int(max_scan or 4000))
    except (TypeError, ValueError):
        scan_limit = 4000
    scan = list(log_lines)[-scan_limit:]
    has_structured_messages = any("Bot处理消息" in str(item or "") for item in scan)
    timestamps = []
    seen_messages = set()
    for item in scan:
        raw = str(item or "").strip()
        if not raw:
            continue
        ts_text, _level, message = _parse_log_line(raw)
        structured = re.search(r"\bBot处理消息\s+sender=(-?\d+)\s+msg=(\d+)\b", message)
        legacy_url = (not has_structured_messages) and "received url from " in message.lower()
        if not structured and not legacy_url:
            continue
        parsed = _parse_log_ts(ts_text)
        if parsed is None:
            continue
        if structured:
            message_key = (structured.group(1), structured.group(2))
            if message_key in seen_messages:
                continue
            seen_messages.add(message_key)
        timestamps.append(parsed)
    return timestamps


def _drama_run_activity_timestamps(log_lines, *, max_scan: int = 4000) -> list:
    """Return one timestamp per completed drama scheduler run."""
    if not log_lines:
        return []
    try:
        scan_limit = max(1, int(max_scan or 4000))
    except (TypeError, ValueError):
        scan_limit = 4000
    timestamps = []
    for item in list(log_lines)[-scan_limit:]:
        raw = str(item or "").strip()
        if not raw:
            continue
        ts_text, _level, message = _parse_log_line(raw)
        normalized = str(message or "").strip().lower()
        if not (
            "执行结束" in normalized
            or "自动执行成功" in normalized
            or "自动执行失败" in normalized
            or "调度执行失败" in normalized
        ):
            continue
        parsed = _parse_log_ts(ts_text)
        if parsed is not None:
            timestamps.append(parsed)
    return timestamps


def _activity_series_geometry(values, *, width: int, height: int) -> dict:
    clean_values = [max(0, int(value or 0)) for value in (values or [])]
    if not clean_values:
        clean_values = [0, 0]
    if len(clean_values) == 1:
        clean_values.append(clean_values[0])
    top = 4.0 if height <= 50 else 8.0
    bottom = float(height - (3 if height <= 50 else 8))
    usable_height = max(1.0, bottom - top)
    maximum = max(clean_values) if clean_values else 0
    x_step = float(width) / max(1, len(clean_values) - 1)
    points = []
    for index, value in enumerate(clean_values):
        ratio = (float(value) / maximum) if maximum > 0 else 0.0
        x = x_step * index
        y = bottom - ratio * usable_height
        points.append(f"{x:.2f},{y:.2f}")
    return {
        "points": " ".join(points),
        "area_points": f"0,{height} {' '.join(points)} {width},{height}",
    }


def _build_activity_series(
    timestamps,
    *,
    start_ts: float,
    end_ts: float,
    bucket_count: int = 12,
    width: int = 280,
    height: int = 44,
) -> dict:
    try:
        bucket_count = int(bucket_count or 12)
    except (TypeError, ValueError):
        bucket_count = 12
    bucket_count = max(2, min(bucket_count, 48))
    start_ts = float(start_ts)
    end_ts = max(start_ts + 1.0, float(end_ts))
    bucket_seconds = (end_ts - start_ts) / bucket_count
    values = [0] * bucket_count
    for raw_ts in timestamps or []:
        try:
            item_ts = float(raw_ts)
        except Exception:
            continue
        if item_ts < start_ts or item_ts > end_ts:
            continue
        index = min(bucket_count - 1, int((item_ts - start_ts) / bucket_seconds))
        values[index] += 1
    geometry = _activity_series_geometry(values, width=width, height=height)
    return {
        "values": values,
        "total": sum(values),
        "peak": max(values) if values else 0,
        "has_data": any(values),
        "bucket_seconds": bucket_seconds,
        **geometry,
    }


def _build_dashboard_activity_trends(
    sources: dict,
    *,
    window_seconds: Optional[int],
    now_ts: Optional[float] = None,
    bucket_count: int = 12,
) -> dict:
    try:
        bucket_count = int(bucket_count or 12)
    except (TypeError, ValueError):
        bucket_count = 12
    bucket_count = max(2, min(bucket_count, 48))
    end_ts = float(now_ts if now_ts is not None else time.time())
    timestamp_sources = {}
    for name, lines in (sources or {}).items():
        source_name = str(name)
        if source_name == "telegram":
            extractor = _telegram_forward_activity_timestamps
        elif source_name == "bot":
            extractor = _bot_message_activity_timestamps
        elif source_name == "drama":
            extractor = _drama_run_activity_timestamps
        else:
            extractor = _log_activity_timestamps
        timestamp_sources[source_name] = extractor(lines)
    if window_seconds is not None and int(window_seconds) > 0:
        span_seconds = max(60, int(window_seconds))
        start_ts = end_ts - span_seconds
        minutes = max(1, int(round(span_seconds / 60)))
        window_label = f"近 {minutes} 分钟"
    else:
        all_timestamps = [
            ts
            for timestamps in timestamp_sources.values()
            for ts in timestamps
            if ts <= end_ts
        ]
        start_ts = min(all_timestamps) if all_timestamps else end_ts - 3600
        if end_ts - start_ts < 60:
            start_ts = end_ts - 60
        window_label = "全部已载日志"

    result = {}
    combined_values = [0] * max(2, bucket_count)
    for name, timestamps in timestamp_sources.items():
        series = _build_activity_series(
            timestamps,
            start_ts=start_ts,
            end_ts=end_ts,
            bucket_count=bucket_count,
        )
        result[name] = series
        combined_values = [
            left + right
            for left, right in zip(combined_values, series.get("values") or [])
        ]

    combined_geometry = _activity_series_geometry(combined_values, width=330, height=90)
    result["combined"] = {
        "values": combined_values,
        "total": sum(combined_values),
        "peak": max(combined_values) if combined_values else 0,
        "has_data": any(combined_values),
        **combined_geometry,
    }
    result["window_label"] = window_label
    result["start_ts"] = start_ts
    result["end_ts"] = end_ts
    drama_timestamps = timestamp_sources.get("drama")
    if drama_timestamps is not None:
        drama_span_seconds = max(24 * 60 * 60, int(end_ts - start_ts))
        drama_series = _build_activity_series(
            drama_timestamps,
            start_ts=end_ts - drama_span_seconds,
            end_ts=end_ts,
            bucket_count=bucket_count,
        )
        drama_hours = max(1, int(round(drama_span_seconds / 3600)))
        drama_series["window_label"] = f"近 {drama_hours} 小时"
        result["drama"] = drama_series
    return result


def _get_last_log_summary(log_buffer) -> dict:
    last_line = ""
    if log_buffer:
        for item in reversed(log_buffer):
            if isinstance(item, str) and item.strip():
                last_line = item.strip()
                break
    ts, level, msg = _parse_log_line(last_line)
    return {
        "ts": ts,
        "level": level,
        "message": _truncate_text(msg, 120),
    }


def _format_duration(seconds: Optional[float]) -> str:
    if seconds is None:
        return "-"
    try:
        seconds = int(seconds)
    except Exception:
        return "-"
    if seconds < 0:
        seconds = 0
    days, rem = divmod(seconds, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, secs = divmod(rem, 60)
    parts = []
    if days:
        parts.append(f"{days}d")
    if hours or parts:
        parts.append(f"{hours}h")
    if minutes or parts:
        parts.append(f"{minutes}m")
    parts.append(f"{secs}s")
    return " ".join(parts)


def _parse_log_ts(ts_str: str) -> Optional[float]:
    if not ts_str:
        return None
    normalized = str(ts_str).strip().replace(",", ".")
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            dt = datetime.datetime.strptime(normalized, fmt)
            return dt.timestamp()
        except Exception:
            continue
    return None


def _is_within_window(ts_str: str, now_ts: float, window_seconds: int) -> bool:
    if window_seconds <= 0:
        return True
    parsed = _parse_log_ts(ts_str)
    if parsed is None:
        return False
    delta = now_ts - parsed
    return 0 <= delta <= window_seconds


def _get_process_info(manager: ProcessManager) -> dict:
    pid = None
    uptime = "-"
    if manager.process and manager.process.poll() is None:
        try:
            pid = manager.process.pid
        except Exception:
            pid = None
        if manager.start_time:
            uptime = _format_duration(time.time() - manager.start_time)
    return {
        "pid": pid,
        "uptime": uptime,
    }


def _is_error_log(ts: str, level: str, msg: str, raw: str) -> bool:
    if not raw:
        return False
    parsed_level = str(level or "").strip().upper()
    if parsed_level:
        if parsed_level in ("ERROR", "CRITICAL", "FATAL"):
            return True
        # ProcessManager prefixes stderr lines with "ERROR:", while Python's
        # logger payload may explicitly say INFO/WARNING.  Once an inner level
        # is parsed, do not let that transport prefix turn healthy logs red.
        if parsed_level in ("DEBUG", "INFO", "WARNING", "WARN"):
            return False
    lower = str(raw or "").lower()
    if lower.startswith("error:") or "[error]" in lower or " error" in lower or "exception" in lower:
        return True
    if "失败" in str(msg or raw) or "错误" in str(msg or raw) or "异常" in str(msg or raw):
        return True
    return False


def _find_last_log_match(
    log_buffer,
    *,
    keywords=None,
    predicate=None,
    max_scan: int = 200,
    within_seconds: Optional[int] = None,
    now_ts: Optional[float] = None,
) -> dict:
    if not log_buffer:
        return {"ts": "", "level": "", "message": ""}
    scan = log_buffer[-max_scan:] if len(log_buffer) > max_scan else log_buffer
    keyword_list = [str(k).lower() for k in (keywords or []) if k]
    if within_seconds is not None and now_ts is None:
        now_ts = time.time()
    for item in reversed(scan):
        raw = str(item).strip()
        if not raw:
            continue
        ts, level, msg = _parse_log_line(raw)
        if within_seconds is not None:
            if not _is_within_window(ts, float(now_ts), int(within_seconds)):
                continue
        if predicate:
            if predicate(ts, level, msg, raw):
                return {"ts": ts, "level": level, "message": _truncate_text(msg, 120)}
        elif keyword_list:
            hay = f"{msg}\n{raw}".lower()
            if any(k in hay for k in keyword_list):
                return {"ts": ts, "level": level, "message": _truncate_text(msg, 120)}
    return {"ts": "", "level": "", "message": ""}


def _count_log_matches(
    log_buffer,
    *,
    predicate=None,
    max_scan: int = 200,
    within_seconds: Optional[int] = None,
    now_ts: Optional[float] = None,
) -> int:
    if not log_buffer or not predicate:
        return 0
    count = 0
    scan = log_buffer[-max_scan:] if len(log_buffer) > max_scan else log_buffer
    if within_seconds is not None and now_ts is None:
        now_ts = time.time()
    for item in scan:
        raw = str(item).strip()
        if not raw:
            continue
        ts, level, msg = _parse_log_line(raw)
        if within_seconds is not None:
            if not _is_within_window(ts, float(now_ts), int(within_seconds)):
                continue
        if predicate(ts, level, msg, raw):
            count += 1
    return count


def _build_log_insights(log_buffer, *, window_seconds: Optional[int] = None) -> dict:
    now_ts = time.time() if window_seconds is not None else None
    return {
        "last_activity": _get_last_log_summary(log_buffer),
        "last_error": _find_last_log_match(
            log_buffer,
            predicate=_is_error_log,
            within_seconds=window_seconds,
            now_ts=now_ts,
        ),
        "error_count": _count_log_matches(
            log_buffer,
            predicate=_is_error_log,
            within_seconds=window_seconds,
            now_ts=now_ts,
        ),
        "last_download": _find_last_log_match(
            log_buffer,
            keywords=["下载", "download"],
            within_seconds=window_seconds,
            now_ts=now_ts,
        ),
        "last_transcode": _find_last_log_match(
            log_buffer,
            keywords=["转码", "transcode", "remux"],
            within_seconds=window_seconds,
            now_ts=now_ts,
        ),
        "last_upload": _find_last_log_match(
            log_buffer,
            keywords=["上传", "upload"],
            within_seconds=window_seconds,
            now_ts=now_ts,
        ),
        "last_message": _find_last_log_match(
            log_buffer,
            keywords=["received url", "收到链接", "链接", "url"],
            within_seconds=window_seconds,
            now_ts=now_ts,
        ),
    }


def _load_message_queue_size() -> int:
    try:
        if not os.path.exists(MESSAGE_QUEUE_FILE):
            return 0
        with open(MESSAGE_QUEUE_FILE, "r", encoding="utf-8") as f:
            content = f.read().strip()
        if not content:
            return 0
        data = json.loads(content)
        if isinstance(data, list):
            return len(data)
        return 0
    except Exception:
        return 0

# 结构化日志行：2026-10-28 18:34:42,442 [INFO] [PlayProxy] 消息...
_LOG_STRUCTURED_RE = re.compile(
    r"^(?P<date>\d{4}-\d{2}-\d{2})[ T](?P<time>\d{2}:\d{2}:\d{2})(?:[,.]\d+)?"
    r"\s*\[(?P<level>[A-Z]+)\]\s*(?P<rest>.*)$"
)
_LOG_MODULE_RE = re.compile(r"^\s*(?:\[(?P<mod>[A-Za-z0-9_\-一-鿿]+)\])\s*(?P<msg>.*)$")
_LOG_LEVEL_CLASS = {
    "DEBUG": "debug", "INFO": "info", "SUCCESS": "success",
    "WARNING": "warning", "WARN": "warning", "ERROR": "error", "CRITICAL": "error",
}


def colorize_log_line(line):
    """日志行着色 + 结构化排版（时间/等级徽章/模块标签分层）。

    - 带 ANSI 的行：转义为等价 HTML 颜色（旧路径）
    - 纯文本行：识别 `日期 时间 [等级] [模块] 消息` 结构，输出分层 HTML；
      关键词着色：直链/秒传/成功 → 绿；失败/异常 → 红；警告/回退 → 橙
    """
    import uuid

    ansi_to_html = {
        '\033[0m': '</span>',
        '\033[90m': '<span style="color: #888;">',
        '\033[91m': '<span style="color: #dc3545;">',
        '\033[92m': '<span style="color: #28a745;">',
        '\033[93m': '<span style="color: #ffc107;">',
        '\033[96m': '<span style="color: #17a2b8;">',
    }

    has_ansi = '\x1b[' in line

    # Step 1: ANSI 码先换占位符
    markers = {}
    if has_ansi:
        for ansi_code, html_tag in ansi_to_html.items():
            if ansi_code in line:
                marker = f"___ANSI_{uuid.uuid4().hex}___"
                markers[marker] = html_tag
                line = line.replace(ansi_code, marker)

    # Step 2: 结构化解析（仅无 ANSI 的纯文本行；转义前抓结构，消息段之后再转义）
    struct = None
    if not has_ansi:
        m = _LOG_STRUCTURED_RE.match(line)
        if m:
            rest = m.group("rest")
            module = ""
            mm = _LOG_MODULE_RE.match(rest)
            if mm:
                module = mm.group("mod")
                rest = mm.group("msg")
            struct = {
                "time": m.group("time"),
                "level": m.group("level"),
                "module": module,
                "msg": rest,
            }

    # Step 3: HTML 转义
    if struct:
        msg = html.escape(struct["msg"])
    else:
        line = html.escape(line)
        msg = line

    # Step 4: 还回 ANSI 颜色标记
    for marker, html_tag in markers.items():
        msg = msg.replace(marker, html_tag)

    # Step 5: URL 高亮
    try:
        msg = re.sub(
            r'(https?://[^\s<]+)',
            r'<span class="log-url">\1</span>',
            msg,
            flags=re.IGNORECASE,
        )
    except Exception:
        pass

    # Step 6: 关键词着色（仅无 ANSI；作用于消息段）
    level_cls = ""
    if struct:
        level_cls = _LOG_LEVEL_CLASS.get(struct["level"], "")
    msg_cls = level_cls or "plain"
    if not has_ansi and not markers:
        if ("[ERROR]" in msg or "ERROR:" in msg or "失败:" in msg or "失败。" in msg
                or "Traceback" in msg or "HTTPConnectionPool" in msg or "Exception" in msg):
            msg_cls = "error"
        elif ("[WARNING]" in msg or "[WARN]" in msg or "警告" in msg
                or "warning" in msg or "回退" in msg or "超时" in msg):
            msg_cls = "warning"
        elif ("[SUCCESS]" in msg or "成功" in msg or "已启动" in msg
                or "直链" in msg or "秒传" in msg):
            msg_cls = "success"
        elif level_cls:
            msg_cls = level_cls
        if struct:
            level_cls = msg_cls

    if not struct:
        # 非结构化行：保持整块着色（兼容旧行为）
        color_map = {
            "error": "#dc2626", "warning": "#d97706",
            "success": "#16a34a", "info": "#2563eb",
        }
        if not has_ansi and msg_cls in color_map:
            return f'<span style="color:{color_map[msg_cls]};font-weight:700;">{msg}</span>'
        return msg

    # 结构化输出：时间(淡化) + 等级徽章 + 模块标签 + 消息
    parts = [f'<span class="log-ts">{html.escape(struct["time"])}</span>']
    lv = struct["level"] or "INFO"
    parts.append(f'<span class="log-lv log-lv-{level_cls or "info"}">{html.escape(lv)}</span>')
    if struct["module"]:
        parts.append(f'<span class="log-mod">{html.escape(struct["module"])}</span>')
    parts.append(f'<span class="log-msg log-msg-{level_cls or "plain"}">{msg}</span>')
    return f'<span class="log-line log-line-{level_cls or "plain"}">' + ''.join(parts) + '</span>'


# --- Flask Routes ---
from app.routes.core_routes import register_core_routes
register_core_routes(app, sys.modules[__name__])


def _extension_config_redirect(anchor: str = ""):
    target = url_for('extension_config')
    if anchor:
        target = f"{target}#{anchor}"
    return redirect(target)


def _validate_guangya_tokens(access_token: str, refresh_token: str = "") -> tuple:
    """Validate Guangya tokens by issuing a lightweight API call.

    The client's _post auto-refreshes on 401 when a refresh token is present,
    so a successful call here proves the whole auth chain (including refresh)
    works. Returns (ok, detail_message).
    """
    access_token = str(access_token or "").strip()
    refresh_token = str(refresh_token or "").strip()
    if not access_token:
        return True, ""
    if ClientGuangya is None:
        return True, "光鸭组件不可用，跳过 Token 校验"
    try:
        client = ClientGuangya(access_token=access_token, refresh_token=refresh_token, timeout=10)
        client.fs_files(parent_id="", page=0, page_size=1)
        return True, ""
    except Exception as exc:
        return False, str(exc)


def _parse_guangya_flash_json_text(raw_json: str):
    text = str(raw_json or "").strip()
    if not text:
        raise json.JSONDecodeError("empty input", text, 0)
    try:
        return json.loads(text)
    except json.JSONDecodeError as original_error:
        # Some export tools emit comma-separated JSON objects without the outer
        # array brackets. Accept that common JSON-fragment format as a list.
        fragment = text.rstrip().rstrip(",").strip()
        if fragment.startswith("{") and fragment.endswith("}"):
            try:
                return json.loads(f"[{fragment}]")
            except json.JSONDecodeError:
                pass
        raise original_error


_GUANGYA_FLASH_IMPORT_LOCK = threading.Lock()
_GUANGYA_FLASH_IMPORT_STATE = {
    "job_id": "",
    "status": "idle",
    "running": False,
    "total": 0,
    "processed": 0,
    "imported": 0,
    "not_found": 0,
    "failed": 0,
    "message": "",
    "started_at": 0.0,
    "finished_at": 0.0,
}


def _get_guangya_flash_import_state() -> dict:
    with _GUANGYA_FLASH_IMPORT_LOCK:
        return dict(_GUANGYA_FLASH_IMPORT_STATE)


def _set_guangya_flash_import_state(**fields) -> dict:
    with _GUANGYA_FLASH_IMPORT_LOCK:
        _GUANGYA_FLASH_IMPORT_STATE.update(fields)
        return dict(_GUANGYA_FLASH_IMPORT_STATE)


def _start_guangya_flash_import_background_task(
    entries,
    *,
    access_token: str,
    refresh_token: str = "",
    target_cid: str = "",
    target_path: str = "",
) -> tuple[bool, dict]:
    total = len(entries) if isinstance(entries, list) else 1
    job_id = uuid.uuid4().hex
    with _GUANGYA_FLASH_IMPORT_LOCK:
        if _GUANGYA_FLASH_IMPORT_STATE.get("running"):
            return False, dict(_GUANGYA_FLASH_IMPORT_STATE)
        _GUANGYA_FLASH_IMPORT_STATE.update({
            "job_id": job_id,
            "status": "running",
            "running": True,
            "total": total,
            "processed": 0,
            "imported": 0,
            "not_found": 0,
            "failed": 0,
            "message": f"正在后台导入，共 {total} 条...",
            "started_at": time.time(),
            "finished_at": 0.0,
        })
        state = dict(_GUANGYA_FLASH_IMPORT_STATE)

    def _worker() -> None:
        try:
            client = ClientGuangya(
                access_token=access_token,
                refresh_token=refresh_token,
                timeout=30,
            )
            resolved_cid = str(target_cid or "").strip()
            if not resolved_cid and str(target_path or "").strip():
                _set_guangya_flash_import_state(message="正在解析光鸭目标目录...")
                resolved_cid, target_err = client.resolve_folder_path(target_path)
                if target_err:
                    raise RuntimeError(f"解析光鸭默认目标路径失败：{target_err}")

            def _progress(snapshot: dict) -> None:
                processed = int(snapshot.get("processed") or 0)
                input_total = int(snapshot.get("input_total") or total)
                _set_guangya_flash_import_state(
                    total=input_total,
                    processed=processed,
                    imported=int(snapshot.get("imported") or 0),
                    not_found=int(snapshot.get("not_found") or 0),
                    failed=int(snapshot.get("failed") or 0),
                    message=f"后台导入中：{processed}/{input_total}",
                )

            result = client.import_flash_json(
                entries,
                target_cid=resolved_cid,
                progress_cb=_progress,
            )
            imported = int(result.get("imported") or 0)
            not_found = int(result.get("not_found") or 0)
            failed = int(result.get("failed") or 0)
            status = "success" if not_found == 0 and failed == 0 else "warning"
            _set_guangya_flash_import_state(
                status=status,
                running=False,
                total=total,
                processed=total,
                imported=imported,
                not_found=not_found,
                failed=failed,
                message=f"导入完成：成功 {imported}，GCID 未命中 {not_found}，失败 {failed}。",
                finished_at=time.time(),
            )
        except Exception as exc:
            _set_guangya_flash_import_state(
                status="error",
                running=False,
                message=f"导入异常：{type(exc).__name__}: {exc}",
                finished_at=time.time(),
            )

    threading.Thread(
        target=_worker,
        name=f"guangya-flash-import-{job_id[:8]}",
        daemon=True,
    ).start()
    return True, state


from app.routes.extension_routes import register_extension_routes
register_extension_routes(app, sys.modules[__name__])


from app.routes.drama_routes import register_drama_routes
register_drama_routes(app, sys.modules[__name__])


def _moviepilot_subscription_cards_cached(drama_cfg: dict) -> list:
    """MP 订阅卡片（5 分钟缓存）：给本地大名单富化海报/TMDB ID，避免全量打 TMDB。"""
    try:
        runtime = _resolve_moviepilot_sync_runtime(drama_cfg or {})
    except Exception:
        return []
    if not runtime.get('enabled'):
        return []
    sig = hashlib.sha256(json.dumps([runtime.get('base_url'), bool(runtime.get('api_token'))]).encode()).hexdigest()
    cache_key = ('mp-sub-cards', sig)
    cached = _cache_get(_DRAMA_MISC_CACHE, _DRAMA_MISC_CACHE_LOCK, cache_key, 300)
    if cached is not None:
        return cached
    mp_items, _err = _watch_calendar_subscription_items(drama_cfg)
    cards = drama_subscriptions.subscription_cards(mp_items) if mp_items else []
    _cache_set(_DRAMA_MISC_CACHE, _DRAMA_MISC_CACHE_LOCK, cache_key, cards, max_items=8, ttl=300)
    return cards


def _drama_series_total_resolver(tmdb_api_key, language):
    """整剧总集数解析器：按 TMDB number_of_episodes（全季合计）补角标分母，批内去重。"""
    resolved_cache = {}

    def _resolve(item):
        if not tmdb_api_key:
            return 0
        tid = drama_subscriptions.positive_int(item.get('tmdb_id'))
        title = str(item.get('title') or '').strip()
        cache_key = tid or title
        if not cache_key:
            return 0
        if cache_key in resolved_cache:
            return resolved_cache[cache_key]
        total = 0
        if tid:
            try:
                resp = _requests_get(f"https://api.themoviedb.org/3/tv/{tid}",
                                     params={"api_key": tmdb_api_key, "language": language},
                                     timeout=8, proxy_scope="service")
                if getattr(resp, 'status_code', 0) == 200:
                    total = drama_subscriptions.positive_int((resp.json() or {}).get('number_of_episodes'))
            except Exception:
                total = 0
        resolved_cache[cache_key] = total
        return total

    return _resolve


_EMBY_COMPLETE_FINISH_CHECK_CACHE = {}
_EMBY_COMPLETE_FINISH_CHECK_LOCK = threading.Lock()
# 末集播出后的静默天数：日更剧在 Emby 追平的瞬间，TMDB 往往还没挂出下一集
# （排期和总集数都滞后），「追平+无排期」会误伤在播剧（把黑夜点燃事故）。
# 要求末集播完静默满 N 天才许判完结，给 TMDB 更新留出窗口。
_EMBY_COMPLETE_FINISH_QUIET_DAYS = 3


def _tmdb_airing_facts(tmdb_id, api_key, language='zh-CN'):
    """完结保险丝：取 TMDB「是否有下一集排期」和「末集播出距今天数」。

    返回 (has_next, quiet_days)；进程内缓存 24h（缓存原始事实，判定在使用处现算）。
    请求失败/数据不全返回 None（不冒险）。
    """
    tid = drama_subscriptions.positive_int(tmdb_id)
    if not tid or not api_key:
        return None
    now = time.time()
    with _EMBY_COMPLETE_FINISH_CHECK_LOCK:
        hit = _EMBY_COMPLETE_FINISH_CHECK_CACHE.get(tid)
        if hit and now - hit[0] < 24 * 3600:
            return hit[1]
    result = None
    try:
        resp = _requests_get(f"https://api.themoviedb.org/3/tv/{tid}",
                             params={"api_key": api_key, "language": language},
                             timeout=8, proxy_scope="service")
        if getattr(resp, 'status_code', 0) == 200:
            detail = resp.json() or {}
            has_next = bool(detail.get('next_episode_to_air'))
            last_ep = detail.get('last_episode_to_air') or {}
            air = str(last_ep.get('air_date') or detail.get('last_air_date') or '').strip()
            quiet_days = None
            m = re.match(r'^(\d{4})-(\d{2})-(\d{2})$', air)
            if m:
                try:
                    quiet_days = (datetime.date.today() - datetime.date(
                        int(m.group(1)), int(m.group(2)), int(m.group(3)))).days
                except Exception:
                    quiet_days = None
            result = (has_next, quiet_days)
    except Exception:
        result = None
    if result is not None:
        with _EMBY_COMPLETE_FINISH_CHECK_LOCK:
            _EMBY_COMPLETE_FINISH_CHECK_CACHE[tid] = (now, result)
            # 有界化：先清掉已过 24h TTL 的键，仍超上限则整表清空重攒。
            if len(_EMBY_COMPLETE_FINISH_CHECK_CACHE) > 2048:
                for old_tid, old_hit in list(_EMBY_COMPLETE_FINISH_CHECK_CACHE.items()):
                    try:
                        if now - old_hit[0] >= 24 * 3600:
                            _EMBY_COMPLETE_FINISH_CHECK_CACHE.pop(old_tid, None)
                    except Exception:
                        _EMBY_COMPLETE_FINISH_CHECK_CACHE.pop(old_tid, None)
                if len(_EMBY_COMPLETE_FINISH_CHECK_CACHE) > 2048:
                    _EMBY_COMPLETE_FINISH_CHECK_CACHE.clear()
                    _EMBY_COMPLETE_FINISH_CHECK_CACHE[tid] = (now, result)
    return result


def _mark_finished_for_emby_complete(tv_entries, statuses, tmdb_api_key, tmdb_language='zh-CN'):
    """入库追平判完结（完结第二路）：角标判定「已齐」（已入库 >= TMDB 总集数）且
    TMDB 无下一集排期的在播剧集，直接标记 status=finished 写回名单。
    第一路仍是子进程的 TMDB 完结状态 / 末集停播超期判定，两路任一命中即完结。
    有排期的周更剧追平了也不会误判；判定不了（无 TMDB ID / 请求失败）一律不动。"""
    if not tmdb_api_key:
        return
    try:
        data = drama_library.load_library(DRAMA_LIBRARY_FILE)
    except Exception:
        return
    dirty = False
    marked_titles = []
    for item, key, _cache_key in (tv_entries or []):
        status = (statuses or {}).get(key) or {}
        if status.get('state') != 'complete':
            continue
        total = drama_subscriptions.positive_int(status.get('total'))
        count = drama_subscriptions.positive_int(status.get('count'))
        if not (total > 0 and count >= total):
            continue
        tid = drama_subscriptions.positive_int(item.get('tmdb_id'))
        title = str(item.get('title') or '').strip()
        entry = None
        if tid:
            entry = drama_library.find_item_by_tmdbid(data, tid, 'tv')
        if entry is None and title:
            entry = drama_library.find_item_by_title(data, title, 'tv')
        if not entry:
            continue
        if str(entry.get('status') or 'ongoing') not in ('ongoing', ''):
            continue  # 已完结/待上线的不动
        facts = _tmdb_airing_facts(tid, tmdb_api_key, tmdb_language)
        if facts is None:
            continue  # 判定失败=不冒险
        has_next, quiet_days = facts
        if has_next:
            continue  # 有下一集排期=在播
        # 末集播完静默不足 N 天：TMDB 可能还没来得及挂下一集/更新总集数，不判
        if quiet_days is None or quiet_days < _EMBY_COMPLETE_FINISH_QUIET_DAYS:
            continue
        entry['status'] = drama_library.STATUS_FINISHED
        entry['finished_at'] = time.strftime('%Y-%m-%d 00:00:00')
        dirty = True
        marked_titles.append(title or str(tid))
    if not dirty:
        return
    try:
        if drama_library.save_library(data, DRAMA_LIBRARY_FILE):
            ts = time.strftime('%Y-%m-%d %H:%M:%S')
            _append_drama_calendar_log([
                f"[{ts}] [INFO] [EMBY-STATUS] 入库追平判完结 {len(marked_titles)} 条: {'、'.join(marked_titles[:10])}"
            ])
    except Exception:
        pass


def _mark_finished_for_emby_movie_aged(movie_entries, mstatuses, days=14):
    """电影入库后 N 天判完结：Emby 已入库（complete）且 DateCreated 距今 >= days
    的电影，标记 status=finished 写回名单。电影没有「连载」概念，看完即完结；
    只认 Emby 入库时间，不再依赖 TMDB 排期。判定不了（无入库时间）一律不动。"""
    if days <= 0:
        return
    try:
        data = drama_library.load_library(DRAMA_LIBRARY_FILE)
    except Exception:
        return
    dirty = False
    marked_titles = []
    now = time.time()
    for item, key, _cache_key in (movie_entries or []):
        status = (mstatuses or {}).get(key) or {}
        if status.get('state') != 'complete':
            continue
        date_created = str(status.get('date_created') or '').strip()
        if not date_created:
            continue
        try:
            created = datetime.datetime.fromisoformat(date_created.replace('Z', '+00:00'))
            created_ts = created.timestamp()
        except Exception:
            continue
        if now - created_ts < days * 86400:
            continue
        title = str(item.get('title') or '').strip()
        tid = drama_subscriptions.positive_int(item.get('tmdb_id'))
        entry = None
        if tid:
            entry = drama_library.find_item_by_tmdbid(data, tid, 'movie')
        if entry is None and title:
            entry = drama_library.find_item_by_title(data, title, 'movie')
        if not entry:
            continue
        if str(entry.get('status') or 'ongoing') not in ('ongoing', ''):
            continue  # 已完结/待上线的不动
        entry['status'] = drama_library.STATUS_FINISHED
        entry['finished_at'] = time.strftime('%Y-%m-%d 00:00:00')
        dirty = True
        marked_titles.append(title or str(tid))
    if not dirty:
        return
    try:
        if drama_library.save_library(data, DRAMA_LIBRARY_FILE):
            ts = time.strftime('%Y-%m-%d %H:%M:%S')
            _append_drama_calendar_log([
                f"[{ts}] [INFO] [EMBY-STATUS] 电影入库满 {days} 天判完结 {len(marked_titles)} 条: {'、'.join(marked_titles[:10])}"
            ])
    except Exception:
        pass


def _queue_emby_status_prefetch(base_url, api_key, user_id_cfg, entries, force=False,
                                tmdb_api_key='', tmdb_language='zh-CN'):
    """Emby 入库状态后台解析队列：条目入队后立即返回，绝不让 HTTP 请求等 Emby 全库搜索。"""
    global _EMBY_STATUS_PREFETCH_STARTED
    jobs = []
    with _EMBY_STATUS_PREFETCH_LOCK:
        # 有任务在途时强制刷新也直接跳过：133 条全量批 3 分钟级，叠批会把 Emby CPU 打满。
        if force and _EMBY_STATUS_PREFETCH_PENDING:
            return False
        for entry in entries:
            cache_key = entry[2]
            if not force and cache_key in _EMBY_STATUS_PREFETCH_PENDING:
                continue
            _EMBY_STATUS_PREFETCH_PENDING.add(cache_key)
            jobs.append(entry)
        if jobs and not _EMBY_STATUS_PREFETCH_STARTED:
            _EMBY_STATUS_PREFETCH_STARTED = True
            threading.Thread(target=_emby_status_prefetch_worker, name='emby-status-prefetch', daemon=True).start()
    if jobs:
        _EMBY_STATUS_PREFETCH_QUEUE.put((base_url, api_key, user_id_cfg, jobs, force,
                                         tmdb_api_key, tmdb_language))
    return bool(jobs)


def _schedule_gap_recheck(base_url, api_key, user_id_cfg, item, key, cache_key,
                          tmdb_api_key, tmdb_language, delay=60):
    """集号空洞复核：strm 重命名窗口里 Emby 瞬时漏掉某几集，会让角标少算；
    短延时后把该条目重新入队重查一次，把漏集兜回来。

    每个缓存键（含 path_prefixes 签名）只复核一次，防止真实缺集场景反复空转。
    """
    with _EMBY_GAP_RECHECK_LOCK:
        if cache_key in _EMBY_GAP_RECHECKED:
            return
        _EMBY_GAP_RECHECKED.add(cache_key)
        # 有界化：集合只增不减会终身驻留；超上限时整体清空，
        # 代价只是已复核过的键允许再复核一次，无害。
        if len(_EMBY_GAP_RECHECKED) > 8192:
            _EMBY_GAP_RECHECKED.clear()
            _EMBY_GAP_RECHECKED.add(cache_key)

    def _run():
        time.sleep(delay)
        try:
            _queue_emby_status_prefetch(
                base_url, api_key, user_id_cfg, [(item, key, cache_key)],
                force=False, tmdb_api_key=tmdb_api_key, tmdb_language=tmdb_language)
        except Exception:
            pass

    threading.Thread(target=_run, name='emby-gap-recheck', daemon=True).start()


def _emby_status_prefetch_worker():
    """单后台线程成批查 Emby：剧集整批清单匹配，电影逐条定向查，结果随到随缓存。"""
    user_id_cache = {}

    def _cache_status(cache_key, status):
        # 只要条目还在追剧名单里就一直缓存（7 天上限防僵尸条目）：刷新由「调度自动跑完一轮
        # 全量重查」+「Emby 新入库通知」靶向失效驱动，页面接口纯读缓存不触发查询。
        ttl = 7 * 24 * 3600 if status.get('state') != 'unknown' else 120
        try:
            _cache_set(_DRAMA_SUBSCRIPTIONS_CACHE, _DRAMA_SUBSCRIPTIONS_CACHE_LOCK, cache_key,
                       status, max_items=2048, ttl=ttl)
            _mark_drama_status_cache_dirty()
        except Exception:
            pass

    while True:
        try:
            job = _EMBY_STATUS_PREFETCH_QUEUE.get()
        except Exception:
            continue
        # 兼容旧版五元组（无 TMDB 配置则不补总集数）
        base_url, api_key, user_id_cfg, entries, force = job[:5]
        tmdb_api_key, tmdb_language = (job[5:7] + ('', 'zh-CN'))[:2] if len(job) > 5 else ('', 'zh-CN')
        series_total_resolver = _drama_series_total_resolver(tmdb_api_key, tmdb_language)
        cache_keys = [entry[2] for entry in entries]
        started_at = time.time()
        try:
            sig = (base_url, api_key, user_id_cfg)
            user_id = user_id_cache.get(sig)
            if user_id is None:
                user_id = ''
                if user_id_cfg:
                    resolved, _err = _emby_resolve_user_id(base_url, api_key, user_id_cfg, timeout=12)
                    user_id = resolved or ''
                user_id_cache[sig] = user_id
            tv_entries = [e for e in entries if e[0].get('media_type') != 'movie']
            movie_entries = [e for e in entries if e[0].get('media_type') == 'movie']
            try:
                _pf_emby_cfg = ((load_config().get('drama_calendar') or {}).get('emby_gap_fill') or {})
                path_prefixes = _parse_emby_path_prefixes(_pf_emby_cfg.get('path_prefixes'))
            except Exception:
                path_prefixes = []
            _append_drama_calendar_log([
                f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [INFO] [EMBY-STATUS] 批量解析开始 tv={len(tv_entries)} movie={len(movie_entries)}"])
            if tv_entries:
                try:
                    statuses = drama_subscriptions.emby_library_status_bulk(
                        _emby_request_json, base_url, api_key, user_id, [e[0] for e in tv_entries],
                        series_total_resolver=series_total_resolver, path_prefixes=path_prefixes)
                except Exception as exc:
                    statuses = {}
                    _append_drama_calendar_log([
                        f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [ERROR] [EMBY-STATUS] 剧集批量解析异常: {exc!r}"])
                for item, key, cache_key in tv_entries:
                    status = statuses.get(key) or {'state': 'unknown', 'label': 'Emby 状态未知', 'episodes': [], 'count': 0}
                    _cache_status(cache_key, status)
                    if status.get('gap_suspect'):
                        # 集号中间有空洞（如 1..6,9..20 缺 7/8）：多半是 strm 重命名窗口
                        # 瞬时漏集，短延时复核一次把漏集兜回来。
                        _schedule_gap_recheck(base_url, api_key, user_id_cfg, item, key, cache_key,
                                              tmdb_api_key, tmdb_language)
                _append_drama_calendar_log([
                    f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [INFO] [EMBY-STATUS] 剧集批完成 {len(statuses)} 条，耗时 {time.time()-started_at:.1f}s"])
                try:
                    _mark_finished_for_emby_complete(tv_entries, statuses, tmdb_api_key, tmdb_language)
                except Exception:
                    pass
            # 电影整批一次调用：内部大页全量扫一次本地匹配（约一分钟），扫失败自动退逐条定向兜底。
            if movie_entries:
                try:
                    mstatuses = drama_subscriptions.emby_library_status_bulk(
                        _emby_request_json, base_url, api_key, user_id, [e[0] for e in movie_entries],
                        path_prefixes=path_prefixes)
                except Exception as exc:
                    mstatuses = {}
                    _append_drama_calendar_log([
                        f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [ERROR] [EMBY-STATUS] 电影批量解析异常: {exc!r}"])
                for item, key, cache_key in movie_entries:
                    status = mstatuses.get(key) or {'state': 'unknown', 'label': 'Emby 状态未知', 'episodes': [], 'count': 0}
                    _cache_status(cache_key, status)
                _append_drama_calendar_log([
                    f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [INFO] [EMBY-STATUS] 电影批完成 {len(movie_entries)} 条，耗时 {time.time()-started_at:.1f}s"])
                try:
                    _movie_cfg = load_config()
                    _movie_days = int(((_movie_cfg.get('drama_calendar') or {}).get('movie_finish_after_days', 14)) or 14)
                except Exception:
                    _movie_days = 14
                try:
                    _mark_finished_for_emby_movie_aged(movie_entries, mstatuses, days=_movie_days)
                except Exception:
                    pass
            _append_drama_calendar_log([
                f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [INFO] [EMBY-STATUS] 批量解析完成 共{len(entries)}条，总耗时 {time.time()-started_at:.1f}s"])
        except Exception as exc:
            _append_drama_calendar_log([
                f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [ERROR] [EMBY-STATUS] 批量解析失败: {exc!r}"])
            for _item, _key, cache_key in entries:
                _cache_status(cache_key, {'state': 'unknown', 'label': 'Emby 暂时无法连接', 'episodes': [], 'count': 0})
        finally:
            with _EMBY_STATUS_PREFETCH_LOCK:
                for cache_key in cache_keys:
                    _EMBY_STATUS_PREFETCH_PENDING.discard(cache_key)
            try:
                _EMBY_STATUS_PREFETCH_QUEUE.task_done()
            except Exception:
                pass


def _poster_cache_key_str(key) -> str:
    try:
        return json.dumps(list(key), ensure_ascii=False, separators=(',', ':'))
    except Exception:
        return repr(key)


def _load_drama_poster_disk_cache():
    """把磁盘上的海报缓存并入内存缓存（只加载一次）。"""
    global _DRAMA_POSTER_CACHE_LOADED
    if _DRAMA_POSTER_CACHE_LOADED:
        return
    _DRAMA_POSTER_CACHE_LOADED = True
    try:
        with open(_DRAMA_POSTER_CACHE_FILE, 'r', encoding='utf-8') as f:
            payload = json.load(f)
    except Exception:
        return
    entries = payload.get('entries') if isinstance(payload, dict) else None
    if not isinstance(entries, dict):
        return
    now = time.time()
    with _DRAMA_SUBSCRIPTIONS_CACHE_LOCK:
        for key_str, entry in entries.items():
            try:
                key = tuple(json.loads(key_str))
                # 海报键第 8 位是 aliases(tuple)，JSON 序列化时被转成 list，
                # 需转回 tuple，否则与运行时查询键（aliases 为 tuple）永不相等，
                # 磁盘缓存加载后全部失效、每次重启都重新打 TMDB。
                if len(key) == 8 and isinstance(key[7], list):
                    key = key[:7] + (tuple(key[7]),)
                ts = float(entry.get('ts') or 0)
                ttl = int(entry.get('ttl') or 0)
                if ttl > 0 and now - ts > ttl:
                    continue
                if key not in _DRAMA_SUBSCRIPTIONS_CACHE:
                    _DRAMA_SUBSCRIPTIONS_CACHE[key] = {'ts': ts, 'value': entry.get('value'), **({'ttl': ttl} if ttl > 0 else {})}
            except Exception:
                continue


def _save_drama_poster_disk_cache(force: bool = False):
    """把内存里的海报/角标缓存落盘（按条目自身 TTL），防抖 10 秒。"""
    global _DRAMA_POSTER_CACHE_DIRTY, _DRAMA_POSTER_CACHE_LAST_SAVE
    now = time.time()
    if not force and (not _DRAMA_POSTER_CACHE_DIRTY or now - _DRAMA_POSTER_CACHE_LAST_SAVE < 10):
        return
    try:
        with _DRAMA_SUBSCRIPTIONS_CACHE_LOCK:
            entries = {}
            for key, entry in _DRAMA_SUBSCRIPTIONS_CACHE.items():
                if not (isinstance(key, tuple) and key and key[0] in ('poster', 'emby-library')):
                    continue
                ttl = int(entry.get('ttl') or 0)
                if ttl <= 0:
                    continue
                if now - float(entry.get('ts') or 0) > ttl:
                    continue
                entries[_poster_cache_key_str(key)] = {'ts': entry.get('ts'), 'ttl': ttl, 'value': entry.get('value')}
        tmp = _DRAMA_POSTER_CACHE_FILE + '.tmp'
        os.makedirs(os.path.dirname(_DRAMA_POSTER_CACHE_FILE), exist_ok=True)
        with open(tmp, 'w', encoding='utf-8') as f:
            json.dump({'version': 1, 'entries': entries}, f, ensure_ascii=False)
        os.replace(tmp, _DRAMA_POSTER_CACHE_FILE)
        _DRAMA_POSTER_CACHE_DIRTY = False
        _DRAMA_POSTER_CACHE_LAST_SAVE = now
    except Exception:
        pass


def _queue_poster_prefetch(key, api_key, language, title, kind, tmdb_id, year, aliases=()):
    """丢进后台队列解析海报，HTTP 请求路径绝不同步打 TMDB。"""
    global _DRAMA_POSTER_PREFETCH_STARTED
    if not api_key or (not title and not (kind and tmdb_id)):
        return False
    with _DRAMA_POSTER_PREFETCH_LOCK:
        if key in _DRAMA_POSTER_PREFETCH_PENDING:
            return True
        if len(_DRAMA_POSTER_PREFETCH_PENDING) >= 500:
            return False
        _DRAMA_POSTER_PREFETCH_PENDING.add(key)
        if not _DRAMA_POSTER_PREFETCH_STARTED:
            _DRAMA_POSTER_PREFETCH_STARTED = True
            threading.Thread(target=_drama_poster_prefetch_worker, name='drama-poster-prefetch', daemon=True).start()
    _DRAMA_POSTER_PREFETCH_QUEUE.put((key, api_key, language, title, kind, tmdb_id, year, tuple(aliases or ())))
    return True


def _mark_drama_status_cache_dirty():
    """角标结果也走海报同一个磁盘缓存（防抖 10s），容器重启后不再全量重扫 Emby。"""
    global _DRAMA_POSTER_CACHE_DIRTY
    _DRAMA_POSTER_CACHE_DIRTY = True
    _save_drama_poster_disk_cache()


def _drama_library_keys_for_emby_items(emby_items):
    """把 Emby 新入库条目映射到追剧名单条目的角标缓存键（library_key）。

    电影/剧集级条目可按自身 TMDB ID 精确匹配；单集（Episode）的 ProviderIds.Tmdb 是集级 ID，
    只能用 SeriesName 归一化后对名单标题/别名。匹配不到说明新入库不在追剧名单，无需动角标。
    """
    try:
        library_data = drama_library.load_library(DRAMA_LIBRARY_FILE)
        # 完结条目仍在保留期内展示（带完结保留角标），新入库事件同样需要靶向刷新其角标
        entries = drama_library.active_items(library_data, include_finished=True)
    except Exception:
        return set()
    by_tmdb = {}
    by_norm = {'tv': {}, 'movie': {}}
    for it in entries:
        kind = it.get('media_type') or ('movie' if it.get('category') == 'movie' else 'tv')
        if kind not in ('tv', 'movie'):
            continue
        key = drama_subscriptions.library_key({
            'media_type': kind, 'tmdb_id': it.get('tmdbid') or 0, 'season': 0, 'title': it.get('title')})
        tid = drama_subscriptions.positive_int(it.get('tmdbid'))
        if tid:
            by_tmdb[(kind, tid)] = key
        for name in [it.get('title')] + list(it.get('aliases') or []):
            norm = drama_subscriptions._norm(name)
            if norm:
                by_norm[kind][norm] = key
    targets = set()
    for item in emby_items:
        if not isinstance(item, dict):
            continue
        etype = str(item.get('Type') or '')
        providers = item.get('ProviderIds') or {}
        if etype == 'Movie':
            kind, title = 'movie', item.get('Name')
            tid = drama_subscriptions.positive_int(providers.get('Tmdb') or providers.get('TMDB'))
        elif etype == 'Series':
            kind, title = 'tv', item.get('Name')
            tid = drama_subscriptions.positive_int(providers.get('Tmdb') or providers.get('TMDB'))
        elif etype == 'Episode':
            kind, title, tid = 'tv', item.get('SeriesName') or item.get('Name'), 0
        else:
            continue
        if tid and (kind, tid) in by_tmdb:
            targets.add(by_tmdb[(kind, tid)])
            continue
        norm = drama_subscriptions._norm(title)
        if norm and norm in by_norm[kind]:
            targets.add(by_norm[kind][norm])
    return targets


def _drama_library_items_by_library_key():
    """追剧名单条目按角标缓存键（library_key）索引，供靶向重查还原查询参数。

    完结条目在保留期内仍展示集数角标（完结保留 N 天 + Emby N/M），必须包含；
    否则「写入时即被判完结」的条目永远进不了角标刷新队列、页面永远 unknown。
    """
    try:
        library_data = drama_library.load_library(DRAMA_LIBRARY_FILE)
        entries = drama_library.active_items(library_data, include_finished=True)
    except Exception:
        return {}
    items_by_key = {}
    for it in entries:
        kind = it.get('media_type') or ('movie' if it.get('category') == 'movie' else 'tv')
        if kind not in ('tv', 'movie'):
            continue
        key = drama_subscriptions.library_key({
            'media_type': kind, 'tmdb_id': it.get('tmdbid') or 0, 'season': 0, 'title': it.get('title')})
        items_by_key[key] = {'media_type': kind, 'tmdb_id': drama_subscriptions.positive_int(it.get('tmdbid')),
                             'season': 0, 'total_episode': 0, 'title': it.get('title') or ''}
    return items_by_key


def _invalidate_emby_library_status_cache(new_emby_items=None):
    """Emby 侦测到新入库条目时调用：靶向把命中的角标缓存标记为过期（stale）并后台重查。

     stale-while-revalidate：旧值继续展示（页面不再闪「查询中」），后台批查到新结果后覆盖。
    新入库不在追剧名单则完全不动；传 None 表示全量标记（保留给手动场景）。
    """
    try:
        target_keys = None
        if new_emby_items is not None:
            target_keys = _drama_library_keys_for_emby_items(new_emby_items)
            if not target_keys:
                return  # 新入库条目均不在追剧名单
        with _DRAMA_SUBSCRIPTIONS_CACHE_LOCK:
            stale = [k for k in _DRAMA_SUBSCRIPTIONS_CACHE
                     if isinstance(k, tuple) and len(k) >= 3 and k[0] == 'emby-library'
                     and (target_keys is None or k[2] in target_keys)]
            for k in stale:
                entry = _DRAMA_SUBSCRIPTIONS_CACHE.get(k)
                if isinstance(entry, dict):
                    entry['stale'] = True
        if not stale:
            return
        _mark_drama_status_cache_dirty()
        scope = '靶向' if target_keys is not None else '全量'
        _append_drama_calendar_log([
            f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [INFO] [EMBY-STATUS] 检测到 Emby 新入库，{scope}标记 {len(stale)} 条角标缓存待重查（旧值继续展示）"])
        # 立即后台重查：在播剧每天来新集时角标静默更新，不再出现「查询中」空窗
        try:
            config = load_config()
            emby_cfg = (config.get('drama_calendar') or {}).get('emby_gap_fill') or {}
            base_url = str(emby_cfg.get('base_url') or '').strip().rstrip('/')
            api_key = str(emby_cfg.get('api_key') or '').strip()
            if not base_url or not api_key:
                return
            signature = hashlib.sha256(json.dumps([base_url, api_key, emby_cfg.get('user_id'), emby_cfg.get('path_prefixes') or '']).encode()).hexdigest()
            items_by_key = _drama_library_items_by_library_key()
            refresh_entries = []
            for k in stale:
                if k[1] != signature:
                    continue
                item = items_by_key.get(k[2])
                if item:
                    refresh_entries.append((item, k[2], k))
            if refresh_entries:
                _drama_cfg = config.get('drama_calendar') or {}
                _queue_emby_status_prefetch(
                    base_url, api_key, str(emby_cfg.get('user_id') or ''), refresh_entries,
                    tmdb_api_key=str(_drama_cfg.get('tmdb_api_key') or os.environ.get('TMDB_API_KEY') or '').strip(),
                    tmdb_language=str(_drama_cfg.get('tmdb_language') or 'zh-CN'))
        except Exception:
            pass
    except Exception:
        pass


def _queue_emby_badge_refresh_all(force=True):
    """调度自动跑完一轮后调用：全量刷新海报墙 Emby 角标缓存。

    页面接口已改为纯缓存读（不再触发 Emby 查询），角标数据只靠这里
    和 Emby 新入库事件的靶向刷新来更新。返回入队条目数。
    """
    try:
        config = load_config()
        emby_cfg = (config.get('drama_calendar') or {}).get('emby_gap_fill') or {}
        base_url = str(emby_cfg.get('base_url') or '').strip().rstrip('/')
        api_key = str(emby_cfg.get('api_key') or '').strip()
        if not base_url or not api_key:
            return 0
        signature = hashlib.sha256(json.dumps([base_url, api_key, emby_cfg.get('user_id'), emby_cfg.get('path_prefixes') or '']).encode()).hexdigest()
        _load_drama_poster_disk_cache()
        items_by_key = _drama_library_items_by_library_key()
        if not items_by_key:
            return 0
        entries = [(item, key, ('emby-library', signature, key))
                   for key, item in items_by_key.items()]
        _drama_cfg = config.get('drama_calendar') or {}
        queued = _queue_emby_status_prefetch(
            base_url, api_key, str(emby_cfg.get('user_id') or ''), entries, force=force,
            tmdb_api_key=str(_drama_cfg.get('tmdb_api_key') or os.environ.get('TMDB_API_KEY') or '').strip(),
            tmdb_language=str(_drama_cfg.get('tmdb_language') or 'zh-CN'))
        if queued:
            _append_drama_calendar_log([
                f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [INFO] [EMBY-STATUS] 调度后全量角标刷新已入队 {len(entries)} 条"])
            return len(entries)
        return 0
    except Exception:
        return 0


def _drama_poster_prefetch_worker():
    global _DRAMA_POSTER_CACHE_DIRTY
    while True:
        try:
            job = _DRAMA_POSTER_PREFETCH_QUEUE.get()
        except Exception:
            continue
        try:
            key, api_key, language, title, kind, tmdb_id, year, aliases = job
            with _DRAMA_POSTER_PREFETCH_LOCK:
                _DRAMA_POSTER_PREFETCH_PENDING.discard(key)
            cached = _cache_get(_DRAMA_SUBSCRIPTIONS_CACHE, _DRAMA_SUBSCRIPTIONS_CACHE_LOCK, key, 6 * 3600)
            if cached is not None:
                continue
            result = drama_subscriptions.resolve_poster(
                _requests_get, api_key, language, title=title, kind=kind, tmdb_id=tmdb_id, year=year,
                aliases=list(aliases or ()))
            ok = not result.get('message')
            ttl = 24 * 3600 if ok else 600
            _cache_set(_DRAMA_SUBSCRIPTIONS_CACHE, _DRAMA_SUBSCRIPTIONS_CACHE_LOCK, key, result, max_items=2048, ttl=ttl)
            _DRAMA_POSTER_CACHE_DIRTY = True
            _save_drama_poster_disk_cache()
        except Exception:
            pass
        finally:
            try:
                _DRAMA_POSTER_PREFETCH_QUEUE.task_done()
            except Exception:
                pass


from app.routes.ops_routes import register_ops_routes
register_ops_routes(app, sys.modules[__name__])


def _normalize_extension_whitelist(raw):
    return _config_utils.normalize_extension_whitelist(raw)


def _update_file_global_settings_from_request(config):
    allowed_browse_path = (request.form.get('allowed_browse_path') or '').strip()
    trace_media_detection = request.form.get('trace_media_detection') == 'on'
    max_workers_raw = (request.form.get('file_monitor_max_workers') or '').strip()
    local_workers_raw = (request.form.get('file_monitor_local_workers') or '').strip()
    rar_workers_raw = (request.form.get('file_monitor_rar_max_workers') or '').strip()
    try:
        file_monitor_max_workers = int(max_workers_raw or config.get('file_monitor_max_workers', 1) or 1)
    except Exception:
        file_monitor_max_workers = 1
        flash("文件同步并行任务数无效，已回退为 1。", "warning")
    file_monitor_max_workers = max(1, min(file_monitor_max_workers, 10))
    try:
        file_monitor_local_workers = int(local_workers_raw or config.get('file_monitor_local_workers', 2) or 2)
    except Exception:
        file_monitor_local_workers = 2
    file_monitor_local_workers = max(1, min(file_monitor_local_workers, 4))
    try:
        file_monitor_rar_max_workers = int(rar_workers_raw or config.get('file_monitor_rar_max_workers', 1) or 1)
    except Exception:
        file_monitor_rar_max_workers = 1
        flash("RAR 解压并行任务数无效，已回退为 1。", "warning")
    file_monitor_rar_max_workers = max(1, min(file_monitor_rar_max_workers, 4))
    config['trace_media_detection'] = trace_media_detection
    if os.path.isdir(allowed_browse_path):
        config['allowed_browse_path'] = os.path.abspath(allowed_browse_path)
        config['file_monitor_max_workers'] = file_monitor_max_workers
        config['file_monitor_local_workers'] = file_monitor_local_workers
        config['file_monitor_rar_max_workers'] = file_monitor_rar_max_workers
        save_config(config)
        flash(
            f"浏览与追踪设置已更新！并行同步: {file_monitor_max_workers}；RAR 解压: {file_monitor_rar_max_workers}；媒体追踪日志: {'[开启]' if trace_media_detection else '[关闭]'}",
            "success"
        )
    else:
        flash("无效的目录路径。", "error")


def _restart_file_monitor_after_config_change(config):
    if get_file_monitor_status() == "运行中":
        if _has_file_monitor_tasks(config):
            stop_file_monitor_process()
            start_file_monitor_process()
        else:
            stop_file_monitor_process()


from app.routes.logs_routes import register_logs_routes
register_logs_routes(app, sys.modules[__name__])

def _resolve_emby_poster_api_runtime(config: dict) -> Tuple[dict, str]:
    drama_cfg = (config or {}).get("drama_calendar") or {}
    emby_cfg = _normalize_emby_gap_fill_config(drama_cfg.get("emby_gap_fill"))
    base_url = str(emby_cfg.get("base_url") or "").strip().rstrip("/")
    api_key = str(emby_cfg.get("api_key") or "").strip()
    if not base_url or not api_key:
        return {}, "请先在 Emby 配置中填写地址和 API Key"
    user_id, user_err = _emby_resolve_user_id(
        base_url,
        api_key,
        emby_cfg.get("user_id") or "",
        timeout=12,
    )
    if not user_id:
        return {}, user_err or "无法解析 Emby 用户"
    return {
        "base_url": base_url,
        "api_key": api_key,
        "user_id": user_id,
        "emby_cfg": emby_cfg,
    }, ""


class PosterSaveBusy(Exception):
    pass


@contextmanager
def _emby_local_poster_write():
    """Serialize local/Emby writes independently of remote video read protection."""
    import fcntl
    os.makedirs(CONFIG_DIR, exist_ok=True)
    with open(os.path.join(CONFIG_DIR, 'emby_poster_save.lock'), 'a') as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise PosterSaveBusy('正在保存其他海报，请稍后重试')
        token = ACTIVE_POSTER_GUARD.set(None)
        try:
            yield
        finally:
            ACTIVE_POSTER_GUARD.reset(token)


def _local_poster_save(func):
    @wraps(func)
    def wrapped(*args, **kwargs):
        try:
            with _emby_local_poster_write():
                return func(*args, **kwargs)
        except PosterSaveBusy as exc:
            return jsonify(success=False, code='poster_save_busy', message=str(exc)), 409
    return wrapped


def _manual_poster_protected(operation):
    def decorate(func):
        @wraps(func)
        def wrapped(*args, **kwargs):
            import fcntl
            guard = None
            token = None
            handle = None
            try:
                os.makedirs(CONFIG_DIR, exist_ok=True)
                handle = open(os.path.join(CONFIG_DIR, 'emby_poster_guard.lock'), 'a')
                try:
                    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    raise PosterPaused('已有海报任务运行，请稍后继续')
                config = load_config()
                policy = ((config.get('drama_calendar') or {}).get('emby_gap_fill') or {}).get('poster_manual_protection')
                guard = PosterGuard(os.path.join(CONFIG_DIR, 'emby_poster_guard.json'), threading.Event(), policy=policy, mode='manual')
                guard.ready()
                body = request.get_json(silent=True) or {}
                body = body if isinstance(body, dict) else {}
                item_id = str(body.get('item_id') or '')
                if operation == 'preview' and item_id:
                    if not guard.before_item(item_id):
                        raise PosterPaused('该媒体仍在失败冷却期，请稍后重试')
                token = ACTIVE_POSTER_GUARD.set(guard)
                response = app.make_response(func(*args, **kwargs))
                payload = response.get_json(silent=True) or {}
                message = payload.get('message') or ''
                guard.inspect(message)
                if operation == 'preview' and item_id:
                    if response.status_code >= 500 or payload.get('partial'):
                        guard.finish_item(item_id, message or '海报处理失败')
                    elif payload.get('success'):
                        guard.finish_item(item_id)
                return response
            except PosterPaused as exc:
                retry_at = guard.retry_at or float(guard.state.get('blocked_until', 0)) if guard else 0
                response = jsonify(success=False, paused=not isinstance(exc, PosterWait),
                                   code='poster_wait' if isinstance(exc, PosterWait) else 'poster_paused',
                                   message=str(exc), retry_at=retry_at)
                response.status_code = 429
                response.headers['Retry-After'] = str(max(1, int(retry_at - time.time() + 1)))
                return response
            finally:
                if token is not None:
                    ACTIVE_POSTER_GUARD.reset(token)
                if handle is not None:
                    handle.close()
        return wrapped
    return decorate


from app.routes.emby_routes import (
    _handle_emby_media_post_impl,
    register_emby_routes,
)


def _handle_emby_media_post(config: dict, action: str):
    return _handle_emby_media_post_impl(sys.modules[__name__], config, action)


register_emby_routes(app, sys.modules[__name__])

from app.routes.self_service_routes import register_self_service_routes
register_self_service_routes(app, sys.modules[__name__])

def _merge_hdhive_test_payload_config(config_obj: dict, payload: Optional[dict]) -> dict:
    merged = dict(config_obj or {})
    if not isinstance(payload, dict):
        return merged

    bool_fields = (
        "hdhive_symedia_bridge_enabled",
        "hdhive_symedia_bridge_relay_enabled",
    )
    text_fields = (
        "hdhive_base_url",
        "hdhive_symedia_bridge_relay_base_url",
        "hdhive_symedia_bridge_base_url",
        "hdhive_symedia_bridge_username",
        "hdhive_symedia_bridge_cloud_type",
        "hdhive_symedia_bridge_transfer_mode",
        "hdhive_symedia_bridge_share_resolve_path",
        "hdhive_symedia_bridge_115_parent_id",
        "hdhive_symedia_bridge_115_parent_name",
    )
    secret_fields = (
        "hdhive_symedia_bridge_relay_token",
        "hdhive_symedia_bridge_password",
    )
    for field in bool_fields:
        if field in payload:
            merged[field] = _parse_config_bool(payload.get(field), default=False)
    for field in text_fields:
        if field in payload:
            merged[field] = str(payload.get(field) or "").strip()
    for field in secret_fields:
        if field in payload:
            value = str(payload.get(field) or "").strip()
            if value:
                merged[field] = value
    return merged


# --- 播放代理（Redia 风格：Emby 播放拦截 → 115 直链 302，支持跨号秒传播放） ---
def start_playback_proxy():
    """启动播放代理（若 playback_proxy.enabled 开启）。"""
    try:
        from app import play_proxy
        manager = play_proxy.start_if_enabled()
        if manager.config.get("enabled"):
            print("✅ 播放代理已启动（playback_proxy.enabled=true）")
        return manager
    except Exception as exc:
        print(f"⚠️ 播放代理启动失败: {exc}")
        return None


def stop_playback_proxy():
    try:
        from app import play_proxy
        manager = play_proxy.get_manager()
        manager.shutdown()
    except Exception as exc:
        app.logger.warning("[PlayProxy] 停止播放代理失败: %s", exc)


from app.routes.playback_proxy_routes import _play_access_trend, register_playback_proxy_routes
register_playback_proxy_routes(app, sys.modules[__name__])


# --- Main execution ---
if __name__ == "__main__":
    config = load_config()
    debug_mode = bool(config.get('debug_mode', False))
    # Allow env override
    if os.environ.get('FLASK_DEBUG') in ('1', 'true', 'True', 'yes', 'on'):
        debug_mode = True

    # When reloader is enabled, Flask starts a parent process and a child process.
    # Only start monitor subprocesses in the child (WERKZEUG_RUN_MAIN==true),
    # otherwise they will be started twice and Telethon's SQLite session will lock.
    should_start_monitors = (not debug_mode) or (os.environ.get("WERKZEUG_RUN_MAIN") == "true")
    if should_start_monitors:
        start_monitor_process()
        start_file_monitor_process()
        start_bot_monitor_process()
        start_drama_scheduler()
        start_emby_gap_fill_scheduler()
        start_emby_role_localization_auto_scheduler()
        start_emby_library_notify_scheduler()
        start_avdb_scheduler()
        start_huangguo_short_drama_scheduler()
        start_emby_poster_scheduler()
        start_playback_proxy()

    app.run(host="0.0.0.0", port=5001, debug=debug_mode, use_reloader=debug_mode)
