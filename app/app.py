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

VERSION = "0.13.32"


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
HDHIVE_OPEN_API_RELAY_STATUS_INTERVAL_DEFAULT_MINUTES = 60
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
_HDHIVE_OPEN_API_RATE_LIMIT_MAX_REQUESTS = 3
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


def _normalize_self_service_storage_mode(mode) -> str:
    normalized = str(mode or "any").strip().lower()
    if normalized not in ("any", "115", "123", "115_123"):
        return "any"
    return normalized


def _normalize_self_service_open_api_rate_limit_per_minute(raw, default: int = _HDHIVE_OPEN_API_RATE_LIMIT_MAX_REQUESTS) -> int:
    try:
        value = int(raw if raw not in (None, "") else default)
    except Exception:
        value = int(default)
    return max(1, min(value, _HDHIVE_OPEN_API_RATE_LIMIT_MAX_REQUESTS))


def _normalize_hdhive_open_api_relay_status_interval_minutes(raw, default: int = HDHIVE_OPEN_API_RELAY_STATUS_INTERVAL_DEFAULT_MINUTES) -> int:
    try:
        value = int(raw if raw not in (None, "") else default)
    except Exception:
        value = int(default)
    return max(1, min(value, 7 * 24 * 60))


def _normalize_hdhive_auto_unlock_max_points(raw, default: int = 0) -> int:
    """影巢自动解锁积分上限：0 = 不限制；>0 时解锁请求携带 max_score 封顶。"""
    return _hdhive_openapi.normalize_hdhive_auto_unlock_max_points(raw, default)


def _parse_config_bool(value, default: bool = False) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return bool(default)
    if isinstance(value, str):
        token = value.strip().lower()
        if token in ("1", "true", "yes", "on"):
            return True
        if token in ("0", "false", "no", "off", ""):
            return False
    return bool(value)


def _normalize_self_service_resource_provider(raw) -> str:
    value = str(raw or "hdhive").strip().lower()
    aliases = {
        "影巢": "hdhive",
        "hdhive": "hdhive",
        "hive": "hdhive",
    }
    return aliases.get(value, "hdhive")


def _parse_csv_tokens(raw) -> list:
    if raw is None:
        return []
    if isinstance(raw, (list, tuple, set)):
        candidates = raw
    else:
        candidates = re.split(r"[\n,;，；]+", str(raw))
    result = []
    seen = set()
    for item in candidates:
        token = str(item or "").strip()
        if not token or token in seen:
            continue
        seen.add(token)
        result.append(token)
    return result


def _sanitize_danmu_api_base_url(raw_url: str) -> str:
    token = str(raw_url or "").strip()
    if not token:
        return ""

    try:
        parsed = urlsplit(token)
    except Exception:
        return token.rstrip("/")

    if not parsed.scheme or not parsed.netloc:
        return token.rstrip("/")

    path = re.sub(r"/{2,}", "/", str(parsed.path or "").strip())
    for pattern in (
        r"/api/control/import/auto/?$",
        r"/api/control/?$",
        r"/api/docs/?$",
        r"/api/webhook/[^/?#]+/?$",
        r"/api/webhook/?$",
        r"/api/danmu_webhook/[^/?#]+/?$",
        r"/api/danmu_webhook/?$",
    ):
        path = re.sub(pattern, "", path, flags=re.IGNORECASE)
    path = path.rstrip("/")
    return urlunsplit((parsed.scheme, parsed.netloc, path, "", "")).rstrip("/")


def _self_service_request_type_to_media_type(request_type: str) -> str:
    normalized = str(request_type or "").strip().lower()
    if normalized in ("电影", "movie"):
        return "movie"
    if normalized in ("电视剧", "tv"):
        return "tv"
    return ""


_DRAMA_SHORT_DRAMA_KEYWORDS = (
    "短剧",
    "微短剧",
    "短剧场",
    "小程序剧",
    "竖屏剧",
    "微剧",
)


def _compose_calendar_blacklist_keywords(raw_keywords, *, exclude_short_drama: bool = True) -> str:
    merged: List[str] = []
    seen = set()
    for part in re.split(r"[\n,]+", str(raw_keywords or "")):
        keyword = str(part or "").strip()
        if not keyword or keyword in seen:
            continue
        merged.append(keyword)
        seen.add(keyword)

    if exclude_short_drama:
        for keyword in _DRAMA_SHORT_DRAMA_KEYWORDS:
            if keyword in seen:
                continue
            merged.append(keyword)
            seen.add(keyword)
    return ",".join(merged)


def _default_emby_gap_fill_config() -> dict:
    return {
        "enabled": False,
        "resource_provider": "self_service",
        "base_url": "",
        "api_key": "",
        "user_id": "",
        "library_ids": "",
        "gap_fill_library_ids": "",
        "path_prefixes": "",
        "only_aired": True,
        "max_series": 0,
        "max_missing_requests": 3,
        "moviepilot_max_torrent_size_gb": 50,
        "moviepilot_downloader": "",
        "moviepilot_save_path": "",
        "moviepilot_min_seeders": 0,
        "moviepilot_prefer_keywords": "",
        "moviepilot_min_speed_kbps": 0,
        "moviepilot_stall_grace_minutes": 30,
        "moviepilot_max_swaps": 2,
        "request_cooldown_hours": 24,
        "series_workers": 6,
        "tmdb_prefetch_workers": 8,
        "auto_sync_interval_minutes": 360,
        "auto_sync_cron_expr": "",
        "notify_user_ids": "",
        "ignore_list": "",
        "tmdb_validate": True,
        "whole_season_detect": True,
        "strict_missing_markers_only": False,
        "delete_access_token": "",
        "delete_user_id": "",
        "delete_user_name": "",
        # Duplicate/media-version scan controls (0 = unlimited, use built-in protection cap).
        "duplicate_scan_max_items": 0,
        "duplicate_scan_max_scan_seconds": 0,
        "duplicate_scan_max_enrich_items": 0,
        "duplicate_scan_enrich_timeout_seconds": 0,
        # Emby media path -> this process' writable mount, used for poster.jpg sidecars.
        "poster_path_mappings": [],
        "poster_scheduler_enabled": False,
        "poster_scheduler_interval_minutes": 360,
        "poster_scheduler_cron_expr": "",
        "poster_scheduler_library_ids": "",
        "poster_scheduler_item_types": "Movie,Series,Folder",
        "poster_scheduler_image_mode": "auto",
        "poster_scheduler_replace_existing": False,
        "poster_scheduler_max_items": 20,
        # 0 means scan the complete selected library; requests remain paginated.
        "poster_scheduler_scan_limit": 0,
        "poster_scheduler_review_hours": 168,
        "poster_scheduler_fast_mode": True,
        "poster_scheduler_retry_count": 0,
        "poster_scheduler_remove_dead_items": False,
        "poster_auto_protection": normalize_poster_policy(),
        "poster_manual_protection": normalize_poster_policy(),
        "duplicate_source_rules": [
            {"label": "115", "path": "/CloudNAS/115open/"},
            {"label": "123", "path": "/CloudNAS/123云盘/"},
            {"label": "光鸭", "path": "/CloudNAS/guangya/"},
        ],
    }


def _default_danmu_auto_download_config() -> dict:
    return {
        "danmu_api_enabled": False,
        "danmu_api_base_url": "",
        "danmu_api_key": "",
        "danmu_api_timeout_seconds": 20,
        "danmu_webhook_api_key": "",
        "danmu_webhook_cooldown_minutes": 360,
        "danmu_trigger_detail_events": "item.viewed,itemviewed,iteminfoviewed,detail.opened",
        "danmu_trigger_play_events": "playback.start,playbackstart,playbackstarted,PlaybackStart",
        "danmu_trigger_progress_events": "playback.progress,playbackprogress,progress",
        "danmu_tv_download_scope": "all_seasons",
        "danmu_next_episode_enabled": False,
        "danmu_next_episode_progress_percent": 85,
        "danmu_excluded_library_ids": "",
    }


def _default_emby_role_localization_config() -> dict:
    return {
        "ai_base_url": "",
        "ai_api_key": "",
        "ai_model": "gpt-4o-mini",
        "ai_timeout_seconds": 30,
        "ai_retry_times": 3,
        "ai_skip_tls_verify": False,
        "max_items": 0,
        "item_delay_ms": 200,
        "mode": "incremental",
        "english_role_strategy": "keep",
        "role_prefix_mode": "with_prefix",
        "auto_enabled": False,
        "auto_interval_minutes": 5,
        "auto_recent_limit": 30,
        "auto_excluded_library_ids": "",
    }


def _default_emby_subtitle_check_config() -> dict:
    return {
        "enabled": False,
        "auto_download": True,
        "library_ids": "",
        "max_series": 0,
        "max_episodes_per_series": 0,
        "max_episodes_total": 3000,
        "request_timeout_seconds": 20,
        "search_languages": "chi,zho,zh-CN,zh-TW,zh",
        "prefer_perfect_match": True,
    }


def _default_wxpusher_config() -> dict:
    return {
        "enabled": False,
        "base_url": "https://wxpusher.zjiecode.com",
        "app_token": "",
        "uids": "",
        "topic_ids": "",
        "timeout_seconds": 10,
    }


def _default_emby_library_notify_config() -> dict:
    return {
        "enabled": False,
        "interval_seconds": 60,
        "recent_limit": 50,
        "library_ids": "",
        "item_types": "Movie,Episode",
        "episode_group_delay_seconds": 300,
        "include_cover": True,
        "image_base_url": "",
        "startup_baseline_only": True,
        "summary_prefix": "Emby 新入库",
    }


def _default_moviepilot_sync_config() -> dict:
    return {
        "enabled": False,
        "base_url": "",
        "api_token": "",
        "timeout_seconds": 15,
    }


HUANGGUO_CATEGORY_KEYS = ("duanju", "huanlian", "mogai", "manju")
HUANGGUO_CATEGORY_LABELS = {
    "duanju": "黄果短剧",
    "huanlian": "AI 换脸",
    "mogai": "AI 魔改",
    "manju": "AI 成人漫剧",
}
HUANGGUO_BUILTIN_CATEGORY_URLS = {
    "duanju": HUANGGUO_DEFAULT_CATEGORY_URL,
    "huanlian": HUANGGUO_AI_HUANLIAN_CATEGORY_URL,
    "mogai": HUANGGUO_AI_MOGAI_CATEGORY_URL,
    "manju": HUANGGUO_AI_MANJU_CATEGORY_URL,
}


def _default_playback_proxy_config() -> dict:
    return {
        "enabled": False,
        "url_cache_expire": 1800,
        "accounts_115": [],
        "accounts_123": [],
        "accounts_guangya": [],
        "emby_servers": [],
        # 光鸭限速应急：非空时光鸭路径先用该 115 账号模糊匹配出链
        "guangya_fallback_115_account": "",
        # 光鸭限速探测：出链实测首段速度，低于阈值按映射顺序切换下一光鸭账号
        "guangya_speed_probe_enabled": False,
        "guangya_speed_probe_bytes": 524288,
        "guangya_speed_probe_min_kbps": 1024,
        "guangya_speed_probe_timeout": 15,
        "guangya_slow_cache_seconds": 300,
        # 115 异地 302 防风控（方案 C）
        "remote_block_primary_fallback": True,
        "remote_max_ips_per_account": 0,
        "remote_local_cidrs": "",
        "remote_city_affinity": False,
    }


def _default_huangguo_short_drama_config() -> dict:
    return {
        "enabled": False,
        "category_url": HUANGGUO_DEFAULT_CATEGORY_URL,
        "category_urls": [
            HUANGGUO_DEFAULT_CATEGORY_URL,
            HUANGGUO_AI_HUANLIAN_CATEGORY_URL,
            HUANGGUO_AI_MOGAI_CATEGORY_URL,
            HUANGGUO_AI_MANJU_CATEGORY_URL,
        ],
        # Which built-in columns take part in a run. Empty selection falls back
        # to all three so a saved configuration never ends up doing nothing.
        "enabled_categories": list(HUANGGUO_CATEGORY_KEYS),
        "interval_minutes": 360,
        "cron_expr": "",
        "max_pages": 1,
        "max_series": 20,
        "max_episodes": 20,
        # Incremental early stop: the category listing is newest-first, so once
        # this many consecutive already-known series are seen, paging stops.
        # 0 = never stop early (needed for a true full sweep).
        "incremental_stop_after": 20,
        "save_path": os.path.join("downloads", "黄果短剧"),
        "category_save_paths": {
            "duanju": os.path.join("downloads", "黄果短剧"),
            "huanlian": os.path.join("downloads", "黄果AI换脸"),
            "mogai": os.path.join("downloads", "黄果AI魔改"),
            "manju": os.path.join("downloads", "黄果AI成人漫剧"),
        },
        "quality_mode": "balanced_hd",
        "request_timeout_seconds": 25,
        "retry_count": 2,
        "incremental_only": False,
        # When Emby credentials are configured under drama_calendar.emby_gap_fill,
        # use the library as the source of truth for Huangguo deduplication.
        "emby_compare_enabled": True,
        "emby_library_ids": "",
        "run_now": False,
    }


def _default_huangguo_ai_huanlian_config() -> dict:
    cfg = _default_huangguo_short_drama_config()
    cfg.update({
        "category_url": HUANGGUO_AI_HUANLIAN_CATEGORY_URL,
        "category_urls": [HUANGGUO_AI_HUANLIAN_CATEGORY_URL],
        "save_path": os.path.join("downloads", "黄果AI换脸"),
    })
    return cfg


def _default_huangguo_ai_mogai_config() -> dict:
    cfg = _default_huangguo_short_drama_config()
    cfg.update({
        "category_url": HUANGGUO_AI_MOGAI_CATEGORY_URL,
        "category_urls": [HUANGGUO_AI_MOGAI_CATEGORY_URL],
        "save_path": os.path.join("downloads", "黄果AI魔改"),
    })
    return cfg


def _normalize_huangguo_category_urls(raw, defaults=None) -> list:
    default_urls = list(defaults or _default_huangguo_short_drama_config().get("category_urls") or [])
    if isinstance(raw, str):
        values = re.split(r"[\r\n,，;；、]+", raw)
    elif isinstance(raw, (list, tuple, set)):
        values = list(raw)
    else:
        values = []
    normalized = []
    for value in values:
        try:
            url = normalize_category_url(str(value or "").strip())
        except ValueError:
            continue
        if url not in normalized:
            normalized.append(url)
    if not normalized:
        for value in default_urls:
            try:
                url = normalize_category_url(str(value or "").strip())
            except ValueError:
                continue
            if url not in normalized:
                normalized.append(url)
    return normalized


def _normalize_huangguo_enabled_categories(raw) -> list:
    """Normalize the "which columns to download" selection.

    An empty or unusable selection means "all built-in columns", so an older
    configuration that never stored the key keeps its previous behaviour.
    """
    if isinstance(raw, str):
        values = re.split(r"[\r\n,，;；、\s]+", raw)
    elif isinstance(raw, (list, tuple, set)):
        values = [str(item) for item in raw]
    else:
        values = []
    wanted = {str(item or "").strip().lower() for item in values}
    selected = [key for key in HUANGGUO_CATEGORY_KEYS if key in wanted]
    return selected or list(HUANGGUO_CATEGORY_KEYS)


def _apply_huangguo_category_selection(cfg: dict) -> dict:
    """Drop unselected built-in columns from ``category_urls``.

    Custom (non built-in) category URLs are always kept, and the built-in URL
    of a selected column is restored even if the URL list lost it.
    """
    if not isinstance(cfg, dict):
        return cfg
    selected = _normalize_huangguo_enabled_categories(cfg.get("enabled_categories"))
    cfg["enabled_categories"] = selected
    # Even when every column is selected, still verify the built-in URLs are
    # present — a previously saved list may have lost one and would never
    # recover on its own (this is how the duanju column silently vanished).
    kept = []
    kept_keys = set()
    for url in _normalize_huangguo_category_urls(cfg.get("category_urls")):
        key = _huangguo_category_key(url)
        if key and key not in selected:
            continue
        if key:
            kept_keys.add(key)
        if url not in kept:
            kept.append(url)
    for key in selected:
        if key in kept_keys:
            continue
        try:
            builtin_url = normalize_category_url(HUANGGUO_BUILTIN_CATEGORY_URLS[key])
        except ValueError:
            continue
        # Prefer restoring on the same host as the URLs already in the list:
        # when the site migrates to a new domain, healing the missing column
        # must not silently reintroduce the stale built-in domain.
        restored_url = builtin_url
        builtin_slug = urlsplit(builtin_url).path.strip("/").split("/")[-1]
        for existing in kept:
            if not _huangguo_category_key(existing):
                continue
            existing_path = urlsplit(existing).path
            new_path, replaced = re.subn(
                r"ai-(?:duanju|huanlian|mogai|manju)", builtin_slug, existing_path, count=1,
            )
            if replaced:
                restored_url = urlunsplit(urlsplit(existing)._replace(path=new_path))
                break
        if restored_url not in kept:
            kept.append(restored_url)
    if kept:
        cfg["category_urls"] = kept
    if cfg.get("category_urls"):
        cfg["category_url"] = cfg["category_urls"][0]
    return cfg


def _normalize_huangguo_short_drama_config(raw) -> dict:
    cfg = _default_huangguo_short_drama_config()
    raw_dict = raw if isinstance(raw, dict) else {}
    cfg.update(raw_dict)
    if "category_urls" in raw_dict:
        category_urls = _normalize_huangguo_category_urls(
            raw_dict.get("category_urls"), cfg.get("category_urls")
        )
    else:
        legacy_url = str(raw_dict.get("category_url") or "").strip()
        category_urls = _normalize_huangguo_category_urls(
            [legacy_url] if legacy_url else cfg.get("category_urls"),
            cfg.get("category_urls"),
        )
        # Configurations created before multi-source support should retain a
        # custom category while also receiving the two built-in categories.
        if legacy_url:
            for built_in in (
                HUANGGUO_DEFAULT_CATEGORY_URL,
                HUANGGUO_AI_HUANLIAN_CATEGORY_URL,
                HUANGGUO_AI_MOGAI_CATEGORY_URL,
                HUANGGUO_AI_MANJU_CATEGORY_URL,
            ):
                try:
                    built_in = normalize_category_url(built_in)
                except ValueError:
                    continue
                if built_in not in category_urls:
                    category_urls.append(built_in)
    cfg["category_urls"] = category_urls
    cfg["enabled"] = _parse_config_bool(cfg.get("enabled"), default=False)
    cfg["incremental_only"] = _parse_config_bool(cfg.get("incremental_only"), default=False)
    cfg["emby_compare_enabled"] = _parse_config_bool(cfg.get("emby_compare_enabled"), default=True)
    cfg["emby_library_ids"] = ",".join(_parse_emby_library_ids(cfg.get("emby_library_ids")))
    try:
        cfg["interval_minutes"] = max(1, min(7 * 24 * 60, int(cfg.get("interval_minutes") or 360)))
    except (TypeError, ValueError):
        cfg["interval_minutes"] = 360
    cfg["cron_expr"] = _normalize_cron_expr(str(cfg.get("cron_expr") or ""))
    # 0 means "no limit" (full crawl); positive values cap each round.
    try:
        cfg["max_pages"] = max(0, min(1000, int(cfg.get("max_pages") if cfg.get("max_pages") is not None else 1)))
    except (TypeError, ValueError):
        cfg["max_pages"] = 1
    try:
        cfg["max_series"] = max(0, min(5000, int(cfg.get("max_series") if cfg.get("max_series") is not None else 20)))
    except (TypeError, ValueError):
        cfg["max_series"] = 20
    try:
        cfg["max_episodes"] = max(0, min(10000, int(cfg.get("max_episodes") if cfg.get("max_episodes") is not None else 20)))
    except (TypeError, ValueError):
        cfg["max_episodes"] = 20
    # Incremental early stop threshold (0 disables early stop).
    try:
        cfg["incremental_stop_after"] = max(
            0, min(500, int(cfg.get("incremental_stop_after") if cfg.get("incremental_stop_after") is not None else 20))
        )
    except (TypeError, ValueError):
        cfg["incremental_stop_after"] = 20
    try:
        cfg["request_timeout_seconds"] = max(5, min(120, int(cfg.get("request_timeout_seconds") or 25)))
    except (TypeError, ValueError):
        cfg["request_timeout_seconds"] = 25
    try:
        cfg["retry_count"] = max(0, min(5, int(cfg.get("retry_count") or 2)))
    except (TypeError, ValueError):
        cfg["retry_count"] = 2
    # Parallelism knobs (WebUI-adjustable).
    try:
        cfg["detail_fetch_workers"] = max(1, min(16, int(cfg.get("detail_fetch_workers") or 8)))
    except (TypeError, ValueError):
        cfg["detail_fetch_workers"] = 8
    try:
        cfg["download_workers"] = max(1, min(4, int(cfg.get("download_workers") or 2)))
    except (TypeError, ValueError):
        cfg["download_workers"] = 2
    try:
        cfg["concurrent_fragments"] = max(1, min(16, int(cfg.get("concurrent_fragments") or 8)))
    except (TypeError, ValueError):
        cfg["concurrent_fragments"] = 8
    cfg["category_url"] = cfg["category_urls"][0] if cfg["category_urls"] else HUANGGUO_DEFAULT_CATEGORY_URL
    cfg["save_path"] = str(cfg.get("save_path") or _default_huangguo_short_drama_config()["save_path"]).strip()
    default_paths = _default_huangguo_short_drama_config().get("category_save_paths") or {}
    raw_paths = raw_dict.get("category_save_paths")
    if isinstance(raw_paths, dict):
        category_save_paths = {
            key: str(raw_paths.get(key) or cfg["save_path"]).strip()
            for key in HUANGGUO_CATEGORY_KEYS
        }
    elif raw_dict:
        # Existing unified configurations only had one save_path. Keep that
        # directory for every source until the user chooses separate paths.
        category_save_paths = {key: cfg["save_path"] for key in HUANGGUO_CATEGORY_KEYS}
    else:
        category_save_paths = {
            key: str(default_paths.get(key) or cfg["save_path"]).strip()
            for key in HUANGGUO_CATEGORY_KEYS
        }
    cfg["category_save_paths"] = category_save_paths
    cfg["quality_mode"] = str(cfg.get("quality_mode") or "balanced_hd").strip()
    if cfg["quality_mode"] not in ("super_fast_720p", "fast_compatible", "balanced_hd", "ultra_quality"):
        cfg["quality_mode"] = "balanced_hd"
    return _apply_huangguo_category_selection(cfg)


def _normalize_huangguo_ai_huanlian_config(raw) -> dict:
    defaults = _default_huangguo_ai_huanlian_config()
    raw_dict = raw if isinstance(raw, dict) else {}
    cfg = dict(defaults)
    cfg.update(raw_dict)
    try:
        cfg["category_url"] = normalize_category_url(str(cfg.get("category_url") or ""))
    except ValueError:
        cfg["category_url"] = HUANGGUO_AI_HUANLIAN_CATEGORY_URL
    cfg["category_urls"] = [cfg["category_url"]]
    category_save_paths = dict(defaults.get("category_save_paths") or {})
    raw_paths = raw_dict.get("category_save_paths")
    if isinstance(raw_paths, dict):
        for key in ("duanju", "huanlian", "mogai", "manju"):
            value = str(raw_paths.get(key) or "").strip()
            if value:
                category_save_paths[key] = value
    save_path = str(cfg.get("save_path") or "").strip()
    if save_path:
        category_save_paths["huanlian"] = save_path
    cfg["category_save_paths"] = category_save_paths
    return _normalize_huangguo_source_config(cfg, defaults)


def _normalize_huangguo_ai_mogai_config(raw) -> dict:
    defaults = _default_huangguo_ai_mogai_config()
    raw_dict = raw if isinstance(raw, dict) else {}
    cfg = dict(defaults)
    cfg.update(raw_dict)
    try:
        cfg["category_url"] = normalize_category_url(str(cfg.get("category_url") or ""))
    except ValueError:
        cfg["category_url"] = HUANGGUO_AI_MOGAI_CATEGORY_URL
    cfg["category_urls"] = [cfg["category_url"]]
    category_save_paths = dict(defaults.get("category_save_paths") or {})
    raw_paths = raw_dict.get("category_save_paths")
    if isinstance(raw_paths, dict):
        for key in ("duanju", "huanlian", "mogai", "manju"):
            value = str(raw_paths.get(key) or "").strip()
            if value:
                category_save_paths[key] = value
    save_path = str(cfg.get("save_path") or "").strip()
    if save_path:
        category_save_paths["mogai"] = save_path
    cfg["category_save_paths"] = category_save_paths
    return _normalize_huangguo_source_config(cfg, defaults)


def _normalize_huangguo_source_config(raw, defaults: dict) -> dict:
    """Normalize a Huangguo source while retaining source-specific defaults."""
    merged = dict(defaults or _default_huangguo_short_drama_config())
    if isinstance(raw, dict):
        merged.update(raw)
        if "category_urls" not in raw and str(raw.get("category_url") or "").strip():
            merged["category_urls"] = [raw.get("category_url")]
    return _normalize_huangguo_short_drama_config(merged)


def _normalize_huangguo_config_by_key(raw, config_key: str) -> dict:
    """Normalize one Huangguo task using the task-specific defaults."""
    if config_key == "huangguo_ai_huanlian":
        return _normalize_huangguo_ai_huanlian_config(raw)
    if config_key == "huangguo_ai_mogai":
        return _normalize_huangguo_ai_mogai_config(raw)
    return _normalize_huangguo_short_drama_config(raw)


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


def _normalize_drama_sources(raw_sources):
    if isinstance(raw_sources, str):
        candidates = [item.strip() for item in raw_sources.split(',')]
    elif isinstance(raw_sources, (list, tuple, set)):
        candidates = [str(item).strip() for item in raw_sources]
    else:
        candidates = []

    normalized = []
    seen = set()
    for item in candidates:
        if not item or item not in DRAMA_SOURCE_CHOICES:
            continue
        if item == 'all':
            return ['all']
        if item not in seen:
            normalized.append(item)
            seen.add(item)
    return normalized or ['calendar']


def _drama_sources_csv(raw_sources) -> str:
    return ','.join(_normalize_drama_sources(raw_sources))


def _parse_drama_form_int(form, field_name: str, current_value, default_value: int, min_value=None, max_value=None) -> int:
    raw_value = form.get(field_name) if field_name in form else current_value
    if raw_value is None or str(raw_value).strip() == "":
        raw_value = default_value
    try:
        value = int(str(raw_value).strip())
    except Exception:
        value = int(default_value)
    if min_value is not None:
        value = max(min_value, value)
    if max_value is not None:
        value = min(max_value, value)
    return value


def _drama_linkage_cfg_from_form(base: dict, form) -> dict:
    drama = dict(base or {})

    finish_mode = str(
        form.get("drama_finish_detect_mode")
        if "drama_finish_detect_mode" in form
        else drama.get("finish_detect_mode", "hybrid")
    ).strip().lower()
    if finish_mode not in ("keyword", "tmdb", "hybrid"):
        finish_mode = "hybrid"
    drama["finish_detect_mode"] = finish_mode

    if "drama_tmdb_api_key" in form:
        drama["tmdb_api_key"] = (form.get("drama_tmdb_api_key") or "").strip()
    if "drama_tmdb_language" in form:
        drama["tmdb_language"] = (form.get("drama_tmdb_language") or "").strip() or "zh-CN"
    if "drama_tmdb_region" in form:
        drama["tmdb_region"] = (form.get("drama_tmdb_region") or "").strip() or "CN"

    drama["tmdb_year_tolerance"] = _parse_drama_form_int(
        form,
        "drama_tmdb_year_tolerance",
        drama.get("tmdb_year_tolerance", 2),
        2,
        min_value=0,
    )
    drama["tmdb_min_score"] = _parse_drama_form_int(
        form,
        "drama_tmdb_min_score",
        drama.get("tmdb_min_score", 70),
        70,
        min_value=1,
    )
    drama["remove_finished_after_days"] = _parse_drama_form_int(
        form,
        "drama_remove_finished_after_days",
        drama.get("remove_finished_after_days", -1),
        -1,
    )
    drama["stale_finished_days"] = _parse_drama_form_int(
        form,
        "drama_stale_finished_days",
        drama.get("stale_finished_days", 14),
        14,
        min_value=0,
    )

    moviepilot_sync = dict(drama.get("moviepilot_sync") or {})
    default_moviepilot_sync = _default_moviepilot_sync_config()
    moviepilot_fields_present = any(
        field_name in form
        for field_name in (
            "drama_moviepilot_sync_enabled",
            "drama_moviepilot_base_url",
            "drama_moviepilot_api_token",
            "drama_moviepilot_timeout_seconds",
        )
    )
    if moviepilot_fields_present:
        moviepilot_sync["enabled"] = form.get("drama_moviepilot_sync_enabled") == "on"
        if "drama_moviepilot_base_url" in form:
            moviepilot_sync["base_url"] = (form.get("drama_moviepilot_base_url") or "").strip()
        if "drama_moviepilot_api_token" in form:
            moviepilot_sync["api_token"] = (form.get("drama_moviepilot_api_token") or "").strip()
        moviepilot_sync["timeout_seconds"] = _parse_drama_form_int(
            form,
            "drama_moviepilot_timeout_seconds",
            moviepilot_sync.get("timeout_seconds", default_moviepilot_sync["timeout_seconds"]),
            default_moviepilot_sync["timeout_seconds"],
            min_value=3,
            max_value=120,
        )
    drama["moviepilot_sync"] = moviepilot_sync
    return drama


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


def _load_drama_calendar_state() -> dict:
    if not DRAMA_CALENDAR_STATE_FILE or not os.path.exists(DRAMA_CALENDAR_STATE_FILE):
        return {'records': []}
    try:
        with open(DRAMA_CALENDAR_STATE_FILE, 'r', encoding='utf-8') as f:
            data = json.load(f)
        if isinstance(data, dict) and isinstance(data.get('records'), list):
            return data
    except Exception:
        pass
    return {'records': []}


def _save_drama_calendar_state(state: dict) -> None:
    try:
        os.makedirs(os.path.dirname(DRAMA_CALENDAR_STATE_FILE) or '.', exist_ok=True)
        with open(DRAMA_CALENDAR_STATE_FILE, 'w', encoding='utf-8') as f:
            json.dump(state, f, ensure_ascii=False, indent=2)
    except Exception:
        pass


def _merge_regex_values(existing_value: str, add_value: str, remove_values: list) -> str:
    return _drama_env_utils.merge_regex_values(existing_value, add_value, remove_values)


def _label_for_source_tag(source_tag: str) -> str:
    custom_prefix = "custom:"
    if isinstance(source_tag, str) and source_tag.startswith(custom_prefix):
        name = source_tag[len(custom_prefix):].strip()
        return f'自定义：{name}' if name else '自定义分类'
    base_labels = {
        'calendar': '自定义源',
        'maoyan': '猫眼',
        'maoyan_web_heat': '猫眼网播·剧集',
        'maoyan_web_movie': '猫眼网播·网络电影',
        'douban': '豆瓣美剧',
        'douban_asia': '豆瓣日韩',
        'douban_domestic': '豆瓣国产剧',
        'douban_variety': '豆瓣综艺',
        'douban_animation': '豆瓣动漫',
        'mp_ranking': 'MP推荐榜',
        'mp_ranking_movie': 'MP推荐榜·电影',
        'mp_ranking_tv': 'MP推荐榜·剧集',
        'mp_ranking_animation': 'MP推荐榜·动漫',
        'mp_ranking_variety': 'MP推荐榜·综艺',
        'all': '全部来源',
        TV_FILTERS_HISTORY_SOURCE_TAG: '历史订阅源',
        'manual': '手动/未归档',
        'key': '全部自动值',
    }
    tag = (source_tag or '').strip()
    if not tag:
        return '未知来源'
    if tag in base_labels:
        return base_labels[tag]
    if ',' in tag:
        parts = [p.strip() for p in tag.split(',') if p.strip()]
        labels = [base_labels.get(p, p) for p in parts]
        return '合并：' + ' + '.join(labels)
    return f'来源：{tag}'


def _short_source_label(source_tag: str) -> str:
    """海报墙卡片用的来源短标签：一张卡可能带双来源，长标签（MP推荐榜·电影）
    并排两个太挤，主人要求只区分「MP源 / 自源」。"""
    tag = (source_tag or '').strip()
    if tag.startswith('mp_ranking'):
        return 'MP源'
    if tag == 'calendar':
        return '自源'
    if tag == 'manual':
        return '手动'
    return _label_for_source_tag(tag)


def _is_custom_source_tag(tag: str) -> bool:
    return isinstance(tag, str) and tag.startswith('custom:')


def _normalize_custom_source_tag(name: str) -> str:
    cleaned = (name or '').strip()
    if not cleaned:
        return ''
    return f'custom:{cleaned}'


def _default_tv_channel_filters():
    return {
        "global": {"whitelist": [], "blacklist": []},
        "drama": {"whitelist": []},
        "channels": {},
    }


def _collect_state_source_norms(state: dict) -> dict:
    source_titles = state.get('source_titles') if isinstance(state, dict) else None
    if not isinstance(source_titles, dict):
        source_titles = {}
    norms_by_source = {}
    tv_abs = os.path.abspath(TV_CHANNEL_FILTERS_FILE)
    for env_path, env_entry in source_titles.items():
        if not isinstance(env_entry, dict):
            continue
        for key, key_entry in env_entry.items():
            if not isinstance(key_entry, dict):
                continue
            if str(key) == TV_FILTERS_STATE_KEY and os.path.abspath(str(env_path)) == tv_abs:
                continue
            for source_tag, titles in key_entry.items():
                if not isinstance(titles, list):
                    continue
                tag = str(source_tag or '').strip() or 'manual'
                norm_set = norms_by_source.setdefault(tag, set())
                for t in titles:
                    norm = _normalize_title_for_match(t)
                    if norm:
                        norm_set.add(norm)
    records = state.get('records') if isinstance(state, dict) else None
    if isinstance(records, list):
        for rec in records:
            if not isinstance(rec, dict):
                continue
            source_tag = str(rec.get('source') or '').strip() or 'manual'
            value = str(rec.get('value') or '')
            titles = _extract_titles_from_regex_value(value)
            if not titles:
                continue
            norm_set = norms_by_source.setdefault(source_tag, set())
            for t in titles:
                norm = _normalize_title_for_match(t)
                if norm:
                    norm_set.add(norm)
    return norms_by_source


def _load_tv_filters_source_map_from_state(state: dict) -> dict:
    if not isinstance(state, dict):
        return {}
    source_titles_state = state.get('source_titles')
    if not isinstance(source_titles_state, dict):
        return {}
    tv_abs = os.path.abspath(TV_CHANNEL_FILTERS_FILE)
    env_entry = source_titles_state.get(tv_abs)
    if not isinstance(env_entry, dict):
        return {}
    key_entry = env_entry.get(TV_FILTERS_STATE_KEY)
    if not isinstance(key_entry, dict):
        return {}
    return key_entry


def _apply_tv_filters_source_norms(
    state: dict,
    titles: list,
    raw_entries: list,
    source_norms: dict,
    unmatched_tag: str = 'manual',
    allow_unmatched: bool = False,
) -> dict:
    if not titles or not source_norms:
        return {}
    base_order = [
        'calendar',
        'maoyan',
        'maoyan_web_heat',
        'maoyan_web_movie',
        'douban',
        'douban_asia',
        'douban_domestic',
        'douban_variety',
        'douban_animation',
        'mp_ranking',
        'mp_ranking_movie',
        'mp_ranking_tv',
        'mp_ranking_animation',
        'mp_ranking_variety',
        'all',
    ]
    custom_tags = []
    for tag in source_norms.keys():
        if _is_custom_source_tag(tag):
            custom_tags.append(tag)
    custom_tags = sorted(custom_tags, key=lambda x: x or '')
    history_tags = [TV_FILTERS_HISTORY_SOURCE_TAG] if TV_FILTERS_HISTORY_SOURCE_TAG in source_norms else []
    order = base_order + custom_tags + history_tags
    per_source_titles = {}
    matched = False
    for title in titles:
        norm = _normalize_title_for_match(title)
        if not norm:
            continue
        assigned = None
        for tag in order:
            if norm in source_norms.get(tag, set()):
                assigned = tag
                matched = True
                break
        if not assigned:
            assigned = unmatched_tag or 'manual'
        per_source_titles.setdefault(assigned, []).append(title)

    if raw_entries:
        per_source_titles.setdefault('manual', [])

    if not matched and not allow_unmatched:
        return {}

    source_titles_state = state.get('source_titles') if isinstance(state, dict) else None
    if not isinstance(source_titles_state, dict):
        source_titles_state = {}
    tv_abs = os.path.abspath(TV_CHANNEL_FILTERS_FILE)
    env_entry = source_titles_state.get(tv_abs)
    if not isinstance(env_entry, dict):
        env_entry = {}
    env_entry[TV_FILTERS_STATE_KEY] = dict(per_source_titles)
    source_titles_state[tv_abs] = env_entry
    state['source_titles'] = source_titles_state
    _save_drama_calendar_state(state)
    return per_source_titles


def _backfill_tv_filters_source_titles_from_map(state: dict, titles: list, raw_entries: list, source_title_map: dict) -> dict:
    if not titles:
        return {}
    norms_by_source = {}
    for tag, values in (source_title_map or {}).items():
        if not isinstance(values, list):
            continue
        tag_name = str(tag or '').strip() or 'manual'
        norm_set = norms_by_source.setdefault(tag_name, set())
        for t in values:
            norm = _normalize_title_for_match(t)
            if norm:
                norm_set.add(norm)
    # Keep historical assignments for titles that have fallen out of the latest
    # source lists but are still retained in the whitelist.
    existing_map = _load_tv_filters_source_map_from_state(state)
    for tag, values in (existing_map or {}).items():
        tag_name = str(tag or '').strip() or TV_FILTERS_HISTORY_SOURCE_TAG
        if tag_name in {'manual', 'unknown', 'key'}:
            continue
        if not isinstance(values, list):
            continue
        norm_set = norms_by_source.setdefault(tag_name, set())
        for t in values:
            norm = _normalize_title_for_match(t)
            if norm:
                norm_set.add(norm)
    return _apply_tv_filters_source_norms(
        state,
        titles,
        raw_entries,
        norms_by_source,
        unmatched_tag=TV_FILTERS_HISTORY_SOURCE_TAG,
        allow_unmatched=True,
    )


def _build_tv_filters_edit_view() -> tuple:
    """名单编辑视图：从追剧总名单 drama_library.json 按来源分组。"""
    errors = []
    data = drama_library.load_library(DRAMA_LIBRARY_FILE)
    items = [it for it in (data.get('items') or []) if isinstance(it, dict)]

    # 来源 -> 条目标题（含状态标注）
    source_items_map: dict = {}
    for item in items:
        title = str(item.get('title') or '').strip()
        if not title:
            continue
        sources = [str(s or '').strip() for s in (item.get('sources') or []) if str(s or '').strip()]
        if not sources:
            sources = ['manual']
        for tag in sources:
            source_items_map.setdefault(tag, []).append(item)

    sources_map = {}
    group_index = 0

    def _ensure_source(tag: str) -> dict:
        if tag not in sources_map:
            sources_map[tag] = {
                'tag': tag,
                'label': _label_for_source_tag(tag),
                'env_groups': [],
            }
        return sources_map[tag]

    for tag, group_items in source_items_map.items():
        group_index += 1
        source_entry = _ensure_source(tag)
        titles = [str(it.get('title') or '').strip() for it in group_items]
        group = {
            'id': f'tv{group_index}',
            'tag': tag,
            'env_path': DRAMA_LIBRARY_FILE,
            'env_display': os.path.basename(DRAMA_LIBRARY_FILE),
            'titles': titles,
            'items': [
                {
                    'title': str(it.get('title') or '').strip(),
                    'tmdbid': it.get('tmdbid'),
                    'category': it.get('category') or '',
                    'media_type': it.get('media_type') or '',
                    'year': it.get('year') or '',
                    'status': it.get('status') or '',
                    'sources': it.get('sources') or [],
                }
                for it in group_items
            ],
        }
        group['allow_add'] = (tag == 'manual' or _is_custom_source_tag(tag))
        source_entry['env_groups'].append(group)

    order = [
        'calendar',
        'maoyan',
        'maoyan_web_heat',
        'maoyan_web_movie',
        'douban',
        'douban_asia',
        'douban_domestic',
        'douban_variety',
        'douban_animation',
        'mp_ranking',
        'mp_ranking_movie',
        'mp_ranking_tv',
        'mp_ranking_animation',
        'mp_ranking_variety',
        'all',
        TV_FILTERS_HISTORY_SOURCE_TAG,
        'manual',
        'key',
        'unknown',
    ]

    def _source_sort(item: dict) -> tuple:
        tag = item.get('tag')
        return (order.index(tag) if tag in order else len(order), item.get('label') or '')

    sources = sorted(sources_map.values(), key=_source_sort)
    return sources, errors


def _build_drama_library_merged_view() -> dict:
    """合并大名单视图：drama_library.json 全部条目按标题去重后平铺，附来源/类型标签供前端筛选。"""
    data = drama_library.load_library(DRAMA_LIBRARY_FILE)
    items = []
    source_tags = []
    seen_tags = set()
    for it in (data.get('items') or []):
        if not isinstance(it, dict):
            continue
        title = str(it.get('title') or '').strip()
        if not title:
            continue
        sources = [str(s or '').strip() for s in (it.get('sources') or []) if str(s or '').strip()]
        if not sources:
            sources = ['manual']
        for tag in sources:
            if tag not in seen_tags:
                seen_tags.add(tag)
                source_tags.append(tag)
        items.append({
            'title': title,
            'tmdbid': it.get('tmdbid'),
            'category': it.get('category') or '',
            'media_type': it.get('media_type') or '',
            'year': it.get('year') or '',
            'status': it.get('status') or '',
            'aliases': [str(a or '').strip() for a in (it.get('aliases') or []) if str(a or '').strip()],
            'finished_at': it.get('finished_at') or '',
            'sources': sources,
            'source_labels': [_label_for_source_tag(t) for t in sources],
            # 富字段透传：海报墙按 region 筛选、清单条目自带海报/在播状态直接展示
            'region': it.get('region') or '',
            'poster': it.get('poster') or '',
            'air_status': it.get('air_status') or '',
            'first_air_date': it.get('first_air_date') or '',
            'last_air_date': it.get('last_air_date') or '',
        })
    items.sort(key=lambda x: x['title'].lower())
    tag_order = [
        'calendar', 'maoyan', 'maoyan_web_heat', 'maoyan_web_movie', 'douban', 'douban_asia',
        'douban_domestic', 'douban_variety', 'douban_animation',
        'mp_ranking', 'mp_ranking_tv', 'mp_ranking_movie', 'mp_ranking_animation', 'mp_ranking_variety', 'all',
        TV_FILTERS_HISTORY_SOURCE_TAG, 'manual', 'key', 'unknown',
    ]
    source_tags.sort(key=lambda t: (tag_order.index(t) if t in tag_order else len(tag_order), t))
    return {
        'items': items,
        'source_tags': [{'tag': t, 'label': _label_for_source_tag(t)} for t in source_tags],
    }


def _collect_removed_titles(before_titles: list, after_titles: list) -> list:
    return _drama_env_utils.collect_removed_titles(before_titles, after_titles)


def _collect_added_titles(before_titles: list, after_titles: list) -> list:
    return _drama_env_utils.collect_added_titles(before_titles, after_titles)


def _normalize_moviepilot_base_url(base_url: str) -> str:
    return _drama_env_utils.normalize_moviepilot_base_url(base_url)


def _resolve_moviepilot_sync_runtime(drama_cfg: dict) -> dict:
    moviepilot_cfg = drama_cfg.get('moviepilot_sync') if isinstance(drama_cfg, dict) else {}
    if not isinstance(moviepilot_cfg, dict):
        moviepilot_cfg = {}
    enabled = bool(moviepilot_cfg.get('enabled', False))
    base_url = _normalize_moviepilot_base_url(
        moviepilot_cfg.get('base_url') or os.environ.get('MOVIEPILOT_BASE_URL') or ''
    )
    api_token = (moviepilot_cfg.get('api_token') or os.environ.get('MOVIEPILOT_API_TOKEN') or '').strip()
    try:
        timeout = max(3, min(120, int(moviepilot_cfg.get('timeout_seconds', 15) or 15)))
    except Exception:
        timeout = 15
    return {
        "enabled": enabled,
        "base_url": base_url,
        "api_token": api_token,
        "timeout": timeout,
    }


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


def _moviepilot_torrent_episode_coverage(torrent: dict, season: int) -> tuple[set, bool]:
    """Return explicitly covered episodes and whether this looks like a season pack."""
    text = " ".join([
        str((torrent or {}).get("title") or ""),
        str((torrent or {}).get("description") or ""),
    ]).upper()
    target_season = max(1, int(season or 1))
    # 季标识支持 S04 / Season 4 / S01-04（范围）等形式；范围展开后，
    # 「Heroes S01-04 Complete」这类全季大包才能正确命中其中的目标季。
    season_numbers = set()
    for season_match in re.finditer(
            r"(?<![A-Z0-9])S(?:EASON)?[ ._-]*([0-9]{1,2})(?:[ ._-]*(?:-|~|TO)[ ._-]*(?:S(?:EASON)?[ ._-]*)?([0-9]{1,2}))?(?![0-9])",
            text):
        range_start = int(season_match.group(1))
        range_finish = int(season_match.group(2) or range_start)
        if range_start > range_finish:
            range_start, range_finish = range_finish, range_start
        if range_finish - range_start <= 25:
            season_numbers.update(range(range_start, range_finish + 1))
        else:
            season_numbers.add(range_start)
    season_matches = sorted(season_numbers)
    if season_matches and target_season not in season_matches:
        return set(), False

    episodes = set()
    # S01E02-E05 / S01E02~05 / S01E02E03 are common tracker naming forms.
    season_blocks = list(re.finditer(r"S(?:EASON)?[ ._-]*([0-9]{1,2})", text))
    for index, match in enumerate(season_blocks):
        if int(match.group(1)) != target_season:
            continue
        end = season_blocks[index + 1].start() if index + 1 < len(season_blocks) else len(text)
        block = text[match.end():end]
        for range_match in re.finditer(r"(?<![A-Z])E(?:P)?[ ._-]*([0-9]{1,3})(?:[ ._-]*(?:-|~|TO)[ ._-]*(?:E(?:P)?[ ._-]*)?([0-9]{1,3}))?", block):
            start = int(range_match.group(1))
            finish = int(range_match.group(2) or start)
            if 0 < start <= finish <= 999 and finish - start <= 200:
                episodes.update(range(start, finish + 1))

    # A resource that names the target season but no episode is a season pack in
    # MoviePilot search results (for example Show.S01.1080p.WEB-DL).
    season_pack = bool(target_season in season_matches and not episodes)
    return episodes, season_pack


def _moviepilot_normalize_media_title(value: str) -> str:
    """Normalize a media title for identity comparison.

    Punctuation, spacing, a leading article and trailing year/season markers are
    removed, so "Heroes (2006)" and "heroes" compare equal while
    "The Heroes Of The Water Margin" stays distinct from "Heroes".
    """
    text = str(value or "").strip().lower()
    text = re.sub(r"[\[\]【】()（）<>《》{}'\"“”‘’:：,，.。、/\\|_\-–—+&*!?！？;；~]", " ", text)
    text = re.sub(r"第\s*\d{1,2}\s*[季部]", " ", text)
    text = re.sub(r"\bseason\s*\d{1,2}\b", " ", text)
    text = re.sub(r"\bs\d{1,2}\b", " ", text)
    text = re.sub(r"\b(?:19|20)\d{2}\b", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    if text.startswith("the "):
        text = text[4:].strip()
    return text.replace(" ", "")


def _moviepilot_acceptable_titles(title: str, original_title: str = "") -> list:
    titles = []
    for value in (str(title or "").strip(), str(original_title or "").strip()):
        normalized = _moviepilot_normalize_media_title(value)
        if normalized and normalized not in titles:
            titles.append(normalized)
    return titles


def _moviepilot_tmdb_enriched_titles(drama_cfg: dict, tmdb_id: str, accepted_titles=None) -> list:
    """Enrich accepted identity titles with TMDB zh/en names and the original name.

    Emby 刮削经常只填中文名（OriginalTitle 也写成中文），而 MoviePilot 识别出的
    往往是 TMDB 英文名——例如「重生之门」被识别为「Be Reborn(2022)」，纯按
    中文名校验会把正主误判成错配。条目不携带 TMDB ID 或未配置 TMDB Key 时
    保持原样，不产生额外请求。
    """
    titles = list(accepted_titles or [])
    tmdb_id = str(tmdb_id or "").strip()
    tmdb_api_key = str((drama_cfg or {}).get("tmdb_api_key")
                       or os.environ.get("TMDB_API_KEY") or "").strip()
    if not tmdb_id or not tmdb_api_key:
        return titles
    for language in ("zh-CN", "en-US"):
        detail = _tmdb_fetch_tv_detail(tmdb_api_key, tmdb_id, language=language)
        if not isinstance(detail, dict):
            continue
        for value in (detail.get("name"), detail.get("original_name")):
            normalized = _moviepilot_normalize_media_title(value)
            if normalized and normalized not in titles:
                titles.append(normalized)
    return titles


def _moviepilot_tmdb_accepted_years(drama_cfg: dict, tmdb_id: str) -> set:
    """剧集资源的可接受年份区间（剧首播年 ~ 剧终年+1，含跨年宽容）。

    单季资源在 MP 里的识别年份通常是「该季播出年」（Heroes S04 → 2009），
    而 Emby 条目的 ProductionYear 是「剧首播年」（2006）。纯按剧年单值比对
    会把正主单季资源误杀。有 TMDB ID 时用 first_air_date~last_air_date(+1)
    放宽为区间校验；无 TMDB 数据时返回空集合，调用方维持原有单年比对。
    """
    years = set()
    tmdb_id = str(tmdb_id or "").strip()
    api_key = str((drama_cfg or {}).get("tmdb_api_key")
                  or os.environ.get("TMDB_API_KEY") or "").strip()
    if not tmdb_id or not api_key:
        return years
    detail = _tmdb_fetch_tv_detail(api_key, tmdb_id, language="en-US")
    if not isinstance(detail, dict):
        return years

    def _year_of(value) -> int:
        match = re.match(r"(\d{4})", str(value or ""))
        return int(match.group(1)) if match else 0

    first_year = _year_of(detail.get("first_air_date"))
    last_year = _year_of(detail.get("last_air_date")) or first_year
    if first_year:
        for value in range(first_year, max(first_year, last_year) + 2):
            years.add(str(value))
    return years


def _moviepilot_tmdb_season_episode_count(drama_cfg: dict, tmdb_id: str, season_num: int) -> int:
    """TMDB 季的总集数（用于整季包拆包后的下载体积预估）；查不到返回 0。"""
    tmdb_id = str(tmdb_id or "").strip()
    api_key = str((drama_cfg or {}).get("tmdb_api_key")
                  or os.environ.get("TMDB_API_KEY") or "").strip()
    if not tmdb_id or not api_key:
        return 0
    detail = _tmdb_fetch_tv_detail(api_key, tmdb_id, language="en-US")
    if not isinstance(detail, dict):
        return 0
    for season in detail.get("seasons") or []:
        if not isinstance(season, dict):
            continue
        try:
            if int(season.get("season_number") or -1) == int(season_num):
                return max(0, int(season.get("episode_count") or 0))
        except (TypeError, ValueError):
            continue
    return 0


def _moviepilot_pack_file_selection_enabled(gap_cfg: dict) -> bool:
    """拆包开关：moviepilot_pack_file_selection=false 关闭，默认开启。"""
    flag = (gap_cfg or {}).get("moviepilot_pack_file_selection")
    return not (flag is not None and str(flag).strip().lower() in ("0", "false", "no", "off", "关", "否"))


def _moviepilot_identity_label(torrent: dict, meta_info: dict) -> str:
    name = str((meta_info or {}).get("cn_name") or (meta_info or {}).get("name")
               or (torrent or {}).get("title") or "").strip()[:40]
    media_year = str((meta_info or {}).get("year") or "").strip()
    return f"{name}({media_year})" if media_year else name


def _moviepilot_filter_identity(rows, *, expected_tmdb_id: str = "",
                                accepted_titles=None, expected_year: str = "",
                                accepted_years=None):
    """Split MoviePilot search contexts into identity-verified torrents and rejected ones.

    MoviePilot's title search is a media-title recognition endpoint, not a full
    text match: searching 「英雄」 also returns 蜘蛛侠 and 水浒英雄谱 releases.
    Downloading whatever happens to cover the wanted episodes therefore pulls in
    unrelated shows, so every candidate must prove its identity first.
    """
    accepted = list(accepted_titles or [])
    expected_tmdb_id = str(expected_tmdb_id or "").strip()
    expected_year = str(expected_year or "").strip()
    contexts = []
    verifiable = False
    for item in rows or []:
        if not isinstance(item, dict):
            continue
        torrent = item if item.get("title") else item.get("torrent_info")
        if not isinstance(torrent, dict) or not torrent.get("title"):
            continue
        normalized_torrent = dict(torrent)
        meta_info = item.get("meta_info") if isinstance(item.get("meta_info"), dict) else {}
        # 注意不要覆盖同名参数 tmdb_id（那是 Emby 条目的期望身份）。
        meta_tmdb_id = meta_info.get("tmdbid")
        if meta_tmdb_id and not normalized_torrent.get("tmdbid"):
            normalized_torrent["tmdbid"] = meta_tmdb_id
        media_source = str(normalized_torrent.get("media_source") or "").strip().lower()
        torrent_tmdb = str(normalized_torrent.get("tmdbid") or "").strip()
        if not torrent_tmdb and media_source in ("themoviedb", "tmdb"):
            torrent_tmdb = str(normalized_torrent.get("media_id") or "").strip()
        if torrent_tmdb or any(str(meta_info.get(key) or "").strip()
                               for key in ("name", "cn_name", "en_name")):
            verifiable = True
        contexts.append((normalized_torrent, meta_info, torrent_tmdb))
    if not verifiable:
        # 该 MP 版本不返回任何识别信息（旧版返回纯 TorrentInfo 数组）：无从校验，
        # 保持原有的按剧集覆盖度挑选行为。
        return [context[0] for context in contexts], []
    verified, rejected = [], []
    for normalized_torrent, meta_info, torrent_tmdb in contexts:
        # 1) 权威身份：TMDB ID（多数 MP 版本的搜索结果并不提供，仅在有值时采用）。
        if torrent_tmdb and expected_tmdb_id:
            if torrent_tmdb == expected_tmdb_id:
                verified.append(normalized_torrent)
            else:
                rejected.append(_moviepilot_identity_label(normalized_torrent, meta_info))
            continue
        # 2) 退化为 MP 自己识别出的媒体名 + 年份比对（MP 未提供 TMDB 时的唯一可靠信号）。
        if not accepted:
            verified.append(normalized_torrent)
            continue
        matched = False
        for value in (meta_info.get("cn_name"), meta_info.get("name"),
                      meta_info.get("en_name"), normalized_torrent.get("cn_name")):
            normalized = _moviepilot_normalize_media_title(value)
            if normalized and normalized in accepted:
                matched = True
                break
        if matched:
            meta_year = str(meta_info.get("year") or "").strip()
            if meta_year:
                # 有 TMDB 年份区间（剧首播~剧终+1）时按区间校验：单季资源的识别年
                # 是该季播出年，与剧首播年往往不同；否则维持单年精确比对。
                if accepted_years:
                    if meta_year not in accepted_years:
                        matched = False
                elif expected_year and meta_year != expected_year:
                    matched = False
        if matched:
            verified.append(normalized_torrent)
        else:
            rejected.append(_moviepilot_identity_label(normalized_torrent, meta_info))
    return verified, rejected


MOVIEPILOT_DOWNLOADER_DEFAULT = "__default__"


def _moviepilot_search_and_download_missing_episodes(
    drama_cfg: dict,
    *,
    title: str,
    year: str,
    season: int,
    missing_episode_numbers=None,
    tmdb_id: str = "",
    original_title: str = "",
    downloader: str = "",
    exclude_torrents=None,
) -> dict:
    from app.services.emby_gap_fill_service import moviepilot_search_and_download_missing_episodes
    return moviepilot_search_and_download_missing_episodes(
        sys.modules[__name__],
        drama_cfg,
        title=title,
        year=year,
        season=season,
        missing_episode_numbers=missing_episode_numbers,
        tmdb_id=tmdb_id,
        original_title=original_title,
        downloader=downloader,
        exclude_torrents=exclude_torrents,
    )


# 拆包下载：整季包提交到下载器后，把非缺集文件优先级置 0（不下载），
# 只实际拉取缺的集数。只支持 qBittorrent（WebAPI filePrio）。
MOVIEPILOT_PACK_VIDEO_EXTS = {
    ".mkv", ".mp4", ".avi", ".ts", ".m2ts", ".wmv", ".mpg", ".mpeg", ".vob", ".flv",
}
_MOVIEPILOT_PACK_EPISODE_RE = re.compile(r"[Ss](\d{1,2})\s*[Ee](\d{1,3})")


def _moviepilot_pack_normalize_name(text) -> str:
    """种子名归一化：MP 把任务加进 qb 时会改名（实测加「[英雄  第四季].」媒体名
    前缀），精确相等永远匹配不上；去掉一切非英数字符后做包含判断。"""
    return re.sub(r"[^0-9a-z]+", "", str(text or "").lower())


def _moviepilot_pack_names_match(qb_name: str, torrent_title: str) -> bool:
    left = _moviepilot_pack_normalize_name(qb_name)
    right = _moviepilot_pack_normalize_name(torrent_title)
    if not left or not right:
        return False
    return right in left or left in right


def _moviepilot_pack_file_episode(file_name: str):
    """从包内文件路径解析 (季, 集)；解析不出返回 None（保留该文件，不动它）。"""
    match = _MOVIEPILOT_PACK_EPISODE_RE.search(os.path.basename(str(file_name or "")))
    if not match:
        return None
    try:
        return int(match.group(1)), int(match.group(2))
    except (TypeError, ValueError):
        return None


def _moviepilot_qb_downloader_config(base_url: str, token: str, downloader_name: str, timeout: int = 15):
    """从 MP 下载器设置里挑出实际接收任务的 qBittorrent 连接信息。

    downloader_name 为空 / __default__ 时取 MP 默认下载器。返回 (cfg, error)。
    """
    try:
        resp = requests.get(
            f"{base_url}/api/v1/system/setting/Downloaders",
            params={"token": token},
            timeout=timeout,
        )
        resp.raise_for_status()
        payload = resp.json()
    except Exception as exc:
        return None, f"读取 MP 下载器设置失败（{type(exc).__name__}）"
    downloaders = (((payload or {}).get("data") or {}).get("value")) or []
    if not isinstance(downloaders, list):
        return None, "MP 下载器设置格式异常"
    enabled = [d for d in downloaders if isinstance(d, dict) and d.get("enabled", True)]
    target = None
    name = str(downloader_name or "").strip()
    if name:
        for item in enabled:
            if str(item.get("name") or "").strip() == name:
                target = item
                break
        if target is None:
            return None, f"MP 下载器 {name} 不存在或未启用"
    if target is None:
        for item in enabled:
            if item.get("default"):
                target = item
                break
    if target is None and enabled:
        target = enabled[0]
    if target is None:
        return None, "MP 没有启用的下载器"
    target_name = str(target.get("name") or "").strip()
    if str(target.get("type") or "").strip().lower() != "qbittorrent":
        return None, f"下载器 {target_name or '?'} 不是 qBittorrent，不支持拆包"
    config = target.get("config") or {}
    host = str(config.get("host") or "").strip().rstrip("/")
    if not host:
        return None, f"下载器 {target_name or '?'} 缺少 qBittorrent 地址"
    return {
        "name": target_name,
        "host": host,
        "username": str(config.get("username") or ""),
        "password": str(config.get("password") or ""),
    }, None


def _moviepilot_pack_file_selection_worker(
    base_url: str,
    token: str,
    *,
    downloader_name: str,
    torrent_title: str,
    wanted,
    season_num: int,
    wait_minutes: int = 15,
) -> None:
    """后台线程：等 MP 把任务加进 qBittorrent 后，关掉非缺集文件。

    安全原则：只动「能明确解析出 SxxEyy 且不属于缺集」的视频文件；
    解析不了的、非视频的、缺集本身一律保持下载。
    """
    label = str(torrent_title or "")[:60]
    try:
        qb, err = _moviepilot_qb_downloader_config(base_url, token, downloader_name)
        if err:
            _append_emby_gap_fill_log([f"[{_format_scheduler_ts(time.time())}] [WARN] 拆包跳过 {label}：{err}"])
            return
        session = requests.Session()
        session.post(
            f"{qb['host']}/api/v2/auth/login",
            data={"username": qb["username"], "password": qb["password"]},
            timeout=15,
        )
        # qb 4.x 登录成功返回 200 "Ok."，qb 5.x 实测返回 204 且无正文；
        # 不判断登录响应本身，直接用一次受保护请求验证会话是否已认证。
        probe = session.get(f"{qb['host']}/api/v2/app/version", timeout=15)
        if probe.status_code != 200:
            _append_emby_gap_fill_log([
                f"[{_format_scheduler_ts(time.time())}] [WARN] 拆包跳过 {label}：qBittorrent 登录失败（HTTP {probe.status_code}）"
            ])
            return
        wanted_set = {int(n) for n in (wanted or [])}
        deadline = time.time() + max(1, int(wait_minutes or 15)) * 60
        torrent_hash = ""
        # MP 提交到 qb 有延迟（站点取种、校验），轮询等任务出现。
        while time.time() < deadline:
            try:
                info = session.get(f"{qb['host']}/api/v2/torrents/info", timeout=15)
                if info.status_code == 200:
                    for item in info.json() or []:
                        if _moviepilot_pack_names_match(
                            str((item or {}).get("name") or ""), str(torrent_title or "")
                        ):
                            torrent_hash = str(item.get("hash") or "").strip()
                            break
                if torrent_hash:
                    break
            except Exception:
                pass
            time.sleep(20)
        if not torrent_hash:
            _append_emby_gap_fill_log([
                f"[{_format_scheduler_ts(time.time())}] [WARN] 拆包放弃 {label}：等待 {wait_minutes} 分钟内未在 qBittorrent 找到该任务"
            ])
            return
        files_resp = session.get(
            f"{qb['host']}/api/v2/torrents/files",
            params={"hash": torrent_hash},
            timeout=30,
        )
        files_resp.raise_for_status()
        deselect_ids = []
        kept_episodes = []
        for file_item in files_resp.json() or []:
            if not isinstance(file_item, dict):
                continue
            file_name = str(file_item.get("name") or "")
            ext = os.path.splitext(file_name)[1].lower()
            if ext not in MOVIEPILOT_PACK_VIDEO_EXTS:
                continue
            episode = _moviepilot_pack_file_episode(file_name)
            if episode is None:
                continue
            if episode[0] == int(season_num) and episode[1] in wanted_set:
                kept_episodes.append(episode[1])
                continue
            # qb 5.x 的 files 接口字段是 index，老版本是 id，都兼容
            file_id = file_item.get("id")
            if file_id is None:
                file_id = file_item.get("index")
            if file_id is None:
                continue
            deselect_ids.append(str(int(file_id)))
        if not deselect_ids:
            _append_emby_gap_fill_log([
                f"[{_format_scheduler_ts(time.time())}] [INFO] 拆包无需处理 {label}：包内文件均匹配缺集或无法解析"
            ])
            return
        # qb 的 filePrio 只认单个 id 字段（多值用 | 分隔）；
        # 重复 id 表单字段只会生效一个（实测 17 个只关了 1 个）。
        form = [("hash", torrent_hash), ("priority", "0"), ("id", "|".join(deselect_ids))]
        prio = session.post(f"{qb['host']}/api/v2/torrents/filePrio", data=form, timeout=30)
        if prio.status_code >= 400:
            _append_emby_gap_fill_log([
                f"[{_format_scheduler_ts(time.time())}] [WARN] 拆包失败 {label}：filePrio HTTP {prio.status_code}"
            ])
            return
        kept_label = "、".join(f"E{n:02d}" for n in sorted(set(kept_episodes))[:8]) or "缺集"
        _append_emby_gap_fill_log([
            f"[{_format_scheduler_ts(time.time())}] [INFO] 拆包完成 {label}：关闭 {len(deselect_ids)} 个非缺集文件，仅下载 {kept_label}"
        ])
    except Exception as exc:
        _append_emby_gap_fill_log([
            f"[{_format_scheduler_ts(time.time())}] [WARN] 拆包异常 {label}：{type(exc).__name__}"
        ])


def _moviepilot_maybe_start_pack_file_selection(
    gap_cfg: dict,
    base_url: str,
    token: str,
    *,
    downloader: str,
    selected,
    wanted,
    season_num: int,
) -> None:
    """对成功提交的整季包启动拆包线程；moviepilot_pack_file_selection=false 可关。"""
    if not _moviepilot_pack_file_selection_enabled(gap_cfg):
        return
    wanted_set = {int(n) for n in (wanted or [])}
    if not wanted_set:
        return
    downloader_name = str(downloader or "").strip()
    if downloader_name == MOVIEPILOT_DOWNLOADER_DEFAULT:
        downloader_name = ""
    wait_minutes = int((gap_cfg or {}).get("moviepilot_pack_selection_wait_minutes") or 15)
    for row in selected or []:
        try:
            season_pack = bool(row[2])
        except Exception:
            season_pack = False
        if not season_pack:
            continue
        torrent = row[0] if isinstance(row, (list, tuple)) and row else {}
        torrent_title = str((torrent or {}).get("title") or "").strip()
        if not torrent_title:
            continue
        thread = threading.Thread(
            target=_moviepilot_pack_file_selection_worker,
            args=(base_url, token),
            kwargs={
                "downloader_name": downloader_name,
                "torrent_title": torrent_title,
                "wanted": sorted(wanted_set),
                "season_num": int(season_num),
                "wait_minutes": wait_minutes,
            },
            daemon=True,
        )
        thread.start()


def _moviepilot_parse_speed_kbps(raw) -> float:
    """Parse MoviePilot's human speed strings ("1.15M", "0.0B", "500K") into KB/s."""
    text = str(raw or "").strip()
    if not text:
        return -1.0
    match = re.match(r"^([0-9]+(?:\.[0-9]+)?)\s*([BKMGT]?)I?B?(?:/S)?$", text, re.IGNORECASE)
    if not match:
        return -1.0
    value = float(match.group(1))
    unit = (match.group(2) or "B").upper()
    factor = {
        "B": 1.0 / 1024.0,
        "K": 1.0,
        "M": 1024.0,
        "G": 1024.0 * 1024.0,
        "T": 1024.0 * 1024.0 * 1024.0,
    }.get(unit, 1.0 / 1024.0)
    return value * factor


def _track_moviepilot_gap_download(
    series_id: str,
    season: int,
    *,
    title: str,
    year: str,
    missing_episode_numbers,
    tmdb_id: str,
    original_title: str,
    picked: list,
) -> None:
    """记录补缺提交的下载，供低速看门狗跟踪换种。"""
    if not picked:
        return
    first = picked[0] if isinstance(picked[0], dict) else {}
    torrent_title = str(first.get("title") or "").strip()
    if not torrent_title:
        return
    state = _load_emby_gap_fill_state_data()
    downloads = state.get("downloads")
    if not isinstance(downloads, dict):
        downloads = {}
    excluded = []
    existing = downloads.get(_build_emby_gap_key(series_id, season))
    if isinstance(existing, dict):
        excluded = [str(token) for token in (existing.get("excluded") or []) if str(token or "").strip()]
    downloads[_build_emby_gap_key(series_id, season)] = {
        "series_id": str(series_id or "").strip(),
        "title": str(title or "").strip(),
        "season": int(season or 0),
        "year": str(year or "").strip(),
        "missing_episode_numbers": _normalize_episode_numbers(missing_episode_numbers or []),
        "tmdb_id": str(tmdb_id or "").strip(),
        "original_title": str(original_title or "").strip(),
        "torrent_title": torrent_title,
        "enclosure": str(first.get("enclosure") or "").strip(),
        "excluded": excluded,
        "added_at": time.time(),
        "below_since": None,
        "swap_count": int((existing or {}).get("swap_count") or 0) if isinstance(existing, dict) else 0,
    }
    state["downloads"] = downloads
    _save_emby_gap_fill_state_data(state)


def _moviepilot_stall_watchdog(drama_cfg: dict) -> None:
    """低速死种看门狗：速度持续低于阈值则删种并按偏好重选下一个候选。

    只处理 _track_moviepilot_gap_download 记录下来的补缺下载；订阅等其它
    MP 下载不受影响。换种次数有限（moviepilot_max_swaps），耗尽力后放弃，
    等下一轮查漏重新发现。
    """
    gap_cfg = _normalize_emby_gap_fill_config((drama_cfg or {}).get("emby_gap_fill"))
    min_speed_kbps = int(gap_cfg.get("moviepilot_min_speed_kbps") or 0)
    if min_speed_kbps <= 0:
        return
    runtime = _resolve_moviepilot_sync_runtime(drama_cfg or {})
    if not runtime.get("enabled"):
        return
    base_url = str(runtime.get("base_url") or "").rstrip("/")
    token = str(runtime.get("api_token") or "").strip()
    timeout = int(runtime.get("timeout") or 15)
    if not base_url or not token:
        return
    state = _load_emby_gap_fill_state_data()
    downloads = state.get("downloads")
    if not isinstance(downloads, dict) or not downloads:
        return
    try:
        response = requests.get(
            f"{base_url}/api/v1/download/",
            params={"token": token},
            timeout=timeout,
        )
        response.raise_for_status()
        payload = response.json()
    except Exception:
        return
    active_items = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(active_items, list):
        return
    active_by_title = {}
    for item in active_items:
        if not isinstance(item, dict):
            continue
        item_title = str(item.get("title") or "").strip()
        if item_title:
            active_by_title[item_title] = item

    grace_seconds = int(gap_cfg.get("moviepilot_stall_grace_minutes") or 30) * 60
    max_swaps = int(gap_cfg.get("moviepilot_max_swaps") or 0)
    now_ts = time.time()
    now_str = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    changed = False
    for key, entry in list(downloads.items()):
        if not isinstance(entry, dict):
            downloads.pop(key, None)
            changed = True
            continue
        torrent_title = str(entry.get("torrent_title") or "").strip()
        title_label = str(entry.get("title") or "").strip()
        season_label = f"S{int(entry.get('season') or 0):02d}"
        if not torrent_title:
            downloads.pop(key, None)
            changed = True
            continue
        active = active_by_title.get(torrent_title)
        if active is None and torrent_title:
            # MP 把任务加进下载器时会改名（加「[剧名 第X季].」媒体名前缀），
            # 精确相等永远匹配不上 → 归一化后包含匹配（与拆包同一规则）。
            for active_title, active_item in active_by_title.items():
                if _moviepilot_pack_names_match(active_title, torrent_title):
                    active = active_item
                    break
        if active is None:
            # 任务已不在下载列表（完成或被手动处理）→ 停止跟踪；若仍缺集，
            # 下一轮查漏会重新发现并走正常补缺流程。
            downloads.pop(key, None)
            changed = True
            _append_emby_gap_fill_log([
                f"[{now_str}] [INFO] trigger=stall_watchdog not_found title={title_label} season={season_label} torrent={torrent_title[:60]} 任务不在下载列表，停止跟踪"
            ])
            continue
        try:
            progress = float(active.get("progress") or 0)
        except Exception:
            progress = 0.0
        if progress >= 100:
            downloads.pop(key, None)
            changed = True
            _append_emby_gap_fill_log([
                f"[{now_str}] [INFO] trigger=stall_watchdog completed title={title_label} season={season_label} torrent={torrent_title[:60]}"
            ])
            continue
        speed_kbps = _moviepilot_parse_speed_kbps(active.get("dlspeed"))
        if speed_kbps < 0 or speed_kbps >= min_speed_kbps:
            if entry.get("below_since"):
                entry["below_since"] = None
                changed = True
            continue
        below_since = entry.get("below_since")
        try:
            below_since = float(below_since or 0)
        except Exception:
            below_since = 0
        if below_since <= 0:
            entry["below_since"] = now_ts
            changed = True
            _append_emby_gap_fill_log([
                f"[{now_str}] [INFO] trigger=stall_watchdog slow_detected title={title_label} season={season_label} speed={active.get('dlspeed') or '-'} torrent={torrent_title[:60]}"
            ])
            continue
        if now_ts - below_since < grace_seconds:
            continue

        swap_count = int(entry.get("swap_count") or 0)
        if swap_count >= max_swaps:
            downloads.pop(key, None)
            changed = True
            _append_emby_gap_fill_log([
                f"[{now_str}] [WARN] trigger=stall_watchdog swap_exhausted title={title_label} season={season_label} swaps={swap_count} 已换种 {swap_count} 次仍低速，放弃并等待下轮查漏"
            ])
            continue

        # 删除死种（连已下载的残文件一起），再把旧资源加进排除清单重搜。
        hash_value = str(active.get("hash") or "").strip()
        if hash_value:
            try:
                requests.delete(
                    f"{base_url}/api/v1/download/{hash_value}",
                    params={"token": token, "delete_file": "true"},
                    timeout=timeout,
                )
            except Exception:
                pass
        excluded = [str(token) for token in (entry.get("excluded") or []) if str(token or "").strip()]
        for token_value in (torrent_title, str(entry.get("enclosure") or "").strip()):
            if token_value and token_value not in excluded:
                excluded.append(token_value)
        mp_result = _moviepilot_search_and_download_missing_episodes(
            drama_cfg,
            title=title_label,
            year=str(entry.get("year") or "").strip(),
            season=int(entry.get("season") or 0),
            missing_episode_numbers=entry.get("missing_episode_numbers") or [],
            tmdb_id=str(entry.get("tmdb_id") or "").strip(),
            original_title=str(entry.get("original_title") or "").strip(),
            downloader=gap_cfg.get("moviepilot_downloader") or "",
            exclude_torrents=excluded,
        )
        picked = mp_result.get("picked") if isinstance(mp_result, dict) else None
        if mp_result.get("ok") and picked:
            new_pick = picked[0]
            entry["torrent_title"] = str(new_pick.get("title") or "").strip()
            entry["enclosure"] = str(new_pick.get("enclosure") or "").strip()
            entry["excluded"] = excluded
            entry["added_at"] = now_ts
            entry["below_since"] = None
            entry["swap_count"] = swap_count + 1
            changed = True
            _append_emby_gap_fill_log([
                f"[{now_str}] [INFO] trigger=stall_watchdog swapped title={title_label} season={season_label} swap={swap_count + 1}/{max_swaps} old={torrent_title[:50]} new={str(new_pick.get('title') or '')[:50]}（做种 {int(new_pick.get('seeders') or 0)}）"
            ])
        else:
            downloads.pop(key, None)
            changed = True
            _append_emby_gap_fill_log([
                f"[{now_str}] [WARN] trigger=stall_watchdog swap_failed title={title_label} season={season_label} err={mp_result.get('message') or '未知错误'}"
            ])
    if changed:
        state["downloads"] = downloads
        _save_emby_gap_fill_state_data(state)


def _is_moviepilot_tv_type(raw_type: str) -> bool:
    return _drama_env_utils.is_moviepilot_tv_type(raw_type)


def _is_moviepilot_media_type(raw_type: str) -> bool:
    return _drama_env_utils.is_moviepilot_media_type(raw_type)


def _sync_added_titles_to_moviepilot(added_titles: list, drama_cfg: dict, trigger: str) -> None:
    if not added_titles:
        return

    runtime = _resolve_moviepilot_sync_runtime(drama_cfg or {})
    if not runtime.get("enabled"):
        return

    base_url = runtime.get("base_url") or ""
    api_token = runtime.get("api_token") or ""
    timeout = int(runtime.get("timeout") or 15)
    if not base_url or not api_token:
        return

    dedup_titles = []
    seen_norm = set()
    for title in added_titles:
        cleaned = str(title or "").strip()
        norm = _normalize_title_for_match(cleaned)
        if not cleaned or not norm or norm in seen_norm:
            continue
        seen_norm.add(norm)
        dedup_titles.append(cleaned)
    if not dedup_titles:
        return

    ts = time.strftime('%Y-%m-%d %H:%M:%S')
    try:
        from scripts import update_drama_calendar_env as drama_env

        emby_cfg = drama_cfg.get('emby_gap_fill') or {}
        result = drama_env._sync_moviepilot_subscriptions(
            dedup_titles,
            enabled=True,
            base_url=base_url,
            api_token=api_token,
            timeout=timeout,
            tmdb_api_key=(drama_cfg.get('tmdb_api_key') or os.environ.get('TMDB_API_KEY') or '').strip(),
            tmdb_language=(drama_cfg.get('tmdb_language') or 'zh-CN').strip() or 'zh-CN',
            tmdb_region=(drama_cfg.get('tmdb_region') or 'CN').strip() or 'CN',
            tmdb_timeout=8,
            tmdb_year_tolerance=max(0, int(drama_cfg.get('tmdb_year_tolerance', 2) or 2)),
            tmdb_min_score=max(1, int(drama_cfg.get('tmdb_min_score', 70) or 70)),
            all_seasons=True,
            emby_base_url=str(emby_cfg.get('base_url') or ''),
            emby_api_key=str(emby_cfg.get('api_key') or ''),
            emby_user_id=str(emby_cfg.get('user_id') or ''),
            emby_library_ids=str(emby_cfg.get('library_ids') or emby_cfg.get('gap_fill_library_ids') or ''),
            emby_path_prefixes=str(emby_cfg.get('path_prefixes') or ''),
            # 总名单里已确认 tmdbid 的条目按 ID 订，避免同名老剧/翻拍订错版本
            tmdbid_hints=drama_env._collect_library_tmdbid_hints(DRAMA_LIBRARY_FILE),
        )
    except Exception as e:
        _append_drama_calendar_log([
            f'[{ts}] [ERROR] [DRAMA][MP-ADD] trigger={trigger} 同步异常: {e}',
        ])
        return

    if result.get("skipped"):
        _append_drama_calendar_log([
            f'[{ts}] [INFO] [DRAMA][MP-ADD] trigger={trigger} skipped: {result.get("message")}',
        ])
        return

    log_lines = [
        f'[{ts}] [INFO] [DRAMA][MP-ADD] trigger={trigger} added_input={len(dedup_titles)} '
        f'attempted={int(result.get("attempted") or 0)} added={int(result.get("added") or 0)} '
        f'existing={int(result.get("existing") or 0)} library_complete={int(result.get("library_complete") or 0)} '
        f'deferred={int(result.get("deferred") or 0)} failed={int(result.get("failed") or 0)}'
    ]
    history_items = int(result.get("history_items") or 0)
    history_keyed = int(result.get("history_keyed") or 0)
    if result.get("history_error") or (history_items > 0 and history_keyed == 0):
        detail = result.get("history_error") or "订阅历史条目无法识别身份字段"
        log_lines.append(
            f'[{ts}] [WARN] [DRAMA][MP-ADD] trigger={trigger} '
            f'订阅历史不可用（{detail}；条目 {history_items}/可识别 {history_keyed}），'
            f'本轮已暂缓 {int(result.get("history_unavailable") or 0)} 个无法确认是否已完成的季，避免重复建订阅'
        )
    movie_history_items = int(result.get("movie_history_items") or 0)
    movie_history_keyed = int(result.get("movie_history_keyed") or 0)
    if result.get("movie_history_error") or (movie_history_items > 0 and movie_history_keyed == 0):
        detail = result.get("movie_history_error") or "电影订阅历史条目无法识别身份字段"
        log_lines.append(
            f'[{ts}] [WARN] [DRAMA][MP-ADD] trigger={trigger} '
            f'电影订阅历史不可用（{detail}；条目 {movie_history_items}/可识别 {movie_history_keyed}），'
            f'已完成的电影可能无法判重，请检查 MoviePilot 历史接口'
        )
    for item in (result.get("failures") or [])[:40]:
        log_lines.append(f'[{ts}] [WARN] [DRAMA][MP-ADD] {item}')
    _append_drama_calendar_log(log_lines)

    # Reconcile the newly added subscription: remove completed non-wash items,
    # keep wash items running for higher-quality replacements, and resume
    # incomplete items when a previous run left them paused.
    try:
        # 删除“已完结”订阅（lack=0）前用 TMDB 完结状态兜底：在播剧已播集全入库
        # 时 MP 同样报 lack=0，误删会被后续同步重新添加，形成重复通知死循环。
        guard_finish_checker = None
        guard_tmdb_key = (drama_cfg.get('tmdb_api_key') or os.environ.get('TMDB_API_KEY') or '').strip()
        guard_finish_mode = str(drama_cfg.get('finish_detect_mode') or 'hybrid').strip().lower()
        if guard_tmdb_key and guard_finish_mode in ('tmdb', 'hybrid'):
            guard_cache_file = getattr(drama_env, 'DEFAULT_TMDB_CACHE_FILE',
                                       os.path.join(CONFIG_DIR, 'tmdb_tv_status_cache.json'))
            guard_tmdb_cache = drama_env._load_tmdb_cache(guard_cache_file)
            guard_stale_days = int(drama_cfg.get('stale_finished_days', 14) or 14)

            def guard_finish_checker(title, _item=None):
                try:
                    finished, _finished_date, _note = drama_env._resolve_tmdb_finish_state(
                        title,
                        api_key=guard_tmdb_key,
                        language=(drama_cfg.get('tmdb_language') or 'zh-CN').strip() or 'zh-CN',
                        region=(drama_cfg.get('tmdb_region') or 'CN').strip() or 'CN',
                        timeout=15,
                        cache=guard_tmdb_cache,
                        cache_ttl_hours=24,
                        reference_year=None,
                        year_tolerance=max(0, int(drama_cfg.get('tmdb_year_tolerance', 2) or 2)),
                        min_confidence_score=max(1, int(drama_cfg.get('tmdb_min_score', 70) or 70)),
                        stale_finished_days=max(0, guard_stale_days),
                    )
                except Exception:
                    return False
                return bool(finished)

        guard_result = drama_env._guard_moviepilot_tv_subscription_states(
            dedup_titles,
            enabled=True,
            base_url=base_url,
            api_token=api_token,
            timeout=timeout,
            pending_total_episode_le=1,
            resume_total_episode_gt=1,
            finish_checker=guard_finish_checker,
        )
        if not guard_result.get("skipped"):
            _append_drama_calendar_log([
                f'[{ts}] [INFO] [DRAMA][MP-GUARD] trigger={trigger} '
                f'attempted={int(guard_result.get("attempted") or 0)} '
                f'deleted={int(guard_result.get("deleted") or 0)} '
                f'set_pending={int(guard_result.get("set_pending") or 0)} '
                f'set_running={int(guard_result.get("set_running") or 0)} '
                f'failed={int(guard_result.get("failed") or 0)}',
            ])
    except Exception as e:
        _append_drama_calendar_log([
            f'[{ts}] [WARN] [DRAMA][MP-GUARD] trigger={trigger} 状态保护异常: {e}',
        ])


def _sync_removed_titles_to_moviepilot(removed_titles: list, drama_cfg: dict, trigger: str) -> None:
    if not removed_titles:
        return

    runtime = _resolve_moviepilot_sync_runtime(drama_cfg or {})
    if not runtime.get("enabled"):
        return

    base_url = runtime.get("base_url") or ""
    api_token = runtime.get("api_token") or ""
    timeout = int(runtime.get("timeout") or 15)
    if not base_url or not api_token:
        return

    dedup_titles = []
    seen_norm = set()
    for title in removed_titles:
        cleaned = str(title or "").strip()
        norm = _normalize_title_for_match(cleaned)
        if not cleaned or not norm or norm in seen_norm:
            continue
        seen_norm.add(norm)
        dedup_titles.append(cleaned)
    if not dedup_titles:
        return

    ts = time.strftime('%Y-%m-%d %H:%M:%S')
    list_url = f"{base_url}/api/v1/subscribe/list"
    params = {"token": api_token}
    log_lines = []

    try:
        resp = requests.get(list_url, params=params, timeout=timeout)
    except Exception as e:
        _append_drama_calendar_log([
            f'[{ts}] [ERROR] [DRAMA][MP-REMOVE] trigger={trigger} 获取订阅列表失败: {e}',
        ])
        return

    subs_payload = None
    try:
        subs_payload = resp.json()
    except Exception:
        subs_payload = None
    if resp.status_code >= 400:
        detail = ""
        if isinstance(subs_payload, dict):
            detail = str(subs_payload.get("detail") or subs_payload.get("message") or "").strip()
        if not detail:
            detail = (resp.text or "").strip()[:200]
        _append_drama_calendar_log([
            f'[{ts}] [ERROR] [DRAMA][MP-REMOVE] trigger={trigger} 获取订阅列表失败: HTTP {resp.status_code} {detail}',
        ])
        return

    if isinstance(subs_payload, list):
        subscribe_list = subs_payload
    elif isinstance(subs_payload, dict) and isinstance(subs_payload.get("data"), list):
        subscribe_list = subs_payload.get("data") or []
    else:
        subscribe_list = []

    subscribe_ids_by_norm = {}
    for item in subscribe_list:
        if not isinstance(item, dict):
            continue
        if not _is_moviepilot_media_type(item.get("type")):
            continue
        sid = item.get("id")
        name = str(item.get("name") or "").strip()
        try:
            sid = int(sid)
        except Exception:
            sid = None
        norm = _normalize_title_for_match(name)
        if not sid or not norm:
            continue
        subscribe_ids_by_norm.setdefault(norm, []).append(sid)

    deleted = 0
    missing = 0
    failed = 0
    deleted_ids = set()
    for title in dedup_titles:
        norm = _normalize_title_for_match(title)
        target_ids = subscribe_ids_by_norm.get(norm) or []
        if not target_ids:
            missing += 1
            continue
        for sub_id in target_ids:
            if sub_id in deleted_ids:
                continue
            deleted_ids.add(sub_id)
            delete_url = f"{base_url}/api/v1/subscribe/{sub_id}"
            try:
                del_resp = requests.delete(delete_url, params=params, timeout=timeout)
            except Exception as e:
                failed += 1
                log_lines.append(f'[{ts}] [WARN] [DRAMA][MP-REMOVE] 删除失败 id={sub_id} title={title} err={e}')
                continue

            del_payload = None
            try:
                del_payload = del_resp.json()
            except Exception:
                del_payload = None

            if del_resp.status_code >= 400:
                failed += 1
                detail = ""
                if isinstance(del_payload, dict):
                    detail = str(del_payload.get("detail") or del_payload.get("message") or "").strip()
                if not detail:
                    detail = (del_resp.text or "").strip()[:200]
                log_lines.append(
                    f'[{ts}] [WARN] [DRAMA][MP-REMOVE] 删除失败 id={sub_id} title={title} HTTP {del_resp.status_code} {detail}'
                )
                continue

            if isinstance(del_payload, dict) and ('success' in del_payload) and (not bool(del_payload.get('success'))):
                failed += 1
                detail = str(del_payload.get("message") or "").strip()
                log_lines.append(
                    f'[{ts}] [WARN] [DRAMA][MP-REMOVE] 删除失败 id={sub_id} title={title} {detail or "success=false"}'
                )
                continue

            deleted += 1

    summary = (
        f'[{ts}] [INFO] [DRAMA][MP-REMOVE] trigger={trigger} removed_input={len(dedup_titles)} '
        f'deleted={deleted} missing={missing} failed={failed}'
    )
    _append_drama_calendar_log([summary] + log_lines[:40])


def _ensure_custom_tv_titles_kept() -> None:
    """旧版兜底：正则整体替换会误伤自定义分类，需事后补回。

    总名单（drama_library.json）按来源做作用域替换，自定义来源条目
    不会被自动抓取覆盖，本函数不再需要做任何事。
    """
    return


def _clear_drama_calendar_tv_filters():
    """清空追剧总名单（drama_library.json）并同步退订 MoviePilot。"""
    errors = []
    data = drama_library.load_library(DRAMA_LIBRARY_FILE)
    existing_titles = [str(item.get('title') or '').strip() for item in (data.get('items') or []) if isinstance(item, dict)]
    existing_titles = [t for t in existing_titles if t]

    data['items'] = []
    if not drama_library.save_library(data, DRAMA_LIBRARY_FILE):
        return False, [], [f"写入失败: {DRAMA_LIBRARY_FILE}"]

    ts = time.strftime('%Y-%m-%d %H:%M:%S')
    _append_drama_calendar_log([
        f'[{ts}] [INFO] [DRAMA] 已清空追剧总名单 drama_library.json（{len(existing_titles)} 项）',
    ])
    try:
        config = load_config()
        _sync_removed_titles_to_moviepilot(
            existing_titles,
            config.get('drama_calendar', {}) if isinstance(config, dict) else {},
            trigger='clear',
        )
    except Exception:
        pass
    return True, [DRAMA_LIBRARY_FILE], errors


def _estimate_drama_run_timeout(drama_cfg: dict) -> int:
    sources = _normalize_drama_sources(drama_cfg.get('source'))
    source_count = 7 if 'all' in sources else len(sources)
    finish_mode = str(drama_cfg.get('finish_detect_mode') or 'hybrid').strip().lower()
    has_tmdb_key = bool((drama_cfg.get('tmdb_api_key') or os.environ.get('TMDB_API_KEY') or '').strip())
    remove_finished_days = int(drama_cfg.get('remove_finished_after_days', -1) or -1)
    remove_movie_days = int(drama_cfg.get('remove_movie_premiere_after_days', 365) if drama_cfg.get('remove_movie_premiere_after_days', 365) is not None else 365)

    timeout_seconds = 180
    if source_count >= 3:
        timeout_seconds = max(timeout_seconds, 300)
    if source_count >= 5 or 'all' in sources:
        timeout_seconds = max(timeout_seconds, 600)
    if has_tmdb_key and finish_mode in ('tmdb', 'hybrid') and remove_finished_days >= 0:
        timeout_seconds = max(timeout_seconds, 420 if source_count < 5 else 600)
    if has_tmdb_key and remove_movie_days >= 0 and ('maoyan' in sources or 'all' in sources):
        timeout_seconds = max(timeout_seconds, 420 if source_count < 5 else 600)
    return timeout_seconds


def _decode_subprocess_output(raw: bytes) -> str:
    data = raw or b''
    for encoding in ('utf-8', 'utf-8-sig', 'gb18030'):
        try:
            return data.decode(encoding)
        except Exception:
            continue
    return data.decode('utf-8', errors='replace')


def _summarize_drama_output_lines(lines, *, prefer_write: bool = False, max_parts: int = 4) -> str:
    cleaned = [str(ln).strip() for ln in (lines or []) if str(ln).strip()]
    if not cleaned:
        return ''

    priority_markers = [
        '[OK] 已写入',
        '[INFO] 提取剧名数:',
        '[INFO] 已移除完结剧:',
        '[INFO] 已移除超期电影:',
        '[INFO] TMDB 补充判定为完结:',
        '[INFO] 已跳过历史已监控剧名:',
        '[INFO] 本次无新增剧名可写入',
        '[WARN] 未提取到任何剧名',
        '[INFO] 数据源:',
        '[INFO] 来源链接:',
    ]
    if prefer_write:
        priority_markers = ['[OK] 已写入', '[INFO] 本次无新增剧名可写入'] + [m for m in priority_markers if m not in ('[OK] 已写入', '[INFO] 本次无新增剧名可写入')]

    picked: List[str] = []
    seen: Set[str] = set()
    for marker in priority_markers:
        for line in cleaned:
            if marker in line and line not in seen:
                picked.append(line)
                seen.add(line)
                break
        if len(picked) >= max_parts:
            break

    if len(picked) < max_parts:
        noisy_markers = (
            'TMDB 缓存命中',
            'TMDB 发起请求',
            'TMDB 电影缓存命中',
            'TMDB 电影发起请求',
        )
        for line in cleaned:
            if line in seen:
                continue
            if any(marker in line for marker in noisy_markers):
                continue
            picked.append(line)
            seen.add(line)
            if len(picked) >= max_parts:
                break

    return ' | '.join(picked[:max_parts]).strip()


def _extract_drama_count(lines, marker: str) -> int:
    for line in (lines or []):
        if marker not in str(line):
            continue
        m = re.search(r':\s*(\d+)', str(line))
        if m:
            try:
                return int(m.group(1))
            except Exception:
                return 0
    return 0


def _build_drama_summary_items(output_lines, err_lines, *, ok: bool, dry_run: bool) -> dict:
    lines = [str(ln).strip() for ln in (output_lines or []) if str(ln).strip()]
    errs = [str(ln).strip() for ln in (err_lines or []) if str(ln).strip()]

    extracted = _extract_drama_count(lines, '[INFO] 提取剧名数:')
    removed_finished = _extract_drama_count(lines, '[INFO] 已移除完结剧:')
    removed_movies = _extract_drama_count(lines, '[INFO] 已移除超期电影:')
    skipped_existing = _extract_drama_count(lines, '[INFO] 已跳过历史已监控剧名:')

    if ok:
        if any('[OK] 已写入' in line for line in lines):
            env_write_count = sum(1 for line in lines if '[OK] 已写入' in line)
            result_text = f'已写入 {env_write_count} 个 .env'
        elif any('本次无新增剧名可写入' in line for line in lines):
            result_text = '无新增，已跳过写入'
        elif dry_run and any('[DRY-RUN] 将更新' in line for line in lines):
            preview_count = sum(1 for line in lines if '[DRY-RUN] 将更新' in line)
            result_text = f'预览 {preview_count} 个 .env'
        else:
            result_text = '执行成功'
    else:
        result_text = _summarize_drama_output_lines(errs or lines, prefer_write=not dry_run, max_parts=2) or '执行失败'

    removed_parts = []
    if removed_finished:
        removed_parts.append(f'完结 {removed_finished}')
    if removed_movies:
        removed_parts.append(f'电影 {removed_movies}')
    if skipped_existing:
        removed_parts.append(f'历史 {skipped_existing}')
    removed_text = ' / '.join(removed_parts) if removed_parts else '无'

    return {
        'extract': (str(extracted) if extracted else '0'),
        'removed': removed_text,
        'result': result_text,
    }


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


def _append_drama_calendar_log(lines):
    try:
        os.makedirs(LOG_DIR, exist_ok=True)
        with open(DRAMA_CALENDAR_LOG_FILE, 'a', encoding='utf-8') as f:
            for line in (lines or []):
                f.write(str(line).rstrip('\n') + '\n')
        _trim_business_log_file_if_needed(DRAMA_CALENDAR_LOG_FILE)
    except Exception:
        pass


def _reset_drama_calendar_log():
    try:
        os.makedirs(LOG_DIR, exist_ok=True)
        with open(DRAMA_CALENDAR_LOG_FILE, 'w', encoding='utf-8') as f:
            f.write('')
    except Exception:
        pass


def _prune_tv_filters_finished_titles(drama_cfg: dict, trigger: str = 'scheduler', dry_run: bool = False) -> dict:
    result = {
        "removed": 0,
        "before": 0,
        "after": 0,
        "status": "skipped",
        "message": "",
        "items": [],
    }

    try:
        remove_days = int(drama_cfg.get('remove_finished_after_days', -1) or -1)
    except Exception:
        remove_days = -1
    if remove_days < 0:
        result["message"] = "remove_finished_after_days disabled"
        return result

    finish_mode = str(drama_cfg.get('finish_detect_mode') or 'hybrid').strip().lower()
    if finish_mode not in ('tmdb', 'hybrid'):
        result["message"] = "finish_detect_mode not tmdb/hybrid"
        return result

    tmdb_api_key = (drama_cfg.get('tmdb_api_key') or os.environ.get('TMDB_API_KEY') or '').strip()
    if not tmdb_api_key:
        result["message"] = "tmdb api key missing"
        return result

    data = drama_library.load_library(DRAMA_LIBRARY_FILE)
    # 电影不参与剧集完结判定：TMDB search/tv 撞完结剧集会误判「完结 N 天」，
    # 电影的生命周期由首映/上线超期规则负责。
    # from_list 条目（自定义源「TMDB 命名格式」清单）同样跳过：清单是主人维护的
    # 权威名单，多为待播续集/翻拍，按标题判完结会撞到同名老剧，清掉后下一轮
    # 调度又被清单加回来，形成「清理→回签→订阅→再清理」抖动。
    unique_titles = [
        str(item.get('title') or '').strip()
        for item in drama_library.active_items(data)
        if (item.get('media_type') or ('movie' if item.get('category') == 'movie' else 'tv')) != 'movie'
        and not item.get('from_list')
    ]
    unique_titles = [t for t in unique_titles if t]

    if not unique_titles:
        result["message"] = "no titles"
        return result

    result["before"] = len(unique_titles)

    try:
        from scripts import update_drama_calendar_env as drama_env
    except Exception as e:
        result["message"] = f"import_failed: {e}"
        return result

    tmdb_language = (drama_cfg.get('tmdb_language') or 'zh-CN').strip() or 'zh-CN'
    tmdb_region = (drama_cfg.get('tmdb_region') or 'CN').strip() or 'CN'
    try:
        tmdb_year_tolerance = max(0, int(drama_cfg.get('tmdb_year_tolerance', 2) or 2))
    except Exception:
        tmdb_year_tolerance = 2
    try:
        tmdb_min_score = max(1, int(drama_cfg.get('tmdb_min_score', 70) or 70))
    except Exception:
        tmdb_min_score = 70

    tmdb_cache_file = getattr(drama_env, 'DEFAULT_TMDB_CACHE_FILE', os.path.join(CONFIG_DIR, 'tmdb_tv_status_cache.json'))
    tmdb_cache = drama_env._load_tmdb_cache(tmdb_cache_file)
    tmdb_marked = []
    kept, removed, cache_dirty, _finished_map = drama_env._remove_finished_titles_by_tmdb(
        unique_titles,
        remove_days=remove_days,
        tmdb_enabled=True,
        finish_detect_mode=finish_mode,
        tmdb_api_key=tmdb_api_key,
        tmdb_language=tmdb_language,
        tmdb_region=tmdb_region,
        tmdb_timeout=15,
        tmdb_cache=tmdb_cache,
        tmdb_cache_ttl_hours=24,
        tmdb_year_tolerance=tmdb_year_tolerance,
        tmdb_min_score=tmdb_min_score,
        tmdb_marked_finished_titles=tmdb_marked,
        tmdb_max_workers=getattr(drama_env, 'TMDB_MAX_WORKERS_DEFAULT', 6),
    )

    if cache_dirty and not dry_run:
        try:
            drama_env._save_tmdb_cache(tmdb_cache_file, tmdb_cache)
        except Exception:
            pass

    result["after"] = len(kept)
    result["removed"] = len(removed)
    if removed:
        result["items"] = [{"title": title, "days": days} for title, days in removed[:50]]
    if not removed:
        result["status"] = "no_change"
        return result

    if dry_run:
        result["status"] = "preview"
        return result

    removed_titles_list = [title for title, _days in removed]
    removed_items = drama_library.remove_items(data, titles=removed_titles_list)
    if not removed_items:
        result["status"] = "no_change"
        return result
    if not drama_library.save_library(data, DRAMA_LIBRARY_FILE):
        result["status"] = "error"
        result["message"] = "save_failed"
        return result

    ts = time.strftime('%Y-%m-%d %H:%M:%S')
    log_lines = [
        f'[{ts}] [INFO] [DRAMA][AUTO-PRUNE] 完结清理 {len(removed)} 项 trigger={trigger}',
    ]
    for title, days in removed[:20]:
        log_lines.append(f'[{ts}] [INFO] [DRAMA][AUTO-PRUNE] - {title} (完结已 {days} 天)')
    _append_drama_calendar_log(log_lines)
    try:
        _sync_removed_titles_to_moviepilot(removed_titles_list, drama_cfg, trigger=f'prune:{trigger}')
    except Exception:
        pass

    result["status"] = "updated"
    return result


def _read_drama_calendar_log_lines(max_lines: int = 2000, max_bytes: int = LOG_TAIL_MAX_BYTES):
    try:
        if not os.path.exists(DRAMA_CALENDAR_LOG_FILE):
            return []
        lines = _tail_file_lines(DRAMA_CALENDAR_LOG_FILE, max_lines=max_lines, max_bytes=max_bytes)
        return lines
    except Exception:
        return []


def _drama_calendar_log_cache_key(max_lines: int = LOG_TAIL_LINES, max_bytes: int = LOG_TAIL_MAX_BYTES) -> str:
    try:
        st = os.stat(DRAMA_CALENDAR_LOG_FILE)
        return f"{int(st.st_mtime)}:{st.st_size}:{max_lines}:{max_bytes}"
    except Exception:
        return f"missing:{max_lines}:{max_bytes}"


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


def _run_drama_calendar_update(drama_cfg: dict, dry_run: bool = True, trigger: str = 'manual'):
    if not os.path.exists(DRAMA_CALENDAR_SCRIPT):
        return False, "", f"脚本不存在: {DRAMA_CALENDAR_SCRIPT}"

    if not _DRAMA_RUN_LOCK.acquire(blocking=False):
        ts = time.strftime('%Y-%m-%d %H:%M:%S')
        _append_drama_calendar_log([
            f'[{ts}] [WARN] [DRAMA] 忽略执行，已有任务运行中 trigger={trigger}',
        ])
        return False, '', DRAMA_RUN_BUSY_MESSAGE

    _reset_drama_calendar_log()
    calendar_blacklist_keywords = _compose_calendar_blacklist_keywords(
        drama_cfg.get('calendar_blacklist_keywords') or '',
        exclude_short_drama=bool(drama_cfg.get('exclude_short_drama', True)),
    )

    cmd = [
        sys.executable,
        '-u',  # 无缓冲：stdout 逐行实时流出，追剧日志页能看到进度
        DRAMA_CALENDAR_SCRIPT,
        '--source', _drama_sources_csv(drama_cfg.get('source')),
        '--home-url', (drama_cfg.get('home_url') or '').strip(),
        '--calendar-whitelist-keywords', (drama_cfg.get('calendar_whitelist_keywords') or '').strip(),
        '--calendar-blacklist-keywords', calendar_blacklist_keywords,
        '--calendar-categories', str(drama_cfg.get('calendar_categories') or '').strip(),
        '--calendar-regions', str(drama_cfg.get('calendar_regions') or '').strip(),
        '--calendar-air-statuses', str(drama_cfg.get('calendar_air_statuses') or '').strip(),
        '--maoyan-url', (drama_cfg.get('maoyan_url') or 'https://piaofang.maoyan.com/box-office?ver=normal').strip(),
        '--maoyan-top-n', str(int(drama_cfg.get('maoyan_top_n', 0) or 0)),
        '--maoyan-flaresolverr-url', (drama_cfg.get('maoyan_flaresolverr_url') or '').strip(),
        '--maoyan-dashboard-url', (drama_cfg.get('maoyan_dashboard_url') or 'https://piaofang.maoyan.com/i/dashboard/movie').strip(),
        '--maoyan-web-heat-url', (drama_cfg.get('maoyan_web_heat_url') or 'https://piaofang.maoyan.com/web-heat').strip(),
        '--maoyan-web-heat-top-n', str(int(drama_cfg.get('maoyan_web_heat_top_n', 0) or 0)),
        '--maoyan-whitelist-keywords', (drama_cfg.get('maoyan_whitelist_keywords') or '').strip(),
        '--maoyan-blacklist-keywords', (drama_cfg.get('maoyan_blacklist_keywords') or '').strip(),
        '--maoyan-web-movie-url', (drama_cfg.get('maoyan_web_movie_url') or 'https://piaofang.maoyan.com/web-heat#4').strip(),
        '--maoyan-web-movie-top-n', str(int(drama_cfg.get('maoyan_web_movie_top_n', 0) or 0)),
        '--maoyan-web-movie-whitelist-keywords', (drama_cfg.get('maoyan_web_movie_whitelist_keywords') or '').strip(),
        '--maoyan-web-movie-blacklist-keywords', (drama_cfg.get('maoyan_web_movie_blacklist_keywords') or '').strip(),
        '--douban-url', _normalize_douban_collection_url(
            str(drama_cfg.get('douban_url') or ''),
            fallback_url='https://m.douban.com/subject_collection/tv_american',
        ),
        '--douban-top-n', str(int(drama_cfg.get('douban_top_n', 0) or 0)),
        '--douban-asia-top-n', str(int(drama_cfg.get('douban_asia_top_n', drama_cfg.get('douban_top_n', 0)) or 0)),
        '--douban-domestic-top-n', str(int(drama_cfg.get('douban_domestic_top_n', drama_cfg.get('douban_top_n', 0)) or 0)),
        '--douban-variety-top-n', str(int(drama_cfg.get('douban_variety_top_n', drama_cfg.get('douban_top_n', 0)) or 0)),
        '--douban-animation-top-n', str(int(drama_cfg.get('douban_animation_top_n', drama_cfg.get('douban_top_n', 0)) or 0)),
        '--douban-whitelist-keywords', (drama_cfg.get('douban_whitelist_keywords') or '').strip(),
        '--douban-blacklist-keywords', (drama_cfg.get('douban_blacklist_keywords') or '').strip(),
        '--douban-asia-whitelist-keywords', (drama_cfg.get('douban_asia_whitelist_keywords') or '').strip(),
        '--douban-asia-blacklist-keywords', (drama_cfg.get('douban_asia_blacklist_keywords') or '').strip(),
        '--douban-domestic-whitelist-keywords', (drama_cfg.get('douban_domestic_whitelist_keywords') or '').strip(),
        '--douban-domestic-blacklist-keywords', (drama_cfg.get('douban_domestic_blacklist_keywords') or '').strip(),
        '--douban-variety-whitelist-keywords', (drama_cfg.get('douban_variety_whitelist_keywords') or '').strip(),
        '--douban-variety-blacklist-keywords', (drama_cfg.get('douban_variety_blacklist_keywords') or '').strip(),
        '--douban-animation-whitelist-keywords', (drama_cfg.get('douban_animation_whitelist_keywords') or '').strip(),
        '--douban-animation-blacklist-keywords', (drama_cfg.get('douban_animation_blacklist_keywords') or '').strip(),
        '--remove-movie-premiere-after-days', str(int(drama_cfg.get('remove_movie_premiere_after_days', 365) if drama_cfg.get('remove_movie_premiere_after_days', 365) is not None else 365)),
        '--remove-web-movie-after-days', str(int(drama_cfg.get('remove_web_movie_after_days', -1) if drama_cfg.get('remove_web_movie_after_days', -1) is not None else -1)),
        '--remove-finished-after-days', str(int(drama_cfg.get('remove_finished_after_days', -1) if drama_cfg.get('remove_finished_after_days', -1) is not None else -1)),
        '--stale-finished-days', str(int(drama_cfg.get('stale_finished_days', 14) if drama_cfg.get('stale_finished_days', 14) is not None else 14)),
        '--finish-detect-mode', (drama_cfg.get('finish_detect_mode') or 'hybrid').strip(),
        '--line-keywords', (drama_cfg.get('line_keywords') or '上线,开播').strip(),
        '--title-alias-map', (drama_cfg.get('title_alias_map') or '').strip(),
        '--drama-library-file', DRAMA_LIBRARY_FILE,
        '--managed-scope', ('source' if bool(drama_cfg.get('managed_scope_source_only', True)) else 'key'),
    ]

    tmdb_api_key = (drama_cfg.get('tmdb_api_key') or os.environ.get('TMDB_API_KEY') or '').strip()
    if tmdb_api_key:
        cmd.extend(['--tmdb-api-key', tmdb_api_key])
    tmdb_language = (drama_cfg.get('tmdb_language') or 'zh-CN').strip() or 'zh-CN'
    tmdb_region = (drama_cfg.get('tmdb_region') or 'CN').strip() or 'CN'
    # 电影匹配允许显式要求同年，不能把 0 当成缺省值。
    tmdb_year_tolerance = _parse_drama_form_int(drama_cfg, 'tmdb_year_tolerance', 2, 2, min_value=0)
    try:
        tmdb_min_score = max(1, int(drama_cfg.get('tmdb_min_score', 70) or 70))
    except Exception:
        tmdb_min_score = 70
    cmd.extend(['--tmdb-language', tmdb_language, '--tmdb-region', tmdb_region])
    cmd.extend(['--tmdb-year-tolerance', str(tmdb_year_tolerance), '--tmdb-min-score', str(tmdb_min_score)])

    moviepilot_sync_cfg = drama_cfg.get('moviepilot_sync') if isinstance(drama_cfg.get('moviepilot_sync'), dict) else {}
    moviepilot_enabled = bool(moviepilot_sync_cfg.get('enabled', False))
    moviepilot_base_url = (
        moviepilot_sync_cfg.get('base_url')
        or os.environ.get('MOVIEPILOT_BASE_URL')
        or ''
    ).strip()
    moviepilot_api_token = (
        moviepilot_sync_cfg.get('api_token')
        or os.environ.get('MOVIEPILOT_API_TOKEN')
        or ''
    ).strip()
    try:
        moviepilot_timeout = max(3, min(120, int(moviepilot_sync_cfg.get('timeout_seconds', 15) or 15)))
    except Exception:
        moviepilot_timeout = 15

    # mp_ranking 来源需要 MoviePilot 地址/token，但独立于「订阅同步」开关
    _selected_sources = _normalize_drama_sources(drama_cfg.get('source'))
    _want_mp_ranking = ('mp_ranking' in _selected_sources) or ('all' in _selected_sources)
    _want_mp_connection = moviepilot_enabled or (_want_mp_ranking and moviepilot_base_url and moviepilot_api_token)

    if _want_mp_ranking:
        try:
            _mp_min_year = max(0, int(drama_cfg.get('mp_ranking_min_year', 0) or 0))
        except Exception:
            _mp_min_year = 0
        try:
            _mp_ended_grace = max(0, int(drama_cfg.get('mp_ranking_ended_grace_days', 14) or 0))
        except Exception:
            _mp_ended_grace = 14
        cmd.extend(['--mp-ranking-min-year', str(_mp_min_year)])
        cmd.extend(['--mp-ranking-categories', str(drama_cfg.get('mp_ranking_categories') or '').strip()])
        cmd.extend(['--mp-ranking-regions', str(drama_cfg.get('mp_ranking_regions') or '').strip()])
        cmd.extend(['--mp-ranking-air-statuses', str(drama_cfg.get('mp_ranking_air_statuses') or '').strip()])
        cmd.extend(['--mp-ranking-ended-grace-days', str(_mp_ended_grace)])

    if moviepilot_enabled:
        cmd.append('--moviepilot-sync')
    if _want_mp_connection:
        if moviepilot_base_url:
            cmd.extend(['--moviepilot-url', moviepilot_base_url])
        if moviepilot_api_token:
            cmd.extend(['--moviepilot-token', moviepilot_api_token])
        cmd.extend(['--moviepilot-timeout', str(moviepilot_timeout)])

    if moviepilot_enabled:
        emby_gap_fill_cfg = drama_cfg.get('emby_gap_fill') if isinstance(drama_cfg.get('emby_gap_fill'), dict) else {}
        emby_url = (emby_gap_fill_cfg.get('base_url') or '').strip()
        emby_api_key = (emby_gap_fill_cfg.get('api_key') or '').strip()
        if emby_url and emby_api_key:
            cmd.extend(['--emby-url', emby_url, '--emby-api-key', emby_api_key])
            cmd.extend(['--emby-user-id', str(emby_gap_fill_cfg.get('user_id') or '').strip()])
            cmd.extend([
                '--emby-library-ids',
                str(emby_gap_fill_cfg.get('library_ids') or emby_gap_fill_cfg.get('gap_fill_library_ids') or '').strip(),
            ])
            cmd.extend([
                '--emby-path-prefixes',
                str(emby_gap_fill_cfg.get('path_prefixes') or '').strip(),
            ])

    post_url = (drama_cfg.get('post_url') or '').strip()
    if post_url:
        cmd.extend(['--post-url', post_url])
    if bool(drama_cfg.get('include_maoyan_web_heat', True)):
        cmd.append('--include-maoyan-web-heat')
    if (not dry_run) and bool(drama_cfg.get('backup_before_write', False)):
        cmd.append('--backup')
    if bool(drama_cfg.get('append_to_whitelist', True)):
        cmd.append('--append')
    if dry_run:
        cmd.append('--dry-run')

    started_at = time.strftime('%Y-%m-%d %H:%M:%S')
    source = _drama_sources_csv(drama_cfg.get('source'))
    run_label = '预览' if dry_run else '写入'
    _append_drama_calendar_log([
        f"[{started_at}] [INFO] [DRAMA] 开始执行 ({run_label}) trigger={trigger} source={source} library={os.path.basename(DRAMA_LIBRARY_FILE)}",
    ])

    try:
        timeout_seconds = _estimate_drama_run_timeout(drama_cfg)
        # 流式执行：子进程 stdout 逐行实时写入追剧日志，不再整轮静默到最后。
        proc = subprocess.Popen(
            cmd,
            cwd=ROOT_DIR,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=_build_tmdb_proxy_env(),
        )
        stdout_chunks, stderr_chunks = [], []
        out_count = [0]

        def _stream(stream, collector, is_out):
            while True:
                try:
                    raw = stream.readline()
                except Exception:
                    break
                if not raw:
                    break
                text = _decode_subprocess_output(raw)
                if text:
                    collector.append(text)
                line = (text or '').rstrip('\r\n').strip()
                if not line:
                    continue
                if is_out:
                    out_count[0] += 1
                    if out_count[0] <= 600:
                        ts_now = time.strftime('%Y-%m-%d %H:%M:%S')
                        _append_drama_calendar_log([f"[{ts_now}] [INFO] [DRAMA][OUT] {line}"])

        t_out = threading.Thread(target=_stream, args=(proc.stdout, stdout_chunks, True), daemon=True)
        t_err = threading.Thread(target=_stream, args=(proc.stderr, stderr_chunks, False), daemon=True)
        t_out.start()
        t_err.start()
        try:
            proc.wait(timeout=timeout_seconds)
            timed_out = False
        except subprocess.TimeoutExpired:
            timed_out = True
            try:
                proc.kill()
            except Exception:
                pass
            proc.wait()
        t_out.join(timeout=5)
        t_err.join(timeout=5)

        if timed_out:
            ts = time.strftime('%Y-%m-%d %H:%M:%S')
            _append_drama_calendar_log([
                f"[{ts}] [ERROR] [DRAMA] 执行超时 ({timeout_seconds}s) trigger={trigger} mode={run_label}",
            ])
            return False, ''.join(stdout_chunks), f'执行超时（{timeout_seconds}秒），请检查网络连通性后重试。'

        finished_at = time.strftime('%Y-%m-%d %H:%M:%S')
        level = 'INFO' if proc.returncode == 0 else 'ERROR'
        summary = f"[{finished_at}] [{level}] [DRAMA] 执行结束 exit={proc.returncode} trigger={trigger} mode={run_label}"
        log_lines = [summary]
        stdout_text = ''.join(stdout_chunks)
        stderr_text = ''.join(stderr_chunks)
        err_lines = [ln for ln in (stderr_text or '').splitlines() if ln.strip()]
        for ln in err_lines[:120]:
            log_lines.append(f"[{finished_at}] [ERROR] [DRAMA][ERR] {ln}")
        _append_drama_calendar_log(log_lines)
        if proc.returncode == 0 and not dry_run:
            try:
                _ensure_custom_tv_titles_kept()
            except Exception:
                pass
        return proc.returncode == 0, stdout_text, stderr_text
    except Exception as e:
        ts = time.strftime('%Y-%m-%d %H:%M:%S')
        _append_drama_calendar_log([
            f"[{ts}] [ERROR] [DRAMA] 执行异常 trigger={trigger} mode={run_label}: {e}",
        ])
        return False, '', f'执行异常: {e}'
    finally:
        _DRAMA_RUN_LOCK.release()


def _run_drama_calendar_source_map(drama_cfg: dict) -> tuple:
    if not os.path.exists(DRAMA_CALENDAR_SCRIPT):
        return False, {}, f"脚本不存在: {DRAMA_CALENDAR_SCRIPT}"

    dump_path = os.path.join('/tmp', f"drama_source_map_{uuid.uuid4().hex}.json")
    calendar_blacklist_keywords = _compose_calendar_blacklist_keywords(
        drama_cfg.get('calendar_blacklist_keywords') or '',
        exclude_short_drama=bool(drama_cfg.get('exclude_short_drama', True)),
    )
    cmd = [
        sys.executable,
        DRAMA_CALENDAR_SCRIPT,
        '--source', _drama_sources_csv(drama_cfg.get('source')),
        '--home-url', (drama_cfg.get('home_url') or '').strip(),
        '--calendar-whitelist-keywords', (drama_cfg.get('calendar_whitelist_keywords') or '').strip(),
        '--calendar-blacklist-keywords', calendar_blacklist_keywords,
        '--calendar-categories', str(drama_cfg.get('calendar_categories') or '').strip(),
        '--calendar-regions', str(drama_cfg.get('calendar_regions') or '').strip(),
        '--calendar-air-statuses', str(drama_cfg.get('calendar_air_statuses') or '').strip(),
        '--maoyan-url', (drama_cfg.get('maoyan_url') or 'https://piaofang.maoyan.com/box-office?ver=normal').strip(),
        '--maoyan-top-n', str(int(drama_cfg.get('maoyan_top_n', 0) or 0)),
        '--maoyan-flaresolverr-url', (drama_cfg.get('maoyan_flaresolverr_url') or '').strip(),
        '--maoyan-dashboard-url', (drama_cfg.get('maoyan_dashboard_url') or 'https://piaofang.maoyan.com/i/dashboard/movie').strip(),
        '--maoyan-web-heat-url', (drama_cfg.get('maoyan_web_heat_url') or 'https://piaofang.maoyan.com/web-heat').strip(),
        '--maoyan-web-heat-top-n', str(int(drama_cfg.get('maoyan_web_heat_top_n', 0) or 0)),
        '--maoyan-whitelist-keywords', (drama_cfg.get('maoyan_whitelist_keywords') or '').strip(),
        '--maoyan-blacklist-keywords', (drama_cfg.get('maoyan_blacklist_keywords') or '').strip(),
        '--maoyan-web-movie-url', (drama_cfg.get('maoyan_web_movie_url') or 'https://piaofang.maoyan.com/web-heat#4').strip(),
        '--maoyan-web-movie-top-n', str(int(drama_cfg.get('maoyan_web_movie_top_n', 0) or 0)),
        '--maoyan-web-movie-whitelist-keywords', (drama_cfg.get('maoyan_web_movie_whitelist_keywords') or '').strip(),
        '--maoyan-web-movie-blacklist-keywords', (drama_cfg.get('maoyan_web_movie_blacklist_keywords') or '').strip(),
        '--douban-url', _normalize_douban_collection_url(
            str(drama_cfg.get('douban_url') or ''),
            fallback_url='https://m.douban.com/subject_collection/tv_american',
        ),
        '--douban-top-n', str(int(drama_cfg.get('douban_top_n', 0) or 0)),
        '--douban-asia-top-n', str(int(drama_cfg.get('douban_asia_top_n', drama_cfg.get('douban_top_n', 0)) or 0)),
        '--douban-domestic-top-n', str(int(drama_cfg.get('douban_domestic_top_n', drama_cfg.get('douban_top_n', 0)) or 0)),
        '--douban-variety-top-n', str(int(drama_cfg.get('douban_variety_top_n', drama_cfg.get('douban_top_n', 0)) or 0)),
        '--douban-animation-top-n', str(int(drama_cfg.get('douban_animation_top_n', drama_cfg.get('douban_top_n', 0)) or 0)),
        '--douban-whitelist-keywords', (drama_cfg.get('douban_whitelist_keywords') or '').strip(),
        '--douban-blacklist-keywords', (drama_cfg.get('douban_blacklist_keywords') or '').strip(),
        '--douban-asia-whitelist-keywords', (drama_cfg.get('douban_asia_whitelist_keywords') or '').strip(),
        '--douban-asia-blacklist-keywords', (drama_cfg.get('douban_asia_blacklist_keywords') or '').strip(),
        '--douban-domestic-whitelist-keywords', (drama_cfg.get('douban_domestic_whitelist_keywords') or '').strip(),
        '--douban-domestic-blacklist-keywords', (drama_cfg.get('douban_domestic_blacklist_keywords') or '').strip(),
        '--douban-variety-whitelist-keywords', (drama_cfg.get('douban_variety_whitelist_keywords') or '').strip(),
        '--douban-variety-blacklist-keywords', (drama_cfg.get('douban_variety_blacklist_keywords') or '').strip(),
        '--douban-animation-whitelist-keywords', (drama_cfg.get('douban_animation_whitelist_keywords') or '').strip(),
        '--douban-animation-blacklist-keywords', (drama_cfg.get('douban_animation_blacklist_keywords') or '').strip(),
        '--remove-movie-premiere-after-days', str(int(drama_cfg.get('remove_movie_premiere_after_days', 365) if drama_cfg.get('remove_movie_premiere_after_days', 365) is not None else 365)),
        '--remove-web-movie-after-days', str(int(drama_cfg.get('remove_web_movie_after_days', -1) if drama_cfg.get('remove_web_movie_after_days', -1) is not None else -1)),
        '--remove-finished-after-days', str(int(drama_cfg.get('remove_finished_after_days', -1) if drama_cfg.get('remove_finished_after_days', -1) is not None else -1)),
        '--stale-finished-days', str(int(drama_cfg.get('stale_finished_days', 14) if drama_cfg.get('stale_finished_days', 14) is not None else 14)),
        '--finish-detect-mode', (drama_cfg.get('finish_detect_mode') or 'hybrid').strip(),
        '--line-keywords', (drama_cfg.get('line_keywords') or '上线,开播').strip(),
        '--title-alias-map', (drama_cfg.get('title_alias_map') or '').strip(),
        '--drama-library-file', DRAMA_LIBRARY_FILE,
        '--managed-scope', ('source' if bool(drama_cfg.get('managed_scope_source_only', True)) else 'key'),
        '--dump-source-titles', dump_path,
        '--dry-run',
    ]

    tmdb_api_key = (drama_cfg.get('tmdb_api_key') or os.environ.get('TMDB_API_KEY') or '').strip()
    if tmdb_api_key:
        cmd.extend(['--tmdb-api-key', tmdb_api_key])
    tmdb_language = (drama_cfg.get('tmdb_language') or 'zh-CN').strip() or 'zh-CN'
    tmdb_region = (drama_cfg.get('tmdb_region') or 'CN').strip() or 'CN'
    try:
        tmdb_year_tolerance = max(0, int(drama_cfg.get('tmdb_year_tolerance', 2) or 2))
    except Exception:
        tmdb_year_tolerance = 2
    try:
        tmdb_min_score = max(1, int(drama_cfg.get('tmdb_min_score', 70) or 70))
    except Exception:
        tmdb_min_score = 70
    cmd.extend(['--tmdb-language', tmdb_language, '--tmdb-region', tmdb_region])
    cmd.extend(['--tmdb-year-tolerance', str(tmdb_year_tolerance), '--tmdb-min-score', str(tmdb_min_score)])

    post_url = (drama_cfg.get('post_url') or '').strip()
    if post_url:
        cmd.extend(['--post-url', post_url])
    if bool(drama_cfg.get('include_maoyan_web_heat', True)):
        cmd.append('--include-maoyan-web-heat')
    if bool(drama_cfg.get('append_to_whitelist', True)):
        cmd.append('--append')

    try:
        timeout_seconds = _estimate_drama_run_timeout(drama_cfg)
        proc = subprocess.run(
            cmd,
            cwd=ROOT_DIR,
            capture_output=True,
            timeout=timeout_seconds,
            check=False,
            env=_build_tmdb_proxy_env(),
        )
        stdout_text = _decode_subprocess_output(proc.stdout)
        stderr_text = _decode_subprocess_output(proc.stderr)
        if proc.returncode != 0:
            err_summary = (stderr_text or stdout_text or '').strip() or f'执行失败 (exit={proc.returncode})'
            return False, {}, err_summary
        if not os.path.exists(dump_path):
            return False, {}, '未生成来源映射文件，请重试。'
        try:
            with open(dump_path, 'r', encoding='utf-8') as f:
                data = json.load(f)
            if not isinstance(data, dict):
                return False, {}, '来源映射格式错误。'
            return True, data, ''
        finally:
            try:
                os.remove(dump_path)
            except Exception:
                pass
    except subprocess.TimeoutExpired:
        return False, {}, '执行超时，请检查网络连通性后重试。'
    except Exception as e:
        return False, {}, f'执行异常: {e}'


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

def _normalize_cron_expr(expr: str) -> str:
    return (expr or '').strip()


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


def _normalize_emby_gap_fill_config(raw_cfg: Optional[dict]) -> dict:
    cfg = _default_emby_gap_fill_config()
    if isinstance(raw_cfg, dict):
        cfg.update(raw_cfg)

    cfg["enabled"] = bool(cfg.get("enabled", False))
    provider = str(cfg.get("resource_provider") or "self_service").strip().lower()
    provider_aliases = {
        "inherit": "self_service",
        "default": "self_service",
        "follow": "self_service",
        "self": "self_service",
        "self_service": "self_service",
        "自助": "self_service",
        "跟随自助": "self_service",
        "hdhive": "hdhive",
        "hive": "hdhive",
        "影巢": "hdhive",
        "moviepilot": "moviepilot",
        "movie_pilot": "moviepilot",
        "mp": "moviepilot",
    }
    cfg["resource_provider"] = provider_aliases.get(provider, "self_service")
    cfg["base_url"] = str(cfg.get("base_url") or "").strip().rstrip("/")
    cfg["api_key"] = str(cfg.get("api_key") or "").strip()
    cfg["user_id"] = str(cfg.get("user_id") or "").strip()
    cfg["library_ids"] = ",".join(_parse_emby_library_ids(cfg.get("library_ids")))
    gap_fill_library_ids = cfg.get("gap_fill_library_ids")
    if not (isinstance(raw_cfg, dict) and "gap_fill_library_ids" in raw_cfg):
        gap_fill_library_ids = cfg.get("library_ids")
    cfg["gap_fill_library_ids"] = ",".join(_parse_emby_library_ids(gap_fill_library_ids))
    cfg["auto_sync_cron_expr"] = _normalize_cron_expr(str(cfg.get("auto_sync_cron_expr") or ""))
    cfg["notify_user_ids"] = str(cfg.get("notify_user_ids") or "").strip()
    cfg["ignore_list"] = str(cfg.get("ignore_list") or "").strip()
    cfg["whole_season_detect"] = str(cfg.get("whole_season_detect") if cfg.get("whole_season_detect") is not None else "1").strip().lower() not in ("0", "false", "no", "off", "关", "否")
    cfg["delete_access_token"] = str(cfg.get("delete_access_token") or "").strip()
    cfg["delete_user_id"] = str(cfg.get("delete_user_id") or "").strip()
    cfg["delete_user_name"] = str(cfg.get("delete_user_name") or "").strip()
    cfg["duplicate_source_rules"] = _normalize_emby_duplicate_source_rules(
        cfg.get("duplicate_source_rules"),
        use_defaults=not (isinstance(raw_cfg, dict) and "duplicate_source_rules" in raw_cfg),
    )
    cfg["poster_path_mappings"] = _normalize_emby_poster_path_mappings(
        cfg.get("poster_path_mappings")
    )
    for mode in ('auto', 'manual'):
        cfg[f"poster_{mode}_protection"] = normalize_poster_policy(cfg.get(f"poster_{mode}_protection"))
    cfg["poster_scheduler_enabled"] = bool(cfg.get("poster_scheduler_enabled", False))
    try:
        cfg["poster_scheduler_interval_minutes"] = max(1, int(cfg.get("poster_scheduler_interval_minutes") or 360))
    except (TypeError, ValueError):
        cfg["poster_scheduler_interval_minutes"] = 360
    cfg["poster_scheduler_cron_expr"] = _normalize_cron_expr(str(cfg.get("poster_scheduler_cron_expr") or ""))
    cfg["poster_scheduler_library_ids"] = ",".join(_parse_emby_library_ids(cfg.get("poster_scheduler_library_ids")))
    cfg["poster_scheduler_item_types"] = str(cfg.get("poster_scheduler_item_types") or "Movie,Series,Folder").strip()
    cfg["poster_scheduler_image_mode"] = _normalize_emby_poster_image_mode(cfg.get("poster_scheduler_image_mode"))
    cfg["poster_scheduler_replace_existing"] = bool(cfg.get("poster_scheduler_replace_existing", False))
    try:
        cfg["poster_scheduler_max_items"] = max(1, int(cfg.get("poster_scheduler_max_items") or 20))
    except (TypeError, ValueError):
        cfg["poster_scheduler_max_items"] = 20
    for key, default, low, high in [('poster_scheduler_scan_limit', 0, 0, 50000),
                                     ('poster_scheduler_review_hours', 168, 1, 8760)]:
        try:
            cfg[key] = max(low, min(high, int(cfg.get(key, default))))
        except (TypeError, ValueError, OverflowError):
            cfg[key] = default
    cfg["poster_scheduler_fast_mode"] = bool(cfg.get("poster_scheduler_fast_mode", True))
    cfg["poster_scheduler_remove_dead_items"] = bool(cfg.get("poster_scheduler_remove_dead_items", False))
    try:
        cfg["poster_scheduler_retry_count"] = max(0, min(5, int(cfg.get("poster_scheduler_retry_count", 0))))
    except (TypeError, ValueError):
        cfg["poster_scheduler_retry_count"] = 0

    only_aired_raw = cfg.get("only_aired", True)
    if isinstance(only_aired_raw, str):
        cfg["only_aired"] = only_aired_raw.strip().lower() in ("1", "true", "yes", "on")
    else:
        cfg["only_aired"] = bool(only_aired_raw)

    tmdb_validate_raw = cfg.get("tmdb_validate", True)
    if isinstance(tmdb_validate_raw, str):
        cfg["tmdb_validate"] = tmdb_validate_raw.strip().lower() in ("1", "true", "yes", "on")
    else:
        cfg["tmdb_validate"] = bool(tmdb_validate_raw)

    strict_missing_raw = cfg.get("strict_missing_markers_only", False)
    if isinstance(strict_missing_raw, str):
        cfg["strict_missing_markers_only"] = strict_missing_raw.strip().lower() in ("1", "true", "yes", "on")
    else:
        cfg["strict_missing_markers_only"] = bool(strict_missing_raw)

    max_series_raw = cfg.get("max_series", 0)
    if isinstance(max_series_raw, str):
        max_series_raw = max_series_raw.strip()
    try:
        cfg["max_series"] = int(max_series_raw) if str(max_series_raw or "").strip() else 0
    except Exception:
        cfg["max_series"] = 0
    cfg["max_series"] = max(0, cfg["max_series"])

    try:
        cfg["max_missing_requests"] = int(cfg.get("max_missing_requests", 3) or 3)
    except Exception:
        cfg["max_missing_requests"] = 3
    cfg["max_missing_requests"] = max(1, min(cfg["max_missing_requests"], 20))

    try:
        cfg["moviepilot_max_torrent_size_gb"] = int(cfg.get("moviepilot_max_torrent_size_gb", 50) or 50)
    except Exception:
        cfg["moviepilot_max_torrent_size_gb"] = 50
    cfg["moviepilot_max_torrent_size_gb"] = max(1, min(cfg["moviepilot_max_torrent_size_gb"], 1000))

    # 留空时由 MoviePilot 自行决定（搜索返回的种子多带站点下载器，会被 MP 优先采用）；
    # 指定后补缺提交会显式带上 downloader，固定使用该下载器。
    cfg["moviepilot_downloader"] = str(cfg.get("moviepilot_downloader") or "").strip()
    cfg["moviepilot_save_path"] = str(cfg.get("moviepilot_save_path") or "").strip()

    # 做种数低于该值的资源不参与补缺挑选（0 = 不过滤）。
    try:
        cfg["moviepilot_min_seeders"] = int(cfg.get("moviepilot_min_seeders", 0) or 0)
    except Exception:
        cfg["moviepilot_min_seeders"] = 0
    cfg["moviepilot_min_seeders"] = max(0, min(cfg["moviepilot_min_seeders"], 100000))

    # 版本偏好关键词（逗号分隔，越靠前越优先），命中标题/描述的资源优先入选。
    cfg["moviepilot_prefer_keywords"] = str(cfg.get("moviepilot_prefer_keywords") or "").strip()

    # 低速死种自动换种：下载速度持续低于该值（KB/s，0 = 关闭看门狗）超过宽限
    # 时间后，删除当前任务并按偏好重选下一个候选，最多换 moviepilot_max_swaps 次。
    try:
        cfg["moviepilot_min_speed_kbps"] = int(cfg.get("moviepilot_min_speed_kbps", 0) or 0)
    except Exception:
        cfg["moviepilot_min_speed_kbps"] = 0
    cfg["moviepilot_min_speed_kbps"] = max(0, min(cfg["moviepilot_min_speed_kbps"], 1024 * 1024))
    try:
        cfg["moviepilot_stall_grace_minutes"] = int(cfg.get("moviepilot_stall_grace_minutes", 30) or 30)
    except Exception:
        cfg["moviepilot_stall_grace_minutes"] = 30
    cfg["moviepilot_stall_grace_minutes"] = max(1, min(cfg["moviepilot_stall_grace_minutes"], 24 * 60))
    try:
        cfg["moviepilot_max_swaps"] = int(cfg.get("moviepilot_max_swaps", 2) or 0)
    except Exception:
        cfg["moviepilot_max_swaps"] = 0
    cfg["moviepilot_max_swaps"] = max(0, min(cfg["moviepilot_max_swaps"], 10))

    cooldown_raw = cfg.get("request_cooldown_hours", 24)
    if isinstance(cooldown_raw, str):
        cooldown_raw = cooldown_raw.strip()
    if cooldown_raw in (None, ""):
        cfg["request_cooldown_hours"] = 24
    else:
        try:
            cfg["request_cooldown_hours"] = int(cooldown_raw)
        except Exception:
            cfg["request_cooldown_hours"] = 24
    cfg["request_cooldown_hours"] = max(0, min(cfg["request_cooldown_hours"], 24 * 30))

    workers_raw = cfg.get("series_workers", 6)
    if isinstance(workers_raw, str):
        workers_raw = workers_raw.strip()
    if workers_raw in (None, ""):
        cfg["series_workers"] = 6
    else:
        try:
            cfg["series_workers"] = int(workers_raw)
        except Exception:
            cfg["series_workers"] = 6
    cfg["series_workers"] = max(1, min(cfg["series_workers"], 12))

    tmdb_workers_raw = cfg.get("tmdb_prefetch_workers", 8)
    if isinstance(tmdb_workers_raw, str):
        tmdb_workers_raw = tmdb_workers_raw.strip()
    if tmdb_workers_raw in (None, ""):
        cfg["tmdb_prefetch_workers"] = 8
    else:
        try:
            cfg["tmdb_prefetch_workers"] = int(tmdb_workers_raw)
        except Exception:
            cfg["tmdb_prefetch_workers"] = 8
    cfg["tmdb_prefetch_workers"] = max(0, min(cfg["tmdb_prefetch_workers"], 16))

    try:
        cfg["auto_sync_interval_minutes"] = int(cfg.get("auto_sync_interval_minutes", 360) or 360)
    except Exception:
        cfg["auto_sync_interval_minutes"] = 360
    cfg["auto_sync_interval_minutes"] = max(1, min(cfg["auto_sync_interval_minutes"], 24 * 60))

    def _parse_scan_limit(key: str, default: int, max_value: int) -> int:
        raw = cfg.get(key, default)
        if isinstance(raw, str):
            raw = raw.strip()
        if raw in (None, ""):
            return default
        try:
            value = int(raw)
        except Exception:
            return default
        if value <= 0:
            return 0
        return max(1, min(value, max_value))

    cfg["duplicate_scan_max_items"] = _parse_scan_limit("duplicate_scan_max_items", 0, 300000)
    cfg["duplicate_scan_max_scan_seconds"] = _parse_scan_limit("duplicate_scan_max_scan_seconds", 0, 3600)
    cfg["duplicate_scan_max_enrich_items"] = _parse_scan_limit("duplicate_scan_max_enrich_items", 0, 300000)
    cfg["duplicate_scan_enrich_timeout_seconds"] = _parse_scan_limit("duplicate_scan_enrich_timeout_seconds", 0, 3600)

    for legacy_key in (
        "role_localization_ai_base_url",
        "role_localization_ai_api_key",
        "role_localization_ai_model",
        "role_localization_max_items",
        "danmu_api_enabled",
        "danmu_api_base_url",
        "danmu_api_key",
        "danmu_api_timeout_seconds",
        "danmu_webhook_api_key",
        "danmu_webhook_cooldown_minutes",
        "danmu_trigger_detail_events",
        "danmu_trigger_play_events",
        "danmu_trigger_progress_events",
        "danmu_tv_download_scope",
        "danmu_next_episode_enabled",
        "danmu_next_episode_progress_percent",
    ):
        cfg.pop(legacy_key, None)
    return cfg


def _normalize_danmu_auto_download_config(raw_cfg: Optional[dict], legacy_gap_cfg: Optional[dict] = None) -> dict:
    cfg = _default_danmu_auto_download_config()
    if isinstance(legacy_gap_cfg, dict):
        for key in cfg.keys():
            if key in legacy_gap_cfg:
                cfg[key] = legacy_gap_cfg.get(key)
    if isinstance(raw_cfg, dict):
        cfg.update(raw_cfg)

    enabled_raw = cfg.get("danmu_api_enabled", False)
    if isinstance(enabled_raw, str):
        cfg["danmu_api_enabled"] = enabled_raw.strip().lower() in ("1", "true", "yes", "on")
    else:
        cfg["danmu_api_enabled"] = bool(enabled_raw)

    cfg["danmu_api_base_url"] = _sanitize_danmu_api_base_url(cfg.get("danmu_api_base_url") or "")
    cfg["danmu_api_key"] = str(cfg.get("danmu_api_key") or "").strip()
    cfg["danmu_webhook_api_key"] = str(cfg.get("danmu_webhook_api_key") or "").strip()

    try:
        timeout_seconds = int(cfg.get("danmu_api_timeout_seconds", 20) or 20)
    except Exception:
        timeout_seconds = 20
    cfg["danmu_api_timeout_seconds"] = max(3, min(timeout_seconds, 120))

    try:
        cooldown_minutes = int(cfg.get("danmu_webhook_cooldown_minutes", 360) or 360)
    except Exception:
        cooldown_minutes = 360
    cfg["danmu_webhook_cooldown_minutes"] = max(0, min(cooldown_minutes, 30 * 24 * 60))

    cfg["danmu_trigger_detail_events"] = ",".join(_parse_csv_tokens(cfg.get("danmu_trigger_detail_events") or ""))
    cfg["danmu_trigger_play_events"] = ",".join(_parse_csv_tokens(cfg.get("danmu_trigger_play_events") or ""))
    cfg["danmu_trigger_progress_events"] = ",".join(_parse_csv_tokens(cfg.get("danmu_trigger_progress_events") or ""))

    tv_scope_raw = str(cfg.get("danmu_tv_download_scope") or "all_seasons").strip().lower()
    tv_scope_alias = {
        "all": "all_seasons",
        "all_seasons": "all_seasons",
        "series": "all_seasons",
        "full_series": "all_seasons",
        "current_season": "current_season",
        "season": "current_season",
        "single_episode": "single_episode",
        "episode": "single_episode",
    }
    cfg["danmu_tv_download_scope"] = tv_scope_alias.get(tv_scope_raw, "all_seasons")

    next_episode_enabled_raw = cfg.get("danmu_next_episode_enabled", False)
    if isinstance(next_episode_enabled_raw, str):
        cfg["danmu_next_episode_enabled"] = next_episode_enabled_raw.strip().lower() in ("1", "true", "yes", "on")
    else:
        cfg["danmu_next_episode_enabled"] = bool(next_episode_enabled_raw)

    try:
        next_episode_progress = int(cfg.get("danmu_next_episode_progress_percent", 85) or 85)
    except Exception:
        next_episode_progress = 85
    cfg["danmu_next_episode_progress_percent"] = max(1, min(next_episode_progress, 99))
    cfg["danmu_excluded_library_ids"] = ",".join(
        _parse_emby_library_ids(cfg.get("danmu_excluded_library_ids"))
    )
    return cfg


def _normalize_emby_role_localization_config(raw_cfg: Optional[dict], legacy_gap_cfg: Optional[dict] = None) -> dict:
    cfg = _default_emby_role_localization_config()
    if isinstance(legacy_gap_cfg, dict):
        legacy_map = {
            "role_localization_ai_base_url": "ai_base_url",
            "role_localization_ai_api_key": "ai_api_key",
            "role_localization_ai_model": "ai_model",
            "role_localization_max_items": "max_items",
        }
        for old_key, new_key in legacy_map.items():
            if old_key in legacy_gap_cfg:
                cfg[new_key] = legacy_gap_cfg.get(old_key)
    if isinstance(raw_cfg, dict):
        cfg.update(raw_cfg)

    cfg["ai_base_url"] = str(cfg.get("ai_base_url") or "").strip().rstrip("/")
    cfg["ai_api_key"] = str(cfg.get("ai_api_key") or "").strip()
    cfg["ai_model"] = str(cfg.get("ai_model") or "gpt-4o-mini").strip() or "gpt-4o-mini"
    try:
        ai_timeout_seconds = int(cfg.get("ai_timeout_seconds", 30) or 30)
    except Exception:
        ai_timeout_seconds = 30
    cfg["ai_timeout_seconds"] = max(5, min(ai_timeout_seconds, 180))
    try:
        ai_retry_times = int(cfg.get("ai_retry_times", 3) or 3)
    except Exception:
        ai_retry_times = 3
    cfg["ai_retry_times"] = max(0, min(ai_retry_times, 8))
    cfg["mode"] = _normalize_emby_role_localization_mode(cfg.get("mode"), default="incremental")
    english_role_strategy = str(cfg.get("english_role_strategy") or "keep").strip().lower()
    cfg["english_role_strategy"] = (
        english_role_strategy if english_role_strategy in ("keep", "ai_transliterate") else "keep"
    )
    role_prefix_mode = str(cfg.get("role_prefix_mode") or "with_prefix").strip().lower()
    cfg["role_prefix_mode"] = role_prefix_mode if role_prefix_mode in ("with_prefix", "none") else "with_prefix"
    cfg["auto_enabled"] = bool(cfg.get("auto_enabled", False))
    try:
        auto_interval_minutes = int(cfg.get("auto_interval_minutes", 5) or 5)
    except Exception:
        auto_interval_minutes = 5
    cfg["auto_interval_minutes"] = max(1, min(auto_interval_minutes, 24 * 60))
    try:
        auto_recent_limit = int(cfg.get("auto_recent_limit", 30) or 30)
    except Exception:
        auto_recent_limit = 30
    cfg["auto_recent_limit"] = max(5, min(auto_recent_limit, 200))
    cfg["auto_excluded_library_ids"] = ",".join(_parse_emby_library_ids(cfg.get("auto_excluded_library_ids")))
    skip_tls_raw = cfg.get("ai_skip_tls_verify", False)
    if isinstance(skip_tls_raw, str):
        cfg["ai_skip_tls_verify"] = skip_tls_raw.strip().lower() in ("1", "true", "yes", "on")
    else:
        cfg["ai_skip_tls_verify"] = bool(skip_tls_raw)
    raw_max_items = cfg.get("max_items", 0)
    if isinstance(raw_max_items, str):
        raw_max_items = raw_max_items.strip()
    try:
        max_items = int(raw_max_items) if raw_max_items not in (None, "") else 0
    except Exception:
        max_items = 0
    cfg["max_items"] = 0 if max_items <= 0 else max(1, min(max_items, 10000))
    try:
        item_delay_ms = int(cfg.get("item_delay_ms", 200) or 200)
    except Exception:
        item_delay_ms = 200
    cfg["item_delay_ms"] = max(0, min(item_delay_ms, 3000))
    return cfg


def _normalize_emby_subtitle_check_config(raw_cfg: Optional[dict]) -> dict:
    cfg = _default_emby_subtitle_check_config()
    if isinstance(raw_cfg, dict):
        cfg.update(raw_cfg)

    def _as_bool(value, default: bool = False) -> bool:
        if isinstance(value, str):
            token = value.strip().lower()
            if token in ("1", "true", "yes", "on"):
                return True
            if token in ("0", "false", "no", "off"):
                return False
        return bool(value) if value is not None else bool(default)

    def _as_int(value, default: int, min_value: int, max_value: int, *, zero_as_zero: bool = False) -> int:
        raw = value.strip() if isinstance(value, str) else value
        if raw in (None, ""):
            return default
        try:
            num = int(raw)
        except Exception:
            return default
        if zero_as_zero and num <= 0:
            return 0
        num = max(min_value, num)
        return min(num, max_value)

    cfg["enabled"] = _as_bool(cfg.get("enabled"), default=False)
    cfg["auto_download"] = _as_bool(cfg.get("auto_download"), default=True)
    cfg["prefer_perfect_match"] = _as_bool(cfg.get("prefer_perfect_match"), default=True)
    cfg["library_ids"] = ",".join(_parse_emby_library_ids(cfg.get("library_ids")))
    cfg["max_series"] = _as_int(cfg.get("max_series"), 0, 1, 5000, zero_as_zero=True)
    cfg["max_episodes_per_series"] = _as_int(cfg.get("max_episodes_per_series"), 0, 1, 10000, zero_as_zero=True)
    cfg["max_episodes_total"] = _as_int(cfg.get("max_episodes_total"), 3000, 1, 200000)
    cfg["request_timeout_seconds"] = _as_int(cfg.get("request_timeout_seconds"), 20, 5, 120)
    cfg["search_languages"] = ",".join(_parse_csv_tokens(cfg.get("search_languages") or "chi,zho,zh-CN,zh-TW,zh"))
    if not cfg["search_languages"]:
        cfg["search_languages"] = "chi,zho,zh-CN,zh-TW,zh"
    return cfg


def _parse_wxpusher_topic_ids(raw) -> list:
    result = []
    seen = set()
    for token in _parse_csv_tokens(raw):
        try:
            topic_id = int(str(token or "").strip())
        except Exception:
            continue
        if topic_id <= 0 or topic_id in seen:
            continue
        seen.add(topic_id)
        result.append(topic_id)
    return result


def _normalize_wxpusher_config(raw_cfg: Optional[dict]) -> dict:
    cfg = _default_wxpusher_config()
    if isinstance(raw_cfg, dict):
        cfg.update(raw_cfg)
    cfg["enabled"] = _parse_config_bool(cfg.get("enabled"), default=False)
    cfg["base_url"] = str(cfg.get("base_url") or "https://wxpusher.zjiecode.com").strip().rstrip("/")
    if not cfg["base_url"]:
        cfg["base_url"] = "https://wxpusher.zjiecode.com"
    cfg["app_token"] = str(cfg.get("app_token") or "").strip()
    cfg["uids"] = ",".join(_parse_csv_tokens(cfg.get("uids")))
    cfg["topic_ids"] = ",".join(str(v) for v in _parse_wxpusher_topic_ids(cfg.get("topic_ids")))
    try:
        timeout_seconds = int(cfg.get("timeout_seconds", 10) or 10)
    except Exception:
        timeout_seconds = 10
    cfg["timeout_seconds"] = max(3, min(timeout_seconds, 60))
    return cfg


def _normalize_emby_library_notify_config(raw_cfg: Optional[dict]) -> dict:
    cfg = _default_emby_library_notify_config()
    if isinstance(raw_cfg, dict):
        cfg.update(raw_cfg)
    cfg["enabled"] = _parse_config_bool(cfg.get("enabled"), default=False)
    cfg["startup_baseline_only"] = _parse_config_bool(cfg.get("startup_baseline_only"), default=True)
    try:
        interval_seconds = int(cfg.get("interval_seconds", 60) or 60)
    except Exception:
        interval_seconds = 60
    cfg["interval_seconds"] = max(15, min(interval_seconds, 3600))
    try:
        recent_limit = int(cfg.get("recent_limit", 50) or 50)
    except Exception:
        recent_limit = 50
    cfg["recent_limit"] = max(5, min(recent_limit, 200))
    try:
        group_delay = int(cfg.get("episode_group_delay_seconds", 300) or 0)
    except Exception:
        group_delay = 300
    cfg["episode_group_delay_seconds"] = max(0, min(group_delay, 3600))
    cfg["include_cover"] = _parse_config_bool(cfg.get("include_cover"), default=True)
    cfg["image_base_url"] = str(cfg.get("image_base_url") or "").strip().rstrip("/")
    cfg["library_ids"] = ",".join(_parse_emby_library_ids(cfg.get("library_ids")))
    allowed_types = {"Movie", "Episode", "Series"}
    normalized_types = []
    seen_types = set()
    for raw_type in _parse_csv_tokens(cfg.get("item_types") or "Movie,Episode"):
        item_type = str(raw_type or "").strip()
        canonical = next((candidate for candidate in allowed_types if candidate.lower() == item_type.lower()), "")
        if canonical and canonical not in seen_types:
            seen_types.add(canonical)
            normalized_types.append(canonical)
    if not normalized_types:
        normalized_types = ["Movie", "Episode"]
    cfg["item_types"] = ",".join(normalized_types)
    cfg["summary_prefix"] = str(cfg.get("summary_prefix") or "Emby 新入库").strip() or "Emby 新入库"
    return cfg


def _normalize_emby_role_localization_mode(mode_value, default: str = "incremental") -> str:
    fallback = str(default or "incremental").strip().lower()
    if fallback not in ("incremental", "full"):
        fallback = "incremental"
    mode = str(mode_value or "").strip().lower()
    return mode if mode in ("incremental", "full") else fallback


def _normalize_emby_duplicate_source_rules(raw, *, use_defaults: bool = True) -> list:
    default_rules = [
        {"label": "115", "path": "/CloudNAS/115open/"},
        {"label": "123", "path": "/CloudNAS/123云盘/"},
        {"label": "光鸭", "path": "/CloudNAS/guangya/"},
    ]
    if raw is None:
        candidates = default_rules if use_defaults else []
    elif isinstance(raw, str):
        candidates = []
        for line in raw.splitlines():
            text = str(line or "").strip()
            if not text:
                continue
            if "=" in text:
                label, path = text.split("=", 1)
            elif "|" in text:
                label, path = text.split("|", 1)
            else:
                label, path = text.rstrip("/").rsplit("/", 1) if "/" in text.rstrip("/") else (text, text)
            candidates.append({"label": label, "path": path})
    elif isinstance(raw, (list, tuple)):
        candidates = list(raw)
    else:
        candidates = []

    rules = []
    seen = set()
    for idx, item in enumerate(candidates):
        if isinstance(item, dict):
            label = str(item.get("label") or "").strip()
            path = str(item.get("path") or "").strip()
        elif isinstance(item, (list, tuple)) and len(item) >= 2:
            label = str(item[0] or "").strip()
            path = str(item[1] or "").strip()
        else:
            continue
        if not path:
            continue
        normalized_path = path.replace("\\", "/")
        if not normalized_path.endswith("/"):
            normalized_path += "/"
        key = normalized_path.lower()
        if key in seen:
            continue
        seen.add(key)
        rules.append({
            "label": label or f"来源 {idx + 1}",
            "path": normalized_path,
        })
    return rules


def _emby_duplicate_source_rules_text(rules) -> str:
    normalized = _normalize_emby_duplicate_source_rules(rules, use_defaults=False)
    return "\n".join(f"{rule['label']}={rule['path']}" for rule in normalized)


def _normalize_emby_poster_path_mappings(raw) -> list:
    if isinstance(raw, str):
        candidates = []
        for line in raw.splitlines():
            text = str(line or "").strip()
            if not text or text.startswith("#"):
                continue
            source = ""
            target = ""
            for separator in ("=>", "->", "|", "="):
                if separator in text:
                    source, target = text.split(separator, 1)
                    break
            candidates.append({"emby_path": source, "local_path": target})
    elif isinstance(raw, (list, tuple)):
        candidates = list(raw)
    elif isinstance(raw, dict):
        candidates = [
            {"emby_path": source, "local_path": target}
            for source, target in raw.items()
        ]
    else:
        candidates = []

    mappings = []
    seen = set()
    for item in candidates:
        if isinstance(item, dict):
            emby_path = str(
                item.get("emby_path")
                or item.get("source")
                or item.get("from")
                or ""
            ).strip()
            local_path = str(
                item.get("local_path")
                or item.get("target")
                or item.get("to")
                or ""
            ).strip()
        elif isinstance(item, (list, tuple)) and len(item) >= 2:
            emby_path = str(item[0] or "").strip()
            local_path = str(item[1] or "").strip()
        else:
            continue
        if not emby_path or not local_path:
            continue
        normalized_emby = emby_path.replace("\\", "/").rstrip("/") or "/"
        normalized_local = os.path.normpath(os.path.expanduser(local_path))
        key = normalized_emby.lower()
        if key in seen:
            continue
        seen.add(key)
        mappings.append({
            "emby_path": normalized_emby,
            "local_path": normalized_local,
        })
    mappings.sort(key=lambda item: len(item.get("emby_path") or ""), reverse=True)
    return mappings


def _emby_poster_path_mappings_text(mappings) -> str:
    normalized = _normalize_emby_poster_path_mappings(mappings)
    return "\n".join(
        f"{item['emby_path']} => {item['local_path']}"
        for item in normalized
    )


def _parse_emby_library_ids(raw) -> list:
    if raw is None:
        return []
    if isinstance(raw, (list, tuple, set)):
        items = [str(v or "") for v in raw]
    else:
        items = re.split(r"[\n,;，；]+", str(raw))
    result = []
    seen = set()
    for item in items:
        token = str(item or "").strip()
        if not token or token in seen:
            continue
        seen.add(token)
        result.append(token)
    return result


def _parse_emby_path_prefixes(raw) -> list:
    """解析 Emby 媒体路径白名单前缀（逗号/分号/换行分隔），空列表表示不过滤。"""
    return _parse_emby_library_ids(raw)


def _emby_episode_path_allowed(item, prefixes: list) -> bool:
    """配置了路径白名单时，只保留 Path 命中前缀的条目；Path 缺失的条目保守保留，
    避免 Emby 个别条目不带 Path 时被误判为缺失而触发重复下载。
    前缀不匹配时按最后一段目录名整段匹配，兼容 Emby 容器挂载根与本机不同。
    （实现统一在 drama_subscriptions._emby_path_allowed）"""
    return drama_subscriptions._emby_path_allowed(item, prefixes)


def _emby_filter_items_by_path_prefixes(items, prefixes: list) -> list:
    if not prefixes or not isinstance(items, list):
        return items if isinstance(items, list) else []
    return [item for item in items if _emby_episode_path_allowed(item, prefixes)]


def _parse_emby_gap_ignore_list(raw) -> dict:
    tokens = re.split(r"[\n,;]+", str(raw or ""))
    ignore_series_ids = set()
    ignore_series_titles = set()
    ignore_season_by_id = set()
    ignore_season_by_title = set()

    def _add_series_entry(entry: str) -> None:
        token = str(entry or "").strip()
        if not token:
            return
        ignore_series_ids.add(token.lower())
        norm_title = _normalize_title_for_match(token)
        if norm_title:
            ignore_series_titles.add(norm_title)

    def _add_season_entry(entry: str, seasons: list) -> None:
        token = str(entry or "").strip()
        if not token or not seasons:
            return
        sid_token = token.lower()
        norm_title = _normalize_title_for_match(token)
        for season in seasons:
            season_num = _coerce_season_int(season)
            if not season_num:
                continue
            season_label = f"S{season_num:02d}"
            ignore_season_by_id.add(f"{sid_token}:{season_label}")
            if norm_title:
                ignore_season_by_title.add(f"{norm_title}:{season_label}")

    for raw_token in tokens:
        token = str(raw_token or "").strip()
        if not token:
            continue

        token_base = token
        token_seasons = []

        for sep in (":", "：", "#", "|"):
            if sep not in token:
                continue
            left, right = token.split(sep, 1)
            parsed = _parse_season_input(right)
            if parsed:
                token_base = left.strip()
                token_seasons = parsed
                break

        if not token_seasons:
            match = re.match(
                r"^(.*?)\s+(S(?:eason)?\s*0*\d{1,2}|\d{1,2}|第\s*[一二三四五六七八九十百零两0-9]{1,3}\s*季)$",
                token,
                re.IGNORECASE,
            )
            if match:
                parsed = _parse_season_input(match.group(2))
                if parsed:
                    token_base = str(match.group(1) or "").strip()
                    token_seasons = parsed

        if token_seasons:
            _add_season_entry(token_base, token_seasons)
        else:
            _add_series_entry(token)

    return {
        "series_ids": ignore_series_ids,
        "series_titles": ignore_series_titles,
        "season_by_id": ignore_season_by_id,
        "season_by_title": ignore_season_by_title,
    }


def _emby_gap_ignore_match(ignore_rules: dict, series_id: str, title: str, season: int) -> bool:
    rules = ignore_rules if isinstance(ignore_rules, dict) else {}
    sid_token = str(series_id or "").strip().lower()
    title_token = _normalize_title_for_match(str(title or ""))
    season_num = _coerce_season_int(season) or 0
    season_label = f"S{season_num:02d}" if season_num > 0 else ""

    series_ids = rules.get("series_ids") if isinstance(rules.get("series_ids"), set) else set()
    series_titles = rules.get("series_titles") if isinstance(rules.get("series_titles"), set) else set()
    season_by_id = rules.get("season_by_id") if isinstance(rules.get("season_by_id"), set) else set()
    season_by_title = rules.get("season_by_title") if isinstance(rules.get("season_by_title"), set) else set()

    if sid_token and sid_token in series_ids:
        return True
    if title_token and title_token in series_titles:
        return True
    if season_label:
        if sid_token and f"{sid_token}:{season_label}" in season_by_id:
            return True
        if title_token and f"{title_token}:{season_label}" in season_by_title:
            return True
    return False


def _append_emby_gap_fill_log(lines) -> None:
    try:
        os.makedirs(LOG_DIR, exist_ok=True)
        with open(EMBY_GAP_FILL_LOG_FILE, 'a', encoding='utf-8') as f:
            for line in (lines or []):
                f.write(str(line).rstrip('\n') + '\n')
        _trim_business_log_file_if_needed(EMBY_GAP_FILL_LOG_FILE)
    except Exception:
        pass


def _cleanup_emby_gap_fill_state(data: dict) -> dict:
    cleaned = dict(data or {}) if isinstance(data, dict) else {}
    requested = cleaned.get("requested")
    normalized_requested = {}
    if isinstance(requested, dict):
        for key, raw_ts in requested.items():
            token = str(key or "").strip()
            if not token:
                continue
            try:
                ts = float(raw_ts)
            except Exception:
                continue
            if ts <= 0:
                continue
            normalized_requested[token] = ts
    if len(normalized_requested) > 4000:
        trimmed = sorted(normalized_requested.items(), key=lambda item: item[1], reverse=True)[:4000]
        normalized_requested = dict(trimmed)
    cleaned["requested"] = normalized_requested
    if not isinstance(cleaned.get("last_run"), dict):
        cleaned["last_run"] = {}
    return cleaned


def _load_emby_gap_fill_state_data() -> dict:
    if not os.path.exists(EMBY_GAP_FILL_STATE_FILE):
        return {"requested": {}, "last_run": {}}
    try:
        with open(EMBY_GAP_FILL_STATE_FILE, 'r', encoding='utf-8') as f:
            data = json.load(f)
    except Exception:
        return {"requested": {}, "last_run": {}}
    return _cleanup_emby_gap_fill_state(data)


def _save_emby_gap_fill_state_data(data: dict) -> None:
    normalized = _cleanup_emby_gap_fill_state(data)
    with _EMBY_GAP_FILL_STATE_LOCK:
        try:
            _atomic_write_json(EMBY_GAP_FILL_STATE_FILE, normalized, indent=2)
        except Exception:
            pass


def _parse_emby_datetime(raw) -> Optional[datetime.datetime]:
    text = str(raw or "").strip()
    if not text:
        return None
    try:
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        parsed = datetime.datetime.fromisoformat(text)
    except Exception:
        for fmt in ("%Y-%m-%dT%H:%M:%S.%fZ", "%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%d"):
            try:
                parsed = datetime.datetime.strptime(str(raw), fmt)
                break
            except Exception:
                parsed = None
        if parsed is None:
            return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=datetime.timezone.utc)
    return parsed.astimezone(datetime.timezone.utc)


def _extract_emby_missing_seasons(items: list, *, only_aired: bool = True) -> dict:
    season_counts = {}
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    explicit_missing_detected = False
    for item in (items or []):
        if not isinstance(item, dict):
            continue
        is_missing = item.get("IsMissing")
        location_type = str(item.get("LocationType") or "").strip().lower()
        # Some Emby/Jellyfin deployments may ignore IsMissing=true filter and return all episodes.
        # Only treat entries with explicit missing markers as real gaps.
        has_missing_marker = (is_missing is True) or (location_type in ("virtual", "missing"))
        if not has_missing_marker:
            continue
        explicit_missing_detected = True

        if only_aired:
            premiere = _parse_emby_datetime(item.get("PremiereDate"))
            # Unknown dates cannot prove the placeholder has aired.
            if not premiere or premiere > now_utc:
                continue

        season = _coerce_season_int(item.get("ParentIndexNumber"))
        if not season:
            season = _coerce_season_int(_extract_season_request(str(item.get("Name") or "")))
        if not season:
            continue
        season_counts[season] = int(season_counts.get(season, 0) or 0) + 1
    if not explicit_missing_detected:
        return {}
    return dict(sorted(season_counts.items(), key=lambda kv: kv[0]))


def _extract_emby_missing_seasons_by_index_gap(items: list, *, only_aired: bool = True) -> dict:
    """
    Fallback for deployments where IsMissing filter/marker is unavailable.
    Infer missing episodes by checking gaps in episode numbers per season.
    """
    seasons = {}
    future_by_season = {}
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    for item in (items or []):
        if not isinstance(item, dict):
            continue
        raw_season = item.get("ParentIndexNumber")
        # SyMedia excludes Emby Season 0 specials. Never infer a regular season
        # from an S00 item's title (for example a special named "第5季先导片").
        try:
            if raw_season not in (None, "") and int(raw_season) == 0:
                continue
        except (TypeError, ValueError):
            pass
        season = _coerce_season_int(raw_season)
        if not season:
            season = _coerce_season_int(_extract_season_request(str(item.get("Name") or "")))
        if not season:
            continue
        episode = _coerce_episode_int(item.get("IndexNumber"))
        if not episode:
            episode = _extract_episode_index_from_name(str(item.get("Name") or ""))
        if not episode:
            continue
        premiere = _parse_emby_datetime(item.get("PremiereDate"))
        is_future = bool(premiere and premiere > now_utc)
        if only_aired and is_future:
            future_by_season.setdefault(season, set()).add(episode)
            continue
        seasons.setdefault(season, set()).add(episode)

    season_counts = {}
    seen_seasons = sorted(seasons.keys())
    for season, episode_nums in seasons.items():
        if not episode_nums:
            continue
        start = min(episode_nums)
        end = max(episode_nums)
        missing = []
        if start > 1 and start <= 20:
            # Detect leading gaps like "missing E01" when first available episode starts at E02+.
            # Skip very large starts to avoid false positives when Emby uses absolute numbering.
            missing.extend(range(1, start))
        if end > start:
            missing.extend(sorted(set(range(start, end + 1)) - set(episode_nums)))
        if only_aired and missing:
            known_future = future_by_season.get(season) or set()
            if known_future:
                # If Emby has out-of-order premiere dates (e.g. E39/E40 aired while
                # E36-E38 are marked future), avoid treating known-future episodes
                # as current gaps.
                missing = [ep for ep in missing if ep not in known_future]
        if missing:
            season_counts[season] = len(missing)
    if seen_seasons:
        max_seen_season = max(seen_seasons)
        # Infer fully missing seasons in range [1, max_seen_season), e.g. only S08 exists => S01-S07 missing.
        for season in range(1, max_seen_season):
            if season not in seasons and season not in season_counts:
                season_counts[season] = 1
    return dict(sorted(season_counts.items(), key=lambda kv: kv[0]))


def _extract_emby_missing_seasons_from_season_items(items: list, *, only_aired: bool = True) -> dict:
    """
    Supplement missing-season detection using /Shows/{id}/Seasons.
    This helps when episode-level missing markers are absent (for example only S01 exists locally).
    """
    season_counts = {}
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    for item in (items or []):
        if not isinstance(item, dict):
            continue
        season = _coerce_season_int(item.get("IndexNumber"))
        if not season:
            season = _coerce_season_int(item.get("ParentIndexNumber"))
        if not season:
            season = _coerce_season_int(_extract_season_request(str(item.get("Name") or "")))
        if not season:
            continue

        if only_aired:
            premiere = _parse_emby_datetime(item.get("PremiereDate"))
            # Unknown season dates are validated by TMDB when available, not counted directly.
            if not premiere or premiere > now_utc:
                continue

        is_missing = item.get("IsMissing")
        location_type = str(item.get("LocationType") or "").strip().lower()
        has_missing_marker = (is_missing is True) or (location_type in ("virtual", "missing"))

        child_count = None
        child_count_raw = item.get("ChildCount")
        if child_count_raw not in (None, ""):
            try:
                child_count = int(child_count_raw)
            except Exception:
                child_count = None

        recursive_item_count = None
        recursive_item_count_raw = item.get("RecursiveItemCount")
        if recursive_item_count_raw not in (None, ""):
            try:
                recursive_item_count = int(recursive_item_count_raw)
            except Exception:
                recursive_item_count = None

        # Some deployments only expose complete-missing seasons via zero child counts.
        empty_season = (
            (child_count is not None and child_count <= 0) or
            (recursive_item_count is not None and recursive_item_count <= 0)
        )
        if not has_missing_marker and not empty_season:
            continue
        season_counts[season] = 1
    return dict(sorted(season_counts.items(), key=lambda kv: kv[0]))


def _normalize_episode_numbers(values) -> list:
    if values in (None, ""):
        return []
    raw_values = []
    if isinstance(values, str):
        text = str(values or "").strip()
        for part in re.split(r"[,，、\s]+", text):
            part = part.strip()
            if not part:
                continue
            range_match = re.match(r"^[Ee]?\s*(\d{1,4})\s*[-~至]\s*[Ee]?\s*(\d{1,4})$", part)
            if range_match:
                start = int(range_match.group(1))
                end = int(range_match.group(2))
                if 0 < start <= end <= 2000 and (end - start) <= 500:
                    raw_values.extend(range(start, end + 1))
                continue
            raw_values.append(part)
    elif isinstance(values, (list, tuple, set)):
        raw_values = list(values)
    else:
        raw_values = [values]

    episodes = []
    seen = set()
    for value in raw_values:
        episode = _coerce_episode_int(value)
        if not episode:
            episode = _extract_episode_index_from_name(str(value or ""))
        if not episode or episode <= 0 or episode > 2000 or episode in seen:
            continue
        seen.add(episode)
        episodes.append(episode)
    return sorted(episodes)


def _format_episode_number(number: int) -> str:
    try:
        num = int(number)
    except Exception:
        num = 0
    if num <= 0:
        return ""
    return f"E{num:02d}" if num < 100 else f"E{num}"


def _format_episode_numbers(values) -> str:
    episodes = _normalize_episode_numbers(values)
    if not episodes:
        return ""
    ranges = []
    start = prev = episodes[0]
    for episode in episodes[1:]:
        if episode == prev + 1:
            prev = episode
            continue
        ranges.append((start, prev))
        start = prev = episode
    ranges.append((start, prev))

    labels = []
    for start, end in ranges:
        if start == end:
            labels.append(_format_episode_number(start))
        else:
            labels.append(f"{_format_episode_number(start)}-{_format_episode_number(end)}")
    return "、".join(label for label in labels if label)


def _format_emby_missing_episode_detail(values, total_count: int = 0) -> str:
    episodes = _normalize_episode_numbers(values)
    label = _format_episode_numbers(episodes)
    try:
        total = max(0, int(total_count or 0))
    except Exception:
        total = 0
    unknown_count = max(0, total - len(episodes))
    if label and unknown_count:
        return f"{label}（另 {unknown_count} 集未知）"
    if label:
        return label
    if total > 0:
        return "未知"
    return ""


def _extract_emby_missing_episode_numbers(items: list, *, only_aired: bool = True) -> dict:
    episode_numbers = {}
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    explicit_missing_detected = False
    for item in (items or []):
        if not isinstance(item, dict):
            continue
        is_missing = item.get("IsMissing")
        location_type = str(item.get("LocationType") or "").strip().lower()
        has_missing_marker = (is_missing is True) or (location_type in ("virtual", "missing"))
        if not has_missing_marker:
            continue
        explicit_missing_detected = True
        if only_aired:
            premiere = _parse_emby_datetime(item.get("PremiereDate"))
            if not premiere or premiere > now_utc:
                continue
        season = _coerce_season_int(item.get("ParentIndexNumber"))
        if not season:
            season = _coerce_season_int(_extract_season_request(str(item.get("Name") or "")))
        episode = _coerce_episode_int(item.get("IndexNumber"))
        if not episode:
            episode = _extract_episode_index_from_name(str(item.get("Name") or ""))
        if not season or not episode:
            continue
        episode_numbers.setdefault(season, set()).add(episode)
    if not explicit_missing_detected:
        return {}
    return {season: sorted(nums) for season, nums in sorted(episode_numbers.items(), key=lambda kv: kv[0])}


def _extract_emby_missing_episode_numbers_by_index_gap(items: list, *, only_aired: bool = True) -> dict:
    seasons = {}
    future_by_season = {}
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    for item in (items or []):
        if not isinstance(item, dict):
            continue
        season = _coerce_season_int(item.get("ParentIndexNumber"))
        if not season:
            season = _coerce_season_int(_extract_season_request(str(item.get("Name") or "")))
        if not season:
            continue
        episode = _coerce_episode_int(item.get("IndexNumber"))
        if not episode:
            episode = _extract_episode_index_from_name(str(item.get("Name") or ""))
        if not episode:
            continue
        premiere = _parse_emby_datetime(item.get("PremiereDate"))
        is_future = bool(premiere and premiere > now_utc)
        if only_aired and is_future:
            future_by_season.setdefault(season, set()).add(episode)
            continue
        seasons.setdefault(season, set()).add(episode)

    missing_by_season = {}
    for season, episode_nums in seasons.items():
        if not episode_nums:
            continue
        start = min(episode_nums)
        end = max(episode_nums)
        missing = []
        if start > 1 and start <= 20:
            missing.extend(range(1, start))
        if end > start:
            missing.extend(sorted(set(range(start, end + 1)) - set(episode_nums)))
        if only_aired and missing:
            known_future = future_by_season.get(season) or set()
            if known_future:
                missing = [ep for ep in missing if ep not in known_future]
        if missing:
            missing_by_season[season] = _normalize_episode_numbers(missing)
    return dict(sorted(missing_by_season.items(), key=lambda kv: kv[0]))


def _extract_emby_missing_episode_numbers_from_index(items: list, *, only_aired: bool = True) -> dict:
    """Combine Emby virtual rows with gaps below each season's highest episode number."""
    present_by_season = {}
    missing_by_season = {}
    future_by_season = {}
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    for item in (items or []):
        if not isinstance(item, dict):
            continue
        raw_season = item.get("ParentIndexNumber")
        try:
            if raw_season not in (None, "") and int(raw_season) == 0:
                continue
        except (TypeError, ValueError):
            pass
        season = _coerce_season_int(raw_season)
        if not season:
            season = _coerce_season_int(_extract_season_request(str(item.get("Name") or "")))
        episode = _coerce_episode_int(item.get("IndexNumber"))
        if not episode:
            episode = _extract_episode_index_from_name(str(item.get("Name") or ""))
        if not season or not episode:
            continue
        premiere = _parse_emby_datetime(item.get("PremiereDate"))
        if only_aired and premiere and premiere > now_utc:
            future_by_season.setdefault(season, set()).add(episode)
            continue
        location_type = str(item.get("LocationType") or "").strip().lower()
        is_missing = item.get("IsMissing") is True or location_type in ("virtual", "missing")
        if is_missing:
            if not only_aired or (premiere and premiere <= now_utc):
                missing_by_season.setdefault(season, set()).add(episode)
            continue
        present_by_season.setdefault(season, set()).add(episode)

    for season in set(present_by_season) | set(missing_by_season):
        present = present_by_season.get(season) or set()
        missing = missing_by_season.setdefault(season, set())
        known = present | missing
        if not known:
            continue
        sorted_known = sorted(known)
        max_episode = sorted_known[-1]
        # A merged Emby Series can contain one stray absolute-numbered episode
        # under an otherwise normally numbered season (for example E01-E12 plus
        # E197 from another library root). Do not turn that isolated high segment
        # into hundreds of inferred gaps. Smaller gaps remain actionable.
        for previous, current in zip(sorted_known, sorted_known[1:]):
            if current - previous > 50:
                max_episode = previous
                missing = {number for number in missing if number <= max_episode}
                missing_by_season[season] = missing
                break
        min_present = min(present) if present else 0
        # SyMedia treats a season beginning at E10+ as absolute/continued
        # numbering and only reports internal holes, not E01..first-1.
        start_episode = 1 if (not present or min_present <= 9) else min_present
        inferred = set(range(start_episode, max_episode + 1)) - present
        inferred -= future_by_season.get(season) or set()
        missing.update(inferred)
    return {
        season: sorted(numbers)
        for season, numbers in sorted(missing_by_season.items(), key=lambda kv: kv[0])
        if numbers
    }


def _count_emby_present_episode_numbers_by_season(items: list, *, only_aired: bool = True) -> dict:
    season_numbers = {}
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    for item in (items or []):
        if not isinstance(item, dict):
            continue
        is_missing = item.get("IsMissing")
        location_type = str(item.get("LocationType") or "").strip().lower()
        if (is_missing is True) or (location_type in ("virtual", "missing")):
            continue
        if only_aired:
            premiere = _parse_emby_datetime(item.get("PremiereDate"))
            if premiere and premiere > now_utc:
                continue
        season = _coerce_season_int(item.get("ParentIndexNumber"))
        if not season:
            season = _coerce_season_int(_extract_season_request(str(item.get("Name") or "")))
        episode = _coerce_episode_int(item.get("IndexNumber"))
        if not episode:
            episode = _extract_episode_index_from_name(str(item.get("Name") or ""))
        if not season or not episode:
            continue
        season_numbers.setdefault(season, set()).add(episode)
    return {season: sorted(nums) for season, nums in sorted(season_numbers.items(), key=lambda kv: kv[0])}


def _tmdb_expected_episode_numbers_for_season(season_detail: Optional[dict], *, only_aired: bool = True) -> Optional[list]:
    if not isinstance(season_detail, dict):
        return None
    episodes = season_detail.get("episodes")
    if not isinstance(episodes, list):
        return None
    episode_list = [ep for ep in episodes if isinstance(ep, dict)]
    today = datetime.datetime.now(datetime.timezone.utc).date()
    has_known_air_date = False
    expected = []
    for ep in episode_list:
        episode_num = _coerce_episode_int(ep.get("episode_number"))
        if not episode_num:
            continue
        if not only_aired:
            expected.append(episode_num)
            continue
        air_date = _parse_tmdb_date(ep.get("air_date") or "")
        if air_date is not None:
            has_known_air_date = True
        if air_date and air_date <= today:
            expected.append(episode_num)
    if not only_aired:
        return _normalize_episode_numbers(expected)
    if has_known_air_date:
        return _normalize_episode_numbers(expected)
    season_air = _parse_tmdb_date(season_detail.get("air_date") or "")
    if season_air and season_air > today:
        return []
    return None


def _extract_emby_tmdb_id(series_item: dict) -> str:
    if not isinstance(series_item, dict):
        return ""
    provider_ids = series_item.get("ProviderIds")
    if not isinstance(provider_ids, dict):
        provider_ids = {}
    for key in ("Tmdb", "TMDB", "tmdb", "TheMovieDb", "TheMovieDB", "themoviedb"):
        val = provider_ids.get(key)
        token = str(val or "").strip()
        if token.isdigit():
            return token
    for key, val in provider_ids.items():
        if "tmdb" not in str(key or "").strip().lower():
            continue
        token = str(val or "").strip()
        if token.isdigit():
            return token
    return ""


def _detect_emby_missing_whole_seasons(
    items: list,
    tv_detail: Optional[dict],
    *,
    only_aired: bool = True,
    tmdb_api_key: str = "",
    tmdb_language: str = "zh-CN",
) -> Tuple[dict, dict]:
    """整季缺失检测（断档推断的盲区补盲）：

    Episode 索引断档推断只能发现"同季内有集号空洞"的缺集，发现不了整季缺失
    （Emby 里该季一集都没有、连季条目都不存在时没有任何锚点）。这里用 TMDB
    做锚点：TMDB 上存在且已开播的季，若 Emby Episode 索引里一集都没有，
    则整季记为缺失，缺集号取自 TMDB 季详情（only_aired 时只算已播出）。

    items 必须是该剧的"完整在库 Episode 索引"（批量索引路径），不能是
    "仅缺失条目"列表，否则会把所有季误判为整季缺失——调用方需保证这一点
    （仅 bulk_episode_index_used 时调用）。

    返回 ({season: 缺集数}, {season: [缺集号...]})。
    """
    if not isinstance(tv_detail, dict):
        return {}, {}
    seasons = tv_detail.get("seasons")
    if not isinstance(seasons, list) or not seasons:
        return {}, {}
    tv_id = tv_detail.get("id")
    today = datetime.datetime.now(datetime.timezone.utc).date()
    present_seasons = set()
    for item in (items or []):
        if not isinstance(item, dict):
            continue
        season_num = _coerce_season_int(item.get("ParentIndexNumber"))
        if season_num and 0 < season_num <= 99:
            present_seasons.add(season_num)
    missing_counts = {}
    missing_numbers = {}
    for season_entry in seasons:
        if not isinstance(season_entry, dict):
            continue
        season_num = _coerce_season_int(season_entry.get("season_number"))
        if not season_num or season_num <= 0 or season_num > 99:
            continue
        if season_num in present_seasons:
            continue
        try:
            episode_count = int(season_entry.get("episode_count") or 0)
        except Exception:
            episode_count = 0
        if episode_count <= 0:
            continue
        season_air = _parse_tmdb_date(season_entry.get("air_date") or "")
        if season_air is None or season_air > today:
            # 未开播（或开播日期未知）的季不算缺失
            continue
        season_detail = _tmdb_fetch_tv_season_detail(
            tmdb_api_key,
            str(tv_id or ""),
            season_num,
            language=tmdb_language,
        )
        expected_numbers = _tmdb_expected_episode_numbers_for_season(
            season_detail,
            only_aired=only_aired,
        )
        if not expected_numbers:
            # 季详情不可用或按播出状态没有应看集，宁可漏报不可误报
            continue
        missing_counts[season_num] = len(expected_numbers)
        missing_numbers[season_num] = list(expected_numbers)
    return missing_counts, missing_numbers


def _count_emby_present_episodes_by_season(items: list, *, only_aired: bool = True) -> dict:
    season_counts = {}
    seen = set()
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    for item in (items or []):
        if not isinstance(item, dict):
            continue
        is_missing = item.get("IsMissing")
        location_type = str(item.get("LocationType") or "").strip().lower()
        # Never count explicit virtual/missing placeholders as present episodes.
        if (is_missing is True) or (location_type in ("virtual", "missing")):
            continue
        if only_aired:
            premiere = _parse_emby_datetime(item.get("PremiereDate"))
            if premiere and premiere > now_utc:
                continue
        is_missing = item.get("IsMissing")
        location_type = str(item.get("LocationType") or "").strip().lower()
        if is_missing is True or location_type in ("virtual", "missing"):
            continue
        season = _coerce_season_int(item.get("ParentIndexNumber"))
        if not season:
            season = _coerce_season_int(_extract_season_request(str(item.get("Name") or "")))
        if not season:
            continue
        episode = _coerce_episode_int(item.get("IndexNumber"))
        if not episode:
            episode = _extract_episode_index_from_name(str(item.get("Name") or ""))
        if not episode:
            continue
        pair = (season, episode)
        if pair in seen:
            continue
        seen.add(pair)
        season_counts[season] = int(season_counts.get(season, 0) or 0) + 1
    return season_counts


def _refresh_gap_missing_cooldown_flags(missing_items, requested_map, cooldown_hours):
    """按实时 requested 状态重算缺失条目的冷却标记。

    调度器快照（last_missing_items）里的 cooldown_active 是扫描时刻计算的，
    「清除冷却」或冷却自然到期后快照不会自动更新，导致页面仍显示冷却中/隐藏。
    渲染前用最新的 state.requested 重算，保证取消冷却立即生效。
    """
    try:
        cooldown_seconds = max(0, int(cooldown_hours or 0)) * 3600
    except Exception:
        cooldown_seconds = 0
    now_ts = time.time()
    refreshed = []
    for entry in missing_items or []:
        if not isinstance(entry, dict):
            refreshed.append(entry)
            continue
        item = dict(entry)
        key = _extract_emby_gap_item_key(item)
        last_submit_ts = 0.0
        if key and isinstance(requested_map, dict):
            try:
                last_submit_ts = float(requested_map.get(key) or 0)
            except Exception:
                last_submit_ts = 0.0
        cooldown_active = cooldown_seconds > 0 and last_submit_ts > 0 and (now_ts - last_submit_ts) < cooldown_seconds
        item["cooldown_active"] = bool(cooldown_active)
        item["cooldown_remaining_hours"] = (
            round(max(0, cooldown_seconds - (now_ts - last_submit_ts)) / 3600, 1) if cooldown_active else 0
        )
        if last_submit_ts > 0:
            item["last_submitted_at"] = _format_scheduler_ts(last_submit_ts)
        refreshed.append(item)
    return refreshed


def _filter_visible_gap_missing_items(missing_items, show_cooldown: bool):
    """缺失列表可见性过滤：默认隐藏冷却中的条目（已提交成功、等下载整理），
    ?show_cooldown=1 时全部显示。返回 (可见条目, 隐藏的冷却条目数)。"""
    if show_cooldown:
        return list(missing_items or []), 0
    visible = []
    hidden = 0
    for entry in missing_items or []:
        if isinstance(entry, dict) and entry.get("cooldown_active"):
            hidden += 1
            continue
        visible.append(entry)
    return visible, hidden


def _build_emby_gap_key(series_id: str, season: int) -> str:
    sid = str(series_id or "").strip()
    return f"{sid}:S{int(season):02d}"


def _extract_emby_gap_item_key(item: dict) -> str:
    if not isinstance(item, dict):
        return ""
    sid = str(item.get("series_id") or "").strip()
    if not sid:
        return ""
    season_num = _coerce_season_int(item.get("season"))
    if not season_num:
        season_label = str(item.get("season_label") or "").strip()
        if season_label:
            m = re.search(r"(\d{1,2})", season_label)
            if m:
                season_num = _coerce_season_int(m.group(1))
    if not season_num:
        return ""
    return _build_emby_gap_key(sid, season_num)


def _prune_emby_gap_missing_items(missing_items: list, submitted_items: list) -> tuple[list, int]:
    missing_list = list(missing_items) if isinstance(missing_items, list) else []
    submitted_list = list(submitted_items) if isinstance(submitted_items, list) else []
    if not missing_list or not submitted_list:
        return missing_list, 0

    submitted_keys = set()
    for entry in submitted_list:
        key = _extract_emby_gap_item_key(entry)
        if key:
            submitted_keys.add(key)
    if not submitted_keys:
        return missing_list, 0

    pruned = []
    removed = 0
    for entry in missing_list:
        key = _extract_emby_gap_item_key(entry)
        if key and key in submitted_keys:
            removed += 1
            continue
        pruned.append(entry)
    return pruned, removed


def _remove_emby_gap_item_from_scheduler_state(series_id: str, season: int) -> int:
    sid = str(series_id or "").strip()
    season_num = _coerce_season_int(season) or 0
    if not sid or season_num <= 0:
        return 0
    current_state = get_emby_gap_fill_scheduler_state()
    missing_items_state = current_state.get("last_missing_items") if isinstance(current_state.get("last_missing_items"), list) else []
    next_missing_items, removed = _prune_emby_gap_missing_items(
        missing_items_state,
        [{"series_id": sid, "season": season_num}],
    )
    if removed > 0:
        _set_emby_gap_fill_scheduler_state(last_missing_items=next_missing_items)
    return removed


def _emby_request_json(*args, **kwargs):
    guard = ACTIVE_POSTER_GUARD.get()
    if guard:
        guard.pace('next_metadata_at', guard.policy['metadata_interval_seconds'])
    result = _emby_request_json_impl(*args, **kwargs)
    if guard:
        guard.inspect(result[2])
    return result


def _emby_request_json_impl(
    base_url: str,
    api_key: str,
    path: str,
    *,
    params: Optional[dict] = None,
    timeout: int = 20,
) -> Tuple[bool, Optional[object], str]:
    base = str(base_url or "").strip().rstrip("/")
    token = str(api_key or "").strip()
    normalized_path = "/" + str(path or "").strip().lstrip("/")
    if not base:
        return False, None, "Emby 地址为空"
    if not token:
        return False, None, "Emby API Key 为空"
    if normalized_path == "/":
        return False, None, "Emby 路径为空"

    candidate_paths = [normalized_path]
    if normalized_path.startswith("/emby/"):
        fallback = normalized_path[len("/emby"):]
        if fallback and fallback not in candidate_paths:
            candidate_paths.append(fallback)
    else:
        fallback = "/emby" + normalized_path
        if fallback not in candidate_paths:
            candidate_paths.append(fallback)

    base_params = dict(params or {})
    base_params.setdefault("api_key", token)
    headers = {
        "Accept": "application/json",
        "X-Emby-Token": token,
        "User-Agent": "tg-file-monitor/emby-gap-fill",
    }

    last_error = ""
    for idx, sub_path in enumerate(candidate_paths):
        url = f"{base}{sub_path}"
        try:
            resp = _requests_get(
                url,
                params=base_params,
                headers=headers,
                timeout=timeout,
                proxy_scope="service",
            )
        except Exception as e:
            last_error = f"{type(e).__name__}: {e}"
            continue

        status = int(getattr(resp, "status_code", 0) or 0)
        try:
            text = resp.content.decode("utf-8", errors="replace").strip()
        except Exception:
            text = (resp.text or "").strip()
        if status == 404 and idx == 0 and len(candidate_paths) > 1:
            last_error = "HTTP 404"
            continue
        if status >= 400:
            snippet = re.sub(r"\s+", " ", text)[:160]
            if snippet:
                return False, None, f"HTTP {status}: {snippet}"
            return False, None, f"HTTP {status}"
        try:
            payload = resp.json()
        except Exception:
            return False, None, "Emby 响应不是 JSON"
        if isinstance(payload, (dict, list)):
            return True, payload, ""
        return False, None, "Emby 响应格式异常"

    return False, None, last_error or "Emby 请求失败"


_EMBY_SHORT_CACHE = {}
_EMBY_SHORT_CACHE_LOCK = threading.Lock()


def _emby_cache_token_sig(api_key: str) -> str:
    token = str(api_key or "").strip()
    if not token:
        return ""
    return hashlib.sha1(token.encode("utf-8", errors="ignore")).hexdigest()[:12]


def _emby_ttl_cache_get(key, ttl_seconds: int):
    if ttl_seconds <= 0:
        return None
    now = time.time()
    with _EMBY_SHORT_CACHE_LOCK:
        entry = _EMBY_SHORT_CACHE.get(key)
        if not entry:
            return None
        created_at, value = entry
        if now - created_at > ttl_seconds:
            _EMBY_SHORT_CACHE.pop(key, None)
            return None
        return copy.deepcopy(value)


def _emby_ttl_cache_set(key, value) -> None:
    with _EMBY_SHORT_CACHE_LOCK:
        if len(_EMBY_SHORT_CACHE) > 256:
            oldest_keys = sorted(
                _EMBY_SHORT_CACHE,
                key=lambda item: _EMBY_SHORT_CACHE[item][0],
            )[:64]
            for old_key in oldest_keys:
                _EMBY_SHORT_CACHE.pop(old_key, None)
        _EMBY_SHORT_CACHE[key] = (time.time(), copy.deepcopy(value))


def _emby_request_json_cached(
    base_url: str,
    api_key: str,
    path: str,
    *,
    params: Optional[dict] = None,
    timeout: int = 20,
    ttl_seconds: int = 30,
) -> Tuple[bool, Optional[object], str]:
    base = str(base_url or "").strip().rstrip("/")
    normalized_path = "/" + str(path or "").strip().lstrip("/")
    try:
        params_sig = json.dumps(params or {}, sort_keys=True, ensure_ascii=False, default=str)
    except Exception:
        params_sig = repr(sorted((params or {}).items()))
    cache_key = ("emby-json", base, _emby_cache_token_sig(api_key), normalized_path, params_sig)
    cached = _emby_ttl_cache_get(cache_key, ttl_seconds)
    if cached is not None:
        return True, cached, ""
    ok, payload, err = _emby_request_json(
        base_url,
        api_key,
        path,
        params=params,
        timeout=timeout,
    )
    if ok and isinstance(payload, (dict, list)):
        _emby_ttl_cache_set(cache_key, payload)
    return ok, payload, err


def _emby_post_json(
    base_url: str,
    api_key: str,
    path: str,
    *,
    json_body: Optional[dict] = None,
    params: Optional[dict] = None,
    timeout: int = 25,
) -> Tuple[bool, Optional[object], str]:
    base = str(base_url or "").strip().rstrip("/")
    token = str(api_key or "").strip()
    normalized_path = "/" + str(path or "").strip().lstrip("/")
    if not base:
        return False, None, "Emby 地址为空"
    if not token:
        return False, None, "Emby API Key 为空"
    if normalized_path == "/":
        return False, None, "Emby 路径为空"

    candidate_paths = [normalized_path]
    if normalized_path.startswith("/emby/"):
        fallback = normalized_path[len("/emby"):]
        if fallback and fallback not in candidate_paths:
            candidate_paths.append(fallback)
    else:
        fallback = "/emby" + normalized_path
        if fallback not in candidate_paths:
            candidate_paths.append(fallback)

    base_params = dict(params or {})
    base_params.setdefault("api_key", token)
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "X-Emby-Token": token,
        "User-Agent": "tg-file-monitor/emby-role-localization",
    }

    last_error = ""
    for idx, sub_path in enumerate(candidate_paths):
        url = f"{base}{sub_path}"
        try:
            resp = _requests_post(
                url,
                params=base_params,
                headers=headers,
                json=json_body if isinstance(json_body, dict) else {},
                timeout=timeout,
                proxy_scope="service",
            )
        except Exception as e:
            last_error = f"{type(e).__name__}: {e}"
            continue

        status = int(getattr(resp, "status_code", 0) or 0)
        try:
            text = resp.content.decode("utf-8", errors="replace").strip()
        except Exception:
            text = (resp.text or "").strip()
        if status == 404 and idx == 0 and len(candidate_paths) > 1:
            last_error = "HTTP 404"
            continue
        if status >= 400:
            snippet = re.sub(r"\s+", " ", text)[:160]
            return False, None, f"HTTP {status}: {snippet}" if snippet else f"HTTP {status}"
        if not text:
            return True, {}, ""
        try:
            payload = resp.json()
        except Exception:
            return True, {}, ""
        return True, payload, ""

    return False, None, last_error or "Emby 写入失败"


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


def _contains_cjk(text: str) -> bool:
    return bool(_CJK_RE.search(str(text or "")))


def _contains_latin(text: str) -> bool:
    return bool(_LATIN_RE.search(str(text or "")))


def _strip_trailing_latin_alias(role_name: str) -> str:
    text = str(role_name or "").strip()
    if not text or not _contains_cjk(text):
        return text
    # Drop bracketed trailing Latin aliases like "(Siu-lung-noi)".
    text = re.sub(r"[（(]\s*[A-Za-z][A-Za-z0-9 .,'’`-]{0,60}\s*[）)]\s*$", "", text).strip()
    # Drop trailing Latin tails like "小龙女Siu-lung-noi" / "杨过 YeungKuo".
    text = re.sub(r"[\s:：\-_/|·]*[A-Za-z][A-Za-z0-9 .,'’`-]{0,60}$", "", text).strip()
    return text


def _strip_role_descriptive_prefix(role_name: str) -> str:
    text = str(role_name or "").strip()
    # Drop descriptive prefix fragments like "战功的冯石将"/"神秘的张三".
    # Keep only the tail role phrase when both sides are CJK chunks.
    for _ in range(2):
        trimmed = re.sub(r"^[\u3400-\u9fff·]{2,12}的(?=[\u3400-\u9fff·]{2,10}$)", "", text).strip()
        if trimmed == text:
            break
        text = trimmed
    return text


def _format_localized_emby_role_name(role_name: str, *, prefix_mode: str = "with_prefix") -> str:
    text = re.sub(r"\s+", " ", str(role_name or "")).strip()
    if not text or not _contains_cjk(text):
        return ""
    text = re.sub(r"^饰(?:演)?[\s:：-]*", "", text).strip()
    # Some overviews contain actor aliases like "梁咏琪饰"; drop trailing actor markers.
    text = re.sub(r"[\s:：-]*(?:饰演|饰)$", "", text).strip()
    text = _strip_trailing_latin_alias(text)
    text = _strip_role_descriptive_prefix(text)
    text = _strip_role_narrative_tail(text)
    if not text or not _contains_cjk(text):
        return ""
    mode = str(prefix_mode or "with_prefix").strip().lower()
    if mode == "none":
        return text
    return f"饰 {text}"


def _strip_emby_role_actor_prefix(role_name: str) -> str:
    text = re.sub(r"\s+", "", str(role_name or "")).strip()
    text = re.sub(r"^饰(?:演)?[\s:：-]*", "", text).strip()
    return re.sub(r"[\s:：-]*(?:饰演|饰)$", "", text).strip()


def _strip_role_narrative_tail(role_name: str) -> str:
    text = _strip_emby_role_actor_prefix(role_name)
    text = _strip_role_descriptive_prefix(text)
    text = re.sub(r"(?:就范|妥协|知道了?|发现|调查|绑架了?|开始|一直|秘密|公司|女儿)$", "", text).strip()
    narrative_split = re.match(
        r"^([\u3400-\u9fff][\u3400-\u9fff·]{1,7})(?:是个|是一|是|已|已经|在|并|却|对|把|将|被|让|使|令|因|为|与|和|及|但|而)",
        text,
    )
    if narrative_split:
        text = str(narrative_split.group(1) or "").strip()
    return text


def _localized_role_has_narrative_tail(role_name: str) -> bool:
    text = _strip_emby_role_actor_prefix(role_name)
    if not text or not _contains_cjk(text):
        return False
    cleaned = _strip_role_narrative_tail(text)
    return bool(cleaned and cleaned != text)


def _is_suspicious_cjk_role_name(role_name: str) -> bool:
    text = _strip_emby_role_actor_prefix(role_name)
    if not text or not _contains_cjk(text):
        return False
    token = re.sub(r"\s+", "", text).strip()
    if not token:
        return False
    if _contains_latin(token):
        return True
    # Alias-style role names (e.g. "瓦西里/刘玉虎") are commonly valid;
    # do not treat them as suspicious by length alone.
    if re.search(r"[/|]", token):
        return False
    if re.search(r"[，。！？；：,.!?;]", token):
        return True
    if re.search(r"(?:为了|试图|自己|这个|那个|开始|一直|知道|发现|绑架|公司|女儿|就范|妥协)", token):
        return True
    cleaned = _trim_overview_name_edges(token)
    if cleaned and cleaned != token and _looks_like_chinese_name(cleaned):
        return True
    if token[:1] in _OVERVIEW_NAME_BAD_PREFIX_CHARS or token[-1:] in _OVERVIEW_NAME_BAD_SUFFIX_CHARS:
        return True
    return False


def _is_generic_actor_role(role_name: str) -> bool:
    raw = str(role_name or "").strip()
    if not raw:
        return False
    text = _strip_emby_role_actor_prefix(raw)
    text = re.sub(r"\s+", "", text).strip().lower()
    if not text:
        return False
    generic_roles = {
        "演员", "男演员", "女演员", "主演", "配音", "声演", "出演", "嘉宾", "角色", "未知",
        "actor", "actress", "cast", "voice",
    }
    return text in generic_roles


def _is_low_quality_localized_role(role_name: str) -> bool:
    text = _strip_emby_role_actor_prefix(role_name)
    text = re.sub(r"\s+", "", str(text or "")).strip()
    if not text:
        return True
    if not _contains_cjk(text):
        return False
    if len(text) == 1:
        return True
    placeholder_words = {
        "演员", "角色", "未知", "某", "某人", "人员", "职员", "成员", "路人", "甲乙", "暂无",
        "员", "人", "甲", "乙", "丙", "丁", "戊", "己", "庚", "辛", "壬", "癸",
    }
    if text in placeholder_words:
        return True
    if re.fullmatch(r"[某甲乙丙丁戊己庚辛壬癸]+", text):
        return True
    return False


def _extract_douban_subject_id_from_item(item: dict) -> str:
    provider_ids = item.get("ProviderIds") if isinstance(item, dict) and isinstance(item.get("ProviderIds"), dict) else {}
    for key in ("Douban", "douban", "DouBan"):
        value = str(provider_ids.get(key) or "").strip()
        if re.fullmatch(r"\d{4,12}", value):
            return value
    for value in provider_ids.values():
        text = str(value or "")
        m = re.search(r"(?:movie\.douban\.com/subject/|douban:)(\d{4,12})", text, flags=re.IGNORECASE)
        if m:
            return m.group(1)
    return ""


def _normalize_douban_title_key(text: str) -> str:
    value = html.unescape(str(text or "")).strip().lower()
    if not value:
        return ""
    value = re.sub(r"[\s\-_/:：·•'\"“”‘’`~!@#$%^&*(){}\[\]<>?/\\|,.，。！？、；;]+", "", value)
    return value


def _extract_douban_year_value(value) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    m = re.search(r"(19|20)\d{2}", text)
    return m.group(0) if m else ""


def _douban_subject_suggest_score(row: dict, *, item_year: str = "", title_keys: Optional[list] = None, query_key: str = "") -> int:
    title_keys = [key for key in (title_keys or []) if key]
    row_title = str(row.get("title") or "").strip()
    row_sub_title = str(row.get("sub_title") or "").strip()
    candidate_keys = [
        _normalize_douban_title_key(row_title),
        _normalize_douban_title_key(row_sub_title),
    ]
    candidate_keys = [key for key in candidate_keys if key]
    score = 0

    for key in title_keys:
        if key in candidate_keys:
            score = max(score, 130)
        elif any(key and cand and (key in cand or cand in key) for cand in candidate_keys):
            score = max(score, 90)

    if query_key:
        if query_key in candidate_keys:
            score = max(score, 120)
        elif any(query_key and cand and (query_key in cand or cand in query_key) for cand in candidate_keys):
            score = max(score, 85)

    row_year = _extract_douban_year_value(row.get("year"))
    if item_year and row_year:
        if item_year == row_year:
            score += 30
        else:
            try:
                if abs(int(item_year) - int(row_year)) <= 1:
                    score += 8
            except Exception:
                pass
    elif item_year and not row_year:
        score -= 4

    if _contains_cjk(row_title):
        score += 3
    return score


def _search_douban_subject_id_by_title(
    query_title: str,
    *,
    item_year: str = "",
    title_keys: Optional[list] = None,
) -> Tuple[str, str]:
    query = str(query_title or "").strip()
    if not query:
        return "", "豆瓣自动检索缺少标题"
    cache_key = f"{_normalize_douban_title_key(query)}|{item_year}"
    with _DOUBAN_SUBJECT_SEARCH_CACHE_LOCK:
        cached = _DOUBAN_SUBJECT_SEARCH_CACHE.get(cache_key)
        if isinstance(cached, tuple) and len(cached) == 2:
            return str(cached[0] or ""), str(cached[1] or "")

    rate_limited_err = _douban_role_rate_limit_before_request()
    if rate_limited_err:
        return "", rate_limited_err

    url = "https://movie.douban.com/j/subject_suggest"
    headers = {
        "Accept": "application/json,text/plain,*/*",
        "Accept-Language": "zh-CN,zh;q=0.9",
        "Referer": "https://movie.douban.com/",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) tg-file-monitor/emby-role-localization",
    }
    try:
        resp = _requests_get(
            url,
            params={"q": query},
            timeout=20,
            headers=headers,
            proxy_scope="service",
        )
    except Exception as e:
        err = f"{type(e).__name__}: {e}"
        _douban_role_record_request_result(err=err)
        return "", err

    status = int(getattr(resp, "status_code", 0) or 0)
    text = str(resp.text or "")
    if status >= 400:
        _douban_role_record_request_result(status_code=status)
        return "", f"豆瓣检索 HTTP {status}"
    if re.search(r"(验证码|异常请求|forbidden|captcha|sec\.douban\.com)", text, flags=re.I):
        err = "豆瓣检索疑似风控页面"
        _douban_role_record_request_result(status_code=403, err=err)
        return "", err

    try:
        payload = resp.json()
    except Exception:
        _douban_role_record_request_result(status_code=200, err="豆瓣检索返回非JSON")
        return "", "豆瓣检索返回非 JSON"
    if not isinstance(payload, list):
        _douban_role_record_request_result(status_code=200, err="豆瓣检索响应格式异常")
        return "", "豆瓣检索响应格式异常"

    keys = [key for key in (title_keys or []) if key]
    if not keys:
        keys = [_normalize_douban_title_key(query)]
    query_key = _normalize_douban_title_key(query)
    best_score = -10_000
    best_id = ""
    for row in payload[:20]:
        if not isinstance(row, dict):
            continue
        row_id = str(row.get("id") or "").strip()
        if not re.fullmatch(r"\d{4,12}", row_id):
            continue
        score = _douban_subject_suggest_score(
            row,
            item_year=item_year,
            title_keys=keys,
            query_key=query_key,
        )
        if score > best_score:
            best_score = score
            best_id = row_id

    if best_id and best_score >= 80:
        result = (best_id, "")
        _douban_role_record_request_result(status_code=200)
        with _DOUBAN_SUBJECT_SEARCH_CACHE_LOCK:
            _DOUBAN_SUBJECT_SEARCH_CACHE[cache_key] = result
            if len(_DOUBAN_SUBJECT_SEARCH_CACHE) > 1024:
                _DOUBAN_SUBJECT_SEARCH_CACHE.clear()
                _DOUBAN_SUBJECT_SEARCH_CACHE[cache_key] = result
        return result

    err = "豆瓣自动检索未命中"
    _douban_role_record_request_result(status_code=200, err=err)
    with _DOUBAN_SUBJECT_SEARCH_CACHE_LOCK:
        _DOUBAN_SUBJECT_SEARCH_CACHE[cache_key] = ("", err)
        if len(_DOUBAN_SUBJECT_SEARCH_CACHE) > 1024:
            _DOUBAN_SUBJECT_SEARCH_CACHE.clear()
            _DOUBAN_SUBJECT_SEARCH_CACHE[cache_key] = ("", err)
    return "", err


def _resolve_douban_subject_id_from_item(item: dict) -> Tuple[str, str]:
    if not isinstance(item, dict):
        return "", "豆瓣自动检索缺少条目"
    subject_id = _extract_douban_subject_id_from_item(item)
    if subject_id:
        return subject_id, ""
    title_candidates = []
    for key in ("Name", "OriginalTitle"):
        value = str(item.get(key) or "").strip()
        if value and value not in title_candidates:
            title_candidates.append(value)
    if not title_candidates:
        return "", "豆瓣自动检索缺少标题"
    item_year = _extract_douban_year_value(item.get("ProductionYear"))
    title_keys = [_normalize_douban_title_key(v) for v in title_candidates]
    title_keys = [v for v in title_keys if v]
    last_err = ""
    for title in title_candidates[:2]:
        sid, err = _search_douban_subject_id_by_title(
            title,
            item_year=item_year,
            title_keys=title_keys,
        )
        if sid:
            return sid, ""
        if err:
            last_err = err
    return "", (last_err or "豆瓣自动检索未命中")


def _normalize_douban_role_text(role: str) -> str:
    text = html.unescape(str(role or ""))
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"\s+", " ", text).strip(" \t\r\n/，,。；;")
    # Prefer explicit "(饰 XXX)" fragment when bilingual labels like
    # "演员 Actor (饰 顾维钧)" are present.
    decorated_match = re.search(r"[（(]\s*饰(?:演)?\s*([^()（）]{1,40})\s*[）)]", text)
    if decorated_match:
        text = str(decorated_match.group(1) or "").strip()
    else:
        text = re.sub(r"^饰(?:演)?[\s:：-]*", "", text).strip()
        if not text:
            return ""
        # Remove common role labels before extracting final role phrase.
        text = re.sub(
            r"^(?:演员|主演|配音|声演|出演|嘉宾|角色|cast|actor|actress|voice|director|编剧|导演)[\s:：-]*",
            "",
            text,
            flags=re.I,
        ).strip()
        direct_match = re.search(r"(?:饰|饰演)\s*([^\s,，。；;()（）]{1,40})", text)
        if direct_match:
            text = str(direct_match.group(1) or "").strip()
        else:
            text = re.sub(r"[\s　]*(?:（.*?）|\(.*?\))$", "", text).strip()
    if not text or not _contains_cjk(text):
        return ""
    generic_roles = {
        "演员", "主演", "配音", "声演", "出演", "嘉宾", "自己", "本人", "角色", "未知",
        "actor", "actress", "cast", "voice", "director",
    }
    if not text or text in generic_roles:
        return ""
    text = _strip_trailing_latin_alias(text)
    text = _strip_role_descriptive_prefix(text)
    text = _strip_role_narrative_tail(text)
    if not text or not _contains_cjk(text):
        return ""
    if len(re.sub(r"\s+", "", text)) > 40:
        return ""
    return text


def _normalize_douban_person_key(name: str) -> str:
    text = html.unescape(str(name or ""))
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    if _contains_cjk(text):
        cjk_only = re.sub(r"[^\u3400-\u9fff·・]", "", text)
        if cjk_only:
            text = cjk_only
    text = re.sub(r"\s+", "", text).strip().lower()
    return re.sub(r"[·・.'’`-]+", "", text)


def _extract_douban_celebrity_roles_from_html(html_text: str) -> dict:
    text = str(html_text or "")
    if not text:
        return {}
    roles = {}

    blocks = re.findall(r"<li\b[^>]*class=[\"'][^\"']*celebrity[^\"']*[\"'][^>]*>(.*?)</li>", text, flags=re.I | re.S)
    if not blocks:
        blocks = re.findall(r"<div\b[^>]*class=[\"'][^\"']*celebrity[^\"']*[\"'][^>]*>(.*?)</div>", text, flags=re.I | re.S)
    for block in blocks:
        names = []
        for m in re.finditer(r"<a\b[^>]*(?:title=[\"']([^\"']+)[\"'])?[^>]*>(.*?)</a>", block, flags=re.I | re.S):
            title = (m.group(1) or "").strip()
            body = re.sub(r"<[^>]+>", " ", m.group(2) or "")
            for value in (title, body):
                value = html.unescape(re.sub(r"\s+", " ", value)).strip()
                if value and value not in names:
                    names.append(value)
        if not names:
            continue
        role = ""
        role_match = re.search(r"class=[\"'][^\"']*role[^\"']*[\"'][^>]*(?:title=[\"']([^\"']+)[\"'])?[^>]*>(.*?)<", block, flags=re.I | re.S)
        if role_match:
            role = role_match.group(1) or role_match.group(2) or ""
        role = _normalize_douban_role_text(role)
        if not role:
            continue
        for name in names:
            key = _normalize_douban_person_key(name)
            if key:
                roles.setdefault(key, role)
    return roles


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


def _extract_douban_sec_challenge_fields(html_text: str) -> Optional[dict]:
    text = str(html_text or "")
    if not text:
        return None
    tok_match = re.search(r'id="tok"[^>]*value="([^"]+)"', text, flags=re.I)
    cha_match = re.search(r'id="cha"[^>]*value="([^"]+)"', text, flags=re.I)
    red_match = re.search(r'id="red"[^>]*value="([^"]+)"', text, flags=re.I)
    if not tok_match or not cha_match:
        return None
    difficulty = 4
    diff_match = re.search(r"process\(\s*data\s*,\s*difficulty\s*=\s*(\d+)\s*\)", text, flags=re.I)
    if diff_match:
        try:
            difficulty = int(diff_match.group(1))
        except Exception:
            difficulty = 4
    return {
        "tok": str(tok_match.group(1) or "").strip(),
        "cha": str(cha_match.group(1) or "").strip(),
        "red": str((red_match.group(1) if red_match else "") or "").strip(),
        "difficulty": max(1, min(difficulty, 6)),
    }


def _looks_like_douban_sec_challenge_page(html_text: str) -> bool:
    text = str(html_text or "")
    if not text:
        return False
    fields = _extract_douban_sec_challenge_fields(text)
    if not fields:
        return False
    markers = (
        'id="sec"',
        "crypto.subtle.digest",
        "requestSubmit()",
        "sec.douban.com/c",
    )
    compact = text.lower()
    return any(marker.lower() in compact for marker in markers)


def _solve_douban_sec_challenge_nonce(challenge: str, difficulty: int = 4, max_nonce: int = 2_000_000) -> str:
    cha = str(challenge or "").strip()
    if not cha:
        return ""
    try:
        diff = int(difficulty or 4)
    except Exception:
        diff = 4
    diff = max(1, min(diff, 6))
    try:
        nonce_cap = int(max_nonce or 2_000_000)
    except Exception:
        nonce_cap = 2_000_000
    nonce_cap = max(10_000, min(nonce_cap, 10_000_000))
    target = "0" * diff
    for nonce in range(1, nonce_cap + 1):
        digest = hashlib.sha512(f"{cha}{nonce}".encode("utf-8")).hexdigest()
        if digest.startswith(target):
            return str(nonce)
    return ""


def _fetch_douban_html_with_sec_solver(url: str, headers: dict, timeout: int = 20) -> Tuple[str, str, int]:
    request_headers = dict(headers or {})
    proxies = _build_requests_proxies(None, "service")
    req_kwargs = {
        "headers": request_headers,
        "timeout": timeout,
        "allow_redirects": True,
    }
    if proxies:
        req_kwargs["proxies"] = proxies
    with requests.Session() as session:
        resp = session.get(url, **req_kwargs)
        status = int(getattr(resp, "status_code", 0) or 0)
        html_text = str(resp.text or "")
        if not _looks_like_douban_sec_challenge_page(html_text):
            return html_text, "", status

        fields = _extract_douban_sec_challenge_fields(html_text)
        if not fields:
            return html_text, "豆瓣安全校验页解析失败", status
        nonce = _solve_douban_sec_challenge_nonce(fields.get("cha"), difficulty=int(fields.get("difficulty") or 4))
        if not nonce:
            return html_text, "豆瓣安全校验计算失败", status

        base_url = str(resp.url or url)
        post_url = urljoin(base_url, "/c")
        payload = {
            "tok": fields.get("tok") or "",
            "cha": fields.get("cha") or "",
            "sol": nonce,
            "red": fields.get("red") or url,
        }
        post_resp = session.post(post_url, data=payload, **req_kwargs)
        solved_html = str(post_resp.text or "")
        solved_status = int(getattr(post_resp, "status_code", 0) or 0)
        if _looks_like_douban_sec_challenge_page(solved_html):
            red_url = str(fields.get("red") or url).strip()
            if red_url:
                final_resp = session.get(red_url, **req_kwargs)
                solved_html = str(final_resp.text or "")
                solved_status = int(getattr(final_resp, "status_code", 0) or 0)
        if _looks_like_douban_sec_challenge_page(solved_html):
            return solved_html, "豆瓣安全校验未通过", solved_status
        return solved_html, "", solved_status


def _fetch_douban_celebrity_roles(subject_id: str) -> Tuple[dict, str]:
    sid = str(subject_id or "").strip()
    if not sid:
        return {}, ""
    with _DOUBAN_ROLE_CACHE_LOCK:
        cached = _DOUBAN_ROLE_CACHE.get(sid)
        if isinstance(cached, tuple) and len(cached) == 2:
            return cached
    rate_limited_err = _douban_role_rate_limit_before_request()
    if rate_limited_err:
        return {}, rate_limited_err
    url = f"https://movie.douban.com/subject/{sid}/celebrities"
    headers = {
        "Accept": "text/html,application/xhtml+xml",
        "Accept-Language": "zh-CN,zh;q=0.9",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) tg-file-monitor/emby-role-localization",
    }
    try:
        html_text, sec_err, status = _fetch_douban_html_with_sec_solver(url, headers, timeout=20)
    except Exception as e:
        err = f"{type(e).__name__}: {e}"
        _douban_role_record_request_result(err=err)
        return {}, err
    if status >= 400:
        _douban_role_record_request_result(status_code=status)
        return {}, f"HTTP {status}"
    roles = _extract_douban_celebrity_roles_from_html(html_text)
    risk_page = (
        _looks_like_douban_sec_challenge_page(html_text)
        or re.search(r"(验证码|异常请求|登录|forbidden|captcha|sec\.douban\.com)", html_text or "", flags=re.I)
    )
    if not roles and (sec_err or risk_page):
        err = sec_err or "豆瓣疑似风控页面"
        _douban_role_record_request_result(status_code=403, err=err)
        return {}, err
    if not roles:
        err = "豆瓣页面未返回演员表"
        _douban_role_record_request_result(status_code=200, err=err)
        return {}, err
    _douban_role_record_request_result(status_code=status)
    result = (roles, "")
    with _DOUBAN_ROLE_CACHE_LOCK:
        _DOUBAN_ROLE_CACHE[sid] = result
        # 有界化：value 是整个演员表 dict，单条较大，上限收紧到 512。
        if len(_DOUBAN_ROLE_CACHE) > 512:
            _DOUBAN_ROLE_CACHE.clear()
            _DOUBAN_ROLE_CACHE[sid] = result
    return result


def _match_douban_roles_to_emby_candidates(item: dict, candidates: list) -> Tuple[dict, str, str]:
    subject_id, subject_err = _resolve_douban_subject_id_from_item(item)
    if not subject_id or not candidates:
        return {}, subject_id, subject_err
    role_by_person, err = _fetch_douban_celebrity_roles(subject_id)
    if not role_by_person:
        return {}, subject_id, err
    matched = {}
    for candidate in candidates:
        if not isinstance(candidate, dict):
            continue
        person_key = _normalize_douban_person_key(candidate.get("person") or "")
        if not person_key:
            continue
        zh = role_by_person.get(person_key)
        if not zh:
            continue
        try:
            idx = int(candidate.get("index"))
        except Exception:
            continue
        matched[idx] = zh
    return matched, subject_id, ""


def _emby_role_localization_state(**updates) -> dict:
    with _EMBY_ROLE_LOCALIZATION_LOCK:
        if updates:
            _EMBY_ROLE_LOCALIZATION_STATE.update(updates)
            _EMBY_ROLE_LOCALIZATION_STATE["updated_at"] = time.time()
        return copy.deepcopy(_EMBY_ROLE_LOCALIZATION_STATE)


def get_emby_role_localization_state() -> dict:
    return _emby_role_localization_state()


def _emby_subtitle_check_state(**updates) -> dict:
    with _EMBY_SUBTITLE_CHECK_LOCK:
        if updates:
            _EMBY_SUBTITLE_CHECK_STATE.update(updates)
            _EMBY_SUBTITLE_CHECK_STATE["updated_at"] = time.time()
        state = copy.deepcopy(_EMBY_SUBTITLE_CHECK_STATE)
    state["series_reports"] = (state.get("series_reports") or [])[:200]
    state["episode_reports"] = (state.get("episode_reports") or [])[:300]
    return state


def _stop_emby_subtitle_check() -> bool:
    state = _emby_subtitle_check_state()
    running = bool(state.get("running"))
    if running:
        _EMBY_SUBTITLE_CHECK_STOP_EVENT.set()
        _emby_subtitle_check_state(
            last_status="stopping",
            last_message="正在停止字幕检查，当前条目完成后会退出...",
        )
        _append_emby_manage_log([
            _emby_manage_log_line("WARN", "subtitle_check", "用户请求停止字幕检查")
        ])
    else:
        _EMBY_SUBTITLE_CHECK_STOP_EVENT.clear()
    return running


def _raise_if_emby_subtitle_check_cancelled() -> None:
    if _EMBY_SUBTITLE_CHECK_STOP_EVENT.is_set():
        raise EmbyTaskCancelled("用户已停止字幕检查")


def _stop_emby_role_localization() -> bool:
    state = _emby_role_localization_state()
    running = bool(state.get("running"))
    if running:
        _EMBY_ROLE_LOCALIZATION_STOP_EVENT.set()
        _emby_role_localization_state(
            last_status="stopping",
            last_message="正在停止角色中文化，当前请求完成后会退出...",
        )
        _append_emby_manage_log([
            _emby_manage_log_line("WARN", "role_localization", "用户请求停止角色中文化")
        ])
    else:
        _EMBY_ROLE_LOCALIZATION_STOP_EVENT.clear()
    return running


def _raise_if_emby_role_localization_cancelled() -> None:
    if _EMBY_ROLE_LOCALIZATION_STOP_EVENT.is_set():
        raise EmbyTaskCancelled("用户已停止角色中文化")


def _load_emby_role_localization_auto_state_data() -> dict:
    default = {
        "seen_item_ids": [],
        "last_seen_date_created": "",
        "updated_at": 0,
    }
    try:
        if not os.path.exists(EMBY_ROLE_LOCALIZATION_AUTO_STATE_FILE):
            return default
        with open(EMBY_ROLE_LOCALIZATION_AUTO_STATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return default
        seen = data.get("seen_item_ids")
        if not isinstance(seen, list):
            seen = []
        cleaned_seen = []
        seen_set = set()
        for raw in seen:
            item_id = str(raw or "").strip()
            if item_id and item_id not in seen_set:
                cleaned_seen.append(item_id)
                seen_set.add(item_id)
        return {
            "seen_item_ids": cleaned_seen[:1000],
            "last_seen_date_created": str(data.get("last_seen_date_created") or "").strip(),
            "updated_at": float(data.get("updated_at") or 0),
        }
    except Exception:
        return default


def _save_emby_role_localization_auto_state_data(data: dict) -> None:
    try:
        os.makedirs(CONFIG_DIR, exist_ok=True)
        seen = []
        seen_set = set()
        for raw in (data or {}).get("seen_item_ids") or []:
            item_id = str(raw or "").strip()
            if item_id and item_id not in seen_set:
                seen.append(item_id)
                seen_set.add(item_id)
        payload = {
            "seen_item_ids": seen[:1000],
            "last_seen_date_created": str((data or {}).get("last_seen_date_created") or "").strip(),
            "updated_at": time.time(),
        }
        with open(EMBY_ROLE_LOCALIZATION_AUTO_STATE_FILE, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
    except Exception as exc:
        app.logger.warning("[EmbyRole] 保存自动汉化状态失败: %s", exc)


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


def _normalize_emby_role_localization_failure_entry(raw: dict) -> Optional[dict]:
    if not isinstance(raw, dict):
        return None
    item_id = str(raw.get("item_id") or raw.get("Id") or "").strip()
    if not item_id:
        return None

    def _compact(value, limit: int = 300) -> str:
        text = re.sub(r"\s+", " ", str(value or "")).strip()
        return text[:limit]

    try:
        failure_count = int(raw.get("failure_count") or 0)
    except Exception:
        failure_count = 0
    try:
        candidates = int(raw.get("candidates") or 0)
    except Exception:
        candidates = 0

    return {
        "item_id": item_id,
        "title": _compact(raw.get("title") or raw.get("Name") or "", 160),
        "year": _compact(raw.get("year") or raw.get("ProductionYear") or "", 16),
        "media_type": _compact(raw.get("media_type") or raw.get("Type") or "", 32),
        "original_title": _compact(raw.get("original_title") or raw.get("OriginalTitle") or "", 160),
        "err": _compact(raw.get("err") or raw.get("error") or "", 500),
        "sample_roles": _compact(raw.get("sample_roles") or "", 300),
        "mode": _normalize_emby_role_localization_mode(raw.get("mode"), default="incremental"),
        "trigger": _compact(raw.get("trigger") or "", 64),
        "candidates": max(0, candidates),
        "failure_count": max(1, failure_count),
        "first_failed_at": _compact(raw.get("first_failed_at") or raw.get("failed_at") or "", 32),
        "last_failed_at": _compact(raw.get("last_failed_at") or raw.get("failed_at") or "", 32),
    }


def _load_emby_role_localization_failure_data() -> dict:
    default = {"items": [], "updated_at": 0}
    try:
        if not os.path.exists(EMBY_ROLE_LOCALIZATION_FAILURES_FILE):
            return default
        with open(EMBY_ROLE_LOCALIZATION_FAILURES_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, list):
            raw_items = data
        elif isinstance(data, dict):
            raw_items = data.get("items") if isinstance(data.get("items"), list) else []
        else:
            return default

        items = []
        seen = set()
        for raw in raw_items:
            entry = _normalize_emby_role_localization_failure_entry(raw)
            if not entry or entry["item_id"] in seen:
                continue
            seen.add(entry["item_id"])
            items.append(entry)
        items.sort(key=lambda item: str(item.get("last_failed_at") or ""), reverse=True)
        return {"items": items[:500], "updated_at": float((data or {}).get("updated_at") or 0) if isinstance(data, dict) else 0}
    except Exception:
        return default


def _save_emby_role_localization_failure_data(data: dict) -> None:
    try:
        items = []
        seen = set()
        for raw in (data or {}).get("items") or []:
            entry = _normalize_emby_role_localization_failure_entry(raw)
            if not entry or entry["item_id"] in seen:
                continue
            seen.add(entry["item_id"])
            items.append(entry)
        items.sort(key=lambda item: str(item.get("last_failed_at") or ""), reverse=True)
        payload = {"items": items[:500], "updated_at": time.time()}
        _atomic_write_json(EMBY_ROLE_LOCALIZATION_FAILURES_FILE, payload, indent=2)
    except Exception:
        pass


def get_emby_role_localization_failure_items(limit: int = 100) -> list:
    try:
        max_items = int(limit or 100)
    except Exception:
        max_items = 100
    max_items = max(1, min(max_items, 500))
    with _EMBY_ROLE_LOCALIZATION_FAILURES_LOCK:
        data = _load_emby_role_localization_failure_data()
        return copy.deepcopy((data.get("items") or [])[:max_items])


def _upsert_emby_role_localization_failure(entry: dict) -> None:
    normalized = _normalize_emby_role_localization_failure_entry(entry)
    if not normalized:
        return
    now_str = _format_scheduler_ts(time.time())
    normalized["last_failed_at"] = now_str
    with _EMBY_ROLE_LOCALIZATION_FAILURES_LOCK:
        data = _load_emby_role_localization_failure_data()
        items_by_id = {
            str(item.get("item_id") or ""): item
            for item in (data.get("items") or [])
            if str(item.get("item_id") or "")
        }
        previous = items_by_id.get(normalized["item_id"]) or {}
        normalized["first_failed_at"] = str(previous.get("first_failed_at") or now_str)
        try:
            previous_count = int(previous.get("failure_count") or 0)
        except Exception:
            previous_count = 0
        normalized["failure_count"] = previous_count + 1
        items_by_id[normalized["item_id"]] = normalized
        _save_emby_role_localization_failure_data({"items": list(items_by_id.values())})


def _remove_emby_role_localization_failures(item_ids: list) -> int:
    remove_ids = {
        str(item_id or "").strip()
        for item_id in (item_ids or [])
        if str(item_id or "").strip()
    }
    if not remove_ids:
        return 0
    with _EMBY_ROLE_LOCALIZATION_FAILURES_LOCK:
        data = _load_emby_role_localization_failure_data()
        before = len(data.get("items") or [])
        kept = [item for item in (data.get("items") or []) if str(item.get("item_id") or "") not in remove_ids]
        removed = before - len(kept)
        if removed:
            _save_emby_role_localization_failure_data({"items": kept})
        return removed


def _clear_emby_role_localization_failures() -> int:
    with _EMBY_ROLE_LOCALIZATION_FAILURES_LOCK:
        data = _load_emby_role_localization_failure_data()
        count = len(data.get("items") or [])
        _save_emby_role_localization_failure_data({"items": []})
        return count


def _resolve_role_localization_ai_config(role_cfg: dict) -> dict:
    base_url = (
        str(role_cfg.get("ai_base_url") or "").strip().rstrip("/")
        or str(os.environ.get("OPENAI_BASE_URL") or "").strip().rstrip("/")
        or "https://api.openai.com/v1"
    )
    try:
        timeout_seconds = int(role_cfg.get("ai_timeout_seconds", 30) or 30)
    except Exception:
        timeout_seconds = 30
    timeout_seconds = max(5, min(timeout_seconds, 180))
    try:
        retry_times = int(role_cfg.get("ai_retry_times", 3) or 3)
    except Exception:
        retry_times = 3
    retry_times = max(0, min(retry_times, 8))
    return {
        "base_url": base_url,
        "api_key": (
            str(role_cfg.get("ai_api_key") or "").strip()
            or str(os.environ.get("OPENAI_API_KEY") or "").strip()
        ),
        "model": (
            str(role_cfg.get("ai_model") or "").strip()
            or str(os.environ.get("OPENAI_MODEL") or "").strip()
            or "gpt-4o-mini"
        ),
        "timeout_seconds": timeout_seconds,
        "retry_times": retry_times,
        "skip_tls_verify": bool(role_cfg.get("ai_skip_tls_verify", False)),
    }


def _extract_json_object_from_text(text: str) -> Optional[dict]:
    raw = str(text or "").strip()
    if not raw:
        return None
    if raw.startswith("```"):
        raw = re.sub(r"^```(?:json)?\s*", "", raw, flags=re.IGNORECASE)
        raw = re.sub(r"\s*```$", "", raw)
    try:
        data = json.loads(raw)
        return data if isinstance(data, dict) else None
    except Exception:
        pass
    start = raw.find("{")
    end = raw.rfind("}")
    if start >= 0 and end > start:
        try:
            data = json.loads(raw[start:end + 1])
            return data if isinstance(data, dict) else None
        except Exception:
            return None
    return None


def _extract_role_name_candidates_from_overview(overview: str) -> list:
    text = str(overview or "").strip()
    if not text:
        return []
    candidates = []
    seen = set()

    def _add(value: str) -> None:
        token = re.sub(r"\s+", "", str(value or "")).strip("，。！？、；：:,.!?;（）()《》“”\"'[]【】")
        if re.match(r"^(?:了|的|他|她|太|不|可|这个|那个)", token):
            return
        token = re.sub(r"^(?:为了|为|通过|逼迫|迫使|让|使|令|调查|发现|知道|开始|一直|最终)+", "", token)
        token = re.sub(r"(?:就范|妥协|知道了?|发现|调查|绑架了?|开始|一直|秘密|公司|女儿)$", "", token)
        token = _strip_role_descriptive_prefix(token)
        if not token or token in seen:
            return
        if len(token) < 2 or len(token) > 8:
            return
        if not _contains_cjk(token):
            return
        generic_words = {
            "故事", "电影", "影片", "讲述", "一个", "一位", "一名", "为了", "因为", "于是", "他们",
            "她们", "学校", "老师", "学生", "校长", "小镇", "众人", "一场", "生活", "命运",
            "演员", "主演", "配角", "角色", "导演", "编剧", "制片", "嘉宾", "本人", "自己",
        }
        if token in generic_words:
            return
        seen.add(token)
        candidates.append(token)

    # Prefer explicitly named terms in Chinese punctuation.
    for m in re.finditer(r"[《“\"'「『（(]([\u3400-\u9fff][\u3400-\u9fff·]{1,7})[》”\"'」』）)]", text):
        _add(m.group(1))

    # Common compact Chinese names/role names that appear around relationship verbs.
    patterns = [
        r"(?:为了|为)?(?:逼迫|迫使|通过|让|使|令)([\u3400-\u9fff][\u3400-\u9fff·]{1,5})(?:就范|妥协|知道|发现)",
        r"(?:饰演|扮演|角色|名叫|化名|叫做|叫|成为|与|和)([\u3400-\u9fff][\u3400-\u9fff·]{1,5})",
        r"([\u3400-\u9fff][\u3400-\u9fff·]{1,5})(?:知道了?|就范|妥协)",
        r"([\u3400-\u9fff][\u3400-\u9fff·]{1,5})(?:老师|校长|先生|女士|夫人|姑娘|小姐|兄弟|父亲|母亲|一角)",
        r"([\u3400-\u9fff]{2,4})(?:、|，|和|与|及)",
    ]
    for pattern in patterns:
        for m in re.finditer(pattern, text):
            _add(m.group(1))

    # Fallback: short CJK chunks, keeping order and a modest cap.
    for m in re.finditer(r"[\u3400-\u9fff][\u3400-\u9fff·]{1,5}", text):
        _add(m.group(0))
        if len(candidates) >= 30:
            break
    return candidates[:30]


_COMMON_CHINESE_SURNAMES = set(
    "赵钱孙李周吴郑王冯陈褚卫蒋沈韩杨朱秦尤许何吕施张孔曹严华金魏陶姜"
    "戚谢邹喻柏水窦章云苏潘葛范彭郎鲁韦昌马苗凤花方俞任袁柳酆鲍史唐费"
    "廉岑薛雷贺倪汤滕殷罗毕郝邬安常乐于时傅皮卞齐康伍余元卜顾孟平黄和"
    "穆萧尹姚邵湛汪祁毛禹狄米贝明臧计伏成戴谈宋茅庞熊纪舒屈项祝董梁杜"
    "阮蓝闵席季麻强贾路娄危江童颜郭梅盛林刁钟徐邱骆高夏蔡田樊胡凌霍虞"
    "万支柯昝管卢莫经房裘缪干解应宗丁宣贲邓郁单杭洪包诸左石崔吉钮龚程"
    "嵇邢滑裴陆荣翁荀羊於惠甄曲家封芮羿储靳汲邴糜松井段富巫乌焦巴弓牧"
    "隗山谷车侯宓蓬全郗班仰秋仲伊宫宁仇栾暴甘钭厉戎祖武符刘景詹束龙叶"
    "司韶郜黎蓟薄印宿白怀蒲台从鄂索咸籍赖卓蔺屠乔阴郁胥能苍双闻莘党翟"
    "谭贡劳逄姬申扶堵冉宰郦雍璩桑桂濮牛寿通边扈燕冀郏浦尚农温别庄晏柴"
    "瞿阎充慕连茹习宦艾鱼容向古易慎戈廖庾终暨居衡步都耿满弘匡国文寇广"
    "禄阙东欧殳沃利蔚越夔隆师巩厍聂晁勾敖融冷辛阚那简饶空曾毋沙乜养鞠"
    "须丰巢关蒯相查后荆红游竺权逯盖益桓公"
)
_COMPOUND_CHINESE_SURNAMES = {
    "欧阳", "司马", "上官", "诸葛", "东方", "皇甫", "尉迟", "公孙",
    "慕容", "司徒", "令狐", "宇文", "长孙", "独孤", "南宫", "夏侯",
    "闻人", "轩辕", "仲孙", "司空", "端木",
}
_OVERVIEW_NAME_BAD_PREFIX_CHARS = set("矿律警医师工员者老小大阿该这那其本此骗哄逼")
_OVERVIEW_NAME_BAD_SUFFIX_CHARS = set("为了着过把将在于和与及并却而的地得呢吗啊吧呀么他她它你我咱自已们人试图")


def _normalize_latin_role_key(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", str(text or "").lower())


def _candidate_chinese_pinyin_keys(text: str) -> set:
    try:
        from .pinyin_lite import candidate_pinyin_keys
    except ImportError:
        from pinyin_lite import candidate_pinyin_keys
    return candidate_pinyin_keys(text)


def _looks_like_chinese_name(text: str) -> bool:
    token = re.sub(r"\s+", "", str(text or "")).strip()
    if not token or not _contains_cjk(token):
        return False
    token = re.sub(r"[^\u3400-\u9fff·]", "", token)
    if not token or len(token) < 2 or len(token) > 6:
        return False
    if token[:1] in _OVERVIEW_NAME_BAD_PREFIX_CHARS:
        return False
    if token[-1:] in _OVERVIEW_NAME_BAD_SUFFIX_CHARS:
        return False
    if len(token) >= 3 and token[:2] in _COMPOUND_CHINESE_SURNAMES:
        return True
    return token[:1] in _COMMON_CHINESE_SURNAMES


def _trim_overview_name_edges(text: str) -> str:
    token = re.sub(r"\s+", "", str(text or "")).strip()
    token = re.sub(r"[^\u3400-\u9fff·]", "", token)
    if not token:
        return ""
    while len(token) > 2 and token[:1] in _OVERVIEW_NAME_BAD_PREFIX_CHARS:
        token = token[1:]
    while len(token) > 2 and token[-1:] in _OVERVIEW_NAME_BAD_SUFFIX_CHARS:
        token = token[:-1]
    return token


def _extract_name_like_fragments(text: str) -> list:
    token = _trim_overview_name_edges(text)
    if not token:
        return []
    candidates = []
    seen = set()

    def _push(value: str) -> None:
        v = _trim_overview_name_edges(value)
        if not v or v in seen:
            return
        if _looks_like_chinese_name(v):
            seen.add(v)
            candidates.append(v)

    _push(token)
    for part in re.split(r"[的之]", token):
        _push(part)

    # Sliding fragments help recover names from noisy phrases like "矿工张保民为".
    max_len = len(token)
    for i in range(max_len):
        for size in (4, 3, 2):
            if i + size > max_len:
                continue
            frag = token[i:i + size]
            _push(frag)
    return candidates


def _overview_name_quality_score(text: str) -> int:
    token = _trim_overview_name_edges(text)
    if not token:
        return -10
    score = 0
    length = len(token)
    if _looks_like_chinese_name(token):
        score += 6
    if length == 3:
        score += 3
    elif length in (2, 4):
        score += 2
    elif length > 4:
        score -= (length - 4) * 2
    if token[:1] in _OVERVIEW_NAME_BAD_PREFIX_CHARS:
        score -= 4
    if token[-1:] in _OVERVIEW_NAME_BAD_SUFFIX_CHARS:
        score -= 4
    return score


def _sanitize_overview_matched_name(text: str) -> str:
    fragments = _extract_name_like_fragments(text)
    if fragments:
        return max(fragments, key=_overview_name_quality_score)
    token = _trim_overview_name_edges(text)
    if _looks_like_chinese_name(token):
        return token
    return ""


def _match_roles_from_overview_candidates(roles: list, overview_candidates: list) -> dict:
    if not roles or not overview_candidates:
        return {}
    candidate_pairs = []
    for candidate in overview_candidates:
        value = str(candidate or "").strip()
        if not value:
            continue
        fragments = _extract_name_like_fragments(value)
        if not fragments:
            cleaned = _trim_overview_name_edges(value)
            if _looks_like_chinese_name(cleaned):
                fragments = [cleaned]
        for frag in fragments:
            for key in _candidate_chinese_pinyin_keys(frag):
                candidate_pairs.append((key, frag))

    matched = {}
    for role in roles:
        if not isinstance(role, dict):
            continue
        role_text = str(role.get("role") or "").strip()
        role_key = _normalize_latin_role_key(role_text)
        if not role_key:
            continue
        exact_values = [value for key, value in candidate_pairs if key == role_key]
        zh = ""
        if exact_values:
            zh = max(exact_values, key=_overview_name_quality_score)
        if zh and len(re.sub(r"\s+", "", zh)) <= 2:
            for key, value in candidate_pairs:
                if len(value) > len(zh) and len(key) >= 5 and key.endswith(role_key):
                    zh = value
                    break
        if not zh:
            # Some sources include spaces or punctuation around aliases; compare by containment only for long keys.
            containment_values = []
            for key, value in candidate_pairs:
                if len(key) >= 5 and (role_key in key or key in role_key):
                    containment_values.append((key, value))
            if containment_values:
                zh = max(
                    containment_values,
                    key=lambda kv: (
                        _overview_name_quality_score(kv[1]),
                        -abs(len(kv[0]) - len(role_key)),
                        -len(kv[0]),
                    ),
                )[1]
        zh = _sanitize_overview_matched_name(zh)
        if not zh:
            continue
        try:
            idx = int(role.get("index"))
        except Exception:
            continue
        matched[idx] = zh
    return matched


def _correct_cjk_role_from_overview_candidates(role_name: str, overview_candidates: list) -> str:
    base = _strip_role_narrative_tail(role_name)
    if _localized_role_has_narrative_tail(role_name) or _is_suspicious_cjk_role_name(role_name):
        base = _sanitize_overview_matched_name(base) or base
    if not base or not _contains_cjk(base):
        return ""
    best = ""
    exact = ""
    for candidate in overview_candidates or []:
        value = str(candidate or "").strip()
        if not value or not _contains_cjk(value):
            continue
        if value == base:
            exact = value
            continue
        if base in value and len(value) > len(best):
            best = value
    return best or exact or base


class _RoleLocalizationAIJSONResponse:
    def __init__(self, data: dict, status_code: int = 200):
        self.status_code = status_code
        self._data = data if isinstance(data, dict) else {}
        self.text = json.dumps(self._data, ensure_ascii=False)

    def json(self) -> dict:
        return self._data


def _role_localization_ai_requires_stream(status_code: int, text: str) -> bool:
    if int(status_code or 0) not in (400, 422):
        return False
    normalized = re.sub(r"\s+", " ", str(text or "").lower())
    return (
        "requires streaming requests" in normalized
        or ("stream: true" in normalized and "streaming" in normalized)
        or ("stream=true" in normalized and "streaming" in normalized)
    )


def _role_localization_ai_content_to_text(value) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    if isinstance(value, list):
        parts = []
        for item in value:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict):
                parts.append(str(item.get("text") or item.get("content") or ""))
        return "".join(parts)
    if isinstance(value, dict):
        return str(value.get("text") or value.get("content") or "")
    return str(value)


def _decode_role_localization_ai_stream_line(raw_line) -> str:
    if isinstance(raw_line, bytes):
        return raw_line.decode("utf-8", "replace")
    text = str(raw_line or "")
    # Some gateways omit charset on text/event-stream, so requests may decode
    # UTF-8 bytes as latin-1 before we see the line. Repair that mojibake.
    if text and any(marker in text for marker in ("Ã", "Â", "ä", "å", "æ", "ç", "è", "é")):
        try:
            repaired = text.encode("latin1").decode("utf-8")
            if _contains_cjk(repaired):
                return repaired
        except Exception:
            pass
    return text


def _parse_role_localization_ai_stream_response(resp) -> Tuple[dict, str]:
    chunks = []
    saw_event = False
    for raw_line in resp.iter_lines(decode_unicode=False):
        if not raw_line:
            continue
        line = _decode_role_localization_ai_stream_line(raw_line).strip()
        if not line or line.startswith(":") or line.startswith("event:"):
            continue
        if line.startswith("data:"):
            line = line[5:].strip()
        if not line:
            continue
        if line == "[DONE]":
            break
        try:
            data = json.loads(line)
        except Exception:
            continue
        if not isinstance(data, dict):
            continue
        saw_event = True
        err = data.get("error")
        if isinstance(err, dict):
            return {}, str(err.get("message") or err)
        if err:
            return {}, str(err)
        choices = data.get("choices")
        if isinstance(choices, list):
            for choice in choices:
                if not isinstance(choice, dict):
                    continue
                delta = choice.get("delta")
                if isinstance(delta, dict):
                    content = _role_localization_ai_content_to_text(delta.get("content"))
                    if content:
                        chunks.append(content)
                    continue
                message = choice.get("message")
                if isinstance(message, dict):
                    content = _role_localization_ai_content_to_text(message.get("content"))
                    if content:
                        chunks.append(content)
        else:
            content = _role_localization_ai_content_to_text(data.get("content") or data.get("response"))
            if content:
                chunks.append(content)
    content = "".join(chunks).strip()
    if not content:
        return {}, "AI 流式响应为空" if saw_event else "AI 流式响应未返回有效事件"
    return {"choices": [{"message": {"content": content}}]}, ""


def _is_tls_certificate_error(exc: Exception) -> bool:
    """True for TLS/证书 verification failures, which never recover by retrying."""
    raw = f"{type(exc).__name__}: {exc}".lower()
    return any(marker in raw for marker in (
        "certificate_verify_failed",
        "self signed certificate",
        "self-signed certificate",
        "unable to get local issuer certificate",
        "certificate has expired",
        "hostname mismatch",
        "doesn't match",
        "does not match",
    ))


def _post_role_localization_ai_request(
    url: str,
    headers: dict,
    payload: dict,
    *,
    timeout_seconds: int = 30,
    retry_times: int = 3,
    skip_tls_verify: bool = False,
    progress_cb: Optional[Callable[[dict], None]] = None,
) -> Tuple[Optional[requests.Response], str]:
    def _emit_progress(phase: str, **fields) -> None:
        if not callable(progress_cb):
            return
        event = {"phase": phase}
        event.update(fields)
        try:
            progress_cb(event)
        except Exception:
            return

    request_payload = payload
    request_headers = dict(headers or {})
    skip_tls_verify = bool(skip_tls_verify)
    if skip_tls_verify:
        try:
            import urllib3

            urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
        except Exception:
            pass
    try:
        timeout_seconds = int(timeout_seconds or 30)
    except Exception:
        timeout_seconds = 30
    timeout_seconds = max(5, min(timeout_seconds, 180))
    try:
        retry_times = int(retry_times or 0)
    except Exception:
        retry_times = 3
    retry_times = max(0, min(retry_times, 8))
    max_attempts = 1 + retry_times
    transient_statuses = {408, 409, 425, 429, 500, 502, 503, 504}
    last_err = ""
    response_format_fallback_used = False
    stream_fallback_used = False
    stream_mode = False

    attempt = 1
    while attempt <= max_attempts:
        _emit_progress(
            "attempt",
            attempt=attempt,
            max_attempts=max_attempts,
            timeout_seconds=timeout_seconds,
        )
        try:
            request_kwargs = {
                "headers": request_headers,
                "json": request_payload,
                "timeout": timeout_seconds,
                "proxy_scope": "service",
            }
            if skip_tls_verify:
                request_kwargs["verify"] = False
            if stream_mode:
                request_kwargs["stream"] = True
            resp = _requests_post(
                url,
                **request_kwargs,
            )
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as e:
            last_err = f"{type(e).__name__}: {e}"
            if _is_tls_certificate_error(e):
                # A self-signed / untrusted certificate never recovers by retrying.
                _emit_progress(
                    "fatal",
                    attempt=attempt,
                    max_attempts=max_attempts,
                    err=last_err,
                    cert_error=True,
                )
                if skip_tls_verify:
                    return None, f"AI 接口 TLS 证书校验失败（已尝试跳过校验）：{last_err}"
                return None, (
                    "AI 接口 TLS 证书校验失败（疑似自签证书，重试无效）。"
                    "请在「角色中文化」设置里勾选「忽略 AI 接口证书校验」后重试，"
                    f"或为该接口配置受信任证书。原始错误：{last_err}"
                )
            wait_seconds = min(2 * attempt, 5)
            _emit_progress(
                "retry",
                attempt=attempt,
                max_attempts=max_attempts,
                timeout_seconds=timeout_seconds,
                wait_seconds=wait_seconds,
                err=last_err,
            )
            attempt += 1
            if attempt <= max_attempts:
                time.sleep(wait_seconds)
            continue
        except Exception as e:
            _emit_progress("fatal", attempt=attempt, max_attempts=max_attempts, err=f"{type(e).__name__}: {e}")
            return None, f"{type(e).__name__}: {e}"

        status = int(getattr(resp, "status_code", 0) or 0)
        if stream_mode and status < 400:
            try:
                data, stream_err = _parse_role_localization_ai_stream_response(resp)
            except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as e:
                last_err = f"{type(e).__name__}: {e}"
                wait_seconds = min(2 * attempt, 5)
                _emit_progress(
                    "retry",
                    attempt=attempt,
                    max_attempts=max_attempts,
                    timeout_seconds=timeout_seconds,
                    wait_seconds=wait_seconds,
                    err=last_err,
                )
                attempt += 1
                if attempt <= max_attempts:
                    time.sleep(wait_seconds)
                continue
            except Exception as e:
                _emit_progress("fatal", attempt=attempt, max_attempts=max_attempts, err=f"{type(e).__name__}: {e}")
                return None, f"{type(e).__name__}: {e}"
            if stream_err:
                _emit_progress("failed", max_attempts=max_attempts, err=stream_err)
                return None, stream_err
            _emit_progress("success", attempt=attempt, max_attempts=max_attempts, status_code=status, stream=True)
            return _RoleLocalizationAIJSONResponse(data), ""

        text = (resp.text or "").strip()
        if status in (400, 422) and "response_format" in text and not response_format_fallback_used:
            fallback_payload = dict(payload)
            fallback_payload.pop("response_format", None)
            if stream_mode:
                fallback_payload["stream"] = True
            request_payload = fallback_payload
            response_format_fallback_used = True
            _emit_progress("response_format_fallback", attempt=attempt, max_attempts=max_attempts)
            attempt = 1
            continue
        if _role_localization_ai_requires_stream(status, text) and not stream_fallback_used:
            stream_payload = dict(request_payload)
            stream_payload["stream"] = True
            stream_headers = dict(request_headers)
            stream_headers["Accept"] = "text/event-stream"
            request_payload = stream_payload
            request_headers = stream_headers
            stream_fallback_used = True
            stream_mode = True
            try:
                resp.close()
            except Exception:
                pass
            _emit_progress("stream_fallback", attempt=attempt, max_attempts=max_attempts)
            attempt = 1
            continue
        if status in transient_statuses:
            snippet = re.sub(r"\s+", " ", text)[:160]
            last_err = f"AI HTTP {status}: {snippet}"
            wait_seconds = min(2 * attempt, 5)
            _emit_progress(
                "retry",
                attempt=attempt,
                max_attempts=max_attempts,
                timeout_seconds=timeout_seconds,
                wait_seconds=wait_seconds,
                status_code=status,
                err=last_err,
            )
            attempt += 1
            if attempt <= max_attempts:
                time.sleep(wait_seconds)
            continue
        _emit_progress("success", attempt=attempt, max_attempts=max_attempts, status_code=status)
        return resp, ""

    _emit_progress("failed", max_attempts=max_attempts, err=last_err)
    return None, f"{last_err}（已重试 {retry_times} 次）" if last_err else f"AI 请求失败（已重试 {retry_times} 次）"


def _ai_translate_emby_roles(
    ai_cfg: dict,
    title: str,
    year: str,
    media_type: str,
    roles: list,
    *,
    original_title: str = "",
    overview: str = "",
    english_role_strategy: str = "keep",
    progress_cb: Optional[Callable[[dict], None]] = None,
) -> Tuple[dict, str]:
    api_key = str((ai_cfg or {}).get("api_key") or "").strip()
    base_url = str((ai_cfg or {}).get("base_url") or "").strip().rstrip("/")
    model = str((ai_cfg or {}).get("model") or "gpt-4o-mini").strip()
    try:
        timeout_seconds = int((ai_cfg or {}).get("timeout_seconds") or 30)
    except Exception:
        timeout_seconds = 30
    timeout_seconds = max(5, min(timeout_seconds, 180))
    try:
        retry_times = int((ai_cfg or {}).get("retry_times") or 3)
    except Exception:
        retry_times = 3
    retry_times = max(0, min(retry_times, 8))
    if not api_key:
        return {}, "AI API Key 为空"
    if not base_url:
        return {}, "AI Base URL 为空"
    if not roles:
        return {}, ""
    english_strategy = str(english_role_strategy or "keep").strip().lower()
    enforce_transliteration = english_strategy == "ai_transliterate"

    overview_role_candidates = _extract_role_name_candidates_from_overview(overview)
    system_prompt = (
        "你是影视元数据中文本地化助手。任务是把 Emby 演员表里的角色名本地化为简体中文。"
        "必须优先从剧情简介中的中文人名、称谓或角色名里选择最匹配的中文角色名；"
        "简介中有匹配项时，直接使用简介原文，不要自行音译或改写。"
        "只有简介找不到可信匹配时，才把英文角色名翻译，或把汉语拼音角色名根据影片标题、简介和演员名还原为中文姓名。"
        "例如 Zhang Yiman 应还原为张一曼，Tony Stark / Iron Man 应写作托尼·斯塔克 / 钢铁侠。"
        "不要翻译演员姓名，只输出角色名。"
        "禁止输出占位词或垃圾词，如“员、人、某、甲、乙、丙、丁、角色、演员、未知、某人、路人”。"
        "若无法给出可靠角色名，请返回空字符串。"
    )
    if enforce_transliteration:
        system_prompt += "若角色名是英文或拉丁字母，必须返回中文音译或约定俗成中文名，禁止原样返回英文。"
    else:
        system_prompt += "不能确定时也要给出最可能的中文角色名；"
    system_prompt += "原角色名已经是中文才原样返回。输出严格 JSON。"
    url = f"{base_url}/chat/completions"
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
        "Accept": "application/json",
        "User-Agent": "tg-file-monitor/emby-role-localization",
    }

    def _translate_batch(batch_roles: list) -> Tuple[dict, str]:
        def _post_progress(event: dict) -> None:
            if not callable(progress_cb):
                return
            payload = dict(event or {})
            payload["batch_size"] = len(batch_roles)
            try:
                progress_cb(payload)
            except Exception:
                return

        payload = {
            "model": model,
            "temperature": 0.1,
            "response_format": {"type": "json_object"},
            "messages": [
                {
                    "role": "system",
                    "content": system_prompt,
                },
                {
                    "role": "user",
                    "content": json.dumps({
                        "title": title,
                        "original_title": original_title,
                        "year": year,
                        "media_type": media_type,
                        "overview": str(overview or "")[:500],
                        "overview_role_candidates": overview_role_candidates,
                        "items": batch_roles,
                        "output_schema": {"translations": [{"index": 0, "zh": "中文角色名"}]},
                    }, ensure_ascii=False),
                },
            ],
        }
        resp, request_err = _post_role_localization_ai_request(
            url,
            headers,
            payload,
            timeout_seconds=timeout_seconds,
            retry_times=retry_times,
            skip_tls_verify=bool((ai_cfg or {}).get("skip_tls_verify", False)),
            progress_cb=_post_progress,
        )
        if request_err:
            return {}, request_err
        if resp is None:
            return {}, "AI 请求失败"
        status = int(getattr(resp, "status_code", 0) or 0)
        text = (resp.text or "").strip()
        if status >= 400:
            snippet = re.sub(r"\s+", " ", text)[:160]
            return {}, f"AI HTTP {status}: {snippet}"
        try:
            data = resp.json()
        except Exception:
            return {}, "AI 响应不是 JSON"
        if isinstance(data, dict) and not data.get("choices"):
            # Gateways such as cpa answer HTTP 200 with a business error body
            # ({"code":1008,"message":"会话已过期"}); surface it instead of
            # the misleading "AI 响应缺少 translations".
            code = data.get("code")
            message = str(data.get("message") or data.get("msg") or "").strip()
            error_obj = data.get("error")
            if isinstance(error_obj, dict):
                message = message or str(error_obj.get("message") or "").strip()
                if code in (None, "", 0, "0"):
                    code = error_obj.get("code")
            elif isinstance(error_obj, str) and not message:
                message = error_obj.strip()
            snippet = f"{code}: {message}".strip(": ").strip() if code not in (None, "", 0, "0") else message
            if snippet:
                return {}, f"AI 接口业务错误 {snippet}"
        choices = data.get("choices") if isinstance(data, dict) else None
        content = ""
        if isinstance(choices, list) and choices:
            msg = choices[0].get("message") if isinstance(choices[0], dict) else {}
            content = str((msg or {}).get("content") or "").strip()
        parsed = _extract_json_object_from_text(content)
        translations = parsed.get("translations") if isinstance(parsed, dict) else None
        if not isinstance(translations, list):
            return {}, "AI 响应缺少 translations"
        batch_result = {}
        low_quality_ignored = 0
        for entry in translations:
            if not isinstance(entry, dict):
                continue
            try:
                idx = int(entry.get("index"))
            except Exception:
                continue
            zh = str(entry.get("zh") or "").strip()
            if idx >= 0 and zh:
                if _is_low_quality_localized_role(zh):
                    low_quality_ignored += 1
                    continue
                batch_result[idx] = zh[:80]
        if not batch_result and low_quality_ignored > 0:
            return {}, f"AI 响应均为低质量占位词（{low_quality_ignored}）"
        return batch_result, ""

    # Large batches can hang for a long time on some providers; split to keep UI responsive.
    batch_size = 8
    merged = {}
    first_err = ""
    for i in range(0, len(roles), batch_size):
        batch = roles[i:i + batch_size]
        part, err = _translate_batch(batch)
        if part:
            merged.update(part)
        elif err and not first_err:
            first_err = err
    if merged:
        return merged, ""
    return {}, first_err


def _test_role_localization_ai_translation(role_cfg: dict) -> dict:
    ai_cfg = _resolve_role_localization_ai_config(role_cfg or {})
    if not ai_cfg.get("api_key"):
        return {
            "success": False,
            "error": "missing_api_key",
            "message": "未配置 AI API Key",
        }
    test_ai_cfg = dict(ai_cfg)
    try:
        test_ai_cfg["timeout_seconds"] = min(int(test_ai_cfg.get("timeout_seconds") or 30), 45)
    except Exception:
        test_ai_cfg["timeout_seconds"] = 30
    try:
        test_ai_cfg["retry_times"] = min(int(test_ai_cfg.get("retry_times") or 0), 1)
    except Exception:
        test_ai_cfg["retry_times"] = 0

    progress_events = []

    def _progress(event: dict) -> None:
        if isinstance(event, dict):
            progress_events.append({
                "phase": str(event.get("phase") or ""),
                "attempt": event.get("attempt"),
                "status_code": event.get("status_code"),
                "stream": bool(event.get("stream")),
            })

    started_at = time.time()
    translations, err = _ai_translate_emby_roles(
        test_ai_cfg,
        "驴得水",
        "2016",
        "Movie",
        [{"index": 0, "person": "任素汐", "role": "Zhang Yiman"}],
        original_title="Mr. Donkey",
        overview="张一曼是影片《驴得水》中的主要角色。",
        english_role_strategy=str((role_cfg or {}).get("english_role_strategy") or "keep"),
        progress_cb=_progress,
    )
    elapsed_ms = int((time.time() - started_at) * 1000)
    stream_used = any(item.get("phase") == "stream_fallback" or item.get("stream") for item in progress_events)
    if err:
        return {
            "success": False,
            "error": "ai_request_failed",
            "message": err,
            "model": ai_cfg.get("model") or "",
            "base_url": ai_cfg.get("base_url") or "",
            "elapsed_ms": elapsed_ms,
            "stream_used": stream_used,
            "events": progress_events[-8:],
        }
    translated = str((translations or {}).get(0) or "").strip()
    if not translated:
        return {
            "success": False,
            "error": "empty_translation",
            "message": "AI 已响应，但没有返回可用翻译",
            "model": ai_cfg.get("model") or "",
            "base_url": ai_cfg.get("base_url") or "",
            "elapsed_ms": elapsed_ms,
            "stream_used": stream_used,
            "events": progress_events[-8:],
        }
    return {
        "success": True,
        "message": f"AI 翻译可用：Zhang Yiman -> {translated}",
        "sample_source": "Zhang Yiman",
        "sample_result": translated,
        "model": ai_cfg.get("model") or "",
        "base_url": ai_cfg.get("base_url") or "",
        "elapsed_ms": elapsed_ms,
        "stream_used": stream_used,
        "events": progress_events[-8:],
    }


def _emby_fetch_role_localization_items(
    base_url: str,
    api_key: str,
    user_id: str,
    library_ids: list,
    max_items: int,
    progress_cb=None,
    cancel_cb=None,
) -> Tuple[list, str]:
    uid = str(user_id or "").strip()
    if not uid:
        return [], "缺少 Emby 用户 ID"
    page_size = 100
    try:
        limit_total = int(max_items or 0)
    except Exception:
        limit_total = 0
    unlimited = limit_total <= 0
    if not unlimited:
        limit_total = max(1, min(limit_total, 10000))
    parent_ids = [str(v or "").strip() for v in (library_ids or []) if str(v or "").strip()] or [""]
    user_path = "/Items"
    items_out = []
    seen_ids = set()
    errors = []
    for parent_id in parent_ids:
        if cancel_cb and cancel_cb():
            return items_out, "用户已停止角色中文化"
        if not unlimited and len(items_out) >= limit_total:
            break
        start_index = 0
        while unlimited or len(items_out) < limit_total:
            if cancel_cb and cancel_cb():
                return items_out, "用户已停止角色中文化"
            page_limit = page_size if unlimited else min(page_size, limit_total - len(items_out))
            params = {
                "Recursive": "true",
                "IncludeItemTypes": "Movie,Series",
                "Fields": "People,ProviderIds,ProductionYear,OriginalTitle,Overview",
                "SortBy": "SortName",
                "SortOrder": "Ascending",
                "Limit": str(page_limit),
                "StartIndex": str(start_index),
            }
            if parent_id:
                params["ParentId"] = parent_id
            ok, payload, err = _emby_request_json(base_url, api_key, user_path, params=params, timeout=30)
            if not ok or not isinstance(payload, dict):
                errors.append(err or "媒体列表查询失败")
                break
            page_items = payload.get("Items")
            if not isinstance(page_items, list) or not page_items:
                break
            for item in page_items:
                if cancel_cb and cancel_cb():
                    return items_out, "用户已停止角色中文化"
                if not isinstance(item, dict):
                    continue
                item_id = str(item.get("Id") or "").strip()
                if not item_id or item_id in seen_ids:
                    continue
                seen_ids.add(item_id)
                items_out.append(item)
                if not unlimited and len(items_out) >= limit_total:
                    break
            total = int(payload.get("TotalRecordCount") or 0)
            start_index += len(page_items)
            if progress_cb:
                try:
                    progress_cb(len(items_out), total, parent_id)
                except Exception:
                    pass
            if len(page_items) < page_size or (total and start_index >= total):
                break
    return items_out, "；".join(errors[:5])


def _emby_fetch_recent_role_localization_items(
    base_url: str,
    api_key: str,
    user_id: str,
    library_ids: list,
    limit: int,
) -> Tuple[list, str]:
    uid = str(user_id or "").strip()
    if not uid:
        return [], "缺少 Emby 用户 ID"
    try:
        fetch_limit = int(limit or 30)
    except Exception:
        fetch_limit = 30
    fetch_limit = max(5, min(fetch_limit, 200))
    parent_ids = [str(v or "").strip() for v in (library_ids or []) if str(v or "").strip()] or [""]
    # Keep this aligned with the server-wide library choices shown in the UI.
    # A configured playback user may not have access to the selected library.
    user_path = "/Items"
    items_out = []
    seen_ids = set()
    errors = []
    for parent_id in parent_ids:
        params = {
            "Recursive": "true",
            "IncludeItemTypes": "Movie,Series",
            "Fields": "People,ProviderIds,ProductionYear,OriginalTitle,Overview,DateCreated",
            "SortBy": "DateCreated",
            "SortOrder": "Descending",
            "Limit": str(fetch_limit),
            "StartIndex": "0",
        }
        if parent_id:
            params["ParentId"] = parent_id
        ok, payload, err = _emby_request_json(base_url, api_key, user_path, params=params, timeout=30)
        if not ok or not isinstance(payload, dict):
            errors.append(err or "最近入库媒体查询失败")
            continue
        for item in payload.get("Items") or []:
            if not isinstance(item, dict):
                continue
            item_id = str(item.get("Id") or "").strip()
            if not item_id or item_id in seen_ids:
                continue
            seen_ids.add(item_id)
            items_out.append(item)
    items_out.sort(key=lambda item: str((item or {}).get("DateCreated") or ""), reverse=True)
    return items_out[:fetch_limit], "；".join(errors[:5])


def _emby_item_role_candidates(
    item: dict,
    *,
    mode: str = "incremental",
    role_prefix_mode: str = "with_prefix",
) -> list:
    people = item.get("People") if isinstance(item, dict) else None
    if not isinstance(people, list):
        return []
    full_mode = str(mode or "").strip().lower() == "full"
    candidates = []
    for idx, person in enumerate(people):
        if not isinstance(person, dict):
            continue
        if str(person.get("Type") or "").strip().lower() != "actor":
            continue
        role = str(person.get("Role") or "").strip()
        if not role:
            continue
        generic_actor_role = _is_generic_actor_role(role)
        suspicious_cjk_role = _is_suspicious_cjk_role_name(role)
        if _contains_cjk(role) and (
            (not full_mode and not generic_actor_role and not suspicious_cjk_role)
            or (
                _format_localized_emby_role_name(role, prefix_mode=role_prefix_mode) == role
                and not _localized_role_has_narrative_tail(role)
                and not suspicious_cjk_role
            )
        ):
            continue
        candidates.append({
            "index": idx,
            "person": str(person.get("Name") or "").strip(),
            "role": role,
        })
        if len(candidates) >= 40:
            break
    return candidates


def _emby_fetch_role_item_detail(base_url: str, api_key: str, user_id: str, item_id: str) -> Tuple[dict, str]:
    uid = str(user_id or "").strip()
    iid = str(item_id or "").strip()
    if not uid or not iid:
        return {}, "缺少用户 ID 或媒体 ID"
    path = f"/Users/{quote(uid, safe='')}/Items/{quote(iid, safe='')}"
    params = {"Fields": "People,ProviderIds,ProductionYear,OriginalTitle,Overview"}
    ok, payload, err = _emby_request_json(base_url, api_key, path, params=params, timeout=25)
    if ok and isinstance(payload, dict):
        return payload, ""
    return {}, err or "媒体详情查询失败"


def _emby_detail_error_means_item_gone(err: str) -> bool:
    """True when Emby answered 404 / ResourceNotFound for the item itself.

    Emby 4.10 replies `404 text/plain 找不到所请求的项目。可能已从服务器中删除了。`
    (English: Resource not found. Type: LibraryItem) for ids that no longer exist,
    which is what stale retry lists hit after an item was deleted or re-imported
    with a new id.
    """
    text = str(err or "").strip()
    if not text:
        return False
    if "HTTP 404" in text or "ResourceNotFound" in text:
        return True
    return "找不到所请求的项目" in text or "Resource not found" in text


def _emby_fetch_series_identity(base_url: str, api_key: str, series_id: str) -> dict:
    """Fetch the identity fields of an Emby series used for MoviePilot matching.

    Returns ``{"tmdb_id": "", "original_title": "", "name": "", "year": ""}``
    on any failure so callers can fall back to the legacy keyword search.  The
    original title matters because the Emby display name can be a localized one
    (e.g. 英雄) while every release of the show is named after the original title
    (Heroes), and searching the localized name pulls in unrelated shows.
    """
    identity = {"tmdb_id": "", "original_title": "", "name": "", "year": ""}
    base = str(base_url or "").strip().rstrip("/")
    token = str(api_key or "").strip()
    sid = str(series_id or "").strip()
    if not base or not token or not sid:
        return identity
    ok, payload, _err = _emby_request_json(
        base,
        token,
        "/Items",
        params={
            "Ids": sid,
            "Recursive": "true",
            "Fields": "ProviderIds,OriginalTitle,ProductionYear",
            "Limit": "1",
        },
        timeout=25,
    )
    if not ok or not isinstance(payload, dict):
        return identity
    items = payload.get("Items") or []
    if not items or not isinstance(items[0], dict):
        return identity
    item = items[0]
    provider_ids = item.get("ProviderIds")
    if isinstance(provider_ids, dict):
        for key in ("Tmdb", "TMDB", "tmdb"):
            value = str(provider_ids.get(key) or "").strip()
            if value:
                identity["tmdb_id"] = value
                break
    identity["original_title"] = str(item.get("OriginalTitle") or "").strip()
    identity["name"] = str(item.get("Name") or "").strip()
    year_value = item.get("ProductionYear")
    if year_value not in (None, ""):
        identity["year"] = str(year_value).strip()
    return identity


def _emby_fetch_series_tmdb_id(base_url: str, api_key: str, series_id: str) -> str:
    """Fetch the TMDB id of an Emby series via `/Items?Ids=&Fields=ProviderIds`.

    Returns "" when the lookup fails or the item carries no Tmdb provider id,
    so callers can fall back to the legacy keyword search.
    """
    return str(_emby_fetch_series_identity(base_url, api_key, series_id).get("tmdb_id") or "")


def _emby_check_items_exist(base_url: str, api_key: str, item_ids: list) -> Tuple[set, set, bool]:
    """Check which ids still exist on Emby via batched `/Items?Ids=` lookups.

    Returns (existing_ids, missing_ids, checked). checked=False means the lookup
    itself failed, so callers must keep every id instead of treating it as gone.
    """
    base = str(base_url or "").strip().rstrip("/")
    token = str(api_key or "").strip()
    ids = []
    seen = set()
    for raw in item_ids or []:
        iid = str(raw or "").strip()
        if not iid or iid in seen:
            continue
        seen.add(iid)
        ids.append(iid)
    if not base or not token or not ids:
        return set(), set(), False
    existing = set()
    batch_size = 40
    for start in range(0, len(ids), batch_size):
        batch = ids[start:start + batch_size]
        ok, payload, _err = _emby_request_json(
            base,
            token,
            "/Items",
            params={
                "Ids": ",".join(batch),
                "Recursive": "true",
                "Fields": "Id",
                "Limit": str(len(batch)),
            },
            timeout=25,
        )
        if not ok or not isinstance(payload, dict):
            return set(), set(), False
        for item in payload.get("Items") or []:
            if not isinstance(item, dict):
                continue
            iid = str(item.get("Id") or "").strip()
            if iid:
                existing.add(iid)
    missing = {iid for iid in ids if iid not in existing}
    return existing, missing, True


def _emby_update_item_people_roles(base_url: str, api_key: str, item: dict) -> Tuple[bool, str]:
    item_id = str((item or {}).get("Id") or "").strip()
    if not item_id:
        return False, "缺少媒体 ID"
    ok, _, err = _emby_post_json(
        base_url,
        api_key,
        f"/Items/{quote(item_id, safe='')}",
        json_body=item,
        timeout=30,
    )
    return bool(ok), err


def _emby_actor_from_domestic_media_path(item: dict) -> str:
    """Infer an actor from .../<studio>/<actor>/<number>/<media> paths."""
    if not isinstance(item, dict) or (item.get("People") or []):
        return ""
    path = str(item.get("Path") or "").replace("\\", "/").rstrip("/")
    parts = [part.strip() for part in path.split("/") if part.strip()]
    if len(parts) < 4:
        return ""
    number_dir = parts[-2] if "." in parts[-1] else parts[-1]
    actor = parts[-3] if "." in parts[-1] else parts[-2]
    if not re.fullmatch(r"[0-9A-Za-z]+(?:[-_][0-9A-Za-z]+)+", number_dir):
        return ""
    if not actor or len(actor) > 40 or re.search(r"(?:传媒|制片|工作室|片商|电影|影片|成人|CM$)", actor, re.I):
        return ""
    return actor


def _emby_backfill_domestic_actor(base_url: str, api_key: str, item: dict) -> Tuple[bool, str]:
    actor = _emby_actor_from_domestic_media_path(item)
    if not actor:
        return False, ""
    updated = dict(item)
    updated["People"] = [{"Name": actor, "Type": "Actor", "Role": actor}]
    ok, err = _emby_update_item_people_roles(base_url, api_key, updated)
    if ok:
        item["People"] = updated["People"]
        return True, actor
    return False, err or "演员写回失败"


def _run_emby_role_localization_once(
    config: dict,
    selected_library_ids: Optional[list] = None,
    candidate_items: Optional[list] = None,
    trigger: str = "manual",
    mode_override: Optional[str] = None,
) -> dict:
    from app.services.emby_role_service import run_emby_role_localization_once
    return run_emby_role_localization_once(
        sys.modules[__name__],
        config,
        selected_library_ids=selected_library_ids,
        candidate_items=candidate_items,
        trigger=trigger,
        mode_override=mode_override,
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


def _emby_resolve_user_id(base_url: str, api_key: str, preferred_user_id: str = "", timeout: int = 20) -> Tuple[str, str]:
    preferred = str(preferred_user_id or "").strip()
    # Emby user endpoints require a GUID. Keep already-valid IDs fast, while
    # resolving the username accepted by the configuration form.
    compact_preferred = preferred.replace("-", "")
    if preferred and re.fullmatch(r"[0-9a-fA-F]{32}", compact_preferred):
        return preferred, ""

    ok, payload, err = _emby_request_json_cached(
        base_url,
        api_key,
        "/Users/Query",
        params={"Limit": "50"},
        timeout=max(3, int(timeout or 20)),
        ttl_seconds=60,
    )
    if not ok or not isinstance(payload, dict):
        return "", err or "获取 Emby 用户失败"
    items = payload.get("Items")
    if not isinstance(items, list) or not items:
        return "", "Emby 用户列表为空"

    admin_id = ""
    first_id = ""
    preferred_lower = preferred.casefold()
    for item in items:
        if not isinstance(item, dict):
            continue
        user_id = str(item.get("Id") or "").strip()
        if not user_id:
            continue
        if not first_id:
            first_id = user_id
        user_name = str(item.get("Name") or "").strip()
        if preferred and (
            preferred_lower == user_id.casefold()
            or preferred_lower == user_name.casefold()
        ):
            return user_id, ""
        policy = item.get("Policy") if isinstance(item.get("Policy"), dict) else {}
        if bool(policy.get("IsAdministrator")) and not admin_id:
            admin_id = user_id
            if not preferred:
                break
    if preferred:
        return "", f"未找到 Emby 用户：{preferred}"
    resolved = admin_id or first_id
    if not resolved:
        return "", "未找到可用 Emby 用户 ID"
    return resolved, ""


def _normalize_event_token(value: str) -> str:
    raw = str(value or "").strip().lower()
    if not raw:
        return ""
    return re.sub(r"[^a-z0-9]+", "", raw)


def _event_token_set(raw) -> set:
    return {token for token in (_normalize_event_token(v) for v in _parse_csv_tokens(raw)) if token}


def _event_name_matches_tokens(event_name: str, tokens: set) -> bool:
    normalized_event = _normalize_event_token(event_name)
    if not normalized_event or not tokens:
        return False
    if normalized_event in tokens:
        return True
    for token in tokens:
        if len(token) < 4:
            continue
        if token in normalized_event:
            return True
    return False


def _coerce_year_int(value) -> Optional[int]:
    try:
        year = int(str(value or "").strip())
    except Exception:
        return None
    if year < 1900 or year > 2200:
        return None
    return year


def _parse_year_from_text(value: str) -> Optional[int]:
    text = str(value or "").strip()
    if not text:
        return None
    match = re.search(r"\b(19\d{2}|20\d{2}|21\d{2})\b", text)
    if not match:
        return None
    return _coerce_year_int(match.group(1))


def _coerce_progress_percent(value) -> Optional[float]:
    if value in (None, ""):
        return None
    try:
        progress = float(value)
    except Exception:
        return None
    if progress < 0:
        return None
    if progress <= 1:
        progress *= 100.0
    if progress > 100:
        return None
    return round(progress, 2)


def _coerce_ticks(value) -> int:
    try:
        ticks = int(float(value or 0))
    except Exception:
        ticks = 0
    return max(0, ticks)


def _extract_danmu_progress_percent(payload: dict, item: dict) -> Optional[float]:
    percent_keys = (
        "PlayedPercentage",
        "PlayedPercent",
        "ProgressPercentage",
        "progress_percentage",
        "progress_percent",
        "progress",
        "percent",
    )
    for source in (payload, item):
        if not isinstance(source, dict):
            continue
        for key in percent_keys:
            progress = _coerce_progress_percent(source.get(key))
            if progress is not None:
                return progress

    position_ticks = 0
    runtime_ticks = 0
    for source in (payload, item):
        if not isinstance(source, dict):
            continue
        if not position_ticks:
            for key in ("PlaybackPositionTicks", "PositionTicks", "position_ticks", "playback_position_ticks"):
                ticks = _coerce_ticks(source.get(key))
                if ticks > 0:
                    position_ticks = ticks
                    break
        if not runtime_ticks:
            for key in ("RunTimeTicks", "RuntimeTicks", "run_time_ticks", "runtime_ticks"):
                ticks = _coerce_ticks(source.get(key))
                if ticks > 0:
                    runtime_ticks = ticks
                    break

    if position_ticks > 0 and runtime_ticks > 0:
        try:
            return round(max(0.0, min(100.0, (float(position_ticks) / float(runtime_ticks)) * 100.0)), 2)
        except Exception:
            return None
    return None


def _parse_webhook_payload(req) -> Tuple[Optional[dict], str]:
    raw_body = req.get_data(cache=True)
    if not raw_body:
        return None, "请求体为空"

    content_type = str(req.headers.get("content-type") or "").strip().lower()
    parsed = None

    if "application/x-www-form-urlencoded" in content_type:
        payload_text = str(req.form.get("payload") or "").strip()
        if payload_text:
            try:
                parsed = json.loads(payload_text)
            except Exception as e:
                return None, f"payload 字段不是合法 JSON: {e}"
        else:
            parsed = dict(req.form or {})
    else:
        parsed = req.get_json(silent=True)
        if parsed is None:
            try:
                parsed = json.loads(raw_body.decode("utf-8", errors="ignore"))
            except Exception as e:
                return None, f"请求体不是合法 JSON: {e}"

    if not isinstance(parsed, dict):
        return None, "请求体不是对象 JSON"
    return parsed, ""


def _extract_provider_ids_from_webhook_payload(payload: dict, item: dict) -> dict:
    provider_map = {}
    for source in (
        item.get("ProviderIds") if isinstance(item, dict) else None,
        item.get("providerIds") if isinstance(item, dict) else None,
        payload.get("ProviderIds") if isinstance(payload, dict) else None,
        payload.get("providerIds") if isinstance(payload, dict) else None,
    ):
        if not isinstance(source, dict):
            continue
        for key, value in source.items():
            token = str(key or "").strip().lower()
            value_text = str(value or "").strip()
            if token and value_text:
                provider_map[token] = value_text

    for key, value in (payload or {}).items():
        token = str(key or "").strip()
        if not token:
            continue
        token_lower = token.lower()
        if token_lower.startswith("provider_"):
            provider_name = token_lower.split("_", 1)[1].strip()
            value_text = str(value or "").strip()
            if provider_name and value_text:
                provider_map[provider_name] = value_text

    def _pick(*names) -> str:
        for name in names:
            token = str(name or "").strip().lower()
            value = str(provider_map.get(token) or "").strip()
            if value:
                return value
        return ""

    return {
        "tmdb": _pick("tmdb", "themoviedb"),
        "imdb": _pick("imdb"),
        "tvdb": _pick("tvdb", "thetvdb"),
        "douban": _pick("doubanid", "douban", "douban_id"),
        "bangumi": _pick("bangumi"),
    }


def _extract_danmu_media_info_from_webhook(payload: dict, source_hint: str = "") -> dict:
    source = str(source_hint or "").strip().lower()
    event_name = ""
    for key in ("Event", "event", "NotificationType", "notification_type", "event_type", "eventType"):
        value = str(payload.get(key) or "").strip()
        if value:
            event_name = value
            break

    item = payload.get("Item") if isinstance(payload.get("Item"), dict) else {}
    if not item and isinstance(payload.get("item"), dict):
        item = payload.get("item")
    progress_percent = _extract_danmu_progress_percent(payload, item)

    item_type = str(
        item.get("Type")
        or item.get("ItemType")
        or payload.get("ItemType")
        or payload.get("item_type")
        or ""
    ).strip()
    item_type_norm = item_type.lower()

    if item_type_norm in ("movie", "film"):
        media_type = "movie"
    elif item_type_norm in ("episode", "series", "season", "tvseries", "tv_show", "tvshow", "show"):
        media_type = "tv_series"
    else:
        media_type = ""

    item_id = str(
        item.get("Id")
        or item.get("ItemId")
        or payload.get("ItemId")
        or payload.get("item_id")
        or ""
    ).strip()
    series_id = str(
        item.get("SeriesId")
        or payload.get("SeriesId")
        or payload.get("series_id")
        or ""
    ).strip()
    season_number = _coerce_season_int(
        item.get("ParentIndexNumber")
        or item.get("SeasonNumber")
        or payload.get("SeasonNumber")
        or payload.get("season")
        or payload.get("season_num")
    )
    episode_number = _coerce_episode_int(
        item.get("IndexNumber")
        or item.get("EpisodeNumber")
        or payload.get("EpisodeNumber")
        or payload.get("episode")
        or payload.get("episode_num")
    )

    if media_type == "movie":
        title = str(item.get("Name") or payload.get("Name") or payload.get("Title") or payload.get("title") or "").strip()
    elif item_type_norm == "episode":
        title = str(
            item.get("SeriesName")
            or payload.get("SeriesName")
            or payload.get("show_name")
            or item.get("Name")
            or payload.get("Name")
            or ""
        ).strip()
    else:
        title = str(item.get("Name") or payload.get("Name") or payload.get("Title") or payload.get("title") or "").strip()

    if media_type == "tv_series" and not series_id:
        if item_type_norm in ("series", "show", "tvshow", "tvseries"):
            series_id = item_id

    provider_ids = _extract_provider_ids_from_webhook_payload(payload, item)
    year = _coerce_year_int(
        item.get("ProductionYear")
        or payload.get("ProductionYear")
        or payload.get("production_year")
        or payload.get("Year")
        or payload.get("year")
    )
    if year is None:
        for candidate in (
            item.get("PremiereDate"),
            payload.get("PremiereDate"),
            payload.get("premiere_date"),
            payload.get("release_date"),
            payload.get("ReleaseDate"),
        ):
            year = _parse_year_from_text(str(candidate or ""))
            if year is not None:
                break

    return {
        "source": source,
        "event_name": event_name,
        "item_type": item_type,
        "media_type": media_type,
        "title": title,
        "item_id": item_id,
        "series_id": series_id,
        "season_number": season_number,
        "episode_number": episode_number,
        "progress_percent": progress_percent,
        "year": year,
        "tmdb_id": provider_ids.get("tmdb") or "",
        "imdb_id": provider_ids.get("imdb") or "",
        "tvdb_id": provider_ids.get("tvdb") or "",
        "douban_id": provider_ids.get("douban") or "",
        "bangumi_id": provider_ids.get("bangumi") or "",
        "library_id": str(
            item.get("CollectionFolderId")
            or item.get("LibraryId")
            or payload.get("CollectionFolderId")
            or payload.get("LibraryId")
            or payload.get("library_id")
            or ""
        ).strip(),
    }


def _classify_danmu_trigger_kind(event_name: str, danmu_cfg: dict) -> str:
    default_detail = "item.viewed,itemviewed,iteminfoviewed,detail.opened"
    default_play = "playback.start,playbackstart,playbackstarted,PlaybackStart"
    default_progress = "playback.progress,playbackprogress,progress"
    detail_tokens = _event_token_set((danmu_cfg or {}).get("danmu_trigger_detail_events") or default_detail)
    play_tokens = _event_token_set((danmu_cfg or {}).get("danmu_trigger_play_events") or default_play)
    progress_tokens = _event_token_set((danmu_cfg or {}).get("danmu_trigger_progress_events") or default_progress)

    if _event_name_matches_tokens(event_name, progress_tokens):
        return "progress"
    if _event_name_matches_tokens(event_name, play_tokens):
        return "play"
    if _event_name_matches_tokens(event_name, detail_tokens):
        return "detail"

    normalized = _normalize_event_token(event_name)
    if normalized and "playback" in normalized and "start" in normalized:
        return "play"
    if normalized and ("progress" in normalized or "timeupdate" in normalized):
        return "progress"
    if normalized and ("itemview" in normalized or "detail" in normalized):
        return "detail"
    return ""


def _build_danmu_cooldown_key(media_info: dict) -> str:
    media_type = str((media_info or {}).get("media_type") or "").strip().lower()
    tmdb_id = str((media_info or {}).get("tmdb_id") or "").strip()
    item_id = str((media_info or {}).get("item_id") or "").strip()
    series_id = str((media_info or {}).get("series_id") or "").strip()
    title_key = _normalize_title_for_match(str((media_info or {}).get("title") or ""))
    year = str((media_info or {}).get("year") or "").strip()

    if media_type == "movie":
        if tmdb_id:
            return f"movie:tmdb:{tmdb_id}"
        if item_id:
            return f"movie:item:{item_id}"
        return f"movie:title:{title_key}:{year}" if title_key else ""

    if media_type == "tv_series":
        if tmdb_id:
            return f"tv:tmdb:{tmdb_id}"
        if series_id:
            return f"tv:series:{series_id}"
        if item_id:
            return f"tv:item:{item_id}"
        return f"tv:title:{title_key}" if title_key else ""

    return ""


def _build_danmu_tv_identity_key(media_info: dict) -> str:
    tmdb_id = str((media_info or {}).get("tmdb_id") or "").strip()
    series_id = str((media_info or {}).get("series_id") or "").strip()
    item_id = str((media_info or {}).get("item_id") or "").strip()
    title_key = _normalize_title_for_match(str((media_info or {}).get("title") or ""))
    if tmdb_id:
        return f"tmdb:{tmdb_id}"
    if series_id:
        return f"series:{series_id}"
    if item_id:
        return f"item:{item_id}"
    if title_key:
        return f"title:{title_key}"
    return ""


def _build_danmu_tv_season_cooldown_key(media_info: dict, season: int) -> str:
    season_num = _coerce_season_int(season)
    if not season_num:
        return _build_danmu_cooldown_key(media_info)
    ident = _build_danmu_tv_identity_key(media_info)
    if not ident:
        return _build_danmu_cooldown_key(media_info)
    return f"tv:season:{ident}:s{int(season_num):02d}"


def _build_danmu_tv_episode_cooldown_key(media_info: dict, season: int, episode: int) -> str:
    season_num = _coerce_season_int(season)
    episode_num = _coerce_episode_int(episode)
    if not season_num or not episode_num:
        return _build_danmu_cooldown_key(media_info)
    ident = _build_danmu_tv_identity_key(media_info)
    if not ident:
        return _build_danmu_cooldown_key(media_info)
    return f"tv:episode:{ident}:s{int(season_num):02d}:e{int(episode_num):03d}"


def _danmu_cooldown_should_skip(cache_key: str, cooldown_minutes: int) -> Tuple[bool, int]:
    if not cache_key or cooldown_minutes <= 0:
        return False, 0
    ttl_seconds = max(0, int(cooldown_minutes)) * 60
    if ttl_seconds <= 0:
        return False, 0

    now_ts = time.time()
    with _DANMU_AUTO_DOWNLOAD_CACHE_LOCK:
        cached = _DANMU_AUTO_DOWNLOAD_SUCCESS_CACHE.get(cache_key)
        if not cached:
            return False, 0
        last_ts = float(cached.get("ts") or 0)
        if last_ts <= 0:
            return False, 0
        delta = now_ts - last_ts
        if delta >= ttl_seconds:
            _DANMU_AUTO_DOWNLOAD_SUCCESS_CACHE.pop(cache_key, None)
            return False, 0
        remain = max(1, int((ttl_seconds - delta) / 60))
        return True, remain


def _danmu_cooldown_mark_success(cache_key: str) -> None:
    if not cache_key:
        return
    now_ts = time.time()
    with _DANMU_AUTO_DOWNLOAD_CACHE_LOCK:
        _DANMU_AUTO_DOWNLOAD_SUCCESS_CACHE[cache_key] = {"ts": now_ts}
        if len(_DANMU_AUTO_DOWNLOAD_SUCCESS_CACHE) <= _DANMU_AUTO_DOWNLOAD_CACHE_MAX_ITEMS:
            return
        stale_items = sorted(
            _DANMU_AUTO_DOWNLOAD_SUCCESS_CACHE.items(),
            key=lambda kv: float((kv[1] or {}).get("ts") or 0),
        )
        remove_count = max(1, len(stale_items) - _DANMU_AUTO_DOWNLOAD_CACHE_MAX_ITEMS)
        for key, _ in stale_items[:remove_count]:
            _DANMU_AUTO_DOWNLOAD_SUCCESS_CACHE.pop(key, None)


def _call_danmu_auto_import(danmu_cfg: dict, params: dict) -> Tuple[bool, dict, str]:
    base_url = _sanitize_danmu_api_base_url((danmu_cfg or {}).get("danmu_api_base_url") or "")
    api_key = str((danmu_cfg or {}).get("danmu_api_key") or "").strip()
    try:
        timeout_seconds = int((danmu_cfg or {}).get("danmu_api_timeout_seconds") or 20)
    except Exception:
        timeout_seconds = 20
    timeout_seconds = max(3, min(timeout_seconds, 120))

    if not base_url:
        return False, {}, "未配置弹幕 API 地址"
    if not api_key:
        return False, {}, "未配置弹幕 API Key"

    req_params = dict(params or {})
    req_params["api_key"] = api_key
    url = f"{base_url}/api/control/import/auto"
    req_headers = {
        "X-API-KEY": api_key,
    }
    try:
        resp = _requests_post(
            url,
            params=req_params,
            headers=req_headers,
            timeout=timeout_seconds,
            proxy_scope="service",
        )
    except Exception as e:
        return False, {}, f"{type(e).__name__}: {e}"

    status_code = int(getattr(resp, "status_code", 0) or 0)
    payload = {}
    try:
        parsed = resp.json()
        if isinstance(parsed, dict):
            payload = parsed
    except Exception:
        payload = {}

    if status_code not in (200, 201, 202):
        detail = str(payload.get("detail") or payload.get("message") or "").strip()
        if not detail:
            detail = re.sub(r"\s+", " ", str(getattr(resp, "text", "") or "").strip())[:180]
        detail_lower = detail.lower()
        if (
            "webhook api key" in detail_lower
            or "无效的webhook api key" in detail_lower
            or "invalid webhook api key" in detail_lower
        ):
            detail = (
                f"{detail}（请检查：弹幕 API 地址应为弹幕服务根地址，如 http://host:port，"
                "不要填写 /api/webhook/... 或本项目的回调地址；并确认使用的是弹幕服务“外部控制 API Key”。）"
            )
        return False, payload, detail or f"HTTP {status_code}"
    return True, payload, ""


def _build_danmu_auto_import_queries(
    *,
    media_type: str,
    title: str,
    tmdb_id: str,
    season: Optional[int] = None,
    episode: Optional[int] = None,
    year: Optional[int] = None,
) -> list:
    media_type_token = str(media_type or "").strip()
    title_token = str(title or "").strip()
    tmdb_token = str(tmdb_id or "").strip()
    season_num = _coerce_season_int(season)
    episode_num = _coerce_episode_int(episode)
    year_num = _coerce_year_int(year)

    queries = []

    if title_token:
        keyword_term = title_token
        if media_type_token == "movie" and year_num:
            keyword_term = f"{title_token} {year_num}"
        keyword_query = {
            "searchType": "keyword",
            "searchTerm": keyword_term,
            "mediaType": media_type_token,
        }
        if media_type_token == "tv_series" and season_num:
            keyword_query["season"] = str(int(season_num))
            if episode_num:
                keyword_query["episode"] = str(int(episode_num))
        queries.append(keyword_query)

    if tmdb_token:
        tmdb_query = {
            "searchType": "tmdb",
            "searchTerm": tmdb_token,
            "mediaType": media_type_token,
        }
        if media_type_token == "tv_series" and season_num:
            tmdb_query["season"] = str(int(season_num))
            if episode_num:
                tmdb_query["episode"] = str(int(episode_num))
        queries.append(tmdb_query)

    if not queries and media_type_token:
        fallback_term = tmdb_token or title_token
        if fallback_term:
            fallback_query = {
                "searchType": "tmdb" if tmdb_token else "keyword",
                "searchTerm": fallback_term,
                "mediaType": media_type_token,
            }
            if media_type_token == "tv_series" and season_num:
                fallback_query["season"] = str(int(season_num))
                if episode_num:
                    fallback_query["episode"] = str(int(episode_num))
            queries.append(fallback_query)

    return queries


def _resolve_series_seasons_for_danmu(emby_cfg: dict, media_info: dict) -> Tuple[list, str]:
    initial_season = _coerce_season_int((media_info or {}).get("season_number"))
    fallback = [initial_season] if initial_season else [1]

    base_url = str((emby_cfg or {}).get("base_url") or "").strip().rstrip("/")
    api_key = str((emby_cfg or {}).get("api_key") or "").strip()
    series_id = str((media_info or {}).get("series_id") or "").strip()
    if not series_id:
        item_type_norm = str((media_info or {}).get("item_type") or "").strip().lower()
        if item_type_norm in ("series", "show", "tvshow", "tvseries"):
            series_id = str((media_info or {}).get("item_id") or "").strip()

    if not (base_url and api_key and series_id):
        return fallback, "未配置 Emby 连接信息或缺少剧集 ID，回退单季模式"

    user_id, user_err = _emby_resolve_user_id(base_url, api_key, (emby_cfg or {}).get("user_id") or "", timeout=20)
    if not user_id:
        return fallback, f"解析 Emby 用户失败：{user_err or 'unknown'}，回退单季模式"

    seasons, season_err = _emby_fetch_season_items(base_url, api_key, user_id, series_id)
    if season_err:
        return fallback, f"读取剧集季列表失败：{season_err}，回退单季模式"

    season_numbers = []
    seen = set()
    for season_item in seasons or []:
        if not isinstance(season_item, dict):
            continue
        season_num = _coerce_season_int(season_item.get("IndexNumber") or season_item.get("ParentIndexNumber"))
        if not season_num or season_num <= 0 or season_num in seen:
            continue
        seen.add(season_num)
        season_numbers.append(season_num)
    season_numbers.sort()

    if season_numbers:
        return season_numbers, ""
    return fallback, "剧集季列表为空，回退单季模式"


def _resolve_next_episode_for_danmu(emby_cfg: dict, media_info: dict) -> Tuple[Optional[int], Optional[int], str]:
    season_now = _coerce_season_int((media_info or {}).get("season_number"))
    episode_now = _coerce_episode_int((media_info or {}).get("episode_number"))
    if not season_now or not episode_now:
        return None, None, "缺少当前季集信息，无法推断下一集"

    fallback_season = int(season_now)
    fallback_episode = int(episode_now) + 1

    base_url = str((emby_cfg or {}).get("base_url") or "").strip().rstrip("/")
    api_key = str((emby_cfg or {}).get("api_key") or "").strip()
    series_id = str((media_info or {}).get("series_id") or "").strip()
    if not series_id:
        item_type_norm = str((media_info or {}).get("item_type") or "").strip().lower()
        if item_type_norm in ("series", "show", "tvshow", "tvseries"):
            series_id = str((media_info or {}).get("item_id") or "").strip()
    if not (base_url and api_key and series_id):
        return fallback_season, fallback_episode, "缺少 Emby 连接或剧集 ID，回退同季下一集"

    user_id, user_err = _emby_resolve_user_id(base_url, api_key, (emby_cfg or {}).get("user_id") or "", timeout=20)
    if not user_id:
        return fallback_season, fallback_episode, f"解析 Emby 用户失败：{user_err or 'unknown'}，回退同季下一集"

    episodes, episode_err = _emby_fetch_episode_items(base_url, api_key, user_id, series_id, is_missing=False)
    if episode_err or not isinstance(episodes, list):
        return fallback_season, fallback_episode, f"读取分集列表失败：{episode_err or 'unknown'}，回退同季下一集"

    sequence = []
    seen = set()
    for ep in episodes:
        if not isinstance(ep, dict):
            continue
        season_num = _coerce_season_int(ep.get("ParentIndexNumber") or ep.get("SeasonNumber"))
        episode_num = _coerce_episode_int(ep.get("IndexNumber") or ep.get("EpisodeNumber"))
        if not season_num or not episode_num:
            continue
        key = (int(season_num), int(episode_num))
        if key in seen:
            continue
        seen.add(key)
        sequence.append(key)
    if not sequence:
        return fallback_season, fallback_episode, "分集列表为空，回退同季下一集"
    sequence.sort(key=lambda x: (x[0], x[1]))

    current = (int(season_now), int(episode_now))
    for candidate in sequence:
        if candidate > current:
            return int(candidate[0]), int(candidate[1]), ""
    return None, None, "当前已是最后一集，无需预下载下一集弹幕"


def _trigger_danmu_auto_download(danmu_cfg: dict, emby_cfg: dict, media_info: dict, trigger_kind: str) -> dict:
    media_type = str((media_info or {}).get("media_type") or "").strip()
    title = str((media_info or {}).get("title") or "").strip()
    tmdb_id = str((media_info or {}).get("tmdb_id") or "").strip()
    year = _coerce_year_int((media_info or {}).get("year"))
    season_number = _coerce_season_int((media_info or {}).get("season_number"))
    episode_number = _coerce_episode_int((media_info or {}).get("episode_number"))
    progress_percent = _coerce_progress_percent((media_info or {}).get("progress_percent"))
    tv_scope = str((danmu_cfg or {}).get("danmu_tv_download_scope") or "all_seasons").strip().lower()
    if tv_scope not in ("all_seasons", "current_season", "single_episode"):
        tv_scope = "all_seasons"
    next_episode_enabled = bool((danmu_cfg or {}).get("danmu_next_episode_enabled"))
    try:
        next_episode_threshold = int((danmu_cfg or {}).get("danmu_next_episode_progress_percent") or 85)
    except Exception:
        next_episode_threshold = 85
    next_episode_threshold = max(1, min(next_episode_threshold, 99))

    if media_type not in ("movie", "tv_series"):
        return {"ok": False, "status": "ignored", "message": "未识别媒体类型", "tasks": []}
    if not title and not tmdb_id:
        return {"ok": False, "status": "ignored", "message": "缺少标题和 TMDB ID，无法触发", "tasks": []}

    try:
        cooldown_minutes = int((danmu_cfg or {}).get("danmu_webhook_cooldown_minutes") or 0)
    except Exception:
        cooldown_minutes = 0
    cooldown_minutes = max(0, min(cooldown_minutes, 30 * 24 * 60))

    cooldown_key = _build_danmu_cooldown_key(media_info)
    if media_type == "tv_series":
        if trigger_kind == "progress":
            cooldown_key = _build_danmu_tv_episode_cooldown_key(
                media_info,
                season_number or 1,
                episode_number or 1,
            )
        elif tv_scope == "current_season":
            cooldown_key = _build_danmu_tv_season_cooldown_key(media_info, season_number or 1)
        elif tv_scope == "single_episode":
            if season_number and episode_number:
                cooldown_key = _build_danmu_tv_episode_cooldown_key(media_info, season_number, episode_number)

    skip, remain_minutes = _danmu_cooldown_should_skip(cooldown_key, cooldown_minutes)
    if skip:
        return {
            "ok": True,
            "status": "skipped",
            "message": f"命中冷却窗口，约 {remain_minutes} 分钟后可再次触发",
            "tasks": [],
            "cooldown_key": cooldown_key,
        }

    tasks = []
    errors = []
    success_count = 0

    def _submit_queries_for_target(
        *,
        target_type: str,
        season: Optional[int] = None,
        episode: Optional[int] = None,
    ) -> Tuple[bool, str]:
        nonlocal success_count
        query_candidates = _build_danmu_auto_import_queries(
            media_type="tv_series",
            title=title,
            tmdb_id=tmdb_id,
            season=season,
            episode=episode,
            year=year,
        )
        target_ok = False
        last_err = ""
        for idx, query in enumerate(query_candidates):
            ok, payload, err = _call_danmu_auto_import(danmu_cfg, query)
            task_entry = {
                "type": target_type,
                "title": title,
                "query": query,
                "ok": ok,
                "task_id": str((payload or {}).get("taskId") or "").strip(),
                "message": str((payload or {}).get("message") or err or "").strip(),
            }
            if season:
                task_entry["season"] = int(season)
            if episode:
                task_entry["episode"] = int(episode)
            if len(query_candidates) > 1:
                task_entry["attempt"] = idx + 1
            tasks.append(task_entry)
            if ok:
                target_ok = True
                success_count += 1
                break
            last_err = err or "提交失败"
        return target_ok, last_err or "提交失败"

    if media_type == "movie":
        query_candidates = _build_danmu_auto_import_queries(
            media_type="movie",
            title=title,
            tmdb_id=tmdb_id,
            year=year,
        )
        movie_ok = False
        last_err = ""
        for idx, query in enumerate(query_candidates):
            ok, payload, err = _call_danmu_auto_import(danmu_cfg, query)
            task_entry = {
                "type": "movie",
                "title": title,
                "query": query,
                "ok": ok,
                "task_id": str((payload or {}).get("taskId") or "").strip(),
                "message": str((payload or {}).get("message") or err or "").strip(),
            }
            if len(query_candidates) > 1:
                task_entry["attempt"] = idx + 1
            tasks.append(task_entry)
            if ok:
                movie_ok = True
                success_count += 1
                break
            last_err = err or "电影弹幕任务提交失败"
        if not movie_ok:
            errors.append(last_err or "电影弹幕任务提交失败")
    else:
        if trigger_kind == "progress":
            if not next_episode_enabled:
                return {
                    "ok": True,
                    "status": "ignored",
                    "message": "未启用播放进度阈值触发下一集弹幕预下载",
                    "tasks": [],
                }
            if progress_percent is None:
                return {
                    "ok": True,
                    "status": "ignored",
                    "message": "Webhook 未提供播放进度，已忽略下一集预下载",
                    "tasks": [],
                }
            if progress_percent < float(next_episode_threshold):
                return {
                    "ok": True,
                    "status": "skipped",
                    "message": f"播放进度 {progress_percent:.2f}% 未达阈值 {next_episode_threshold}%",
                    "tasks": [],
                    "cooldown_key": cooldown_key,
                }

            next_season, next_episode, next_note = _resolve_next_episode_for_danmu(emby_cfg, media_info)
            if next_note and not (next_season and next_episode):
                return {
                    "ok": True,
                    "status": "skipped",
                    "message": next_note,
                    "tasks": [],
                    "cooldown_key": cooldown_key,
                }

            if next_season and next_episode:
                cooldown_key = _build_danmu_tv_episode_cooldown_key(media_info, next_season, next_episode)
                skip_next, remain_minutes = _danmu_cooldown_should_skip(cooldown_key, cooldown_minutes)
                if skip_next:
                    return {
                        "ok": True,
                        "status": "skipped",
                        "message": f"下一集预下载命中冷却窗口，约 {remain_minutes} 分钟后可再次触发",
                        "tasks": [],
                        "cooldown_key": cooldown_key,
                    }
                target_ok, target_err = _submit_queries_for_target(
                    target_type="tv_series_next_episode",
                    season=int(next_season),
                    episode=int(next_episode),
                )
                if next_note:
                    errors.append(next_note)
                if not target_ok:
                    errors.append(f"S{int(next_season):02d}E{int(next_episode):02d}: {target_err}")
            else:
                errors.append("无法推断下一集")
        elif tv_scope == "single_episode":
            if not season_number or not episode_number:
                return {
                    "ok": True,
                    "status": "ignored",
                    "message": "单集模式需要 webhook 提供季集信息（建议用播放事件触发）",
                    "tasks": [],
                }
            target_ok, target_err = _submit_queries_for_target(
                target_type="tv_series_episode",
                season=int(season_number),
                episode=int(episode_number),
            )
            if not target_ok:
                errors.append(f"S{int(season_number):02d}E{int(episode_number):02d}: {target_err}")
        elif tv_scope == "current_season":
            target_season = season_number or 1
            target_ok, target_err = _submit_queries_for_target(
                target_type="tv_series_season",
                season=int(target_season),
            )
            if not target_ok:
                errors.append(f"S{int(target_season):02d}: {target_err}")
        else:
            seasons, season_note = _resolve_series_seasons_for_danmu(emby_cfg, media_info)
            if season_note:
                errors.append(season_note)
            for season in seasons:
                target_ok, target_err = _submit_queries_for_target(
                    target_type="tv_series",
                    season=int(season),
                )
                if not target_ok:
                    errors.append(f"S{int(season):02d}: {target_err}")

    if success_count > 0:
        _danmu_cooldown_mark_success(cooldown_key)
        if media_type == "tv_series" and trigger_kind == "progress" and success_count > 0 and tasks:
            last_task = tasks[-1] if isinstance(tasks[-1], dict) else {}
            target_season = _coerce_season_int(last_task.get("season"))
            target_episode = _coerce_episode_int(last_task.get("episode"))
            if target_season and target_episode:
                message = f"已提交下一集弹幕预下载任务：S{int(target_season):02d}E{int(target_episode):02d}"
            else:
                message = f"已提交 {success_count} 个弹幕下载任务"
        else:
            message = f"已提交 {success_count} 个弹幕下载任务"
        if errors:
            message += f"（部分失败：{'; '.join(errors[:2])}）"
        return {
            "ok": True,
            "status": "ok",
            "message": message,
            "tasks": tasks,
            "cooldown_key": cooldown_key,
            "trigger_kind": trigger_kind,
        }

    return {
        "ok": False,
        "status": "error",
        "message": "未成功提交弹幕下载任务",
        "errors": errors,
        "tasks": tasks,
        "cooldown_key": cooldown_key,
        "trigger_kind": trigger_kind,
    }


def _enrich_danmu_media_info_with_emby_detail(emby_cfg: dict, media_info: dict) -> Tuple[dict, str]:
    info = dict(media_info or {})
    base_url = str((emby_cfg or {}).get("base_url") or "").strip().rstrip("/")
    api_key = str((emby_cfg or {}).get("api_key") or "").strip()
    item_id = str(info.get("item_id") or "").strip()
    if not (base_url and api_key and item_id):
        return info, ""

    user_id, user_err = _emby_resolve_user_id(base_url, api_key, (emby_cfg or {}).get("user_id") or "", timeout=20)
    if not user_id:
        return info, user_err or "无法解析 Emby 用户"

    detail, detail_err = _emby_fetch_item_detail_for_versions(base_url, api_key, user_id, item_id)
    if detail_err or not isinstance(detail, dict):
        return info, detail_err or "读取 Emby 条目详情失败"

    detail_payload = {"Item": detail}
    parsed = _extract_danmu_media_info_from_webhook(detail_payload, "emby")
    for key in (
        "item_type",
        "media_type",
        "title",
        "series_id",
        "season_number",
        "episode_number",
        "year",
        "tmdb_id",
        "imdb_id",
        "tvdb_id",
        "douban_id",
        "bangumi_id",
        "library_id",
    ):
        value = parsed.get(key)
        if value in (None, "", 0):
            continue
        if key in ("season_number", "episode_number") and not value:
            continue
        info[key] = value
    return info, ""


def _match_danmu_excluded_library(danmu_cfg: dict, emby_cfg: dict, media_info: dict) -> str:
    excluded = set(_parse_emby_library_ids((danmu_cfg or {}).get("danmu_excluded_library_ids")))
    if not excluded:
        return ""

    direct_library_id = str((media_info or {}).get("library_id") or "").strip()
    if direct_library_id in excluded:
        return direct_library_id

    base_url = str((emby_cfg or {}).get("base_url") or "").strip().rstrip("/")
    api_key = str((emby_cfg or {}).get("api_key") or "").strip()
    item_id = str((media_info or {}).get("item_id") or "").strip()
    if not (base_url and api_key and item_id):
        return ""

    ok, payload, _err = _emby_request_json_cached(
        base_url,
        api_key,
        f"/Items/{quote(item_id, safe='')}/Ancestors",
        timeout=12,
        ttl_seconds=300,
    )
    if not ok:
        return ""
    ancestors = payload if isinstance(payload, list) else []
    for ancestor in ancestors:
        if not isinstance(ancestor, dict):
            continue
        ancestor_id = str(ancestor.get("Id") or ancestor.get("ItemId") or "").strip()
        if ancestor_id in excluded:
            return ancestor_id
    return ""


def _emby_version_group_key(item: dict) -> str:
    if not isinstance(item, dict):
        return ""
    item_type = str(item.get("Type") or "").strip().lower()
    if item_type == "episode":
        series_id = str(item.get("SeriesId") or "").strip()
        series_name = _normalize_title_for_match(str(item.get("SeriesName") or ""))
        season = _coerce_season_int(item.get("ParentIndexNumber")) or 0
        episode = _coerce_episode_int(item.get("IndexNumber")) or 0
        if (series_id or series_name) and season > 0 and episode > 0:
            series_key = series_id or series_name
            return f"episode:{series_key}:s{season:02d}:e{episode:03d}"

    provider_ids = item.get("ProviderIds") if isinstance(item.get("ProviderIds"), dict) else {}
    for provider in ("Tmdb", "TMDB", "TheMovieDb", "Imdb", "IMDb", "Tvdb", "TVDB"):
        value = str(provider_ids.get(provider) or "").strip()
        if value:
            return f"{item_type}:provider:{provider.lower()}:{value.lower()}"
    name_key = _normalize_title_for_match(str(item.get("Name") or ""))
    year = str(item.get("ProductionYear") or "").strip()
    if not name_key:
        return ""
    return f"{item_type}:title:{name_key}:{year}"


def _emby_media_source_paths(item: dict) -> list:
    paths = []
    seen = set()
    if not isinstance(item, dict):
        return paths
    sources = item.get("MediaSources")
    if isinstance(sources, list):
        for source in sources:
            if not isinstance(source, dict):
                continue
            source_path = str(source.get("Path") or "").strip()
            if not source_path or source_path in seen:
                continue
            seen.add(source_path)
            paths.append(source_path)
    if not paths:
        direct_path = str(item.get("Path") or "").strip()
        if direct_path:
            paths.append(direct_path)
    return paths


def _emby_split_media_sources(item: dict) -> list:
    if not isinstance(item, dict):
        return []
    sources = item.get("MediaSources")
    if not isinstance(sources, list):
        return []
    result = []
    seen = set()
    for source in sources:
        if not isinstance(source, dict):
            continue
        source_id = str(source.get("Id") or "").strip()
        source_path = str(source.get("Path") or "").strip()
        key = source_id or source_path
        if not key or key in seen:
            continue
        seen.add(key)
        result.append(source)
    return result


def _format_bytes_human(value) -> str:
    try:
        size = float(value or 0)
    except Exception:
        size = 0
    if size <= 0:
        return ""
    units = ("B", "KB", "MB", "GB", "TB")
    idx = 0
    while size >= 1024 and idx < len(units) - 1:
        size /= 1024
        idx += 1
    if idx == 0:
        return f"{int(size)} {units[idx]}"
    return f"{size:.1f} {units[idx]}"


def _format_bitrate_human(value) -> str:
    try:
        bitrate = float(value or 0)
    except Exception:
        bitrate = 0
    if bitrate <= 0:
        return ""
    if bitrate >= 1_000_000:
        return f"{bitrate / 1_000_000:.1f} Mbps"
    if bitrate >= 1_000:
        return f"{bitrate / 1_000:.0f} Kbps"
    return f"{int(bitrate)} bps"


def _emby_pick_stream(source: dict, stream_type: str) -> dict:
    streams = source.get("MediaStreams") if isinstance(source, dict) else None
    if not isinstance(streams, list):
        return {}
    target = str(stream_type or "").strip().lower()
    for stream in streams:
        if not isinstance(stream, dict):
            continue
        if str(stream.get("Type") or "").strip().lower() == target and bool(stream.get("IsDefault")):
            return stream
    for stream in streams:
        if not isinstance(stream, dict):
            continue
        if str(stream.get("Type") or "").strip().lower() == target:
            return stream
    return {}


def _emby_video_flags(source: dict, video_stream: dict, audio_stream: dict) -> list:
    flags = []
    text = " ".join(
        str(value or "")
        for value in (
            source.get("Name") if isinstance(source, dict) else "",
            source.get("Container") if isinstance(source, dict) else "",
            video_stream.get("DisplayTitle") if isinstance(video_stream, dict) else "",
            video_stream.get("VideoRange") if isinstance(video_stream, dict) else "",
            video_stream.get("VideoRangeType") if isinstance(video_stream, dict) else "",
            video_stream.get("Profile") if isinstance(video_stream, dict) else "",
            audio_stream.get("DisplayTitle") if isinstance(audio_stream, dict) else "",
            audio_stream.get("Profile") if isinstance(audio_stream, dict) else "",
            audio_stream.get("Codec") if isinstance(audio_stream, dict) else "",
        )
    ).lower()
    if "dolby vision" in text or "dovi" in text or "dvhe" in text:
        flags.append("Dolby Vision")
    if "hdr10+" in text:
        flags.append("HDR10+")
    elif "hdr" in text:
        flags.append("HDR")
    if "truehd" in text or "atmos" in text:
        flags.append("Dolby Atmos")
    elif "dts:x" in text or "dtsx" in text:
        flags.append("DTS:X")
    return flags


def _emby_media_source_details(item: dict) -> list:
    if not isinstance(item, dict):
        return []
    additional_parts = item.get("__additional_parts")
    if isinstance(additional_parts, list) and additional_parts:
        details = []

        def _append_item_version(version_item: dict, idx: int, is_primary: bool) -> None:
            if not isinstance(version_item, dict):
                return
            source_details = _emby_media_source_details({k: v for k, v in version_item.items() if k != "__additional_parts"})
            if source_details:
                detail = dict(source_details[0])
            else:
                detail = {
                    "id": "",
                    "name": str(version_item.get("Name") or f"版本 {idx + 1}").strip(),
                    "path": str(version_item.get("Path") or "").strip(),
                    "resolution": "",
                    "video_codec": "",
                    "audio_codec": "",
                    "audio_channels": "",
                    "container": str(version_item.get("Container") or "").strip(),
                    "size": _format_bytes_human(version_item.get("Size")),
                    "size_bytes": version_item.get("Size") or 0,
                    "bitrate": _format_bitrate_human(version_item.get("Bitrate")),
                    "flags": [],
                    "is_primary": is_primary,
                }
            detail["name"] = str(version_item.get("Name") or detail.get("name") or f"版本 {idx + 1}").strip()
            detail["is_primary"] = is_primary
            detail["action"] = "item"
            detail["item_id"] = str(version_item.get("Id") or "").strip()
            detail["source_id"] = detail.get("id") or ""
            details.append(detail)

        _append_item_version(item, 0, True)
        for idx, part in enumerate(additional_parts, start=1):
            _append_item_version(part, idx, False)
        return details

    sources = _emby_split_media_sources(item)
    if not sources:
        direct_path = str(item.get("Path") or "").strip()
        if not direct_path:
            return []
        video = _emby_pick_stream(item, "Video")
        audio = _emby_pick_stream(item, "Audio")
        width = video.get("Width") if isinstance(video, dict) else None
        height = video.get("Height") if isinstance(video, dict) else None
        resolution = f"{width}x{height}" if width and height else str(video.get("DisplayTitle") or "").strip()
        audio_channels = (
            str(audio.get("ChannelLayout") or "").strip()
            or (f"{audio.get('Channels')}ch" if audio.get("Channels") else "")
        )
        return [{
            "id": "",
            "name": "默认版本",
            "path": direct_path,
            "resolution": resolution,
            "video_codec": str(video.get("Codec") or "").strip().upper(),
            "audio_codec": str(audio.get("Codec") or "").strip().upper(),
            "audio_channels": audio_channels,
            "container": str(item.get("Container") or "").strip(),
            "size": _format_bytes_human(item.get("Size")),
            "size_bytes": item.get("Size") or 0,
            "bitrate": _format_bitrate_human(item.get("Bitrate")),
            "flags": _emby_video_flags(item, video, audio),
            "is_primary": True,
            "action": "item" if str(item.get("Id") or "").strip() else "none",
            "item_id": str(item.get("Id") or "").strip(),
            "source_id": "",
        }]

    details = []
    for idx, source in enumerate(sources):
        if not isinstance(source, dict):
            continue
        video = _emby_pick_stream(source, "Video")
        audio = _emby_pick_stream(source, "Audio")
        width = video.get("Width") if isinstance(video, dict) else None
        height = video.get("Height") if isinstance(video, dict) else None
        resolution = f"{width}x{height}" if width and height else str(video.get("DisplayTitle") or "").strip()
        audio_channels = (
            str(audio.get("ChannelLayout") or "").strip()
            or (f"{audio.get('Channels')}ch" if audio.get("Channels") else "")
        )
        source_name = str(source.get("Name") or source.get("Id") or "").strip()
        details.append({
            "id": str(source.get("Id") or "").strip(),
            "name": source_name or f"版本 {idx + 1}",
            "path": str(source.get("Path") or "").strip(),
            "resolution": resolution,
            "video_codec": str(video.get("Codec") or "").strip().upper(),
            "audio_codec": str(audio.get("Codec") or "").strip().upper(),
            "audio_channels": audio_channels,
            "container": str(source.get("Container") or "").strip(),
            "size": _format_bytes_human(source.get("Size") if source.get("Size") is not None else item.get("Size")),
            "size_bytes": source.get("Size") if source.get("Size") is not None else (item.get("Size") or 0),
            "bitrate": _format_bitrate_human(source.get("Bitrate") if source.get("Bitrate") is not None else item.get("Bitrate")),
            "flags": _emby_video_flags(source, video, audio),
            "is_primary": idx == 0,
            "action": "item",
            "item_id": str(item.get("Id") or "").strip(),
            "source_id": str(source.get("Id") or "").strip(),
        })
    return details


def _emby_media_display_path(item: dict) -> str:
    paths = _emby_media_source_paths(item)
    return paths[0] if paths else ""


def _emby_item_has_inline_media_versions(item: dict) -> bool:
    if not isinstance(item, dict):
        return False
    return len(_emby_collapse_strm_proxy_versions(_emby_media_source_details(item))) >= 2


def _emby_duplicate_candidate_items(items: list) -> list:
    """Keep inline versions and every member of a split-item duplicate set."""
    source_items = [item for item in (items or []) if isinstance(item, dict)]
    counts_by_key = {}
    for item in source_items:
        key = _emby_version_group_key(item)
        if key:
            counts_by_key[key] = counts_by_key.get(key, 0) + 1
    return [
        item for item in source_items
        if _emby_item_has_inline_media_versions(item)
        or counts_by_key.get(_emby_version_group_key(item), 0) >= 2
    ]


def _emby_is_strm_path(path: str) -> bool:
    normalized = str(path or "").strip().split("?", 1)[0].split("#", 1)[0].lower()
    return normalized.endswith(".strm")


def _emby_detail_is_strm(detail: dict) -> bool:
    if not isinstance(detail, dict):
        return False
    if _emby_is_strm_path(detail.get("path") or ""):
        return True
    container = str(detail.get("container") or "").strip().lower()
    if container == "strm":
        return True
    name = str(detail.get("name") or "").strip().lower()
    return name.endswith(".strm") or name == "strm"


def _emby_path_stem_key(path: str) -> str:
    normalized = str(path or "").strip().replace("\\", "/")
    normalized = normalized.split("?", 1)[0].split("#", 1)[0].rstrip()
    if not normalized:
        return ""
    slash_idx = normalized.rfind("/")
    dot_idx = normalized.rfind(".")
    if dot_idx > slash_idx:
        normalized = normalized[:dot_idx]
    return normalized.rstrip("/").lower()


def _emby_path_dir_and_stem(path: str) -> tuple[str, str]:
    normalized = str(path or "").strip().replace("\\", "/")
    normalized = normalized.split("?", 1)[0].split("#", 1)[0].rstrip()
    if not normalized:
        return "", ""
    slash_idx = normalized.rfind("/")
    directory = normalized[:slash_idx].rstrip("/").lower() if slash_idx >= 0 else ""
    filename = normalized[slash_idx + 1:] if slash_idx >= 0 else normalized
    dot_idx = filename.rfind(".")
    stem = filename[:dot_idx] if dot_idx > 0 else filename
    return directory, stem.strip().lower()


def _emby_detail_has_media_traits(detail: dict) -> bool:
    if not isinstance(detail, dict):
        return False
    for key in ("resolution", "video_codec", "audio_codec", "size", "bitrate"):
        if str(detail.get(key) or "").strip():
            return True
    flags = detail.get("flags")
    return isinstance(flags, list) and bool(flags)


def _emby_collapse_strm_proxy_versions(details: list) -> list:
    source_details = [detail for detail in (details or []) if isinstance(detail, dict)]
    if len(source_details) < 2:
        return source_details

    strm_stem_keys = set()
    physical_stem_keys = set()
    for detail in source_details:
        path = str(detail.get("path") or "").strip()
        directory, stem = _emby_path_dir_and_stem(path)
        if not directory or not stem:
            continue
        key = (directory, stem)
        if _emby_detail_is_strm(detail):
            strm_stem_keys.add(key)
        else:
            physical_stem_keys.add(key)
    proxy_stem_keys = strm_stem_keys & physical_stem_keys
    if proxy_stem_keys:
        source_details = [
            detail for detail in source_details
            if not (
                _emby_detail_is_strm(detail)
                and _emby_path_dir_and_stem(detail.get("path") or "") in proxy_stem_keys
            )
        ]
        if len(source_details) < 2:
            return source_details

    physical_item_ids = {
        str(detail.get("item_id") or "").strip()
        for detail in source_details
        if str(detail.get("item_id") or "").strip()
        and not _emby_detail_is_strm(detail)
    }
    if physical_item_ids:
        source_details = [
            detail for detail in source_details
            if not (
                _emby_detail_is_strm(detail)
                and str(detail.get("item_id") or "").strip() in physical_item_ids
                and not _emby_detail_has_media_traits(detail)
            )
        ]
        if len(source_details) < 2:
            return source_details

    grouped = {}
    passthrough = []
    for detail in source_details:
        path = str(detail.get("path") or "").strip()
        key = _emby_path_stem_key(path)
        if not key:
            passthrough.append(detail)
            continue
        grouped.setdefault(key, []).append(detail)

    collapsed = []
    for key, group in grouped.items():
        if len(group) >= 2 and any(_emby_detail_is_strm(item) for item in group):
            physical = [item for item in group if not _emby_detail_is_strm(item)]
            collapsed.append(physical[0] if physical else group[0])
        else:
            collapsed.extend(group)
    collapsed.extend(passthrough)
    return collapsed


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


def _parse_emby_subtitle_languages(raw) -> list:
    result = []
    seen = set()
    for token in _parse_csv_tokens(raw):
        text = str(token or "").strip()
        if not text:
            continue
        key = text.lower()
        if key in seen:
            continue
        seen.add(key)
        result.append(text)
    return result


def _emby_collect_subtitle_streams_from_episode(item: dict) -> list:
    if not isinstance(item, dict):
        return []

    root_streams = item.get("MediaStreams")
    root_streams = root_streams if isinstance(root_streams, list) else []
    sources = _emby_split_media_sources(item)
    if not sources and root_streams:
        sources = [{"Id": "", "Name": "默认版本", "MediaStreams": root_streams}]
    if not sources:
        return []

    result = []
    seen = set()
    for idx, source in enumerate(sources):
        source_id = str((source or {}).get("Id") or "").strip()
        source_name = str((source or {}).get("Name") or "").strip()
        streams = source.get("MediaStreams") if isinstance(source, dict) else None
        if not isinstance(streams, list):
            streams = root_streams if idx == 0 else []
        for stream in streams:
            if not isinstance(stream, dict):
                continue
            if str(stream.get("Type") or "").strip().lower() != "subtitle":
                continue
            stream_index = stream.get("Index")
            if stream_index in (None, ""):
                stream_index = stream.get("StreamIndex")
            if stream_index in (None, ""):
                stream_index = stream.get("Order")
            key = (
                source_id,
                str(stream_index or ""),
                str(stream.get("Language") or "").strip().lower(),
                str(stream.get("Title") or "").strip().lower(),
                str(stream.get("DisplayTitle") or "").strip().lower(),
                str(stream.get("Codec") or "").strip().lower(),
                str(stream.get("DeliveryMethod") or "").strip().lower(),
                bool(stream.get("IsExternal")),
            )
            if key in seen:
                continue
            seen.add(key)
            result.append({
                "source_id": source_id,
                "source_name": source_name,
                "stream_index": stream_index,
                "language": str(stream.get("Language") or "").strip(),
                "title": str(stream.get("Title") or "").strip(),
                "display_title": str(stream.get("DisplayTitle") or "").strip(),
                "display_language": str(stream.get("DisplayLanguage") or "").strip(),
                "codec": str(stream.get("Codec") or "").strip(),
                "delivery_method": str(stream.get("DeliveryMethod") or "").strip(),
                "is_external": bool(stream.get("IsExternal")),
                "is_text": bool(stream.get("IsTextSubtitleStream")),
                "forced": bool(stream.get("IsForced")),
                "raw": stream,
            })
    return result


def _emby_subtitle_stream_type_label(stream: dict) -> str:
    if not isinstance(stream, dict):
        return "未知"
    delivery = str(stream.get("delivery_method") or "").strip().lower()
    codec = str(stream.get("codec") or "").strip().lower()
    is_external = bool(stream.get("is_external"))
    is_text = bool(stream.get("is_text"))

    if is_external or delivery in ("external", "hls", "drop"):
        return "外挂"
    if delivery == "encode":
        return "内嵌"
    if delivery == "embed":
        return "内封"
    if codec in _EMBY_SUBTITLE_IMAGE_CODECS:
        return "内封"
    if codec in _EMBY_SUBTITLE_TEXT_CODECS:
        return "内封"
    if is_text:
        return "内封"
    # Without explicit delivery metadata, default to soft subtitles (内封) to avoid
    # over-reporting "burned-in" subtitles.
    return "内封"


def _emby_is_chinese_subtitle_stream(stream: dict) -> bool:
    if not isinstance(stream, dict):
        return False
    lang = str(stream.get("language") or "").strip().lower().replace("_", "-")
    if lang in _EMBY_SUBTITLE_CHINESE_LANG_CODES or lang.startswith("zh-"):
        return True
    text_parts = [
        stream.get("language"),
        stream.get("title"),
        stream.get("display_title"),
        stream.get("display_language"),
    ]
    merged_text = " ".join(str(part or "") for part in text_parts)
    lowered = merged_text.lower()
    if any(token in merged_text for token in ("中文", "简体", "繁体", "双语")):
        return True
    if "chinese" in lowered or "mandarin" in lowered:
        return True
    if re.search(r"(?:^|[^a-z0-9])(chi|zho|zh|chs|cht|cmn)(?:[^a-z0-9]|$)", lowered):
        return True
    return False


def _emby_episode_subtitle_snapshot(item: dict) -> dict:
    streams = _emby_collect_subtitle_streams_from_episode(item)
    counts = {"内封": 0, "内嵌": 0, "外挂": 0}
    chinese_counts = {"内封": 0, "内嵌": 0, "外挂": 0}
    for stream in streams:
        type_label = _emby_subtitle_stream_type_label(stream)
        if type_label not in counts:
            continue
        counts[type_label] += 1
        if _emby_is_chinese_subtitle_stream(stream):
            chinese_counts[type_label] += 1

    has_chinese = sum(chinese_counts.values()) > 0
    summary = " / ".join(
        f"{label}{counts[label]}"
        for label in ("内封", "内嵌", "外挂")
    )
    chinese_summary = " / ".join(
        f"{label}{chinese_counts[label]}"
        for label in ("内封", "内嵌", "外挂")
    )
    return {
        "streams": streams,
        "counts": counts,
        "chinese_counts": chinese_counts,
        "has_chinese": has_chinese,
        "summary": summary,
        "chinese_summary": chinese_summary,
    }


def _emby_remote_subtitle_score(candidate: dict) -> float:
    if not isinstance(candidate, dict):
        return -1.0
    score = 0.0
    if bool(candidate.get("IsHashMatch")):
        score += 1000.0
    if bool(candidate.get("Forced")):
        score -= 80.0
    if bool(candidate.get("HearingImpaired")):
        score -= 20.0
    if bool(candidate.get("MachineTranslated")):
        score -= 10.0
    if bool(candidate.get("AiTranslated")):
        score += 5.0
    try:
        score += max(0.0, float(candidate.get("CommunityRating") or 0.0) * 10.0)
    except Exception:
        pass
    try:
        score += min(200.0, max(0.0, float(candidate.get("DownloadCount") or 0.0) / 50.0))
    except Exception:
        pass

    text = " ".join(
        str(candidate.get(key) or "")
        for key in ("Name", "ProviderName", "Format", "ThreeLetterISOLanguageName")
    )
    lowered = text.lower()
    if any(token in text for token in ("中文", "简体", "繁体", "双语")):
        score += 60.0
    if "chinese" in lowered:
        score += 40.0
    if re.search(r"(?:^|[^a-z0-9])(chi|zho|zh|chs|cht|cmn)(?:[^a-z0-9]|$)", lowered):
        score += 30.0
    return score


def _emby_pick_best_remote_subtitle(candidates: list, *, prefer_perfect_match: bool = True) -> dict:
    rows = [row for row in (candidates or []) if isinstance(row, dict) and str(row.get("Id") or "").strip()]
    if not rows:
        return {}
    if prefer_perfect_match:
        perfect = [row for row in rows if bool(row.get("IsHashMatch"))]
        if perfect:
            rows = perfect
    rows.sort(key=_emby_remote_subtitle_score, reverse=True)
    return rows[0] if rows else {}


def _emby_request_post(
    base_url: str,
    api_key: str,
    path: str,
    *,
    params: Optional[dict] = None,
    timeout: int = 20,
) -> Tuple[bool, dict, str]:
    base = str(base_url or "").strip().rstrip("/")
    token = str(api_key or "").strip()
    normalized_path = "/" + str(path or "").strip().lstrip("/")
    if not base:
        return False, {}, "Emby 地址为空"
    if not token:
        return False, {}, "Emby API Key 为空"
    if normalized_path == "/":
        return False, {}, "Emby 路径为空"

    candidate_paths = [normalized_path]
    if normalized_path.startswith("/emby/"):
        fallback = normalized_path[len("/emby"):]
        if fallback and fallback not in candidate_paths:
            candidate_paths.append(fallback)
    else:
        fallback = "/emby" + normalized_path
        if fallback not in candidate_paths:
            candidate_paths.append(fallback)

    base_params = dict(params or {})
    base_params.setdefault("api_key", token)
    headers = {
        "Accept": "application/json",
        "X-Emby-Token": token,
        "User-Agent": "tg-file-monitor/emby-subtitle-check",
    }

    last_error = ""
    for idx, sub_path in enumerate(candidate_paths):
        url = f"{base}{sub_path}"
        try:
            resp = _requests_request(
                "POST",
                url,
                params=base_params,
                headers=headers,
                timeout=timeout,
                proxy_scope="service",
            )
        except Exception as e:
            last_error = f"{type(e).__name__}: {e}"
            continue

        status = int(getattr(resp, "status_code", 0) or 0)
        text = re.sub(r"\s+", " ", str(getattr(resp, "text", "") or "").strip())
        payload = {}
        try:
            parsed = resp.json()
            if isinstance(parsed, dict):
                payload = parsed
        except Exception:
            payload = {}

        if status == 404 and idx == 0 and len(candidate_paths) > 1:
            last_error = "HTTP 404"
            continue
        if status in (200, 201, 202, 204):
            return True, payload, ""
        detail = str(payload.get("detail") or payload.get("message") or "").strip()
        if not detail:
            detail = text[:180]
        return False, payload, detail or f"HTTP {status}"

    return False, {}, last_error or "Emby POST 请求失败"


def _emby_search_remote_subtitles(
    base_url: str,
    api_key: str,
    item_id: str,
    language: str,
    *,
    timeout: int = 20,
    prefer_perfect_match: bool = True,
) -> Tuple[list, str]:
    iid = str(item_id or "").strip()
    lang = str(language or "").strip()
    if not iid or not lang:
        return [], "缺少 item_id 或 language"
    path = f"/Items/{quote(iid, safe='')}/RemoteSearch/Subtitles/{quote(lang, safe='')}"
    params_options = [{"IsPerfectMatch": "true"}] if prefer_perfect_match else [{}]
    if prefer_perfect_match:
        params_options.append({})
    errors = []
    for params in params_options:
        ok, payload, err = _emby_request_json(base_url, api_key, path, params=params, timeout=timeout)
        if not ok:
            if err:
                errors.append(err)
            continue
        if isinstance(payload, list):
            rows = [row for row in payload if isinstance(row, dict)]
        elif isinstance(payload, dict):
            if isinstance(payload.get("Items"), list):
                rows = [row for row in (payload.get("Items") or []) if isinstance(row, dict)]
            elif isinstance(payload.get("Data"), list):
                rows = [row for row in (payload.get("Data") or []) if isinstance(row, dict)]
            else:
                rows = []
        else:
            rows = []
        if rows:
            return rows, ""
    return [], "；".join(errors[:2]) if errors else "未找到可用远程字幕"


def _emby_download_remote_subtitle(
    base_url: str,
    api_key: str,
    item_id: str,
    subtitle_id: str,
    *,
    timeout: int = 20,
) -> Tuple[bool, str]:
    iid = str(item_id or "").strip()
    sid = str(subtitle_id or "").strip()
    if not iid or not sid:
        return False, "缺少 item_id 或 subtitle_id"
    attempts = [
        (f"/Items/{quote(iid, safe='')}/RemoteSearch/Subtitles/{quote(sid, safe='')}", {}),
        (f"/Items/{quote(iid, safe='')}/DownloadRemoteSubtitles", {"SubtitleId": sid}),
        (f"/Items/{quote(iid, safe='')}/DownloadRemoteSubtitles", {"Id": sid}),
    ]
    errors = []
    for path, params in attempts:
        ok, payload, err = _emby_request_post(base_url, api_key, path, params=params, timeout=timeout)
        if ok:
            if isinstance(payload, dict) and ("Success" in payload) and (not bool(payload.get("Success"))):
                detail = str(payload.get("Message") or payload.get("message") or "").strip() or "success=false"
                errors.append(detail)
                continue
            return True, ""
        if err:
            errors.append(err)
    return False, "；".join(errors[:3]) if errors else "字幕下载失败"


def _emby_episode_label(item: dict) -> str:
    season_num = _coerce_season_int((item or {}).get("ParentIndexNumber")) or 0
    episode_num = _coerce_episode_int((item or {}).get("IndexNumber")) or 0
    if season_num > 0 and episode_num > 0:
        return f"S{season_num:02d}E{episode_num:02d}"
    if episode_num > 0:
        return f"E{episode_num:02d}"
    return "-"


def _run_emby_subtitle_check_once(
    config: dict,
    *,
    selected_library_ids: Optional[list] = None,
    trigger: str = "manual",
) -> dict:
    runtime_config = copy.deepcopy(config or {})
    drama_cfg = runtime_config.get("drama_calendar") if isinstance(runtime_config.get("drama_calendar"), dict) else {}
    emby_cfg = _normalize_emby_gap_fill_config((drama_cfg or {}).get("emby_gap_fill"))
    subtitle_cfg = _normalize_emby_subtitle_check_config((drama_cfg or {}).get("emby_subtitle_check"))
    base_url = str(emby_cfg.get("base_url") or "").strip().rstrip("/")
    api_key = str(emby_cfg.get("api_key") or "").strip()
    timeout = int(subtitle_cfg.get("request_timeout_seconds") or 20)
    auto_download = bool(subtitle_cfg.get("auto_download"))
    prefer_perfect = bool(subtitle_cfg.get("prefer_perfect_match"))
    search_languages = _parse_emby_subtitle_languages(subtitle_cfg.get("search_languages"))

    if not base_url or not api_key:
        return {
            "success": False,
            "message": "未配置 Emby 地址或 API Key",
            "summary": {},
            "series_reports": [],
            "episode_reports": [],
        }

    user_id, user_err = _emby_resolve_user_id(base_url, api_key, emby_cfg.get("user_id") or "", timeout=timeout)
    if not user_id:
        return {
            "success": False,
            "message": f"解析 Emby 用户失败：{user_err or 'unknown'}",
            "summary": {},
            "series_reports": [],
            "episode_reports": [],
        }

    libraries, library_err = _emby_fetch_library_items(base_url, api_key, user_id, timeout=timeout)
    wanted_ids = _parse_emby_library_ids(selected_library_ids or subtitle_cfg.get("library_ids"))
    tv_type_set = {"tvshows", "series", "tvshow", "tv"}
    tv_library_ids = _emby_library_ids_by_type(libraries, wanted_ids, tv_type_set)
    if not tv_library_ids and wanted_ids:
        tv_library_ids = wanted_ids
    if not tv_library_ids:
        tv_library_ids = _emby_library_ids_by_type(libraries, [], tv_type_set)
    if not tv_library_ids and libraries:
        tv_library_ids = [str(lib.get("id") or "").strip() for lib in libraries if str(lib.get("id") or "").strip()]

    max_series = int(subtitle_cfg.get("max_series") or 0)
    max_eps_per_series = int(subtitle_cfg.get("max_episodes_per_series") or 0)
    max_eps_total = max(1, int(subtitle_cfg.get("max_episodes_total") or 3000))

    series_items, series_err = _emby_fetch_series_items(
        base_url,
        api_key,
        user_id,
        tv_library_ids,
        max_series,
    )
    if not series_items:
        message = series_err or library_err or "未读取到电视剧"
        return {
            "success": False,
            "message": message,
            "summary": {
                "series_total": 0,
                "episodes_scanned": 0,
                "episodes_missing_chinese": 0,
                "downloads_ok": 0,
                "downloads_failed": 0,
            },
            "series_reports": [],
            "episode_reports": [],
        }

    episodes_scanned = 0
    episodes_with_chinese = 0
    episodes_missing_chinese = 0
    downloads_ok = 0
    downloads_failed = 0
    chinese_internal = 0
    chinese_burned = 0
    chinese_external = 0
    series_reports = []
    episode_reports = []
    errors = []
    stopped = False

    for series in series_items:
        _raise_if_emby_subtitle_check_cancelled()
        series_id = str(series.get("Id") or "").strip()
        series_title = str(series.get("Name") or "").strip() or series_id or "未命名剧集"
        if not series_id:
            continue
        if episodes_scanned >= max_eps_total:
            break
        episodes, episode_err = _emby_fetch_episodes_for_series_versions(
            base_url,
            api_key,
            user_id,
            series_id,
        )
        if episode_err and len(errors) < 8:
            errors.append(f"{series_title}: {episode_err}")
        if not isinstance(episodes, list):
            episodes = []

        episodes = [row for row in episodes if isinstance(row, dict)]
        episodes.sort(
            key=lambda row: (
                _coerce_season_int(row.get("ParentIndexNumber")) or 0,
                _coerce_episode_int(row.get("IndexNumber")) or 0,
                str(row.get("Name") or ""),
            )
        )
        if max_eps_per_series > 0:
            episodes = episodes[:max_eps_per_series]
        remain_total = max_eps_total - episodes_scanned
        if remain_total <= 0:
            break
        if len(episodes) > remain_total:
            episodes = episodes[:remain_total]

        series_total = 0
        series_missing = 0
        series_download_ok = 0
        series_download_failed = 0

        for episode in episodes:
            _raise_if_emby_subtitle_check_cancelled()
            item_id = str(episode.get("Id") or "").strip()
            if not item_id:
                continue
            series_total += 1
            episodes_scanned += 1
            snapshot = _emby_episode_subtitle_snapshot(episode)
            counts = snapshot.get("counts") if isinstance(snapshot.get("counts"), dict) else {}
            chinese_counts = snapshot.get("chinese_counts") if isinstance(snapshot.get("chinese_counts"), dict) else {}
            has_chinese = bool(snapshot.get("has_chinese"))
            chinese_internal += int(chinese_counts.get("内封") or 0)
            chinese_burned += int(chinese_counts.get("内嵌") or 0)
            chinese_external += int(chinese_counts.get("外挂") or 0)

            episode_name = str(episode.get("Name") or "").strip() or item_id
            episode_label = _emby_episode_label(episode)
            download_status = ""
            downloaded = False
            picked_provider = ""
            picked_subtitle = ""

            if has_chinese:
                episodes_with_chinese += 1
            else:
                episodes_missing_chinese += 1
                series_missing += 1
                if auto_download:
                    best_candidate = {}
                    search_errs = []
                    for lang in search_languages:
                        candidates, search_err = _emby_search_remote_subtitles(
                            base_url,
                            api_key,
                            item_id,
                            lang,
                            timeout=timeout,
                            prefer_perfect_match=prefer_perfect,
                        )
                        if not candidates:
                            if search_err:
                                search_errs.append(f"{lang}:{search_err}")
                            continue
                        best_candidate = _emby_pick_best_remote_subtitle(
                            candidates,
                            prefer_perfect_match=prefer_perfect,
                        )
                        if best_candidate:
                            break
                    if best_candidate:
                        subtitle_id = str(best_candidate.get("Id") or "").strip()
                        ok, err = _emby_download_remote_subtitle(
                            base_url,
                            api_key,
                            item_id,
                            subtitle_id,
                            timeout=timeout,
                        )
                        if ok:
                            downloaded = True
                            downloads_ok += 1
                            series_download_ok += 1
                            picked_provider = str(best_candidate.get("ProviderName") or "").strip()
                            picked_subtitle = str(best_candidate.get("Name") or subtitle_id).strip()
                            download_status = "已提交下载"
                        else:
                            downloads_failed += 1
                            series_download_failed += 1
                            download_status = err or "下载失败"
                    else:
                        downloads_failed += 1
                        series_download_failed += 1
                        download_status = "未找到候选字幕"
                        if search_errs:
                            download_status = f"{download_status}（{'；'.join(search_errs[:2])}）"

            if len(episode_reports) < 300:
                episode_reports.append({
                    "series": series_title,
                    "episode": episode_label,
                    "name": episode_name,
                    "item_id": item_id,
                    "subtitle_summary": snapshot.get("summary") or "-",
                    "chinese_summary": snapshot.get("chinese_summary") or "-",
                    "has_chinese": has_chinese,
                    "missing_chinese": not has_chinese,
                    "downloaded": downloaded,
                    "download_status": download_status,
                    "download_provider": picked_provider,
                    "download_subtitle": picked_subtitle,
                    "internal_count": int(counts.get("内封") or 0),
                    "embedded_count": int(counts.get("内嵌") or 0),
                    "external_count": int(counts.get("外挂") or 0),
                })

        if series_total > 0 and len(series_reports) < 200:
            series_reports.append({
                "series_id": series_id,
                "title": series_title,
                "episodes_scanned": series_total,
                "missing_chinese": series_missing,
                "download_ok": series_download_ok,
                "download_failed": series_download_failed,
            })

    if _EMBY_SUBTITLE_CHECK_STOP_EVENT.is_set():
        stopped = True

    summary = {
        "series_total": len(series_reports),
        "episodes_scanned": episodes_scanned,
        "episodes_with_chinese": episodes_with_chinese,
        "episodes_missing_chinese": episodes_missing_chinese,
        "downloads_ok": downloads_ok,
        "downloads_failed": downloads_failed,
        "chinese_internal": chinese_internal,
        "chinese_embedded": chinese_burned,
        "chinese_external": chinese_external,
        "trigger": trigger,
        "searched_languages": ",".join(search_languages),
        "auto_download": auto_download,
        "errors": errors[:8],
    }

    message = (
        f"字幕检查完成：扫描 {episodes_scanned} 集，缺少中文 {episodes_missing_chinese} 集，"
        f"自动下载成功 {downloads_ok} 集，失败 {downloads_failed} 集。"
    )
    if stopped:
        message = (
            f"字幕检查已停止：已扫描 {episodes_scanned} 集，缺少中文 {episodes_missing_chinese} 集，"
            f"自动下载成功 {downloads_ok} 集。"
        )
    if errors:
        message += f"（告警：{'；'.join(errors[:2])}）"

    return {
        "success": True,
        "stopped": stopped,
        "message": message,
        "summary": summary,
        "series_reports": series_reports,
        "episode_reports": episode_reports,
    }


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


def _emby_media_version_title(item: dict) -> str:
    if not isinstance(item, dict):
        return "未命名媒体"
    item_type = str(item.get("Type") or "").strip()
    name = str(item.get("Name") or "").strip() or "未命名媒体"
    if item_type == "Episode":
        series_name = str(item.get("SeriesName") or "").strip()
        season = _coerce_season_int(item.get("ParentIndexNumber")) or 0
        episode = _coerce_episode_int(item.get("IndexNumber")) or 0
        if series_name and season > 0 and episode > 0:
            return f"{series_name} S{season:02d}E{episode:02d} {name}"
    return name


def _emby_fetch_library_locations(base_url: str, api_key: str, timeout: int = 8) -> dict:
    """管理员接口 /Library/VirtualFolders 拿各库真实挂载路径（Locations）。
    返回 {匹配键: [路径...]}，键含 ItemId 与库名（小写），供调用方按 id/name 对齐。"""
    ok, payload, err = _emby_request_json_cached(
        base_url, api_key, "/Library/VirtualFolders", timeout=max(3, int(timeout or 8)), ttl_seconds=60,
    )
    if not ok or not isinstance(payload, list):
        return {}
    locations = {}
    for folder in payload:
        if not isinstance(folder, dict):
            continue
        locs = [str(p or "").strip() for p in (folder.get("Locations") or []) if str(p or "").strip()]
        if not locs:
            continue
        item_id = str(folder.get("ItemId") or "").strip()
        name = str(folder.get("Name") or "").strip().lower()
        if item_id:
            locations.setdefault(item_id, locs)
        if name:
            locations.setdefault(name, locs)
    return locations


def _emby_fetch_library_items(base_url: str, api_key: str, user_id: str = "", timeout: int = 20) -> Tuple[list, str]:
    candidates = [
        ("/Library/MediaFolders", {}),
    ]
    uid = str(user_id or "").strip()
    if uid:
        candidates.append((f"/Users/{quote(uid, safe='')}/Views", {}))

    last_err = ""
    seen = set()
    libraries = []
    for path, params in candidates:
        ok, payload, err = _emby_request_json_cached(
            base_url,
            api_key,
            path,
            params=params,
            timeout=max(3, int(timeout or 20)),
            ttl_seconds=60,
        )
        if not ok or not isinstance(payload, dict):
            last_err = err or "媒体库列表查询失败"
            continue
        items = payload.get("Items")
        if not isinstance(items, list):
            last_err = "媒体库列表格式异常"
            continue
        for item in items:
            if not isinstance(item, dict):
                continue
            library_id = str(item.get("Id") or "").strip()
            if not library_id or library_id in seen:
                continue
            seen.add(library_id)
            libraries.append({
                "id": library_id,
                "name": str(item.get("Name") or library_id).strip(),
                "type": str(item.get("CollectionType") or item.get("Type") or "").strip(),
            })
        if libraries:
            locations_map = _emby_fetch_library_locations(base_url, api_key, timeout=min(timeout, 8))
            if locations_map:
                for lib in libraries:
                    locs = locations_map.get(lib["id"]) or locations_map.get(str(lib.get("name") or "").lower()) or []
                    if locs:
                        lib["locations"] = locs
            return libraries, ""
    return libraries, last_err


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


def _emby_upload_primary_image(
    base_url: str,
    api_key: str,
    item_id: str,
    image_bytes: bytes,
    *,
    timeout: int = 45,
    image_type: str = "Primary",
) -> Tuple[bool, str]:
    base = str(base_url or "").strip().rstrip("/")
    token = str(api_key or "").strip()
    iid = _normalize_emby_poster_item_id(item_id)
    if not base or not token or not iid:
        return False, "Emby 地址、API Key 或媒体 ID 为空"
    if not isinstance(image_bytes, (bytes, bytearray)) or not image_bytes:
        return False, "封面图片为空"
    normalized_image_type = "Thumb" if str(image_type or "").strip().lower() == "thumb" else "Primary"
    normalized_path = f"/Items/{quote(iid, safe='')}/Images/{normalized_image_type}"
    candidate_paths = [normalized_path, "/emby" + normalized_path]
    encoded_image = base64.b64encode(bytes(image_bytes))
    headers = {
        "Accept": "application/json",
        "Content-Type": "image/jpeg",
        "X-Emby-Token": token,
        "User-Agent": "tg-file-monitor/emby-poster",
    }
    params = {"api_key": token}
    last_err = ""
    for index, path in enumerate(candidate_paths):
        try:
            response = _requests_post(
                f"{base}{path}",
                params=params,
                headers=headers,
                data=encoded_image,
                timeout=max(10, int(timeout or 45)),
                proxy_scope="service",
            )
        except Exception as exc:
            last_err = f"{type(exc).__name__}: {exc}"
            continue
        status = int(getattr(response, "status_code", 0) or 0)
        if status in (200, 201, 202, 204):
            return True, ""
        if status == 404 and index == 0:
            last_err = "HTTP 404"
            continue
        body = re.sub(r"\s+", " ", str(getattr(response, "text", "") or "")).strip()[:240]
        last_err = f"HTTP {status}: {body}" if body else f"HTTP {status}"
        if status in (405, 429):
            return False, last_err
    return False, last_err or "Emby 封面写入失败"


def _emby_verify_primary_image_download(
    base_url: str,
    api_key: str,
    item: dict,
    *,
    timeout: int = 30,
    image_type: str = "Primary",
    max_width: int = EMBY_POSTER_WIDTH,
) -> Tuple[bool, str]:
    base = str(base_url or "").strip().rstrip("/")
    token = str(api_key or "").strip()
    item_id = _normalize_emby_poster_item_id((item or {}).get("Id"))
    if not base or not token or not item_id:
        return False, "缺少 Emby 地址、API Key 或媒体 ID"
    normalized_image_type = "Thumb" if str(image_type or "").strip().lower() == "thumb" else "Primary"
    image_tags = (item or {}).get("ImageTags")
    image_tag = ""
    if isinstance(image_tags, dict):
        for key, value in image_tags.items():
            if str(key or "").strip().lower() == normalized_image_type.lower():
                image_tag = str(value or "").strip()
                break
    if not image_tag:
        image_tag = str((item or {}).get(f"{normalized_image_type}ImageTag") or "").strip()
    if not image_tag:
        return False, f"Emby 条目没有返回 {normalized_image_type} 图片标签"

    headers = {
        "Accept": "image/jpeg,image/*;q=0.9,*/*;q=0.5",
        "X-Emby-Token": token,
        "User-Agent": "tg-file-monitor/emby-poster-verify",
    }
    params = {
        "api_key": token,
        "tag": image_tag,
        "maxWidth": str(max(320, int(max_width or EMBY_POSTER_WIDTH))),
        "quality": "95",
    }
    normalized_path = f"/Items/{quote(item_id, safe='')}/Images/{normalized_image_type}"
    candidate_paths = [normalized_path]
    base_path = str(urlsplit(base).path or "").rstrip("/").lower()
    if not base_path.endswith("/emby"):
        candidate_paths.append("/emby" + normalized_path)
    last_err = ""
    for index, path in enumerate(candidate_paths):
        try:
            response = _requests_get(
                f"{base}{path}",
                params=params,
                headers=headers,
                timeout=max(10, int(timeout or 30)),
                proxy_scope="service",
            )
        except Exception as exc:
            last_err = f"{type(exc).__name__}: {exc}"
            continue
        status = int(getattr(response, "status_code", 0) or 0)
        if status == 404 and index == 0 and len(candidate_paths) > 1:
            last_err = "HTTP 404"
            continue
        if status >= 400:
            last_err = f"HTTP {status}"
            continue
        image_content = bytes(getattr(response, "content", b"") or b"")
        if len(image_content) < 1024:
            last_err = f"Emby 图片响应过小（{len(image_content)} bytes）"
            continue
        try:
            from PIL import Image
            with Image.open(io.BytesIO(image_content)) as image:
                width, height = image.size
                image.verify()
            if width <= 0 or height <= 0:
                last_err = "Emby 返回的图片尺寸无效"
                continue
        except Exception as exc:
            last_err = f"Emby 返回的封面不是有效图片：{type(exc).__name__}: {exc}"
            continue
        return True, ""
    return False, last_err or f"无法从 Emby 下载刚写入的 {normalized_image_type} 封面"


def _emby_fetch_primary_image_info(
    base_url: str,
    api_key: str,
    item_id: str,
    *,
    image_type: str = "Primary",
) -> Tuple[dict, str]:
    iid = _normalize_emby_poster_item_id(item_id)
    if not iid:
        return {}, "媒体 ID 无效"
    ok, payload, err = _emby_request_json(
        base_url,
        api_key,
        f"/Items/{quote(iid, safe='')}/Images",
        timeout=20,
    )
    if not ok or not isinstance(payload, list):
        return {}, err or "Emby 图片信息查询失败"
    normalized_image_type = "Thumb" if str(image_type or "").strip().lower() == "thumb" else "Primary"
    for image_info in payload:
        if not isinstance(image_info, dict):
            continue
        found_image_type = str(
            image_info.get("ImageType")
            or image_info.get("Type")
            or ""
        ).strip()
        if found_image_type.lower() == normalized_image_type.lower():
            return image_info, ""
    return {}, f"Emby 图片列表中没有 {normalized_image_type} 封面"


def _emby_primary_image_is_media_sidecar(
    target_item: dict,
    image_info: dict,
    *,
    image_mode: str = "portrait",
) -> bool:
    media_path = _emby_poster_storage_path(target_item)
    image_path = str((image_info or {}).get("Path") or "").strip()
    if not media_path or not image_path:
        return False
    if urlsplit(media_path).scheme or urlsplit(image_path).scheme:
        return False
    image_spec = _emby_poster_image_spec(image_mode)
    item_type = str((target_item or {}).get("Type") or "").strip()
    image_filename = os.path.basename(image_path).strip().lower()
    expected_filenames = {
        str(filename or "").strip().lower()
        for filename in image_spec["alternate_filenames"]
    }
    if (item_type == "Folder" or image_spec["mode"] == "landscape") and image_filename not in expected_filenames:
        return False
    media_directory = media_path if item_type in ("Series", "Folder") else os.path.dirname(media_path)
    image_directory = os.path.dirname(image_path)
    if not media_directory or not image_directory:
        return False
    normalized_media_dir = os.path.normcase(os.path.normpath(media_directory.replace("\\", "/")))
    normalized_image_dir = os.path.normcase(os.path.normpath(image_directory.replace("\\", "/")))
    return normalized_media_dir == normalized_image_dir


def _emby_scan_option_int(raw, *, default: int, max_value: int, allow_zero: bool = True) -> int:
    value = raw
    if isinstance(value, str):
        value = value.strip()
    if value in (None, ""):
        return default
    try:
        value = int(value)
    except Exception:
        return default
    if allow_zero and value <= 0:
        return 0
    if value <= 0:
        return default
    return max(1, min(value, max_value))


def _emby_year_filter_request_params(year_filter: Optional[dict]) -> dict:
    filt = year_filter if isinstance(year_filter, dict) else {}
    mode = str(filt.get("mode") or "").strip().lower()
    if mode == "exact":
        year = _normalize_emby_duplicate_year(filt.get("year"))
        return {"Years": year} if year else {}
    if mode == "range":
        year_from = _normalize_emby_duplicate_year(filt.get("year_from"))
        year_to = _normalize_emby_duplicate_year(filt.get("year_to"))
        if not year_from and not year_to:
            return {}
        start = int(year_from or "1900")
        end = int(year_to or str(datetime.datetime.now().year + 1))
        if start > end:
            start, end = end, start
        if end - start <= 50:
            return {"Years": ",".join(str(year) for year in range(start, end + 1))}
    return {}


def _emby_fetch_media_items_for_dedupe(
    base_url: str,
    api_key: str,
    user_id: str,
    library_ids: list,
    limit_total: int = 0,
    max_scan_seconds: int = 0,
    year_filter: Optional[dict] = None,
    cancel_cb=None,
    include_item_types: str = "Movie,Episode",
) -> Tuple[list, str]:
    items_out = []
    seen_ids = set()
    errors = []
    page_size = 500
    hard_cap_total = 300000
    configured_limit = _emby_scan_option_int(limit_total, default=0, max_value=hard_cap_total, allow_zero=True)
    max_total = configured_limit if configured_limit > 0 else hard_cap_total
    scan_seconds = _emby_scan_option_int(max_scan_seconds, default=0, max_value=3600, allow_zero=True)
    parent_ids = [str(v or "").strip() for v in (library_ids or []) if str(v or "").strip()] or [""]
    user_path = f"/Users/{quote(str(user_id or '').strip(), safe='')}/Items"
    started_at = time.time()
    deadline = (started_at + scan_seconds) if scan_seconds > 0 else 0
    year_params = _emby_year_filter_request_params(year_filter)

    def _fetch_parent(parent_id: str, per_parent_limit: int) -> tuple[list, list]:
        parent_items = []
        parent_errors = []
        parent_seen = set()
        start_index = 0
        while len(parent_items) < per_parent_limit:
            if cancel_cb and cancel_cb():
                parent_errors.append("用户已停止扫描")
                break
            if deadline and time.time() > deadline:
                parent_errors.append(f"媒体列表扫描超过 {scan_seconds} 秒，已提前返回部分结果")
                break
            params = {
                "Recursive": "true",
                "IncludeItemTypes": include_item_types,
                "Fields": "Path,ProviderIds,ProductionYear,PremiereDate,DateCreated,MediaSources,Overview,SeriesName,SeriesId,ParentIndexNumber,IndexNumber,CommunityRating,CriticRating,ImageTags",
                "SortBy": "SeriesName,ParentIndexNumber,IndexNumber,SortName",
                "SortOrder": "Ascending",
                "Limit": str(min(page_size, per_parent_limit - len(parent_items))),
                "StartIndex": str(start_index),
            }
            params.update(year_params)
            if parent_id:
                params["ParentId"] = parent_id
            ok, payload, err = _emby_request_json(base_url, api_key, user_path, params=params, timeout=20)
            if not ok or not isinstance(payload, dict):
                parent_errors.append(err or "媒体列表查询失败")
                break
            page_items = payload.get("Items")
            if not isinstance(page_items, list) or not page_items:
                break
            for item in page_items:
                if cancel_cb and cancel_cb():
                    parent_errors.append("用户已停止扫描")
                    break
                if not isinstance(item, dict):
                    continue
                item_id = str(item.get("Id") or "").strip()
                if not item_id or item_id in parent_seen:
                    continue
                parent_seen.add(item_id)
                parent_items.append(item)
                if len(parent_items) >= per_parent_limit:
                    break
            total = int(payload.get("TotalRecordCount") or 0)
            if cancel_cb and cancel_cb():
                break
            start_index += len(page_items)
            if len(page_items) < page_size or (total and start_index >= total):
                break
        return parent_items, parent_errors

    per_parent_limit = max(page_size, min(max_total, (max_total // max(1, len(parent_ids))) + page_size))
    if len(parent_ids) <= 1:
        parent_results = [_fetch_parent(parent_ids[0], max_total)]
    else:
        parent_results = []
        max_workers = min(6, len(parent_ids))
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            future_map = {
                executor.submit(_fetch_parent, parent_id, per_parent_limit): parent_id
                for parent_id in parent_ids
            }
            try:
                as_completed_iter = as_completed(future_map, timeout=scan_seconds + 10) if scan_seconds > 0 else as_completed(future_map)
                for future in as_completed_iter:
                    try:
                        parent_results.append(future.result())
                    except Exception as e:
                        errors.append(f"{future_map[future] or '全部库'}: {type(e).__name__}: {e}")
            except FuturesTimeoutError:
                errors.append(f"媒体库并发扫描超过 {scan_seconds} 秒，已提前返回部分结果")
                for future in future_map:
                    future.cancel()

    for parent_items, parent_errors in parent_results:
        errors.extend(parent_errors)
        for item in parent_items:
            if cancel_cb and cancel_cb():
                errors.append("用户已停止扫描")
                break
            item_id = str((item or {}).get("Id") or "").strip()
            if not item_id or item_id in seen_ids:
                continue
            seen_ids.add(item_id)
            items_out.append(item)
            if len(items_out) >= max_total:
                break
        if len(items_out) >= max_total:
            break
        if cancel_cb and cancel_cb():
            break
    if len(items_out) >= max_total:
        if configured_limit > 0:
            errors.append(f"媒体条目超过配置上限 {max_total} 个，已提前停止；如需扫全请调大 duplicate_scan_max_items")
        else:
            errors.append(f"媒体条目超过保护上限 {hard_cap_total} 个，已提前停止；建议选择具体媒体库或年份")
    return items_out, "；".join([e for e in errors if e])


def _emby_fetch_episodes_for_series_versions(
    base_url: str,
    api_key: str,
    user_id: str,
    series_id: str,
) -> Tuple[list, str]:
    uid = str(user_id or "").strip()
    sid = str(series_id or "").strip()
    if not uid or not sid:
        return [], "缺少用户 ID 或剧集 ID"
    path = f"/Shows/{quote(sid, safe='')}/Episodes"
    params = {
        "UserId": uid,
        "Fields": "Path,ProviderIds,ProductionYear,DateCreated,MediaSources,MediaStreams,Overview,SeriesName,SeriesId,ParentIndexNumber,IndexNumber",
    }
    ok, payload, err = _emby_request_json(base_url, api_key, path, params=params, timeout=40)
    if ok and isinstance(payload, dict):
        items = payload.get("Items")
        if isinstance(items, list):
            return [item for item in items if isinstance(item, dict)], ""
        return [], "剧集分集列表格式异常"
    return [], err or "剧集分集查询失败"


def _emby_fetch_item_detail_for_versions(base_url: str, api_key: str, user_id: str, item_id: str) -> Tuple[dict, str]:
    uid = str(user_id or "").strip()
    iid = str(item_id or "").strip()
    if not uid or not iid:
        return {}, "缺少用户 ID 或媒体 ID"
    path = f"/Users/{quote(uid, safe='')}/Items/{quote(iid, safe='')}"
    params = {
        "Fields": "Path,ProviderIds,ProductionYear,DateCreated,MediaSources,MediaStreams,Overview,SeriesName,SeriesId,ParentIndexNumber,IndexNumber",
    }
    ok, payload, err = _emby_request_json(base_url, api_key, path, params=params, timeout=20)
    if ok and isinstance(payload, dict):
        return payload, ""
    return {}, err or "媒体详情查询失败"


def _emby_fetch_additional_parts_for_versions(base_url: str, api_key: str, user_id: str, item_id: str) -> Tuple[list, str]:
    uid = str(user_id or "").strip()
    iid = str(item_id or "").strip()
    if not uid or not iid:
        return [], "缺少用户 ID 或媒体 ID"
    params = {
        "UserId": uid,
        "Fields": "Path,ProviderIds,ProductionYear,DateCreated,MediaSources,MediaStreams,Overview,SeriesName,SeriesId,ParentIndexNumber,IndexNumber",
    }
    candidate_paths = [
        f"/Videos/{quote(iid, safe='')}/AdditionalParts",
        f"/Users/{quote(uid, safe='')}/Items/{quote(iid, safe='')}/AdditionalParts",
    ]
    last_err = ""
    for path in candidate_paths:
        ok, payload, err = _emby_request_json(base_url, api_key, path, params=params, timeout=25)
        if not ok or not isinstance(payload, dict):
            last_err = err or "拆分版本查询失败"
            continue
        items = payload.get("Items")
        if isinstance(items, list):
            return [item for item in items if isinstance(item, dict)], ""
        return [], "拆分版本列表格式异常"
    return [], last_err


def _emby_enrich_items_with_version_details(
    base_url: str,
    api_key: str,
    user_id: str,
    items: list,
    *,
    max_enrich_items: int = 0,
    max_enrich_seconds: int = 0,
    progress_cb=None,
    cancel_cb=None,
    include_additional_parts: bool = True,
) -> Tuple[list, str]:
    source_items = [item for item in (items or []) if isinstance(item, dict) and str(item.get("Id") or "").strip()]
    if not source_items:
        return [], ""

    enriched_by_id = {}
    errors = []
    hard_cap_items = 300000
    enrich_item_limit = _emby_scan_option_int(max_enrich_items, default=0, max_value=hard_cap_items, allow_zero=True)
    enrich_seconds = _emby_scan_option_int(max_enrich_seconds, default=0, max_value=3600, allow_zero=True)
    effective_limit = enrich_item_limit if enrich_item_limit > 0 else hard_cap_items
    truncated = len(source_items) > effective_limit
    if truncated:
        source_items = source_items[:effective_limit]
    max_workers = min(8, max(1, len(source_items)))
    check_additional_parts = bool(include_additional_parts) and len(source_items) <= 300
    skipped_additional_parts = False
    deadline = (time.time() + enrich_seconds) if enrich_seconds > 0 else 0
    executor = ThreadPoolExecutor(max_workers=max_workers)
    timed_out = False
    completed_count = 0
    try:
        if cancel_cb and cancel_cb():
            return source_items, "用户已停止扫描"
        future_map = {
            executor.submit(
                _emby_fetch_item_detail_for_versions,
                base_url,
                api_key,
                user_id,
                str(item.get("Id") or "").strip(),
            ): item
            for item in source_items
        }
        as_completed_iter = as_completed(future_map, timeout=enrich_seconds + 5) if enrich_seconds > 0 else as_completed(future_map)
        for future in as_completed_iter:
            if cancel_cb and cancel_cb():
                timed_out = True
                errors.append("用户已停止扫描")
                break
            original = future_map[future]
            item_id = str(original.get("Id") or "").strip()
            completed_count += 1
            try:
                detail, err = future.result()
            except Exception as e:
                detail, err = {}, f"{type(e).__name__}: {e}"
            if detail:
                merged = dict(original)
                merged.update(detail)
                merged["__version_detail_fetched"] = True
                item_type = str(merged.get("Type") or "").strip().lower()
                source_count = len(_emby_split_media_sources(merged))
                # AdditionalParts 查询很重；全库扫描时优先返回 MediaSources 多版本结果，避免长时间卡住。
                if item_type in ("movie", "episode") and source_count <= 1 and check_additional_parts:
                    additional_parts, parts_err = _emby_fetch_additional_parts_for_versions(
                        base_url,
                        api_key,
                        user_id,
                        item_id,
                    )
                    if additional_parts:
                        merged["__additional_parts"] = additional_parts
                    if parts_err and len(errors) < 5:
                        errors.append(f"{merged.get('Name') or item_id}: {parts_err}")
                elif include_additional_parts and item_type in ("movie", "episode") and source_count <= 1:
                    skipped_additional_parts = True
                enriched_by_id[item_id] = merged
            else:
                enriched_by_id[item_id] = original
                if err and len(errors) < 5:
                    errors.append(f"{original.get('Name') or item_id}: {err}")
            if deadline and time.time() > deadline:
                timed_out = True
                break
            if cancel_cb and cancel_cb():
                timed_out = True
                errors.append("用户已停止扫描")
                break
            if progress_cb and (completed_count == 1 or completed_count % 50 == 0 or completed_count == len(source_items)):
                try:
                    progress_cb(completed_count, len(source_items))
                except Exception:
                    pass
    except FuturesTimeoutError:
        timed_out = True
    finally:
        executor.shutdown(wait=not timed_out, cancel_futures=timed_out)
    if timed_out:
        errors.append(f"详情补全超过 {enrich_seconds} 秒，已提前返回已完成的 {completed_count}/{len(source_items)} 个结果")
    if skipped_additional_parts:
        errors.append("候选媒体超过 300 个，已跳过逐条拆分版本补查；MediaSources 中的重复版本仍会正常识别。可选择具体媒体库或年份后重扫以补查拆分版本")

    enriched = []
    for item in source_items:
        item_id = str(item.get("Id") or "").strip()
        enriched.append(enriched_by_id.get(item_id) or item)
    if truncated:
        if enrich_item_limit > 0:
            errors.append(f"候选媒体过多，仅补全前 {effective_limit} 个；如需扫全请调大 duplicate_scan_max_enrich_items")
        else:
            errors.append(f"候选媒体过多，仅补全前 {hard_cap_items} 个（保护上限）；建议先按媒体库或年份缩小范围")
    if errors:
        return enriched, "部分媒体详情获取失败：" + "；".join(errors)
    return enriched, ""


def _emby_library_ids_by_type(libraries: list, selected_ids: list, wanted_types: set) -> list:
    selected = set(str(v or "").strip() for v in (selected_ids or []) if str(v or "").strip())
    result = []
    seen = set()
    wanted = set(str(v or "").strip().lower() for v in (wanted_types or set()))
    for library in (libraries or []):
        if not isinstance(library, dict):
            continue
        lid = str(library.get("id") or "").strip()
        if not lid or lid in seen:
            continue
        if selected and lid not in selected:
            continue
        ltype = str(library.get("type") or "").strip().lower()
        if ltype in wanted:
            result.append(lid)
            seen.add(lid)
    return result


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


def _build_emby_organize_groups(items: list, max_groups: int = 0) -> list:
    groups_by_key = {}

    for item in (items or []):
        if not isinstance(item, dict):
            continue
        item_id = str(item.get("Id") or "").strip()
        if not item_id:
            continue
        source_details = _emby_collapse_strm_proxy_versions(_emby_media_source_details(item))
        if not source_details:
            source_details = [{
                "id": "",
                "name": "默认版本",
                "path": _emby_media_display_path(item),
                "resolution": "",
                "video_codec": "",
                "audio_codec": "",
                "audio_channels": "",
                "container": str(item.get("Container") or "").strip(),
                "size": _format_bytes_human(item.get("Size")),
                "size_bytes": item.get("Size") or 0,
                "bitrate": _format_bitrate_human(item.get("Bitrate")),
                "flags": [],
                "is_primary": True,
                "action": "item",
                "item_id": item_id,
                "source_id": "",
            }]
        source_paths = [str(detail.get("path") or "").strip() for detail in source_details if str(detail.get("path") or "").strip()]
        title = _emby_media_version_title(item)
        year = _emby_item_display_year_text(item)
        media_type = str(item.get("Type") or "").strip()
        group_meta = _emby_episode_group_meta(item)
        if group_meta:
            group_key = group_meta["key"]
            group = groups_by_key.setdefault(group_key, {
                "key": group_key,
                "title": group_meta["title"],
                "year": year,
                "type": group_meta["type"],
                "count": 0,
                "item_count": 0,
                "items": [],
                "_sort_season": group_meta["season"],
                "_sort_series": group_meta["series_name"],
            })
            if not group.get("year") and year:
                group["year"] = year
        else:
            group_key = item_id
            group = groups_by_key.setdefault(group_key, {
                "key": item_id,
                "title": title,
                "year": year,
                "type": media_type,
                "count": 0,
                "item_count": 0,
                "items": [],
                "_sort_season": 0,
                "_sort_series": title,
            })

        group["items"].append({
            "id": item_id,
            "name": title,
            "year": year,
            "type": media_type,
            "path": source_paths[0] if source_paths else _emby_media_display_path(item),
            "paths": source_paths or _emby_media_source_paths(item),
            "sources": source_details,
            "version_count": max(1, len(source_details)),
            "date_created": str(item.get("DateCreated") or "").strip(),
            "_sort_season": _coerce_season_int(item.get("ParentIndexNumber")) or 0,
            "_sort_episode": _coerce_episode_int(item.get("IndexNumber")) or 0,
        })
        group["count"] = int(group.get("count") or 0) + max(1, len(source_details))
        group["item_count"] = int(group.get("item_count") or 0) + 1

    groups = list(groups_by_key.values())

    for group in groups:
        group["items"].sort(key=lambda row: (
            int(row.get("_sort_season") or 0),
            int(row.get("_sort_episode") or 0),
            str(row.get("name") or ""),
        ))
        for row in group["items"]:
            row.pop("_sort_season", None)
            row.pop("_sort_episode", None)

    def _sort_key(group: dict) -> tuple:
        try:
            year_num = int(str((group or {}).get("year") or "0").strip() or 0)
        except Exception:
            year_num = 0
        return (
            -year_num,
            str((group or {}).get("_sort_series") or (group or {}).get("title") or ""),
            int((group or {}).get("_sort_season") or 0),
            str((group or {}).get("title") or ""),
        )

    groups.sort(key=_sort_key)
    for group in groups:
        group.pop("_sort_season", None)
        group.pop("_sort_series", None)
    try:
        group_limit = int(max_groups or 0)
    except Exception:
        group_limit = 0
    return groups[:group_limit] if group_limit > 0 else groups


def _build_emby_low_rating_rows(items: list, max_rating: float = 6.0, include_unrated: bool = False) -> list:
    try:
        threshold = min(10.0, max(0.0, float(max_rating)))
    except Exception:
        threshold = 6.0
    rows = []
    for item in items or []:
        if not isinstance(item, dict):
            continue
        item_id = str(item.get("Id") or "").strip()
        item_type = str(item.get("Type") or "").strip()
        if not item_id or item_type not in ("Movie", "Series"):
            continue
        raw_rating = item.get("CommunityRating")
        try:
            rating = float(raw_rating) if raw_rating not in (None, "") else None
        except Exception:
            rating = None
        if rating is None:
            if not include_unrated:
                continue
        elif rating >= threshold:
            continue
        image_tags = item.get("ImageTags") if isinstance(item.get("ImageTags"), dict) else {}
        rows.append({
            "id": item_id,
            "name": str(item.get("Name") or "未命名媒体").strip(),
            "original_title": str(item.get("OriginalTitle") or "").strip(),
            "type": item_type,
            "type_label": "电影" if item_type == "Movie" else "电视剧",
            "year": _emby_item_year_text(item),
            "rating": rating,
            "critic_rating": item.get("CriticRating"),
            "path": _emby_media_display_path(item),
            "image_tag": str(image_tags.get("Primary") or "").strip(),
        })
    rows.sort(key=lambda row: (
        row.get("rating") is None,
        row.get("rating") if row.get("rating") is not None else 99,
        str(row.get("name") or ""),
    ))
    return rows


def _emby_gap_cfg_from_form(base: dict) -> dict:
    emby_gap_fill = _normalize_emby_gap_fill_config(base)
    emby_gap_fill["base_url"] = (request.form.get("drama_emby_base_url") or "").strip().rstrip("/")
    emby_gap_fill["api_key"] = (request.form.get("drama_emby_api_key") or "").strip()
    emby_gap_fill["user_id"] = (request.form.get("drama_emby_user_id") or "").strip()
    emby_gap_fill["library_ids"] = (request.form.get("drama_emby_library_ids") or "").strip()
    emby_gap_fill["duplicate_source_rules"] = _normalize_emby_duplicate_source_rules(
        request.form.get("drama_emby_duplicate_source_rules") or "",
        use_defaults=False,
    )
    emby_gap_fill["poster_path_mappings"] = _normalize_emby_poster_path_mappings(
        request.form.get("drama_emby_poster_path_mappings") or ""
    )
    for mode in ('auto', 'manual'):
        key = f'poster_{mode}_protection'
        policy = dict(emby_gap_fill.get(key) or {})
        for field in POLICY_FIELDS:
            name = f'drama_emby_{key}_{field}'
            if name in request.form:
                policy[field] = request.form[name]
        emby_gap_fill[key] = normalize_poster_policy(policy)
    emby_gap_fill["poster_scheduler_enabled"] = request.form.get("drama_emby_poster_scheduler_enabled") == "on"
    try:
        emby_gap_fill["poster_scheduler_interval_minutes"] = max(1, int(request.form.get("drama_emby_poster_scheduler_interval_minutes") or 360))
    except (TypeError, ValueError):
        emby_gap_fill["poster_scheduler_interval_minutes"] = 360
    emby_gap_fill["poster_scheduler_cron_expr"] = _normalize_cron_expr(request.form.get("drama_emby_poster_scheduler_cron_expr") or "")
    emby_gap_fill["poster_scheduler_library_ids"] = ",".join(_parse_emby_library_ids(request.form.get("drama_emby_poster_scheduler_library_ids") or ""))
    scheduler_types = request.form.getlist("drama_emby_poster_scheduler_item_type")
    allowed_scheduler_types = [value for value in scheduler_types if value in ("Movie", "Series", "Folder")]
    emby_gap_fill["poster_scheduler_item_types"] = ",".join(allowed_scheduler_types or ["Movie", "Series", "Folder"])
    try:
        emby_gap_fill["poster_scheduler_max_items"] = max(1, min(200, int(request.form.get("drama_emby_poster_scheduler_max_items") or 20)))
    except (TypeError, ValueError):
        emby_gap_fill["poster_scheduler_max_items"] = 20
    emby_gap_fill["poster_scheduler_image_mode"] = _normalize_emby_poster_image_mode(
        request.form.get("drama_emby_poster_scheduler_image_mode") or emby_gap_fill.get("poster_scheduler_image_mode") or "auto"
    )
    emby_gap_fill["poster_scheduler_replace_existing"] = request.form.get("drama_emby_poster_scheduler_replace_existing") == "on"
    emby_gap_fill["poster_scheduler_remove_dead_items"] = request.form.get("drama_emby_poster_scheduler_remove_dead_items") == "on"
    for key in ('poster_scheduler_scan_limit', 'poster_scheduler_review_hours'):
        name = 'drama_emby_' + key
        if name in request.form:
            emby_gap_fill[key] = request.form[name]
    normalized_scan = _normalize_emby_gap_fill_config(emby_gap_fill)
    for key in ('poster_scheduler_scan_limit', 'poster_scheduler_review_hours'):
        emby_gap_fill[key] = normalized_scan[key]
    for form_key, cfg_key, max_value in (
        ("drama_emby_duplicate_scan_max_items", "duplicate_scan_max_items", 300000),
        ("drama_emby_duplicate_scan_max_scan_seconds", "duplicate_scan_max_scan_seconds", 3600),
        ("drama_emby_duplicate_scan_max_enrich_items", "duplicate_scan_max_enrich_items", 300000),
        ("drama_emby_duplicate_scan_enrich_timeout_seconds", "duplicate_scan_enrich_timeout_seconds", 3600),
    ):
        try:
            raw_value = (request.form.get(form_key) or "").strip()
            value = int(raw_value) if raw_value else 0
        except Exception:
            value = 0
        emby_gap_fill[cfg_key] = max(0, min(max_value, value))
    return emby_gap_fill


def _wxpusher_cfg_from_form(base: dict) -> dict:
    wxpusher_cfg = _normalize_wxpusher_config(base)
    wxpusher_cfg["enabled"] = request.form.get("wxpusher_enabled") == "on"
    wxpusher_cfg["base_url"] = (
        request.form.get("wxpusher_base_url")
        or wxpusher_cfg.get("base_url")
        or "https://wxpusher.zjiecode.com"
    ).strip().rstrip("/")
    wxpusher_cfg["app_token"] = (request.form.get("wxpusher_app_token") or "").strip()
    wxpusher_cfg["uids"] = ",".join(_parse_csv_tokens(request.form.get("wxpusher_uids") or ""))
    wxpusher_cfg["topic_ids"] = ",".join(str(v) for v in _parse_wxpusher_topic_ids(request.form.get("wxpusher_topic_ids") or ""))
    try:
        timeout_raw = (request.form.get("wxpusher_timeout_seconds") or "").strip()
        timeout_seconds = int(timeout_raw) if timeout_raw else int(wxpusher_cfg.get("timeout_seconds", 10) or 10)
    except Exception:
        timeout_seconds = 10
    wxpusher_cfg["timeout_seconds"] = max(3, min(timeout_seconds, 60))
    return wxpusher_cfg


def _emby_library_notify_cfg_from_form(base: dict) -> dict:
    notify_cfg = _normalize_emby_library_notify_config(base)
    notify_cfg["enabled"] = request.form.get("drama_emby_library_notify_enabled") == "on"
    notify_cfg["startup_baseline_only"] = request.form.get("drama_emby_library_notify_startup_baseline_only") == "on"
    notify_cfg["include_cover"] = request.form.get("drama_emby_library_notify_include_cover") == "on"
    notify_cfg["image_base_url"] = (
        request.form.get("drama_emby_library_notify_image_base_url")
        or ""
    ).strip().rstrip("/")
    notify_cfg["library_ids"] = ",".join(_parse_emby_library_ids(request.form.get("drama_emby_library_notify_library_ids") or ""))
    selected_types = request.form.getlist("drama_emby_library_notify_item_type")
    notify_cfg["item_types"] = _normalize_emby_library_notify_config({
        "item_types": selected_types or notify_cfg.get("item_types")
    }).get("item_types", "Movie,Episode")
    notify_cfg["summary_prefix"] = (
        request.form.get("drama_emby_library_notify_summary_prefix")
        or notify_cfg.get("summary_prefix")
        or "Emby 新入库"
    ).strip()
    try:
        interval_raw = (request.form.get("drama_emby_library_notify_interval_seconds") or "").strip()
        interval_seconds = int(interval_raw) if interval_raw else int(notify_cfg.get("interval_seconds", 60) or 60)
    except Exception:
        interval_seconds = 60
    notify_cfg["interval_seconds"] = max(15, min(interval_seconds, 3600))
    try:
        limit_raw = (request.form.get("drama_emby_library_notify_recent_limit") or "").strip()
        recent_limit = int(limit_raw) if limit_raw else int(notify_cfg.get("recent_limit", 50) or 50)
    except Exception:
        recent_limit = 50
    notify_cfg["recent_limit"] = max(5, min(recent_limit, 200))
    try:
        group_delay_raw = (request.form.get("drama_emby_library_notify_episode_group_delay_seconds") or "").strip()
        group_delay = int(group_delay_raw) if group_delay_raw else int(notify_cfg.get("episode_group_delay_seconds", 300) or 0)
    except Exception:
        group_delay = 300
    notify_cfg["episode_group_delay_seconds"] = max(0, min(group_delay, 3600))
    return notify_cfg


def _danmu_auto_download_cfg_from_form(base: dict, legacy_gap_cfg: Optional[dict] = None) -> dict:
    danmu_cfg = _normalize_danmu_auto_download_config(base, legacy_gap_cfg)
    danmu_cfg["danmu_api_enabled"] = request.form.get("drama_danmu_api_enabled") == "on"
    danmu_cfg["danmu_api_base_url"] = _sanitize_danmu_api_base_url(
        request.form.get("drama_danmu_api_base_url") or ""
    )
    danmu_cfg["danmu_api_key"] = (request.form.get("drama_danmu_api_key") or "").strip()
    danmu_cfg["danmu_webhook_api_key"] = (request.form.get("drama_danmu_webhook_api_key") or "").strip()
    danmu_cfg["danmu_trigger_detail_events"] = ",".join(_parse_csv_tokens(request.form.get("drama_danmu_trigger_detail_events") or ""))
    danmu_cfg["danmu_trigger_play_events"] = ",".join(_parse_csv_tokens(request.form.get("drama_danmu_trigger_play_events") or ""))
    danmu_cfg["danmu_trigger_progress_events"] = ",".join(_parse_csv_tokens(request.form.get("drama_danmu_trigger_progress_events") or ""))
    tv_scope_raw = (request.form.get("drama_danmu_tv_download_scope") or "all_seasons").strip().lower()
    if tv_scope_raw not in ("all_seasons", "current_season", "single_episode"):
        tv_scope_raw = "all_seasons"
    danmu_cfg["danmu_tv_download_scope"] = tv_scope_raw
    danmu_cfg["danmu_next_episode_enabled"] = request.form.get("drama_danmu_next_episode_enabled") == "on"
    danmu_cfg["danmu_excluded_library_ids"] = ",".join(
        _parse_emby_library_ids(request.form.getlist("drama_danmu_excluded_library_id"))
    )
    try:
        timeout_raw = (request.form.get("drama_danmu_api_timeout_seconds") or "").strip()
        timeout_seconds = int(timeout_raw) if timeout_raw else int(danmu_cfg.get("danmu_api_timeout_seconds", 20) or 20)
    except Exception:
        timeout_seconds = 20
    danmu_cfg["danmu_api_timeout_seconds"] = max(3, min(timeout_seconds, 120))
    try:
        cooldown_raw = (request.form.get("drama_danmu_webhook_cooldown_minutes") or "").strip()
        cooldown_minutes = int(cooldown_raw) if cooldown_raw else int(danmu_cfg.get("danmu_webhook_cooldown_minutes", 360) or 360)
    except Exception:
        cooldown_minutes = 360
    danmu_cfg["danmu_webhook_cooldown_minutes"] = max(0, min(cooldown_minutes, 30 * 24 * 60))
    try:
        progress_raw = (request.form.get("drama_danmu_next_episode_progress_percent") or "").strip()
        progress_percent = int(progress_raw) if progress_raw else int(danmu_cfg.get("danmu_next_episode_progress_percent", 85) or 85)
    except Exception:
        progress_percent = 85
    danmu_cfg["danmu_next_episode_progress_percent"] = max(1, min(progress_percent, 99))
    return danmu_cfg


def _emby_subtitle_check_cfg_from_form(base: dict) -> dict:
    subtitle_cfg = _normalize_emby_subtitle_check_config(base)
    subtitle_cfg["enabled"] = request.form.get("drama_emby_subtitle_enabled") == "on"
    subtitle_cfg["auto_download"] = request.form.get("drama_emby_subtitle_auto_download") == "on"
    subtitle_cfg["prefer_perfect_match"] = request.form.get("drama_emby_subtitle_prefer_perfect_match") == "on"
    subtitle_cfg["library_ids"] = ",".join(_parse_emby_library_ids(request.form.getlist("drama_emby_subtitle_library_id")))
    subtitle_cfg["search_languages"] = ",".join(_parse_csv_tokens(request.form.get("drama_emby_subtitle_search_languages") or ""))
    if not subtitle_cfg["search_languages"]:
        subtitle_cfg["search_languages"] = "chi,zho,zh-CN,zh-TW,zh"
    try:
        max_series_raw = (request.form.get("drama_emby_subtitle_max_series") or "").strip()
        max_series = int(max_series_raw) if max_series_raw else int(subtitle_cfg.get("max_series", 0) or 0)
    except Exception:
        max_series = 0
    subtitle_cfg["max_series"] = 0 if max_series <= 0 else max(1, min(max_series, 5000))
    try:
        max_eps_series_raw = (request.form.get("drama_emby_subtitle_max_episodes_per_series") or "").strip()
        max_eps_series = int(max_eps_series_raw) if max_eps_series_raw else int(subtitle_cfg.get("max_episodes_per_series", 0) or 0)
    except Exception:
        max_eps_series = 0
    subtitle_cfg["max_episodes_per_series"] = 0 if max_eps_series <= 0 else max(1, min(max_eps_series, 10000))
    try:
        max_eps_total_raw = (request.form.get("drama_emby_subtitle_max_episodes_total") or "").strip()
        max_eps_total = int(max_eps_total_raw) if max_eps_total_raw else int(subtitle_cfg.get("max_episodes_total", 3000) or 3000)
    except Exception:
        max_eps_total = 3000
    subtitle_cfg["max_episodes_total"] = max(1, min(max_eps_total, 200000))
    try:
        timeout_raw = (request.form.get("drama_emby_subtitle_request_timeout_seconds") or "").strip()
        timeout_seconds = int(timeout_raw) if timeout_raw else int(subtitle_cfg.get("request_timeout_seconds", 20) or 20)
    except Exception:
        timeout_seconds = 20
    subtitle_cfg["request_timeout_seconds"] = max(5, min(timeout_seconds, 120))
    return subtitle_cfg


def _emby_gap_fill_cfg_from_form(base: dict) -> dict:
    emby_gap_fill = _normalize_emby_gap_fill_config(base)
    emby_gap_fill["enabled"] = request.form.get("drama_emby_gap_fill_enabled") == "on"
    if request.form.get("drama_emby_gap_fill_library_scope_present") == "1":
        emby_gap_fill["gap_fill_library_ids"] = ",".join(
            _parse_emby_library_ids(request.form.getlist("drama_emby_gap_fill_library_id"))
        )
    emby_gap_fill["resource_provider"] = _normalize_emby_gap_fill_config({
        "resource_provider": request.form.get("drama_emby_resource_provider") or "self_service"
    }).get("resource_provider", "self_service")
    emby_gap_fill["ignore_list"] = (request.form.get("drama_emby_ignore_list") or "").strip()
    emby_gap_fill["path_prefixes"] = (request.form.get("drama_emby_path_prefixes") or "").strip()
    emby_gap_fill["notify_user_ids"] = (request.form.get("drama_emby_notify_user_ids") or "").strip()
    emby_gap_fill["only_aired"] = request.form.get("drama_emby_only_aired") == "on"
    emby_gap_fill["strict_missing_markers_only"] = request.form.get("drama_emby_strict_missing_markers_only") == "on"
    try:
        max_series_raw = (request.form.get("drama_emby_max_series") or "").strip()
        emby_gap_fill["max_series"] = max(0, int(max_series_raw)) if max_series_raw else 0
    except Exception:
        emby_gap_fill["max_series"] = 0
    try:
        emby_gap_fill["max_missing_requests"] = max(
            1,
            min(20, int((request.form.get("drama_emby_max_missing_requests") or "3").strip() or 3)),
        )
    except Exception:
        emby_gap_fill["max_missing_requests"] = 3
    try:
        emby_gap_fill["moviepilot_max_torrent_size_gb"] = max(
            1,
            min(1000, int((request.form.get("drama_emby_moviepilot_max_torrent_size_gb") or "50").strip() or 50)),
        )
    except Exception:
        emby_gap_fill["moviepilot_max_torrent_size_gb"] = 50
    emby_gap_fill["moviepilot_downloader"] = (request.form.get("drama_emby_moviepilot_downloader") or "").strip()
    emby_gap_fill["moviepilot_save_path"] = (request.form.get("drama_emby_moviepilot_save_path") or "").strip()
    try:
        emby_gap_fill["moviepilot_min_seeders"] = max(
            0,
            min(100000, int((request.form.get("drama_emby_moviepilot_min_seeders") or "0").strip() or 0)),
        )
    except Exception:
        emby_gap_fill["moviepilot_min_seeders"] = 0
    emby_gap_fill["moviepilot_prefer_keywords"] = (request.form.get("drama_emby_moviepilot_prefer_keywords") or "").strip()
    try:
        emby_gap_fill["moviepilot_min_speed_kbps"] = max(
            0,
            min(1024 * 1024, int((request.form.get("drama_emby_moviepilot_min_speed_kbps") or "0").strip() or 0)),
        )
    except Exception:
        emby_gap_fill["moviepilot_min_speed_kbps"] = 0
    try:
        emby_gap_fill["moviepilot_stall_grace_minutes"] = max(
            1,
            min(24 * 60, int((request.form.get("drama_emby_moviepilot_stall_grace_minutes") or "30").strip() or 30)),
        )
    except Exception:
        emby_gap_fill["moviepilot_stall_grace_minutes"] = 30
    try:
        emby_gap_fill["moviepilot_max_swaps"] = max(
            0,
            min(10, int((request.form.get("drama_emby_moviepilot_max_swaps") or "2").strip() or 0)),
        )
    except Exception:
        emby_gap_fill["moviepilot_max_swaps"] = 2
    try:
        emby_gap_fill["request_cooldown_hours"] = max(
            0,
            min(24 * 30, int((request.form.get("drama_emby_request_cooldown_hours") or "24").strip() or 24)),
        )
    except Exception:
        emby_gap_fill["request_cooldown_hours"] = 24
    try:
        emby_gap_fill["series_workers"] = max(
            1,
            min(12, int((request.form.get("drama_emby_series_workers") or "6").strip() or 6)),
        )
    except Exception:
        emby_gap_fill["series_workers"] = 6
    try:
        emby_gap_fill["auto_sync_interval_minutes"] = max(
            1,
            min(24 * 60, int((request.form.get("drama_emby_auto_sync_interval_minutes") or "360").strip() or 360)),
        )
    except Exception:
        emby_gap_fill["auto_sync_interval_minutes"] = 360
    emby_cron_expr = (request.form.get("drama_emby_auto_sync_cron_expr") or "").strip()
    if emby_cron_expr and not _cron_expr_valid(emby_cron_expr):
        flash("Emby 补缺 Cron 表达式无效，已自动改为按分钟间隔执行。", "warning")
        emby_cron_expr = ""
    emby_gap_fill["auto_sync_cron_expr"] = emby_cron_expr
    return emby_gap_fill


def _emby_role_localization_cfg_from_form(base: dict, legacy_gap_cfg: Optional[dict] = None) -> dict:
    role_cfg = _normalize_emby_role_localization_config(base, legacy_gap_cfg)
    try:
        raw_value = (request.form.get("drama_emby_role_localization_max_items") or "").strip()
        max_items = int(raw_value) if raw_value else 0
    except Exception:
        max_items = 0
    role_cfg["max_items"] = 0 if max_items <= 0 else max(1, min(max_items, 10000))
    try:
        delay_raw = (request.form.get("drama_emby_role_item_delay_ms") or "").strip()
        item_delay_ms = int(delay_raw) if delay_raw else int(role_cfg.get("item_delay_ms", 200) or 200)
    except Exception:
        item_delay_ms = 200
    role_cfg["item_delay_ms"] = max(0, min(item_delay_ms, 3000))
    role_cfg["ai_base_url"] = (request.form.get("drama_emby_role_ai_base_url") or "").strip().rstrip("/")
    role_cfg["ai_api_key"] = (request.form.get("drama_emby_role_ai_api_key") or "").strip()
    role_cfg["ai_model"] = (request.form.get("drama_emby_role_ai_model") or "gpt-4o-mini").strip() or "gpt-4o-mini"
    try:
        timeout_raw = (request.form.get("drama_emby_role_ai_timeout_seconds") or "").strip()
        ai_timeout_seconds = int(timeout_raw) if timeout_raw else int(role_cfg.get("ai_timeout_seconds", 30) or 30)
    except Exception:
        ai_timeout_seconds = 30
    role_cfg["ai_timeout_seconds"] = max(5, min(ai_timeout_seconds, 180))
    try:
        retry_raw = (request.form.get("drama_emby_role_ai_retry_times") or "").strip()
        ai_retry_times = int(retry_raw) if retry_raw else int(role_cfg.get("ai_retry_times", 3) or 3)
    except Exception:
        ai_retry_times = 3
    role_cfg["ai_retry_times"] = max(0, min(ai_retry_times, 8))
    role_cfg["ai_skip_tls_verify"] = request.form.get("drama_emby_role_ai_skip_tls_verify") == "on"
    # 角色中文化自动任务固定按增量执行，手动任务模式由运行表单单次选择。
    role_cfg["mode"] = "incremental"
    english_role_strategy = (request.form.get("drama_emby_role_english_strategy") or "keep").strip().lower()
    role_cfg["english_role_strategy"] = (
        english_role_strategy if english_role_strategy in ("keep", "ai_transliterate") else "keep"
    )
    role_prefix_mode = (request.form.get("drama_emby_role_prefix_mode") or "with_prefix").strip().lower()
    role_cfg["role_prefix_mode"] = role_prefix_mode if role_prefix_mode in ("with_prefix", "none") else "with_prefix"
    role_cfg["auto_enabled"] = request.form.get("drama_emby_role_auto_enabled") == "on"
    try:
        auto_interval = int((request.form.get("drama_emby_role_auto_interval_minutes") or "5").strip() or 5)
    except Exception:
        auto_interval = 5
    role_cfg["auto_interval_minutes"] = max(1, min(auto_interval, 24 * 60))
    try:
        auto_recent_limit = int((request.form.get("drama_emby_role_auto_recent_limit") or "30").strip() or 30)
    except Exception:
        auto_recent_limit = 30
    role_cfg["auto_recent_limit"] = max(5, min(auto_recent_limit, 200))
    role_cfg["auto_excluded_library_ids"] = ",".join(
        _parse_emby_library_ids(request.form.getlist("drama_emby_role_auto_excluded_library_id"))
    )
    return role_cfg


def _form_has_emby_role_localization_settings(form) -> bool:
    setting_names = {
        "drama_emby_role_localization_max_items",
        "drama_emby_role_item_delay_ms",
        "drama_emby_role_ai_base_url",
        "drama_emby_role_ai_api_key",
        "drama_emby_role_ai_model",
        "drama_emby_role_ai_timeout_seconds",
        "drama_emby_role_ai_retry_times",
        "drama_emby_role_ai_skip_tls_verify",
        "drama_emby_role_english_strategy",
        "drama_emby_role_prefix_mode",
        "drama_emby_role_auto_enabled",
        "drama_emby_role_auto_interval_minutes",
        "drama_emby_role_auto_recent_limit",
        "drama_emby_role_auto_excluded_library_id",
    }
    return any(name in form for name in setting_names)


def _emby_role_localization_cfg_from_payload(base: dict, payload: Optional[dict], legacy_gap_cfg: Optional[dict] = None) -> dict:
    role_cfg = _normalize_emby_role_localization_config(base, legacy_gap_cfg)
    data = payload if isinstance(payload, dict) else {}
    if "ai_base_url" in data:
        role_cfg["ai_base_url"] = str(data.get("ai_base_url") or "").strip().rstrip("/")
    if "ai_api_key" in data:
        role_cfg["ai_api_key"] = str(data.get("ai_api_key") or "").strip()
    if "ai_model" in data:
        role_cfg["ai_model"] = str(data.get("ai_model") or "gpt-4o-mini").strip() or "gpt-4o-mini"
    if "ai_timeout_seconds" in data:
        try:
            role_cfg["ai_timeout_seconds"] = max(5, min(int(data.get("ai_timeout_seconds") or 30), 180))
        except Exception:
            role_cfg["ai_timeout_seconds"] = 30
    if "ai_retry_times" in data:
        try:
            role_cfg["ai_retry_times"] = max(0, min(int(data.get("ai_retry_times") or 0), 8))
        except Exception:
            role_cfg["ai_retry_times"] = 3
    if "ai_skip_tls_verify" in data:
        raw_skip = data.get("ai_skip_tls_verify")
        if isinstance(raw_skip, str):
            role_cfg["ai_skip_tls_verify"] = raw_skip.strip().lower() in ("1", "true", "yes", "on")
        else:
            role_cfg["ai_skip_tls_verify"] = bool(raw_skip)
    if "english_role_strategy" in data:
        english_role_strategy = str(data.get("english_role_strategy") or "keep").strip().lower()
        role_cfg["english_role_strategy"] = (
            english_role_strategy if english_role_strategy in ("keep", "ai_transliterate") else "keep"
        )
    return role_cfg


def _format_emby_ticks(value) -> str:
    try:
        seconds = int(float(value or 0) / 10_000_000)
    except Exception:
        seconds = 0
    if seconds <= 0:
        return ""
    hours, rem = divmod(seconds, 3600)
    minutes, secs = divmod(rem, 60)
    if hours:
        return f"{hours}:{minutes:02d}:{secs:02d}"
    return f"{minutes}:{secs:02d}"


def _build_emby_playback_stats(sessions_payload) -> dict:
    sessions = sessions_payload if isinstance(sessions_payload, list) else []
    rows = []
    active_count = 0
    paused_count = 0
    transcoding_count = 0
    users = set()
    devices = set()

    for session in sessions:
        if not isinstance(session, dict):
            continue
        item = session.get("NowPlayingItem")
        if not isinstance(item, dict):
            continue
        play_state = session.get("PlayState") if isinstance(session.get("PlayState"), dict) else {}
        transcoding_info = session.get("TranscodingInfo") if isinstance(session.get("TranscodingInfo"), dict) else {}
        user_name = str(session.get("UserName") or "").strip() or "-"
        device_name = str(session.get("DeviceName") or "").strip()
        client = str(session.get("Client") or "").strip()
        device_label = " / ".join([part for part in (client, device_name) if part]) or "-"
        is_paused = bool(play_state.get("IsPaused"))
        is_transcoding = bool(transcoding_info)
        runtime_ticks = item.get("RunTimeTicks") or 0
        position_ticks = play_state.get("PositionTicks") or 0
        try:
            progress = int(round((float(position_ticks or 0) / float(runtime_ticks or 1)) * 100))
        except Exception:
            progress = 0
        progress = max(0, min(100, progress))
        active_count += 1
        if is_paused:
            paused_count += 1
        if is_transcoding:
            transcoding_count += 1
        users.add(user_name)
        devices.add(device_label)
        media_type = str(item.get("Type") or "").strip()
        series_name = str(item.get("SeriesName") or "").strip()
        name = str(item.get("Name") or "").strip() or "-"
        if series_name and media_type.lower() == "episode":
            title = f"{series_name} · {name}"
        else:
            title = name
        rows.append({
            "user": user_name,
            "device": device_label,
            "title": title,
            "type": media_type or "-",
            "year": str(item.get("ProductionYear") or "").strip(),
            "status": "暂停" if is_paused else "播放中",
            "method": str(transcoding_info.get("PlayMethod") or ("转码" if is_transcoding else "直放")).strip(),
            "video": str(transcoding_info.get("VideoCodec") or "").strip(),
            "audio": str(transcoding_info.get("AudioCodec") or "").strip(),
            "bitrate": _format_bitrate_human(transcoding_info.get("Bitrate")),
            "position": _format_emby_ticks(position_ticks),
            "runtime": _format_emby_ticks(runtime_ticks),
            "progress": progress,
            "last_activity": str(session.get("LastActivityDate") or "").strip(),
        })

    rows.sort(key=lambda row: (row.get("user") or "", row.get("title") or ""))
    return {
        "sessions": rows,
        "active_count": active_count,
        "paused_count": paused_count,
        "playing_count": max(0, active_count - paused_count),
        "transcoding_count": transcoding_count,
        "user_count": len([u for u in users if u and u != "-"]),
        "device_count": len([d for d in devices if d and d != "-"]),
    }


def _as_int(value) -> int:
    try:
        return int(float(value or 0))
    except Exception:
        return 0


def _as_float(value) -> float:
    try:
        return float(value or 0)
    except Exception:
        return 0.0


def _emby_reporting_row_value(row: dict, *keys, default=0):
    if not isinstance(row, dict):
        return default
    lowered = {str(k).lower(): v for k, v in row.items()}
    for key in keys:
        if key in row:
            return row.get(key)
        value = lowered.get(str(key).lower())
        if value is not None:
            return value
    return default


def _emby_reporting_usage_series(payload, days: int, *, value_divisor: float = 1.0) -> list:
    today = datetime.datetime.now().date()
    start = today - datetime.timedelta(days=max(1, int(days or 30)) - 1)
    totals = {}
    for idx in range(max(1, int(days or 30))):
        current = start + datetime.timedelta(days=idx)
        totals[current.isoformat()] = 0.0
    if isinstance(payload, list):
        for row in payload:
            if not isinstance(row, dict):
                continue
            if str(row.get("user_name") or "").strip().lower() == "labels_user":
                continue
            usage = row.get("user_usage")
            if not isinstance(usage, dict):
                continue
            for date_key, raw_value in usage.items():
                date_text = str(date_key or "")[:10]
                if date_text in totals:
                    totals[date_text] += _as_float(raw_value) / max(1.0, float(value_divisor or 1.0))
    return [{"date": date_key, "value": value} for date_key, value in totals.items()]


def _emby_reporting_prepare_trend(count_payload, time_payload, days: int) -> list:
    count_rows = _emby_reporting_usage_series(count_payload, days)
    time_rows = _emby_reporting_usage_series(time_payload, days, value_divisor=3600.0)
    count_by_date = {row["date"]: row["value"] for row in count_rows}
    time_by_date = {row["date"]: row["value"] for row in time_rows}
    dates = sorted(set(count_by_date) | set(time_by_date))
    max_count = max([count_by_date.get(date_key, 0) for date_key in dates] or [1])
    max_time = max([time_by_date.get(date_key, 0) for date_key in dates] or [1])
    max_count = max(max_count, 1)
    max_time = max(max_time, 1)
    total = max(len(dates) - 1, 1)
    trend = []
    for idx, date_key in enumerate(dates):
        count_value = count_by_date.get(date_key, 0)
        time_value = time_by_date.get(date_key, 0)
        trend.append({
            "date": date_key,
            "label": date_key[5:],
            "count": int(round(count_value)),
            "time_hours": round(time_value, 1),
            "count_height": max(2, round((count_value / max_count) * 100, 2)) if count_value else 0,
            "time_x": round((idx / total) * 100, 2),
            "time_y": round(96 - ((time_value / max_time) * 88), 2),
        })
    return trend


def _emby_reporting_top_rows(payload, *, label_keys=("label", "name"), limit: int = 10, kind: str = "") -> list:
    rows = []
    if isinstance(payload, list):
        for row in payload:
            if not isinstance(row, dict):
                continue
            label = ""
            for key in label_keys:
                label = str(_emby_reporting_row_value(row, key, default="") or "").strip()
                if label:
                    break
            if not label:
                label = "unknown"
            count = _as_int(_emby_reporting_row_value(row, "count", "play_count", "PlayCount", default=0))
            seconds = _as_float(_emby_reporting_row_value(row, "time", "total_duarion", "total_duration", "Seconds", default=0))
            item_id = str(_emby_reporting_row_value(row, "item_id", "ItemId", "id", "Id", default="") or "").strip()
            image_tag = str(_emby_reporting_row_value(row, "image_tag", "ImageTag", "PrimaryImageTag", default="") or "").strip()
            year = str(_emby_reporting_row_value(row, "year", "ProductionYear", default="") or "").strip()
            rows.append({
                "label": label,
                "count": count,
                "time_hours": round(seconds / 3600.0, 1),
                "kind": kind,
                "item_id": item_id,
                "image_tag": image_tag,
                "year": year,
            })
    rows.sort(key=lambda item: (item.get("time_hours") or 0, item.get("count") or 0), reverse=True)
    rows = rows[:max(1, int(limit or 10))]
    max_value = max([row.get("time_hours") or row.get("count") or 0 for row in rows] or [1])
    max_value = max(max_value, 1)
    for row in rows:
        value = row.get("time_hours") or row.get("count") or 0
        row["width"] = max(2, round((value / max_value) * 100, 2)) if value else 0
    return rows


def _emby_reporting_enrich_media_rows(
    base_url: str,
    api_key: str,
    user_id: str,
    rows: list,
) -> None:
    uid = str(user_id or "").strip()
    if not base_url or not api_key or not uid or not isinstance(rows, list):
        return

    unresolved = [row for row in rows if isinstance(row, dict) and not str(row.get("item_id") or "").strip()]
    if not unresolved:
        return

    path = f"/Users/{quote(uid, safe='')}/Items"

    def resolve_row(row: dict) -> tuple:
        title = str(row.get("label") or "").strip()
        title_key = _normalize_title_for_match(title)
        if not title or not title_key:
            return row, None
        include_type = "Movie" if str(row.get("kind") or "").strip() == "电影" else "Series"
        params = {
            "SearchTerm": title,
            "Recursive": "true",
            "Limit": "20",
            "IncludeItemTypes": include_type,
            "Fields": "OriginalTitle,ProductionYear,ImageTags",
            "EnableImages": "true",
            "ImageTypeLimit": "1",
        }
        ok, payload, _ = _emby_request_json_cached(
            base_url,
            api_key,
            path,
            params=params,
            timeout=12,
            ttl_seconds=300,
        )
        if not ok or not isinstance(payload, dict):
            return row, None
        exact = []
        for item in payload.get("Items") or []:
            if not isinstance(item, dict) or str(item.get("Type") or "").strip() != include_type:
                continue
            candidate_keys = {
                _normalize_title_for_match(item.get("Name") or ""),
                _normalize_title_for_match(item.get("OriginalTitle") or ""),
            }
            if title_key not in candidate_keys:
                continue
            exact.append(item)
        if not exact:
            return row, None
        exact.sort(
            key=lambda item: bool(str(((item.get("ImageTags") or {}).get("Primary")) or "").strip()),
            reverse=True,
        )
        return row, exact[0]

    with ThreadPoolExecutor(max_workers=min(6, len(unresolved))) as executor:
        future_map = [executor.submit(resolve_row, row) for row in unresolved]
        for future in as_completed(future_map):
            try:
                row, item = future.result()
            except Exception:
                continue
            if not isinstance(item, dict):
                continue
            item_id = str(item.get("Id") or "").strip()
            if not item_id:
                continue
            image_tags = item.get("ImageTags") if isinstance(item.get("ImageTags"), dict) else {}
            row["item_id"] = item_id
            row["image_tag"] = str(image_tags.get("Primary") or "").strip()
            row["year"] = str(item.get("ProductionYear") or row.get("year") or "").strip()


def _build_emby_reporting_stats(base_url: str, api_key: str, *, days: int = 30, user_id: str = "") -> dict:
    cache_key = None
    stats = {
        "available": False,
        "error": "",
        "days": max(1, int(days or 30)),
        "summary": {
            "play_count": 0,
            "total_hours": 0.0,
            "active_users": 0,
            "content_count": 0,
        },
        "trend": [],
        "user_top": [],
        "media_top": [],
    }
    if not base_url or not api_key:
        return stats
    cache_key = (
        "emby-reporting-stats",
        str(base_url or "").strip().rstrip("/"),
        _emby_cache_token_sig(api_key),
        str(user_id or "").strip(),
        stats["days"],
    )
    cached_stats = _emby_ttl_cache_get(cache_key, 90)
    if isinstance(cached_stats, dict):
        _emby_reporting_enrich_media_rows(
            base_url,
            api_key,
            user_id,
            cached_stats.get("media_top") or [],
        )
        return cached_stats

    params = {"days": stats["days"], "filter": "Movie,Episode"}
    report_requests = {
        "count": ("/user_usage_stats/PlayActivity", {**params, "data_type": "count"}),
        "time": ("/user_usage_stats/PlayActivity", {**params, "data_type": "time"}),
        "users": ("/user_usage_stats/UserId/BreakdownReport", {"days": stats["days"]}),
        "movies": ("/user_usage_stats/MoviesReport", {"days": stats["days"]}),
        "tv": ("/user_usage_stats/TvShowsReport", {"days": stats["days"]}),
    }
    report_results = {}
    with ThreadPoolExecutor(max_workers=min(5, len(report_requests))) as executor:
        future_map = {
            executor.submit(
                _emby_request_json_cached,
                base_url,
                api_key,
                path,
                params=request_params,
                timeout=20,
                ttl_seconds=90,
            ): name
            for name, (path, request_params) in report_requests.items()
        }
        for future in as_completed(future_map):
            name = future_map[future]
            try:
                report_results[name] = future.result()
            except Exception as e:
                report_results[name] = (False, None, f"{type(e).__name__}: {e}")

    ok_count, count_payload, count_err = report_results.get("count", (False, None, "Playback Reporting 插件不可用"))
    if not ok_count:
        stats["error"] = count_err or "Playback Reporting 插件不可用"
        _emby_ttl_cache_set(cache_key, stats)
        return stats
    ok_time, time_payload, _ = report_results.get("time", (False, [], ""))
    ok_users, users_payload, _ = report_results.get("users", (False, [], ""))
    ok_movies, movies_payload, _ = report_results.get("movies", (False, [], ""))
    ok_tv, tv_payload, _ = report_results.get("tv", (False, [], ""))

    count_series = _emby_reporting_usage_series(count_payload, stats["days"])
    time_series = _emby_reporting_usage_series(time_payload if ok_time else [], stats["days"], value_divisor=3600.0)
    play_count = sum(int(round(row.get("value") or 0)) for row in count_series)
    total_hours = sum(_as_float(row.get("value")) for row in time_series)
    user_top = _emby_reporting_top_rows(users_payload if ok_users else [], limit=10)
    movie_top = _emby_reporting_top_rows(movies_payload if ok_movies else [], label_keys=("name", "label"), limit=20, kind="电影")
    tv_top = _emby_reporting_top_rows(tv_payload if ok_tv else [], label_keys=("name", "label"), limit=20, kind="剧集")
    media_top = sorted(movie_top + tv_top, key=lambda item: (item.get("count") or 0, item.get("time_hours") or 0), reverse=True)[:20]
    _emby_reporting_enrich_media_rows(base_url, api_key, user_id, media_top)
    max_media = max([row.get("count") or 0 for row in media_top] or [1])
    for row in media_top:
        row["width"] = max(2, round(((row.get("count") or 0) / max(1, max_media)) * 100, 2)) if row.get("count") else 0

    stats.update({
        "available": True,
        "trend": _emby_reporting_prepare_trend(count_payload, time_payload if ok_time else [], stats["days"]),
        "user_top": user_top,
        "media_top": media_top,
        "summary": {
            "play_count": play_count,
            "total_hours": round(total_hours, 1),
            "active_users": len(user_top),
            "content_count": len(media_top),
        },
    })
    _emby_ttl_cache_set(cache_key, stats)
    return stats


def _emby_reporting_days_from_request() -> int:
    raw = str(request.args.get("days") or "30").strip().lower()
    if raw in ("year", "365", "all", "全年"):
        return 365
    try:
        days = int(raw)
    except Exception:
        days = 30
    if days not in (7, 30, 90, 365):
        days = 30
    return days


def _build_emby_manage_context(config: dict, *, scan_duplicates: bool = False, active_tab: str = "dashboard") -> dict:
    drama_cfg = config.get("drama_calendar") or {}
    emby_cfg = _normalize_emby_gap_fill_config(drama_cfg.get("emby_gap_fill"))
    danmu_cfg = _normalize_danmu_auto_download_config(
        drama_cfg.get("danmu_auto_download"),
        drama_cfg.get("emby_gap_fill"),
    )
    role_localization_cfg = _normalize_emby_role_localization_config(
        drama_cfg.get("emby_role_localization"),
        drama_cfg.get("emby_gap_fill"),
    )
    library_notify_cfg = _normalize_emby_library_notify_config(
        drama_cfg.get("emby_library_notify"),
    )
    wxpusher_cfg = _normalize_wxpusher_config(config.get("wxpusher"))
    base_url = str(emby_cfg.get("base_url") or "").strip().rstrip("/")
    api_key = str(emby_cfg.get("api_key") or "").strip()
    library_ids = _parse_emby_library_ids(emby_cfg.get("library_ids"))
    selected_duplicate_library_ids = _parse_emby_library_ids(request.args.getlist("library_id"))
    duplicate_year_filter = _emby_duplicate_year_filter_from_request_args()
    organize_filter = _emby_organize_filter_from_request_args()
    active_tab = active_tab if active_tab in ("dashboard", "playback", "duplicates", "organize", "low_rating", "poster", "settings", "gap_fill", "role_localization", "danmu") else "dashboard"
    if (not scan_duplicates) and active_tab in ("duplicates", "organize", "low_rating"):
        with _EMBY_DUPLICATE_SCAN_LOCK:
            latest_duplicate_scan_state = _load_emby_duplicate_scan_state()
        latest_status = str(latest_duplicate_scan_state.get("status") or "")
        try:
            latest_updated_at = float(latest_duplicate_scan_state.get("updated_at") or latest_duplicate_scan_state.get("started_at") or 0)
        except Exception:
            latest_updated_at = 0
        if (
            latest_status == "running"
            and str(latest_duplicate_scan_state.get("active_tab") or "") == active_tab
            and (time.time() - latest_updated_at) < 15 * 60
            and _emby_duplicate_scan_thread_alive_for_state(latest_duplicate_scan_state)
        ):
            scan_duplicates = True
            selected_duplicate_library_ids = _parse_emby_library_ids(latest_duplicate_scan_state.get("selected_library_ids") or [])
            latest_year_filter = latest_duplicate_scan_state.get("year_filter")
            if isinstance(latest_year_filter, dict):
                duplicate_year_filter = latest_year_filter
            latest_organize_filter = latest_duplicate_scan_state.get("organize_filter")
            if isinstance(latest_organize_filter, dict):
                organize_filter = _normalize_emby_organize_filter(latest_organize_filter)
    role_tab_fast_mode = active_tab == "role_localization" and not bool(scan_duplicates)
    needs_user = active_tab in ("dashboard", "playback", "duplicates", "organize", "low_rating", "poster", "settings", "gap_fill", "role_localization", "danmu") or bool(scan_duplicates)
    needs_libraries = active_tab in ("dashboard", "duplicates", "organize", "low_rating", "poster", "settings", "gap_fill", "role_localization", "danmu") or bool(scan_duplicates)
    needs_dashboard = active_tab == "dashboard"
    needs_playback = active_tab in ("dashboard", "playback")
    needs_reporting = active_tab == "playback"
    user_id = ""
    user_err = ""
    if needs_user:
        user_id, user_err = _emby_resolve_user_id(base_url, api_key, emby_cfg.get("user_id") or "", timeout=8)
    connection_error = user_err if (base_url and api_key and needs_user and not user_id) else ""

    system_info = {}
    users = []
    emby_libraries = []
    library_error = ""
    item_counts = {}
    duplicate_groups = []
    duplicate_scan_error = ""
    duplicate_scan_state = {"status": "idle", "matches": False}
    scanned_count = 0
    playback_stats = _build_emby_playback_stats([])
    playback_error = ""
    reporting_days = _emby_reporting_days_from_request()
    reporting_stats = _build_emby_reporting_stats("", "", days=reporting_days)

    if base_url and api_key:
        if needs_dashboard:
            ok, payload, err = _emby_request_json_cached(base_url, api_key, "/System/Info", timeout=15, ttl_seconds=60)
            if ok and isinstance(payload, dict):
                system_info = payload
            elif not connection_error:
                connection_error = err

            ok, payload, err = _emby_request_json_cached(
                base_url,
                api_key,
                "/Users/Query",
                params={"Limit": "100"},
                timeout=8,
                ttl_seconds=60,
            )
            if ok and isinstance(payload, dict) and isinstance(payload.get("Items"), list):
                users = payload.get("Items") or []

        if needs_playback:
            ok, payload, err = _emby_request_json_cached(base_url, api_key, "/Sessions", timeout=8, ttl_seconds=5)
            if ok and isinstance(payload, list):
                playback_stats = _build_emby_playback_stats(payload)
            elif err:
                playback_error = err

        if needs_reporting:
            reporting_stats = _build_emby_reporting_stats(base_url, api_key, days=reporting_days, user_id=user_id)

        if role_tab_fast_mode:
            # Keep role-localization tab responsive even when Emby is slow/busy.
            user_err = ""
            connection_error = ""

        if user_id and needs_libraries:
            emby_libraries, library_error = _emby_fetch_library_items(base_url, api_key, user_id, timeout=8)
            if needs_dashboard:
                ok, payload, _ = _emby_request_json_cached(
                    base_url,
                    api_key,
                    "/Items/Counts",
                    params={"UserId": user_id},
                    timeout=8,
                    ttl_seconds=60,
                )
                if ok and isinstance(payload, dict):
                    item_counts = payload

            if scan_duplicates:
                duplicate_scan_state = _get_matching_emby_duplicate_scan_state(
                    active_tab,
                    selected_duplicate_library_ids,
                    duplicate_year_filter,
                    organize_filter,
                )
                if duplicate_scan_state.get("status") == "success":
                    duplicate_groups = duplicate_scan_state.get("groups") if isinstance(duplicate_scan_state.get("groups"), list) else []
                    scanned_count = int(duplicate_scan_state.get("scanned_count") or 0)
                    duplicate_scan_error = str(duplicate_scan_state.get("error") or "")
                elif duplicate_scan_state.get("status") == "error":
                    duplicate_scan_error = str(duplicate_scan_state.get("error") or duplicate_scan_state.get("message") or "扫描失败")
                elif duplicate_scan_state.get("status") == "running":
                    duplicate_scan_error = ""
        if active_tab == "role_localization" and not emby_libraries and library_ids:
            # Fallback: keep library selector usable even when Emby is slow/unreachable.
            emby_libraries = [
                {"id": lid, "name": f"库 {lid}", "type": ""}
                for lid in library_ids
                if str(lid or "").strip()
            ]

    gap_fill_libraries = list(emby_libraries)

    scheduler_state = get_emby_gap_fill_scheduler_state()
    role_localization_state = get_emby_role_localization_state()
    role_localization_auto_state = get_emby_role_localization_auto_state()
    library_notify_state = get_emby_library_notify_scheduler_state()
    role_localization_failures = get_emby_role_localization_failure_items(limit=100)
    missing_items = scheduler_state.get("last_missing_items") if isinstance(scheduler_state.get("last_missing_items"), list) else []
    submitted_items = scheduler_state.get("last_submitted_items") if isinstance(scheduler_state.get("last_submitted_items"), list) else []
    emby_summary = scheduler_state.get("last_summary") if isinstance(scheduler_state.get("last_summary"), dict) else {}
    # 快照里的冷却标记是扫描时刻算的；渲染前按实时 requested 状态重算，
    # 保证「清除冷却」/冷却到期立即生效。
    _live_gap_state = _load_emby_gap_fill_state_data()
    missing_items = _refresh_gap_missing_cooldown_flags(
        missing_items,
        _live_gap_state.get("requested") if isinstance(_live_gap_state.get("requested"), dict) else {},
        emby_cfg.get("request_cooldown_hours", 24),
    )
    # 冷却中的条目（已提交成功、等下载整理）默认从缺失列表隐藏，避免碍眼；
    # ?show_cooldown=1 可临时显示全部。
    show_cooldown_items = str(request.args.get("show_cooldown") or "").strip().lower() in ("1", "true", "yes", "on")
    missing_items, hidden_cooldown_count = _filter_visible_gap_missing_items(missing_items, show_cooldown_items)
    duplicate_scan_query = _emby_duplicate_scan_query(active_tab, selected_duplicate_library_ids, duplicate_year_filter, organize_filter)
    return {
        "emby_cfg": emby_cfg,
        "danmu_cfg": danmu_cfg,
        "role_localization_cfg": role_localization_cfg,
        "library_notify_cfg": library_notify_cfg,
        "library_notify_item_types": _parse_csv_tokens(library_notify_cfg.get("item_types")),
        "library_notify_library_ids": _parse_emby_library_ids(library_notify_cfg.get("library_ids")),
        "wxpusher_cfg": wxpusher_cfg,
        "base_url": base_url,
        "has_api_key": bool(api_key),
        "user_id": user_id,
        "poster_state_scope": _emby_poster_server_signature(base_url, api_key) if base_url and api_key else "",
        "configured_library_ids": library_ids,
        "gap_fill_library_ids": _parse_emby_library_ids(emby_cfg.get("gap_fill_library_ids")),
        "gap_fill_libraries": gap_fill_libraries,
        "emby_libraries": emby_libraries,
        "library_error": library_error,
        "selected_duplicate_library_ids": selected_duplicate_library_ids,
        "selected_duplicate_year": duplicate_year_filter.get("year") or "",
        "duplicate_year_filter": duplicate_year_filter,
        "organize_filter": organize_filter,
        "low_rating_filter": organize_filter,
        "duplicate_year_filter_label": _emby_duplicate_year_filter_label(duplicate_year_filter),
        "duplicate_year_options": _emby_duplicate_year_options(duplicate_year_filter.get("year") or "", duplicate_groups),
        "connection_error": connection_error,
        "system_info": system_info,
        "users": users,
        "item_counts": item_counts,
        "playback_stats": playback_stats,
        "playback_error": playback_error,
        "reporting_stats": reporting_stats,
        "reporting_days": reporting_days,
        "scheduler_state": scheduler_state,
        "role_localization_state": role_localization_state,
        "role_localization_auto_state": role_localization_auto_state,
        "library_notify_state": library_notify_state,
        "role_localization_failures": role_localization_failures,
        "emby_summary": emby_summary,
        "missing_items": missing_items,
        "submitted_items": submitted_items,
        "show_cooldown_items": show_cooldown_items,
        "hidden_cooldown_count": hidden_cooldown_count,
        "duplicate_groups": duplicate_groups,
        "duplicate_scan_error": duplicate_scan_error,
        "duplicate_scan_state": duplicate_scan_state,
        "duplicate_scan_status_url": f"{url_for('emby_scan_status')}?{urlencode(duplicate_scan_query)}",
        "duplicate_scanned_count": scanned_count,
        "scan_duplicates": scan_duplicates,
        "delete_auth_configured": bool(emby_cfg.get("delete_access_token")),
        "delete_user_name": emby_cfg.get("delete_user_name") or emby_cfg.get("delete_user_id") or "",
        "poster_path_mappings": emby_cfg.get("poster_path_mappings") or [],
        "poster_path_mappings_text": _emby_poster_path_mappings_text(emby_cfg.get("poster_path_mappings")),
        "duplicate_source_rules": emby_cfg.get("duplicate_source_rules") or [],
        "duplicate_source_rules_text": _emby_duplicate_source_rules_text(emby_cfg.get("duplicate_source_rules")),
    }


def _emby_fetch_series_items(
    base_url: str,
    api_key: str,
    user_id: str,
    library_ids: list,
    max_series: int,
    progress_cb=None,
) -> Tuple[list, str]:
    series_items = []
    seen_ids = set()
    errors = []
    fetch_started_at = time.time()
    max_fetch_seconds = 300
    max_pages_per_parent = 300
    try:
        max_series_val = int(max_series or 0)
    except Exception:
        max_series_val = 0
    unlimited = max_series_val <= 0
    remain = max(0, max_series_val)
    page_size = 200
    parent_ids = [str(v or "").strip() for v in (library_ids or []) if str(v or "").strip()]
    if not parent_ids:
        parent_ids = [""]

    user_path = f"/Users/{quote(str(user_id or '').strip(), safe='')}/Items"
    for parent_id in parent_ids:
        if not unlimited and remain <= 0:
            break
        start_index = 0
        page_guard = 0
        no_new_pages = 0
        repeat_page_count = 0
        last_page_signature = None
        parent_label = f"库 {parent_id}" if parent_id else "全部库"
        while True:
            if not unlimited and remain <= 0:
                break
            if (time.time() - fetch_started_at) > max_fetch_seconds:
                errors.append(f"{parent_label}: 查询超时（>{max_fetch_seconds}s），已提前停止")
                break
            limit = page_size if unlimited else max(1, min(page_size, remain))
            params = {
                "Recursive": "true",
                "IncludeItemTypes": "Series",
                "Fields": "ProductionYear,Status,PremiereDate,ProviderIds,RecursiveItemCount",
                "SortBy": "SortName",
                "SortOrder": "Ascending",
                "Limit": str(limit),
                "StartIndex": str(start_index),
            }
            if parent_id:
                params["ParentId"] = parent_id

            ok, payload, err = _emby_request_json(base_url, api_key, user_path, params=params, timeout=25)
            if not ok or not isinstance(payload, dict):
                errors.append(f"{parent_label}: {err or '查询失败'}")
                break

            items = payload.get("Items")
            if not isinstance(items, list):
                errors.append("剧集列表格式异常")
                break
            if not items:
                break

            new_added = 0
            for item in items:
                if not isinstance(item, dict):
                    continue
                sid = str(item.get("Id") or "").strip()
                if not sid or sid in seen_ids:
                    continue
                seen_ids.add(sid)
                series_items.append(item)
                new_added += 1
                if not unlimited:
                    remain -= 1
                    if remain <= 0:
                        break

            if not unlimited and remain <= 0:
                break

            page_items = len(items)
            first_sid = str((items[0] or {}).get("Id") or "") if items else ""
            last_sid = str((items[-1] or {}).get("Id") or "") if items else ""
            page_signature = (page_items, first_sid, last_sid)
            if page_signature == last_page_signature:
                repeat_page_count += 1
            else:
                repeat_page_count = 0
            last_page_signature = page_signature

            if new_added <= 0:
                no_new_pages += 1
            else:
                no_new_pages = 0

            if progress_cb:
                try:
                    progress_cb({
                        "parent_id": parent_id,
                        "parent_label": parent_label,
                        "pages": page_guard + 1,
                        "collected": len(series_items),
                        "new_added": new_added,
                        "start_index": start_index,
                    })
                except Exception:
                    pass

            if repeat_page_count >= 2:
                errors.append(f"{parent_label}: 分页结果重复，疑似接口未翻页，已提前停止")
                break
            if no_new_pages >= 3:
                errors.append(f"{parent_label}: 连续分页无新增剧集，已提前停止")
                break

            start_index += page_items
            total = payload.get("TotalRecordCount")
            if isinstance(total, int) and total >= 0:
                if start_index >= total:
                    break
            else:
                if page_items < limit:
                    break

            page_guard += 1
            if page_guard >= max_pages_per_parent:
                errors.append(f"{parent_label}: 分页次数过多（>{max_pages_per_parent}），已提前停止")
                break

    if errors and not series_items:
        return [], " | ".join(errors[:3])
    return series_items, ""


def _emby_fetch_episode_items(
    base_url: str,
    api_key: str,
    user_id: str,
    series_id: str,
    *,
    is_missing: Optional[bool] = None,
) -> Tuple[list, str]:
    sid = str(series_id or "").strip()
    if not sid:
        return [], "缺少 series_id"
    params_base = {
        "UserId": str(user_id or "").strip(),
        "Fields": "PremiereDate,ParentIndexNumber,IndexNumber,LocationType,IsMissing,Name,SeriesName,Path",
    }
    if is_missing is True:
        params_base["IsMissing"] = "true"
    elif is_missing is False:
        params_base["IsMissing"] = "false"
    path = f"/Shows/{quote(sid, safe='')}/Episodes"
    page_size = 1000
    max_pages = 60
    all_items = []
    seen_ids = set()
    start_index = 0
    repeat_page_count = 0
    no_new_pages = 0
    last_page_signature = None

    for _ in range(max_pages):
        params = dict(params_base)
        params["Limit"] = str(page_size)
        params["StartIndex"] = str(start_index)
        ok, payload, err = _emby_request_json(base_url, api_key, path, params=params, timeout=25)
        if not ok or not isinstance(payload, dict):
            if not all_items:
                return [], err or "查询缺失剧集失败"
            break
        items = payload.get("Items")
        if not isinstance(items, list):
            if not all_items:
                return [], "Emby 剧集响应格式异常"
            break
        if not items:
            break

        added = 0
        for item in items:
            if not isinstance(item, dict):
                continue
            item_id = str(item.get("Id") or "").strip()
            if item_id:
                if item_id in seen_ids:
                    continue
                seen_ids.add(item_id)
            all_items.append(item)
            added += 1

        page_items = len(items)
        first_id = str((items[0] or {}).get("Id") or "") if items else ""
        last_id = str((items[-1] or {}).get("Id") or "") if items else ""
        page_signature = (page_items, first_id, last_id)
        if page_signature == last_page_signature:
            repeat_page_count += 1
        else:
            repeat_page_count = 0
        last_page_signature = page_signature

        if added <= 0:
            no_new_pages += 1
        else:
            no_new_pages = 0

        if repeat_page_count >= 1 or no_new_pages >= 2:
            break

        start_index += page_items
        total = payload.get("TotalRecordCount")
        if isinstance(total, int) and total >= 0:
            if start_index >= total:
                break
        elif page_items < page_size:
            break

    return all_items, ""


def _emby_missing_marker_fields_state(samples) -> Optional[bool]:
    """Judge whether this Emby still emits the explicit missing-episode fields.

    Emby 4.9+ removed the virtual "missing episode" entries entirely: the
    ``IsMissing=true`` filter is silently ignored and asking for
    ``Fields=LocationType,IsMissing`` returns items without those keys at all
    (verified on 4.10.0.40 where both keys are absent while older servers always
    emit them, possibly as null). Telling the two eras apart matters because the
    strict "markers only" mode finds nothing at all on the newer servers.

    Returns True when the sample proves the fields exist, False when the sample
    proves they are gone, and None when the sample carries no items at all.
    """
    seen_item = False
    for item in (samples or []):
        if not isinstance(item, dict) or not item:
            continue
        seen_item = True
        if "IsMissing" in item or "LocationType" in item:
            return True
    return False if seen_item else None


def _emby_fetch_missing_episode_items(
    base_url: str,
    api_key: str,
    user_id: str,
    series_id: str,
) -> Tuple[list, str]:
    return _emby_fetch_episode_items(
        base_url=base_url,
        api_key=api_key,
        user_id=user_id,
        series_id=series_id,
        is_missing=True,
    )


def _emby_fetch_episode_index_bulk(
    base_url: str,
    api_key: str,
    user_id: str,
    library_ids: list,
    progress_cb=None,
) -> Tuple[dict, str]:
    """Fetch an entire Episode index without issuing one request per series."""
    uid = str(user_id or "").strip()
    if not uid:
        return {}, "Emby 用户为空"
    parent_ids = [str(v or "").strip() for v in (library_ids or []) if str(v or "").strip()] or [""]
    variants = [
        ("/Items", True, "全库索引"),
        (f"/Users/{quote(uid, safe='')}/Items", False, "用户库索引"),
    ]
    last_errors = []
    for path, include_user_id, variant_label in variants:
        grouped = {}
        seen_keys = set()
        errors = []
        started_at = time.time()
        collected = 0
        for parent_id in parent_ids:
            start_index = 0
            last_signature = None
            for page_index in range(300):
                if time.time() - started_at > 300:
                    errors.append(f"{variant_label}: Episode 索引查询超时")
                    break
                params = {
                    "Recursive": "true",
                    "IncludeItemTypes": "Episode",
                    "Fields": "PremiereDate,ParentIndexNumber,IndexNumber,LocationType,IsMissing,Name,SeriesName,SeriesId,Path",
                    "Limit": "2000",
                    "StartIndex": str(start_index),
                }
                if include_user_id:
                    params["UserId"] = uid
                if parent_id:
                    params["ParentId"] = parent_id
                ok, payload, err = _emby_request_json(base_url, api_key, path, params=params, timeout=25)
                if not ok or not isinstance(payload, dict):
                    errors.append(err or f"{variant_label}查询失败")
                    break
                items = payload.get("Items")
                if not isinstance(items, list):
                    errors.append(f"{variant_label}响应格式异常")
                    break
                if not items:
                    break
                signature = (
                    len(items),
                    str((items[0] or {}).get("Id") or ""),
                    str((items[-1] or {}).get("Id") or ""),
                )
                if signature == last_signature:
                    errors.append(f"{variant_label}分页结果重复")
                    break
                last_signature = signature
                for item in items:
                    if not isinstance(item, dict):
                        continue
                    sid = str(item.get("SeriesId") or "").strip()
                    if not sid:
                        continue
                    item_id = str(item.get("Id") or "").strip()
                    dedupe_key = item_id or (
                        sid,
                        _coerce_season_int(item.get("ParentIndexNumber")) or 0,
                        _coerce_episode_int(item.get("IndexNumber")) or 0,
                        str(item.get("Name") or "").strip(),
                    )
                    if dedupe_key in seen_keys:
                        continue
                    seen_keys.add(dedupe_key)
                    grouped.setdefault(sid, []).append(item)
                    collected += 1
                if progress_cb:
                    try:
                        progress_cb({
                            "parent_id": parent_id,
                            "parent_label": variant_label,
                            "pages": page_index + 1,
                            "collected": collected,
                            "start_index": start_index,
                        })
                    except Exception:
                        pass
                start_index += len(items)
                total = payload.get("TotalRecordCount")
                if isinstance(total, int) and total >= 0:
                    if start_index >= total:
                        break
                elif len(items) < 2000:
                    break
        if not errors:
            return grouped, ""
        last_errors = errors
    return {}, " | ".join(last_errors[:3]) if last_errors else "无法读取 Emby Episode 索引"


def _emby_fetch_missing_episode_items_bulk(
    base_url: str,
    api_key: str,
    user_id: str,
    library_ids: list,
    progress_cb=None,
) -> Tuple[dict, str]:
    uid = str(user_id or "").strip()
    if not uid:
        return {}, "Emby 用户为空"

    parent_ids = [str(v or "").strip() for v in (library_ids or []) if str(v or "").strip()]
    if not parent_ids:
        parent_ids = [""]

    max_fetch_seconds = 300
    max_pages_per_parent = 300
    page_size = 1000

    def _has_missing_marker(item: dict) -> bool:
        if not isinstance(item, dict):
            return False
        location_type = str(item.get("LocationType") or "").strip().lower()
        return item.get("IsMissing") is True or location_type in ("virtual", "missing")

    def _fetch_variant(path: str, *, include_user_id: bool, variant_label: str) -> Tuple[dict, list, bool]:
        grouped = {}
        seen_keys = set()
        errors = []
        raw_item_count = 0
        fetch_started_at = time.time()
        for parent_id in parent_ids:
            start_index = 0
            page_guard = 0
            no_new_pages = 0
            repeat_page_count = 0
            last_page_signature = None
            raw_parent_label = f"库 {parent_id}" if parent_id else "全部库"
            parent_label = f"{variant_label}/{raw_parent_label}"

            while True:
                if (time.time() - fetch_started_at) > max_fetch_seconds:
                    errors.append(f"{parent_label}: 批量查漏超时（>{max_fetch_seconds}s），已提前停止")
                    break

                params = {
                    "Recursive": "true",
                    "IncludeItemTypes": "Episode",
                    "IsMissing": "true",
                    "Fields": "PremiereDate,ParentIndexNumber,IndexNumber,LocationType,IsMissing,Name,SeriesName,SeriesId,Path",
                    "Limit": str(page_size),
                    "StartIndex": str(start_index),
                }
                if include_user_id:
                    params["UserId"] = uid
                if parent_id:
                    params["ParentId"] = parent_id

                ok, payload, err = _emby_request_json(base_url, api_key, path, params=params, timeout=25)
                if not ok or not isinstance(payload, dict):
                    errors.append(f"{parent_label}: {err or '批量查漏失败'}")
                    break

                items = payload.get("Items")
                if not isinstance(items, list):
                    errors.append(f"{parent_label}: Emby 批量查漏响应格式异常")
                    break
                if not items:
                    break
                raw_item_count += len(items)

                added = 0
                for item in items:
                    if not isinstance(item, dict):
                        continue
                    if not _has_missing_marker(item):
                        # Some Emby/Jellyfin versions ignore IsMissing=true on the
                        # global Items endpoint. Ignore non-marked rows so a full
                        # episode list does not create false gaps.
                        continue
                    sid = str(item.get("SeriesId") or "").strip()
                    if not sid:
                        continue
                    item_id = str(item.get("Id") or "").strip()
                    dedupe_key = (
                        item_id
                        or sid,
                        _coerce_season_int(item.get("ParentIndexNumber")) or 0,
                        _coerce_episode_int(item.get("IndexNumber")) or 0,
                        str(item.get("Name") or "").strip(),
                    )
                    if dedupe_key in seen_keys:
                        continue
                    seen_keys.add(dedupe_key)
                    grouped.setdefault(sid, []).append(item)
                    added += 1

                page_items = len(items)
                first_id = str((items[0] or {}).get("Id") or "") if items else ""
                last_id = str((items[-1] or {}).get("Id") or "") if items else ""
                page_signature = (page_items, first_id, last_id)
                if page_signature == last_page_signature:
                    repeat_page_count += 1
                else:
                    repeat_page_count = 0
                last_page_signature = page_signature

                if added <= 0:
                    no_new_pages += 1
                else:
                    no_new_pages = 0

                if progress_cb:
                    try:
                        progress_cb({
                            "parent_id": parent_id,
                            "parent_label": parent_label,
                            "pages": page_guard + 1,
                            "collected": sum(len(v) for v in grouped.values()),
                            "start_index": start_index,
                        })
                    except Exception:
                        pass

                if repeat_page_count >= 2:
                    errors.append(f"{parent_label}: 批量查漏分页结果重复，已提前停止")
                    break
                if no_new_pages >= 3:
                    break

                start_index += page_items
                total = payload.get("TotalRecordCount")
                if isinstance(total, int) and total >= 0:
                    if start_index >= total:
                        break
                elif page_items < page_size:
                    break

                page_guard += 1
                if page_guard >= max_pages_per_parent:
                    errors.append(f"{parent_label}: 批量查漏分页次数过多（>{max_pages_per_parent}），已提前停止")
                    break
        return grouped, errors, raw_item_count == 0 and not errors

    variants = [
        (f"/Users/{quote(uid, safe='')}/Items", False, "用户库"),
        ("/Items", True, "全库"),
    ]
    variant_errors = []
    reliable_empty_variants = 0
    for path, include_user_id, variant_label in variants:
        grouped, errors, reliable_empty = _fetch_variant(
            path,
            include_user_id=include_user_id,
            variant_label=variant_label,
        )
        if grouped and not errors:
            return grouped, ""
        if grouped and errors:
            variant_errors.extend(errors)
            continue
        if reliable_empty:
            reliable_empty_variants += 1
        if errors:
            variant_errors.extend(errors)

    if variant_errors:
        detail = " | ".join(variant_errors[:3])
        return {}, f"批量查漏未拿到可靠缺集结果，回退逐剧扫描: {detail}"
    if reliable_empty_variants:
        return {}, ""
    return {}, "批量查漏未返回缺失条目，回退逐剧扫描"


def _emby_fetch_season_items(
    base_url: str,
    api_key: str,
    user_id: str,
    series_id: str,
) -> Tuple[list, str]:
    sid = str(series_id or "").strip()
    if not sid:
        return [], "缺少 series_id"
    params = {
        "UserId": str(user_id or "").strip(),
        "Fields": "PremiereDate,IndexNumber,ParentIndexNumber,LocationType,IsMissing,Name,SeriesName,Path,ChildCount,RecursiveItemCount",
        "Limit": "300",
    }
    path = f"/Shows/{quote(sid, safe='')}/Seasons"
    ok, payload, err = _emby_request_json(base_url, api_key, path, params=params, timeout=25)
    if not ok or not isinstance(payload, dict):
        return [], err or "查询季度列表失败"
    items = payload.get("Items")
    if not isinstance(items, list):
        return [], "Emby 季度响应格式异常"
    return items, ""


def _run_emby_gap_fill_once(config: dict, trigger: str = "manual", *, preview_only: bool = False) -> dict:
    from app.services.emby_gap_fill_service import run_emby_gap_fill_once
    return run_emby_gap_fill_once(sys.modules[__name__], config, trigger=trigger, preview_only=preview_only)


def _submit_emby_gap_item(
    config: dict,
    *,
    series_id: str,
    title: str,
    season: int,
    missing_episodes: int = 0,
    missing_episode_numbers=None,
    year: str = "",
    trigger: str = "manual_item",
) -> dict:
    now_ts = time.time()
    now_str = _format_scheduler_ts(now_ts)
    trigger_label = str(trigger or "manual_item").strip().lower() or "manual_item"

    sid = str(series_id or "").strip()
    show_title = str(title or "").strip()
    show_year = str(year or "").strip()
    season_num = _coerce_season_int(season) or 0
    missing_numbers = _normalize_episode_numbers(missing_episode_numbers or [])
    miss_count = max(0, int(missing_episodes or 0))
    if miss_count <= 0 and missing_numbers:
        miss_count = len(missing_numbers)
    missing_episode_label = _format_emby_missing_episode_detail(missing_numbers, miss_count)
    if not sid or not show_title or season_num <= 0:
        return {
            "ok": False,
            "status": "error",
            "message": "缺少提交参数（剧名/季/series_id）",
        }

    runtime = _get_self_service_runtime(config if isinstance(config, dict) else {})
    drama_cfg = config.get("drama_calendar") if isinstance(config, dict) else {}
    if not isinstance(drama_cfg, dict):
        drama_cfg = {}
    emby_cfg = _normalize_emby_gap_fill_config(drama_cfg.get("emby_gap_fill"))
    configured_resource_provider = str(emby_cfg.get("resource_provider") or "self_service").strip().lower()
    effective_resource_provider = (
        runtime.get("resource_provider") or "hdhive"
        if configured_resource_provider == "self_service"
        else configured_resource_provider
    )
    if effective_resource_provider != "moviepilot":
        effective_resource_provider = _normalize_self_service_resource_provider(effective_resource_provider)
    wants_hdhive_provider = effective_resource_provider == "hdhive"
    wants_moviepilot_provider = effective_resource_provider == "moviepilot"
    if not wants_moviepilot_provider and not runtime.get("enabled"):
        return {"ok": False, "status": "error", "message": "自助观影申请未启用，无法提交补缺"}
    if not wants_moviepilot_provider and not runtime.get("effective_targets"):
        return {"ok": False, "status": "error", "message": "未配置自助观影通知用户，无法提交补缺"}
    if wants_moviepilot_provider:
        moviepilot_runtime = _resolve_moviepilot_sync_runtime(drama_cfg)
        if not moviepilot_runtime.get("enabled"):
            return {"ok": False, "status": "error", "message": "Emby 补缺选择 MoviePilot，但 MoviePilot 同步未启用"}
        if not moviepilot_runtime.get("base_url") or not moviepilot_runtime.get("api_token"):
            return {"ok": False, "status": "error", "message": "Emby 补缺选择 MoviePilot，但未配置地址或 API Token"}
    if wants_hdhive_provider:
        if not _runtime_hdhive_open_api_ready(runtime):
            return {"ok": False, "status": "error", "message": "Emby 补缺选择影巢，但未配置 HDHive Open API 应用 Secret + OAuth Token、中转站或 Symedia 桥接"}
    ignore_rules = _parse_emby_gap_ignore_list(emby_cfg.get("ignore_list"))
    if _emby_gap_ignore_match(ignore_rules, sid, show_title, season_num):
        return {
            "ok": False,
            "status": "warning",
            "message": f"{show_title} S{season_num:02d} 已在忽略名单中，已跳过",
        }
    try:
        cooldown_hours = int(emby_cfg.get("request_cooldown_hours", 24))
    except Exception:
        cooldown_hours = 24
    cooldown_hours = max(0, cooldown_hours)
    cooldown_seconds = cooldown_hours * 3600

    state = _cleanup_emby_gap_fill_state(_load_emby_gap_fill_state_data())
    requested_map = state.get("requested") if isinstance(state.get("requested"), dict) else {}
    key = _build_emby_gap_key(sid, season_num)
    last_submit_ts = requested_map.get(key)
    try:
        last_submit_ts = float(last_submit_ts or 0)
    except Exception:
        last_submit_ts = 0
    if cooldown_seconds > 0 and last_submit_ts > 0 and (now_ts - last_submit_ts) < cooldown_seconds:
        remain = max(0, int(cooldown_seconds - (now_ts - last_submit_ts)))
        remain_hours = round(remain / 3600, 1)
        return {
            "ok": False,
            "status": "warning",
            "message": f"{show_title} S{season_num:02d} 仍在冷却中（约 {remain_hours} 小时）",
        }

    season_label = f"S{season_num:02d}"
    query = _build_emby_gap_self_service_queries(show_title, show_year)
    missing_note = f"缺失 {miss_count} 集"
    if missing_episode_label:
        missing_note += f"：{missing_episode_label}"
    if wants_moviepilot_provider:
        series_identity = _emby_fetch_series_identity(
            emby_cfg.get("base_url"), emby_cfg.get("api_key"), sid
        )
        mp_result = _moviepilot_search_and_download_missing_episodes(
            drama_cfg,
            title=show_title,
            year=show_year,
            season=season_num,
            missing_episode_numbers=missing_numbers,
            tmdb_id=series_identity.get("tmdb_id") or "",
            original_title=series_identity.get("original_title") or "",
            downloader=emby_cfg.get("moviepilot_downloader") or "",
        )
        if not mp_result.get("ok"):
            _append_emby_gap_fill_log([
                f"[{now_str}] [ERROR] MoviePilot 手动补缺失败 title={show_title} season={season_label} err={mp_result.get('message') or '未知错误'}"
            ])
            return {"ok": False, "status": "error", "message": str(mp_result.get("message") or "MoviePilot 补缺失败")}
        requested_map[key] = now_ts
        state["requested"] = requested_map
        _save_emby_gap_fill_state_data(state)
        _track_moviepilot_gap_download(
            sid, season_num,
            title=show_title, year=show_year,
            missing_episode_numbers=missing_numbers,
            tmdb_id=series_identity.get("tmdb_id") or "",
            original_title=series_identity.get("original_title") or "",
            picked=mp_result.get("picked") or [],
        )
        _append_emby_gap_fill_log([
            f"[{now_str}] [INFO] trigger={trigger_label} moviepilot_submit title={show_title} season={season_label} miss={miss_count} episodes={missing_episode_label or '-'} downloads={int(mp_result.get('downloaded') or 0)}"
        ])
        return {
            "ok": True,
            "status": "success",
            "message": f"{show_title} {season_label}：{mp_result.get('message')}",
            "submitted_item": {
                "series_id": sid,
                "season": season_num,
                "season_label": season_label,
                "title": show_title,
                "missing_episodes": miss_count,
                "missing_episode_numbers": missing_numbers,
                "missing_episode_label": missing_episode_label,
                "moviepilot_downloaded": int(mp_result.get("downloaded") or 0),
            },
        }
    request_id = uuid.uuid4().hex
    series_tmdb_id = _emby_fetch_series_tmdb_id(emby_cfg.get("base_url"), emby_cfg.get("api_key"), sid)
    if series_tmdb_id:
        _append_emby_gap_fill_log([
            f"[{now_str}] [INFO] trigger={trigger_label} tmdb_id_resolved title={show_title} season={season_label} emby_id={sid} tmdb_id={series_tmdb_id}"
        ])
    else:
        _append_emby_gap_fill_log([
            f"[{now_str}] [WARN] trigger={trigger_label} tmdb_id_unresolved title={show_title} season={season_label} emby_id={sid} -> 回退按剧名关键词搜索，可能匹配到同名/近似名资源"
        ])
    payload = {
        "query": query,
        "title": show_title,
        "targets": runtime.get("targets") or [],
        "notify_targets": runtime.get("effective_targets") or [],
        "max_results": runtime.get("max_results", 5),
        "base_url": runtime.get("base_url") or "https://re0.me",
        "type": "电视剧",
        "year": show_year,
        "note": f"Emby 手动补缺 {season_label}（{missing_note}）",
        "missing_episodes": miss_count,
        "missing_episode_numbers": missing_numbers,
        "missing_episode_label": missing_episode_label,
        "hdhive_url": "",
        "tmdb_api_key": runtime.get("tmdb_api_key") or "",
        "tmdb_id": series_tmdb_id,
        "use_open_api": bool(runtime.get("use_open_api")),
        "resource_provider": effective_resource_provider,
        "hdhive_open_api_key": runtime.get("hdhive_api_key") or "",
        "hdhive_open_api_access_token": runtime.get("hdhive_open_api_access_token") or "",
        "hdhive_open_api_refresh_token": runtime.get("hdhive_open_api_refresh_token") or "",
        "hdhive_open_api_relay_enabled": bool(runtime.get("hdhive_open_api_relay_enabled")),
        "hdhive_open_api_relay_base_url": runtime.get("hdhive_open_api_relay_base_url") or "",
        "hdhive_open_api_relay_token": runtime.get("hdhive_open_api_relay_token") or "",
        "open_api_direct_unlock": bool(runtime.get("allow_open_api_direct")),
        "unlock_threshold": 0,
        "storage_mode": runtime.get("storage_mode") or "any",
        "dolby_preference": "any",
        "season": season_label,
        "resolution": "",
        "advanced_mode": False,
        "allow_interactive_fallback": True,
        "request_id": request_id,
    }
    payload.update(_build_115_transfer_payload(config))
    processing_detail = _build_self_service_detail([
        f"片名: {show_title}",
        f"季: {season_label}",
        f"来源: Emby 手动补缺（{trigger_label}）",
        f"缺失集数: {miss_count}",
        f"具体缺集: {missing_episode_label}" if missing_episode_label else "",
    ])
    _set_self_service_result(request_id, "processing", "Emby 手动补缺已提交，正在解析资源。", processing_detail)

    try:
        _run_self_service_request(payload)
    except Exception as e:
        _append_emby_gap_fill_log([
            f"[{now_str}] [ERROR] 手动提交补缺失败 title={show_title} season={season_label} err={type(e).__name__}: {e}"
        ])
        return {
            "ok": False,
            "status": "error",
            "message": f"提交失败：{type(e).__name__}: {e}",
        }

    requested_map[key] = now_ts
    state["requested"] = requested_map
    _save_emby_gap_fill_state_data(state)
    _append_emby_gap_fill_log([
        f"[{now_str}] [INFO] trigger={trigger_label} manual_submit title={show_title} season={season_label} miss={miss_count} episodes={missing_episode_label or '-'}"
    ])
    return {
        "ok": True,
        "status": "success",
        "message": f"已提交 {show_title} {season_label} 补缺申请",
        "submitted_item": {
            "series_id": sid,
            "season": season_num,
            "season_label": season_label,
            "title": show_title,
            "missing_episodes": miss_count,
            "missing_episode_numbers": missing_numbers,
            "missing_episode_label": missing_episode_label,
        },
    }


def _should_preserve_previous_emby_missing_items(result: dict, previous_items: list) -> bool:
    if not isinstance(previous_items, list) or not previous_items:
        return False
    if not isinstance(result, dict):
        return False
    if bool(result.get("strict_missing_markers_only", False)):
        return False
    if not bool(result.get("tmdb_validation_enabled", False)):
        return False
    summary_raw = result.get("summary") if isinstance(result.get("summary"), dict) else {}

    def _to_int(val, default: int = 0) -> int:
        try:
            return int(val or 0)
        except Exception:
            return int(default)

    scanned = _to_int(summary_raw.get("scanned", 0))
    missing = _to_int(summary_raw.get("missing", 0))
    inferred_missing = _to_int(summary_raw.get("inferred_missing", 0))
    series_with_missing = _to_int(summary_raw.get("series_with_missing", 0))
    tmdb_checked_series = _to_int(summary_raw.get("tmdb_checked_series", 0))
    api_errors = _to_int(summary_raw.get("api_errors", 0))
    submit_errors = _to_int(summary_raw.get("submit_errors", 0))
    if scanned <= 0 or missing != 0:
        return False
    if inferred_missing > 0 or series_with_missing > 0:
        return False
    if api_errors > 0 or submit_errors > 0:
        return False
    # This pattern has been observed on some servers when Emby/TMDB probing
    # intermittently returns empty responses. Keep the previous list to avoid
    # wiping known missing items with an obviously suspicious all-zero run.
    return tmdb_checked_series == 0


def _update_emby_gap_fill_state_from_result(result: dict) -> tuple[str, str]:
    _EMBY_GAP_FILL_PAUSE_EVENT.clear()
    status = str((result or {}).get("status") or "error").strip().lower() or "error"
    message = str((result or {}).get("message") or "").strip() or "执行完成"
    summary_raw = (result or {}).get("summary") if isinstance((result or {}).get("summary"), dict) else {}
    summary_state = {
        "scanned": str(summary_raw.get("scanned", 0) or 0),
        "missing": str(summary_raw.get("missing", 0) or 0),
        "series_with_missing": str(summary_raw.get("series_with_missing", 0) or 0),
        "missing_episodes": str(summary_raw.get("missing_episodes", 0) or 0),
        "submitted": str(summary_raw.get("submitted", 0) or 0),
        "pending": str(summary_raw.get("pending", 0) or 0),
        "ignored": str(summary_raw.get("ignored", 0) or 0),
    }
    missing_items_state = (result or {}).get("missing_items") if isinstance((result or {}).get("missing_items"), list) else []
    submitted_items_state = (result or {}).get("submitted_items") if isinstance((result or {}).get("submitted_items"), list) else []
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
            f"[{_format_scheduler_ts(time.time())}] [WARN] 本次查漏结果为空，沿用上次缺失列表 count={len(missing_items_state)}"
        ])
    _set_emby_gap_fill_scheduler_state(
        last_run_at=_format_scheduler_ts(time.time()),
        last_status=status,
        last_message=message,
        last_summary=summary_state,
        last_missing_items=missing_items_state,
        schedule_mode=current_state.get("schedule_mode", "interval"),
        next_run_at=current_state.get("next_run_at", "未启用"),
        enabled=current_state.get("enabled", False),
        running=False,
        paused=False,
        pause_requested=False,
        task_kind="",
    )
    return status, message


def _start_emby_gap_fill_background_task(*, trigger: str, preview_only: bool = False) -> None:
    trigger_label = str(trigger or "manual").strip().lower() or "manual"
    run_mode = "preview" if preview_only else "apply"
    now_str = _format_scheduler_ts(time.time())
    current_state = get_emby_gap_fill_scheduler_state()
    if current_state.get("running"):
        return
    _EMBY_GAP_FILL_PAUSE_EVENT.clear()
    running_message = "后台执行中：Emby 查漏预览..." if preview_only else "后台执行中：Emby 自动补缺..."
    _set_emby_gap_fill_scheduler_state(
        enabled=current_state.get("enabled", False),
        running=True,
        paused=False,
        pause_requested=False,
        task_kind=run_mode,
        last_status="running",
        last_message=running_message,
        schedule_mode=current_state.get("schedule_mode", "interval"),
        next_run_at=current_state.get("next_run_at", "未启用"),
    )
    _append_emby_gap_fill_log([
        f"[{now_str}] [INFO] trigger={trigger_label} mode={run_mode} 后台任务已启动"
    ])
    _append_emby_manage_log([
        _emby_manage_log_line("INFO", "gap_fill", "后台任务已启动", trigger=trigger_label, mode=run_mode)
    ])

    def _worker() -> None:
        try:
            cfg = load_config()
            result = _run_emby_gap_fill_once(cfg, trigger=trigger_label, preview_only=preview_only)
        except Exception as e:
            err_ts = _format_scheduler_ts(time.time())
            _append_emby_gap_fill_log([
                f"[{err_ts}] [ERROR] trigger={trigger_label} mode={run_mode} 后台任务异常: {type(e).__name__}: {e}"
            ])
            _append_emby_manage_log([
                _emby_manage_log_line("ERROR", "gap_fill", f"后台任务异常 {type(e).__name__}: {e}", trigger=trigger_label, mode=run_mode)
            ])
            result = {
                "ok": False,
                "status": "error",
                "message": f"后台任务异常：{type(e).__name__}: {e}",
                "summary": {
                    "scanned": 0,
                    "missing": 0,
                    "submitted": 0,
                    "pending": 0,
                    "ignored": 0,
                },
                "missing_items": [],
            }
        _update_emby_gap_fill_state_from_result(result)
        _append_emby_manage_log([
            _emby_manage_log_line(
                "INFO" if bool(result.get("ok")) else "WARN",
                "gap_fill",
                result.get("message") or "",
                trigger=trigger_label,
                mode=run_mode,
                status=result.get("status") or "",
            )
        ])
        _release_python_memory()

    threading.Thread(
        target=_worker,
        name=f"emby-gap-fill-{trigger_label}",
        daemon=True,
    ).start()


def _pause_emby_gap_fill_task() -> tuple[bool, str]:
    state = get_emby_gap_fill_scheduler_state()
    if not state.get("running"):
        return False, "当前没有正在运行的查漏任务。"
    if str(state.get("task_kind") or "") not in ("preview", "apply"):
        return False, "当前任务不支持暂停。"
    if state.get("paused") or state.get("pause_requested"):
        return False, "查漏任务已经暂停或正在暂停。"
    _EMBY_GAP_FILL_PAUSE_EVENT.set()
    _set_emby_gap_fill_scheduler_state(
        running=True,
        paused=False,
        pause_requested=True,
        last_status="pausing",
        last_message="正在等待当前请求完成，随后暂停...",
    )
    return True, "已请求暂停，当前请求完成后会保留进度。"


def _resume_emby_gap_fill_task() -> tuple[bool, str]:
    state = get_emby_gap_fill_scheduler_state()
    if not state.get("running"):
        return False, "当前没有可继续的查漏任务。"
    if str(state.get("task_kind") or "") not in ("preview", "apply"):
        return False, "当前任务不支持继续。"
    if not (_EMBY_GAP_FILL_PAUSE_EVENT.is_set() or state.get("paused") or state.get("pause_requested")):
        return False, "查漏任务当前未暂停。"
    _EMBY_GAP_FILL_PAUSE_EVENT.clear()
    _set_emby_gap_fill_scheduler_state(
        running=True,
        task_kind=str(state.get("task_kind") or ""),
        paused=False,
        pause_requested=False,
        last_status="running",
        last_message="正在从暂停位置继续执行...",
    )
    return True, "查漏任务已继续执行。"


def _start_emby_gap_item_background_task(
    *,
    series_id: str,
    title: str,
    season: int,
    missing_episodes: int = 0,
    missing_episode_numbers=None,
    year: str = "",
    trigger: str = "manual_item",
) -> None:
    sid = str(series_id or "").strip()
    show_title = str(title or "").strip()
    season_num = _coerce_season_int(season) or 0
    missing_numbers = _normalize_episode_numbers(missing_episode_numbers or [])
    miss_count = max(0, int(missing_episodes or 0))
    if miss_count <= 0 and missing_numbers:
        miss_count = len(missing_numbers)
    missing_episode_label = _format_emby_missing_episode_detail(missing_numbers, miss_count)
    show_year = str(year or "").strip()
    trigger_label = str(trigger or "manual_item").strip().lower() or "manual_item"
    season_label = f"S{season_num:02d}" if season_num > 0 else ""
    now_str = _format_scheduler_ts(time.time())

    current_state = get_emby_gap_fill_scheduler_state()
    running_message = f"后台执行中：提交 {show_title} {season_label} 补缺..." if show_title and season_label else "后台执行中：提交补缺..."
    _set_emby_gap_fill_scheduler_state(
        enabled=current_state.get("enabled", False),
        running=True,
        paused=False,
        pause_requested=False,
        task_kind="item",
        last_status="running",
        last_message=running_message,
        schedule_mode=current_state.get("schedule_mode", "interval"),
        next_run_at=current_state.get("next_run_at", "未启用"),
    )
    _append_emby_gap_fill_log([
        f"[{now_str}] [INFO] trigger={trigger_label} mode=item 后台单项补缺任务已启动 title={show_title} season={season_label} miss={miss_count} episodes={missing_episode_label or '-'}"
    ])

    def _worker() -> None:
        try:
            cfg = load_config()
            result = _submit_emby_gap_item(
                cfg,
                series_id=sid,
                title=show_title,
                season=season_num,
                missing_episodes=miss_count,
                missing_episode_numbers=missing_numbers,
                year=show_year,
                trigger=trigger_label,
            )
        except Exception as e:
            err_ts = _format_scheduler_ts(time.time())
            _append_emby_gap_fill_log([
                f"[{err_ts}] [ERROR] trigger={trigger_label} mode=item 后台单项补缺任务异常: {type(e).__name__}: {e}"
            ])
            result = {
                "ok": False,
                "status": "error",
                "message": f"后台单项补缺异常：{type(e).__name__}: {e}",
            }

        status = str((result or {}).get("status") or "error").strip().lower() or "error"
        message = str((result or {}).get("message") or "").strip() or "单项补缺执行完成"
        if status == "success":
            submitted_item = (result or {}).get("submitted_item") if isinstance((result or {}).get("submitted_item"), dict) else {}
            submit_sid = str(submitted_item.get("series_id") or sid).strip()
            submit_season = _coerce_season_int(submitted_item.get("season") or season_num) or 0
            removed_count = _remove_emby_gap_item_from_scheduler_state(submit_sid, submit_season)
            if removed_count > 0:
                message = f"{message}（已从缺失列表移除）"
        state_now = get_emby_gap_fill_scheduler_state()
        _set_emby_gap_fill_scheduler_state(
            last_run_at=_format_scheduler_ts(time.time()),
            last_status=status,
            last_message=message,
            schedule_mode=state_now.get("schedule_mode", "interval"),
            next_run_at=state_now.get("next_run_at", "未启用"),
            enabled=state_now.get("enabled", False),
            running=False,
            paused=False,
            pause_requested=False,
            task_kind="",
        )

    threading.Thread(
        target=_worker,
        name=f"emby-gap-item-{trigger_label}",
        daemon=True,
    ).start()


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


def _avdb_child_entry(config: dict, trigger: str, result_queue) -> None:
    """Run the memory-heavy AVdb request in a short-lived child process."""
    try:
        result = run_avdb_automation(
            config.get('avdb') if isinstance(config, dict) else {},
            state_file=AVDB_STATE_FILE,
            log_file=AVDB_LOG_FILE,
            proxies=_build_requests_proxies(config, 'service'),
            trigger=trigger,
        )
        result_queue.put(result)
    except Exception as exc:
        result_queue.put({
            'ok': False,
            'status': 'error',
            'message': f'AVdb 自动下载异常：{type(exc).__name__}: {exc}',
            'summary': {'checked': 0, 'matched': 0, 'submitted': 0, 'skipped': 0, 'failed': 1},
            'items': [],
        })


def _run_avdb_in_child_process(config: dict, trigger: str) -> dict:
    # Avoid fork() inside multi-threaded Flask/Gunicorn processes to prevent child deadlocks.
    context = multiprocessing.get_context('spawn')
    result_queue = context.Queue()
    process = context.Process(target=_avdb_child_entry, args=(config, trigger, result_queue), name='avdb-runner')
    process.start()
    try:
        # Drain IPC before joining: a full Queue pipe prevents the child's
        # feeder thread from exiting even when all downloads have finished.
        # Poll with a short timeout so an unexpected child crash fails fast
        # instead of blocking for the full 900s budget.
        deadline = time.monotonic() + 900
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError('AVdb child process timed out')
            try:
                return result_queue.get(timeout=min(0.5, remaining))
            except queue.Empty:
                if not process.is_alive():
                    try:
                        return result_queue.get_nowait()
                    except queue.Empty:
                        raise RuntimeError(f'AVdb child process exited unexpectedly (code={process.exitcode})')
    except Exception:
        return {
            'ok': False,
            'status': 'error',
            'message': 'AVdb 自动下载异常：子进程超时或未返回结果，已提交记录已保存',
            'summary': {'checked': 0, 'matched': 0, 'submitted': 0, 'skipped': 0, 'failed': 1},
            'items': [],
        }
    finally:
        process.join(2)
        if process.is_alive():
            process.terminate()
            process.join(10)
        result_queue.close()
        result_queue.join_thread()


def _execute_avdb_run(config: dict, trigger: str) -> dict:
    now_str = _format_scheduler_ts(time.time())
    _set_avdb_scheduler_state(running=True, last_status='running', last_message='正在查询 AVdb 资源...')
    try:
        result = _run_avdb_in_child_process(config, trigger)
    except Exception as exc:
        result = {
            'ok': False,
            'status': 'error',
            'message': f'AVdb 自动下载异常：{type(exc).__name__}: {exc}',
            'summary': {'checked': 0, 'matched': 0, 'submitted': 0, 'skipped': 0, 'failed': 1},
            'items': [],
        }
    summary = result.get('summary') if isinstance(result.get('summary'), dict) else {}
    # AVdb submits downloads asynchronously. Sweep configured local targets
    # after each run so completed RAR downloads are unpacked in place.
    rar_summary = {'scanned': 0, 'extracted': 0, 'failed': 0}
    avdb_cfg = config.get('avdb') if isinstance(config, dict) else {}
    for task in (normalize_avdb_config(avdb_cfg).get('tasks') or []):
        save_path = str(task.get('save_path') or '').strip()
        if not os.path.isabs(save_path) or not os.path.isdir(save_path):
            continue
        extracted = extract_rar_archives_in_directory(
            save_path,
            log=lambda line: append_avdb_log(AVDB_LOG_FILE, [f'[{now_str}] [INFO] {line}']),
        )
        for key in rar_summary:
            rar_summary[key] += int(extracted.get(key) or 0)
    if rar_summary['scanned']:
        append_avdb_log(AVDB_LOG_FILE, [
            f'[{now_str}] [INFO] RAR 处理 scanned={rar_summary["scanned"]} '
            f'extracted={rar_summary["extracted"]} failed={rar_summary["failed"]}'
        ])
        result['rar_summary'] = rar_summary
    result_status = str(result.get('status') or ('success' if result.get('ok') else 'error'))
    log_level = 'ERROR' if not result.get('ok') or result_status == 'error' else ('WARNING' if result_status == 'warning' else 'INFO')
    append_avdb_log(AVDB_LOG_FILE, [
        f"[{now_str}] [{log_level}] trigger={trigger} status={result_status} "
        f"checked={int(summary.get('checked') or 0)} matched={int(summary.get('matched') or 0)} "
        f"submitted={int(summary.get('submitted') or 0)} skipped={int(summary.get('skipped') or 0)} "
        f"failed={int(summary.get('failed') or 0)} message={str(result.get('message') or '-').replace(chr(10), ' ')}"
    ])
    _set_avdb_scheduler_state(
        running=False,
        last_run_at=now_str,
        last_status=result_status,
        last_message=str(result.get('message') or ''),
        last_summary={
            'checked': int(summary.get('checked') or 0),
            'matched': int(summary.get('matched') or 0),
            'submitted': int(summary.get('submitted') or 0),
            'skipped': int(summary.get('skipped') or 0),
            'failed': int(summary.get('failed') or 0),
        },
    )
    return result


def _start_avdb_background_task(trigger: str = 'manual') -> bool:
    if not _AVDB_RUN_LOCK.acquire(blocking=False):
        return False

    def runner():
        try:
            _execute_avdb_run(load_config(), trigger)
        finally:
            _AVDB_RUN_LOCK.release()

    threading.Thread(target=runner, name='avdb-manual-run', daemon=True).start()
    return True


def _avdb_scheduler_loop():
    next_run_ts = 0.0
    last_signature = None
    while not _AVDB_SCHEDULER_STOP_EVENT.is_set():
        config = load_config()
        avdb_cfg = normalize_avdb_config(config.get('avdb') if isinstance(config, dict) else {})
        enabled = bool(avdb_cfg.get('enabled'))
        interval_minutes = int(avdb_cfg.get('interval_minutes') or 30)
        signature = (
            enabled,
            interval_minutes,
            avdb_cfg.get('base_url'),
            bool(avdb_cfg.get('api_key')),
            json.dumps(avdb_cfg.get('tasks') or [], ensure_ascii=False, sort_keys=True),
        )
        if signature != last_signature:
            last_signature = signature
            next_run_ts = time.time() + 5 if enabled else 0

        if not enabled:
            _set_avdb_scheduler_state(enabled=False, running=False, next_run_at='未启用')
            _AVDB_SCHEDULER_STOP_EVENT.wait(2)
            continue

        now = time.time()
        if next_run_ts <= 0:
            next_run_ts = now + 5
        if now < next_run_ts:
            _set_avdb_scheduler_state(
                enabled=True,
                running=False,
                next_run_at=_format_scheduler_ts(next_run_ts),
            )
            _AVDB_SCHEDULER_STOP_EVENT.wait(min(5, max(1, int(next_run_ts - now))))
            continue

        if not _AVDB_RUN_LOCK.acquire(blocking=False):
            next_run_ts = time.time() + 10
            _AVDB_SCHEDULER_STOP_EVENT.wait(2)
            continue
        try:
            _execute_avdb_run(config, 'scheduler')
        finally:
            _AVDB_RUN_LOCK.release()
        next_run_ts = time.time() + interval_minutes * 60
        _set_avdb_scheduler_state(
            enabled=True,
            running=False,
            next_run_at=_format_scheduler_ts(next_run_ts),
        )

    _set_avdb_scheduler_state(running=False, next_run_at='已停止')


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


def _set_huangguo_short_drama_state(**kwargs):
    with _HUANGGUO_SHORT_DRAMA_SCHEDULER_LOCK:
        _HUANGGUO_SHORT_DRAMA_STATE.update(kwargs)


def get_huangguo_short_drama_state() -> dict:
    _ensure_huangguo_short_drama_scheduler_started()
    with _HUANGGUO_SHORT_DRAMA_SCHEDULER_LOCK:
        return copy.deepcopy(_HUANGGUO_SHORT_DRAMA_STATE)


def _get_huangguo_download_control(config_key: str) -> str:
    with _HUANGGUO_DOWNLOAD_CONTROL_LOCK:
        return _HUANGGUO_DOWNLOAD_CONTROL.get(config_key, "running")


def _set_huangguo_download_control(config_key: str, value: str) -> str:
    if value not in ("running", "paused", "stopped"):
        return _get_huangguo_download_control(config_key)
    with _HUANGGUO_DOWNLOAD_CONTROL_LOCK:
        _HUANGGUO_DOWNLOAD_CONTROL[config_key] = value
    return value


def _set_huangguo_progress(config_key: str, **kwargs) -> None:
    """Publish live Huangguo progress for the unified status endpoint."""
    state_lock = {
        "huangguo_short_drama": _HUANGGUO_SHORT_DRAMA_SCHEDULER_LOCK,
        "huangguo_ai_huanlian": _HUANGGUO_AI_HUANLIAN_SCHEDULER_LOCK,
        "huangguo_ai_mogai": _HUANGGUO_AI_MOGAI_SCHEDULER_LOCK,
    }.get(config_key, _HUANGGUO_SHORT_DRAMA_SCHEDULER_LOCK)
    state_obj = {
        "huangguo_short_drama": _HUANGGUO_SHORT_DRAMA_STATE,
        "huangguo_ai_huanlian": _HUANGGUO_AI_HUANLIAN_STATE,
        "huangguo_ai_mogai": _HUANGGUO_AI_MOGAI_STATE,
    }.get(config_key, _HUANGGUO_SHORT_DRAMA_STATE)
    with state_lock:
        progress = state_obj.setdefault("progress", {})
        progress.update(kwargs)
        progress["updated_at"] = _format_scheduler_ts(time.time())


def _set_huangguo_ai_huanlian_state(**kwargs):
    with _HUANGGUO_AI_HUANLIAN_SCHEDULER_LOCK:
        _HUANGGUO_AI_HUANLIAN_STATE.update(kwargs)


def get_huangguo_ai_huanlian_state() -> dict:
    _ensure_huangguo_ai_huanlian_scheduler_started()
    with _HUANGGUO_AI_HUANLIAN_SCHEDULER_LOCK:
        return copy.deepcopy(_HUANGGUO_AI_HUANLIAN_STATE)


def _set_huangguo_ai_mogai_state(**kwargs):
    with _HUANGGUO_AI_MOGAI_SCHEDULER_LOCK:
        _HUANGGUO_AI_MOGAI_STATE.update(kwargs)


def get_huangguo_ai_mogai_state() -> dict:
    _ensure_huangguo_ai_mogai_scheduler_started()
    with _HUANGGUO_AI_MOGAI_SCHEDULER_LOCK:
        return copy.deepcopy(_HUANGGUO_AI_MOGAI_STATE)


def _append_huangguo_short_drama_log(level: str, message: str, file_path: str = None, **fields) -> None:
    try:
        os.makedirs(LOG_DIR, exist_ok=True)
        suffix = " ".join(
            f"{key}={str(value).replace(chr(10), ' ')[:300]}"
            for key, value in fields.items()
            if value is not None and value != ""
        )
        line = f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [{str(level or 'INFO').upper()}] {message}"
        if suffix:
            line += f" {suffix}"
        with open(file_path or HUANGGUO_SHORT_DRAMA_LOG_FILE, "a", encoding="utf-8") as handle:
            handle.write(line + "\n")
        _trim_business_log_file_if_needed(file_path or HUANGGUO_SHORT_DRAMA_LOG_FILE)
    except Exception:
        pass


def _load_huangguo_short_drama_state(state_file: str = None) -> dict:
    default = {"downloaded": {}, "covers": {}, "updated_at": "", "generation": 0}
    try:
        with open(state_file or HUANGGUO_SHORT_DRAMA_STATE_FILE, "r", encoding="utf-8") as handle:
            raw = json.load(handle)
        if not isinstance(raw, dict):
            return default
        downloaded = raw.get("downloaded") if isinstance(raw.get("downloaded"), dict) else {}
        covers = raw.get("covers") if isinstance(raw.get("covers"), dict) else {}
        try:
            generation = max(0, int(raw.get("generation") or 0))
        except (TypeError, ValueError):
            generation = 0
        return {
            "downloaded": downloaded,
            "covers": covers,
            "updated_at": str(raw.get("updated_at") or ""),
            "generation": generation,
        }
    except (OSError, ValueError, TypeError):
        return default


def _save_huangguo_short_drama_state(state: dict, state_file: str = None) -> None:
    target = state_file or HUANGGUO_SHORT_DRAMA_STATE_FILE
    try:
        generation = max(0, int(state.get("generation") or 0))
    except (TypeError, ValueError):
        generation = 0
    # A cleanup increments generation.  If an older task attempts to save
    # afterwards, leave the newer on-disk state untouched.
    with _HUANGGUO_STATE_FILE_LOCK:
        disk_state = _load_huangguo_short_drama_state(state_file=target)
        try:
            disk_generation = max(0, int(disk_state.get("generation") or 0))
        except (TypeError, ValueError):
            disk_generation = 0
        if disk_generation > generation:
            return
        payload = {
            "downloaded": state.get("downloaded") if isinstance(state.get("downloaded"), dict) else {},
            "covers": state.get("covers") if isinstance(state.get("covers"), dict) else {},
            "updated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "generation": generation,
        }
        # Keep the state bounded while retaining the most recently completed URLs.
        entries = list(payload["downloaded"].items())
        if len(entries) > 20000:
            entries.sort(key=lambda pair: str((pair[1] or {}).get("finished_at") or ""), reverse=True)
            payload["downloaded"] = dict(entries[:20000])
        cover_entries = list(payload["covers"].items())
        if len(cover_entries) > 5000:
            cover_entries.sort(key=lambda pair: str((pair[1] or {}).get("finished_at") or ""), reverse=True)
            payload["covers"] = dict(cover_entries[:5000])
        _atomic_write_json(target, payload, indent=2)


def _huangguo_record_category_key(record: dict, cfg: dict = None) -> str:
    if not isinstance(record, dict):
        return ""
    category_key = _huangguo_category_key(record.get("category_url"))
    if category_key:
        return category_key
    category_key = str(record.get("category_key") or "").strip().lower()
    if category_key in HUANGGUO_CATEGORY_KEYS:
        return category_key
    path = str(record.get("path") or "").strip()
    if not path or not isinstance(cfg, dict):
        return ""
    category_paths = cfg.get("category_save_paths") or {}
    for key in HUANGGUO_CATEGORY_KEYS:
        raw_path = str(category_paths.get(key) or "").strip()
        if not raw_path:
            continue
        path_cfg = dict(cfg)
        path_cfg["save_path"] = raw_path
        root = _resolve_huangguo_save_path(path_cfg)
        try:
            if os.path.commonpath([os.path.abspath(path), root]) == root:
                return key
        except (OSError, ValueError):
            continue
    return ""


def _clear_huangguo_download_records(category_key: str, config: dict = None) -> int:
    category_key = str(category_key or "").strip().lower()
    valid_keys = {"duanju", "huanlian", "mogai", "manju", "all"}
    if category_key not in valid_keys:
        raise ValueError("无效的黄果内容类别")
    cfg = _normalize_huangguo_short_drama_config(
        (config or load_config()).get("huangguo_short_drama")
    )
    targets = [(HUANGGUO_SHORT_DRAMA_STATE_FILE, "")]
    # Clear records left by releases that used per-category state files too.
    if category_key in ("huanlian", "all"):
        targets.append((HUANGGUO_AI_HUANLIAN_STATE_FILE, "huanlian"))
    if category_key in ("mogai", "all"):
        targets.append((HUANGGUO_AI_MOGAI_STATE_FILE, "mogai"))
    removed = 0
    for state_file, legacy_category in targets:
        # Keep the complete read/filter/generation/write transaction locked so
        # a running task cannot save an older snapshot over a cleanup.
        with _HUANGGUO_STATE_FILE_LOCK:
            state = _load_huangguo_short_drama_state(state_file=state_file)
            downloaded = state.get("downloaded") if isinstance(state.get("downloaded"), dict) else {}
            kept = {}
            for url, record in downloaded.items():
                record_category = legacy_category or _huangguo_record_category_key(record, cfg)
                if category_key == "all" or record_category == category_key:
                    removed += 1
                    continue
                kept[url] = record
            state["downloaded"] = kept
            try:
                state["generation"] = max(0, int(state.get("generation") or 0)) + 1
            except (TypeError, ValueError):
                state["generation"] = 1
            # Incrementing even when no record matched invalidates snapshots
            # held by tasks that were already in progress.
            _save_huangguo_short_drama_state(state, state_file=state_file)
    label = {**HUANGGUO_CATEGORY_LABELS, "all": "全部黄果内容"}[category_key]
    _append_huangguo_short_drama_log(
        "INFO", "黄果下载记录已清除", category=label, count=removed
    )
    return removed


def _resolve_huangguo_save_path(cfg: dict) -> str:
    raw = str((cfg or {}).get("save_path") or "").strip()
    if not raw:
        raw = os.path.join("downloads", "黄果短剧")
    expanded = os.path.expanduser(raw)
    if not os.path.isabs(expanded):
        expanded = os.path.join(ROOT_DIR, expanded)
    return os.path.abspath(expanded)


def _huangguo_category_key(value: str) -> str:
    text = str(value or "").lower()
    if "ai-huanlian" in text:
        return "huanlian"
    if "ai-mogai" in text:
        return "mogai"
    if "ai-manju" in text:
        return "manju"
    if "ai-duanju" in text:
        return "duanju"
    return ""


def _resolve_huangguo_episode_save_path(cfg: dict, episode) -> str:
    source_key = _huangguo_category_key(getattr(episode, "category_url", ""))
    category_paths = cfg.get("category_save_paths") if isinstance(cfg, dict) else None
    selected = str(category_paths.get(source_key) or "").strip() if source_key and isinstance(category_paths, dict) else ""
    if selected:
        path_cfg = dict(cfg)
        path_cfg["save_path"] = selected
        return _resolve_huangguo_save_path(path_cfg)
    return _resolve_huangguo_save_path(cfg)


def _resolve_huangguo_series_save_path(root_path: str, episode) -> str:
    """Create one readable subdirectory per series beneath the configured root."""
    series_title = _get_downloader()._sanitize_filename_component(
        getattr(episode, "series_title", "") or "黄果短剧", max_len=100
    ) or "黄果短剧"
    return os.path.join(os.path.abspath(root_path), series_title)


def _huangguo_emby_compare_config(config: dict, cfg: dict) -> dict:
    """Resolve the Emby settings used by Huangguo library reconciliation."""
    if not bool((cfg or {}).get("emby_compare_enabled", True)):
        return {"enabled": False, "reason": "配置已关闭 Emby 库校对"}
    root = config if isinstance(config, dict) else {}
    drama_cfg = root.get("drama_calendar") if isinstance(root.get("drama_calendar"), dict) else {}
    emby_cfg = drama_cfg.get("emby_gap_fill") if isinstance(drama_cfg.get("emby_gap_fill"), dict) else {}
    base_url = str(emby_cfg.get("base_url") or "").strip().rstrip("/")
    api_key = str(emby_cfg.get("api_key") or "").strip()
    if not base_url or not api_key:
        return {"enabled": False, "reason": "未配置 Emby 地址或 API Key"}
    # Huangguo must be isolated from the general Emby gap-fill libraries.
    # An empty value is intentionally not allowed to fall back, otherwise a
    # title in another library could suppress a needed Huangguo download.
    library_ids = _parse_emby_library_ids((cfg or {}).get("emby_library_ids"))
    if not library_ids:
        return {"enabled": False, "reason": "未设置黄果独立 Emby 媒体库 ID"}
    user_id, user_error = _emby_resolve_user_id(
        base_url, api_key, emby_cfg.get("user_id") or "", timeout=12
    )
    if not user_id:
        return {
            "enabled": True,
            "available": False,
            "reason": user_error or "无法解析 Emby 用户",
        }
    return {
        "enabled": True,
        "available": True,
        "base_url": base_url,
        "api_key": api_key,
        "user_id": user_id,
        "library_ids": library_ids,
    }


def _huangguo_fetch_emby_inventory(
    config: dict,
    cfg: dict,
    episodes: Optional[list],
    *,
    log_file: str = None,
    task_label: str = "黄果短剧",
) -> dict:
    """Build a per-title Emby inventory for the current Huangguo batch.

    Each title is deliberately tracked as ``present``, ``missing`` or
    ``unknown``.  An Emby request failure must never turn into a false
    "already downloaded" result; unknown titles therefore fall back to the
    local state/path checks in the scheduler.
    """
    if episodes is None:
        return _huangguo_fetch_full_emby_inventory(
            config, cfg, log_file=log_file, task_label=task_label
        )
    settings = _huangguo_emby_compare_config(config, cfg)
    inventory = {
        "enabled": bool(settings.get("enabled")),
        "available": bool(settings.get("available")),
        "titles": {},
        "error": str(settings.get("reason") or ""),
    }
    if not settings.get("enabled") or not settings.get("available"):
        if settings.get("reason"):
            _append_huangguo_short_drama_log(
                "INFO", f"{task_label}跳过 Emby 库校对", file_path=log_file,
                reason=settings.get("reason"),
            )
        return inventory

    title_items = {}
    for episode in episodes or []:
        title = str(
            getattr(episode, "series_title", "")
            or getattr(episode, "title", "")
            or ""
        ).strip()
        title_key = _normalize_title_for_match(title)
        if title and title_key:
            title_items.setdefault(title_key, title)
    if not title_items:
        return inventory

    def fetch_title(title_key: str, title: str) -> tuple[str, dict]:
        base_params = {
            "Recursive": "true",
            "SearchTerm": title,
            "IncludeItemTypes": "Series,Movie,Video,Episode",
            "Fields": "Name,OriginalTitle,SeriesName,SeriesId,ParentIndexNumber,IndexNumber,LocationType,IsMissing,Path",
            "Limit": "50",
        }
        rows = []
        query_errors = []
        for library_id in settings.get("library_ids") or []:
            params = dict(base_params)
            params["ParentId"] = str(library_id)
            ok, payload, err = _emby_request_json(
                settings["base_url"], settings["api_key"],
                "/Items",
                params=params,
                timeout=25,
            )
            if not ok or not isinstance(payload, dict):
                query_errors.append(f"库 {library_id}: {err or 'Emby 查询失败'}")
                continue
            page_rows = payload.get("Items")
            if not isinstance(page_rows, list):
                query_errors.append(f"库 {library_id}: Emby 媒体列表格式异常")
                continue
            rows.extend(page_rows)

        exact_rows = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            candidate_names = {
                _normalize_title_for_match(row.get("Name") or ""),
                _normalize_title_for_match(row.get("OriginalTitle") or ""),
                _normalize_title_for_match(row.get("SeriesName") or ""),
            }
            if title_key in candidate_names:
                exact_rows.append(row)

        present_episodes = set()
        episode_paths = {}
        movie_path = ""
        has_movie = False
        matched_series_ids = set()
        for row in exact_rows:
            item_type = str(row.get("Type") or "").strip().lower()
            if item_type == "series":
                series_id = str(row.get("Id") or "").strip()
                if series_id:
                    matched_series_ids.add(series_id)
            elif item_type in {"movie", "video"}:
                has_movie = True
                if not movie_path:
                    movie_path = str(row.get("Path") or "")
            elif item_type == "episode":
                series_name_key = _normalize_title_for_match(row.get("SeriesName") or "")
                if series_name_key == title_key and not _huangguo_emby_item_is_missing(row):
                    number = _coerce_episode_int(row.get("IndexNumber"))
                    if not number:
                        number = _extract_episode_index_from_name(str(row.get("Name") or ""))
                    if number:
                        present_episodes.add(number)
                        if number not in episode_paths or not episode_paths.get(number):
                            episode_paths[number] = str(row.get("Path") or "")

        episode_errors = []
        for series_id in sorted(matched_series_ids):
            series_rows, series_error = _emby_fetch_episode_items(
                settings["base_url"], settings["api_key"], settings["user_id"], series_id
            )
            if series_error:
                episode_errors.append(series_error)
                continue
            for row in series_rows or []:
                if not isinstance(row, dict) or _huangguo_emby_item_is_missing(row):
                    continue
                number = _coerce_episode_int(row.get("IndexNumber"))
                if not number:
                    number = _extract_episode_index_from_name(str(row.get("Name") or ""))
                if number:
                    present_episodes.add(number)
                    if number not in episode_paths or not episode_paths.get(number):
                        episode_paths[number] = str(row.get("Path") or "")

        if episode_errors:
            # We found the Series row but could not prove which episodes are
            # physically present.  Treat this title as unknown so a transient
            # Emby API error never becomes a false "already in library" skip.
            return title_key, {"status": "unknown", "error": "; ".join(episode_errors[:2])}
        if query_errors and not exact_rows:
            # A failed isolated-library request cannot prove that a title is
            # absent.  Keep it unknown so a transient/invalid library ID does
            # not suppress a retry through the local state fallback.
            return title_key, {"status": "unknown", "error": "; ".join(query_errors[:2])}
        return title_key, {
            "status": "present" if (present_episodes or has_movie) else "missing",
            "episodes": present_episodes,
            "episode_paths": episode_paths,
            "movie_path": movie_path,
            "movie": has_movie,
            "error": "; ".join(query_errors[:2]),
        }

    with ThreadPoolExecutor(max_workers=min(6, len(title_items))) as executor:
        future_map = {
            executor.submit(fetch_title, title_key, title): title_key
            for title_key, title in title_items.items()
        }
        for future in as_completed(future_map):
            title_key = future_map[future]
            try:
                returned_key, entry = future.result()
            except Exception as exc:
                returned_key, entry = title_key, {"status": "unknown", "error": f"{type(exc).__name__}: {exc}"}
            inventory["titles"][returned_key] = entry

    known = sum(1 for item in inventory["titles"].values() if item.get("status") != "unknown")
    inventory["available"] = bool(known or not inventory["titles"])
    if any(item.get("error") for item in inventory["titles"].values()):
        inventory["error"] = "; ".join(
            str(item.get("error") or "")
            for item in inventory["titles"].values()
            if item.get("error")
        )[:500]
    _append_huangguo_short_drama_log(
        "INFO", f"{task_label} Emby 库校对完成", file_path=log_file,
        titles=len(inventory["titles"]), known=known,
        present=sum(1 for item in inventory["titles"].values() if item.get("status") == "present"),
        missing=sum(1 for item in inventory["titles"].values() if item.get("status") == "missing"),
        unknown=sum(1 for item in inventory["titles"].values() if item.get("status") == "unknown"),
    )
    return inventory


def _huangguo_fetch_full_emby_inventory(
    config: dict,
    cfg: dict,
    *,
    log_file: str = None,
    task_label: str = "黄果短剧",
) -> dict:
    """Read the selected Emby libraries once before crawling Huangguo.

    A complete snapshot lets the task compare discovered source items locally.
    If one selected library cannot be read completely, titles found in the
    successful portion remain safe to skip, while absent titles are unknown.
    """
    settings = _huangguo_emby_compare_config(config, cfg)
    inventory = {
        "enabled": bool(settings.get("enabled")),
        "available": bool(settings.get("available")),
        "complete": False,
        "titles": {},
        "error": str(settings.get("reason") or ""),
        "media_items": 0,
    }
    if not settings.get("enabled") or not settings.get("available"):
        if settings.get("reason"):
            _append_huangguo_short_drama_log(
                "INFO", f"{task_label}跳过 Emby 独立库读取", file_path=log_file,
                reason=settings.get("reason"),
            )
        return inventory

    library_ids = [str(value) for value in settings.get("library_ids") or [] if str(value).strip()]
    _append_huangguo_short_drama_log(
        "INFO", f"{task_label}开始读取 Emby 独立媒体库", file_path=log_file,
        library_ids=",".join(library_ids),
    )
    # IDs from /Library/MediaFolders can represent CollectionFolder roots.
    # Emby returns zero rows for those roots through /Users/{id}/Items with
    # ParentId, while the server library endpoint returns their real contents.
    user_path = "/Items"
    page_size = 500

    def fetch_library(library_id: str) -> tuple[list, str]:
        rows = []
        seen_ids = set()
        start_index = 0
        last_signature = None
        for _page in range(600):
            params = {
                "ParentId": library_id,
                "Recursive": "true",
                "IncludeItemTypes": "Movie,Video,Episode",
                "Fields": "Name,OriginalTitle,SeriesName,SeriesId,ParentIndexNumber,IndexNumber,LocationType,IsMissing,Path",
                "SortBy": "SortName",
                "SortOrder": "Ascending",
                "Limit": str(page_size),
                "StartIndex": str(start_index),
            }
            ok, payload, err = _emby_request_json(
                settings["base_url"], settings["api_key"], user_path,
                params=params, timeout=30,
            )
            if not ok or not isinstance(payload, dict):
                return rows, err or "Emby 媒体列表查询失败"
            page_rows = payload.get("Items")
            if not isinstance(page_rows, list):
                return rows, "Emby 媒体列表格式异常"
            if not page_rows:
                return rows, ""
            signature = (
                len(page_rows),
                str((page_rows[0] or {}).get("Id") or "") if isinstance(page_rows[0], dict) else "",
                str((page_rows[-1] or {}).get("Id") or "") if isinstance(page_rows[-1], dict) else "",
            )
            if signature == last_signature:
                return rows, "Emby 媒体列表分页重复"
            last_signature = signature
            for row in page_rows:
                if not isinstance(row, dict):
                    continue
                item_id = str(row.get("Id") or "").strip()
                if item_id and item_id in seen_ids:
                    continue
                if item_id:
                    seen_ids.add(item_id)
                rows.append(row)
            start_index += len(page_rows)
            try:
                total = max(0, int(payload.get("TotalRecordCount") or 0))
            except (TypeError, ValueError):
                total = 0
            if len(page_rows) < page_size or (total and start_index >= total):
                return rows, ""
        return rows, "Emby 媒体列表分页超过安全上限"

    library_results = []
    with ThreadPoolExecutor(max_workers=min(6, max(1, len(library_ids)))) as executor:
        future_map = {
            executor.submit(fetch_library, library_id): library_id
            for library_id in library_ids
        }
        for future in as_completed(future_map):
            library_id = future_map[future]
            try:
                rows, err = future.result()
            except Exception as exc:
                rows, err = [], f"{type(exc).__name__}: {exc}"
            library_results.append((library_id, rows, err))

    errors = []
    episode_name_re = re.compile(
        r"^(?P<title>.+?)\s*(?:[-–—_]\s*)?第\s*0*(?P<number>\d{1,4})\s*集"
        r"(?:\s*\[[^\]]+\])?\s*$",
        re.IGNORECASE,
    )

    def title_entry(raw_title) -> tuple[str, dict]:
        title_key = _normalize_title_for_match(str(raw_title or ""))
        if not title_key:
            return "", {}
        entry = inventory["titles"].setdefault(
            title_key,
            {"status": "present", "episodes": set(), "episode_paths": {}, "movie_path": "", "movie": False, "error": ""},
        )
        return title_key, entry

    def add_movie_like_title(raw_title: str, *, episode_number: int = 0, path: str = "") -> None:
        """Index a movie/video title, including our readable episode suffix."""
        text = str(raw_title or "").strip()
        if not text:
            return
        # Path fields can be used as a fallback by Emby installations that
        # expose the filename as Name.  Never include the extension itself in
        # the title key.
        if "/" in text or "\\" in text:
            text = os.path.splitext(os.path.basename(text.replace("\\", "/")))[0]
        else:
            text = re.sub(r"\.(?:mp4|mkv|avi|mov|webm)$", "", text, flags=re.IGNORECASE)
        match = episode_name_re.match(text)
        if match:
            base_title = str(match.group("title") or "").strip(" -_")
            try:
                number = max(1, int(match.group("number") or 0))
            except (TypeError, ValueError):
                number = 0
            if base_title:
                _title_key, entry = title_entry(base_title)
                if entry:
                    entry["movie"] = True
                    if path and not entry.get("movie_path"):
                        entry["movie_path"] = path
                    if number:
                        entry["episodes"].add(number)
                        if path and not entry["episode_paths"].get(number):
                            entry["episode_paths"][number] = path
                return
        _title_key, entry = title_entry(text)
        if entry:
            entry["movie"] = True
            if path and not entry.get("movie_path"):
                entry["movie_path"] = path
            if episode_number:
                number = max(1, int(episode_number))
                entry["episodes"].add(number)
                if path and not entry["episode_paths"].get(number):
                    entry["episode_paths"][number] = path

    for library_id, rows, err in library_results:
        if err:
            errors.append(f"库 {library_id}: {err}")
        for row in rows:
            if _huangguo_emby_item_is_missing(row):
                continue
            inventory["media_items"] += 1
            item_type = str(row.get("Type") or "").strip().lower()
            if item_type == "episode":
                series_key, series_entry = title_entry(row.get("SeriesName"))
                number = _coerce_episode_int(row.get("IndexNumber"))
                if not number:
                    number = _extract_episode_index_from_name(str(row.get("Name") or ""))
                row_path = str(row.get("Path") or "")
                if series_entry and number:
                    series_entry["episodes"].add(number)
                    if row_path and not series_entry["episode_paths"].get(number):
                        series_entry["episode_paths"][number] = row_path
                if not series_key:
                    add_movie_like_title(row.get("Name"), episode_number=number, path=row_path)
                # An AI clip can be classified as an Episode whose own Name
                # is the Huangguo item title, so index that exact title too.
                for own_title in (row.get("Name"), row.get("OriginalTitle")):
                    own_key = _normalize_title_for_match(str(own_title or ""))
                    if own_key and own_key != series_key:
                        add_movie_like_title(own_title, episode_number=number, path=row_path)
            elif item_type in {"movie", "video"}:
                for raw_title in (row.get("Name"), row.get("OriginalTitle")):
                    add_movie_like_title(raw_title, path=str(row.get("Path") or ""))
                # Some Emby metadata providers expose only Path after a file
                # was renamed by the monitor.  A readable parent folder still
                # carries the original series title and episode suffix.
                path_text = str(row.get("Path") or "").strip()
                if path_text:
                    path_name = os.path.basename(path_text.replace("\\", "/"))
                    path_match = episode_name_re.match(os.path.splitext(path_name)[0])
                    parent_name = os.path.basename(os.path.dirname(path_text.replace("\\", "/").rstrip("/")))
                    if path_match and parent_name:
                        try:
                            path_number = max(1, int(path_match.group("number") or 0))
                        except (TypeError, ValueError):
                            path_number = 0
                        _parent_key, parent_entry = title_entry(parent_name)
                        if parent_entry:
                            parent_entry["movie"] = True
                            if path_text and not parent_entry.get("movie_path"):
                                parent_entry["movie_path"] = path_text
                            if path_number:
                                parent_entry["episodes"].add(path_number)
                                if path_text and not parent_entry["episode_paths"].get(path_number):
                                    parent_entry["episode_paths"][path_number] = path_text

    inventory["complete"] = not errors
    inventory["available"] = True
    inventory["error"] = "; ".join(errors[:3])
    _append_huangguo_short_drama_log(
        "INFO" if not errors else "WARN",
        f"{task_label} Emby 独立媒体库读取完成", file_path=log_file,
        library_ids=",".join(library_ids), media_items=inventory["media_items"],
        titles=len(inventory["titles"]), complete=inventory["complete"],
        error=inventory["error"],
    )
    return inventory


def _huangguo_emby_item_is_missing(item: dict) -> bool:
    if not isinstance(item, dict):
        return True
    return bool(
        item.get("IsMissing") is True
        or str(item.get("LocationType") or "").strip().lower() in ("virtual", "missing")
    )


def _huangguo_emby_presence(inventory: dict, episode) -> str:
    """Return ``present``, ``missing`` or ``unknown`` for one Huangguo item."""
    if not isinstance(inventory, dict) or not inventory.get("enabled"):
        return "unknown"
    title = str(getattr(episode, "series_title", "") or getattr(episode, "title", "") or "").strip()
    title_key = _normalize_title_for_match(title)
    entry = (inventory.get("titles") or {}).get(title_key) if title_key else None
    if not isinstance(entry, dict):
        if not inventory.get("available") or inventory.get("complete", True) is False:
            return "unknown"
        return "missing"
    status = str(entry.get("status") or "unknown")
    if status == "unknown":
        return "unknown"
    category_key = _huangguo_category_key(getattr(episode, "category_url", ""))
    is_series = category_key in ("", "duanju")
    if not is_series:
        # Depending on library metadata, a single AI clip may be classified
        # as Movie, Video, or an Episode under a generated Series.  Any
        # physically present exact-title item is sufficient for dedupe.
        return "present" if (entry.get("movie") or entry.get("episodes")) else "missing"
    try:
        number = max(1, int(getattr(episode, "episode_number", 0) or 0))
    except (TypeError, ValueError):
        number = 1
    return "present" if number in (entry.get("episodes") or set()) else "missing"


def _huangguo_download_lock_path(series_save_path: str) -> str:
    """Hidden marker preventing directory organizers from moving a live job."""
    return os.path.join(os.path.abspath(series_save_path), ".huangguo-downloading.part")


def _huangguo_video_missing_marker_path(series_save_path: str) -> str:
    """Marker that keeps a poster-only failed item out of file synchronization."""
    return os.path.join(os.path.abspath(series_save_path), ".huangguo-video-missing")


HUANGGUO_STALE_MARKER_SECONDS = 30 * 60

_HUANGGUO_ORPHAN_FRAG_RE = re.compile(r"^(?P<base>.+)\.part-frag\d+(?:\.part)?$", re.IGNORECASE)


def _cleanup_stale_huangguo_markers(cfg: dict, *, max_age_seconds: int = HUANGGUO_STALE_MARKER_SECONDS) -> int:
    """Remove orphaned Huangguo lock markers from an earlier interrupted run.

    A marker is only removed when it is old and its series directory contains
    no real video/temp file.  This keeps an active yt-dlp download protected
    while allowing a restarted scheduler to recover empty folders left by a
    killed worker.
    """
    roots = []
    category_paths = cfg.get("category_save_paths") if isinstance(cfg, dict) else None
    if isinstance(category_paths, dict):
        roots.extend(str(value or "").strip() for value in category_paths.values())
    roots.append(str((cfg or {}).get("save_path") or "").strip())
    removed = 0
    seen_roots = set()
    cutoff = time.time() - max(60, int(max_age_seconds or HUANGGUO_STALE_MARKER_SECONDS))
    for raw_root in roots:
        if not raw_root:
            continue
        try:
            root = os.path.abspath(_resolve_huangguo_save_path({**dict(cfg), "save_path": raw_root}))
        except Exception:
            continue
        if root in seen_roots or not os.path.isdir(root):
            continue
        seen_roots.add(root)
        for current_root, _dirs, files in os.walk(root):
            if ".huangguo-downloading.part" not in files:
                continue
            marker = os.path.join(current_root, ".huangguo-downloading.part")
            try:
                if os.path.getmtime(marker) > cutoff:
                    continue
                # Posters/NFO files are not active downloads.  Only a real
                # downloader temp file should keep an old marker protected.
                real_files = [name for name in files if name != ".huangguo-downloading.part"]
                # Orphaned yt-dlp fragment temps (final file already exists)
                # are deleted on sight instead of protecting the marker.
                for name in real_files:
                    if _HUANGGUO_ORPHAN_FRAG_RE.match(name) and os.path.isfile(
                        os.path.join(current_root, _HUANGGUO_ORPHAN_FRAG_RE.match(name).group("base"))
                    ):
                        try:
                            os.remove(os.path.join(current_root, name))
                        except OSError:
                            pass
                real_files = [name for name in real_files if os.path.isfile(os.path.join(current_root, name))]
                if any(name.lower().endswith((".part", ".ytdl", ".download", ".crdownload", ".aria2")) for name in real_files):
                    continue
                os.remove(marker)
                removed += 1
            except OSError:
                continue
    return removed


def _huangguo_progress_callback(config_key: str):
    """Build a yt-dlp progress hook that feeds the status API."""
    def callback(payload):
        if not isinstance(payload, dict):
            return
        status = str(payload.get("status") or "").lower()
        if status not in {"downloading", "finished"}:
            return
        percent = 0.0
        raw_percent = str(payload.get("_percent_str") or "").replace("%", "").strip()
        try:
            percent = max(0.0, min(100.0, float(raw_percent)))
        except (TypeError, ValueError):
            if status == "finished":
                percent = 100.0
        def _as_bytes(value):
            try:
                return max(0, int(float(value or 0)))
            except (TypeError, ValueError):
                return 0

        downloaded_bytes = _as_bytes(payload.get("downloaded_bytes"))
        total_bytes = _as_bytes(payload.get("total_bytes") or payload.get("total_bytes_estimate"))
        _set_huangguo_progress(
            config_key,
            current_percent=percent,
            downloaded_bytes=downloaded_bytes,
            total_bytes=total_bytes,
            speed=str(payload.get("_speed_str") or "").strip(),
            eta=str(payload.get("_eta_str") or "").strip(),
        )
    return callback


def _ensure_huangguo_tvshow_nfo(
    series_save_path: str,
    series_title: str,
    *,
    root_save_path: str = None,
) -> str:
    """Create a minimal Emby marker, never at the configured root directory.

    The root guard is kept here rather than only at the call sites because a
    live task refreshes save paths while it runs.  It also protects against a
    malformed/missing series title or a future path resolver regression.
    """
    series_dir = os.path.realpath(os.path.abspath(str(series_save_path or "")))
    if root_save_path:
        root_dir = os.path.realpath(os.path.abspath(str(root_save_path)))
        if os.path.normcase(series_dir) == os.path.normcase(root_dir):
            return ""
    target = os.path.join(series_dir, "tvshow.nfo")
    if os.path.isfile(target):
        return target
    title = str(series_title or "黄果短剧").strip() or "黄果短剧"
    escaped_title = html.escape(title, quote=False)
    payload = (
        '<?xml version="1.0" encoding="utf-8" standalone="yes"?>\n'
        '<tvshow>\n'
        f'  <title>{escaped_title}</title>\n'
        f'  <sorttitle>{escaped_title}</sorttitle>\n'
        '</tvshow>\n'
    )
    temp = target + f".tmp.{os.getpid()}"
    try:
        with open(temp, "w", encoding="utf-8") as handle:
            handle.write(payload)
        os.replace(temp, target)
    except OSError:
        try:
            if os.path.exists(temp):
                os.remove(temp)
        except OSError:
            pass
    return target if os.path.isfile(target) else ""


def _huangguo_output_template(
    save_path: str,
    episode,
    *,
    strip_site_id: bool = True,
    include_episode: bool = True,
) -> str:
    """Return a stable, readable yt-dlp template for one Huangguo episode."""
    title = _get_downloader()._sanitize_filename_component(
        getattr(episode, "series_title", "") or getattr(episode, "title", "") or "黄果短剧",
        max_len=100,
    ) or "黄果短剧"
    try:
        number = max(1, int(getattr(episode, "episode_number", 0) or 0))
    except (TypeError, ValueError):
        number = 1
    # All Huangguo categories use clean names without site IDs. AI短剧 keeps
    # the episode number; AI换脸/魔改 are single-video items and omit it.
    suffix = "" if strip_site_id else " [%(id)s]"
    episode_suffix = f" - 第{number:02d}集" if include_episode else ""
    return os.path.join(save_path, f"{title}{episode_suffix}{suffix}.%(ext)s")


def _rename_huangguo_download_if_needed(
    path: str,
    save_path: str,
    episode,
    *,
    strip_site_id: bool = True,
    include_episode: bool = True,
) -> str:
    """Migrate files created by older releases to the readable naming scheme."""
    source = os.path.abspath(str(path or "")) if path else ""
    if not source or not os.path.isfile(source):
        return source
    extension = os.path.splitext(source)[1] or ".mp4"
    # Existing names may include the yt-dlp id; preserve it when available.
    match = re.search(r"\[([^\]]+)\]", os.path.basename(source))
    suffix = f" [{match.group(1)}]" if match and not strip_site_id else ""
    title = _get_downloader()._sanitize_filename_component(
        getattr(episode, "series_title", "") or "黄果短剧", max_len=100
    ) or "黄果短剧"
    try:
        number = max(1, int(getattr(episode, "episode_number", 0) or 0))
    except (TypeError, ValueError):
        number = 1
    episode_suffix = f" - 第{number:02d}集" if include_episode else ""
    target = os.path.join(save_path, f"{title}{episode_suffix}{suffix}{extension}")
    if os.path.abspath(target) == source:
        return source
    if os.path.exists(target):
        target = _get_downloader()._unique_path(target)
    try:
        os.replace(source, target)
        return target
    except OSError:
        return source


def _download_huangguo_series_cover(config: dict, episode, series_save_path: str, state: dict) -> tuple[bool, str]:
    """Download a detail-page cover as ``poster.jpg`` for Emby sidecar use."""
    cover_url = str(getattr(episode, "cover_url", "") or "").strip()
    if not cover_url:
        return False, "详情页没有封面地址"
    covers = state.setdefault("covers", {})
    series_key = str(getattr(episode, "series_id", "") or "").strip()
    target = os.path.join(series_save_path, "poster.jpg")
    existing = covers.get(series_key) if series_key else None
    if isinstance(existing, dict) and existing.get("path") and os.path.isfile(str(existing.get("path"))):
        existing_path = os.path.abspath(str(existing.get("path")))
        if existing_path != os.path.abspath(target) and not os.path.exists(target):
            try:
                os.replace(existing_path, target)
                existing_path = os.path.abspath(target)
            except OSError:
                pass
        return True, existing_path
    if os.path.isfile(target) and os.path.getsize(target) > 1024:
        if series_key:
            covers[series_key] = {
                "path": os.path.abspath(target),
                "url": cover_url,
                "finished_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            }
        return True, target

    try:
        response = _requests_get(
            cover_url,
            config=config,
            proxy_scope="downloader",
            headers={
                "Referer": str(getattr(episode, "url", "") or ""),
                "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/122 Safari/537.36",
                "Accept": "image/avif,image/webp,image/apng,image/*,*/*;q=0.8",
            },
            timeout=30,
        )
        status = int(getattr(response, "status_code", 0) or 0)
        content = bytes(getattr(response, "content", b"") or b"")
        if status >= 400 or len(content) < 256:
            return False, f"封面请求失败：HTTP {status} / {len(content)} bytes"
        if len(content) > 12 * 1024 * 1024:
            return False, f"封面文件过大：{len(content)} bytes"
        decoded_content = decrypt_cover_bytes(content)
        from PIL import Image
        tmp_path = target + f".tmp.{os.getpid()}"
        with Image.open(io.BytesIO(decoded_content)) as image:
            image.convert("RGB").save(tmp_path, format="JPEG", quality=95, optimize=True)
        if os.path.getsize(tmp_path) < 256:
            raise ValueError("转换后的封面过小")
        os.replace(tmp_path, target)
        if series_key:
            covers[series_key] = {
                "path": os.path.abspath(target),
                "url": cover_url,
                "finished_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            }
        return True, target
    except Exception as exc:
        try:
            if os.path.exists(target + f".tmp.{os.getpid()}"):
                os.remove(target + f".tmp.{os.getpid()}")
        except Exception:
            pass
        return False, f"封面下载失败：{type(exc).__name__}: {exc}"


def _huangguo_category_label(category_url: str, fallback: str = "黄果短剧") -> str:
    value = str(category_url or "").lower()
    if "ai-huanlian" in value:
        return "黄果AI换脸"
    if "ai-mogai" in value:
        return "黄果AI魔改"
    if "ai-manju" in value:
        return "黄果AI成人漫剧"
    return fallback


def _fetch_huangguo_short_drama_episodes(
    config: dict,
    cfg: dict,
    *,
    log_file: str = None,
    task_label: str = "黄果短剧",
    known_series_lookup=None,
) -> tuple[list, int, int, str]:
    from app.services.huangguo_service import fetch_huangguo_short_drama_episodes
    return fetch_huangguo_short_drama_episodes(
        sys.modules[__name__], config, cfg,
        log_file=log_file, task_label=task_label, known_series_lookup=known_series_lookup,
    )


def _run_huangguo_short_drama_once(
    config: dict,
    *,
    state_file: str = None,
    log_file: str = None,
    task_label: str = "黄果短剧",
    config_key: str = "huangguo_short_drama",
) -> dict:
    from app.services.huangguo_service import run_huangguo_short_drama_once
    return run_huangguo_short_drama_once(
        sys.modules[__name__], config,
        state_file=state_file, log_file=log_file, task_label=task_label, config_key=config_key,
    )


def _huangguo_category_selected(config: dict, category_key: str) -> bool:
    """Whether a column is enabled in the unified Huangguo column selection."""
    unified_cfg = _normalize_huangguo_short_drama_config((config or {}).get("huangguo_short_drama"))
    return category_key in (unified_cfg.get("enabled_categories") or HUANGGUO_CATEGORY_KEYS)


def _huangguo_category_selection_guard(config: dict, category_key: str, log_file: str) -> dict:
    """Skip a legacy single-column task whose column was turned off."""
    if _huangguo_category_selected(config, category_key):
        return {}
    label = HUANGGUO_CATEGORY_LABELS.get(category_key, category_key)
    message = f"{label}栏目已在「黄果内容」未被勾选，本次任务跳过"
    _append_huangguo_short_drama_log("WARN", message, file_path=log_file)
    return {
        "pages": 0, "series": 0, "discovered": 0, "candidates": 0,
        "downloaded": 0, "skipped": 0, "failed": 0, "message": message,
    }


def _run_huangguo_ai_huanlian_once(config: dict) -> dict:
    guarded = _huangguo_category_selection_guard(
        config, "huanlian", HUANGGUO_AI_HUANLIAN_LOG_FILE
    )
    if guarded:
        return guarded
    return _run_huangguo_short_drama_once(
        config,
        state_file=HUANGGUO_AI_HUANLIAN_STATE_FILE,
        log_file=HUANGGUO_AI_HUANLIAN_LOG_FILE,
        task_label="黄果AI换脸",
        config_key="huangguo_ai_huanlian",
    )


def _run_huangguo_ai_mogai_once(config: dict) -> dict:
    guarded = _huangguo_category_selection_guard(
        config, "mogai", HUANGGUO_AI_MOGAI_LOG_FILE
    )
    if guarded:
        return guarded
    return _run_huangguo_short_drama_once(
        config,
        state_file=HUANGGUO_AI_MOGAI_STATE_FILE,
        log_file=HUANGGUO_AI_MOGAI_LOG_FILE,
        task_label="黄果AI魔改",
        config_key="huangguo_ai_mogai",
    )


def _run_huangguo_short_drama_now(config: dict) -> None:
    if not _HUANGGUO_SHORT_DRAMA_RUN_LOCK.acquire(False):
        _append_huangguo_short_drama_log("WARN", "已有黄果短剧任务运行，本次立即执行已跳过")
        return
    _set_huangguo_short_drama_state(running=True, last_status="running", last_message="立即执行中")
    try:
        result = _run_huangguo_short_drama_once(config)
        _set_huangguo_short_drama_state(
            running=False,
            last_run_at=_format_scheduler_ts(time.time()),
            last_status="success" if not result.get("failed") else "warning",
            last_message=result.get("message", ""),
            last_error="" if not result.get("failed") else result.get("message", ""),
            last_summary=result,
        )
    except Exception as exc:
        _set_huangguo_short_drama_state(
            running=False, last_status="error", last_message=str(exc),
            last_error=str(exc), last_run_at=_format_scheduler_ts(time.time()),
        )
        _append_huangguo_short_drama_log("ERROR", "黄果短剧立即执行异常", err=str(exc))
    finally:
        _HUANGGUO_SHORT_DRAMA_RUN_LOCK.release()


def _run_huangguo_ai_huanlian_now(config: dict) -> None:
    if not _HUANGGUO_AI_HUANLIAN_RUN_LOCK.acquire(False):
        _append_huangguo_short_drama_log("WARN", "已有黄果AI换脸任务运行，本次立即执行已跳过", file_path=HUANGGUO_AI_HUANLIAN_LOG_FILE)
        return
    _set_huangguo_ai_huanlian_state(running=True, last_status="running", last_message="立即执行中")
    try:
        result = _run_huangguo_ai_huanlian_once(config)
        _set_huangguo_ai_huanlian_state(
            running=False,
            last_run_at=_format_scheduler_ts(time.time()),
            last_status="success" if not result.get("failed") else "warning",
            last_message=result.get("message", ""),
            last_error="" if not result.get("failed") else result.get("message", ""),
            last_summary=result,
        )
    except Exception as exc:
        _set_huangguo_ai_huanlian_state(
            running=False, last_status="error", last_message=str(exc),
            last_error=str(exc), last_run_at=_format_scheduler_ts(time.time()),
        )
        _append_huangguo_short_drama_log("ERROR", "黄果AI换脸立即执行异常", file_path=HUANGGUO_AI_HUANLIAN_LOG_FILE, err=str(exc))
    finally:
        _HUANGGUO_AI_HUANLIAN_RUN_LOCK.release()


def _run_huangguo_ai_mogai_now(config: dict) -> None:
    if not _HUANGGUO_AI_MOGAI_RUN_LOCK.acquire(False):
        _append_huangguo_short_drama_log("WARN", "已有黄果AI魔改任务运行，本次立即执行已跳过", file_path=HUANGGUO_AI_MOGAI_LOG_FILE)
        return
    _set_huangguo_ai_mogai_state(running=True, last_status="running", last_message="立即执行中")
    try:
        result = _run_huangguo_ai_mogai_once(config)
        _set_huangguo_ai_mogai_state(
            running=False,
            last_run_at=_format_scheduler_ts(time.time()),
            last_status="success" if not result.get("failed") else "warning",
            last_message=result.get("message", ""),
            last_error="" if not result.get("failed") else result.get("message", ""),
            last_summary=result,
        )
    except Exception as exc:
        _set_huangguo_ai_mogai_state(
            running=False, last_status="error", last_message=str(exc),
            last_error=str(exc), last_run_at=_format_scheduler_ts(time.time()),
        )
        _append_huangguo_short_drama_log("ERROR", "黄果AI魔改立即执行异常", file_path=HUANGGUO_AI_MOGAI_LOG_FILE, err=str(exc))
    finally:
        _HUANGGUO_AI_MOGAI_RUN_LOCK.release()


def _huangguo_short_drama_scheduler_loop():
    next_run_ts = 0.0
    signature = None
    while not _HUANGGUO_SHORT_DRAMA_SCHEDULER_STOP_EVENT.is_set():
        config = load_config()
        cfg = _normalize_huangguo_short_drama_config(config.get("huangguo_short_drama"))
        enabled = bool(cfg.get("enabled"))
        cron_expr = _normalize_cron_expr(cfg.get("cron_expr"))
        sig = (
            enabled, cfg.get("interval_minutes"), cron_expr, tuple(cfg.get("category_urls") or [cfg.get("category_url")]),
            cfg.get("max_pages"), cfg.get("max_series"), cfg.get("max_episodes"),
            cfg.get("incremental_stop_after"),
            cfg.get("save_path"), tuple(sorted((cfg.get("category_save_paths") or {}).items())),
            cfg.get("quality_mode"), cfg.get("retry_count"),
            cfg.get("incremental_only"),
        )
        if sig != signature:
            signature = sig
            next_run_ts = time.time() + 5 if enabled else 0
        if not enabled:
            _set_huangguo_short_drama_state(enabled=False, running=False, next_run_at="未启用")
            _HUANGGUO_SHORT_DRAMA_SCHEDULER_STOP_EVENT.wait(2)
            continue
        use_cron = bool(cron_expr)
        if use_cron and not _cron_expr_valid(cron_expr):
            _set_huangguo_short_drama_state(enabled=True, last_status="error", last_message=f"Cron 表达式无效: {cron_expr}", next_run_at="Cron 表达式无效")
            _HUANGGUO_SHORT_DRAMA_SCHEDULER_STOP_EVENT.wait(5)
            continue
        now = time.time()
        if now < next_run_ts:
            _set_huangguo_short_drama_state(enabled=True, schedule_mode="cron" if use_cron else "interval", next_run_at=_format_scheduler_ts(next_run_ts))
            _HUANGGUO_SHORT_DRAMA_SCHEDULER_STOP_EVENT.wait(min(5, max(1, int(next_run_ts - now))))
            continue
        if not _HUANGGUO_SHORT_DRAMA_RUN_LOCK.acquire(False):
            next_run_ts = now + 30
            continue
        _set_huangguo_short_drama_state(enabled=True, running=True)
        try:
            result = _run_huangguo_short_drama_once(config)
        except Exception as exc:
            result = {"pages": 0, "series": 0, "discovered": 0, "candidates": 0, "downloaded": 0, "skipped": 0, "failed": 1, "message": str(exc)}
            _set_huangguo_progress("huangguo_short_drama", phase="error", last_error=str(exc), current_title="")
            _append_huangguo_short_drama_log("ERROR", "黄果短剧定时任务异常", err=str(exc))
        finally:
            _HUANGGUO_SHORT_DRAMA_RUN_LOCK.release()
        next_run_ts = _next_run_by_cron(cron_expr, time.time()) if use_cron else time.time() + int(cfg.get("interval_minutes") or 360) * 60
        _set_huangguo_short_drama_state(
            enabled=True, running=False, last_run_at=_format_scheduler_ts(time.time()),
            last_status="success" if not result.get("failed") else "warning",
            last_message=result.get("message", ""), last_error="" if not result.get("failed") else result.get("message", ""),
            last_summary=result, schedule_mode="cron" if use_cron else "interval", next_run_at=_format_scheduler_ts(next_run_ts),
        )
    _set_huangguo_short_drama_state(running=False, next_run_at="已停止")


def _huangguo_ai_huanlian_scheduler_loop():
    next_run_ts = 0.0
    signature = None
    while not _HUANGGUO_AI_HUANLIAN_SCHEDULER_STOP_EVENT.is_set():
        config = load_config()
        cfg = _normalize_huangguo_ai_huanlian_config(config.get("huangguo_ai_huanlian"))
        enabled = bool(cfg.get("enabled"))
        cron_expr = _normalize_cron_expr(cfg.get("cron_expr"))
        sig = (
            enabled, cfg.get("interval_minutes"), cron_expr, cfg.get("category_url"),
            cfg.get("max_pages"), cfg.get("max_series"), cfg.get("max_episodes"),
            cfg.get("incremental_stop_after"),
            cfg.get("save_path"), cfg.get("quality_mode"), cfg.get("retry_count"),
            cfg.get("incremental_only"),
        )
        if sig != signature:
            signature = sig
            next_run_ts = time.time() + 5 if enabled else 0
        if not enabled:
            _set_huangguo_ai_huanlian_state(enabled=False, running=False, next_run_at="未启用")
            _HUANGGUO_AI_HUANLIAN_SCHEDULER_STOP_EVENT.wait(2)
            continue
        use_cron = bool(cron_expr)
        if use_cron and not _cron_expr_valid(cron_expr):
            _set_huangguo_ai_huanlian_state(enabled=True, last_status="error", last_message=f"Cron 表达式无效: {cron_expr}", next_run_at="Cron 表达式无效")
            _HUANGGUO_AI_HUANLIAN_SCHEDULER_STOP_EVENT.wait(5)
            continue
        now = time.time()
        if now < next_run_ts:
            _set_huangguo_ai_huanlian_state(enabled=True, schedule_mode="cron" if use_cron else "interval", next_run_at=_format_scheduler_ts(next_run_ts))
            _HUANGGUO_AI_HUANLIAN_SCHEDULER_STOP_EVENT.wait(min(5, max(1, int(next_run_ts - now))))
            continue
        if not _HUANGGUO_AI_HUANLIAN_RUN_LOCK.acquire(False):
            next_run_ts = now + 30
            continue
        _set_huangguo_ai_huanlian_state(enabled=True, running=True)
        try:
            result = _run_huangguo_ai_huanlian_once(config)
        except Exception as exc:
            result = {"pages": 0, "series": 0, "discovered": 0, "candidates": 0, "downloaded": 0, "skipped": 0, "failed": 1, "message": str(exc)}
            _set_huangguo_progress("huangguo_ai_huanlian", phase="error", last_error=str(exc), current_title="")
            _append_huangguo_short_drama_log("ERROR", "黄果AI换脸定时任务异常", file_path=HUANGGUO_AI_HUANLIAN_LOG_FILE, err=str(exc))
        finally:
            _HUANGGUO_AI_HUANLIAN_RUN_LOCK.release()
        next_run_ts = _next_run_by_cron(cron_expr, time.time()) if use_cron else time.time() + int(cfg.get("interval_minutes") or 360) * 60
        _set_huangguo_ai_huanlian_state(
            enabled=True, running=False, last_run_at=_format_scheduler_ts(time.time()),
            last_status="success" if not result.get("failed") else "warning",
            last_message=result.get("message", ""), last_error="" if not result.get("failed") else result.get("message", ""),
            last_summary=result, schedule_mode="cron" if use_cron else "interval", next_run_at=_format_scheduler_ts(next_run_ts),
        )
    _set_huangguo_ai_huanlian_state(running=False, next_run_at="已停止")


def _huangguo_ai_mogai_scheduler_loop():
    next_run_ts = 0.0
    signature = None
    while not _HUANGGUO_AI_MOGAI_SCHEDULER_STOP_EVENT.is_set():
        config = load_config()
        cfg = _normalize_huangguo_ai_mogai_config(config.get("huangguo_ai_mogai"))
        enabled = bool(cfg.get("enabled"))
        cron_expr = _normalize_cron_expr(cfg.get("cron_expr"))
        sig = (
            enabled, cfg.get("interval_minutes"), cron_expr, cfg.get("category_url"),
            cfg.get("max_pages"), cfg.get("max_series"), cfg.get("max_episodes"),
            cfg.get("incremental_stop_after"),
            cfg.get("save_path"), cfg.get("quality_mode"), cfg.get("retry_count"),
            cfg.get("incremental_only"),
        )
        if sig != signature:
            signature = sig
            next_run_ts = time.time() + 5 if enabled else 0
        if not enabled:
            _set_huangguo_ai_mogai_state(enabled=False, running=False, next_run_at="未启用")
            _HUANGGUO_AI_MOGAI_SCHEDULER_STOP_EVENT.wait(2)
            continue
        use_cron = bool(cron_expr)
        if use_cron and not _cron_expr_valid(cron_expr):
            _set_huangguo_ai_mogai_state(enabled=True, last_status="error", last_message=f"Cron 表达式无效: {cron_expr}", next_run_at="Cron 表达式无效")
            _HUANGGUO_AI_MOGAI_SCHEDULER_STOP_EVENT.wait(5)
            continue
        now = time.time()
        if now < next_run_ts:
            _set_huangguo_ai_mogai_state(enabled=True, schedule_mode="cron" if use_cron else "interval", next_run_at=_format_scheduler_ts(next_run_ts))
            _HUANGGUO_AI_MOGAI_SCHEDULER_STOP_EVENT.wait(min(5, max(1, int(next_run_ts - now))))
            continue
        if not _HUANGGUO_AI_MOGAI_RUN_LOCK.acquire(False):
            next_run_ts = now + 30
            continue
        _set_huangguo_ai_mogai_state(enabled=True, running=True)
        try:
            result = _run_huangguo_ai_mogai_once(config)
        except Exception as exc:
            result = {"pages": 0, "series": 0, "discovered": 0, "candidates": 0, "downloaded": 0, "skipped": 0, "failed": 1, "message": str(exc)}
            _set_huangguo_progress("huangguo_ai_mogai", phase="error", last_error=str(exc), current_title="")
            _append_huangguo_short_drama_log("ERROR", "黄果AI魔改定时任务异常", file_path=HUANGGUO_AI_MOGAI_LOG_FILE, err=str(exc))
        finally:
            _HUANGGUO_AI_MOGAI_RUN_LOCK.release()
        next_run_ts = _next_run_by_cron(cron_expr, time.time()) if use_cron else time.time() + int(cfg.get("interval_minutes") or 360) * 60
        _set_huangguo_ai_mogai_state(
            enabled=True, running=False, last_run_at=_format_scheduler_ts(time.time()),
            last_status="success" if not result.get("failed") else "warning",
            last_message=result.get("message", ""), last_error="" if not result.get("failed") else result.get("message", ""),
            last_summary=result, schedule_mode="cron" if use_cron else "interval", next_run_at=_format_scheduler_ts(next_run_ts),
        )
    _set_huangguo_ai_mogai_state(running=False, next_run_at="已停止")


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

def _run_emby_poster_scheduler_once(config: dict) -> dict:
    guard = None
    token = None
    lock_handle = None
    try:
        import fcntl
        os.makedirs(CONFIG_DIR, exist_ok=True)
        lock_handle = open(os.path.join(CONFIG_DIR, 'emby_poster_guard.lock'), 'a')
        try:
            fcntl.flock(lock_handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise PosterPaused('已有海报自动任务运行，本次已跳过')
        guard = PosterGuard(os.path.join(CONFIG_DIR, 'emby_poster_guard.json'), _EMBY_POSTER_SCHEDULER_STOP_EVENT, policy=((config.get('drama_calendar') or {}).get('emby_gap_fill') or {}).get('poster_auto_protection'))
        guard.ready()
        token = ACTIVE_POSTER_GUARD.set(guard)
        return _run_emby_poster_scheduler_protected(config, guard)
    except PosterPaused as exc:
        return {**(guard.summary if guard else {}), 'paused': True,
                'message': str(exc), 'retry_at': (guard.state.get('blocked_until', 0) if guard else 0)}
    finally:
        if token is not None:
            ACTIVE_POSTER_GUARD.reset(token)
        if lock_handle is not None:
            lock_handle.close()
        _release_python_memory()


def _run_emby_poster_scheduler_protected(config: dict, guard) -> dict:
    cfg = _normalize_emby_gap_fill_config((config.get('drama_calendar') or {}).get('emby_gap_fill'))
    runtime = _resolve_emby_poster_api_runtime(config)[0]
    if not runtime:
        return {'scanned': 0, 'candidates': 0, 'succeeded': 0, 'failed': 1, 'message': 'Emby 配置不完整'}
    libraries = sorted(_parse_emby_library_ids(cfg.get('poster_scheduler_library_ids')))
    types = ','.join(sorted(set(str(cfg.get('poster_scheduler_item_types') or 'Movie,Series,Folder').split(','))))
    identity = [_emby_poster_server_signature(runtime['base_url'], runtime['api_key']),
                runtime['user_id'], libraries, types, cfg.get('poster_scheduler_image_mode'),
                cfg.get('poster_path_mappings')]
    scan = PosterScan(guard, identity, libraries, scan_limit=cfg['poster_scheduler_scan_limit'],
                      review_hours=cfg['poster_scheduler_review_hours'])
    mode = scan.entry['mode']
    attempted = set()
    limit = int(cfg.get('poster_scheduler_max_items') or 20)
    allowed_types = {token.strip() for token in types.split(',') if token.strip()}
    try:
        while guard.summary['candidates'] < limit:
            pending = [item for item in scan.ready_candidates()
                       if str(item['id']) not in attempted
                       and (not item.get('type') or item.get('type') in allowed_types)]
            for candidate in pending:
                if guard.summary['candidates'] >= limit:
                    break
                item_id = str(candidate['id'])
                attempted.add(item_id)
                if not guard.before_item(item_id):
                    scan.acknowledge(item_id, False)
                    continue
                guard.summary['candidates'] += 1
                success = _process_scheduled_poster_candidate(runtime, cfg, guard, candidate)
                terminal_failure = bool(candidate.pop('_terminal_failure', False))
                if candidate.pop('_removed', False):
                    guard.summary['removed'] = int(guard.summary.get('removed', 0)) + 1
                if success:
                    guard.summary['succeeded'] += 1
                elif terminal_failure:
                    # The item is gone or cannot ever produce a frame. Drop it
                    # from the durable queue so every scan does not retry it.
                    guard.summary['skipped'] += 1
                else:
                    guard.summary['failed'] += 1
                scan.acknowledge(item_id, success or terminal_failure)
            if (guard.summary['candidates'] >= limit or scan.finished
                    or (scan.scan_limit > 0 and scan.scanned >= scan.scan_limit)):
                break
            guard.pace('next_scan_at', guard.policy['metadata_interval_seconds'])
            result, err = _emby_fetch_poster_candidates(
                runtime['base_url'], runtime['api_key'], runtime['user_id'],
                library_id=scan.library, item_type=types, start_index=scan.entry['cursor'],
                result_limit=max(1, limit - guard.summary['candidates']),
                scan_limit=(scan.scan_limit - scan.scanned) if scan.scan_limit > 0 else 0,
                emby_cfg=runtime.get('emby_cfg') or {}, image_mode=cfg.get('poster_scheduler_image_mode'),
                poster_filter='missing', created_since=scan.since)
            if err:
                guard.inspect(err)
                return {**guard.summary, 'message': err}
            scan.save_page(result)
            guard.summary['scanned'] = scan.scanned
    finally:
        # Pending IDs are saved before processing, so cancellation/405 does not lose a page.
        scan.rotate()
    summary = dict(guard.summary)
    summary.update(scan_mode=mode, library_id=scan.library, next_cursor=scan.entry['cursor'],
                   pending=len(scan.entry['pending']), cycle_finished=scan.finished)
    summary['message'] = (f"{'新增入库扫描' if mode == 'recent' else '分批复查'}：检查 {scan.scanned}，"
                          f"成功 {summary['succeeded']}，失败 {summary['failed']}，"
                          f"移除失效 {int(summary.get('removed') or 0)}，"
                          f"待处理 {summary['pending']}，下次位置 {summary['next_cursor']}")
    return summary


_EMBY_DEAD_MEDIA_ERROR_RE = re.compile(
    r'(?:HTTP\s*404|Server\s+returned\s+404|找不到文件|没有可用于截帧'
    r'|moov\s+atom\s+not\s+found|Invalid\s+data\s+found\s+when\s+processing\s+input'
    r'|No\s+such\s+file\s+or\s+directory|does\s+not\s+contain\s+any\s+stream'
    r'|matches\s+no\s+streams|no\s+video\s+stream)',
    re.IGNORECASE,
)


def _emby_dead_media_error(error: str) -> bool:
    """Strict subset of unplayable errors: the media file itself is gone or corrupt.

    Timeouts and transient network failures are deliberately excluded so an
    automatic deletion can never be triggered by a flaky cloud drive mount.
    """
    return bool(_EMBY_DEAD_MEDIA_ERROR_RE.search(str(error or '').strip()))


def _is_terminal_poster_candidate_error(error: str) -> bool:
    text = str(error or '').strip()
    if not text:
        return False
    if re.search(
        r'(?:HTTP\s*404|找不到文件|没有可用于截帧)',
        text,
        re.IGNORECASE,
    ):
        return True
    # 媒体源已失效（404 流、容器损坏、无可用流等）时重试永远不会成功，
    # 按终态处理，避免每轮扫描都反复失败并触发连续失败暂停。
    return _emby_poster_error_is_unplayable(text)


def _process_scheduled_poster_candidate(runtime, cfg, guard, candidate):
    item, detail_err = _emby_fetch_poster_item_detail(runtime['base_url'], runtime['api_key'], runtime['user_id'], candidate.get('id'))
    if not item:
        detail_err = detail_err or '详情查询失败'
        terminal = _is_terminal_poster_candidate_error(detail_err)
        guard.finish_item(candidate.get('id'), detail_err, terminal=terminal)
        if terminal:
            candidate['_terminal_failure'] = True
        _append_emby_manage_log([_emby_manage_log_line('WARN', 'poster_scheduler', '媒体详情查询失败', item_id=candidate.get('id'), err=detail_err or '未知错误')])
        return False
    spec = _emby_poster_image_spec(cfg.get('poster_scheduler_image_mode'))
    # Pending candidates can acquire posters from Emby or a manual job between runs.
    if _emby_item_has_image_type(item, spec['image_type']):
        guard.finish_item(candidate.get('id'))
        return True
    preview = {}; preview_err = ''
    for attempt in range(1):
        preview, preview_err = _create_emby_poster_preview(runtime['base_url'], runtime['api_key'], runtime['user_id'], item,
            image_mode=cfg.get('poster_scheduler_image_mode'), fast_mode=True,
            allow_existing=cfg.get('poster_scheduler_replace_existing'))
        if preview:
            break
    if not preview:
        preview_err = preview_err or '截帧失败'
        terminal = _is_terminal_poster_candidate_error(preview_err)
        # 自动移除仅针对“媒体文件本身已不存在/损坏”的错误，且只删电影条目。
        # 剧集/文件夹的失败往往只是某一分集坏了，删整个条目会误伤整季内容。
        if (cfg.get('poster_scheduler_remove_dead_items') and terminal
                and _emby_dead_media_error(preview_err)
                and str(item.get('Type') or '').strip() == 'Movie'):
            deleted, delete_err = _emby_delete_item(
                runtime['base_url'], runtime['api_key'], str(item.get('Id') or ''),
                user_id=runtime.get('user_id') or '',
            )
            if deleted:
                candidate['_terminal_failure'] = True
                candidate['_removed'] = True
                guard.finish_item(item.get('Id'))
                _append_emby_manage_log([_emby_manage_log_line('WARN', 'poster_scheduler', '已移除失效媒体（源文件不存在或损坏）', item_id=item.get('Id'), title=item.get('Name'), err=preview_err)])
                return False
            _append_emby_manage_log([_emby_manage_log_line('WARN', 'poster_scheduler', '失效媒体移除失败，已跳过并停止重试', item_id=item.get('Id'), title=item.get('Name'), err=delete_err or '未知错误')])
            candidate['_terminal_failure'] = True
            guard.finish_item(candidate.get('id'), preview_err, terminal=True)
            return False
        guard.finish_item(candidate.get('id'), preview_err, terminal=terminal)
        if terminal:
            candidate['_terminal_failure'] = True
        _append_emby_manage_log([_emby_manage_log_line('WARN', 'poster_scheduler', '海报截帧失败', item_id=item.get('Id'), title=item.get('Name'), err=preview_err or '未知错误', attempts=attempt + 1)])
        return False
    guard.finish_item(candidate.get('id'))
    try:
        with _emby_local_poster_write():
            # A manual save may finish while this task is extracting a frame.
            # Recheck under the write lock before uploading a stale preview.
            item, detail_err = _emby_fetch_poster_item_detail(
                runtime['base_url'], runtime['api_key'], runtime['user_id'], candidate.get('id')
            )
            if not item:
                _append_emby_manage_log([_emby_manage_log_line('WARN', 'poster_scheduler', '保存前媒体详情查询失败', item_id=candidate.get('id'), err=detail_err or '未知错误')])
                return False
            if _emby_item_has_image_type(item, spec['image_type']):
                return True
            with open(_emby_poster_preview_paths(preview['token'])[0], 'rb') as handle:
                image_bytes = handle.read(12 * 1024 * 1024 + 1)
            spec = _emby_poster_image_spec(preview.get('image_mode') or
                _resolve_emby_poster_image_mode(cfg.get('poster_scheduler_image_mode'), item))
            item = _emby_enrich_poster_storage_detail(
                runtime['base_url'], runtime['api_key'], item
            )
            # Emby folders do not accept a Primary upload like movies/series;
            # their cover is the poster.jpg sidecar in the folder directory.
            target_type = str(item.get('Type') or '').strip()
            emby_saved_sidecar = False
            if target_type != 'Folder':
                uploaded, upload_err = _emby_upload_primary_image(runtime['base_url'], runtime['api_key'], item['Id'], image_bytes, image_type=spec['image_type'])
                if not uploaded:
                    _append_emby_manage_log([_emby_manage_log_line('WARN', 'poster_scheduler', '媒体封面写回失败', item_id=item.get('Id'), title=item.get('Name'), err=upload_err or '未知错误')])
                    return False
                primary_image_info, image_info_err = _emby_fetch_primary_image_info(
                    runtime['base_url'], runtime['api_key'], item['Id'],
                    image_type=spec['image_type'],
                )
                emby_saved_sidecar = _emby_primary_image_is_media_sidecar(
                    item, primary_image_info, image_mode=spec['mode']
                )
            sidecar_err = ''
            if not emby_saved_sidecar:
                _, sidecar_err = _save_emby_poster_sidecar(
                    item, runtime.get('emby_cfg') or {}, image_bytes,
                    image_mode=spec['mode'],
                    replace_existing=cfg.get('poster_scheduler_replace_existing'),
                )
            if sidecar_err and '已经存在' not in sidecar_err:
                _append_emby_manage_log([_emby_manage_log_line('WARN', 'poster_scheduler', '媒体目录海报保存失败', item_id=item.get('Id'), title=item.get('Name'), err=sidecar_err)])
                return False
            return True
    except Exception as exc:
        _append_emby_manage_log([_emby_manage_log_line('WARN', 'poster_scheduler', '海报处理异常', item_id=item.get('Id'), title=item.get('Name'), err=f'{type(exc).__name__}: {exc}')])
    finally:
        _delete_emby_poster_preview(preview.get('token'))

def _run_emby_poster_scheduler_now(config: dict) -> None:
    if not _EMBY_POSTER_RUN_LOCK.acquire(False):
        _append_emby_manage_log([_emby_manage_log_line('WARN', 'poster_scheduler', '已有海报任务运行，本次立即执行已跳过')])
        return
    _set_emby_poster_scheduler_state(running=True, last_status='running', last_message='立即执行中')
    try:
        result = _run_emby_poster_scheduler_once(config)
        _set_emby_poster_scheduler_state(
            last_run_at=_format_scheduler_ts(time.time()),
            last_status='paused' if result.get('paused') else ('success' if not result.get('failed') else 'warning'),
            last_message=result.get('message', ''),
            last_summary=result,
        )
        _append_emby_manage_log([_emby_manage_log_line(
            'INFO' if not result.get('failed') else 'WARN', 'poster_scheduler',
            '海报补全立即执行完成', scanned=result.get('scanned', 0),
            candidates=result.get('candidates', 0),
            succeeded=result.get('succeeded', 0), failed=result.get('failed', 0),
            detail=result.get('message', ''),
        )])
    except Exception as exc:
        _set_emby_poster_scheduler_state(running=False, last_status='error', last_message=str(exc), last_run_at=_format_scheduler_ts(time.time()))
        _append_emby_manage_log([_emby_manage_log_line('ERROR', 'poster_scheduler', '海报补全立即执行异常', err=str(exc))])
    finally:
        _set_emby_poster_scheduler_state(running=False)
        _EMBY_POSTER_RUN_LOCK.release()

def _emby_poster_scheduler_loop():
    next_run_ts = 0.0; signature = None
    while not _EMBY_POSTER_SCHEDULER_STOP_EVENT.is_set():
        config = load_config(); cfg = _normalize_emby_gap_fill_config((config.get('drama_calendar') or {}).get('emby_gap_fill'))
        enabled = bool(cfg.get('poster_scheduler_enabled')); cron_expr = _normalize_cron_expr(cfg.get('poster_scheduler_cron_expr'))
        sig = (enabled, cfg.get('poster_scheduler_interval_minutes'), cron_expr,
               cfg.get('poster_scheduler_library_ids'), cfg.get('poster_scheduler_item_types'),
               cfg.get('poster_scheduler_image_mode'), cfg.get('poster_scheduler_replace_existing'),
               cfg.get('poster_scheduler_max_items'), cfg.get('poster_scheduler_fast_mode'),
               cfg.get('poster_scheduler_retry_count'), cfg.get('poster_scheduler_scan_limit'),
               cfg.get('poster_scheduler_review_hours'))
        if sig != signature:
            signature = sig; next_run_ts = time.time() + 5 if enabled else 0
        if not enabled:
            _set_emby_poster_scheduler_state(enabled=False, running=False, next_run_at='未启用'); _EMBY_POSTER_SCHEDULER_STOP_EVENT.wait(2); continue
        use_cron = bool(cron_expr)
        if use_cron and not _cron_expr_valid(cron_expr):
            _set_emby_poster_scheduler_state(enabled=True, last_status='error', last_message=f'Cron 表达式无效: {cron_expr}', next_run_at='Cron 表达式无效'); _EMBY_POSTER_SCHEDULER_STOP_EVENT.wait(5); continue
        now = time.time()
        if now < next_run_ts:
            _set_emby_poster_scheduler_state(enabled=True, schedule_mode='cron' if use_cron else 'interval', next_run_at=_format_scheduler_ts(next_run_ts)); _EMBY_POSTER_SCHEDULER_STOP_EVENT.wait(min(5, max(1, int(next_run_ts-now)))); continue
        if not _EMBY_POSTER_RUN_LOCK.acquire(False):
            next_run_ts = now + 30; continue
        _set_emby_poster_scheduler_state(enabled=True, running=True)
        try: result = _run_emby_poster_scheduler_once(config)
        except Exception as exc: result = {'scanned': 0, 'candidates': 0, 'succeeded': 0, 'failed': 1, 'message': str(exc)}
        finally: _EMBY_POSTER_RUN_LOCK.release()
        _append_emby_manage_log([
            _emby_manage_log_line(
                'INFO' if not result.get('failed') else 'WARN',
                'poster_scheduler',
                '海报补全定时任务执行完成',
                scanned=result.get('scanned', 0),
                candidates=result.get('candidates', 0),
                succeeded=result.get('succeeded', 0),
                failed=result.get('failed', 0),
                removed=result.get('removed', 0),
                detail=result.get('message', ''),
            )
        ])
        next_run_ts = _next_run_by_cron(cron_expr, time.time()) if use_cron else time.time() + int(cfg.get('poster_scheduler_interval_minutes') or 360) * 60
        next_run_ts = max(next_run_ts, float(result.get('retry_at') or 0))
        _set_emby_poster_scheduler_state(enabled=True, running=False, last_run_at=_format_scheduler_ts(time.time()), last_status='paused' if result.get('paused') else ('success' if not result.get('failed') else 'warning'), last_message=result.get('message'), last_summary=result, schedule_mode='cron' if use_cron else 'interval', next_run_at=_format_scheduler_ts(next_run_ts))
    _set_emby_poster_scheduler_state(running=False, next_run_at='已停止')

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
