from app.poster_scan import PosterScan
from app import drama_subscriptions
from app import drama_library
from app.poster_guard import ACTIVE_POSTER_GUARD, PosterGuard, PosterPaused, PosterWait, POLICY_FIELDS, normalize_poster_policy
# app/app.py
import os
import json
import gzip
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

VERSION = "0.13.65"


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
_templates_auto_reload = (
    os.environ.get("FLASK_TEMPLATES_AUTO_RELOAD", "").strip().lower()
    in {"1", "true", "yes", "on"}
)
app.config["TEMPLATES_AUTO_RELOAD"] = _templates_auto_reload
app.jinja_env.auto_reload = _templates_auto_reload


def _normalize_host_netloc(raw_host: str) -> tuple[str, str]:
    """Return (netloc_without_default_port, hostname_only) in lowercase."""
    value = str(raw_host or "").strip().lower()
    if not value:
        return "", ""
    if "://" in value:
        try:
            from urllib.parse import urlparse as _csrf_urlparse
            value = (_csrf_urlparse(value).netloc or "").strip().lower()
        except Exception:
            return "", ""
    # Strip default HTTP/HTTPS ports for consistent comparison
    if value.endswith(":80") and not value.startswith("["):
        netloc = value[:-3]
    elif value.endswith(":443") and not value.startswith("["):
        netloc = value[:-4]
    else:
        netloc = value
    # Extract bare hostname (IPv6 bracket-safe)
    if netloc.startswith("["):
        end_bracket = netloc.find("]")
        hostname = netloc[: end_bracket + 1] if end_bracket != -1 else netloc
    else:
        hostname = netloc.split(":", 1)[0]
    return netloc, hostname


def _csrf_reject_response():
    if request.path.startswith("/api/") or request.is_json:
        return jsonify({"success": False, "error": "跨站请求被拒绝（CSRF 防护）"}), 403
    return "Forbidden: cross-origin request rejected", 403


@app.before_request
def _enforce_same_origin_for_state_changing_requests():
    """针对浏览器会话态写操作校验同源，防范跨站请求伪造（CSRF）并兼容反向代理部署。"""
    if request.method not in ("POST", "PUT", "PATCH", "DELETE"):
        return None
    # 外部 API Key / Bearer Token 或 Webhook 入口不受浏览器同源限制
    if request.headers.get("Authorization") or request.headers.get("X-API-Key"):
        return None
    path = request.path or ""
    if path.startswith(("/api/open/", "/api/v1/webhook/", "/webhook/")):
        return None

    # 优先信任浏览器强制生成的 Fetch Metadata（即使反向代理改写了 Host 或未透传 X-Forwarded-Host，
    # 浏览器仍严格按真实页面 Origin 与请求目标计算 Sec-Fetch-Site，攻击者无法伪造）
    sec_fetch_site = (request.headers.get("Sec-Fetch-Site") or "").strip().lower()
    if sec_fetch_site == "same-origin":
        return None
    if sec_fetch_site == "cross-site":
        return _csrf_reject_response()

    origin = (request.headers.get("Origin") or "").strip()
    referer = (request.headers.get("Referer") or "").strip()
    if not origin and not referer:
        return None

    source = origin or referer
    if source.lower() == "null":
        return _csrf_reject_response()

    source_netloc, source_hostname = _normalize_host_netloc(source)
    if not source_netloc:
        return _csrf_reject_response()

    allowed_netlocs = set()
    allowed_hostnames = set()
    raw_candidates = [
        request.host,
        (request.headers.get("X-Forwarded-Host") or "").split(",")[0].strip(),
        (request.headers.get("X-Original-Host") or "").split(",")[0].strip(),
    ]
    forwarded_hdr = request.headers.get("Forwarded") or ""
    if forwarded_hdr:
        fwd_match = re.search(r'host="?([^";,\s]+)"?', forwarded_hdr, flags=re.IGNORECASE)
        if fwd_match:
            raw_candidates.append(fwd_match.group(1))
    xf_host = (request.headers.get("X-Forwarded-Host") or "").split(",")[0].strip()
    xf_port = (request.headers.get("X-Forwarded-Port") or "").split(",")[0].strip()
    if xf_host and xf_port and ":" not in xf_host:
        raw_candidates.append(f"{xf_host}:{xf_port}")
    trusted_env = (os.environ.get("CSRF_TRUSTED_ORIGINS") or "").strip()
    if trusted_env:
        raw_candidates.extend(
            token.strip() for token in re.split(r"[\s,;]+", trusted_env) if token.strip()
        )

    for candidate in raw_candidates:
        norm_netloc, norm_hostname = _normalize_host_netloc(candidate)
        if norm_netloc:
            allowed_netlocs.add(norm_netloc)
        if norm_hostname:
            allowed_hostnames.add(norm_hostname)

    if source_netloc in allowed_netlocs:
        return None
    # 反向代理场景（如 Nginx/Caddy/Lucky 透传了代理头但端口不一致，例如反代外部 8443 -> 内部 5000）
    behind_proxy = bool(
        request.headers.get("X-Forwarded-Host")
        or request.headers.get("X-Forwarded-Proto")
        or request.headers.get("X-Forwarded-For")
        or request.headers.get("X-Real-IP")
        or request.headers.get("CF-Connecting-IP")
        or forwarded_hdr
    )
    if behind_proxy and source_hostname and source_hostname in allowed_hostnames:
        return None

    return _csrf_reject_response()


_GZIP_COMPRESSIBLE_MIMETYPES = frozenset({
    "text/html",
    "text/css",
    "application/javascript",
    "text/javascript",
    "application/json",
    "image/svg+xml",
})
_GZIP_MIN_BYTES = 1024


@app.after_request
def _add_no_cache_for_html(response):
    """HTML 页面强制不缓存（避免升级后沿用旧版页面 JS），补充安全响应头与轻量 Gzip 压缩。"""
    if response.mimetype == "text/html":
        response.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
        response.headers["Pragma"] = "no-cache"
        response.headers["Expires"] = "0"
    elif (request.path or "").startswith("/static/") and request.args.get("v"):
        response.headers["Cache-Control"] = "public, max-age=31536000, immutable"
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("X-Frame-Options", "SAMEORIGIN")
    response.headers.setdefault("Referrer-Policy", "same-origin")
    if (
        200 <= response.status_code < 300
        and not response.direct_passthrough
        and "Content-Encoding" not in response.headers
        and response.mimetype in _GZIP_COMPRESSIBLE_MIMETYPES
        and "gzip" in (request.headers.get("Accept-Encoding") or "").lower()
    ):
        body = response.get_data()
        if len(body) >= _GZIP_MIN_BYTES:
            compressed = gzip.compress(body, compresslevel=5)
            if len(compressed) < len(body):
                response.set_data(compressed)
                response.headers["Content-Encoding"] = "gzip"
                response.headers["Content-Length"] = str(len(compressed))
                response.vary.add("Accept-Encoding")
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
EMBY_POSTER_PREVIEW_DIR = os.path.abspath(os.path.join(CONFIG_DIR, 'emby_poster_previews'))
EMBY_POSTER_PREVIEW_TTL_SECONDS = 2 * 60 * 60
EMBY_POSTER_WIDTH = 1000
EMBY_POSTER_HEIGHT = 1500
EMBY_POSTER_LANDSCAPE_WIDTH = 1920
EMBY_POSTER_LANDSCAPE_HEIGHT = 1080
EMBY_POSTER_SMART_CANDIDATE_COUNT = 4
EMBY_POSTER_PREVIEW_MAX_SECONDS = 30
EMBY_POSTER_SCAN_PAGE_SIZE = 1000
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


from app.log_utils import (
    file_log_cache_key as _shared_file_log_cache_key,
    reset_trim_throttle as _shared_reset_trim_throttle,
    trim_log_file_if_needed as _shared_trim_log_file_if_needed,
)


def _file_log_cache_key(path: str, max_lines: int = LOG_TAIL_LINES, max_bytes: int = LOG_TAIL_MAX_BYTES) -> str:
    return _shared_file_log_cache_key(path, max_lines=max_lines, max_bytes=max_bytes)


SELF_SERVICE_RESULT_TTL_SECONDS = None
SELF_SERVICE_RESULT_MAX_ITEMS = 200
SELF_SERVICE_RECENT_DISPLAY_LIMIT = 8
SELF_SERVICE_PUBLIC_EMBY_AUTH_TTL_SECONDS = 24 * 60 * 60
TMDB_SEARCH_CACHE_TTL_SECONDS = 1800
TMDB_TV_DETAIL_CACHE_TTL_SECONDS = 24 * 60 * 60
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
_TMDB_TV_DETAIL_CACHE_MAX_ITEMS = 8192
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
_TMDB_TV_DETAIL_CACHE_FILE = os.path.join(CONFIG_DIR, 'tmdb_tv_detail_cache.json')
_TMDB_TV_DETAIL_CACHE_LOADED = False
_TMDB_TV_DETAIL_CACHE_DIRTY = False
_TMDB_TV_DETAIL_CACHE_LAST_SAVE = 0.0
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
    _default_huangguo_short_drama_config,
    _default_moviepilot_sync_config,
    _default_playback_proxy_config,
    _default_wxpusher_config,
    _emby_duplicate_source_rules_text,
    _emby_poster_path_mappings_text,
    _huangguo_category_key,
    _cron_expr_valid,
    _normalize_cron_expr,
    _next_run_by_cron,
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


# Application version comparison, remote update check, and release-check payload service.
# (extracted to app/services/version_service.py; re-exported here for compatibility).
from app.services.version_service import (
    _extract_version_candidate,
    _version_key,
    _compare_versions,
    _version_check_disabled,
    _version_check_sources,
    _fetch_version_url,
    _read_version_from_custom_url,
    _read_version_from_github_release,
    _read_version_from_docker_tags,
    _read_version_from_github_raw,
    _fetch_latest_version_info,
    _build_version_check_payload,
    _get_version_check_result,
)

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
    _drama_cfg_int,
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


# Chinese numeral, season/episode parsing, and resource season matching service.
# (extracted to app/services/season_match_service.py; re-exported here for compatibility).
from app.services.season_match_service import (
    _chinese_numeral_to_int,
    _coerce_season_int,
    _coerce_episode_int,
    _extract_episode_index_from_name,
    _extract_season_candidates,
    _parse_season_input,
    _format_season_label,
    _extract_season_request,
    _strip_season_tokens,
    _resource_match_season,
    _resource_match_seasons,
    _resource_has_season_info,
    _build_season_miss_reason,
)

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
    """业务日志按大小原子截尾（带跨进程非阻塞 flock + 换行对齐）。"""
    _shared_trim_log_file_if_needed(
        path,
        max_bytes=BUSINESS_LOG_MAX_BYTES,
        trim_bytes=BUSINESS_LOG_TRIM_BYTES,
        check_interval=LOG_FILE_SIZE_CHECK_INTERVAL,
    )


# Emby manage log rendering, download risk/queue stats, dashboard activity trends, log insights, and log colorization service.
# (extracted to app/services/dashboard_log_service.py; re-exported here for compatibility).
from app.services.dashboard_log_service import (
    _append_emby_manage_log,
    _emby_manage_log_line,
    _read_emby_manage_log_lines,
    _emby_manage_log_cache_key,
    _format_emby_manage_log_line_for_view,
    _render_emby_manage_log_output,
    load_download_risk_stats,
    _download_risk_block_is_recent,
    load_download_queue_stats,
    clear_download_risk_stats,
    _truncate_text,
    _ANSI_ESCAPE_RE,
    _parse_log_line,
    _log_activity_timestamps,
    _telegram_forward_activity_timestamps,
    _bot_message_activity_timestamps,
    _drama_run_activity_timestamps,
    _activity_series_geometry,
    _build_activity_series,
    _build_dashboard_activity_trends,
    _get_last_log_summary,
    _format_duration,
    _parse_log_ts,
    _is_within_window,
    _get_process_info,
    _is_error_log,
    _find_last_log_match,
    _count_log_matches,
    _build_log_insights,
    _load_message_queue_size,
    _LOG_STRUCTURED_RE,
    _LOG_MODULE_RE,
    _LOG_LEVEL_CLASS,
    colorize_log_line,
)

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
            state_updates = {
                'enabled': True,
                'schedule_mode': ('cron' if cron_expr else 'interval'),
                'next_run_at': '即将启动',
            }
            if not _DRAMA_RUN_LOCK.locked():
                state_updates['running'] = False
            _set_drama_scheduler_state(**state_updates)
        else:
            # 定时调度未启用时不要覆盖手动后台任务的 running 状态。
            _set_drama_scheduler_state(enabled=False, schedule_mode='interval', next_run_at='未启用')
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
            state_updates = {'enabled': True, 'next_run_at': '即将启动'}
        else:
            state_updates = {'enabled': False, 'next_run_at': '未启用'}
        if not _AVDB_RUN_LOCK.locked():
            state_updates['running'] = False
        _set_avdb_scheduler_state(**state_updates)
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


# HDHive unlock cache, resource ranking/resolution/Dolby matching, 115 share transfer, public Emby auth/delete, and self-service request service.
# (extracted to app/services/self_service_service.py; re-exported here for compatibility).
from app.services.self_service_service import (
    _hdhive_unlock_slug_lookup_keys,
    _hdhive_unlock_cache_key,
    _hdhive_cached_unlock_marker_from_hint,
    _get_hdhive_cached_unlocked_url,
    _hdhive_unlock_response_reusable_url,
    _remember_hdhive_unlock_response,
    _hdhive_unlock_response_once,
    _self_service_open_api_search_cache_get,
    _self_service_open_api_search_cache_set,
    _normalize_hdhive_test_slug,
    _remember_hdhive_cached_unlocked_url,
    _parse_target_user_ids,
    _resolve_client_ip,
    _check_public_rate_limit,
    _coerce_hdhive_unlock_points,
    _hdhive_open_api_extract_unlock_points,
    _resource_unlock_points,
    _sort_hdhive_resources,
    _prioritize_hdhive_candidates,
    _format_resource_line,
    _resource_display_text,
    _RESOURCE_SIZE_TOKEN_RE,
    _RESOURCE_SIZE_TEXT_KEYS,
    _RESOURCE_SIZE_EXPLICIT_KEYS,
    _format_resource_size_bytes,
    _format_resource_size_amount,
    _resource_find_size_token,
    _resource_size_value_text,
    _resource_size_text,
    _resource_title,
    _resource_source_label,
    _resource_query_match_score,
    _resource_collect_meta_text,
    _build_hdhive_full_url,
    _extract_115_urls_from_text,
    _extract_detail_page_candidates,
    _plain_text_from_html,
    _clean_detail_title,
    _detail_title_from_url,
    _detail_title_from_html,
    _get_cached_detail_meta,
    _remember_detail_meta,
    _resource_pack_sort_key_from_text,
    _resource_pack_sort_key,
    _resolve_nested_115_urls,
    _resource_guess_storage_mode,
    _storage_guess_matches_mode,
    _storage_guess_label,
    _match_state_label,
    _build_self_service_interactive_resources,
    _is_115_url,
    _is_123_url,
    _build_self_service_detail,
    _self_service_notify_result,
    _self_service_notify_submit,
    _self_service_notify_interactive_ready,
    _get_self_service_notify_targets,
    _get_115_cookie,
    _set_115_cookie,
    _get_115_target_cid,
    _parse_115_cid_aliases_form,
    _build_115_transfer_payload,
    _build_emby_gap_self_service_queries,
    _get_self_service_runtime,
    _runtime_hdhive_open_api_ready,
    _normalize_self_service_requester_account,
    _resolve_self_service_emby_runtime,
    _resolve_self_service_emby_binding,
    _format_self_service_emby_binding_label,
    _SELF_SERVICE_PUBLIC_EMBY_SESSION_KEY,
    _SELF_SERVICE_PUBLIC_ACCESS_SESSION_KEY,
    _self_service_public_access_digest,
    _set_self_service_public_access_granted,
    _has_self_service_public_access_granted,
    _clear_self_service_public_access_granted,
    _set_self_service_public_emby_session,
    _get_self_service_public_emby_session,
    _clear_self_service_public_emby_session,
    _clear_self_service_public_auth_session,
    _emby_authenticate_public_user,
    _submit_self_service_request,
    _try_local_115_share_transfer,
    _try_115_share_transfer,
    _storage_mode_label,
    _match_storage_mode,
    _DOLBY_DV_TOKEN_RE,
    _dolby_preference_label,
    _normalize_resolution_pref,
    _resolution_preference_label,
    _RESOLUTION_PATTERNS,
    _text_match_resolution,
    _resource_match_resolution,
    _text_has_dolby,
    _resource_is_dolby,
    _normalize_hdhive_url,
    _build_hdhive_site_resource_item,
    _hdhive_url_is_dolby,
    _enqueue_message,
    _append_self_service_log,
    _extract_next_data_json,
    _load_self_service_results,
    _save_self_service_results,
    _prune_self_service_results,
    _extract_self_service_requester_from_entry,
    _self_service_entry_belongs_to_binding,
    _set_self_service_result,
    _get_self_service_result,
    _format_ts,
    _self_service_status_counts_as_record,
    _list_self_service_results,
    _list_self_service_results_for_binding,
    _get_self_service_result_for_context,
    _extract_self_service_request_meta,
    _emby_item_type_matches_request,
    _emby_item_year,
    _emby_search_user_items_for_delete,
    _select_emby_delete_candidate,
    _emby_delete_item,
    _delete_emby_version_via_emby,
    _emby_delete_media_for_result,
    _collect_hdhive_urls_from_text,
    _walk_json_for_hdhive_urls,
    _collect_from_next_f,
    _collect_tmdb_urls_from_text,
    _collect_tmdb_ids_from_json,
    _fetch_hdhive_urls_from_url,
    _search_hdhive_resource_urls,
    _run_self_service_request,
)

# TMDB search/detail fetchers, expected episode calculators, and drama library Emby status helpers.
# (extracted to app/services/tmdb_service.py; re-exported here for compatibility).
from app.services.tmdb_service import (
    _tmdb_search_ids,
    _build_tmdb_query_candidates,
    _compact_tmdb_tv_detail,
    _compact_tmdb_tv_season_detail,
    _tmdb_fetch_tv_detail,
    _tmdb_fetch_tv_season_detail,
    _load_tmdb_tv_detail_disk_cache,
    _save_tmdb_tv_detail_disk_cache,
    _parse_tmdb_date,
    _tmdb_expected_episode_count_for_season,
    _merge_tmdb_ids,
    _moviepilot_subscription_cards_cached,
    _drama_series_total_resolver,
    _tmdb_airing_facts,
    _mark_finished_for_emby_complete,
    _mark_finished_for_emby_movie_aged,
    _schedule_gap_recheck,
    _emby_status_prefetch_worker,
    _poster_cache_key_str,
    _drama_library_keys_for_emby_items,
    _drama_library_items_by_library_key,
    _invalidate_emby_library_status_cache,
    _queue_emby_badge_refresh_all,
)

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


_DETAIL_NESTED_115_CACHE_LOCK = threading.Lock()
_DETAIL_NESTED_115_CACHE = {}
_DETAIL_NESTED_115_CACHE_TTL_SECONDS = 30 * 60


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
            is_stale_tmp = name.endswith(".trim.tmp")
            if not (is_stale_tmp or name.endswith(".log") or re.search(r"\.log\.\d+$", name)):
                continue
            path = os.path.join(LOG_DIR, name)
            try:
                threshold = (now - 3600) if is_stale_tmp else cutoff
                if os.path.isfile(path) and os.path.getmtime(path) < threshold:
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
    _emby_poster_folder_local_directory,
    _emby_prune_empty_poster_folder,
    _emby_poster_read_strm_target,
    _emby_poster_stream_urls,
    _emby_poster_media_inputs,
    _emby_poster_storage_path,
    _emby_poster_path_remainder,
    _emby_poster_join_mapped_path,
    _emby_poster_sidecar_candidates,
    _emby_poster_auto_local_only,
    _emby_poster_auto_local_candidates,
    _emby_poster_read_mountinfo,
    _emby_poster_is_cloud_mount_path,
    _emby_poster_scan_candidates,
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
        logs = dl.get_logs_snapshot() if hasattr(dl, "get_logs_snapshot") else list(dl.download_logs or [])
        status = dl.get_status_snapshot() if hasattr(dl, "get_status_snapshot") else {}
        tail = logs[-1] if logs else ''
        summary = dl.get_last_download_summary() or {}
        summary_sig = f"{summary.get('file_path','')}|{summary.get('title','')}|{summary.get('resolution','')}"
        raw = f"{status.get('log_seq', len(logs))}|{status.get('active_tasks', 0)}|{len(logs)}|{tail}|{summary_sig}|{max_lines}|{max_bytes}"
        return hashlib.md5(raw.encode('utf-8', errors='ignore')).hexdigest()
    except Exception:
        return f"downloader:{max_lines}:{max_bytes}"


def _downloader_log_output(max_lines: int, max_bytes: int) -> str:
    dl = _get_downloader()
    logs = dl.get_logs_snapshot() if hasattr(dl, "get_logs_snapshot") else list(dl.download_logs or [])
    if max_lines:
        logs = logs[-max_lines:]
    if max_bytes:
        logs = _tail_lines_by_bytes(logs, max_bytes)
    if not logs:
        return "暂无日志。"
    colored = [colorize_log_line(str(line)) for line in logs]
    return "\n".join(reversed(colored))


# Background scheduler loop implementations for drama calendar, Emby gap-fill, role localization, and library notify.
# (extracted to app/services/scheduler_loops_service.py; re-exported here for compatibility).
from app.services.scheduler_loops_service import (
    _drama_scheduler_loop,
    _emby_gap_fill_scheduler_loop,
    _emby_role_localization_auto_scheduler_loop,
    _emby_library_notify_scheduler_loop,
)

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
    _run_huangguo_short_drama_now,
    _huangguo_short_drama_scheduler_loop,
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


def start_emby_poster_scheduler():
    global _EMBY_POSTER_SCHEDULER_THREAD
    if _EMBY_POSTER_SCHEDULER_THREAD and _EMBY_POSTER_SCHEDULER_THREAD.is_alive(): return
    _EMBY_POSTER_SCHEDULER_STOP_EVENT.clear()
    _EMBY_POSTER_SCHEDULER_THREAD = threading.Thread(target=_emby_poster_scheduler_loop, name='emby-poster-scheduler', daemon=True)
    _EMBY_POSTER_SCHEDULER_THREAD.start()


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
# Background subprocess ProcessManager, monitor watchdogs, and monitor start/stop/status service.
# (extracted to app/services/process_monitor_service.py; re-exported here for compatibility).
from app.services.process_monitor_service import (
    ProcessManager,
    _bot_credentials_configured,
    _bot_monitor_watchdog,
    _telegram_credentials_configured,
    _monitor_children_watchdog,
    _has_file_monitor_tasks,
    _has_telegram_monitor_tasks,
    start_monitor_process,
    stop_monitor_process,
    get_monitor_status,
    start_file_monitor_process,
    stop_file_monitor_process,
    get_file_monitor_status,
    start_bot_monitor_process,
    stop_bot_monitor_process,
    get_bot_monitor_status,
)

# Initialize managers
tg_monitor_mgr = ProcessManager('telegram_monitor.py', 'Telegram 监控程序')
file_monitor_mgr = ProcessManager('file_monitor.py', '文件监控程序')
bot_monitor_mgr = ProcessManager('app/bot_monitor.py', 'Bot 监控程序')

threading.Thread(target=_bot_monitor_watchdog, name="bot-monitor-watchdog", daemon=True).start()


threading.Thread(target=_monitor_children_watchdog, name="monitor-children-watchdog", daemon=True).start()

# Define buffers and processes for backward compatibility with templates and routes
monitor_log_buffer = tg_monitor_mgr.log_buffer
file_monitor_log_buffer = file_monitor_mgr.log_buffer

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


_EMBY_COMPLETE_FINISH_CHECK_CACHE = {}
_EMBY_COMPLETE_FINISH_CHECK_LOCK = threading.Lock()
# 末集播出后的静默天数：日更剧在 Emby 追平的瞬间，TMDB 往往还没挂出下一集
# （排期和总集数都滞后），「追平+无排期」会误伤在播剧（把黑夜点燃事故）。
# 要求末集播完静默满 N 天才许判完结，给 TMDB 更新留出窗口。
_EMBY_COMPLETE_FINISH_QUIET_DAYS = 3


def _queue_emby_status_prefetch(base_url, api_key, user_id_cfg, entries, force=False,
                                tmdb_api_key='', tmdb_language='zh-CN'):
    """Emby 入库状态后台解析队列：条目入队后立即返回，绝不让 HTTP 请求等 Emby 全库搜索。"""
    global _EMBY_STATUS_PREFETCH_STARTED
    jobs = []
    with _EMBY_STATUS_PREFETCH_LOCK:
        # 按 cache_key 粒度去重：避免单条在途任务（如新入库靶向刷新）吞掉整批全量刷新，
        # 同时防止同一条目重复入队打爆 Emby。
        for entry in entries:
            cache_key = entry[2]
            if cache_key in _EMBY_STATUS_PREFETCH_PENDING:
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
            f"浏览与追踪设置已更新！并行同步: {file_monitor_max_workers}；本地复制并行: {file_monitor_local_workers}；RAR 解压: {file_monitor_rar_max_workers}；媒体追踪日志: {'[开启]' if trace_media_detection else '[关闭]'}",
            "success"
        )
        return True
    else:
        flash("无效的目录路径。", "error")
        return False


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
