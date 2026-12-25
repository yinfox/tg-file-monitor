import os
import json
import asyncio
import time
import threading
import traceback
import sys
import sqlite3
import re
import shutil
import hashlib
from functools import lru_cache
from collections import deque
from dataclasses import dataclass
from typing import Optional, List, Tuple, Dict
from types import SimpleNamespace
import html
from urllib.parse import urlparse, parse_qs, urlencode, urlunparse

import requests
from telethon.sync import TelegramClient
from telethon import events, functions
from telethon.tl.types import MessageMediaDocument, MessageMediaWebPage
from telethon.errors import FloodWaitError
from dotenv import load_dotenv

# Add app directory to path
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
APP_DIR = os.path.join(BASE_DIR, 'app')
if APP_DIR not in sys.path:
    sys.path.append(APP_DIR)
from proxy_helpers import (
    build_proxy_url_from_scope_config,
    build_requests_proxies_from_scope_config,
    build_telethon_proxy_from_scope_config,
    extract_proxy_scope_config,
    normalize_proxy_scope,
    requests_request as _shared_requests_request,
)
from config_utils import atomic_write_json as _shared_atomic_write_json
import hdhive_openapi as _hdhive_openapi

# --- Paths & Config ---
CONFIG_DIR = os.path.join(BASE_DIR, 'config')
if not os.path.exists(CONFIG_DIR):
    CONFIG_DIR = os.path.abspath('config')

CONFIG_FILE = os.path.join(CONFIG_DIR, 'config.json')
LOG_DIR = os.path.join(CONFIG_DIR, 'logs')
HDHIVE_RELAY_BRIDGE_LOG_FILE = os.path.join(LOG_DIR, 'hdhive_relay_bridge.log')
TV_CHANNEL_FILTERS_FILE = os.path.join(CONFIG_DIR, 'tvchannel_filters.json')
MESSAGE_QUEUE_FILE = os.path.join(CONFIG_DIR, 'message_queue.json')
DOWNLOAD_RISK_STATS_FILE = os.path.join(CONFIG_DIR, 'download_risk_stats.json')
DOWNLOAD_QUEUE_STATS_FILE = os.path.join(CONFIG_DIR, 'download_queue_stats.json')
HDHIVE_UNLOCK_EPISODE_STATE_FILE = os.path.join(CONFIG_DIR, 'hdhive_unlock_episode_state.json')

# Load environment variables (optional)
try:
    load_dotenv(os.path.join(CONFIG_DIR, '.env'))
except Exception:
    pass


DEBUG_MODE = False
_CHANNEL_FILTERS_CACHE = None
_CHANNEL_FILTERS_MTIME = None
_CHANNEL_FILTERS_LAST_CHECK = 0.0
_CHANNEL_FILTERS_CHECK_INTERVAL = 2.0
_LAST_GOOD_CONFIG = None
_HANDLER_CLIENT = None
STARTUP_TV_WHITELIST_SCAN_LIMIT = 20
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
_HDHIVE_SYMEDIA_BRIDGE_TOKEN_LOCK = threading.Lock()
_HDHIVE_SYMEDIA_BRIDGE_TOKEN_CACHE = {}
_HDHIVE_SYMEDIA_BRIDGE_TOKEN_TTL_SECONDS = 50 * 60
HDHIVE_LEGACY_CONFIG_KEYS = (
    *(f"hdhive_{suffix}" for suffix in (
        "cookie",
        "auth",
        "cookie_monitor",
        "checkin",
        "auto_unlock_points_threshold",
    )),
)


def log_message(message: str, level: str = "INFO"):
    ts = time.strftime('%Y-%m-%d %H:%M:%S')
    if level == "DEBUG" and not DEBUG_MODE:
        return
    print(f"[{ts}] [{level}] {message}", flush=True)


def debug_log(message: str):
    log_message(message, level="DEBUG")


def trace_log(message: str):
    enabled = False
    try:
        enabled = bool(current_config.get('trace_media_detection', False))
    except Exception:
        enabled = False
    if enabled:
        log_message(message, level="INFO")


def get_extension_from_mime(mime_type: str) -> str:
    """根据MIME类型返回正确的文件扩展名"""
    mime_map = {
        'video/mp4': '.mp4',
        'video/webm': '.webm',
        'video/x-matroska': '.mkv',
        'video/quicktime': '.mov',
        'video/x-msvideo': '.avi',
        'video/x-flv': '.flv',
        'video/mpeg': '.mpeg',
        'audio/mpeg': '.mp3',
        'audio/ogg': '.ogg',
        'audio/wav': '.wav',
        'audio/x-m4a': '.m4a',
        'image/jpeg': '.jpg',
        'image/png': '.png',
        'image/gif': '.gif',
        'image/webp': '.webp',
    }
    
    if mime_type in mime_map:
        return mime_map[mime_type]
    
    # 降级方案：从MIME类型中提取扩展名
    if '/' in mime_type:
        ext = mime_type.split('/')[-1]
        # 处理特殊格式
        if ext.startswith('x-'):
            ext = ext[2:]
        return f'.{ext}'
    
    return ''


def _extract_first_url_from_text(text: str) -> str:
    if not text:
        return ''
    m = REAL_URL_RE.search(text)
    return (m.group(0).strip() if m else '')


def _extract_video_resolution_text(msg) -> str:
    document = _get_primary_document(msg)

    def _fmt(w, h):
        try:
            iw = int(w)
            ih = int(h)
            if iw > 0 and ih > 0:
                return f"{iw}x{ih}"
        except Exception:
            pass
        return ''

    if getattr(msg, 'video', None):
        w = getattr(msg.video, 'w', None) or getattr(msg.video, 'width', None)
        h = getattr(msg.video, 'h', None) or getattr(msg.video, 'height', None)
        txt = _fmt(w, h)
        if txt:
            return txt

    if document:
        for attr in getattr(document, 'attributes', []) or []:
            if attr.__class__.__name__ == 'DocumentAttributeVideo':
                txt = _fmt(getattr(attr, 'w', None), getattr(attr, 'h', None))
                if txt:
                    return txt

    return ''


def _extract_title_for_download(msg, original_filename: str) -> str:
    title = (getattr(msg, 'message', None) or '').strip()
    if title:
        title = re.sub(r'\s+', ' ', title)
        return title[:120]

    if original_filename:
        return os.path.splitext(os.path.basename(original_filename))[0][:120]

    return ''


def create_progress_callback(file_path: str, media_type: str):
    """创建下载进度回调函数，用于大文件下载 - 单行更新进度"""
    last_log_time = [0]
    last_log_percent = [0]
    
    def progress_callback(current, total):
        # 每1秒或每5%更新一次进度（Web UI 会自动替换同一行）
        current_time = time.time()
        percent = (current / total * 100) if total > 0 else 0
        
        time_threshold = current_time - last_log_time[0] >= 1
        percent_threshold = percent - last_log_percent[0] >= 5
        is_complete = percent >= 100
        
        if time_threshold or percent_threshold or is_complete:
            size_mb = current / (1024 * 1024)
            total_mb = total / (1024 * 1024)
            
            # ANSI 颜色代码：青色醒目进度
            cyan = "\033[96m"
            green = "\033[92m"
            reset = "\033[0m"
            
            if is_complete:
                # 完成时用绿色
                log_message(f"{green}下载完成 [{media_type}]: {size_mb:.1f}MB / {total_mb:.1f}MB (100%){reset}")
            else:
                # 进行中用青色
                log_message(f"{cyan}下载进度 [{media_type}]: {size_mb:.1f}MB / {total_mb:.1f}MB ({percent:.1f}%){reset}")
            
            last_log_time[0] = current_time
            last_log_percent[0] = percent
    
    return progress_callback


def load_config() -> dict:
    global _LAST_GOOD_CONFIG
    default_config = {
        "telegram": {
            "api_id": None,
            "api_hash": "",
            "session_name": "telegram_monitor",
        },
        "download_concurrency": 2,
        "download_queue_maxsize": 200,
        "download_queue_alert": {
            "enabled": False,
            "threshold": 100,
            "cooldown_seconds": 600,
            "notify_user_ids": "",
        },
        "download_queue_throttle": {
            "enabled": True,
            "threshold": 100,
            "recover_threshold": 0,
            "min_concurrency": 1,
        },
        "startup_tv_whitelist_scan_limit": STARTUP_TV_WHITELIST_SCAN_LIMIT,
        "restricted_channels": [],
        "proxy": {
            "telegram": {},
            "service": {},
            "downloader": {},
        },
        "debug_mode": False,
        "trace_media_detection": False,
        "hdhive_base_url": "https://re0.me",
        "hdhive_open_api_key": "",
        "hdhive_open_api_access_token": "",
        "hdhive_open_api_refresh_token": "",
        "hdhive_open_api_direct_unlock": False,
        "hdhive_auto_unlock_max_points": 0,
        "hdhive_open_api_relay_enabled": False,
        "hdhive_open_api_relay_base_url": "",
        "hdhive_open_api_relay_token": "",
        "hdhive_symedia_bridge_enabled": False,
        "hdhive_symedia_bridge_base_url": "",
        "hdhive_symedia_bridge_username": "",
        "hdhive_symedia_bridge_password": "",
        "hdhive_symedia_bridge_cloud_type": "channel_115",
        "hdhive_symedia_bridge_transfer_mode": "local_115",
        "hdhive_symedia_bridge_share_resolve_path": "",
        "hdhive_symedia_bridge_115_parent_id": "",
        "hdhive_symedia_bridge_relay_enabled": False,
        "hdhive_symedia_bridge_relay_base_url": "",
        "hdhive_symedia_bridge_relay_token": "",
        "download_risk_control": {
            "enabled": True,
            "per_channel_max_downloads_per_minute": 6,
            "duplicate_cooldown_seconds": 300,
            "max_single_file_size_mb": 4096,
            "min_free_space_gb": 5,
            "download_timeout_dynamic_enabled": True,
            "download_timeout_base_seconds": 1800,
            "download_timeout_max_seconds": 10800,
            "download_timeout_buffer_seconds": 300,
            "download_timeout_min_speed_mb_s": 1.0,
        },
    }

    if not os.path.exists(CONFIG_FILE):
        _LAST_GOOD_CONFIG = default_config
        return default_config
    try:
        with open(CONFIG_FILE, 'r', encoding='utf-8') as f:
            config = json.load(f)
        if not isinstance(config, dict):
            _LAST_GOOD_CONFIG = default_config
            return default_config
        if 'telegram' not in config:
            config['telegram'] = default_config['telegram']
        if 'download_concurrency' not in config:
            config['download_concurrency'] = default_config['download_concurrency']
        if 'download_queue_maxsize' not in config:
            config['download_queue_maxsize'] = default_config['download_queue_maxsize']
        if 'download_queue_alert' not in config or not isinstance(config.get('download_queue_alert'), dict):
            config['download_queue_alert'] = default_config['download_queue_alert']
        else:
            merged_alert = default_config['download_queue_alert'].copy()
            merged_alert.update(config.get('download_queue_alert') or {})
            config['download_queue_alert'] = merged_alert
        if 'download_queue_throttle' not in config or not isinstance(config.get('download_queue_throttle'), dict):
            config['download_queue_throttle'] = default_config['download_queue_throttle']
        else:
            merged_throttle = default_config['download_queue_throttle'].copy()
            merged_throttle.update(config.get('download_queue_throttle') or {})
            config['download_queue_throttle'] = merged_throttle
        if 'startup_tv_whitelist_scan_limit' not in config:
            config['startup_tv_whitelist_scan_limit'] = default_config['startup_tv_whitelist_scan_limit']
        if 'restricted_channels' not in config:
            config['restricted_channels'] = []
        if 'proxy' not in config:
            config['proxy'] = json.loads(json.dumps(default_config['proxy']))
        else:
            raw_proxy = config.get('proxy')
            if not isinstance(raw_proxy, dict):
                config['proxy'] = json.loads(json.dumps(default_config['proxy']))
            else:
                legacy_keys = {"addr", "port", "username", "password"}
                if legacy_keys & set(raw_proxy.keys()):
                    legacy_proxy = {
                        "addr": str(raw_proxy.get("addr") or "").strip(),
                        "port": str(raw_proxy.get("port") or "").strip(),
                        "username": str(raw_proxy.get("username") or "").strip(),
                        "password": str(raw_proxy.get("password") or "").strip(),
                    }
                    config['proxy'] = {
                        "telegram": dict(legacy_proxy),
                        "service": dict(legacy_proxy),
                        "downloader": {},
                    }
                else:
                    normalized_proxy = json.loads(json.dumps(default_config['proxy']))
                    for scope in ("telegram", "service", "downloader"):
                        scope_cfg = raw_proxy.get(scope)
                        if not isinstance(scope_cfg, dict):
                            continue
                        normalized_proxy[scope] = {
                            "addr": str(scope_cfg.get("addr") or "").strip(),
                            "port": str(scope_cfg.get("port") or "").strip(),
                            "username": str(scope_cfg.get("username") or "").strip(),
                            "password": str(scope_cfg.get("password") or "").strip(),
                        }
                    config['proxy'] = normalized_proxy
        if 'trace_media_detection' not in config:
            config['trace_media_detection'] = False
        if 'debug_mode' not in config:
            config['debug_mode'] = False
        if 'hdhive_base_url' not in config:
            config['hdhive_base_url'] = 'https://re0.me'
        if 'hdhive_open_api_key' not in config:
            config['hdhive_open_api_key'] = ''
        if 'hdhive_open_api_access_token' not in config:
            config['hdhive_open_api_access_token'] = ''
        if 'hdhive_open_api_refresh_token' not in config:
            config['hdhive_open_api_refresh_token'] = ''
        if 'hdhive_open_api_direct_unlock' not in config:
            config['hdhive_open_api_direct_unlock'] = False
        config['hdhive_auto_unlock_max_points'] = _normalize_hdhive_auto_unlock_max_points(
            config.get('hdhive_auto_unlock_max_points'),
        )
        for hdhive_key in (
            'hdhive_open_api_relay_enabled',
            'hdhive_open_api_relay_base_url',
            'hdhive_open_api_relay_token',
            'hdhive_symedia_bridge_enabled',
            'hdhive_symedia_bridge_base_url',
            'hdhive_symedia_bridge_username',
            'hdhive_symedia_bridge_password',
            'hdhive_symedia_bridge_cloud_type',
            'hdhive_symedia_bridge_transfer_mode',
            'hdhive_symedia_bridge_share_resolve_path',
            'hdhive_symedia_bridge_115_parent_id',
            'hdhive_symedia_bridge_relay_enabled',
            'hdhive_symedia_bridge_relay_base_url',
            'hdhive_symedia_bridge_relay_token',
        ):
            if hdhive_key not in config:
                config[hdhive_key] = default_config.get(hdhive_key, '')
        env_hdhive_open_api_key = (os.environ.get('HDHIVE_OPEN_API_KEY') or '').strip()
        if env_hdhive_open_api_key:
            config['hdhive_open_api_key'] = env_hdhive_open_api_key
        env_hdhive_open_api_access_token = (os.environ.get('HDHIVE_OPEN_API_ACCESS_TOKEN') or '').strip()
        if env_hdhive_open_api_access_token:
            config['hdhive_open_api_access_token'] = env_hdhive_open_api_access_token
        env_hdhive_open_api_refresh_token = (os.environ.get('HDHIVE_OPEN_API_REFRESH_TOKEN') or '').strip()
        if env_hdhive_open_api_refresh_token:
            config['hdhive_open_api_refresh_token'] = env_hdhive_open_api_refresh_token
        for legacy_key in HDHIVE_LEGACY_CONFIG_KEYS:
            config.pop(legacy_key, None)
        if 'download_risk_control' not in config or not isinstance(config.get('download_risk_control'), dict):
            config['download_risk_control'] = default_config['download_risk_control']
        else:
            merged_risk = default_config['download_risk_control'].copy()
            merged_risk.update(config.get('download_risk_control') or {})
            config['download_risk_control'] = merged_risk
        _LAST_GOOD_CONFIG = config
        return config
    except Exception as e:
        if _LAST_GOOD_CONFIG is not None:
            log_message(f"读取 config.json 失败，使用上次有效配置: {e}")
            return _LAST_GOOD_CONFIG
        _LAST_GOOD_CONFIG = default_config
        return default_config


def _normalize_proxy_scope(scope: Optional[str]) -> str:
    return normalize_proxy_scope(scope)


def _get_proxy_scope_config(config: Optional[dict] = None, scope: Optional[str] = None) -> dict:
    cfg = config if isinstance(config, dict) else load_config()
    return extract_proxy_scope_config(cfg, scope, allow_legacy_proxy=True)


def _build_proxy_url_from_config(config: Optional[dict] = None, scope: Optional[str] = None) -> Optional[str]:
    proxy_cfg = _get_proxy_scope_config(config, scope)
    return build_proxy_url_from_scope_config(proxy_cfg)


def _build_requests_proxies(config: Optional[dict] = None, scope: Optional[str] = None) -> Optional[dict]:
    proxy_cfg = _get_proxy_scope_config(config, scope)
    return build_requests_proxies_from_scope_config(proxy_cfg)


def _build_telethon_proxy_from_config(config: Optional[dict] = None) -> Optional[tuple]:
    proxy_cfg = _get_proxy_scope_config(config, "telegram")
    return build_telethon_proxy_from_scope_config(proxy_cfg)


def _requests_request(method: str, url: str, *, config: Optional[dict] = None, proxy_scope: Optional[str] = None, **kwargs):
    return _shared_requests_request(
        method,
        url,
        config=config,
        proxy_scope=proxy_scope,
        proxies_resolver=_build_requests_proxies,
        **kwargs,
    )


def _requests_get(url: str, *, config: Optional[dict] = None, proxy_scope: Optional[str] = None, **kwargs):
    return _requests_request('GET', url, config=config, proxy_scope=proxy_scope, **kwargs)


def _requests_post(url: str, *, config: Optional[dict] = None, proxy_scope: Optional[str] = None, **kwargs):
    return _requests_request('POST', url, config=config, proxy_scope=proxy_scope, **kwargs)


def _atomic_write_json(path: str, data: dict, *, indent: int = 4) -> None:
    _shared_atomic_write_json(path, data, indent=indent)


def save_config(config: dict):
    if isinstance(config, dict):
        for legacy_key in HDHIVE_LEGACY_CONFIG_KEYS:
            config.pop(legacy_key, None)
    _atomic_write_json(CONFIG_FILE, config, indent=4)


def _default_channel_filters():
    return {
        "global": {
            "whitelist": [],
            "blacklist": [],
        },
        "drama": {
            "whitelist": [],
        },
        "channels": {},
    }


def _atomic_dump_json_file(path: str, data, *, indent: int = 2) -> None:
    os.makedirs(os.path.dirname(path) or '.', exist_ok=True)
    tmp_path = f"{path}.tmp.{os.getpid()}.{threading.get_ident()}"
    with open(tmp_path, 'w', encoding='utf-8') as f:
        json.dump(data, f, ensure_ascii=False, indent=indent)
    os.replace(tmp_path, path)


def load_channel_filters():
    """Load channel filter config from config/tvchannel_filters.json (auto-create if missing)."""
    global _CHANNEL_FILTERS_CACHE, _CHANNEL_FILTERS_MTIME, _CHANNEL_FILTERS_LAST_CHECK
    now = time.monotonic()
    if _CHANNEL_FILTERS_CACHE is not None and (now - _CHANNEL_FILTERS_LAST_CHECK) < _CHANNEL_FILTERS_CHECK_INTERVAL:
        return _CHANNEL_FILTERS_CACHE
    _CHANNEL_FILTERS_LAST_CHECK = now

    try:
        mtime = os.path.getmtime(TV_CHANNEL_FILTERS_FILE)
    except Exception:
        mtime = None

    if _CHANNEL_FILTERS_CACHE is not None and mtime == _CHANNEL_FILTERS_MTIME:
        return _CHANNEL_FILTERS_CACHE

    if not os.path.exists(TV_CHANNEL_FILTERS_FILE):
        try:
            _atomic_dump_json_file(TV_CHANNEL_FILTERS_FILE, _default_channel_filters(), indent=2)
        except Exception as e:
            debug_log(f"写入 tvchannel_filters.json 失败: {e}")
            _CHANNEL_FILTERS_CACHE = _default_channel_filters()
            _CHANNEL_FILTERS_MTIME = mtime
            return _CHANNEL_FILTERS_CACHE

    try:
        with open(TV_CHANNEL_FILTERS_FILE, 'r', encoding='utf-8') as f:
            data = json.load(f)
        if not isinstance(data, dict):
            raise ValueError("invalid channel_filters format")
    except Exception as e:
        debug_log(f"读取 tvchannel_filters.json 失败: {e}")
        if _CHANNEL_FILTERS_CACHE is not None:
            return _CHANNEL_FILTERS_CACHE
        data = _default_channel_filters()

    if "global" not in data or not isinstance(data.get("global"), dict):
        data["global"] = {"whitelist": [], "blacklist": []}
    if "drama" not in data or not isinstance(data.get("drama"), dict):
        data["drama"] = {"whitelist": []}
    if "channels" not in data or not isinstance(data.get("channels"), dict):
        data["channels"] = {}

    _CHANNEL_FILTERS_CACHE = data
    _CHANNEL_FILTERS_MTIME = mtime
    return data


# --- 追剧总名单（drama_library.json） ---
_DRAMA_LIBRARY_CACHE: Optional[List[str]] = None
_DRAMA_LIBRARY_MTIME = None
_DRAMA_LIBRARY_LAST_CHECK = 0.0
_DRAMA_LIBRARY_CHECK_INTERVAL = 5.0


def load_drama_library_terms() -> Optional[List[str]]:
    """读取追剧总名单的匹配词（标题+别名）。

    返回 None 表示总名单文件不存在（调用方回退到旧的 drama.whitelist 正则）；
    返回列表（可为空）表示以总名单为准。
    """
    global _DRAMA_LIBRARY_CACHE, _DRAMA_LIBRARY_MTIME, _DRAMA_LIBRARY_LAST_CHECK
    now = time.monotonic()
    if (now - _DRAMA_LIBRARY_LAST_CHECK) < _DRAMA_LIBRARY_CHECK_INTERVAL:
        return _DRAMA_LIBRARY_CACHE
    _DRAMA_LIBRARY_LAST_CHECK = now

    try:
        import drama_library
        fp = drama_library.library_file_path(CONFIG_DIR)
        mtime = os.path.getmtime(fp)
    except Exception:
        # 文件不存在或模块不可用：回退旧逻辑
        if _DRAMA_LIBRARY_CACHE is not None:
            _DRAMA_LIBRARY_CACHE = None
            _DRAMA_LIBRARY_MTIME = None
        return None

    if _DRAMA_LIBRARY_CACHE is not None and mtime == _DRAMA_LIBRARY_MTIME:
        return _DRAMA_LIBRARY_CACHE

    try:
        import drama_library
        data = drama_library.load_library(fp)
        terms = drama_library.match_terms(data)
    except Exception as e:
        debug_log(f"读取 drama_library.json 失败: {e}")
        return _DRAMA_LIBRARY_CACHE

    _DRAMA_LIBRARY_CACHE = terms
    _DRAMA_LIBRARY_MTIME = mtime
    return terms


def _drama_whitelist_terms(drama_rule) -> List[str]:
    """追剧白名单匹配词：优先总名单，缺失时回退旧 drama.whitelist 正则。"""
    terms = load_drama_library_terms()
    if terms is not None:
        return terms
    if isinstance(drama_rule, dict):
        return _normalize_keyword_list(drama_rule.get('whitelist'))
    return []


# --- Regex & Types ---
REAL_URL_RE = re.compile(r"https?://[^\s\"<>']+", re.IGNORECASE)
ED2K_URL_RE = re.compile(r'ed2k://\|file\|[^\s"<>]+\|/', re.IGNORECASE)
MAGNET_URL_RE = re.compile(r"magnet:\?[^\s\"<>']+", re.IGNORECASE)
# HDHive was rebranded and is now served from re0.me. Keep accepting the
# legacy hostname so links already present in Telegram history still resolve.
HDHIVE_CANONICAL_DOMAIN = "re0.me"
HDHIVE_LEGACY_DOMAIN = "hdhive.com"
HDHIVE_115_URL_RE = re.compile(
    # Support both legacy /resource/115/<slug> and current /resource/<slug>
    # links on the re0.me domain (plus historical HDHive domains).
    r"(?:(?:https?://)|(?<![A-Za-z0-9.-]))(?:www\.)?(?:re0\.me/resource/(?:115/)?[0-9A-Za-z]{16,64}|[^/\s]*hdhive\.[a-z]{2,}/resource/(?:115/)?[0-9A-Za-z]{16,64})",
    re.IGNORECASE,
)

TELEGRAM_MEDIA_CAPTION_MAX_LENGTH = 1024
TELEGRAM_TEXT_MESSAGE_MAX_LENGTH = 4096

# Resource links that may trigger a bot-side 115 transfer/offline task.
# Used to decide whether a per-channel offline_target_cid marker line
# (`cid=...`) should be appended to the copied text so the bot can route
# the download even when the copy loses Telegram's forward metadata.
RESOURCE_LINK_FOR_CID_MARKER_RE = re.compile(
    r"(?:ed2k://|magnet:\?|115\.com/s/|115cdn(?:\d+)?\.|115\.com/upload|anxia\.com)",
    re.IGNORECASE,
)


def _append_offline_cid_marker(text: str, restricted_entry: dict) -> str:
    """Append a `cid=<值>` marker line for the bot when the channel entry
    configures offline_target_cid and the message carries a resource link."""
    marker = str((restricted_entry or {}).get('offline_target_cid') or '').strip()
    if not marker:
        return text
    body = str(text or '')
    if not RESOURCE_LINK_FOR_CID_MARKER_RE.search(body):
        return text
    if re.search(rf"(?:cid|目录|目标)\s*[:=]\s*{re.escape(marker)}", body, re.IGNORECASE):
        return text
    return body.rstrip() + f"\ncid={marker}"



@dataclass(frozen=True)
class HdhiveLinkHit:
    hdhive_url: str
    display_text: str
    source: str


def _extract_hdhive_slug(hdhive_url: str) -> Optional[str]:
    if not hdhive_url:
        return None
    m = re.search(r"/resource/(?:115/)?([0-9A-Za-z]{16,64})(?:[/?#]|$)", hdhive_url)
    if m:
        return m.group(1)
    # Best-effort fallback
    tail = hdhive_url.rstrip('/').split('/')[-1]
    tail = tail.split('?', 1)[0].split('#', 1)[0]
    return tail or None


_hdhive_resolve_cache: Dict[str, Tuple[float, Optional[str]]] = {}
_HDHIVE_CACHE_TTL_SECONDS = 6 * 60 * 60
_HDHIVE_NEGATIVE_CACHE_TTL_SECONDS = 5 * 60
_HDHIVE_UNLOCK_RECENT_REUSE_SECONDS = 2 * 60 * 60
_HDHIVE_UNLOCK_INFLIGHT_WAIT_SECONDS = 180
_HDHIVE_UNLOCK_INFLIGHT_LOCK = threading.Lock()
_HDHIVE_UNLOCK_INFLIGHT: Dict[str, dict] = {}
_HDHIVE_UNLOCK_EPISODE_STATE_LOCK = threading.Lock()
_HDHIVE_UNLOCK_EPISODE_STATE_CACHE: Optional[Dict[str, dict]] = None
_HDHIVE_UNLOCK_EPISODE_STATE_MAX_ITEMS = 3000
_ALBUM_FOLDER_CACHE_MAX = 1000
_album_folder_cache: Dict[int, str] = {}
_download_requeue_tasks: set = set()

_download_attempt_timestamps: Dict[int, deque] = {}
_download_dedup_cache: Dict[str, float] = {}
_download_risk_stats = {
    'blocked_total': 0,
    'reasons': {},
    'last_blocked_reason': '',
    'last_blocked_at': '',
}

_download_queue_stats = {
    'queue_size': 0,
    'maxsize': 0,
    'queued_total': 0,
    'dropped_total': 0,
    'last_queued_at': '',
    'last_dropped_at': '',
    'last_drop_reason': '',
    'last_alert_at': '',
    'config_concurrency': 0,
    'effective_concurrency': 0,
    'throttle_active': False,
    'throttle_target_concurrency': 0,
    'throttle_threshold': 0,
    'throttle_recover_threshold': 0,
    'last_throttle_at': '',
    'last_throttle_reason': '',
    'updated_at': '',
}


def _load_hdhive_unlock_episode_state() -> Dict[str, dict]:
    global _HDHIVE_UNLOCK_EPISODE_STATE_CACHE
    with _HDHIVE_UNLOCK_EPISODE_STATE_LOCK:
        if isinstance(_HDHIVE_UNLOCK_EPISODE_STATE_CACHE, dict):
            return _HDHIVE_UNLOCK_EPISODE_STATE_CACHE

        state: Dict[str, dict] = {}
        try:
            if os.path.exists(HDHIVE_UNLOCK_EPISODE_STATE_FILE):
                with open(HDHIVE_UNLOCK_EPISODE_STATE_FILE, 'r', encoding='utf-8') as f:
                    raw = json.load(f)
                if isinstance(raw, dict):
                    resources = raw.get("resources")
                    if isinstance(resources, dict):
                        for key, value in resources.items():
                            if isinstance(key, str) and key.strip() and isinstance(value, dict):
                                state[key.strip()] = dict(value)
                    else:
                        # Backward compatibility: allow flat {slug: {...}} structure.
                        for key, value in raw.items():
                            if isinstance(key, str) and key.strip() and isinstance(value, dict):
                                state[key.strip()] = dict(value)
        except Exception:
            state = {}

        _HDHIVE_UNLOCK_EPISODE_STATE_CACHE = state
        return _HDHIVE_UNLOCK_EPISODE_STATE_CACHE


def _persist_hdhive_unlock_episode_state() -> None:
    with _HDHIVE_UNLOCK_EPISODE_STATE_LOCK:
        state = _HDHIVE_UNLOCK_EPISODE_STATE_CACHE if isinstance(_HDHIVE_UNLOCK_EPISODE_STATE_CACHE, dict) else {}
        if len(state) > _HDHIVE_UNLOCK_EPISODE_STATE_MAX_ITEMS:
            try:
                items = sorted(
                    state.items(),
                    key=lambda kv: float((kv[1] or {}).get("updated_at") or 0),
                    reverse=True,
                )[:_HDHIVE_UNLOCK_EPISODE_STATE_MAX_ITEMS]
                state = {k: v for k, v in items}
                _HDHIVE_UNLOCK_EPISODE_STATE_CACHE.clear()
                _HDHIVE_UNLOCK_EPISODE_STATE_CACHE.update(state)
            except Exception:
                pass

        payload = {"resources": state}
    try:
        _atomic_write_json(HDHIVE_UNLOCK_EPISODE_STATE_FILE, payload, indent=2)
    except Exception:
        pass


def _get_hdhive_unlock_episode_entry(slug: str) -> dict:
    key = str(slug or "").strip()
    if not key:
        return {}
    state = _load_hdhive_unlock_episode_state()
    entry = state.get(key)
    return dict(entry) if isinstance(entry, dict) else {}


def _set_hdhive_unlock_episode_entry(
    slug: str,
    *,
    episode_marker: str,
    title: str = "",
    resolved_url: str = "",
    unlock_points: Optional[int] = None,
    resolve_note: str = "",
) -> None:
    key = str(slug or "").strip()
    marker = str(episode_marker or "").strip()
    resolved = str(resolved_url or "").strip()
    if not key:
        return
    if not marker and not resolved:
        return
    state = _load_hdhive_unlock_episode_state()
    with _HDHIVE_UNLOCK_EPISODE_STATE_LOCK:
        current = state.get(key) if isinstance(state.get(key), dict) else {}
        updated = dict(current or {})
        if marker:
            updated["episode_marker"] = marker
        if isinstance(title, str) and title.strip():
            updated["title"] = title.strip()[:220]
        if resolved:
            updated["resolved_url"] = resolved
        parsed_points = _coerce_hdhive_unlock_points(unlock_points)
        if parsed_points is not None:
            updated["unlock_points"] = parsed_points
        elif resolved:
            updated.pop("unlock_points", None)
        if isinstance(resolve_note, str) and resolve_note.strip():
            updated["resolve_note"] = resolve_note.strip()[:800]
        elif resolved:
            updated.pop("resolve_note", None)
        updated["updated_at"] = float(time.time())
        state[key] = updated
    _persist_hdhive_unlock_episode_state()


def _get_hdhive_recent_unlocked_url(slug: str) -> str:
    key = str(slug or "").strip()
    if not key:
        return ""
    entry = _get_hdhive_unlock_episode_entry(key)
    if str(entry.get("episode_marker") or "").strip():
        return ""
    resolved = str(entry.get("resolved_url") or "").strip()
    if not resolved:
        return ""
    try:
        updated_at = float(entry.get("updated_at") or 0)
    except Exception:
        updated_at = 0.0
    if updated_at <= 0:
        return ""
    if (time.time() - updated_at) > _HDHIVE_UNLOCK_RECENT_REUSE_SECONDS:
        return ""
    return resolved


def _get_hdhive_recent_unlocked_result(slug: str) -> Tuple[str, str]:
    resolved = _get_hdhive_recent_unlocked_url(slug)
    if not resolved:
        return "", ""
    entry = _get_hdhive_unlock_episode_entry(slug)
    note = str(entry.get("resolve_note") or "").strip()
    points = _coerce_hdhive_unlock_points(entry.get("unlock_points"))
    if points is not None:
        note = _append_hdhive_unlock_points_note(note, points)
    return resolved, note


def _hdhive_unlock_inflight_key(slug: str, fallback_url: str = "") -> str:
    key = str(slug or "").strip()
    if key:
        return key
    return str(fallback_url or "").strip()


def _begin_hdhive_unlock_inflight(key: str) -> Tuple[bool, Optional[dict]]:
    clean_key = str(key or "").strip()
    if not clean_key:
        return True, None
    with _HDHIVE_UNLOCK_INFLIGHT_LOCK:
        existing = _HDHIVE_UNLOCK_INFLIGHT.get(clean_key)
        if isinstance(existing, dict):
            return False, existing
        entry = {"event": threading.Event(), "result": None}
        _HDHIVE_UNLOCK_INFLIGHT[clean_key] = entry
        return True, entry


def _finish_hdhive_unlock_inflight(key: str, entry: Optional[dict], result: Tuple[Optional[str], str]) -> None:
    clean_key = str(key or "").strip()
    if not clean_key or not isinstance(entry, dict):
        return
    with _HDHIVE_UNLOCK_INFLIGHT_LOCK:
        entry["result"] = result
        event = entry.get("event")
        if isinstance(event, threading.Event):
            event.set()
        if _HDHIVE_UNLOCK_INFLIGHT.get(clean_key) is entry:
            _HDHIVE_UNLOCK_INFLIGHT.pop(clean_key, None)


def _wait_hdhive_unlock_inflight(entry: Optional[dict]) -> Optional[Tuple[Optional[str], str]]:
    if not isinstance(entry, dict):
        return None
    event = entry.get("event")
    if not isinstance(event, threading.Event):
        return None
    event.wait(_HDHIVE_UNLOCK_INFLIGHT_WAIT_SECONDS)
    result = entry.get("result")
    if isinstance(result, tuple) and len(result) == 2:
        return result
    return None


def _persist_download_risk_stats():
    try:
        _atomic_dump_json_file(DOWNLOAD_RISK_STATS_FILE, _download_risk_stats, indent=2)
    except Exception:
        pass


def _record_download_risk_block(reason: str):
    reason_key = (reason or 'unknown').strip()
    _download_risk_stats['blocked_total'] = int(_download_risk_stats.get('blocked_total', 0)) + 1
    reasons = _download_risk_stats.setdefault('reasons', {})
    reasons[reason_key] = int(reasons.get(reason_key, 0)) + 1
    _download_risk_stats['last_blocked_reason'] = reason_key
    _download_risk_stats['last_blocked_at'] = time.strftime('%Y-%m-%d %H:%M:%S')
    _persist_download_risk_stats()


def _persist_download_queue_stats():
    try:
        _atomic_dump_json_file(DOWNLOAD_QUEUE_STATS_FILE, _download_queue_stats, indent=2)
    except Exception:
        pass


def _update_download_queue_stats(
    action: str,
    *,
    queue_size: Optional[int] = None,
    reason: str = "",
    apply_throttle: bool = True,
) -> None:
    if queue_size is None:
        try:
            queue_size = download_queue.qsize()
        except Exception:
            queue_size = 0
    _download_queue_stats['queue_size'] = int(queue_size or 0)
    _download_queue_stats['maxsize'] = int(DOWNLOAD_QUEUE_MAXSIZE or 0)
    now_str = time.strftime('%Y-%m-%d %H:%M:%S')
    action = (action or '').strip().lower()
    if action == 'enqueue':
        _download_queue_stats['queued_total'] = int(_download_queue_stats.get('queued_total', 0)) + 1
        _download_queue_stats['last_queued_at'] = now_str
    elif action == 'drop':
        _download_queue_stats['dropped_total'] = int(_download_queue_stats.get('dropped_total', 0)) + 1
        _download_queue_stats['last_dropped_at'] = now_str
        _download_queue_stats['last_drop_reason'] = (reason or '').strip()
    if apply_throttle:
        try:
            _maybe_auto_throttle(int(queue_size or 0))
        except Exception:
            pass

    throttle_cfg = _get_download_queue_throttle_config(current_config if isinstance(current_config, dict) else {})
    _download_queue_stats['config_concurrency'] = int(CONFIG_DOWNLOAD_CONCURRENCY or 0)
    _download_queue_stats['effective_concurrency'] = int(DOWNLOAD_CONCURRENCY or 0)
    _download_queue_stats['throttle_active'] = bool(
        DOWNLOAD_CONCURRENCY_OVERRIDE is not None and DOWNLOAD_CONCURRENCY_OVERRIDE < CONFIG_DOWNLOAD_CONCURRENCY
    )
    _download_queue_stats['throttle_target_concurrency'] = int(DOWNLOAD_CONCURRENCY_OVERRIDE or 0)
    _download_queue_stats['throttle_threshold'] = int(throttle_cfg.get('threshold', 0) or 0)
    _download_queue_stats['throttle_recover_threshold'] = int(throttle_cfg.get('recover_threshold', 0) or 0)
    _download_queue_stats['updated_at'] = now_str
    _persist_download_queue_stats()


def _coerce_telegram_entity_target(target):
    if isinstance(target, int) and not isinstance(target, bool):
        return target
    text = str(target or "").strip()
    if re.fullmatch(r"-?\d+", text):
        return int(text)
    return text


def _parse_notify_targets(raw: str) -> List:
    items = []
    for part in re.split(r'[,\n]+', str(raw or '')):
        value = (part or '').strip()
        if not value:
            continue
        items.append(_coerce_telegram_entity_target(value))
    return items


def _get_download_queue_alert_config(cfg: dict) -> dict:
    alert_cfg = {}
    if isinstance(cfg, dict):
        alert_cfg = cfg.get('download_queue_alert') if isinstance(cfg.get('download_queue_alert'), dict) else {}
    enabled = bool(alert_cfg.get('enabled', False))
    threshold = int(alert_cfg.get('threshold', 100) or 100)
    cooldown = int(alert_cfg.get('cooldown_seconds', 600) or 600)
    notify_ids_raw = (alert_cfg.get('notify_user_ids') or '').strip()
    if not notify_ids_raw:
        notify_ids_raw = (cfg.get('self_service_notify_user_ids') or cfg.get('self_service_target_user_ids') or '').strip() if isinstance(cfg, dict) else ''
    targets = _parse_notify_targets(notify_ids_raw)
    return {
        'enabled': enabled,
        'threshold': max(1, threshold),
        'cooldown_seconds': max(30, cooldown),
        'targets': targets,
    }


def _get_download_queue_throttle_config(cfg: dict) -> dict:
    throttle_cfg = {}
    if isinstance(cfg, dict):
        throttle_cfg = cfg.get('download_queue_throttle') if isinstance(cfg.get('download_queue_throttle'), dict) else {}

    enabled = bool(throttle_cfg.get('enabled', True))
    threshold = int(throttle_cfg.get('threshold', 0) or 0)
    if threshold <= 0:
        threshold = int(_get_download_queue_alert_config(cfg).get('threshold', 100) or 100)

    min_concurrency = int(throttle_cfg.get('min_concurrency', 1) or 1)
    recover_threshold = int(throttle_cfg.get('recover_threshold', 0) or 0)
    if recover_threshold <= 0 or recover_threshold >= threshold:
        recover_threshold = max(1, int(threshold * 0.7))
        if recover_threshold >= threshold:
            recover_threshold = max(1, threshold - 1)

    return {
        'enabled': enabled,
        'threshold': max(1, threshold),
        'recover_threshold': max(0, recover_threshold),
        'min_concurrency': max(1, min_concurrency),
    }


def _compute_throttled_concurrency(queue_size: int, base_concurrency: int, threshold: int, min_concurrency: int) -> Optional[int]:
    if queue_size < threshold:
        return None
    if base_concurrency <= 1:
        return None
    if threshold <= 0:
        return None
    desired = int((base_concurrency * threshold) // max(queue_size, 1))
    desired = max(min_concurrency, min(base_concurrency, desired))
    if desired >= base_concurrency:
        return None
    return max(1, desired)


def _maybe_auto_throttle(queue_size: int) -> None:
    cfg = _get_download_queue_throttle_config(current_config if isinstance(current_config, dict) else {})
    if not cfg.get('enabled'):
        if DOWNLOAD_CONCURRENCY_OVERRIDE is not None:
            _set_download_concurrency_override(
                None,
                queue_size=queue_size,
                threshold=int(cfg.get('threshold', 0) or 0),
                announce=False,
                reason="自动降速已关闭",
                persist_stats=False,
            )
        return

    base = int(CONFIG_DOWNLOAD_CONCURRENCY or 0)
    threshold = int(cfg.get('threshold', 0) or 0)
    recover_threshold = int(cfg.get('recover_threshold', 0) or 0)
    min_concurrency = int(cfg.get('min_concurrency', 1) or 1)

    if base <= 1:
        if DOWNLOAD_CONCURRENCY_OVERRIDE is not None:
            _set_download_concurrency_override(
                None,
                queue_size=queue_size,
                threshold=threshold,
                announce=False,
                reason="并发已是最低值",
                persist_stats=False,
            )
        return

    if queue_size >= threshold:
        desired = _compute_throttled_concurrency(queue_size, base, threshold, min_concurrency)
        if desired is None:
            if DOWNLOAD_CONCURRENCY_OVERRIDE is not None:
                _set_download_concurrency_override(
                    None,
                    queue_size=queue_size,
                    threshold=threshold,
                    announce=False,
                    reason="无需降速",
                    persist_stats=False,
                )
            return
        if DOWNLOAD_CONCURRENCY_OVERRIDE != desired:
            _set_download_concurrency_override(
                desired,
                queue_size=queue_size,
                threshold=threshold,
                announce=True,
                reason=f"队列积压 {queue_size}/{DOWNLOAD_QUEUE_MAXSIZE}",
                persist_stats=False,
            )
        return

    if queue_size <= recover_threshold and DOWNLOAD_CONCURRENCY_OVERRIDE is not None:
        _set_download_concurrency_override(
            None,
            queue_size=queue_size,
            threshold=threshold,
            announce=True,
            reason=f"队列回落 {queue_size}/{DOWNLOAD_QUEUE_MAXSIZE}",
            persist_stats=False,
        )


def _schedule_download_queue_alert(queue_size: int) -> None:
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    cfg = _get_download_queue_alert_config(current_config if isinstance(current_config, dict) else {})
    if not cfg.get('enabled'):
        return
    if queue_size < cfg.get('threshold', 0):
        return
    targets = cfg.get('targets') or []
    if not targets:
        return
    now_ts = time.time()
    last_alert_ts = float(_download_queue_stats.get('last_alert_ts', 0) or 0)
    if now_ts - last_alert_ts < cfg.get('cooldown_seconds', 600):
        return
    _download_queue_stats['last_alert_ts'] = now_ts
    _download_queue_stats['last_alert_at'] = time.strftime('%Y-%m-%d %H:%M:%S')
    _persist_download_queue_stats()
    message = (
        f"⚠️ 下载队列积压: {queue_size}/{DOWNLOAD_QUEUE_MAXSIZE}\n"
        f"时间: {_download_queue_stats.get('last_alert_at')}"
    )
    loop.create_task(_send_download_queue_alert(targets, message))


async def _send_download_queue_alert(targets: List, message: str) -> None:
    if not targets:
        return
    if not client or not client.is_connected():
        return
    for tid in targets:
        try:
            await client.send_message(tid, message)
        except Exception as e:
            log_message(f"下载队列告警发送失败: target={tid} err={e}")


def _get_download_risk_control_config() -> Dict[str, float]:
    risk_cfg = (current_config or {}).get('download_risk_control', {}) if isinstance(current_config, dict) else {}
    if not isinstance(risk_cfg, dict):
        risk_cfg = {}

    enabled = bool(risk_cfg.get('enabled', True))
    per_channel_max = int(risk_cfg.get('per_channel_max_downloads_per_minute', 6) or 0)
    duplicate_cooldown = int(risk_cfg.get('duplicate_cooldown_seconds', 300) or 0)
    max_single_file_size_mb = int(risk_cfg.get('max_single_file_size_mb', 4096) or 0)
    min_free_space_gb = float(risk_cfg.get('min_free_space_gb', 5) or 0)
    timeout_dynamic_enabled = bool(risk_cfg.get('download_timeout_dynamic_enabled', True))
    timeout_base_seconds = int(risk_cfg.get('download_timeout_base_seconds', 1800) or 0)
    timeout_max_seconds = int(risk_cfg.get('download_timeout_max_seconds', 10800) or 0)
    timeout_buffer_seconds = int(risk_cfg.get('download_timeout_buffer_seconds', 300) or 0)
    timeout_min_speed_mb_s = float(risk_cfg.get('download_timeout_min_speed_mb_s', 1.0) or 0)

    return {
        'enabled': enabled,
        'per_channel_max_downloads_per_minute': max(0, per_channel_max),
        'duplicate_cooldown_seconds': max(0, duplicate_cooldown),
        'max_single_file_size_mb': max(0, max_single_file_size_mb),
        'min_free_space_gb': max(0.0, min_free_space_gb),
        'download_timeout_dynamic_enabled': timeout_dynamic_enabled,
        'download_timeout_base_seconds': max(60, timeout_base_seconds),
        'download_timeout_max_seconds': max(60, timeout_max_seconds),
        'download_timeout_buffer_seconds': max(0, timeout_buffer_seconds),
        'download_timeout_min_speed_mb_s': max(0.1, timeout_min_speed_mb_s),
    }


def _compute_download_timeout_seconds(expected_size: int) -> int:
    cfg = _get_download_risk_control_config()
    base_timeout = int(cfg.get('download_timeout_base_seconds', 1800) or 1800)
    max_timeout = int(cfg.get('download_timeout_max_seconds', 10800) or 10800)
    buffer_seconds = int(cfg.get('download_timeout_buffer_seconds', 300) or 300)
    min_speed_mb_s = float(cfg.get('download_timeout_min_speed_mb_s', 1.0) or 1.0)
    dynamic_enabled = bool(cfg.get('download_timeout_dynamic_enabled', True))

    if max_timeout < base_timeout:
        max_timeout = base_timeout

    if (not dynamic_enabled) or expected_size <= 0:
        return max(60, min(base_timeout, max_timeout))

    expected_seconds = int((expected_size / (1024 * 1024)) / min_speed_mb_s) + buffer_seconds
    timeout = max(base_timeout, expected_seconds)
    timeout = min(timeout, max_timeout)
    return max(60, timeout)


def _build_download_fingerprint(msg, restricted_channel_id: int) -> str:
    document = getattr(msg, 'document', None)
    if document and getattr(document, 'id', None):
        return f"ch:{restricted_channel_id}:doc:{document.id}:{getattr(document, 'size', 0)}"

    video = getattr(msg, 'video', None)
    if video and getattr(video, 'id', None):
        return f"ch:{restricted_channel_id}:video:{video.id}:{getattr(video, 'size', 0)}"

    photo = getattr(msg, 'photo', None)
    if photo and getattr(photo, 'id', None):
        return f"ch:{restricted_channel_id}:photo:{photo.id}"

    grouped_id = getattr(msg, 'grouped_id', None)
    if grouped_id:
        return f"ch:{restricted_channel_id}:group:{grouped_id}:msg:{msg.id}"

    return f"ch:{restricted_channel_id}:msg:{msg.id}"


def _cleanup_download_risk_state(now_ts: float, window_seconds: int, dedup_cooldown_seconds: int):
    for channel_id in list(_download_attempt_timestamps.keys()):
        ts_queue = _download_attempt_timestamps.get(channel_id)
        if not ts_queue:
            _download_attempt_timestamps.pop(channel_id, None)
            continue
        while ts_queue and (now_ts - ts_queue[0]) > window_seconds:
            ts_queue.popleft()
        if not ts_queue:
            _download_attempt_timestamps.pop(channel_id, None)

    if dedup_cooldown_seconds <= 0:
        return
    expire_before = now_ts - dedup_cooldown_seconds
    for fp in list(_download_dedup_cache.keys()):
        if _download_dedup_cache.get(fp, 0) < expire_before:
            _download_dedup_cache.pop(fp, None)


def _check_download_risk_controls(*, restricted_channel_id: int, download_directory: str, msg, expected_size: int) -> Tuple[bool, str, int]:
    cfg = _get_download_risk_control_config()
    if not cfg.get('enabled'):
        return True, '', 0

    now_ts = time.time()
    window_seconds = 60
    per_channel_max = int(cfg.get('per_channel_max_downloads_per_minute', 0) or 0)
    dedup_cooldown_seconds = int(cfg.get('duplicate_cooldown_seconds', 0) or 0)
    max_single_file_size_mb = int(cfg.get('max_single_file_size_mb', 0) or 0)
    min_free_space_gb = float(cfg.get('min_free_space_gb', 0) or 0)

    _cleanup_download_risk_state(now_ts, window_seconds, dedup_cooldown_seconds)

    def blocked(reason: str, retry_after: int = 0) -> Tuple[bool, str, int]:
        _record_download_risk_block(reason)
        return False, reason, max(0, int(retry_after or 0))

    if max_single_file_size_mb > 0 and expected_size > 0:
        max_size_bytes = max_single_file_size_mb * 1024 * 1024
        if expected_size > max_size_bytes:
            return blocked(f"文件体积超限: {expected_size / (1024 * 1024):.1f}MB > {max_single_file_size_mb}MB")

    if min_free_space_gb > 0 and download_directory:
        try:
            _, _, free_bytes = shutil.disk_usage(download_directory)
            min_free_bytes = int(min_free_space_gb * 1024 * 1024 * 1024)
            if free_bytes < min_free_bytes:
                return blocked(
                    f"磁盘剩余空间不足: {free_bytes / (1024 ** 3):.2f}GB < {min_free_space_gb:.2f}GB"
                )
        except Exception as e:
            log_message(f"下载风控: 磁盘空间检查失败，继续下载。原因: {e}", level="DEBUG")

    if per_channel_max > 0:
        channel_queue = _download_attempt_timestamps.setdefault(restricted_channel_id, deque())
        while channel_queue and (now_ts - channel_queue[0]) > window_seconds:
            channel_queue.popleft()
        if len(channel_queue) >= per_channel_max:
            oldest_ts = channel_queue[0] if channel_queue else now_ts
            retry_after = max(1, int(window_seconds - (now_ts - oldest_ts)) + 1)
            return blocked(f"频道每分钟下载上限触发: {len(channel_queue)}/{per_channel_max}", retry_after=retry_after)

    if dedup_cooldown_seconds > 0:
        fingerprint = _build_download_fingerprint(msg, restricted_channel_id)
        last_ts = _download_dedup_cache.get(fingerprint)
        if last_ts and (now_ts - last_ts) < dedup_cooldown_seconds:
            remaining = max(1, int(dedup_cooldown_seconds - (now_ts - last_ts)) + 1)
            return blocked(f"重复下载冷却中，剩余 {remaining}s", retry_after=remaining)

    if per_channel_max > 0:
        _download_attempt_timestamps[restricted_channel_id].append(now_ts)

    return True, '', 0


def _mark_download_dedup_completed(msg, restricted_channel_id: int) -> None:
    cfg = _get_download_risk_control_config()
    if not cfg.get('enabled'):
        return
    dedup_cooldown_seconds = int(cfg.get('duplicate_cooldown_seconds', 0) or 0)
    if dedup_cooldown_seconds <= 0:
        return
    fingerprint = _build_download_fingerprint(msg, restricted_channel_id)
    _download_dedup_cache[fingerprint] = time.time()


def _schedule_delayed_download_requeue(task: dict, delay_seconds: int) -> None:
    retry_count = int(task.get('_risk_retries') or 0)
    if retry_count >= 5:
        log_message(f"下载任务风控延迟重试超过上限 (5次)，放弃: msg={getattr(task.get('msg'), 'id', '?')}")
        return
    new_task = dict(task)
    new_task['_risk_retries'] = retry_count + 1

    async def _requeue():
        try:
            await asyncio.sleep(max(1, int(delay_seconds)))
            ok, reason = _enqueue_download_task(new_task)
            if not ok:
                log_message(f"风控延迟重入队失败 ({reason}): msg={getattr(new_task.get('msg'), 'id', '?')}")
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            log_message(f"风控延迟重入队异常: {exc}")

    t = asyncio.create_task(_requeue())
    _download_requeue_tasks.add(t)
    t.add_done_callback(_download_requeue_tasks.discard)


def _make_download_part_path(final_path: str, msg_id: int) -> str:
    directory, filename = os.path.split(final_path)
    candidate = f"{final_path}.part"
    if len(os.path.basename(candidate).encode('utf-8')) <= 240:
        return candidate
    return os.path.join(directory, f".tgdl-{msg_id}-{os.getpid()}.part")


def _cleanup_partial_file(path: str) -> None:
    if not path:
        return
    try:
        if os.path.exists(path):
            os.remove(path)
    except Exception as exc:
        log_message(f"清理残缺临时文件失败: {path} err={exc}")


def _resolve_non_conflicting_path(file_path: str, msg_id: int) -> str:
    """避免同名覆盖：若目标文件已存在，附加消息ID和序号。"""
    if not os.path.exists(file_path):
        return file_path

    directory, filename = os.path.split(file_path)
    base, ext = os.path.splitext(filename)

    candidate = os.path.join(directory, f"{base}_msg{msg_id}{ext}")
    if not os.path.exists(candidate):
        return candidate

    index = 1
    while True:
        candidate = os.path.join(directory, f"{base}_msg{msg_id}_{index}{ext}")
        if not os.path.exists(candidate):
            return candidate
        index += 1


def _extract_document_filename(msg) -> str:
    document = _get_primary_document(msg)
    if not document:
        return ''
    try:
        for attr in getattr(document, 'attributes', []) or []:
            file_name = getattr(attr, 'file_name', None)
            if file_name:
                return str(file_name)
    except Exception:
        pass
    return ''


def _get_primary_document(msg):
    document = getattr(msg, 'document', None)
    if document:
        return document

    media = getattr(msg, 'media', None)
    if isinstance(media, MessageMediaDocument):
        return getattr(media, 'document', None)

    if isinstance(media, MessageMediaWebPage):
        webpage = getattr(media, 'webpage', None)
        return getattr(webpage, 'document', None)

    return None


def _is_video_like_message(msg) -> bool:
    if getattr(msg, 'video', None) or getattr(msg, 'video_note', None) or getattr(msg, 'gif', None):
        return True

    document = _get_primary_document(msg)

    if not document:
        return False

    mime_type = (getattr(document, 'mime_type', '') or '').lower()
    if mime_type.startswith('video/'):
        return True

    try:
        for attr in getattr(document, 'attributes', []) or []:
            if attr.__class__.__name__ == 'DocumentAttributeVideo':
                return True
            if attr.__class__.__name__ == 'DocumentAttributeAnimated':
                return True
    except Exception:
        pass

    filename = _extract_document_filename(msg).lower()
    if filename:
        video_exts = ('.mp4', '.mkv', '.mov', '.webm', '.avi', '.flv', '.mpeg', '.mpg', '.m4v', '.3gp', '.gif')
        if filename.endswith(video_exts):
            return True

    if mime_type in ('image/gif', 'application/x-mpegurl'):
        return True

    return False


def _build_media_trace(msg) -> str:
    """构建可读的媒体追踪信息，便于定位漏检。"""
    try:
        media = getattr(msg, 'media', None)
        media_cls = media.__class__.__name__ if media else 'None'
        document = _get_primary_document(msg)
        mime_type = (getattr(document, 'mime_type', '') or '') if document else ''
        attributes = []
        if document and getattr(document, 'attributes', None):
            attributes = [a.__class__.__name__ for a in document.attributes]
        file_name = _extract_document_filename(msg)

        return (
            f"media={media_cls}, mime={mime_type or '-'}, attrs={attributes or []}, "
            f"file={file_name or '-'}, flags=(video={bool(getattr(msg, 'video', None))},"
            f" video_note={bool(getattr(msg, 'video_note', None))}, gif={bool(getattr(msg, 'gif', None))},"
            f" photo={bool(getattr(msg, 'photo', None))}, audio={bool(getattr(msg, 'audio', None) or getattr(msg, 'voice', None))})"
        )
    except Exception as e:
        return f"trace_build_failed={e}"


def _get_hdhive_base_url() -> str:
    try:
        base_url = (current_config or {}).get('hdhive_base_url', '')  # type: ignore[name-defined]
    except Exception:
        base_url = ''
    base_url = (base_url or 'https://re0.me').strip()
    if not base_url:
        base_url = 'https://re0.me'
    return base_url.rstrip('/')


def _get_hdhive_open_api_key() -> str:
    try:
        return ((current_config or {}).get('hdhive_open_api_key', '') or '').strip()  # type: ignore[name-defined]
    except Exception:
        return ''


def _get_hdhive_open_api_tokens(config_obj: Optional[dict] = None) -> Tuple[str, str]:
    try:
        cfg = config_obj if isinstance(config_obj, dict) else (current_config or {})  # type: ignore[name-defined]
    except Exception:
        cfg = {}
    return (
        str((cfg or {}).get('hdhive_open_api_access_token') or '').strip(),
        str((cfg or {}).get('hdhive_open_api_refresh_token') or '').strip(),
    )


def _persist_hdhive_open_api_tokens(access_token: str = '', refresh_token: str = '') -> None:
    access_token = str(access_token or '').strip()
    refresh_token = str(refresh_token or '').strip()
    if not access_token and not refresh_token:
        return
    with _HDHIVE_OPEN_API_TOKEN_LOCK:
        try:
            cfg = current_config if isinstance(current_config, dict) else load_config()  # type: ignore[name-defined]
        except Exception:
            cfg = load_config()
        changed = False
        if access_token and access_token != str(cfg.get('hdhive_open_api_access_token') or ''):
            cfg['hdhive_open_api_access_token'] = access_token
            changed = True
        if refresh_token and refresh_token != str(cfg.get('hdhive_open_api_refresh_token') or ''):
            cfg['hdhive_open_api_refresh_token'] = refresh_token
            changed = True
        if changed:
            save_config(cfg)


def _reserve_hdhive_open_api_slot(
    url: str,
    api_key: str,
    *,
    now_ts: Optional[float] = None,
    window_seconds: int = _HDHIVE_OPEN_API_RATE_LIMIT_WINDOW_SECONDS,
    max_requests: int = _HDHIVE_OPEN_API_RATE_LIMIT_MAX_REQUESTS,
) -> float:
    return _hdhive_openapi.reserve_hdhive_open_api_slot(
        url,
        api_key,
        now_ts=now_ts,
        window_seconds=window_seconds,
        max_requests=max_requests,
        cache=_HDHIVE_OPEN_API_RATE_LIMIT_CACHE,
        lock=_HDHIVE_OPEN_API_RATE_LIMIT_LOCK,
    )


def _wait_for_hdhive_open_api_slot(url: str, api_key: str) -> None:
    _hdhive_openapi.wait_for_hdhive_open_api_slot(
        url,
        api_key,
        max_requests=_HDHIVE_OPEN_API_RATE_LIMIT_MAX_REQUESTS,
        window_seconds=_HDHIVE_OPEN_API_RATE_LIMIT_WINDOW_SECONDS,
        cache=_HDHIVE_OPEN_API_RATE_LIMIT_CACHE,
        lock=_HDHIVE_OPEN_API_RATE_LIMIT_LOCK,
    )


def _hdhive_open_api_backoff_key(url: str, api_key: str) -> Tuple[str, str]:
    return _hdhive_openapi.hdhive_open_api_backoff_key(url, api_key)


def _get_hdhive_open_api_backoff_seconds(url: str, api_key: str, *, now_ts: Optional[float] = None) -> int:
    return _hdhive_openapi.get_hdhive_open_api_backoff_seconds(
        url,
        api_key,
        now_ts=now_ts,
        cache=_HDHIVE_OPEN_API_BACKOFF_CACHE,
        lock=_HDHIVE_OPEN_API_BACKOFF_LOCK,
    )


def _set_hdhive_open_api_backoff(url: str, api_key: str, seconds: int) -> None:
    _hdhive_openapi.set_hdhive_open_api_backoff(
        url,
        api_key,
        seconds,
        max_seconds=_HDHIVE_OPEN_API_BACKOFF_MAX_SECONDS,
        cache=_HDHIVE_OPEN_API_BACKOFF_CACHE,
        lock=_HDHIVE_OPEN_API_BACKOFF_LOCK,
    )


def _hdhive_open_api_base_from_url(url: str) -> str:
    return _hdhive_openapi.hdhive_open_api_base_from_url(url, default_base="")


def _extract_hdhive_open_api_token_pair(resp: dict, old_refresh_token: str = '') -> Tuple[str, str]:
    return _hdhive_openapi.extract_hdhive_open_api_token_pair(resp, old_refresh_token)


def _config_bool(value, default: bool = False) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return default
    text = str(value).strip().lower()
    if text in {"1", "true", "yes", "on", "enabled", "enable", "开启", "启用"}:
        return True
    if text in {"0", "false", "no", "off", "disabled", "disable", "关闭", "禁用"}:
        return False
    return default


def _get_hdhive_runtime_config(config_obj: Optional[dict] = None) -> dict:
    if isinstance(config_obj, dict):
        return config_obj
    try:
        if isinstance(current_config, dict):  # type: ignore[name-defined]
            return current_config  # type: ignore[name-defined]
    except Exception:
        pass
    return load_config()


def _normalize_hdhive_auto_unlock_max_points(raw, default: int = 0) -> int:
    """影巢自动解锁积分上限：0 = 不限制；>0 时解锁请求携带 max_score 封顶。
    仅作用于监控频道的自动解锁；自助解析（app.py）不走此限制。"""
    return _hdhive_openapi.normalize_hdhive_auto_unlock_max_points(raw, default)


def _get_hdhive_auto_unlock_max_points(config_obj: Optional[dict] = None) -> int:
    cfg = _get_hdhive_runtime_config(config_obj)
    return _normalize_hdhive_auto_unlock_max_points((cfg or {}).get("hdhive_auto_unlock_max_points"))


def _hdhive_is_score_cap_refusal(resp) -> bool:
    """判定解锁失败是否为「积分超封顶」类拒绝。

    命中后监控自动解锁应终止回退链：这是人工设定的上限，换通道重试没意义。
    来源：Symedia 预检（"resource score X exceeds max_score Y"）、
    中转站/影巢服务端的封顶拒绝、max_score 相关错误码。
    """
    if not isinstance(resp, dict):
        return False
    code = str(resp.get("code") or "").strip().upper()
    if code in {"MAX_SCORE_EXCEEDED", "SCORE_CAP_EXCEEDED", "SCORE_LIMIT_EXCEEDED"}:
        return True
    msg = str(resp.get("message") or resp.get("description") or "")
    if "exceeds max_score" in msg:
        return True
    return ("超过积分上限" in msg) or ("超出积分上限" in msg) or ("超过积分封顶" in msg) or ("超出积分封顶" in msg)


_HDHIVE_OPEN_API_META_PATHS = frozenset({
    "/api/open/ping",
    "/api/open/quota",
    "/api/open/usage",
    "/api/open/usage/today",
})


def _hdhive_open_api_requires_user_token(url: str) -> bool:
    return _hdhive_openapi.hdhive_open_api_requires_user_token(url)


def _hdhive_open_api_missing_secret_response() -> dict:
    return _hdhive_openapi.hdhive_open_api_missing_secret_response()


def _hdhive_open_api_user_required_response() -> dict:
    return _hdhive_openapi.hdhive_open_api_user_required_response()


def _hdhive_open_api_refresh_access_token(
    base_url: str,
    api_key: str,
    refresh_token: str,
    *,
    timeout: int = 20,
) -> dict:
    return _hdhive_openapi.hdhive_open_api_refresh_access_token(
        base_url,
        api_key,
        refresh_token,
        timeout=timeout,
        request_fn=_requests_request,
    )


def _parse_retry_after_seconds(value, default_seconds: int = 20) -> int:
    return _hdhive_openapi.parse_retry_after_seconds(value, default_seconds=default_seconds)


def _hdhive_open_api_request(
    method: str,
    url: str,
    api_key: str,
    json_body: dict = None,
    timeout: int = 20,
    *,
    access_token: Optional[str] = None,
    refresh_token: Optional[str] = None,
) -> dict:
    return _hdhive_openapi.hdhive_open_api_request(
        method,
        url,
        api_key,
        json_body=json_body,
        timeout=timeout,
        access_token=access_token,
        refresh_token=refresh_token,
        get_tokens_fn=_get_hdhive_open_api_tokens,
        persist_tokens_fn=_persist_hdhive_open_api_tokens,
        refresh_fn=_hdhive_open_api_refresh_access_token,
        request_fn=_requests_request,
        max_requests=_HDHIVE_OPEN_API_RATE_LIMIT_MAX_REQUESTS,
        window_seconds=_HDHIVE_OPEN_API_RATE_LIMIT_WINDOW_SECONDS,
        rate_limit_cache=_HDHIVE_OPEN_API_RATE_LIMIT_CACHE,
        rate_limit_lock=_HDHIVE_OPEN_API_RATE_LIMIT_LOCK,
        backoff_cache=_HDHIVE_OPEN_API_BACKOFF_CACHE,
        backoff_lock=_HDHIVE_OPEN_API_BACKOFF_LOCK,
        backoff_max_seconds=_HDHIVE_OPEN_API_BACKOFF_MAX_SECONDS,
        rate_limit_codes=_HDHIVE_OPEN_API_RATE_LIMIT_CODES,
        default_base_url="",
    )


def _hdhive_open_api_unlock(base_url: str, api_key: str, slug: str, *, max_score: int = 0) -> dict:
    api_base = base_url.rstrip("/") + "/api/open"
    url = f"{api_base}/resources/unlock"
    json_body = {"slug": slug}
    if max_score and int(max_score) > 0:
        json_body["max_score"] = int(max_score)
    return _hdhive_open_api_request("POST", url, api_key, json_body=json_body)


def _normalize_hdhive_open_api_relay_base_url(raw_base_url: str) -> str:
    return _hdhive_openapi.normalize_hdhive_open_api_relay_base_url(raw_base_url)


def _hdhive_relay_log_clean_value(value) -> str:
    return re.sub(r"\s+", " ", str("" if value is None else value)).strip()[:240]


def _hdhive_relay_log_action_from_path(path: str) -> str:
    text = "/" + str(path or "").strip().lstrip("/")
    lowered = text.lower()
    for key in ("status", "search", "resolve", "transfer", "unlock", "resources", "check_resource", "revoke"):
        if key in lowered:
            return key
    return text.strip("/") or "-"


# HDHive link extraction, OpenAPI/Symedia/Relay bridge clients, 115 URL resolution, and retry queue processing.
# (extracted to app/services/telegram_hdhive_service.py; re-exported here for compatibility).
from app.services.telegram_hdhive_service import (
    _append_hdhive_relay_bridge_client_log,
    _hdhive_relay_unlock_log_fields,
    _get_hdhive_open_api_relay_config,
    _hdhive_open_api_relay_request,
    _hdhive_open_api_relay_unlock,
    _normalize_hdhive_symedia_bridge_cloud_type,
    _hdhive_symedia_bridge_storage_from_cloud_type,
    _normalize_hdhive_symedia_bridge_relay_base_url,
    _hdhive_symedia_bridge_api_base,
    _get_hdhive_symedia_bridge_relay_config,
    _get_hdhive_symedia_bridge_config,
    _hdhive_symedia_bridge_token_cache_key,
    _hdhive_symedia_bridge_login,
    _hdhive_symedia_bridge_relay_request,
    _hdhive_symedia_bridge_request,
    _hdhive_is_hdhive_resource_url,
    _is_hdhive_host,
    _hdhive_symedia_bridge_storage_from_url,
    _hdhive_resource_url_for_slug,
    _hdhive_symedia_bridge_normalize_api_path,
    _hdhive_symedia_bridge_share_resolve_paths,
    _hdhive_is_115_url,
    _hdhive_symedia_bridge_extract_115_share_url,
    _hdhive_symedia_bridge_response_message,
    _hdhive_symedia_bridge_resolve_115_share_url,
    _coerce_hdhive_unlock_points,
    _hdhive_open_api_extract_unlock_points,
    _append_hdhive_unlock_points_note,
    _build_hdhive_full_url,
    _normalize_115_url,
    _normalize_hdhive_direct_share_url,
    _hdhive_direct_share_success_note,
    _build_hdhive_direct_url,
    _extract_hdhive_urls_from_text,
    _extract_hdhive_hits_from_message,
    _pick_real_url_from_response,
    _extract_hdhive_page_title,
    _is_generic_hdhive_title,
    _fetch_hdhive_resource_title_sync,
    _extract_hdhive_episode_marker,
    _resolve_hdhive_115_url_sync,
    _resolve_hdhive_115_url_with_note_uncached_sync,
    _resolve_hdhive_115_url_with_note_sync,
    resolve_hdhive_115_url_with_note,
    _get_hdhive_resolve_retry_settings,
    _hdhive_resolve_is_transient,
    _hdhive_retry_short_reason,
    _load_hdhive_resolve_retry_queue,
    _save_hdhive_resolve_retry_queue,
    _enqueue_hdhive_resolve_retry,
    _notify_hdhive_retry_result,
    _process_hdhive_resolve_retries,
    _hdhive_resolve_retry_worker,
    convert_message_hdhive_links,
)

# ---------------------------------------------------------------------------
# HDHive 解析瞬时故障自动重试
#
# 桥接机器失联、服务端 502/503/504、网络抖动都属于瞬时故障，隔几分钟重试
# 通常就能成功。解析失败被判定为瞬时故障时进入持久化重试队列（进程重启
# 不丢），由后台协程延迟重试；成功后把真实链接发回原转发目标——目标里
# 包含 Bot 时 Bot 会自动接续转存，实现「失败 → 几分钟后自动转存成功」。
# 消息统一使用「【HDHive重试】」标记，注意它不能进入 bot_monitor 的
# MONITOR_RELAY_MARKERS 忽略名单，否则 Bot 不会处理其中的真实链接。
# ---------------------------------------------------------------------------

HDHIVE_RESOLVE_RETRY_QUEUE_FILE = os.path.join(CONFIG_DIR, 'hdhive_resolve_retry_queue.json')
HDHIVE_RESOLVE_RETRY_SCAN_SECONDS = 30
HDHIVE_RESOLVE_RETRY_DEFAULT_DELAY_MINUTES = 5
HDHIVE_RESOLVE_RETRY_DEFAULT_MAX_ATTEMPTS = 5
HDHIVE_RESOLVE_RETRY_MAX_ENTRIES = 200
HDHIVE_RESOLVE_RETRY_HINT_MAX_CHARS = 500

_HDHIVE_RESOLVE_TRANSIENT_RE = re.compile(
    r"(?:\bHTTP\s*5\d\d\b|\b(?:500|502|503|504)\b|Bad\s*Gateway|Gateway\s*Timeout"
    r"|Service\s*Unavailable|Internal\s*Server\s*Error|网关|<!doctype\b|<html\b"
    r"|网络错误|NETWORK_ERROR|timed?\s*out|超时"
    r"|connection\s*(?:refused|reset|aborted|error)|连接(?:失败|中断|被拒绝|重置|异常)"
    r"|remote\s*(?:server|host)|远程(?:主机|服务器)|暂时不可用|失联)",
    re.IGNORECASE,
)

_HDHIVE_RESOLVE_RETRY_LOCK = threading.Lock()
_hdhive_retry_worker_task = None


def _ensure_hdhive_retry_worker() -> None:
    global _hdhive_retry_worker_task
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return
    if _hdhive_retry_worker_task is None or _hdhive_retry_worker_task.done():
        _hdhive_retry_worker_task = asyncio.create_task(_hdhive_resolve_retry_worker())


def _find_telegram_split_index(text: str, hard_limit: int) -> int:
    if hard_limit <= 0:
        return 0
    if len(text) <= hard_limit:
        return len(text)
    for sep in ("\n", " "):
        idx = text.rfind(sep, 0, hard_limit + 1)
        if idx > 0:
            return idx
    return hard_limit


def _split_text_for_telegram_messages(
    text: str,
    max_length: int = TELEGRAM_TEXT_MESSAGE_MAX_LENGTH,
) -> List[str]:
    normalized = str(text or "").strip()
    if not normalized:
        return []
    if max_length <= 0:
        return [normalized]

    chunks: List[str] = []
    remaining = normalized
    while remaining:
        if len(remaining) <= max_length:
            chunks.append(remaining)
            break

        split_idx = _find_telegram_split_index(remaining, max_length)
        if split_idx <= 0:
            split_idx = max_length
        chunk = remaining[:split_idx].strip()
        if not chunk:
            chunk = remaining[:max_length]
            split_idx = len(chunk)
        chunks.append(chunk)

        remaining = remaining[split_idx:]
        if remaining and remaining[0] in ("\n", " "):
            remaining = remaining[1:]
        remaining = remaining.strip()

    return [item for item in chunks if item]


def _message_contains_guangya_link(msg, text: str = "") -> bool:
    """Detect Guangya links in text, entities, buttons, or a web preview."""
    candidates = [str(text or "")]
    for ent in getattr(msg, 'entities', None) or []:
        candidates.append(str(getattr(ent, 'url', None) or ''))
    markup = getattr(msg, 'reply_markup', None)
    buttons = []
    for row in getattr(markup, 'rows', None) or []:
        buttons.extend(getattr(row, 'buttons', None) or [])
    for row in getattr(msg, 'buttons', None) or []:
        buttons.extend(row if isinstance(row, (list, tuple)) else [row])
    for button in buttons:
        raw = getattr(button, 'button', None) or button
        button_type = getattr(raw, 'type', None)
        candidates.extend((
            str(getattr(button, 'url', None) or ''),
            str(getattr(raw, 'url', None) or ''),
            str(getattr(button_type, 'url', None) or ''),
            str(getattr(raw, 'copy_text', None) or ''),
            str(getattr(button_type, 'copy_text', None) or ''),
        ))
    webpage = getattr(getattr(msg, 'media', None), 'webpage', None)
    candidates.extend((str(getattr(webpage, 'url', None) or ''), str(getattr(webpage, 'display_url', None) or '')))
    return any('guangyapan.com' in candidate.lower() for candidate in candidates)


def _append_message_button_links(msg, text: str, *, resolved_hdhive: bool = False) -> Tuple[str, bool]:
    """将 URL/复制按钮的链接补到正文，兼容新版 Telegram 按钮结构。"""
    buttons = []
    markup = getattr(msg, 'reply_markup', None)
    for row in getattr(markup, 'rows', None) or []:
        buttons.extend(getattr(row, 'buttons', None) or [])
    for row in getattr(msg, 'buttons', None) or []:
        buttons.extend(row if isinstance(row, (list, tuple)) else [row])

    seen = set()
    links = []
    for button in buttons:
        raw = getattr(button, 'button', None) or button
        button_type = getattr(raw, 'type', None)
        url = str(
            getattr(button, 'url', None)
            or getattr(raw, 'url', None)
            or getattr(button_type, 'url', None)
            or getattr(raw, 'copy_text', None)
            or getattr(button_type, 'copy_text', None)
            or ''
        ).strip()
        try:
            parsed = urlparse(url)
        except ValueError:
            continue
        if parsed.scheme.lower() not in ('http', 'https') or not parsed.netloc:
            continue
        if resolved_hdhive and HDHIVE_115_URL_RE.search(url):
            continue
        if url in seen:
            continue
        seen.add(url)
        if url in text:
            continue
        label = str(getattr(button, 'text', None) or getattr(raw, 'text', None) or '').strip()
        links.append(f"{label}：{url}" if label and label != url else url)
    return (text + '\n\n' + '\n'.join(links) if links else text), bool(seen)


def _formatting_entities_for_unchanged_text_copy(msg, copied_text: str, chunk_count: int):
    """Reuse Telegram entities only while their original offsets remain valid."""
    original_text = getattr(msg, 'message', None) or ""
    if chunk_count != 1 or not original_text or (
        copied_text != original_text and not copied_text.startswith(original_text + '\n')
    ):
        return None
    entities = getattr(msg, 'entities', None) or []
    return list(entities) if entities else None


def _split_media_caption_and_followups(
    text: str,
    caption_limit: int = TELEGRAM_MEDIA_CAPTION_MAX_LENGTH,
    message_limit: int = TELEGRAM_TEXT_MESSAGE_MAX_LENGTH,
) -> Tuple[str, List[str]]:
    normalized = str(text or "").strip()
    if not normalized:
        return "", []
    if len(normalized) <= caption_limit:
        return normalized, []

    split_idx = _find_telegram_split_index(normalized, caption_limit)
    if split_idx <= 0:
        split_idx = caption_limit
    caption = normalized[:split_idx].strip()
    if not caption:
        caption = normalized[:caption_limit]
        split_idx = len(caption)

    remaining = normalized[split_idx:]
    if remaining and remaining[0] in ("\n", " "):
        remaining = remaining[1:]
    remaining = remaining.strip()
    # A media caption may be delivered to the bot target as a new incoming
    # message.  Preserve the HDHive relay marker on every continuation so the
    # bot can ignore the already-processed result instead of interpreting an
    # ed2k chunk as a fresh user request.
    continuation_prefix = ""
    if "【HDHive解析】" in normalized:
        continuation_prefix = "【HDHive解析续】\n"
    chunk_limit = max(1, message_limit - len(continuation_prefix))
    overflow_chunks = _split_text_for_telegram_messages(remaining, max_length=chunk_limit)
    if continuation_prefix:
        overflow_chunks = [f"{continuation_prefix}{chunk}" for chunk in overflow_chunks]

    continuation_hint = "…\n\n[其余内容见后续消息]"
    if overflow_chunks and len(caption) + len(continuation_hint) <= caption_limit:
        caption = f"{caption}{continuation_hint}"

    return caption, overflow_chunks


def _should_send_copy_instead_of_forward(
    media_type_detected: str,
    convert_hdhive_enabled: bool,
    has_hdhive: bool,
    has_button_links: bool = False,
) -> bool:
    """Decide whether to resend a rewritten copy instead of forwarding the original message.

    URL buttons are flattened into the copied text because Telegram can strip
    inline keyboards when a user forwards a resource card to a bot. Messages
    without converted links or URL buttons retain their original forwarding policy.
    """
    if has_hdhive or has_button_links:
        return True
    if convert_hdhive_enabled:
        return False
    return media_type_detected == 'text'

async def message_queue_loop():
    """Background loop to send pending messages from app.py"""
    log_message("消息发送队列轮询已启动。")
    while True:
        try:
            try:
                sender_mode = str((current_config or {}).get('self_service_notify_sender', 'telegram_monitor')).lower()
            except Exception:
                sender_mode = 'telegram_monitor'
            if sender_mode not in ('telegram_monitor', 'userbot', 'telegram', 'tg'):
                await asyncio.sleep(3)
                continue

            if client is None or not client.is_connected():
                await asyncio.sleep(2)
                continue

            if os.path.exists(MESSAGE_QUEUE_FILE):
                pending = []
                # Use a lock-free approach for simplicity, but we should be careful
                # We'll read, clear the file, then process
                try:
                    with open(MESSAGE_QUEUE_FILE, 'r+', encoding='utf-8') as f:
                        content = f.read().strip()
                        if content:
                            pending = json.loads(content)
                            f.seek(0)
                            f.truncate()
                except Exception as e:
                    log_message(f"读取消息队列失败: {e}")
                
                if pending:
                    for msg in pending:
                        chat_id = msg.get('chat_id')
                        text = msg.get('text')
                        if chat_id and text:
                            try:
                                log_message(f"发送队列消息到 {chat_id}...")
                                await client.send_message(chat_id, text)
                            except Exception as e:
                                log_message(f"发送队列消息失败: {e}")
            
            await asyncio.sleep(2)
        except Exception as e:
            log_message(f"消息队列循环异常: {e}")
            await asyncio.sleep(5)

# Global client and configuration
client = None
current_config = load_config()
_CLIENT_CONNECT_LOCK = None

_TELEGRAM_CLIENT_TUNING_ENV = {
    "auto_reconnect": ("TELEGRAM_AUTO_RECONNECT", "TG_TELEGRAM_AUTO_RECONNECT"),
    "connection_retries": ("TELEGRAM_CONNECTION_RETRIES", "TG_TELEGRAM_CONNECTION_RETRIES"),
    "retry_delay": ("TELEGRAM_RETRY_DELAY", "TG_TELEGRAM_RETRY_DELAY"),
    "timeout": ("TELEGRAM_CONNECT_TIMEOUT", "TG_TELEGRAM_CONNECT_TIMEOUT"),
}
_TELEGRAM_HEARTBEAT_INTERVAL_ENV = (
    "TELEGRAM_HEARTBEAT_INTERVAL_SECONDS",
    "TG_TELEGRAM_HEARTBEAT_INTERVAL_SECONDS",
)


def _parse_bool_value(value, *, default: bool = False) -> bool:
    if value is None:
        return default
    text = str(value).strip().lower()
    if text in ("1", "true", "yes", "on", "enable", "enabled"):
        return True
    if text in ("0", "false", "no", "off", "disable", "disabled"):
        return False
    return default


def _first_env_value(names: Tuple[str, ...]) -> Optional[str]:
    for name in names:
        value = os.environ.get(name)
        if value is not None and str(value).strip() != "":
            return str(value).strip()
    return None


def _telegram_config_value(cfg: Optional[dict], key: str):
    if not isinstance(cfg, dict):
        return None
    telegram_cfg = cfg.get("telegram")
    if isinstance(telegram_cfg, dict) and key in telegram_cfg:
        return telegram_cfg.get(key)
    top_level_key = f"telegram_{key}"
    if top_level_key in cfg:
        return cfg.get(top_level_key)
    return None


def _resolve_int_setting(
    value,
    *,
    default: Optional[int],
    min_value: Optional[int] = None,
    max_value: Optional[int] = None,
) -> Optional[int]:
    if value is None or str(value).strip() == "":
        return default
    try:
        resolved = int(value)
    except Exception:
        return default
    if min_value is not None:
        resolved = max(min_value, resolved)
    if max_value is not None:
        resolved = min(max_value, resolved)
    return resolved


def _resolve_telegram_client_tuning(cfg: Optional[dict] = None) -> dict:
    cfg = cfg if isinstance(cfg, dict) else current_config
    auto_reconnect_value = _first_env_value(_TELEGRAM_CLIENT_TUNING_ENV["auto_reconnect"])
    if auto_reconnect_value is None:
        auto_reconnect_value = _telegram_config_value(cfg, "auto_reconnect")

    retries_value = _first_env_value(_TELEGRAM_CLIENT_TUNING_ENV["connection_retries"])
    if retries_value is None:
        retries_value = _telegram_config_value(cfg, "connection_retries")

    delay_value = _first_env_value(_TELEGRAM_CLIENT_TUNING_ENV["retry_delay"])
    if delay_value is None:
        delay_value = _telegram_config_value(cfg, "retry_delay")

    timeout_value = _first_env_value(_TELEGRAM_CLIENT_TUNING_ENV["timeout"])
    if timeout_value is None:
        timeout_value = _telegram_config_value(cfg, "connect_timeout")

    tuning = {
        # Let Telethon repair short transport interruptions in-place. The outer
        # monitor loop remains the fallback after these retries are exhausted.
        "auto_reconnect": _parse_bool_value(auto_reconnect_value, default=True),
        "connection_retries": _resolve_int_setting(
            retries_value,
            default=5,
            min_value=-1,
            max_value=100,
        ),
        "retry_delay": _resolve_int_setting(
            delay_value,
            default=3,
            min_value=1,
            max_value=300,
        ),
    }
    timeout = _resolve_int_setting(
        timeout_value,
        default=None,
        min_value=5,
        max_value=300,
    )
    if timeout is not None:
        tuning["timeout"] = timeout
    return tuning


def _resolve_telegram_heartbeat_interval_seconds(cfg: Optional[dict] = None) -> int:
    cfg = cfg if isinstance(cfg, dict) else current_config
    value = _first_env_value(_TELEGRAM_HEARTBEAT_INTERVAL_ENV)
    if value is None:
        value = _telegram_config_value(cfg, "heartbeat_interval_seconds")
    resolved = _resolve_int_setting(value, default=30, min_value=0, max_value=3600)
    return int(resolved if resolved is not None else 30)


def _resolve_telegram_transient_reconnect_delay_seconds(cfg: Optional[dict] = None) -> int:
    cfg = cfg if isinstance(cfg, dict) else current_config
    value = _first_env_value((
        "TELEGRAM_TRANSIENT_RECONNECT_DELAY_SECONDS",
        "TG_TELEGRAM_TRANSIENT_RECONNECT_DELAY_SECONDS",
    ))
    if value is None:
        value = _telegram_config_value(cfg, "transient_reconnect_delay_seconds")
    resolved = _resolve_int_setting(value, default=5, min_value=1, max_value=300)
    return int(resolved if resolved is not None else 5)


def _build_telegram_ping_request():
    ping_id = (time.time_ns() // 1000) & 0x7FFFFFFFFFFFFFFF
    return functions.PingRequest(ping_id=ping_id)


async def _telegram_connection_heartbeat_loop(target_client, interval_seconds: int) -> None:
    if not target_client or interval_seconds <= 0:
        return
    while True:
        await asyncio.sleep(interval_seconds)
        try:
            if not target_client.is_connected():
                return
        except Exception:
            return
        try:
            await target_client(_build_telegram_ping_request())
            debug_log(f"Telegram 心跳保活成功，间隔 {interval_seconds} 秒")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log_message(f"Telegram 心跳保活失败，准备重连: {e}")
            await _disconnect_client_safely(target_client)
            return


def _get_client_connect_lock() -> asyncio.Lock:
    global _CLIENT_CONNECT_LOCK
    if _CLIENT_CONNECT_LOCK is None:
        _CLIENT_CONNECT_LOCK = asyncio.Lock()
    return _CLIENT_CONNECT_LOCK


async def _disconnect_client_safely(target_client) -> None:
    if target_client is None:
        return
    try:
        await target_client.disconnect()
    except Exception as e:
        debug_log(f"断开 Telegram 客户端时忽略异常: {e}")


def _compute_reconnect_backoff_seconds(
    failure_count: int,
    *,
    base_delay: int = 5,
    max_delay: int = 300,
) -> int:
    try:
        count = int(failure_count)
    except Exception:
        count = 1
    if count <= 0:
        count = 1

    try:
        base = int(base_delay)
    except Exception:
        base = 5
    if base <= 0:
        base = 5

    try:
        cap = int(max_delay)
    except Exception:
        cap = 300
    if cap < base:
        cap = base

    # 5, 10, 20, 40, 80, 160, 300, 300...
    step = min(count - 1, 6)
    delay = base * (2 ** step)
    return max(base, min(delay, cap))


def _is_likely_transient_disconnect_error(err: Exception) -> bool:
    text = str(err or "").strip().lower()
    if not text:
        return False
    markers = (
        "server closed the connection",
        "0 bytes read on a total of 8 expected bytes",
        "incompletereaderror",
        "connection reset",
        "connection aborted",
        "broken pipe",
        "timed out",
        "timeout",
        "eof",
    )
    return any(marker in text for marker in markers)

# Semaphore for concurrency limiting
# Limit concurrent "expensive" operations (download/forward)
def _resolve_download_concurrency(cfg: dict) -> int:
    raw = None
    if isinstance(cfg, dict):
        raw = cfg.get('download_concurrency')
    if raw is None:
        raw = os.environ.get('TELEGRAM_DOWNLOAD_CONCURRENCY') or os.environ.get('DOWNLOAD_CONCURRENCY')
    try:
        val = int(raw)
    except Exception:
        val = 2
    return max(1, min(val, 8))


CONFIG_DOWNLOAD_CONCURRENCY = _resolve_download_concurrency(current_config)
DOWNLOAD_CONCURRENCY = CONFIG_DOWNLOAD_CONCURRENCY
DOWNLOAD_CONCURRENCY_OVERRIDE: Optional[int] = None
concurrency_semaphore = asyncio.Semaphore(DOWNLOAD_CONCURRENCY)
download_semaphore = asyncio.Semaphore(DOWNLOAD_CONCURRENCY)


def _set_effective_download_concurrency(new_val: int, *, announce: bool = False, reason: str = "") -> None:
    global DOWNLOAD_CONCURRENCY, concurrency_semaphore, download_semaphore
    try:
        new_val = int(new_val)
    except Exception:
        new_val = 1
    new_val = max(1, new_val)
    if new_val == DOWNLOAD_CONCURRENCY:
        return
    DOWNLOAD_CONCURRENCY = new_val
    concurrency_semaphore = asyncio.Semaphore(DOWNLOAD_CONCURRENCY)
    download_semaphore = asyncio.Semaphore(DOWNLOAD_CONCURRENCY)
    _ensure_download_workers(DOWNLOAD_CONCURRENCY)
    if announce:
        suffix = f"{reason}" if reason else ""
        log_message(f"下载并发已更新: {DOWNLOAD_CONCURRENCY}{suffix}")


def _set_download_concurrency_override(
    new_override: Optional[int],
    *,
    queue_size: int = 0,
    threshold: int = 0,
    announce: bool = True,
    reason: str = "",
    persist_stats: bool = True,
) -> None:
    global DOWNLOAD_CONCURRENCY_OVERRIDE
    prev_override = DOWNLOAD_CONCURRENCY_OVERRIDE
    prev_effective = DOWNLOAD_CONCURRENCY

    if new_override is not None:
        try:
            new_override = int(new_override)
        except Exception:
            new_override = None
    if new_override is not None:
        new_override = max(1, new_override)
        if new_override > CONFIG_DOWNLOAD_CONCURRENCY:
            new_override = CONFIG_DOWNLOAD_CONCURRENCY

    if new_override == prev_override:
        return

    now_str = time.strftime('%Y-%m-%d %H:%M:%S')

    if new_override is None:
        DOWNLOAD_CONCURRENCY_OVERRIDE = None
        _set_effective_download_concurrency(CONFIG_DOWNLOAD_CONCURRENCY, announce=False)
        _download_queue_stats['last_throttle_at'] = now_str
        _download_queue_stats['last_throttle_reason'] = reason or "队列恢复"
        if announce and prev_override is not None:
            log_message(f"队列恢复，下载并发已恢复: {prev_effective} -> {DOWNLOAD_CONCURRENCY}")
    else:
        DOWNLOAD_CONCURRENCY_OVERRIDE = new_override
        new_effective = min(CONFIG_DOWNLOAD_CONCURRENCY, new_override)
        _set_effective_download_concurrency(new_effective, announce=False)
        _download_queue_stats['last_throttle_at'] = now_str
        if reason:
            _download_queue_stats['last_throttle_reason'] = reason
        else:
            _download_queue_stats['last_throttle_reason'] = f"队列积压 {queue_size}/{DOWNLOAD_QUEUE_MAXSIZE}"
        if announce:
            log_message(
                f"队列积压触发降速: {prev_effective} -> {DOWNLOAD_CONCURRENCY} "
                f"(queue={queue_size}/{DOWNLOAD_QUEUE_MAXSIZE}, threshold={threshold})"
            )

    if persist_stats:
        _update_download_queue_stats('concurrency', apply_throttle=False)


def _resolve_download_queue_maxsize(cfg: dict) -> int:
    raw = None
    if isinstance(cfg, dict):
        raw = cfg.get('download_queue_maxsize')
    if raw is None:
        raw = os.environ.get('TELEGRAM_DOWNLOAD_QUEUE_MAXSIZE') or os.environ.get('DOWNLOAD_QUEUE_MAXSIZE')
    try:
        val = int(raw)
    except Exception:
        val = 200
    return max(10, min(val, 5000))


def _apply_download_queue_config(cfg: dict, *, announce: bool = False) -> None:
    global DOWNLOAD_QUEUE_MAXSIZE, download_queue
    new_val = _resolve_download_queue_maxsize(cfg)
    if new_val == DOWNLOAD_QUEUE_MAXSIZE:
        return
    DOWNLOAD_QUEUE_MAXSIZE = new_val
    try:
        download_queue._maxsize = DOWNLOAD_QUEUE_MAXSIZE
    except Exception:
        pass
    _update_download_queue_stats('resize')
    if announce:
        log_message(f"下载队列上限已更新: {DOWNLOAD_QUEUE_MAXSIZE}")


DOWNLOAD_QUEUE_MAXSIZE = _resolve_download_queue_maxsize(current_config)
download_queue: asyncio.Queue = asyncio.Queue(maxsize=DOWNLOAD_QUEUE_MAXSIZE)
_download_workers: list = []
_update_download_queue_stats('init', queue_size=0)


def _ensure_download_workers(target_count: int) -> None:
    if target_count <= 0:
        target_count = 1
    # Only create/cancel workers when event loop is running.
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return
    current = len(_download_workers)
    if current < target_count:
        for idx in range(current + 1, target_count + 1):
            task = asyncio.create_task(_download_worker(idx))
            _download_workers.append(task)
        log_message(f"下载队列工作线程已扩展为 {target_count} 个")
    elif current > target_count:
        for _ in range(current - target_count):
            task = _download_workers.pop()
            task.cancel()
        log_message(f"下载队列工作线程已收缩为 {target_count} 个")


def _apply_download_concurrency(cfg: dict, *, announce: bool = False) -> None:
    global CONFIG_DOWNLOAD_CONCURRENCY, DOWNLOAD_CONCURRENCY_OVERRIDE
    new_val = _resolve_download_concurrency(cfg)
    if new_val == CONFIG_DOWNLOAD_CONCURRENCY and DOWNLOAD_CONCURRENCY_OVERRIDE is None:
        return
    CONFIG_DOWNLOAD_CONCURRENCY = new_val
    if DOWNLOAD_CONCURRENCY_OVERRIDE is not None and DOWNLOAD_CONCURRENCY_OVERRIDE > CONFIG_DOWNLOAD_CONCURRENCY:
        DOWNLOAD_CONCURRENCY_OVERRIDE = CONFIG_DOWNLOAD_CONCURRENCY
    effective = CONFIG_DOWNLOAD_CONCURRENCY
    reason = ""
    if DOWNLOAD_CONCURRENCY_OVERRIDE is not None:
        effective = min(CONFIG_DOWNLOAD_CONCURRENCY, DOWNLOAD_CONCURRENCY_OVERRIDE)
        if DOWNLOAD_CONCURRENCY_OVERRIDE < CONFIG_DOWNLOAD_CONCURRENCY:
            reason = " (队列积压降速中)"
    _set_effective_download_concurrency(effective, announce=announce, reason=reason)
    _update_download_queue_stats('concurrency', apply_throttle=False)


def _resolve_startup_tv_whitelist_scan_limit(cfg: dict) -> int:
    raw = None
    if isinstance(cfg, dict):
        raw = cfg.get('startup_tv_whitelist_scan_limit')
    if raw is None:
        raw = os.environ.get('STARTUP_TV_WHITELIST_SCAN_LIMIT') or os.environ.get('TG_STARTUP_TV_WHITELIST_SCAN_LIMIT')
    try:
        val = int(raw)
    except Exception:
        val = STARTUP_TV_WHITELIST_SCAN_LIMIT
    return max(0, min(val, 200))

async def ensure_client_connected():
    """Ensures the Telethon client is connected and authenticated."""
    global client, current_config

    # Prioritize environment variables
    api_id_env = os.environ.get('TELEGRAM_API_ID')
    api_hash_env = os.environ.get('TELEGRAM_API_HASH')

    if api_id_env and api_hash_env:
        api_id = int(api_id_env)
        api_hash = api_hash_env
        log_message("使用环境变量中的 Telegram API 凭据。" )
    else:
        api_id = current_config['telegram'].get('api_id')
        api_hash = current_config['telegram'].get('api_hash')
        if api_id or api_hash:
            log_message("警告: 建议将 Telegram API 凭据存储在环境变量中而不是 config.json 中。" )

    # Construct full path for session file
    session_file_path = os.path.join(CONFIG_DIR, current_config['telegram'].get('session_name', 'telegram_monitor'))
    
    if not api_id or not api_hash:
        log_message("Telegram API 凭据未设置。无法启动监控。" )
        return False

    async with _get_client_connect_lock():
        # If client exists, always prefer reconnecting the same instance first.
        if client is not None:
            try:
                if client.is_connected():
                    if await client.is_user_authorized():
                        return True
                    log_message("现有客户端未授权。" )
                    await _disconnect_client_safely(client)
                    client = None
                else:
                    log_message("检测到现有 Telegram 客户端已断开，尝试复用会话重连...")
                    await client.connect()
                    if not await client.is_user_authorized():
                        log_message("Telethon 客户端未授权。请通过 Web UI 进行认证。" )
                        await _disconnect_client_safely(client)
                        client = None
                        return False
                    log_message("Telethon 客户端已连接并授权。" )
                    return True
            except FloodWaitError as e:
                log_message(f"遇到 FloodWaitError，等待 {e.seconds} 秒...")
                await asyncio.sleep(e.seconds)
                return False
            except Exception as e:
                log_message(f"复用现有 Telegram 会话重连失败: {e}")
                traceback.print_exc()
                stale_client = client
                client = None
                await _disconnect_client_safely(stale_client)

        # Attempt to create and connect client
        # Pre-configure the session database with WAL mode before creating client
        db_file = session_file_path + '.session'
        try:
            conn = sqlite3.connect(db_file, timeout=10)
            conn.execute('PRAGMA journal_mode=WAL')
            conn.execute('PRAGMA busy_timeout=10000')
            conn.commit()
            conn.close()
            log_message("✓ Session数据库已配置为WAL模式")
        except Exception as e:
            log_message(f"警告: 无法预配置数据库 (将继续): {e}")
        
        client_args = {
            'session': session_file_path,
            'api_id': api_id,
            'api_hash': api_hash,
        }
        client_args.update(_resolve_telegram_client_tuning(current_config))

        telethon_proxy = _build_telethon_proxy_from_config(current_config)
        if telethon_proxy:
            try:
                proxy_host = telethon_proxy[1] if len(telethon_proxy) > 1 else "?"
                proxy_port = telethon_proxy[2] if len(telethon_proxy) > 2 else "?"
                log_message(f"使用 Telegram 代理：{proxy_host}:{proxy_port}")
                client_args['proxy'] = telethon_proxy
            except Exception as e:
                log_message(f"解析 Telegram 代理配置失败，将不使用代理: {e}")
                traceback.print_exc()

        new_client = TelegramClient(**client_args) # Modified to use full path and proxy
        client = new_client
        try:
            log_message("尝试连接到 Telegram...")
            await new_client.connect()
            if not await new_client.is_user_authorized():
                log_message("Telethon 客户端未授权。请通过 Web UI 进行认证。" )
                await _disconnect_client_safely(new_client)
                if client is new_client:
                    client = None
                return False
            log_message("Telethon 客户端已连接并授权。" )
            return True
        except FloodWaitError as e:
            log_message(f"遇到 FloodWaitError，等待 {e.seconds} 秒...")
            await asyncio.sleep(e.seconds)
            await _disconnect_client_safely(new_client)
            if client is new_client:
                client = None
            return False
        except Exception as e:
            log_message(f"连接或授权 Telethon 客户端失败: {e}")
            traceback.print_exc() # Add this line
            await _disconnect_client_safely(new_client)
            if client is new_client:
                client = None
            return False

def _register_event_handlers():
    global _HANDLER_CLIENT
    if client is None:
        return
    if _HANDLER_CLIENT is client:
        return
    try:
        if _HANDLER_CLIENT is not None:
            _HANDLER_CLIENT.remove_event_handler(new_message_handler)
    except Exception:
        pass
    client.add_event_handler(new_message_handler, events.NewMessage())
    _HANDLER_CLIENT = client


async def _catch_up_missed_telegram_updates(target_client) -> None:
    """Replay updates missed while the client transport was disconnected."""
    catch_up = getattr(target_client, "catch_up", None)
    if not callable(catch_up):
        return
    try:
        await catch_up()
        log_message("Telegram 断线消息补拉完成。")
    except asyncio.CancelledError:
        raise
    except Exception as e:
        log_message(f"Telegram 断线消息补拉失败，将继续在线监听: {e}")


async def keep_client_connected():
    base_reconnect_delay = 5
    max_reconnect_delay = 300
    consecutive_failures = 0
    while True:
        sleep_seconds = base_reconnect_delay
        try:
            ok = await ensure_client_connected()
            if not ok:
                consecutive_failures += 1
                sleep_seconds = _compute_reconnect_backoff_seconds(
                    consecutive_failures,
                    base_delay=base_reconnect_delay,
                    max_delay=max_reconnect_delay,
                )
                log_message(f"Telegram 客户端暂不可用，{sleep_seconds} 秒后重试。")
                await asyncio.sleep(sleep_seconds)
                continue

            _register_event_handlers()
            _ensure_hdhive_retry_worker()
            active_client = client
            await _catch_up_missed_telegram_updates(active_client)
            started_at = time.monotonic()
            heartbeat_task = None
            heartbeat_interval = _resolve_telegram_heartbeat_interval_seconds(current_config)
            if heartbeat_interval > 0:
                log_message(f"Telegram 长连接心跳保活已启用，每 {heartbeat_interval} 秒发送一次 ping。")
                heartbeat_task = asyncio.create_task(
                    _telegram_connection_heartbeat_loop(active_client, heartbeat_interval)
                )
            try:
                await active_client.run_until_disconnected()
                online_seconds = int(max(0.0, time.monotonic() - started_at))
                consecutive_failures = 0
                sleep_seconds = _resolve_telegram_transient_reconnect_delay_seconds(current_config)
                log_message(f"Telegram 长连接已断开（在线 {online_seconds} 秒），{sleep_seconds} 秒后重连...")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                if _is_likely_transient_disconnect_error(e):
                    consecutive_failures = 0
                    sleep_seconds = _resolve_telegram_transient_reconnect_delay_seconds(current_config)
                    log_message(f"Telegram 网络连接中断，将在 {sleep_seconds} 秒后重连: {e}")
                else:
                    consecutive_failures += 1
                    sleep_seconds = _compute_reconnect_backoff_seconds(
                        consecutive_failures,
                        base_delay=base_reconnect_delay,
                        max_delay=max_reconnect_delay,
                    )
                    log_message(f"Telegram 长连接异常断开，将在 {sleep_seconds} 秒后重连: {e}")
                    traceback.print_exc()
            finally:
                if heartbeat_task is not None:
                    heartbeat_task.cancel()
                    try:
                        await heartbeat_task
                    except asyncio.CancelledError:
                        pass
                if active_client is not None and active_client.is_connected():
                    await _disconnect_client_safely(active_client)
        except Exception as e:
            consecutive_failures += 1
            sleep_seconds = _compute_reconnect_backoff_seconds(
                consecutive_failures,
                base_delay=base_reconnect_delay,
                max_delay=max_reconnect_delay,
            )
            log_message(f"重连检查失败，将在 {sleep_seconds} 秒后重试: {e}")
            traceback.print_exc()
        await asyncio.sleep(sleep_seconds)

async def reliable_action(action_name, coro_func, *args, **kwargs):
    """
    Executes a coroutine with automatic retry on FloodWaitError.
    Uses a semaphore to limit global concurrency.
    Includes a timeout mechanism to prevent indefinite hanging (e.g. stalled downloads).
    """
    timeout = kwargs.pop('timeout', 1800) # Default timeout 30 minutes
    max_retries = 5
    attempt = 0
    
    async with concurrency_semaphore:
        while attempt < max_retries:
            try:
                # Wrap the coroutine with a timeout
                return await asyncio.wait_for(coro_func(*args, **kwargs), timeout=timeout)
            except FloodWaitError as e:
                attempt += 1
                wait_time = e.seconds + 5 # Add a small buffer of 5 seconds
                log_message(f"[{action_name}] 遇到 FloodWaitError。等待 {wait_time} 秒后重试 (尝试次数: {attempt}/{max_retries})...")
                await asyncio.sleep(wait_time)
            except asyncio.TimeoutError:
                log_message(f"[{action_name}] 操作超时 ({timeout}秒)。放弃本次尝试。")
                # Usually timeout means network stuck, retrying immediately might help or might not.
                # Let's count it as a failure for now to release semaphore.
                return None 
            except Exception as e:
                log_message(f"[{action_name}] 发生错误: {e}")
                # traceback.print_exc() # Reduce noise for known errors
                # For non-flood errors, we stop retrying to avoid infinite loops on hard failures.
                raise e 
        
        log_message(f"[{action_name}] 超过最大重试次数，放弃操作。")
        return None


async def reliable_download_action(action_name, coro_func, *args, **kwargs):
    """
    Executes a coroutine with automatic retry on FloodWaitError.
    Uses a dedicated download semaphore to avoid blocking message forwarding.
    Includes a timeout mechanism to prevent indefinite hanging.
    """
    timeout = kwargs.pop('timeout', 1800)
    max_retries = 5
    attempt = 0

    async with download_semaphore:
        while attempt < max_retries:
            try:
                return await asyncio.wait_for(coro_func(*args, **kwargs), timeout=timeout)
            except FloodWaitError as e:
                attempt += 1
                wait_time = e.seconds + 5
                log_message(f"[{action_name}] 遇到 FloodWaitError。等待 {wait_time} 秒后重试 (尝试次数: {attempt}/{max_retries})...")
                await asyncio.sleep(wait_time)
            except asyncio.TimeoutError:
                log_message(f"[{action_name}] 操作超时 ({timeout}秒)。放弃本次尝试。")
                return None
            except Exception as e:
                log_message(f"[{action_name}] 发生错误: {e}")
                raise e

        log_message(f"[{action_name}] 超过最大重试次数，放弃操作。")
        return None


def _enqueue_download_task(task: dict) -> tuple[bool, str]:
    if download_queue is None:
        return False, "queue_not_ready"
    try:
        download_queue.put_nowait(task)
        _update_download_queue_stats('enqueue')
        _schedule_download_queue_alert(download_queue.qsize())
        return True, "queued"
    except asyncio.QueueFull:
        _update_download_queue_stats('drop', reason='queue_full')
        return False, "queue_full"


async def _download_worker(worker_id: int):
    log_message(f"下载队列 Worker#{worker_id} 已启动")
    while True:
        try:
            task = await download_queue.get()
            _update_download_queue_stats('dequeue')
            try:
                await _handle_download_task(task)
            except Exception as e:
                log_message(f"下载队列 Worker#{worker_id} 处理异常: {e}")
            finally:
                download_queue.task_done()
        except asyncio.CancelledError:
            log_message(f"下载队列 Worker#{worker_id} 已停止")
            break
        except Exception as e:
            log_message(f"下载队列 Worker#{worker_id} 循环异常: {e}")
            await asyncio.sleep(1)


async def _handle_download_task(task: dict) -> None:
    msg = task.get('msg')
    if not msg:
        return
    restricted_entry = task.get('restricted_entry') or {}
    restricted_channel_id = task.get('restricted_channel_id')
    media_type_detected = task.get('media_type_detected') or 'unknown'
    chat_id = task.get('chat_id')

    download_directory = (task.get('download_directory') or restricted_entry.get('download_directory') or '').strip()
    if not download_directory:
        log_message(f"跳过下载 {media_type_detected}，因为未配置下载目录。")
        return

    try:
        os.makedirs(download_directory, exist_ok=True)
    except Exception as e:
        log_message(f"创建下载目录失败: {download_directory} err={e}")
        return

    # Smart filename generation
    base_name = str(msg.id)
    download_target = msg
    primary_document = _get_primary_document(msg)
    if isinstance(getattr(msg, 'media', None), MessageMediaWebPage) and primary_document:
        download_target = primary_document
    original_ext = ".mp4"
    original_filename = None
    expected_size = 0

    if media_type_detected == 'photo':
        original_ext = ".jpg"
    elif media_type_detected == 'audio':
        original_ext = ".mp3"

    if primary_document:
        expected_size = primary_document.size if hasattr(primary_document, 'size') else 0
        for attr in getattr(primary_document, 'attributes', []) or []:
            if hasattr(attr, 'file_name') and attr.file_name:
                original_filename = attr.file_name
                if '.' in original_filename:
                    original_ext = os.path.splitext(original_filename)[1].lower()
                break

    if not original_filename:
        if msg.video and hasattr(msg.video, 'mime_type') and msg.video.mime_type:
            ext = get_extension_from_mime(msg.video.mime_type)
            if ext:
                original_ext = ext
            expected_size = msg.video.size if hasattr(msg.video, 'size') else 0
        elif primary_document and hasattr(primary_document, 'mime_type') and primary_document.mime_type:
            ext = get_extension_from_mime(primary_document.mime_type)
            if ext:
                original_ext = ext

    final_filename = ""
    final_folder_path = download_directory

    # Check for Album/Grouped Media
    if msg.grouped_id:
        try:
            search_min_id = msg.id - 10
            search_max_id = msg.id + 10
            nearby_msgs = await client.get_messages(
                chat_id,
                limit=50,
                min_id=search_min_id if search_min_id > 0 else 0,
                max_id=search_max_id
            )
            if nearby_msgs is None:
                nearby_msgs = []
            else:
                nearby_msgs = list(nearby_msgs)
            album_msgs = [m for m in nearby_msgs if m.grouped_id == msg.grouped_id]
            if not any(m.id == msg.id for m in album_msgs):
                album_msgs.append(msg)
            album_msgs.sort(key=lambda m: m.id)

            album_caption = ""
            for m in album_msgs:
                if m.message:
                    album_caption = m.message
                    break

            grouped_id_key = int(msg.grouped_id)
            folder_name = _album_folder_cache.get(grouped_id_key, "")
            if not folder_name:
                folder_name = str(msg.grouped_id)
                if album_caption:
                    keywords = extract_keywords(album_caption, limit=30)
                    if keywords:
                        folder_name = keywords
                _album_folder_cache[grouped_id_key] = folder_name
                while len(_album_folder_cache) > _ALBUM_FOLDER_CACHE_MAX:
                    _album_folder_cache.pop(next(iter(_album_folder_cache)), None)

            final_folder_path = os.path.join(download_directory, folder_name)
            os.makedirs(final_folder_path, exist_ok=True)

            try:
                type_sequence = []
                for m in album_msgs:
                    m_ext = ".jpg"
                    if m.video:
                        m_ext = ".mp4"
                    elif m.document:
                        if hasattr(m.document, 'mime_type') and m.document.mime_type:
                            m_ext = get_extension_from_mime(m.document.mime_type) or ("." + m.document.mime_type.split('/')[-1])
                    if m_ext == original_ext:
                        type_sequence.append(m.id)

                if msg.id in type_sequence:
                    index = type_sequence.index(msg.id) + 1
                else:
                    index = len(type_sequence) + 1
            except ValueError:
                index = msg.id

            final_filename = f"{folder_name}_{index}{original_ext}"
            log_message(
                f"检测到相册消息 (Group: {msg.grouped_id})。按类型编号 - {media_type_detected}: {index}。"
                f"归档至: '{folder_name}/{final_filename}'"
            )
        except Exception as e:
            final_filename = f"{base_name}{original_ext}"
    if not final_filename:
        try:
            channel_label = str(restricted_entry.get('channel_name') or '').strip()
            msg_date = getattr(msg, 'date', None)
            clean_stem = build_clean_video_stem(
                message_text=msg.message or "",
                original_filename=original_filename or "",
                channel_name=channel_label,
                msg_id=getattr(msg, 'id', 0) or 0,
                date_obj=msg_date,
                limit=50,
            )
            final_filename = f"{clean_stem or base_name}{original_ext}"
        except Exception:
            final_filename = f"{base_name}{original_ext}"

    file_path = os.path.join(final_folder_path, final_filename)
    safe_file_path = _resolve_non_conflicting_path(file_path, msg.id)
    if safe_file_path != file_path:
        log_message(f"检测到同名文件，改用防覆盖路径: {os.path.basename(safe_file_path)}")
    file_path = safe_file_path

    size_info = f" (预计 {expected_size / (1024*1024):.1f}MB)" if expected_size > 0 else ""
    source_url = _extract_first_url_from_text(msg.message or "")
    source_title = _extract_title_for_download(msg, original_filename or "")
    source_resolution = _extract_video_resolution_text(msg)
    details = []
    if source_url:
        details.append(f"原链接: {source_url}")
    if source_title:
        details.append(f"标题: {source_title}")
    if source_resolution:
        details.append(f"分辨率: {source_resolution}")
    detail_text = f" | {' | '.join(details)}" if details else ""
    log_message(f"开始下载 {media_type_detected}{size_info} 到 {file_path}...{detail_text}")

    can_download, risk_reason, retry_after = _check_download_risk_controls(
        restricted_channel_id=restricted_channel_id,
        download_directory=final_folder_path,
        msg=msg,
        expected_size=expected_size,
    )
    if not can_download:
        if retry_after > 0:
            log_message(f"触发下载风控，延迟 {retry_after}s 后非阻塞重入队: {risk_reason}")
            _schedule_delayed_download_requeue(task, retry_after)
        else:
            log_message(f"触发下载风控，已跳过下载: {risk_reason}")
        return

    part_path = _make_download_part_path(file_path, msg.id)
    try:
        progress_cb = None
        if expected_size > 50 * 1024 * 1024:
            progress_cb = create_progress_callback(file_path, media_type_detected)
        download_timeout = _compute_download_timeout_seconds(expected_size)
        log_message(
            f"下载超时设置 [{media_type_detected}]: {download_timeout}s "
            f"(文件大小: {expected_size / (1024 * 1024):.1f}MB)"
        )

        downloaded_file = await reliable_download_action(
            f"下载 {media_type_detected} {msg.id}",
            client.download_media,
            download_target,
            file=part_path,
            progress_callback=progress_cb,
            timeout=download_timeout,
        )

        if downloaded_file:
            actual_size = os.path.getsize(downloaded_file) if os.path.exists(downloaded_file) else 0
            if actual_size <= 0:
                _cleanup_partial_file(downloaded_file)
                _cleanup_partial_file(part_path)
                log_message(f"{media_type_detected} 下载结果为空文件，已清理临时文件。")
                return
            if expected_size > 0:
                size_diff_percent = abs(actual_size - expected_size) / expected_size * 100
                if size_diff_percent > 5:
                    _cleanup_partial_file(downloaded_file)
                    _cleanup_partial_file(part_path)
                    log_message(
                        f"下载文件大小异常，已拦截并清理残文件 - 预期{expected_size/(1024*1024):.1f}MB，"
                        f"实际{actual_size/(1024*1024):.1f}MB (差异{size_diff_percent:.1f}%)"
                    )
                    return
            target_path = _resolve_non_conflicting_path(file_path, msg.id)
            os.replace(downloaded_file, target_path)
            _mark_download_dedup_completed(msg, restricted_channel_id)
            completion_details = []
            if source_url:
                completion_details.append(f"原链接: {source_url}")
            if source_title:
                completion_details.append(f"标题: {source_title}")
            if source_resolution:
                completion_details.append(f"分辨率: {source_resolution}")
            completion_detail_text = f" | {' | '.join(completion_details)}" if completion_details else ""
            if expected_size > 0:
                log_message(
                    f"{media_type_detected} 已成功下载到 {target_path} "
                    f"({actual_size/(1024*1024):.1f}MB)。{completion_detail_text}"
                )
            else:
                log_message(f"{media_type_detected} 已成功下载到 {target_path}。{completion_detail_text}")
        else:
            _cleanup_partial_file(part_path)
            log_message(f"{media_type_detected} 下载失败，已清理临时文件。")
    except Exception as e:
        _cleanup_partial_file(part_path)
        log_message(f"{media_type_detected} 下载异常，已清理临时文件: {e}")

try:
    import emoji as _emoji_mod
except Exception:
    _emoji_mod = None

# Telegram message keyword/regex matching, drama title-scope extraction, channel whitelist evaluation, and filename sanitization.
# (extracted to app/services/telegram_filter_service.py; re-exported here for compatibility).
from app.services.telegram_filter_service import (
    _URL_HTTP_RE,
    _URL_WWW_RE,
    _URL_TG_RE,
    _MENTION_RE,
    _ILLEGAL_FILENAME_RE,
    _CTRL_WS_RE,
    _SEP_PUNCT_RE,
    _MULTI_WS_RE,
    _TOKEN_WORD_RE,
    _SINGLE_CJK_RE,
    _KEYWORD_STOPWORDS,
    _KEYWORD_NOISE_WORDS,
    _REGEX_META_CHARS,
    extract_keywords,
    sanitize_filename,
    build_clean_video_stem,
    _compile_keyword_regex,
    match_keyword,
    _normalize_keyword_list,
    _DRAMA_BODY_LINE_RE,
    _HASHTAG_RE,
    _TITLE_SCOPE_MAX_LINES,
    extract_title_match_scope,
    _evaluate_channel_whitelists,
    _extract_message_text_for_filter,
    _build_tv_whitelist_for_channel,
)

async def _startup_scan_tv_whitelist(limit: int = STARTUP_TV_WHITELIST_SCAN_LIMIT) -> None:
    if client is None:
        return
    restricted_channels = current_config.get('restricted_channels', [])
    if not restricted_channels:
        return
    channel_filters_cfg = load_channel_filters()

    for restricted_entry in restricted_channels:
        if restricted_entry.get('enabled', True) is False:
            continue
        restricted_channel_id = restricted_entry.get('channel_id')
        try:
            restricted_channel_id = int(restricted_channel_id)
        except (ValueError, TypeError):
            continue

        tv_whitelist = _build_tv_whitelist_for_channel(
            restricted_channel_id, channel_filters_cfg, use_drama_library=False)
        drama_terms = (
            _drama_whitelist_terms(channel_filters_cfg.get('drama', {}))
            if restricted_entry.get('use_drama_library', True) is not False
            else []
        )
        if not tv_whitelist and not drama_terms:
            continue

        try:
            recent_msgs = await client.get_messages(restricted_channel_id, limit=limit)
        except Exception as e:
            log_message(f"获取频道 {restricted_channel_id} 最近消息失败: {e}")
            continue

        if not recent_msgs:
            continue
        for msg in reversed(list(recent_msgs)):
            if not msg:
                continue
            message_text_for_filter = await _extract_message_text_for_filter(msg, restricted_channel_id)
            if not message_text_for_filter:
                continue
            message_text_lower = message_text_for_filter.lower()
            if any(match_keyword(keyword, message_text_for_filter, message_text_lower) for keyword in tv_whitelist):
                prefilter_hit = True
            else:
                # 大名单词条只在标题域匹配（防短标题误中简介正文）
                title_scope = extract_title_match_scope(message_text_for_filter)
                title_scope_lower = title_scope.lower()
                prefilter_hit = any(
                    match_keyword(keyword, title_scope, title_scope_lower)
                    for keyword in drama_terms
                )
            if not prefilter_hit:
                continue
            event = SimpleNamespace(chat_id=restricted_channel_id, message=msg, chat=getattr(msg, 'chat', None))
            try:
                await new_message_handler(event, backfill=True)
            except Exception as e:
                log_message(f"回溯处理消息失败: ch={restricted_channel_id} msg={getattr(msg, 'id', '-')}, err={e}")


# --- Message Handler ---
async def new_message_handler(event, *, backfill: bool = False):
    try:
        chat_title = "Unknown"
        if hasattr(event, 'chat') and hasattr(event.chat, 'title'):
            chat_title = event.chat.title
        debug_log(f" 收到原始消息 - 来源: {chat_title} (ID: {event.chat_id}) | MsgID: {event.message.id}")
    except Exception as e:
        debug_log(f" 解析消息来源时报错: {e}")

    msg = event.message
    if not msg:
        debug_log(" 消息内容为空，忽略")
        return

    # --- 全局黑名单检查 ---
    global_blacklist = current_config.get('global_blacklist_keywords', [])
    if global_blacklist and msg.message:
        msg_text = msg.message
        msg_text_lower = msg_text.lower()
        for keyword in global_blacklist:
            if match_keyword(keyword, msg_text, msg_text_lower):
                debug_log(f" 触发全局黑名单关键词 '{keyword}'，跳过消息 {msg.id}")
                return

    # Check for restricted channels first
    debug_log(f" 当前配置中有 {len(current_config.get('restricted_channels', []))} 个关注频道")
    for restricted_entry in current_config.get('restricted_channels', []):
        restricted_channel_id = restricted_entry.get('channel_id')
        try:
            restricted_channel_id = int(restricted_channel_id)
        except (ValueError, TypeError):
            continue

        if event.chat_id == restricted_channel_id:
            debug_log(f" 命中关注频道: {chat_title} ({restricted_channel_id})")

            if restricted_entry.get('enabled', True) is False:
                debug_log(f"频道 {restricted_channel_id} 任务已暂停，跳过消息 {getattr(msg, 'id', '-')}")
                return

            # --- Auto-update Channel Name if Empty ---
            if not restricted_entry.get('channel_name') and chat_title != "Unknown":
                try:
                    # Find index in actual config list
                    for i, entry in enumerate(current_config.get('restricted_channels', [])):
                        if int(entry.get('channel_id')) == event.chat_id:
                            current_config['restricted_channels'][i]['channel_name'] = chat_title
                            save_config(current_config)
                            log_message(f"已自动补全频道名称: {chat_title}")
                            break
                except Exception as e:
                    debug_log(f" 自动补全名称失败: {e}")

            msg = event.message
            if not msg:
                debug_log(" 消息内容为空，忽略")
                return

            media_trace = _build_media_trace(msg)

            message_text_for_filter = await _extract_message_text_for_filter(msg, event.chat_id)

            force_forward_all = bool(restricted_entry.get('force_forward_all', False))
            message_text_lower = message_text_for_filter.lower() if message_text_for_filter else ""
            tv_whitelist_hit = False

            if not force_forward_all:
                # tvchannel_filters.json 的全局/频道规则始终生效（无需旧开关）；
                # 追剧大名单有独立开关：关掉后该频道只用自定义黑白名单
                extra_blacklist = []
                extra_whitelist = []
                tv_drama_whitelist = []
                channel_filters_cfg = load_channel_filters()
                channel_filters = channel_filters_cfg.get('channels', {}) if isinstance(channel_filters_cfg, dict) else {}
                channel_rule = channel_filters.get(str(restricted_channel_id), {}) if isinstance(channel_filters, dict) else {}
                global_rule = channel_filters_cfg.get('global', {}) if isinstance(channel_filters_cfg, dict) else {}
                drama_rule = channel_filters_cfg.get('drama', {}) if isinstance(channel_filters_cfg, dict) else {}

                extra_blacklist = _normalize_keyword_list(global_rule.get('blacklist')) + _normalize_keyword_list(channel_rule.get('blacklist'))
                use_drama_library = restricted_entry.get('use_drama_library', True) is not False
                drama_terms = _drama_whitelist_terms(drama_rule) if use_drama_library else []
                # 大名单词条不再并入 extra_whitelist：它走标题域匹配（见
                # _evaluate_channel_whitelists），用户自定义关键词仍走全文匹配。
                extra_whitelist = (
                    _normalize_keyword_list(global_rule.get('whitelist'))
                    + _normalize_keyword_list(channel_rule.get('whitelist'))
                )
                tv_drama_whitelist = drama_terms

                # --- Blacklist Check ---
                blacklist = _normalize_keyword_list(restricted_entry.get('blacklist_keywords')) + extra_blacklist
                if blacklist and message_text_for_filter:
                    for keyword in blacklist:
                        if match_keyword(keyword, message_text_for_filter, message_text_lower):
                            if getattr(msg, 'media', None):
                                trace_log(
                                    f"[TRACE_SKIP] ch={restricted_channel_id} msg={msg.id} reason=blacklist keyword='{keyword}' | {media_trace}",
                                )
                            debug_log(f"在频道 {restricted_channel_id} 中检测到黑名单关键词或正则 '{keyword}'，跳过。")
                            return

                # --- Whitelist Check ---
                # The channel whitelist (configured in the monitor dialog) and the TV
                # whitelist are separate gates. When both exist, both must match.
                whitelist_allowed, tv_whitelist_hit, missed_whitelist = _evaluate_channel_whitelists(
                    message_text_for_filter,
                    restricted_entry.get('whitelist_keywords'),
                    extra_whitelist,
                    tv_drama_whitelist,
                    require_drama_library=use_drama_library,
                )
                if not whitelist_allowed:
                    if getattr(msg, 'media', None):
                        trace_log(
                            f"[TRACE_SKIP] ch={restricted_channel_id} msg={msg.id} "
                            f"reason={missed_whitelist}_whitelist_miss | {media_trace}",
                        )
                    whitelist_label = "频道白名单" if missed_whitelist == "channel" else "TV 追剧白名单"
                    debug_log(
                        f"在频道 {restricted_channel_id} 中未命中{whitelist_label}关键词或正则，"
                        f"跳过消息 {msg.id}。"
                    )
                    return
            else:
                debug_log("已开启强制转发，跳过黑白名单过滤。")

            # --- Detect Message Type ---
            media_type_detected = 'text'
            debug_log(f" 原始媒体: {media_trace}")

            if _is_video_like_message(msg):
                media_type_detected = 'video'
            elif msg.photo:
                media_type_detected = 'photo'
            elif msg.audio or msg.voice:
                media_type_detected = 'audio'
            elif isinstance(msg.media, MessageMediaDocument):
                media_type_detected = 'document'
            
            debug_log(f" 消息类型: {media_type_detected}")

            # --- Pre-check HDHive hits (used to override monitor type mismatch) ---
            target_user_ids_for_hdhive = restricted_entry.get('target_user_ids', [])
            has_hdhive_hit = False
            try:
                if target_user_ids_for_hdhive:
                    has_hdhive_hit = bool(_extract_hdhive_hits_from_message(msg))
            except Exception:
                has_hdhive_hit = False


            # --- Check Monitor Type ---
            monitor_types = restricted_entry.get('monitor_types')
            if isinstance(monitor_types, list) and monitor_types:
                normalized_types = [str(t).strip().lower() for t in monitor_types if str(t).strip()]
            else:
                single_type = str(restricted_entry.get('monitor_type', 'all')).strip().lower()
                normalized_types = [single_type] if single_type else ['all']

            type_allowed = ('all' in normalized_types) or (media_type_detected in normalized_types)
            if not type_allowed:
                if has_hdhive_hit:
                    debug_log(
                        f" 频道监控类型为 '{','.join(normalized_types)}'，"
                        f"但检测到 HDHive 链接，继续处理。"
                    )
                elif tv_whitelist_hit:
                    debug_log(
                        f" 频道监控类型为 '{','.join(normalized_types)}'，"
                        f"但 TV 白名单已命中，继续处理。"
                    )
                elif force_forward_all:
                    debug_log(
                        f" 频道监控类型为 '{','.join(normalized_types)}'，"
                        f"但已开启强制转发，继续处理。"
                    )
                else:
                    if getattr(msg, 'media', None):
                        trace_log(
                            f"[TRACE_SKIP] ch={restricted_channel_id} msg={msg.id} reason=monitor_type_mismatch "
                            f"configured={normalized_types} detected={media_type_detected} | {media_trace}"
                        )
                    debug_log(
                        f" 频道监控类型为 '{','.join(normalized_types)}'，"
                        f"与消息类型 '{media_type_detected}' 不匹配，跳过。"
                    )
                    return

            # --- Enable Forward/Download Flags ---
            download_directory = restricted_entry.get('download_directory', '').strip()
            should_forward = restricted_entry.get('keep_video_message', False)
            # If download_directory is set, we consider download enabled for non-text media
            should_download = bool(download_directory) and media_type_detected != 'text'
            forward_only = bool(restricted_entry.get('forward_only', False))

            # Special case: if message contains HDHive 115 links (explicit/implicit/buttons),
            # always send the resolved real link(s) to configured target users.
            if has_hdhive_hit:
                should_forward = True
            if force_forward_all:
                should_forward = True

            if forward_only:
                should_forward = True
                should_download = False
            elif not type_allowed and not has_hdhive_hit:
                # Force-forwarded messages should not trigger downloads for mismatched types.
                should_download = False
            
            debug_log(f" 配置读取 - 转发开关(keep_video_message): {should_forward}, 下载目录: '{download_directory}'")
            debug_log(f" 最终判定 - 下载: {should_download}, 转发: {should_forward}")
            if getattr(msg, 'media', None):
                trace_log(
                    f"[TRACE_DETECT] ch={restricted_channel_id} msg={msg.id} detected={media_type_detected} "
                    f"download={should_download} forward={should_forward} | {media_trace}"
                )
            
            # --- Decision Logic ---
            # Use the flags we already determined based on monitor_type
            is_monitored = True # We already filtered by monitor_type above

            if not should_download and not should_forward:
                 if getattr(msg, 'media', None):
                     trace_log(
                         f"[TRACE_SKIP] ch={restricted_channel_id} msg={msg.id} reason=no_action "
                         f"detected={media_type_detected} | {media_trace}"
                     )
                 debug_log(f" 消息 {msg.id} 既不需要下载也不需要转发，跳过")
                 return

            log_message(f"在频道 {restricted_channel_id} 中检测到 {media_type_detected} 消息 (ID: {msg.id})。")

            # --- 1. Queue Download (non-blocking) ---
            if should_download:
                task = {
                    "msg": msg,
                    "chat_id": event.chat_id,
                    "restricted_channel_id": restricted_channel_id,
                    "restricted_entry": dict(restricted_entry or {}),
                    "media_type_detected": media_type_detected,
                    "download_directory": download_directory,
                }
                queued, reason = _enqueue_download_task(task)
                if queued:
                    log_message(
                        f"下载任务已入队 ch={restricted_channel_id} msg={msg.id} "
                        f"queue={download_queue.qsize()}/{DOWNLOAD_QUEUE_MAXSIZE}"
                    )
                else:
                    log_message(
                        f"下载队列已满，跳过下载 ch={restricted_channel_id} msg={msg.id} reason={reason}"
                    )

            # --- 2. Execute Forward ---
            if should_forward:
                target_user_ids = restricted_entry.get('target_user_ids', [])
                if not target_user_ids:
                    log_message(f"跳过转发，因为未配置目标用户。")
                else:
                    log_message(f"正在尝试将 {media_type_detected} 消息发送到 {len(target_user_ids)} 个目标。")
                    
                    final_msg_text = msg.message or ""
                    has_hdhive, converted_text = await convert_message_hdhive_links(
                        msg, retry_targets=target_user_ids,
                    )
                    if has_hdhive:
                        final_msg_text = converted_text
                    final_msg_text, has_button_links = _append_message_button_links(
                        msg, final_msg_text, resolved_hdhive=has_hdhive,
                    )
                    final_msg_text = _append_offline_cid_marker(final_msg_text, restricted_entry)
                    convert_hdhive_enabled = bool(restricted_entry.get('convert_hdhive', False))
                    should_send_copy = _should_send_copy_instead_of_forward(
                        media_type_detected,
                        convert_hdhive_enabled,
                        has_hdhive,
                        has_button_links=has_button_links,
                    )
                    # The Bot resolves the per-channel Guangya title switch
                    # from Telegram's forwarded source metadata. Preserve the
                    # original forward for channels that explicitly keep
                    # Guangya's directory names; copied text loses that ID.
                    if (
                        should_send_copy
                        and restricted_entry.get('guangya_use_message_title') is False
                        and _message_contains_guangya_link(msg, final_msg_text)
                    ):
                        should_send_copy = False
                    # 禁止转发（noforwards）的频道里 forward_messages 必抛
                    # "protected chat"，直接改走复制模式重发媒体/文本。
                    # 该判定放在 Guangya 保留转发逻辑之后，优先级最高。
                    if not should_send_copy and getattr(msg, 'noforwards', False):
                        should_send_copy = True
                        debug_log(f" 消息 {msg.id} 来自禁止转发频道，改用复制模式发送。")

                    for user_id in target_user_ids:
                        try:
                            target_entity = await client.get_entity(_coerce_telegram_entity_target(user_id))
                            
                            # Use send_message for text, forward or send_file for media
                            if should_send_copy:
                                if media_type_detected == 'text':
                                    if len(final_msg_text) <= TELEGRAM_TEXT_MESSAGE_MAX_LENGTH:
                                        text_chunks = [final_msg_text]
                                    else:
                                        text_chunks = _split_text_for_telegram_messages(
                                            final_msg_text,
                                            max_length=TELEGRAM_TEXT_MESSAGE_MAX_LENGTH,
                                        )
                                    if not text_chunks:
                                        text_chunks = [""]
                                    for idx, text_chunk in enumerate(text_chunks, start=1):
                                        action_name = f"发送文字消息到 {user_id}"
                                        if len(text_chunks) > 1:
                                            action_name = f"{action_name} ({idx}/{len(text_chunks)})"
                                        text_kwargs = {}
                                        formatting_entities = _formatting_entities_for_unchanged_text_copy(
                                            msg,
                                            text_chunk,
                                            len(text_chunks),
                                        )
                                        if formatting_entities:
                                            text_kwargs["formatting_entities"] = formatting_entities
                                        await reliable_action(
                                            action_name,
                                            client.send_message,
                                            target_entity,
                                            text_chunk,
                                            **text_kwargs,
                                        )
                                else:
                                    safe_caption, overflow_chunks = _split_media_caption_and_followups(
                                        final_msg_text,
                                        caption_limit=TELEGRAM_MEDIA_CAPTION_MAX_LENGTH,
                                        message_limit=TELEGRAM_TEXT_MESSAGE_MAX_LENGTH,
                                    )
                                    media_kwargs = {}
                                    if safe_caption:
                                        media_kwargs["caption"] = safe_caption
                                    formatting_entities = _formatting_entities_for_unchanged_text_copy(
                                        msg, safe_caption, 1 + len(overflow_chunks),
                                    )
                                    if formatting_entities:
                                        media_kwargs["formatting_entities"] = formatting_entities
                                    # Media message with potentially modified caption
                                    await reliable_action(
                                        f"发送媒体消息到 {user_id}",
                                        client.send_file,
                                        target_entity,
                                        msg.media,
                                        **media_kwargs
                                    )
                                    if overflow_chunks:
                                        log_message(
                                            f"媒体 caption 超长，已为 {user_id} 拆分补发 {len(overflow_chunks)} 条文本消息。"
                                        )
                                    for idx, overflow_text in enumerate(overflow_chunks, start=1):
                                        await reliable_action(
                                            f"发送媒体补充文本到 {user_id} ({idx}/{len(overflow_chunks)})",
                                            client.send_message,
                                            target_entity,
                                            overflow_text
                                        )
                            else:
                                # Normal forward preserves the original forward tag and non-HDHive links/buttons.
                                await reliable_action(
                                    f"转发消息到 {user_id}",
                                    client.forward_messages,
                                    target_entity,
                                    event.message
                                )
                            log_message(
                                f"成功发送/转发消息 ch={restricted_channel_id} "
                                f"msg={msg.id} target={user_id}。"
                            )
                        except Exception as e:
                            log_message(f"发送消息到 {user_id} 失败: {e}")
    
            return

async def monitor_config_changes():
    global current_config, DEBUG_MODE
    last_config_sig = None
    initialized = False  # 用于记录是否已显示初始化日志
    last_heartbeat_ts = 0.0
    
    while True:
        try:
            # Heartbeat log - DEBUG模式下每60秒显示一次，非DEBUG模式下只显示一次
            if DEBUG_MODE:
                now_ts = time.time()
                if now_ts - last_heartbeat_ts >= 60:
                    debug_log(f"监控运行中... 当前关注 {len(current_config.get('restricted_channels', []))} 个频道。")
                    last_heartbeat_ts = now_ts
            elif not initialized:
                log_message(f"监控运行中... 当前关注 {len(current_config.get('restricted_channels', []))} 个频道。")
                initialized = True
            
            # Check for config changes
            if os.path.exists(CONFIG_FILE):
                st = os.stat(CONFIG_FILE)
                config_sig = (st.st_mtime_ns, st.st_size)
                if config_sig != last_config_sig:
                    try:
                        new_config = load_config()
                        # Only update if config has actually changed
                        if new_config != current_config:
                            old_tg_proxy = ((current_config or {}).get('proxy') or {}).get('telegram')
                            new_tg_proxy = ((new_config or {}).get('proxy') or {}).get('telegram')
                            current_config = new_config
                            # Update Debug Mode
                            DEBUG_MODE = current_config.get('debug_mode', False)
                            _apply_download_concurrency(current_config, announce=True)
                            _apply_download_queue_config(current_config, announce=True)
                            initialized = False  # 重置标志，便于在模式切换时重新显示初始化日志
                            
                            last_config_sig = config_sig
                            log_message("config.json 已更新，重新加载配置。" )
                            if old_tg_proxy != new_tg_proxy and client is not None and client.is_connected():
                                log_message("检测到 proxy.telegram 变更，正在断开以按新代理重连...")
                                await _disconnect_client_safely(client)
                            
                            # --- 自动补全缺失的频道名称 ---
                            updated_any_name = False
                            for i, entry in enumerate(current_config.get('restricted_channels', [])):
                                if not entry.get('channel_name'):
                                    try:
                                        cid = int(entry.get('channel_id'))
                                        entity = await client.get_entity(cid)
                                        title = getattr(entity, 'title', str(cid))
                                        current_config['restricted_channels'][i]['channel_name'] = title
                                        log_message(f"检测到新频道 {cid}，自动补全名称: {title}")
                                        updated_any_name = True
                                    except Exception as e:
                                        debug_log(f"后台自动获取名称失败 ({entry.get('channel_id')}): {e}")
                            
                            if updated_any_name:
                                save_config(current_config)
                                st2 = os.stat(CONFIG_FILE)
                                last_config_sig = (st2.st_mtime_ns, st2.st_size)  # 更新签名避免重复加载
                            
                            log_message(f"当前监控 {len(current_config.get('restricted_channels', []))} 个频道。" )
                            debug_log(f"Debug 模式: {'开启' if DEBUG_MODE else '关闭'}")
                    except Exception as e:
                        log_message(f"虽然检测到配置变更，但重新加载失败: {e}")
        except Exception as e:
            log_message(f"监控配置文件变更时发生错误: {e}")
                 
        await asyncio.sleep(5) # Check for config changes every 5 seconds

async def main():
    global client
    
    # 1. First, ensure the client is connected and authorized
    # This also sets the global 'client' variable
    if not await ensure_client_connected():
        log_message("Telegram 客户端未连接或未授权，无法启动监控。" )
        return

    # 2. Add event handler after client is connected
    _register_event_handlers()
    log_message(f"已成功连接并授权 Telegram 客户端。")
    _ensure_download_workers(DOWNLOAD_CONCURRENCY)
    
    # --- DIAGNOSIS: List all available dialogs ---
    try:
        debug_log("[DIAG] 正在获取账号可见的频道列表...")
        async for dialog in client.iter_dialogs(limit=50):
            if dialog.is_channel or dialog.is_group:
                debug_log(f"[DIAG] 发现频道/群组: {dialog.name} | ID: {dialog.id}")
    except Exception as e:
        debug_log(f"[DIAG] 获取频道列表失败: {e}")
    
    # --- Proactive Channel Name Update on Startup ---
    log_message("正在主动更新频道名称信息...")
    config_updated = False
    import json # Ensure json is imported
    
    # Create a unified list of channels to check (both forward and restricted)
    # But usually we only care about restricted ones for names in config
    channels_to_check = current_config.get('restricted_channels', [])
    
    for i, entry in enumerate(channels_to_check):
        channel_id = entry.get('channel_id')
        # Check if we should update (missing name or force check on startup)
        # Let's check even if name exists, to keep it fresh
        try:
            # We need to ensure channel_id is int
            cid = int(channel_id)
            entity = await client.get_entity(cid)
            title = getattr(entity, 'title', str(cid))
            
            if entry.get('channel_name') != title:
                 current_config['restricted_channels'][i]['channel_name'] = title
                 log_message(f"已更新频道 {cid} 名称: {title}")
                 config_updated = True
        except Exception as e:
            log_message(f"无法获取频道 {channel_id} 的名称: {e}")
            
    if config_updated:
        try:
            save_config(current_config)
            log_message("频道名称已更新并保存到配置。")
        except Exception as e:
            log_message(f"保存更新后的配置失败: {e}")

    log_message(f"开始监控 {len(current_config.get('restricted_channels', []))} 个频道。")
    startup_scan_limit = _resolve_startup_tv_whitelist_scan_limit(current_config)
    if startup_scan_limit > 0:
        log_message(f"启动回溯检测：最近 {startup_scan_limit} 条 TV 白名单消息（仅限启用 TV 过滤的频道）")
        try:
            await _startup_scan_tv_whitelist(limit=startup_scan_limit)
        except Exception as e:
            log_message(f"启动回溯检测失败: {e}")
    else:
        log_message("启动回溯检测已关闭。")

    try:
        # 3. Run loops
        await asyncio.gather(
            monitor_config_changes(), # Monitors config file for changes
            # periodic_checkin_loop(),   # HDHive 签到功能已移除
            message_queue_loop(),      # Sends messages requested by app.py
            keep_client_connected(),   # Keeps the Telegram long connection alive and reconnects on disconnect
            # resource_request_loop(),   # HDHive 功能已移除
        )
    except Exception as e:
        log_message(f"监控主循环发生错误: {e}")
        traceback.print_exc()
    finally:
        # Ensure client disconnects cleanly if main loop exits
        if client and client.is_connected():
            await client.disconnect()


if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log_message("用户中断，程序退出。" )
    except Exception as e:
        log_message(f"发生未预期错误: {e}")
        traceback.print_exc() # Add this line
    finally:
        # Client disconnection is now handled within main() function's finally block
        # Only print status here
        if client and client.is_connected():
            log_message("Telethon 客户端已断开连接。" )
        elif client:
            log_message("Telethon 客户端未连接。" )
