import os
import json
import logging
import asyncio
import sqlite3
import time
import fcntl
import hashlib
import html
import multiprocessing
import queue
import shutil
import subprocess
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Dict, List, Optional, Set, Tuple
from telethon import TelegramClient, events, functions, types
import sys
from dotenv import load_dotenv
from urllib.parse import urlencode, urlparse, urlunparse, unquote

# Add current directory to sys.path to find downloader_module when running from app directory
sys.path.append(os.path.dirname(os.path.abspath(__file__)))
import re
try:
    from .proxy_helpers import (
        build_proxy_url_from_scope_config as _build_proxy_url_from_scope_cfg,
        build_telethon_proxy_from_scope_config as _build_telethon_proxy_from_scope_cfg,
        extract_proxy_scope_config as _extract_proxy_scope_config,
        normalize_proxy_scope as _shared_normalize_proxy_scope,
    )
    from .config_utils import (
        get_115_cookie as _shared_get_115_cookie,
        is_netscape_cookie_data_line as _shared_is_netscape_cookie_data_line,
        load_json_dict_from_disk as _shared_load_json_dict_from_disk,
        normalize_cookie_domain as _shared_normalize_cookie_domain,
    )
    from .transfer_log import (
        append_transfer_log_record as _shared_append_transfer_log_record,
        transfer_log_clean_text as _shared_transfer_log_clean_text,
        transfer_log_is_noisy_title as _shared_transfer_log_is_noisy_title,
        transfer_log_is_probable_link as _shared_transfer_log_is_probable_link,
        transfer_log_items_summary as _shared_transfer_log_items_summary,
        transfer_log_pick_title as _shared_transfer_log_pick_title,
        transfer_log_title_from_release_name as _shared_transfer_log_title_from_release_name,
    )
    from .services import bot_message_service as _bot_message_service
except ImportError:
    from proxy_helpers import (
        build_proxy_url_from_scope_config as _build_proxy_url_from_scope_cfg,
        build_telethon_proxy_from_scope_config as _build_telethon_proxy_from_scope_cfg,
        extract_proxy_scope_config as _extract_proxy_scope_config,
        normalize_proxy_scope as _shared_normalize_proxy_scope,
    )
    from config_utils import (
        get_115_cookie as _shared_get_115_cookie,
        is_netscape_cookie_data_line as _shared_is_netscape_cookie_data_line,
        load_json_dict_from_disk as _shared_load_json_dict_from_disk,
        normalize_cookie_domain as _shared_normalize_cookie_domain,
    )
    from transfer_log import (
        append_transfer_log_record as _shared_append_transfer_log_record,
        transfer_log_clean_text as _shared_transfer_log_clean_text,
        transfer_log_is_noisy_title as _shared_transfer_log_is_noisy_title,
        transfer_log_is_probable_link as _shared_transfer_log_is_probable_link,
        transfer_log_items_summary as _shared_transfer_log_items_summary,
        transfer_log_pick_title as _shared_transfer_log_pick_title,
        transfer_log_title_from_release_name as _shared_transfer_log_title_from_release_name,
    )
    from services import bot_message_service as _bot_message_service

try:
    from .services.bot_emoji_service import (
        _collect_telegram_emoji_sources,
        _convert_media_with_ffmpeg,
        _convert_static_image_to_gif,
        _convert_telegram_emoji_to_gif,
        _convert_tgs_to_gif,
        _document_has_attribute_name,
        _extract_custom_emoji_document_ids,
        _extract_document_filename,
        _get_ffmpeg_path,
        _guess_emoji_source_extension,
        _guess_telegram_gif_source_extension,
        _handle_emoji_to_gif_request,
        _handle_telegram_gif_to_gif_file_request,
        _is_sticker_or_custom_emoji_document,
        _is_telegram_gif_document,
    )
    from .services.bot_transfer_service import (
        _115_transfer_exception_is_retriable_connection,
        _115_transfer_result_is_retriable_405,
        _115_transfer_result_is_retriable_connection,
        _115_transfer_result_is_timeout,
        _clean_received_115_share_folders_sync,
        _clear_115_offline_quota_exhausted,
        _extract_share_item_ids,
        _get_115_share_api_timeout,
        _get_115_share_snap_max_attempts,
        _get_115_transfer_timeout,
        _get_guangya_recheck_delays,
        _get_guangya_transfer_timeout,
        _get_share_folder_clean_config,
        _guangya_transfer_recheck_loop,
        _is_115_offline_quota_exceeded,
        _make_115_worker_result_safe,
        _mark_115_offline_quota_exhausted,
        _offline_quota_exhausted_today,
        _pick_offline_start_client,
        _post_clean_115_share_folders,
        _receive_115_offline_link_with_timeout,
        _receive_115_offline_with_account_failover,
        _receive_115_share_link_auto_all,
        _receive_115_share_link_process_isolated,
        _receive_115_share_link_threaded,
        _receive_115_share_link_with_timeout,
        _receive_guangya_share_link_auto_all,
        _receive_hdhive_resolved_link,
        _receive_share_link_auto_all,
        _run_115_share_transfer_worker,
        _sanitize_115_transfer_connection_error,
        _schedule_guangya_transfer_recheck,
        _should_process_isolate_115_share,
        _walk_guangya_share_file_ids,
    )
except ImportError:
    from services.bot_emoji_service import (
        _collect_telegram_emoji_sources,
        _convert_media_with_ffmpeg,
        _convert_static_image_to_gif,
        _convert_telegram_emoji_to_gif,
        _convert_tgs_to_gif,
        _document_has_attribute_name,
        _extract_custom_emoji_document_ids,
        _extract_document_filename,
        _get_ffmpeg_path,
        _guess_emoji_source_extension,
        _guess_telegram_gif_source_extension,
        _handle_emoji_to_gif_request,
        _handle_telegram_gif_to_gif_file_request,
        _is_sticker_or_custom_emoji_document,
        _is_telegram_gif_document,
    )
    from services.bot_transfer_service import (
        _115_transfer_exception_is_retriable_connection,
        _115_transfer_result_is_retriable_405,
        _115_transfer_result_is_retriable_connection,
        _115_transfer_result_is_timeout,
        _clean_received_115_share_folders_sync,
        _clear_115_offline_quota_exhausted,
        _extract_share_item_ids,
        _get_115_share_api_timeout,
        _get_115_share_snap_max_attempts,
        _get_115_transfer_timeout,
        _get_guangya_recheck_delays,
        _get_guangya_transfer_timeout,
        _get_share_folder_clean_config,
        _guangya_transfer_recheck_loop,
        _is_115_offline_quota_exceeded,
        _make_115_worker_result_safe,
        _mark_115_offline_quota_exhausted,
        _offline_quota_exhausted_today,
        _pick_offline_start_client,
        _post_clean_115_share_folders,
        _receive_115_offline_link_with_timeout,
        _receive_115_offline_with_account_failover,
        _receive_115_share_link_auto_all,
        _receive_115_share_link_process_isolated,
        _receive_115_share_link_threaded,
        _receive_115_share_link_with_timeout,
        _receive_guangya_share_link_auto_all,
        _receive_hdhive_resolved_link,
        _receive_share_link_auto_all,
        _run_115_share_transfer_worker,
        _sanitize_115_transfer_connection_error,
        _schedule_guangya_transfer_recheck,
        _should_process_isolate_115_share,
        _walk_guangya_share_file_ids,
    )

from downloader_module import downloader
try:
    from api_115 import Client115
except Exception:
    Client115 = None
try:
    from .api_guangya import ClientGuangya, GuangyaAuthError
except Exception:
    try:
        from api_guangya import ClientGuangya, GuangyaAuthError
    except Exception:
        ClientGuangya = None
        GuangyaAuthError = RuntimeError
try:
    import share_folder_cleaner
except Exception:
    share_folder_cleaner = None

# Setup logging after config is loaded
def setup_logging():
    config = load_config()
    debug_mode = config.get('debug_mode', False)
    logging.basicConfig(
        level=logging.DEBUG if debug_mode else logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        force=True # Force override existing config
    )

logger = logging.getLogger(__name__)

# Get the project root directory
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# Ensure project root is importable (for telegram_monitor, etc.)
if BASE_DIR not in sys.path:
    sys.path.append(BASE_DIR)
# Try to find config in BASE_DIR/config or ./config
CONFIG_DIR = os.path.join(BASE_DIR, 'config')
if not os.path.exists(CONFIG_DIR):
    CONFIG_DIR = os.path.abspath('config')

CONFIG_FILE = os.path.join(CONFIG_DIR, 'config.json')
TRANSFER_LOG_FILE = os.path.join(CONFIG_DIR, 'logs', 'transfer_records.jsonl')
TELEGRAM_SESSION_NAME = "bot_session"
TELEGRAM_SESSION_NAME_SECONDARY = "bot_session_secondary"
BOT_LOCK_FILE = os.path.join(CONFIG_DIR, 'bot_monitor.lock')
MESSAGE_QUEUE_FILE = os.path.join(CONFIG_DIR, 'message_queue.json')
BOT_EMOJI_GIF_DIR = os.path.join(CONFIG_DIR, 'bot_emoji_gifs')
RECENT_URL_REQUESTS = {}
RECENT_URL_REQUESTS_TTL_SECONDS = 15
PENDING_115_SHARE = {}
PENDING_115_SHARE_SECONDARY = {}
PENDING_GUANGYA_SHARE = {}
PENDING_SHARE_TTL_SECONDS = 3600
PENDING_SHARE_MAX_ENTRIES = 500


def _atomic_write_text(path: str, text: str) -> None:
    """Atomically write UTF-8 text to *path* using a unique temp file + os.replace."""
    parent = os.path.dirname(os.path.abspath(path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    tmp_path = f"{path}.{os.getpid()}.{threading.get_ident()}.tmp"
    try:
        with open(tmp_path, "w", encoding="utf-8") as f:
            f.write(text)
        os.replace(tmp_path, path)
    except Exception:
        try:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
        except Exception:
            pass
        raise


def _store_pending_share(
    mapping: dict,
    sender_id,
    payload: dict,
    *,
    now: Optional[float] = None,
    ttl_seconds: float = PENDING_SHARE_TTL_SECONDS,
    max_entries: int = PENDING_SHARE_MAX_ENTRIES,
) -> None:
    """Store an interactive share selection while pruning expired/overflow entries."""
    ts = time.time() if now is None else float(now)
    if ttl_seconds and ttl_seconds > 0:
        cutoff = ts - ttl_seconds
        for k, v in list(mapping.items()):
            if isinstance(v, dict):
                created_at = v.get('_created_at')
                if isinstance(created_at, (int, float)) and created_at < cutoff:
                    mapping.pop(k, None)
    entry = dict(payload)
    entry['_created_at'] = ts
    mapping[sender_id] = entry
    if max_entries and max_entries > 0 and len(mapping) > max_entries:
        overflow = len(mapping) - max_entries
        ordered = sorted(
            mapping.items(),
            key=lambda kv: (kv[1].get('_created_at', 0.0) if isinstance(kv[1], dict) else 0.0),
        )
        for k, _ in ordered[:overflow]:
            if k != sender_id:
                mapping.pop(k, None)
CLIENT_115 = None
CLIENT_115_COOKIE = None
CLIENT_115_SECONDARY = None
CLIENT_115_SECONDARY_COOKIE = None
_OFFLINE_BATCH_RECENT = {}
_OFFLINE_BATCH_DEDUP_SECONDS = 30
CLIENT_GUANGYA = None
CLIENT_GUANGYA_TOKEN = None
CLIENT_GUANGYA_REFRESH_TOKEN = None
COOKIE_HTTPONLY_PREFIX = "#HttpOnly_"

# Messages sent by the userbot as monitor results can arrive in the bot's
# private chat as ordinary incoming messages.  They are already processed by
# the monitor and must not enter the interactive downloader/cookie flow.
MONITOR_RELAY_MARKERS = (
    "【HDHive解析】",
    "【HDHive解析续】",
)
MONITOR_RESOURCE_BUTTON_HINTS = (
    "点击获取影片云盘资源分享链接",
    "获取影片云盘资源",
    "云盘资源分享",
    "获取资源分享",
)
MONITOR_RESOURCE_METADATA_HINTS = (
    "类型：",
    "TMDB ID",
    "上映时间：",
    "画质：",
    "编码：",
    "季集：",
    "大小：",
)


def _is_monitor_relay_message(text: str) -> bool:
    """Return whether *text* is an automated monitor result.

    Keep this deliberately marker-based so a user can still send a raw
    ``ed2k://``/magnet link or a media file to the bot manually.
    """
    normalized = str(text or "")
    return any(marker in normalized for marker in MONITOR_RELAY_MARKERS)


def _is_monitor_resource_card_message(msg, text: str = "") -> bool:
    """Identify forwarded movie cards with a resource-sharing button.

    These cards are monitor output, not a user asking the downloader to act.
    Require both the recognizable button label and movie metadata so ordinary
    inline-button messages are left untouched.
    """
    button_labels = []
    reply_markup = getattr(msg, "reply_markup", None)
    rows = getattr(reply_markup, "rows", None) if reply_markup else None
    for row in rows or []:
        for button in getattr(row, "buttons", None) or []:
            label = str(getattr(button, "text", None) or "").strip()
            if label:
                button_labels.append(label)
    for row in getattr(msg, "buttons", None) or []:
        for button in row if isinstance(row, (list, tuple)) else [row]:
            label = str(getattr(button, "text", None) or "").strip()
            if label:
                button_labels.append(label)

    if not button_labels:
        return False
    has_resource_button = any(
        hint in label for label in button_labels for hint in MONITOR_RESOURCE_BUTTON_HINTS
    )
    if not has_resource_button:
        return False
    normalized = str(text or "")
    return any(hint in normalized for hint in MONITOR_RESOURCE_METADATA_HINTS)


def _transfer_log_clean_text(value, limit: int = 1200) -> str:
    return _shared_transfer_log_clean_text(value, limit)


def _transfer_log_items_summary(items, selected_ids=None, fallback: str = "", limit: int = 6) -> str:
    return _shared_transfer_log_items_summary(items, fallback=fallback, limit=limit, selected_ids=selected_ids)


def _transfer_log_is_probable_link(value) -> bool:
    return _shared_transfer_log_is_probable_link(value)


def _transfer_log_is_noisy_title(value) -> bool:
    return _shared_transfer_log_is_noisy_title(value)


def _transfer_log_title_from_release_name(value) -> str:
    return _shared_transfer_log_title_from_release_name(value)


def _transfer_log_pick_title(*values) -> str:
    return _shared_transfer_log_pick_title(*values)


def _transfer_log_title_from_message_text(text: str, *links) -> str:
    raw = str(text or "")
    if not raw.strip():
        return ""
    link_values = [str(link or "").strip() for link in links if str(link or "").strip()]
    candidates = []
    for line in re.split(r"[\r\n]+", raw):
        cleaned = line
        for link in link_values:
            cleaned = cleaned.replace(link, " ")
        cleaned = re.sub(r"https?://\S+", " ", cleaned, flags=re.IGNORECASE)
        cleaned = re.sub(r"\b(?:www\.)\S+", " ", cleaned, flags=re.IGNORECASE)
        cleaned = re.sub(r"\b(?:cid|gycid|gydir|gy|目录|目标)\s*[:：=]\s*(?:U_1_)?[0-9A-Za-z_-]+\b", " ", cleaned, flags=re.IGNORECASE)
        cleaned = re.sub(r"\b(?:gypath|光鸭路径|光鸭目录路径|目录路径)\s*[:：=]\s*[^\r\n]+", " ", cleaned, flags=re.IGNORECASE)
        cleaned = re.sub(r"\b(?:password|pwd|code)\s*[:：=]?\s*[0-9A-Za-z#_-]{2,12}\b", " ", cleaned, flags=re.IGNORECASE)
        cleaned = re.sub(r"(?:提取码|访问码|密码)\s*[:：=]?\s*[0-9A-Za-z#_-]{2,12}", " ", cleaned)
        cleaned = re.sub(r"^[#>*\-\s]+", "", cleaned)
        cleaned = re.sub(r"^(?:片名|影片|剧名|名称|标题|资源名|资源名称|电影|电视剧|资源)\s*[:：]\s*", "", cleaned.strip(), flags=re.IGNORECASE)
        cleaned = _transfer_log_clean_text(cleaned.strip(" \t\r\n:：,，;；|｜-—_[]【】()（）"), 260)
        if not cleaned:
            continue
        if _transfer_log_is_probable_link(cleaned):
            continue
        if _transfer_log_is_noisy_title(cleaned):
            continue
        if re.fullmatch(r"[0-9A-Za-z#_-]{2,12}", cleaned):
            continue
        if cleaned.lower() in {"115", "115转存", "share", "link", "cid", "all", "全部"}:
            continue
        candidates.append(cleaned)
    return candidates[0] if candidates else ""


def _append_transfer_log_record(**fields) -> None:
    try:
        from .log_utils import trim_log_file_if_needed
    except ImportError:
        from log_utils import trim_log_file_if_needed
    _shared_append_transfer_log_record(
        log_file=TRANSFER_LOG_FILE,
        default_source="telegram_bot",
        default_source_label="Telegram Bot",
        trim_fn=trim_log_file_if_needed,
        logger=logger,
        **fields,
    )


def _log_bot_share_transfer_result(
    result: dict,
    link: str,
    *,
    target_cid: str = "",
    items=None,
    selected_ids=None,
    fallback_content: str = "",
    source: str = "telegram_bot",
    source_label: str = "Telegram Bot",
    source_detail: str = "",
    cloud: str = "115",
    movie_title: str = "",
) -> None:
    result = result if isinstance(result, dict) else {}
    content = _transfer_log_items_summary(
        result.get("items") or items,
        selected_ids=selected_ids or result.get("file_ids") or [],
        fallback=fallback_content or link,
    )
    title = _transfer_log_pick_title(movie_title, result.get("title"), result.get("movie_title"), content)
    unlock_points = _extract_hdhive_unlock_points(result)
    if unlock_points is None:
        unlock_points = _extract_hdhive_unlock_points(source_detail)
    _append_transfer_log_record(
        status="success" if result.get("success") else "failed",
        success=bool(result.get("success")),
        title=title,
        content=content,
        link=link,
        source=source,
        source_label=source_label,
        source_detail=source_detail,
        cloud=cloud,
        target_cid=target_cid,
        message=str(result.get("message") or result.get("error") or "").strip(),
        unlock_points=unlock_points,
        extra={"unlock_points": unlock_points} if unlock_points is not None else {},
    )


_115_SHARE_URL_RE = re.compile(
    r'https?://(?:share\.115\.com/|(?:www\.)?115\.com/s/|115cdn\.com/s/)(?P<tail>\S+)',
    re.IGNORECASE,
)
_115_FOLLOWING_CODE_RE = re.compile(
    r'\s+(?:🔑\ufe0f?\s*)?提取码[^\S\r\n]*[:：=][^\S\r\n]*'
    r'([0-9A-Za-z#_-]{2,12})(?=\s|$|[，。；,;])'
)
_115_SHARE_CODE_RE = re.compile(r'\b[0-9A-Za-z]{8,}-[0-9A-Za-z]{4,}\b')
_115_CID_RE = re.compile(r'(?:cid|目录|目标)\s*[:=]\s*(U_1_)?(\d+)', re.IGNORECASE)
_GUANGYA_CID_RE = re.compile(r'(?:gycid|光鸭目录|光鸭目标|gydir|gy)\s*[:=]\s*([0-9A-Za-z_-]+)', re.IGNORECASE)

# Release-specification tags that may prefix a card title inside 【】/[] —
# these describe the release (video/audio specs), never the work itself, so
# they must not leak into the transfer folder name.
_GUANGYA_SPEC_TAG_BODY = (
    r"IMAX(?:\s*版)?|CINEMY|杜比视界|杜比全景声|杜比(?:影院版)?|Dolby(?:\s*(?:Vision|Atmos))?"
    r"|HDR(?:10\+?)?|4K|8K|2160p|1080p|720p|高码(?:率)?|原盘|REMUX|BluRay|蓝光(?:原盘)?"
    r"|中字|国语|粤语|双语|普通话|简繁(?:双语)?|简体|繁体|特效字幕"
    r"|修复(?:版)?|导演剪辑(?:版)?|未删减(?:版)?|加长(?:版)?|典藏(?:版)?|收藏(?:版)?|限量(?:版)?"
)
_GUANGYA_SPEC_TAG_RE = re.compile(
    rf"^(?:【\s*(?:{_GUANGYA_SPEC_TAG_BODY})\s*】|\[\s*(?:{_GUANGYA_SPEC_TAG_BODY})\s*\])\s*",
    re.IGNORECASE,
)
_GUANGYA_PATH_RE = re.compile(r'(?:gypath|光鸭路径|光鸭目录路径|目录路径)\s*[:=]\s*([^\r\n]+)', re.IGNORECASE)
_GUANGYA_SHARE_URL_RE = re.compile(r'https?://(?:www\.)?guangyapan\.com/\S+', re.IGNORECASE)
_HDHIVE_RESOURCE_RE = re.compile(
    # RE0 is the current HDHive domain; retain legacy HDHive resource links.
    r'(?:(?:https?://)|(?<![A-Za-z0-9.-]))(?:www\.)?(?:re0\.me/resource/(?:115/)?[0-9A-Za-z]{16,64}|[^/\s]*hdhive\.[a-z]{2,}/resource/(?:115/)?[0-9A-Za-z]{16,64})',
    re.IGNORECASE,
)
_ED2K_URL_RE = re.compile(r'ed2k://\|file\|[^\r\n\"<>\\]+?\|/', re.IGNORECASE)
_MAGNET_URL_RE = re.compile(r'magnet:\?[^\s\"<>\\\']+', re.IGNORECASE)

# Load environment variables
load_dotenv(os.path.join(CONFIG_DIR, '.env'))

_LOAD_CONFIG_CACHE = {"signature": None, "config": None}


def load_config():
    """带 mtime 缓存的配置读取：文件未变时返回上次结果，避免消息队列循环每 2~3 秒整文件读盘。"""
    try:
        st = os.stat(CONFIG_FILE)
        signature = (st.st_mtime_ns, st.st_size)
    except Exception:
        signature = ("missing",)
    cached = _LOAD_CONFIG_CACHE.get("config")
    if cached is not None and _LOAD_CONFIG_CACHE.get("signature") == signature:
        return dict(cached)
    config = _load_config_from_disk()
    _LOAD_CONFIG_CACHE["signature"] = signature
    _LOAD_CONFIG_CACHE["config"] = dict(config)
    return config


def _load_config_from_disk():
    return _shared_load_json_dict_from_disk(CONFIG_FILE, default={}, logger=logger)


def _normalize_proxy_scope(scope: str) -> str:
    return _shared_normalize_proxy_scope(scope)


def _get_proxy_scope_config(config: dict, scope: str) -> dict:
    return _extract_proxy_scope_config(config, scope, allow_legacy_proxy=True)


def _build_proxy_url_from_config(config: dict, scope: str) -> str:
    proxy_cfg = _get_proxy_scope_config(config, scope)
    return _build_proxy_url_from_scope_cfg(proxy_cfg) or ''


def _build_telethon_proxy_from_config(config: dict):
    proxy_cfg = _get_proxy_scope_config(config, "telegram")
    return _build_telethon_proxy_from_scope_cfg(proxy_cfg)


def _should_send_queue_via_bot(cfg: dict) -> bool:
    try:
        mode = str(cfg.get('self_service_notify_sender', 'telegram_monitor')).lower()
    except Exception:
        mode = 'telegram_monitor'
    return mode in ('bot_monitor', 'bot')


def build_main_menu_buttons():
    return [
        [types.KeyboardButtonCallback("🍪 更新 Cookies", data=b'update_cookies')],
        [types.KeyboardButtonCallback("⚙️ 下载设置", data=b'dl_settings')],
        [types.KeyboardButtonCallback("🗑 清除记录", data=b'clear_history'),
         types.KeyboardButtonCallback("❓ 使用帮助", data=b'help_menu')],
    ]


async def message_queue_loop(client):
    """Background loop to send pending messages from app.py"""
    downloader.log("消息发送队列轮询已启动。", "info")
    while True:
        try:
            cfg = load_config()
            if not _should_send_queue_via_bot(cfg):
                await asyncio.sleep(3)
                continue

            if os.path.exists(MESSAGE_QUEUE_FILE):
                pending = []
                try:
                    with open(MESSAGE_QUEUE_FILE, 'r+', encoding='utf-8') as f:
                        content = f.read().strip()
                        if content:
                            pending = json.loads(content)
                            f.seek(0)
                            f.truncate()
                except Exception as e:
                    downloader.log(f"读取消息队列失败: {e}", "warning")

                if pending:
                    for msg in pending:
                        chat_id = msg.get('chat_id')
                        text = msg.get('text')
                        if chat_id and text:
                            try:
                                downloader.log(f"发送队列消息到 {chat_id}...", "info")
                                await client.send_message(chat_id, text)
                            except Exception as e:
                                downloader.log(f"发送队列消息失败: {e}", "warning")

            await asyncio.sleep(2)
        except Exception as e:
            downloader.log(f"消息队列循环异常: {e}", "warning")
            await asyncio.sleep(5)


def _token_fingerprint(token: str) -> str:
    """Return a short non-reversible fingerprint for safe diagnostics."""
    if not token:
        return "empty"
    digest = hashlib.sha1(token.encode('utf-8')).hexdigest()[:10]
    return f"sha1:{digest},len:{len(token)}"


def _is_telegram_url(url: str) -> bool:
    try:
        parsed = urlparse(url)
    except Exception:
        return False
    host = (parsed.netloc or '').lower()
    return host in ("t.me", "telegram.me", "telegram.dog")


def _is_recent_url_request(sender_id: int, url: str) -> bool:
    now = time.time()
    key = (int(sender_id), url)
    ts = RECENT_URL_REQUESTS.get(key)
    if ts and (now - ts) < RECENT_URL_REQUESTS_TTL_SECONDS:
        return True
    # cleanup stale entries
    cutoff = now - RECENT_URL_REQUESTS_TTL_SECONDS
    for k, v in list(RECENT_URL_REQUESTS.items()):
        if v < cutoff:
            RECENT_URL_REQUESTS.pop(k, None)
    RECENT_URL_REQUESTS[key] = now
    return False


def _normalize_threads_url(url: str) -> str:
    if not url:
        return url
    try:
        parsed = urlparse(url)
    except Exception:
        return url
    host = (parsed.netloc or '').lower()
    if 'threads.com' not in host and 'threads.net' not in host:
        return url
    new_netloc = 'www.threads.net'
    new_path = parsed.path or ''
    return urlunparse((parsed.scheme or 'https', new_netloc, new_path, '', '', ''))


def _download_platform_from_url(url: str) -> str:
    try:
        host = (urlparse(str(url or '')).netloc or '').lower()
    except Exception:
        host = ''
    if 'youtube.com' in host or 'youtu.be' in host:
        return 'youtube'
    if 'instagram.com' in host or 'cdninstagram.com' in host:
        return 'instagram'
    if 'threads.com' in host or 'threads.net' in host:
        return 'threads'
    if 'tiktok.com' in host:
        return 'tiktok'
    if 'douyin.com' in host:
        return 'douyin'
    if host in {'x.com', 'twitter.com', 't.co'} or host.endswith('.twitter.com'):
        return 'twitter'
    if 'facebook.com' in host or 'fb.watch' in host or host == 'fb.com' or host.endswith('.fb.com'):
        return 'facebook'
    if 'bilibili.com' in host or host == 'b23.tv':
        return 'bilibili'
    return 'generic'


def _download_platform_label(platform: str) -> str:
    return {
        'youtube': 'YouTube',
        'instagram': 'Instagram',
        'threads': 'Threads',
        'tiktok': 'TikTok',
        'douyin': '抖音',
        'twitter': 'X/Twitter',
        'facebook': 'Facebook',
        'bilibili': 'Bilibili',
    }.get(str(platform or '').strip().lower(), '该平台')


def _format_cookies_required_download_reply(platform: str) -> str:
    label = _download_platform_label(platform)
    cookie_scope = f"{label} 登录态" if platform != 'generic' else "目标平台登录态"
    return (
        f"❌ **下载失败（{label} 需要登录态）**\n"
        "请先更新 Cookies：\n"
        "1. 发送 `/start`\n"
        "2. 点击 `🍪 更新 Cookies`\n"
        f"3. 上传可用的 `cookies.txt`（含 {cookie_scope}）\n"
        "4. 重新发送链接"
    )


def _format_restricted_content_download_reply(platform: str) -> str:
    label = _download_platform_label(platform)
    return (
        f"❌ **下载失败（{label} 内容受限）**\n"
        "该内容被平台标记为敏感/不适合部分受众，当前下载器没有拿到可下载视频流。\n"
        "建议：\n"
        f"1. 用导出 Cookies 的同一个账号在浏览器打开该链接并确认可以观看\n"
        f"2. 重新导出包含 {label} 登录态的 `cookies.txt`\n"
        "3. 避免短时间反复请求同一链接，防止触发平台风控"
    )


def _is_netscape_cookie_data_line(line: str) -> bool:
    return _shared_is_netscape_cookie_data_line(line, httponly_prefix=COOKIE_HTTPONLY_PREFIX)


def _normalize_cookie_domain_for_merge(domain: str) -> str:
    return _shared_normalize_cookie_domain(domain, httponly_prefix=COOKIE_HTTPONLY_PREFIX)


_115_CID_TOKEN_RE = re.compile(
    r'(?:cid|目录|目标)\s*[:=]\s*(U_1_)?([0-9A-Za-z一-鿿][0-9A-Za-z一-鿿_-]*)',
    re.IGNORECASE,
)


def _extract_115_cid_token(text: str) -> str:
    """Extract the raw cid token (digits or alias name) from message text."""
    if not text:
        return ''
    m = _115_CID_TOKEN_RE.search(text)
    if not m:
        return ''
    return ((m.group(1) or '') + (m.group(2) or '')).strip()


def _normalize_115_cid(cid: str) -> str:
    cid = (cid or '').strip()
    if cid.upper().startswith('U_'):
        cid = cid.split('_')[-1]
    return cid


def _get_115_cid_aliases(config: dict) -> dict:
    """Return the {alias: cid} map from config (dict or 'name=cid' lines)."""
    raw = (config or {}).get('115_cid_aliases')
    if isinstance(raw, dict):
        return {str(k).strip(): str(v).strip() for k, v in raw.items()
                if str(k).strip() and str(v).strip()}
    if isinstance(raw, str):
        out = {}
        for line in raw.splitlines():
            for sep in ('=', ':'):
                if sep in line:
                    name, _, cid = line.partition(sep)
                    name, cid = name.strip(), cid.strip()
                    if name and cid:
                        out[name] = cid
                    break
        return out
    return {}


def _resolve_115_cid_token(token: str, config: dict, account: str = 'primary') -> str:
    """Resolve a cid token to a numeric cid; aliases via 115_cid_aliases.

    Alias values may carry a per-account mapping `主号CID|副号CID`; a plain
    single CID only applies to the primary account (CIDs are per-account,
    the same number does not exist in the secondary account's space).
    """
    token = (token or '').strip()
    if not token:
        return ''
    norm = _normalize_115_cid(token)
    if norm.isdigit():
        return norm
    aliases = _get_115_cid_aliases(config)
    value = ''
    if token in aliases:
        value = aliases[token]
    else:
        lowered = token.casefold()
        for name, cid in aliases.items():
            if name.casefold() == lowered:
                value = cid
                break
    if not value:
        return ''
    primary_cid, _, secondary_cid = value.partition('|')
    picked = secondary_cid.strip() if account == 'secondary' else primary_cid.strip()
    if not picked:
        return ''
    resolved = _normalize_115_cid(picked)
    return resolved if resolved.isdigit() else ''


def _unknown_115_cid_alias_reply(token: str, config: dict) -> str:
    aliases = _get_115_cid_aliases(config)
    hint = '、'.join(aliases.keys()) if aliases else '（未配置目录别名）'
    return f"❌ 未识别的目录 `{token}`。可用别名：{hint}；或直接用数字 `cid=123456`。"


def _forwarded_channel_entry(config: dict, message):
    """Matched restricted_channels entry for the monitor channel a message was
    forwarded from (None when unmatched)."""
    if message is None:
        return None
    source_id = _forwarded_source_channel_id(message)
    if source_id is None:
        return None
    try:
        source_aliases = _telegram_channel_id_aliases(source_id)
    except Exception:
        source_aliases = {source_id}
    for entry in (config or {}).get('restricted_channels', []) or []:
        if not isinstance(entry, dict):
            continue
        try:
            entry_aliases = _telegram_channel_id_aliases(entry.get('channel_id'))
        except Exception:
            entry_aliases = set()
        if not source_aliases.intersection(entry_aliases):
            continue
        return entry
    return None


def _forwarded_channel_offline_cid_raw(config: dict, message) -> str:
    """Raw offline_target_cid of the monitor channel a message was forwarded
    from ('' when unmatched/unset). Kept raw so aliases can be resolved
    against the account that ends up serving the transfer."""
    entry = _forwarded_channel_entry(config, message)
    if not entry:
        return ''
    return str(entry.get('offline_target_cid') or '').strip()


def _forwarded_channel_share_folder_clean(config: dict, message) -> str:
    """Per-channel 目录名清洗 override: 'on' / 'off' / '' (跟随全局)."""
    entry = _forwarded_channel_entry(config, message)
    if not entry:
        return ''
    value = str(entry.get('share_folder_clean') or '').strip().lower()
    return value if value in ('on', 'off') else ''


def _offline_cid_from_forwarded_channel(config: dict, message, account: str = 'primary') -> str:
    """Per-monitor-channel target CID ('' when unmatched/unset).

    Monitored channel messages forwarded to the bot keep their source channel
    in Telegram's forward metadata; match it against restricted_channels and
    resolve the entry's offline_target_cid (numeric CID or alias).
    """
    raw = _forwarded_channel_offline_cid_raw(config, message)
    if not raw:
        return ''
    resolved = _resolve_115_cid_token(raw, config, account)
    if not resolved:
        logger.warning(
            "115 频道目标目录 %r 在 %s 账号下无法解析为 CID/别名，忽略",
            raw, account,
        )
    return resolved


def _extract_115_target_cid(text: str, config: dict, message=None, account: str = 'primary') -> str:
    cid = _resolve_115_cid_token(_extract_115_cid_token(text), config, account)
    if cid:
        return cid
    channel_cid = _offline_cid_from_forwarded_channel(config, message, account)
    if channel_cid:
        return channel_cid
    return _offline_account_default_cid(config, account)


def _has_explicit_115_cid(text: str) -> bool:
    return bool(_extract_115_cid_token(text))


def _extract_explicit_115_cid(text: str, config: dict = None, account: str = 'primary') -> str:
    return _resolve_115_cid_token(_extract_115_cid_token(text), config or {}, account)


def _offline_account_default_cid(config: dict, account: str) -> str:
    """Default offline target CID for the given 115 account.

    Secondary falls back to the primary default when its own CID is not set
    (works when both accounts share one space).
    """
    if account == 'secondary':
        cid = ((config or {}).get('115_secondary_target_cid') or '').strip()
        if cid.startswith('U_'):
            cid = cid.split('_')[-1]
        if cid:
            return cid
    return ((config or {}).get('115_target_cid') or '').strip()


def _offline_alt_target_cid(config: dict, account: str, target_cid: str, explicit_cid: str = '') -> str:
    """Target CID for the alternate account on quota failover ('' = keep current).

    An explicit `cid=` in the message always wins and is never replaced.
    """
    if explicit_cid:
        return ''
    other = 'primary' if account == 'secondary' else 'secondary'
    cid = _offline_account_default_cid(config, other)
    return cid if cid and cid != target_cid else ''


def _offline_failover_target_cid(config: dict, primary_cid: str, explicit: bool) -> str:
    """Pick the target CID for the secondary-account failover attempt.

    An explicit `cid=` in the message always wins; otherwise prefer the
    secondary account's own default CID (115_secondary_target_cid), falling
    back to the primary CID (works when both accounts share one space).
    """
    return _offline_alt_target_cid(config, 'primary', primary_cid, 'explicit' if explicit else '')


def _route_token_preferred_account(route_token: str, config: dict, default: str = 'primary') -> str:
    """别名只配了另一侧账号（如 `名称=|副号CID`）时，直接从该账号起步。

    纯数字 CID 无账号归属信息，保持默认起始账号。
    """
    token = (route_token or '').strip()
    if not token or _normalize_115_cid(token).isdigit():
        return default
    other = 'primary' if default == 'secondary' else 'secondary'
    if (not _resolve_115_cid_token(token, config, default)
            and _resolve_115_cid_token(token, config, other)):
        return other
    return default


def _route_alt_target_cid(config: dict, account: str, route_token: str, target_cid: str) -> str:
    """备用账号 failover 时的目标 CID（'' = 保持当前 target_cid 不变）。

    CID 是账号私有的：别名 token 按备用账号重新解析（支持 `主CID|副CID`
    映射），解析不出则用备用账号默认目录兜底（配合秒传回流主号）；
    纯数字 CID 无法跨账号翻译，保持原值（可能在备用账号上失败，由结果反馈）。
    """
    token = (route_token or '').strip()
    other = 'primary' if account == 'secondary' else 'secondary'
    if token and not _normalize_115_cid(token).isdigit():
        alt = _resolve_115_cid_token(token, config, other) or _offline_account_default_cid(config, other)
        return alt if alt and alt != target_cid else ''
    if token:
        return ''
    return _offline_alt_target_cid(config, account, target_cid, '')


def _extract_guangya_folder_name(text: str) -> str:
    """Read a resource-card title, excluding release details and link metadata."""
    fallback = ""
    for index, raw_line in enumerate(str(text or "").strip().splitlines()):
        line = re.sub(r"<[^>]+>", "", raw_line).strip()
        line = re.sub(r"[\u200b-\u200f\u202a-\u202e\u2060-\u206f\ufeff\ufe0e\ufe0f]", "", line)
        line = re.sub(r"\*\*|__|~~|`", "", line)
        explicit_title = False
        # Peel template fields and known category tags before trimming title
        # brackets. Formatting may surround the field name separately.
        while line:
            previous = line
            line = re.sub(r"^[^\w\u3400-\u9fff【\[《（(]+", "", line).strip("_")
            line, count = re.subn(
                r"^(?:片名|影片|剧名|名称|标题|资源名|资源名称|电影|电视剧)\s*[:：]\s*",
                "", line,
            )
            explicit_title = explicit_title or bool(count)
            line = re.sub(
                r"^(?:【\s*(?:剧集(?:\s*[·•丨|｜]\s*光鸭)?|电视剧|电影|动漫|动画|综艺|纪录片|短剧|高码资源|低码资源|超清资源|蓝光资源)\s*】|"
                r"\[\s*(?:剧集(?:\s*[·•丨|｜]\s*光鸭)?|电视剧|电影|动漫|动画|综艺|纪录片|短剧|高码资源|低码资源|超清资源|蓝光资源)\s*\])\s*",
                "", line,
            ).strip()
            # Peel release-spec tags like 【IMAX版】/【杜比视界】/【4K】 — these
            # describe the release, not the title, and must not reach the
            # transfer folder name.
            line = _GUANGYA_SPEC_TAG_RE.sub("", line).strip()
            if line == previous:
                break
        if not line:
            continue
        if re.match(
            r"^(?:https?://|www\.|(?:cid|gycid|gydir|gy|gypath)\s*[:=]|"
            r"(?:链接|分享链接|下载链接|提取码|访问码|密码|类型|画质|大小|简介|剧情|评分|"
            r"豆瓣|年份|年代|更新|集数|标签|频道|光鸭|资源链接|资源分享|点击|TMDB|IMDB))",
            line, re.IGNORECASE,
        ) and not explicit_title:
            continue
        line = re.split(r"https?://|\b(?:cid|gycid|gydir|gy|gypath)\s*[:=]", line, maxsplit=1, flags=re.IGNORECASE)[0]
        # A year following the title is the most reliable end of a card's
        # identity; episode ranges and release specifications change weekly.
        year = re.search(r"[（(\s]+((?:19|20)\d{2})(?:[)）]|(?=\s|$))", line)
        if year:
            title = line[:year.start()].strip(" _*`【】[]《》-—|｜")
            if title:
                return f"{title} ({year.group(1)})"
        line = re.split(
            r"(?:\s+|[|｜])(?:[248]K\b|\d{3,4}p\b|S\d{1,2}(?:E\d+)?\b|"
            r"(?:DV|HDR\d*|WEB[- .]?DL|BluRay)\b|杜比|全景声|内封|内嵌|中字|"
            r"更新至|更至|全\d+集)",
            line, maxsplit=1, flags=re.IGNORECASE,
        )[0].strip(" _*`【】[]《》-—|｜")
        # Unlabelled prose without a year is ambiguous. Only use a short
        # first-line title, not a description buried below other metadata.
        if line and (explicit_title or index == 0):
            if len(line) <= 100 and not re.search(r"[:：=]|分享|转存|提取|下载", line):
                if explicit_title:
                    return line
                fallback = line
    return fallback


def _telegram_channel_id_aliases(channel_id) -> set:
    """Return config and Telethon forms of a Telegram channel ID."""
    try:
        value = int(channel_id)
    except (TypeError, ValueError):
        return set()
    aliases = {value}
    if value < 0 and str(value).startswith("-100"):
        try:
            aliases.add(abs(value) - 1000000000000)
        except Exception:
            pass
    elif value > 0:
        aliases.add(-1000000000000 - value)
    return aliases


def _forwarded_source_channel_id(message) -> Optional[int]:
    """Read the original channel ID from a Telegram forwarded message."""
    header = getattr(message, "fwd_from", None) or getattr(message, "forward", None)
    if not header:
        return None
    peers = (
        getattr(header, "from_id", None),
        getattr(header, "peer", None),
        getattr(header, "saved_from_peer", None),
    )
    for peer in peers:
        raw_id = getattr(peer, "channel_id", None)
        if raw_id is None and isinstance(peer, dict):
            raw_id = peer.get("channel_id") or peer.get("id")
        if raw_id is None:
            continue
        try:
            return int(raw_id)
        except (TypeError, ValueError):
            continue
    return None


def _forwarded_origin_post_id(message) -> Optional[int]:
    header = getattr(message, "fwd_from", None) or getattr(message, "forward", None)
    if not header:
        return None
    raw = getattr(header, "channel_post", None) or getattr(header, "msg_id", None)
    try:
        return int(raw) if raw else None
    except (TypeError, ValueError):
        return None


def _forwarded_origin_username(message) -> str:
    """Username of the channel a message was forwarded from (public channels
    are embedded in the update's chats, so no access-hash lookup needed)."""
    forward = getattr(message, "forward", None)
    chat = getattr(forward, "chat", None)
    username = getattr(chat, "username", None) if chat is not None else None
    if username:
        return str(username).lstrip("@")
    return ""


async def _fetch_lsp115_forward_origin_message(client, msg):
    """Telegram strips inline URL buttons when a channel post is forwarded to
    the bot, hiding the「查看资源」-> telegra.ph jump.  Fetch the original
    channel message so its buttons/entities become visible again."""
    if client is None:
        return None
    post_id = _forwarded_origin_post_id(msg)
    if not post_id:
        return None
    username = _forwarded_origin_username(msg)
    candidates = [username] if username else []
    channel_id = _forwarded_source_channel_id(msg)
    if channel_id:
        try:
            from telethon.tl.types import PeerChannel
            candidates.append(PeerChannel(int(channel_id)))
        except Exception:
            pass
    for target in candidates:
        try:
            origin = await client.get_messages(target, ids=post_id)
        except Exception:
            continue
        if origin is not None and (getattr(origin, "message", None) or getattr(origin, "reply_markup", None)):
            return origin
    return None


def _guangya_title_naming_enabled(config: dict, message=None) -> bool:
    """Resolve the per-monitor-channel title naming switch."""
    global_value = config.get("guangya_use_message_title", True)
    source_id = _forwarded_source_channel_id(message)
    if source_id is not None:
        source_aliases = _telegram_channel_id_aliases(source_id)
        for entry in config.get("restricted_channels", []) or []:
            if not isinstance(entry, dict):
                continue
            entry_id = entry.get("channel_id")
            if source_aliases.intersection(_telegram_channel_id_aliases(entry_id)):
                if "guangya_use_message_title" in entry:
                    return bool(entry.get("guangya_use_message_title"))
                break
    return str(global_value).lower() in ("true", "1", "on", "yes")


def _format_guangya_rename_line(result: dict) -> str:
    rename = (result or {}).get("rename")
    skipped_existing = int((result or {}).get("skipped_existing") or 0)
    prefix = f"去重：{skipped_existing} 个已存在文件未重复转存\n" if skipped_existing else ""
    if not isinstance(rename, dict):
        return prefix.rstrip("\n")
    renamed = int(rename.get("renamed") or 0)
    failed = int(rename.get("failed") or 0)
    conflicts = int(rename.get("conflicts") or 0)
    if not renamed and not failed and not conflicts:
        return prefix.rstrip("\n")
    line = f"重命名：{renamed} 个已按标题+集数规范命名"
    extras = []
    if conflicts:
        extras.append(f"{conflicts} 个撞名跳过")
    if failed:
        extras.append(f"{failed} 个失败")
    if extras:
        line += "（" + "，".join(extras) + "）"
    return prefix + line


def _extract_guangya_target_cid(text: str, config: dict) -> str:
    if text:
        m = _GUANGYA_CID_RE.search(text)
        if m:
            return m.group(1) or ''
        m = _115_CID_RE.search(text)
        if m:
            return m.group(2) or ''
    return (
        (config.get('guangya_target_cid') or '')
        or (config.get('guangya_target_dir_id') or '')
    ).strip()


def _extract_guangya_target_path(text: str, config: dict) -> str:
    if text:
        m = _GUANGYA_PATH_RE.search(text)
        if m:
            value = (m.group(1) or '').strip()
            value = re.split(r'\s+(?:cid|gy|gycid|all|全部)\s*[:=]?', value, maxsplit=1, flags=re.IGNORECASE)[0].strip()
            return value.strip('`"\'')
    return (config.get('guangya_target_path') or '').strip()


def _resolve_guangya_target_cid(client_guangya, text: str, config: dict) -> Tuple[str, str]:
    target_cid = _extract_guangya_target_cid(text, config)
    if target_cid:
        return target_cid, ""
    target_path = _extract_guangya_target_path(text, config)
    if not target_path:
        return "", "请在消息中带上光鸭目标目录 ID（`cid=123456` / `gy=123456`），或目录路径（`gypath=影视/国产剧`）。"
    resolver = getattr(client_guangya, 'resolve_folder_path', None)
    if resolver is None:
        return "", "当前光鸭组件不支持目录路径解析，请改用 `cid=目录ID`。"
    try:
        resolved = resolver(target_path)
        _sync_guangya_tokens_to_config(config, client_guangya)
        return resolved
    except GuangyaAuthError as e:
        logger.warning("Guangya auth failed while resolving folder path=%s: %s", target_path, e)
        return "", str(e)
    except Exception as e:
        logger.exception("Guangya folder path resolve failed path=%s", target_path)
        return "", f"解析光鸭目录路径失败：{e}"


def _normalize_guangya_flash_json_entries(payload):
    entries = payload if isinstance(payload, list) else [payload]
    if not entries or not all(isinstance(item, dict) for item in entries):
        return None
    normalized = []
    for item in entries:
        path = str(item.get("path") or "").strip()
        gcid = str(item.get("gcid") or "").strip()
        try:
            size = int(item.get("size") or 0)
        except Exception:
            return None
        if not path or not gcid or size <= 0:
            return None
        normalized.append({"path": path, "size": str(size), "gcid": gcid})
    return normalized


def _extract_guangya_flash_json_from_text(text: str):
    raw = str(text or "").strip()
    candidates = [raw]
    fenced = re.search(r"```(?:json)?\s*([\s\S]*?)```", raw, flags=re.IGNORECASE)
    if fenced:
        candidates.insert(0, fenced.group(1).strip())
    decoder = json.JSONDecoder()
    for candidate in candidates:
        fragment = candidate.rstrip().rstrip(",").strip()
        if fragment.startswith("{") and fragment.endswith("}"):
            try:
                fragment_payload = json.loads(f"[{fragment}]")
            except Exception:
                fragment_payload = None
            fragment_entries = _normalize_guangya_flash_json_entries(fragment_payload)
            if fragment_entries:
                return fragment_entries
        for index, char in enumerate(candidate):
            if char not in "[{":
                continue
            try:
                payload, _end = decoder.raw_decode(candidate[index:])
            except Exception:
                continue
            entries = _normalize_guangya_flash_json_entries(payload)
            if entries:
                return entries
    return None


async def _extract_guangya_flash_json_from_event(event, text: str):
    entries = _extract_guangya_flash_json_from_text(text)
    if entries:
        return entries, ""
    event_file = getattr(event, "file", None)
    file_name = str(getattr(event_file, "name", "") or "").strip()
    if not file_name.lower().endswith(".json"):
        return None, ""
    try:
        content = await event.download_media(file=bytes)
        if not isinstance(content, (bytes, bytearray)):
            return None, "JSON 文件下载失败"
        payload = json.loads(bytes(content).decode("utf-8-sig"))
    except Exception as exc:
        return None, f"JSON 文件解析失败：{type(exc).__name__}: {exc}"
    entries = _normalize_guangya_flash_json_entries(payload)
    if not entries:
        return None, "JSON 文件不是有效的光鸭秒传格式（需要 path、size、gcid）"
    return entries, ""


async def _handle_guangya_flash_json_import(event, text: str, config: dict) -> bool:
    entries, parse_err = await _extract_guangya_flash_json_from_event(event, text)
    if parse_err:
        await event.reply(f"❌ {parse_err}")
        return True
    if not entries:
        return False
    client_guangya, err_msg = get_guangya_client(config)
    if not client_guangya:
        await event.reply(f"❌ 光鸭秒传导入失败：{err_msg}")
        return True
    target_cid = _extract_guangya_target_cid(text, config)
    target_path = _extract_guangya_target_path(text, config)
    if not target_cid and target_path:
        try:
            target_cid, target_err = client_guangya.resolve_folder_path(target_path)
        except Exception as exc:
            target_cid, target_err = "", f"{type(exc).__name__}: {exc}"
        if target_err:
            await event.reply(f"❌ 解析光鸭目标目录失败：{target_err}")
            return True
    await event.reply(f"收到光鸭秒传 JSON，共 {len(entries)} 个文件，开始导入...")
    try:
        result = await asyncio.to_thread(client_guangya.import_flash_json, entries, target_cid=target_cid)
        _sync_guangya_tokens_to_config(config, client_guangya)
    except Exception as exc:
        await event.reply(f"❌ 光鸭秒传导入异常：{type(exc).__name__}: {exc}")
        return True
    imported = int(result.get("imported") or 0)
    not_found = int(result.get("not_found") or 0)
    failed = int(result.get("failed") or 0)
    icon = "✅" if not_found == 0 and failed == 0 else "⚠️"
    await event.reply(f"{icon} 光鸭秒传导入完成\n成功：{imported}\nGCID 未命中：{not_found}\n失败：{failed}")
    return True


def _extract_115_share_link(text: str) -> str:
    if not text:
        return ''
    m = _115_SHARE_URL_RE.search(text)
    if m:
        link = m.group(0).rstrip(')>,.;!\"\'')
        # Only pair a plain share URL with its immediately following field.
        # Leave inline codes, query strings and fragments exactly as received.
        if re.fullmatch(r'[0-9A-Za-z]+/?', m['tail']):
            code = _115_FOLLOWING_CODE_RE.match(text, m.end())
            if code:
                return link + '?' + urlencode({'password': code[1]})
        return link

    # Avoid treating non-115 URLs (for example YouTube share params like si=xxxx-xxxx)
    # as bare 115 share codes. We only scan the non-URL remainder for raw share codes.
    bare_text = re.sub(r'https?://\S+', ' ', text)
    m = _115_SHARE_CODE_RE.search(bare_text)
    if m:
        return m.group(0)
    return ''


def _extract_guangya_share_link(text: str) -> str:
    if not text:
        return ''
    if ClientGuangya:
        try:
            link = ClientGuangya.extract_share_link(text)
            if link:
                return link
        except Exception:
            pass
    m = _GUANGYA_SHARE_URL_RE.search(text)
    if m:
        return m.group(0).rstrip(')>,.;!\"\'')
    return ''


def _is_guangya_url(url: str) -> bool:
    try:
        host = (urlparse(str(url or '')).netloc or '').lower()
    except Exception:
        host = ''
    return host == 'guangyapan.com' or host.endswith('.guangyapan.com')


def _extract_115_share_link_from_message(msg) -> str:
    text = getattr(msg, 'message', None) or getattr(msg, 'text', None) or ''
    link = _extract_115_share_link(text)
    if link:
        return link

    entities = getattr(msg, 'entities', None) or []
    for ent in entities:
        ent_url = getattr(ent, 'url', None)
        if ent_url:
            link = _extract_115_share_link(ent_url)
            if link:
                return link
        try:
            offset = int(getattr(ent, 'offset', 0))
            length = int(getattr(ent, 'length', 0))
            if length and text:
                fragment = text[offset:offset + length]
                link = _extract_115_share_link(fragment)
                if link:
                    return link
        except Exception:
            pass

    try:
        media = getattr(msg, 'media', None)
        if isinstance(media, types.MessageMediaWebPage):
            wp = getattr(media, 'webpage', None)
            for candidate in (getattr(wp, 'url', None), getattr(wp, 'display_url', None)):
                if candidate:
                    link = _extract_115_share_link(candidate)
                    if link:
                        return link
    except Exception:
        pass

    return ''


def _iter_message_button_urls(msg):
    """兼容 URL 按钮及 Telegram 新旧复制文本按钮中的资源链接。"""
    def button_url(button):
        raw = getattr(button, 'button', None) or button
        kind = getattr(raw, 'type', None)
        return str(
            getattr(button, 'url', None)
            or getattr(raw, 'url', None)
            or getattr(kind, 'url', None)
            or getattr(raw, 'copy_text', None)
            or getattr(kind, 'copy_text', None)
            or ''
        ).strip()

    reply_markup = getattr(msg, 'reply_markup', None)
    rows = getattr(reply_markup, 'rows', None) if reply_markup else None
    for row in rows or []:
        for btn in getattr(row, 'buttons', None) or []:
            btn_url = button_url(btn)
            if btn_url:
                yield btn_url

    for row in getattr(msg, 'buttons', None) or []:
        button_row = row if isinstance(row, (list, tuple)) else [row]
        for btn in button_row:
            btn_url = button_url(btn)
            if btn_url:
                yield btn_url


def _extract_guangya_share_link_from_message(msg) -> str:
    text = getattr(msg, 'message', None) or getattr(msg, 'text', None) or ''
    link = _extract_guangya_share_link(text)
    if link:
        return link

    entities = getattr(msg, 'entities', None) or []
    for ent in entities:
        ent_url = getattr(ent, 'url', None)
        if ent_url:
            link = _extract_guangya_share_link(ent_url)
            if link:
                return link
        try:
            offset = int(getattr(ent, 'offset', 0))
            length = int(getattr(ent, 'length', 0))
            if length and text:
                fragment = text[offset:offset + length]
                link = _extract_guangya_share_link(fragment)
                if link:
                    return link
        except Exception:
            pass

    try:
        media = getattr(msg, 'media', None)
        if isinstance(media, types.MessageMediaWebPage):
            wp = getattr(media, 'webpage', None)
            for candidate in (getattr(wp, 'url', None), getattr(wp, 'display_url', None)):
                if candidate:
                    link = _extract_guangya_share_link(candidate)
                    if link:
                        return link
    except Exception:
        pass

    for btn_url in _iter_message_button_urls(msg):
        link = _extract_guangya_share_link(btn_url)
        if link:
            return link

    return ''


def _is_lsp115_detail_url(url: str) -> bool:
    if not url:
        return False
    lower = str(url or '').lower()
    return (
        'telegra.ph/' in lower
        or 'graph.org/' in lower
        or re.search(r'https?://(?:t\.me|telegram\.me|telegram\.dog)/(?:s/)?lsp115(?:/|\?|$)', lower) is not None
    )


def _message_looks_like_lsp115_resource(text: str) -> bool:
    lower = str(text or '').lower()
    return (
        '@lsp115' in lower
        or 'lsp115' in lower
        or '@sougou115' in lower
        or 'sougou115' in lower
        or '@tpbox_bot' in lower
        or '115网盘资源分享频道' in text
    )


def _message_looks_like_hidden_resource_card(text: str) -> bool:
    """Recognize parsed media cards whose resource URL is hidden by Telegram."""
    value = str(text or '')
    metadata_hits = sum(
        marker in value
        for marker in ('剧名：', '文件：', '质量：', 'TMDB ID:', 'TMDB ID：', '豆瓣：', '类型：', '简介：')
    )
    return metadata_hits >= 3 and any(
        marker in value
        for marker in ('地址：网页链接', '地址: 网页链接', '地址： 网页链接', '地址:网页链接')
    )


def _resource_link_type(url: str) -> str:
    lower = str(url or '').strip().lower()
    if _extract_115_share_link(lower):
        return '115'
    if lower.startswith('ed2k://'):
        return 'ed2k'
    if lower.startswith('magnet:?'):
        return 'magnet'
    return ''


def _resource_link_label(link_type: str) -> str:
    if link_type == 'ed2k':
        return '电驴 ed2k'
    if link_type == 'magnet':
        return '磁力 magnet'
    if link_type == '115':
        return '115'
    return '资源'


def _extract_direct_resource_links_from_text(text: str) -> List[str]:
    raw = str(text or '')
    if not raw:
        return []
    chunks = []
    for candidate in (raw, html.unescape(raw), unquote(raw), html.unescape(unquote(raw))):
        candidate = str(candidate or '')
        if not candidate:
            continue
        chunks.append(
            candidate
            .replace('\\/', '/')
            .replace('\\u0026', '&')
            .replace('\\u003d', '=')
        )

    links: List[str] = []
    seen: Set[str] = set()

    def _remember(candidate: str) -> None:
        candidate = html.unescape(unquote(str(candidate or ''))).strip().rstrip('.,;，。；)')
        if not candidate.lower().startswith('ed2k://'):
            candidate = re.split(r'\s+', candidate, maxsplit=1)[0].strip()
        if not _resource_link_type(candidate):
            return
        if candidate in seen:
            return
        seen.add(candidate)
        links.append(candidate)

    for chunk in chunks:
        for match in _115_SHARE_URL_RE.finditer(chunk):
            _remember(match.group(0))
        for match in _ED2K_URL_RE.finditer(chunk):
            _remember(match.group(0))
        for match in _MAGNET_URL_RE.finditer(chunk):
            _remember(match.group(0))

    return links


_HDHIVE_APP_HELPERS = None


def _load_hdhive_app_helpers():
    global _HDHIVE_APP_HELPERS
    if _HDHIVE_APP_HELPERS is not None:
        return _HDHIVE_APP_HELPERS
    import importlib

    if BASE_DIR not in sys.path:
        sys.path.insert(0, BASE_DIR)
    cached_app = sys.modules.get("app")
    if cached_app is not None and not hasattr(cached_app, "__path__"):
        sys.modules.pop("app", None)
    web_app = importlib.import_module("app.app")
    required = (
        "_resolve_nested_115_urls",
        "_requests_get",
        "_extract_detail_page_candidates",
    )
    missing = [name for name in required if not hasattr(web_app, name)]
    if missing:
        raise RuntimeError(f"缺少详情页解析 helper: {', '.join(missing)}")
    _HDHIVE_APP_HELPERS = web_app
    return web_app


async def _add_115_offline_links_reply(event, config: dict, links: List[str], source_url: str = "", account: str = 'primary') -> bool:
    offline_links = [link for link in (links or []) if _resource_link_type(link) in ('ed2k', 'magnet')]
    if not offline_links:
        return False

    sender_id = int(getattr(event, 'sender_id', 0) or 0)
    if sender_id:
        now = time.monotonic()
        expired_before = now - _OFFLINE_BATCH_DEDUP_SECONDS
        for key, seen_at in list(_OFFLINE_BATCH_RECENT.items()):
            if seen_at < expired_before:
                _OFFLINE_BATCH_RECENT.pop(key, None)
        fingerprint = hashlib.sha256(
            (account + '\n' + str(sender_id) + '\n' + '\n'.join(sorted(offline_links))).encode('utf-8')
        ).hexdigest()
        if fingerprint in _OFFLINE_BATCH_RECENT:
            logger.info("Ignoring duplicate 115 offline batch sender=%s count=%s", sender_id, len(offline_links))
            return True
        _OFFLINE_BATCH_RECENT[fingerprint] = now

    event_text = (getattr(event, 'text', None) or '').strip()
    cid_token = _extract_115_cid_token(event_text)
    if cid_token and not (
            _resolve_115_cid_token(cid_token, config, 'primary')
            or _resolve_115_cid_token(cid_token, config, 'secondary')):
        await event.reply(_unknown_115_cid_alias_reply(cid_token, config))
        return True
    channel_token = '' if cid_token else _forwarded_channel_offline_cid_raw(
        config, getattr(event, 'message', None))
    route_token = cid_token or channel_token
    first_type = _resource_link_type(offline_links[0])
    label = _resource_link_label(first_type)
    if len(offline_links) > 1:
        label = f"{label} 等 {len(offline_links)} 条"

    start_preferred = _route_token_preferred_account(route_token, config, account)
    client_115, initial_account, err_msg = _pick_offline_start_client(config, start_preferred)
    if not client_115:
        await event.reply(
            f"✅ 已解析到 {label} 链接:\n"
            f"{offline_links[0]}\n\n"
            f"⚠️ 未自动添加 115 离线任务：{err_msg}\n"
            "如需自动离线，请配置 115 Cookie 并发送 `cid=目标目录`。"
        )
        return True

    explicit_cid_value = _resolve_115_cid_token(route_token, config, initial_account) if route_token else ''
    if route_token and not explicit_cid_value:
        logger.warning(
            "115 目录标记 %r 在 %s 账号下无映射，离线任务改用该账号默认目录",
            route_token, initial_account,
        )
    target_cid = explicit_cid_value or _offline_account_default_cid(config, initial_account)
    alt_target_cid = _route_alt_target_cid(config, initial_account, route_token, target_cid)
    if not target_cid:
        await event.reply(
            f"✅ 已解析到 {label} 链接:\n"
            f"{offline_links[0]}\n\n"
            "⚠️ 未自动添加 115 离线任务：请在消息中带上 `cid=目标目录`。"
        )
        return True

    account_tag = "（副账号）" if initial_account == 'secondary' else ""
    if initial_account != account:
        if _offline_quota_exhausted_today(account):
            account_tag = "（主号今日配额已尽，直接用副账号）" if initial_account == 'secondary' else "（副号今日配额已尽，直接用主账号）"
        else:
            account_tag = "（按目录别名配置直接用副账号）" if initial_account == 'secondary' else "（按目录别名配置直接用主账号）"
    await event.reply(f"检测到 {label} 资源，正在添加到 115 离线任务{account_tag}...")
    success_count = 0
    duplicate_count = 0
    failed = []
    retry_count = 0
    failover_count = 0
    client_115_account = initial_account
    try:
        max_attempts = max(1, min(5, int((config or {}).get('115_offline_retry_attempts') or 3)))
    except Exception:
        max_attempts = 3
    for idx, link in enumerate(offline_links, start=1):
        result = {}
        for attempt in range(1, max_attempts + 1):
            result, result_account, failed_over, result_client = await _receive_115_offline_with_account_failover(
                client_115,
                client_115_account,
                config,
                link,
                alt_target_cid=alt_target_cid,
                target_cid=target_cid,
            )
            if failed_over:
                failover_count += 1
                client_115 = result_client
                client_115_account = result_account
            if not _is_retryable_115_offline_result(result) or attempt >= max_attempts:
                break
            retry_count += 1
            await asyncio.sleep(min(10, 2 ** attempt))
            if client_115_account == 'secondary':
                refreshed_client, _ = get_115_secondary_client(config)
            else:
                refreshed_client, _ = get_115_client(config)
            if refreshed_client is not None:
                client_115 = refreshed_client
        if result.get('success'):
            success_count += 1
        elif _is_115_offline_duplicate(result):
            duplicate_count += 1
        else:
            failed.append((idx, _offline_link_display_name(link), _friendly_115_offline_error(result)))

    if not failed and not duplicate_count:
        suffix = ""
        if failover_count and client_115_account != initial_account:
            suffix = "（已切换副账号）" if client_115_account == 'secondary' else "（已切换主账号）"
        await event.reply(f"✅ 115 离线任务已添加：{success_count} 条{suffix}")
    else:
        lines = ["📥 115 离线任务处理完成", f"✅ 新增：{success_count} 条"]
        if failover_count:
            direction = '副账号' if client_115_account == 'secondary' else '主账号'
            lines.append(f"🔀 云下载配额不足，已自动切换{direction}（{failover_count} 次）")
        if duplicate_count:
            lines.append(f"↩️ 已存在：{duplicate_count} 条（无需重复添加）")
        if failed:
            lines.append(f"❌ 添加失败：{len(failed)} 条")
        if retry_count:
            lines.append(f"🔁 自动重试：{retry_count} 次")
        if failed:
            reason_counts = {}
            for _, _, reason in failed:
                reason_counts[reason] = reason_counts.get(reason, 0) + 1
            lines.append("")
            lines.append("失败原因：")
            for reason, count in list(reason_counts.items())[:3]:
                lines.append(f"• {reason}" + (f"（{count} 条）" if count > 1 else ""))
            examples = [name for _, name, _ in failed if name]
            if examples:
                lines.append("涉及资源：" + "、".join(examples[:3]) + (f" 等 {len(examples)} 条" if len(examples) > 3 else ""))
        if source_url:
            lines.append(f"来源: {source_url}")
        await event.reply("\n".join(lines))
    return True


def _is_115_offline_duplicate(result: dict) -> bool:
    message = str((result or {}).get('message') or '')
    response = (result or {}).get('response')
    data = response.get('data') if isinstance(response, dict) and isinstance(response.get('data'), dict) else {}
    codes = {
        str((result or {}).get('error_code') or ''),
        str(response.get('errorcode') or '') if isinstance(response, dict) else '',
        str(data.get('errorcode') or ''),
    }
    return '任务已存在' in message or '10008' in codes


def _is_retryable_115_offline_result(result: dict) -> bool:
    if not isinstance(result, dict) or result.get('success') or _is_115_offline_duplicate(result):
        return False
    error = str(result.get('error') or '').upper()
    if error in ('OFFLINE_TIMEOUT', 'OFFLINE_EXCEPTION', 'OFFLINE_ADD_EXCEPTION'):
        return True
    message = str(result.get('message') or '').lower()
    return any(marker in message for marker in ('超时', 'timeout', 'timed out', '网络', '连接', '操作频繁', '稍后重试'))


def _friendly_115_offline_error(result: dict) -> str:
    message = str((result or {}).get('message') or '').strip()
    if not message:
        return '115 未说明失败原因，请稍后重试'
    if message.startswith('离线任务添加失败: {') or message.startswith('离线任务添加失败：{'):
        response = (result or {}).get('response')
        data = response.get('data') if isinstance(response, dict) and isinstance(response.get('data'), dict) else {}
        message = str(data.get('error_msg') or data.get('message') or '115 未说明失败原因，请稍后重试')
    return message.rstrip('。')


def _offline_link_display_name(link: str) -> str:
    value = str(link or '')
    if value.lower().startswith('ed2k://|file|'):
        parts = value.split('|')
        if len(parts) > 2:
            return unquote(parts[2]).strip()
    if value.lower().startswith('magnet:'):
        match = re.search(r'(?:^|&)dn=([^&]+)', value, re.IGNORECASE)
        if match:
            return unquote(match.group(1)).strip()
    return ''


def _compact_hdhive_resource_feedback(link: str, link_type: str) -> List[str]:
    if link_type in ('ed2k', 'magnet'):
        resources = _extract_direct_resource_links_from_text(str(link or ''))
        if not resources and link:
            resources = [str(link)]
        names = []
        for resource in resources:
            name = _offline_link_display_name(resource)
            if name and name not in names:
                names.append(name)
        lines = [f"资源：{len(resources)} 条离线链接"]
        if names:
            lines.append("文件：" + "、".join(names[:2]) + (" 等" if len(names) > 2 else ""))
        return lines
    return [f"真实链接：{link}"] if link else []


def _format_hdhive_transfer_result_feedback(result: dict, link: str, link_type: str, note: str = '') -> str:
    account_tag = ''
    if link_type in ('ed2k', 'magnet'):
        account = str((result or {}).get('offline_account') or '')
        if account == 'secondary':
            account_tag = '（副账号）'
        elif account == 'primary':
            account_tag = '（主账号）'
    multi = (result or {}).get('offline_multi') if isinstance((result or {}).get('offline_multi'), dict) else None
    if link_type in ('ed2k', 'magnet') and multi:
        if result.get('success'):
            heading = f"✅ 115 离线任务已添加：{multi.get('added', 0)} 条{account_tag}"
            if multi.get('duplicated'):
                heading += f"，已存在 {multi['duplicated']} 条"
        elif multi.get('added') or multi.get('duplicated'):
            heading = f"⚠️ 115 离线任务部分完成{account_tag}：新增 {multi.get('added', 0)} 条"
            if multi.get('duplicated'):
                heading += f"，已存在 {multi['duplicated']} 条"
            heading += f"，失败 {multi.get('failed', 0)} 条"
        else:
            heading = f"❌ 115 离线任务添加失败{account_tag}：{multi.get('failed', 0)} 条全部失败"
        if multi.get('failover_count'):
            heading += "（配额不足已自动切换账号）"
    elif result.get('success'):
        heading = (f"✅ 115 离线任务已添加{account_tag}" if link_type in ('ed2k', 'magnet') else "✅ 转存完成")
    elif link_type in ('ed2k', 'magnet') and _is_115_offline_duplicate(result):
        heading = "↩️ 115 离线任务已存在，无需重复添加"
    elif link_type in ('ed2k', 'magnet'):
        heading = f"❌ 115 离线任务添加失败{account_tag}：{_friendly_115_offline_error(result)}"
    else:
        heading = f"❌ 转存失败：{result.get('message') or '未知错误'}"

    lines = [heading]
    lines.extend(_compact_hdhive_resource_feedback(link, link_type))
    if multi and multi.get('failures'):
        examples = [name for name, _reason in multi['failures'] if name]
        if examples:
            lines.append("失败资源：" + "、".join(examples[:3]))
    if note and link_type not in ('ed2k', 'magnet'):
        lines.append(f"解析说明：{note}")
    return "\n".join(_append_hdhive_unlock_points_feedback(lines, note))


def _resolve_lsp115_direct_resource_links_sync(detail_url: str, web_app=None, timeout: int = 10) -> List[str]:
    target = str(detail_url or '').strip()
    if not target.startswith(('http://', 'https://')):
        return []
    if web_app is None:
        web_app = _load_hdhive_app_helpers()

    links: List[str] = []
    seen: Set[str] = set()

    def _remember_many(candidates) -> None:
        for candidate in candidates or []:
            candidate = str(candidate or '').strip()
            if not _resource_link_type(candidate) or candidate in seen:
                continue
            seen.add(candidate)
            links.append(candidate)

    try:
        resp = web_app._requests_get(
            target,
            allow_redirects=True,
            timeout=timeout,
            headers={
                'User-Agent': 'Mozilla/5.0 (compatible; tg-file-monitor/Bot-Lsp115)',
                'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
            },
            proxy_scope='service',
        )
    except Exception:
        resp = None

    if resp is None:
        return links

    _remember_many(_extract_direct_resource_links_from_text(getattr(resp, 'url', '') or ''))
    text = getattr(resp, 'text', '') or ''
    _remember_many(_extract_direct_resource_links_from_text(text))
    if links:
        return links

    detail_candidates = []
    try:
        detail_candidates = web_app._extract_detail_page_candidates(getattr(resp, 'url', target) or target, text)
    except Exception:
        detail_candidates = []

    for candidate in detail_candidates[:8]:
        if _resource_link_type(candidate):
            _remember_many([candidate])
            continue
        if not str(candidate or '').startswith(('http://', 'https://')):
            continue
        try:
            nested = web_app._requests_get(
                candidate,
                allow_redirects=True,
                timeout=timeout,
                headers={'User-Agent': 'Mozilla/5.0 (compatible; tg-file-monitor/Bot-Lsp115)'},
                proxy_scope='service',
            )
        except Exception:
            continue
        _remember_many(_extract_direct_resource_links_from_text(getattr(nested, 'url', '') or ''))
        _remember_many(_extract_direct_resource_links_from_text(getattr(nested, 'text', '') or ''))
        if links:
            break

    return links


def _extract_lsp115_detail_urls_from_message(msg) -> List[str]:
    text = getattr(msg, 'message', None) or getattr(msg, 'text', None) or ''
    urls: List[str] = []
    seen: Set[str] = set()
    force_text_urls = (
        _message_looks_like_lsp115_resource(text)
        or _message_looks_like_hidden_resource_card(text)
    )

    def _remember(candidate: str, *, force: bool = False) -> None:
        candidate = str(candidate or '').strip()
        if not candidate:
            return
        candidate = candidate.rstrip(')>,.;!\"\'')
        if not candidate.startswith(('http://', 'https://')):
            return
        if not force and not (_extract_115_share_link(candidate) or _is_lsp115_detail_url(candidate)):
            return
        if candidate in seen:
            return
        seen.add(candidate)
        urls.append(candidate)

    for m in re.finditer(r'https?://\S+', text or '', re.IGNORECASE):
        _remember(m.group(0), force=force_text_urls)

    entities = getattr(msg, 'entities', None) or []
    for ent in entities:
        ent_url = getattr(ent, 'url', None)
        force_entity_url = force_text_urls
        if ent_url:
            try:
                offset = int(getattr(ent, 'offset', 0))
                length = int(getattr(ent, 'length', 0))
                fragment = text[offset:offset + length] if length and text else ''
                if any(token in fragment for token in ('查看资源', '查看链接', '点击跳转', '跳转', '115')):
                    force_entity_url = True
            except Exception:
                fragment = ''
            _remember(ent_url, force=force_entity_url)
        try:
            offset = int(getattr(ent, 'offset', 0))
            length = int(getattr(ent, 'length', 0))
            if length and text:
                _remember(text[offset:offset + length], force=force_text_urls)
        except Exception:
            pass

    try:
        media = getattr(msg, 'media', None)
        if isinstance(media, types.MessageMediaWebPage):
            wp = getattr(media, 'webpage', None)
            for candidate in (getattr(wp, 'url', None), getattr(wp, 'display_url', None)):
                _remember(candidate, force=force_text_urls)
    except Exception:
        pass

    reply_markup = getattr(msg, 'reply_markup', None)
    rows = getattr(reply_markup, 'rows', None) if reply_markup else None
    for row in rows or []:
        for btn in getattr(row, 'buttons', None) or []:
            # New TL constructor `keyboardInlineButton` nests the URL under
            # `btn.type.url` (InlineButtonTypeUrl) instead of `btn.url`.
            raw_btn = getattr(btn, 'button', None) or btn
            btn_kind = getattr(raw_btn, 'type', None)
            btn_url = str(
                getattr(btn, 'url', None)
                or getattr(raw_btn, 'url', None)
                or getattr(btn_kind, 'url', None)
                or ''
            ).strip()
            btn_text = str(getattr(btn, 'text', None) or getattr(raw_btn, 'text', None) or '').strip()
            if not btn_url:
                continue
            if (
                '查看资源' in btn_text
                or '查看链接' in btn_text
                or '点击跳转' in btn_text
                or '跳转' in btn_text
                or '115' in btn_text
                or _extract_115_share_link(btn_url)
                or _is_lsp115_detail_url(btn_url)
            ):
                _remember(btn_url, force=True)

    return urls[:8]


async def _resolve_lsp115_resource_links_from_message(msg) -> List[Tuple[str, str, str]]:
    resources: List[Tuple[str, str, str]] = []
    seen: Set[str] = set()

    def _remember(link: str, source_url: str, link_type: str = "") -> None:
        link = str(link or '').strip()
        link_type = link_type or _resource_link_type(link)
        if not link or not link_type or link in seen:
            return
        seen.add(link)
        resources.append((link, source_url, link_type))

    for detail_url in _extract_lsp115_detail_urls_from_message(msg):
        direct = _extract_115_share_link(detail_url)
        if direct:
            _remember(direct, detail_url, '115')
            continue
        try:
            web_app = _load_hdhive_app_helpers()
            to_thread = getattr(asyncio, 'to_thread', None)
            if to_thread:
                nested_urls = await to_thread(
                    web_app._resolve_nested_115_urls,
                    detail_url,
                    expected_title='',
                )
            else:
                loop = asyncio.get_running_loop()
                nested_urls = await loop.run_in_executor(
                    None,
                    lambda: web_app._resolve_nested_115_urls(detail_url, expected_title=''),
                )
        except Exception as e:
            downloader.log(f"Lsp115 详情页解析失败: {detail_url}, err={e}", "warning")
            nested_urls = []
            web_app = None
        for nested_url in nested_urls or []:
            resolved = _extract_115_share_link(nested_url) or str(nested_url or '').strip()
            _remember(resolved, detail_url, _resource_link_type(resolved) or '115')

        try:
            to_thread = getattr(asyncio, 'to_thread', None)
            if to_thread:
                direct_links = await to_thread(_resolve_lsp115_direct_resource_links_sync, detail_url, web_app)
            else:
                loop = asyncio.get_running_loop()
                direct_links = await loop.run_in_executor(
                    None,
                    lambda: _resolve_lsp115_direct_resource_links_sync(detail_url, web_app),
                )
        except Exception as e:
            downloader.log(f"Lsp115 直链资源解析失败: {detail_url}, err={e}", "warning")
            direct_links = []
        for direct_link in direct_links or []:
            _remember(direct_link, detail_url)
    return resources


async def _resolve_lsp115_resource_link_from_message(msg) -> Tuple[str, str, str]:
    """Resolve Lsp115 detail/button links into 115, ed2k, or magnet resources."""
    for link, source_url, link_type in await _resolve_lsp115_resource_links_from_message(msg):
        return link, source_url, link_type
    return '', '', ''


async def _resolve_lsp115_115_link_from_message(msg) -> Tuple[str, str]:
    link, source_url, _ = await _resolve_lsp115_resource_link_from_message(msg)
    return link, source_url


def _extract_hdhive_link(text: str) -> str:
    if not text:
        return ''
    m = _HDHIVE_RESOURCE_RE.search(text)
    if not m:
        return ''
    url = m.group(0).rstrip(')>,.;!\"\'')
    if not url.lower().startswith('http'):
        url = f"https://{url}"
    return url


def _extract_hdhive_link_from_message(msg) -> str:
    text = getattr(msg, 'message', None) or getattr(msg, 'text', None) or ''
    link = _extract_hdhive_link(text)
    if link:
        return link

    entities = getattr(msg, 'entities', None) or []
    for ent in entities:
        ent_url = getattr(ent, 'url', None)
        if ent_url:
            link = _extract_hdhive_link(ent_url)
            if link:
                return link
        try:
            offset = int(getattr(ent, 'offset', 0))
            length = int(getattr(ent, 'length', 0))
            if length and text:
                fragment = text[offset:offset + length]
                link = _extract_hdhive_link(fragment)
                if link:
                    return link
        except Exception:
            pass

    try:
        media = getattr(msg, 'media', None)
        if isinstance(media, types.MessageMediaWebPage):
            wp = getattr(media, 'webpage', None)
            for candidate in (getattr(wp, 'url', None), getattr(wp, 'display_url', None)):
                if candidate:
                    link = _extract_hdhive_link(candidate)
                    if link:
                        return link
    except Exception:
        pass

    return ''


def _is_hdhive_profile_url(url: str) -> bool:
    """Return whether *url* is an RE0/HDHive user profile, not a resource."""
    try:
        parsed = urlparse(str(url or "").strip())
    except Exception:
        return False
    host = (parsed.hostname or "").lower().rstrip(".")
    path = (parsed.path or "").strip("/")
    return (
        host in {"re0.me", "www.re0.me", "hdhive.com", "www.hdhive.com"}
        and bool(re.fullmatch(r"user/[0-9A-Za-z_-]{1,64}", path, re.IGNORECASE))
    )


async def _resolve_hdhive_115_link(hdhive_url: str, config: dict) -> Tuple[Optional[str], str]:
    if not hdhive_url:
        return None, "空链接"
    try:
        import telegram_monitor as tg_monitor
        # Ensure resolver reads latest HDHive/Open API/bridge config.
        tg_monitor.current_config = config or tg_monitor.load_config()
        to_thread = getattr(asyncio, 'to_thread', None)
        if to_thread:
            return await to_thread(tg_monitor._resolve_hdhive_115_url_with_note_sync, hdhive_url)
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, tg_monitor._resolve_hdhive_115_url_with_note_sync, hdhive_url)
    except Exception as e:
        return None, f"解析异常: {e}"


def _sanitize_hdhive_resolve_note(note: str) -> str:
    text = str(note or "").strip()
    if not text:
        return ""
    unlock_points = _extract_hdhive_unlock_points(text)
    parts = re.split(r"[；;]+", text)
    cleaned: List[str] = []
    for part in parts:
        item = part.strip(" \t\r\n,，;；")
        if not item:
            continue
        if "登录态失效" in item or "会话未绑定" in item or "请重新登录" in item:
            continue
        if item not in cleaned:
            cleaned.append(item)
    if unlock_points is not None and not any("解锁积分" in item for item in cleaned):
        cleaned.append(f"解锁积分: {unlock_points}")
    return "；".join(cleaned)


def _extract_hdhive_unlock_points(value) -> Optional[int]:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, dict):
        preferred_keys = (
            "unlock_points", "unlockPoints", "unlock_point", "unlockPoint",
            "points_cost", "pointsCost", "point_cost", "pointCost",
            "deducted_points", "deductedPoints", "consumed_points", "consumedPoints",
            "spent_points", "spentPoints", "credits_used", "creditsUsed",
        )
        for key in preferred_keys:
            if key in value:
                parsed = _extract_hdhive_unlock_points(value.get(key))
                if parsed is not None:
                    return parsed
        for key, item in value.items():
            key_text = str(key or "")
            if re.search(r"(unlock.*points?|points?.*cost|deduct|consume|spent|积分|花费|扣除)", key_text, flags=re.I):
                parsed = _extract_hdhive_unlock_points(item)
                if parsed is not None:
                    return parsed
        for item in value.values():
            if isinstance(item, (dict, list, tuple)):
                parsed = _extract_hdhive_unlock_points(item)
                if parsed is not None:
                    return parsed
        return None
    if isinstance(value, (list, tuple)):
        for item in value:
            parsed = _extract_hdhive_unlock_points(item)
            if parsed is not None:
                return parsed
        return None
    if isinstance(value, (int, float)):
        return abs(int(value))

    text = str(value or "").strip()
    if not text:
        return None
    patterns = (
        r"解锁积分\s*[:：=]?\s*(-?\d+)",
        r"(?:扣除|消耗|花费|使用)\s*(?:积分)?\s*[:：=]?\s*(-?\d+)",
        r"(?:unlock[_\s-]*points?|points?[_\s-]*cost|credits?[_\s-]*used)\s*[:：=]?\s*(-?\d+)",
        r"(-?\d+)\s*(?:积分|points?)",
    )
    for pattern in patterns:
        matched = re.search(pattern, text, flags=re.I)
        if matched:
            try:
                return abs(int(matched.group(1)))
            except Exception:
                continue
    return None


def _append_hdhive_unlock_points_feedback(lines: List[str], note: str) -> List[str]:
    output = list(lines or [])
    points = _extract_hdhive_unlock_points(note)
    if points is None:
        return output
    joined = "\n".join(str(line or "") for line in output)
    if "解锁积分" not in joined:
        output.append(f"解锁积分: {points}")
    return output


async def _safe_delete_message(message) -> bool:
    delete = getattr(message, "delete", None)
    if not callable(delete):
        return False
    try:
        await delete()
        return True
    except Exception:
        logger.debug("Failed to delete Telegram message", exc_info=True)
        return False


async def _reply_and_delete_progress(event, text: str, progress_message):
    reply = await event.reply(text)
    await _safe_delete_message(progress_message)
    return reply


def _message_has_any_link(msg, text: str = "") -> bool:
    if _extract_115_share_link_from_message(msg):
        return True
    if _extract_hdhive_link_from_message(msg):
        return True
    if text and re.search(r'https?://\S+', text):
        return True
    return False


def _format_size(size) -> str:
    try:
        num = float(size)
    except Exception:
        return "-"
    if num <= 0:
        return "-"
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if num < 1024.0:
            return f"{num:.2f}{unit}"
        num /= 1024.0
    return f"{num:.2f}PB"


def _format_115_items(items: list, max_items: int = 12) -> str:
    lines = []
    for idx, item in enumerate(items[:max_items], start=1):
        name = item.get('name') or item.get('id')
        size = _format_size(item.get('size'))
        tag = "DIR" if item.get('is_dir') else "FILE"
        lines.append(f"{idx}. [{tag}] {name} ({size})")
    if len(items) > max_items:
        lines.append(f"... 共 {len(items)} 项，请回复序号或发送 “all/全部”")
    return "\n".join(lines)


def _format_cloud_items(items: list, max_items: int = 12) -> str:
    return _format_115_items(items, max_items=max_items)


def _new_115_client(cookie: str):
    """Create a Client115 with one retriable-connection retry. Returns (client, err_msg)."""
    for attempt in range(2):
        try:
            return Client115(cookie=cookie), ""
        except Exception as e:
            if not _115_transfer_exception_is_retriable_connection(e):
                logger.exception("115 client initialization failed")
                return None, f"初始化 115 客户端失败: {e}"
            logger.warning(
                "115 client initialization connection failure (attempt %s/2)",
                attempt + 1,
                exc_info=True,
            )
            if attempt == 0:
                continue
            return None, "初始化 115 客户端时连接中断，自动重试仍失败，请稍后重试。"
    return None, "初始化 115 客户端失败"


def get_115_client(config: dict):
    global CLIENT_115, CLIENT_115_COOKIE
    if not Client115:
        return None, "115 组件未安装（p115client 不可用）"
    cookie = _get_115_cookie(config)
    if not cookie:
        return None, "未配置 115 Cookie，请先在网页配置中保存"
    if CLIENT_115 is None or CLIENT_115_COOKIE != cookie:
        client, err_msg = _new_115_client(cookie)
        if client is None:
            return None, err_msg
        CLIENT_115 = client
        CLIENT_115_COOKIE = cookie
    return CLIENT_115, ""


def get_115_secondary_client(config: dict):
    """Return a cached Client115 for the secondary account (115_secondary_cookie)."""
    global CLIENT_115_SECONDARY, CLIENT_115_SECONDARY_COOKIE
    if not Client115:
        return None, "115 组件未安装（p115client 不可用）"
    cookie = _get_115_secondary_cookie(config)
    if not cookie:
        return None, "未配置 115 副账号 Cookie"
    if CLIENT_115_SECONDARY is None or CLIENT_115_SECONDARY_COOKIE != cookie:
        client, err_msg = _new_115_client(cookie)
        if client is None:
            return None, f"副账号{err_msg}"
        CLIENT_115_SECONDARY = client
        CLIENT_115_SECONDARY_COOKIE = cookie
    return CLIENT_115_SECONDARY, ""


def _get_115_cookie(config: dict) -> str:
    return _shared_get_115_cookie(config)


def _get_115_secondary_cookie(config: dict) -> str:
    return ((config or {}).get('115_secondary_cookie') or '').strip()


def _close_115_client(client) -> None:
    for target in (getattr(client, 'p115_client', None), getattr(client, 'session', None), client):
        close = getattr(target, 'close', None)
        if callable(close):
            try:
                close()
            except Exception:
                pass


def _reset_115_client_cache(client=None) -> None:
    global CLIENT_115, CLIENT_115_COOKIE, CLIENT_115_SECONDARY, CLIENT_115_SECONDARY_COOKIE
    cached = CLIENT_115
    if client is None or cached is client:
        if cached is not None:
            _close_115_client(cached)
        CLIENT_115 = None
        CLIENT_115_COOKIE = None
    cached_secondary = CLIENT_115_SECONDARY
    if client is None or cached_secondary is client:
        if cached_secondary is not None:
            _close_115_client(cached_secondary)
        CLIENT_115_SECONDARY = None
        CLIENT_115_SECONDARY_COOKIE = None


def get_guangya_client(config: dict):
    global CLIENT_GUANGYA, CLIENT_GUANGYA_TOKEN, CLIENT_GUANGYA_REFRESH_TOKEN
    if not ClientGuangya:
        return None, "光鸭组件未安装（api_guangya 不可用）"
    token = (
        config.get('guangya_access_token')
        or config.get('guangya_token')
        or ''
    ).strip()
    refresh_token = (config.get('guangya_refresh_token') or '').strip()
    if not token:
        return None, "未配置光鸭 Access Token，请先在网页配置中保存"
    if (
        CLIENT_GUANGYA is None
        or CLIENT_GUANGYA_TOKEN != token
        or CLIENT_GUANGYA_REFRESH_TOKEN != refresh_token
    ):
        try:
            CLIENT_GUANGYA = ClientGuangya(access_token=token, refresh_token=refresh_token)
            CLIENT_GUANGYA_TOKEN = token
            CLIENT_GUANGYA_REFRESH_TOKEN = refresh_token
        except Exception as e:
            return None, f"初始化光鸭客户端失败: {e}"
    return CLIENT_GUANGYA, ""


def _save_config_to_disk(config: dict) -> None:
    """原子写回 config.json 并使 load_config 的 mtime 缓存失效。

    只用于后台任务对配置的零散修补（如光鸭刷新后的 token 持久化、/movie 申请）；
    Web 配置页仍走 app.py 自己的保存路径。
    """
    _atomic_write_text(CONFIG_FILE, json.dumps(config, ensure_ascii=False, indent=2))
    _LOAD_CONFIG_CACHE["signature"] = None
    _LOAD_CONFIG_CACHE["config"] = None


def _sync_guangya_tokens_to_config(config: dict, client_guangya) -> None:
    global CLIENT_GUANGYA_TOKEN, CLIENT_GUANGYA_REFRESH_TOKEN
    if not isinstance(config, dict) or client_guangya is None:
        return
    access_token = str(getattr(client_guangya, "access_token", "") or "").strip()
    refresh_token = str(getattr(client_guangya, "refresh_token_value", "") or "").strip()
    changed = False
    if access_token and access_token != str(config.get("guangya_access_token") or ""):
        config["guangya_access_token"] = access_token
        CLIENT_GUANGYA_TOKEN = access_token
        changed = True
    if refresh_token and refresh_token != str(config.get("guangya_refresh_token") or ""):
        config["guangya_refresh_token"] = refresh_token
        CLIENT_GUANGYA_REFRESH_TOKEN = refresh_token
        changed = True
    if changed:
        try:
            _save_config_to_disk(config)
        except Exception:
            logger.exception("Failed to persist refreshed Guangya token")


def _guangya_proactive_refresh(config: dict) -> None:
    """Periodically renew the Guangya access token before it expires.

    The access token lives ~2 hours; the refresh token is stable and reusable
    across processes/machines (probe-verified), so this is safe to run
    independently on every host sharing the same account.
    """
    try:
        client, err = get_guangya_client(config)
        if client is None:
            return
        if not str(getattr(client, "refresh_token_value", "") or "").strip():
            return
        ok, err = client.refresh_access_token()
        if ok:
            _sync_guangya_tokens_to_config(config, client)
            downloader.log("光鸭 Access Token 已主动续期", "info")
        else:
            downloader.log(f"光鸭 Token 主动续期失败：{err}", "warning")
    except Exception as exc:
        logger.warning("光鸭主动续期异常: %s", exc)


async def _guangya_token_refresh_loop():
    """Background task: renew the Guangya access token on a fixed interval."""
    while True:
        try:
            hours = float((load_config().get("guangya_token_refresh_interval_hours") or 1))
            interval = int(max(0.5, hours) * 3600)
        except Exception:
            interval = 3600
        await asyncio.sleep(interval)
        try:
            cfg = load_config()
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, _guangya_proactive_refresh, cfg)
        except Exception as exc:
            logger.warning("光鸭周期续期任务异常: %s", exc)


# 同一链接只允许一个进行中的复查任务，避免并发复查把同一文件恢复出 "name (1).mp4" 副本
_GUANGYA_RECHECK_TASKS: dict = {}


async def _receive_guangya_share_link_with_timeout(client_guangya, config: dict, link: str, **kwargs) -> dict:
    global CLIENT_GUANGYA, CLIENT_GUANGYA_TOKEN, CLIENT_GUANGYA_REFRESH_TOKEN
    # Apply at the shared entry point, including pending selections and retries.
    if str(config.get('guangya_use_message_title', True)).lower() not in ('true', '1', 'on', 'yes'):
        kwargs.pop('folder_name', None)
    timeout_seconds = _get_guangya_transfer_timeout(config)
    method = getattr(client_guangya, 'receive_share_link', None)
    if method is None:
        return {
            "success": False,
            "message": "当前光鸭组件不支持分享转存接口，请更新后重试。",
            "error": "TRANSFER_NOT_AVAILABLE",
        }
    try:
        task = asyncio.to_thread(method, link, **kwargs)
    except AttributeError:
        loop = asyncio.get_running_loop()
        task = loop.run_in_executor(None, lambda: method(link, **kwargs))
    try:
        result = await asyncio.wait_for(task, timeout=timeout_seconds)
        _sync_guangya_tokens_to_config(config, client_guangya)
        if isinstance(result, dict) and result.get('success'):
            rename = result.get('rename') or {}
            logger.info(
                "Guangya transfer done link=%s folder=%r target=%s skipped_existing=%s "
                "rename(renamed=%s skipped=%s conflicts=%s failed=%s)",
                link, result.get('folder_name') or '', result.get('target_cid') or '',
                result.get('skipped_existing') or 0,
                rename.get('renamed', '-'), rename.get('skipped', '-'),
                rename.get('conflicts', '-'), rename.get('failed', '-'),
            )
            for entry in (rename.get('items') or [])[:20]:
                if entry.get('status') != 'renamed':
                    logger.warning(
                        "Guangya rename not applied: %r -> %r status=%s %s",
                        entry.get('name'), entry.get('target'),
                        entry.get('status'), entry.get('message') or '',
                    )
            try:
                _schedule_guangya_transfer_recheck(client_guangya, config, link, kwargs, result)
            except Exception:
                logger.exception("Guangya recheck schedule failed link=%s", link)
        return result
    except asyncio.TimeoutError:
        CLIENT_GUANGYA = None
        CLIENT_GUANGYA_TOKEN = None
        CLIENT_GUANGYA_REFRESH_TOKEN = None
        logger.warning("Guangya share receive timed out after %ss link=%s", timeout_seconds, link)
        return {
            "success": False,
            "message": f"光鸭转存超时（{timeout_seconds}秒），链接已解析，请稍后重试或手动转存。",
            "error": "TRANSFER_TIMEOUT",
        }
    except GuangyaAuthError as e:
        CLIENT_GUANGYA = None
        CLIENT_GUANGYA_TOKEN = None
        CLIENT_GUANGYA_REFRESH_TOKEN = None
        logger.warning("Guangya auth failed while receiving share link=%s: %s", link, e)
        return {
            "success": False,
            "message": str(e),
            "error": "AUTH_EXPIRED",
        }
    except Exception:
        logger.exception("Guangya share receive failed link=%s", link)
        return {
            "success": False,
            "message": "光鸭转存异常，请稍后重试或手动转存。",
            "error": "TRANSFER_EXCEPTION",
        }


_115_OFFLINE_QUOTA_STATE_FILE = os.path.join(CONFIG_DIR, '115_offline_quota_state.json')
_115_OFFLINE_QUOTA_STATE_CACHE = None


def _load_115_offline_quota_state() -> dict:
    """Load per-account quota-exhaustion marks: {account: 'YYYY-MM-DD'}."""
    global _115_OFFLINE_QUOTA_STATE_CACHE
    if _115_OFFLINE_QUOTA_STATE_CACHE is not None:
        return _115_OFFLINE_QUOTA_STATE_CACHE
    state = {}
    try:
        with open(_115_OFFLINE_QUOTA_STATE_FILE, 'r', encoding='utf-8') as f:
            raw = json.load(f)
        if isinstance(raw, dict):
            state = {str(k): str(v) for k, v in raw.items() if v}
    except Exception:
        state = {}
    _115_OFFLINE_QUOTA_STATE_CACHE = state
    return state


def _save_115_offline_quota_state(state: dict) -> None:
    global _115_OFFLINE_QUOTA_STATE_CACHE
    _115_OFFLINE_QUOTA_STATE_CACHE = dict(state)
    try:
        _atomic_write_text(
            _115_OFFLINE_QUOTA_STATE_FILE,
            json.dumps(_115_OFFLINE_QUOTA_STATE_CACHE, ensure_ascii=False),
        )
    except Exception:
        logger.warning("failed to persist 115 offline quota state", exc_info=True)


def _extract_bot_id_from_token(bot_token: str) -> Optional[int]:
    """Extract bot id prefix from token like '<bot_id>:<secret>' for validation."""
    if not bot_token or ':' not in bot_token:
        return None
    head = (bot_token or '').split(':', 1)[0].strip()
    if not head.isdigit():
        return None
    try:
        return int(head)
    except Exception:
        return None


def resolve_writable_download_dir(config):
    """Return a writable download path, falling back to project downloads dir."""
    configured_path = config.get('downloader', {}).get('default_path') or os.path.join(BASE_DIR, 'downloads')
    candidate = os.path.abspath(os.path.expanduser(configured_path))

    def _is_writable_dir(path):
        try:
            os.makedirs(path, exist_ok=True)
            test_file = os.path.join(path, '.write_test')
            with open(test_file, 'w', encoding='utf-8') as f:
                f.write('ok')
            os.remove(test_file)
            return True
        except Exception:
            return False

    if _is_writable_dir(candidate):
        return candidate, None

    fallback = os.path.join(BASE_DIR, 'downloads')
    if _is_writable_dir(fallback):
        return fallback, candidate

    return None, candidate


def resolve_youtube_quality_mode(config):
    """Pick YouTube quality mode for bot link downloads.

    Defaults to ultra_quality to avoid unnecessary 1080p caps on 4K sources.
    """
    downloader_cfg = (config or {}).get('downloader', {}) if isinstance(config, dict) else {}
    if not isinstance(downloader_cfg, dict):
        downloader_cfg = {}

    mode = (downloader_cfg.get('youtube_quality_mode') or 'ultra_quality').strip()
    if mode in {'super_fast_720p', 'fast_compatible', 'balanced_hd', 'ultra_quality'}:
        return mode
    return 'ultra_quality'


def normalize_quality_mode(mode: str, default: str = 'balanced_hd') -> str:
    allowed = {'super_fast_720p', 'fast_compatible', 'balanced_hd', 'ultra_quality'}
    normalized = (mode or '').strip()
    return normalized if normalized in allowed else default


def normalize_upload_mode(mode: str, default: str = 'transcode') -> str:
    allowed = {'transcode', 'original', 'document'}
    normalized = (mode or '').strip().lower()
    return normalized if normalized in allowed else default


def is_streaming_compatible_media(probe: Optional[dict]) -> bool:
    if not isinstance(probe, dict):
        return False
    video_stream = probe.get('video_stream')
    if not isinstance(video_stream, dict):
        return False

    vcodec = (probe.get('vcodec') or '').lower()
    pix_fmt = (probe.get('pix_fmt') or '').lower()
    color_range = (probe.get('color_range') or '').lower()
    rotation = int(probe.get('rotation') or 0) % 360
    sar = str(probe.get('sar') or '').strip()

    if vcodec != 'h264':
        return False
    if pix_fmt != 'yuv420p':
        return False
    if color_range in ('pc', 'jpeg', 'full'):
        return False
    if rotation != 0:
        return False
    if sar and sar not in ('1:1', 'N/A', 'unknown', '0:1'):
        return False
    return True


def acquire_single_instance_lock():
    """Ensure only one bot_monitor process can run at a time."""
    os.makedirs(CONFIG_DIR, exist_ok=True)
    lock_fp = open(BOT_LOCK_FILE, 'w', encoding='utf-8')
    try:
        fcntl.flock(lock_fp.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        lock_fp.write(str(os.getpid()))
        lock_fp.flush()
        return lock_fp
    except BlockingIOError:
        try:
            lock_fp.close()
        except Exception:
            pass
        return None

def merge_cookies_logic(existing_path, new_path):
    """
    Merges new cookies into existing cookies.
    - Standardizes both files to Netscape format using downloader._prepare_cookies.
    - If a domain exists in new cookies, all cookies for that domain in existing file are removed.
    - Appends new cookies.
    - Preserves Netscape HttpOnly cookie rows whose domain starts with #HttpOnly_.
    """
    # 1. Standardize new cookies
    validated_new_path = downloader._prepare_cookies(new_path)
    
    new_cookies_lines = []
    new_domains = set()
    
    try:
        with open(validated_new_path, 'r', encoding='utf-8') as f:
            for line in f:
                line = line.strip()
                if not _is_netscape_cookie_data_line(line):
                    continue
                parts = line.split('\t')
                # Netscape: domain flag path secure expiration name value (7 fields)
                if len(parts) >= 6: 
                    domain = _normalize_cookie_domain_for_merge(parts[0])
                    new_domains.add(domain)
                    new_cookies_lines.append(line)
    except Exception as e:
        downloader.log(f"Error parsing new cookies: {e}", "error")
        # Cleanup temp
        if validated_new_path != new_path and os.path.exists(validated_new_path):
            try: os.remove(validated_new_path)
            except Exception: pass
        return False, str(e)

    # 2. Read and Filter Existing Cookies
    existing_cookies_lines = []
    if os.path.exists(existing_path):
        validated_existing_path = downloader._prepare_cookies(existing_path)
        try:
            with open(validated_existing_path, 'r', encoding='utf-8') as f:
                for line in f:
                    line = line.strip()
                    if not _is_netscape_cookie_data_line(line):
                        continue
                    parts = line.split('\t')
                    if len(parts) >= 6:
                        domain = _normalize_cookie_domain_for_merge(parts[0])
                        if domain in new_domains:
                            continue # Skip old cookie if domain is in new update
                        existing_cookies_lines.append(line)
        except Exception as e:
            downloader.log(f"Error parsing existing cookies: {e}", "warning")
            # Proceed with empty existing if corrupt
        
        # Clean up temp existing if created
        if validated_existing_path != existing_path and os.path.exists(validated_existing_path):
            try: os.remove(validated_existing_path)
            except Exception: pass

    # 3. Write Merged Result atomically so concurrent yt-dlp runs never see a partial cookies.txt
    try:
        merged_lines = [
            "# Netscape HTTP Cookie File",
            f"# Updated by bot_monitor.py at {time.strftime('%Y-%m-%d %H:%M:%S')}",
            "",
            *existing_cookies_lines,
            *new_cookies_lines,
        ]
        _atomic_write_text(existing_path, "\n".join(merged_lines) + "\n")
        
        # Cleanup temp new
        if validated_new_path != new_path and os.path.exists(validated_new_path):
            try: os.remove(validated_new_path)
            except Exception: pass
            
        return True, f"Updated {len(new_cookies_lines)} cookies. Overwrote {len(new_domains)} domains."
    except Exception as e:
        downloader.log(f"Error writing merged cookies: {e}", "error")
        return False, str(e)

def _get_secondary_bot_token(config: dict) -> str:
    return (
        ((config or {}).get('bot', {}).get('secondary_token') or '').strip()
        or (os.environ.get('TELEGRAM_BOT_TOKEN_SECONDARY') or '').strip()
    )


def _prepare_session_db(session_path: str, label: str = "") -> None:
    db_file = session_path + '.session'
    try:
        conn = sqlite3.connect(db_file, timeout=10)
        conn.execute('PRAGMA journal_mode=WAL')
        conn.execute('PRAGMA busy_timeout=10000')
        conn.commit()
        conn.close()
        downloader.log(f"Pre-configured session database with WAL mode{label}")
    except Exception as e:
        downloader.log(f"Warning: Could not pre-configure database{label}: {e}", "warning")


async def _start_secondary_bot(config: dict, api_id, api_hash):
    """Start the scoped secondary bot: resource links land in the secondary 115 account.

    Returns the connected TelegramClient, or None when not configured / failed.
    """
    bot_token = _get_secondary_bot_token(config)
    if not bot_token:
        return None
    if not Client115:
        downloader.log("副 Bot 未启动：115 组件不可用。", "warning")
        return None

    session_path = os.path.join(CONFIG_DIR, TELEGRAM_SESSION_NAME_SECONDARY)
    _prepare_session_db(session_path, "（副 Bot）")

    telethon_proxy = _build_telethon_proxy_from_config(config)
    telethon_args = {"proxy": telethon_proxy} if telethon_proxy else {}
    client = TelegramClient(session_path, api_id, api_hash, **telethon_args)

    expected_bot_id = _extract_bot_id_from_token(bot_token)
    try:
        await client.connect()
        if await client.is_user_authorized():
            me = await client.get_me()
            current_id = int(getattr(me, 'id', 0) or 0)
            is_bot = bool(getattr(me, 'bot', False))
            if not is_bot or (expected_bot_id and current_id and current_id != expected_bot_id):
                downloader.log("副 Bot session 与 token 不匹配，重建 session...", "warning")
                await client.disconnect()
                for suffix in ('.session', '.session-journal', '.session-shm', '.session-wal'):
                    try:
                        p = session_path + suffix
                        if os.path.exists(p):
                            os.remove(p)
                    except Exception as e:
                        downloader.log(f"Failed to remove old secondary session file: {e}", "warning")
                client = TelegramClient(session_path, api_id, api_hash, **telethon_args)
        else:
            await client.disconnect()
    except Exception as e:
        downloader.log(f"副 Bot session 预检失败，按全新登录继续: {e}", "warning")
        try:
            await client.disconnect()
        except Exception:
            pass

    @client.on(events.NewMessage(pattern='/start'))
    async def secondary_start_handler(event):
        await event.reply(
            "👋 我是副 Bot。发给我 ed2k / 磁力 / 115 分享链接，"
            "会用 **115 副账号** 转存到副号默认目录。\n"
            "消息里带 `cid=目标目录` 或 `cid=目录别名` 可临时指定目录。",
            buttons=[[types.KeyboardButtonCallback("📖 帮助", data=b'sec_help')]],
        )

    @client.on(events.CallbackQuery(data=b'sec_help'))
    async def secondary_help_handler(event):
        await event.answer(
            "发链接即可：ed2k/磁力→副账号云下载；115 分享→副账号转存。配额不足时自动回退主账号。",
            alert=True,
        )

    @client.on(events.NewMessage(incoming=True))
    async def secondary_incoming_handler(event):
        text = (event.text or '').strip()
        if not text or text.startswith('/'):
            if text and text.startswith('/') and text not in ('/start',):
                await event.reply("副 Bot 只处理 ed2k / 磁力 / 115 分享链接，其他命令请用主 Bot。")
            return
        cfg = load_config()
        sender_id = int(getattr(event, 'sender_id', 0) or 0)

        pending = PENDING_115_SHARE_SECONDARY.get(sender_id) or {}
        if pending.get('items') and pending.get('link'):
            selection_text = text.lower()
            items = pending['items']
            if selection_text in ('all', '全部'):
                selected_ids = [item.get('id') for item in items if item.get('id')]
            else:
                tokens = [t for t in re.split(r'[,\s]+', selection_text) if t]
                selected_ids = []
                for token in tokens:
                    if token.isdigit():
                        idx = int(token)
                        if 1 <= idx <= len(items):
                            selected_ids.append(items[idx - 1].get('id'))
                        else:
                            selected_ids.append(token)
                    else:
                        selected_ids.append(token)
                selected_ids = [i for i in selected_ids if i]
            if not selected_ids:
                await event.reply("❌ 未识别到有效序号或文件ID，请重新回复。")
                return
            target_cid = (_extract_explicit_115_cid(text, cfg, 'secondary')
                          or _offline_cid_from_forwarded_channel(cfg, getattr(event, 'message', None), 'secondary')
                          or pending.get('target_cid') or '')
            if not target_cid:
                await event.reply("❌ 需要指定目标 CID，例如：`cid=123456`")
                return
            client_115, err_msg = get_115_secondary_client(cfg)
            if not client_115:
                await event.reply(f"❌ 115 转存失败: {err_msg}")
                return
            PENDING_115_SHARE_SECONDARY.pop(sender_id, None)
            await event.reply("收到选择，开始转存（副账号）...")
            try:
                result = await _receive_115_share_link_with_timeout(
                    client_115,
                    cfg,
                    pending['link'],
                    target_cid=target_cid,
                    file_ids=selected_ids,
                    accept_all=False,
                    share_folder_clean_override=_forwarded_channel_share_folder_clean(cfg, getattr(event, 'message', None)),
                )
            except Exception as exc:
                result = {'success': False, 'message': str(exc)}
            _log_bot_share_transfer_result(
                result,
                pending['link'],
                target_cid=target_cid,
                items=items,
                selected_ids=selected_ids,
                fallback_content="115 分享选择转存",
                source="telegram_bot_115_secondary",
                source_label="Telegram 副Bot 115 转存",
                source_detail="手动选择条目",
                cloud="115",
                movie_title=pending.get("movie_title") or "",
            )
            if result.get('success'):
                await event.reply("✅ 转存完成（副账号）")
            else:
                await event.reply(f"❌ 转存失败: {result.get('message') or '未知错误'}")
            return

        share_link = _extract_115_share_link_from_message(event.message)
        if share_link:
            message_title = _transfer_log_title_from_message_text(text, share_link)
            cid_token = _extract_115_cid_token(text)
            if cid_token and not _resolve_115_cid_token(cid_token, cfg, 'secondary'):
                await event.reply(_unknown_115_cid_alias_reply(cid_token, cfg))
                return
            target_cid = (_extract_explicit_115_cid(text, cfg, 'secondary')
                          or _offline_cid_from_forwarded_channel(cfg, getattr(event, 'message', None), 'secondary')
                          or _offline_account_default_cid(cfg, 'secondary'))
            if not target_cid:
                await event.reply("❌ 未配置副账号默认目标 CID，请在消息中带上 `cid=目标目录`。")
                return
            client_115, err_msg = get_115_secondary_client(cfg)
            if not client_115:
                await event.reply(f"❌ 115 转存失败: {err_msg}")
                return
            await event.reply("收到 115 分享链接，正在转存（副账号）...")
            result = await _receive_115_share_link_auto_all(
                client_115,
                cfg,
                share_link,
                target_cid=target_cid,
                share_folder_clean_override=_forwarded_channel_share_folder_clean(cfg, getattr(event, 'message', None)),
            )
            if result.get('need_select'):
                items = result.get('items') or []
                if items:
                    _store_pending_share(
                        PENDING_115_SHARE_SECONDARY,
                        sender_id,
                        {
                            'link': share_link,
                            'items': items,
                            'target_cid': target_cid,
                            'movie_title': message_title,
                        },
                    )
                    await event.reply(
                        "分享链接包含多个项目，请回复序号或发送 “all/全部”\n\n"
                        + _format_115_items(items)
                    )
                else:
                    await event.reply("❌ 解析分享内容失败，未获取到文件列表。")
                return
            _log_bot_share_transfer_result(
                result,
                share_link,
                target_cid=target_cid,
                fallback_content="115 分享转存",
                source="telegram_bot_115_secondary",
                source_label="Telegram 副Bot 115 转存",
                cloud="115",
                movie_title=message_title,
            )
            if result.get('success'):
                await event.reply("✅ 转存完成（副账号）")
            else:
                await event.reply(f"❌ 转存失败: {result.get('message') or '未知错误'}")
            return

        links = _extract_direct_resource_links_from_text(text)
        if await _add_115_offline_links_reply(event, cfg, links, account='secondary'):
            return

        await event.reply("未识别到 ed2k / 磁力 / 115 分享链接。")

    try:
        await client.start(bot_token=bot_token)
    except Exception as e:
        downloader.log(f"副 Bot 启动失败: {e}", "error")
        try:
            await client.disconnect()
        except Exception:
            pass
        return None

    try:
        await client(functions.bots.SetBotCommandsRequest(
            commands=[types.BotCommand("start", "开始")],
            scope=types.BotCommandScopeDefault(),
            lang_code="",
        ))
    except Exception as e:
        downloader.log(f"副 Bot 设置命令菜单失败: {e}", "warning")

    downloader.log(f"✓ 副 Bot 已启动（fingerprint={_token_fingerprint(bot_token)}）")
    return client


def _register_download_setting_callbacks(client, bm_mod):
    callbacks = [
        (b"dl_yt_super_fast_720p", "youtube_quality_mode", "super_fast_720p", "YouTube 模式已设为超快720p"),
        (b"dl_yt_fast_compatible", "youtube_quality_mode", "fast_compatible", "YouTube 模式已设为快速1080p"),
        (b"dl_yt_balanced_hd", "youtube_quality_mode", "balanced_hd", "YouTube 模式已设为均衡高清"),
        (b"dl_yt_ultra_quality", "youtube_quality_mode", "ultra_quality", "YouTube 模式已设为超清优先"),
        (b"dl_general_super_fast_720p", "quality_mode", "super_fast_720p", "通用模式已设为超快720p"),
        (b"dl_general_balanced_hd", "quality_mode", "balanced_hd", "通用模式已设为均衡高清"),
        (b"dl_general_fast_compatible", "quality_mode", "fast_compatible", "通用模式已设为快速1080p"),
        (b"dl_general_ultra_quality", "quality_mode", "ultra_quality", "通用模式已设为超清优先"),
        (b"dl_upload_transcode", "upload_mode", "transcode", "上传策略已设为兼容转码"),
        (b"dl_upload_original", "upload_mode", "original", "上传策略已设为原码直传"),
        (b"dl_upload_document", "upload_mode", "document", "上传策略已设为原码文件发送"),
    ]
    for data_bytes, cfg_key, cfg_val, toast in callbacks:
        @client.on(events.CallbackQuery(data=data_bytes))
        async def _handler(event, _k=cfg_key, _v=cfg_val, _toast=toast):
            cfg = load_config()
            dl_cfg = _bot_message_service.ensure_downloader_config(cfg)
            dl_cfg[_k] = _v
            if _bot_message_service.save_runtime_config(bm_mod, cfg):
                await event.answer(_toast)
                await event.respond(
                    _bot_message_service.build_download_settings_text(bm_mod, cfg),
                    buttons=_bot_message_service.build_download_settings_buttons(types),
                )
            else:
                await event.answer("保存失败", alert=True)


async def main():
    bm_mod = sys.modules[__name__]
    lock_fp = acquire_single_instance_lock()
    if lock_fp is None:
        downloader.log("检测到已有 bot_monitor 实例在运行，当前进程退出以避免 session 锁冲突。", "warning")
        return

    config = load_config()
    api_id = os.environ.get("TELEGRAM_API_ID") or config.get("telegram", {}).get("api_id")
    api_hash = os.environ.get("TELEGRAM_API_HASH") or config.get("telegram", {}).get("api_hash")
    config_bot_token = (config.get("bot", {}).get("token") or "").strip()
    env_bot_token = (os.environ.get("TELEGRAM_BOT_TOKEN") or "").strip()
    bot_token = config_bot_token or env_bot_token
    bot_token_source = "config.json" if config_bot_token else ("env" if env_bot_token else "none")

    downloader.log(f"Bot token source={bot_token_source}, fingerprint={_token_fingerprint(bot_token)}", "info")

    if not api_id or not api_hash or not bot_token:
        downloader.log("Bot credentials (API ID, Hash, or Token) missing. Bot monitor will not start.", "warning")
        return

    try:
        api_id = int(api_id)
    except (ValueError, TypeError):
        logger.error(f"API ID must be an integer. Got: {api_id}")
        return

    session_path = os.path.join(CONFIG_DIR, TELEGRAM_SESSION_NAME)
    db_file = session_path + ".session"
    try:
        conn = sqlite3.connect(db_file, timeout=10)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=10000")
        conn.commit()
        conn.close()
        downloader.log("Pre-configured session database with WAL mode")
    except Exception as e:
        downloader.log(f"Warning: Could not pre-configure database: {e}", "warning")

    telethon_proxy = _build_telethon_proxy_from_config(config)
    telethon_args = {"proxy": telethon_proxy} if telethon_proxy else {}
    client = TelegramClient(session_path, api_id, api_hash, **telethon_args)

    waiting_for_cookies: Set[int] = set()
    waiting_for_download_path: Set[int] = set()

    welcome_text = (
        "👋 **你好！我是您的文件监控助手。**\n\n"
        "我可以帮您下载视频（支持 YouTube、TikTok、X/Twitter、Facebook、Instagram 等）。\n\n"
        "👇 **点击下方按钮开始交互**"
    )
    help_text = (
        "🛠 **帮助菜单**\n\n"
        "1. **发送链接**: 直接粘贴 URL。\n"
        "2. **更新 Cookies**: 点击菜单按钮后发送文件或文本。\n"
        "3. **TG 表情转 GIF**: 直接发送贴纸或自定义表情。\n"
        "4. **下载设置**: 发送 `/download_settings` 或点 `⚙️ 下载设置`\n"
        "5. **检查 Cookies**: 发送 `/cookies_status`\n"
        "6. **深度检查 Cookies**: 发送 `/cookies_check`\n"
        "7. **搜寻影视**: 发送 `/movie <剧名>` (例如: `/movie 金玉满堂`)\n"
        "8. **115 转存**: 发送 115 分享链接（可带 `cid=目标目录`）\n"
        "9. **光鸭转存**: 发送光鸭分享链接（可带 `cid=目标目录` 或 `gy=光鸭目录ID`）\n"
        "10. **影巢转 115**: 发送影巢链接（可带 `cid=目标目录`）\n"
    )

    @client.on(events.NewMessage(pattern="/start"))
    async def start_handler(event):
        await event.reply(welcome_text, buttons=build_main_menu_buttons())

    @client.on(events.CallbackQuery(data=b"clear_history"))
    async def clear_history_callback_handler(event):
        await event.answer("正在清理...")
        chat_id = event.chat_id
        downloader.clear_logs()
        await client.send_message(chat_id, "✅ **日志已清除**\n(由于 Telegram 限制，机器人无法删除历史聊天记录，请您手动清理)")
        await client.send_message(chat_id, welcome_text, buttons=build_main_menu_buttons())

    @client.on(events.NewMessage(pattern="/download_settings"))
    async def download_settings_handler(event):
        cfg = load_config()
        await event.reply(
            _bot_message_service.build_download_settings_text(bm_mod, cfg),
            buttons=_bot_message_service.build_download_settings_buttons(types),
        )

    @client.on(events.CallbackQuery(data=b"dl_settings"))
    async def download_settings_callback_handler(event):
        await event.answer("已刷新")
        cfg = load_config()
        await event.respond(
            _bot_message_service.build_download_settings_text(bm_mod, cfg),
            buttons=_bot_message_service.build_download_settings_buttons(types),
        )

    @client.on(events.CallbackQuery(data=b"dl_set_path"))
    async def download_set_path_callback_handler(event):
        waiting_for_download_path.add(event.sender_id)
        await event.answer()
        await event.respond("请发送新的下载目录绝对路径，例如：`/app/downloads`\n发送 `/cancel` 可取消。")

    _register_download_setting_callbacks(client, bm_mod)

    @client.on(events.CallbackQuery(data=b"update_cookies"))
    async def cookie_callback_handler(event):
        waiting_for_cookies.add(event.sender_id)
        await event.answer()
        await event.respond("请现在发送 `cookies.txt` 文件，或者直接粘贴 Cookies 内容发送给我。\n(发送 /cancel 可取消操作)")

    @client.on(events.CallbackQuery(data=b"help_menu"))
    async def help_callback_handler(event):
        await event.answer()
        await event.respond(help_text)

    @client.on(events.NewMessage(pattern="/cancel"))
    async def cancel_handler(event):
        sender_id = event.sender_id
        was_waiting = False
        if sender_id in waiting_for_cookies:
            waiting_for_cookies.remove(sender_id)
            was_waiting = True
        if sender_id in waiting_for_download_path:
            waiting_for_download_path.remove(sender_id)
            was_waiting = True
        if sender_id in PENDING_115_SHARE:
            PENDING_115_SHARE.pop(sender_id, None)
            was_waiting = True
        if sender_id in PENDING_GUANGYA_SHARE:
            PENDING_GUANGYA_SHARE.pop(sender_id, None)
            was_waiting = True
        await event.reply("❌ 操作已取消。" if was_waiting else "当前没有进行中的操作。")

    @client.on(events.NewMessage(pattern="/help"))
    async def help_handler(event):
        await event.reply(help_text)

    @client.on(events.NewMessage(pattern="/cookies_status"))
    async def cookies_status_handler(event):
        cfg = load_config()
        await event.reply(_bot_message_service.build_cookies_status_text(bm_mod, cfg))

    @client.on(events.NewMessage(pattern="/cookies_check"))
    async def cookies_check_handler(event):
        cfg = load_config()
        await event.reply(_bot_message_service.build_cookies_check_text(bm_mod, cfg))

    @client.on(events.NewMessage(pattern="/movie"))
    async def movie_handler(event):
        command_parts = event.text.split(" ", 1)
        if len(command_parts) < 2:
            await event.reply("🔎 **影巢搜索**\n使用方法: `/movie <影视名称>`\n例如: `/movie 奥本海默`")
            return
        title = command_parts[1].strip()
        if not title:
            await event.reply("❌ 请输入影视名称。")
            return
        cfg = load_config()
        resource_requests = cfg.get("resource_requests", [])
        resource_requests.insert(0, {
            "id": str(uuid.uuid4()),
            "title": title,
            "status": "pending",
            "result": "",
            "error": "",
            "time": time.strftime("%Y-%m-%d %H:%M:%S"),
            "chat_id": event.chat_id,
        })
        cfg["resource_requests"] = resource_requests
        try:
            _save_config_to_disk(cfg)
            await event.reply(f"🎬 **影视资源申请已提交**\n名称: {title}\n状态: 排队中...\n\n系统搜索完成后将给您发送结果。")
            logger.info(f"Bot: Added resource request '{title}' via /movie command.")
        except Exception as e:
            logger.error(f"Bot: Failed to save resource request: {e}")
            await event.reply(f"❌ 提交失败: {str(e)}")

    @client.on(events.NewMessage(pattern="/status"))
    async def status_handler(event):
        await event.reply("✅ **服务运行正常**\n等待任务中...")

    @client.on(events.NewMessage(incoming=True))
    async def message_handler(event):
        await _bot_message_service.dispatch_private_message(
            bm_mod, client, event, waiting_for_cookies, waiting_for_download_path
        )

    client = await _bot_message_service.ensure_valid_bot_session(
        bm_mod, client, session_path, api_id, api_hash, bot_token, config
    )

    downloader.log("Starting Bot...")
    max_retries = 10
    for i in range(max_retries):
        try:
            await client.start(bot_token=bot_token)
            downloader.log("✓ Bot started successfully with WAL mode enabled")
            break
        except Exception as e:
            if "database is locked" in str(e).lower() and i < max_retries - 1:
                wait_time = min(3 * (i + 1), 15)
                downloader.log(f"Database locked, retrying {i+1}/{max_retries} in {wait_time}s...")
                await asyncio.sleep(wait_time)
            else:
                downloader.log(f"Failed to start bot after {max_retries} retries: {e}", "error")
                raise e

    try:
        await client(functions.bots.SetBotCommandsRequest(
            commands=[
                types.BotCommand("start", "开始菜单"),
                types.BotCommand("cookies_status", "检查 Cookies 状态"),
                types.BotCommand("cookies_check", "深度检查 Cookies 可用性"),
                types.BotCommand("movie", "影巢资源搜寻"),
                types.BotCommand("help", "使用帮助"),
                types.BotCommand("status", "检查服务状态"),
            ],
            scope=types.BotCommandScopeDefault(),
            lang_code="",
        ))
        downloader.log("Bot commands menu set successfully.")
    except Exception as e:
        downloader.log(f"Failed to set bot commands: {e}", "error")

    downloader.log("Bot is running...")
    secondary_client = None
    try:
        secondary_client = await _start_secondary_bot(load_config(), api_id, api_hash)
    except Exception as e:
        downloader.log(f"副 Bot 启动异常（不影响主 Bot）: {e}", "error")
    bg_tasks = [
        asyncio.create_task(message_queue_loop(client)),
        asyncio.create_task(_guangya_token_refresh_loop()),
    ]
    try:
        if secondary_client is not None:
            await asyncio.gather(
                client.run_until_disconnected(),
                secondary_client.run_until_disconnected(),
            )
        else:
            await client.run_until_disconnected()
    finally:
        for t in bg_tasks:
            t.cancel()
        await asyncio.gather(*bg_tasks, return_exceptions=True)


if __name__ == "__main__":
    setup_logging()
    asyncio.run(main())
