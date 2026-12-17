"""Configuration defaults and normalization service.

Extracted from ``app/app.py`` while preserving full symbol compatibility via
re-exports in ``app/app.py``.
"""

from __future__ import annotations

import os
import re
from typing import List, Optional
from urllib.parse import urlsplit, urlunsplit

try:
    from app import hdhive_openapi as _hdhive_openapi
    from app.huangguo_module import (
        HUANGGUO_AI_HUANLIAN_CATEGORY_URL,
        HUANGGUO_AI_MANJU_CATEGORY_URL,
        HUANGGUO_AI_MOGAI_CATEGORY_URL,
        HUANGGUO_DEFAULT_CATEGORY_URL,
        normalize_category_url,
    )
    from app.poster_guard import normalize_poster_policy
    from app.services.emby_poster_service import _normalize_emby_poster_image_mode
except ImportError:
    import hdhive_openapi as _hdhive_openapi  # type: ignore
    from huangguo_module import (  # type: ignore
        HUANGGUO_AI_HUANLIAN_CATEGORY_URL,
        HUANGGUO_AI_MANJU_CATEGORY_URL,
        HUANGGUO_AI_MOGAI_CATEGORY_URL,
        HUANGGUO_DEFAULT_CATEGORY_URL,
        normalize_category_url,
    )
    from poster_guard import normalize_poster_policy  # type: ignore
    from services.emby_poster_service import _normalize_emby_poster_image_mode  # type: ignore


HDHIVE_OPEN_API_RELAY_STATUS_INTERVAL_DEFAULT_MINUTES = 60
_HDHIVE_OPEN_API_RATE_LIMIT_MAX_REQUESTS = 3

_DRAMA_SHORT_DRAMA_KEYWORDS = (
    "短剧",
    "微短剧",
    "短剧场",
    "小程序剧",
    "竖屏剧",
    "微剧",
)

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


def _normalize_cron_expr(expr: str) -> str:
    return (expr or "").strip()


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


def _normalize_self_service_storage_mode(mode) -> str:
    normalized = str(mode or "any").strip().lower()
    if normalized not in ("any", "115", "123", "115_123"):
        return "any"
    return normalized


def _normalize_self_service_open_api_rate_limit_per_minute(
    raw, default: int = _HDHIVE_OPEN_API_RATE_LIMIT_MAX_REQUESTS
) -> int:
    try:
        value = int(raw if raw not in (None, "") else default)
    except Exception:
        value = int(default)
    return max(1, min(value, _HDHIVE_OPEN_API_RATE_LIMIT_MAX_REQUESTS))


def _normalize_hdhive_open_api_relay_status_interval_minutes(
    raw, default: int = HDHIVE_OPEN_API_RELAY_STATUS_INTERVAL_DEFAULT_MINUTES
) -> int:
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
    for mode in ("auto", "manual"):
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
    for key, default, low, high in [
        ("poster_scheduler_scan_limit", 0, 0, 50000),
        ("poster_scheduler_review_hours", 168, 1, 8760),
    ]:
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

    cfg["moviepilot_downloader"] = str(cfg.get("moviepilot_downloader") or "").strip()
    cfg["moviepilot_save_path"] = str(cfg.get("moviepilot_save_path") or "").strip()

    try:
        cfg["moviepilot_min_seeders"] = int(cfg.get("moviepilot_min_seeders", 0) or 0)
    except Exception:
        cfg["moviepilot_min_seeders"] = 0
    cfg["moviepilot_min_seeders"] = max(0, min(cfg["moviepilot_min_seeders"], 100000))

    cfg["moviepilot_prefer_keywords"] = str(cfg.get("moviepilot_prefer_keywords") or "").strip()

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


__all__ = [
    "HDHIVE_OPEN_API_RELAY_STATUS_INTERVAL_DEFAULT_MINUTES",
    "HUANGGUO_BUILTIN_CATEGORY_URLS",
    "HUANGGUO_CATEGORY_KEYS",
    "HUANGGUO_CATEGORY_LABELS",
    "_DRAMA_SHORT_DRAMA_KEYWORDS",
    "_HDHIVE_OPEN_API_RATE_LIMIT_MAX_REQUESTS",
    "_apply_huangguo_category_selection",
    "_compose_calendar_blacklist_keywords",
    "_default_danmu_auto_download_config",
    "_default_emby_gap_fill_config",
    "_default_emby_library_notify_config",
    "_default_emby_role_localization_config",
    "_default_emby_subtitle_check_config",
    "_default_huangguo_ai_huanlian_config",
    "_default_huangguo_ai_mogai_config",
    "_default_huangguo_short_drama_config",
    "_default_moviepilot_sync_config",
    "_default_playback_proxy_config",
    "_default_wxpusher_config",
    "_emby_duplicate_source_rules_text",
    "_emby_poster_path_mappings_text",
    "_huangguo_category_key",
    "_normalize_cron_expr",
    "_normalize_danmu_auto_download_config",
    "_normalize_emby_duplicate_source_rules",
    "_normalize_emby_gap_fill_config",
    "_normalize_emby_library_notify_config",
    "_normalize_emby_poster_path_mappings",
    "_normalize_emby_role_localization_config",
    "_normalize_emby_role_localization_mode",
    "_normalize_emby_subtitle_check_config",
    "_normalize_hdhive_auto_unlock_max_points",
    "_normalize_hdhive_open_api_relay_status_interval_minutes",
    "_normalize_huangguo_ai_huanlian_config",
    "_normalize_huangguo_ai_mogai_config",
    "_normalize_huangguo_category_urls",
    "_normalize_huangguo_config_by_key",
    "_normalize_huangguo_enabled_categories",
    "_normalize_huangguo_short_drama_config",
    "_normalize_huangguo_source_config",
    "_normalize_self_service_open_api_rate_limit_per_minute",
    "_normalize_self_service_resource_provider",
    "_normalize_self_service_storage_mode",
    "_normalize_wxpusher_config",
    "_parse_config_bool",
    "_parse_csv_tokens",
    "_parse_emby_library_ids",
    "_parse_emby_path_prefixes",
    "_parse_wxpusher_topic_ids",
    "_sanitize_danmu_api_base_url",
    "_self_service_request_type_to_media_type",
]
