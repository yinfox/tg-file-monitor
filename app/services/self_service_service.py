"""HDHive unlock cache, resource ranking/resolution/Dolby matching, 115 share transfer, public Emby auth/delete, and self-service request service.

Extracted from ``app/app.py`` while preserving full symbol compatibility via
re-exports in ``app/app.py``.
"""

from __future__ import annotations

import base64
import copy
import datetime
import hashlib
import html
import io
import json
import math
import os
import re
import signal
import sys
import threading
import time
import urllib
import uuid
from collections import Counter, defaultdict, deque
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple
from urllib.parse import quote, unquote, urlencode, urlparse, urlsplit, urlunsplit


def _app():
    mod = sys.modules.get("app.app")
    if mod is None:
        import app.app as mod
    return mod


def _hdhive_unlock_slug_lookup_keys(slug: str) -> list:
    clean_slug = _app()._normalize_hdhive_test_slug(slug)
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
    slug_keys = _app()._hdhive_unlock_slug_lookup_keys(slug)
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
        marker = _app()._format_season_label(requested_seasons or [])
    return str(marker or "").strip()


def _get_hdhive_cached_unlocked_url(
    slug: str,
    *,
    episode_hint_text: str = "",
    requested_seasons: Optional[list] = None,
) -> str:
    slug_keys = _app()._hdhive_unlock_slug_lookup_keys(slug)
    if not slug_keys:
        return ""
    try:
        import telegram_monitor as tg_monitor
    except Exception:
        return ""
    hint_marker = _app()._hdhive_cached_unlock_marker_from_hint(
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
    build = getattr(_app(), "_build_hdhive_full_url", None)
    if callable(build):
        try:
            full_url = str(build(data) or "").strip()
        except Exception:
            full_url = ""
    if not full_url:
        extractor = getattr(_app(), "_symedia_bridge_extract_115_share_url", None)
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
        data["slug"] = _app()._normalize_hdhive_test_slug(slug)
        cached_resp["data"] = data
    _app()._cache_set(
        _app()._HDHIVE_UNLOCK_RESULT_CACHE,
        _app()._HDHIVE_UNLOCK_RESULT_CACHE_LOCK,
        cache_key,
        cached_resp,
        max_items=_app()._HDHIVE_UNLOCK_RESULT_CACHE_MAX_ITEMS,
    )
    reusable_url = _app()._hdhive_unlock_response_reusable_url(resp)
    if not reusable_url:
        return
    remember = getattr(_app(), "_remember_hdhive_cached_unlocked_url", None)
    if callable(remember):
        try:
            unlock_points = _app()._hdhive_open_api_extract_unlock_points(resp)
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
    cache_key = _app()._hdhive_unlock_cache_key(base_url, slug)
    clean_slug = _app()._normalize_hdhive_test_slug(slug)
    if cache_key is None or not clean_slug:
        return producer()

    cached = _app()._cache_get(
        _app()._HDHIVE_UNLOCK_RESULT_CACHE,
        _app()._HDHIVE_UNLOCK_RESULT_CACHE_LOCK,
        cache_key,
        _app().HDHIVE_UNLOCK_RESULT_CACHE_TTL_SECONDS,
    )
    if isinstance(cached, dict):
        cached["cached"] = True
        cached["local_cache_hit"] = True
        return cached

    with _app()._HDHIVE_UNLOCK_INFLIGHT_LOCK:
        existing = _app()._HDHIVE_UNLOCK_INFLIGHT.get(cache_key)
        if isinstance(existing, dict):
            entry = existing
            owner = False
        else:
            entry = {"event": threading.Event(), "result": None}
            _app()._HDHIVE_UNLOCK_INFLIGHT[cache_key] = entry
            owner = True

    if not owner:
        event = entry.get("event")
        if isinstance(event, threading.Event):
            event.wait(_app().HDHIVE_UNLOCK_INFLIGHT_WAIT_SECONDS)
        result = entry.get("result")
        if isinstance(result, dict):
            result["cached"] = True
            result["local_cache_hit"] = True
            return copy.deepcopy(result)
        cached = _app()._cache_get(
            _app()._HDHIVE_UNLOCK_RESULT_CACHE,
            _app()._HDHIVE_UNLOCK_RESULT_CACHE_LOCK,
            cache_key,
            _app().HDHIVE_UNLOCK_RESULT_CACHE_TTL_SECONDS,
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
            _app()._remember_hdhive_unlock_response(cache_key, clean_slug, result)
        return result
    except Exception as e:
        result = {"success": False, "code": "NETWORK_ERROR", "message": f"HDHive 解锁异常: {type(e).__name__}: {e}"}
        raise
    finally:
        with _app()._HDHIVE_UNLOCK_INFLIGHT_LOCK:
            entry["result"] = copy.deepcopy(result) if isinstance(result, dict) else result
            event = entry.get("event")
            if isinstance(event, threading.Event):
                event.set()
            if _app()._HDHIVE_UNLOCK_INFLIGHT.get(cache_key) is entry:
                _app()._HDHIVE_UNLOCK_INFLIGHT.pop(cache_key, None)


def _self_service_open_api_search_cache_get(key):
    now = _app().time.time()
    with _app()._SELF_SERVICE_OPEN_API_SEARCH_CACHE_LOCK:
        entry = _app()._SELF_SERVICE_OPEN_API_SEARCH_CACHE.get(key)
        if not isinstance(entry, dict):
            return None
        ts = float(entry.get("ts") or 0)
        hit = bool(entry.get("hit"))
        ttl = (
            _app().SELF_SERVICE_OPEN_API_SEARCH_CACHE_TTL_SECONDS
            if hit else
            _app().SELF_SERVICE_OPEN_API_SEARCH_MISS_CACHE_TTL_SECONDS
        )
        if ttl > 0 and (now - ts) > ttl:
            _app()._SELF_SERVICE_OPEN_API_SEARCH_CACHE.pop(key, None)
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
        "ts": _app().time.time(),
        "hit": bool(hit),
        "resources": list(resources or []),
        "tmdb_ids": [str(x) for x in (tmdb_ids or []) if str(x).strip()],
        "tmdb_calls": int(tmdb_calls or 0),
        "keyword_slug_count": max(0, int(keyword_slug_count or 0)),
        "diagnostics": [str(x).strip() for x in (diagnostics or []) if str(x).strip()][:5],
    }
    with _app()._SELF_SERVICE_OPEN_API_SEARCH_CACHE_LOCK:
        _app()._SELF_SERVICE_OPEN_API_SEARCH_CACHE[key] = entry
        if len(_app()._SELF_SERVICE_OPEN_API_SEARCH_CACHE) > _app()._SELF_SERVICE_OPEN_API_SEARCH_CACHE_MAX_ITEMS:
            try:
                items = sorted(
                    _app()._SELF_SERVICE_OPEN_API_SEARCH_CACHE.items(),
                    key=lambda kv: float((kv[1] or {}).get("ts") or 0),
                    reverse=True,
                )
                _app()._SELF_SERVICE_OPEN_API_SEARCH_CACHE.clear()
                for k, v in items[:_app()._SELF_SERVICE_OPEN_API_SEARCH_CACHE_MAX_ITEMS]:
                    _app()._SELF_SERVICE_OPEN_API_SEARCH_CACHE[k] = v
            except Exception:
                while len(_app()._SELF_SERVICE_OPEN_API_SEARCH_CACHE) > _app()._SELF_SERVICE_OPEN_API_SEARCH_CACHE_MAX_ITEMS:
                    try:
                        _app()._SELF_SERVICE_OPEN_API_SEARCH_CACHE.pop(next(iter(_app()._SELF_SERVICE_OPEN_API_SEARCH_CACHE)))
                    except Exception:
                        break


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
    slug = _app()._normalize_hdhive_test_slug(slug or "")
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
            marker = _app()._format_season_label(requested_seasons or [])
        if not marker and title_text:
            marker = _app()._format_season_label(_app()._extract_season_candidates(title_text))
        saved_keys = _app()._hdhive_unlock_slug_lookup_keys(slug) or [slug]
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


def _check_public_rate_limit(
    req,
    cfg: dict,
    *,
    bucket_prefix: str = "",
    max_requests_override: Optional[int] = None,
) -> Tuple[bool, int]:
    if not isinstance(cfg, dict):
        return True, 0
    enabled = bool(cfg.get("enabled", True))
    if not enabled:
        return True, 0
    try:
        window_seconds = int(cfg.get("window_seconds", 300) or 300)
    except Exception:
        window_seconds = 300
    if max_requests_override is not None:
        try:
            max_requests = int(max_requests_override)
        except Exception:
            max_requests = 5
    else:
        try:
            max_requests = int(cfg.get("max_requests", 3) or 3)
        except Exception:
            max_requests = 3

    window_seconds = max(10, min(window_seconds, 24 * 60 * 60))
    max_requests = max(1, min(max_requests, 100))

    ip = _app()._resolve_client_ip(req)
    cache_key = f"{bucket_prefix}{ip}"
    now = _app().time.time()
    cutoff = now - window_seconds

    with _app()._PUBLIC_RATE_LIMIT_LOCK:
        history = _app()._PUBLIC_RATE_LIMIT_CACHE.get(cache_key, [])
        history = [ts for ts in history if ts >= cutoff]
        if len(history) >= max_requests:
            oldest = min(history) if history else now
            retry_after = int(max(1, window_seconds - (now - oldest)))
            _app()._PUBLIC_RATE_LIMIT_CACHE[cache_key] = history
            return False, retry_after
        history.append(now)
        _app()._PUBLIC_RATE_LIMIT_CACHE[cache_key] = history
        # 有界化：先顺路清理窗口内已无任何请求的 IP 键，再对总量兜底，
        # 防止公开端点被大量不同 IP 访问时键无限增长。
        if len(_app()._PUBLIC_RATE_LIMIT_CACHE) > 4096:
            for stale_ip, stale_history in list(_app()._PUBLIC_RATE_LIMIT_CACHE.items()):
                if not stale_history or stale_history[-1] < cutoff:
                    _app()._PUBLIC_RATE_LIMIT_CACHE.pop(stale_ip, None)
            while len(_app()._PUBLIC_RATE_LIMIT_CACHE) > 4096:
                try:
                    _app()._PUBLIC_RATE_LIMIT_CACHE.pop(next(iter(_app()._PUBLIC_RATE_LIMIT_CACHE)))
                except Exception:
                    break

    return True, 0


def _coerce_hdhive_unlock_points(value) -> Optional[int]:
    return _app()._hdhive_openapi.coerce_hdhive_unlock_points(value)


def _hdhive_open_api_extract_unlock_points(data: dict) -> Optional[int]:
    return _app()._hdhive_openapi.hdhive_open_api_extract_unlock_points(data)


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
        points = _app()._resource_unlock_points(item)
        unlocked = bool(item.get("is_unlocked", False))
        official = bool(item.get("is_official", False))
        resolution_match = _app()._resource_match_resolution(item, resolution_preference) if resolution_preference else None
        resolution_rank = 0 if resolution_match is True else (1 if resolution_match is None else 2)
        pack_rank = _app()._resource_pack_sort_key(item)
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
            slug = _app()._normalize_hdhive_test_slug(cand)
            if slug:
                if isinstance(cand, dict):
                    official = bool(cand.get("is_official", False))
                    unlocked = bool(cand.get("already_owned") or cand.get("is_unlocked"))
                    points = _app()._hdhive_open_api_extract_unlock_points(cand)
                    if season_list:
                        season_match = _app()._resource_match_seasons(cand, season_list)
                    if resolution_preference:
                        resolution_match = _app()._resource_match_resolution(cand, resolution_preference)
        if resolution_match is None and resolution_preference:
            resolution_match = _app()._text_match_resolution(cand, resolution_preference)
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
    points = _app()._resource_unlock_points(item)
    unlocked = "已解锁" if item.get("is_unlocked") else (f"{points}积分" if points is not None else "未知积分")
    official = "官方" if item.get("is_official") else "普通"
    resolution = ",".join(item.get("video_resolution") or [])
    parts = [title, unlocked, official]
    if resolution:
        parts.append(resolution)
    size_text = _app()._resource_size_text(item)
    if size_text:
        parts.append(size_text)
    return " | ".join(parts)


def _resource_display_text(value, max_len: int = 160) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        text = value.strip()
    elif isinstance(value, (list, tuple, set)):
        parts = [_app()._resource_display_text(item, max_len=max_len) for item in value]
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
    for match in _app()._RESOURCE_SIZE_TOKEN_RE.finditer(cleaned):
        size_text = _app()._format_resource_size_amount(match.group(1), match.group(2))
        if size_text:
            return size_text
    return ""


def _resource_size_value_text(value, *, key_name: str = "", depth: int = 0) -> str:
    if value is None or depth > 3:
        return ""
    if isinstance(value, bool):
        return ""
    if isinstance(value, (int, float)):
        return _app()._format_resource_size_bytes(value)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return ""
        size_text = _app()._resource_find_size_token(text)
        if size_text:
            return size_text
        numeric_text = text.replace(",", "")
        if re.fullmatch(r"\d+(?:\.\d+)?", numeric_text):
            try:
                numeric_value = float(numeric_text)
            except Exception:
                numeric_value = 0
            if "byte" in str(key_name or "").lower() or numeric_value >= 1024:
                return _app()._format_resource_size_bytes(numeric_value)
        return ""
    if isinstance(value, (list, tuple, set)):
        for item in value:
            size_text = _app()._resource_size_value_text(item, key_name=key_name, depth=depth + 1)
            if size_text:
                return size_text
        return ""
    if isinstance(value, dict):
        return _app()._resource_size_text(value, depth=depth + 1)
    return _app()._resource_find_size_token(str(value))


def _resource_size_text(item, *, depth: int = 0) -> str:
    if not isinstance(item, dict) or depth > 3:
        return ""
    for key in _app()._RESOURCE_SIZE_EXPLICIT_KEYS:
        if key not in item:
            continue
        size_text = _app()._resource_size_value_text(item.get(key), key_name=key, depth=depth + 1)
        if size_text:
            return _app()._resource_display_text(size_text, max_len=80)

    for key, value in item.items():
        key_lower = str(key or "").lower()
        if "size" not in key_lower and key_lower not in {"file", "files", "resource", "resources", "detail", "details", "data"}:
            continue
        if not isinstance(value, (dict, list, tuple, set)):
            continue
        size_text = _app()._resource_size_value_text(value, key_name=key_lower, depth=depth + 1)
        if size_text:
            return _app()._resource_display_text(size_text, max_len=80)

    for key in _app()._RESOURCE_SIZE_TEXT_KEYS:
        if key not in item:
            continue
        text = _app()._resource_display_text(item.get(key), max_len=420)
        size_text = _app()._resource_find_size_token(text)
        if size_text:
            return _app()._resource_display_text(size_text, max_len=80)
    return ""


def _resource_title(item: dict) -> str:
    if not isinstance(item, dict):
        return ""
    for key in ("title", "resource_title", "name", "resource_name", "release_name", "subtitle"):
        text = _app()._resource_display_text(item.get(key), max_len=220)
        if text:
            return text
    return ""


def _resource_source_label(item: dict) -> str:
    if not isinstance(item, dict):
        return ""
    provider = str(item.get("provider") or item.get("_provider") or "").strip().lower()
    source_marker = str(item.get("_source") or "").strip().lower()
    source = _app()._resource_display_text(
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
    title_norm = _app()._normalize_title_for_match(_app()._resource_title(item))
    if not title_norm:
        return 0
    best = 0
    for text in query_texts or []:
        norm = _app()._normalize_title_for_match(text)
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
        text = _app()._resource_display_text(value, max_len=max_len)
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
    return _app()._hdhive_openapi.build_hdhive_full_url(data)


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
            if not _app()._is_115_url(url):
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
            and not _app()._is_115_url(href)
        ):
            continue
        absolute = _app().urljoin(base_url, href)
        if absolute in seen:
            continue
        seen.add(absolute)
        candidates.append(absolute)

    for url in _app()._extract_115_urls_from_text(text):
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
    return _app()._clean_detail_title(slug, fallback=fallback)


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
        title = _app()._clean_detail_title(re.sub(r"<[^>]+>", " ", match.group(1) or ""), fallback="")
        if title:
            return title
    return _app()._detail_title_from_url(fallback, fallback=fallback) if fallback else ""


def _get_cached_detail_meta(url: str) -> dict:
    key = str(url or "").strip()
    if not key:
        return {}
    with _app()._DETAIL_NESTED_115_CACHE_LOCK:
        cached = _app()._DETAIL_NESTED_115_CACHE.get(key)
        if not isinstance(cached, dict):
            return {}
        if (_app().time.time() - float(cached.get("ts") or 0)) >= _app()._DETAIL_NESTED_115_CACHE_TTL_SECONDS:
            return {}
        return dict(cached)


def _remember_detail_meta(url: str, *, title: str = "", size_text: str = "", urls=None) -> None:
    key = str(url or "").strip()
    if not key:
        return
    now = _app().time.time()
    title = str(title or "").strip()
    size_text = _app()._resource_display_text(size_text, max_len=80)
    with _app()._DETAIL_NESTED_115_CACHE_LOCK:
        cached = _app()._DETAIL_NESTED_115_CACHE.get(key)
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
        _app()._DETAIL_NESTED_115_CACHE[key] = merged
        if len(_app()._DETAIL_NESTED_115_CACHE) > 256:
            oldest = sorted(
                _app()._DETAIL_NESTED_115_CACHE.items(),
                key=lambda kv: float((kv[1] or {}).get("ts") or 0),
            )[:64]
            for old_key, _ in oldest:
                _app()._DETAIL_NESTED_115_CACHE.pop(old_key, None)


def _resource_pack_sort_key_from_text(text: str) -> tuple:
    blob = _app()._clean_detail_title(text)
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
    return _app()._resource_pack_sort_key_from_text(text)


def _resolve_nested_115_urls(url: str, *, timeout: int = 10, expected_title: str = "") -> list:
    target = str(url or "").strip()
    if not target.startswith(("http://", "https://")):
        return []
    cache_key = target
    now = _app().time.time()
    with _app()._DETAIL_NESTED_115_CACHE_LOCK:
        cached = _app()._DETAIL_NESTED_115_CACHE.get(cache_key)
        if (
            cached
            and (now - float(cached.get("ts") or 0)) < _app()._DETAIL_NESTED_115_CACHE_TTL_SECONDS
            and "urls" in cached
        ):
            return list(cached.get("urls") or [])

    urls = []
    seen = set()

    def _remember(candidate: str) -> None:
        candidate = str(candidate or "").strip()
        if not _app()._is_115_url(candidate) or candidate in seen:
            return
        seen.add(candidate)
        urls.append(candidate)

    try:
        resp = _app()._requests_get(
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
        detail_title = _app()._detail_title_from_html(text, fallback=target)
        detail_plain = _app()._plain_text_from_html(text)
        detail_size = _app()._resource_find_size_token(detail_title) or _app()._resource_find_size_token(detail_plain)
        for found in _app()._extract_115_urls_from_text(text):
            _remember(found)
        if not urls:
            for candidate in _app()._extract_detail_page_candidates(getattr(resp, "url", target) or target, text):
                if _app()._is_115_url(candidate):
                    _remember(candidate)
                    continue
                try:
                    nested = _app()._requests_get(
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
                    detail_size = _app()._resource_find_size_token(_app()._plain_text_from_html(nested_text))
                for found in _app()._extract_115_urls_from_text(nested_text):
                    _remember(found)
                if urls:
                    break
    else:
        detail_title = _app()._detail_title_from_url(target)
        detail_size = _app()._resource_find_size_token(detail_title)

    _app()._remember_detail_meta(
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
        if _app()._is_115_url(lower) or lower in {"115", "115网盘", "115云盘"}:
            hits.add("115")
        if _app()._is_123_url(lower) or lower in {"123", "123pan", "123网盘", "123云盘"}:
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
        is_symedia_item = _app()._resource_is_symedia_bridge_item(base_item)
        slug = str(base_item.get("slug") or "").strip()
        title = _app()._resource_title(base_item)
        full_url_for_key = _app()._build_hdhive_full_url(base_item)
        uniq_key = slug or full_url_for_key or f"{index}:{title}"
        if uniq_key in seen:
            continue
        seen.add(uniq_key)

        merged = dict(base_item)

        full_url = _app()._build_hdhive_full_url(merged)
        url_storage_guess = ""
        if full_url:
            if _app()._is_115_url(full_url):
                url_storage_guess = "115"
            elif _app()._is_123_url(full_url):
                url_storage_guess = "123"
            elif is_symedia_item and _app()._is_hdhive_resource_url(full_url):
                url_storage_guess = _app()._symedia_bridge_storage_from_url(full_url)

        storage_guess = _app()._resource_guess_storage_mode(merged)
        if not storage_guess and url_storage_guess:
            storage_guess = url_storage_guess
        if url_storage_guess and not _app()._storage_guess_matches_mode(url_storage_guess, storage_mode):
            filtered_out += 1
            continue
        if storage_guess and not _app()._storage_guess_matches_mode(storage_guess, storage_mode):
            filtered_out += 1
            continue
        if not storage_guess and storage_mode != "any":
            unknown_storage_count += 1
            filtered_out += 1
            continue

        title = _app()._resource_title(merged) or title or f"资源 {index}"
        points = _app()._resource_unlock_points(merged)
        unlocked = bool(merged.get("already_owned") or merged.get("is_unlocked"))
        official = bool(merged.get("is_official"))
        resolution_text = _app()._resource_display_text(merged.get("video_resolution"))
        size_text = _app()._resource_size_text(merged)
        tags_text = _app()._resource_display_text(merged.get("tags") or merged.get("video_tags"))
        subtitle_text = _app()._resource_display_text(merged.get("subtitle"))
        release_name = _app()._resource_display_text(merged.get("release_name"))
        description = _app()._resource_display_text(merged.get("description"), max_len=220)
        hdhive_url = _app()._resource_display_text(merged.get("hdhive_url"), max_len=220)
        note_text = _app()._resource_collect_meta_text(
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
        source_label = _app()._resource_source_label(merged)
        season_match = _app()._resource_match_seasons(merged, requested_seasons) if requested_seasons else None
        resolution_match = _app()._resource_match_resolution(merged, resolution_preference) if resolution_preference else None
        is_dolby = _app()._resource_is_dolby(merged)
        if dolby_preference == "exclude" and is_dolby:
            continue

        detail = _app()._build_self_service_detail([
            f"状态: {'已拥有/已解锁' if unlocked else (f'{points} 积分' if points is not None else '积分未知')}",
            f"官方: {'是' if official else '否'}",
            f"来源: {source_label}" if source_label else "",
            f"网盘: {_app()._storage_guess_label(storage_guess)}",
            f"分辨率: {resolution_text}" if resolution_text else "",
            f"体积: {size_text}" if size_text else "",
            f"标签: {tags_text}" if tags_text else "",
            f"季匹配: {_app()._match_state_label(season_match, '匹配', '不匹配')}" if requested_seasons else "",
            f"分辨率匹配: {_app()._match_state_label(resolution_match, '匹配', '不匹配')}" if resolution_preference else "",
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
            "summary": _app()._format_resource_line(merged),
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
            "storage_guess_label": _app()._storage_guess_label(storage_guess),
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
        _app()._enqueue_message(tid, msg)
    return msg


def _self_service_notify_submit(target_ids: list, detail: str = "") -> None:
    msg = "📩 自助观影申请已提交，后台处理中。"
    detail = (detail or '').strip()
    if detail:
        msg = msg + "\n" + detail
    for tid in target_ids:
        _app()._enqueue_message(tid, msg)
    return msg


def _self_service_notify_interactive_ready(target_ids: list, detail: str = "") -> None:
    msg = "🧩 已找到候选资源，请在页面手动选择转存。"
    detail = (detail or "").strip()
    if detail:
        msg = msg + "\n" + detail
    for tid in target_ids:
        _app()._enqueue_message(tid, msg)
    return msg


def _get_self_service_notify_targets(config: dict) -> list:
    targets = _app()._parse_target_user_ids(config.get("self_service_target_user_ids", ""))
    notify_targets = _app()._parse_target_user_ids(config.get("self_service_notify_user_ids", ""))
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
        "115_cookie": _app()._get_115_cookie(config),
        "115_target_cid": _app()._get_115_target_cid(config),
    }
    payload.update(_app()._build_hdhive_symedia_bridge_payload(config))
    return payload


def _build_emby_gap_self_service_queries(title: str, year: str = "") -> str:
    clean_title = str(title or "").strip()
    clean_year = str(year or "").strip()
    return " ".join(part for part in (clean_title, clean_year, "电视剧") if part)


def _get_self_service_runtime(config: dict) -> dict:
    targets = _app()._parse_target_user_ids(config.get("self_service_target_user_ids", ""))
    notify_targets = _app()._parse_target_user_ids(config.get("self_service_notify_user_ids", ""))
    effective_targets = notify_targets or targets
    try:
        max_results = int(config.get("self_service_search_max_results", 5) or 5)
    except Exception:
        max_results = 5
    max_results = max(1, min(max_results, 20))
    open_api_local_rate_limit = _app()._normalize_self_service_open_api_rate_limit_per_minute(
        config.get("self_service_open_api_rate_limit_per_minute"),
        default=_app()._HDHIVE_OPEN_API_RATE_LIMIT_MAX_REQUESTS,
    )
    base_url = (config.get("hdhive_base_url") or "https://re0.me").strip() or "https://re0.me"
    tmdb_key = ""
    try:
        tmdb_key = (config.get("drama_calendar", {}).get("tmdb_api_key") or "").strip()
    except Exception:
        tmdb_key = ""
    hdhive_api_key = (config.get("hdhive_open_api_key") or "").strip()
    hdhive_access_token, hdhive_refresh_token = _app()._get_hdhive_open_api_tokens(config)
    hdhive_relay = _app()._hdhive_open_api_relay_client_config(config)
    hdhive_symedia_bridge = _app()._symedia_bridge_client_config(config)
    use_open_api = _app()._parse_config_bool(config.get("self_service_use_open_api"), default=False)
    resource_provider = _app()._normalize_self_service_resource_provider(config.get("self_service_resource_provider"))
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
        "open_api_no_site_fallback": _app()._parse_config_bool(config.get("self_service_open_api_no_site_fallback"), default=True),
        "allow_open_api_direct": _app()._parse_config_bool(config.get("hdhive_open_api_direct_unlock"), default=False),
        "storage_mode": _app()._normalize_self_service_storage_mode(config.get("self_service_storage_mode", "any")),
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
    emby_cfg = _app()._normalize_emby_gap_fill_config(drama_cfg.get("emby_gap_fill"))
    base_url = str(emby_cfg.get("base_url") or "").strip().rstrip("/")
    api_key = str(emby_cfg.get("api_key") or "").strip()
    return {
        "base_url": base_url,
        "api_key": api_key,
    }


def _resolve_self_service_emby_binding(config: dict, requester_account: str) -> tuple[dict, str]:
    account = _app()._normalize_self_service_requester_account(requester_account)
    if not account:
        return {}, "请填写 Emby 账户。"

    binding = {
        "account": account,
        "name": account,
        "id": "",
        "verified": False,
    }

    emby_runtime = _app()._resolve_self_service_emby_runtime(config)
    base_url = emby_runtime.get("base_url") or ""
    api_key = emby_runtime.get("api_key") or ""

    # If Emby runtime is not configured, keep textual account binding only.
    if not base_url or not api_key:
        return binding, ""

    ok, payload, err = _app()._emby_request_json(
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

    account_norm = _app()._normalize_title_for_match(account)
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
        user_name_norm = _app()._normalize_title_for_match(user_name)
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
    digest = _app()._self_service_public_access_digest(raw_key)
    if not digest:
        return
    _app().session[_app()._SELF_SERVICE_PUBLIC_ACCESS_SESSION_KEY] = {
        "digest": digest,
        "at": _app().time.time(),
    }


def _has_self_service_public_access_granted(raw_key: str) -> bool:
    token = str(raw_key or "").strip()
    if not token:
        return True
    info = _app().session.get(_app()._SELF_SERVICE_PUBLIC_ACCESS_SESSION_KEY)
    if not isinstance(info, dict):
        return False
    digest = str(info.get("digest") or "").strip()
    return bool(digest and digest == _app()._self_service_public_access_digest(token))


def _clear_self_service_public_access_granted() -> None:
    _app().session.pop(_app()._SELF_SERVICE_PUBLIC_ACCESS_SESSION_KEY, None)


def _set_self_service_public_emby_session(binding: dict) -> None:
    if not isinstance(binding, dict):
        return
    account = _app()._normalize_self_service_requester_account(binding.get("account") or binding.get("name") or "")
    if not account:
        return
    _app().session[_app()._SELF_SERVICE_PUBLIC_EMBY_SESSION_KEY] = {
        "account": account,
        "name": str(binding.get("name") or account).strip() or account,
        "id": str(binding.get("id") or "").strip(),
        "verified": bool(binding.get("verified")),
        "at": _app().time.time(),
    }


def _get_self_service_public_emby_session() -> dict:
    raw = _app().session.get(_app()._SELF_SERVICE_PUBLIC_EMBY_SESSION_KEY)
    if not isinstance(raw, dict):
        return {}

    account = _app()._normalize_self_service_requester_account(raw.get("account") or raw.get("name") or "")
    if not account:
        _app().session.pop(_app()._SELF_SERVICE_PUBLIC_EMBY_SESSION_KEY, None)
        return {}

    try:
        login_ts = float(raw.get("at") or 0)
    except Exception:
        login_ts = 0
    ttl = int(_app().SELF_SERVICE_PUBLIC_EMBY_AUTH_TTL_SECONDS or 0)
    if ttl > 0 and login_ts and (_app().time.time() - login_ts > ttl):
        _app().session.pop(_app()._SELF_SERVICE_PUBLIC_EMBY_SESSION_KEY, None)
        return {}

    binding = {
        "account": account,
        "name": str(raw.get("name") or account).strip() or account,
        "id": str(raw.get("id") or "").strip(),
        "verified": bool(raw.get("verified")),
    }
    return binding


def _clear_self_service_public_emby_session() -> None:
    _app().session.pop(_app()._SELF_SERVICE_PUBLIC_EMBY_SESSION_KEY, None)


def _clear_self_service_public_auth_session() -> None:
    _app()._clear_self_service_public_emby_session()
    _app()._clear_self_service_public_access_granted()


def _emby_authenticate_public_user(base_url: str, username: str, password: str, timeout: int = 20) -> tuple[dict, str]:
    normalized_base = str(base_url or "").strip().rstrip("/")
    account = _app()._normalize_self_service_requester_account(username)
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
    if "/emby" not in (urlparse(normalized_base).path or "").lower():
        paths.append("/emby/Users/AuthenticateByName")

    errors = []
    for path in paths:
        url = f"{normalized_base}{path}"
        try:
            resp = _app().requests.post(url, headers=headers, json=payload, timeout=timeout_seconds)
        except Exception as e:
            errors.append(f"{path}: {e}")
            continue

        resp_payload = None
        try:
            resp_payload = resp.json()
        except Exception:
            resp_payload = None

        if resp.status_code in (401, 403):
            return {}, "Emby 用户名或密码错误。"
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
        _app().flash(disabled_message, "warning")
        return _app().redirect(_app().url_for(endpoint))

    resource_provider = _app()._normalize_self_service_resource_provider(runtime.get("resource_provider"))
    wants_hdhive = resource_provider == "hdhive"
    effective_use_open_api = bool(runtime.get("use_open_api") or wants_hdhive)
    if wants_hdhive:
        if not _app()._runtime_hdhive_open_api_ready(runtime):
            _app().flash("未配置 HDHive Open API 应用 Secret + OAuth Token、中转站或 Symedia 桥接，无法使用影巢搜索。", "error")
            return _app().redirect(_app().url_for(endpoint))

    if not runtime.get("effective_targets"):
        _app().flash(missing_targets_message, "error")
        return _app().redirect(_app().url_for(endpoint))

    title = (_app().request.form.get("title") or "").strip()
    if not title:
        _app().flash("请填写影片或剧集名称。", "warning")
        return _app().redirect(_app().url_for(endpoint))

    request_type = (_app().request.form.get("type") or "").strip()
    if wants_hdhive and effective_use_open_api and not _app()._self_service_request_type_to_media_type(request_type):
        _app().flash("Open API 模式下请先选择类型：电影/电视剧（避免电影/电视剧双搜以减少 API 调用）。", "error")
        return _app().redirect(_app().url_for(endpoint))
    request_year_raw = (_app().request.form.get("year") or "").strip()
    request_year = ""
    if request_year_raw:
        year_match = re.search(r"(?<!\d)(\d{4})(?!\d)", request_year_raw)
        if not year_match or not (1900 <= int(year_match.group(1)) <= 2100):
            _app().flash("年份格式无效，请填写 4 位年份（例如 2024）。", "warning")
            return _app().redirect(_app().url_for(endpoint))
        request_year = year_match.group(1)
    requester_account = _app()._normalize_self_service_requester_account(_app().request.form.get("requester_account") or "")
    requester_binding = {}
    requester_label = ""
    if isinstance(requester_binding_override, dict) and requester_binding_override:
        binding_account = _app()._normalize_self_service_requester_account(
            requester_binding_override.get("account")
            or requester_binding_override.get("name")
            or requester_account
            or ""
        )
        if not binding_account:
            _app().flash("请先使用 Emby 账号登录。", "error")
            return _app().redirect(_app().url_for(endpoint))
        requester_binding = {
            "account": binding_account,
            "name": str(requester_binding_override.get("name") or binding_account).strip() or binding_account,
            "id": str(requester_binding_override.get("id") or "").strip(),
            "verified": bool(requester_binding_override.get("verified")),
        }
        requester_account = binding_account
        requester_label = _app()._format_self_service_emby_binding_label(requester_binding)
    elif requester_account:
        requester_binding, requester_error = _app()._resolve_self_service_emby_binding(config, requester_account)
        if requester_error:
            _app().flash(requester_error, "error")
            return _app().redirect(_app().url_for(endpoint))
        requester_label = _app()._format_self_service_emby_binding_label(requester_binding)

    request_note = ""
    if requester_label:
        request_note = f"requester={requester_label}"
    dolby_preference = (_app().request.form.get("dolby_preference") or "any").strip().lower()
    if dolby_preference not in ("any", "prefer", "exclude"):
        dolby_preference = "any"
    advanced_mode = (_app().request.form.get("advanced_mode") or "off").strip().lower() == "on"
    season_raw = (_app().request.form.get("season") or "").strip()
    season_val = season_raw or None
    resolution_pref = _app()._normalize_resolution_pref(_app().request.form.get("resolution") or "")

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
        "open_api_local_rate_limit_per_minute": int(runtime.get("open_api_local_rate_limit_per_minute") or _app()._HDHIVE_OPEN_API_RATE_LIMIT_MAX_REQUESTS),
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
    payload.update(_app()._build_115_transfer_payload(config))

    processing_detail = _app()._build_self_service_detail([
        f"Emby用户: {requester_label}" if requester_label else "",
        f"片名: {title}" if title else "",
        f"年份: {request_year}" if request_year else "",
    ])
    _app()._set_self_service_result(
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
    submit_detail = _app()._build_self_service_detail([
        f"来源: {source_label}",
        f"Emby用户: {requester_label}" if requester_label else "",
        f"片名: {title}" if title else "",
        f"类型: {request_type}" if request_type else "",
        f"年份: {request_year}" if request_year else "",
        f"模式: {'高级交互' if advanced_mode else '自动入库'}",
        f"杜比: {_app()._dolby_preference_label(dolby_preference)}" if dolby_preference != "any" else "",
        f"RID: {request_id}",
    ])
    _app()._self_service_notify_submit(runtime.get("effective_targets") or [], submit_detail)
    threading.Thread(target=_app()._run_self_service_request, args=(payload,), daemon=True).start()
    _app().flash("已提交申请，后台处理中。结果将在页面内展示。", "success")
    return _app().redirect(_app().url_for(endpoint, rid=request_id))


def _try_local_115_share_transfer(real_url: str, payload: dict) -> tuple[bool, str]:
    if not real_url or not _app()._is_115_url(real_url):
        return False, "not_115_url"
    cookie = _app()._get_115_cookie(payload)
    target_cid = _app()._get_115_target_cid(payload)
    if not cookie or not target_cid:
        return False, "missing_115_config"
    if not _app().Client115:
        return False, "client_missing"
    try:
        client = _app().Client115(cookie=cookie)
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
        executor = _app().ThreadPoolExecutor(max_workers=1)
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
    except _app().FuturesTimeoutError:
        return False, f"115 转存超时（{timeout_seconds}秒），链接已解析，可稍后重试或手动转存"
    except Exception as e:
        return False, str(e)


def _try_115_share_transfer(real_url: str, payload: dict, log_context: Optional[dict] = None) -> tuple[bool, str]:
    started_at = _app().time.time()
    transfer_link = str(real_url or "").strip()
    effective_payload = dict(payload) if isinstance(payload, dict) else {}
    context = log_context if isinstance(log_context, dict) else {}
    context_title = _app()._transfer_log_pick_title(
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
    if real_url and _app()._is_hdhive_resource_url(real_url):
        symedia_result = _app()._symedia_bridge_transfer_url(real_url, effective_payload, return_link=True)
        if isinstance(symedia_result, tuple) and len(symedia_result) >= 3:
            symedia_ok, symedia_note, symedia_link = symedia_result[:3]
        else:
            symedia_ok, symedia_note = symedia_result
            symedia_link = ""
        if symedia_link:
            transfer_link = symedia_link
        if symedia_ok or symedia_note not in ("symedia_not_configured", "not_hdhive_resource_url"):
            _app()._record_115_transfer_attempt(
                real_url,
                effective_payload,
                symedia_ok,
                symedia_note,
                started_at=started_at,
                log_context=log_context,
                transfer_link=transfer_link,
            )
            return symedia_ok, symedia_note
    local_ok, local_note = _app()._try_local_115_share_transfer(real_url, effective_payload)
    _app()._record_115_transfer_attempt(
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
        return _app()._is_115_url(url)
    if mode == "123":
        return _app()._is_123_url(url)
    if mode == "115_123":
        return _app()._is_115_url(url) or _app()._is_123_url(url)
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
    pref = _app()._normalize_resolution_pref(pref)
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
    pref = _app()._normalize_resolution_pref(pref)
    if not text or not pref:
        return None
    hay = str(text)
    pref_pat = _app()._RESOLUTION_PATTERNS.get(pref)
    if pref_pat and pref_pat.search(hay):
        return True
    for key, pat in _app()._RESOLUTION_PATTERNS.items():
        if key == pref:
            continue
        if pat.search(hay):
            return False
    return None


def _resource_match_resolution(item: dict, pref: str) -> Optional[bool]:
    pref = _app()._normalize_resolution_pref(pref)
    if not pref or not isinstance(item, dict):
        return None
    resolutions = item.get("video_resolution")
    if isinstance(resolutions, (list, tuple)):
        found_other = False
        for res in resolutions:
            res_str = str(res).lower()
            if pref in res_str:
                return True
            if _app()._text_match_resolution(res_str, pref) is False:
                found_other = True
        if found_other:
            return False
    for key in ("title", "name", "resource_title", "resource_name", "subtitle", "release_name", "description"):
        val = item.get(key)
        if val:
            match = _app()._text_match_resolution(str(val), pref)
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
    if _app()._DOLBY_DV_TOKEN_RE.search(text):
        return True
    return False


def _resource_is_dolby(item: dict) -> bool:
    if not isinstance(item, dict):
        return False
    parts = []
    for key in ("title", "name", "resource_title", "resource_name", "subtitle", "release_name", "description", "remark", "remarks", "note", "notes", "summary", "overview", "content", "desc", "intro", "introduction", "resource_desc", "resource_description", "resource_summary", "resource_overview", "resource_intro", "resource_note"):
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
    return _app()._text_has_dolby(text)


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
    hdhive_url = _app()._normalize_hdhive_url(url, base_url)
    slug = _app()._normalize_hdhive_test_slug(hdhive_url)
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
    url = _app()._normalize_hdhive_url(url, base_url)
    if cache is not None and url in cache:
        return cache[url]
    if _app()._text_has_dolby(url):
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
        resp = _app()._requests_get(url, timeout=12, headers=headers, proxy_scope="service")
        html_text = resp.text or ""
    except Exception:
        html_text = ""
    if not html_text:
        if cache is not None:
            cache[url] = None
        return None
    result = _app()._text_has_dolby(html_text)
    if cache is not None:
        cache[url] = result
    return result


def _enqueue_message(chat_id, text: str) -> bool:
    if not chat_id or not text:
        return False
    record = {"chat_id": chat_id, "text": text}
    with _app()._MESSAGE_QUEUE_LOCK:
        pending = []
        try:
            if os.path.exists(_app().MESSAGE_QUEUE_FILE):
                with open(_app().MESSAGE_QUEUE_FILE, 'r', encoding='utf-8') as f:
                    data = json.load(f)
                if isinstance(data, list):
                    pending = data
        except Exception:
            pending = []
        pending.append(record)
        tmp_path = _app().MESSAGE_QUEUE_FILE + '.tmp'
        try:
            os.makedirs(os.path.dirname(_app().MESSAGE_QUEUE_FILE) or '.', exist_ok=True)
            with open(tmp_path, 'w', encoding='utf-8') as f:
                json.dump(pending, f, ensure_ascii=False, indent=2)
            os.replace(tmp_path, _app().MESSAGE_QUEUE_FILE)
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
        os.makedirs(_app().LOG_DIR, exist_ok=True)
        with open(_app().SELF_SERVICE_LOG_FILE, 'a', encoding='utf-8') as f:
            for line in (lines or []):
                f.write(str(line).rstrip('\n') + '\n')
        _app()._trim_business_log_file_if_needed(_app().SELF_SERVICE_LOG_FILE)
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
    if not os.path.exists(_app().SELF_SERVICE_RESULT_FILE):
        return {}
    try:
        with open(_app().SELF_SERVICE_RESULT_FILE, 'r', encoding='utf-8') as f:
            data = json.load(f)
        if isinstance(data, dict):
            return data
    except Exception:
        pass
    return {}


def _save_self_service_results(data: dict) -> None:
    result_file = _app().SELF_SERVICE_RESULT_FILE
    tmp_path = f"{result_file}.tmp.{os.getpid()}.{threading.get_ident()}.{time.time_ns()}"
    try:
        os.makedirs(os.path.dirname(result_file) or '.', exist_ok=True)
        with open(tmp_path, 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.replace(tmp_path, result_file)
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
    now = _app().time.time()
    ttl = _app().SELF_SERVICE_RESULT_TTL_SECONDS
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

    if len(data) > _app().SELF_SERVICE_RESULT_MAX_ITEMS:
        def _score(item):
            value = item[1]
            ts = value.get("updated_at") or value.get("created_at") or 0
            try:
                return float(ts)
            except Exception:
                return 0
        ordered = sorted(data.items(), key=_score, reverse=True)
        data = dict(ordered[:_app().SELF_SERVICE_RESULT_MAX_ITEMS])
        changed = True
    return (data, changed) if return_changed else data


def _extract_self_service_requester_from_entry(entry: dict) -> dict:
    if not isinstance(entry, dict):
        return {}
    account = _app()._normalize_self_service_requester_account(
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
        "account": account or _app()._normalize_self_service_requester_account(user_name),
        "name": user_name or account,
        "id": user_id,
        "verified": verified,
    }


def _self_service_entry_belongs_to_binding(entry: dict, binding: dict) -> bool:
    if not isinstance(entry, dict) or not isinstance(binding, dict):
        return False

    bind_id = str(binding.get("id") or "").strip().lower()
    bind_account = _app()._normalize_self_service_requester_account(
        binding.get("account")
        or binding.get("name")
        or ""
    )
    bind_account_norm = _app()._normalize_title_for_match(bind_account)

    owner = _app()._extract_self_service_requester_from_entry(entry)
    owner_id = str(owner.get("id") or "").strip().lower()
    owner_account = _app()._normalize_self_service_requester_account(
        owner.get("account")
        or owner.get("name")
        or ""
    )
    owner_account_norm = _app()._normalize_title_for_match(owner_account)

    if bind_id and owner_id:
        return bind_id == owner_id
    if bind_account_norm and owner_account_norm:
        return bind_account_norm == owner_account_norm
    return False


def _set_self_service_result(request_id: str, status: str, message: str, detail: str = "", extras: Optional[dict] = None) -> None:
    rid = (request_id or "").strip()
    if not rid:
        return
    with _app()._SELF_SERVICE_RESULT_LOCK:
        data = _app()._load_self_service_results()
        data = _app()._prune_self_service_results(data)
        now = _app().time.time()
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
        _app()._save_self_service_results(data)


def _get_self_service_result(request_id: str) -> dict:
    rid = (request_id or "").strip()
    if not rid:
        return {}
    with _app()._SELF_SERVICE_RESULT_LOCK:
        data = _app()._load_self_service_results()
        data, changed = _app()._prune_self_service_results(data, return_changed=True)
        if changed:
            _app()._save_self_service_results(data)
        entry = data.get(rid) if isinstance(data, dict) else None
        return entry if isinstance(entry, dict) else {}


def _format_ts(ts_val) -> str:
    try:
        return _app().time.strftime("%Y-%m-%d %H:%M:%S", _app().time.localtime(float(ts_val)))
    except Exception:
        return ""


def _self_service_status_counts_as_record(status: str) -> bool:
    normalized = str(status or "").strip().lower()
    # 申请记录仅保留已入库成功（以及后续删除成功记录）。
    return normalized in {"success", "deleted"}


def _list_self_service_results(limit: int = 30) -> list:
    with _app()._SELF_SERVICE_RESULT_LOCK:
        data = _app()._load_self_service_results()
        data, changed = _app()._prune_self_service_results(data, return_changed=True)
        if changed:
            _app()._save_self_service_results(data)
    if not isinstance(data, dict):
        return []
    items = []
    for rid, entry in data.items():
        if not isinstance(entry, dict):
            continue
        status = str(entry.get("status") or "").strip().lower()
        if not _app()._self_service_status_counts_as_record(status):
            continue
        ts = entry.get("updated_at") or entry.get("created_at") or 0
        items.append({
            "request_id": rid,
            "status": status,
            "message": entry.get("message") or "",
            "detail": entry.get("detail") or "",
            "updated_at": ts,
            "updated_at_str": _app()._format_ts(ts),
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
    with _app()._SELF_SERVICE_RESULT_LOCK:
        data = _app()._load_self_service_results()
        data, changed = _app()._prune_self_service_results(data, return_changed=True)
        if changed:
            _app()._save_self_service_results(data)
    if not isinstance(data, dict):
        return []
    items = []
    for rid, entry in data.items():
        if not isinstance(entry, dict):
            continue
        status = str(entry.get("status") or "").strip().lower()
        if not _app()._self_service_status_counts_as_record(status):
            continue
        if not _app()._self_service_entry_belongs_to_binding(entry, binding):
            continue
        ts = entry.get("updated_at") or entry.get("created_at") or 0
        items.append({
            "request_id": rid,
            "status": status,
            "message": entry.get("message") or "",
            "detail": entry.get("detail") or "",
            "updated_at": ts,
            "updated_at_str": _app()._format_ts(ts),
        })
    try:
        items.sort(key=lambda x: float(x.get("updated_at") or 0), reverse=True)
    except Exception:
        pass
    if isinstance(limit, int) and limit > 0:
        items = items[:limit]
    return items


def _get_self_service_result_for_context(request_id: str) -> dict:
    result = _app()._get_self_service_result(request_id)
    if not result:
        return {}
    if _app().session.get("logged_in"):
        return result
    binding = _app()._get_self_service_public_emby_session()
    if not binding:
        return {}
    if not _app()._self_service_entry_belongs_to_binding(result, binding):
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
    ok, payload, err = _app()._emby_request_json(base_url, api_key, path, params=params, timeout=25)
    if not ok or not isinstance(payload, dict):
        return [], err or "查询 Emby 资源失败"
    items = payload.get("Items")
    if not isinstance(items, list):
        return [], "Emby 返回结果异常"
    return items, ""


def _select_emby_delete_candidate(items: list, *, title: str, year: str, request_type: str) -> Tuple[Optional[dict], str]:
    title_norm = _app()._normalize_title_for_match(title)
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
        if _app()._normalize_title_for_match(name) != title_norm:
            continue
        if not _app()._emby_item_type_matches_request(item, request_type):
            continue
        exact_name_matches.append(item)

    if not exact_name_matches:
        return None, "未在 Emby 媒体库找到同名资源"

    if year_num:
        exact_year_matches = [item for item in exact_name_matches if _app()._emby_item_year(item) == year_num]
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
        sample_year = _app()._emby_item_year(item)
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
        f'DeviceId="tg-file-monitor", Version="{_app().VERSION}", Token="{token}"'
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

    base_has_emby_suffix = base.lower().endswith("/emby")
    attempts = []
    if uid:
        attempts.append(("DELETE", f"{base}/Items", {"Ids": iid}))
        if not base_has_emby_suffix:
            attempts.append(("DELETE", f"{base}/emby/Items", {"Ids": iid}))
        attempts.append(("DELETE", f"{base}/Users/{quote(uid, safe='')}/Items", {"Ids": iid}))
        if not base_has_emby_suffix:
            attempts.append(("DELETE", f"{base}/emby/Users/{quote(uid, safe='')}/Items", {"Ids": iid}))
        attempts.append(("POST", f"{base}/Items/Delete", {"Ids": iid, "UserId": uid}))
        if not base_has_emby_suffix:
            attempts.append(("POST", f"{base}/emby/Items/Delete", {"Ids": iid, "UserId": uid}))
    attempts.append(("DELETE", f"{base}/Items/{quote(iid, safe='')}"))
    if not base_has_emby_suffix:
        attempts.append(("DELETE", f"{base}/emby/Items/{quote(iid, safe='')}"))
    attempts.append(("DELETE", f"{base}/Items", {"Ids": iid, "api_key": token}))
    if not base_has_emby_suffix:
        attempts.append(("DELETE", f"{base}/emby/Items", {"Ids": iid, "api_key": token}))
    last_err = ""
    for attempt in attempts:
        if len(attempt) == 3:
            method, url, attempt_params = attempt
        else:
            method, url = attempt
            attempt_params = params
        try:
            resp = _app()._requests_request(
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
            _app()._append_emby_gap_fill_log([
                f"[{_app()._format_scheduler_ts(_app().time.time())}] [INFO] Emby 删除请求成功 method={method} url={url} item_id={iid}"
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
        _app()._append_emby_gap_fill_log([
            f"[{_app()._format_scheduler_ts(_app().time.time())}] [WARN] Emby 删除请求失败 method={method} url={url} item_id={iid} err={last_err}"
        ])
        _app()._append_emby_manage_log([
            _app()._emby_manage_log_line("WARN", "delete_request", "Emby 删除请求失败", method=method, item_id=iid, err=last_err)
        ])
        if status in (401, 403):
            return False, last_err
    return False, last_err or "删除 Emby 资源失败"


def _delete_emby_version_via_emby(
    config: dict,
    *,
    action: str,
    item_id: str,
    source_id: str = "",
) -> Tuple[bool, str]:
    drama_cfg = config.get("drama_calendar") or {}
    emby_cfg = _app()._normalize_emby_gap_fill_config(drama_cfg.get("emby_gap_fill"))
    base_url = emby_cfg.get("base_url") or ""
    api_key = emby_cfg.get("delete_access_token") or emby_cfg.get("api_key") or ""
    user_id = emby_cfg.get("delete_user_id") or emby_cfg.get("user_id") or ""
    if not user_id:
        user_id, _ = _app()._emby_resolve_user_id(base_url, api_key, "")

    _app()._append_emby_gap_fill_log([
        (
            f"[{_app()._format_scheduler_ts(_app().time.time())}] [INFO] Emby 删除动作收到 "
            f"action={action} item_id={item_id or '-'} source_id={source_id or '-'} "
            f"user_id={user_id or '-'} token_type={'user' if emby_cfg.get('delete_access_token') else 'api_key'}"
        )
    ])
    _app()._append_emby_manage_log([
        _app()._emby_manage_log_line(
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
        ok, err = _app()._emby_delete_item(base_url, api_key, item_id, timeout=25, user_id=user_id)
    elif action == "merged_source":
        ok, err = False, "该版本与主条目共享 Emby ID，无法通过 API 单独删除；请先在 Emby 中点击「拆分版本」后再删。"
    elif action == "alternate":
        ok, err = False, "该拆分版本缺少独立 Emby Item ID，无法安全单独删除（避免误删父条目）。"
    else:
        ok, err = False, "未知删除动作"
    return ok, err


def _emby_delete_media_for_result(config: dict, result_entry: dict) -> dict:
    emby_runtime = _app()._resolve_self_service_emby_runtime(config)
    base_url = emby_runtime.get("base_url") or ""
    api_key = emby_runtime.get("api_key") or ""
    if not base_url or not api_key:
        return {"ok": False, "message": "未配置 Emby 地址或 API Key。"}

    meta = _app()._extract_self_service_request_meta(result_entry)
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

    user_id, user_err = _app()._emby_resolve_user_id(base_url, api_key, preferred_user_id)
    if not user_id:
        return {"ok": False, "message": f"解析 Emby 用户失败：{user_err or '未知错误'}"}

    items, search_err = _app()._emby_search_user_items_for_delete(
        base_url,
        api_key,
        user_id,
        title,
        request_type,
    )
    if search_err:
        return {"ok": False, "message": search_err}

    picked, pick_err = _app()._select_emby_delete_candidate(
        items,
        title=title,
        year=year,
        request_type=request_type,
    )
    if not isinstance(picked, dict):
        return {"ok": False, "message": pick_err or "未匹配到可删除资源"}

    item_id = str(picked.get("Id") or "").strip()
    item_name = str(picked.get("Name") or title).strip() or title
    item_year = _app()._emby_item_year(picked)
    ok, delete_err = _app()._emby_delete_item(base_url, api_key, item_id, timeout=25)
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
            _app()._walk_json_for_hdhive_urls(v, base_url, results, max_results)
    elif isinstance(obj, list):
        for v in obj:
            _app()._walk_json_for_hdhive_urls(v, base_url, results, max_results)
    elif isinstance(obj, str):
        if '/resource/115/' in obj or len(obj) >= 16:
            _app()._collect_hdhive_urls_from_text(obj, base_url, results, max_results)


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
        _app()._collect_hdhive_urls_from_text(joined, base_url, results, max_results)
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
            _app()._collect_tmdb_ids_from_json(v, tmdb_ids, max_results)
    elif isinstance(obj, list):
        for v in obj:
            _app()._collect_tmdb_ids_from_json(v, tmdb_ids, max_results)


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
        resp = _app()._requests_get(url, timeout=request_timeout, headers=headers, proxy_scope="service")
    except Exception as e:
        debug_info.append(f"url={url} error={type(e).__name__}")
        return
    debug_info.append(f"url={url} status={getattr(resp, 'status_code', 'NA')}")
    if resp.status_code != 200 or not resp.text:
        return
    _app()._collect_hdhive_urls_from_text(resp.text, base_url, results, max_results)
    if tmdb_urls is not None:
        _app()._collect_tmdb_urls_from_text(resp.text, base_url, tmdb_urls, max_results)
    if tmdb_ids is not None:
        _app()._collect_tmdb_ids_from_json(resp.text, tmdb_ids, max_results)
    if len(results) >= max_results:
        return
    _app()._collect_from_next_f(resp.text, base_url, results, max_results)
    if tmdb_urls is not None:
        _app()._collect_tmdb_urls_from_text(resp.text, base_url, tmdb_urls, max_results)
    if tmdb_ids is not None:
        _app()._collect_tmdb_ids_from_json(resp.text, tmdb_ids, max_results)
    if len(results) >= max_results:
        return
    next_data = _app()._extract_next_data_json(resp.text)
    if next_data:
        _app()._walk_json_for_hdhive_urls(next_data, base_url, results, max_results)
        if len(results) >= max_results:
            return
    try:
        if resp.headers.get('Content-Type', '').startswith('application/json') or resp.text.strip().startswith('{'):
            data = resp.json()
            _app()._walk_json_for_hdhive_urls(data, base_url, results, max_results)
            if tmdb_urls is not None:
                try:
                    _app()._collect_tmdb_urls_from_text(json.dumps(data, ensure_ascii=False), base_url, tmdb_urls, max_results)
                except Exception:
                    pass
            if tmdb_ids is not None:
                _app()._collect_tmdb_ids_from_json(data, tmdb_ids, max_results)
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
    encoded = _app().quote_plus(query)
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
        _app()._fetch_hdhive_urls_from_url(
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
            html_text = _app()._requests_get(url, timeout=request_timeout, headers=headers, proxy_scope="service").text
        except Exception:
            html_text = ""
        next_data = _app()._extract_next_data_json(html_text)
        if next_data:
            debug_info.append("next_data=found")
            _app()._walk_json_for_hdhive_urls(next_data, base_url, results, max_results)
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
                        dresp = _app()._requests_get(durl, timeout=request_timeout, headers=headers, proxy_scope="service")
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
                        _app()._walk_json_for_hdhive_urls(data, base_url, results, max_results)
                        _app()._collect_tmdb_urls_from_text(raw, base_url, tmdb_urls, max_results)
                        _app()._collect_tmdb_ids_from_json(data, tmdb_ids, max_results)
                        if len(results) >= max_results:
                            return results, debug_info, tmdb_urls, tmdb_ids
        except Exception:
            pass

        # Try x-nextjs-data header for JSON payload
        try:
            headers_json = dict(headers)
            headers_json["x-nextjs-data"] = "1"
            jresp = _app()._requests_get(url, timeout=request_timeout, headers=headers_json, proxy_scope="service")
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
                    _app()._walk_json_for_hdhive_urls(data, base_url, results, max_results)
                    _app()._collect_tmdb_urls_from_text(raw, base_url, tmdb_urls, max_results)
                    _app()._collect_tmdb_ids_from_json(data, tmdb_ids, max_results)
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
                aresp = _app()._requests_get(api_url, timeout=request_timeout, headers=json_headers, proxy_scope="service")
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
                _app()._walk_json_for_hdhive_urls(data, base_url, results, max_results)
                _app()._collect_tmdb_urls_from_text(raw, base_url, tmdb_urls, max_results)
                _app()._collect_tmdb_ids_from_json(data, tmdb_ids, max_results)
                if len(results) >= max_results:
                    return results, debug_info, tmdb_urls, tmdb_ids

        # Try RSC parameter (some pages require _rsc)
        try:
            rsc_url = f"{url}{'&' if '?' in url else '?'}_rsc={int(_app().time.time() * 1000)}"
            rresp = _app()._requests_get(rsc_url, timeout=request_timeout, headers=headers, proxy_scope="service")
            debug_info.append(f"rsc_url={rsc_url} status={getattr(rresp, 'status_code', 'NA')}")
            if rresp.status_code == 200 and rresp.text:
                _app()._collect_hdhive_urls_from_text(rresp.text, base_url, results, max_results)
                _app()._collect_from_next_f(rresp.text, base_url, results, max_results)
                _app()._collect_tmdb_urls_from_text(rresp.text, base_url, tmdb_urls, max_results)
                if len(results) >= max_results:
                    return results, debug_info, tmdb_urls, tmdb_ids
        except Exception:
            pass

        if not results and (tmdb_urls or tmdb_ids):
            for tmdb_url in tmdb_urls[:10]:
                _app()._fetch_hdhive_urls_from_url(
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
                tmdb_url = f"{base_url}/tmdb/{mt}/{tid}?_rsc={int(_app().time.time() * 1000)}"
                _app()._fetch_hdhive_urls_from_url(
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
    return run_self_service_request(_app(), payload)


__all__ = [
    "_DOLBY_DV_TOKEN_RE",
    "_RESOLUTION_PATTERNS",
    "_RESOURCE_SIZE_EXPLICIT_KEYS",
    "_RESOURCE_SIZE_TEXT_KEYS",
    "_RESOURCE_SIZE_TOKEN_RE",
    "_SELF_SERVICE_PUBLIC_ACCESS_SESSION_KEY",
    "_SELF_SERVICE_PUBLIC_EMBY_SESSION_KEY",
    "_append_self_service_log",
    "_build_115_transfer_payload",
    "_build_emby_gap_self_service_queries",
    "_build_hdhive_full_url",
    "_build_hdhive_site_resource_item",
    "_build_self_service_detail",
    "_build_self_service_interactive_resources",
    "_check_public_rate_limit",
    "_clean_detail_title",
    "_clear_self_service_public_access_granted",
    "_clear_self_service_public_auth_session",
    "_clear_self_service_public_emby_session",
    "_coerce_hdhive_unlock_points",
    "_collect_from_next_f",
    "_collect_hdhive_urls_from_text",
    "_collect_tmdb_ids_from_json",
    "_collect_tmdb_urls_from_text",
    "_delete_emby_version_via_emby",
    "_detail_title_from_html",
    "_detail_title_from_url",
    "_dolby_preference_label",
    "_emby_authenticate_public_user",
    "_emby_delete_item",
    "_emby_delete_media_for_result",
    "_emby_item_type_matches_request",
    "_emby_item_year",
    "_emby_search_user_items_for_delete",
    "_enqueue_message",
    "_extract_115_urls_from_text",
    "_extract_detail_page_candidates",
    "_extract_next_data_json",
    "_extract_self_service_request_meta",
    "_extract_self_service_requester_from_entry",
    "_fetch_hdhive_urls_from_url",
    "_format_resource_line",
    "_format_resource_size_amount",
    "_format_resource_size_bytes",
    "_format_self_service_emby_binding_label",
    "_format_ts",
    "_get_115_cookie",
    "_get_115_target_cid",
    "_get_cached_detail_meta",
    "_get_hdhive_cached_unlocked_url",
    "_get_self_service_notify_targets",
    "_get_self_service_public_emby_session",
    "_get_self_service_result",
    "_get_self_service_result_for_context",
    "_get_self_service_runtime",
    "_has_self_service_public_access_granted",
    "_hdhive_cached_unlock_marker_from_hint",
    "_hdhive_open_api_extract_unlock_points",
    "_hdhive_unlock_cache_key",
    "_hdhive_unlock_response_once",
    "_hdhive_unlock_response_reusable_url",
    "_hdhive_unlock_slug_lookup_keys",
    "_hdhive_url_is_dolby",
    "_is_115_url",
    "_is_123_url",
    "_list_self_service_results",
    "_list_self_service_results_for_binding",
    "_load_self_service_results",
    "_match_state_label",
    "_match_storage_mode",
    "_normalize_hdhive_test_slug",
    "_normalize_hdhive_url",
    "_normalize_resolution_pref",
    "_normalize_self_service_requester_account",
    "_parse_115_cid_aliases_form",
    "_parse_target_user_ids",
    "_plain_text_from_html",
    "_prioritize_hdhive_candidates",
    "_prune_self_service_results",
    "_remember_detail_meta",
    "_remember_hdhive_cached_unlocked_url",
    "_remember_hdhive_unlock_response",
    "_resolution_preference_label",
    "_resolve_client_ip",
    "_resolve_nested_115_urls",
    "_resolve_self_service_emby_binding",
    "_resolve_self_service_emby_runtime",
    "_resource_collect_meta_text",
    "_resource_display_text",
    "_resource_find_size_token",
    "_resource_guess_storage_mode",
    "_resource_is_dolby",
    "_resource_match_resolution",
    "_resource_pack_sort_key",
    "_resource_pack_sort_key_from_text",
    "_resource_query_match_score",
    "_resource_size_text",
    "_resource_size_value_text",
    "_resource_source_label",
    "_resource_title",
    "_resource_unlock_points",
    "_run_self_service_request",
    "_runtime_hdhive_open_api_ready",
    "_save_self_service_results",
    "_search_hdhive_resource_urls",
    "_select_emby_delete_candidate",
    "_self_service_entry_belongs_to_binding",
    "_self_service_notify_interactive_ready",
    "_self_service_notify_result",
    "_self_service_notify_submit",
    "_self_service_open_api_search_cache_get",
    "_self_service_open_api_search_cache_set",
    "_self_service_public_access_digest",
    "_self_service_status_counts_as_record",
    "_set_115_cookie",
    "_set_self_service_public_access_granted",
    "_set_self_service_public_emby_session",
    "_set_self_service_result",
    "_sort_hdhive_resources",
    "_storage_guess_label",
    "_storage_guess_matches_mode",
    "_storage_mode_label",
    "_submit_self_service_request",
    "_text_has_dolby",
    "_text_match_resolution",
    "_try_115_share_transfer",
    "_try_local_115_share_transfer",
    "_walk_json_for_hdhive_urls",
]
