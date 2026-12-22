"""Emby webhook parsing, cooldown management, and Danmu auto-download service.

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
import sys
import threading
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


def _normalize_event_token(value: str) -> str:
    raw = str(value or "").strip().lower()
    if not raw:
        return ""
    return re.sub(r"[^a-z0-9]+", "", raw)


def _event_token_set(raw) -> set:
    return {token for token in (_app()._normalize_event_token(v) for v in _app()._parse_csv_tokens(raw)) if token}


def _event_name_matches_tokens(event_name: str, tokens: set) -> bool:
    normalized_event = _app()._normalize_event_token(event_name)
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
    return _app()._coerce_year_int(match.group(1))


def _coerce_progress_percent(value, *, allow_fraction: bool = False) -> Optional[float]:
    if value in (None, ""):
        return None
    try:
        progress = float(value)
    except Exception:
        return None
    if progress < 0:
        return None
    if allow_fraction and 0 < progress <= 1:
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
    playback_info = payload.get("PlaybackInfo") if isinstance((payload or {}).get("PlaybackInfo"), dict) else {}
    session_obj = payload.get("Session") if isinstance((payload or {}).get("Session"), dict) else {}
    play_state = session_obj.get("PlayState") if isinstance(session_obj.get("PlayState"), dict) else {}
    sources = (payload, playback_info, play_state, item)
    for source in sources:
        if not isinstance(source, dict):
            continue
        for key in percent_keys:
            progress = _app()._coerce_progress_percent(source.get(key), allow_fraction=(key == "progress"))
            if progress is not None:
                return progress

    position_ticks = 0
    runtime_ticks = 0
    for source in sources:
        if not isinstance(source, dict):
            continue
        if not position_ticks:
            for key in ("PlaybackPositionTicks", "PositionTicks", "position_ticks", "playback_position_ticks"):
                ticks = _app()._coerce_ticks(source.get(key))
                if ticks > 0:
                    position_ticks = ticks
                    break
        if not runtime_ticks:
            for key in ("RunTimeTicks", "RuntimeTicks", "run_time_ticks", "runtime_ticks"):
                ticks = _app()._coerce_ticks(source.get(key))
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
    if len(raw_body) > 256 * 1024:
        return None, "Webhook 请求体过大（上限 256KB）"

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
    progress_percent = _app()._extract_danmu_progress_percent(payload, item)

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
    season_number = _app()._coerce_season_int(
        item.get("ParentIndexNumber")
        or item.get("SeasonNumber")
        or payload.get("SeasonNumber")
        or payload.get("season")
        or payload.get("season_num")
    )
    episode_number = _app()._coerce_episode_int(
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

    provider_ids = _app()._extract_provider_ids_from_webhook_payload(payload, item)
    year = _app()._coerce_year_int(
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
            year = _app()._parse_year_from_text(str(candidate or ""))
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
    default_progress = "playback.progress,playbackprogress"
    cfg_dict = danmu_cfg if isinstance(danmu_cfg, dict) else {}
    raw_detail = cfg_dict.get("danmu_trigger_detail_events")
    raw_play = cfg_dict.get("danmu_trigger_play_events")
    raw_progress = cfg_dict.get("danmu_trigger_progress_events")
    detail_tokens = _app()._event_token_set(default_detail if raw_detail is None else raw_detail)
    play_tokens = _app()._event_token_set(default_play if raw_play is None else raw_play)
    progress_tokens = _app()._event_token_set(default_progress if raw_progress is None else raw_progress)

    if _app()._event_name_matches_tokens(event_name, progress_tokens):
        return "progress"
    if _app()._event_name_matches_tokens(event_name, play_tokens):
        return "play"
    if _app()._event_name_matches_tokens(event_name, detail_tokens):
        return "detail"

    normalized = _app()._normalize_event_token(event_name)
    if raw_play is None and normalized and "playback" in normalized and "start" in normalized:
        return "play"
    if raw_progress is None and normalized and ("playbackprogress" in normalized or "playback.progress" in str(event_name or "").lower() or "timeupdate" in normalized):
        return "progress"
    if raw_detail is None and normalized and ("itemview" in normalized or "detail" in normalized):
        return "detail"
    return ""


def _build_danmu_cooldown_key(media_info: dict) -> str:
    media_type = str((media_info or {}).get("media_type") or "").strip().lower()
    tmdb_id = str((media_info or {}).get("tmdb_id") or "").strip()
    item_id = str((media_info or {}).get("item_id") or "").strip()
    series_id = str((media_info or {}).get("series_id") or "").strip()
    title_key = _app()._normalize_title_for_match(str((media_info or {}).get("title") or ""))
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
    title_key = _app()._normalize_title_for_match(str((media_info or {}).get("title") or ""))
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
    season_num = _app()._coerce_season_int(season)
    if not season_num:
        return _app()._build_danmu_cooldown_key(media_info)
    ident = _app()._build_danmu_tv_identity_key(media_info)
    if not ident:
        return _app()._build_danmu_cooldown_key(media_info)
    return f"tv:season:{ident}:s{int(season_num):02d}"


def _build_danmu_tv_episode_cooldown_key(media_info: dict, season: int, episode: int) -> str:
    season_num = _app()._coerce_season_int(season)
    episode_num = _app()._coerce_episode_int(episode)
    if not season_num or not episode_num:
        return _app()._build_danmu_cooldown_key(media_info)
    ident = _app()._build_danmu_tv_identity_key(media_info)
    if not ident:
        return _app()._build_danmu_cooldown_key(media_info)
    return f"tv:episode:{ident}:s{int(season_num):02d}:e{int(episode_num):03d}"


def _danmu_cooldown_should_skip(cache_key: str, cooldown_minutes: int) -> Tuple[bool, int]:
    if not cache_key or cooldown_minutes <= 0:
        return False, 0
    ttl_seconds = max(0, int(cooldown_minutes)) * 60
    if ttl_seconds <= 0:
        return False, 0

    now_ts = _app().time.time()
    with _app()._DANMU_AUTO_DOWNLOAD_CACHE_LOCK:
        cached = _app()._DANMU_AUTO_DOWNLOAD_SUCCESS_CACHE.get(cache_key)
        if not cached:
            return False, 0
        last_ts = float(cached.get("ts") or 0)
        if last_ts <= 0:
            return False, 0
        delta = now_ts - last_ts
        if delta >= ttl_seconds:
            _app()._DANMU_AUTO_DOWNLOAD_SUCCESS_CACHE.pop(cache_key, None)
            return False, 0
        remain = max(1, int((ttl_seconds - delta) / 60))
        return True, remain


def _danmu_cooldown_mark_success(cache_key: str) -> None:
    if not cache_key:
        return
    now_ts = _app().time.time()
    with _app()._DANMU_AUTO_DOWNLOAD_CACHE_LOCK:
        _app()._DANMU_AUTO_DOWNLOAD_SUCCESS_CACHE[cache_key] = {"ts": now_ts}
        if len(_app()._DANMU_AUTO_DOWNLOAD_SUCCESS_CACHE) <= _app()._DANMU_AUTO_DOWNLOAD_CACHE_MAX_ITEMS:
            return
        stale_items = sorted(
            _app()._DANMU_AUTO_DOWNLOAD_SUCCESS_CACHE.items(),
            key=lambda kv: float((kv[1] or {}).get("ts") or 0),
        )
        remove_count = max(1, len(stale_items) - _app()._DANMU_AUTO_DOWNLOAD_CACHE_MAX_ITEMS)
        for key, _ in stale_items[:remove_count]:
            _app()._DANMU_AUTO_DOWNLOAD_SUCCESS_CACHE.pop(key, None)


def _call_danmu_auto_import(danmu_cfg: dict, params: dict) -> Tuple[bool, dict, str]:
    base_url = _app()._sanitize_danmu_api_base_url((danmu_cfg or {}).get("danmu_api_base_url") or "")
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
        resp = _app()._requests_post(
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
    season_num = _app()._coerce_season_int(season)
    episode_num = _app()._coerce_episode_int(episode)
    year_num = _app()._coerce_year_int(year)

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
    initial_season = _app()._coerce_season_int((media_info or {}).get("season_number"))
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

    user_id, user_err = _app()._emby_resolve_user_id(base_url, api_key, (emby_cfg or {}).get("user_id") or "", timeout=20)
    if not user_id:
        return fallback, f"解析 Emby 用户失败：{user_err or 'unknown'}，回退单季模式"

    seasons, season_err = _app()._emby_fetch_season_items(base_url, api_key, user_id, series_id)
    if season_err:
        return fallback, f"读取剧集季列表失败：{season_err}，回退单季模式"

    season_numbers = []
    seen = set()
    for season_item in seasons or []:
        if not isinstance(season_item, dict):
            continue
        season_num = _app()._coerce_season_int(season_item.get("IndexNumber") or season_item.get("ParentIndexNumber"))
        if not season_num or season_num <= 0 or season_num in seen:
            continue
        seen.add(season_num)
        season_numbers.append(season_num)
    season_numbers.sort()

    if season_numbers:
        return season_numbers, ""
    return fallback, "剧集季列表为空，回退单季模式"


def _resolve_next_episode_for_danmu(emby_cfg: dict, media_info: dict) -> Tuple[Optional[int], Optional[int], str]:
    season_now = _app()._coerce_season_int((media_info or {}).get("season_number"))
    episode_now = _app()._coerce_episode_int((media_info or {}).get("episode_number"))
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

    user_id, user_err = _app()._emby_resolve_user_id(base_url, api_key, (emby_cfg or {}).get("user_id") or "", timeout=20)
    if not user_id:
        return fallback_season, fallback_episode, f"解析 Emby 用户失败：{user_err or 'unknown'}，回退同季下一集"

    episodes, episode_err = _app()._emby_fetch_episode_items(base_url, api_key, user_id, series_id, is_missing=False)
    if episode_err or not isinstance(episodes, list):
        return fallback_season, fallback_episode, f"读取分集列表失败：{episode_err or 'unknown'}，回退同季下一集"

    sequence = []
    seen = set()
    for ep in episodes:
        if not isinstance(ep, dict):
            continue
        season_num = _app()._coerce_season_int(ep.get("ParentIndexNumber") or ep.get("SeasonNumber"))
        episode_num = _app()._coerce_episode_int(ep.get("IndexNumber") or ep.get("EpisodeNumber"))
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
    year = _app()._coerce_year_int((media_info or {}).get("year"))
    season_number = _app()._coerce_season_int((media_info or {}).get("season_number"))
    episode_number = _app()._coerce_episode_int((media_info or {}).get("episode_number"))
    progress_percent = _app()._coerce_progress_percent((media_info or {}).get("progress_percent"))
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

    cooldown_key = _app()._build_danmu_cooldown_key(media_info)
    source_cooldown_key = ""
    if media_type == "tv_series":
        if trigger_kind == "progress":
            identity = _app()._build_danmu_tv_identity_key(media_info)
            source_cooldown_key = f"tv:next_from:{identity}:s{int(season_number or 1):02d}:e{int(episode_number or 1):02d}"
            cooldown_key = source_cooldown_key
        elif tv_scope == "current_season":
            cooldown_key = _app()._build_danmu_tv_season_cooldown_key(media_info, season_number or 1)
        elif tv_scope == "single_episode":
            if season_number and episode_number:
                cooldown_key = _app()._build_danmu_tv_episode_cooldown_key(media_info, season_number, episode_number)

    skip, remain_minutes = _app()._danmu_cooldown_should_skip(cooldown_key, cooldown_minutes)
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
        query_candidates = _app()._build_danmu_auto_import_queries(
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
            ok, payload, err = _app()._call_danmu_auto_import(danmu_cfg, query)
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
        query_candidates = _app()._build_danmu_auto_import_queries(
            media_type="movie",
            title=title,
            tmdb_id=tmdb_id,
            year=year,
        )
        movie_ok = False
        last_err = ""
        for idx, query in enumerate(query_candidates):
            ok, payload, err = _app()._call_danmu_auto_import(danmu_cfg, query)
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

            next_season, next_episode, next_note = _app()._resolve_next_episode_for_danmu(emby_cfg, media_info)
            if next_note and not (next_season and next_episode):
                if source_cooldown_key:
                    _app()._danmu_cooldown_mark_success(source_cooldown_key)
                return {
                    "ok": True,
                    "status": "skipped",
                    "message": next_note,
                    "tasks": [],
                    "cooldown_key": cooldown_key,
                }

            if next_season and next_episode:
                target_cooldown_key = _app()._build_danmu_tv_episode_cooldown_key(media_info, next_season, next_episode)
                cooldown_key = target_cooldown_key
                skip_next, remain_minutes = _app()._danmu_cooldown_should_skip(cooldown_key, cooldown_minutes)
                if skip_next:
                    if source_cooldown_key:
                        _app()._danmu_cooldown_mark_success(source_cooldown_key)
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
            seasons, season_note = _app()._resolve_series_seasons_for_danmu(emby_cfg, media_info)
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
        _app()._danmu_cooldown_mark_success(cooldown_key)
        if source_cooldown_key and source_cooldown_key != cooldown_key:
            _app()._danmu_cooldown_mark_success(source_cooldown_key)
        if media_type == "tv_series" and trigger_kind == "progress" and success_count > 0 and tasks:
            last_task = tasks[-1] if isinstance(tasks[-1], dict) else {}
            target_season = _app()._coerce_season_int(last_task.get("season"))
            target_episode = _app()._coerce_episode_int(last_task.get("episode"))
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

    user_id, user_err = _app()._emby_resolve_user_id(base_url, api_key, (emby_cfg or {}).get("user_id") or "", timeout=20)
    if not user_id:
        return info, user_err or "无法解析 Emby 用户"

    detail, detail_err = _app()._emby_fetch_item_detail_for_versions(base_url, api_key, user_id, item_id)
    if detail_err or not isinstance(detail, dict):
        return info, detail_err or "读取 Emby 条目详情失败"

    detail_payload = {"Item": detail}
    parsed = _app()._extract_danmu_media_info_from_webhook(detail_payload, "emby")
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
    excluded = set(_app()._parse_emby_library_ids((danmu_cfg or {}).get("danmu_excluded_library_ids")))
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

    ok, payload, anc_err = _app()._emby_request_json_cached(
        base_url,
        api_key,
        f"/Items/{quote(item_id, safe='')}/Ancestors",
        timeout=12,
        ttl_seconds=300,
    )
    if not ok:
        _app()._append_emby_manage_log([
            _app()._emby_manage_log_line(
                "WARN",
                "danmu_auto",
                "查询条目所属媒体库失败，跳过排除库校验",
                item_id=item_id,
                err=anc_err or "请求失败",
            )
        ])
        return ""
    ancestors = payload if isinstance(payload, list) else []
    for ancestor in ancestors:
        if not isinstance(ancestor, dict):
            continue
        ancestor_id = str(ancestor.get("Id") or ancestor.get("ItemId") or "").strip()
        if ancestor_id in excluded:
            return ancestor_id
    return ""


__all__ = [
    "_build_danmu_auto_import_queries",
    "_build_danmu_cooldown_key",
    "_build_danmu_tv_episode_cooldown_key",
    "_build_danmu_tv_identity_key",
    "_build_danmu_tv_season_cooldown_key",
    "_call_danmu_auto_import",
    "_classify_danmu_trigger_kind",
    "_coerce_progress_percent",
    "_coerce_ticks",
    "_coerce_year_int",
    "_danmu_cooldown_mark_success",
    "_danmu_cooldown_should_skip",
    "_enrich_danmu_media_info_with_emby_detail",
    "_event_name_matches_tokens",
    "_event_token_set",
    "_extract_danmu_media_info_from_webhook",
    "_extract_danmu_progress_percent",
    "_extract_provider_ids_from_webhook_payload",
    "_match_danmu_excluded_library",
    "_normalize_event_token",
    "_parse_webhook_payload",
    "_parse_year_from_text",
    "_resolve_next_episode_for_danmu",
    "_resolve_series_seasons_for_danmu",
    "_trigger_danmu_auto_download",
]
