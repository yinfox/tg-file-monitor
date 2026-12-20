"""TMDB search/detail fetchers, expected episode calculators, and drama library Emby status helpers.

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
    cached = _app()._cache_get(_app()._TMDB_SEARCH_CACHE, _app()._TMDB_SEARCH_CACHE_LOCK, cache_key, _app().TMDB_SEARCH_CACHE_TTL_SECONDS)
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
        resp = _app()._requests_get(url, params=params, timeout=20, proxy_scope="service")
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
    _app()._cache_set(_app()._TMDB_SEARCH_CACHE, _app()._TMDB_SEARCH_CACHE_LOCK, cache_key, ids, max_items=_app()._TMDB_SEARCH_CACHE_MAX_ITEMS)
    return ids


def _build_tmdb_query_candidates(*parts: str, max_items: int = 4) -> list:
    candidates = []
    for raw in parts:
        text = str(raw or "").strip()
        if not text:
            continue
        text = re.sub(r"\b(tv|movie)\b", " ", text, flags=re.I)
        text = re.sub(r"(电视剧|电影|剧集|影片|资源|自助观影)", " ", text)
        text = _app()._strip_season_tokens(text)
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


def _tmdb_disk_cache_enabled(app_mod) -> bool:
    path = getattr(app_mod, "_TMDB_TV_DETAIL_CACHE_FILE", "")
    if not path:
        return False
    if os.environ.get("PYTEST_CURRENT_TEST"):
        default_path = os.path.join(getattr(app_mod, "CONFIG_DIR", ""), "tmdb_tv_detail_cache.json")
        return os.path.abspath(path) != os.path.abspath(default_path)
    return True


def _load_tmdb_tv_detail_disk_cache() -> None:
    """把磁盘上的 TMDB 剧集/季详情缓存并入内存（只加载一次）。"""
    app_mod = _app()
    if getattr(app_mod, "_TMDB_TV_DETAIL_CACHE_LOADED", False):
        return
    app_mod._TMDB_TV_DETAIL_CACHE_LOADED = True
    if not _tmdb_disk_cache_enabled(app_mod):
        return
    try:
        with open(app_mod._TMDB_TV_DETAIL_CACHE_FILE, "r", encoding="utf-8") as f:
            payload = json.load(f)
    except Exception:
        return
    entries = payload.get("entries") if isinstance(payload, dict) else None
    if not isinstance(entries, dict):
        return
    now = app_mod.time.time()
    ttl = int(app_mod.TMDB_TV_DETAIL_CACHE_TTL_SECONDS or 0)
    max_items = int(app_mod._TMDB_TV_DETAIL_CACHE_MAX_ITEMS or 0)
    rows = []
    for key_str, entry in entries.items():
        try:
            ts = float((entry or {}).get("ts") or 0)
            if ttl > 0 and now - ts > ttl:
                continue
            value = entry.get("value")
            if not isinstance(value, dict):
                continue
            rows.append((ts, tuple(json.loads(key_str)), value))
        except Exception:
            continue
    rows.sort(key=lambda r: r[0], reverse=True)
    if max_items > 0:
        rows = rows[:max_items]
    with app_mod._TMDB_TV_DETAIL_CACHE_LOCK:
        for ts, key, value in rows:
            if key not in app_mod._TMDB_TV_DETAIL_CACHE:
                app_mod._TMDB_TV_DETAIL_CACHE[key] = {"ts": ts, "value": value}


def _save_tmdb_tv_detail_disk_cache(force: bool = False) -> None:
    """把内存里的 TMDB 详情缓存落盘，30 秒防抖。"""
    app_mod = _app()
    if not _tmdb_disk_cache_enabled(app_mod):
        return
    now = app_mod.time.time()
    dirty = bool(getattr(app_mod, "_TMDB_TV_DETAIL_CACHE_DIRTY", False))
    last_save = float(getattr(app_mod, "_TMDB_TV_DETAIL_CACHE_LAST_SAVE", 0.0) or 0.0)
    if not force and (not dirty or now - last_save < 30):
        return
    try:
        ttl = int(app_mod.TMDB_TV_DETAIL_CACHE_TTL_SECONDS or 0)
        max_items = int(app_mod._TMDB_TV_DETAIL_CACHE_MAX_ITEMS or 0)
        rows = []
        with app_mod._TMDB_TV_DETAIL_CACHE_LOCK:
            for key, entry in app_mod._TMDB_TV_DETAIL_CACHE.items():
                if not isinstance(entry, dict) or not isinstance(entry.get("value"), dict):
                    continue
                ts = float(entry.get("ts") or 0)
                if ttl > 0 and now - ts > ttl:
                    continue
                rows.append((ts, key, entry.get("value")))
        rows.sort(key=lambda r: r[0], reverse=True)
        if max_items > 0:
            rows = rows[:max_items]
        entries = {
            json.dumps(list(key), ensure_ascii=False): {"ts": ts, "value": value}
            for ts, key, value in rows
        }
        path = app_mod._TMDB_TV_DETAIL_CACHE_FILE
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        tmp = f"{path}.tmp.{os.getpid()}.{threading.get_ident()}"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"version": 1, "entries": entries}, f, ensure_ascii=False)
        os.replace(tmp, path)
        app_mod._TMDB_TV_DETAIL_CACHE_DIRTY = False
        app_mod._TMDB_TV_DETAIL_CACHE_LAST_SAVE = now
    except Exception:
        pass


def _mark_tmdb_tv_detail_cache_dirty() -> None:
    app_mod = _app()
    app_mod._TMDB_TV_DETAIL_CACHE_DIRTY = True
    _save_tmdb_tv_detail_disk_cache(force=False)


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
    _app()._load_tmdb_tv_detail_disk_cache()
    cached = _app()._cache_get(_app()._TMDB_TV_DETAIL_CACHE, _app()._TMDB_TV_DETAIL_CACHE_LOCK, cache_key, _app().TMDB_TV_DETAIL_CACHE_TTL_SECONDS)
    if isinstance(cached, dict):
        return cached
    url = f"https://api.themoviedb.org/3/tv/{tv_id_int}"
    params = {"api_key": key, "language": lang}
    try:
        resp = _app()._requests_get(url, params=params, timeout=20, proxy_scope="service")
        data = resp.json() if int(getattr(resp, "status_code", 0) or 0) == 200 else None
    except Exception:
        data = None
    if not isinstance(data, dict):
        return None
    compact = _app()._compact_tmdb_tv_detail(data)
    _app()._cache_set(_app()._TMDB_TV_DETAIL_CACHE, _app()._TMDB_TV_DETAIL_CACHE_LOCK, cache_key, compact, max_items=_app()._TMDB_TV_DETAIL_CACHE_MAX_ITEMS)
    _mark_tmdb_tv_detail_cache_dirty()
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
    _app()._load_tmdb_tv_detail_disk_cache()
    cached = _app()._cache_get(_app()._TMDB_TV_DETAIL_CACHE, _app()._TMDB_TV_DETAIL_CACHE_LOCK, cache_key, _app().TMDB_TV_DETAIL_CACHE_TTL_SECONDS)
    if isinstance(cached, dict):
        return cached
    url = f"https://api.themoviedb.org/3/tv/{tv_id_int}/season/{season_int}"
    params = {"api_key": key, "language": lang}
    try:
        resp = _app()._requests_get(url, params=params, timeout=20, proxy_scope="service")
        data = resp.json() if int(getattr(resp, "status_code", 0) or 0) == 200 else None
    except Exception:
        data = None
    if not isinstance(data, dict):
        return None
    compact = _app()._compact_tmdb_tv_season_detail(data)
    _app()._cache_set(_app()._TMDB_TV_DETAIL_CACHE, _app()._TMDB_TV_DETAIL_CACHE_LOCK, cache_key, compact, max_items=_app()._TMDB_TV_DETAIL_CACHE_MAX_ITEMS)
    _mark_tmdb_tv_detail_cache_dirty()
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
            air_date = _app()._parse_tmdb_date(ep.get("air_date") or "")
            if air_date is not None:
                has_known_air_date = True
            if air_date and air_date <= today:
                aired_count += 1
        if has_known_air_date:
            return aired_count
        season_air = _app()._parse_tmdb_date(season_detail.get("air_date") or "")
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
    season_air = _app()._parse_tmdb_date(season_detail.get("air_date") or "")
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


def _moviepilot_subscription_cards_cached(drama_cfg: dict) -> list:
    """MP 订阅卡片（5 分钟缓存）：给本地大名单富化海报/TMDB ID，避免全量打 TMDB。"""
    try:
        runtime = _app()._resolve_moviepilot_sync_runtime(drama_cfg or {})
    except Exception:
        return []
    if not runtime.get('enabled'):
        return []
    sig = hashlib.sha256(json.dumps([runtime.get('base_url'), bool(runtime.get('api_token'))]).encode()).hexdigest()
    cache_key = ('mp-sub-cards', sig)
    cached = _app()._cache_get(_app()._DRAMA_MISC_CACHE, _app()._DRAMA_MISC_CACHE_LOCK, cache_key, 300)
    if cached is not None:
        return cached
    mp_items, _err = _app()._watch_calendar_subscription_items(drama_cfg)
    cards = _app().drama_subscriptions.subscription_cards(mp_items) if mp_items else []
    _app()._cache_set(_app()._DRAMA_MISC_CACHE, _app()._DRAMA_MISC_CACHE_LOCK, cache_key, cards, max_items=8, ttl=300)
    return cards


def _drama_series_total_resolver(tmdb_api_key, language):
    """整剧总集数解析器：按 TMDB number_of_episodes（全季合计）补角标分母，批内去重。"""
    resolved_cache = {}

    def _resolve(item):
        if not tmdb_api_key:
            return 0
        tid = _app().drama_subscriptions.positive_int(item.get('tmdb_id'))
        title = str(item.get('title') or '').strip()
        cache_key = tid or title
        if not cache_key:
            return 0
        if cache_key in resolved_cache:
            return resolved_cache[cache_key]
        total = 0
        if tid:
            try:
                resp = _app()._requests_get(f"https://api.themoviedb.org/3/tv/{tid}",
                                     params={"api_key": tmdb_api_key, "language": language},
                                     timeout=8, proxy_scope="service")
                if getattr(resp, 'status_code', 0) == 200:
                    total = _app().drama_subscriptions.positive_int((resp.json() or {}).get('number_of_episodes'))
            except Exception:
                total = 0
        resolved_cache[cache_key] = total
        return total

    return _resolve


def _tmdb_airing_facts(tmdb_id, api_key, language='zh-CN'):
    """完结保险丝：取 TMDB「是否有下一集排期」和「末集播出距今天数」。

    返回 (has_next, quiet_days)；进程内缓存 24h（缓存原始事实，判定在使用处现算）。
    请求失败/数据不全返回 None（不冒险）。
    """
    tid = _app().drama_subscriptions.positive_int(tmdb_id)
    if not tid or not api_key:
        return None
    now = _app().time.time()
    with _app()._EMBY_COMPLETE_FINISH_CHECK_LOCK:
        hit = _app()._EMBY_COMPLETE_FINISH_CHECK_CACHE.get(tid)
        if hit and now - hit[0] < 24 * 3600:
            return hit[1]
    result = None
    try:
        resp = _app()._requests_get(f"https://api.themoviedb.org/3/tv/{tid}",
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
        with _app()._EMBY_COMPLETE_FINISH_CHECK_LOCK:
            _app()._EMBY_COMPLETE_FINISH_CHECK_CACHE[tid] = (now, result)
            # 有界化：先清掉已过 24h TTL 的键，仍超上限则整表清空重攒。
            if len(_app()._EMBY_COMPLETE_FINISH_CHECK_CACHE) > 2048:
                for old_tid, old_hit in list(_app()._EMBY_COMPLETE_FINISH_CHECK_CACHE.items()):
                    try:
                        if now - old_hit[0] >= 24 * 3600:
                            _app()._EMBY_COMPLETE_FINISH_CHECK_CACHE.pop(old_tid, None)
                    except Exception:
                        _app()._EMBY_COMPLETE_FINISH_CHECK_CACHE.pop(old_tid, None)
                if len(_app()._EMBY_COMPLETE_FINISH_CHECK_CACHE) > 2048:
                    _app()._EMBY_COMPLETE_FINISH_CHECK_CACHE.clear()
                    _app()._EMBY_COMPLETE_FINISH_CHECK_CACHE[tid] = (now, result)
    return result


def _mark_finished_for_emby_complete(tv_entries, statuses, tmdb_api_key, tmdb_language='zh-CN'):
    """入库追平判完结（完结第二路）：角标判定「已齐」（已入库 >= TMDB 总集数）且
    TMDB 无下一集排期的在播剧集，直接标记 status=finished 写回名单。
    第一路仍是子进程的 TMDB 完结状态 / 末集停播超期判定，两路任一命中即完结。
    有排期的周更剧追平了也不会误判；判定不了（无 TMDB ID / 请求失败）一律不动。"""
    if not tmdb_api_key:
        return
    try:
        data = _app().drama_library.load_library(_app().DRAMA_LIBRARY_FILE)
    except Exception:
        return
    dirty = False
    marked_titles = []
    for item, key, _cache_key in (tv_entries or []):
        status = (statuses or {}).get(key) or {}
        if status.get('state') != 'complete':
            continue
        total = _app().drama_subscriptions.positive_int(status.get('total'))
        count = _app().drama_subscriptions.positive_int(status.get('count'))
        if not (total > 0 and count >= total):
            continue
        tid = _app().drama_subscriptions.positive_int(item.get('tmdb_id'))
        title = str(item.get('title') or '').strip()
        entry = None
        if tid:
            entry = _app().drama_library.find_item_by_tmdbid(data, tid, 'tv')
        if entry is None and title:
            entry = _app().drama_library.find_item_by_title(data, title, 'tv')
        if not entry:
            continue
        if str(entry.get('status') or 'ongoing') not in ('ongoing', ''):
            continue  # 已完结/待上线的不动
        facts = _app()._tmdb_airing_facts(tid, tmdb_api_key, tmdb_language)
        if facts is None:
            continue  # 判定失败=不冒险
        has_next, quiet_days = facts
        if has_next:
            continue  # 有下一集排期=在播
        # 末集播完静默不足 N 天：TMDB 可能还没来得及挂下一集/更新总集数，不判
        if quiet_days is None or quiet_days < _app()._EMBY_COMPLETE_FINISH_QUIET_DAYS:
            continue
        entry['status'] = _app().drama_library.STATUS_FINISHED
        entry['finished_at'] = _app().time.strftime('%Y-%m-%d 00:00:00')
        dirty = True
        marked_titles.append(title or str(tid))
    if not dirty:
        return
    try:
        if _app().drama_library.save_library(data, _app().DRAMA_LIBRARY_FILE):
            ts = _app().time.strftime('%Y-%m-%d %H:%M:%S')
            _app()._append_drama_calendar_log([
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
        data = _app().drama_library.load_library(_app().DRAMA_LIBRARY_FILE)
    except Exception:
        return
    dirty = False
    marked_titles = []
    now = _app().time.time()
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
        tid = _app().drama_subscriptions.positive_int(item.get('tmdb_id'))
        entry = None
        if tid:
            entry = _app().drama_library.find_item_by_tmdbid(data, tid, 'movie')
        if entry is None and title:
            entry = _app().drama_library.find_item_by_title(data, title, 'movie')
        if not entry:
            continue
        if str(entry.get('status') or 'ongoing') not in ('ongoing', ''):
            continue  # 已完结/待上线的不动
        entry['status'] = _app().drama_library.STATUS_FINISHED
        entry['finished_at'] = _app().time.strftime('%Y-%m-%d 00:00:00')
        dirty = True
        marked_titles.append(title or str(tid))
    if not dirty:
        return
    try:
        if _app().drama_library.save_library(data, _app().DRAMA_LIBRARY_FILE):
            ts = _app().time.strftime('%Y-%m-%d %H:%M:%S')
            _app()._append_drama_calendar_log([
                f"[{ts}] [INFO] [EMBY-STATUS] 电影入库满 {days} 天判完结 {len(marked_titles)} 条: {'、'.join(marked_titles[:10])}"
            ])
    except Exception:
        pass


def _schedule_gap_recheck(base_url, api_key, user_id_cfg, item, key, cache_key,
                          tmdb_api_key, tmdb_language, delay=60):
    """集号空洞复核：strm 重命名窗口里 Emby 瞬时漏掉某几集，会让角标少算；
    短延时后把该条目重新入队重查一次，把漏集兜回来。

    每个缓存键（含 path_prefixes 签名）只复核一次，防止真实缺集场景反复空转。
    """
    with _app()._EMBY_GAP_RECHECK_LOCK:
        if cache_key in _app()._EMBY_GAP_RECHECKED:
            return
        _app()._EMBY_GAP_RECHECKED.add(cache_key)
        # 有界化：集合只增不减会终身驻留；超上限时整体清空，
        # 代价只是已复核过的键允许再复核一次，无害。
        if len(_app()._EMBY_GAP_RECHECKED) > 8192:
            _app()._EMBY_GAP_RECHECKED.clear()
            _app()._EMBY_GAP_RECHECKED.add(cache_key)

    def _run():
        _app().time.sleep(delay)
        try:
            _app()._queue_emby_status_prefetch(
                base_url, api_key, user_id_cfg, [(item, key, cache_key)],
                force=False, tmdb_api_key=tmdb_api_key, tmdb_language=tmdb_language)
        except Exception:
            pass

    threading.Thread(target=_run, name='emby-gap-recheck', daemon=True).start()


def _emby_status_prefetch_worker():
    """单后台线程成批查 Emby：剧集整批清单匹配，电影逐条定向查，结果随到随缓存。"""
    user_id_cache = {}

    def _cache_status(cache_key, status, item=None):
        # 已齐条目缓存 7 天；未齐/未入库缩短至 6 小时避免跨机部署（无新入库事件）长期滞后；
        # 未知/失败保持 120 秒快速重试。
        state = status.get('state')
        if state == 'complete':
            ttl = 7 * 24 * 3600
        elif state == 'unknown':
            ttl = 120
        else:
            ttl = 6 * 3600
        try:
            _app()._cache_set(_app()._DRAMA_SUBSCRIPTIONS_CACHE, _app()._DRAMA_SUBSCRIPTIONS_CACHE_LOCK, cache_key,
                       status, max_items=2048, ttl=ttl)
            if isinstance(item, dict) and _app().drama_subscriptions.positive_int(item.get('tmdb_id')) and item.get('title'):
                legacy_key = (
                    'emby-library',
                    cache_key[1],
                    f"{item.get('media_type', '')}:0:0:{_app().drama_subscriptions._norm(item.get('title'))}",
                )
                if legacy_key != cache_key:
                    with _app()._DRAMA_SUBSCRIPTIONS_CACHE_LOCK:
                        _app()._DRAMA_SUBSCRIPTIONS_CACHE.pop(legacy_key, None)
            _app()._mark_drama_status_cache_dirty()
        except Exception:
            pass

    while True:
        try:
            job = _app()._EMBY_STATUS_PREFETCH_QUEUE.get()
        except Exception:
            continue
        # 兼容旧版五元组（无 TMDB 配置则不补总集数）
        base_url, api_key, user_id_cfg, entries, force = job[:5]
        tmdb_api_key, tmdb_language = (job[5:7] + ('', 'zh-CN'))[:2] if len(job) > 5 else ('', 'zh-CN')
        series_total_resolver = _app()._drama_series_total_resolver(tmdb_api_key, tmdb_language)
        cache_keys = [entry[2] for entry in entries]
        started_at = _app().time.time()
        try:
            sig = (base_url, api_key, user_id_cfg)
            user_id = user_id_cache.get(sig)
            if user_id is None:
                user_id = ''
                if user_id_cfg:
                    resolved, _err = _app()._emby_resolve_user_id(base_url, api_key, user_id_cfg, timeout=12)
                    user_id = resolved or ''
                user_id_cache[sig] = user_id
            tv_entries = [e for e in entries if e[0].get('media_type') != 'movie']
            movie_entries = [e for e in entries if e[0].get('media_type') == 'movie']
            try:
                _pf_emby_cfg = ((_app().load_config().get('drama_calendar') or {}).get('emby_gap_fill') or {})
                path_prefixes = _app()._parse_emby_path_prefixes(_pf_emby_cfg.get('path_prefixes'))
            except Exception:
                path_prefixes = []
            _app()._append_drama_calendar_log([
                f"[{_app().time.strftime('%Y-%m-%d %H:%M:%S')}] [INFO] [EMBY-STATUS] 批量解析开始 tv={len(tv_entries)} movie={len(movie_entries)}"])
            if tv_entries:
                try:
                    statuses = _app().drama_subscriptions.emby_library_status_bulk(
                        _app()._emby_request_json, base_url, api_key, user_id, [e[0] for e in tv_entries],
                        series_total_resolver=series_total_resolver, path_prefixes=path_prefixes)
                except Exception as exc:
                    statuses = {}
                    _app()._append_drama_calendar_log([
                        f"[{_app().time.strftime('%Y-%m-%d %H:%M:%S')}] [ERROR] [EMBY-STATUS] 剧集批量解析异常: {exc!r}"])
                filtered_notes = []
                for item, key, cache_key in tv_entries:
                    status = statuses.get(key) or {'state': 'unknown', 'label': 'Emby 状态未知', 'episodes': [], 'count': 0}
                    _cache_status(cache_key, status, item=item)
                    if status.get('filtered_by_path'):
                        filtered_notes.append(f"{item.get('title') or key}(过滤{status['filtered_by_path']}集)")
                    if status.get('gap_suspect'):
                        # 集号中间有空洞（如 1..6,9..20 缺 7/8）：多半是 strm 重命名窗口
                        # 瞬时漏集，短延时复核一次把漏集兜回来。
                        _app()._schedule_gap_recheck(base_url, api_key, user_id_cfg, item, key, cache_key,
                                              tmdb_api_key, tmdb_language)
                if filtered_notes:
                    _app()._append_drama_calendar_log([
                        f"[{_app().time.strftime('%Y-%m-%d %H:%M:%S')}] [INFO] [EMBY-STATUS] 路径白名单过滤了部分分集: {'、'.join(filtered_notes[:12])}"])
                _app()._append_drama_calendar_log([
                    f"[{_app().time.strftime('%Y-%m-%d %H:%M:%S')}] [INFO] [EMBY-STATUS] 剧集批完成 {len(statuses)} 条，耗时 {_app().time.time()-started_at:.1f}s"])
                try:
                    _app()._mark_finished_for_emby_complete(tv_entries, statuses, tmdb_api_key, tmdb_language)
                except Exception:
                    pass
            # 电影整批一次调用：内部大页全量扫一次本地匹配（约一分钟），扫失败自动退逐条定向兜底。
            if movie_entries:
                try:
                    mstatuses = _app().drama_subscriptions.emby_library_status_bulk(
                        _app()._emby_request_json, base_url, api_key, user_id, [e[0] for e in movie_entries],
                        path_prefixes=path_prefixes)
                except Exception as exc:
                    mstatuses = {}
                    _app()._append_drama_calendar_log([
                        f"[{_app().time.strftime('%Y-%m-%d %H:%M:%S')}] [ERROR] [EMBY-STATUS] 电影批量解析异常: {exc!r}"])
                for item, key, cache_key in movie_entries:
                    status = mstatuses.get(key) or {'state': 'unknown', 'label': 'Emby 状态未知', 'episodes': [], 'count': 0}
                    _cache_status(cache_key, status, item=item)
                _app()._append_drama_calendar_log([
                    f"[{_app().time.strftime('%Y-%m-%d %H:%M:%S')}] [INFO] [EMBY-STATUS] 电影批完成 {len(movie_entries)} 条，耗时 {_app().time.time()-started_at:.1f}s"])
                try:
                    _movie_cfg = _app().load_config()
                    _movie_days = _app()._drama_cfg_int(
                        (_movie_cfg.get('drama_calendar') or {}),
                        'movie_finish_after_days',
                        14,
                        min_value=0,
                    )
                except Exception:
                    _movie_days = 14
                try:
                    _app()._mark_finished_for_emby_movie_aged(movie_entries, mstatuses, days=_movie_days)
                except Exception:
                    pass
            _app()._append_drama_calendar_log([
                f"[{_app().time.strftime('%Y-%m-%d %H:%M:%S')}] [INFO] [EMBY-STATUS] 批量解析完成 共{len(entries)}条，总耗时 {_app().time.time()-started_at:.1f}s"])
        except Exception as exc:
            _app()._append_drama_calendar_log([
                f"[{_app().time.strftime('%Y-%m-%d %H:%M:%S')}] [ERROR] [EMBY-STATUS] 批量解析失败: {exc!r}"])
            for item, _key, cache_key in entries:
                _cache_status(cache_key, {'state': 'unknown', 'label': 'Emby 暂时无法连接', 'episodes': [], 'count': 0}, item=item)
        finally:
            try:
                _app()._save_drama_poster_disk_cache(force=True)
            except Exception:
                pass
            with _app()._EMBY_STATUS_PREFETCH_LOCK:
                for cache_key in cache_keys:
                    _app()._EMBY_STATUS_PREFETCH_PENDING.discard(cache_key)
            try:
                _app()._EMBY_STATUS_PREFETCH_QUEUE.task_done()
            except Exception:
                pass


def _poster_cache_key_str(key) -> str:
    try:
        return json.dumps(list(key), ensure_ascii=False, separators=(',', ':'))
    except Exception:
        return repr(key)


def _drama_library_keys_for_emby_items(emby_items, *, series_meta_resolver=None):
    """把 Emby 新入库条目映射到追剧名单条目的角标缓存键（library_key）。

    电影/剧集级条目可按自身 TMDB ID 精确匹配；单集（Episode）的 ProviderIds.Tmdb 是集级 ID，
    优先用 SeriesName 归一化对名单标题/别名；若未命中且带 SeriesId，可通过 series_meta_resolver
    查回父 Series 的 ProviderIds.Tmdb / Name / OriginalTitle 再二次匹配。
    """
    try:
        library_data = _app().drama_library.load_library(_app().DRAMA_LIBRARY_FILE)
        # 完结条目仍在保留期内展示（带完结保留角标），新入库事件同样需要靶向刷新其角标
        entries = _app().drama_library.active_items(library_data, include_finished=True)
    except Exception:
        return set()
    by_tmdb = {}
    by_norm = {'tv': {}, 'movie': {}}
    for it in entries:
        kind = it.get('media_type') or ('movie' if it.get('category') == 'movie' else 'tv')
        if kind not in ('tv', 'movie'):
            continue
        key = _app().drama_subscriptions.library_key({
            'media_type': kind, 'tmdb_id': it.get('tmdbid') or 0, 'season': 0, 'title': it.get('title')})
        tid = _app().drama_subscriptions.positive_int(it.get('tmdbid'))
        if tid:
            by_tmdb[(kind, tid)] = key
        for name in [it.get('title')] + list(it.get('aliases') or []):
            norm = _app().drama_subscriptions._norm(name)
            if norm:
                by_norm[kind][norm] = key

    def _entry_tmdb(item_dict):
        return _app().drama_subscriptions._entry_tmdb_id(item_dict)

    targets = set()
    unmatched_series_ids = []
    seen_series_ids = set()
    for item in emby_items:
        if not isinstance(item, dict):
            continue
        etype = str(item.get('Type') or '')
        if etype == 'Movie':
            kind, title = 'movie', item.get('Name')
            tid = _entry_tmdb(item)
        elif etype == 'Series':
            kind, title = 'tv', item.get('Name')
            tid = _entry_tmdb(item)
        elif etype == 'Episode':
            kind, title, tid = 'tv', item.get('SeriesName') or item.get('Name'), 0
        else:
            continue
        if tid and (kind, tid) in by_tmdb:
            targets.add(by_tmdb[(kind, tid)])
            continue
        norm = _app().drama_subscriptions._norm(title)
        if norm and norm in by_norm[kind]:
            targets.add(by_norm[kind][norm])
            continue
        if etype == 'Episode' and series_meta_resolver:
            sid = str(item.get('SeriesId') or '').strip()
            if sid and sid not in seen_series_ids:
                seen_series_ids.add(sid)
                unmatched_series_ids.append(sid)

    if unmatched_series_ids and series_meta_resolver:
        try:
            meta_map = series_meta_resolver(unmatched_series_ids) or {}
        except Exception:
            meta_map = {}
        for sid in unmatched_series_ids:
            series = meta_map.get(sid)
            if not isinstance(series, dict):
                continue
            tid = _entry_tmdb(series)
            if tid and ('tv', tid) in by_tmdb:
                targets.add(by_tmdb[('tv', tid)])
                continue
            for name in (series.get('Name'), series.get('OriginalTitle')):
                norm = _app().drama_subscriptions._norm(name)
                if norm and norm in by_norm['tv']:
                    targets.add(by_norm['tv'][norm])
                    break
    return targets


def _drama_library_items_by_library_key():
    """追剧名单条目按角标缓存键（library_key）索引，供靶向重查还原查询参数。

    完结条目在保留期内仍展示集数角标（完结保留 N 天 + Emby N/M），必须包含；
    否则「写入时即被判完结」的条目永远进不了角标刷新队列、页面永远 unknown。
    """
    try:
        library_data = _app().drama_library.load_library(_app().DRAMA_LIBRARY_FILE)
        entries = _app().drama_library.active_items(library_data, include_finished=True)
    except Exception:
        return {}
    items_by_key = {}
    for it in entries:
        kind = it.get('media_type') or ('movie' if it.get('category') == 'movie' else 'tv')
        if kind not in ('tv', 'movie'):
            continue
        key = _app().drama_subscriptions.library_key({
            'media_type': kind, 'tmdb_id': it.get('tmdbid') or 0, 'season': 0, 'title': it.get('title')})
        items_by_key[key] = {
            'media_type': kind,
            'tmdb_id': _app().drama_subscriptions.positive_int(it.get('tmdbid')),
            'season': 0,
            'total_episode': 0,
            'title': it.get('title') or '',
            'aliases': list(it.get('aliases') or []),
        }
    return items_by_key


def _invalidate_emby_library_status_cache(new_emby_items=None):
    """Emby 侦测到新入库条目时调用：靶向把命中的角标缓存标记为过期（stale）并后台重查。

     stale-while-revalidate：旧值继续展示（页面不再闪「查询中」），后台批查到新结果后覆盖。
    新入库不在追剧名单则完全不动；传 None 表示全量标记（保留给手动场景）。
    """
    try:
        _app()._load_drama_poster_disk_cache()
        config = _app().load_config()
        emby_cfg = (config.get('drama_calendar') or {}).get('emby_gap_fill') or {}
        base_url = str(emby_cfg.get('base_url') or '').strip().rstrip('/')
        api_key = str(emby_cfg.get('api_key') or '').strip()

        def _resolve_series_meta(series_ids):
            if not base_url or not api_key or not series_ids:
                return {}
            ok, payload, _err = _app()._emby_request_json(
                base_url,
                api_key,
                '/Items',
                params={
                    'Ids': ','.join(str(sid) for sid in series_ids[:50]),
                    'Fields': 'ProviderIds,Name,OriginalTitle',
                },
                timeout=12,
            )
            if not ok or not isinstance(payload, dict):
                return {}
            return {
                str(entry.get('Id') or '').strip(): entry
                for entry in (payload.get('Items') or [])
                if isinstance(entry, dict) and str(entry.get('Id') or '').strip()
            }

        target_keys = None
        if new_emby_items is not None:
            try:
                target_keys = _app()._drama_library_keys_for_emby_items(
                    new_emby_items,
                    series_meta_resolver=(_resolve_series_meta if base_url and api_key else None),
                )
            except TypeError:
                # 兼容仅接受单参数的测试 mock/override。
                target_keys = _app()._drama_library_keys_for_emby_items(new_emby_items)
            if not target_keys:
                return  # 新入库条目均不在追剧名单
        with _app()._DRAMA_SUBSCRIPTIONS_CACHE_LOCK:
            stale = [k for k in _app()._DRAMA_SUBSCRIPTIONS_CACHE
                     if isinstance(k, tuple) and len(k) >= 3 and k[0] == 'emby-library'
                     and (target_keys is None or k[2] in target_keys)]
            for k in stale:
                entry = _app()._DRAMA_SUBSCRIPTIONS_CACHE.get(k)
                if isinstance(entry, dict):
                    entry['stale'] = True
        if not stale:
            return
        _app()._mark_drama_status_cache_dirty()
        scope = '靶向' if target_keys is not None else '全量'
        _app()._append_drama_calendar_log([
            f"[{_app().time.strftime('%Y-%m-%d %H:%M:%S')}] [INFO] [EMBY-STATUS] 检测到 Emby 新入库，{scope}标记 {len(stale)} 条角标缓存待重查（旧值继续展示）"])
        # 立即后台重查：在播剧每天来新集时角标静默更新，不再出现「查询中」空窗
        try:
            if not base_url or not api_key:
                return
            signature = hashlib.sha256(json.dumps([base_url, api_key, emby_cfg.get('user_id'), emby_cfg.get('path_prefixes') or '']).encode()).hexdigest()
            items_by_key = _app()._drama_library_items_by_library_key()
            refresh_entries = []
            for k in stale:
                if k[1] != signature:
                    continue
                item = items_by_key.get(k[2])
                if item:
                    refresh_entries.append((item, k[2], k))
            if refresh_entries:
                _drama_cfg = config.get('drama_calendar') or {}
                _app()._queue_emby_status_prefetch(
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
        config = _app().load_config()
        emby_cfg = (config.get('drama_calendar') or {}).get('emby_gap_fill') or {}
        base_url = str(emby_cfg.get('base_url') or '').strip().rstrip('/')
        api_key = str(emby_cfg.get('api_key') or '').strip()
        if not base_url or not api_key:
            return 0
        signature = hashlib.sha256(json.dumps([base_url, api_key, emby_cfg.get('user_id'), emby_cfg.get('path_prefixes') or '']).encode()).hexdigest()
        _app()._load_drama_poster_disk_cache()
        items_by_key = _app()._drama_library_items_by_library_key()
        if not items_by_key:
            return 0
        entries = [(item, key, ('emby-library', signature, key))
                   for key, item in items_by_key.items()]
        _drama_cfg = config.get('drama_calendar') or {}
        queued = _app()._queue_emby_status_prefetch(
            base_url, api_key, str(emby_cfg.get('user_id') or ''), entries, force=force,
            tmdb_api_key=str(_drama_cfg.get('tmdb_api_key') or os.environ.get('TMDB_API_KEY') or '').strip(),
            tmdb_language=str(_drama_cfg.get('tmdb_language') or 'zh-CN'))
        if queued:
            _app()._append_drama_calendar_log([
                f"[{_app().time.strftime('%Y-%m-%d %H:%M:%S')}] [INFO] [EMBY-STATUS] 调度后全量角标刷新已入队 {len(entries)} 条"])
            return len(entries)
        return 0
    except Exception:
        return 0


__all__ = [
    "_build_tmdb_query_candidates",
    "_compact_tmdb_tv_detail",
    "_compact_tmdb_tv_season_detail",
    "_drama_library_items_by_library_key",
    "_drama_library_keys_for_emby_items",
    "_drama_series_total_resolver",
    "_emby_status_prefetch_worker",
    "_invalidate_emby_library_status_cache",
    "_load_tmdb_tv_detail_disk_cache",
    "_save_tmdb_tv_detail_disk_cache",
    "_mark_finished_for_emby_complete",
    "_mark_finished_for_emby_movie_aged",
    "_merge_tmdb_ids",
    "_moviepilot_subscription_cards_cached",
    "_parse_tmdb_date",
    "_poster_cache_key_str",
    "_queue_emby_badge_refresh_all",
    "_schedule_gap_recheck",
    "_tmdb_airing_facts",
    "_tmdb_expected_episode_count_for_season",
    "_tmdb_fetch_tv_detail",
    "_tmdb_fetch_tv_season_detail",
    "_tmdb_search_ids",
]
