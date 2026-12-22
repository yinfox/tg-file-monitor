"""Emby duplicate scan, background worker, and version cleanup service.

Extracted from ``app/app.py`` while preserving full symbol compatibility via
re-exports in ``app/app.py``.
"""

from __future__ import annotations

import copy
import datetime
import hashlib
import json
import logging
import os
import re
import sys
import threading
import time
from typing import Optional
from urllib.parse import urlencode

from flask import flash, jsonify, redirect, request, url_for


def _app():
    mod = sys.modules.get("app.app")
    if mod is None:
        import app.app as mod
    return mod


def _normalize_emby_duplicate_year(raw) -> str:
    text = str(raw or "").strip()
    if not text:
        return ""
    try:
        year = int(text)
    except Exception:
        return ""
    current_year = datetime.datetime.now().year + 1
    if year < 1900 or year > current_year:
        return ""
    return str(year)


def _emby_duplicate_year_options(selected_year: str = "", groups: Optional[list] = None) -> list:
    now_year = datetime.datetime.now().year
    years = set(range(now_year + 1, now_year - 41, -1))
    if selected_year:
        try:
            years.add(int(selected_year))
        except Exception:
            pass
    for group in groups or []:
        try:
            year = int(str((group or {}).get("year") or "").strip())
        except Exception:
            continue
        if 1900 <= year <= now_year + 1:
            years.add(year)
    return [str(year) for year in sorted(years, reverse=True)]


def _parse_emby_duplicate_excluded_years(raw) -> list:
    if isinstance(raw, (list, tuple, set)):
        tokens = [str(item or "") for item in raw]
    else:
        tokens = re.split(r"[\s,;，；]+", str(raw or ""))
    years = []
    seen = set()
    for token in tokens:
        year = _normalize_emby_duplicate_year(token)
        if not year or year in seen:
            continue
        seen.add(year)
        years.append(year)
    return years


def _emby_duplicate_year_filter_from_request_args() -> dict:
    mode = str(request.args.get("year_mode") or "").strip().lower()
    legacy_year = _normalize_emby_duplicate_year(request.args.get("year"))
    if legacy_year and not mode:
        mode = "exact"
    if mode not in ("exact", "range", "exclude"):
        mode = ""
    year = _normalize_emby_duplicate_year(request.args.get("year"))
    year_from = _normalize_emby_duplicate_year(request.args.get("year_from"))
    year_to = _normalize_emby_duplicate_year(request.args.get("year_to"))
    excluded_years = _parse_emby_duplicate_excluded_years(request.args.get("exclude_years"))
    if mode == "range" and year_from and year_to and int(year_from) > int(year_to):
        year_from, year_to = year_to, year_from
    return {
        "mode": mode,
        "year": year,
        "year_from": year_from,
        "year_to": year_to,
        "exclude_years": excluded_years,
        "exclude_years_text": ",".join(excluded_years),
    }


def _emby_duplicate_year_filter_from_form() -> dict:
    mode = str(request.form.get("duplicate_year_mode") or "").strip().lower()
    if mode not in ("exact", "range", "exclude"):
        mode = ""
    year = _normalize_emby_duplicate_year(request.form.get("duplicate_year"))
    year_from = _normalize_emby_duplicate_year(request.form.get("duplicate_year_from"))
    year_to = _normalize_emby_duplicate_year(request.form.get("duplicate_year_to"))
    excluded_years = _parse_emby_duplicate_excluded_years(request.form.get("duplicate_exclude_years"))
    if mode == "range" and year_from and year_to and int(year_from) > int(year_to):
        year_from, year_to = year_to, year_from
    return {
        "mode": mode,
        "year": year,
        "year_from": year_from,
        "year_to": year_to,
        "exclude_years": excluded_years,
        "exclude_years_text": ",".join(excluded_years),
    }


def _emby_duplicate_year_filter_label(year_filter: dict) -> str:
    filt = year_filter if isinstance(year_filter, dict) else {}
    mode = str(filt.get("mode") or "")
    if mode == "exact" and filt.get("year"):
        return f"{filt.get('year')} 年"
    if mode == "range" and (filt.get("year_from") or filt.get("year_to")):
        start = filt.get("year_from") or "1900"
        end = filt.get("year_to") or str(datetime.datetime.now().year + 1)
        return f"{start}-{end} 年"
    if mode == "exclude" and filt.get("exclude_years"):
        return "排除 " + "、".join(filt.get("exclude_years") or [])
    return ""


def _filter_emby_duplicate_groups_by_year(groups: list, year_filter: dict) -> list:
    filt = year_filter if isinstance(year_filter, dict) else {}
    mode = str(filt.get("mode") or "")
    if not mode:
        return groups or []
    exact_year = _normalize_emby_duplicate_year(filt.get("year"))
    year_from = _normalize_emby_duplicate_year(filt.get("year_from"))
    year_to = _normalize_emby_duplicate_year(filt.get("year_to"))
    excluded = set(_parse_emby_duplicate_excluded_years(filt.get("exclude_years")))
    if mode == "exact" and not exact_year:
        return groups or []
    if mode == "range" and not year_from and not year_to:
        return groups or []
    if mode == "exclude" and not excluded:
        return groups or []

    def _keep(group: dict) -> bool:
        year_text = str((group or {}).get("year") or "").strip()
        year = _normalize_emby_duplicate_year(year_text)
        if not year:
            return mode == "exclude"
        year_num = int(year)
        if mode == "exact":
            return year == exact_year
        if mode == "range":
            if year_from and year_num < int(year_from):
                return False
            if year_to and year_num > int(year_to):
                return False
            return True
        if mode == "exclude":
            return year not in excluded
        return True

    return [
        group for group in (groups or [])
        if _keep(group)
    ]


def _emby_item_year_text(item: dict) -> str:
    if not isinstance(item, dict):
        return ""
    year = _normalize_emby_duplicate_year(item.get("ProductionYear"))
    if year:
        return year
    premiere = str(item.get("PremiereDate") or "").strip()
    match = re.match(r"^((?:19|20)\d{2})", premiere)
    return _normalize_emby_duplicate_year(match.group(1)) if match else ""


def _emby_path_year_text(path: str) -> str:
    text = str(path or "").strip()
    if not text:
        return ""
    matches = re.findall(r"[\(\[\{（【]\s*((?:19|20)\d{2})\s*[\)\]\}）】]", text)
    for year in matches:
        normalized = _normalize_emby_duplicate_year(year)
        if normalized:
            return normalized
    return ""


def _emby_item_display_year_text(item: dict) -> str:
    if not isinstance(item, dict):
        return ""
    item_type = str(item.get("Type") or "").strip().lower()
    if item_type == "episode":
        for path in _app()._emby_media_source_paths(item) + [str(item.get("Path") or "").strip()]:
            year = _emby_path_year_text(path)
            if year:
                return year
    return _emby_item_year_text(item)


def _emby_episode_group_meta_from_path(item: dict) -> Optional[dict]:
    if not isinstance(item, dict):
        return None
    item_type = str(item.get("Type") or "").strip().lower()
    if item_type != "episode":
        return None
    paths = _app()._emby_media_source_paths(item) + [str(item.get("Path") or "").strip()]
    for raw_path in paths:
        path = str(raw_path or "").strip().replace("\\", "/")
        if not path:
            continue
        season_match = re.search(r"/Season\s*(\d{1,3})(?:/|$)", path, flags=re.IGNORECASE)
        episode_match = re.search(r"S(\d{1,3})E\d{1,4}", path, flags=re.IGNORECASE)
        season = 0
        if season_match:
            season = _app()._coerce_season_int(season_match.group(1)) or 0
        elif episode_match:
            season = _app()._coerce_season_int(episode_match.group(1)) or 0
        if season <= 0:
            continue
        before_season = path[:season_match.start()] if season_match else path.rsplit("/", 1)[0]
        series_folder = before_season.rstrip("/").rsplit("/", 1)[-1].strip()
        series_name = re.sub(r"\s*[\(\[\{（【]\s*(?:19|20)\d{2}.*$", "", series_folder).strip() or series_folder
        series_key = _app()._normalize_title_for_match(series_folder or series_name)
        if not series_key:
            continue
        return {
            "key": f"episode-season:path:{series_key}:s{season:02d}",
            "title": f"{series_name or '未命名剧集'} S{season:02d}",
            "type": "Season",
            "season": season,
            "series_name": series_name,
        }
    return None


def _emby_episode_year_filter_key(item: dict) -> str:
    group_meta = _emby_episode_group_meta(item)
    if group_meta:
        return str(group_meta.get("key") or "").strip()
    path_meta = _emby_episode_group_meta_from_path(item)
    if path_meta:
        return str(path_meta.get("key") or "").strip()
    return ""


def _filter_emby_items_by_year(items: list, year_filter: dict) -> list:
    filt = year_filter if isinstance(year_filter, dict) else {}
    mode = str(filt.get("mode") or "")
    if not mode:
        return items or []
    groups = []
    by_key = {}
    for idx, item in enumerate(items or []):
        if not isinstance(item, dict):
            continue
        key = str(item.get("Id") or idx)
        display_year = _emby_item_display_year_text(item)
        raw_year = _emby_item_year_text(item)
        if str(item.get("Type") or "").strip().lower() == "episode" and display_year and raw_year and display_year != raw_year:
            kept_primary = bool(_filter_emby_duplicate_groups_by_year([{"key": key, "year": display_year}], filt))
            kept_secondary = bool(_filter_emby_duplicate_groups_by_year([{"key": key, "year": raw_year}], filt))
            group = {"key": key, "year": display_year if kept_primary else (raw_year if kept_secondary else display_year)}
        else:
            group = {"key": key, "year": display_year or raw_year}
        groups.append(group)
        by_key[key] = item
    kept_keys = {str(group.get("key") or "") for group in _filter_emby_duplicate_groups_by_year(groups, filt)}
    if mode in ("exact", "range"):
        kept_episode_groups = {
            _emby_episode_year_filter_key(by_key.get(key) or {})
            for key in kept_keys
            if _emby_episode_year_filter_key(by_key.get(key) or {})
        }
        if kept_episode_groups:
            for item in items or []:
                item_id = str((item or {}).get("Id") or "").strip()
                episode_key = _emby_episode_year_filter_key(item)
                if item_id and episode_key in kept_episode_groups:
                    kept_keys.add(item_id)
    return [item for item in (items or []) if isinstance(item, dict) and str(item.get("Id") or "") in kept_keys]


def _normalize_emby_organize_filter(raw: Optional[dict]) -> dict:
    raw = raw if isinstance(raw, dict) else {}

    def _to_int(value) -> int:
        try:
            return max(0, int(float(str(value or "").strip())))
        except Exception:
            return 0

    def _to_float(value) -> float:
        try:
            return max(0.0, float(str(value or "").strip()))
        except Exception:
            return 0.0

    def _clean_list(values) -> list:
        result = []
        for value in values or []:
            text = str(value or "").strip()
            if text:
                result.append(text)
        return result

    return {
        "sources": _clean_list(raw.get("sources") or raw.get("source_paths") or []),
        "features": _clean_list(raw.get("features") or []),
        "min_height": _to_int(raw.get("min_height")),
        "max_height": _to_int(raw.get("max_height")),
        "min_size_gb": _to_float(raw.get("min_size_gb")),
        "max_size_gb": _to_float(raw.get("max_size_gb")),
        "max_bitrate_mbps": _to_float(raw.get("max_bitrate_mbps")),
        "video_codec": str(raw.get("video_codec") or "").strip().lower(),
        "audio_codec": str(raw.get("audio_codec") or "").strip().lower(),
        "container": str(raw.get("container") or "").strip().lower().lstrip("."),
        "max_rating": min(10.0, _to_float(raw.get("max_rating") or 6.0)),
        "include_unrated": bool(raw.get("include_unrated")),
    }


def _emby_organize_filter_from_form() -> dict:
    return _normalize_emby_organize_filter({
        "sources": request.form.getlist("organize_source"),
        "features": request.form.getlist("organize_feature"),
        "min_height": request.form.get("organize_min_height"),
        "max_height": request.form.get("organize_max_height"),
        "min_size_gb": request.form.get("organize_min_size_gb"),
        "max_size_gb": request.form.get("organize_max_size_gb"),
        "max_bitrate_mbps": request.form.get("organize_max_bitrate_mbps"),
        "video_codec": request.form.get("organize_video_codec"),
        "audio_codec": request.form.get("organize_audio_codec"),
        "container": request.form.get("organize_container"),
        "max_rating": request.form.get("max_rating"),
        "include_unrated": request.form.get("include_unrated") == "on",
    })


def _emby_organize_filter_from_request_args() -> dict:
    return _normalize_emby_organize_filter({
        "sources": request.args.getlist("organize_source"),
        "features": request.args.getlist("organize_feature"),
        "min_height": request.args.get("organize_min_height"),
        "max_height": request.args.get("organize_max_height"),
        "min_size_gb": request.args.get("organize_min_size_gb"),
        "max_size_gb": request.args.get("organize_max_size_gb"),
        "max_bitrate_mbps": request.args.get("organize_max_bitrate_mbps"),
        "video_codec": request.args.get("organize_video_codec"),
        "audio_codec": request.args.get("organize_audio_codec"),
        "container": request.args.get("organize_container"),
        "max_rating": request.args.get("max_rating"),
        "include_unrated": request.args.get("include_unrated") in ("1", "true", "on"),
    })


def _emby_organize_filter_active(filt: Optional[dict]) -> bool:
    filt = _normalize_emby_organize_filter(filt)
    return any([
        filt.get("sources"),
        filt.get("features"),
        filt.get("min_height"),
        filt.get("max_height"),
        filt.get("min_size_gb"),
        filt.get("max_size_gb"),
        filt.get("max_bitrate_mbps"),
        filt.get("video_codec"),
        filt.get("audio_codec"),
        filt.get("container"),
    ])


def _emby_duplicate_scan_query(active_tab: str, selected_library_ids: list, year_filter: Optional[dict] = None, organize_filter: Optional[dict] = None) -> list:
    active_tab = str(active_tab or "duplicates").strip()
    if active_tab not in ("duplicates", "organize", "low_rating"):
        active_tab = "duplicates"
    query = [("tab", active_tab), ("scan", "duplicates")]
    query.extend(("library_id", library_id) for library_id in (selected_library_ids or []))
    filt = year_filter if isinstance(year_filter, dict) else {}
    mode = str(filt.get("mode") or "")
    if mode:
        query.append(("year_mode", mode))
    if _normalize_emby_duplicate_year(filt.get("year")):
        query.append(("year", _normalize_emby_duplicate_year(filt.get("year"))))
    if _normalize_emby_duplicate_year(filt.get("year_from")):
        query.append(("year_from", _normalize_emby_duplicate_year(filt.get("year_from"))))
    if _normalize_emby_duplicate_year(filt.get("year_to")):
        query.append(("year_to", _normalize_emby_duplicate_year(filt.get("year_to"))))
    excluded_text = str(filt.get("exclude_years_text") or ",".join(filt.get("exclude_years") or [])).strip()
    if excluded_text:
        query.append(("exclude_years", excluded_text))
    if active_tab == "organize":
        org = _normalize_emby_organize_filter(organize_filter)
        for source in org.get("sources") or []:
            query.append(("organize_source", source))
        for feature in org.get("features") or []:
            query.append(("organize_feature", feature))
        for key, query_key in (
            ("min_height", "organize_min_height"),
            ("max_height", "organize_max_height"),
            ("min_size_gb", "organize_min_size_gb"),
            ("max_size_gb", "organize_max_size_gb"),
            ("max_bitrate_mbps", "organize_max_bitrate_mbps"),
            ("video_codec", "organize_video_codec"),
            ("audio_codec", "organize_audio_codec"),
            ("container", "organize_container"),
        ):
            value = org.get(key)
            if value:
                query.append((query_key, str(value)))
    elif active_tab == "low_rating":
        rating_filter = _normalize_emby_organize_filter(organize_filter)
        query.append(("max_rating", str(rating_filter.get("max_rating") or 6.0)))
        if rating_filter.get("include_unrated"):
            query.append(("include_unrated", "1"))
    return query


def _emby_redirect_to_duplicate_scan(selected_library_ids: list, year_filter: Optional[dict] = None, organize_filter: Optional[dict] = None):
    active_tab = str(request.form.get("tab") or request.args.get("tab") or "duplicates").strip()
    query = _emby_duplicate_scan_query(active_tab, selected_library_ids, year_filter, organize_filter)
    return redirect(f"{url_for('emby_manage')}?{urlencode(query)}")


def _emby_duplicate_scan_key(active_tab: str, selected_library_ids: list, year_filter: Optional[dict], organize_filter: Optional[dict] = None) -> str:
    filt = year_filter if isinstance(year_filter, dict) else {}
    payload = {
        "tab": str(active_tab or "duplicates").strip(),
        "library_ids": [str(v or "").strip() for v in (selected_library_ids or []) if str(v or "").strip()],
        "year_filter": {
            "mode": str(filt.get("mode") or ""),
            "year": _normalize_emby_duplicate_year(filt.get("year")),
            "year_from": _normalize_emby_duplicate_year(filt.get("year_from")),
            "year_to": _normalize_emby_duplicate_year(filt.get("year_to")),
            "exclude_years": _parse_emby_duplicate_excluded_years(filt.get("exclude_years") or filt.get("exclude_years_text")),
        },
        "organize_filter": _normalize_emby_organize_filter(organize_filter) if str(active_tab or "").strip() in ("organize", "low_rating") else {},
    }
    return hashlib.sha1(json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest()


_EMBY_DUPLICATE_SCAN_STATE_CACHE: dict = {
    "path": "",
    "mtime_ns": 0,
    "size": -1,
    "state": None,
}


def _load_emby_duplicate_scan_state() -> dict:
    if not os.path.exists(_app().EMBY_DUPLICATE_SCAN_STATE_FILE):
        return {}
    try:
        with open(_app().EMBY_DUPLICATE_SCAN_STATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _load_emby_duplicate_scan_state_cached() -> dict:
    """Read duplicate scan state with an (path, mtime_ns, size) cache. Callers must treat the return value as read-only."""
    state_file = _app().EMBY_DUPLICATE_SCAN_STATE_FILE
    with _app()._EMBY_DUPLICATE_SCAN_LOCK:
        try:
            st = os.stat(state_file)
        except OSError:
            _EMBY_DUPLICATE_SCAN_STATE_CACHE.update(path="", mtime_ns=0, size=-1, state=None)
            return {}
        if (
            _EMBY_DUPLICATE_SCAN_STATE_CACHE.get("path") == state_file
            and _EMBY_DUPLICATE_SCAN_STATE_CACHE.get("mtime_ns") == st.st_mtime_ns
            and _EMBY_DUPLICATE_SCAN_STATE_CACHE.get("size") == st.st_size
            and isinstance(_EMBY_DUPLICATE_SCAN_STATE_CACHE.get("state"), dict)
        ):
            return _EMBY_DUPLICATE_SCAN_STATE_CACHE["state"]
        data = _load_emby_duplicate_scan_state()
        _EMBY_DUPLICATE_SCAN_STATE_CACHE.update(
            path=state_file,
            mtime_ns=st.st_mtime_ns,
            size=st.st_size,
            state=data,
        )
        return data


def _save_emby_duplicate_scan_state(state: dict) -> None:
    payload = state if isinstance(state, dict) else {}
    state_file = _app().EMBY_DUPLICATE_SCAN_STATE_FILE
    try:
        _app()._atomic_write_json(state_file, payload, indent=None)
        try:
            st = os.stat(state_file)
            _EMBY_DUPLICATE_SCAN_STATE_CACHE.update(
                path=state_file,
                mtime_ns=st.st_mtime_ns,
                size=st.st_size,
                state=payload,
            )
        except OSError:
            _EMBY_DUPLICATE_SCAN_STATE_CACHE.update(path="", mtime_ns=0, size=-1, state=None)
    except Exception as exc:
        _app().app.logger.warning("[EmbyDupScan] 保存重复扫描状态失败: %s", exc)


def _emby_duplicate_scan_process_alive(pid) -> bool:
    try:
        pid_int = int(pid or 0)
    except Exception:
        return False
    if pid_int <= 0:
        return False
    try:
        os.kill(pid_int, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except Exception:
        return False


def _emby_duplicate_scan_thread_alive_for_state(state: dict) -> bool:
    if not isinstance(state, dict) or state.get("status") != "running":
        return False
    try:
        pid_int = int(state.get("pid") or 0)
    except Exception:
        pid_int = 0
    if pid_int == os.getpid():
        return bool(_app()._EMBY_DUPLICATE_SCAN_THREAD and _app()._EMBY_DUPLICATE_SCAN_THREAD.is_alive())
    if pid_int > 0:
        return _emby_duplicate_scan_process_alive(pid_int)
    try:
        updated_at = float(state.get("updated_at") or state.get("started_at") or 0)
    except Exception:
        updated_at = 0
    return updated_at > 0 and (time.time() - updated_at) < 15 * 60


def _update_emby_duplicate_scan_progress(scan_key: str, message: str, scanned_count: int = 0) -> None:
    if not scan_key:
        return
    with _app()._EMBY_DUPLICATE_SCAN_LOCK:
        state = _load_emby_duplicate_scan_state()
        if str(state.get("key") or "") != scan_key or state.get("status") != "running":
            return
        state["message"] = message
        if scanned_count:
            state["scanned_count"] = int(scanned_count)
        state["updated_at"] = time.time()
        _save_emby_duplicate_scan_state(state)


_EMBY_DUPLICATE_STOP_CHECK_TS = 0.0
_EMBY_DUPLICATE_STOP_CHECK_LOCK = threading.Lock()


def _emby_duplicate_scan_stop_requested(scan_key: str) -> bool:
    global _EMBY_DUPLICATE_STOP_CHECK_TS
    if _app()._EMBY_DUPLICATE_SCAN_STOP_EVENT.is_set():
        return True
    if not scan_key:
        return False
    now_ts = time.monotonic()
    with _EMBY_DUPLICATE_STOP_CHECK_LOCK:
        if (now_ts - _EMBY_DUPLICATE_STOP_CHECK_TS) < 1.0:
            return False
        _EMBY_DUPLICATE_STOP_CHECK_TS = now_ts
    try:
        state = _load_emby_duplicate_scan_state_cached()
        return str(state.get("key") or "") == scan_key and bool(state.get("stop_requested"))
    except Exception:
        return False


def _raise_if_emby_duplicate_scan_cancelled(scan_key: str) -> None:
    if _emby_duplicate_scan_stop_requested(scan_key):
        raise _app().EmbyTaskCancelled("用户已停止 Emby 扫描")


def _stop_emby_duplicate_scan(scan_key: str = "") -> bool:
    stopped = False
    with _app()._EMBY_DUPLICATE_SCAN_LOCK:
        state = _load_emby_duplicate_scan_state()
        if state.get("status") == "running" and (not scan_key or str(state.get("key") or "") == scan_key):
            _app()._EMBY_DUPLICATE_SCAN_STOP_EVENT.set()
            state["stop_requested"] = True
            state["message"] = "正在停止扫描，当前请求完成后会退出..."
            state["updated_at"] = time.time()
            _save_emby_duplicate_scan_state(state)
            stopped = True
    if not stopped:
        _app()._EMBY_DUPLICATE_SCAN_STOP_EVENT.clear()
    if stopped:
        _app()._append_emby_manage_log([
            _app()._emby_manage_log_line("WARN", "scan", "用户请求停止 Emby 扫描")
        ])
    return stopped


def _get_matching_emby_duplicate_scan_state(active_tab: str, selected_library_ids: list, year_filter: Optional[dict], organize_filter: Optional[dict] = None) -> dict:
    wanted_key = _emby_duplicate_scan_key(active_tab, selected_library_ids, year_filter, organize_filter)
    with _app()._EMBY_DUPLICATE_SCAN_LOCK:
        state = _load_emby_duplicate_scan_state()
        if (
            str(state.get("key") or "") == wanted_key
            and state.get("status") == "running"
            and not _emby_duplicate_scan_thread_alive_for_state(state)
        ):
            state["status"] = "error"
            state["message"] = "上一次扫描已中断，请重新扫描。"
            state["error"] = "后台扫描进程已不存在"
            state["finished_at"] = time.time()
            state["updated_at"] = time.time()
            _save_emby_duplicate_scan_state(state)
    if str(state.get("key") or "") != wanted_key:
        return {"status": "idle", "matches": False}
    state["matches"] = True
    return state


def _get_matching_emby_duplicate_scan_state_readonly(active_tab: str, selected_library_ids: list, year_filter: Optional[dict], organize_filter: Optional[dict] = None) -> dict:
    wanted_key = _emby_duplicate_scan_key(active_tab, selected_library_ids, year_filter, organize_filter)
    state = _load_emby_duplicate_scan_state_cached()
    if str(state.get("key") or "") != wanted_key:
        return {"status": "idle", "matches": False}
    if state.get("status") == "running" and not _emby_duplicate_scan_thread_alive_for_state(state):
        return _get_matching_emby_duplicate_scan_state(active_tab, selected_library_ids, year_filter, organize_filter)
    result = dict(state)
    result["matches"] = True
    return result


def _parse_emby_human_size_gb(text) -> float:
    raw = str(text or "").strip().lower()
    match = re.search(r"([0-9.]+)\s*(tb|gb|mb|kb|b)?", raw)
    if not match:
        return 0.0
    try:
        value = float(match.group(1) or 0)
    except Exception:
        value = 0.0
    unit = match.group(2) or "gb"
    if unit == "tb":
        return value * 1024
    if unit == "gb":
        return value
    if unit == "mb":
        return value / 1024
    if unit == "kb":
        return value / 1024 / 1024
    return value / 1024 / 1024 / 1024


def _parse_emby_human_bitrate_mbps(text) -> float:
    raw = str(text or "").strip().lower()
    match = re.search(r"([0-9.]+)\s*(mbps|kbps|bps)?", raw)
    if not match:
        return 0.0
    try:
        value = float(match.group(1) or 0)
    except Exception:
        value = 0.0
    unit = match.group(2) or "mbps"
    if unit == "mbps":
        return value
    if unit == "kbps":
        return value / 1000
    return value / 1000 / 1000


def _parse_emby_resolution_height(text) -> int:
    raw = str(text or "").strip().lower()
    pair = re.search(r"(\d{3,4})\s*x\s*(\d{3,4})", raw)
    if pair:
        try:
            width = int(pair.group(1) or 0)
            height = int(pair.group(2) or 0)
        except Exception:
            return 0
        if width >= 3800:
            return max(height, 2160)
        if width >= 1900:
            return max(height, 1080)
        if width >= 1200:
            return max(height, 720)
        return height
    progressive = re.search(r"(\d{3,4})p", raw)
    if progressive:
        try:
            return int(progressive.group(1) or 0)
        except Exception:
            return 0
    return 0


def _emby_source_matches_organize_filter(source: dict, filt: dict, size_counts: Optional[dict] = None) -> bool:
    filt = _normalize_emby_organize_filter(filt)
    path = str((source or {}).get("path") or "").strip()
    path_lower = path.lower()
    source_rules = [str(value or "").strip().lower() for value in (filt.get("sources") or []) if str(value or "").strip()]
    if source_rules and not any(path_lower.startswith(rule) for rule in source_rules):
        return False

    height = _parse_emby_resolution_height((source or {}).get("resolution"))
    if filt.get("min_height") and (not height or height < int(filt.get("min_height") or 0)):
        return False
    if filt.get("max_height") and (not height or height > int(filt.get("max_height") or 0)):
        return False

    try:
        raw_size_bytes = float((source or {}).get("size_bytes") or 0)
    except Exception:
        raw_size_bytes = 0.0
    size_gb = (raw_size_bytes / (1024 ** 3)) if raw_size_bytes > 0 else _parse_emby_human_size_gb((source or {}).get("size"))
    if filt.get("min_size_gb") and (not size_gb or size_gb < float(filt.get("min_size_gb") or 0)):
        return False
    if filt.get("max_size_gb") and (not size_gb or size_gb > float(filt.get("max_size_gb") or 0)):
        return False

    bitrate_mbps = _parse_emby_human_bitrate_mbps((source or {}).get("bitrate"))
    if filt.get("max_bitrate_mbps") and (not bitrate_mbps or bitrate_mbps > float(filt.get("max_bitrate_mbps") or 0)):
        return False

    video_codec = str((source or {}).get("video_codec") or "").strip().lower()
    audio_codec = str((source or {}).get("audio_codec") or "").strip().lower()
    container = str((source or {}).get("container") or "").strip().lower().lstrip(".")
    if filt.get("video_codec") and str(filt.get("video_codec")).lower() not in video_codec:
        return False
    if filt.get("audio_codec") and str(filt.get("audio_codec")).lower() not in audio_codec:
        return False
    wanted_container = str(filt.get("container") or "").lower().lstrip(".")
    if wanted_container and wanted_container not in container and not path_lower.endswith(f".{wanted_container}"):
        return False

    flags = " ".join(str(value or "") for value in ((source or {}).get("flags") or [])).lower()
    for feature in filt.get("features") or []:
        feature = str(feature or "").strip().lower()
        if feature == "duplicate-size":
            try:
                size_bytes = int(float((source or {}).get("size_bytes") or 0))
            except Exception:
                size_bytes = 0
            if size_bytes <= 0 or not isinstance(size_counts, dict) or int(size_counts.get(size_bytes, 0) or 0) < 2:
                return False
        if feature == "missing-media-data":
            has_media_info = any([
                str((source or {}).get("resolution") or "").strip(),
                video_codec,
                audio_codec,
                str((source or {}).get("audio_channels") or "").strip(),
                str((source or {}).get("bitrate") or "").strip(),
                flags,
            ])
            if has_media_info or size_gb > 0:
                return False
        if feature == "dolby" and "dolby" not in flags:
            return False
        if feature == "not-dolby" and "dolby" in flags:
            return False
        if feature == "hdr" and "hdr" not in flags:
            return False
        if feature == "not-hdr" and "hdr" in flags:
            return False
        if feature == "strm" and ".strm" not in path_lower:
            return False
        if feature == "not-strm" and ".strm" in path_lower:
            return False
    return True


def _filter_emby_items_by_organize_rules(items: list, organize_filter: Optional[dict]) -> list:
    if not _emby_organize_filter_active(organize_filter):
        return items or []
    filt = _normalize_emby_organize_filter(organize_filter)
    item_details = []
    size_counts = {}
    for item in items or []:
        if not isinstance(item, dict):
            continue
        source_details = _app()._emby_collapse_strm_proxy_versions(_app()._emby_media_source_details(item))
        if not source_details:
            source_details = [{
                "path": _app()._emby_media_display_path(item),
                "resolution": "",
                "video_codec": "",
                "audio_codec": "",
                "container": str(item.get("Container") or "").strip(),
                "size": _app()._format_bytes_human(item.get("Size")),
                "size_bytes": item.get("Size") or 0,
                "bitrate": _app()._format_bitrate_human(item.get("Bitrate")),
                "flags": [],
            }]
        item_details.append((item, source_details))
        for source in source_details:
            try:
                size_bytes = int(float(source.get("size_bytes") or 0))
            except Exception:
                size_bytes = 0
            if size_bytes > 0:
                size_counts[size_bytes] = int(size_counts.get(size_bytes, 0) or 0) + 1
    kept = []
    for item, source_details in item_details:
        if any(_emby_source_matches_organize_filter(source, filt, size_counts) for source in source_details):
            kept.append(item)
    return kept


def _build_emby_duplicate_scan_result(config: dict, active_tab: str, selected_library_ids: list, duplicate_year_filter: dict, organize_filter: Optional[dict] = None, scan_key: str = "") -> dict:
    drama_cfg = config.get("drama_calendar") or {}
    emby_cfg = _app()._normalize_emby_gap_fill_config(drama_cfg.get("emby_gap_fill"))
    base_url = str(emby_cfg.get("base_url") or "").strip().rstrip("/")
    api_key = str(emby_cfg.get("api_key") or "").strip()
    if not base_url or not api_key:
        return {"groups": [], "scanned_count": 0, "error": "未配置 Emby 地址或 API Key"}
    user_id, user_err = _app()._emby_resolve_user_id(base_url, api_key, emby_cfg.get("user_id") or "")
    if not user_id:
        return {"groups": [], "scanned_count": 0, "error": user_err or "未能解析 Emby 用户 ID"}

    def _cancel_requested() -> bool:
        return _emby_duplicate_scan_stop_requested(scan_key)

    _raise_if_emby_duplicate_scan_cancelled(scan_key)
    scan_max_items = _app()._emby_scan_option_int(
        emby_cfg.get("duplicate_scan_max_items"),
        default=0,
        max_value=300000,
        allow_zero=True,
    )
    scan_max_seconds = _app()._emby_scan_option_int(
        emby_cfg.get("duplicate_scan_max_scan_seconds"),
        default=0,
        max_value=3600,
        allow_zero=True,
    )
    enrich_max_items = _app()._emby_scan_option_int(
        emby_cfg.get("duplicate_scan_max_enrich_items"),
        default=0,
        max_value=300000,
        allow_zero=True,
    )
    enrich_timeout_seconds = _app()._emby_scan_option_int(
        emby_cfg.get("duplicate_scan_enrich_timeout_seconds"),
        default=0,
        max_value=3600,
        allow_zero=True,
    )

    scan_library_ids = selected_library_ids or []
    if active_tab == "low_rating":
        _update_emby_duplicate_scan_progress(scan_key, "正在读取电影/剧集评分数据...")
        media_items, media_err = _app()._emby_fetch_media_items_for_dedupe(
            base_url, api_key, user_id, scan_library_ids, limit_total=scan_max_items,
            max_scan_seconds=scan_max_seconds, year_filter=None,
            cancel_cb=_cancel_requested, include_item_types="Movie,Series",
        )
        _raise_if_emby_duplicate_scan_cancelled(scan_key)
        _update_emby_duplicate_scan_progress(scan_key, "正在整理低评分筛选结果...", len(media_items))
        rating = _normalize_emby_organize_filter(organize_filter)
        rows = _app()._build_emby_low_rating_rows(media_items, rating.get("max_rating") or 6.0, rating.get("include_unrated"))
        return {"groups": rows, "scanned_count": len(media_items), "error": media_err or ""}

    emby_libraries, library_error = _app()._emby_fetch_library_items(base_url, api_key, user_id)
    _raise_if_emby_duplicate_scan_cancelled(scan_key)
    movie_library_ids = _app()._emby_library_ids_by_type(emby_libraries, scan_library_ids, {"movies", "boxsets"})
    tv_library_ids = _app()._emby_library_ids_by_type(emby_libraries, scan_library_ids, {"tvshows"})
    all_scope_ids = scan_library_ids or [
        str(lib.get("id") or "").strip()
        for lib in (emby_libraries or [])
        if isinstance(lib, dict) and str(lib.get("id") or "").strip()
    ]
    known_ids = set(movie_library_ids) | set(tv_library_ids)
    unknown_library_ids = [lid for lid in all_scope_ids if lid not in known_ids]

    warning_parts = []
    generic_items = []
    tv_episode_items = []
    fallback_full_scan = not movie_library_ids and not tv_library_ids and not unknown_library_ids
    if movie_library_ids or unknown_library_ids or fallback_full_scan:
        _update_emby_duplicate_scan_progress(scan_key, "正在读取电影/混合媒体库条目...")
        media_items, media_err = _app()._emby_fetch_media_items_for_dedupe(
            base_url,
            api_key,
            user_id,
            movie_library_ids + unknown_library_ids,
            limit_total=scan_max_items,
            max_scan_seconds=scan_max_seconds,
            year_filter=duplicate_year_filter,
            cancel_cb=_cancel_requested,
        )
        _raise_if_emby_duplicate_scan_cancelled(scan_key)
        generic_items = [
            item for item in media_items
            if isinstance(item, dict) and str(item.get("Type") or "").strip().lower() in ("movie", "episode")
        ]
        if media_err:
            warning_parts.append(media_err)

    if tv_library_ids:
        _update_emby_duplicate_scan_progress(scan_key, "正在读取剧集媒体库分集...")
        episodes, episode_err = _app()._emby_fetch_media_items_for_dedupe(
            base_url,
            api_key,
            user_id,
            tv_library_ids,
            limit_total=scan_max_items,
            max_scan_seconds=scan_max_seconds,
            # Do not push year filters to Emby for TV episodes. Emby applies
            # Years per episode, which can slice a cross-year season before the
            # local whole-season filter has a chance to keep it together.
            year_filter=None,
            cancel_cb=_cancel_requested,
        )
        _raise_if_emby_duplicate_scan_cancelled(scan_key)
        tv_episode_items.extend([
            item for item in episodes
            if isinstance(item, dict) and str(item.get("Type") or "").strip().lower() == "episode"
        ])
        if episode_err:
            warning_parts.append(episode_err)

    candidates_by_id = {}
    for item in generic_items + tv_episode_items:
        item_id = str((item or {}).get("Id") or "").strip()
        if item_id and item_id not in candidates_by_id:
            candidates_by_id[item_id] = item
    candidate_items = _filter_emby_items_by_year(list(candidates_by_id.values()), duplicate_year_filter)
    _raise_if_emby_duplicate_scan_cancelled(scan_key)
    if active_tab == "organize":
        candidate_items = _filter_emby_items_by_organize_rules(candidate_items, organize_filter)
    _raise_if_emby_duplicate_scan_cancelled(scan_key)
    scanned_count = len(candidate_items)
    precomputed_ep_nums = None
    if active_tab == "organize":
        enriched_items = candidate_items
        organize_features = set(_normalize_emby_organize_filter(organize_filter).get("features") or [])
        if "missing-media-data" in organize_features and candidate_items:
            def _publish_invalid_media_progress(done: int, total: int) -> None:
                _raise_if_emby_duplicate_scan_cancelled(scan_key)
                _update_emby_duplicate_scan_progress(
                    scan_key,
                    f"正在复核疑似失效媒体 {done} / {total}...",
                    scanned_count,
                )

            _update_emby_duplicate_scan_progress(
                scan_key,
                f"正在复核 {len(candidate_items)} 个疑似失效媒体的详情...",
                scanned_count,
            )
            enriched_items, detail_err = _app()._emby_enrich_items_with_version_details(
                base_url,
                api_key,
                user_id,
                candidate_items,
                max_enrich_items=enrich_max_items,
                max_enrich_seconds=enrich_timeout_seconds,
                progress_cb=_publish_invalid_media_progress,
                cancel_cb=_cancel_requested,
                include_additional_parts=False,
            )
            _raise_if_emby_duplicate_scan_cancelled(scan_key)
            confirmed_items = [
                item for item in enriched_items
                if isinstance(item, dict) and item.get("__version_detail_fetched") is True
            ]
            unconfirmed_count = max(0, len(candidate_items) - len(confirmed_items))
            enriched_items = _filter_emby_items_by_organize_rules(confirmed_items, organize_filter)
            if unconfirmed_count:
                warning_parts.append(
                    f"有 {unconfirmed_count} 个候选未完成详情复核，未将其列为疑似失效媒体"
                )
            if detail_err:
                warning_parts.append(detail_err)
    else:
        precomputed_ep_nums = {}
        for item in candidate_items:
            if not isinstance(item, dict):
                continue
            group_meta = _emby_episode_group_meta(item)
            if not group_meta:
                continue
            ep_num = _app()._coerce_episode_int(item.get("IndexNumber")) or 0
            if ep_num > 0:
                precomputed_ep_nums.setdefault(group_meta["key"], set()).add(ep_num)
        enrich_candidates = candidate_items
        if len(candidate_items) > 300:
            duplicate_candidates = _app()._emby_duplicate_candidate_items(candidate_items)
            if duplicate_candidates:
                skipped_count = len(candidate_items) - len(duplicate_candidates)
                enrich_candidates = duplicate_candidates
                warning_parts.append(
                    f"大库快筛已跳过 {skipped_count} 个未匹配到重复媒体的条目"
                )
            else:
                warning_parts.append("当前 Emby 列表接口未返回可用于媒体去重快筛的信息，已自动回退为完整详情扫描")
        effective_enrich_timeout_seconds = enrich_timeout_seconds
        if effective_enrich_timeout_seconds <= 0 and len(enrich_candidates) > 1000:
            effective_enrich_timeout_seconds = 300
            warning_parts.append("大库详情补全已启用 300 秒保护时间；如需完整深扫，请在设置中调大 duplicate_scan_enrich_timeout_seconds")

        def _publish_enrich_progress(done: int, total: int) -> None:
            _raise_if_emby_duplicate_scan_cancelled(scan_key)
            _update_emby_duplicate_scan_progress(
                scan_key,
                f"正在补全媒体详情 {done} / {total}（候选 {len(enrich_candidates)} / {len(candidate_items)}）...",
                scanned_count,
            )

        _update_emby_duplicate_scan_progress(
            scan_key,
            f"正在补全 {len(enrich_candidates)} / {len(candidate_items)} 个候选媒体详情...",
            scanned_count,
        )
        enriched_items, detail_err = _app()._emby_enrich_items_with_version_details(
            base_url,
            api_key,
            user_id,
            enrich_candidates,
            max_enrich_items=enrich_max_items,
            max_enrich_seconds=effective_enrich_timeout_seconds,
            progress_cb=_publish_enrich_progress,
            cancel_cb=_cancel_requested,
        )
        _raise_if_emby_duplicate_scan_cancelled(scan_key)
        if detail_err:
            warning_parts.append(detail_err)
    _update_emby_duplicate_scan_progress(scan_key, "正在整理扫描结果...", scanned_count)
    _raise_if_emby_duplicate_scan_cancelled(scan_key)
    if active_tab == "organize":
        duplicate_groups = _app()._build_emby_organize_groups(enriched_items)
        duplicate_groups = _filter_emby_duplicate_groups_by_year(duplicate_groups, duplicate_year_filter)
    else:
        all_dup_groups = _build_emby_duplicate_groups(
            enriched_items,
            max_groups=0,
            all_episode_numbers_override=precomputed_ep_nums,
        )
        all_dup_groups = _filter_emby_duplicate_groups_by_year(all_dup_groups, duplicate_year_filter)
        dup_max_groups = 500
        if len(all_dup_groups) > dup_max_groups:
            warning_parts.append(f"重复媒体超过 {dup_max_groups} 组，当前仅显示前 {dup_max_groups} 组；请按媒体库或年份缩小范围")
            duplicate_groups = all_dup_groups[:dup_max_groups]
        else:
            duplicate_groups = all_dup_groups
    if library_error:
        warning_parts.append(library_error)
    return {
        "groups": duplicate_groups,
        "scanned_count": scanned_count,
        "error": "；".join(warning_parts),
    }


def _run_emby_duplicate_scan_background(config: dict, active_tab: str, selected_library_ids: list, duplicate_year_filter: dict, organize_filter: Optional[dict], scan_key: str) -> None:
    try:
        result = _build_emby_duplicate_scan_result(config, active_tab, selected_library_ids, duplicate_year_filter, organize_filter=organize_filter, scan_key=scan_key)
        status = "success"
        message = f"扫描完成：已扫描 {int(result.get('scanned_count') or 0)} 个条目，找到 {len(result.get('groups') or [])} 组结果。"
        update = {
            "status": status,
            "message": message,
            "groups": result.get("groups") or [],
            "scanned_count": int(result.get("scanned_count") or 0),
            "error": result.get("error") or "",
            "finished_at": time.time(),
            "updated_at": time.time(),
        }
    except _app().EmbyTaskCancelled:
        update = {
            "status": "stopped",
            "message": "扫描已停止。",
            "groups": [],
            "scanned_count": 0,
            "error": "",
            "finished_at": time.time(),
            "updated_at": time.time(),
        }
    except Exception as e:
        update = {
            "status": "error",
            "message": f"扫描失败：{type(e).__name__}: {e}",
            "groups": [],
            "scanned_count": 0,
            "error": f"{type(e).__name__}: {e}",
            "finished_at": time.time(),
            "updated_at": time.time(),
        }
    _app()._append_emby_manage_log([
        _app()._emby_manage_log_line(
            "INFO" if update.get("status") in ("success", "stopped") else "ERROR",
            "scan",
            update.get("message") or "",
            tab=active_tab,
            scanned=update.get("scanned_count"),
            groups=len(update.get("groups") or []),
            error=update.get("error") or "",
        )
    ])
    with _app()._EMBY_DUPLICATE_SCAN_LOCK:
        state = _load_emby_duplicate_scan_state()
        if str(state.get("key") or "") != scan_key:
            return
        state.update(update)
        state.pop("stop_requested", None)
        _save_emby_duplicate_scan_state(state)
    _app()._EMBY_DUPLICATE_SCAN_STOP_EVENT.clear()
    _app()._release_python_memory()


def _start_emby_duplicate_scan_background(config: dict, active_tab: str, selected_library_ids: list, duplicate_year_filter: dict, organize_filter: Optional[dict] = None) -> bool:
    scan_key = _emby_duplicate_scan_key(active_tab, selected_library_ids, duplicate_year_filter, organize_filter)
    now = time.time()
    _app()._EMBY_DUPLICATE_SCAN_STOP_EVENT.clear()
    with _app()._EMBY_DUPLICATE_SCAN_LOCK:
        state = _load_emby_duplicate_scan_state()
        if (
            state.get("status") == "running"
            and str(state.get("key") or "") == scan_key
            and (now - float(state.get("updated_at") or state.get("started_at") or 0)) < 15 * 60
            and _emby_duplicate_scan_thread_alive_for_state(state)
        ):
            return False
        state = {
            "key": scan_key,
            "status": "running",
            "message": "扫描正在后台运行，切换页面不会中断。",
            "pid": os.getpid(),
            "active_tab": active_tab,
            "selected_library_ids": selected_library_ids or [],
            "year_filter": duplicate_year_filter if isinstance(duplicate_year_filter, dict) else {},
            "organize_filter": _normalize_emby_organize_filter(organize_filter) if active_tab in ("organize", "low_rating") else {},
            "groups": [],
            "scanned_count": 0,
            "error": "",
            "stop_requested": False,
            "started_at": now,
            "updated_at": now,
        }
        _save_emby_duplicate_scan_state(state)
        _app()._EMBY_DUPLICATE_SCAN_THREAD = threading.Thread(
            target=_run_emby_duplicate_scan_background,
            args=(copy.deepcopy(config), active_tab, list(selected_library_ids or []), copy.deepcopy(duplicate_year_filter or {}), copy.deepcopy(organize_filter or {}), scan_key),
            daemon=True,
        )
        _app()._EMBY_DUPLICATE_SCAN_THREAD.start()
    _app()._append_emby_manage_log([
        _app()._emby_manage_log_line(
            "INFO",
            "scan",
            "后台扫描已启动",
            tab=active_tab,
            libraries=",".join(selected_library_ids or []) or "all",
        )
    ])
    return True


def _wants_json_response() -> bool:
    return (
        request.headers.get("X-Requested-With") == "XMLHttpRequest"
        or "application/json" in str(request.headers.get("Accept") or "").lower()
    )


def _emby_media_delete_exception_message(exc: Exception) -> str:
    detail = f"{type(exc).__name__}: {exc}".strip()
    return f"删除请求异常：{detail}" if detail else "删除请求异常"


def _emby_media_delete_exception_response(action: str, exc: Exception, **fields):
    message = _emby_media_delete_exception_message(exc)
    logging.exception("Emby media delete failed action=%s", action)
    _app()._append_emby_manage_log([
        _app()._emby_manage_log_line("ERROR", action or "delete", "删除请求异常", err=message, **fields)
    ])
    if _wants_json_response():
        payload = {
            "success": False,
            "message": message,
            "errors": [message],
        }
        payload.update({key: value for key, value in fields.items() if value not in (None, "")})
        return jsonify(payload), 500
    flash(message, "danger")
    return None


def _normalize_emby_client_rule_filter(raw: Optional[dict]) -> dict:
    if not isinstance(raw, dict) or not raw:
        return _normalize_emby_organize_filter({})
    normalized_input = {
        "sources": raw.get("sources") or raw.get("source_paths") or [],
        "features": raw.get("features") or [],
        "min_height": raw.get("min_height") if raw.get("min_height") not in (None, "") else raw.get("minHeight"),
        "max_height": raw.get("max_height") if raw.get("max_height") not in (None, "") else raw.get("maxHeight"),
        "min_size_gb": raw.get("min_size_gb") if raw.get("min_size_gb") not in (None, "") else raw.get("minSize"),
        "max_size_gb": raw.get("max_size_gb") if raw.get("max_size_gb") not in (None, "") else raw.get("maxSize"),
        "max_bitrate_mbps": raw.get("max_bitrate_mbps") if raw.get("max_bitrate_mbps") not in (None, "") else raw.get("maxBitrate"),
        "video_codec": raw.get("video_codec") if raw.get("video_codec") not in (None, "") else raw.get("videoCodec"),
        "audio_codec": raw.get("audio_codec") if raw.get("audio_codec") not in (None, "") else raw.get("audioCodec"),
        "container": raw.get("container") or "",
        "max_rating": raw.get("max_rating") if raw.get("max_rating") not in (None, "") else raw.get("maxRating"),
        "include_unrated": raw.get("include_unrated") if raw.get("include_unrated") is not None else raw.get("includeUnrated"),
    }
    return _normalize_emby_organize_filter(normalized_input)


def _iter_emby_group_version_rows(group: dict) -> list[dict]:
    if not isinstance(group, dict):
        return []
    group_key = str(group.get("key") or "").strip()
    group_title = str(group.get("title") or "").strip()
    rows: list[dict] = []
    seen_keys: dict[str, int] = {}
    for item_idx, item in enumerate(group.get("items") or []):
        if not isinstance(item, dict):
            continue
        item_id = str(item.get("id") or "").strip()
        item_name = str(item.get("name") or group_title).strip()
        item_path = str(item.get("path") or "").strip()
        raw_sources = item.get("sources") if isinstance(item.get("sources"), list) and item.get("sources") else [
            {
                "name": "默认版本",
                "path": item_path,
                "resolution": "",
                "video_codec": "",
                "audio_codec": "",
                "audio_channels": "",
                "container": "",
                "size": "",
                "size_bytes": 0,
                "bitrate": "",
                "flags": [],
                "is_primary": True,
                "action": "item" if item_id else "",
                "item_id": item_id,
                "source_id": "",
            }
        ]
        try:
            version_count = int(item.get("version_count") or len(raw_sources))
        except Exception:
            version_count = len(raw_sources)
        for src_idx, source in enumerate(raw_sources):
            if not isinstance(source, dict):
                continue
            action = str(source.get("action") or "").strip()
            target_item_id = str(source.get("item_id") or "").strip()
            source_id = str(source.get("source_id") or "").strip()
            source_name = str(source.get("name") or f"版本 {src_idx + 1}").strip()
            path = str(source.get("path") or item_path).strip()
            flags = [str(f) for f in (source.get("flags") or []) if str(f or "").strip()]
            try:
                size_bytes = int(float(source.get("size_bytes") or 0))
            except Exception:
                size_bytes = 0
            selectable = bool(action == "item" and target_item_id)
            path_sig = hashlib.sha1(path.encode("utf-8", "ignore")).hexdigest()[:10]
            base_key = f"{group_key}::{item_id}::{target_item_id}::{source_id}::{path_sig}"
            count = seen_keys.get(base_key, 0) + 1
            seen_keys[base_key] = count
            row_key = base_key if count == 1 else f"{base_key}#{count}"
            rows.append({
                "row_key": row_key,
                "group_key": group_key,
                "item_id": item_id,
                "item_name": item_name,
                "version_count": max(1, version_count),
                "source_name": source_name,
                "is_primary": bool(source.get("is_primary")),
                "action": action,
                "target_item_id": target_item_id,
                "source_id": source_id,
                "selectable": selectable,
                "path": path,
                "resolution": str(source.get("resolution") or "").strip(),
                "video_codec": str(source.get("video_codec") or "").strip(),
                "audio_codec": str(source.get("audio_codec") or "").strip(),
                "audio_channels": str(source.get("audio_channels") or "").strip(),
                "container": str(source.get("container") or "").strip(),
                "size": str(source.get("size") or "").strip(),
                "size_bytes": size_bytes,
                "bitrate": str(source.get("bitrate") or "").strip(),
                "flags": flags,
                "payload": {
                    "action": "item",
                    "item_id": target_item_id,
                    "path": path,
                    "label": f"{item_name} / {source_name}",
                } if selectable else None,
            })
    return rows


def _compute_emby_groups_size_counts(groups: list) -> dict[int, int]:
    size_counts: dict[int, int] = {}
    for group in groups or []:
        for row in _iter_emby_group_version_rows(group):
            size_bytes = int(row.get("size_bytes") or 0)
            if size_bytes > 0:
                size_counts[size_bytes] = size_counts.get(size_bytes, 0) + 1
    return size_counts


def _build_emby_duplicate_groups_page(
    groups: list,
    *,
    query: str = "",
    page: int = 1,
    page_size: int = 30,
    rule_filter: Optional[dict] = None,
) -> dict:
    all_groups = [g for g in (groups or []) if isinstance(g, dict)]
    q = str(query or "").strip().lower()
    norm_filter = _normalize_emby_client_rule_filter(rule_filter)
    filter_active = _emby_organize_filter_active(norm_filter)
    need_size_counts = filter_active and ("duplicate-size" in (norm_filter.get("features") or []))
    size_counts = _compute_emby_groups_size_counts(all_groups) if need_size_counts else None

    matched_summaries: list[dict] = []
    filtered_versions = 0
    for group in all_groups:
        title = str(group.get("title") or "")
        if q and q not in title.lower():
            continue
        group_key = str(group.get("key") or "").strip()
        try:
            total_count = int(group.get("count") or 0)
        except Exception:
            total_count = 0
        try:
            item_count = int(group.get("item_count") or len(group.get("items") or []))
        except Exception:
            item_count = len(group.get("items") or [])
        matched_count = total_count
        if filter_active:
            rows = _iter_emby_group_version_rows(group)
            matched_rows = [
                row for row in rows
                if _emby_source_matches_organize_filter(row, norm_filter, size_counts)
            ]
            if not matched_rows:
                continue
            matched_count = len(matched_rows)
            item_count = len({str(row.get("item_id") or "") for row in matched_rows if row.get("item_id")}) or matched_count
        filtered_versions += matched_count
        matched_summaries.append({
            "key": group_key,
            "title": title,
            "year": str(group.get("year") or "").strip(),
            "type": str(group.get("type") or "").strip(),
            "item_count": item_count,
            "count": matched_count,
            "total_count": total_count,
            "single_version_episode_numbers": list(group.get("single_version_episode_numbers") or []),
        })

    try:
        safe_page_size = max(1, min(100, int(page_size or 30)))
    except Exception:
        safe_page_size = 30
    total_groups = len(matched_summaries)
    total_pages = max(1, (total_groups + safe_page_size - 1) // safe_page_size)
    try:
        safe_page = max(1, min(total_pages, int(page or 1)))
    except Exception:
        safe_page = 1
    start = (safe_page - 1) * safe_page_size
    end = start + safe_page_size
    return {
        "groups": matched_summaries[start:end],
        "page": safe_page,
        "page_size": safe_page_size,
        "total_groups": total_groups,
        "total_all_groups": len(all_groups),
        "total_pages": total_pages,
        "filtered_versions": filtered_versions,
        "filter_active": filter_active,
    }


def _get_emby_duplicate_group_rows(
    groups: list,
    group_keys: list[str],
    *,
    rule_filter: Optional[dict] = None,
) -> dict[str, list[dict]]:
    wanted_keys = []
    seen = set()
    for raw_key in group_keys or []:
        key = str(raw_key or "").strip()
        if not key or key in seen:
            continue
        seen.add(key)
        wanted_keys.append(key)
        if len(wanted_keys) >= 50:
            break
    if not wanted_keys:
        return {}
    wanted_set = set(wanted_keys)
    all_groups = [g for g in (groups or []) if isinstance(g, dict)]
    norm_filter = _normalize_emby_client_rule_filter(rule_filter)
    filter_active = _emby_organize_filter_active(norm_filter)
    need_size_counts = filter_active and ("duplicate-size" in (norm_filter.get("features") or []))
    size_counts = _compute_emby_groups_size_counts(all_groups) if need_size_counts else None

    result: dict[str, list[dict]] = {}
    for group in all_groups:
        gkey = str(group.get("key") or "").strip()
        if gkey not in wanted_set:
            continue
        rows = _iter_emby_group_version_rows(group)
        if filter_active:
            rows = [
                row for row in rows
                if _emby_source_matches_organize_filter(row, norm_filter, size_counts)
            ]
        result[gkey] = rows
    return result


def _match_emby_duplicate_rule_selections(
    groups: list,
    rule_filter: Optional[dict],
    *,
    group_key: str = "",
    query: str = "",
    active_client_filter: Optional[dict] = None,
) -> list[dict]:
    all_groups = [g for g in (groups or []) if isinstance(g, dict)]
    norm_rule = _normalize_emby_client_rule_filter(rule_filter)
    norm_active = _normalize_emby_client_rule_filter(active_client_filter)
    active_on = _emby_organize_filter_active(norm_active)
    need_size_counts = (
        ("duplicate-size" in (norm_rule.get("features") or []))
        or (active_on and "duplicate-size" in (norm_active.get("features") or []))
    )
    size_counts = _compute_emby_groups_size_counts(all_groups) if need_size_counts else None
    target_group = str(group_key or "").strip()
    q = str(query or "").strip().lower()

    selections: list[dict] = []
    for group in all_groups:
        gkey = str(group.get("key") or "").strip()
        if target_group and gkey != target_group:
            continue
        if not target_group and q and q not in str(group.get("title") or "").lower():
            continue
        for row in _iter_emby_group_version_rows(group):
            if not row.get("selectable") or not row.get("payload"):
                continue
            if active_on and not _emby_source_matches_organize_filter(row, norm_active, size_counts):
                continue
            if not _emby_source_matches_organize_filter(row, norm_rule, size_counts):
                continue
            selections.append({
                "row_key": row["row_key"],
                "group_key": gkey,
                "item_id": row["target_item_id"],
                "payload": row["payload"],
            })
    return selections


def _prune_deleted_items_from_emby_duplicate_scan_state(
    item_ids: set[str],
    source_ids: Optional[set[str]] = None,
) -> bool:
    clean_item_ids = {str(v or "").strip() for v in (item_ids or set()) if str(v or "").strip()}
    clean_source_ids = {str(v or "").strip() for v in (source_ids or set()) if str(v or "").strip()}
    if not clean_item_ids and not clean_source_ids:
        return False
    with _app()._EMBY_DUPLICATE_SCAN_LOCK:
        state = _load_emby_duplicate_scan_state()
        groups = state.get("groups")
        if not isinstance(groups, list) or not groups:
            return False
        changed = False
        kept_groups = []
        for group in groups:
            if not isinstance(group, dict):
                continue
            # low_rating 存储的是扁平条目列表（不含 items 字段）
            if not isinstance(group.get("items"), list):
                gid = str(group.get("id") or "").strip()
                if gid and gid in clean_item_ids:
                    changed = True
                    continue
                kept_groups.append(group)
                continue
            kept_items = []
            group_version_count = 0
            for item in group.get("items") or []:
                if not isinstance(item, dict):
                    continue
                raw_sources = item.get("sources")
                if isinstance(raw_sources, list) and raw_sources:
                    kept_sources = []
                    for source in raw_sources:
                        if not isinstance(source, dict):
                            continue
                        src_item_id = str(source.get("item_id") or "").strip()
                        src_source_id = str(source.get("source_id") or "").strip()
                        fallback_item_id = str(item.get("id") or "").strip() if not src_item_id else ""
                        if (
                            (src_item_id and src_item_id in clean_item_ids)
                            or (fallback_item_id and fallback_item_id in clean_item_ids)
                            or (src_source_id and src_source_id in clean_source_ids)
                        ):
                            changed = True
                            continue
                        kept_sources.append(source)
                    if not kept_sources:
                        changed = True
                        continue
                    if len(kept_sources) != len(raw_sources):
                        updated_item = dict(item)
                        updated_item["sources"] = kept_sources
                        updated_item["version_count"] = len(kept_sources)
                        kept_items.append(updated_item)
                    else:
                        kept_items.append(item)
                    group_version_count += len(kept_sources)
                else:
                    iid = str(item.get("id") or "").strip()
                    if iid and iid in clean_item_ids:
                        changed = True
                        continue
                    kept_items.append(item)
                    group_version_count += 1
            if not kept_items:
                changed = True
                continue
            if len(kept_items) != len(group.get("items") or []) or int(group.get("count") or 0) != group_version_count:
                updated_group = dict(group)
                updated_group["items"] = kept_items
                updated_group["item_count"] = len(kept_items)
                updated_group["count"] = group_version_count
                kept_groups.append(updated_group)
                changed = True
            else:
                kept_groups.append(group)
        if not changed:
            return False
        state["groups"] = kept_groups
        state["updated_at"] = time.time()
        _save_emby_duplicate_scan_state(state)
        return True


def _emby_delete_selected_versions(config: dict, version_payloads: list) -> tuple[int, list]:
    success_count = 0
    errors = []
    fallback_notes = []
    deleted_item_ids: set[str] = set()
    deleted_source_ids: set[str] = set()

    for raw_payload in version_payloads or []:
        try:
            payload = json.loads(raw_payload)
        except Exception:
            errors.append("版本参数解析失败")
            continue
        if not isinstance(payload, dict):
            errors.append("版本参数格式异常")
            continue
        action = str(payload.get("action") or "").strip()
        item_id = str(payload.get("item_id") or "").strip()
        source_id = str(payload.get("source_id") or "").strip()
        label = str(payload.get("label") or item_id or source_id or "未命名版本").strip()
        ok, err = _app()._delete_emby_version_via_emby(
            config,
            action=action,
            item_id=item_id,
            source_id=source_id,
        )
        if ok:
            success_count += 1
            if action == "alternate" and source_id:
                deleted_source_ids.add(source_id)
            elif item_id:
                deleted_item_ids.add(item_id)
            if err:
                fallback_notes.append(f"{label}: {err}")
        else:
            errors.append(f"{label}: {err}")

    if deleted_item_ids or deleted_source_ids:
        try:
            _prune_deleted_items_from_emby_duplicate_scan_state(deleted_item_ids, deleted_source_ids)
        except Exception:
            pass

    return success_count, errors


def _build_emby_low_rating_page(
    rows: list,
    *,
    query: str = "",
    media_type: str = "",
    page: int = 1,
    page_size: int = 50,
) -> dict:
    all_rows = [r for r in (rows or []) if isinstance(r, dict)]
    q = str(query or "").strip().lower()
    mtype = str(media_type or "").strip().lower()
    filtered = []
    for row in all_rows:
        if mtype in ("movie", "series") and str(row.get("type") or "").strip().lower() != mtype:
            continue
        if q:
            haystack = " ".join([
                str(row.get("name") or ""),
                str(row.get("original_title") or ""),
                str(row.get("path") or ""),
            ]).lower()
            if q not in haystack:
                continue
        filtered.append(row)
    try:
        safe_page_size = max(1, min(100, int(page_size or 50)))
    except Exception:
        safe_page_size = 50
    total_items = len(filtered)
    total_pages = max(1, (total_items + safe_page_size - 1) // safe_page_size)
    try:
        safe_page = max(1, min(total_pages, int(page or 1)))
    except Exception:
        safe_page = 1
    start = (safe_page - 1) * safe_page_size
    end = start + safe_page_size
    return {
        "items": filtered[start:end],
        "page": safe_page,
        "page_size": safe_page_size,
        "total_items": total_items,
        "total_all_items": len(all_rows),
        "total_pages": total_pages,
    }


def _emby_episode_group_meta(item: dict) -> Optional[dict]:
    item_type = str((item or {}).get("Type") or "").strip().lower()
    if item_type != "episode":
        return None
    series_id = str((item or {}).get("SeriesId") or "").strip()
    series_name = str((item or {}).get("SeriesName") or "").strip()
    season = _app()._coerce_season_int((item or {}).get("ParentIndexNumber")) or 0
    if not series_id and not series_name:
        return _emby_episode_group_meta_from_path(item)
    series_key = series_id or _app()._normalize_title_for_match(series_name)
    season_label = f"S{season:02d}" if season > 0 else "未知季"
    title = f"{series_name or '未命名剧集'} {season_label}"
    return {
        "key": f"episode-season:{series_key}:s{season:02d}",
        "title": title,
        "type": "Season",
        "season": season,
        "series_name": series_name,
    }


def _build_emby_duplicate_groups(
    items: list,
    max_groups: int = 80,
    all_episode_numbers_override: Optional[dict] = None,
) -> list:
    groups_by_key = {}
    all_episode_numbers_by_group = {
        str(k): set(v)
        for k, v in (all_episode_numbers_override or {}).items()
        if v
    }
    duplicate_episode_numbers_by_group = {}
    logical_items_by_key = {}
    for item in (items or []):
        if not isinstance(item, dict):
            continue
        group_meta = _emby_episode_group_meta(item)
        if not group_meta:
            continue
        episode_num = _app()._coerce_episode_int(item.get("IndexNumber")) or 0
        if episode_num > 0:
            all_episode_numbers_by_group.setdefault(group_meta["key"], set()).add(episode_num)

    for item in (items or []):
        if not isinstance(item, dict):
            continue
        item_id = str(item.get("Id") or "").strip()
        logical_key = _app()._emby_version_group_key(item) or (f"item:{item_id}" if item_id else "")
        if logical_key:
            logical_items_by_key.setdefault(logical_key, []).append(item)

    for logical_key, logical_items in logical_items_by_key.items():
        if not logical_items:
            continue
        item = logical_items[0]
        source_details = []
        seen_sources = set()
        for version_item in logical_items:
            for detail in _app()._emby_collapse_strm_proxy_versions(_app()._emby_media_source_details(version_item)):
                source_key = (
                    str(detail.get("item_id") or "").strip(),
                    str(detail.get("source_id") or "").strip(),
                    str(detail.get("path") or "").strip().lower(),
                )
                if source_key in seen_sources:
                    continue
                seen_sources.add(source_key)
                merged_detail = dict(detail)
                if version_item is not item:
                    merged_detail["is_primary"] = False
                source_details.append(merged_detail)
        total_versions = len(source_details)
        if total_versions < 2:
            continue
        item_id = str(item.get("Id") or "").strip()
        if not item_id:
            continue
        source_paths = [str(detail.get("path") or "").strip() for detail in source_details if str(detail.get("path") or "").strip()]
        title = _app()._emby_media_version_title(item)
        year = _emby_item_display_year_text(item)
        media_type = str(item.get("Type") or "").strip()
        group_meta = _emby_episode_group_meta(item)
        if group_meta:
            group_key = group_meta["key"]
            episode_num = _app()._coerce_episode_int(item.get("IndexNumber")) or 0
            if episode_num > 0:
                duplicate_episode_numbers_by_group.setdefault(group_key, set()).add(episode_num)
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
            group_key = logical_key if len(logical_items) > 1 else item_id
            group = groups_by_key.setdefault(group_key, {
                "key": group_key,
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
            "path": source_paths[0] if source_paths else _app()._emby_media_display_path(item),
            "paths": source_paths or _app()._emby_media_source_paths(item),
            "sources": source_details,
            "version_count": total_versions,
            "date_created": str(item.get("DateCreated") or "").strip(),
            "_sort_season": _app()._coerce_season_int(item.get("ParentIndexNumber")) or 0,
            "_sort_episode": _app()._coerce_episode_int(item.get("IndexNumber")) or 0,
        })
        group["count"] = int(group.get("count") or 0) + total_versions
        group["item_count"] = int(group.get("item_count") or 0) + 1

    groups = list(groups_by_key.values())
    for group in groups:
        group_key = str(group.get("key") or "")
        if not group_key:
            continue
        all_numbers = all_episode_numbers_by_group.get(group_key) or set()
        duplicate_numbers = duplicate_episode_numbers_by_group.get(group_key) or set()
        missing_numbers = sorted(num for num in all_numbers if num not in duplicate_numbers)
        if missing_numbers:
            group["single_version_episode_numbers"] = missing_numbers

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
        return (
            str((group or {}).get("title") or ""),
            int((group or {}).get("_sort_season") or 0),
            -int((group or {}).get("count") or 0),
        )

    groups.sort(key=_sort_key)
    for group in groups:
        group.pop("_sort_season", None)
        group.pop("_sort_series", None)
    try:
        limit_val = int(max_groups)
    except Exception:
        limit_val = 80
    return groups[:limit_val] if limit_val > 0 else groups
