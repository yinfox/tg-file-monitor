"""Emby HTTP/TTL cache, gap-fill detection, bulk item fetchers, task submit/control, and poster scheduler service.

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
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple
from urllib.parse import quote, unquote, urlencode, urlparse, urlsplit, urlunsplit


def _app():
    mod = sys.modules.get("app.app")
    if mod is None:
        import app.app as mod
    return mod


def _emby_episode_path_allowed(item, prefixes: list) -> bool:
    """配置了路径白名单时，只保留 Path 命中前缀的条目；Path 缺失的条目保守保留，
    避免 Emby 个别条目不带 Path 时被误判为缺失而触发重复下载。
    前缀不匹配时按最后一段目录名整段匹配，兼容 Emby 容器挂载根与本机不同。
    （实现统一在 drama_subscriptions._emby_path_allowed）"""
    return _app().drama_subscriptions._emby_path_allowed(item, prefixes)


def _emby_filter_items_by_path_prefixes(items, prefixes: list) -> list:
    if not prefixes or not isinstance(items, list):
        return items if isinstance(items, list) else []
    return [item for item in items if _app()._emby_episode_path_allowed(item, prefixes)]


def _parse_emby_gap_ignore_list(raw) -> dict:
    tokens = re.split(r"[\n,;，；、]+", str(raw or ""))
    ignore_series_ids = set()
    ignore_series_titles = set()
    ignore_season_by_id = set()
    ignore_season_by_title = set()

    def _add_series_entry(entry: str) -> None:
        token = str(entry or "").strip()
        if not token:
            return
        ignore_series_ids.add(token.lower())
        norm_title = _app()._normalize_title_for_match(token)
        if norm_title:
            ignore_series_titles.add(norm_title)

    def _add_season_entry(entry: str, seasons: list) -> None:
        token = str(entry or "").strip()
        if not token or not seasons:
            return
        sid_token = token.lower()
        norm_title = _app()._normalize_title_for_match(token)
        for season in seasons:
            season_num = _app()._coerce_season_int(season)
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
            parsed = _app()._parse_season_input(right)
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
                parsed = _app()._parse_season_input(match.group(2))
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
    title_token = _app()._normalize_title_for_match(str(title or ""))
    season_num = _app()._coerce_season_int(season) or 0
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
        os.makedirs(_app().LOG_DIR, exist_ok=True)
        with open(_app().EMBY_GAP_FILL_LOG_FILE, 'a', encoding='utf-8') as f:
            for line in (lines or []):
                f.write(str(line).rstrip('\n') + '\n')
        _app()._trim_business_log_file_if_needed(_app().EMBY_GAP_FILL_LOG_FILE)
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
    if not os.path.exists(_app().EMBY_GAP_FILL_STATE_FILE):
        return {"requested": {}, "last_run": {}}
    try:
        with open(_app().EMBY_GAP_FILL_STATE_FILE, 'r', encoding='utf-8') as f:
            data = json.load(f)
    except Exception:
        return {"requested": {}, "last_run": {}}
    return _app()._cleanup_emby_gap_fill_state(data)


def _save_emby_gap_fill_state_data(data: dict) -> None:
    normalized = _app()._cleanup_emby_gap_fill_state(data)
    with _app()._EMBY_GAP_FILL_STATE_LOCK:
        try:
            _app()._atomic_write_json(_app().EMBY_GAP_FILL_STATE_FILE, normalized, indent=2)
        except Exception:
            pass


def _update_emby_gap_fill_state_data(mutator) -> dict:
    with _app()._EMBY_GAP_FILL_STATE_LOCK:
        state = _app()._load_emby_gap_fill_state_data()
        if not isinstance(state, dict):
            state = {"requested": {}, "last_run": {}}
        if callable(mutator):
            mutator(state)
        _app()._save_emby_gap_fill_state_data(state)
        return state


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
            premiere = _app()._parse_emby_datetime(item.get("PremiereDate"))
            # Unknown dates cannot prove the placeholder has aired.
            if not premiere or premiere > now_utc:
                continue

        season = _app()._coerce_season_int(item.get("ParentIndexNumber"))
        if not season:
            season = _app()._coerce_season_int(_app()._extract_season_request(str(item.get("Name") or "")))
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
        season = _app()._coerce_season_int(raw_season)
        if not season:
            season = _app()._coerce_season_int(_app()._extract_season_request(str(item.get("Name") or "")))
        if not season:
            continue
        episode = _app()._coerce_episode_int(item.get("IndexNumber"))
        if not episode:
            episode = _app()._extract_episode_index_from_name(str(item.get("Name") or ""))
        if not episode:
            continue
        premiere = _app()._parse_emby_datetime(item.get("PremiereDate"))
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
        season = _app()._coerce_season_int(item.get("IndexNumber"))
        if not season:
            season = _app()._coerce_season_int(item.get("ParentIndexNumber"))
        if not season:
            season = _app()._coerce_season_int(_app()._extract_season_request(str(item.get("Name") or "")))
        if not season:
            continue

        if only_aired:
            premiere = _app()._parse_emby_datetime(item.get("PremiereDate"))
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
        episode = _app()._coerce_episode_int(value)
        if not episode:
            episode = _app()._extract_episode_index_from_name(str(value or ""))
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
    episodes = _app()._normalize_episode_numbers(values)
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
            labels.append(_app()._format_episode_number(start))
        else:
            labels.append(f"{_app()._format_episode_number(start)}-{_app()._format_episode_number(end)}")
    return "、".join(label for label in labels if label)


def _format_emby_missing_episode_detail(values, total_count: int = 0) -> str:
    episodes = _app()._normalize_episode_numbers(values)
    label = _app()._format_episode_numbers(episodes)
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
            premiere = _app()._parse_emby_datetime(item.get("PremiereDate"))
            if not premiere or premiere > now_utc:
                continue
        season = _app()._coerce_season_int(item.get("ParentIndexNumber"))
        if not season:
            season = _app()._coerce_season_int(_app()._extract_season_request(str(item.get("Name") or "")))
        episode = _app()._coerce_episode_int(item.get("IndexNumber"))
        if not episode:
            episode = _app()._extract_episode_index_from_name(str(item.get("Name") or ""))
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
        raw_season = item.get("ParentIndexNumber")
        if raw_season is not None and str(raw_season).strip() == "0":
            continue
        season = _app()._coerce_season_int(raw_season)
        if not season:
            season = _app()._coerce_season_int(_app()._extract_season_request(str(item.get("Name") or "")))
        if not season:
            continue
        episode = _app()._coerce_episode_int(item.get("IndexNumber"))
        if not episode:
            episode = _app()._extract_episode_index_from_name(str(item.get("Name") or ""))
        if not episode:
            continue
        premiere = _app()._parse_emby_datetime(item.get("PremiereDate"))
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
            missing_by_season[season] = _app()._normalize_episode_numbers(missing)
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
        season = _app()._coerce_season_int(raw_season)
        if not season:
            season = _app()._coerce_season_int(_app()._extract_season_request(str(item.get("Name") or "")))
        episode = _app()._coerce_episode_int(item.get("IndexNumber"))
        if not episode:
            episode = _app()._extract_episode_index_from_name(str(item.get("Name") or ""))
        if not season or not episode:
            continue
        premiere = _app()._parse_emby_datetime(item.get("PremiereDate"))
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
            premiere = _app()._parse_emby_datetime(item.get("PremiereDate"))
            if premiere and premiere > now_utc:
                continue
        raw_season = item.get("ParentIndexNumber")
        if raw_season is not None and str(raw_season).strip() == "0":
            continue
        season = _app()._coerce_season_int(raw_season)
        if not season:
            season = _app()._coerce_season_int(_app()._extract_season_request(str(item.get("Name") or "")))
        episode = _app()._coerce_episode_int(item.get("IndexNumber"))
        if not episode:
            episode = _app()._extract_episode_index_from_name(str(item.get("Name") or ""))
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
        episode_num = _app()._coerce_episode_int(ep.get("episode_number"))
        if not episode_num:
            continue
        if not only_aired:
            expected.append(episode_num)
            continue
        air_date = _app()._parse_tmdb_date(ep.get("air_date") or "")
        if air_date is not None:
            has_known_air_date = True
        if air_date and air_date <= today:
            expected.append(episode_num)
    if not only_aired:
        return _app()._normalize_episode_numbers(expected)
    if has_known_air_date:
        return _app()._normalize_episode_numbers(expected)
    season_air = _app()._parse_tmdb_date(season_detail.get("air_date") or "")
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
        season_num = _app()._coerce_season_int(item.get("ParentIndexNumber"))
        if season_num and 0 < season_num <= 99:
            present_seasons.add(season_num)
    missing_counts = {}
    missing_numbers = {}
    for season_entry in seasons:
        if not isinstance(season_entry, dict):
            continue
        season_num = _app()._coerce_season_int(season_entry.get("season_number"))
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
        season_air = _app()._parse_tmdb_date(season_entry.get("air_date") or "")
        if season_air is None or season_air > today:
            # 未开播（或开播日期未知）的季不算缺失
            continue
        season_detail = _app()._tmdb_fetch_tv_season_detail(
            tmdb_api_key,
            str(tv_id or ""),
            season_num,
            language=tmdb_language,
        )
        expected_numbers = _app()._tmdb_expected_episode_numbers_for_season(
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
            premiere = _app()._parse_emby_datetime(item.get("PremiereDate"))
            if premiere and premiere > now_utc:
                continue
        is_missing = item.get("IsMissing")
        location_type = str(item.get("LocationType") or "").strip().lower()
        if is_missing is True or location_type in ("virtual", "missing"):
            continue
        raw_season = item.get("ParentIndexNumber")
        if raw_season is not None and str(raw_season).strip() == "0":
            continue
        season = _app()._coerce_season_int(raw_season)
        if not season:
            season = _app()._coerce_season_int(_app()._extract_season_request(str(item.get("Name") or "")))
        if not season:
            continue
        episode = _app()._coerce_episode_int(item.get("IndexNumber"))
        if not episode:
            episode = _app()._extract_episode_index_from_name(str(item.get("Name") or ""))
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
    now_ts = _app().time.time()
    refreshed = []
    for entry in missing_items or []:
        if not isinstance(entry, dict):
            refreshed.append(entry)
            continue
        item = dict(entry)
        key = _app()._extract_emby_gap_item_key(item)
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
            item["last_submitted_at"] = _app()._format_scheduler_ts(last_submit_ts)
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
    season_num = _app()._coerce_season_int(item.get("season"))
    if not season_num:
        season_label = str(item.get("season_label") or "").strip()
        if season_label:
            m = re.search(r"(\d{1,2})", season_label)
            if m:
                season_num = _app()._coerce_season_int(m.group(1))
    if not season_num:
        return ""
    return _app()._build_emby_gap_key(sid, season_num)


def _prune_emby_gap_missing_items(missing_items: list, submitted_items: list) -> tuple[list, int]:
    missing_list = list(missing_items) if isinstance(missing_items, list) else []
    submitted_list = list(submitted_items) if isinstance(submitted_items, list) else []
    if not missing_list or not submitted_list:
        return missing_list, 0

    submitted_keys = set()
    for entry in submitted_list:
        key = _app()._extract_emby_gap_item_key(entry)
        if key:
            submitted_keys.add(key)
    if not submitted_keys:
        return missing_list, 0

    pruned = []
    removed = 0
    for entry in missing_list:
        key = _app()._extract_emby_gap_item_key(entry)
        if key and key in submitted_keys:
            removed += 1
            continue
        pruned.append(entry)
    return pruned, removed


def _remove_emby_gap_item_from_scheduler_state(series_id: str, season: int) -> int:
    sid = str(series_id or "").strip()
    season_num = _app()._coerce_season_int(season) or 0
    if not sid or season_num <= 0:
        return 0
    current_state = _app().get_emby_gap_fill_scheduler_state()
    missing_items_state = current_state.get("last_missing_items") if isinstance(current_state.get("last_missing_items"), list) else []
    next_missing_items, removed = _app()._prune_emby_gap_missing_items(
        missing_items_state,
        [{"series_id": sid, "season": season_num}],
    )
    if removed > 0:
        _app()._set_emby_gap_fill_scheduler_state(last_missing_items=next_missing_items)
    return removed


def _emby_request_json(*args, **kwargs):
    guard = _app().ACTIVE_POSTER_GUARD.get()
    if guard:
        guard.pace('next_metadata_at', guard.policy['metadata_interval_seconds'])
    result = _app()._emby_request_json_impl(*args, **kwargs)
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
    base_has_emby_suffix = base.lower().endswith("/emby")
    if normalized_path.startswith("/emby/"):
        fallback = normalized_path[len("/emby"):]
        if fallback and fallback not in candidate_paths:
            candidate_paths.append(fallback)
    elif not base_has_emby_suffix:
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
            resp = _app()._requests_get(
                url,
                params=base_params,
                headers=headers,
                timeout=timeout,
                proxy_scope="service",
            )
        except Exception as e:
            last_error = f"{type(e).__name__}: {e}"
            break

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


def _emby_cache_token_sig(api_key: str) -> str:
    token = str(api_key or "").strip()
    if not token:
        return ""
    return hashlib.sha1(token.encode("utf-8", errors="ignore")).hexdigest()[:12]


def _emby_ttl_cache_get(key, ttl_seconds: int):
    if ttl_seconds <= 0:
        return None
    now = _app().time.time()
    with _app()._EMBY_SHORT_CACHE_LOCK:
        entry = _app()._EMBY_SHORT_CACHE.get(key)
        if not entry:
            return None
        created_at, value = entry
        if now - created_at > ttl_seconds:
            _app()._EMBY_SHORT_CACHE.pop(key, None)
            return None
        return copy.deepcopy(value)


def _emby_ttl_cache_set(key, value) -> None:
    with _app()._EMBY_SHORT_CACHE_LOCK:
        if len(_app()._EMBY_SHORT_CACHE) > 256:
            oldest_keys = sorted(
                _app()._EMBY_SHORT_CACHE,
                key=lambda item: _app()._EMBY_SHORT_CACHE[item][0],
            )[:64]
            for old_key in oldest_keys:
                _app()._EMBY_SHORT_CACHE.pop(old_key, None)
        _app()._EMBY_SHORT_CACHE[key] = (_app().time.time(), copy.deepcopy(value))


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
    cache_key = ("emby-json", base, _app()._emby_cache_token_sig(api_key), normalized_path, params_sig)
    cached = _app()._emby_ttl_cache_get(cache_key, ttl_seconds)
    if cached is not None:
        return True, cached, ""
    ok, payload, err = _app()._emby_request_json(
        base_url,
        api_key,
        path,
        params=params,
        timeout=timeout,
    )
    if ok and isinstance(payload, (dict, list)):
        _app()._emby_ttl_cache_set(cache_key, payload)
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
    base_has_emby_suffix = base.lower().endswith("/emby")
    if normalized_path.startswith("/emby/"):
        fallback = normalized_path[len("/emby"):]
        if fallback and fallback not in candidate_paths:
            candidate_paths.append(fallback)
    elif not base_has_emby_suffix:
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
            resp = _app()._requests_post(
                url,
                params=base_params,
                headers=headers,
                json=json_body if isinstance(json_body, dict) else {},
                timeout=timeout,
                proxy_scope="service",
            )
        except Exception as e:
            last_error = f"{type(e).__name__}: {e}"
            break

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


def _emby_resolve_user_id(base_url: str, api_key: str, preferred_user_id: str = "", timeout: int = 20) -> Tuple[str, str]:
    preferred = str(preferred_user_id or "").strip()
    # Emby user endpoints require a GUID. Keep already-valid IDs fast, while
    # resolving the username accepted by the configuration form.
    compact_preferred = preferred.replace("-", "")
    if preferred and re.fullmatch(r"[0-9a-fA-F]{32}", compact_preferred):
        return preferred, ""

    ok, payload, err = _app()._emby_request_json_cached(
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
    fetch_started_at = _app().time.time()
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
            if (_app().time.time() - fetch_started_at) > max_fetch_seconds:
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

            ok, payload, err = _app()._emby_request_json(base_url, api_key, user_path, params=params, timeout=25)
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
    uid = str(user_id or "").strip()
    params_base = {
        "Fields": "PremiereDate,ParentIndexNumber,IndexNumber,LocationType,IsMissing,Name,SeriesName,Path,MediaSources",
    }
    if uid and is_missing is not None:
        params_base["UserId"] = uid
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
        ok, payload, err = _app()._emby_request_json(base_url, api_key, path, params=params, timeout=25)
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
    return _app()._emby_fetch_episode_items(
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
        ("/Items", False, "全库未折叠索引"),
        ("/Items", True, "全库索引"),
        (f"/Users/{quote(uid, safe='')}/Items", False, "用户库索引"),
    ]
    last_errors = []
    for path, include_user_id, variant_label in variants:
        grouped = {}
        seen_keys = set()
        errors = []
        started_at = _app().time.time()
        collected = 0
        for parent_id in parent_ids:
            def _build_params(offset: int) -> dict:
                p = {
                    "Recursive": "true",
                    "IncludeItemTypes": "Episode",
                    "Fields": "PremiereDate,ParentIndexNumber,IndexNumber,LocationType,IsMissing,Name,SeriesName,SeriesId,Path,MediaSources",
                    "Limit": "2000",
                    "StartIndex": str(offset),
                }
                if include_user_id:
                    p["UserId"] = uid
                if parent_id:
                    p["ParentId"] = parent_id
                return p

            def _merge_items(items_page: list, page_idx: int, offset: int) -> None:
                nonlocal collected
                for item in items_page:
                    if not isinstance(item, dict):
                        continue
                    sid = str(item.get("SeriesId") or "").strip()
                    if not sid:
                        continue
                    item_id = str(item.get("Id") or "").strip()
                    dedupe_key = item_id or (
                        sid,
                        _app()._coerce_season_int(item.get("ParentIndexNumber")) or 0,
                        _app()._coerce_episode_int(item.get("IndexNumber")) or 0,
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
                            "pages": page_idx + 1,
                            "collected": collected,
                            "start_index": offset,
                        })
                    except Exception:
                        pass

            def _fetch_page(offset: int):
                if _app().time.time() - started_at > 300:
                    return offset, False, None, f"{variant_label}: Episode 索引查询超时"
                ok_p, payload_p, err_p = _app()._emby_request_json(
                    base_url, api_key, path, params=_build_params(offset), timeout=25
                )
                return offset, ok_p, payload_p, err_p

            _, ok, payload, err = _fetch_page(0)
            if not ok or not isinstance(payload, dict):
                errors.append(err or f"{variant_label}查询失败")
                continue
            first_items = payload.get("Items")
            if not isinstance(first_items, list):
                errors.append(f"{variant_label}响应格式异常")
                continue
            if not first_items:
                continue
            last_signature = (
                len(first_items),
                str((first_items[0] or {}).get("Id") or ""),
                str((first_items[-1] or {}).get("Id") or ""),
            )
            _merge_items(first_items, 0, 0)
            total = payload.get("TotalRecordCount")
            if isinstance(total, int) and total >= 0:
                if len(first_items) >= total:
                    continue
                step = len(first_items)
                remaining_offsets = list(range(step, total, step))[:299]
                if not remaining_offsets:
                    continue
                page_results = {}
                with ThreadPoolExecutor(max_workers=min(4, len(remaining_offsets))) as executor:
                    futures = [executor.submit(_fetch_page, off) for off in remaining_offsets]
                    for future in as_completed(futures):
                        off, ok_p, payload_p, err_p = future.result()
                        page_results[off] = (ok_p, payload_p, err_p)
                for idx, off in enumerate(remaining_offsets, start=1):
                    ok_p, payload_p, err_p = page_results[off]
                    if not ok_p or not isinstance(payload_p, dict):
                        errors.append(err_p or f"{variant_label}查询失败")
                        break
                    items = payload_p.get("Items")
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
                    _merge_items(items, idx, off)
                continue

            if len(first_items) < 2000:
                continue
            start_index = len(first_items)
            for page_index in range(1, 300):
                _, ok, payload, err = _fetch_page(start_index)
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
                _merge_items(items, page_index, start_index)
                start_index += len(items)
                if len(items) < 2000:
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
        fetch_started_at = _app().time.time()
        for parent_id in parent_ids:
            start_index = 0
            page_guard = 0
            no_new_pages = 0
            repeat_page_count = 0
            last_page_signature = None
            raw_parent_label = f"库 {parent_id}" if parent_id else "全部库"
            parent_label = f"{variant_label}/{raw_parent_label}"

            while True:
                if (_app().time.time() - fetch_started_at) > max_fetch_seconds:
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

                ok, payload, err = _app()._emby_request_json(base_url, api_key, path, params=params, timeout=25)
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
                        _app()._coerce_season_int(item.get("ParentIndexNumber")) or 0,
                        _app()._coerce_episode_int(item.get("IndexNumber")) or 0,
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
    ok, payload, err = _app()._emby_request_json(base_url, api_key, path, params=params, timeout=25)
    if not ok or not isinstance(payload, dict):
        return [], err or "查询季度列表失败"
    items = payload.get("Items")
    if not isinstance(items, list):
        return [], "Emby 季度响应格式异常"
    return items, ""


def _run_emby_gap_fill_once(config: dict, trigger: str = "manual", *, preview_only: bool = False) -> dict:
    from app.services.emby_gap_fill_service import run_emby_gap_fill_once
    return run_emby_gap_fill_once(_app(), config, trigger=trigger, preview_only=preview_only)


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
    now_ts = _app().time.time()
    now_str = _app()._format_scheduler_ts(now_ts)
    trigger_label = str(trigger or "manual_item").strip().lower() or "manual_item"

    sid = str(series_id or "").strip()
    show_title = str(title or "").strip()
    show_year = str(year or "").strip()
    season_num = _app()._coerce_season_int(season) or 0
    missing_numbers = _app()._normalize_episode_numbers(missing_episode_numbers or [])
    miss_count = max(0, int(missing_episodes or 0))
    if miss_count <= 0 and missing_numbers:
        miss_count = len(missing_numbers)
    missing_episode_label = _app()._format_emby_missing_episode_detail(missing_numbers, miss_count)
    if not sid or not show_title or season_num <= 0:
        return {
            "ok": False,
            "status": "error",
            "message": "缺少提交参数（剧名/季/series_id）",
        }

    runtime = _app()._get_self_service_runtime(config if isinstance(config, dict) else {})
    drama_cfg = config.get("drama_calendar") if isinstance(config, dict) else {}
    if not isinstance(drama_cfg, dict):
        drama_cfg = {}
    emby_cfg = _app()._normalize_emby_gap_fill_config(drama_cfg.get("emby_gap_fill"))
    configured_resource_provider = str(emby_cfg.get("resource_provider") or "self_service").strip().lower()
    effective_resource_provider = (
        runtime.get("resource_provider") or "hdhive"
        if configured_resource_provider == "self_service"
        else configured_resource_provider
    )
    if effective_resource_provider != "moviepilot":
        effective_resource_provider = _app()._normalize_self_service_resource_provider(effective_resource_provider)
    wants_hdhive_provider = effective_resource_provider == "hdhive"
    wants_moviepilot_provider = effective_resource_provider == "moviepilot"
    if not wants_moviepilot_provider and not runtime.get("enabled"):
        return {"ok": False, "status": "error", "message": "自助观影申请未启用，无法提交补缺"}
    if not wants_moviepilot_provider and not runtime.get("effective_targets"):
        return {"ok": False, "status": "error", "message": "未配置自助观影通知用户，无法提交补缺"}
    if wants_moviepilot_provider:
        moviepilot_runtime = _app()._resolve_moviepilot_sync_runtime(drama_cfg)
        if not moviepilot_runtime.get("enabled"):
            return {"ok": False, "status": "error", "message": "Emby 补缺选择 MoviePilot，但 MoviePilot 同步未启用"}
        if not moviepilot_runtime.get("base_url") or not moviepilot_runtime.get("api_token"):
            return {"ok": False, "status": "error", "message": "Emby 补缺选择 MoviePilot，但未配置地址或 API Token"}
    if wants_hdhive_provider:
        if not _app()._runtime_hdhive_open_api_ready(runtime):
            return {"ok": False, "status": "error", "message": "Emby 补缺选择影巢，但未配置 HDHive Open API 应用 Secret + OAuth Token、中转站或 Symedia 桥接"}
    ignore_rules = _app()._parse_emby_gap_ignore_list(emby_cfg.get("ignore_list"))
    if _app()._emby_gap_ignore_match(ignore_rules, sid, show_title, season_num):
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

    state = _app()._cleanup_emby_gap_fill_state(_app()._load_emby_gap_fill_state_data())
    requested_map = state.get("requested") if isinstance(state.get("requested"), dict) else {}
    key = _app()._build_emby_gap_key(sid, season_num)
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
    query = _app()._build_emby_gap_self_service_queries(show_title, show_year)
    missing_note = f"缺失 {miss_count} 集"
    if missing_episode_label:
        missing_note += f"：{missing_episode_label}"
    if wants_moviepilot_provider:
        series_identity = _app()._emby_fetch_series_identity(
            emby_cfg.get("base_url"), emby_cfg.get("api_key"), sid
        )
        mp_result = _app()._moviepilot_search_and_download_missing_episodes(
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
            _app()._append_emby_gap_fill_log([
                f"[{now_str}] [ERROR] MoviePilot 手动补缺失败 title={show_title} season={season_label} err={mp_result.get('message') or '未知错误'}"
            ])
            return {"ok": False, "status": "error", "message": str(mp_result.get("message") or "MoviePilot 补缺失败")}
        requested_map[key] = now_ts
        state["requested"] = requested_map
        _app()._save_emby_gap_fill_state_data(state)
        _app()._track_moviepilot_gap_download(
            sid, season_num,
            title=show_title, year=show_year,
            missing_episode_numbers=missing_numbers,
            tmdb_id=series_identity.get("tmdb_id") or "",
            original_title=series_identity.get("original_title") or "",
            picked=mp_result.get("picked") or [],
        )
        _app()._append_emby_gap_fill_log([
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
    series_tmdb_id = _app()._emby_fetch_series_tmdb_id(emby_cfg.get("base_url"), emby_cfg.get("api_key"), sid)
    if series_tmdb_id:
        _app()._append_emby_gap_fill_log([
            f"[{now_str}] [INFO] trigger={trigger_label} tmdb_id_resolved title={show_title} season={season_label} emby_id={sid} tmdb_id={series_tmdb_id}"
        ])
    else:
        _app()._append_emby_gap_fill_log([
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
    payload.update(_app()._build_115_transfer_payload(config))
    processing_detail = _app()._build_self_service_detail([
        f"片名: {show_title}",
        f"季: {season_label}",
        f"来源: Emby 手动补缺（{trigger_label}）",
        f"缺失集数: {miss_count}",
        f"具体缺集: {missing_episode_label}" if missing_episode_label else "",
    ])
    _app()._set_self_service_result(request_id, "processing", "Emby 手动补缺已提交，正在解析资源。", processing_detail)

    try:
        _app()._run_self_service_request(payload)
    except Exception as e:
        _app()._append_emby_gap_fill_log([
            f"[{now_str}] [ERROR] 手动提交补缺失败 title={show_title} season={season_label} err={type(e).__name__}: {e}"
        ])
        return {
            "ok": False,
            "status": "error",
            "message": f"提交失败：{type(e).__name__}: {e}",
        }

    requested_map[key] = now_ts
    state["requested"] = requested_map
    _app()._save_emby_gap_fill_state_data(state)
    _app()._append_emby_gap_fill_log([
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
    _app()._EMBY_GAP_FILL_PAUSE_EVENT.clear()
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
        missing_items_state, _ = _app()._prune_emby_gap_missing_items(missing_items_state, submitted_items_state)
    current_state = _app().get_emby_gap_fill_scheduler_state()
    previous_missing_items = current_state.get("last_missing_items") if isinstance(current_state.get("last_missing_items"), list) else []
    if _app()._should_preserve_previous_emby_missing_items(result, previous_missing_items):
        missing_items_state = list(previous_missing_items)
        if "已保留上次缺失列表" not in message:
            message = f"{message}（本次查漏结果为空，已保留上次缺失列表）"
        if status == "success":
            status = "warning"
        _app()._append_emby_gap_fill_log([
            f"[{_app()._format_scheduler_ts(_app().time.time())}] [WARN] 本次查漏结果为空，沿用上次缺失列表 count={len(missing_items_state)}"
        ])
    _app()._set_emby_gap_fill_scheduler_state(
        last_run_at=_app()._format_scheduler_ts(_app().time.time()),
        last_status=status,
        last_message=message,
        last_summary=summary_state,
        last_missing_items=missing_items_state,
        last_submitted_items=submitted_items_state,
        schedule_mode=current_state.get("schedule_mode", "interval"),
        next_run_at=current_state.get("next_run_at", "未启用"),
        enabled=current_state.get("enabled", False),
        running=False,
        paused=False,
        pause_requested=False,
        task_kind="",
    )
    return status, message


def _start_emby_gap_fill_background_task(*, trigger: str, preview_only: bool = False) -> bool:
    trigger_label = str(trigger or "manual").strip().lower() or "manual"
    run_mode = "preview" if preview_only else "apply"
    now_str = _app()._format_scheduler_ts(_app().time.time())
    _app()._ensure_emby_gap_fill_scheduler_started()
    with _app()._EMBY_GAP_FILL_SCHEDULER_LOCK:
        current_state = dict(_app()._EMBY_GAP_FILL_SCHEDULER_STATE)
        if current_state.get("running") or _app()._EMBY_GAP_FILL_RUN_LOCK.locked():
            return False
        _app()._EMBY_GAP_FILL_PAUSE_EVENT.clear()
        running_message = "后台执行中：Emby 查漏预览..." if preview_only else "后台执行中：Emby 自动补缺..."
        _app()._EMBY_GAP_FILL_SCHEDULER_STATE.update(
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
    _app()._append_emby_gap_fill_log([
        f"[{now_str}] [INFO] trigger={trigger_label} mode={run_mode} 后台任务已启动"
    ])
    _app()._append_emby_manage_log([
        _app()._emby_manage_log_line("INFO", "gap_fill", "后台任务已启动", trigger=trigger_label, mode=run_mode)
    ])

    def _worker() -> None:
        try:
            cfg = _app().load_config()
            result = _app()._run_emby_gap_fill_once(cfg, trigger=trigger_label, preview_only=preview_only)
        except Exception as e:
            err_ts = _app()._format_scheduler_ts(_app().time.time())
            _app()._append_emby_gap_fill_log([
                f"[{err_ts}] [ERROR] trigger={trigger_label} mode={run_mode} 后台任务异常: {type(e).__name__}: {e}"
            ])
            _app()._append_emby_manage_log([
                _app()._emby_manage_log_line("ERROR", "gap_fill", f"后台任务异常 {type(e).__name__}: {e}", trigger=trigger_label, mode=run_mode)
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
        _app()._update_emby_gap_fill_state_from_result(result)
        _app()._append_emby_manage_log([
            _app()._emby_manage_log_line(
                "INFO" if bool(result.get("ok")) else "WARN",
                "gap_fill",
                result.get("message") or "",
                trigger=trigger_label,
                mode=run_mode,
                status=result.get("status") or "",
            )
        ])
        _app()._release_python_memory()

    threading.Thread(
        target=_worker,
        name=f"emby-gap-fill-{trigger_label}",
        daemon=True,
    ).start()
    return True


def _pause_emby_gap_fill_task() -> tuple[bool, str]:
    state = _app().get_emby_gap_fill_scheduler_state()
    if not state.get("running"):
        return False, "当前没有正在运行的查漏任务。"
    if str(state.get("task_kind") or "") not in ("preview", "apply"):
        return False, "当前任务不支持暂停。"
    if state.get("paused") or state.get("pause_requested"):
        return False, "查漏任务已经暂停或正在暂停。"
    _app()._EMBY_GAP_FILL_PAUSE_EVENT.set()
    _app()._set_emby_gap_fill_scheduler_state(
        running=True,
        paused=False,
        pause_requested=True,
        last_status="pausing",
        last_message="正在等待当前请求完成，随后暂停...",
    )
    return True, "已请求暂停，当前请求完成后会保留进度。"


def _resume_emby_gap_fill_task() -> tuple[bool, str]:
    state = _app().get_emby_gap_fill_scheduler_state()
    if not state.get("running"):
        return False, "当前没有可继续的查漏任务。"
    if str(state.get("task_kind") or "") not in ("preview", "apply"):
        return False, "当前任务不支持继续。"
    if not (_app()._EMBY_GAP_FILL_PAUSE_EVENT.is_set() or state.get("paused") or state.get("pause_requested")):
        return False, "查漏任务当前未暂停。"
    _app()._EMBY_GAP_FILL_PAUSE_EVENT.clear()
    _app()._set_emby_gap_fill_scheduler_state(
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
) -> bool:
    sid = str(series_id or "").strip()
    show_title = str(title or "").strip()
    season_num = _app()._coerce_season_int(season) or 0
    missing_numbers = _app()._normalize_episode_numbers(missing_episode_numbers or [])
    miss_count = max(0, int(missing_episodes or 0))
    if miss_count <= 0 and missing_numbers:
        miss_count = len(missing_numbers)
    missing_episode_label = _app()._format_emby_missing_episode_detail(missing_numbers, miss_count)
    show_year = str(year or "").strip()
    trigger_label = str(trigger or "manual_item").strip().lower() or "manual_item"
    season_label = f"S{season_num:02d}" if season_num > 0 else ""
    now_str = _app()._format_scheduler_ts(_app().time.time())

    _app()._ensure_emby_gap_fill_scheduler_started()
    running_message = f"后台执行中：提交 {show_title} {season_label} 补缺..." if show_title and season_label else "后台执行中：提交补缺..."
    with _app()._EMBY_GAP_FILL_SCHEDULER_LOCK:
        current_state = dict(_app()._EMBY_GAP_FILL_SCHEDULER_STATE)
        if current_state.get("running") or _app()._EMBY_GAP_FILL_RUN_LOCK.locked():
            return False
        _app()._EMBY_GAP_FILL_SCHEDULER_STATE.update(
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
    _app()._append_emby_gap_fill_log([
        f"[{now_str}] [INFO] trigger={trigger_label} mode=item 后台单项补缺任务已启动 title={show_title} season={season_label} miss={miss_count} episodes={missing_episode_label or '-'}"
    ])

    def _worker() -> None:
        try:
            cfg = _app().load_config()
            result = _app()._submit_emby_gap_item(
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
            err_ts = _app()._format_scheduler_ts(_app().time.time())
            _app()._append_emby_gap_fill_log([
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
            submit_season = _app()._coerce_season_int(submitted_item.get("season") or season_num) or 0
            removed_count = _app()._remove_emby_gap_item_from_scheduler_state(submit_sid, submit_season)
            if removed_count > 0:
                message = f"{message}（已从缺失列表移除）"
        state_now = _app().get_emby_gap_fill_scheduler_state()
        _app()._set_emby_gap_fill_scheduler_state(
            last_run_at=_app()._format_scheduler_ts(_app().time.time()),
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
    return True


def _run_emby_poster_scheduler_once(config: dict) -> dict:
    guard = None
    token = None
    lock_handle = None
    try:
        import fcntl
        os.makedirs(_app().CONFIG_DIR, exist_ok=True)
        lock_handle = open(os.path.join(_app().CONFIG_DIR, 'emby_poster_guard.lock'), 'a')
        try:
            fcntl.flock(lock_handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise _app().PosterPaused('已有海报自动任务运行，本次已跳过')
        guard = _app().PosterGuard(os.path.join(_app().CONFIG_DIR, 'emby_poster_guard.json'), _app()._EMBY_POSTER_SCHEDULER_STOP_EVENT, policy=((config.get('drama_calendar') or {}).get('emby_gap_fill') or {}).get('poster_auto_protection'))
        guard.ready()
        token = _app().ACTIVE_POSTER_GUARD.set(guard)
        return _app()._run_emby_poster_scheduler_protected(config, guard)
    except _app().PosterPaused as exc:
        return {**(guard.summary if guard else {}), 'paused': True,
                'message': str(exc), 'retry_at': (guard.state.get('blocked_until', 0) if guard else 0)}
    finally:
        if token is not None:
            _app().ACTIVE_POSTER_GUARD.reset(token)
        if lock_handle is not None:
            lock_handle.close()
        _app()._release_python_memory()


def _run_emby_poster_scheduler_protected(config: dict, guard) -> dict:
    cfg = _app()._normalize_emby_gap_fill_config((config.get('drama_calendar') or {}).get('emby_gap_fill'))
    runtime = _app()._resolve_emby_poster_api_runtime(config)[0]
    if not runtime:
        return {'scanned': 0, 'candidates': 0, 'succeeded': 0, 'failed': 1, 'message': 'Emby 配置不完整'}
    libraries = sorted(_app()._parse_emby_library_ids(cfg.get('poster_scheduler_library_ids')))
    types = ','.join(sorted(set(str(cfg.get('poster_scheduler_item_types') or 'Movie,Series,Folder').split(','))))
    identity = [_app()._emby_poster_server_signature(runtime['base_url'], runtime['api_key']),
                runtime['user_id'], libraries, types, cfg.get('poster_scheduler_image_mode'),
                cfg.get('poster_path_mappings')]
    scan = _app().PosterScan(guard, identity, libraries, scan_limit=cfg['poster_scheduler_scan_limit'],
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
                success = _app()._process_scheduled_poster_candidate(runtime, cfg, guard, candidate)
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
            result, err = _app()._emby_fetch_poster_candidates(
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
    return bool(_app()._EMBY_DEAD_MEDIA_ERROR_RE.search(str(error or '').strip()))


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
    if re.search(r'(?:超时|timed?\s*out)', text, re.IGNORECASE):
        return False
    # 媒体源已失效（404 流、容器损坏、无可用流等）时重试永远不会成功，
    # 按终态处理，避免每轮扫描都反复失败并触发连续失败暂停。
    return _app()._emby_poster_error_is_unplayable(text)


def _process_scheduled_poster_candidate(runtime, cfg, guard, candidate):
    item, detail_err = _app()._emby_fetch_poster_item_detail(runtime['base_url'], runtime['api_key'], runtime['user_id'], candidate.get('id'))
    if not item:
        detail_err = detail_err or '详情查询失败'
        terminal = _app()._is_terminal_poster_candidate_error(detail_err)
        guard.finish_item(candidate.get('id'), detail_err, terminal=terminal)
        if terminal:
            candidate['_terminal_failure'] = True
        _app()._append_emby_manage_log([_app()._emby_manage_log_line('WARN', 'poster_scheduler', '媒体详情查询失败', item_id=candidate.get('id'), err=detail_err or '未知错误')])
        return False
    spec = _app()._emby_poster_image_spec(cfg.get('poster_scheduler_image_mode'))
    replace_existing = bool(cfg.get('poster_scheduler_replace_existing'))
    # Pending candidates can acquire posters from Emby or a manual job between runs.
    if not replace_existing:
        if str(item.get('Type') or '').strip() == 'Folder':
            has_existing = _app()._emby_folder_has_image_file(
                item,
                runtime.get('emby_cfg') or {},
                cfg.get('poster_scheduler_image_mode') or 'auto',
                allow_cloud_mounts=False,
            )
        else:
            has_existing = _app()._emby_item_has_image_type(item, spec['image_type'])
        if has_existing:
            guard.finish_item(candidate.get('id'))
            return True
    preview = {}; preview_err = ''
    for attempt in range(1):
        preview, preview_err = _app()._create_emby_poster_preview(runtime['base_url'], runtime['api_key'], runtime['user_id'], item,
            image_mode=cfg.get('poster_scheduler_image_mode'), fast_mode=True,
            allow_existing=cfg.get('poster_scheduler_replace_existing'))
        if preview:
            break
    if not preview:
        preview_err = preview_err or '截帧失败'
        terminal = _app()._is_terminal_poster_candidate_error(preview_err)
        item_type = str(item.get('Type') or '').strip()
        # 混合库 Folder 没有任何可播视频时属于空壳残留（目录空或只剩图片、nfo），
        # 不是需要人工处理的故障：静默跳过不写 WARN；开启“移除失效媒体”时顺手清掉空目录。
        if item_type == 'Folder' and '没有可用于截帧' in preview_err:
            guard.finish_item(candidate.get('id'), preview_err, terminal=True)
            candidate['_terminal_failure'] = True
            removed = False
            note = preview_err
            if cfg.get('poster_scheduler_remove_dead_items'):
                removed, note = _app()._emby_prune_empty_poster_folder(
                    item, runtime.get('emby_cfg') or {})
                if removed:
                    candidate['_removed'] = True
            _app()._append_emby_manage_log([_app()._emby_manage_log_line(
                'INFO', 'poster_scheduler',
                '已跳过并删除无视频空文件夹' if removed else '已跳过无视频文件夹',
                item_id=item.get('Id'), title=item.get('Name'), err=note)])
            return False
        # 自动移除仅针对“媒体文件本身已不存在/损坏”的错误，且只删电影条目。
        # 剧集/文件夹的失败往往只是某一分集坏了，删整个条目会误伤整季内容。
        if (cfg.get('poster_scheduler_remove_dead_items') and terminal
                and _app()._emby_dead_media_error(preview_err)
                and item_type == 'Movie'):
            deleted, delete_err = _app()._emby_delete_item(
                runtime['base_url'], runtime['api_key'], str(item.get('Id') or ''),
                user_id=runtime.get('user_id') or '',
            )
            if deleted:
                candidate['_terminal_failure'] = True
                candidate['_removed'] = True
                guard.finish_item(item.get('Id'))
                _app()._append_emby_manage_log([_app()._emby_manage_log_line('WARN', 'poster_scheduler', '已移除失效媒体（源文件不存在或损坏）', item_id=item.get('Id'), title=item.get('Name'), err=preview_err)])
                return False
            _app()._append_emby_manage_log([_app()._emby_manage_log_line('WARN', 'poster_scheduler', '失效媒体移除失败，已跳过并停止重试', item_id=item.get('Id'), title=item.get('Name'), err=delete_err or '未知错误')])
            candidate['_terminal_failure'] = True
            guard.finish_item(candidate.get('id'), preview_err, terminal=True)
            return False
        guard.finish_item(candidate.get('id'), preview_err, terminal=terminal)
        if terminal:
            candidate['_terminal_failure'] = True
        _app()._append_emby_manage_log([_app()._emby_manage_log_line('WARN', 'poster_scheduler', '海报截帧失败', item_id=item.get('Id'), title=item.get('Name'), err=preview_err or '未知错误', attempts=attempt + 1)])
        return False
    guard.finish_item(candidate.get('id'))
    try:
        with _app()._emby_local_poster_write():
            # A manual save may finish while this task is extracting a frame.
            # Recheck under the write lock before uploading a stale preview.
            item, detail_err = _app()._emby_fetch_poster_item_detail(
                runtime['base_url'], runtime['api_key'], runtime['user_id'], candidate.get('id')
            )
            if not item:
                _app()._append_emby_manage_log([_app()._emby_manage_log_line('WARN', 'poster_scheduler', '保存前媒体详情查询失败', item_id=candidate.get('id'), err=detail_err or '未知错误')])
                candidate['retry_at'] = max(float(candidate.get('retry_at') or 0), time.time() + int(guard.policy.get('item_failure_minutes') or 360) * 60)
                return False
            if not replace_existing:
                if str(item.get('Type') or '').strip() == 'Folder':
                    already_has = _app()._emby_folder_has_image_file(
                        item,
                        runtime.get('emby_cfg') or {},
                        cfg.get('poster_scheduler_image_mode') or 'auto',
                        allow_cloud_mounts=False,
                    )
                else:
                    already_has = _app()._emby_item_has_image_type(item, spec['image_type'])
                if already_has:
                    return True
            with open(_app()._emby_poster_preview_paths(preview['token'])[0], 'rb') as handle:
                image_bytes = handle.read(12 * 1024 * 1024 + 1)
            spec = _app()._emby_poster_image_spec(preview.get('image_mode') or
                _app()._resolve_emby_poster_image_mode(cfg.get('poster_scheduler_image_mode'), item))
            item = _app()._emby_enrich_poster_storage_detail(
                runtime['base_url'], runtime['api_key'], item
            )
            # Emby folders do not accept a Primary upload like movies/series;
            # their cover is the poster.jpg sidecar in the folder directory.
            target_type = str(item.get('Type') or '').strip()
            emby_saved_sidecar = False
            if target_type != 'Folder':
                uploaded, upload_err = _app()._emby_upload_primary_image(runtime['base_url'], runtime['api_key'], item['Id'], image_bytes, image_type=spec['image_type'])
                if not uploaded:
                    _app()._append_emby_manage_log([_app()._emby_manage_log_line('WARN', 'poster_scheduler', '媒体封面写回失败', item_id=item.get('Id'), title=item.get('Name'), err=upload_err or '未知错误')])
                    candidate['retry_at'] = max(float(candidate.get('retry_at') or 0), time.time() + int(guard.policy.get('item_failure_minutes') or 360) * 60)
                    return False
                primary_image_info, image_info_err = _app()._emby_fetch_primary_image_info(
                    runtime['base_url'], runtime['api_key'], item['Id'],
                    image_type=spec['image_type'],
                )
                emby_saved_sidecar = _app()._emby_primary_image_is_media_sidecar(
                    item, primary_image_info, image_mode=spec['mode']
                )
            sidecar_err = ''
            if not emby_saved_sidecar:
                _, sidecar_err = _app()._save_emby_poster_sidecar(
                    item, runtime.get('emby_cfg') or {}, image_bytes,
                    image_mode=spec['mode'],
                    replace_existing=cfg.get('poster_scheduler_replace_existing'),
                )
            if sidecar_err and '已经存在' not in sidecar_err:
                _app()._append_emby_manage_log([_app()._emby_manage_log_line('WARN', 'poster_scheduler', '媒体目录海报保存失败', item_id=item.get('Id'), title=item.get('Name'), err=sidecar_err)])
                candidate['retry_at'] = max(float(candidate.get('retry_at') or 0), time.time() + int(guard.policy.get('item_failure_minutes') or 360) * 60)
                return False
            return True
    except Exception as exc:
        _app()._append_emby_manage_log([_app()._emby_manage_log_line('WARN', 'poster_scheduler', '海报处理异常', item_id=item.get('Id'), title=item.get('Name'), err=f'{type(exc).__name__}: {exc}')])
    finally:
        _app()._delete_emby_poster_preview(preview.get('token'))

def _run_emby_poster_scheduler_now(config: dict) -> None:
    if not _app()._EMBY_POSTER_RUN_LOCK.acquire(False):
        _app()._append_emby_manage_log([_app()._emby_manage_log_line('WARN', 'poster_scheduler', '已有海报任务运行，本次立即执行已跳过')])
        return
    _app()._set_emby_poster_scheduler_state(running=True, last_status='running', last_message='立即执行中')
    try:
        result = _app()._run_emby_poster_scheduler_once(config)
        _app()._set_emby_poster_scheduler_state(
            last_run_at=_app()._format_scheduler_ts(_app().time.time()),
            last_status='paused' if result.get('paused') else ('success' if not result.get('failed') else 'warning'),
            last_message=result.get('message', ''),
            last_summary=result,
        )
        _app()._append_emby_manage_log([_app()._emby_manage_log_line(
            'INFO' if not result.get('failed') else 'WARN', 'poster_scheduler',
            '海报补全立即执行完成', scanned=result.get('scanned', 0),
            candidates=result.get('candidates', 0),
            succeeded=result.get('succeeded', 0), failed=result.get('failed', 0),
            detail=result.get('message', ''),
        )])
    except Exception as exc:
        _app()._set_emby_poster_scheduler_state(running=False, last_status='error', last_message=str(exc), last_run_at=_app()._format_scheduler_ts(_app().time.time()))
        _app()._append_emby_manage_log([_app()._emby_manage_log_line('ERROR', 'poster_scheduler', '海报补全立即执行异常', err=str(exc))])
    finally:
        _app()._set_emby_poster_scheduler_state(running=False)
        _app()._EMBY_POSTER_RUN_LOCK.release()

def _emby_poster_scheduler_loop():
    next_run_ts = 0.0; signature = None
    while not _app()._EMBY_POSTER_SCHEDULER_STOP_EVENT.is_set():
        config = _app().load_config(); cfg = _app()._normalize_emby_gap_fill_config((config.get('drama_calendar') or {}).get('emby_gap_fill'))
        enabled = bool(cfg.get('poster_scheduler_enabled')); cron_expr = _app()._normalize_cron_expr(cfg.get('poster_scheduler_cron_expr'))
        sig = (enabled, cfg.get('poster_scheduler_interval_minutes'), cron_expr,
               cfg.get('poster_scheduler_library_ids'), cfg.get('poster_scheduler_item_types'),
               cfg.get('poster_scheduler_image_mode'), cfg.get('poster_scheduler_replace_existing'),
               cfg.get('poster_scheduler_max_items'), cfg.get('poster_scheduler_fast_mode'),
               cfg.get('poster_scheduler_retry_count'), cfg.get('poster_scheduler_scan_limit'),
               cfg.get('poster_scheduler_review_hours'))
        if sig != signature:
            signature = sig
            if enabled:
                if cron_expr and _app()._cron_expr_valid(cron_expr):
                    next_run_ts = _app()._next_run_by_cron(cron_expr, _app().time.time())
                else:
                    next_run_ts = _app().time.time() + 5
            else:
                next_run_ts = 0
        if not enabled:
            poster_updates = {'enabled': False, 'next_run_at': '未启用'}
            if not _app()._EMBY_POSTER_RUN_LOCK.locked():
                poster_updates['running'] = False
            _app()._set_emby_poster_scheduler_state(**poster_updates)
            _app()._EMBY_POSTER_SCHEDULER_STOP_EVENT.wait(2)
            continue
        use_cron = bool(cron_expr)
        if use_cron and not _app()._cron_expr_valid(cron_expr):
            _app()._set_emby_poster_scheduler_state(enabled=True, last_status='error', last_message=f'Cron 表达式无效: {cron_expr}', next_run_at='Cron 表达式无效'); _app()._EMBY_POSTER_SCHEDULER_STOP_EVENT.wait(5); continue
        now = _app().time.time()
        if now < next_run_ts:
            _app()._set_emby_poster_scheduler_state(enabled=True, schedule_mode='cron' if use_cron else 'interval', next_run_at=_app()._format_scheduler_ts(next_run_ts)); _app()._EMBY_POSTER_SCHEDULER_STOP_EVENT.wait(min(5, max(1, int(next_run_ts-now)))); continue
        if not _app()._EMBY_POSTER_RUN_LOCK.acquire(False):
            next_run_ts = now + 30; continue
        _app()._set_emby_poster_scheduler_state(enabled=True, running=True)
        try: result = _app()._run_emby_poster_scheduler_once(config)
        except Exception as exc: result = {'scanned': 0, 'candidates': 0, 'succeeded': 0, 'failed': 1, 'message': str(exc)}
        finally: _app()._EMBY_POSTER_RUN_LOCK.release()
        _app()._append_emby_manage_log([
            _app()._emby_manage_log_line(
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
        interval_mins = max(1, min(int(cfg.get('poster_scheduler_interval_minutes') or 360), 525600))
        next_run_ts = _app()._next_run_by_cron(cron_expr, _app().time.time()) if use_cron else _app().time.time() + interval_mins * 60
        next_run_ts = max(next_run_ts, float(result.get('retry_at') or 0))
        _app()._set_emby_poster_scheduler_state(enabled=True, running=False, last_run_at=_app()._format_scheduler_ts(_app().time.time()), last_status='paused' if result.get('paused') else ('success' if not result.get('failed') else 'warning'), last_message=result.get('message'), last_summary=result, schedule_mode='cron' if use_cron else 'interval', next_run_at=_app()._format_scheduler_ts(next_run_ts))
    _app()._set_emby_poster_scheduler_state(running=False, next_run_at='已停止')


__all__ = [
    "_EMBY_DEAD_MEDIA_ERROR_RE",
    "_append_emby_gap_fill_log",
    "_build_emby_gap_key",
    "_cleanup_emby_gap_fill_state",
    "_count_emby_present_episode_numbers_by_season",
    "_count_emby_present_episodes_by_season",
    "_detect_emby_missing_whole_seasons",
    "_emby_cache_token_sig",
    "_emby_dead_media_error",
    "_emby_episode_path_allowed",
    "_emby_fetch_episode_index_bulk",
    "_emby_fetch_episode_items",
    "_emby_fetch_missing_episode_items",
    "_emby_fetch_missing_episode_items_bulk",
    "_emby_fetch_season_items",
    "_emby_fetch_series_items",
    "_emby_filter_items_by_path_prefixes",
    "_emby_gap_ignore_match",
    "_emby_missing_marker_fields_state",
    "_emby_post_json",
    "_emby_poster_scheduler_loop",
    "_emby_request_json",
    "_emby_request_json_cached",
    "_emby_request_json_impl",
    "_emby_resolve_user_id",
    "_emby_ttl_cache_get",
    "_emby_ttl_cache_set",
    "_extract_emby_gap_item_key",
    "_extract_emby_missing_episode_numbers",
    "_extract_emby_missing_episode_numbers_by_index_gap",
    "_extract_emby_missing_episode_numbers_from_index",
    "_extract_emby_missing_seasons",
    "_extract_emby_missing_seasons_by_index_gap",
    "_extract_emby_missing_seasons_from_season_items",
    "_extract_emby_tmdb_id",
    "_filter_visible_gap_missing_items",
    "_format_emby_missing_episode_detail",
    "_format_episode_number",
    "_format_episode_numbers",
    "_is_terminal_poster_candidate_error",
    "_load_emby_gap_fill_state_data",
    "_normalize_episode_numbers",
    "_parse_emby_datetime",
    "_parse_emby_gap_ignore_list",
    "_pause_emby_gap_fill_task",
    "_process_scheduled_poster_candidate",
    "_prune_emby_gap_missing_items",
    "_refresh_gap_missing_cooldown_flags",
    "_remove_emby_gap_item_from_scheduler_state",
    "_resume_emby_gap_fill_task",
    "_run_emby_gap_fill_once",
    "_run_emby_poster_scheduler_now",
    "_run_emby_poster_scheduler_once",
    "_run_emby_poster_scheduler_protected",
    "_save_emby_gap_fill_state_data",
    "_update_emby_gap_fill_state_data",
    "_should_preserve_previous_emby_missing_items",
    "_start_emby_gap_fill_background_task",
    "_start_emby_gap_item_background_task",
    "_submit_emby_gap_item",
    "_tmdb_expected_episode_numbers_for_season",
    "_update_emby_gap_fill_state_from_result",
]
