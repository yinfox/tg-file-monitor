"""Chinese numeral, season/episode parsing, and resource season matching service.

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
    match = _app()._EPISODE_TOKEN_RE.search(raw)
    if not match:
        return None
    return _app()._coerce_episode_int(match.group(1) or match.group(2))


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

    for match in _app()._SEASON_RANGE_RE.finditer(raw):
        s_start = match.group(1)
        s_end = match.group(2)
        zh_start = match.group(3)
        zh_end = match.group(4)
        if s_start and s_end:
            start = _app()._coerce_season_int(s_start)
            end = _app()._coerce_season_int(s_end)
        else:
            start = _app()._coerce_season_int(_app()._chinese_numeral_to_int(zh_start))
            end = _app()._coerce_season_int(_app()._chinese_numeral_to_int(zh_end))
        if not start or not end:
            continue
        low, high = (start, end) if start <= end else (end, start)
        for val in range(low, high + 1):
            _add(val)

    for match in _app()._SEASON_PLAIN_RANGE_WITH_SUFFIX_RE.finditer(raw):
        start = _app()._coerce_season_int(match.group(1))
        end = _app()._coerce_season_int(match.group(2))
        if not start or not end:
            continue
        low, high = (start, end) if start <= end else (end, start)
        for val in range(low, high + 1):
            _add(val)

    for match in _app()._SEASON_ZH_RANGE_WITH_SUFFIX_RE.finditer(raw):
        start = _app()._coerce_season_int(_app()._chinese_numeral_to_int(match.group(1)))
        end = _app()._coerce_season_int(_app()._chinese_numeral_to_int(match.group(2)))
        if not start or not end:
            continue
        low, high = (start, end) if start <= end else (end, start)
        for val in range(low, high + 1):
            _add(val)

    for match in _app()._SEASON_TOKEN_RE.finditer(raw):
        s_token = match.group(1)
        zh_token = match.group(2)
        if s_token:
            _add(_app()._coerce_season_int(s_token))
            continue
        if zh_token:
            _add(_app()._coerce_season_int(_app()._chinese_numeral_to_int(zh_token)))

    for match in _app()._SEASON_TOTAL_RE.finditer(raw):
        token = match.group(1) or match.group(2)
        total = _app()._coerce_season_int(token)
        if not total and token:
            total = _app()._coerce_season_int(_app()._chinese_numeral_to_int(token))
        if not total:
            continue
        for val in range(1, total + 1):
            _add(val)

    if not found:
        for match in _app()._SEASON_EP_RE.finditer(raw):
            _add(_app()._coerce_season_int(match.group(1)))
    if not found:
        for match in _app()._SEASON_RELAXED_RE.finditer(raw):
            _add(_app()._coerce_season_int(match.group(1)))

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
        val = _app()._coerce_season_int(val)
        if not val:
            return
        if val in seen:
            return
        seen.add(val)
        found.append(val)

    for match in _app()._SEASON_PLAIN_RANGE_RE.finditer(raw_str):
        start = _app()._coerce_season_int(match.group(1))
        end = _app()._coerce_season_int(match.group(2))
        if not start or not end:
            continue
        low, high = (start, end) if start <= end else (end, start)
        for val in range(low, high + 1):
            _add(val)

    for val in _app()._extract_season_candidates(raw_str):
        _add(val)

    for match in _app()._SEASON_PLAIN_TOKEN_RE.finditer(raw_str):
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
    for match in _app()._SEASON_TOKEN_RE.finditer(raw):
        s_token = match.group(1)
        zh_token = match.group(2)
        if s_token:
            try:
                return int(s_token)
            except Exception:
                continue
        if zh_token:
            val = _app()._chinese_numeral_to_int(zh_token)
            if val:
                return val
    return None


def _strip_season_tokens(text: str) -> str:
    raw = (text or '').strip()
    if not raw:
        return ""
    cleaned = _app()._SEASON_TOKEN_RE.sub(' ', raw)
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
                entry_season = _app()._coerce_season_int(entry)
                if entry_season:
                    season_values.add(entry_season)
                elif isinstance(entry, str):
                    season_values.update(_app()._extract_season_candidates(entry))
        else:
            entry_season = _app()._coerce_season_int(val)
            if entry_season:
                season_values.add(entry_season)
            elif isinstance(val, str):
                season_values.update(_app()._extract_season_candidates(val))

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
        season_values.update(_app()._extract_season_candidates(joined_text))
    else:
        joined_text = ""

    if season in season_values:
        return True

    if season_values:
        for match in _app()._SEASON_OPEN_RANGE_RE.finditer(joined_text):
            start = _app()._coerce_season_int(match.group(1))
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
        res = _app()._resource_match_season(item, season)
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
                if _app()._coerce_season_int(entry):
                    return True
                if isinstance(entry, str) and _app()._extract_season_candidates(entry):
                    return True
        else:
            if _app()._coerce_season_int(val):
                return True
            if isinstance(val, str) and _app()._extract_season_candidates(val):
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
    if text_bits and _app()._extract_season_candidates(" ".join(text_bits)):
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
    label = _app()._format_season_label(season_list)
    reason = f"说明: 未找到所选季 ({label})" if label else "说明: 未找到所选季"
    hint = ""
    if isinstance(items, list):
        has_info = any(_app()._resource_has_season_info(item) for item in items if isinstance(item, dict))
        if not has_info:
            reason += "，资源未标注季"
            hint = "提示: 资源未标注季时可不填季或改用直链"
    return reason, hint


__all__ = [
    "_build_season_miss_reason",
    "_chinese_numeral_to_int",
    "_coerce_episode_int",
    "_coerce_season_int",
    "_extract_episode_index_from_name",
    "_extract_season_candidates",
    "_extract_season_request",
    "_format_season_label",
    "_parse_season_input",
    "_resource_has_season_info",
    "_resource_match_season",
    "_resource_match_seasons",
    "_strip_season_tokens",
]
