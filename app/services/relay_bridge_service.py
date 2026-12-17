"""HDHive / Symedia relay bridge logging, 115 title lookup, and log card rendering service.

Extracted from ``app/app.py`` while preserving full symbol compatibility via
re-exports in ``app/app.py``.
"""

from __future__ import annotations

import copy
import datetime
import hashlib
import html
import json
import os
import re
import sys
import threading
import time
from typing import Optional
from urllib.parse import parse_qs, unquote, urlencode, urlsplit, urlunsplit

from flask import has_request_context, request


def _app():
    mod = sys.modules.get("app.app")
    if mod is None:
        import app.app as mod
    return mod


def _append_relay_bridge_log(lines) -> None:
    try:
        os.makedirs(_app().LOG_DIR, exist_ok=True)
        with open(_app().HDHIVE_RELAY_BRIDGE_LOG_FILE, 'a', encoding='utf-8') as f:
            for line in (lines or []):
                f.write(str(line).rstrip('\n') + '\n')
        _app()._trim_business_log_file_if_needed(_app().HDHIVE_RELAY_BRIDGE_LOG_FILE)
    except Exception:
        pass


def _relay_bridge_clean_log_value(value) -> str:
    text = re.sub(r"\s+", " ", str("" if value is None else value)).strip()
    return text[:800]


_MEDIA_TITLE_META_BOUNDARY_RE = re.compile(
    r"(?:^|\s)(?:HiveWeb\s*)?(?:剧情简介|简介|介绍|概述|描述|分享|标签|字幕|大小|TMDB|豆瓣|导演|主演)\s*[:：].*$",
    re.IGNORECASE,
)
_MEDIA_TITLE_TYPE_PREFIX_RE = re.compile(
    r"^\s*(?:影片\s*)?[\[【](?:剧集|电影|动漫|动画|综艺|纪录片|短剧|资源)[\]】]\s*"
)
_MEDIA_TITLE_SEASON_TOKEN_RE = re.compile(
    r"S\d{1,2}(?:E\d{1,3})?(?:[-_. ]?E?\d{1,3})?",
    re.IGNORECASE,
)
_MEDIA_TITLE_EPISODE_TOKEN_RE = re.compile(
    r"S\d{1,2}E\d{1,3}(?:[-_. ]?E?\d{1,3})?",
    re.IGNORECASE,
)


def _relay_bridge_compact_title_text(value) -> str:
    text = re.sub(r"\s+", " ", str(value or "")).strip()
    if not text:
        return ""
    text = html.unescape(text).replace("\u3000", " ").strip()
    text = _MEDIA_TITLE_META_BOUNDARY_RE.sub("", text).strip()
    text = _MEDIA_TITLE_TYPE_PREFIX_RE.sub("", text).strip()
    try:
        release_title = _app()._transfer_log_title_from_release_name(text)
    except Exception:
        release_title = ""
    if release_title:
        text = release_title
    text = _MEDIA_TITLE_TYPE_PREFIX_RE.sub("", text).strip()
    return re.sub(r"\s+", " ", text).strip(" -_")


_RELAY_BRIDGE_TITLE_KEYS = (
    "title",
    "name",
    "media_title",
    "media_name",
    "movie_title",
    "movie_name",
    "resource_title",
    "resource_name",
    "display_title",
    "original_title",
    "release_name",
    "subtitle",
    "movieTitle",
    "mediaTitle",
    "resourceTitle",
)
_RELAY_BRIDGE_URL_KEYS = (
    "url",
    "resource_url",
    "resourceUrl",
    "share_url",
    "shareUrl",
    "share_link",
    "shareLink",
    "full_url",
    "fullUrl",
    "hdhive_url",
    "hdhiveUrl",
    "cloud_link",
    "cloudLink",
    "link",
    "base_link",
    "baseLink",
    "download_url",
    "downloadUrl",
    "href",
)


def _is_generic_hdhive_title(value) -> bool:
    return _app()._hdhive_openapi.is_generic_hdhive_title(value)


def _relay_bridge_is_title_value(value) -> bool:
    text = _relay_bridge_compact_title_text(value)
    if not text:
        return False
    if _is_generic_hdhive_title(text):
        return False
    lowered = text.lower()
    if lowered.startswith(("http://", "https://")):
        return False
    if _app()._normalize_hdhive_test_slug(text) == text and re.fullmatch(r"[A-Za-z0-9_-]{12,}", text):
        return False
    if _app()._is_115_url(text) or _app()._is_123_url(text) or _app()._is_hdhive_resource_url(text):
        return False
    return True


def _relay_bridge_title_from_mapping(mapping: dict) -> str:
    if not isinstance(mapping, dict):
        return ""
    try:
        title = _relay_bridge_compact_title_text(_app()._resource_title(mapping))
    except Exception:
        title = ""
    if _relay_bridge_is_title_value(title):
        return str(title).strip()
    for key in _RELAY_BRIDGE_TITLE_KEYS:
        text = _relay_bridge_compact_title_text(mapping.get(key))
        if _relay_bridge_is_title_value(text):
            return text
    return ""


def _relay_bridge_meta_cache_keys_from_value(value) -> list:
    text = str(value or "").strip()
    if not text:
        return []
    keys = []
    slug = _app()._normalize_hdhive_test_slug(text)
    if slug:
        keys.append(f"slug:{slug}")
    if text.startswith(("http://", "https://")):
        try:
            parsed = urlsplit(text)
            normalized = urlunsplit((parsed.scheme.lower(), parsed.netloc.lower(), parsed.path.rstrip("/"), parsed.query, ""))
            keys.append(f"url:{normalized}")
            no_query = urlunsplit((parsed.scheme.lower(), parsed.netloc.lower(), parsed.path.rstrip("/"), "", ""))
            if no_query != normalized:
                keys.append(f"url:{no_query}")
        except Exception:
            keys.append(f"url:{text}")
    return list(dict.fromkeys(keys))


def _relay_bridge_meta_cache_keys_from_mapping(mapping: dict) -> list:
    if not isinstance(mapping, dict):
        return []
    values = []
    for key in ("slug", "resource_slug", "resourceSlug"):
        values.append(mapping.get(key))
    for key in _RELAY_BRIDGE_URL_KEYS:
        values.append(mapping.get(key))
    try:
        values.append(_app()._build_hdhive_full_url(mapping))
    except Exception:
        pass
    try:
        values.append(_app()._symedia_bridge_extract_115_share_url(mapping))
    except Exception:
        pass
    keys = []
    for value in values:
        keys.extend(_relay_bridge_meta_cache_keys_from_value(value))
    return list(dict.fromkeys(keys))


def _relay_bridge_remember_resource_meta(item: dict, *, fallback_title: str = "", fallback_points=None) -> None:
    if not isinstance(item, dict):
        return
    fallback_title = _relay_bridge_compact_title_text(fallback_title)
    title = _relay_bridge_title_from_mapping(item) or (fallback_title if _relay_bridge_is_title_value(fallback_title) else "")
    unlock_points = _app()._hdhive_open_api_extract_unlock_points(item)
    if unlock_points is None:
        unlock_points = _app()._coerce_hdhive_unlock_points(fallback_points)
    storage = str(item.get("storage") or item.get("storage_type") or item.get("pan_type") or item.get("cloud_type") or "").strip()
    if not storage:
        full_url = _app()._build_hdhive_full_url(item) or _app()._symedia_bridge_extract_115_share_url(item)
        if full_url:
            storage = "115" if _app()._is_115_url(full_url) else "123" if _app()._is_123_url(full_url) else (_app()._symedia_bridge_storage_from_url(full_url) or "")
    if not title and unlock_points is None and not storage:
        return
    meta = {
        "title": title,
        "unlock_points": unlock_points,
        "storage": storage,
    }
    for key in _relay_bridge_meta_cache_keys_from_mapping(item):
        _app()._cache_set(
            _app()._RELAY_BRIDGE_RESOURCE_META_CACHE,
            _app()._RELAY_BRIDGE_RESOURCE_META_CACHE_LOCK,
            key,
            meta,
            max_items=_app()._RELAY_BRIDGE_RESOURCE_META_CACHE_MAX_ITEMS,
        )


def _relay_bridge_lookup_resource_meta(*values) -> dict:
    merged = {}
    keys = []
    for value in values:
        if isinstance(value, dict):
            keys.extend(_relay_bridge_meta_cache_keys_from_mapping(value))
        else:
            keys.extend(_relay_bridge_meta_cache_keys_from_value(value))
    for key in dict.fromkeys(keys):
        meta = _app()._cache_get(
            _app()._RELAY_BRIDGE_RESOURCE_META_CACHE,
            _app()._RELAY_BRIDGE_RESOURCE_META_CACHE_LOCK,
            key,
            _app().RELAY_BRIDGE_RESOURCE_META_CACHE_TTL_SECONDS,
        )
        if not isinstance(meta, dict):
            continue
        if not merged.get("title"):
            title = _relay_bridge_compact_title_text(meta.get("title"))
            if _relay_bridge_is_title_value(title):
                merged["title"] = title
        if merged.get("unlock_points") is None and meta.get("unlock_points") is not None:
            merged["unlock_points"] = _app()._coerce_hdhive_unlock_points(meta.get("unlock_points"))
        if not merged.get("storage") and meta.get("storage"):
            merged["storage"] = str(meta.get("storage") or "").strip()
        if merged.get("title") and merged.get("unlock_points") is not None and merged.get("storage"):
            break
    return merged


def _relay_bridge_115_share_title_cache_keys(share_url: str) -> list:
    text = str(share_url or "").strip()
    if not text:
        return []
    try:
        if not _app()._is_115_url(text):
            return []
    except Exception:
        return []
    if "://" not in text:
        text = "https://" + text.lstrip("/")
    keys = []
    try:
        parsed = urlsplit(text)
        scheme = (parsed.scheme or "https").lower()
        netloc = parsed.netloc.lower()
        path = parsed.path.rstrip("/")
        normalized = urlunsplit((scheme, netloc, path, parsed.query, ""))
        if normalized:
            keys.append(f"115:{normalized}")
        no_query = urlunsplit((scheme, netloc, path, "", ""))
        if no_query and no_query != normalized:
            keys.append(f"115:{no_query}")
    except Exception:
        keys.append(f"115:{text}")
    return list(dict.fromkeys(keys))


def _relay_bridge_cached_115_share_title(share_url: str) -> tuple[str, bool]:
    keys = _relay_bridge_115_share_title_cache_keys(share_url)
    if not keys:
        return "", False
    now = time.time()
    with _app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE_LOCK:
        for key in keys:
            entry = _app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE.get(key)
            if not isinstance(entry, dict):
                continue
            value = entry.get("value")
            value = value if isinstance(value, dict) else {}
            title = str(value.get("title") or "").strip()
            ttl = (
                _app().RELAY_BRIDGE_115_SHARE_TITLE_CACHE_TTL_SECONDS
                if title
                else _app().RELAY_BRIDGE_115_SHARE_TITLE_NEGATIVE_CACHE_TTL_SECONDS
            )
            try:
                expired = ttl > 0 and now - float(entry.get("ts") or 0) > ttl
            except Exception:
                expired = True
            if expired:
                _app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE.pop(key, None)
                continue
            return title, True
    return "", False


def _relay_bridge_115_share_title_cache_rev() -> int:
    with _app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE_LOCK:
        try:
            return int(_app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE_REV)
        except Exception:
            return 0


def _relay_bridge_remember_115_share_title(share_url: str, title: str, *, items=None, error: str = "") -> None:
    keys = _relay_bridge_115_share_title_cache_keys(share_url)
    if not keys:
        return
    title = _relay_bridge_compact_title_text(title)
    value = {
        "title": title if _relay_bridge_is_title_value(title) else "",
        "items": items if isinstance(items, list) else [],
        "error": _relay_bridge_clean_log_value(error),
    }
    store_keys = keys if value["title"] else keys[:1]
    with _app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE_LOCK:
        for key in store_keys:
            _app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE[key] = {"ts": time.time(), "value": copy.deepcopy(value)}
        if (
            isinstance(_app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE_MAX_ITEMS, int)
            and _app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE_MAX_ITEMS > 0
            and len(_app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE) > _app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE_MAX_ITEMS
        ):
            try:
                cache_items = sorted(
                    _app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE.items(),
                    key=lambda kv: float((kv[1] or {}).get("ts") or 0),
                    reverse=True,
                )
                _app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE.clear()
                for key, entry in cache_items[:_app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE_MAX_ITEMS]:
                    _app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE[key] = entry
            except Exception:
                while len(_app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE) > _app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE_MAX_ITEMS:
                    try:
                        _app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE.pop(next(iter(_app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE)))
                    except Exception:
                        break
        _app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE_REV += 1
    if value["title"]:
        _relay_bridge_remember_resource_meta({
            "title": value["title"],
            "share_url": share_url,
            "url": share_url,
            "storage": "115",
        })


def _relay_bridge_title_from_share_items(items) -> str:
    summary = _app()._transfer_log_items_summary(items, fallback="", limit=4)
    return _app()._transfer_log_pick_title(summary) or summary


def _relay_bridge_115_transfer_log_lookup_keys(value) -> list:
    text = str(value or "").strip()
    if not text or not _app()._is_115_url(text):
        return []
    if "://" not in text:
        text = "https://" + text.lstrip("/")

    keys = []
    try:
        parsed = urlsplit(text)
        scheme = (parsed.scheme or "https").lower()
        netloc = (parsed.netloc or "").lower()
        path = parsed.path.rstrip("/")
        normalized = urlunsplit((scheme, netloc, path, parsed.query, ""))
        if normalized:
            keys.append(f"url:{normalized}")

        share_code = ""
        match = re.search(r"/s/([^/?#]+)", path)
        if match:
            share_code = unquote(match.group(1)).strip().lower()

        receive_code = ""
        query = parse_qs(parsed.query or "")
        for key in ("password", "pwd", "receive_code", "code"):
            values = query.get(key)
            if values:
                receive_code = str(values[0] or "").strip().lower()
                break

        if share_code and receive_code:
            keys.append(f"share:{share_code}:{receive_code}")
        if share_code:
            keys.append(f"share:{share_code}")
    except Exception:
        keys.append(f"url:{text}")
    return list(dict.fromkeys(keys))


def _relay_bridge_transfer_log_record_urls(record: dict) -> list:
    if not isinstance(record, dict):
        return []
    values = [
        record.get("link"),
        record.get("share_url"),
        record.get("resource_url"),
        record.get("url"),
        record.get("full_url"),
    ]
    extra = record.get("extra") if isinstance(record.get("extra"), dict) else {}
    for key in ("original_url", "link", "share_url", "resource_url", "url", "full_url"):
        values.append(extra.get(key))
    return [str(value or "").strip() for value in values if str(value or "").strip()]


_RELAY_BRIDGE_115_URL_RE = re.compile(
    r"https?://(?:share\.115\.com/\S+|(?:www\.)?115\.com/s/\S+|115cdn\.com/s/\S+)",
    re.IGNORECASE,
)


def _relay_bridge_clean_url_candidate(value) -> str:
    text = html.unescape(str(value or "")).strip()
    for _ in range(4):
        updated = text.replace("\\/", "/").replace("\\\\/", "/")
        if updated == text:
            break
        text = updated
    return text.strip().strip('\'"<>),，。；;、')


def _relay_bridge_extract_115_urls_from_text(value) -> list:
    text = str(value or "")
    if not text:
        return []
    urls = []
    for match in _RELAY_BRIDGE_115_URL_RE.finditer(text):
        url = _relay_bridge_clean_url_candidate(match.group(0))
        if url and _app()._is_115_url(url):
            urls.append(url)
    if _app()._is_115_url(text):
        urls.append(_relay_bridge_clean_url_candidate(text))
    return list(dict.fromkeys(urls))


def _relay_bridge_iter_transfer_log_strings(value, *, max_items: int = 800):
    seen = 0
    stack = [value]
    while stack and seen < max_items:
        current = stack.pop()
        if isinstance(current, dict):
            stack.extend(current.values())
            continue
        if isinstance(current, (list, tuple, set)):
            stack.extend(current)
            continue
        if isinstance(current, (str, int, float)):
            seen += 1
            yield str(current)


def _relay_bridge_transfer_log_record_all_urls(record: dict) -> list:
    urls = []
    for value in _relay_bridge_transfer_log_record_urls(record):
        urls.extend(_relay_bridge_extract_115_urls_from_text(value))
    for text in _relay_bridge_iter_transfer_log_strings(record):
        urls.extend(_relay_bridge_extract_115_urls_from_text(text))
    return list(dict.fromkeys(urls))


def _relay_bridge_transfer_log_title_from_raw(record: dict) -> str:
    if not isinstance(record, dict):
        return ""

    candidates = [
        record.get("movie_title"),
        record.get("media_title"),
        record.get("title"),
        record.get("name"),
        record.get("content"),
    ]
    extra = record.get("extra") if isinstance(record.get("extra"), dict) else {}
    candidates.extend([
        extra.get("title"),
        extra.get("request_title"),
        extra.get("media_title"),
        extra.get("query"),
        extra.get("primary"),
    ])
    items_summary = _app()._transfer_log_items_summary(record.get("items"), "")
    if items_summary:
        candidates.append(items_summary)

    title_keys = {
        "movie_title", "media_title", "title", "name", "content", "request_title",
        "primary", "query", "resource_title", "resource_name", "display_title",
    }
    stack = [extra]
    seen = 0
    while stack and seen < 200:
        current = stack.pop()
        seen += 1
        if isinstance(current, dict):
            for key, value in current.items():
                if str(key or "") in title_keys:
                    candidates.append(value)
                if isinstance(value, (dict, list, tuple)):
                    stack.append(value)
        elif isinstance(current, (list, tuple)):
            stack.extend(current)

    title = _app()._transfer_log_pick_title(*candidates)
    return title if title != "未记录影片名" and _relay_bridge_is_title_value(title) else ""


def _relay_bridge_raw_transfer_log_records() -> list:
    try:
        if not os.path.exists(_app().TRANSFER_LOG_FILE):
            return []
        rows = []
        for line in _app()._tail_file_lines(_app().TRANSFER_LOG_FILE, max_lines=_app().TRANSFER_LOG_QUERY_MAX_LINES, max_bytes=_app().TRANSFER_LOG_QUERY_MAX_BYTES):
            text = str(line or "").strip()
            if not text:
                continue
            try:
                raw = json.loads(text)
            except Exception:
                continue
            if isinstance(raw, dict):
                rows.append(raw)
        return list(reversed(rows))
    except Exception:
        return []


def _relay_bridge_raw_transfer_log_lines() -> list:
    try:
        if not os.path.exists(_app().TRANSFER_LOG_FILE):
            return []
        return list(reversed(_app()._tail_file_lines(
            _app().TRANSFER_LOG_FILE,
            max_lines=_app().TRANSFER_LOG_QUERY_MAX_LINES,
            max_bytes=_app().TRANSFER_LOG_QUERY_MAX_BYTES,
        )))
    except Exception:
        return []


def _relay_bridge_115_share_codes_from_text(value) -> list:
    text = html.unescape(str(value or ""))
    if not text:
        return []
    codes = []

    variants = [text]
    normalized = text
    for _ in range(4):
        updated = normalized.replace("\\/", "/").replace("\\\\/", "/")
        if updated == normalized:
            break
        normalized = updated
        variants.append(normalized)

    for current in variants:
        if not current:
            continue
        if _app()._is_115_url(current):
            try:
                parsed = urlsplit(current if "://" in current else "https://" + current.lstrip("/"))
                match = re.search(r"/s/([^/?#\s\"'<>]+)", parsed.path)
                if match:
                    codes.append(unquote(match.group(1)).strip().lower())
            except Exception:
                pass
        for match in re.finditer(
            r"(?:115cdn\.com|(?:www\.)?115\.com)/s/([0-9A-Za-z_-]{3,})",
            current,
            flags=re.IGNORECASE,
        ):
            codes.append(str(match.group(1) or "").strip().lower())
        if "115" in current.lower():
            for match in re.finditer(r"/s/([0-9A-Za-z_-]{3,})", current, flags=re.IGNORECASE):
                codes.append(str(match.group(1) or "").strip().lower())

    return list(dict.fromkeys(codes))


def _relay_bridge_transfer_log_title_from_json_line(line: str) -> str:
    text = str(line or "").strip()
    if not text:
        return ""
    try:
        raw = json.loads(text)
    except Exception:
        raw = None
    if isinstance(raw, dict):
        title = _relay_bridge_transfer_log_title_from_raw(raw)
        if title:
            return title

    candidates = []
    for key in ("movie_title", "media_title", "title", "name", "content"):
        match = re.search(rf'"{key}"\s*:\s*"((?:\\.|[^"\\])*)"', text)
        if not match:
            continue
        try:
            candidates.append(json.loads(f'"{match.group(1)}"'))
        except Exception:
            candidates.append(match.group(1))
    title = _app()._transfer_log_pick_title(*candidates)
    return title if title != "未记录影片名" and _relay_bridge_is_title_value(title) else ""


def _relay_bridge_transfer_log_title_by_share_code_scan(share_url: str) -> str:
    codes = _relay_bridge_115_share_codes_from_text(share_url)
    if not codes:
        return ""
    code_set = set(codes)
    for line in _relay_bridge_raw_transfer_log_lines():
        line_codes = set(_relay_bridge_115_share_codes_from_text(line))
        if not (code_set & line_codes):
            continue
        title = _relay_bridge_transfer_log_title_from_json_line(line)
        if title:
            return title
    return ""


def _relay_bridge_transfer_log_share_code_title_index() -> dict:
    index = {}

    for line in _relay_bridge_raw_transfer_log_lines():
        title = _relay_bridge_transfer_log_title_from_json_line(line)
        if not title:
            continue
        for code in _relay_bridge_115_share_codes_from_text(line):
            index.setdefault(code, title)

    try:
        records = _app()._read_transfer_log_records()
    except Exception:
        records = []
    for record in records or []:
        title = str(record.get("title") or "").strip()
        if title == "未记录影片名" or not _relay_bridge_is_title_value(title):
            continue
        try:
            blob = json.dumps(record, ensure_ascii=False, default=str)
        except Exception:
            blob = str(record)
        for code in _relay_bridge_115_share_codes_from_text(blob):
            index.setdefault(code, title)

    return index


def _relay_bridge_transfer_log_title_index() -> dict:
    index = {}
    for code, title in _relay_bridge_transfer_log_share_code_title_index().items():
        index.setdefault(f"code:{code}", title)
        index.setdefault(f"share:{code}", title)

    try:
        records = _app()._read_transfer_log_records()
    except Exception:
        records = []

    for record in records or []:
        title = str(record.get("title") or "").strip()
        if title == "未记录影片名" or not _relay_bridge_is_title_value(title):
            continue
        for value in _relay_bridge_transfer_log_record_all_urls(record):
            for key in _relay_bridge_115_transfer_log_lookup_keys(value):
                index.setdefault(key, title)

    for raw in _relay_bridge_raw_transfer_log_records():
        title = _relay_bridge_transfer_log_title_from_raw(raw)
        if not title:
            continue
        for value in _relay_bridge_transfer_log_record_all_urls(raw):
            for key in _relay_bridge_115_transfer_log_lookup_keys(value):
                index.setdefault(key, title)

    for line in _relay_bridge_raw_transfer_log_lines():
        title = _relay_bridge_transfer_log_title_from_json_line(line)
        if not title:
            continue
        for code in _relay_bridge_115_share_codes_from_text(line):
            index.setdefault(f"share:{code}", title)
    return index


def _relay_bridge_transfer_log_title_for_share(share_url: str, title_index: Optional[dict] = None) -> str:
    clean_share_url = _relay_bridge_clean_url_candidate(share_url)
    share_codes = _relay_bridge_115_share_codes_from_text(clean_share_url)
    lookup_keys = _relay_bridge_115_transfer_log_lookup_keys(share_url)
    if not lookup_keys and not share_codes:
        return ""
    index = title_index if isinstance(title_index, dict) else _relay_bridge_transfer_log_title_index()

    for code in share_codes:
        title = index.get(f"code:{code}") or index.get(f"share:{code}")
        if title:
            return title

    for key in lookup_keys:
        title = index.get(key)
        if title:
            return title
    return _relay_bridge_transfer_log_title_by_share_code_scan(clean_share_url)


def _relay_bridge_fetch_115_share_title(share_url: str) -> str:
    text = str(share_url or "").strip()
    if not text or not _app()._is_115_url(text):
        return ""
    cached_title, known = _relay_bridge_cached_115_share_title(text)
    if known:
        return cached_title
    if not _app().Client115:
        return ""
    try:
        cookie = _app()._get_115_cookie(_app().load_config())
    except Exception:
        cookie = ""
    if not cookie:
        return ""

    title = ""
    items = []
    error = ""
    try:
        client = _app().Client115(cookie=cookie)
        inspector = getattr(client, "inspect_share_link", None)
        if not callable(inspector):
            error = "inspect_share_link unavailable"
        else:
            result = inspector(
                text,
                list_limit=8,
                api_timeout_seconds=_app().RELAY_BRIDGE_115_SHARE_TITLE_LOOKUP_TIMEOUT_SECONDS,
            )
            if isinstance(result, dict) and result.get("success") is True:
                items = result.get("items") if isinstance(result.get("items"), list) else []
                title = _relay_bridge_title_from_share_items(items)
            elif isinstance(result, dict):
                error = result.get("error") or result.get("message") or "inspect failed"
            else:
                error = "inspect returned invalid response"
    except Exception:
        title = ""
        items = []
        error = "inspect exception"
    _relay_bridge_remember_115_share_title(text, title, items=items, error=error)
    return title if _relay_bridge_is_title_value(title) else ""


def _relay_bridge_schedule_115_share_title_lookup(share_url: str) -> None:
    text = str(share_url or "").strip()
    if not text or not _app()._is_115_url(text):
        return
    _, known = _relay_bridge_cached_115_share_title(text)
    if known:
        return
    keys = _relay_bridge_115_share_title_cache_keys(text)
    if not keys:
        return
    inflight_key = keys[0]
    with _app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE_LOCK:
        if inflight_key in _app()._RELAY_BRIDGE_115_SHARE_TITLE_INFLIGHT:
            return
        _app()._RELAY_BRIDGE_115_SHARE_TITLE_INFLIGHT.add(inflight_key)

    def _runner():
        try:
            _relay_bridge_fetch_115_share_title(text)
        finally:
            with _app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE_LOCK:
                _app()._RELAY_BRIDGE_115_SHARE_TITLE_INFLIGHT.discard(inflight_key)

    try:
        threading.Thread(target=_runner, daemon=True).start()
    except Exception:
        with _app()._RELAY_BRIDGE_115_SHARE_TITLE_CACHE_LOCK:
            _app()._RELAY_BRIDGE_115_SHARE_TITLE_INFLIGHT.discard(inflight_key)


def _relay_bridge_unlock_log_fields(payload=None, *, body=None, fallback_url: str = "", slug: str = "") -> dict:
    payload = payload if isinstance(payload, dict) else {}
    body = body if isinstance(body, dict) else {}
    data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
    candidates = [data, payload]

    share_url = ""
    for candidate in candidates:
        try:
            share_url = _app()._build_hdhive_full_url(candidate) or _app()._symedia_bridge_extract_115_share_url(candidate)
        except Exception:
            share_url = ""
        if share_url:
            break
    if not share_url and fallback_url:
        share_url = str(fallback_url or "").strip()

    title = ""
    for candidate in (body, data, payload):
        title = _relay_bridge_title_from_mapping(candidate)
        if title:
            break

    unlock_points = None
    for candidate in candidates:
        try:
            unlock_points = _app()._hdhive_open_api_extract_unlock_points(candidate)
        except Exception:
            unlock_points = None
        if unlock_points is not None:
            break

    lookup_values = [
        slug,
        fallback_url,
        share_url,
        body,
        data,
        payload,
    ]
    meta = _relay_bridge_lookup_resource_meta(*lookup_values)
    if not title:
        meta_title = _relay_bridge_compact_title_text(meta.get("title"))
        if _relay_bridge_is_title_value(meta_title):
            title = meta_title
    if not title and share_url and _app()._is_115_url(share_url):
        cached_title, known_title = _relay_bridge_cached_115_share_title(share_url)
        if cached_title:
            title = cached_title
        elif not known_title and has_request_context():
            _relay_bridge_schedule_115_share_title_lookup(share_url)
    if unlock_points is None and meta.get("unlock_points") is not None:
        unlock_points = _app()._coerce_hdhive_unlock_points(meta.get("unlock_points"))

    storage = ""
    try:
        if share_url:
            if _app()._is_115_url(share_url):
                storage = "115"
            elif _app()._is_123_url(share_url):
                storage = "123"
            else:
                storage = _app()._symedia_bridge_storage_from_url(share_url)
    except Exception:
        storage = ""
    if not storage and meta.get("storage"):
        storage = str(meta.get("storage") or "").strip()

    result = {}
    slug_text = str(slug or body.get("slug") or "").strip()
    if slug_text:
        result["slug"] = slug_text
    if title:
        result["title"] = title
    if share_url:
        result["share_url"] = share_url
    if unlock_points is not None:
        result["unlock_points"] = unlock_points
    if storage:
        result["storage"] = storage
    remember_item = {
        "slug": slug_text,
        "title": title,
        "share_url": share_url,
        "url": share_url,
        "unlock_points": unlock_points,
        "storage": storage,
    }
    _relay_bridge_remember_resource_meta(remember_item)
    return result


def _relay_bridge_client_ip() -> str:
    for header in ("X-Forwarded-For", "X-Real-IP", "CF-Connecting-IP"):
        raw = str(request.headers.get(header) or "").strip()
        if raw:
            return raw.split(",", 1)[0].strip()
    return str(request.remote_addr or "").strip()


def _relay_bridge_log_line(level: str, relay: str, action: str, message: str, **fields) -> str:
    ts = _app()._format_scheduler_ts(time.time())
    parts = [
        f"[{ts}]",
        f"[{str(level or 'INFO').upper()}]",
        "[RELAY-BRIDGE]",
        _relay_bridge_clean_log_value(relay) or "-",
        _relay_bridge_clean_log_value(action) or "-",
    ]
    text = _relay_bridge_clean_log_value(message)
    if text:
        parts.append(text)
    for key, value in fields.items():
        if value in (None, ""):
            continue
        parts.append(f"{key}={_relay_bridge_clean_log_value(value)}")
    return " ".join(parts)


def _relay_bridge_status_from_result(result, default_status: int = 200) -> int:
    try:
        if isinstance(result, tuple) and len(result) >= 2:
            return int(result[1])
        status = getattr(result, "status_code", None)
        if status is not None:
            return int(status)
    except Exception:
        pass
    return int(default_status)


def _relay_bridge_payload_success(payload) -> bool:
    return isinstance(payload, dict) and payload.get("success") is True


def _log_relay_bridge_call(
    relay: str,
    action: str,
    start_ts: float,
    status_code: int,
    *,
    success: Optional[bool] = None,
    token_hash: str = "",
    client: Optional[dict] = None,
    message: str = "",
    **fields,
) -> None:
    try:
        duration_ms = int(max(0, (time.time() - float(start_ts or time.time())) * 1000))
    except Exception:
        duration_ms = 0
    level = "INFO" if 200 <= int(status_code or 0) < 400 and success is not False else ("WARN" if int(status_code or 0) < 500 else "ERROR")
    client = client if isinstance(client, dict) else {}
    log_fields = {
        "method": request.method,
        "path": request.path,
        "status": status_code,
        "ok": "1" if success else "0" if success is False else "",
        "duration_ms": duration_ms,
        "ip": _relay_bridge_client_ip(),
        "client": client.get("label") or "",
        "scope": client.get("scope") or "",
        "token": str(token_hash or "")[:12],
        "ua": str(request.headers.get("User-Agent") or "")[:160],
    }
    log_fields.update(fields)
    _append_relay_bridge_log([
        _relay_bridge_log_line(level, relay, action, message or "客户机调用", **log_fields)
    ])


def _relay_bridge_action_from_path(path: str) -> str:
    lowered = ("/" + str(path or "").lstrip("/")).lower()
    for key in ("status", "search", "resolve", "transfer", "unlock", "resources", "check_resource", "revoke"):
        if key in lowered:
            return key
    return lowered.strip("/") or "-"


def _log_relay_bridge_client_call(
    relay: str,
    method: str,
    path: str,
    start_ts: float,
    status_code: int,
    *,
    success: Optional[bool] = None,
    relay_base_url: str = "",
    relay_token: str = "",
    message: str = "",
    **fields,
) -> None:
    try:
        try:
            duration_ms = int(max(0, (time.time() - float(start_ts or time.time())) * 1000))
        except Exception:
            duration_ms = 0
        code = int(status_code or 0)
        level = "INFO" if 200 <= code < 400 and success is not False else ("WARN" if code < 500 else "ERROR")
        token_hash = hashlib.sha256(str(relay_token or "").encode("utf-8")).hexdigest()[:12] if relay_token else ""
        base_host = ""
        try:
            parsed = urlsplit(str(relay_base_url or ""))
            base_host = parsed.netloc or parsed.path
        except Exception:
            base_host = str(relay_base_url or "")
        log_fields = {
            "direction": "client",
            "method": str(method or "GET").upper(),
            "path": "/" + str(path or "").lstrip("/"),
            "status": code,
            "ok": "1" if success else "0" if success is False else "",
            "duration_ms": duration_ms,
            "base": base_host,
            "token": token_hash,
        }
        log_fields.update(fields)
        _append_relay_bridge_log([
            _relay_bridge_log_line(
                level,
                relay,
                _relay_bridge_action_from_path(path),
                message or "客户端调用",
                **log_fields,
            )
        ])
    except Exception:
        pass


def _read_relay_bridge_log_lines(max_lines: int = 2000, max_bytes: int = _app().LOG_TAIL_MAX_BYTES):
    try:
        if not os.path.exists(_app().HDHIVE_RELAY_BRIDGE_LOG_FILE):
            return []
        return _app()._tail_file_lines(_app().HDHIVE_RELAY_BRIDGE_LOG_FILE, max_lines=max_lines, max_bytes=max_bytes)
    except Exception:
        return []


def _relay_bridge_log_cache_key(max_lines: int = _app().LOG_TAIL_LINES, max_bytes: int = _app().LOG_TAIL_MAX_BYTES) -> str:
    return _app()._file_log_cache_key(_app().HDHIVE_RELAY_BRIDGE_LOG_FILE, max_lines=max_lines, max_bytes=max_bytes)


def _transfer_log_cache_key(max_lines: int = _app().TRANSFER_LOG_QUERY_MAX_LINES, max_bytes: int = _app().TRANSFER_LOG_QUERY_MAX_BYTES) -> str:
    return _app()._file_log_cache_key(_app().TRANSFER_LOG_FILE, max_lines=max_lines, max_bytes=max_bytes)


_RELAY_BRIDGE_ACTION_LABELS = {
    "status": "状态探活",
    "search": "搜索",
    "resolve": "解析",
    "transfer": "转存",
    "unlock": "解锁",
    "resources": "资源列表",
    "check_resource": "资源检查",
    "revoke": "撤销",
}


def _relay_bridge_display_value(value: str, limit: int = 180) -> str:
    text = re.sub(r"\s+", " ", str(value or "")).strip()
    if limit and len(text) > limit:
        return text[: max(0, limit - 1)] + "…"
    return text


def _parse_relay_bridge_log_line(line: str) -> dict:
    raw = str(line or "").rstrip("\n")
    parsed = {
        "raw": raw,
        "timestamp": "",
        "level": "",
        "relay": "",
        "relay_label": "",
        "action": "",
        "action_label": "",
        "message": "",
        "fields": {},
        "parsed": False,
    }
    match = re.match(
        r"^\[(?P<ts>[^\]]+)\]\s+\[(?P<level>[^\]]+)\]\s+\[RELAY-BRIDGE\]\s+"
        r"(?P<relay>\S+)\s+(?P<action>\S+)(?:\s+(?P<rest>.*))?$",
        raw,
    )
    if not match:
        return parsed

    relay = str(match.group("relay") or "").strip()
    action = str(match.group("action") or "").strip()
    rest = str(match.group("rest") or "")
    field_matches = list(re.finditer(r"(?:^|\s)([A-Za-z_][A-Za-z0-9_]*)=", rest))
    fields: dict = {}
    message = rest.strip()
    if field_matches:
        message = rest[: field_matches[0].start()].strip()
        for idx, item in enumerate(field_matches):
            key = item.group(1)
            value_start = item.end()
            value_end = field_matches[idx + 1].start() if idx + 1 < len(field_matches) else len(rest)
            fields[key] = rest[value_start:value_end].strip()

    relay_label = {
        "openapi": "OpenAPI",
        "symedia": "Symedia",
    }.get(relay.lower(), relay or "-")

    parsed.update({
        "timestamp": str(match.group("ts") or "").strip(),
        "level": str(match.group("level") or "").strip().upper(),
        "relay": relay,
        "relay_label": relay_label,
        "action": action,
        "action_label": _RELAY_BRIDGE_ACTION_LABELS.get(action.lower(), action or "-"),
        "message": message,
        "fields": fields,
        "parsed": True,
    })
    return parsed


def _format_relay_bridge_duration(value: str) -> tuple[str, str]:
    try:
        ms = int(float(str(value or "").strip()))
    except Exception:
        return "-", "muted"
    if ms >= 1000:
        label = f"{ms / 1000:.1f}s"
    else:
        label = f"{ms}ms"
    if ms >= 30000:
        tone = "danger"
    elif ms >= 10000:
        tone = "warning"
    else:
        tone = "ok"
    return label, tone


def _relay_bridge_status_tone(level: str, status: str, ok: str) -> str:
    level = str(level or "").upper()
    ok = str(ok or "").strip()
    try:
        code = int(str(status or "0").strip() or 0)
    except Exception:
        code = 0
    if ok == "1" or (200 <= code < 400 and level == "INFO"):
        return "ok"
    if level == "ERROR" or code >= 500:
        return "danger"
    if level == "WARN" or code >= 400 or ok == "0":
        return "warning"
    return "muted"


def _relay_bridge_log_items_from_lines(lines: list) -> list:
    raw_lines = [str(line or "").rstrip("\n") for line in (lines or []) if str(line or "").strip()]
    items = [_parse_relay_bridge_log_line(line) for line in reversed(raw_lines)]
    max_fetches = _app().RELAY_BRIDGE_115_SHARE_TITLE_RENDER_LOOKUP_LIMIT if has_request_context() else 0
    return _relay_bridge_enrich_items_with_115_titles(items, max_fetches=max_fetches)


def _relay_bridge_item_ts(item: dict) -> Optional[float]:
    text = str((item or {}).get("timestamp") or "").strip()
    if not text:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            return datetime.datetime.strptime(text, fmt).timestamp()
        except Exception:
            continue
    return None


def _relay_bridge_item_status(item: dict) -> str:
    fields = item.get("fields") if isinstance(item.get("fields"), dict) else {}
    tone = _relay_bridge_status_tone(item.get("level"), str(fields.get("status") or ""), str(fields.get("ok") or ""))
    if tone == "ok":
        return "success"
    if tone == "danger":
        return "error"
    if tone == "warning":
        return "warning"
    return "other"


def _relay_bridge_item_is_slow(item: dict) -> bool:
    fields = item.get("fields") if isinstance(item.get("fields"), dict) else {}
    try:
        return int(float(str(fields.get("duration_ms") or "0"))) >= 10000
    except Exception:
        return False


def _relay_bridge_enrich_items_with_115_titles(items: list, *, max_fetches: int = 0) -> list:
    fetches_left = max(0, int(max_fetches or 0))
    transfer_title_index = None
    for item in items or []:
        fields = item.get("fields") if isinstance(item.get("fields"), dict) else {}
        if not fields:
            continue
        share_url = _relay_bridge_clean_url_candidate(fields.get("share_url") or fields.get("full_url") or fields.get("url") or "")
        if not share_url or not _app()._is_115_url(share_url):
            continue
        fields["share_url"] = share_url
        if transfer_title_index is None:
            transfer_title_index = _relay_bridge_transfer_log_title_index()
        title = _relay_bridge_transfer_log_title_for_share(share_url, transfer_title_index)
        if title and _relay_bridge_is_title_value(title):
            fields["title"] = title
            continue
        if _relay_bridge_media_title_from_fields(fields):
            continue
        title, known = _relay_bridge_cached_115_share_title(share_url)
        if not title and fetches_left > 0 and not known:
            fetches_left -= 1
            title = _relay_bridge_fetch_115_share_title(share_url)
            known = True
        if title and _relay_bridge_is_title_value(title):
            fields["title"] = title
            continue
        if not known and has_request_context():
            _relay_bridge_schedule_115_share_title_lookup(share_url)
    return items


def _relay_bridge_filters_from_args(args) -> dict:
    args = args or {}
    status = str(args.get("status") or "").strip().lower()
    if status not in ("", "success", "warning", "error", "slow", "other"):
        status = ""
    return {
        "start_date": str(args.get("start_date") or "").strip(),
        "end_date": str(args.get("end_date") or "").strip(),
        "client": str(args.get("client") or "").strip(),
        "status": status,
        "action": str(args.get("action") or "").strip(),
    }


def _relay_bridge_filter_key(filters: dict) -> str:
    data = filters if isinstance(filters, dict) else {}
    return urlencode([(key, str(data.get(key) or "")) for key in sorted(data.keys())])


def _relay_bridge_item_matches_filters(item: dict, filters: dict) -> bool:
    filters = filters if isinstance(filters, dict) else {}
    fields = item.get("fields") if isinstance(item.get("fields"), dict) else {}

    start_ts = _app()._parse_transfer_log_date(filters.get("start_date") or "")
    end_ts = _app()._parse_transfer_log_date(filters.get("end_date") or "", end_of_day=True)
    item_ts = _relay_bridge_item_ts(item)
    if start_ts is not None and (item_ts is None or item_ts < start_ts):
        return False
    if end_ts is not None and (item_ts is None or item_ts > end_ts):
        return False

    client_filter = str(filters.get("client") or "").strip()
    if client_filter and client_filter != str(fields.get("client") or "").strip():
        return False

    action_filter = str(filters.get("action") or "").strip().lower()
    if action_filter and action_filter != str(item.get("action") or "").strip().lower():
        return False

    status_filter = str(filters.get("status") or "").strip().lower()
    if status_filter:
        if status_filter == "slow":
            if not _relay_bridge_item_is_slow(item):
                return False
        elif _relay_bridge_item_status(item) != status_filter:
            return False

    return True


def _relay_bridge_distinct_options(items: list, key: str, *, field: bool = False) -> list:
    seen = {}
    for item in items or []:
        if field:
            fields = item.get("fields") if isinstance(item.get("fields"), dict) else {}
            value = _relay_bridge_display_value(fields.get(key) or "", 120)
            label = value
        elif key == "action":
            value = str(item.get("action") or "").strip()
            label = str(item.get("action_label") or value).strip()
        elif key == "relay":
            value = str(item.get("relay") or "").strip()
            label = str(item.get("relay_label") or value).strip()
        else:
            value = str(item.get(key) or "").strip()
            label = value
        if not value:
            continue
        seen.setdefault(value, label or value)
    return [{"value": value, "label": label} for value, label in sorted(seen.items(), key=lambda item: item[1])]


def _relay_bridge_first_present_field(fields: dict, keys: tuple) -> tuple[str, bool]:
    if not isinstance(fields, dict):
        return "", False
    for key in keys:
        if key not in fields:
            continue
        text = str(fields.get(key) if fields.get(key) is not None else "").strip()
        if text:
            return text, True
    return "", False


def _relay_bridge_media_title_from_fields(fields: dict) -> str:
    title, _ = _relay_bridge_first_present_field(fields, _RELAY_BRIDGE_TITLE_KEYS)
    title = _relay_bridge_compact_title_text(title)
    return title if _relay_bridge_is_title_value(title) else ""


def _relay_bridge_points_from_fields(fields: dict) -> tuple[str, bool]:
    return _relay_bridge_first_present_field(fields, ("unlock_points", "points"))


def _render_relay_bridge_log_card(item: dict, index: int, transfer_title_index: Optional[dict] = None) -> str:
    esc = lambda value: html.escape(str(value or ""), quote=True)
    if not item.get("parsed"):
        return (
            '<article class="relay-log-item relay-log-item-raw">'
            '<div class="relay-log-main">'
            '<div class="relay-log-message">未识别日志行</div>'
            f'<code class="relay-log-raw-line">{esc(item.get("raw"))}</code>'
            '</div>'
            '</article>'
        )

    fields = item.get("fields") if isinstance(item.get("fields"), dict) else {}
    status = str(fields.get("status") or "").strip()
    ok = str(fields.get("ok") or "").strip()
    tone = _relay_bridge_status_tone(item.get("level"), status, ok)
    duration_label, duration_tone = _format_relay_bridge_duration(fields.get("duration_ms") or "")
    method = str(fields.get("method") or "").strip().upper()
    path = str(fields.get("path") or "").strip()
    direction = str(fields.get("direction") or "").strip()
    endpoint = " ".join(part for part in (method, path) if part).strip() or "-"
    status_label = status or ("成功" if ok == "1" else "失败" if ok == "0" else "-")
    if ok in ("0", "1") and status:
        status_label = f"{status} / {'成功' if ok == '1' else '失败'}"
    share_url = _relay_bridge_clean_url_candidate(fields.get("share_url") or fields.get("full_url") or fields.get("url") or "")
    if share_url:
        fields["share_url"] = share_url
    media_title = _relay_bridge_media_title_from_fields(fields)
    if share_url and _app()._is_115_url(share_url):
        transfer_title = _relay_bridge_transfer_log_title_for_share(share_url, transfer_title_index)
        if transfer_title and _relay_bridge_is_title_value(transfer_title):
            media_title = transfer_title
    points_value, points_present = _relay_bridge_points_from_fields(fields)
    resource_action = str(item.get("action") or "").strip().lower() in {
        "search",
        "resources",
        "resolve",
        "unlock",
        "check_resource",
    }
    unlock_bits = [
        ("影片", media_title),
    ]
    if points_present or resource_action:
        unlock_bits.append(("积分", points_value if points_present else "-"))
    meta_parts = []
    for label, value in unlock_bits:
        text = str(value or "").strip()
        if not text:
            continue
        value_html = esc(_relay_bridge_display_value(text, 90))
        meta_parts.append(
            '<span class="relay-log-unlock-chip">'
            f'<b>{esc(label)}</b>{value_html}'
            '</span>'
        )
    client_bits = [
        ("IP", fields.get("ip")),
        ("客户端", fields.get("client")),
        ("权限", fields.get("scope")),
        ("目标", fields.get("base")),
    ]
    for label, value in client_bits:
        text = str(value or "").strip()
        if not text:
            continue
        meta_parts.append(
            '<span class="relay-log-client-chip">'
            f'<b>{esc(label)}</b>{esc(_relay_bridge_display_value(text, 64))}'
            '</span>'
        )
    meta_html = f'<div class="relay-log-meta">{"".join(meta_parts)}</div>' if meta_parts else ""

    hidden_fields = {
        "method", "path", "status", "ok", "duration_ms", "ip", "client", "scope", "base", "direction",
        "title", "media_title", "media_name", "movie_title", "movie_name",
        "resource_title", "name", "resource_name", "display_title", "original_title",
        "release_name", "subtitle", "movieTitle", "mediaTitle", "resourceTitle",
        "unlock_points", "points",
    }
    detail_parts = []
    for key, value in fields.items():
        if key in hidden_fields or not str(value or "").strip():
            continue
        detail_parts.append(
            '<span class="relay-log-field">'
            f'<b>{esc(key)}</b>'
            f'{esc(_relay_bridge_display_value(value, 180))}'
            '</span>'
        )
    details_html = "".join(detail_parts) or '<span class="text-muted">无额外字段</span>'

    direction_label = "客户机调用" if direction == "client" else "中转站入口"
    message = item.get("message") or direction_label
    level = str(item.get("level") or "INFO").upper()
    level_class = "danger" if level == "ERROR" else "warning" if level == "WARN" else "info"
    row_class = "is-error" if tone == "danger" else "is-warn" if tone == "warning" else ""
    details_id = f"relayLogRaw{index}"

    return (
        f'<article class="relay-log-item {row_class}">'
        '<div class="relay-log-status">'
        f'<span class="relay-log-badge is-{tone}">{esc(status_label)}</span>'
        f'<span class="relay-log-level is-{level_class}">{esc(level)}</span>'
        f'<span class="relay-log-status-message">{esc(message)}</span>'
        '</div>'
        '<div class="relay-log-main">'
        '<div class="relay-log-headline">'
        f'<span class="relay-log-time">{esc(item.get("timestamp"))}</span>'
        f'<span class="relay-log-route">{esc(item.get("relay_label"))} · {esc(item.get("action_label"))}</span>'
        f'<span class="relay-log-duration is-{duration_tone}">{esc(duration_label)}</span>'
        '<details class="relay-log-details">'
        f'<summary aria-controls="{details_id}">查看字段和原始行</summary>'
        f'<div class="relay-log-fields">{details_html}</div>'
        f'<code class="relay-log-raw-line" id="{details_id}">{esc(item.get("raw"))}</code>'
        '</details>'
        '</div>'
        f'{meta_html}'
        '</div>'
        '</article>'
    )


def _render_relay_bridge_items_output(items: list, empty_text: str = "暂无中转桥接日志。") -> str:
    parsed_items = items or []
    if not parsed_items:
        return (
            '<div class="relay-log-empty">'
            '<i class="bi bi-terminal"></i>'
            f'<span>{html.escape(empty_text)}</span>'
            '</div>'
        )

    total = len(parsed_items)
    error_count = sum(1 for item in parsed_items if str(item.get("level") or "").upper() == "ERROR")
    warn_count = sum(1 for item in parsed_items if str(item.get("level") or "").upper() == "WARN")
    success_count = sum(
        1
        for item in parsed_items
        if str((item.get("fields") or {}).get("ok") or "").strip() == "1"
    )
    slow_count = 0
    for item in parsed_items:
        fields = item.get("fields") if isinstance(item.get("fields"), dict) else {}
        try:
            if int(float(str(fields.get("duration_ms") or "0"))) >= 10000:
                slow_count += 1
        except Exception:
            pass

    summary = (
        '<div class="relay-log-summary">'
        f'<span class="relay-log-summary-chip">共 {total} 条</span>'
        f'<span class="relay-log-summary-chip is-ok">成功 {success_count}</span>'
        f'<span class="relay-log-summary-chip is-warning">警告 {warn_count}</span>'
        f'<span class="relay-log-summary-chip is-danger">错误 {error_count}</span>'
        f'<span class="relay-log-summary-chip">慢请求 {slow_count}</span>'
        '</div>'
    )
    transfer_title_index = _relay_bridge_transfer_log_title_index()
    cards = "\n".join(
        _render_relay_bridge_log_card(item, idx, transfer_title_index)
        for idx, item in enumerate(parsed_items)
    )
    return f'{summary}<div class="relay-log-list">{cards}</div>'


def _render_relay_bridge_log_output(lines: list, empty_text: str = "暂无中转桥接日志。") -> str:
    return _render_relay_bridge_items_output(_relay_bridge_log_items_from_lines(lines), empty_text=empty_text)


def _query_relay_bridge_log_view(args, *, max_lines: int, max_bytes: int) -> dict:
    lines = _read_relay_bridge_log_lines(max_lines=max_lines, max_bytes=max_bytes)
    all_items = _relay_bridge_log_items_from_lines(lines)
    filters = _relay_bridge_filters_from_args(args)
    active_filter_count = sum(1 for value in filters.values() if str(value or "").strip())
    filtered_items = [
        item for item in all_items
        if _relay_bridge_item_matches_filters(item, filters)
    ]
    empty_text = "没有匹配当前筛选的中转桥接日志。" if all_items and active_filter_count else "暂无中转桥接日志。"
    return {
        "log_output": _render_relay_bridge_items_output(filtered_items, empty_text=empty_text),
        "relay_log_filters": filters,
        "relay_log_filter_key": _relay_bridge_filter_key(filters),
        "relay_log_active_filter_count": active_filter_count,
        "relay_log_total": len(all_items),
        "relay_log_filtered_total": len(filtered_items),
        "relay_log_options": {
            "clients": _relay_bridge_distinct_options(all_items, "client", field=True),
            "actions": _relay_bridge_distinct_options(all_items, "action"),
            "statuses": [
                {"value": "success", "label": "成功"},
                {"value": "warning", "label": "警告"},
                {"value": "error", "label": "错误"},
                {"value": "slow", "label": "慢请求"},
                {"value": "other", "label": "其他"},
            ],
        },
    }
