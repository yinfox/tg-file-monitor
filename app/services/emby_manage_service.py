"""Emby media-version analysis, library enrichment, primary image upload/verify, manage forms, playback/reporting stats, and context builder service.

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


def _emby_version_group_key(item: dict) -> str:
    if not isinstance(item, dict):
        return ""
    item_type = str(item.get("Type") or "").strip().lower()
    if item_type == "episode":
        series_id = str(item.get("SeriesId") or "").strip()
        series_name = _app()._normalize_title_for_match(str(item.get("SeriesName") or ""))
        season = _app()._coerce_season_int(item.get("ParentIndexNumber")) or 0
        episode = _app()._coerce_episode_int(item.get("IndexNumber")) or 0
        if (series_id or series_name) and season > 0 and episode > 0:
            series_key = series_id or series_name
            return f"episode:{series_key}:s{season:02d}:e{episode:03d}"

    provider_ids = item.get("ProviderIds") if isinstance(item.get("ProviderIds"), dict) else {}
    for provider in ("Tmdb", "TMDB", "TheMovieDb", "Imdb", "IMDb", "Tvdb", "TVDB"):
        value = str(provider_ids.get(provider) or "").strip()
        if value:
            return f"{item_type}:provider:{provider.lower()}:{value.lower()}"
    name_key = _app()._normalize_title_for_match(str(item.get("Name") or ""))
    year = str(item.get("ProductionYear") or "").strip()
    if not name_key:
        return ""
    return f"{item_type}:title:{name_key}:{year}"


def _emby_media_source_paths(item: dict) -> list:
    paths = []
    seen = set()
    if not isinstance(item, dict):
        return paths
    sources = item.get("MediaSources")
    if isinstance(sources, list):
        for source in sources:
            if not isinstance(source, dict):
                continue
            source_path = str(source.get("Path") or "").strip()
            if not source_path or source_path in seen:
                continue
            seen.add(source_path)
            paths.append(source_path)
    if not paths:
        direct_path = str(item.get("Path") or "").strip()
        if direct_path:
            paths.append(direct_path)
    return paths


def _emby_split_media_sources(item: dict) -> list:
    if not isinstance(item, dict):
        return []
    sources = item.get("MediaSources")
    if not isinstance(sources, list):
        return []
    result = []
    seen = set()
    for source in sources:
        if not isinstance(source, dict):
            continue
        source_id = str(source.get("Id") or "").strip()
        source_path = str(source.get("Path") or "").strip()
        key = source_id or source_path
        if not key or key in seen:
            continue
        seen.add(key)
        result.append(source)
    return result


def _format_bytes_human(value) -> str:
    try:
        size = float(value or 0)
    except Exception:
        size = 0
    if size <= 0:
        return ""
    units = ("B", "KB", "MB", "GB", "TB")
    idx = 0
    while size >= 1024 and idx < len(units) - 1:
        size /= 1024
        idx += 1
    if idx == 0:
        return f"{int(size)} {units[idx]}"
    return f"{size:.1f} {units[idx]}"


def _format_bitrate_human(value) -> str:
    try:
        bitrate = float(value or 0)
    except Exception:
        bitrate = 0
    if bitrate <= 0:
        return ""
    if bitrate >= 1_000_000:
        return f"{bitrate / 1_000_000:.1f} Mbps"
    if bitrate >= 1_000:
        return f"{bitrate / 1_000:.0f} Kbps"
    return f"{int(bitrate)} bps"


def _emby_pick_stream(source: dict, stream_type: str) -> dict:
    streams = source.get("MediaStreams") if isinstance(source, dict) else None
    if not isinstance(streams, list):
        return {}
    target = str(stream_type or "").strip().lower()
    for stream in streams:
        if not isinstance(stream, dict):
            continue
        if str(stream.get("Type") or "").strip().lower() == target and bool(stream.get("IsDefault")):
            return stream
    for stream in streams:
        if not isinstance(stream, dict):
            continue
        if str(stream.get("Type") or "").strip().lower() == target:
            return stream
    return {}


def _emby_video_flags(source: dict, video_stream: dict, audio_stream: dict) -> list:
    flags = []
    text = " ".join(
        str(value or "")
        for value in (
            source.get("Name") if isinstance(source, dict) else "",
            source.get("Container") if isinstance(source, dict) else "",
            video_stream.get("DisplayTitle") if isinstance(video_stream, dict) else "",
            video_stream.get("VideoRange") if isinstance(video_stream, dict) else "",
            video_stream.get("VideoRangeType") if isinstance(video_stream, dict) else "",
            video_stream.get("Profile") if isinstance(video_stream, dict) else "",
            audio_stream.get("DisplayTitle") if isinstance(audio_stream, dict) else "",
            audio_stream.get("Profile") if isinstance(audio_stream, dict) else "",
            audio_stream.get("Codec") if isinstance(audio_stream, dict) else "",
        )
    ).lower()
    if "dolby vision" in text or "dovi" in text or "dvhe" in text:
        flags.append("Dolby Vision")
    if "hdr10+" in text:
        flags.append("HDR10+")
    elif "hdr" in text:
        flags.append("HDR")
    if "truehd" in text or "atmos" in text:
        flags.append("Dolby Atmos")
    elif "dts:x" in text or "dtsx" in text:
        flags.append("DTS:X")
    return flags


def _emby_media_source_details(item: dict) -> list:
    if not isinstance(item, dict):
        return []
    additional_parts = item.get("__additional_parts")
    if isinstance(additional_parts, list) and additional_parts:
        details = []

        def _append_item_version(version_item: dict, idx: int, is_primary: bool) -> None:
            if not isinstance(version_item, dict):
                return
            source_details = _app()._emby_media_source_details({k: v for k, v in version_item.items() if k != "__additional_parts"})
            if source_details:
                detail = dict(source_details[0])
            else:
                detail = {
                    "id": "",
                    "name": str(version_item.get("Name") or f"版本 {idx + 1}").strip(),
                    "path": str(version_item.get("Path") or "").strip(),
                    "resolution": "",
                    "video_codec": "",
                    "audio_codec": "",
                    "audio_channels": "",
                    "container": str(version_item.get("Container") or "").strip(),
                    "size": _app()._format_bytes_human(version_item.get("Size")),
                    "size_bytes": version_item.get("Size") or 0,
                    "bitrate": _app()._format_bitrate_human(version_item.get("Bitrate")),
                    "flags": [],
                    "is_primary": is_primary,
                }
            detail["name"] = str(version_item.get("Name") or detail.get("name") or f"版本 {idx + 1}").strip()
            detail["is_primary"] = is_primary
            detail["action"] = "item"
            detail["item_id"] = str(version_item.get("Id") or "").strip()
            detail["source_id"] = detail.get("id") or ""
            details.append(detail)

        _append_item_version(item, 0, True)
        for idx, part in enumerate(additional_parts, start=1):
            _append_item_version(part, idx, False)
        return details

    sources = _app()._emby_split_media_sources(item)
    if not sources:
        direct_path = str(item.get("Path") or "").strip()
        if not direct_path:
            return []
        video = _app()._emby_pick_stream(item, "Video")
        audio = _app()._emby_pick_stream(item, "Audio")
        width = video.get("Width") if isinstance(video, dict) else None
        height = video.get("Height") if isinstance(video, dict) else None
        resolution = f"{width}x{height}" if width and height else str(video.get("DisplayTitle") or "").strip()
        audio_channels = (
            str(audio.get("ChannelLayout") or "").strip()
            or (f"{audio.get('Channels')}ch" if audio.get("Channels") else "")
        )
        return [{
            "id": "",
            "name": "默认版本",
            "path": direct_path,
            "resolution": resolution,
            "video_codec": str(video.get("Codec") or "").strip().upper(),
            "audio_codec": str(audio.get("Codec") or "").strip().upper(),
            "audio_channels": audio_channels,
            "container": str(item.get("Container") or "").strip(),
            "size": _app()._format_bytes_human(item.get("Size")),
            "size_bytes": item.get("Size") or 0,
            "bitrate": _app()._format_bitrate_human(item.get("Bitrate")),
            "flags": _app()._emby_video_flags(item, video, audio),
            "is_primary": True,
            "action": "item" if str(item.get("Id") or "").strip() else "none",
            "item_id": str(item.get("Id") or "").strip(),
            "source_id": "",
        }]

    valid_sources = [source for source in sources if isinstance(source, dict)]
    parent_id = str(item.get("Id") or "").strip()
    child_ids = [str(source.get("ItemId") or "").strip() for source in valid_sources]
    has_distinct_child_ids = (
        len(valid_sources) > 1
        and all(child_ids)
        and len(set(child_ids)) == len(valid_sources)
    )
    details = []
    for idx, source in enumerate(valid_sources):
        video = _app()._emby_pick_stream(source, "Video")
        audio = _app()._emby_pick_stream(source, "Audio")
        width = video.get("Width") if isinstance(video, dict) else None
        height = video.get("Height") if isinstance(video, dict) else None
        resolution = f"{width}x{height}" if width and height else str(video.get("DisplayTitle") or "").strip()
        audio_channels = (
            str(audio.get("ChannelLayout") or "").strip()
            or (f"{audio.get('Channels')}ch" if audio.get("Channels") else "")
        )
        source_name = str(source.get("Name") or source.get("Id") or "").strip()
        child_item_id = child_ids[idx]
        if len(valid_sources) <= 1:
            row_action = "item" if (child_item_id or parent_id) else "none"
            row_item_id = child_item_id or parent_id
        elif has_distinct_child_ids:
            row_action = "item"
            row_item_id = child_item_id
        else:
            row_action = "merged_source"
            row_item_id = parent_id
        details.append({
            "id": str(source.get("Id") or "").strip(),
            "name": source_name or f"版本 {idx + 1}",
            "path": str(source.get("Path") or "").strip(),
            "resolution": resolution,
            "video_codec": str(video.get("Codec") or "").strip().upper(),
            "audio_codec": str(audio.get("Codec") or "").strip().upper(),
            "audio_channels": audio_channels,
            "container": str(source.get("Container") or "").strip(),
            "size": _app()._format_bytes_human(source.get("Size") if source.get("Size") is not None else item.get("Size")),
            "size_bytes": source.get("Size") if source.get("Size") is not None else (item.get("Size") or 0),
            "bitrate": _app()._format_bitrate_human(source.get("Bitrate") if source.get("Bitrate") is not None else item.get("Bitrate")),
            "flags": _app()._emby_video_flags(source, video, audio),
            "is_primary": idx == 0,
            "action": row_action,
            "item_id": row_item_id,
            "source_id": str(source.get("Id") or "").strip(),
        })
    return details


def _emby_media_display_path(item: dict) -> str:
    paths = _app()._emby_media_source_paths(item)
    return paths[0] if paths else ""


def _emby_item_has_inline_media_versions(item: dict) -> bool:
    if not isinstance(item, dict):
        return False
    return len(_app()._emby_collapse_strm_proxy_versions(_app()._emby_media_source_details(item))) >= 2


def _emby_duplicate_candidate_items(items: list) -> list:
    """Keep inline versions and every member of a split-item duplicate set."""
    source_items = [item for item in (items or []) if isinstance(item, dict)]
    counts_by_key = {}
    for item in source_items:
        key = _app()._emby_version_group_key(item)
        if key:
            counts_by_key[key] = counts_by_key.get(key, 0) + 1
    return [
        item for item in source_items
        if _app()._emby_item_has_inline_media_versions(item)
        or counts_by_key.get(_app()._emby_version_group_key(item), 0) >= 2
    ]


def _emby_is_strm_path(path: str) -> bool:
    normalized = str(path or "").strip().split("?", 1)[0].split("#", 1)[0].lower()
    return normalized.endswith(".strm")


def _emby_detail_is_strm(detail: dict) -> bool:
    if not isinstance(detail, dict):
        return False
    if _app()._emby_is_strm_path(detail.get("path") or ""):
        return True
    container = str(detail.get("container") or "").strip().lower()
    if container == "strm":
        return True
    name = str(detail.get("name") or "").strip().lower()
    return name.endswith(".strm") or name == "strm"


def _emby_path_stem_key(path: str) -> str:
    normalized = str(path or "").strip().replace("\\", "/")
    normalized = normalized.split("?", 1)[0].split("#", 1)[0].rstrip()
    if not normalized:
        return ""
    slash_idx = normalized.rfind("/")
    dot_idx = normalized.rfind(".")
    if dot_idx > slash_idx:
        normalized = normalized[:dot_idx]
    return normalized.rstrip("/").lower()


def _emby_path_dir_and_stem(path: str) -> tuple[str, str]:
    normalized = str(path or "").strip().replace("\\", "/")
    normalized = normalized.split("?", 1)[0].split("#", 1)[0].rstrip()
    if not normalized:
        return "", ""
    slash_idx = normalized.rfind("/")
    directory = normalized[:slash_idx].rstrip("/").lower() if slash_idx >= 0 else ""
    filename = normalized[slash_idx + 1:] if slash_idx >= 0 else normalized
    dot_idx = filename.rfind(".")
    stem = filename[:dot_idx] if dot_idx > 0 else filename
    return directory, stem.strip().lower()


def _emby_detail_has_media_traits(detail: dict) -> bool:
    if not isinstance(detail, dict):
        return False
    for key in ("resolution", "video_codec", "audio_codec", "size", "bitrate"):
        if str(detail.get(key) or "").strip():
            return True
    flags = detail.get("flags")
    return isinstance(flags, list) and bool(flags)


def _emby_collapse_strm_proxy_versions(details: list) -> list:
    source_details = [detail for detail in (details or []) if isinstance(detail, dict)]
    if len(source_details) < 2:
        return source_details

    strm_stem_keys = set()
    physical_stem_keys = set()
    for detail in source_details:
        path = str(detail.get("path") or "").strip()
        directory, stem = _app()._emby_path_dir_and_stem(path)
        if not directory or not stem:
            continue
        key = (directory, stem)
        if _app()._emby_detail_is_strm(detail):
            strm_stem_keys.add(key)
        else:
            physical_stem_keys.add(key)
    proxy_stem_keys = strm_stem_keys & physical_stem_keys
    if proxy_stem_keys:
        source_details = [
            detail for detail in source_details
            if not (
                _app()._emby_detail_is_strm(detail)
                and _app()._emby_path_dir_and_stem(detail.get("path") or "") in proxy_stem_keys
            )
        ]
        if len(source_details) < 2:
            return source_details

    physical_item_ids = {
        str(detail.get("item_id") or "").strip()
        for detail in source_details
        if str(detail.get("item_id") or "").strip()
        and not _app()._emby_detail_is_strm(detail)
    }
    if physical_item_ids:
        source_details = [
            detail for detail in source_details
            if not (
                _app()._emby_detail_is_strm(detail)
                and str(detail.get("item_id") or "").strip() in physical_item_ids
                and not _app()._emby_detail_has_media_traits(detail)
            )
        ]
        if len(source_details) < 2:
            return source_details

    grouped = {}
    passthrough = []
    for detail in source_details:
        path = str(detail.get("path") or "").strip()
        key = _app()._emby_path_stem_key(path)
        if not key:
            passthrough.append(detail)
            continue
        grouped.setdefault(key, []).append(detail)

    collapsed = []
    for key, group in grouped.items():
        if len(group) >= 2 and any(_app()._emby_detail_is_strm(item) for item in group):
            physical = [item for item in group if not _app()._emby_detail_is_strm(item)]
            collapsed.append(physical[0] if physical else group[0])
        else:
            collapsed.extend(group)
    collapsed.extend(passthrough)
    return collapsed


def _emby_media_version_title(item: dict) -> str:
    if not isinstance(item, dict):
        return "未命名媒体"
    item_type = str(item.get("Type") or "").strip()
    name = str(item.get("Name") or "").strip() or "未命名媒体"
    if item_type == "Episode":
        series_name = str(item.get("SeriesName") or "").strip()
        season = _app()._coerce_season_int(item.get("ParentIndexNumber")) or 0
        episode = _app()._coerce_episode_int(item.get("IndexNumber")) or 0
        if series_name and season > 0 and episode > 0:
            return f"{series_name} S{season:02d}E{episode:02d} {name}"
    return name


def _emby_fetch_library_locations(base_url: str, api_key: str, timeout: int = 8) -> dict:
    """管理员接口 /Library/VirtualFolders 拿各库真实挂载路径（Locations）。
    返回 {匹配键: [路径...]}，键含 ItemId 与库名（小写），供调用方按 id/name 对齐。"""
    ok, payload, err = _app()._emby_request_json_cached(
        base_url, api_key, "/Library/VirtualFolders", timeout=max(3, int(timeout or 8)), ttl_seconds=60,
    )
    if not ok or not isinstance(payload, list):
        return {}
    locations = {}
    for folder in payload:
        if not isinstance(folder, dict):
            continue
        locs = [str(p or "").strip() for p in (folder.get("Locations") or []) if str(p or "").strip()]
        if not locs:
            continue
        item_id = str(folder.get("ItemId") or "").strip()
        name = str(folder.get("Name") or "").strip().lower()
        if item_id:
            locations.setdefault(item_id, locs)
        if name:
            locations.setdefault(name, locs)
    return locations


def _emby_fetch_library_items(base_url: str, api_key: str, user_id: str = "", timeout: int = 20) -> Tuple[list, str]:
    candidates = [
        ("/Library/MediaFolders", {}),
    ]
    uid = str(user_id or "").strip()
    if uid:
        candidates.append((f"/Users/{quote(uid, safe='')}/Views", {}))

    last_err = ""
    seen = set()
    libraries = []
    for path, params in candidates:
        ok, payload, err = _app()._emby_request_json_cached(
            base_url,
            api_key,
            path,
            params=params,
            timeout=max(3, int(timeout or 20)),
            ttl_seconds=60,
        )
        if not ok or not isinstance(payload, dict):
            last_err = err or "媒体库列表查询失败"
            continue
        items = payload.get("Items")
        if not isinstance(items, list):
            last_err = "媒体库列表格式异常"
            continue
        for item in items:
            if not isinstance(item, dict):
                continue
            library_id = str(item.get("Id") or "").strip()
            if not library_id or library_id in seen:
                continue
            seen.add(library_id)
            libraries.append({
                "id": library_id,
                "name": str(item.get("Name") or library_id).strip(),
                "type": str(item.get("CollectionType") or item.get("Type") or "").strip(),
            })
        if libraries:
            locations_map = _app()._emby_fetch_library_locations(base_url, api_key, timeout=min(timeout, 8))
            if locations_map:
                for lib in libraries:
                    locs = locations_map.get(lib["id"]) or locations_map.get(str(lib.get("name") or "").lower()) or []
                    if locs:
                        lib["locations"] = locs
            return libraries, ""
    return libraries, last_err


def _emby_upload_primary_image(
    base_url: str,
    api_key: str,
    item_id: str,
    image_bytes: bytes,
    *,
    timeout: int = 45,
    image_type: str = "Primary",
) -> Tuple[bool, str]:
    base = str(base_url or "").strip().rstrip("/")
    token = str(api_key or "").strip()
    iid = _app()._normalize_emby_poster_item_id(item_id)
    if not base or not token or not iid:
        return False, "Emby 地址、API Key 或媒体 ID 为空"
    if not isinstance(image_bytes, (bytes, bytearray)) or not image_bytes:
        return False, "封面图片为空"
    normalized_image_type = "Thumb" if str(image_type or "").strip().lower() == "thumb" else "Primary"
    normalized_path = f"/Items/{quote(iid, safe='')}/Images/{normalized_image_type}"
    candidate_paths = [normalized_path, "/emby" + normalized_path]
    encoded_image = base64.b64encode(bytes(image_bytes))
    headers = {
        "Accept": "application/json",
        "Content-Type": "image/jpeg",
        "X-Emby-Token": token,
        "User-Agent": "tg-file-monitor/emby-poster",
    }
    params = {"api_key": token}
    last_err = ""
    for index, path in enumerate(candidate_paths):
        try:
            response = _app()._requests_post(
                f"{base}{path}",
                params=params,
                headers=headers,
                data=encoded_image,
                timeout=max(10, int(timeout or 45)),
                proxy_scope="service",
            )
        except Exception as exc:
            last_err = f"{type(exc).__name__}: {exc}"
            continue
        status = int(getattr(response, "status_code", 0) or 0)
        if status in (200, 201, 202, 204):
            return True, ""
        if status == 404 and index == 0:
            last_err = "HTTP 404"
            continue
        body = re.sub(r"\s+", " ", str(getattr(response, "text", "") or "")).strip()[:240]
        last_err = f"HTTP {status}: {body}" if body else f"HTTP {status}"
        if status in (405, 429):
            return False, last_err
    return False, last_err or "Emby 封面写入失败"


def _emby_verify_primary_image_download(
    base_url: str,
    api_key: str,
    item: dict,
    *,
    timeout: int = 30,
    image_type: str = "Primary",
    max_width: int = _app().EMBY_POSTER_WIDTH,
) -> Tuple[bool, str]:
    base = str(base_url or "").strip().rstrip("/")
    token = str(api_key or "").strip()
    item_id = _app()._normalize_emby_poster_item_id((item or {}).get("Id"))
    if not base or not token or not item_id:
        return False, "缺少 Emby 地址、API Key 或媒体 ID"
    normalized_image_type = "Thumb" if str(image_type or "").strip().lower() == "thumb" else "Primary"
    image_tags = (item or {}).get("ImageTags")
    image_tag = ""
    if isinstance(image_tags, dict):
        for key, value in image_tags.items():
            if str(key or "").strip().lower() == normalized_image_type.lower():
                image_tag = str(value or "").strip()
                break
    if not image_tag:
        image_tag = str((item or {}).get(f"{normalized_image_type}ImageTag") or "").strip()
    if not image_tag:
        return False, f"Emby 条目没有返回 {normalized_image_type} 图片标签"

    headers = {
        "Accept": "image/jpeg,image/*;q=0.9,*/*;q=0.5",
        "X-Emby-Token": token,
        "User-Agent": "tg-file-monitor/emby-poster-verify",
    }
    params = {
        "api_key": token,
        "tag": image_tag,
        "maxWidth": str(max(320, int(max_width or _app().EMBY_POSTER_WIDTH))),
        "quality": "95",
    }
    normalized_path = f"/Items/{quote(item_id, safe='')}/Images/{normalized_image_type}"
    candidate_paths = [normalized_path]
    base_path = str(urlsplit(base).path or "").rstrip("/").lower()
    if not base_path.endswith("/emby"):
        candidate_paths.append("/emby" + normalized_path)
    last_err = ""
    for index, path in enumerate(candidate_paths):
        try:
            response = _app()._requests_get(
                f"{base}{path}",
                params=params,
                headers=headers,
                timeout=max(10, int(timeout or 30)),
                proxy_scope="service",
            )
        except Exception as exc:
            last_err = f"{type(exc).__name__}: {exc}"
            continue
        status = int(getattr(response, "status_code", 0) or 0)
        if status == 404 and index == 0 and len(candidate_paths) > 1:
            last_err = "HTTP 404"
            continue
        if status >= 400:
            last_err = f"HTTP {status}"
            continue
        image_content = bytes(getattr(response, "content", b"") or b"")
        if len(image_content) < 1024:
            last_err = f"Emby 图片响应过小（{len(image_content)} bytes）"
            continue
        try:
            from PIL import Image
            with Image.open(io.BytesIO(image_content)) as image:
                width, height = image.size
                image.verify()
            if width <= 0 or height <= 0:
                last_err = "Emby 返回的图片尺寸无效"
                continue
        except Exception as exc:
            last_err = f"Emby 返回的封面不是有效图片：{type(exc).__name__}: {exc}"
            continue
        return True, ""
    return False, last_err or f"无法从 Emby 下载刚写入的 {normalized_image_type} 封面"


def _emby_fetch_primary_image_info(
    base_url: str,
    api_key: str,
    item_id: str,
    *,
    image_type: str = "Primary",
) -> Tuple[dict, str]:
    iid = _app()._normalize_emby_poster_item_id(item_id)
    if not iid:
        return {}, "媒体 ID 无效"
    ok, payload, err = _app()._emby_request_json(
        base_url,
        api_key,
        f"/Items/{quote(iid, safe='')}/Images",
        timeout=20,
    )
    if not ok or not isinstance(payload, list):
        return {}, err or "Emby 图片信息查询失败"
    normalized_image_type = "Thumb" if str(image_type or "").strip().lower() == "thumb" else "Primary"
    for image_info in payload:
        if not isinstance(image_info, dict):
            continue
        found_image_type = str(
            image_info.get("ImageType")
            or image_info.get("Type")
            or ""
        ).strip()
        if found_image_type.lower() == normalized_image_type.lower():
            return image_info, ""
    return {}, f"Emby 图片列表中没有 {normalized_image_type} 封面"


def _emby_primary_image_is_media_sidecar(
    target_item: dict,
    image_info: dict,
    *,
    image_mode: str = "portrait",
) -> bool:
    media_path = _app()._emby_poster_storage_path(target_item)
    image_path = str((image_info or {}).get("Path") or "").strip()
    if not media_path or not image_path:
        return False
    if urlsplit(media_path).scheme or urlsplit(image_path).scheme:
        return False
    image_spec = _app()._emby_poster_image_spec(image_mode)
    item_type = str((target_item or {}).get("Type") or "").strip()
    image_filename = os.path.basename(image_path).strip().lower()
    expected_filenames = {
        str(filename or "").strip().lower()
        for filename in image_spec["alternate_filenames"]
    }
    if (item_type == "Folder" or image_spec["mode"] == "landscape") and image_filename not in expected_filenames:
        return False
    media_directory = media_path if item_type in ("Series", "Folder") else os.path.dirname(media_path)
    image_directory = os.path.dirname(image_path)
    if not media_directory or not image_directory:
        return False
    normalized_media_dir = os.path.normcase(os.path.normpath(media_directory.replace("\\", "/")))
    normalized_image_dir = os.path.normcase(os.path.normpath(image_directory.replace("\\", "/")))
    return normalized_media_dir == normalized_image_dir


def _emby_scan_option_int(raw, *, default: int, max_value: int, allow_zero: bool = True) -> int:
    value = raw
    if isinstance(value, str):
        value = value.strip()
    if value in (None, ""):
        return default
    try:
        value = int(value)
    except Exception:
        return default
    if allow_zero and value <= 0:
        return 0
    if value <= 0:
        return default
    return max(1, min(value, max_value))


def _emby_year_filter_request_params(year_filter: Optional[dict]) -> dict:
    filt = year_filter if isinstance(year_filter, dict) else {}
    mode = str(filt.get("mode") or "").strip().lower()
    if mode == "exact":
        year = _app()._normalize_emby_duplicate_year(filt.get("year"))
        return {"Years": year} if year else {}
    if mode == "range":
        year_from = _app()._normalize_emby_duplicate_year(filt.get("year_from"))
        year_to = _app()._normalize_emby_duplicate_year(filt.get("year_to"))
        if not year_from and not year_to:
            return {}
        start = int(year_from or "1900")
        end = int(year_to or str(datetime.datetime.now().year + 1))
        if start > end:
            start, end = end, start
        if end - start <= 50:
            return {"Years": ",".join(str(year) for year in range(start, end + 1))}
    return {}


def _emby_fetch_media_items_for_dedupe(
    base_url: str,
    api_key: str,
    user_id: str,
    library_ids: list,
    limit_total: int = 0,
    max_scan_seconds: int = 0,
    year_filter: Optional[dict] = None,
    cancel_cb=None,
    include_item_types: str = "Movie,Episode",
) -> Tuple[list, str]:
    items_out = []
    seen_ids = set()
    errors = []
    page_size = 500
    hard_cap_total = 300000
    configured_limit = _app()._emby_scan_option_int(limit_total, default=0, max_value=hard_cap_total, allow_zero=True)
    max_total = configured_limit if configured_limit > 0 else hard_cap_total
    scan_seconds = _app()._emby_scan_option_int(max_scan_seconds, default=0, max_value=3600, allow_zero=True)
    parent_ids = [str(v or "").strip() for v in (library_ids or []) if str(v or "").strip()] or [""]
    user_path = f"/Users/{quote(str(user_id or '').strip(), safe='')}/Items"
    started_at = _app().time.time()
    deadline = (started_at + scan_seconds) if scan_seconds > 0 else 0
    year_params = _app()._emby_year_filter_request_params(year_filter)

    def _fetch_parent(parent_id: str, per_parent_limit: int) -> tuple[list, list]:
        parent_items = []
        parent_errors = []
        parent_seen = set()
        start_index = 0
        while len(parent_items) < per_parent_limit:
            if cancel_cb and cancel_cb():
                parent_errors.append("用户已停止扫描")
                break
            if deadline and _app().time.time() > deadline:
                parent_errors.append(f"媒体列表扫描超过 {scan_seconds} 秒，已提前返回部分结果")
                break
            list_fields = (
                "Path,ProductionYear,PremiereDate,CommunityRating,CriticRating,ImageTags,OriginalTitle"
                if include_item_types == "Movie,Series"
                else "Path,ProviderIds,ProductionYear,PremiereDate,DateCreated,MediaSources,SeriesName,SeriesId,ParentIndexNumber,IndexNumber,CommunityRating,CriticRating,ImageTags"
            )
            params = {
                "Recursive": "true",
                "IncludeItemTypes": include_item_types,
                "Fields": list_fields,
                "SortBy": "SeriesName,ParentIndexNumber,IndexNumber,SortName",
                "SortOrder": "Ascending",
                "Limit": str(min(page_size, per_parent_limit - len(parent_items))),
                "StartIndex": str(start_index),
            }
            params.update(year_params)
            if parent_id:
                params["ParentId"] = parent_id
            ok, payload, err = _app()._emby_request_json(base_url, api_key, user_path, params=params, timeout=20)
            if not ok or not isinstance(payload, dict):
                parent_errors.append(err or "媒体列表查询失败")
                break
            page_items = payload.get("Items")
            if not isinstance(page_items, list) or not page_items:
                break
            for item in page_items:
                if cancel_cb and cancel_cb():
                    parent_errors.append("用户已停止扫描")
                    break
                if not isinstance(item, dict):
                    continue
                item_id = str(item.get("Id") or "").strip()
                if not item_id or item_id in parent_seen:
                    continue
                parent_seen.add(item_id)
                parent_items.append(item)
                if len(parent_items) >= per_parent_limit:
                    break
            total = int(payload.get("TotalRecordCount") or 0)
            if cancel_cb and cancel_cb():
                break
            start_index += len(page_items)
            if len(page_items) < page_size or (total and start_index >= total):
                break
        return parent_items, parent_errors

    per_parent_limit = max(page_size, min(max_total, (max_total // max(1, len(parent_ids))) + page_size))
    if len(parent_ids) <= 1:
        parent_results = [_fetch_parent(parent_ids[0], max_total)]
    else:
        parent_results = []
        max_workers = min(6, len(parent_ids))
        with _app().ThreadPoolExecutor(max_workers=max_workers) as executor:
            future_map = {
                executor.submit(_fetch_parent, parent_id, per_parent_limit): parent_id
                for parent_id in parent_ids
            }
            try:
                as_completed_iter = _app().as_completed(future_map, timeout=scan_seconds + 10) if scan_seconds > 0 else _app().as_completed(future_map)
                for future in as_completed_iter:
                    try:
                        parent_results.append(future.result())
                    except Exception as e:
                        errors.append(f"{future_map[future] or '全部库'}: {type(e).__name__}: {e}")
            except _app().FuturesTimeoutError:
                errors.append(f"媒体库并发扫描超过 {scan_seconds} 秒，已提前返回部分结果")
                for future in future_map:
                    future.cancel()

    for parent_items, parent_errors in parent_results:
        errors.extend(parent_errors)
        for item in parent_items:
            if cancel_cb and cancel_cb():
                errors.append("用户已停止扫描")
                break
            item_id = str((item or {}).get("Id") or "").strip()
            if not item_id or item_id in seen_ids:
                continue
            seen_ids.add(item_id)
            items_out.append(item)
            if len(items_out) >= max_total:
                break
        if len(items_out) >= max_total:
            break
        if cancel_cb and cancel_cb():
            break
    if len(items_out) >= max_total:
        if configured_limit > 0:
            errors.append(f"媒体条目超过配置上限 {max_total} 个，已提前停止；如需扫全请调大 duplicate_scan_max_items")
        else:
            errors.append(f"媒体条目超过保护上限 {hard_cap_total} 个，已提前停止；建议选择具体媒体库或年份")
    return items_out, "；".join([e for e in errors if e])


def _emby_fetch_episodes_for_series_versions(
    base_url: str,
    api_key: str,
    user_id: str,
    series_id: str,
) -> Tuple[list, str]:
    uid = str(user_id or "").strip()
    sid = str(series_id or "").strip()
    if not uid or not sid:
        return [], "缺少用户 ID 或剧集 ID"
    path = f"/Shows/{quote(sid, safe='')}/Episodes"
    params = {
        "UserId": uid,
        "Fields": "Path,ProviderIds,ProductionYear,DateCreated,MediaSources,MediaStreams,SeriesName,SeriesId,ParentIndexNumber,IndexNumber",
    }
    ok, payload, err = _app()._emby_request_json(base_url, api_key, path, params=params, timeout=40)
    if ok and isinstance(payload, dict):
        items = payload.get("Items")
        if isinstance(items, list):
            return [item for item in items if isinstance(item, dict)], ""
        return [], "剧集分集列表格式异常"
    return [], err or "剧集分集查询失败"


def _emby_fetch_item_detail_for_versions(base_url: str, api_key: str, user_id: str, item_id: str) -> Tuple[dict, str]:
    uid = str(user_id or "").strip()
    iid = str(item_id or "").strip()
    if not uid or not iid:
        return {}, "缺少用户 ID 或媒体 ID"
    path = f"/Users/{quote(uid, safe='')}/Items/{quote(iid, safe='')}"
    params = {
        "Fields": "Path,ProviderIds,ProductionYear,DateCreated,MediaSources,MediaStreams,SeriesName,SeriesId,ParentIndexNumber,IndexNumber",
    }
    ok, payload, err = _app()._emby_request_json(base_url, api_key, path, params=params, timeout=20)
    if ok and isinstance(payload, dict):
        return payload, ""
    return {}, err or "媒体详情查询失败"


def _emby_fetch_additional_parts_for_versions(base_url: str, api_key: str, user_id: str, item_id: str) -> Tuple[list, str]:
    uid = str(user_id or "").strip()
    iid = str(item_id or "").strip()
    if not uid or not iid:
        return [], "缺少用户 ID 或媒体 ID"
    params = {
        "UserId": uid,
        "Fields": "Path,ProviderIds,ProductionYear,DateCreated,MediaSources,MediaStreams,SeriesName,SeriesId,ParentIndexNumber,IndexNumber",
    }
    candidate_paths = [
        f"/Videos/{quote(iid, safe='')}/AdditionalParts",
        f"/Users/{quote(uid, safe='')}/Items/{quote(iid, safe='')}/AdditionalParts",
    ]
    last_err = ""
    for path in candidate_paths:
        ok, payload, err = _app()._emby_request_json(base_url, api_key, path, params=params, timeout=25)
        if not ok or not isinstance(payload, dict):
            last_err = err or "拆分版本查询失败"
            continue
        items = payload.get("Items")
        if isinstance(items, list):
            return [item for item in items if isinstance(item, dict)], ""
        return [], "拆分版本列表格式异常"
    return [], last_err


def _emby_enrich_items_with_version_details(
    base_url: str,
    api_key: str,
    user_id: str,
    items: list,
    *,
    max_enrich_items: int = 0,
    max_enrich_seconds: int = 0,
    progress_cb=None,
    cancel_cb=None,
    include_additional_parts: bool = True,
) -> Tuple[list, str]:
    source_items = [item for item in (items or []) if isinstance(item, dict) and str(item.get("Id") or "").strip()]
    if not source_items:
        return [], ""

    enriched_by_id = {}
    errors = []
    hard_cap_items = 300000
    enrich_item_limit = _app()._emby_scan_option_int(max_enrich_items, default=0, max_value=hard_cap_items, allow_zero=True)
    enrich_seconds = _app()._emby_scan_option_int(max_enrich_seconds, default=0, max_value=3600, allow_zero=True)
    effective_limit = enrich_item_limit if enrich_item_limit > 0 else hard_cap_items
    truncated = len(source_items) > effective_limit
    if truncated:
        source_items = source_items[:effective_limit]
    max_workers = min(8, max(1, len(source_items)))
    check_additional_parts = bool(include_additional_parts) and len(source_items) <= 300
    skipped_additional_parts = False
    deadline = (_app().time.time() + enrich_seconds) if enrich_seconds > 0 else 0
    executor = _app().ThreadPoolExecutor(max_workers=max_workers)
    timed_out = False
    cancelled = False
    completed_count = 0

    def _fetch_detail_and_parts(orig_item: dict):
        iid = str(orig_item.get("Id") or "").strip()
        detail, err = _app()._emby_fetch_item_detail_for_versions(base_url, api_key, user_id, iid)
        additional_parts = []
        parts_err = ""
        skipped_parts = False
        if detail:
            merged_check = dict(orig_item)
            merged_check.update(detail)
            item_type = str(merged_check.get("Type") or "").strip().lower()
            source_count = len(_app()._emby_split_media_sources(merged_check))
            if item_type in ("movie", "episode") and source_count <= 1 and check_additional_parts:
                additional_parts, parts_err = _app()._emby_fetch_additional_parts_for_versions(
                    base_url,
                    api_key,
                    user_id,
                    iid,
                )
            elif include_additional_parts and item_type in ("movie", "episode") and source_count <= 1:
                skipped_parts = True
        return detail, err, additional_parts, parts_err, skipped_parts

    try:
        if cancel_cb and cancel_cb():
            return source_items, "用户已停止扫描"
        future_map = {
            executor.submit(_fetch_detail_and_parts, item): item
            for item in source_items
        }
        as_completed_iter = _app().as_completed(future_map, timeout=enrich_seconds + 5) if enrich_seconds > 0 else _app().as_completed(future_map)
        for future in as_completed_iter:
            if cancel_cb and cancel_cb():
                cancelled = True
                errors.append("用户已停止扫描")
                break
            original = future_map[future]
            item_id = str(original.get("Id") or "").strip()
            completed_count += 1
            try:
                detail, err, additional_parts, parts_err, skipped_parts = future.result()
            except Exception as e:
                detail, err, additional_parts, parts_err, skipped_parts = {}, f"{type(e).__name__}: {e}", [], "", False
            if detail:
                merged = dict(original)
                merged.update(detail)
                merged["__version_detail_fetched"] = True
                if additional_parts:
                    merged["__additional_parts"] = additional_parts
                if parts_err and len(errors) < 5:
                    errors.append(f"{merged.get('Name') or item_id}: {parts_err}")
                if skipped_parts:
                    skipped_additional_parts = True
                enriched_by_id[item_id] = merged
            else:
                enriched_by_id[item_id] = original
                if err and len(errors) < 5:
                    errors.append(f"{original.get('Name') or item_id}: {err}")
            if deadline and _app().time.time() > deadline:
                timed_out = True
                break
            if cancel_cb and cancel_cb():
                cancelled = True
                errors.append("用户已停止扫描")
                break
            if progress_cb and (completed_count == 1 or completed_count % 50 == 0 or completed_count == len(source_items)):
                try:
                    progress_cb(completed_count, len(source_items))
                except Exception:
                    pass
    except _app().FuturesTimeoutError:
        timed_out = True
    finally:
        abort_wait = timed_out or cancelled
        executor.shutdown(wait=not abort_wait, cancel_futures=abort_wait)
    if timed_out:
        errors.append(f"详情补全超过 {enrich_seconds} 秒，已提前返回已完成的 {completed_count}/{len(source_items)} 个结果")
    if skipped_additional_parts:
        errors.append("候选媒体超过 300 个，已跳过逐条拆分版本补查；MediaSources 中的重复版本仍会正常识别。可选择具体媒体库或年份后重扫以补查拆分版本")

    enriched = []
    for item in source_items:
        item_id = str(item.get("Id") or "").strip()
        enriched.append(enriched_by_id.get(item_id) or item)
    if truncated:
        if enrich_item_limit > 0:
            errors.append(f"候选媒体过多，仅补全前 {effective_limit} 个；如需扫全请调大 duplicate_scan_max_enrich_items")
        else:
            errors.append(f"候选媒体过多，仅补全前 {hard_cap_items} 个（保护上限）；建议先按媒体库或年份缩小范围")
    if errors:
        return enriched, "部分媒体详情获取失败：" + "；".join(errors)
    return enriched, ""


def _emby_library_ids_by_type(libraries: list, selected_ids: list, wanted_types: set) -> list:
    selected = set(str(v or "").strip() for v in (selected_ids or []) if str(v or "").strip())
    result = []
    seen = set()
    wanted = set(str(v or "").strip().lower() for v in (wanted_types or set()))
    for library in (libraries or []):
        if not isinstance(library, dict):
            continue
        lid = str(library.get("id") or "").strip()
        if not lid or lid in seen:
            continue
        if selected and lid not in selected:
            continue
        ltype = str(library.get("type") or "").strip().lower()
        if ltype in wanted:
            result.append(lid)
            seen.add(lid)
    return result


def _build_emby_organize_groups(items: list, max_groups: int = 0) -> list:
    groups_by_key = {}

    for item in (items or []):
        if not isinstance(item, dict):
            continue
        item_id = str(item.get("Id") or "").strip()
        if not item_id:
            continue
        source_details = _app()._emby_collapse_strm_proxy_versions(_app()._emby_media_source_details(item))
        if not source_details:
            source_details = [{
                "id": "",
                "name": "默认版本",
                "path": _app()._emby_media_display_path(item),
                "resolution": "",
                "video_codec": "",
                "audio_codec": "",
                "audio_channels": "",
                "container": str(item.get("Container") or "").strip(),
                "size": _app()._format_bytes_human(item.get("Size")),
                "size_bytes": item.get("Size") or 0,
                "bitrate": _app()._format_bitrate_human(item.get("Bitrate")),
                "flags": [],
                "is_primary": True,
                "action": "item",
                "item_id": item_id,
                "source_id": "",
            }]
        source_paths = [str(detail.get("path") or "").strip() for detail in source_details if str(detail.get("path") or "").strip()]
        title = _app()._emby_media_version_title(item)
        year = _app()._emby_item_display_year_text(item)
        media_type = str(item.get("Type") or "").strip()
        group_meta = _app()._emby_episode_group_meta(item)
        if group_meta:
            group_key = group_meta["key"]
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
            group_key = item_id
            group = groups_by_key.setdefault(group_key, {
                "key": item_id,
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
            "version_count": max(1, len(source_details)),
            "date_created": str(item.get("DateCreated") or "").strip(),
            "_sort_season": _app()._coerce_season_int(item.get("ParentIndexNumber")) or 0,
            "_sort_episode": _app()._coerce_episode_int(item.get("IndexNumber")) or 0,
        })
        group["count"] = int(group.get("count") or 0) + max(1, len(source_details))
        group["item_count"] = int(group.get("item_count") or 0) + 1

    groups = list(groups_by_key.values())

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
        try:
            year_num = int(str((group or {}).get("year") or "0").strip() or 0)
        except Exception:
            year_num = 0
        return (
            -year_num,
            str((group or {}).get("_sort_series") or (group or {}).get("title") or ""),
            int((group or {}).get("_sort_season") or 0),
            str((group or {}).get("title") or ""),
        )

    groups.sort(key=_sort_key)
    for group in groups:
        group.pop("_sort_season", None)
        group.pop("_sort_series", None)
    try:
        group_limit = int(max_groups or 0)
    except Exception:
        group_limit = 0
    return groups[:group_limit] if group_limit > 0 else groups


def _build_emby_low_rating_rows(items: list, max_rating: float = 6.0, include_unrated: bool = False) -> list:
    try:
        threshold = min(10.0, max(0.0, float(max_rating)))
    except Exception:
        threshold = 6.0
    rows = []
    for item in items or []:
        if not isinstance(item, dict):
            continue
        item_id = str(item.get("Id") or "").strip()
        item_type = str(item.get("Type") or "").strip()
        if not item_id or item_type not in ("Movie", "Series"):
            continue
        raw_rating = item.get("CommunityRating")
        try:
            rating = float(raw_rating) if raw_rating not in (None, "") else None
        except Exception:
            rating = None
        if rating is None:
            if not include_unrated:
                continue
        elif rating >= threshold:
            continue
        image_tags = item.get("ImageTags") if isinstance(item.get("ImageTags"), dict) else {}
        rows.append({
            "id": item_id,
            "name": str(item.get("Name") or "未命名媒体").strip(),
            "original_title": str(item.get("OriginalTitle") or "").strip(),
            "type": item_type,
            "type_label": "电影" if item_type == "Movie" else "电视剧",
            "year": _app()._emby_item_year_text(item),
            "rating": rating,
            "critic_rating": item.get("CriticRating"),
            "path": _app()._emby_media_display_path(item),
            "image_tag": str(image_tags.get("Primary") or "").strip(),
        })
    rows.sort(key=lambda row: (
        row.get("rating") is None,
        row.get("rating") if row.get("rating") is not None else 99,
        str(row.get("name") or ""),
    ))
    return rows


def _emby_gap_cfg_from_form(base: dict) -> dict:
    emby_gap_fill = _app()._normalize_emby_gap_fill_config(base)
    emby_gap_fill["base_url"] = (_app().request.form.get("drama_emby_base_url") or "").strip().rstrip("/")
    emby_gap_fill["api_key"] = (_app().request.form.get("drama_emby_api_key") or "").strip()
    emby_gap_fill["user_id"] = (_app().request.form.get("drama_emby_user_id") or "").strip()
    emby_gap_fill["library_ids"] = (_app().request.form.get("drama_emby_library_ids") or "").strip()
    emby_gap_fill["duplicate_source_rules"] = _app()._normalize_emby_duplicate_source_rules(
        _app().request.form.get("drama_emby_duplicate_source_rules") or "",
        use_defaults=False,
    )
    emby_gap_fill["poster_path_mappings"] = _app()._normalize_emby_poster_path_mappings(
        _app().request.form.get("drama_emby_poster_path_mappings") or ""
    )
    for mode in ('auto', 'manual'):
        key = f'poster_{mode}_protection'
        policy = dict(emby_gap_fill.get(key) or {})
        for field in _app().POLICY_FIELDS:
            name = f'drama_emby_{key}_{field}'
            if name in _app().request.form:
                policy[field] = _app().request.form[name]
        emby_gap_fill[key] = _app().normalize_poster_policy(policy)
    emby_gap_fill["poster_scheduler_enabled"] = _app().request.form.get("drama_emby_poster_scheduler_enabled") == "on"
    try:
        emby_gap_fill["poster_scheduler_interval_minutes"] = max(1, min(525600, int(_app().request.form.get("drama_emby_poster_scheduler_interval_minutes") or 360)))
    except (TypeError, ValueError):
        emby_gap_fill["poster_scheduler_interval_minutes"] = 360
    poster_cron_expr = _app()._normalize_cron_expr(_app().request.form.get("drama_emby_poster_scheduler_cron_expr") or "")
    if poster_cron_expr and not _app()._cron_expr_valid(poster_cron_expr):
        _app().flash("海报补全 Cron 表达式无效，已清空并改为按分钟间隔执行。", "warning")
        poster_cron_expr = ""
    emby_gap_fill["poster_scheduler_cron_expr"] = poster_cron_expr
    emby_gap_fill["poster_scheduler_library_ids"] = ",".join(_app()._parse_emby_library_ids(_app().request.form.get("drama_emby_poster_scheduler_library_ids") or ""))
    scheduler_types = _app().request.form.getlist("drama_emby_poster_scheduler_item_type")
    allowed_scheduler_types = [value for value in scheduler_types if value in ("Movie", "Series", "Folder")]
    emby_gap_fill["poster_scheduler_item_types"] = ",".join(allowed_scheduler_types or ["Movie", "Series", "Folder"])
    try:
        emby_gap_fill["poster_scheduler_max_items"] = max(1, min(200, int(_app().request.form.get("drama_emby_poster_scheduler_max_items") or 20)))
    except (TypeError, ValueError):
        emby_gap_fill["poster_scheduler_max_items"] = 20
    emby_gap_fill["poster_scheduler_image_mode"] = _app()._normalize_emby_poster_image_mode(
        _app().request.form.get("drama_emby_poster_scheduler_image_mode") or emby_gap_fill.get("poster_scheduler_image_mode") or "auto"
    )
    emby_gap_fill["poster_scheduler_replace_existing"] = _app().request.form.get("drama_emby_poster_scheduler_replace_existing") == "on"
    emby_gap_fill["poster_scheduler_remove_dead_items"] = _app().request.form.get("drama_emby_poster_scheduler_remove_dead_items") == "on"
    for key in ('poster_scheduler_scan_limit', 'poster_scheduler_review_hours'):
        name = 'drama_emby_' + key
        if name in _app().request.form:
            emby_gap_fill[key] = _app().request.form[name]
    normalized_scan = _app()._normalize_emby_gap_fill_config(emby_gap_fill)
    for key in ('poster_scheduler_scan_limit', 'poster_scheduler_review_hours'):
        emby_gap_fill[key] = normalized_scan[key]
    for form_key, cfg_key, max_value in (
        ("drama_emby_duplicate_scan_max_items", "duplicate_scan_max_items", 300000),
        ("drama_emby_duplicate_scan_max_scan_seconds", "duplicate_scan_max_scan_seconds", 3600),
        ("drama_emby_duplicate_scan_max_enrich_items", "duplicate_scan_max_enrich_items", 300000),
        ("drama_emby_duplicate_scan_enrich_timeout_seconds", "duplicate_scan_enrich_timeout_seconds", 3600),
    ):
        try:
            raw_value = (_app().request.form.get(form_key) or "").strip()
            value = int(raw_value) if raw_value else 0
        except Exception:
            value = 0
        emby_gap_fill[cfg_key] = max(0, min(max_value, value))
    return emby_gap_fill


def _wxpusher_cfg_from_form(base: dict) -> dict:
    wxpusher_cfg = _app()._normalize_wxpusher_config(base)
    wxpusher_cfg["enabled"] = _app().request.form.get("wxpusher_enabled") == "on"
    wxpusher_cfg["base_url"] = (
        _app().request.form.get("wxpusher_base_url")
        or wxpusher_cfg.get("base_url")
        or "https://wxpusher.zjiecode.com"
    ).strip().rstrip("/")
    wxpusher_cfg["app_token"] = (_app().request.form.get("wxpusher_app_token") or "").strip()
    wxpusher_cfg["uids"] = ",".join(_app()._parse_csv_tokens(_app().request.form.get("wxpusher_uids") or ""))
    wxpusher_cfg["topic_ids"] = ",".join(str(v) for v in _app()._parse_wxpusher_topic_ids(_app().request.form.get("wxpusher_topic_ids") or ""))
    try:
        timeout_raw = (_app().request.form.get("wxpusher_timeout_seconds") or "").strip()
        timeout_seconds = int(timeout_raw) if timeout_raw else int(wxpusher_cfg.get("timeout_seconds", 10) or 10)
    except Exception:
        timeout_seconds = 10
    wxpusher_cfg["timeout_seconds"] = max(3, min(timeout_seconds, 60))
    return wxpusher_cfg


def _emby_library_notify_cfg_from_form(base: dict) -> dict:
    notify_cfg = _app()._normalize_emby_library_notify_config(base)
    notify_cfg["enabled"] = _app().request.form.get("drama_emby_library_notify_enabled") == "on"
    notify_cfg["startup_baseline_only"] = _app().request.form.get("drama_emby_library_notify_startup_baseline_only") == "on"
    notify_cfg["include_cover"] = _app().request.form.get("drama_emby_library_notify_include_cover") == "on"
    notify_cfg["image_base_url"] = (
        _app().request.form.get("drama_emby_library_notify_image_base_url")
        or ""
    ).strip().rstrip("/")
    notify_cfg["library_ids"] = ",".join(_app()._parse_emby_library_ids(_app().request.form.get("drama_emby_library_notify_library_ids") or ""))
    selected_types = _app().request.form.getlist("drama_emby_library_notify_item_type")
    notify_cfg["item_types"] = _app()._normalize_emby_library_notify_config({
        "item_types": selected_types or notify_cfg.get("item_types")
    }).get("item_types", "Movie,Episode")
    notify_cfg["summary_prefix"] = (
        _app().request.form.get("drama_emby_library_notify_summary_prefix")
        or notify_cfg.get("summary_prefix")
        or "Emby 新入库"
    ).strip()
    try:
        interval_raw = (_app().request.form.get("drama_emby_library_notify_interval_seconds") or "").strip()
        interval_seconds = int(interval_raw) if interval_raw else int(notify_cfg.get("interval_seconds", 60) or 60)
    except Exception:
        interval_seconds = 60
    notify_cfg["interval_seconds"] = max(15, min(interval_seconds, 3600))
    try:
        limit_raw = (_app().request.form.get("drama_emby_library_notify_recent_limit") or "").strip()
        recent_limit = int(limit_raw) if limit_raw else int(notify_cfg.get("recent_limit", 50) or 50)
    except Exception:
        recent_limit = 50
    notify_cfg["recent_limit"] = max(5, min(recent_limit, 200))
    try:
        group_delay_raw = (_app().request.form.get("drama_emby_library_notify_episode_group_delay_seconds") or "").strip()
        group_delay = int(group_delay_raw) if group_delay_raw else int(notify_cfg.get("episode_group_delay_seconds", 300) or 0)
    except Exception:
        group_delay = 300
    notify_cfg["episode_group_delay_seconds"] = max(0, min(group_delay, 3600))
    return notify_cfg


def _danmu_auto_download_cfg_from_form(base: dict, legacy_gap_cfg: Optional[dict] = None) -> dict:
    danmu_cfg = _app()._normalize_danmu_auto_download_config(base, legacy_gap_cfg)
    danmu_cfg["danmu_api_enabled"] = _app().request.form.get("drama_danmu_api_enabled") == "on"
    danmu_cfg["danmu_api_base_url"] = _app()._sanitize_danmu_api_base_url(
        _app().request.form.get("drama_danmu_api_base_url") or ""
    )
    danmu_cfg["danmu_api_key"] = (_app().request.form.get("drama_danmu_api_key") or "").strip()
    danmu_cfg["danmu_webhook_api_key"] = (_app().request.form.get("drama_danmu_webhook_api_key") or "").strip()
    danmu_cfg["danmu_trigger_detail_events"] = ",".join(_app()._parse_csv_tokens(_app().request.form.get("drama_danmu_trigger_detail_events") or ""))
    danmu_cfg["danmu_trigger_play_events"] = ",".join(_app()._parse_csv_tokens(_app().request.form.get("drama_danmu_trigger_play_events") or ""))
    danmu_cfg["danmu_trigger_progress_events"] = ",".join(_app()._parse_csv_tokens(_app().request.form.get("drama_danmu_trigger_progress_events") or ""))
    tv_scope_raw = (_app().request.form.get("drama_danmu_tv_download_scope") or "all_seasons").strip().lower()
    if tv_scope_raw not in ("all_seasons", "current_season", "single_episode"):
        tv_scope_raw = "all_seasons"
    danmu_cfg["danmu_tv_download_scope"] = tv_scope_raw
    danmu_cfg["danmu_next_episode_enabled"] = _app().request.form.get("drama_danmu_next_episode_enabled") == "on"
    if (
        _app().request.form.get("drama_danmu_excluded_library_scope_present") == "1"
        or "drama_danmu_excluded_library_id" in _app().request.form
    ):
        danmu_cfg["danmu_excluded_library_ids"] = ",".join(
            _app()._parse_emby_library_ids(_app().request.form.getlist("drama_danmu_excluded_library_id"))
        )
    try:
        timeout_raw = (_app().request.form.get("drama_danmu_api_timeout_seconds") or "").strip()
        timeout_seconds = int(timeout_raw) if timeout_raw else int(danmu_cfg.get("danmu_api_timeout_seconds", 20) or 20)
    except Exception:
        timeout_seconds = 20
    danmu_cfg["danmu_api_timeout_seconds"] = max(3, min(timeout_seconds, 120))
    try:
        cooldown_raw = (_app().request.form.get("drama_danmu_webhook_cooldown_minutes") or "").strip()
        default_cd = danmu_cfg.get("danmu_webhook_cooldown_minutes", 360)
        cooldown_minutes = int(cooldown_raw) if cooldown_raw != "" else (360 if default_cd in (None, "") else int(default_cd))
    except Exception:
        cooldown_minutes = 360
    danmu_cfg["danmu_webhook_cooldown_minutes"] = max(0, min(cooldown_minutes, 30 * 24 * 60))
    try:
        progress_raw = (_app().request.form.get("drama_danmu_next_episode_progress_percent") or "").strip()
        progress_percent = int(progress_raw) if progress_raw else int(danmu_cfg.get("danmu_next_episode_progress_percent", 85) or 85)
    except Exception:
        progress_percent = 85
    danmu_cfg["danmu_next_episode_progress_percent"] = max(1, min(progress_percent, 99))
    return danmu_cfg


def _emby_gap_fill_cfg_from_form(base: dict) -> dict:
    emby_gap_fill = _app()._normalize_emby_gap_fill_config(base)
    emby_gap_fill["enabled"] = _app().request.form.get("drama_emby_gap_fill_enabled") == "on"
    if _app().request.form.get("drama_emby_gap_fill_library_scope_present") == "1":
        emby_gap_fill["gap_fill_library_ids"] = ",".join(
            _app()._parse_emby_library_ids(_app().request.form.getlist("drama_emby_gap_fill_library_id"))
        )
    emby_gap_fill["resource_provider"] = _app()._normalize_emby_gap_fill_config({
        "resource_provider": _app().request.form.get("drama_emby_resource_provider") or "self_service"
    }).get("resource_provider", "self_service")
    emby_gap_fill["ignore_list"] = (_app().request.form.get("drama_emby_ignore_list") or "").strip()
    emby_gap_fill["path_prefixes"] = (_app().request.form.get("drama_emby_path_prefixes") or "").strip()
    emby_gap_fill["notify_user_ids"] = (_app().request.form.get("drama_emby_notify_user_ids") or "").strip()
    emby_gap_fill["only_aired"] = _app().request.form.get("drama_emby_only_aired") == "on"
    emby_gap_fill["strict_missing_markers_only"] = _app().request.form.get("drama_emby_strict_missing_markers_only") == "on"
    try:
        max_series_raw = (_app().request.form.get("drama_emby_max_series") or "").strip()
        emby_gap_fill["max_series"] = max(0, int(max_series_raw)) if max_series_raw else 0
    except Exception:
        emby_gap_fill["max_series"] = 0
    try:
        emby_gap_fill["max_missing_requests"] = max(
            1,
            min(20, int((_app().request.form.get("drama_emby_max_missing_requests") or "3").strip() or 3)),
        )
    except Exception:
        emby_gap_fill["max_missing_requests"] = 3
    try:
        emby_gap_fill["moviepilot_max_torrent_size_gb"] = max(
            1,
            min(1000, int((_app().request.form.get("drama_emby_moviepilot_max_torrent_size_gb") or "50").strip() or 50)),
        )
    except Exception:
        emby_gap_fill["moviepilot_max_torrent_size_gb"] = 50
    emby_gap_fill["moviepilot_downloader"] = (_app().request.form.get("drama_emby_moviepilot_downloader") or "").strip()
    emby_gap_fill["moviepilot_save_path"] = (_app().request.form.get("drama_emby_moviepilot_save_path") or "").strip()
    try:
        emby_gap_fill["moviepilot_min_seeders"] = max(
            0,
            min(100000, int((_app().request.form.get("drama_emby_moviepilot_min_seeders") or "0").strip() or 0)),
        )
    except Exception:
        emby_gap_fill["moviepilot_min_seeders"] = 0
    emby_gap_fill["moviepilot_prefer_keywords"] = (_app().request.form.get("drama_emby_moviepilot_prefer_keywords") or "").strip()
    try:
        emby_gap_fill["moviepilot_min_speed_kbps"] = max(
            0,
            min(1024 * 1024, int((_app().request.form.get("drama_emby_moviepilot_min_speed_kbps") or "0").strip() or 0)),
        )
    except Exception:
        emby_gap_fill["moviepilot_min_speed_kbps"] = 0
    try:
        emby_gap_fill["moviepilot_stall_grace_minutes"] = max(
            1,
            min(24 * 60, int((_app().request.form.get("drama_emby_moviepilot_stall_grace_minutes") or "30").strip() or 30)),
        )
    except Exception:
        emby_gap_fill["moviepilot_stall_grace_minutes"] = 30
    try:
        emby_gap_fill["moviepilot_max_swaps"] = max(
            0,
            min(10, int((_app().request.form.get("drama_emby_moviepilot_max_swaps") or "2").strip() or 0)),
        )
    except Exception:
        emby_gap_fill["moviepilot_max_swaps"] = 2
    try:
        emby_gap_fill["request_cooldown_hours"] = max(
            0,
            min(24 * 30, int((_app().request.form.get("drama_emby_request_cooldown_hours") or "24").strip() or 24)),
        )
    except Exception:
        emby_gap_fill["request_cooldown_hours"] = 24
    try:
        emby_gap_fill["series_workers"] = max(
            1,
            min(12, int((_app().request.form.get("drama_emby_series_workers") or "6").strip() or 6)),
        )
    except Exception:
        emby_gap_fill["series_workers"] = 6
    try:
        emby_gap_fill["auto_sync_interval_minutes"] = max(
            1,
            min(24 * 60, int((_app().request.form.get("drama_emby_auto_sync_interval_minutes") or "360").strip() or 360)),
        )
    except Exception:
        emby_gap_fill["auto_sync_interval_minutes"] = 360
    emby_cron_expr = (_app().request.form.get("drama_emby_auto_sync_cron_expr") or "").strip()
    if emby_cron_expr and not _app()._cron_expr_valid(emby_cron_expr):
        _app().flash("Emby 补缺 Cron 表达式无效，已自动改为按分钟间隔执行。", "warning")
        emby_cron_expr = ""
    emby_gap_fill["auto_sync_cron_expr"] = emby_cron_expr
    return emby_gap_fill


def _emby_role_localization_cfg_from_form(base: dict, legacy_gap_cfg: Optional[dict] = None) -> dict:
    role_cfg = _app()._normalize_emby_role_localization_config(base, legacy_gap_cfg)
    try:
        raw_value = (_app().request.form.get("drama_emby_role_localization_max_items") or "").strip()
        max_items = int(raw_value) if raw_value else 0
    except Exception:
        max_items = 0
    role_cfg["max_items"] = 0 if max_items <= 0 else max(1, min(max_items, 10000))
    try:
        delay_raw = (_app().request.form.get("drama_emby_role_item_delay_ms") or "").strip()
        default_delay = role_cfg.get("item_delay_ms", 200)
        item_delay_ms = int(delay_raw) if delay_raw != "" else (200 if default_delay in (None, "") else int(default_delay))
    except Exception:
        item_delay_ms = 200
    role_cfg["item_delay_ms"] = max(0, min(item_delay_ms, 3000))
    role_cfg["ai_base_url"] = (_app().request.form.get("drama_emby_role_ai_base_url") or "").strip().rstrip("/")
    role_cfg["ai_api_key"] = (_app().request.form.get("drama_emby_role_ai_api_key") or "").strip()
    role_cfg["ai_model"] = (_app().request.form.get("drama_emby_role_ai_model") or "gpt-4o-mini").strip() or "gpt-4o-mini"
    try:
        timeout_raw = (_app().request.form.get("drama_emby_role_ai_timeout_seconds") or "").strip()
        ai_timeout_seconds = int(timeout_raw) if timeout_raw else int(role_cfg.get("ai_timeout_seconds", 30) or 30)
    except Exception:
        ai_timeout_seconds = 30
    role_cfg["ai_timeout_seconds"] = max(5, min(ai_timeout_seconds, 180))
    try:
        retry_raw = (_app().request.form.get("drama_emby_role_ai_retry_times") or "").strip()
        ai_retry_times = int(retry_raw) if retry_raw else int(role_cfg.get("ai_retry_times", 3) or 3)
    except Exception:
        ai_retry_times = 3
    role_cfg["ai_retry_times"] = max(0, min(ai_retry_times, 8))
    role_cfg["ai_skip_tls_verify"] = _app().request.form.get("drama_emby_role_ai_skip_tls_verify") == "on"
    # 角色中文化自动任务固定按增量执行，手动任务模式由运行表单单次选择。
    role_cfg["mode"] = "incremental"
    english_role_strategy = (_app().request.form.get("drama_emby_role_english_strategy") or "keep").strip().lower()
    role_cfg["english_role_strategy"] = (
        english_role_strategy if english_role_strategy in ("keep", "ai_transliterate") else "keep"
    )
    role_prefix_mode = (_app().request.form.get("drama_emby_role_prefix_mode") or "with_prefix").strip().lower()
    role_cfg["role_prefix_mode"] = role_prefix_mode if role_prefix_mode in ("with_prefix", "none") else "with_prefix"
    role_cfg["auto_enabled"] = _app().request.form.get("drama_emby_role_auto_enabled") == "on"
    try:
        auto_interval = int((_app().request.form.get("drama_emby_role_auto_interval_minutes") or "5").strip() or 5)
    except Exception:
        auto_interval = 5
    role_cfg["auto_interval_minutes"] = max(1, min(auto_interval, 24 * 60))
    try:
        auto_recent_limit = int((_app().request.form.get("drama_emby_role_auto_recent_limit") or "30").strip() or 30)
    except Exception:
        auto_recent_limit = 30
    role_cfg["auto_recent_limit"] = max(5, min(auto_recent_limit, 200))
    if (
        _app().request.form.get("drama_emby_role_auto_excluded_library_scope_present") == "1"
        or "drama_emby_role_auto_excluded_library_id" in _app().request.form
    ):
        role_cfg["auto_excluded_library_ids"] = ",".join(
            _app()._parse_emby_library_ids(_app().request.form.getlist("drama_emby_role_auto_excluded_library_id"))
        )
    return role_cfg


def _form_has_emby_role_localization_settings(form) -> bool:
    setting_names = {
        "drama_emby_role_localization_max_items",
        "drama_emby_role_item_delay_ms",
        "drama_emby_role_ai_base_url",
        "drama_emby_role_ai_api_key",
        "drama_emby_role_ai_model",
        "drama_emby_role_ai_timeout_seconds",
        "drama_emby_role_ai_retry_times",
        "drama_emby_role_ai_skip_tls_verify",
        "drama_emby_role_english_strategy",
        "drama_emby_role_prefix_mode",
        "drama_emby_role_auto_enabled",
        "drama_emby_role_auto_interval_minutes",
        "drama_emby_role_auto_recent_limit",
        "drama_emby_role_auto_excluded_library_id",
    }
    return any(name in form for name in setting_names)


def _emby_role_localization_cfg_from_payload(base: dict, payload: Optional[dict], legacy_gap_cfg: Optional[dict] = None) -> dict:
    role_cfg = _app()._normalize_emby_role_localization_config(base, legacy_gap_cfg)
    data = payload if isinstance(payload, dict) else {}
    if "ai_base_url" in data:
        role_cfg["ai_base_url"] = str(data.get("ai_base_url") or "").strip().rstrip("/")
    if "ai_api_key" in data:
        role_cfg["ai_api_key"] = str(data.get("ai_api_key") or "").strip()
    if "ai_model" in data:
        role_cfg["ai_model"] = str(data.get("ai_model") or "gpt-4o-mini").strip() or "gpt-4o-mini"
    if "ai_timeout_seconds" in data:
        try:
            role_cfg["ai_timeout_seconds"] = max(5, min(int(data.get("ai_timeout_seconds") or 30), 180))
        except Exception:
            role_cfg["ai_timeout_seconds"] = 30
    if "ai_retry_times" in data:
        try:
            role_cfg["ai_retry_times"] = max(0, min(int(data.get("ai_retry_times") or 0), 8))
        except Exception:
            role_cfg["ai_retry_times"] = 3
    if "ai_skip_tls_verify" in data:
        raw_skip = data.get("ai_skip_tls_verify")
        if isinstance(raw_skip, str):
            role_cfg["ai_skip_tls_verify"] = raw_skip.strip().lower() in ("1", "true", "yes", "on")
        else:
            role_cfg["ai_skip_tls_verify"] = bool(raw_skip)
    if "english_role_strategy" in data:
        english_role_strategy = str(data.get("english_role_strategy") or "keep").strip().lower()
        role_cfg["english_role_strategy"] = (
            english_role_strategy if english_role_strategy in ("keep", "ai_transliterate") else "keep"
        )
    return role_cfg


def _format_emby_ticks(value) -> str:
    try:
        seconds = int(float(value or 0) / 10_000_000)
    except Exception:
        seconds = 0
    if seconds <= 0:
        return ""
    hours, rem = divmod(seconds, 3600)
    minutes, secs = divmod(rem, 60)
    if hours:
        return f"{hours}:{minutes:02d}:{secs:02d}"
    return f"{minutes}:{secs:02d}"


def _build_emby_playback_stats(sessions_payload) -> dict:
    sessions = sessions_payload if isinstance(sessions_payload, list) else []
    rows = []
    active_count = 0
    paused_count = 0
    transcoding_count = 0
    users = set()
    devices = set()

    for session in sessions:
        if not isinstance(session, dict):
            continue
        item = session.get("NowPlayingItem")
        if not isinstance(item, dict):
            continue
        play_state = session.get("PlayState") if isinstance(session.get("PlayState"), dict) else {}
        transcoding_info = session.get("TranscodingInfo") if isinstance(session.get("TranscodingInfo"), dict) else {}
        user_name = str(session.get("UserName") or "").strip() or "-"
        device_name = str(session.get("DeviceName") or "").strip()
        client = str(session.get("Client") or "").strip()
        device_label = " / ".join([part for part in (client, device_name) if part]) or "-"
        is_paused = bool(play_state.get("IsPaused"))
        raw_play_method = str(play_state.get("PlayMethod") or transcoding_info.get("PlayMethod") or "").strip()
        play_method_norm = raw_play_method.lower()
        is_transcoding = (play_method_norm == "transcode") or (not play_method_norm and bool(transcoding_info))
        runtime_ticks = float(item.get("RunTimeTicks") or 0)
        position_ticks = float(play_state.get("PositionTicks") or 0)
        if runtime_ticks > 0 and position_ticks > 0:
            try:
                progress = int(round((position_ticks / runtime_ticks) * 100))
            except Exception:
                progress = 0
        else:
            progress = 0
        progress = max(0, min(100, progress))
        active_count += 1
        if is_paused:
            paused_count += 1
        if is_transcoding:
            transcoding_count += 1
        users.add(user_name)
        devices.add(device_label)
        media_type = str(item.get("Type") or "").strip()
        series_name = str(item.get("SeriesName") or "").strip()
        name = str(item.get("Name") or "").strip() or "-"
        if series_name and media_type.lower() == "episode":
            title = f"{series_name} · {name}"
        else:
            title = name
        rows.append({
            "user": user_name,
            "device": device_label,
            "title": title,
            "type": media_type or "-",
            "year": str(item.get("ProductionYear") or "").strip(),
            "status": "暂停" if is_paused else "播放中",
            "method": (raw_play_method or ("转码" if is_transcoding else "直放")),
            "video": str(transcoding_info.get("VideoCodec") or "").strip(),
            "audio": str(transcoding_info.get("AudioCodec") or "").strip(),
            "bitrate": _app()._format_bitrate_human(transcoding_info.get("Bitrate")),
            "position": _app()._format_emby_ticks(position_ticks),
            "runtime": _app()._format_emby_ticks(runtime_ticks),
            "progress": progress,
            "last_activity": str(session.get("LastActivityDate") or "").strip(),
        })

    rows.sort(key=lambda row: (row.get("user") or "", row.get("title") or ""))
    return {
        "sessions": rows,
        "active_count": active_count,
        "paused_count": paused_count,
        "playing_count": max(0, active_count - paused_count),
        "transcoding_count": transcoding_count,
        "user_count": len([u for u in users if u and u != "-"]),
        "device_count": len([d for d in devices if d and d != "-"]),
    }


def _as_int(value) -> int:
    try:
        return int(float(value or 0))
    except Exception:
        return 0


def _as_float(value) -> float:
    try:
        return float(value or 0)
    except Exception:
        return 0.0


def _emby_reporting_row_value(row: dict, *keys, default=0):
    if not isinstance(row, dict):
        return default
    lowered = {str(k).lower(): v for k, v in row.items()}
    for key in keys:
        if key in row:
            return row.get(key)
        value = lowered.get(str(key).lower())
        if value is not None:
            return value
    return default


def _emby_reporting_usage_series(payload, days: int, *, value_divisor: float = 1.0) -> list:
    today = datetime.datetime.now().date()
    start = today - datetime.timedelta(days=max(1, int(days or 30)) - 1)
    totals = {}
    for idx in range(max(1, int(days or 30))):
        current = start + datetime.timedelta(days=idx)
        totals[current.isoformat()] = 0.0
    if isinstance(payload, list):
        for row in payload:
            if not isinstance(row, dict):
                continue
            if str(row.get("user_name") or "").strip().lower() == "labels_user":
                continue
            usage = row.get("user_usage")
            if not isinstance(usage, dict):
                continue
            for date_key, raw_value in usage.items():
                date_text = str(date_key or "")[:10]
                if date_text in totals:
                    totals[date_text] += _app()._as_float(raw_value) / max(1.0, float(value_divisor or 1.0))
    return [{"date": date_key, "value": value} for date_key, value in totals.items()]


def _emby_reporting_nice_axis(max_value: float, *, steps: int = 5, allow_float: bool = False) -> Tuple[float, list]:
    safe_steps = max(2, int(steps or 5))
    raw_max = max(0.0, float(max_value or 0.0))
    if raw_max <= 0:
        top = float(safe_steps)
    else:
        raw_step = raw_max / safe_steps
        magnitude = 10 ** math.floor(math.log10(raw_step)) if raw_step > 0 else 1.0
        scaled = raw_step / magnitude
        if not allow_float:
            if scaled <= 1:
                nice_step = 1 * magnitude
            elif scaled <= 2:
                nice_step = 2 * magnitude
            elif scaled <= 3:
                nice_step = 3 * magnitude
            elif scaled <= 5:
                nice_step = 5 * magnitude
            else:
                nice_step = 10 * magnitude
            if nice_step < 1:
                nice_step = 1.0
        else:
            if scaled <= 1:
                nice_step = 1 * magnitude
            elif scaled <= 2:
                nice_step = 2 * magnitude
            elif scaled <= 2.5:
                nice_step = 2.5 * magnitude
            elif scaled <= 5:
                nice_step = 5 * magnitude
            else:
                nice_step = 10 * magnitude
        top = nice_step * safe_steps
    labels = []
    for idx in range(safe_steps, -1, -1):
        val = (top * idx) / safe_steps
        if abs(val - round(val)) < 1e-6:
            labels.append(str(int(round(val))))
        elif allow_float:
            labels.append(f"{val:.1f}")
        else:
            labels.append(str(int(round(val))))
    return top, labels


def _emby_reporting_prepare_trend(count_payload, time_payload, days: int) -> list:
    count_rows = _app()._emby_reporting_usage_series(count_payload, days)
    time_rows = _app()._emby_reporting_usage_series(time_payload, days, value_divisor=3600.0)
    count_by_date = {row["date"]: row["value"] for row in count_rows}
    time_by_date = {row["date"]: row["value"] for row in time_rows}
    dates = sorted(set(count_by_date) | set(time_by_date))
    raw_max_count = max([count_by_date.get(date_key, 0) for date_key in dates] or [0])
    raw_max_time = max([time_by_date.get(date_key, 0) for date_key in dates] or [0])
    count_top, _ = _emby_reporting_nice_axis(raw_max_count, steps=5, allow_float=False)
    time_top, _ = _emby_reporting_nice_axis(raw_max_time, steps=5, allow_float=True)
    total = max(len(dates) - 1, 1)
    trend = []
    for idx, date_key in enumerate(dates):
        count_value = count_by_date.get(date_key, 0)
        time_value = time_by_date.get(date_key, 0)
        trend.append({
            "date": date_key,
            "label": date_key[5:],
            "count": int(round(count_value)),
            "time_hours": round(time_value, 1),
            "count_height": max(2, round((count_value / count_top) * 100, 2)) if count_value else 0,
            "time_x": round((idx / total) * 100, 2),
            "time_y": round(96 - ((time_value / time_top) * 88), 2),
        })
    return trend


def _emby_reporting_top_rows(payload, *, label_keys=("label", "name"), limit: int = 10, kind: str = "") -> list:
    rows = []
    if isinstance(payload, list):
        for row in payload:
            if not isinstance(row, dict):
                continue
            label = ""
            for key in label_keys:
                label = str(_app()._emby_reporting_row_value(row, key, default="") or "").strip()
                if label:
                    break
            if not label:
                label = "unknown"
            count = _app()._as_int(_app()._emby_reporting_row_value(row, "count", "play_count", "PlayCount", default=0))
            seconds = _app()._as_float(_app()._emby_reporting_row_value(row, "time", "total_duarion", "total_duration", "Seconds", default=0))
            item_id = str(_app()._emby_reporting_row_value(row, "item_id", "ItemId", "id", "Id", default="") or "").strip()
            image_tag = str(_app()._emby_reporting_row_value(row, "image_tag", "ImageTag", "PrimaryImageTag", default="") or "").strip()
            year = str(_app()._emby_reporting_row_value(row, "year", "ProductionYear", default="") or "").strip()
            rows.append({
                "label": label,
                "count": count,
                "time_hours": round(seconds / 3600.0, 1),
                "kind": kind,
                "item_id": item_id,
                "image_tag": image_tag,
                "year": year,
            })
    rows.sort(key=lambda item: (item.get("time_hours") or 0, item.get("count") or 0), reverse=True)
    rows = rows[:max(1, int(limit or 10))]
    max_value = max([row.get("time_hours") or row.get("count") or 0 for row in rows] or [1])
    max_value = max(max_value, 1)
    for row in rows:
        value = row.get("time_hours") or row.get("count") or 0
        row["width"] = max(2, round((value / max_value) * 100, 2)) if value else 0
    return rows


# 播放统计媒体榜的 ItemId 补齐：Playback Reporting 的 MoviesReport/TvShowsReport
# 不带 ItemId，旧实现每次渲染页面都用 6 并发对 Emby 做最多 20 次 SearchTerm 递归搜索；
# 4 万+条目的库单次要 1~7 秒，会把 Emby 数据库和线程打满导致 Emby 卡死、页面 504。
# 现在页面渲染只读本地映射缓存，未命中的条目交给单线程后台队列慢慢补，失败带冷却。
_EMBY_REPORTING_MAP_TTL_OK = 7 * 24 * 3600
_EMBY_REPORTING_MAP_TTL_MISSING = 24 * 3600
_EMBY_REPORTING_MAP_TTL_ERROR = 6 * 3600
_EMBY_REPORTING_ENRICH_INTERVAL_SECONDS = 0.8
_EMBY_REPORTING_ENRICH_SEARCH_TIMEOUT = 8
_EMBY_REPORTING_ENRICH_MAX_PENDING = 60
_EMBY_REPORTING_MAP_LOCK = threading.Lock()
_EMBY_REPORTING_ENRICH_LOCK = threading.Lock()
_EMBY_REPORTING_ENRICH_PENDING: dict = {}
_EMBY_REPORTING_ENRICH_THREAD = None
# 每成功解析一条就 +1，统计缓存键带上它，后台补齐后下一次打开页面即可看到封面。
_EMBY_REPORTING_MAP_GENERATION = 0


def _emby_reporting_map_path() -> str:
    return os.path.join(str(_app().CONFIG_DIR), "emby_reporting_media_map.json")


def _emby_reporting_media_key(row: dict, kind: str = "") -> str:
    if not isinstance(row, dict):
        return ""
    title = str(row.get("label") or "").strip()
    title_key = _app()._normalize_title_for_match(title)
    if not title_key:
        return ""
    kind_text = str(kind or row.get("kind") or "").strip()
    include_type = "Movie" if kind_text == "电影" else "Series"
    return f"{include_type}|{title_key}"


def _emby_reporting_load_media_map() -> dict:
    try:
        with open(_emby_reporting_map_path(), "r", encoding="utf-8") as handle:
            data = json.load(handle)
    except Exception:
        return {}
    entries = data.get("entries") if isinstance(data, dict) else None
    return dict(entries) if isinstance(entries, dict) else {}


def _emby_reporting_save_media_map(entries: dict) -> None:
    path = _emby_reporting_map_path()
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        temp_path = path + ".tmp"
        with open(temp_path, "w", encoding="utf-8") as handle:
            json.dump({"version": 1, "entries": entries}, handle, ensure_ascii=False, indent=2)
        os.replace(temp_path, path)
    except Exception:
        pass


def _emby_reporting_media_map_entry_fresh(entry, now: float) -> bool:
    if not isinstance(entry, dict):
        return False
    age = now - float(entry.get("ts") or 0)
    if entry.get("item_id"):
        return age <= _EMBY_REPORTING_MAP_TTL_OK
    if entry.get("missing"):
        return age <= _EMBY_REPORTING_MAP_TTL_MISSING
    if entry.get("error"):
        return age <= _EMBY_REPORTING_MAP_TTL_ERROR
    return False


def _emby_reporting_media_map_update(key: str, entry: dict) -> None:
    global _EMBY_REPORTING_MAP_GENERATION
    if not key or not isinstance(entry, dict):
        return
    with _EMBY_REPORTING_MAP_LOCK:
        entries = _emby_reporting_load_media_map()
        entries[key] = dict(entry)
        now = _app().time.time()
        for old_key in list(entries.keys()):
            item = entries.get(old_key)
            if not isinstance(item, dict):
                entries.pop(old_key, None)
                continue
            age = now - float(item.get("ts") or 0)
            if item.get("item_id") and age > _EMBY_REPORTING_MAP_TTL_OK * 2:
                entries.pop(old_key, None)
            elif (item.get("missing") or item.get("error")) and age > _EMBY_REPORTING_MAP_TTL_MISSING * 2:
                entries.pop(old_key, None)
        _emby_reporting_save_media_map(entries)
        if entry.get("item_id"):
            _EMBY_REPORTING_MAP_GENERATION += 1


def _emby_reporting_apply_media_map(rows: list, entries: Optional[dict] = None) -> None:
    if not isinstance(rows, list):
        return
    mapping = entries if isinstance(entries, dict) else _emby_reporting_load_media_map()
    if not mapping:
        return
    for row in rows:
        if not isinstance(row, dict) or str(row.get("item_id") or "").strip():
            continue
        entry = mapping.get(_emby_reporting_media_key(row))
        if not isinstance(entry, dict) or not entry.get("item_id"):
            continue
        row["item_id"] = str(entry.get("item_id") or "").strip()
        row["image_tag"] = str(entry.get("image_tag") or "").strip()
        if entry.get("year"):
            row["year"] = str(entry.get("year") or "").strip()


def _emby_reporting_enrich_media_rows(
    base_url: str,
    api_key: str,
    user_id: str,
    rows: list,
    *,
    outcomes: Optional[dict] = None,
) -> None:
    """按标题逐条解析 ItemId；仅供后台单线程补齐调用，页面渲染路径不要直接调用。"""
    uid = str(user_id or "").strip()
    if not base_url or not api_key or not uid or not isinstance(rows, list):
        return

    unresolved = [row for row in rows if isinstance(row, dict) and not str(row.get("item_id") or "").strip()]
    if not unresolved:
        return

    path = f"/Users/{quote(uid, safe='')}/Items"
    for row in unresolved:
        title = str(row.get("label") or "").strip()
        title_key = _app()._normalize_title_for_match(title)
        key = _emby_reporting_media_key(row)
        if not title or not title_key:
            continue
        include_type = "Movie" if str(row.get("kind") or "").strip() == "电影" else "Series"
        params = {
            "SearchTerm": title,
            "Recursive": "true",
            "Limit": "20",
            "IncludeItemTypes": include_type,
            "Fields": "OriginalTitle,ProductionYear,ImageTags",
            "EnableImages": "true",
            "ImageTypeLimit": "1",
        }
        ok, payload, _ = _app()._emby_request_json_cached(
            base_url,
            api_key,
            path,
            params=params,
            timeout=_EMBY_REPORTING_ENRICH_SEARCH_TIMEOUT,
            ttl_seconds=0,
        )
        if not ok or not isinstance(payload, dict):
            if outcomes is not None and key:
                outcomes[key] = "error"
            continue
        exact = []
        for item in payload.get("Items") or []:
            if not isinstance(item, dict) or str(item.get("Type") or "").strip() != include_type:
                continue
            candidate_keys = {
                _app()._normalize_title_for_match(item.get("Name") or ""),
                _app()._normalize_title_for_match(item.get("OriginalTitle") or ""),
            }
            if title_key not in candidate_keys:
                continue
            exact.append(item)
        if not exact:
            if outcomes is not None and key:
                outcomes[key] = "missing"
            continue
        exact.sort(
            key=lambda item: bool(str(((item.get("ImageTags") or {}).get("Primary")) or "").strip()),
            reverse=True,
        )
        item = exact[0]
        item_id = str(item.get("Id") or "").strip()
        if not item_id:
            if outcomes is not None and key:
                outcomes[key] = "missing"
            continue
        image_tags = item.get("ImageTags") if isinstance(item.get("ImageTags"), dict) else {}
        row["item_id"] = item_id
        row["image_tag"] = str(image_tags.get("Primary") or "").strip()
        row["year"] = str(item.get("ProductionYear") or row.get("year") or "").strip()
        if outcomes is not None and key:
            outcomes[key] = "ok"


def _emby_reporting_enrich_resolve_job(key: str, job: tuple) -> dict:
    base_url, api_key, uid, row = job
    rows = [dict(row or {})]
    outcomes = {}
    try:
        _emby_reporting_enrich_media_rows(base_url, api_key, uid, rows, outcomes=outcomes)
    except Exception:
        outcomes[key] = "error"
    resolved = rows[0] if rows else {}
    now = _app().time.time()
    if resolved.get("item_id"):
        entry = {
            "item_id": str(resolved.get("item_id") or "").strip(),
            "image_tag": str(resolved.get("image_tag") or "").strip(),
            "year": str(resolved.get("year") or "").strip(),
            "ts": now,
        }
    elif outcomes.get(key) == "error":
        entry = {"error": True, "ts": now}
    else:
        entry = {"missing": True, "ts": now}
    _emby_reporting_media_map_update(key, entry)
    return entry


def _emby_reporting_enrich_worker_loop() -> None:
    global _EMBY_REPORTING_ENRICH_THREAD
    while True:
        with _EMBY_REPORTING_ENRICH_LOCK:
            if not _EMBY_REPORTING_ENRICH_PENDING:
                _EMBY_REPORTING_ENRICH_THREAD = None
                return
            key, job = _EMBY_REPORTING_ENRICH_PENDING.popitem()
        try:
            _emby_reporting_enrich_resolve_job(key, job)
        except Exception:
            pass
        try:
            _app().time.sleep(_EMBY_REPORTING_ENRICH_INTERVAL_SECONDS)
        except Exception:
            pass


def _emby_reporting_schedule_media_enrich(base_url: str, api_key: str, user_id: str, rows: list) -> int:
    """把未命中本地映射的媒体榜条目丢进后台单线程队列（不阻塞页面，也不并发打 Emby）。"""
    global _EMBY_REPORTING_ENRICH_THREAD
    uid = str(user_id or "").strip()
    if not base_url or not api_key or not uid or not isinstance(rows, list):
        return 0
    entries = _emby_reporting_load_media_map()
    now = _app().time.time()
    queued = 0
    with _EMBY_REPORTING_ENRICH_LOCK:
        for row in rows:
            if not isinstance(row, dict) or str(row.get("item_id") or "").strip():
                continue
            key = _emby_reporting_media_key(row)
            if not key or key in _EMBY_REPORTING_ENRICH_PENDING:
                continue
            entry = entries.get(key)
            if isinstance(entry, dict) and _emby_reporting_media_map_entry_fresh(entry, now):
                continue
            if len(_EMBY_REPORTING_ENRICH_PENDING) >= _EMBY_REPORTING_ENRICH_MAX_PENDING:
                break
            _EMBY_REPORTING_ENRICH_PENDING[key] = (
                str(base_url or "").strip(),
                str(api_key or "").strip(),
                uid,
                dict(row),
            )
            queued += 1
        if queued:
            thread = _EMBY_REPORTING_ENRICH_THREAD
            if thread is None or not thread.is_alive():
                thread = threading.Thread(
                    target=_emby_reporting_enrich_worker_loop,
                    name="emby-reporting-enrich",
                    daemon=True,
                )
                _EMBY_REPORTING_ENRICH_THREAD = thread
                thread.start()
    return queued


def _build_emby_reporting_stats(base_url: str, api_key: str, *, days: int = 30, user_id: str = "") -> dict:
    cache_key = None
    stats = {
        "available": False,
        "error": "",
        "days": max(1, int(days or 30)),
        "summary": {
            "play_count": 0,
            "total_hours": 0.0,
            "active_users": 0,
            "content_count": 0,
        },
        "trend": [],
        "count_axis": ["5", "4", "3", "2", "1", "0"],
        "time_axis": ["5", "4", "3", "2", "1", "0"],
        "user_top": [],
        "media_top": [],
    }
    if not base_url or not api_key:
        return stats
    cache_key = (
        "emby-reporting-stats",
        str(base_url or "").strip().rstrip("/"),
        _app()._emby_cache_token_sig(api_key),
        str(user_id or "").strip(),
        stats["days"],
        _EMBY_REPORTING_MAP_GENERATION,
    )
    cached_stats = _app()._emby_ttl_cache_get(cache_key, 90)
    if isinstance(cached_stats, dict):
        if "count_axis" not in cached_stats or "time_axis" not in cached_stats:
            trend_rows = cached_stats.get("trend") or []
            _, c_axis = _emby_reporting_nice_axis(max([_app()._as_float(r.get("count")) for r in trend_rows] or [0]), steps=5, allow_float=False)
            _, t_axis = _emby_reporting_nice_axis(max([_app()._as_float(r.get("time_hours")) for r in trend_rows] or [0]), steps=5, allow_float=True)
            cached_stats.setdefault("count_axis", c_axis)
            cached_stats.setdefault("time_axis", t_axis)
        # 缓存命中直接返回：页面渲染路径绝不触发任何 Emby 搜索请求。
        return cached_stats

    params = {"days": stats["days"], "filter": "Movie,Episode"}
    report_requests = {
        "count": ("/user_usage_stats/PlayActivity", {**params, "data_type": "count"}),
        "time": ("/user_usage_stats/PlayActivity", {**params, "data_type": "time"}),
        "users": ("/user_usage_stats/UserId/BreakdownReport", {"days": stats["days"]}),
        "movies": ("/user_usage_stats/MoviesReport", {"days": stats["days"]}),
        "tv": ("/user_usage_stats/TvShowsReport", {"days": stats["days"]}),
    }
    report_results = {}
    with _app().ThreadPoolExecutor(max_workers=min(5, len(report_requests))) as executor:
        future_map = {
            executor.submit(
                _app()._emby_request_json_cached,
                base_url,
                api_key,
                path,
                params=request_params,
                timeout=20,
                ttl_seconds=90,
            ): name
            for name, (path, request_params) in report_requests.items()
        }
        for future in _app().as_completed(future_map):
            name = future_map[future]
            try:
                report_results[name] = future.result()
            except Exception as e:
                report_results[name] = (False, None, f"{type(e).__name__}: {e}")

    ok_count, count_payload, count_err = report_results.get("count", (False, None, "Playback Reporting 插件不可用"))
    if not ok_count:
        stats["error"] = count_err or "Playback Reporting 插件不可用"
        _app()._emby_ttl_cache_set(cache_key, stats)
        return stats
    ok_time, time_payload, _ = report_results.get("time", (False, [], ""))
    ok_users, users_payload, _ = report_results.get("users", (False, [], ""))
    ok_movies, movies_payload, _ = report_results.get("movies", (False, [], ""))
    ok_tv, tv_payload, _ = report_results.get("tv", (False, [], ""))

    count_series = _app()._emby_reporting_usage_series(count_payload, stats["days"])
    time_series = _app()._emby_reporting_usage_series(time_payload if ok_time else [], stats["days"], value_divisor=3600.0)
    play_count = sum(int(round(row.get("value") or 0)) for row in count_series)
    total_hours = sum(_app()._as_float(row.get("value")) for row in time_series)
    user_top = _app()._emby_reporting_top_rows(users_payload if ok_users else [], limit=10)
    movie_top = _app()._emby_reporting_top_rows(movies_payload if ok_movies else [], label_keys=("name", "label"), limit=20, kind="电影")
    tv_top = _app()._emby_reporting_top_rows(tv_payload if ok_tv else [], label_keys=("name", "label"), limit=20, kind="剧集")
    media_top = sorted(movie_top + tv_top, key=lambda item: (item.get("count") or 0, item.get("time_hours") or 0), reverse=True)[:20]
    _emby_reporting_apply_media_map(media_top)
    max_media = max([row.get("count") or 0 for row in media_top] or [1])
    for row in media_top:
        row["width"] = max(2, round(((row.get("count") or 0) / max(1, max_media)) * 100, 2)) if row.get("count") else 0
    unresolved_media_rows = [row for row in media_top if not str(row.get("item_id") or "").strip()]
    if unresolved_media_rows:
        # 未命中本地映射的条目交给后台单线程慢慢补齐，页面先以纯文本展示。
        try:
            _emby_reporting_schedule_media_enrich(base_url, api_key, user_id, unresolved_media_rows)
        except Exception:
            pass

    trend_rows = _app()._emby_reporting_prepare_trend(count_payload, time_payload if ok_time else [], stats["days"])
    _, count_axis = _emby_reporting_nice_axis(max([_app()._as_float(r.get("value")) for r in count_series] or [0]), steps=5, allow_float=False)
    _, time_axis = _emby_reporting_nice_axis(max([_app()._as_float(r.get("value")) for r in time_series] or [0]), steps=5, allow_float=True)

    total_active_users = len(users_payload) if (ok_users and isinstance(users_payload, list)) else len(user_top)
    total_movies = len(movies_payload) if (ok_movies and isinstance(movies_payload, list)) else len(movie_top)
    total_tv = len(tv_payload) if (ok_tv and isinstance(tv_payload, list)) else len(tv_top)
    stats.update({
        "available": True,
        "trend": trend_rows,
        "count_axis": count_axis,
        "time_axis": time_axis,
        "user_top": user_top,
        "media_top": media_top,
        "summary": {
            "play_count": play_count,
            "total_hours": round(total_hours, 1),
            "active_users": total_active_users,
            "content_count": total_movies + total_tv,
        },
    })
    _app()._emby_ttl_cache_set(cache_key, stats)
    return stats


def _emby_reporting_days_from_request() -> int:
    raw = str(_app().request.args.get("days") or "30").strip().lower()
    if raw in ("year", "365", "all", "全年"):
        return 365
    try:
        days = int(raw)
    except Exception:
        days = 30
    if days not in (7, 30, 90, 365):
        days = 30
    return days


def _build_emby_manage_context(config: dict, *, scan_duplicates: bool = False, active_tab: str = "dashboard") -> dict:
    drama_cfg = config.get("drama_calendar") or {}
    emby_cfg = _app()._normalize_emby_gap_fill_config(drama_cfg.get("emby_gap_fill"))
    danmu_cfg = _app()._normalize_danmu_auto_download_config(
        drama_cfg.get("danmu_auto_download"),
        drama_cfg.get("emby_gap_fill"),
    )
    role_localization_cfg = _app()._normalize_emby_role_localization_config(
        drama_cfg.get("emby_role_localization"),
        drama_cfg.get("emby_gap_fill"),
    )
    library_notify_cfg = _app()._normalize_emby_library_notify_config(
        drama_cfg.get("emby_library_notify"),
    )
    wxpusher_cfg = _app()._normalize_wxpusher_config(config.get("wxpusher"))
    base_url = str(emby_cfg.get("base_url") or "").strip().rstrip("/")
    api_key = str(emby_cfg.get("api_key") or "").strip()
    library_ids = _app()._parse_emby_library_ids(emby_cfg.get("library_ids"))
    selected_duplicate_library_ids = _app()._parse_emby_library_ids(_app().request.args.getlist("library_id"))
    duplicate_year_filter = _app()._emby_duplicate_year_filter_from_request_args()
    organize_filter = _app()._emby_organize_filter_from_request_args()
    active_tab = active_tab if active_tab in ("dashboard", "playback", "duplicates", "organize", "low_rating", "poster", "settings", "gap_fill", "role_localization", "danmu") else "dashboard"
    if (not scan_duplicates) and active_tab in ("duplicates", "organize", "low_rating"):
        with _app()._EMBY_DUPLICATE_SCAN_LOCK:
            latest_duplicate_scan_state = _app()._load_emby_duplicate_scan_state()
        latest_status = str(latest_duplicate_scan_state.get("status") or "")
        try:
            latest_updated_at = float(latest_duplicate_scan_state.get("updated_at") or latest_duplicate_scan_state.get("started_at") or 0)
        except Exception:
            latest_updated_at = 0
        if (
            latest_status == "running"
            and str(latest_duplicate_scan_state.get("active_tab") or "") == active_tab
            and (_app().time.time() - latest_updated_at) < 15 * 60
            and _app()._emby_duplicate_scan_thread_alive_for_state(latest_duplicate_scan_state)
        ):
            scan_duplicates = True
            selected_duplicate_library_ids = _app()._parse_emby_library_ids(latest_duplicate_scan_state.get("selected_library_ids") or [])
            latest_year_filter = latest_duplicate_scan_state.get("year_filter")
            if isinstance(latest_year_filter, dict):
                duplicate_year_filter = latest_year_filter
            latest_organize_filter = latest_duplicate_scan_state.get("organize_filter")
            if isinstance(latest_organize_filter, dict):
                organize_filter = _app()._normalize_emby_organize_filter(latest_organize_filter)
    role_tab_fast_mode = active_tab == "role_localization" and not bool(scan_duplicates)
    needs_user = active_tab in ("dashboard", "playback", "duplicates", "organize", "low_rating", "poster", "gap_fill", "role_localization", "danmu") or bool(scan_duplicates)
    needs_libraries = active_tab in ("dashboard", "duplicates", "organize", "low_rating", "poster", "gap_fill", "role_localization", "danmu") or bool(scan_duplicates)
    needs_dashboard = active_tab == "dashboard"
    needs_playback = active_tab in ("dashboard", "playback")
    needs_reporting = active_tab == "playback"
    user_id = ""
    user_err = ""
    if needs_user:
        user_id, user_err = _app()._emby_resolve_user_id(base_url, api_key, emby_cfg.get("user_id") or "", timeout=8)
    connection_error = user_err if (base_url and api_key and needs_user and not user_id) else ""

    system_info = {}
    users = []
    emby_libraries = []
    library_error = ""
    item_counts = {}
    duplicate_groups = []
    duplicate_scan_error = ""
    duplicate_scan_state = {"status": "idle", "matches": False}
    scanned_count = 0
    playback_stats = _app()._build_emby_playback_stats([])
    playback_error = ""
    reporting_days = _app()._emby_reporting_days_from_request()
    reporting_stats = _app()._build_emby_reporting_stats("", "", days=reporting_days)

    if base_url and api_key:
        if needs_dashboard:
            def _fetch_sys_info():
                return _app()._emby_request_json_cached(base_url, api_key, "/System/Info", timeout=15, ttl_seconds=60)

            def _fetch_sessions():
                return _app()._emby_request_json_cached(base_url, api_key, "/Sessions", timeout=8, ttl_seconds=5)

            def _fetch_libs():
                return _app()._emby_fetch_library_items(base_url, api_key, user_id, timeout=8)

            def _fetch_counts():
                return _app()._emby_request_json_cached(
                    base_url,
                    api_key,
                    "/Items/Counts",
                    params={"UserId": user_id},
                    timeout=8,
                    ttl_seconds=60,
                )

            with _app().ThreadPoolExecutor(max_workers=4) as executor:
                fut_sys = executor.submit(_fetch_sys_info)
                fut_sess = executor.submit(_fetch_sessions)
                fut_libs = executor.submit(_fetch_libs) if user_id else None
                fut_counts = executor.submit(_fetch_counts) if user_id else None

                try:
                    ok, payload, err = fut_sys.result()
                    if ok and isinstance(payload, dict):
                        system_info = payload
                    elif not connection_error:
                        connection_error = err
                except Exception as exc:
                    if not connection_error:
                        connection_error = f"{type(exc).__name__}: {exc}"

                try:
                    ok, payload, err = fut_sess.result()
                    if ok and isinstance(payload, list):
                        playback_stats = _app()._build_emby_playback_stats(payload)
                    elif err:
                        playback_error = err
                except Exception as exc:
                    playback_error = f"{type(exc).__name__}: {exc}"

                if fut_libs is not None:
                    try:
                        emby_libraries, library_error = fut_libs.result()
                    except Exception as exc:
                        library_error = f"{type(exc).__name__}: {exc}"

                if fut_counts is not None:
                    try:
                        ok, payload, _ = fut_counts.result()
                        if ok and isinstance(payload, dict):
                            item_counts = payload
                    except Exception:
                        pass
        else:
            if needs_playback:
                ok, payload, err = _app()._emby_request_json_cached(base_url, api_key, "/Sessions", timeout=8, ttl_seconds=5)
                if ok and isinstance(payload, list):
                    playback_stats = _app()._build_emby_playback_stats(payload)
                elif err:
                    playback_error = err

            if needs_reporting:
                reporting_stats = _app()._build_emby_reporting_stats(base_url, api_key, days=reporting_days, user_id=user_id)

            if role_tab_fast_mode:
                # Keep role-localization tab responsive even when Emby is slow/busy.
                user_err = ""
                connection_error = ""

            if user_id and needs_libraries:
                emby_libraries, library_error = _app()._emby_fetch_library_items(base_url, api_key, user_id, timeout=8)
                if scan_duplicates:
                    duplicate_scan_state = _app()._get_matching_emby_duplicate_scan_state(
                        active_tab,
                        selected_duplicate_library_ids,
                        duplicate_year_filter,
                        organize_filter,
                    )
                    if duplicate_scan_state.get("status") == "success":
                        duplicate_groups = duplicate_scan_state.get("groups") if isinstance(duplicate_scan_state.get("groups"), list) else []
                        scanned_count = int(duplicate_scan_state.get("scanned_count") or 0)
                        duplicate_scan_error = str(duplicate_scan_state.get("error") or "")
                    elif duplicate_scan_state.get("status") == "error":
                        duplicate_scan_error = str(duplicate_scan_state.get("error") or duplicate_scan_state.get("message") or "扫描失败")
                    elif duplicate_scan_state.get("status") == "running":
                        duplicate_scan_error = ""
        if active_tab == "role_localization" and not emby_libraries and library_ids:
            # Fallback: keep library selector usable even when Emby is slow/unreachable.
            emby_libraries = [
                {"id": lid, "name": f"库 {lid}", "type": ""}
                for lid in library_ids
                if str(lid or "").strip()
            ]

    gap_fill_libraries = list(emby_libraries)

    scheduler_state = _app().get_emby_gap_fill_scheduler_state()
    role_localization_state = _app().get_emby_role_localization_state()
    role_localization_auto_state = _app().get_emby_role_localization_auto_state()
    library_notify_state = _app().get_emby_library_notify_scheduler_state()
    role_localization_failures = _app().get_emby_role_localization_failure_items(limit=100) if active_tab == "role_localization" else []
    missing_items = scheduler_state.get("last_missing_items") if isinstance(scheduler_state.get("last_missing_items"), list) else []
    submitted_items = scheduler_state.get("last_submitted_items") if isinstance(scheduler_state.get("last_submitted_items"), list) else []
    emby_summary = scheduler_state.get("last_summary") if isinstance(scheduler_state.get("last_summary"), dict) else {}
    show_cooldown_items = str(_app().request.args.get("show_cooldown") or "").strip().lower() in ("1", "true", "yes", "on")
    if active_tab in ("gap_fill", "dashboard") and missing_items:
        # 快照里的冷却标记是扫描时刻算的；渲染前按实时 requested 状态重算，
        # 保证「清除冷却」/冷却到期立即生效。
        _live_gap_state = _app()._load_emby_gap_fill_state_data()
        missing_items = _app()._refresh_gap_missing_cooldown_flags(
            missing_items,
            _live_gap_state.get("requested") if isinstance(_live_gap_state.get("requested"), dict) else {},
            emby_cfg.get("request_cooldown_hours", 24),
        )
        # 冷却中的条目（已提交成功、等下载整理）默认从缺失列表隐藏，避免碍眼；
        # ?show_cooldown=1 可临时显示全部。
        missing_items, hidden_cooldown_count = _app()._filter_visible_gap_missing_items(missing_items, show_cooldown_items)
    else:
        hidden_cooldown_count = 0
    duplicate_scan_query = _app()._emby_duplicate_scan_query(active_tab, selected_duplicate_library_ids, duplicate_year_filter, organize_filter)
    return {
        "emby_cfg": emby_cfg,
        "danmu_cfg": danmu_cfg,
        "role_localization_cfg": role_localization_cfg,
        "library_notify_cfg": library_notify_cfg,
        "library_notify_item_types": _app()._parse_csv_tokens(library_notify_cfg.get("item_types")),
        "library_notify_library_ids": _app()._parse_emby_library_ids(library_notify_cfg.get("library_ids")),
        "wxpusher_cfg": wxpusher_cfg,
        "base_url": base_url,
        "has_api_key": bool(api_key),
        "user_id": user_id,
        "poster_state_scope": _app()._emby_poster_server_signature(base_url, api_key) if base_url and api_key else "",
        "configured_library_ids": library_ids,
        "gap_fill_library_ids": _app()._parse_emby_library_ids(emby_cfg.get("gap_fill_library_ids")),
        "gap_fill_libraries": gap_fill_libraries,
        "emby_libraries": emby_libraries,
        "library_error": library_error,
        "selected_duplicate_library_ids": selected_duplicate_library_ids,
        "selected_duplicate_year": duplicate_year_filter.get("year") or "",
        "duplicate_year_filter": duplicate_year_filter,
        "organize_filter": organize_filter,
        "low_rating_filter": organize_filter,
        "duplicate_year_filter_label": _app()._emby_duplicate_year_filter_label(duplicate_year_filter),
        "duplicate_year_options": _app()._emby_duplicate_year_options(duplicate_year_filter.get("year") or "", duplicate_groups),
        "connection_error": connection_error,
        "system_info": system_info,
        "users": users,
        "item_counts": item_counts,
        "playback_stats": playback_stats,
        "playback_error": playback_error,
        "reporting_stats": reporting_stats,
        "reporting_days": reporting_days,
        "scheduler_state": scheduler_state,
        "role_localization_state": role_localization_state,
        "role_localization_auto_state": role_localization_auto_state,
        "library_notify_state": library_notify_state,
        "role_localization_failures": role_localization_failures,
        "emby_summary": emby_summary,
        "missing_items": missing_items,
        "submitted_items": submitted_items,
        "show_cooldown_items": show_cooldown_items,
        "hidden_cooldown_count": hidden_cooldown_count,
        "duplicate_groups": duplicate_groups,
        "duplicate_scan_error": duplicate_scan_error,
        "duplicate_scan_state": duplicate_scan_state,
        "duplicate_scan_status_url": f"{_app().url_for('emby_scan_status')}?{urlencode(duplicate_scan_query)}",
        "duplicate_scanned_count": scanned_count,
        "scan_duplicates": scan_duplicates,
        "delete_auth_configured": bool(emby_cfg.get("delete_access_token")),
        "delete_user_name": emby_cfg.get("delete_user_name") or emby_cfg.get("delete_user_id") or "",
        "poster_path_mappings": emby_cfg.get("poster_path_mappings") or [],
        "poster_path_mappings_text": _app()._emby_poster_path_mappings_text(emby_cfg.get("poster_path_mappings")),
        "duplicate_source_rules": emby_cfg.get("duplicate_source_rules") or [],
        "duplicate_source_rules_text": _app()._emby_duplicate_source_rules_text(emby_cfg.get("duplicate_source_rules")),
    }


__all__ = [
    "_as_float",
    "_as_int",
    "_build_emby_low_rating_rows",
    "_build_emby_manage_context",
    "_build_emby_organize_groups",
    "_build_emby_playback_stats",
    "_build_emby_reporting_stats",
    "_danmu_auto_download_cfg_from_form",
    "_emby_collapse_strm_proxy_versions",
    "_emby_detail_has_media_traits",
    "_emby_detail_is_strm",
    "_emby_duplicate_candidate_items",
    "_emby_enrich_items_with_version_details",
    "_emby_fetch_additional_parts_for_versions",
    "_emby_fetch_episodes_for_series_versions",
    "_emby_fetch_item_detail_for_versions",
    "_emby_fetch_library_items",
    "_emby_fetch_library_locations",
    "_emby_fetch_media_items_for_dedupe",
    "_emby_fetch_primary_image_info",
    "_emby_gap_cfg_from_form",
    "_emby_gap_fill_cfg_from_form",
    "_emby_is_strm_path",
    "_emby_item_has_inline_media_versions",
    "_emby_library_ids_by_type",
    "_emby_library_notify_cfg_from_form",
    "_emby_media_display_path",
    "_emby_media_source_details",
    "_emby_media_source_paths",
    "_emby_media_version_title",
    "_emby_path_dir_and_stem",
    "_emby_path_stem_key",
    "_emby_pick_stream",
    "_emby_primary_image_is_media_sidecar",
    "_emby_reporting_days_from_request",
    "_emby_reporting_enrich_media_rows",
    "_emby_reporting_prepare_trend",
    "_emby_reporting_row_value",
    "_emby_reporting_top_rows",
    "_emby_reporting_usage_series",
    "_emby_role_localization_cfg_from_form",
    "_emby_role_localization_cfg_from_payload",
    "_emby_scan_option_int",
    "_emby_split_media_sources",
    "_emby_upload_primary_image",
    "_emby_verify_primary_image_download",
    "_emby_version_group_key",
    "_emby_video_flags",
    "_emby_year_filter_request_params",
    "_form_has_emby_role_localization_settings",
    "_format_bitrate_human",
    "_format_bytes_human",
    "_format_emby_ticks",
    "_wxpusher_cfg_from_form",
]
