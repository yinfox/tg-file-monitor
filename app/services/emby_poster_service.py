"""Emby poster extraction, smart frame scoring, preview, and sidecar service.

Extracted from ``app/app.py`` while preserving full symbol compatibility via
re-exports in ``app/app.py``.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import shutil
import subprocess
import sys
import time
import uuid
from typing import Optional, Tuple
from urllib.parse import quote, unquote, urlencode, urlsplit


def _app():
    mod = sys.modules.get("app.app")
    if mod is None:
        import app.app as mod
    return mod


def _normalize_emby_poster_item_id(value) -> str:
    item_id = str(value or "").strip()
    if (
        not item_id
        or len(item_id) > 160
        or "/" in item_id
        or "\\" in item_id
        or any(ord(char) < 32 for char in item_id)
    ):
        return ""
    return item_id


def _emby_item_has_primary_image(item: Optional[dict]) -> bool:
    return _app()._emby_item_has_image_type(item, "Primary")


def _emby_item_has_image_type(item: Optional[dict], image_type: str) -> bool:
    if not isinstance(item, dict):
        return False
    wanted_type = str(image_type or "Primary").strip() or "Primary"
    image_tags = item.get("ImageTags")
    if isinstance(image_tags, dict):
        for key, value in image_tags.items():
            if str(key or "").strip().lower() == wanted_type.lower() and str(value or "").strip():
                return True
    return bool(str(item.get(f"{wanted_type}ImageTag") or "").strip())


def _normalize_emby_poster_image_mode(value) -> str:
    normalized = str(value or "auto").strip().lower()
    if normalized in ("auto", "default", "emby"):
        return "auto"
    if normalized in ("both", "dual", "all", "portrait+landscape", "portrait_landscape"):
        return "portrait"
    if normalized in ("landscape", "horizontal", "thumb", "16:9", "16x9"):
        return "landscape"
    return "portrait"


def _resolve_emby_poster_image_mode(image_mode, item: dict, source_item: Optional[dict] = None) -> str:
    """Resolve automatic orientation from existing Emby metadata without extra I/O.

    Primary image proportions take precedence over video proportions. Movies and
    series use poster cards; unclassified videos use their native orientation.
    This does not read or modify an Emby client's display preferences.
    """
    mode = _normalize_emby_poster_image_mode(image_mode)
    if mode != "auto":
        return mode
    try:
        ratio = float(item.get("PrimaryImageAspectRatio") or 0)
    except (TypeError, ValueError):
        ratio = 0
    if 0 < ratio < float("inf"):
        return "landscape" if ratio > 1 else "portrait"
    source = source_item or item
    item_type = str(item.get("Type") or "").lower()
    effective_type = str(source.get("Type") or "").lower() if item_type == "folder" else item_type
    if effective_type in ("movie", "series", "season", "boxset"):
        return "portrait"
    if effective_type in ("video", "episode", "folder"):
        return _emby_video_orientation(source) or "landscape"
    return "portrait"


def _emby_poster_image_spec(image_mode: str = "auto") -> dict:
    mode = _normalize_emby_poster_image_mode(image_mode)
    if mode == "landscape":
        return {
            "mode": "landscape",
            "image_type": "Primary",
            "filename": "poster.jpg",
            "alternate_filenames": ("poster.jpg", "poster.jpeg"),
            "width": _app().EMBY_POSTER_LANDSCAPE_WIDTH,
            "height": _app().EMBY_POSTER_LANDSCAPE_HEIGHT,
            "label": "横屏海报",
        }
    return {
        "mode": mode,
        "image_type": "Primary",
        "filename": "poster.jpg",
        "alternate_filenames": ("poster.jpg", "poster.jpeg"),
        "width": _app().EMBY_POSTER_WIDTH,
        "height": _app().EMBY_POSTER_HEIGHT,
        "label": "跟随 Emby" if mode == "auto" else "竖屏海报",
    }


def _emby_poster_image_specs(image_mode: str = "auto") -> list:
    return [_emby_poster_image_spec(image_mode)]


def _emby_poster_runtime_seconds(item: Optional[dict]) -> float:
    if not isinstance(item, dict):
        return 0.0
    tick_values = [item.get("RunTimeTicks")]
    media_sources = item.get("MediaSources")
    if isinstance(media_sources, list):
        for source in media_sources:
            if isinstance(source, dict):
                tick_values.append(source.get("RunTimeTicks"))
    for raw_ticks in tick_values:
        try:
            ticks = float(raw_ticks or 0)
        except Exception:
            ticks = 0
        if ticks > 0:
            return ticks / 10_000_000.0
    return 0.0


def _emby_poster_item_summary(item: dict) -> dict:
    media_type = str((item or {}).get("Type") or "").strip()
    overview = re.sub(r"\s+", " ", str((item or {}).get("Overview") or "")).strip()
    if len(overview) > 280:
        overview = overview[:277].rstrip() + "..."
    duration_seconds = _app()._emby_poster_runtime_seconds(item)
    return {
        "id": str((item or {}).get("Id") or "").strip(),
        "name": str((item or {}).get("Name") or "未命名媒体").strip(),
        "year": str((item or {}).get("ProductionYear") or "").strip(),
        "type": media_type,
        "type_label": {
            "Movie": "电影",
            "Series": "剧集",
            "Folder": "文件夹",
        }.get(media_type, media_type or "媒体"),
        "overview": overview,
        "runtime_minutes": int(round(duration_seconds / 60.0)) if duration_seconds > 0 else 0,
    }


def _emby_video_orientation(item: Optional[dict]) -> str:
    """Return orientation from the first usable video stream dimensions."""
    if not isinstance(item, dict):
        return ""
    streams = []
    media_sources = item.get("MediaSources")
    if isinstance(media_sources, list):
        for source in media_sources:
            if isinstance(source, dict) and isinstance(source.get("MediaStreams"), list):
                streams.extend(source["MediaStreams"])
    if isinstance(item.get("MediaStreams"), list):
        streams.extend(item["MediaStreams"])
    for stream in streams:
        if not isinstance(stream, dict) or str(stream.get("Type") or "").lower() != "video":
            continue
        try:
            width = float(stream.get("Width") or 0)
            height = float(stream.get("Height") or 0)
        except (TypeError, ValueError):
            continue
        if width > 0 and height > 0:
            return "landscape" if width > height else "portrait"
    for width_key, height_key in (("VideoWidth", "VideoHeight"), ("Width", "Height")):
        try:
            width = float(item.get(width_key) or 0)
            height = float(item.get(height_key) or 0)
        except (TypeError, ValueError):
            continue
        if width > 0 and height > 0:
            return "landscape" if width > height else "portrait"
    return ""


def _emby_poster_orientation(
    item: Optional[dict],
    emby_cfg: Optional[dict] = None,
    *,
    allow_cloud_mounts: bool = False,
) -> str:
    if not isinstance(item, dict):
        return ""
    if str(item.get("Type") or "").strip() == "Folder":
        media_path = _emby_poster_storage_path(item)
        has_accessible_directory = False
        candidates = _emby_poster_scan_candidates(
            _app()._emby_poster_sidecar_candidates(media_path, emby_cfg),
            allow_cloud_mounts=allow_cloud_mounts,
        )
        for candidate in candidates:
            directory = str(candidate.get("path") or "").strip()
            if not directory or not os.path.isdir(directory):
                continue
            has_accessible_directory = True
            is_cloud = allow_cloud_mounts and _app()._emby_poster_is_cloud_mount_path(directory)
            for filename in _emby_poster_probe_filenames("portrait", is_cloud=is_cloud):
                image_path = os.path.join(directory, filename)
                if not os.path.isfile(image_path):
                    continue
                try:
                    from PIL import Image
                    with Image.open(image_path) as image:
                        width, height = image.size
                    return "landscape" if width > height else "portrait"
                except Exception:
                    continue
        # 映射目录可能只在 Emby 容器内可见。此时仍应使用 Emby 返回的
        # PrimaryImageAspectRatio 判断已入库文件夹海报的实际方向。
        if has_accessible_directory:
            return ""
    video_orientation = _emby_video_orientation(item)
    if video_orientation:
        return video_orientation
    try:
        aspect_ratio = float(item.get("PrimaryImageAspectRatio") or 0)
    except Exception:
        aspect_ratio = 0
    if aspect_ratio > 0:
        return "landscape" if aspect_ratio > 1 else "portrait"
    return ""


def _emby_folder_has_image_file(
    item: Optional[dict],
    emby_cfg: Optional[dict] = None,
    image_mode: str = "portrait",
    *,
    allow_cloud_mounts: bool = False,
) -> bool:
    if not isinstance(item, dict) or str(item.get("Type") or "").strip() != "Folder":
        return False
    media_path = _emby_poster_storage_path(item)
    has_accessible_directory = False
    candidates = _emby_poster_scan_candidates(
        _app()._emby_poster_sidecar_candidates(media_path, emby_cfg),
        allow_cloud_mounts=allow_cloud_mounts,
    )
    for candidate in candidates:
        directory = str(candidate.get("path") or "").strip()
        if not directory or not os.path.isdir(directory):
            continue
        has_accessible_directory = True
        is_cloud = allow_cloud_mounts and _app()._emby_poster_is_cloud_mount_path(directory)
        try:
            for filename in _emby_poster_probe_filenames(image_mode, is_cloud=is_cloud):
                if os.path.isfile(os.path.join(directory, filename)):
                    return True
        except Exception:
            continue
    # 本程序与 Emby 使用不同挂载路径或目录暂时不可达时，以 Emby 已识别的
    # Primary 图片标签为准，避免把实际存在的 poster.jpg 全部报成缺失。
    return (not has_accessible_directory) and _app()._emby_item_has_image_type(
        item,
        _emby_poster_image_spec(image_mode)["image_type"],
    )


def _emby_folder_has_poster_file(
    item: Optional[dict],
    emby_cfg: Optional[dict] = None,
    *,
    allow_cloud_mounts: bool = False,
) -> bool:
    return _emby_folder_has_image_file(
        item,
        emby_cfg,
        "portrait",
        allow_cloud_mounts=allow_cloud_mounts,
    )


def _emby_fetch_poster_candidates(
    base_url: str,
    api_key: str,
    user_id: str,
    *,
    library_id: str = "",
    search_term: str = "",
    item_type: str = "all",
    start_index: int = 0,
    result_limit: int = 60,
    scan_limit: int = 2000,
    emby_cfg: Optional[dict] = None,
    image_mode: str = "auto",
    poster_filter: str = "missing",
    created_since: Optional[float] = None,
) -> Tuple[dict, str]:
    uid = str(user_id or "").strip()
    if not uid:
        return {}, "Emby 用户 ID 为空"

    type_value = str(item_type or "all").strip().lower()
    image_specs = _emby_poster_image_specs(image_mode)
    normalized_filter = str(poster_filter or "missing").strip().lower()
    if normalized_filter not in ("any", "all", "portrait", "landscape", "missing"):
        normalized_filter = "missing"
    type_tokens = [token.strip().capitalize() for token in type_value.split(',') if token.strip()]
    include_types = {
        "movie": "Movie",
        "series": "Series",
        "folder": "Folder",
    }.get(type_value, ','.join(token for token in type_tokens if token in ("Movie", "Series", "Folder")) or "Movie,Series,Folder")
    try:
        cursor = max(0, int(start_index or 0))
    except Exception:
        cursor = 0
    try:
        wanted = max(1, min(int(result_limit or 60), 100))
    except Exception:
        wanted = 60
    try:
        requested_scan_limit = int(scan_limit or 0)
    except Exception:
        requested_scan_limit = 0
    # Zero means the complete library. Keep each request bounded by page_limit
    # while allowing the loop to continue until Emby reports exhaustion.
    max_scanned = max(1, min(requested_scan_limit, 50000)) if requested_scan_limit > 0 else 50000

    path = f"/Users/{quote(uid, safe='')}/Items"
    keyword = str(search_term or "").strip()[:120]
    parent_id = _normalize_emby_poster_item_id(library_id)
    found = []
    scanned_count = 0
    total_count = 0
    exhausted = False
    stopped_on_result_limit = False
    page_size = max(1, int(getattr(_app(), "EMBY_POSTER_SCAN_PAGE_SIZE", 1000) or 1000))

    while len(found) < wanted and scanned_count < max_scanned:
        page_limit = min(page_size, max_scanned - scanned_count)
        params = {
            "Recursive": "true",
            "IncludeItemTypes": include_types,
            "Fields": "Path,ProductionYear,Overview,ImageTags,PrimaryImageAspectRatio,RunTimeTicks,DateCreated",
            "EnableImages": "true",
            "ImageTypeLimit": "1",
            "SortBy": "DateCreated,SortName" if created_since is not None else "SortName",
            "SortOrder": "Descending" if created_since is not None else "Ascending",
            "Limit": str(page_limit),
            "StartIndex": str(cursor),
        }
        if parent_id:
            params["ParentId"] = parent_id
        if keyword:
            params["SearchTerm"] = keyword

        ok, payload, err = _app()._emby_request_json(base_url, api_key, path, params=params, timeout=30)
        if not ok or not isinstance(payload, dict):
            return {}, err or "缺海报媒体查询失败"
        page_items = payload.get("Items")
        if not isinstance(page_items, list):
            return {}, "Emby 媒体列表格式异常"
        try:
            total_count = max(total_count, int(payload.get("TotalRecordCount") or 0))
        except Exception:
            pass
        if not page_items:
            exhausted = True
            break

        page_start = cursor
        consumed = 0
        for raw_item in page_items:
            consumed += 1
            scanned_count += 1
            if not isinstance(raw_item, dict):
                continue
            if created_since is not None and raw_item.get('DateCreated'):
                try:
                    from datetime import datetime, timezone
                    created = datetime.fromisoformat(str(raw_item['DateCreated']).replace('Z', '+00:00'))
                    if created.tzinfo is None:
                        created = created.replace(tzinfo=timezone.utc)
                    if created.timestamp() < created_since:
                        exhausted = True
                        break
                except (ValueError, TypeError, OverflowError):
                    pass  # Missing/invalid dates must not hide later candidates.
            item_id = _normalize_emby_poster_item_id(raw_item.get("Id"))
            if not item_id:
                continue
            raw_type = str(raw_item.get("Type") or "").strip()
            missing_image_modes = []
            for image_spec in image_specs:
                if raw_type == "Folder":
                    image_exists = _app()._emby_folder_has_image_file(
                        raw_item,
                        emby_cfg,
                        image_spec["mode"],
                        allow_cloud_mounts=False,
                    )
                else:
                    image_exists = _app()._emby_item_has_image_type(
                        raw_item,
                        image_spec["image_type"],
                    )
                if not image_exists:
                    missing_image_modes.append(image_spec["mode"])
            has_poster = not missing_image_modes
            if normalized_filter == "missing" and has_poster:
                continue
            if normalized_filter in ("all", "portrait", "landscape") and not has_poster:
                continue
            orientation = (
                _app()._emby_poster_orientation(raw_item, emby_cfg, allow_cloud_mounts=False)
                if has_poster
                else ""
            )
            if normalized_filter in ("portrait", "landscape") and orientation != normalized_filter:
                continue
            summary = _emby_poster_item_summary(raw_item)
            summary["id"] = item_id
            summary["missing_image_modes"] = missing_image_modes
            summary["has_poster"] = has_poster
            summary["poster_orientation"] = orientation
            found.append(summary)
            if len(found) >= wanted:
                cursor = page_start + consumed
                stopped_on_result_limit = True
                break

        if stopped_on_result_limit or exhausted:
            break
        cursor = page_start + len(page_items)
        if total_count > 0:
            if cursor >= total_count:
                exhausted = True
                break
        elif len(page_items) < page_limit:
            exhausted = True
            break

    has_more = not exhausted and (total_count <= 0 or cursor < total_count)
    return {
        "items": found,
        "scanned_count": scanned_count,
        "total_count": total_count,
        "next_start_index": cursor if has_more else None,
        "has_more": has_more,
    }, ""


def _emby_fetch_poster_item_detail(
    base_url: str,
    api_key: str,
    user_id: str,
    item_id: str,
    *,
    timeout: int = 25,
) -> Tuple[dict, str]:
    uid = str(user_id or "").strip()
    iid = _normalize_emby_poster_item_id(item_id)
    if not uid or not iid:
        return {}, "缺少 Emby 用户 ID 或媒体 ID"
    fields = (
        "Path,MediaSources,MediaStreams,RunTimeTicks,ImageTags,PrimaryImageAspectRatio,"
        "ProductionYear,Overview,SeriesName,SeriesId,ParentIndexNumber,IndexNumber,"
        "Container,LocationType,IsMissing"
    )
    candidates = [
        (f"/Users/{quote(uid, safe='')}/Items/{quote(iid, safe='')}", {"Fields": fields}),
        (f"/Items/{quote(iid, safe='')}", {"UserId": uid, "Fields": fields}),
    ]
    last_err = ""
    for path, params in candidates:
        ok, payload, err = _app()._emby_request_json(
            base_url,
            api_key,
            path,
            params=params,
            timeout=max(5, int(timeout or 25)),
        )
        if ok and isinstance(payload, dict):
            return payload, ""
        last_err = err or last_err
    return {}, last_err or "媒体详情查询失败"


def _emby_enrich_poster_storage_detail(
    base_url: str,
    api_key: str,
    item: dict,
) -> dict:
    merged = dict(item or {})
    if _emby_poster_storage_path(merged):
        return merged
    item_id = _normalize_emby_poster_item_id(merged.get("Id"))
    if not item_id:
        return merged
    ok, payload, _ = _app()._emby_request_json(
        base_url,
        api_key,
        f"/Items/{quote(item_id, safe='')}",
        params={
            "Fields": "Path,MediaSources,RunTimeTicks,ImageTags,ProductionYear,Overview,Container",
        },
        timeout=20,
    )
    if not ok or not isinstance(payload, dict):
        return merged
    for key, value in payload.items():
        if value not in (None, "", [], {}):
            merged[key] = value
    return merged


def _emby_poster_source_is_playable(item: Optional[dict]) -> bool:
    if not isinstance(item, dict) or not _normalize_emby_poster_item_id(item.get("Id")):
        return False
    if bool(item.get("IsMissing")):
        return False
    if str(item.get("LocationType") or "").strip().lower() == "virtual":
        return False
    return True


def _emby_select_series_poster_source(
    base_url: str,
    api_key: str,
    user_id: str,
    series_id: str,
) -> Tuple[dict, str]:
    uid = str(user_id or "").strip()
    sid = _normalize_emby_poster_item_id(series_id)
    if not uid or not sid:
        return {}, "缺少剧集 ID 或 Emby 用户 ID"
    path = f"/Shows/{quote(sid, safe='')}/Episodes"
    fields = (
        "Path,MediaSources,RunTimeTicks,SeriesName,SeriesId,ParentIndexNumber,"
        "IndexNumber,LocationType,IsMissing,Container"
    )
    first_params = {
        "UserId": uid,
        "Fields": fields,
        "IsMissing": "false",
        "Limit": "1",
        "StartIndex": "0",
    }
    ok, payload, err = _app()._emby_request_json(base_url, api_key, path, params=first_params, timeout=25)
    if not ok or not isinstance(payload, dict):
        return {}, err or "剧集分集查询失败"
    try:
        total = max(0, int(payload.get("TotalRecordCount") or 0))
    except Exception:
        total = 0
    if total <= 0:
        return {}, "该剧集没有可用于截帧的分集"

    page_size = min(40, total)
    max_start = max(0, total - page_size)
    random_start = secrets.randbelow(max_start + 1) if max_start > 0 else 0
    page_params = dict(first_params)
    page_params["Limit"] = str(page_size)
    page_params["StartIndex"] = str(random_start)
    ok, page_payload, page_err = _app()._emby_request_json(base_url, api_key, path, params=page_params, timeout=30)
    if not ok or not isinstance(page_payload, dict):
        return {}, page_err or "剧集分集查询失败"
    candidates = [
        item for item in (page_payload.get("Items") or [])
        if _emby_poster_source_is_playable(item)
    ]
    if not candidates and random_start:
        page_params["StartIndex"] = "0"
        page_params["Limit"] = str(min(100, total))
        ok, page_payload, page_err = _app()._emby_request_json(base_url, api_key, path, params=page_params, timeout=30)
        if ok and isinstance(page_payload, dict):
            candidates = [
                item for item in (page_payload.get("Items") or [])
                if _emby_poster_source_is_playable(item)
            ]
    if not candidates:
        return {}, "该剧集没有可用于截帧的本地分集"

    picked = secrets.SystemRandom().choice(candidates)
    detail, detail_err = _app()._emby_fetch_poster_item_detail(
        base_url,
        api_key,
        uid,
        str(picked.get("Id") or ""),
        timeout=30,
    )
    if detail:
        return detail, ""
    return picked, detail_err


def _emby_select_folder_poster_source(
    base_url: str,
    api_key: str,
    user_id: str,
    folder_id: str,
) -> Tuple[dict, str]:
    uid = str(user_id or "").strip()
    fid = _normalize_emby_poster_item_id(folder_id)
    if not uid or not fid:
        return {}, "缺少文件夹 ID 或 Emby 用户 ID"

    path = f"/Users/{quote(uid, safe='')}/Items"
    fields = (
        "Path,MediaSources,MediaStreams,RunTimeTicks,SeriesName,SeriesId,"
        "ParentIndexNumber,IndexNumber,LocationType,IsMissing,Container"
    )
    first_params = {
        "ParentId": fid,
        "Recursive": "true",
        "IncludeItemTypes": "Movie,Episode,Video",
        "Fields": fields,
        "IsMissing": "false",
        "SortBy": "SortName",
        "SortOrder": "Ascending",
        "Limit": "1",
        "StartIndex": "0",
    }
    ok, payload, err = _app()._emby_request_json(base_url, api_key, path, params=first_params, timeout=25)
    if not ok or not isinstance(payload, dict):
        return {}, err or "文件夹媒体查询失败"
    first_items = payload.get("Items") if isinstance(payload.get("Items"), list) else []
    try:
        total = max(0, int(payload.get("TotalRecordCount") or len(first_items)))
    except Exception:
        total = len(first_items)
    if total <= 0:
        return {}, "该文件夹内没有可用于截帧的视频"

    page_size = min(40, total)
    max_start = max(0, total - page_size)
    random_start = secrets.randbelow(max_start + 1) if max_start > 0 else 0
    page_params = dict(first_params)
    page_params["Limit"] = str(page_size)
    page_params["StartIndex"] = str(random_start)
    if total == 1 and random_start == 0 and first_items:
        page_payload = payload
        page_err = ""
    else:
        ok, page_payload, page_err = _app()._emby_request_json(
            base_url,
            api_key,
            path,
            params=page_params,
            timeout=30,
        )
        if not ok or not isinstance(page_payload, dict):
            return {}, page_err or "文件夹媒体查询失败"

    candidates = [
        item for item in (page_payload.get("Items") or [])
        if _emby_poster_source_is_playable(item)
    ]
    if not candidates and random_start:
        page_params["StartIndex"] = "0"
        page_params["Limit"] = str(min(100, total))
        ok, page_payload, page_err = _app()._emby_request_json(
            base_url,
            api_key,
            path,
            params=page_params,
            timeout=30,
        )
        if ok and isinstance(page_payload, dict):
            candidates = [
                item for item in (page_payload.get("Items") or [])
                if _emby_poster_source_is_playable(item)
            ]
    if not candidates:
        return {}, "该文件夹内没有可用于截帧的视频"

    picked = secrets.SystemRandom().choice(candidates)
    detail, detail_err = _app()._emby_fetch_poster_item_detail(
        base_url,
        api_key,
        uid,
        str(picked.get("Id") or ""),
        timeout=30,
    )
    if detail:
        return detail, ""
    return picked, detail_err


_EMBY_EMPTY_FOLDER_VIDEO_EXTS = {
    ".strm", ".mp4", ".mkv", ".avi", ".mov", ".wmv", ".ts", ".m2ts", ".m4v",
    ".rmvb", ".rm", ".flv", ".webm", ".mpg", ".mpeg", ".vob", ".iso", ".3gp",
    ".f4v", ".mts", ".divx", ".asf", ".dat",
}
_EMBY_EMPTY_FOLDER_RESIDUAL_EXTS = {
    ".jpg", ".jpeg", ".png", ".webp", ".gif", ".bmp", ".tbn",
    ".nfo", ".bif", ".srt", ".ass", ".ssa", ".vtt", ".sub",
}


def _emby_poster_folder_local_directory(target_item: dict, emby_cfg: Optional[dict]) -> Tuple[str, str]:
    media_path = _emby_poster_storage_path(target_item)
    if not media_path:
        return "", "Emby 未返回文件夹路径"
    for candidate in _app()._emby_poster_sidecar_candidates(media_path, emby_cfg):
        directory = os.path.normpath(str(candidate.get("path") or "").strip())
        if directory and os.path.isdir(directory):
            return directory, ""
    return "", "本机未找到该文件夹目录"


def _emby_prune_empty_poster_folder(target_item: dict, emby_cfg: Optional[dict] = None) -> Tuple[bool, str]:
    """删除无任何视频/strm 的空壳文件夹（仅剩封面图、nfo 等残留）。

    只处理 Emby 已确认无可播视频的混合库 Folder，删除前在本机重新核对：
    目录内不能有视频文件、符号链接、未知后缀文件，且不能是挂载点或过浅路径。
    返回 (是否已删除, 说明)。
    """
    if str((target_item or {}).get("Type") or "").strip() != "Folder":
        return False, "目标不是文件夹"
    directory, err = _app()._emby_poster_folder_local_directory(target_item, emby_cfg)
    if not directory:
        return False, err or "本机未找到该文件夹目录"
    try:
        if os.path.islink(directory) or os.path.ismount(directory):
            return False, "目录是符号链接或挂载点，拒绝删除"
    except OSError as exc:
        return False, f"检查目录失败：{exc}"
    parts = [part for part in os.path.abspath(directory).split(os.sep) if part]
    if len(parts) < 3:
        return False, "目录层级过浅，拒绝删除"

    files = []
    subdirs = []
    try:
        for root, dirnames, filenames in os.walk(directory, followlinks=False):
            for name in dirnames:
                full = os.path.join(root, name)
                if os.path.islink(full):
                    return False, "目录内含符号链接，拒绝删除"
                subdirs.append(full)
            for name in filenames:
                full = os.path.join(root, name)
                if os.path.islink(full):
                    return False, "目录内含符号链接，拒绝删除"
                ext = os.path.splitext(name)[1].lower()
                if ext in _EMBY_EMPTY_FOLDER_VIDEO_EXTS:
                    return False, "目录内仍有视频文件，未删除"
                if ext not in _EMBY_EMPTY_FOLDER_RESIDUAL_EXTS:
                    return False, f"目录内存在未知文件（{name[:40]}），未删除"
                files.append(full)
    except OSError as exc:
        return False, f"读取目录失败：{exc}"

    try:
        for path in files:
            os.remove(path)
        for path in sorted(subdirs, key=len, reverse=True):
            os.rmdir(path)
        os.rmdir(directory)
    except OSError as exc:
        return False, f"删除空目录失败：{exc}"
    return True, f"已删除无视频空目录：{directory}"


def _emby_poster_read_strm_target(path: str) -> str:
    file_path = str(path or "").strip()
    if not file_path or not file_path.lower().endswith(".strm") or not os.path.isfile(file_path):
        return ""
    try:
        with open(file_path, "r", encoding="utf-8-sig", errors="replace") as handle:
            for line in handle:
                target = str(line or "").strip()
                if not target:
                    continue
                if not urlsplit(target).scheme and not os.path.isabs(target):
                    target = os.path.abspath(os.path.join(os.path.dirname(file_path), target))
                return target
    except Exception:
        return ""
    return ""


def _emby_poster_stream_urls(base_url: str, api_key: str, source_item: dict) -> list:
    base = str(base_url or "").strip().rstrip("/")
    token = str(api_key or "").strip()
    item_id = _normalize_emby_poster_item_id((source_item or {}).get("Id"))
    if not base or not token or not item_id:
        return []
    media_source_id = ""
    media_sources = (source_item or {}).get("MediaSources")
    if isinstance(media_sources, list):
        for source in media_sources:
            if not isinstance(source, dict):
                continue
            media_source_id = str(source.get("Id") or "").strip()
            if media_source_id:
                break
    params = {"Static": "true", "api_key": token}
    if media_source_id:
        params["MediaSourceId"] = media_source_id
    encoded_params = urlencode(params)
    paths = [f"/Videos/{quote(item_id, safe='')}/stream"]
    base_path = str(urlsplit(base).path or "").rstrip("/").lower()
    if not base_path.endswith("/emby"):
        paths.append(f"/emby/Videos/{quote(item_id, safe='')}/stream")
    return [f"{base}{path}?{encoded_params}" for path in paths]


def _emby_poster_media_inputs(base_url: str, api_key: str, source_item: dict) -> list:
    raw_paths = [str((source_item or {}).get("Path") or "").strip()]
    media_sources = (source_item or {}).get("MediaSources")
    if isinstance(media_sources, list):
        for source in media_sources:
            if isinstance(source, dict):
                raw_paths.append(str(source.get("Path") or "").strip())

    inputs = []
    seen = set()

    def _remember(value: str) -> None:
        text = str(value or "").strip()
        if not text or text in seen:
            return
        seen.add(text)
        inputs.append(text)

    for raw_path in raw_paths:
        if not raw_path:
            continue
        parsed = urlsplit(raw_path)
        if parsed.scheme.lower() in ("http", "https", "rtsp", "rtmp"):
            _remember(raw_path)
            continue
        if parsed.scheme.lower() == "file":
            raw_path = unquote(parsed.path or "")
        if not os.path.isfile(raw_path):
            continue
        if raw_path.lower().endswith(".strm"):
            strm_target = _emby_poster_read_strm_target(raw_path)
            if strm_target:
                target_scheme = urlsplit(strm_target).scheme.lower()
                if target_scheme in ("http", "https", "rtsp", "rtmp") or os.path.isfile(strm_target):
                    _remember(strm_target)
            continue
        _remember(raw_path)

    for stream_url in _emby_poster_stream_urls(base_url, api_key, source_item):
        _remember(stream_url)
    return inputs


def _emby_poster_storage_path(item: Optional[dict]) -> str:
    if not isinstance(item, dict):
        return ""
    item_path = str(item.get("Path") or "").strip()
    if item_path and not urlsplit(item_path).scheme:
        return item_path
    media_sources = item.get("MediaSources")
    if isinstance(media_sources, list):
        for source in media_sources:
            if not isinstance(source, dict):
                continue
            source_path = str(source.get("Path") or "").strip()
            if source_path and not urlsplit(source_path).scheme and source_path.lower().endswith(".strm"):
                return source_path
    return ""


def _emby_poster_path_remainder(media_path: str, prefix: str) -> Optional[str]:
    normalized_path = str(media_path or "").strip().replace("\\", "/")
    normalized_prefix = str(prefix or "").strip().replace("\\", "/").rstrip("/")
    if not normalized_path or not normalized_prefix:
        return None
    path_key = normalized_path.lower()
    prefix_key = normalized_prefix.lower()
    if path_key == prefix_key:
        return ""
    if not path_key.startswith(prefix_key + "/"):
        return None
    return normalized_path[len(normalized_prefix):].lstrip("/")


def _emby_poster_join_mapped_path(local_root: str, remainder: str) -> str:
    root = os.path.abspath(os.path.expanduser(str(local_root or "").strip()))
    if not root:
        return ""
    parts = [part for part in str(remainder or "").replace("\\", "/").split("/") if part not in ("", ".")]
    if any(part == ".." for part in parts):
        return ""
    candidate = os.path.abspath(os.path.join(root, *parts))
    try:
        if os.path.commonpath([root, candidate]) != root:
            return ""
    except Exception:
        return ""
    return candidate


def _emby_poster_sidecar_candidates(media_path: str, emby_cfg: Optional[dict]) -> list:
    raw_path = str(media_path or "").strip()
    if not raw_path:
        return []
    cfg = _app()._normalize_emby_gap_fill_config(emby_cfg)
    candidates = []
    seen = set()

    def _remember(path: str, source: str) -> None:
        candidate = os.path.normpath(str(path or "").strip())
        if not candidate:
            return
        key = os.path.normcase(candidate)
        if key in seen:
            return
        seen.add(key)
        candidates.append({"path": candidate, "source": source})

    for mapping in cfg.get("poster_path_mappings") or []:
        remainder = _emby_poster_path_remainder(raw_path, mapping.get("emby_path") or "")
        if remainder is None:
            continue
        mapped_path = _emby_poster_join_mapped_path(mapping.get("local_path") or "", remainder)
        if mapped_path:
            _remember(
                mapped_path,
                f"{mapping.get('emby_path')} => {mapping.get('local_path')}",
            )

    _remember(raw_path, "Emby 原始路径")

    normalized_path = raw_path.replace("\\", "/")
    path_parts = [part for part in normalized_path.split("/") if part]
    for rule in cfg.get("duplicate_source_rules") or []:
        label = str(rule.get("label") or "").strip()
        local_root = str(rule.get("path") or "").strip()
        if not label or not local_root:
            continue
        matched_index = next(
            (index for index, part in enumerate(path_parts) if part.lower() == label.lower()),
            None,
        )
        if matched_index is None:
            continue
        remainder = "/".join(path_parts[matched_index + 1:])
        mapped_path = _emby_poster_join_mapped_path(local_root, remainder)
        if mapped_path:
            _remember(mapped_path, f"按路径来源“{label}”自动映射到 {local_root}")
    return candidates


_POSTER_MOUNTINFO_PATH = "/proc/self/mountinfo"
_POSTER_MOUNTINFO_TTL_SECONDS = 30.0
_POSTER_CLOUD_FS_TYPES = frozenset({
    "cifs", "smb3", "smbfs", "nfs", "nfs4", "davfs", "webdav", "sshfs", "rclone", "9p",
})
_POSTER_MOUNTINFO_CACHE = {"ts": 0.0, "entries": []}


def _decode_poster_mountinfo_field(value: str) -> str:
    """Decode octal escapes used for paths in ``/proc/*/mountinfo``."""
    raw = str(value or "")
    output = bytearray()
    index = 0
    while index < len(raw):
        if (
            raw[index] == "\\"
            and index + 3 < len(raw)
            and re.fullmatch(r"[0-7]{3}", raw[index + 1:index + 4])
        ):
            output.append(int(raw[index + 1:index + 4], 8))
            index += 4
            continue
        output.extend(raw[index].encode("utf-8", "surrogateescape"))
        index += 1
    return output.decode("utf-8", "surrogateescape")


def _emby_poster_read_mountinfo() -> list:
    now = time.monotonic()
    cached_ts = float(_POSTER_MOUNTINFO_CACHE.get("ts") or 0.0)
    if cached_ts > 0.0 and (now - cached_ts) < _POSTER_MOUNTINFO_TTL_SECONDS:
        return list(_POSTER_MOUNTINFO_CACHE.get("entries") or [])
    entries = []
    try:
        with open(_POSTER_MOUNTINFO_PATH, "r", encoding="utf-8", errors="surrogateescape") as handle:
            for line in handle:
                left_right = line.rstrip("\n").split(" - ", 1)
                if len(left_right) != 2:
                    continue
                left_fields = left_right[0].split()
                right_fields = left_right[1].split()
                if len(left_fields) < 5 or not right_fields:
                    continue
                mountpoint = _decode_poster_mountinfo_field(left_fields[4])
                fstype = _decode_poster_mountinfo_field(right_fields[0])
                entries.append((os.path.normpath(mountpoint), fstype))
    except (OSError, UnicodeError):
        entries = []
    _POSTER_MOUNTINFO_CACHE["ts"] = now
    _POSTER_MOUNTINFO_CACHE["entries"] = entries
    return list(entries)


def _emby_poster_is_cloud_mount_path(path: str) -> bool:
    raw = str(path or "").strip()
    if not raw:
        return False
    normalized = os.path.normpath(os.path.abspath(raw))
    parts = [part for part in normalized.replace("\\", "/").split("/") if part]
    if parts and parts[0].lower() == "cloudnas":
        return True
    best_mount = ""
    best_fstype = ""
    for mountpoint, fstype in _app()._emby_poster_read_mountinfo():
        mp = os.path.normpath(str(mountpoint or "").strip())
        if not mp:
            continue
        matched = (
            normalized == mp
            or mp == os.sep
            or normalized.startswith(mp.rstrip(os.sep) + os.sep)
        )
        if matched and len(mp) >= len(best_mount):
            best_mount = mp
            best_fstype = str(fstype or "").strip().casefold()
    if not best_fstype:
        return False
    return best_fstype.startswith("fuse") or best_fstype in _POSTER_CLOUD_FS_TYPES


def _emby_poster_auto_local_only() -> bool:
    guard = _app().ACTIVE_POSTER_GUARD.get()
    return guard is not None and getattr(guard, "mode", "auto") == "auto"


def _emby_poster_auto_local_candidates(candidates: list) -> list:
    local_root = os.path.abspath("/media")
    local = []
    for candidate in candidates or []:
        path = os.path.abspath(str((candidate or {}).get("path") or ""))
        try:
            if os.path.commonpath((local_root, path)) == local_root:
                local.append(candidate)
        except (ValueError, OSError):
            continue
    return local


def _emby_poster_scan_candidates(candidates: list, *, allow_cloud_mounts: bool = False) -> list:
    filtered = list(candidates or [])
    if _emby_poster_auto_local_only():
        filtered = _emby_poster_auto_local_candidates(filtered)
    if not allow_cloud_mounts:
        filtered = [
            candidate for candidate in filtered
            if not _app()._emby_poster_is_cloud_mount_path((candidate or {}).get("path") or "")
        ]
    return filtered


def _emby_poster_probe_filenames(image_mode: str = "portrait", *, is_cloud: bool = False) -> tuple:
    base_names = _emby_poster_image_spec(image_mode)["alternate_filenames"]
    names = list(dict.fromkeys(base_names))
    if is_cloud:
        return tuple(names)
    for name in base_names:
        for variant in (name.capitalize(), name.upper()):
            if variant not in names:
                names.append(variant)
    return tuple(names)


def _resolve_emby_poster_sidecar_directory(
    target_item: dict,
    emby_cfg: Optional[dict],
    *,
    filename: str = "poster.jpg",
) -> Tuple[dict, str]:
    media_path = _emby_poster_storage_path(target_item)
    if not media_path:
        return {}, f"Emby 没有返回媒体路径，无法定位 {filename} 保存目录"
    item_type = str((target_item or {}).get("Type") or "").strip()
    attempted_directories = []
    for candidate in _app()._emby_poster_sidecar_candidates(media_path, emby_cfg):
        local_media_path = str(candidate.get("path") or "").strip()
        if not local_media_path:
            continue
        if item_type in ("Series", "Folder") or os.path.isdir(local_media_path):
            directory = local_media_path
        else:
            directory = os.path.dirname(local_media_path)
        if directory and directory not in attempted_directories:
            attempted_directories.append(directory)
        if not directory or not os.path.isdir(directory):
            continue
        if not os.access(directory, os.W_OK):
            continue
        return {
            "directory": directory,
            "media_path": media_path,
            "local_media_path": local_media_path,
            "mapping_source": candidate.get("source") or "",
            "attempted_directories": attempted_directories,
        }, ""

    attempted_text = "、".join(attempted_directories[:3]) or "未生成候选路径"
    return {
        "media_path": media_path,
        "attempted_directories": attempted_directories,
    }, (
        f"本程序无法写入该媒体目录。Emby 路径：{media_path}；"
        f"已尝试：{attempted_text}。请在 Emby 配置中设置海报路径映射，并确保目录已挂载且可写"
    )


def _emby_file_sha256(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _find_emby_poster_sidecar(
    target_item: dict,
    emby_cfg: Optional[dict],
    *,
    image_mode: str = "portrait",
) -> Tuple[dict, str]:
    image_spec = _emby_poster_image_spec(image_mode)
    resolved, resolve_err = _resolve_emby_poster_sidecar_directory(
        target_item,
        emby_cfg,
        filename=image_spec["filename"],
    )
    if resolve_err:
        return resolved, resolve_err
    alternate_filenames = {
        str(value or "").strip().lower()
        for value in image_spec["alternate_filenames"]
    }
    directory = str(resolved.get("directory") or "").strip()
    try:
        for directory_filename in os.listdir(directory):
            if str(directory_filename or "").lower() in alternate_filenames:
                result = dict(resolved)
                result.update({
                    "path": os.path.join(directory, directory_filename),
                    "filename": directory_filename,
                })
                return result, ""
    except Exception as exc:
        return resolved, f"读取媒体目录失败：{type(exc).__name__}: {exc}"
    return {}, ""


def _save_emby_poster_sidecar(
    target_item: dict,
    emby_cfg: Optional[dict],
    image_bytes: bytes,
    *,
    image_mode: str = "portrait",
    replace_existing: bool = False,
) -> Tuple[dict, str]:
    if not isinstance(image_bytes, (bytes, bytearray)) or not image_bytes:
        return {}, "封面图片为空"
    image_spec = _emby_poster_image_spec(image_mode)
    filename = image_spec["filename"]
    resolved, resolve_err = _resolve_emby_poster_sidecar_directory(
        target_item,
        emby_cfg,
        filename=filename,
    )
    if resolve_err:
        return resolved, resolve_err
    directory = str(resolved.get("directory") or "").strip()
    sidecar_path = os.path.join(directory, filename)
    image_digest = hashlib.sha256(bytes(image_bytes)).hexdigest()
    existing, existing_err = _find_emby_poster_sidecar(
        target_item,
        emby_cfg,
        image_mode=image_mode,
    )
    if existing_err:
        return resolved, existing_err
    existing_path = str(existing.get("path") or "").strip()

    if existing_path:
        try:
            if _emby_file_sha256(existing_path) == image_digest:
                result = dict(resolved)
                result.update({
                    "path": existing_path,
                    "filename": os.path.basename(existing_path),
                    "already_exists": True,
                    "image_mode": image_spec["mode"],
                })
                return result, ""
        except Exception:
            pass
        if not replace_existing:
            return resolved, f"媒体目录已经存在 {os.path.basename(existing_path)}，为避免覆盖已停止写入"
        sidecar_path = existing_path

    file_descriptor = None
    write_path = sidecar_path
    temporary_path = ""
    try:
        if replace_existing:
            temporary_path = os.path.join(directory, f".{filename}.{uuid.uuid4().hex}.tmp")
            write_path = temporary_path
        file_descriptor = os.open(write_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        with os.fdopen(file_descriptor, "wb") as handle:
            file_descriptor = None
            handle.write(image_bytes)
            handle.flush()
            os.fsync(handle.fileno())
        if replace_existing:
            os.replace(write_path, sidecar_path)
    except FileExistsError:
        return resolved, f"媒体目录已经存在 {filename}，为避免覆盖已停止写入"
    except Exception as exc:
        if file_descriptor is not None:
            try:
                os.close(file_descriptor)
            except Exception:
                pass
        try:
            cleanup_path = temporary_path or sidecar_path
            if os.path.isfile(cleanup_path):
                os.remove(cleanup_path)
        except Exception:
            pass
        return resolved, f"保存 {filename} 失败：{type(exc).__name__}: {exc}"

    result = dict(resolved)
    result.update({
        "path": sidecar_path,
        "filename": filename,
        "already_exists": False,
        "image_mode": image_spec["mode"],
    })
    return result, ""


def _emby_random_poster_position(duration_seconds: float) -> float:
    try:
        duration = max(0.0, float(duration_seconds or 0))
    except Exception:
        duration = 0.0
    if duration <= 0:
        return 60.0
    if duration <= 12:
        return max(0.5, min(duration - 0.5, duration * 0.5))
    low = max(2.0, duration * 0.12)
    high = min(duration - 1.0, duration * 0.88)
    if high <= low:
        return max(1.0, min(duration - 1.0, duration * 0.5))
    return secrets.SystemRandom().uniform(low, high)


def _emby_poster_candidate_positions(
    duration_seconds: float,
    candidate_count: int = _app().EMBY_POSTER_SMART_CANDIDATE_COUNT,
) -> list:
    try:
        duration = max(0.0, float(duration_seconds or 0))
    except Exception:
        duration = 0.0
    try:
        count = max(2, min(int(candidate_count or _app().EMBY_POSTER_SMART_CANDIDATE_COUNT), 6))
    except Exception:
        count = _app().EMBY_POSTER_SMART_CANDIDATE_COUNT
    randomizer = secrets.SystemRandom()
    if duration <= 0:
        return [15.0, 45.0, 90.0, 180.0, 300.0, 480.0][:count]
    if duration <= 12:
        low = max(0.5, duration * 0.12)
        high = max(low, min(duration - 0.5, duration * 0.88))
    else:
        low = max(2.0, duration * 0.12)
        high = min(duration - 1.0, duration * 0.88)
    if high <= low:
        return [round(_app()._emby_random_poster_position(duration), 3)]
    segment_width = (high - low) / float(count)
    positions = []
    for index in range(count):
        segment_start = low + (segment_width * index)
        segment_end = high if index == count - 1 else segment_start + segment_width
        position = randomizer.uniform(segment_start, max(segment_start, segment_end))
        positions.append(round(position, 3))
    return positions


def _emby_score_poster_candidate(path: str) -> dict:
    result = {
        "score": 0.0,
        "face_count": 0,
        "person_count": 0,
        "quality_score": 0.0,
        "selection_label": "画面质量较优",
    }
    file_path = str(path or "").strip()
    if not file_path or not os.path.isfile(file_path):
        return result
    try:
        if os.path.isfile(_app()._POSTER_VISION_SCRIPT):
            completed = subprocess.run(
                [sys.executable, _app()._POSTER_VISION_SCRIPT, file_path],
                capture_output=True,
                text=True,
                check=False,
                timeout=20,
            )
            if completed.returncode == 0 and str(completed.stdout or "").strip():
                parsed = json.loads(str(completed.stdout).strip())
                if isinstance(parsed, dict) and "score" in parsed:
                    return {
                        "score": float(parsed.get("score") or 0.0),
                        "face_count": int(parsed.get("face_count") or 0),
                        "person_count": int(parsed.get("person_count") or 0),
                        "quality_score": float(parsed.get("quality_score") or 0.0),
                        "selection_label": str(parsed.get("selection_label") or "画面质量较优"),
                    }
    except Exception:
        pass
    try:
        try:
            from app.poster_vision import score_poster_candidate_fallback
        except ImportError:
            from poster_vision import score_poster_candidate_fallback
        return score_poster_candidate_fallback(file_path)
    except Exception:
        return result


def _format_emby_poster_position(seconds_value: float) -> str:
    try:
        total_seconds = max(0, int(round(float(seconds_value or 0))))
    except Exception:
        total_seconds = 0
    hours, remainder = divmod(total_seconds, 3600)
    minutes, seconds = divmod(remainder, 60)
    if hours:
        return f"{hours:d}:{minutes:02d}:{seconds:02d}"
    return f"{minutes:d}:{seconds:02d}"


def _emby_find_ffmpeg_executable() -> str:
    system_ffmpeg = shutil.which("ffmpeg")
    if system_ffmpeg:
        return system_ffmpeg
    try:
        import imageio_ffmpeg
        return str(imageio_ffmpeg.get_ffmpeg_exe() or "").strip()
    except Exception:
        return ""


def _emby_validate_poster_image(
    path: str,
    *,
    width: int = _app().EMBY_POSTER_WIDTH,
    height: int = _app().EMBY_POSTER_HEIGHT,
) -> bool:
    file_path = str(path or "")
    expected_width = int(width)
    expected_height = int(height)
    try:
        if not file_path or os.path.getsize(file_path) < 1024:
            return False
        from PIL import Image
        with Image.open(file_path) as image:
            actual_width, actual_height = image.size
            image.verify()
        return actual_width == expected_width and actual_height == expected_height
    except Exception:
        return False


def _emby_sanitize_ffmpeg_error(error_text: str, *, api_key: str = "") -> str:
    text = str(error_text or "").strip()
    token = str(api_key or "").strip()
    if token:
        text = text.replace(token, "***")
    text = re.sub(r"([?&](?:api_key|X-Emby-Token)=)[^&\s]+", r"\1***", text, flags=re.IGNORECASE)
    text = re.sub(r"\s+", " ", text).strip()
    return text[-500:] if text else "FFmpeg 未生成有效图片"


def _emby_poster_error_is_unplayable(error_text: str) -> bool:
    """Return true only for errors that indicate the media stream cannot be decoded."""
    text = str(error_text or "").strip().lower()
    if not text:
        return False
    if "媒体读取超时，无法生成任何预览画面" in text:
        return True
    if "server returned 404 not found" in text:
        return True
    # These are operational failures and must never make a media item deletable.
    if any(marker in text for marker in (
        "未找到 ffmpeg",
        "ffmpeg 截帧超时",
        "截帧超时",
        "保存预览",
        "读取预览",
        "权限",
        "permission denied",
        "read-only file system",
        "http ",
        "connection refused",
        "timed out",
        "timeout",
    )):
        return False
    if "无法访问媒体文件，也无法建立 emby 视频流" in text:
        return True
    # FFmpeg's input/decode diagnostics are strong evidence that the media itself
    # has no usable video stream. Keep this list intentionally conservative.
    if "decoder" in text and "not found" in text:
        return True
    return any(marker in text for marker in (
        "invalid data found when processing input",
        "moov atom not found",
        "no such file or directory",
        "no video stream",
        "does not contain any stream",
        "matches no streams",
        "could not find codec parameters",
        "error while decoding",
        "unknown format",
        "invalid argument",
    ))


def _emby_extract_poster_frame(*args, **kwargs):
    guard = _app().ACTIVE_POSTER_GUARD.get()
    if guard and not guard.before_frame():
        return False, "单媒体截帧次数已达配置上限，稍后重试"
    result = _app()._emby_extract_poster_frame_impl(*args, **kwargs)
    if guard:
        guard.inspect(result[1])
    return result


def _emby_extract_poster_frame_impl(
    ffmpeg_path: str,
    media_input: str,
    output_path: str,
    position_seconds: float,
    *,
    api_key: str = "",
    timeout: int = 90,
    width: int = _app().EMBY_POSTER_WIDTH,
    height: int = _app().EMBY_POSTER_HEIGHT,
) -> Tuple[bool, str]:
    output_width = max(320, min(int(width or _app().EMBY_POSTER_WIDTH), 3840))
    output_height = max(180, min(int(height or _app().EMBY_POSTER_HEIGHT), 3840))
    video_filter = (
        f"scale={output_width}:{output_height}:"
        "force_original_aspect_ratio=increase:flags=lanczos,"
        f"crop={output_width}:{output_height}:"
        "(in_w-out_w)/2:(in_h-out_h)/2,setsar=1"
    )
    command = [
        ffmpeg_path,
        "-y",
        "-nostdin",
        "-hide_banner",
        "-loglevel", "error",
        "-ss", f"{max(0.0, float(position_seconds or 0)):.3f}",
        "-i", media_input,
        "-map", "0:V:0",
        "-frames:v", "1",
        "-vf", video_filter,
        "-q:v", "2",
        output_path,
    ]
    try:
        completed = subprocess.run(
            command,
        capture_output=True,
        text=True,
        check=False,
        timeout=max(3, int(timeout or 90)),
        )
    except subprocess.TimeoutExpired:
        return False, "FFmpeg 截帧超时"
    except Exception as exc:
        return False, f"{type(exc).__name__}: {exc}"
    if completed.returncode == 0 and _app()._emby_validate_poster_image(
        output_path,
        width=output_width,
        height=output_height,
    ):
        return True, ""
    error_text = completed.stderr or completed.stdout or ""
    return False, _emby_sanitize_ffmpeg_error(error_text, api_key=api_key)


def _emby_poster_preview_paths(token: str) -> Tuple[str, str]:
    preview_token = str(token or "").strip().lower()
    if not re.fullmatch(r"[a-f0-9]{32}", preview_token):
        return "", ""
    return (
        os.path.join(_app().EMBY_POSTER_PREVIEW_DIR, f"{preview_token}.jpg"),
        os.path.join(_app().EMBY_POSTER_PREVIEW_DIR, f"{preview_token}.json"),
    )


_EMBY_POSTER_LAST_PRUNE_TS = 0.0
_EMBY_POSTER_PRUNE_INTERVAL_SECONDS = 60.0
_EMBY_POSTER_MAX_PREVIEW_FILES = 800


def _prune_emby_poster_previews(now: Optional[float] = None, *, force: bool = False) -> None:
    global _EMBY_POSTER_LAST_PRUNE_TS
    explicit_now = now is not None
    current = float(now if explicit_now else time.time())
    if not explicit_now and not force and (current - _EMBY_POSTER_LAST_PRUNE_TS) < _EMBY_POSTER_PRUNE_INTERVAL_SECONDS:
        return
    if not explicit_now:
        _EMBY_POSTER_LAST_PRUNE_TS = current
    try:
        os.makedirs(_app().EMBY_POSTER_PREVIEW_DIR, exist_ok=True)
        filenames = os.listdir(_app().EMBY_POSTER_PREVIEW_DIR)
    except Exception:
        return
    survivors = []
    for filename in filenames:
        path = os.path.join(_app().EMBY_POSTER_PREVIEW_DIR, filename)
        try:
            mtime = os.path.getmtime(path)
            age = current - mtime
        except Exception:
            mtime = 0.0
            age = _app().EMBY_POSTER_PREVIEW_TTL_SECONDS + 1
        if age > _app().EMBY_POSTER_PREVIEW_TTL_SECONDS:
            try:
                os.remove(path)
            except Exception:
                pass
        else:
            survivors.append((mtime, path))
    if len(survivors) > _EMBY_POSTER_MAX_PREVIEW_FILES:
        survivors.sort(key=lambda item: item[0])
        for _, path in survivors[:-_EMBY_POSTER_MAX_PREVIEW_FILES]:
            try:
                os.remove(path)
            except Exception:
                pass


def _emby_poster_server_signature(base_url: str, api_key: str) -> str:
    raw = f"{str(base_url or '').strip().rstrip('/')}|{_app()._emby_cache_token_sig(api_key)}"
    return hashlib.sha256(raw.encode("utf-8", errors="ignore")).hexdigest()[:24]


def _store_emby_poster_preview(token: str, metadata: dict) -> Tuple[bool, str]:
    image_path, metadata_path = _app()._emby_poster_preview_paths(token)
    if not image_path or not metadata_path or not os.path.isfile(image_path):
        return False, "海报预览文件不存在"
    payload = dict(metadata or {})
    payload["token"] = token
    payload["created_at"] = float(payload.get("created_at") or time.time())
    try:
        with _app()._EMBY_POSTER_PREVIEW_LOCK:
            _prune_emby_poster_previews()
            os.makedirs(_app().EMBY_POSTER_PREVIEW_DIR, exist_ok=True)
            temp_path = metadata_path + ".tmp"
            with open(temp_path, "w", encoding="utf-8") as handle:
                json.dump(payload, handle, ensure_ascii=False, indent=2)
            os.replace(temp_path, metadata_path)
        return True, ""
    except Exception as exc:
        return False, f"保存预览信息失败：{type(exc).__name__}: {exc}"


def _load_emby_poster_preview(token: str) -> Tuple[dict, str, str]:
    image_path, metadata_path = _app()._emby_poster_preview_paths(token)
    if not image_path or not metadata_path:
        return {}, "", "无效的海报预览令牌"
    try:
        with _app()._EMBY_POSTER_PREVIEW_LOCK:
            _prune_emby_poster_previews()
            if not os.path.isfile(image_path) or not os.path.isfile(metadata_path):
                return {}, "", "海报预览已过期，请重新截取"
            with open(metadata_path, "r", encoding="utf-8") as handle:
                metadata = json.load(handle)
        if not isinstance(metadata, dict):
            return {}, "", "海报预览信息无效"
        created_at = float(metadata.get("created_at") or 0)
        if created_at <= 0 or (time.time() - created_at) > _app().EMBY_POSTER_PREVIEW_TTL_SECONDS:
            return {}, "", "海报预览已过期，请重新截取"
        return metadata, image_path, ""
    except Exception as exc:
        return {}, "", f"读取海报预览失败：{type(exc).__name__}: {exc}"


def _update_emby_poster_preview_metadata(token: str, updates: dict) -> Tuple[dict, str]:
    metadata, _, err = _app()._load_emby_poster_preview(token)
    if err:
        return {}, err
    metadata.update(dict(updates or {}))
    stored, store_err = _store_emby_poster_preview(token, metadata)
    if not stored:
        return {}, store_err
    return metadata, ""


def _delete_emby_poster_preview(token: str) -> None:
    image_path, metadata_path = _app()._emby_poster_preview_paths(token)
    with _app()._EMBY_POSTER_PREVIEW_LOCK:
        for path in (image_path, metadata_path):
            if not path:
                continue
            try:
                os.remove(path)
            except FileNotFoundError:
                pass
            except Exception:
                pass


def _create_emby_poster_preview(
    base_url: str,
    api_key: str,
    user_id: str,
    target_item: dict,
    *,
    image_mode: str = "auto",
    fast_mode: bool = False,
    allow_existing: bool = False,
) -> Tuple[dict, str]:
    target_id = _normalize_emby_poster_item_id((target_item or {}).get("Id"))
    target_type = str((target_item or {}).get("Type") or "").strip()
    image_spec = _emby_poster_image_spec(image_mode)
    if not target_id or target_type not in ("Movie", "Series", "Folder"):
        return {}, "仅支持电影、剧集或混合媒体库文件夹生成海报"
    if not allow_existing and target_type != "Folder" and _app()._emby_item_has_image_type(target_item, image_spec["image_type"]):
        return {}, f"该媒体已经有{image_spec['label']}，为避免误覆盖已停止操作"

    source_item = target_item
    if target_type == "Series":
        source_item, source_err = _emby_select_series_poster_source(
            base_url,
            api_key,
            user_id,
            target_id,
        )
        if not source_item:
            return {}, source_err or "该剧集没有可用于截帧的分集"
    elif target_type == "Folder":
        source_item, source_err = _app()._emby_select_folder_poster_source(
            base_url,
            api_key,
            user_id,
            target_id,
        )
        if not source_item:
            return {}, source_err or "该文件夹内没有可用于截帧的视频"

    image_spec = _emby_poster_image_spec(
        _resolve_emby_poster_image_mode(image_mode, target_item, source_item)
    )
    source_id = _normalize_emby_poster_item_id(source_item.get("Id"))
    source_title = _app()._emby_media_version_title(source_item)
    failure_context = {
        "source_item_id": source_id,
        "source_item_type": str(source_item.get("Type") or "").strip(),
        "source_title": source_title,
    }

    ffmpeg_path = _app()._emby_find_ffmpeg_executable()
    if not ffmpeg_path:
        return {}, "未找到 FFmpeg，请先在运行环境中安装 FFmpeg"
    media_inputs = _app()._emby_poster_media_inputs(base_url, api_key, source_item)
    if not media_inputs:
        return {}, "无法访问媒体文件，也无法建立 Emby 视频流"

    guard = _app().ACTIVE_POSTER_GUARD.get()
    if guard and (guard.mode == "auto" or int(guard.policy.get('max_frames') or 1) <= 1):
        fast_mode = True
    duration_seconds = _app()._emby_poster_runtime_seconds(source_item)
    candidate_positions = _app()._emby_poster_candidate_positions(duration_seconds)
    fallback_position = 5.0
    if duration_seconds > 0:
        fallback_position = max(1.0, min(duration_seconds * 0.05, duration_seconds - 1.0))
    if not candidate_positions:
        candidate_positions = [_app()._emby_random_poster_position(duration_seconds)]
    if fast_mode:
        candidate_positions = [_app()._emby_random_poster_position(duration_seconds)]

    token = uuid.uuid4().hex
    os.makedirs(_app().EMBY_POSTER_PREVIEW_DIR, exist_ok=True)
    image_path, _ = _app()._emby_poster_preview_paths(token)
    build_path = os.path.join(_app().EMBY_POSTER_PREVIEW_DIR, f"{token}.building.jpg")
    analysis_width = image_spec["width"] if fast_mode else (640 if image_spec["mode"] == "landscape" else 400)
    analysis_height = image_spec["height"] if fast_mode else (360 if image_spec["mode"] == "landscape" else 600)
    analysis_paths = []
    last_err = ""
    used_position = candidate_positions[0]
    selection_info = {
        "score": 0.0,
        "face_count": 0,
        "person_count": 0,
        "quality_score": 0.0,
        "selection_label": "已选择可读取的随机画面",
        "candidate_count": 0,
    }
    generated = False
    active_guard = _app().ACTIVE_POSTER_GUARD.get()
    guarded_budget = (active_guard.policy['max_frames'] * (12 + active_guard.policy['frame_interval_seconds'])) if active_guard else 0
    preview_deadline = time.monotonic() + max(_app().EMBY_POSTER_PREVIEW_MAX_SECONDS, guarded_budget)
    media_read_timed_out = False

    def _remaining_extract_timeout() -> int:
        remaining = preview_deadline - time.monotonic()
        if remaining <= 0:
            return 0
        return max(3, min(12, int(remaining) + 1))

    guard = _app().ACTIVE_POSTER_GUARD.get()
    if guard:
        if guard.mode == "auto" or int(guard.policy.get('max_frames') or 1) <= 1:
            fast_mode = True
        candidate_positions = candidate_positions[:guard.policy['max_frames']]
    try:
        for input_index, media_input in enumerate(media_inputs[:4]):
            if _remaining_extract_timeout() <= 0:
                media_read_timed_out = True
                break
            candidate_records = []
            input_timed_out = False
            for candidate_index, position in enumerate(candidate_positions):
                extract_timeout = _remaining_extract_timeout()
                if extract_timeout <= 0:
                    media_read_timed_out = True
                    input_timed_out = True
                    break
                analysis_path = os.path.join(
                    _app().EMBY_POSTER_PREVIEW_DIR,
                    f"{token}.candidate-{input_index}-{candidate_index}.jpg",
                )
                analysis_paths.append(analysis_path)
                try:
                    if os.path.exists(analysis_path):
                        os.remove(analysis_path)
                except Exception:
                    pass
                ok, err = _app()._emby_extract_poster_frame(
                    ffmpeg_path,
                    media_input,
                    analysis_path,
                    position,
                    api_key=api_key,
                    timeout=extract_timeout,
                    width=analysis_width,
                    height=analysis_height,
                )
                if ok:
                    if fast_mode:
                        os.replace(analysis_path, image_path)
                        used_position = float(position)
                        selection_info = {
                            "score": 0.0,
                            "face_count": 0,
                            "person_count": 0,
                            "quality_score": 0.0,
                            "selection_label": "快速随机截取画面",
                            "candidate_count": 1,
                        }
                        generated = True
                    else:
                        analysis = _app()._emby_score_poster_candidate(analysis_path)
                        candidate_records.append({
                            **analysis,
                            "position": float(position),
                        })
                else:
                    last_err = err or last_err
                    if "截帧超时" in str(err or ""):
                        media_read_timed_out = True
                        input_timed_out = True
                try:
                    if os.path.exists(analysis_path):
                        os.remove(analysis_path)
                except Exception:
                    pass
                if input_timed_out:
                    break
                if generated:
                    break

            if generated:
                break

            if guard and guard.frames >= guard.policy['max_frames']:
                break
            if input_timed_out and not candidate_records:
                continue

            ranked_records = sorted(
                candidate_records,
                key=lambda record: float(record.get("score") or 0.0),
                reverse=True,
            )
            final_attempts = list(ranked_records)
            if not final_attempts:
                final_attempts = [{
                    "position": fallback_position,
                    "selection_label": "使用靠近片头的备用画面",
                }]
            if all(abs(float(record.get("position") or 0.0) - fallback_position) >= 1.0 for record in final_attempts):
                final_attempts.append({
                    "position": fallback_position,
                    "selection_label": "使用靠近片头的备用画面",
                })

            for record in final_attempts:
                extract_timeout = _remaining_extract_timeout()
                if extract_timeout <= 0:
                    media_read_timed_out = True
                    break
                position = float(record.get("position") or 0.0)
                try:
                    if os.path.exists(build_path):
                        os.remove(build_path)
                except Exception:
                    pass
                ok, err = _app()._emby_extract_poster_frame(
                    ffmpeg_path,
                    media_input,
                    build_path,
                    position,
                    api_key=api_key,
                    timeout=extract_timeout,
                    width=image_spec["width"],
                    height=image_spec["height"],
                )
                if ok:
                    os.replace(build_path, image_path)
                    used_position = position
                    selection_info = {
                        "score": round(float(record.get("score") or 0.0), 3),
                        "face_count": int(record.get("face_count") or 0),
                        "person_count": int(record.get("person_count") or 0),
                        "quality_score": round(float(record.get("quality_score") or 0.0), 3),
                        "selection_label": str(
                            record.get("selection_label")
                            or "已选择可读取的随机画面"
                        ).strip(),
                        "candidate_count": len(candidate_records),
                    }
                    generated = True
                    break
                last_err = err or last_err
                if "截帧超时" in str(err or ""):
                    media_read_timed_out = True
                    break
            if generated:
                break
    finally:
        try:
            if os.path.exists(build_path):
                os.remove(build_path)
        except Exception:
            pass
        for analysis_path in analysis_paths:
            try:
                if os.path.exists(analysis_path):
                    os.remove(analysis_path)
            except Exception:
                pass
    if not generated:
        if media_read_timed_out:
            return failure_context, "媒体读取超时，无法生成任何预览画面"
        return failure_context, f"视频截帧失败：{last_err or 'FFmpeg 无法读取媒体'}"

    metadata = {
        "item_id": target_id,
        "item_name": str(target_item.get("Name") or target_id).strip(),
        "item_type": target_type,
        "image_mode": image_spec["mode"],
        "image_type": image_spec["image_type"],
        "sidecar_filename": image_spec["filename"],
        "width": image_spec["width"],
        "height": image_spec["height"],
        "source_item_id": source_id,
        "source_title": source_title,
        "position_seconds": round(float(used_position), 3),
        "position_label": _format_emby_poster_position(used_position),
        "selection_label": selection_info.get("selection_label") or "",
        "face_count": int(selection_info.get("face_count") or 0),
        "person_count": int(selection_info.get("person_count") or 0),
        "candidate_count": int(selection_info.get("candidate_count") or 0),
        "selection_score": round(float(selection_info.get("score") or 0.0), 3),
        "server_signature": _emby_poster_server_signature(base_url, api_key),
        "created_at": time.time(),
        "replace_existing": bool(allow_existing),
    }
    stored, store_err = _store_emby_poster_preview(token, metadata)
    if not stored:
        try:
            os.remove(image_path)
        except Exception:
            pass
        return {}, store_err
    metadata["token"] = token
    return metadata, ""
