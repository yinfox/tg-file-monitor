"""Emby subtitle stream inspection, remote subtitle search/download, and batch subtitle check service.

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


def _parse_emby_subtitle_languages(raw) -> list:
    result = []
    seen = set()
    for token in _app()._parse_csv_tokens(raw):
        text = str(token or "").strip()
        if not text:
            continue
        key = text.lower()
        if key in seen:
            continue
        seen.add(key)
        result.append(text)
    return result


def _emby_collect_subtitle_streams_from_episode(item: dict) -> list:
    if not isinstance(item, dict):
        return []

    root_streams = item.get("MediaStreams")
    root_streams = root_streams if isinstance(root_streams, list) else []
    sources = _app()._emby_split_media_sources(item)
    if not sources and root_streams:
        sources = [{"Id": "", "Name": "默认版本", "MediaStreams": root_streams}]
    if not sources:
        return []

    result = []
    seen = set()
    for idx, source in enumerate(sources):
        source_id = str((source or {}).get("Id") or "").strip()
        source_name = str((source or {}).get("Name") or "").strip()
        streams = source.get("MediaStreams") if isinstance(source, dict) else None
        if not isinstance(streams, list):
            streams = root_streams if idx == 0 else []
        for stream in streams:
            if not isinstance(stream, dict):
                continue
            if str(stream.get("Type") or "").strip().lower() != "subtitle":
                continue
            stream_index = stream.get("Index")
            if stream_index in (None, ""):
                stream_index = stream.get("StreamIndex")
            if stream_index in (None, ""):
                stream_index = stream.get("Order")
            key = (
                source_id,
                str(stream_index or ""),
                str(stream.get("Language") or "").strip().lower(),
                str(stream.get("Title") or "").strip().lower(),
                str(stream.get("DisplayTitle") or "").strip().lower(),
                str(stream.get("Codec") or "").strip().lower(),
                str(stream.get("DeliveryMethod") or "").strip().lower(),
                bool(stream.get("IsExternal")),
            )
            if key in seen:
                continue
            seen.add(key)
            result.append({
                "source_id": source_id,
                "source_name": source_name,
                "stream_index": stream_index,
                "language": str(stream.get("Language") or "").strip(),
                "title": str(stream.get("Title") or "").strip(),
                "display_title": str(stream.get("DisplayTitle") or "").strip(),
                "display_language": str(stream.get("DisplayLanguage") or "").strip(),
                "codec": str(stream.get("Codec") or "").strip(),
                "delivery_method": str(stream.get("DeliveryMethod") or "").strip(),
                "is_external": bool(stream.get("IsExternal")),
                "is_text": bool(stream.get("IsTextSubtitleStream")),
                "forced": bool(stream.get("IsForced")),
                "raw": stream,
            })
    return result


def _emby_subtitle_stream_type_label(stream: dict) -> str:
    if not isinstance(stream, dict):
        return "未知"
    delivery = str(stream.get("delivery_method") or "").strip().lower()
    codec = str(stream.get("codec") or "").strip().lower()
    is_external = bool(stream.get("is_external"))
    is_text = bool(stream.get("is_text"))

    if is_external or delivery in ("external", "hls", "drop"):
        return "外挂"
    if delivery == "encode":
        return "内嵌"
    if delivery == "embed":
        return "内封"
    if codec in _app()._EMBY_SUBTITLE_IMAGE_CODECS:
        return "内封"
    if codec in _app()._EMBY_SUBTITLE_TEXT_CODECS:
        return "内封"
    if is_text:
        return "内封"
    # Without explicit delivery metadata, default to soft subtitles (内封) to avoid
    # over-reporting "burned-in" subtitles.
    return "内封"


def _emby_is_chinese_subtitle_stream(stream: dict) -> bool:
    if not isinstance(stream, dict):
        return False
    lang = str(stream.get("language") or "").strip().lower().replace("_", "-")
    if lang in _app()._EMBY_SUBTITLE_CHINESE_LANG_CODES or lang.startswith("zh-"):
        return True
    text_parts = [
        stream.get("language"),
        stream.get("title"),
        stream.get("display_title"),
        stream.get("display_language"),
    ]
    merged_text = " ".join(str(part or "") for part in text_parts)
    lowered = merged_text.lower()
    if any(token in merged_text for token in ("中文", "简体", "繁体", "双语")):
        return True
    if "chinese" in lowered or "mandarin" in lowered:
        return True
    if re.search(r"(?:^|[^a-z0-9])(chi|zho|zh|chs|cht|cmn)(?:[^a-z0-9]|$)", lowered):
        return True
    return False


def _emby_episode_subtitle_snapshot(item: dict) -> dict:
    streams = _app()._emby_collect_subtitle_streams_from_episode(item)
    counts = {"内封": 0, "内嵌": 0, "外挂": 0}
    chinese_counts = {"内封": 0, "内嵌": 0, "外挂": 0}
    for stream in streams:
        type_label = _app()._emby_subtitle_stream_type_label(stream)
        if type_label not in counts:
            continue
        counts[type_label] += 1
        if _app()._emby_is_chinese_subtitle_stream(stream):
            chinese_counts[type_label] += 1

    has_chinese = sum(chinese_counts.values()) > 0
    summary = " / ".join(
        f"{label}{counts[label]}"
        for label in ("内封", "内嵌", "外挂")
    )
    chinese_summary = " / ".join(
        f"{label}{chinese_counts[label]}"
        for label in ("内封", "内嵌", "外挂")
    )
    return {
        "streams": streams,
        "counts": counts,
        "chinese_counts": chinese_counts,
        "has_chinese": has_chinese,
        "summary": summary,
        "chinese_summary": chinese_summary,
    }


def _emby_remote_subtitle_score(candidate: dict) -> float:
    if not isinstance(candidate, dict):
        return -1.0
    score = 0.0
    if bool(candidate.get("IsHashMatch")):
        score += 1000.0
    if bool(candidate.get("Forced")):
        score -= 80.0
    if bool(candidate.get("HearingImpaired")):
        score -= 20.0
    if bool(candidate.get("MachineTranslated")):
        score -= 10.0
    if bool(candidate.get("AiTranslated")):
        score += 5.0
    try:
        score += max(0.0, float(candidate.get("CommunityRating") or 0.0) * 10.0)
    except Exception:
        pass
    try:
        score += min(200.0, max(0.0, float(candidate.get("DownloadCount") or 0.0) / 50.0))
    except Exception:
        pass

    text = " ".join(
        str(candidate.get(key) or "")
        for key in ("Name", "ProviderName", "Format", "ThreeLetterISOLanguageName")
    )
    lowered = text.lower()
    if any(token in text for token in ("中文", "简体", "繁体", "双语")):
        score += 60.0
    if "chinese" in lowered:
        score += 40.0
    if re.search(r"(?:^|[^a-z0-9])(chi|zho|zh|chs|cht|cmn)(?:[^a-z0-9]|$)", lowered):
        score += 30.0
    return score


def _emby_pick_best_remote_subtitle(candidates: list, *, prefer_perfect_match: bool = True) -> dict:
    rows = [row for row in (candidates or []) if isinstance(row, dict) and str(row.get("Id") or "").strip()]
    if not rows:
        return {}
    if prefer_perfect_match:
        perfect = [row for row in rows if bool(row.get("IsHashMatch"))]
        if perfect:
            rows = perfect
    rows.sort(key=_app()._emby_remote_subtitle_score, reverse=True)
    return rows[0] if rows else {}


def _emby_request_post(
    base_url: str,
    api_key: str,
    path: str,
    *,
    params: Optional[dict] = None,
    timeout: int = 20,
) -> Tuple[bool, dict, str]:
    base = str(base_url or "").strip().rstrip("/")
    token = str(api_key or "").strip()
    normalized_path = "/" + str(path or "").strip().lstrip("/")
    if not base:
        return False, {}, "Emby 地址为空"
    if not token:
        return False, {}, "Emby API Key 为空"
    if normalized_path == "/":
        return False, {}, "Emby 路径为空"

    candidate_paths = [normalized_path]
    if normalized_path.startswith("/emby/"):
        fallback = normalized_path[len("/emby"):]
        if fallback and fallback not in candidate_paths:
            candidate_paths.append(fallback)
    else:
        fallback = "/emby" + normalized_path
        if fallback not in candidate_paths:
            candidate_paths.append(fallback)

    base_params = dict(params or {})
    base_params.setdefault("api_key", token)
    headers = {
        "Accept": "application/json",
        "X-Emby-Token": token,
        "User-Agent": "tg-file-monitor/emby-subtitle-check",
    }

    last_error = ""
    for idx, sub_path in enumerate(candidate_paths):
        url = f"{base}{sub_path}"
        try:
            resp = _app()._requests_request(
                "POST",
                url,
                params=base_params,
                headers=headers,
                timeout=timeout,
                proxy_scope="service",
            )
        except Exception as e:
            last_error = f"{type(e).__name__}: {e}"
            continue

        status = int(getattr(resp, "status_code", 0) or 0)
        text = re.sub(r"\s+", " ", str(getattr(resp, "text", "") or "").strip())
        payload = {}
        try:
            parsed = resp.json()
            if isinstance(parsed, dict):
                payload = parsed
        except Exception:
            payload = {}

        if status == 404 and idx == 0 and len(candidate_paths) > 1:
            last_error = "HTTP 404"
            continue
        if status in (200, 201, 202, 204):
            return True, payload, ""
        detail = str(payload.get("detail") or payload.get("message") or "").strip()
        if not detail:
            detail = text[:180]
        return False, payload, detail or f"HTTP {status}"

    return False, {}, last_error or "Emby POST 请求失败"


def _emby_search_remote_subtitles(
    base_url: str,
    api_key: str,
    item_id: str,
    language: str,
    *,
    timeout: int = 20,
    prefer_perfect_match: bool = True,
) -> Tuple[list, str]:
    iid = str(item_id or "").strip()
    lang = str(language or "").strip()
    if not iid or not lang:
        return [], "缺少 item_id 或 language"
    path = f"/Items/{quote(iid, safe='')}/RemoteSearch/Subtitles/{quote(lang, safe='')}"
    params_options = [{"IsPerfectMatch": "true"}] if prefer_perfect_match else [{}]
    if prefer_perfect_match:
        params_options.append({})
    errors = []
    for params in params_options:
        ok, payload, err = _app()._emby_request_json(base_url, api_key, path, params=params, timeout=timeout)
        if not ok:
            if err:
                errors.append(err)
            continue
        if isinstance(payload, list):
            rows = [row for row in payload if isinstance(row, dict)]
        elif isinstance(payload, dict):
            if isinstance(payload.get("Items"), list):
                rows = [row for row in (payload.get("Items") or []) if isinstance(row, dict)]
            elif isinstance(payload.get("Data"), list):
                rows = [row for row in (payload.get("Data") or []) if isinstance(row, dict)]
            else:
                rows = []
        else:
            rows = []
        if rows:
            return rows, ""
    return [], "；".join(errors[:2]) if errors else "未找到可用远程字幕"


def _emby_download_remote_subtitle(
    base_url: str,
    api_key: str,
    item_id: str,
    subtitle_id: str,
    *,
    timeout: int = 20,
) -> Tuple[bool, str]:
    iid = str(item_id or "").strip()
    sid = str(subtitle_id or "").strip()
    if not iid or not sid:
        return False, "缺少 item_id 或 subtitle_id"
    attempts = [
        (f"/Items/{quote(iid, safe='')}/RemoteSearch/Subtitles/{quote(sid, safe='')}", {}),
        (f"/Items/{quote(iid, safe='')}/DownloadRemoteSubtitles", {"SubtitleId": sid}),
        (f"/Items/{quote(iid, safe='')}/DownloadRemoteSubtitles", {"Id": sid}),
    ]
    errors = []
    for path, params in attempts:
        ok, payload, err = _app()._emby_request_post(base_url, api_key, path, params=params, timeout=timeout)
        if ok:
            if isinstance(payload, dict) and ("Success" in payload) and (not bool(payload.get("Success"))):
                detail = str(payload.get("Message") or payload.get("message") or "").strip() or "success=false"
                errors.append(detail)
                continue
            return True, ""
        if err:
            errors.append(err)
    return False, "；".join(errors[:3]) if errors else "字幕下载失败"


def _emby_episode_label(item: dict) -> str:
    season_num = _app()._coerce_season_int((item or {}).get("ParentIndexNumber")) or 0
    episode_num = _app()._coerce_episode_int((item or {}).get("IndexNumber")) or 0
    if season_num > 0 and episode_num > 0:
        return f"S{season_num:02d}E{episode_num:02d}"
    if episode_num > 0:
        return f"E{episode_num:02d}"
    return "-"


def _run_emby_subtitle_check_once(
    config: dict,
    *,
    selected_library_ids: Optional[list] = None,
    trigger: str = "manual",
) -> dict:
    runtime_config = copy.deepcopy(config or {})
    drama_cfg = runtime_config.get("drama_calendar") if isinstance(runtime_config.get("drama_calendar"), dict) else {}
    emby_cfg = _app()._normalize_emby_gap_fill_config((drama_cfg or {}).get("emby_gap_fill"))
    subtitle_cfg = _app()._normalize_emby_subtitle_check_config((drama_cfg or {}).get("emby_subtitle_check"))
    base_url = str(emby_cfg.get("base_url") or "").strip().rstrip("/")
    api_key = str(emby_cfg.get("api_key") or "").strip()
    timeout = int(subtitle_cfg.get("request_timeout_seconds") or 20)
    auto_download = bool(subtitle_cfg.get("auto_download"))
    prefer_perfect = bool(subtitle_cfg.get("prefer_perfect_match"))
    search_languages = _app()._parse_emby_subtitle_languages(subtitle_cfg.get("search_languages"))

    if not base_url or not api_key:
        return {
            "success": False,
            "message": "未配置 Emby 地址或 API Key",
            "summary": {},
            "series_reports": [],
            "episode_reports": [],
        }

    user_id, user_err = _app()._emby_resolve_user_id(base_url, api_key, emby_cfg.get("user_id") or "", timeout=timeout)
    if not user_id:
        return {
            "success": False,
            "message": f"解析 Emby 用户失败：{user_err or 'unknown'}",
            "summary": {},
            "series_reports": [],
            "episode_reports": [],
        }

    libraries, library_err = _app()._emby_fetch_library_items(base_url, api_key, user_id, timeout=timeout)
    wanted_ids = _app()._parse_emby_library_ids(selected_library_ids or subtitle_cfg.get("library_ids"))
    tv_type_set = {"tvshows", "series", "tvshow", "tv"}
    tv_library_ids = _app()._emby_library_ids_by_type(libraries, wanted_ids, tv_type_set)
    if not tv_library_ids and wanted_ids:
        tv_library_ids = wanted_ids
    if not tv_library_ids:
        tv_library_ids = _app()._emby_library_ids_by_type(libraries, [], tv_type_set)
    if not tv_library_ids and libraries:
        tv_library_ids = [str(lib.get("id") or "").strip() for lib in libraries if str(lib.get("id") or "").strip()]

    max_series = int(subtitle_cfg.get("max_series") or 0)
    max_eps_per_series = int(subtitle_cfg.get("max_episodes_per_series") or 0)
    max_eps_total = max(1, int(subtitle_cfg.get("max_episodes_total") or 3000))

    series_items, series_err = _app()._emby_fetch_series_items(
        base_url,
        api_key,
        user_id,
        tv_library_ids,
        max_series,
    )
    if not series_items:
        message = series_err or library_err or "未读取到电视剧"
        return {
            "success": False,
            "message": message,
            "summary": {
                "series_total": 0,
                "episodes_scanned": 0,
                "episodes_missing_chinese": 0,
                "downloads_ok": 0,
                "downloads_failed": 0,
            },
            "series_reports": [],
            "episode_reports": [],
        }

    episodes_scanned = 0
    episodes_with_chinese = 0
    episodes_missing_chinese = 0
    downloads_ok = 0
    downloads_failed = 0
    chinese_internal = 0
    chinese_burned = 0
    chinese_external = 0
    series_reports = []
    episode_reports = []
    errors = []
    stopped = False

    for series in series_items:
        _app()._raise_if_emby_subtitle_check_cancelled()
        series_id = str(series.get("Id") or "").strip()
        series_title = str(series.get("Name") or "").strip() or series_id or "未命名剧集"
        if not series_id:
            continue
        if episodes_scanned >= max_eps_total:
            break
        episodes, episode_err = _app()._emby_fetch_episodes_for_series_versions(
            base_url,
            api_key,
            user_id,
            series_id,
        )
        if episode_err and len(errors) < 8:
            errors.append(f"{series_title}: {episode_err}")
        if not isinstance(episodes, list):
            episodes = []

        episodes = [row for row in episodes if isinstance(row, dict)]
        episodes.sort(
            key=lambda row: (
                _app()._coerce_season_int(row.get("ParentIndexNumber")) or 0,
                _app()._coerce_episode_int(row.get("IndexNumber")) or 0,
                str(row.get("Name") or ""),
            )
        )
        if max_eps_per_series > 0:
            episodes = episodes[:max_eps_per_series]
        remain_total = max_eps_total - episodes_scanned
        if remain_total <= 0:
            break
        if len(episodes) > remain_total:
            episodes = episodes[:remain_total]

        series_total = 0
        series_missing = 0
        series_download_ok = 0
        series_download_failed = 0

        for episode in episodes:
            _app()._raise_if_emby_subtitle_check_cancelled()
            item_id = str(episode.get("Id") or "").strip()
            if not item_id:
                continue
            series_total += 1
            episodes_scanned += 1
            snapshot = _app()._emby_episode_subtitle_snapshot(episode)
            counts = snapshot.get("counts") if isinstance(snapshot.get("counts"), dict) else {}
            chinese_counts = snapshot.get("chinese_counts") if isinstance(snapshot.get("chinese_counts"), dict) else {}
            has_chinese = bool(snapshot.get("has_chinese"))
            chinese_internal += int(chinese_counts.get("内封") or 0)
            chinese_burned += int(chinese_counts.get("内嵌") or 0)
            chinese_external += int(chinese_counts.get("外挂") or 0)

            episode_name = str(episode.get("Name") or "").strip() or item_id
            episode_label = _app()._emby_episode_label(episode)
            download_status = ""
            downloaded = False
            picked_provider = ""
            picked_subtitle = ""

            if has_chinese:
                episodes_with_chinese += 1
            else:
                episodes_missing_chinese += 1
                series_missing += 1
                if auto_download:
                    best_candidate = {}
                    search_errs = []
                    for lang in search_languages:
                        candidates, search_err = _app()._emby_search_remote_subtitles(
                            base_url,
                            api_key,
                            item_id,
                            lang,
                            timeout=timeout,
                            prefer_perfect_match=prefer_perfect,
                        )
                        if not candidates:
                            if search_err:
                                search_errs.append(f"{lang}:{search_err}")
                            continue
                        best_candidate = _app()._emby_pick_best_remote_subtitle(
                            candidates,
                            prefer_perfect_match=prefer_perfect,
                        )
                        if best_candidate:
                            break
                    if best_candidate:
                        subtitle_id = str(best_candidate.get("Id") or "").strip()
                        ok, err = _app()._emby_download_remote_subtitle(
                            base_url,
                            api_key,
                            item_id,
                            subtitle_id,
                            timeout=timeout,
                        )
                        if ok:
                            downloaded = True
                            downloads_ok += 1
                            series_download_ok += 1
                            picked_provider = str(best_candidate.get("ProviderName") or "").strip()
                            picked_subtitle = str(best_candidate.get("Name") or subtitle_id).strip()
                            download_status = "已提交下载"
                        else:
                            downloads_failed += 1
                            series_download_failed += 1
                            download_status = err or "下载失败"
                    else:
                        downloads_failed += 1
                        series_download_failed += 1
                        download_status = "未找到候选字幕"
                        if search_errs:
                            download_status = f"{download_status}（{'；'.join(search_errs[:2])}）"

            if len(episode_reports) < 300:
                episode_reports.append({
                    "series": series_title,
                    "episode": episode_label,
                    "name": episode_name,
                    "item_id": item_id,
                    "subtitle_summary": snapshot.get("summary") or "-",
                    "chinese_summary": snapshot.get("chinese_summary") or "-",
                    "has_chinese": has_chinese,
                    "missing_chinese": not has_chinese,
                    "downloaded": downloaded,
                    "download_status": download_status,
                    "download_provider": picked_provider,
                    "download_subtitle": picked_subtitle,
                    "internal_count": int(counts.get("内封") or 0),
                    "embedded_count": int(counts.get("内嵌") or 0),
                    "external_count": int(counts.get("外挂") or 0),
                })

        if series_total > 0 and len(series_reports) < 200:
            series_reports.append({
                "series_id": series_id,
                "title": series_title,
                "episodes_scanned": series_total,
                "missing_chinese": series_missing,
                "download_ok": series_download_ok,
                "download_failed": series_download_failed,
            })

    if _app()._EMBY_SUBTITLE_CHECK_STOP_EVENT.is_set():
        stopped = True

    summary = {
        "series_total": len(series_reports),
        "episodes_scanned": episodes_scanned,
        "episodes_with_chinese": episodes_with_chinese,
        "episodes_missing_chinese": episodes_missing_chinese,
        "downloads_ok": downloads_ok,
        "downloads_failed": downloads_failed,
        "chinese_internal": chinese_internal,
        "chinese_embedded": chinese_burned,
        "chinese_external": chinese_external,
        "trigger": trigger,
        "searched_languages": ",".join(search_languages),
        "auto_download": auto_download,
        "errors": errors[:8],
    }

    message = (
        f"字幕检查完成：扫描 {episodes_scanned} 集，缺少中文 {episodes_missing_chinese} 集，"
        f"自动下载成功 {downloads_ok} 集，失败 {downloads_failed} 集。"
    )
    if stopped:
        message = (
            f"字幕检查已停止：已扫描 {episodes_scanned} 集，缺少中文 {episodes_missing_chinese} 集，"
            f"自动下载成功 {downloads_ok} 集。"
        )
    if errors:
        message += f"（告警：{'；'.join(errors[:2])}）"

    return {
        "success": True,
        "stopped": stopped,
        "message": message,
        "summary": summary,
        "series_reports": series_reports,
        "episode_reports": episode_reports,
    }


__all__ = [
    "_emby_collect_subtitle_streams_from_episode",
    "_emby_download_remote_subtitle",
    "_emby_episode_label",
    "_emby_episode_subtitle_snapshot",
    "_emby_is_chinese_subtitle_stream",
    "_emby_pick_best_remote_subtitle",
    "_emby_remote_subtitle_score",
    "_emby_request_post",
    "_emby_search_remote_subtitles",
    "_emby_subtitle_stream_type_label",
    "_parse_emby_subtitle_languages",
    "_run_emby_subtitle_check_once",
]
