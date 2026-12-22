"""Emby library arrival notification, episode grouping, and WxPusher delivery service.

Extracted from ``app/app.py`` while preserving full symbol compatibility via
re-exports in ``app/app.py``.
"""

from __future__ import annotations

import html
import json
import os
import re
import sys
import time
from typing import Optional, Tuple
from urllib.parse import quote, urlencode


def _app():
    mod = sys.modules.get("app.app")
    if mod is None:
        import app.app as mod
    return mod


def _load_emby_library_notify_state_data() -> dict:
    default = {
        "initialized": False,
        "seen_item_ids": [],
        "seen_logical_keys": [],
        "last_seen_date_created": "",
        "last_notified_items": [],
        "pending_episode_groups": {},
        "updated_at": 0,
    }
    try:
        if not os.path.exists(_app().EMBY_LIBRARY_NOTIFY_STATE_FILE):
            return default
        with open(_app().EMBY_LIBRARY_NOTIFY_STATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return default
        seen = _dedupe_string_list(data.get("seen_item_ids"), limit=3000)
        seen_logical = _dedupe_string_list(data.get("seen_logical_keys"), limit=3000)
        notified_items = []
        for raw in data.get("last_notified_items") or []:
            if not isinstance(raw, dict):
                continue
            item_id = str(raw.get("item_id") or "").strip()
            title = str(raw.get("title") or "").strip()
            if not item_id and not title:
                continue
            notified_items.append({
                "item_id": item_id,
                "title": title,
                "notified_at": str(raw.get("notified_at") or "").strip(),
            })
        return {
            "initialized": _app()._parse_config_bool(data.get("initialized"), default=False),
            "seen_item_ids": seen[:3000],
            "seen_logical_keys": seen_logical[:3000],
            "last_seen_date_created": str(data.get("last_seen_date_created") or "").strip(),
            "last_notified_items": notified_items[:50],
            "pending_episode_groups": _normalize_emby_library_notify_pending_groups(
                data.get("pending_episode_groups")
            ),
            "updated_at": float(data.get("updated_at") or 0),
        }
    except Exception:
        return default


def _save_emby_library_notify_state_data(data: dict) -> None:
    try:
        os.makedirs(_app().CONFIG_DIR, exist_ok=True)
        seen = _dedupe_string_list((data or {}).get("seen_item_ids"), limit=3000)
        seen_logical = _dedupe_string_list((data or {}).get("seen_logical_keys"), limit=3000)
        notified_items = []
        for raw in (data or {}).get("last_notified_items") or []:
            if not isinstance(raw, dict):
                continue
            item_id = str(raw.get("item_id") or "").strip()
            title = str(raw.get("title") or "").strip()
            if not item_id and not title:
                continue
            notified_items.append({
                "item_id": item_id,
                "title": title,
                "notified_at": str(raw.get("notified_at") or "").strip(),
            })
        payload = {
            "initialized": _app()._parse_config_bool((data or {}).get("initialized"), default=True),
            "seen_item_ids": seen[:3000],
            "seen_logical_keys": seen_logical[:3000],
            "last_seen_date_created": str((data or {}).get("last_seen_date_created") or "").strip(),
            "last_notified_items": notified_items[:50],
            "pending_episode_groups": _normalize_emby_library_notify_pending_groups(
                (data or {}).get("pending_episode_groups")
            ),
            "updated_at": time.time(),
        }
        _app()._atomic_write_json(_app().EMBY_LIBRARY_NOTIFY_STATE_FILE, payload, indent=2)
    except Exception as exc:
        _app().app.logger.warning("[EmbyNotify] 保存入库通知状态失败: %s", exc)


def _normalize_emby_library_notify_pending_groups(raw) -> dict:
    if not isinstance(raw, dict):
        return {}
    groups = {}
    for raw_key, raw_group in raw.items():
        if not isinstance(raw_group, dict):
            continue
        key = str(raw_key or raw_group.get("key") or "").strip()
        if not key:
            continue
        items = []
        item_ids = []
        logical_keys = []
        seen_ids = set()
        seen_logical = set()
        for item in raw_group.get("items") or []:
            if not isinstance(item, dict):
                continue
            item_id = _emby_library_notify_item_key(item)
            if not item_id or item_id in seen_ids:
                continue
            items.append(item)
            item_ids.append(item_id)
            seen_ids.add(item_id)
            logical_key = _emby_library_notify_logical_key(item)
            if logical_key and logical_key not in seen_logical:
                logical_keys.append(logical_key)
                seen_logical.add(logical_key)
        if not items:
            for raw_id in raw_group.get("item_ids") or []:
                item_id = str(raw_id or "").strip()
                if item_id and item_id not in seen_ids:
                    item_ids.append(item_id)
                    seen_ids.add(item_id)
            for raw_key in raw_group.get("logical_keys") or []:
                logical_key = str(raw_key or "").strip()
                if logical_key and logical_key not in seen_logical:
                    logical_keys.append(logical_key)
                    seen_logical.add(logical_key)
        if not item_ids:
            continue
        try:
            first_seen_at = float(raw_group.get("first_seen_at") or 0)
        except Exception:
            first_seen_at = 0
        try:
            last_seen_at = float(raw_group.get("last_seen_at") or first_seen_at or 0)
        except Exception:
            last_seen_at = first_seen_at
        groups[key] = {
            "kind": "episode_group",
            "key": key,
            "items": items[:200],
            "item_ids": item_ids[:200],
            "logical_keys": logical_keys[:200],
            "first_seen_at": first_seen_at,
            "last_seen_at": last_seen_at,
        }
    if len(groups) > 200:
        kept_items = sorted(
            groups.items(),
            key=lambda item: float((item[1] or {}).get("last_seen_at") or 0),
            reverse=True,
        )[:200]
        groups = dict(kept_items)
    return groups


def _emby_library_notify_pending_item_ids(pending_groups: dict) -> set:
    ids = set()
    for group in (pending_groups or {}).values():
        if not isinstance(group, dict):
            continue
        for item_id in group.get("item_ids") or []:
            token = str(item_id or "").strip()
            if token:
                ids.add(token)
        for item in group.get("items") or []:
            item_id = _emby_library_notify_item_key(item)
            if item_id:
                ids.add(item_id)
    return ids


def _emby_library_notify_pending_logical_keys(pending_groups: dict) -> set:
    keys = set()
    for group in (pending_groups or {}).values():
        if not isinstance(group, dict):
            continue
        for raw_key in group.get("logical_keys") or []:
            token = str(raw_key or "").strip()
            if token:
                keys.add(token)
        for item in group.get("items") or []:
            logical_key = _emby_library_notify_logical_key(item)
            if logical_key:
                keys.add(logical_key)
    return keys


def _build_wxpusher_message_payload(
    wxpusher_cfg: dict,
    content: str,
    summary: str,
    *,
    content_type: int = 1,
) -> Tuple[Optional[dict], str]:
    cfg = _app()._normalize_wxpusher_config(wxpusher_cfg)
    app_token = str(cfg.get("app_token") or "").strip()
    if not app_token:
        return None, "WxPusher AppToken 为空"
    uids = _app()._parse_csv_tokens(cfg.get("uids"))
    topic_ids = _app()._parse_wxpusher_topic_ids(cfg.get("topic_ids"))
    if not uids and not topic_ids:
        return None, "WxPusher UID/Topic 为空"
    try:
        normalized_content_type = int(content_type or 1)
    except Exception:
        normalized_content_type = 1
    if normalized_content_type not in (1, 2, 3):
        normalized_content_type = 1
    payload = {
        "appToken": app_token,
        "content": str(content or "").strip(),
        "summary": str(summary or "").strip()[:96],
        "contentType": normalized_content_type,
    }
    if uids:
        payload["uids"] = uids
    if topic_ids:
        payload["topicIds"] = topic_ids
    return payload, ""


def _wxpusher_send_message(
    wxpusher_cfg: dict,
    content: str,
    summary: str,
    *,
    config: Optional[dict] = None,
    content_type: int = 1,
) -> Tuple[bool, str]:
    cfg = _app()._normalize_wxpusher_config(wxpusher_cfg)
    if not cfg.get("enabled"):
        return False, "WxPusher 未启用"
    payload, payload_err = _build_wxpusher_message_payload(cfg, content, summary, content_type=content_type)
    if not payload:
        return False, payload_err or "WxPusher 推送参数不完整"
    base_url = str(cfg.get("base_url") or "https://wxpusher.zjiecode.com").strip().rstrip("/")
    url = f"{base_url}/api/send/message"
    try:
        resp = _app()._requests_post(
            url,
            config=config,
            proxy_scope="service",
            json=payload,
            headers={"Content-Type": "application/json", "Accept": "application/json"},
            timeout=int(cfg.get("timeout_seconds") or 10),
        )
    except Exception as e:
        return False, f"{type(e).__name__}: {e}"
    status = int(getattr(resp, "status_code", 0) or 0)
    text = (getattr(resp, "text", "") or "").strip()
    if status >= 400:
        snippet = re.sub(r"\s+", " ", text)[:160]
        return False, f"HTTP {status}" + (f": {snippet}" if snippet else "")
    try:
        data = resp.json()
    except Exception:
        return False, "WxPusher 响应不是 JSON"
    if not isinstance(data, dict):
        return False, "WxPusher 响应格式异常"
    code = data.get("code")
    if str(code) == "1000" or data.get("success") is True:
        return True, str(data.get("msg") or data.get("message") or "ok")
    message = str(data.get("msg") or data.get("message") or data.get("error") or "推送失败")
    return False, f"WxPusher code={code}: {message}"


def _emby_library_notify_item_key(item: dict) -> str:
    if not isinstance(item, dict):
        return ""
    item_id = str(item.get("Id") or "").strip()
    if item_id:
        return item_id
    item_type = str(item.get("Type") or "").strip()
    name = str(item.get("Name") or "").strip()
    created = str(item.get("DateCreated") or "").strip()
    return f"{item_type}:{name}:{created}" if name else ""


def _dedupe_string_list(values, limit: int = 3000) -> list:
    result = []
    seen = set()
    try:
        max_items = int(limit or 3000)
    except Exception:
        max_items = 3000
    max_items = max(1, max_items)
    for raw in values or []:
        token = str(raw or "").strip()
        if not token or token in seen:
            continue
        result.append(token)
        seen.add(token)
        if len(result) >= max_items:
            break
    return result


def _emby_library_notify_logical_key(item: dict) -> str:
    if not isinstance(item, dict):
        return ""
    item_type = str(item.get("Type") or "").strip()
    if item_type != "Episode":
        return ""
    group_key = _emby_library_notify_episode_group_key(item)
    episode = _emby_library_notify_episode_number(item)
    if not group_key or episode <= 0:
        return ""
    return f"{group_key}:E{episode:04d}"


def _emby_library_notify_logical_keys_for_items(items: list) -> list:
    return _dedupe_string_list(
        _emby_library_notify_logical_key(item)
        for item in (items or [])
        if isinstance(item, dict)
    )


def _emby_library_notify_legacy_episode_title_keys_from_title(title: str) -> set:
    text = re.sub(r"\s+", " ", str(title or "")).strip()
    if not text:
        return set()
    if ":" in text:
        left, right = text.split(":", 1)
        if re.search(r"(?:emby|新入库|通知)", left, re.IGNORECASE) and re.search(r"S\s*0*\d{1,3}\s*E", right, re.IGNORECASE):
            text = right.strip()
    match = re.search(r"(?P<prefix>.+?)\s*S\s*0*(?P<season>\d{1,3})\s*(?P<tail>.*)$", text, re.IGNORECASE)
    if not match:
        return set()
    prefix_key = _app()._normalize_title_for_match(match.group("prefix"))
    try:
        season = int(match.group("season") or 0)
    except Exception:
        season = 0
    if not prefix_key or season <= 0:
        return set()
    keys = set()
    tail = match.group("tail") or ""
    for ep_match in re.finditer(
        r"E\s*0*(\d{1,4})(?:\s*[-~–—〜～至到]\s*E?\s*0*(\d{1,4}))?",
        tail,
        re.IGNORECASE,
    ):
        try:
            start = int(ep_match.group(1) or 0)
            end = int(ep_match.group(2) or start)
        except Exception:
            continue
        if start <= 0 or end <= 0:
            continue
        if end < start:
            start, end = end, start
        for episode in range(start, min(end, start + 200) + 1):
            keys.add(f"episode-title:{prefix_key}:S{season:02d}:E{episode:04d}")
    return keys


def _emby_library_notify_legacy_episode_title_key(item: dict) -> str:
    if not isinstance(item, dict) or str(item.get("Type") or "").strip() != "Episode":
        return ""
    keys = _emby_library_notify_legacy_episode_title_keys_from_title(
        _emby_library_notify_item_title(item)
    )
    return next(iter(keys), "") if keys else ""


def _emby_library_notify_notified_title_keys(notified_items: list) -> set:
    keys = set()
    for raw in notified_items or []:
        if not isinstance(raw, dict):
            continue
        keys.update(_emby_library_notify_legacy_episode_title_keys_from_title(raw.get("title") or ""))
    return keys


def _emby_library_notify_year_text(item: dict) -> str:
    if not isinstance(item, dict):
        return ""
    for key in ("SeriesProductionYear", "ProductionYear", "Year"):
        raw_value = item.get(key)
        if isinstance(raw_value, (int, float)):
            year = int(raw_value)
            if 1800 <= year <= 2200:
                return str(year)
        text = str(raw_value or "").strip()
        match = re.search(r"(18|19|20|21)\d{2}", text)
        if match:
            return match.group(0)
    for key in ("PremiereDate",):
        raw_date = str(item.get(key) or "").strip()
        if not raw_date:
            continue
        parsed = _app()._parse_emby_datetime(raw_date)
        if parsed and 1800 <= parsed.year <= 2200:
            return str(parsed.year)
        match = re.search(r"(18|19|20|21)\d{2}", raw_date)
        if match:
            return match.group(0)
    return ""


def _emby_library_notify_add_year_to_title(title: str, year: str) -> str:
    title_text = str(title or "").strip() or "未命名媒体"
    year_text = str(year or "").strip()
    if not year_text:
        return title_text
    if re.search(rf"(^|[^\d]){re.escape(year_text)}([^\d]|$)", title_text):
        return title_text
    return f"{title_text} ({year_text})"


def _emby_library_notify_item_title(item: dict) -> str:
    if not isinstance(item, dict):
        return "未命名媒体"
    item_type = str(item.get("Type") or "").strip()
    name = str(item.get("Name") or "").strip() or "未命名媒体"
    year = _emby_library_notify_year_text(item)
    if item_type == "Episode":
        series_name = str(item.get("SeriesName") or "").strip()
        season = _app()._coerce_season_int(item.get("ParentIndexNumber")) or 0
        episode = _app()._coerce_episode_int(item.get("IndexNumber")) or 0
        prefix = _emby_library_notify_add_year_to_title(series_name or name, year)
        if season > 0 and episode > 0:
            return f"{prefix} S{season:02d}E{episode:02d}" + (f" {name}" if series_name else "")
        return f"{prefix} {name}".strip() if series_name else prefix
    if item_type in ("Movie", "Series"):
        return _emby_library_notify_add_year_to_title(name, year)
    return name


def _emby_library_notify_item_type_label(item: dict) -> str:
    item_type = str((item or {}).get("Type") or "").strip()
    return {
        "Movie": "电影",
        "Episode": "剧集",
        "Series": "剧集合集",
    }.get(item_type, item_type or "媒体")


def _emby_library_notify_resolution_label(raw_value: str) -> str:
    text = str(raw_value or "").strip()
    if not text:
        return ""
    lowered = text.lower()
    match = re.search(r"(\d{3,5})\s*[x*]\s*(\d{3,5})", lowered)
    if match:
        try:
            width = int(match.group(1))
            height = int(match.group(2))
        except Exception:
            width = 0
            height = 0
        if width >= 3800 or height >= 2000:
            return "4K"
        if height >= 1080:
            return "1080p"
        if height >= 720:
            return "720p"
    if "2160" in lowered or "4k" in lowered:
        return "4K"
    if "1080" in lowered:
        return "1080p"
    if "720" in lowered:
        return "720p"
    return text


def _emby_library_notify_size_text(item: dict) -> str:
    total_size = _emby_library_notify_size_bytes(item)
    if total_size > 0:
        return _app()._format_bytes_human(total_size)
    details = _app()._emby_media_source_details(item)
    if details:
        return str((details[0] or {}).get("size") or "").strip()
    return ""


def _emby_library_notify_size_bytes(item: dict) -> float:
    total_size = 0.0
    sources = item.get("MediaSources") if isinstance(item, dict) else None
    if isinstance(sources, list):
        for source in sources:
            if not isinstance(source, dict):
                continue
            try:
                size_value = float(source.get("Size") or 0)
            except Exception:
                size_value = 0
            if size_value > 0:
                total_size += size_value
    return total_size


def _emby_library_notify_media_summary(item: dict) -> str:
    details = _app()._emby_media_source_details(item)
    if not details:
        return ""
    primary = details[0] if isinstance(details[0], dict) else {}
    parts = []
    for value in (
        _emby_library_notify_resolution_label(primary.get("resolution")),
        primary.get("video_codec"),
        primary.get("audio_codec"),
        primary.get("container"),
    ):
        text = str(value or "").strip()
        if text and text not in parts:
            parts.append(text)
    flags = primary.get("flags") if isinstance(primary.get("flags"), list) else []
    for value in flags:
        text = str(value or "").strip()
        if text and text not in parts:
            parts.append(text)
    return " / ".join(parts)


def _emby_library_notify_date_text(item: dict) -> str:
    raw = str((item or {}).get("DateCreated") or "").strip()
    parsed = _app()._parse_emby_datetime(raw)
    if parsed:
        return _app()._format_scheduler_ts(parsed.timestamp())
    return raw


def _emby_library_notify_cover_item_id(item: dict) -> str:
    if not isinstance(item, dict):
        return ""
    item_type = str(item.get("Type") or "").strip()
    if item_type == "Episode":
        for key in ("SeriesId", "ParentId", "Id"):
            item_id = str(item.get(key) or "").strip()
            if item_id:
                return item_id
        return ""
    return str(item.get("Id") or "").strip()


def _emby_library_notify_date_sort_key(item: dict) -> float:
    parsed = _app()._parse_emby_datetime(str((item or {}).get("DateCreated") or "").strip())
    if parsed:
        try:
            return float(parsed.timestamp())
        except Exception:
            return 0.0
    return 0.0


def _emby_library_notify_cover_url(
    item: dict,
    *,
    emby_cfg: Optional[dict] = None,
    notify_cfg: Optional[dict] = None,
) -> str:
    normalized_notify = _app()._normalize_emby_library_notify_config(notify_cfg)
    if not normalized_notify.get("include_cover", True):
        return ""
    normalized_emby = _app()._normalize_emby_gap_fill_config(emby_cfg)
    base_url = str(
        normalized_notify.get("image_base_url")
        or normalized_emby.get("base_url")
        or ""
    ).strip().rstrip("/")
    api_key = str(normalized_emby.get("api_key") or "").strip()
    item_id = _emby_library_notify_cover_item_id(item)
    if not base_url or not item_id:
        return ""
    include_api_key = normalized_notify.get("cover_include_api_key", True) is not False
    if "/api/emby/" in base_url.lower():
        include_api_key = False
    query_params = {
        "maxHeight": "720",
        "quality": "90",
    }
    if include_api_key:
        if not api_key:
            return ""
        query_params = {"api_key": api_key, **query_params}
    params = urlencode(query_params)
    return f"{base_url}/Items/{quote(item_id, safe='')}/Images/Primary?{params}"


def _emby_library_notify_html_from_lines(lines: list, *, cover_url: str = "") -> str:
    clean_lines = [str(line or "").strip() for line in (lines or []) if str(line or "").strip()]
    container_style = (
        "background-color:#ffffff !important;"
        "color:#111827 !important;"
        "font-size:15px;"
        "line-height:1.7;"
        "padding:12px;"
        "border-radius:8px;"
    )
    line_style = "margin:0 0 4px 0;color:#111827 !important;"
    title_style = "font-size:16px;font-weight:600;margin:0 0 8px 0;color:#111827 !important;"
    text_style = "color:#111827 !important;"
    parts = [f'<div style="{container_style}">']
    image_url = str(cover_url or "").strip()
    if image_url:
        parts.append(
            '<img src="{}" style="width:100%;max-width:420px;border-radius:8px;display:block;margin:0 0 12px 0;background-color:#f3f4f6;" />'.format(
                html.escape(image_url, quote=True)
            )
        )
    for idx, line in enumerate(clean_lines):
        escaped_line = html.escape(line)
        if idx == 0:
            parts.append(f'<div style="{title_style}"><span style="{text_style}">{escaped_line}</span></div>')
        else:
            parts.append(f'<div style="{line_style}"><span style="{text_style}">{escaped_line}</span></div>')
    parts.append("</div>")
    return "\n".join(parts)


def _format_emby_library_notify_message(
    item: dict,
    *,
    prefix: str = "Emby 新入库",
    emby_cfg: Optional[dict] = None,
    notify_cfg: Optional[dict] = None,
) -> Tuple[str, str]:
    title = _emby_library_notify_item_title(item)
    lines = [
        str(prefix or "Emby 新入库").strip() or "Emby 新入库",
        f"标题: {title}",
        f"类型: {_emby_library_notify_item_type_label(item)}",
    ]
    year_text = _emby_library_notify_year_text(item)
    if year_text:
        lines.append(f"年份: {year_text}")
    library_name = str((item or {}).get("__library_name") or "").strip()
    if library_name:
        lines.append(f"媒体库: {library_name}")
    date_text = _emby_library_notify_date_text(item)
    if date_text:
        lines.append(f"入库时间: {date_text}")
    size_text = _emby_library_notify_size_text(item)
    if size_text:
        lines.append(f"体积: {size_text}")
    media_summary = _emby_library_notify_media_summary(item)
    if media_summary:
        lines.append(f"规格: {media_summary}")
    overview = re.sub(r"\s+", " ", str((item or {}).get("Overview") or "")).strip()
    if overview:
        lines.append(f"简介: {overview[:120]}")
    summary = f"{str(prefix or 'Emby 新入库').strip() or 'Emby 新入库'}: {title}"
    return _emby_library_notify_html_from_lines(
        lines,
        cover_url=_emby_library_notify_cover_url(item, emby_cfg=emby_cfg, notify_cfg=notify_cfg),
    ), summary[:96]


def _emby_library_notify_episode_group_key(item: dict) -> str:
    if not isinstance(item, dict) or str(item.get("Type") or "").strip() != "Episode":
        return ""
    series_id = str(item.get("SeriesId") or "").strip()
    series_name = str(item.get("SeriesName") or "").strip()
    if not series_id and not series_name:
        return ""
    season = _app()._coerce_season_int(item.get("ParentIndexNumber")) or 0
    library_id = str(item.get("__library_id") or "").strip()
    title_key = _app()._normalize_title_for_match(series_name) if series_name else ""
    return f"episode:{library_id}:{series_id or title_key}:S{season:02d}"


def _emby_library_notify_episode_number(item: dict) -> int:
    return _app()._coerce_episode_int((item or {}).get("IndexNumber")) or 0


def _emby_library_notify_episode_range_label(episodes: list) -> str:
    nums = sorted({
        _emby_library_notify_episode_number(item)
        for item in episodes or []
        if _emby_library_notify_episode_number(item) > 0
    })
    if not nums:
        return f"{len(episodes or [])}集"
    ranges = []
    start = nums[0]
    prev = nums[0]
    for num in nums[1:]:
        if num == prev + 1:
            prev = num
            continue
        ranges.append((start, prev))
        start = prev = num
    ranges.append((start, prev))
    parts = [
        f"E{start:02d}" if start == end else f"E{start:02d}-E{end:02d}"
        for start, end in ranges
    ]
    return ",".join(parts)


def _emby_library_notify_group_title(group: dict) -> str:
    items = group.get("items") if isinstance(group, dict) else []
    items = [item for item in (items or []) if isinstance(item, dict)]
    if str(group.get("kind") or "") == "episode_group":
        items.sort(
            key=lambda item: (
                _emby_library_notify_episode_number(item) or 999999,
                _emby_library_notify_date_sort_key(item),
            )
        )
    if not items:
        return "未命名媒体"
    if str(group.get("kind") or "") != "episode_group":
        return _emby_library_notify_item_title(items[0])
    first = items[0]
    series_name = str(first.get("SeriesName") or first.get("Name") or "").strip() or "未命名剧集"
    series_name = _emby_library_notify_add_year_to_title(
        series_name,
        _emby_library_notify_year_text(first),
    )
    season = _app()._coerce_season_int(first.get("ParentIndexNumber")) or 0
    episode_range = _emby_library_notify_episode_range_label(items)
    season_label = f"S{season:02d}" if season > 0 else ""
    count = len(items)
    title_parts = [series_name]
    if season_label:
        title_parts.append(season_label)
    if episode_range:
        title_parts.append(episode_range)
    title = " ".join(title_parts).strip()
    return f"{title} 共{count}集" if count > 1 else title


def _emby_library_notify_group_items(items: list) -> list:
    groups = []
    episode_groups = {}
    episode_order = []
    for item in items or []:
        if not isinstance(item, dict):
            continue
        group_key = _emby_library_notify_episode_group_key(item)
        if group_key:
            if group_key not in episode_groups:
                episode_groups[group_key] = {
                    "kind": "episode_group",
                    "key": group_key,
                    "items": [],
                    "first_date": str(item.get("DateCreated") or ""),
                    "first_date_ts": _emby_library_notify_date_sort_key(item),
                }
                episode_order.append(group_key)
            episode_groups[group_key]["items"].append(item)
            item_ts = _emby_library_notify_date_sort_key(item)
            prev_ts = float(episode_groups[group_key].get("first_date_ts") or 0)
            if (item_ts > 0 and (prev_ts <= 0 or item_ts < prev_ts)) or (
                item_ts <= 0 and prev_ts <= 0 and str(item.get("DateCreated") or "") < str(episode_groups[group_key].get("first_date") or "")
            ):
                episode_groups[group_key]["first_date"] = str(item.get("DateCreated") or "")
                episode_groups[group_key]["first_date_ts"] = item_ts
            continue
        groups.append({
            "kind": "item",
            "key": _emby_library_notify_item_key(item),
            "items": [item],
            "first_date": str(item.get("DateCreated") or ""),
            "first_date_ts": _emby_library_notify_date_sort_key(item),
        })
    groups.extend(episode_groups[key] for key in episode_order)
    for group in groups:
        if str(group.get("kind") or "") == "episode_group":
            group["items"].sort(
                key=lambda item: (
                    _emby_library_notify_episode_number(item) or 999999,
                    _emby_library_notify_date_sort_key(item),
                )
            )
    groups.sort(key=lambda group: (float(group.get("first_date_ts") or 0), str(group.get("first_date") or "")))
    return groups


def _emby_library_notify_group_date_text(items: list) -> str:
    parsed_dates = []
    raw_dates = []
    for item in items or []:
        raw = str((item or {}).get("DateCreated") or "").strip()
        if raw:
            raw_dates.append(raw)
        parsed = _app()._parse_emby_datetime(raw)
        if parsed:
            parsed_dates.append(parsed)
    if not parsed_dates:
        return raw_dates[0] if raw_dates else ""
    parsed_dates.sort()
    start = parsed_dates[0]
    end = parsed_dates[-1]
    start_text = _app()._format_scheduler_ts(start.timestamp())
    end_text = _app()._format_scheduler_ts(end.timestamp())
    if start_text == end_text:
        return start_text
    if len(start_text) >= 19 and len(end_text) >= 19 and start_text[:10] == end_text[:10]:
        return f"{start_text} - {end_text[11:]}"
    return f"{start_text} - {end_text}"


def _format_emby_library_notify_group_message(
    group: dict,
    *,
    prefix: str = "Emby 新入库",
    emby_cfg: Optional[dict] = None,
    notify_cfg: Optional[dict] = None,
) -> Tuple[str, str]:
    items = [item for item in ((group or {}).get("items") or []) if isinstance(item, dict)]
    if str((group or {}).get("kind") or "") == "episode_group":
        items.sort(
            key=lambda item: (
                _emby_library_notify_episode_number(item) or 999999,
                _emby_library_notify_date_sort_key(item),
            )
        )
    if len(items) == 1 and str((group or {}).get("kind") or "") != "episode_group":
        return _format_emby_library_notify_message(
            items[0],
            prefix=prefix,
            emby_cfg=emby_cfg,
            notify_cfg=notify_cfg,
        )
    if not items:
        title = "未命名媒体"
        summary = f"{str(prefix or 'Emby 新入库').strip() or 'Emby 新入库'}: {title}"
        return summary, summary[:96]

    title = _emby_library_notify_group_title(group)
    first = items[0]
    lines = [
        str(prefix or "Emby 新入库").strip() or "Emby 新入库",
        f"标题: {title}",
        f"类型: {_emby_library_notify_item_type_label(first)}",
    ]
    year_text = _emby_library_notify_year_text(first)
    if year_text:
        lines.append(f"年份: {year_text}")
    library_name = str(first.get("__library_name") or "").strip()
    if library_name:
        lines.append(f"媒体库: {library_name}")
    date_text = _emby_library_notify_group_date_text(items)
    if date_text:
        lines.append(f"入库时间: {date_text}")
    total_size = sum(_emby_library_notify_size_bytes(item) for item in items)
    if total_size > 0:
        lines.append(f"总体积: {_app()._format_bytes_human(total_size)}")
    media_summaries = []
    for item in items:
        media_summary = _emby_library_notify_media_summary(item)
        if media_summary and media_summary not in media_summaries:
            media_summaries.append(media_summary)
        if len(media_summaries) >= 3:
            break
    if media_summaries:
        lines.append(f"规格: {'；'.join(media_summaries)}")
    if str(group.get("kind") or "") == "episode_group":
        episode_lines = []
        for item in items[:20]:
            episode_num = _emby_library_notify_episode_number(item)
            episode_name = str(item.get("Name") or "").strip()
            label = f"E{episode_num:02d}" if episode_num > 0 else "EP"
            episode_lines.append(f"{label} {episode_name}".strip())
        if episode_lines:
            suffix = "" if len(items) <= 20 else f" 等{len(items)}集"
            lines.append(f"分集: {'；'.join(episode_lines)}{suffix}")
    summary = f"{str(prefix or 'Emby 新入库').strip() or 'Emby 新入库'}: {title}"
    return _emby_library_notify_html_from_lines(
        lines,
        cover_url=_emby_library_notify_cover_url(first, emby_cfg=emby_cfg, notify_cfg=notify_cfg),
    ), summary[:96]


def _emby_fetch_recent_library_notify_items(
    base_url: str,
    api_key: str,
    user_id: str,
    library_ids: list,
    limit: int,
    item_types: str,
    *,
    library_map: Optional[dict] = None,
) -> Tuple[list, str]:
    uid = str(user_id or "").strip()
    if not uid:
        return [], "缺少 Emby 用户 ID"
    try:
        fetch_limit = int(limit or 50)
    except Exception:
        fetch_limit = 50
    fetch_limit = max(5, min(fetch_limit, 200))
    include_types = ",".join(_app()._parse_csv_tokens(item_types or "Movie,Episode")) or "Movie,Episode"
    parent_ids = [str(v or "").strip() for v in (library_ids or []) if str(v or "").strip()] or [""]
    user_path = f"/Users/{quote(uid, safe='')}/Items"
    items_out = []
    seen_ids = set()
    errors = []
    fields = (
        "Path,ProviderIds,ProductionYear,PremiereDate,DateCreated,MediaSources,MediaStreams,"
        "Overview,SeriesName,SeriesId,ParentIndexNumber,IndexNumber,CommunityRating,OfficialRating,Genres,"
        "ImageTags,PrimaryImageAspectRatio"
    )
    for parent_id in parent_ids:
        params = {
            "Recursive": "true",
            "IncludeItemTypes": include_types,
            "Fields": fields,
            "SortBy": "DateCreated",
            "SortOrder": "Descending",
            "Limit": str(fetch_limit),
            "StartIndex": "0",
        }
        if parent_id:
            params["ParentId"] = parent_id
        ok, payload, err = _app()._emby_request_json(base_url, api_key, user_path, params=params, timeout=30)
        if not ok or not isinstance(payload, dict):
            errors.append(err or "最近入库媒体查询失败")
            continue
        for item in payload.get("Items") or []:
            if not isinstance(item, dict):
                continue
            item_id = _emby_library_notify_item_key(item)
            if not item_id or item_id in seen_ids:
                continue
            seen_ids.add(item_id)
            if parent_id:
                item = dict(item)
                item["__library_id"] = parent_id
                if isinstance(library_map, dict):
                    item["__library_name"] = str(library_map.get(parent_id) or "").strip()
            items_out.append(item)
    items_out.sort(key=lambda item: str((item or {}).get("DateCreated") or ""), reverse=True)
    return items_out[:fetch_limit], "；".join(errors[:5])


def _emby_library_notify_effective_library_ids(notify_cfg: dict, emby_cfg: dict) -> list:
    explicit_ids = _app()._parse_emby_library_ids((notify_cfg or {}).get("library_ids"))
    if explicit_ids:
        return explicit_ids
    return _app()._parse_emby_library_ids((emby_cfg or {}).get("library_ids"))


def _run_emby_library_notify_once(config: dict, trigger: str = "scheduler") -> dict:
    cfg = config if isinstance(config, dict) else {}
    drama_cfg = cfg.get("drama_calendar", {}) if isinstance(cfg.get("drama_calendar"), dict) else {}
    emby_cfg = _app()._normalize_emby_gap_fill_config(drama_cfg.get("emby_gap_fill"))
    notify_cfg = _app()._normalize_emby_library_notify_config(drama_cfg.get("emby_library_notify"))
    wxpusher_cfg = _app()._normalize_wxpusher_config(cfg.get("wxpusher"))
    summary = {
        "fetched": 0,
        "new": 0,
        "notified": 0,
        "failed": 0,
    }
    if not notify_cfg.get("enabled"):
        return {
            "ok": True,
            "status": "disabled",
            "message": "Emby 入库通知未启用",
            "summary": summary,
            "items": [],
        }
    base_url = str(emby_cfg.get("base_url") or "").strip().rstrip("/")
    api_key = str(emby_cfg.get("api_key") or "").strip()
    if not base_url or not api_key:
        return {
            "ok": False,
            "status": "error",
            "message": "未配置 Emby 地址或 API Key",
            "summary": summary,
            "items": [],
        }
    wx_payload, wx_payload_err = _build_wxpusher_message_payload(wxpusher_cfg, "test", "test")
    if not wxpusher_cfg.get("enabled") or not wx_payload:
        message = "WxPusher 未启用" if not wxpusher_cfg.get("enabled") else wx_payload_err
        return {
            "ok": False,
            "status": "error",
            "message": message or "WxPusher 配置不完整",
            "summary": summary,
            "items": [],
        }
    user_id, user_err = _app()._emby_resolve_user_id(base_url, api_key, emby_cfg.get("user_id") or "", timeout=10)
    if not user_id:
        return {
            "ok": False,
            "status": "error",
            "message": user_err or "未找到 Emby 用户 ID",
            "summary": summary,
            "items": [],
        }

    library_ids = _emby_library_notify_effective_library_ids(notify_cfg, emby_cfg)
    library_map = {}
    if library_ids:
        libraries, _library_err = _app()._emby_fetch_library_items(base_url, api_key, user_id, timeout=8)
        library_map = {
            str((library or {}).get("id") or "").strip(): str((library or {}).get("name") or "").strip()
            for library in libraries
            if isinstance(library, dict)
        }
    recent_items, fetch_err = _app()._emby_fetch_recent_library_notify_items(
        base_url,
        api_key,
        user_id,
        library_ids,
        int(notify_cfg.get("recent_limit") or 50),
        str(notify_cfg.get("item_types") or "Movie,Episode"),
        library_map=library_map,
    )
    summary["fetched"] = len(recent_items)
    recent_ids = [_emby_library_notify_item_key(item) for item in recent_items]
    recent_ids = [item_id for item_id in recent_ids if item_id]
    recent_logical_keys = _emby_library_notify_logical_keys_for_items(recent_items)

    with _app()._EMBY_LIBRARY_NOTIFY_STATE_LOCK:
        state_data = _app()._load_emby_library_notify_state_data()
        seen_ids = [str(v or "").strip() for v in state_data.get("seen_item_ids") or [] if str(v or "").strip()]
        seen_set = set(seen_ids)
        seen_logical_keys = [
            str(v or "").strip()
            for v in state_data.get("seen_logical_keys") or []
            if str(v or "").strip()
        ]
        seen_logical_set = set(seen_logical_keys)
        notified_title_keys = _emby_library_notify_notified_title_keys(
            state_data.get("last_notified_items") or []
        )
        pending_groups = _normalize_emby_library_notify_pending_groups(
            state_data.get("pending_episode_groups")
        )
        pending_ids = _emby_library_notify_pending_item_ids(pending_groups)
        pending_logical_keys = _emby_library_notify_pending_logical_keys(pending_groups)
        if not state_data.get("initialized") and bool(notify_cfg.get("startup_baseline_only", True)):
            if fetch_err:
                return {
                    "ok": False,
                    "status": "warning",
                    "message": f"首次建立入库通知基线失败，已保留未初始化状态等待重试：{fetch_err}",
                    "summary": summary,
                    "items": [],
                }
            state_data["initialized"] = True
            state_data["seen_item_ids"] = recent_ids
            state_data["seen_logical_keys"] = recent_logical_keys
            state_data["last_seen_date_created"] = str((recent_items[0] or {}).get("DateCreated") or "").strip() if recent_items else ""
            state_data["pending_episode_groups"] = {}
            _app()._save_emby_library_notify_state_data(state_data)
            message = f"已建立入库通知基线：{len(recent_ids)} 个最近条目"
            return {
                "ok": True,
                "status": "success",
                "message": message,
                "summary": summary,
                "items": [],
            }

        now_ts = time.time()
        group_delay_seconds = int(notify_cfg.get("episode_group_delay_seconds") or 0)
        max_group_wait_seconds = max(group_delay_seconds, min(group_delay_seconds * 3, 1800)) if group_delay_seconds > 0 else 0
        new_items = []
        immediate_items = []
        for item in recent_items:
            item_id = _emby_library_notify_item_key(item)
            logical_key = _emby_library_notify_logical_key(item)
            legacy_title_key = _emby_library_notify_legacy_episode_title_key(item)
            if not item_id:
                continue
            if (
                item_id in seen_set
                or (logical_key and logical_key in seen_logical_set)
                or (legacy_title_key and legacy_title_key in notified_title_keys)
            ):
                if logical_key and logical_key not in seen_logical_set:
                    seen_logical_keys.append(logical_key)
                    seen_logical_set.add(logical_key)
                continue
            group_key = _emby_library_notify_episode_group_key(item)
            if group_key:
                group = pending_groups.get(group_key)
                if not isinstance(group, dict):
                    group = {
                        "kind": "episode_group",
                        "key": group_key,
                        "items": [],
                        "item_ids": [],
                        "logical_keys": [],
                        "first_seen_at": now_ts,
                        "last_seen_at": now_ts,
                        "retry_count": 0,
                        "next_retry_at": 0,
                    }
                    pending_groups[group_key] = group
                group_item_ids = {
                    str(raw_id or "").strip()
                    for raw_id in group.get("item_ids") or []
                    if str(raw_id or "").strip()
                }
                group_logical_keys = {
                    str(raw_key or "").strip()
                    for raw_key in group.get("logical_keys") or []
                    if str(raw_key or "").strip()
                }
                if item_id in group_item_ids or (logical_key and logical_key in group_logical_keys):
                    continue
                group.setdefault("items", []).append(item)
                group.setdefault("item_ids", []).append(item_id)
                if logical_key:
                    group.setdefault("logical_keys", []).append(logical_key)
                if not float(group.get("first_seen_at") or 0):
                    group["first_seen_at"] = now_ts
                group["last_seen_at"] = now_ts
                pending_ids.add(item_id)
                if logical_key:
                    pending_logical_keys.add(logical_key)
                new_items.append(item)
                continue
            if item_id in pending_ids or (logical_key and logical_key in pending_logical_keys):
                continue
            immediate_items.append(item)
            new_items.append(item)

        new_items.sort(key=_emby_library_notify_date_sort_key)
        immediate_items.sort(key=_emby_library_notify_date_sort_key)
        ready_pending_groups = []
        remaining_pending_groups = {}
        for group_key, group in pending_groups.items():
            if not isinstance(group, dict):
                continue
            group_items = [item for item in group.get("items") or [] if isinstance(item, dict)]
            if not group_items:
                continue
            try:
                next_retry_at = float(group.get("next_retry_at") or 0)
            except Exception:
                next_retry_at = 0.0
            if next_retry_at > now_ts:
                remaining_pending_groups[group_key] = group
                continue
            try:
                first_seen_at = float(group.get("first_seen_at") or now_ts)
            except Exception:
                first_seen_at = now_ts
            try:
                last_seen_at = float(group.get("last_seen_at") or first_seen_at)
            except Exception:
                last_seen_at = first_seen_at
            waited_max = max_group_wait_seconds > 0 and (now_ts - first_seen_at) >= max_group_wait_seconds
            if group_delay_seconds <= 0 or (now_ts - last_seen_at) >= group_delay_seconds or waited_max:
                group["items"] = group_items
                ready_pending_groups.append(group)
            else:
                remaining_pending_groups[group_key] = group

        notification_groups = _emby_library_notify_group_items(immediate_items) + ready_pending_groups
        summary["new"] = len(new_items)
        if new_items:
            # Emby 出现新入库条目：只失效命中的那几部剧/电影的角标缓存，后台增量重扫
            _app()._invalidate_emby_library_status_cache(new_items)
        summary["pending_groups"] = len(remaining_pending_groups)
        summary["pending_items"] = len(_emby_library_notify_pending_item_ids(remaining_pending_groups))
        summary["notifications"] = len(notification_groups)

    notified_records = []
    successful_ids = []
    successful_logical_keys = []
    failed_ids = []
    failed_logical_keys = []
    failed_messages = []
    retry_groups_to_store = {}
    for group in notification_groups:
        group_items = [item for item in (group.get("items") or []) if isinstance(item, dict)]
        group_ids = [
            _emby_library_notify_item_key(item)
            for item in group_items
            if _emby_library_notify_item_key(item)
        ]
        group_logical_keys = _emby_library_notify_logical_keys_for_items(group_items)
        if not group_ids:
            continue
        title = _emby_library_notify_group_title(group)
        content, wx_summary = _format_emby_library_notify_group_message(
            group,
            prefix=str(notify_cfg.get("summary_prefix") or "Emby 新入库"),
            emby_cfg=emby_cfg,
            notify_cfg=notify_cfg,
        )
        ok, send_msg = _app()._wxpusher_send_message(
            wxpusher_cfg,
            content,
            wx_summary,
            config=cfg,
            content_type=2,
        )
        if ok:
            successful_ids.extend(group_ids)
            successful_logical_keys.extend(group_logical_keys)
            notified_records.insert(0, {
                "item_id": ",".join(group_ids[:20]),
                "title": title,
                "notified_at": _app()._format_scheduler_ts(time.time()),
            })
            _app()._append_emby_manage_log([
                _app()._emby_manage_log_line(
                    "INFO",
                    "library_notify",
                    "Emby 入库微信通知成功",
                    title=title,
                    count=len(group_ids),
                )
            ])
        else:
            failed_ids.extend(group_ids)
            failed_logical_keys.extend(group_logical_keys)
            group_key = str(group.get("key") or "").strip()
            if group_key and str(group.get("kind") or "") == "episode_group":
                retry_count = int(group.get("retry_count") or 0) + 1
                if retry_count <= 5:
                    backoff = (60, 300, 900, 1800, 3600)[min(retry_count - 1, 4)]
                    group["retry_count"] = retry_count
                    group["next_retry_at"] = time.time() + backoff
                    retry_groups_to_store[group_key] = group
            failed_messages.append(f"{title}: {send_msg}")
            _app()._append_emby_manage_log([
                _app()._emby_manage_log_line(
                    "ERROR",
                    "library_notify",
                    "Emby 入库微信通知失败",
                    title=title,
                    count=len(group_ids),
                    err=send_msg,
                )
            ])

    with _app()._EMBY_LIBRARY_NOTIFY_STATE_LOCK:
        latest_state = _app()._load_emby_library_notify_state_data()
        for group_key, group in retry_groups_to_store.items():
            remaining_pending_groups[group_key] = group
        successful_set = set(successful_ids)
        failed_set = set(failed_ids)
        failed_logical_set = set(failed_logical_keys)
        summary["notified"] = sum(
            1 for group in notification_groups
            if any(_emby_library_notify_item_key(item) in successful_set for item in (group.get("items") or []))
        )
        summary["notified_items"] = len(successful_ids)
        summary["failed"] = sum(
            1 for group in notification_groups
            if any(_emby_library_notify_item_key(item) in failed_set for item in (group.get("items") or []))
        )
        summary["failed_items"] = len(failed_ids)
        next_seen = []
        next_seen_set = set()
        next_seen_logical = []
        next_seen_logical_set = set()
        latest_seen_ids = [str(v or "").strip() for v in latest_state.get("seen_item_ids") or [] if str(v or "").strip()]
        latest_seen_logical = [str(v or "").strip() for v in latest_state.get("seen_logical_keys") or [] if str(v or "").strip()]
        pending_ids_after = _emby_library_notify_pending_item_ids(remaining_pending_groups)
        pending_logical_after = _emby_library_notify_pending_logical_keys(remaining_pending_groups)
        for raw_id in successful_ids + recent_ids + seen_ids + latest_seen_ids:
            item_id = str(raw_id or "").strip()
            if (
                not item_id
                or item_id in failed_set
                or item_id in pending_ids_after
                or item_id in next_seen_set
            ):
                continue
            next_seen.append(item_id)
            next_seen_set.add(item_id)
        for raw_key in successful_logical_keys + recent_logical_keys + seen_logical_keys + latest_seen_logical:
            logical_key = str(raw_key or "").strip()
            if (
                not logical_key
                or logical_key in failed_logical_set
                or logical_key in pending_logical_after
                or logical_key in next_seen_logical_set
            ):
                continue
            next_seen_logical.append(logical_key)
            next_seen_logical_set.add(logical_key)
        latest_state["initialized"] = True
        latest_state["seen_item_ids"] = next_seen[:3000]
        latest_state["seen_logical_keys"] = next_seen_logical[:3000]
        latest_state["last_seen_date_created"] = str((recent_items[0] or {}).get("DateCreated") or "").strip() if recent_items else str(latest_state.get("last_seen_date_created") or "")
        previous_notified = latest_state.get("last_notified_items") if isinstance(latest_state.get("last_notified_items"), list) else []
        latest_state["last_notified_items"] = (notified_records + previous_notified)[:50]
        latest_state["pending_episode_groups"] = remaining_pending_groups
        _app()._save_emby_library_notify_state_data(latest_state)

    item_titles = [_emby_library_notify_group_title(group) for group in notification_groups[:10]]
    if failed_messages and successful_ids:
        status = "warning"
        message = (
            f"发现 {len(new_items)} 个新入库，已发送 {summary.get('notified', 0)} 条通知"
            f"（覆盖 {len(successful_ids)} 个条目），失败 {summary.get('failed', 0)} 条"
        )
    elif failed_messages:
        status = "error"
        message = f"发现 {len(new_items)} 个新入库，但通知失败：{failed_messages[0]}"
    elif successful_ids:
        status = "success"
        message = (
            f"已发送 {summary.get('notified', 0)} 条入库通知"
            f"（覆盖 {len(successful_ids)} 个条目）"
        )
        if new_items:
            message = f"发现 {len(new_items)} 个新入库，{message}"
    elif new_items or summary.get("pending_items"):
        status = "success" if not fetch_err else "warning"
        message = (
            f"已暂存 {summary.get('pending_items', 0)} 个剧集分集，等待"
            f"{group_delay_seconds} 秒聚合窗口"
        )
        if fetch_err:
            message = f"{message}；{fetch_err}"
    else:
        status = "success" if not fetch_err else "warning"
        message = "未发现新入库条目" + (f"；{fetch_err}" if fetch_err else "")
    return {
        "ok": status != "error",
        "status": status,
        "message": message,
        "summary": summary,
        "items": item_titles,
    }
