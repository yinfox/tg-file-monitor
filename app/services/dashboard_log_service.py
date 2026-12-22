"""Emby manage log rendering, download risk/queue stats, dashboard activity trends, log insights, and log colorization service.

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


from app.log_utils import sanitize_log_text as _sanitize_log_text

_WS_COMPACT_RE = re.compile(r"\s+")
_EMBY_MANAGE_HEADER_RE = re.compile(
    r"^\[(?P<ts>[^\]]+)\]\s+\[(?P<level>[A-Z]+)\]\s+\[EMBY-MANAGE\]\s+(?P<body>.*)$"
)
_EMBY_MANAGE_FIELD_RE = re.compile(r"(^|\s)([A-Za-z_][A-Za-z0-9_]*)=")
_PYTHON_LOG_LINE_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2}(?:[,.]\d{1,6})?)"
    r"\s+-\s+[^-]+?\s+-\s+([A-Z]+)\s+-\s+(.*)$"
)
_URL_HIGHLIGHT_RE = re.compile(r"(https?://[^\s<]+)", re.IGNORECASE)
_ANSI_TO_HTML = {
    "\033[0m": "</span>",
    "\033[90m": '<span style="color: #888;">',
    "\033[91m": '<span style="color: #dc3545;">',
    "\033[92m": '<span style="color: #28a745;">',
    "\033[93m": '<span style="color: #ffc107;">',
    "\033[96m": '<span style="color: #17a2b8;">',
}
_UNSTRUCTURED_COLOR_MAP = {
    "error": "#dc2626",
    "warning": "#d97706",
    "success": "#16a34a",
    "info": "#2563eb",
}


import threading


_EMBY_MANAGE_LOG_LOCK = threading.Lock()


def _app():
    mod = sys.modules.get("app.app")
    if mod is None:
        import app.app as mod
    return mod


def _append_emby_manage_log(lines) -> None:
    try:
        from app.log_utils import sanitize_log_text
    except Exception:
        def sanitize_log_text(text):
            return text
    try:
        os.makedirs(_app().LOG_DIR, exist_ok=True)
        with _EMBY_MANAGE_LOG_LOCK:
            with open(_app().EMBY_MANAGE_LOG_FILE, 'a', encoding='utf-8') as f:
                for line in (lines or []):
                    safe_line = sanitize_log_text(str(line).rstrip('\n'))
                    f.write(safe_line + '\n')
            _app()._trim_business_log_file_if_needed(_app().EMBY_MANAGE_LOG_FILE)
    except Exception:
        pass


def _emby_manage_log_line(level: str, action: str, message: str, **fields) -> str:
    def _clean(value) -> str:
        return _WS_COMPACT_RE.sub(" ", str("" if value is None else value)).strip()

    ts = _app()._format_scheduler_ts(_app().time.time())
    parts = [f"[{ts}]", f"[{str(level or 'INFO').upper()}]", "[EMBY-MANAGE]", _clean(action) or "-"]
    text = _clean(message)
    if text:
        parts.append(text)
    for key, value in fields.items():
        if value in (None, ""):
            continue
        parts.append(f"{key}={_clean(value)}")
    return " ".join(parts)


def _read_emby_manage_log_lines(max_lines: int = 2000, max_bytes: int = _app().LOG_TAIL_MAX_BYTES):
    try:
        if not os.path.exists(_app().EMBY_MANAGE_LOG_FILE):
            return []
        return _app()._tail_file_lines(_app().EMBY_MANAGE_LOG_FILE, max_lines=max_lines, max_bytes=max_bytes)
    except Exception:
        return []


def _emby_manage_log_cache_key(max_lines: int = _app().LOG_TAIL_LINES, max_bytes: int = _app().LOG_TAIL_MAX_BYTES) -> str:
    return _app()._file_log_cache_key(_app().EMBY_MANAGE_LOG_FILE, max_lines=max_lines, max_bytes=max_bytes)


def _format_emby_manage_log_line_for_view(line: str) -> str:
    raw = str(line or "").rstrip("\n")
    if "[EMBY-MANAGE]" not in raw:
        return raw
    match = _EMBY_MANAGE_HEADER_RE.match(raw)
    if not match:
        return raw
    ts_raw = str(match.group("ts") or "").strip()
    level = str(match.group("level") or "INFO").strip().upper()
    body = str(match.group("body") or "").strip()
    if not body:
        ts_display = ts_raw.split(" ", 1)[1] if " " in ts_raw else ts_raw
        return f"[{ts_display}] [{level}] ➜"

    matches = list(_EMBY_MANAGE_FIELD_RE.finditer(body))
    message_part = body
    fields = []
    if matches:
        first_field_pos = matches[0].start(1)
        message_part = body[:first_field_pos].rstrip()
        for idx, m in enumerate(matches):
            key = str(m.group(2) or "").strip()
            value_start = m.end(2) + 1  # skip '='
            value_end = matches[idx + 1].start(1) if idx + 1 < len(matches) else len(body)
            value = body[value_start:value_end].strip()
            if key and value:
                fields.append((key, value))

    action = ""
    message = message_part
    if message_part:
        parts = message_part.split(None, 1)
        action = parts[0]
        message = parts[1].strip() if len(parts) > 1 else ""

    action_label_map = {
        "settings": "Emby 配置",
        "scan": "媒体扫描",
        "gap_fill": "查漏补缺",
        "gap_item": "单项补缺",
        "role_localization": "角色中文化",
        "role_localization_auto": "自动中文化",
        "bulk_delete": "批量删除",
        "delete_item": "条目删除",
        "delete_alternate": "拆分版本删除",
        "delete_auth": "删除认证",
        "delete_request": "删除请求",
        "danmu_auto": "弹幕自动下载",
    }
    label_map = {
        "trigger": "触发方式",
        "mode": "执行模式",
        "title": "标题",
        "subject": "豆瓣ID",
        "item_id": "条目ID",
        "source_id": "源ID",
        "series_id": "剧集ID",
        "season": "季",
        "missing": "缺失数",
        "max_items": "扫描上限",
        "libraries": "媒体库",
        "library": "媒体库",
        "model": "模型",
        "ai_timeout_seconds": "AI超时秒",
        "ai_retry_times": "AI重试次数",
        "timeout_seconds": "超时秒",
        "attempt": "尝试",
        "wait_seconds": "等待秒",
        "english_strategy": "英文策略",
        "prefix_mode": "前缀策略",
        "item_delay_ms": "条目间隔ms",
        "fetched": "已拉取",
        "total": "总数",
        "progress": "进度",
        "updated": "已更新",
        "roles": "角色数",
        "skipped": "跳过数",
        "no_roles": "无角色数",
        "matches": "命中数",
        "candidates": "候选数",
        "overview_candidates": "简介候选数",
        "ai_failed": "AI失败数",
        "write_failed": "写回失败数",
        "douban_roles": "豆瓣命中角色",
        "count": "数量",
        "success": "成功数",
        "errors": "错误",
        "err": "异常",
        "note": "说明",
        "username": "用户名",
        "user_id": "用户ID",
        "token_type": "认证方式",
        "tab": "标签页",
        "name": "名称",
        "event": "事件",
        "source": "来源",
        "type": "类型",
        "action": "动作",
        "samples": "样例",
        "items": "条目数",
        "pending": "待处理",
        "scanned": "扫描数",
        "last_item_titles": "最近条目",
    }
    field_order = [
        "trigger", "mode", "title", "progress", "scanned", "updated", "roles",
        "matches", "candidates", "overview_candidates", "ai_failed", "write_failed",
        "items", "count", "success", "pending", "max_items", "libraries", "library",
        "model", "ai_timeout_seconds", "ai_retry_times", "attempt", "timeout_seconds", "wait_seconds",
        "english_strategy", "prefix_mode", "item_delay_ms",
        "subject", "series_id", "season", "missing", "item_id", "source_id",
        "username", "user_id", "token_type", "tab", "name", "event", "source", "type",
        "samples", "errors", "err", "note", "last_item_titles", "action",
    ]
    order_map = {key: idx for idx, key in enumerate(field_order)}

    def _split_field_value(key: str, value: str) -> list:
        text = str(value or "").strip()
        if not text:
            return []
        if key in ("libraries", "library") and "," in text:
            return [part.strip() for part in text.split(",") if part.strip()]
        if key in ("samples", "titles", "last_item_titles", "errors", "err", "note"):
            if " | " in text:
                return [part.strip() for part in text.split(" | ") if part.strip()]
            if "|" in text:
                return [part.strip() for part in text.split("|") if part.strip()]
        if "；" in text and key in ("errors", "err"):
            return [part.strip() for part in text.split("；") if part.strip()]
        return [text]

    sorted_fields = [
        entry for _, entry in sorted(
            enumerate(fields),
            key=lambda iv: (order_map.get(iv[1][0], 999), iv[0]),
        )
    ]

    ts_display = ts_raw.split(" ", 1)[1] if " " in ts_raw else ts_raw
    action_label = action_label_map.get(action, action)
    headline = message or action_label or action or body
    out_lines = [f"[{ts_display}] [{level}] ➜ {headline}"]
    if action and message:
        if action_label and action_label != action:
            out_lines.append(f"    ↳ 模块: {action_label} ({action})")
        else:
            out_lines.append(f"    ↳ 模块: {action}")
    for key, value in sorted_fields:
        label = label_map.get(key, key)
        chunks = _split_field_value(key, value)
        if not chunks:
            continue
        if len(chunks) == 1:
            out_lines.append(f"    ↳ {label}: {chunks[0]}")
            continue
        out_lines.append(f"    ↳ {label}:")
        display_chunks = chunks[:12]
        for item in display_chunks:
            out_lines.append(f"      · {item}")
        if len(chunks) > len(display_chunks):
            out_lines.append(f"      · ... 其余 {len(chunks) - len(display_chunks)} 项")
    return "\n".join(out_lines)


def _render_emby_manage_log_output(lines: list, empty_text: str = "暂无 Emby 管理日志。") -> str:
    rendered = [_app()._format_emby_manage_log_line_for_view(line) for line in (lines or [])]
    colored = [_app().colorize_log_line(line) for line in rendered]
    return "\n".join(reversed(colored)) if colored else empty_text


def load_download_risk_stats():
    default_stats = {
        "blocked_total": 0,
        "reasons": {},
        "last_blocked_reason": "",
        "last_blocked_at": ""
    }
    try:
        if not os.path.exists(_app().DOWNLOAD_RISK_STATS_FILE):
            return default_stats
        with open(_app().DOWNLOAD_RISK_STATS_FILE, 'r', encoding='utf-8') as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return default_stats
        merged = default_stats.copy()
        merged.update(data)
        if not isinstance(merged.get('reasons'), dict):
            merged['reasons'] = {}
        return merged
    except Exception:
        return default_stats


def _download_risk_block_is_recent(stats: dict, window_minutes: int, now_ts: Optional[float] = None) -> bool:
    """Return whether the last risk-control block is still inside the alert window."""
    try:
        effective_window = int(window_minutes or 0)
    except (TypeError, ValueError):
        effective_window = 0
    if effective_window <= 0:
        effective_window = 5
    effective_window = min(effective_window, 1440)

    raw_blocked_at = (stats or {}).get("last_blocked_at")
    if raw_blocked_at is None or raw_blocked_at == "":
        return False

    blocked_ts = None
    try:
        blocked_ts = float(raw_blocked_at)
        if blocked_ts > 10_000_000_000:
            blocked_ts /= 1000
    except (TypeError, ValueError):
        blocked_text = str(raw_blocked_at).strip()
        try:
            parsed_at = datetime.datetime.fromisoformat(blocked_text.replace("Z", "+00:00"))
            blocked_ts = parsed_at.timestamp()
        except (TypeError, ValueError, OverflowError, OSError):
            return False

    try:
        current_ts = _app().time.time() if now_ts is None else float(now_ts)
        age_seconds = current_ts - float(blocked_ts)
    except (TypeError, ValueError, OverflowError):
        return False
    return 0 <= age_seconds <= effective_window * 60


def load_download_queue_stats():
    default_stats = {
        "queue_size": 0,
        "maxsize": 0,
        "queued_total": 0,
        "dropped_total": 0,
        "last_queued_at": "",
        "last_dropped_at": "",
        "last_drop_reason": "",
        "last_alert_at": "",
        "config_concurrency": 0,
        "effective_concurrency": 0,
        "throttle_active": False,
        "throttle_target_concurrency": 0,
        "throttle_threshold": 0,
        "throttle_recover_threshold": 0,
        "last_throttle_at": "",
        "last_throttle_reason": "",
        "updated_at": ""
    }
    try:
        if not os.path.exists(_app().DOWNLOAD_QUEUE_STATS_FILE):
            return default_stats
        with open(_app().DOWNLOAD_QUEUE_STATS_FILE, 'r', encoding='utf-8') as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return default_stats
        merged = default_stats.copy()
        merged.update(data)
        return merged
    except Exception:
        return default_stats


def clear_download_risk_stats():
    try:
        data = {
            "blocked_total": 0,
            "reasons": {},
            "last_blocked_reason": "",
            "last_blocked_at": ""
        }
        os.makedirs(_app().CONFIG_DIR, exist_ok=True)
        with open(_app().DOWNLOAD_RISK_STATS_FILE, 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        return True
    except Exception:
        return False


def _truncate_text(value: str, max_len: int = 120) -> str:
    if not value:
        return ""
    if len(value) <= max_len:
        return value
    if max_len <= 3:
        return value[:max_len]
    return value[: max_len - 3] + "..."


_ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")


def _parse_log_line(line: str) -> Tuple[str, str, str]:
    """Parse bracketed or Python logging lines into (timestamp, level, message)."""
    if not line:
        return "", "", ""
    raw = _app()._ANSI_ESCAPE_RE.sub("", str(line)).strip()
    if raw.startswith("ERROR: "):
        raw = raw[len("ERROR: "):].strip()
    ts = ""
    level = ""
    msg = raw
    if raw.startswith("[") and "]" in raw:
        first = raw.find("]")
        ts = raw[1:first]
        rest = raw[first + 1:].strip()
        if rest.startswith("[") and "]" in rest:
            second = rest.find("]")
            level = rest[1:second]
            msg = rest[second + 1:].strip()
        else:
            msg = rest
    else:
        python_log = _PYTHON_LOG_LINE_RE.match(raw)
        if python_log:
            ts = python_log.group(1)
            level = python_log.group(2)
            msg = python_log.group(3).strip()
    return ts, level, msg


def _log_activity_timestamps(log_lines, *, max_scan: int = 4000) -> list:
    if not log_lines:
        return []
    try:
        scan_limit = max(1, int(max_scan or 4000))
    except (TypeError, ValueError):
        scan_limit = 4000
    lines = list(log_lines)
    scan = lines[-scan_limit:]
    timestamps = []
    for item in scan:
        raw = str(item or "").strip()
        if not raw:
            continue
        ts_text, _level, _message = _app()._parse_log_line(raw)
        parsed = _app()._parse_log_ts(ts_text)
        if parsed is not None:
            timestamps.append(parsed)
    return timestamps


def _telegram_forward_activity_timestamps(log_lines, *, max_scan: int = 4000) -> list:
    """Return timestamps for successful monitored-message forwards only.

    New structured log lines carry the source channel/message IDs, allowing a
    single monitored message forwarded to several targets to count once.
    Legacy success lines remain countable as individual deliveries.
    """
    if not log_lines:
        return []
    try:
        scan_limit = max(1, int(max_scan or 4000))
    except (TypeError, ValueError):
        scan_limit = 4000
    scan = list(log_lines)[-scan_limit:]
    timestamps = []
    seen_messages = set()
    for item in scan:
        raw = str(item or "").strip()
        if not raw:
            continue
        ts_text, _level, message = _app()._parse_log_line(raw)
        if "成功发送/转发消息" not in message:
            continue
        parsed = _app()._parse_log_ts(ts_text)
        if parsed is None:
            continue
        source_match = re.search(r"\bch=(-?\d+)\s+msg=(\d+)\b", message)
        if source_match:
            source_key = (source_match.group(1), source_match.group(2))
            if source_key in seen_messages:
                continue
            seen_messages.add(source_key)
        timestamps.append(parsed)
    return timestamps


def _bot_message_activity_timestamps(log_lines, *, max_scan: int = 4000) -> list:
    """Return timestamps for user messages actually handled by the Bot."""
    if not log_lines:
        return []
    try:
        scan_limit = max(1, int(max_scan or 4000))
    except (TypeError, ValueError):
        scan_limit = 4000
    scan = list(log_lines)[-scan_limit:]
    has_structured_messages = any("Bot处理消息" in str(item or "") for item in scan)
    timestamps = []
    seen_messages = set()
    for item in scan:
        raw = str(item or "").strip()
        if not raw:
            continue
        ts_text, _level, message = _app()._parse_log_line(raw)
        structured = re.search(r"\bBot处理消息\s+sender=(-?\d+)\s+msg=(\d+)\b", message)
        legacy_url = (not has_structured_messages) and "received url from " in message.lower()
        if not structured and not legacy_url:
            continue
        parsed = _app()._parse_log_ts(ts_text)
        if parsed is None:
            continue
        if structured:
            message_key = (structured.group(1), structured.group(2))
            if message_key in seen_messages:
                continue
            seen_messages.add(message_key)
        timestamps.append(parsed)
    return timestamps


def _drama_run_activity_timestamps(log_lines, *, max_scan: int = 4000) -> list:
    """Return one timestamp per completed drama scheduler run."""
    if not log_lines:
        return []
    try:
        scan_limit = max(1, int(max_scan or 4000))
    except (TypeError, ValueError):
        scan_limit = 4000
    timestamps = []
    for item in list(log_lines)[-scan_limit:]:
        raw = str(item or "").strip()
        if not raw:
            continue
        ts_text, _level, message = _app()._parse_log_line(raw)
        normalized = str(message or "").strip().lower()
        if not (
            "执行结束" in normalized
            or "自动执行成功" in normalized
            or "自动执行失败" in normalized
            or "调度执行失败" in normalized
        ):
            continue
        parsed = _app()._parse_log_ts(ts_text)
        if parsed is not None:
            timestamps.append(parsed)
    return timestamps


def _monotone_cubic_paths(coords, *, width: int, height: int) -> tuple[str, str]:
    """Fritsch-Carlson 单调三次贝塞尔平滑路径，杜绝折线锯齿与过冲穿底。"""
    n = len(coords)
    if n < 2:
        return "", ""
    xs = [p[0] for p in coords]
    ys = [p[1] for p in coords]
    y_min = min(ys)
    y_max = max(ys)
    if n == 2:
        d = f"M{xs[0]:.2f},{ys[0]:.2f} L{xs[1]:.2f},{ys[1]:.2f}"
        area = f"M0,{height} L{xs[0]:.2f},{ys[0]:.2f} L{xs[1]:.2f},{ys[1]:.2f} L{width},{height} Z"
        return d, area
    deltas = []
    hs = []
    for i in range(n - 1):
        h = max(1e-6, xs[i + 1] - xs[i])
        hs.append(h)
        deltas.append((ys[i + 1] - ys[i]) / h)
    m = [0.0] * n
    m[0] = deltas[0]
    m[-1] = deltas[-1]
    for i in range(1, n - 1):
        if deltas[i - 1] * deltas[i] <= 0.0:
            m[i] = 0.0
        else:
            w1 = 2.0 * hs[i] + hs[i - 1]
            w2 = hs[i] + 2.0 * hs[i - 1]
            m[i] = (w1 + w2) / (w1 / deltas[i - 1] + w2 / deltas[i])
    for i in range(n - 1):
        if abs(deltas[i]) < 1e-9:
            m[i] = 0.0
            m[i + 1] = 0.0
        else:
            a = m[i] / deltas[i]
            b = m[i + 1] / deltas[i]
            sq = a * a + b * b
            if sq > 9.0:
                tau = 3.0 / (sq ** 0.5)
                m[i] = tau * a * deltas[i]
                m[i + 1] = tau * b * deltas[i]
    cmds = [f"M{xs[0]:.2f},{ys[0]:.2f}"]
    for i in range(n - 1):
        h3 = hs[i] / 3.0
        c1x = xs[i] + h3
        c1y = max(y_min, min(y_max, ys[i] + m[i] * h3))
        c2x = xs[i + 1] - h3
        c2y = max(y_min, min(y_max, ys[i + 1] - m[i + 1] * h3))
        cmds.append(f"C{c1x:.2f},{c1y:.2f} {c2x:.2f},{c2y:.2f} {xs[i + 1]:.2f},{ys[i + 1]:.2f}")
    smooth = " ".join(cmds)
    area = f"M0,{height} L{xs[0]:.2f},{ys[0]:.2f} " + " ".join(cmds[1:]) + f" L{width},{height} Z"
    return smooth, area


def _activity_series_geometry(values, *, width: int, height: int) -> dict:
    clean_values = [max(0, int(value or 0)) for value in (values or [])]
    if not clean_values:
        clean_values = [0, 0]
    if len(clean_values) == 1:
        clean_values.append(clean_values[0])
    top = 4.0 if height <= 50 else 8.0
    bottom = float(height - (3 if height <= 50 else 8))
    usable_height = max(1.0, bottom - top)
    maximum = max(clean_values) if clean_values else 0
    x_step = float(width) / max(1, len(clean_values) - 1)
    coords = []
    points = []
    peak_idx = -1
    for index, value in enumerate(clean_values):
        ratio = (float(value) / maximum) if maximum > 0 else 0.0
        x = x_step * index
        y = bottom - ratio * usable_height
        coords.append((x, y))
        points.append(f"{x:.2f},{y:.2f}")
        if maximum > 0 and value == maximum and peak_idx < 0:
            peak_idx = index
    smooth_path, smooth_area_path = _monotone_cubic_paths(coords, width=width, height=height)
    result = {
        "points": " ".join(points),
        "area_points": f"0,{height} {' '.join(points)} {width},{height}",
        "smooth_path": smooth_path,
        "smooth_area_path": smooth_area_path,
    }
    if peak_idx >= 0:
        result["peak_x"] = f"{coords[peak_idx][0]:.2f}"
        result["peak_y"] = f"{coords[peak_idx][1]:.2f}"
    return result


def _format_bucket_label(ts: float, bucket_seconds: float) -> str:
    fmt = "%H:%M:%S" if bucket_seconds < 60 else "%H:%M"
    return datetime.datetime.fromtimestamp(ts).strftime(fmt)


def _build_activity_series(
    timestamps,
    *,
    start_ts: float,
    end_ts: float,
    bucket_count: int = 12,
    width: int = 280,
    height: int = 44,
) -> dict:
    try:
        bucket_count = int(bucket_count or 12)
    except (TypeError, ValueError):
        bucket_count = 12
    bucket_count = max(2, min(bucket_count, 48))
    start_ts = float(start_ts)
    end_ts = max(start_ts + 1.0, float(end_ts))
    bucket_seconds = (end_ts - start_ts) / bucket_count
    values = [0] * bucket_count
    for raw_ts in timestamps or []:
        try:
            item_ts = float(raw_ts)
        except Exception:
            continue
        if item_ts < start_ts or item_ts > end_ts:
            continue
        index = min(bucket_count - 1, int((item_ts - start_ts) / bucket_seconds))
        values[index] += 1
    peak = max(values) if values else 0
    bars = []
    for index, value in enumerate(values):
        slot_ts = start_ts + index * bucket_seconds
        bars.append({
            "t": _format_bucket_label(slot_ts, bucket_seconds),
            "v": value,
            "h": max(14, round(value / peak * 100)) if (peak > 0 and value > 0) else 0,
            "p": bool(peak > 0 and value == peak),
        })
    geometry = _app()._activity_series_geometry(values, width=width, height=height)
    axis_fmt = "%H:%M" if (end_ts - start_ts) <= 36 * 3600 else "%m-%d"
    return {
        "values": values,
        "total": sum(values),
        "peak": peak,
        "has_data": any(values),
        "bucket_seconds": bucket_seconds,
        "bars": bars,
        "start_label": datetime.datetime.fromtimestamp(start_ts).strftime(axis_fmt),
        "end_label": datetime.datetime.fromtimestamp(end_ts).strftime(axis_fmt),
        **geometry,
    }


def _build_dashboard_activity_trends(
    sources: dict,
    *,
    window_seconds: Optional[int],
    now_ts: Optional[float] = None,
    bucket_count: int = 12,
) -> dict:
    try:
        bucket_count = int(bucket_count or 12)
    except (TypeError, ValueError):
        bucket_count = 12
    bucket_count = max(2, min(bucket_count, 48))
    end_ts = float(now_ts if now_ts is not None else _app().time.time())
    timestamp_sources = {}
    for name, lines in (sources or {}).items():
        source_name = str(name)
        if source_name == "telegram":
            extractor = _app()._telegram_forward_activity_timestamps
        elif source_name == "bot":
            extractor = _app()._bot_message_activity_timestamps
        elif source_name == "drama":
            extractor = _app()._drama_run_activity_timestamps
        else:
            extractor = _app()._log_activity_timestamps
        timestamp_sources[source_name] = extractor(lines)
    if window_seconds is not None and int(window_seconds) > 0:
        span_seconds = max(60, int(window_seconds))
        start_ts = end_ts - span_seconds
        minutes = max(1, int(round(span_seconds / 60)))
        window_label = f"近 {minutes} 分钟"
    else:
        all_timestamps = [
            ts
            for timestamps in timestamp_sources.values()
            for ts in timestamps
            if ts <= end_ts
        ]
        start_ts = min(all_timestamps) if all_timestamps else end_ts - 3600
        if end_ts - start_ts < 60:
            start_ts = end_ts - 60
        window_label = "全部已载日志"

    result = {}
    combined_values = [0] * max(2, bucket_count)
    for name, timestamps in timestamp_sources.items():
        series = _app()._build_activity_series(
            timestamps,
            start_ts=start_ts,
            end_ts=end_ts,
            bucket_count=bucket_count,
        )
        result[name] = series
        combined_values = [
            left + right
            for left, right in zip(combined_values, series.get("values") or [])
        ]

    combined_geometry = _app()._activity_series_geometry(combined_values, width=330, height=90)
    combined_axis_fmt = "%H:%M" if (end_ts - start_ts) <= 36 * 3600 else "%m-%d"
    result["combined"] = {
        "values": combined_values,
        "total": sum(combined_values),
        "peak": max(combined_values) if combined_values else 0,
        "has_data": any(combined_values),
        "start_label": datetime.datetime.fromtimestamp(start_ts).strftime(combined_axis_fmt),
        "end_label": datetime.datetime.fromtimestamp(end_ts).strftime(combined_axis_fmt),
        **combined_geometry,
    }
    result["window_label"] = window_label
    result["start_ts"] = start_ts
    result["end_ts"] = end_ts
    drama_timestamps = timestamp_sources.get("drama")
    if drama_timestamps is not None:
        drama_span_seconds = max(24 * 60 * 60, int(end_ts - start_ts))
        drama_series = _app()._build_activity_series(
            drama_timestamps,
            start_ts=end_ts - drama_span_seconds,
            end_ts=end_ts,
            bucket_count=bucket_count,
        )
        drama_hours = max(1, int(round(drama_span_seconds / 3600)))
        drama_series["window_label"] = f"近 {drama_hours} 小时"
        result["drama"] = drama_series
    return result


def _get_last_log_summary(log_buffer) -> dict:
    last_line = ""
    if log_buffer:
        for item in reversed(log_buffer):
            if isinstance(item, str) and item.strip():
                last_line = item.strip()
                break
    ts, level, msg = _app()._parse_log_line(last_line)
    return {
        "ts": ts,
        "level": level,
        "message": _app()._truncate_text(msg, 120),
    }


def _format_duration(seconds: Optional[float]) -> str:
    if seconds is None:
        return "-"
    try:
        seconds = int(seconds)
    except Exception:
        return "-"
    if seconds < 0:
        seconds = 0
    days, rem = divmod(seconds, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, secs = divmod(rem, 60)
    parts = []
    if days:
        parts.append(f"{days}d")
    if hours or parts:
        parts.append(f"{hours}h")
    if minutes or parts:
        parts.append(f"{minutes}m")
    parts.append(f"{secs}s")
    return " ".join(parts)


def _parse_log_ts(ts_str: str) -> Optional[float]:
    if not ts_str:
        return None
    normalized = str(ts_str).strip().replace(",", ".")
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            dt = datetime.datetime.strptime(normalized, fmt)
            return dt.timestamp()
        except Exception:
            continue
    return None


def _is_within_window(ts_str: str, now_ts: float, window_seconds: int) -> bool:
    if window_seconds <= 0:
        return True
    parsed = _app()._parse_log_ts(ts_str)
    if parsed is None:
        return False
    delta = now_ts - parsed
    return 0 <= delta <= window_seconds


def _get_process_info(manager: ProcessManager) -> dict:
    pid = None
    uptime = "-"
    if manager.process and manager.process.poll() is None:
        try:
            pid = manager.process.pid
        except Exception:
            pid = None
        if manager.start_time:
            uptime = _app()._format_duration(_app().time.time() - manager.start_time)
    return {
        "pid": pid,
        "uptime": uptime,
    }


def _is_error_log(ts: str, level: str, msg: str, raw: str) -> bool:
    if not raw:
        return False
    parsed_level = str(level or "").strip().upper()
    if parsed_level:
        if parsed_level in ("ERROR", "CRITICAL", "FATAL"):
            return True
        # ProcessManager prefixes stderr lines with "ERROR:", while Python's
        # logger payload may explicitly say INFO/WARNING.  Once an inner level
        # is parsed, do not let that transport prefix turn healthy logs red.
        if parsed_level in ("DEBUG", "INFO", "WARNING", "WARN"):
            return False
    lower = str(raw or "").lower()
    if lower.startswith("error:") or "[error]" in lower or " error" in lower or "exception" in lower:
        return True
    if "失败" in str(msg or raw) or "错误" in str(msg or raw) or "异常" in str(msg or raw):
        return True
    return False


def _find_last_log_match(
    log_buffer,
    *,
    keywords=None,
    predicate=None,
    max_scan: int = 200,
    within_seconds: Optional[int] = None,
    now_ts: Optional[float] = None,
) -> dict:
    if not log_buffer:
        return {"ts": "", "level": "", "message": ""}
    scan = log_buffer[-max_scan:] if len(log_buffer) > max_scan else log_buffer
    keyword_list = [str(k).lower() for k in (keywords or []) if k]
    if within_seconds is not None and now_ts is None:
        now_ts = _app().time.time()
    for item in reversed(scan):
        raw = str(item).strip()
        if not raw:
            continue
        ts, level, msg = _app()._parse_log_line(raw)
        if within_seconds is not None:
            if not _app()._is_within_window(ts, float(now_ts), int(within_seconds)):
                continue
        if predicate:
            if predicate(ts, level, msg, raw):
                return {"ts": ts, "level": level, "message": _app()._truncate_text(msg, 120)}
        elif keyword_list:
            hay = f"{msg}\n{raw}".lower()
            if any(k in hay for k in keyword_list):
                return {"ts": ts, "level": level, "message": _app()._truncate_text(msg, 120)}
    return {"ts": "", "level": "", "message": ""}


def _count_log_matches(
    log_buffer,
    *,
    predicate=None,
    max_scan: int = 200,
    within_seconds: Optional[int] = None,
    now_ts: Optional[float] = None,
) -> int:
    if not log_buffer or not predicate:
        return 0
    count = 0
    scan = log_buffer[-max_scan:] if len(log_buffer) > max_scan else log_buffer
    if within_seconds is not None and now_ts is None:
        now_ts = _app().time.time()
    for item in scan:
        raw = str(item).strip()
        if not raw:
            continue
        ts, level, msg = _app()._parse_log_line(raw)
        if within_seconds is not None:
            if not _app()._is_within_window(ts, float(now_ts), int(within_seconds)):
                continue
        if predicate(ts, level, msg, raw):
            count += 1
    return count


def _build_log_insights(log_buffer, *, window_seconds: Optional[int] = None) -> dict:
    now_ts = _app().time.time() if window_seconds is not None else None
    return {
        "last_activity": _app()._get_last_log_summary(log_buffer),
        "last_error": _app()._find_last_log_match(
            log_buffer,
            predicate=_app()._is_error_log,
            within_seconds=window_seconds,
            now_ts=now_ts,
        ),
        "error_count": _app()._count_log_matches(
            log_buffer,
            predicate=_app()._is_error_log,
            within_seconds=window_seconds,
            now_ts=now_ts,
        ),
        "last_download": _app()._find_last_log_match(
            log_buffer,
            keywords=["下载", "download"],
            within_seconds=window_seconds,
            now_ts=now_ts,
        ),
        "last_transcode": _app()._find_last_log_match(
            log_buffer,
            keywords=["转码", "transcode", "remux"],
            within_seconds=window_seconds,
            now_ts=now_ts,
        ),
        "last_upload": _app()._find_last_log_match(
            log_buffer,
            keywords=["上传", "upload"],
            within_seconds=window_seconds,
            now_ts=now_ts,
        ),
        "last_message": _app()._find_last_log_match(
            log_buffer,
            keywords=["received url", "收到链接", "链接", "url"],
            within_seconds=window_seconds,
            now_ts=now_ts,
        ),
    }


def _load_message_queue_size() -> int:
    try:
        if not os.path.exists(_app().MESSAGE_QUEUE_FILE):
            return 0
        with open(_app().MESSAGE_QUEUE_FILE, "r", encoding="utf-8") as f:
            content = f.read().strip()
        if not content:
            return 0
        data = json.loads(content)
        if isinstance(data, list):
            return len(data)
        return 0
    except Exception:
        return 0

# 结构化日志行：2026-10-28 18:34:42,442 [INFO] [PlayProxy] 消息...
_LOG_STRUCTURED_RE = re.compile(
    r"^(?P<date>\d{4}-\d{2}-\d{2})[ T](?P<time>\d{2}:\d{2}:\d{2})(?:[,.]\d+)?"
    r"\s*\[(?P<level>[A-Z]+)\]\s*(?P<rest>.*)$"
)
_LOG_MODULE_RE = re.compile(r"^\s*(?:\[(?P<mod>[A-Za-z0-9_\-一-鿿]+)\])\s*(?P<msg>.*)$")
_LOG_LEVEL_CLASS = {
    "DEBUG": "debug", "INFO": "info", "SUCCESS": "success",
    "WARNING": "warning", "WARN": "warning", "ERROR": "error", "CRITICAL": "error",
}


def colorize_log_line(line):
    """日志行着色 + 结构化排版（时间/等级徽章/模块标签分层）+ 敏感凭证脱敏。

    - 带 ANSI 的行：转义为等价 HTML 颜色（旧路径）
    - 纯文本行：识别 `日期 时间 [等级] [模块] 消息` 结构，输出分层 HTML；
      关键词着色：直链/秒传/成功 → 绿；失败/异常 → 红；警告/回退 → 橙
    """
    line = _sanitize_log_text(line)
    has_ansi = '\x1b[' in line

    # Step 1: ANSI 码先换占位符
    markers = {}
    if has_ansi:
        for ansi_code, html_tag in _ANSI_TO_HTML.items():
            if ansi_code in line:
                marker = f"___ANSI_{uuid.uuid4().hex}___"
                markers[marker] = html_tag
                line = line.replace(ansi_code, marker)

    # Step 2: 结构化解析（仅无 ANSI 的纯文本行；转义前抓结构，消息段之后再转义）
    struct = None
    if not has_ansi:
        m = _app()._LOG_STRUCTURED_RE.match(line)
        if m:
            rest = m.group("rest")
            module = ""
            mm = _app()._LOG_MODULE_RE.match(rest)
            if mm:
                module = mm.group("mod")
                rest = mm.group("msg")
            struct = {
                "time": m.group("time"),
                "level": m.group("level"),
                "module": module,
                "msg": rest,
            }

    # Step 3: HTML 转义
    if struct:
        msg = html.escape(struct["msg"])
    else:
        line = html.escape(line)
        msg = line

    # Step 4: 还回 ANSI 颜色标记
    for marker, html_tag in markers.items():
        msg = msg.replace(marker, html_tag)

    # Step 5: URL 高亮
    if "http://" in msg or "https://" in msg or "HTTP://" in msg or "HTTPS://" in msg:
        try:
            msg = _URL_HIGHLIGHT_RE.sub(r'<span class="log-url">\1</span>', msg)
        except Exception:
            pass

    # Step 6: 关键词着色（仅无 ANSI；作用于消息段）
    level_cls = ""
    if struct:
        level_cls = _app()._LOG_LEVEL_CLASS.get(struct["level"], "")
    msg_cls = level_cls or "plain"
    if not has_ansi and not markers:
        if ("[ERROR]" in msg or "ERROR:" in msg or "失败:" in msg or "失败。" in msg
                or "Traceback" in msg or "HTTPConnectionPool" in msg or "Exception" in msg):
            msg_cls = "error"
        elif ("[WARNING]" in msg or "[WARN]" in msg or "警告" in msg
                or "warning" in msg or "回退" in msg or "超时" in msg):
            msg_cls = "warning"
        elif ("[SUCCESS]" in msg or "成功" in msg or "已启动" in msg
                or "直链" in msg or "秒传" in msg):
            msg_cls = "success"
        elif level_cls:
            msg_cls = level_cls
        if struct:
            level_cls = msg_cls

    if not struct:
        # 非结构化行：保持整块着色（兼容旧行为）
        if not has_ansi and msg_cls in _UNSTRUCTURED_COLOR_MAP:
            return f'<span style="color:{_UNSTRUCTURED_COLOR_MAP[msg_cls]};font-weight:700;">{msg}</span>'
        return msg

    # 结构化输出：时间(淡化) + 等级徽章 + 模块标签 + 消息
    parts = [f'<span class="log-ts">{html.escape(struct["time"])}</span>']
    lv = struct["level"] or "INFO"
    parts.append(f'<span class="log-lv log-lv-{level_cls or "info"}">{html.escape(lv)}</span>')
    if struct["module"]:
        parts.append(f'<span class="log-mod">{html.escape(struct["module"])}</span>')
    parts.append(f'<span class="log-msg log-msg-{level_cls or "plain"}">{msg}</span>')
    return f'<span class="log-line log-line-{level_cls or "plain"}">' + ''.join(parts) + '</span>'


__all__ = [
    "_ANSI_ESCAPE_RE",
    "_LOG_LEVEL_CLASS",
    "_LOG_MODULE_RE",
    "_LOG_STRUCTURED_RE",
    "_activity_series_geometry",
    "_append_emby_manage_log",
    "_bot_message_activity_timestamps",
    "_build_activity_series",
    "_build_dashboard_activity_trends",
    "_build_log_insights",
    "_count_log_matches",
    "_download_risk_block_is_recent",
    "_drama_run_activity_timestamps",
    "_emby_manage_log_cache_key",
    "_emby_manage_log_line",
    "_find_last_log_match",
    "_format_duration",
    "_format_emby_manage_log_line_for_view",
    "_get_last_log_summary",
    "_get_process_info",
    "_is_error_log",
    "_is_within_window",
    "_load_message_queue_size",
    "_log_activity_timestamps",
    "_parse_log_line",
    "_parse_log_ts",
    "_read_emby_manage_log_lines",
    "_render_emby_manage_log_output",
    "_telegram_forward_activity_timestamps",
    "_truncate_text",
    "clear_download_risk_stats",
    "colorize_log_line",
    "load_download_queue_stats",
    "load_download_risk_stats",
]
