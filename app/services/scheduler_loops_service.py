"""Background scheduler loop implementations for drama calendar, Emby gap-fill, role localization, and library notify.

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


def _drama_scheduler_loop():
    next_run_ts = 0.0
    last_signature = None

    while not _app()._DRAMA_SCHEDULER_STOP_EVENT.is_set():
        config = _app().load_config()
        cfg = config.get('drama_calendar', {}) if isinstance(config, dict) else {}
        enabled = bool(cfg.get('auto_sync_enabled', False))
        try:
            interval_minutes = int(cfg.get('auto_sync_interval_minutes', 60) or 60)
        except Exception:
            interval_minutes = 60
        interval_minutes = max(1, interval_minutes)
        cron_expr = _app()._normalize_cron_expr(str(cfg.get('auto_sync_cron_expr', '') or ''))
        use_cron = bool(cron_expr)

        signature = (
            enabled,
            interval_minutes,
            cron_expr,
            _app()._drama_sources_csv(cfg.get('source', 'calendar')),
            str(cfg.get('home_url') or '').strip(),
            str(cfg.get('post_url') or '').strip(),
            str(cfg.get('calendar_categories') or '').strip(),
            str(cfg.get('calendar_regions') or '').strip(),
            str(cfg.get('calendar_air_statuses') or '').strip(),
            str(cfg.get('mp_ranking_categories') or '').strip(),
            str(cfg.get('mp_ranking_regions') or '').strip(),
            str(cfg.get('mp_ranking_air_statuses') or '').strip(),
            _app()._drama_cfg_int(cfg, 'mp_ranking_min_year', 0, min_value=0),
            _app()._drama_cfg_int(cfg, 'mp_ranking_ended_grace_days', 14, min_value=0),
            _app()._drama_cfg_int(cfg, 'remove_finished_after_days', -1),
            _app()._drama_cfg_int(cfg, 'stale_finished_days', 14, min_value=0),
            _app()._drama_cfg_int(cfg, 'movie_finish_after_days', 14, min_value=0),
        )

        if signature != last_signature:
            prev_signature = last_signature
            last_signature = signature
            if not enabled:
                next_run_ts = 0.0
            elif use_cron:
                if _app()._cron_expr_valid(cron_expr):
                    next_run_ts = _app()._next_run_by_cron(cron_expr, _app().time.time())
                else:
                    next_run_ts = 0.0
            else:
                prev_enabled = bool(prev_signature[0]) if prev_signature is not None else False
                prev_interval = prev_signature[1] if prev_signature is not None else None
                now_ts = _app().time.time()
                if prev_signature is None or not prev_enabled or interval_minutes != prev_interval or next_run_ts <= 0:
                    next_run_ts = now_ts + 5
                else:
                    next_run_ts = min(next_run_ts, now_ts + interval_minutes * 60)

        if not enabled:
            _app()._set_drama_scheduler_state(enabled=False, running=False, next_run_at='未启用', schedule_mode='interval')
            _app()._DRAMA_SCHEDULER_STOP_EVENT.wait(2)
            continue

        if use_cron and not _app()._cron_expr_valid(cron_expr):
            _app()._set_drama_scheduler_state(
                enabled=True,
                running=False,
                schedule_mode='cron',
                last_status='error',
                last_message=f'Cron 表达式无效: {cron_expr}',
                next_run_at='Cron 表达式无效',
            )
            _app()._DRAMA_SCHEDULER_STOP_EVENT.wait(5)
            continue

        now = _app().time.time()
        if next_run_ts <= 0:
            if use_cron:
                next_run_ts = _app()._next_run_by_cron(cron_expr, now)
            else:
                next_run_ts = now + 5

        if now < next_run_ts:
            _app()._set_drama_scheduler_state(
                enabled=True,
                running=False,
                schedule_mode=('cron' if use_cron else 'interval'),
                next_run_at=_app()._format_scheduler_ts(next_run_ts),
            )
            _app()._DRAMA_SCHEDULER_STOP_EVENT.wait(min(5, max(1, int(next_run_ts - now))))
            continue

        _app()._set_drama_scheduler_state(enabled=True, running=True)
        try:
            ok, out, err = _app()._run_drama_calendar_update(cfg, dry_run=False, trigger='scheduler')
            output_lines = [ln for ln in (out or '').splitlines() if ln.strip()]
            err_lines = [ln for ln in (err or '').splitlines() if ln.strip()]
            summary_items = _app()._build_drama_summary_items(output_lines, err_lines, ok=ok, dry_run=False)
            prune_items = []
            prune_count = 0
            prune_mode = ''
            prune_status = ''
            prune_message = ''
            prune_at = ''
            if ok:
                summary = _app()._summarize_drama_output_lines(output_lines, prefer_write=True, max_parts=4) or '自动执行成功'
                status = 'success'
                prune_info = _app()._prune_tv_filters_finished_titles(cfg, trigger='scheduler')
                removed_auto = int(prune_info.get('removed') or 0)
                prune_items = prune_info.get('items') or []
                prune_count = removed_auto
                prune_status = prune_info.get('status') or ''
                prune_message = prune_info.get('message') or ''
                if prune_status == 'skipped':
                    prune_mode = 'skipped'
                else:
                    prune_mode = 'apply'
                    prune_at = _app()._format_scheduler_ts(_app().time.time())
                if removed_auto > 0:
                    prune_text = f"自动清理 {removed_auto}"
                    current_removed = summary_items.get('removed') if isinstance(summary_items, dict) else ''
                    if current_removed and current_removed != '无':
                        summary_items['removed'] = f"{current_removed} / {prune_text}"
                    else:
                        summary_items['removed'] = prune_text
                    summary = f"{summary} / {prune_text}"
                # 角标只在调度时刷新（页面接口已改纯缓存读）：跑完一轮全量重查 Emby 入库状态
                try:
                    _app()._queue_emby_badge_refresh_all(force=True)
                except Exception:
                    pass
            elif (err or '').strip() == _app().DRAMA_RUN_BUSY_MESSAGE:
                summary = '已有任务在运行，已跳过本次自动调度'
                status = 'success'
                summary_items = {'extract': '', 'removed': '', 'result': '已有任务运行，已跳过'}
            else:
                summary_out = ' | '.join(output_lines[:3]) if output_lines else ''
                summary_err = ' | '.join(err_lines[:3]) if err_lines else '未知错误'
                summary = (summary_out + ' ' + summary_err).strip()
                status = 'error'
        except Exception as exc:
            # 收尾段异常不能杀死线程：否则 running 卡 True，页面每次打开都会重启线程并立即再跑一轮。
            ts = _app().time.strftime('%Y-%m-%d %H:%M:%S')
            _app()._append_drama_calendar_log([
                f'[{ts}] [ERROR] [DRAMA] 调度收尾异常: {exc}',
            ])
            summary = f'调度收尾异常: {exc}'
            status = 'error'
            summary_items = {'extract': '', 'removed': '', 'result': '收尾异常'}
            prune_items = []
            prune_count = 0
            prune_mode = ''
            prune_status = ''
            prune_message = str(exc)
            prune_at = ''

        if use_cron:
            next_run_ts = _app()._next_run_by_cron(cron_expr, _app().time.time())
        else:
            next_run_ts = _app().time.time() + interval_minutes * 60
        _app()._set_drama_scheduler_state(
            enabled=True,
            running=False,
            last_run_at=_app()._format_scheduler_ts(_app().time.time()),
            last_status=status,
            last_message=summary,
            last_summary=summary_items,
            last_prune_items=prune_items,
            last_prune_count=prune_count,
            last_prune_mode=prune_mode,
            last_prune_status=prune_status,
            last_prune_message=prune_message,
            last_prune_at=prune_at,
            schedule_mode=('cron' if use_cron else 'interval'),
            next_run_at=_app()._format_scheduler_ts(next_run_ts),
        )

    _app()._set_drama_scheduler_state(running=False, next_run_at='已停止')


def _emby_gap_fill_scheduler_loop():
    next_run_ts = 0.0
    last_signature = None
    last_watchdog_ts = 0.0

    while not _app()._EMBY_GAP_FILL_SCHEDULER_STOP_EVENT.is_set():
        config = _app().load_config()
        drama_cfg = config.get("drama_calendar", {}) if isinstance(config, dict) else {}
        if not isinstance(drama_cfg, dict):
            drama_cfg = {}
        emby_cfg = _app()._normalize_emby_gap_fill_config(drama_cfg.get("emby_gap_fill"))
        enabled = bool(emby_cfg.get("enabled", False))
        interval_minutes = int(emby_cfg.get("auto_sync_interval_minutes") or 360)
        interval_minutes = max(1, interval_minutes)
        cron_expr = _app()._normalize_cron_expr(str(emby_cfg.get("auto_sync_cron_expr") or ""))
        use_cron = bool(cron_expr)

        signature = (
            enabled,
            interval_minutes,
            cron_expr,
            str(emby_cfg.get("base_url") or ""),
            bool(emby_cfg.get("api_key")),
            str(emby_cfg.get("user_id") or ""),
            str(emby_cfg.get("gap_fill_library_ids") or ""),
            int(emby_cfg.get("max_series") or 0),
            int(emby_cfg.get("max_missing_requests") or 3),
            int(emby_cfg.get("request_cooldown_hours", 24)),
            bool(emby_cfg.get("only_aired", True)),
        )
        if signature != last_signature:
            first_init = last_signature is None
            last_signature = signature
            if enabled:
                if use_cron and _app()._cron_expr_valid(cron_expr) and first_init:
                    next_run_ts = _app()._next_run_by_cron(cron_expr, _app().time.time())
                elif use_cron and _app()._cron_expr_valid(cron_expr):
                    next_run_ts = _app()._next_run_by_cron(cron_expr, _app().time.time())
                else:
                    next_run_ts = _app().time.time() + 5

        if _app()._EMBY_GAP_FILL_RUN_LOCK.locked():
            _app()._EMBY_GAP_FILL_SCHEDULER_STOP_EVENT.wait(2)
            continue

        # 低速死种看门狗每 5 分钟巡检一次（不受查漏 enabled 开关影响：
        # 已提交的下载即便在暂停查漏时也需要盯着换种）。
        watchdog_now = _app().time.time()
        if watchdog_now - last_watchdog_ts >= 300:
            last_watchdog_ts = watchdog_now
            try:
                _app()._moviepilot_stall_watchdog(drama_cfg)
            except Exception:
                pass

        gap_state_now = _app().get_emby_gap_fill_scheduler_state()
        item_task_running = bool(gap_state_now.get("running") and str(gap_state_now.get("task_kind") or "") == "item")

        if not enabled:
            state_updates = {
                "enabled": False,
                "next_run_at": "未启用",
                "schedule_mode": "interval",
            }
            if not item_task_running:
                state_updates["running"] = False
            _app()._set_emby_gap_fill_scheduler_state(**state_updates)
            _app()._EMBY_GAP_FILL_SCHEDULER_STOP_EVENT.wait(2)
            continue

        if use_cron and not _app()._cron_expr_valid(cron_expr):
            state_updates = {
                "enabled": True,
                "schedule_mode": "cron",
                "last_status": "error",
                "last_message": f"Cron 表达式无效: {cron_expr}",
                "next_run_at": "Cron 表达式无效",
            }
            if not item_task_running:
                state_updates["running"] = False
            _app()._set_emby_gap_fill_scheduler_state(**state_updates)
            _app()._EMBY_GAP_FILL_SCHEDULER_STOP_EVENT.wait(5)
            continue

        now = _app().time.time()
        if next_run_ts <= 0:
            if use_cron:
                next_run_ts = _app()._next_run_by_cron(cron_expr, now)
            else:
                next_run_ts = now + 5

        if now < next_run_ts:
            state_updates = {
                "enabled": True,
                "schedule_mode": ("cron" if use_cron else "interval"),
                "next_run_at": _app()._format_scheduler_ts(next_run_ts),
            }
            if not item_task_running:
                state_updates["running"] = False
            _app()._set_emby_gap_fill_scheduler_state(**state_updates)
            _app()._EMBY_GAP_FILL_SCHEDULER_STOP_EVENT.wait(min(5, max(1, int(next_run_ts - now))))
            continue

        _app()._EMBY_GAP_FILL_PAUSE_EVENT.clear()
        _app()._set_emby_gap_fill_scheduler_state(
            enabled=True,
            running=True,
            paused=False,
            pause_requested=False,
            task_kind="apply",
        )
        try:
            result = _app()._run_emby_gap_fill_once(config, trigger="scheduler")
        except Exception as e:
            err_ts = _app()._format_scheduler_ts(_app().time.time())
            _app()._append_emby_gap_fill_log([
                f"[{err_ts}] [ERROR] trigger=scheduler mode=apply 调度任务异常: {type(e).__name__}: {e}"
            ])
            result = {
                "ok": False,
                "status": "error",
                "message": f"调度任务异常：{type(e).__name__}: {e}",
                "summary": {
                    "scanned": 0,
                    "missing": 0,
                    "submitted": 0,
                    "pending": 0,
                },
                "missing_items": [],
            }
        status = str(result.get("status") or "error").strip().lower()
        message = str(result.get("message") or "").strip() or "执行完成"
        summary = result.get("summary") if isinstance(result.get("summary"), dict) else {}
        summary_state = {
            "scanned": str(summary.get("scanned", 0) or 0),
            "missing": str(summary.get("missing", 0) or 0),
            "series_with_missing": str(summary.get("series_with_missing", 0) or 0),
            "missing_episodes": str(summary.get("missing_episodes", 0) or 0),
            "submitted": str(summary.get("submitted", 0) or 0),
            "pending": str(summary.get("pending", 0) or 0),
            "ignored": str(summary.get("ignored", 0) or 0),
        }
        missing_items_state = result.get("missing_items") if isinstance(result.get("missing_items"), list) else []
        submitted_items_state = result.get("submitted_items") if isinstance(result.get("submitted_items"), list) else []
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
                f"[{_app()._format_scheduler_ts(_app().time.time())}] [WARN] trigger=scheduler mode=apply 本次查漏结果为空，沿用上次缺失列表 count={len(missing_items_state)}"
            ])

        if use_cron:
            next_run_ts = _app()._next_run_by_cron(cron_expr, _app().time.time())
        else:
            next_run_ts = _app().time.time() + interval_minutes * 60

        _app()._set_emby_gap_fill_scheduler_state(
            enabled=True,
            running=False,
            paused=False,
            pause_requested=False,
            task_kind="",
            last_run_at=_app()._format_scheduler_ts(_app().time.time()),
            last_status=status,
            last_message=message,
            last_summary=summary_state,
            last_missing_items=missing_items_state,
            last_submitted_items=submitted_items_state,
            schedule_mode=("cron" if use_cron else "interval"),
            next_run_at=_app()._format_scheduler_ts(next_run_ts),
        )

    _app()._EMBY_GAP_FILL_PAUSE_EVENT.clear()
    _app()._set_emby_gap_fill_scheduler_state(
        running=False,
        paused=False,
        pause_requested=False,
        task_kind="",
        next_run_at="已停止",
    )


def _emby_role_localization_auto_scheduler_loop():
    last_signature = None
    next_check_ts = 0.0

    while not _app()._EMBY_ROLE_LOCALIZATION_AUTO_STOP_EVENT.is_set():
        config = _app().load_config()
        drama_cfg = config.get("drama_calendar", {}) if isinstance(config, dict) else {}
        if not isinstance(drama_cfg, dict):
            drama_cfg = {}
        emby_cfg = _app()._normalize_emby_gap_fill_config(drama_cfg.get("emby_gap_fill"))
        role_cfg = _app()._normalize_emby_role_localization_config(
            drama_cfg.get("emby_role_localization"),
            drama_cfg.get("emby_gap_fill"),
        )
        enabled = bool(role_cfg.get("auto_enabled", False))
        interval_minutes = int(role_cfg.get("auto_interval_minutes") or 5)
        recent_limit = int(role_cfg.get("auto_recent_limit") or 30)
        library_ids = _app()._parse_emby_library_ids(emby_cfg.get("library_ids"))
        excluded_library_ids = set(_app()._parse_emby_library_ids(role_cfg.get("auto_excluded_library_ids")))
        auto_library_ids = [lib_id for lib_id in library_ids if lib_id not in excluded_library_ids]
        all_libraries_excluded = bool(excluded_library_ids and library_ids and not auto_library_ids)
        signature = (
            enabled,
            interval_minutes,
            recent_limit,
            str(emby_cfg.get("base_url") or ""),
            bool(emby_cfg.get("api_key")),
            str(emby_cfg.get("user_id") or ""),
            ",".join(auto_library_ids),
            ",".join(sorted(excluded_library_ids)),
        )
        if signature != last_signature:
            last_signature = signature
            next_check_ts = _app().time.time() + 5 if enabled else 0

        if not enabled:
            _app()._set_emby_role_localization_auto_state(
                enabled=False,
                running=False,
                next_check_at="未启用",
            )
            _app()._EMBY_ROLE_LOCALIZATION_AUTO_STOP_EVENT.wait(2)
            continue

        if all_libraries_excluded:
            _app()._set_emby_role_localization_auto_state(
                enabled=True,
                running=False,
                last_status="skipped",
                last_message="全部媒体库均已排除，自动角色中文化已跳过",
                next_check_at="全部已排除",
            )
            _app()._EMBY_ROLE_LOCALIZATION_AUTO_STOP_EVENT.wait(10)
            continue

        now = _app().time.time()
        if next_check_ts <= 0:
            next_check_ts = now + 5
        if now < next_check_ts:
            _app()._set_emby_role_localization_auto_state(
                enabled=True,
                running=False,
                next_check_at=_app()._format_scheduler_ts(next_check_ts),
            )
            _app()._EMBY_ROLE_LOCALIZATION_AUTO_STOP_EVENT.wait(min(5, max(1, int(next_check_ts - now))))
            continue

        next_check_ts = _app().time.time() + max(1, interval_minutes) * 60
        now_str = _app()._format_scheduler_ts(_app().time.time())
        _app()._set_emby_role_localization_auto_state(
            enabled=True,
            running=True,
            last_check_at=now_str,
            next_check_at=_app()._format_scheduler_ts(next_check_ts),
        )

        base_url = str(emby_cfg.get("base_url") or "").strip().rstrip("/")
        api_key = str(emby_cfg.get("api_key") or "").strip()
        ai_cfg = _app()._resolve_role_localization_ai_config(role_cfg)
        if not base_url or not api_key:
            _app()._set_emby_role_localization_auto_state(
                running=False,
                last_status="error",
                last_message="未配置 Emby 地址或 API Key",
            )
            _app()._EMBY_ROLE_LOCALIZATION_AUTO_STOP_EVENT.wait(2)
            continue
        if not ai_cfg.get("api_key"):
            _app()._set_emby_role_localization_auto_state(
                running=False,
                last_status="error",
                last_message="未配置 AI API Key",
            )
            _app()._EMBY_ROLE_LOCALIZATION_AUTO_STOP_EVENT.wait(2)
            continue

        user_id, user_err = _app()._emby_resolve_user_id(base_url, api_key, emby_cfg.get("user_id") or "")
        if not user_id:
            _app()._set_emby_role_localization_auto_state(
                running=False,
                last_status="error",
                last_message=user_err or "未找到 Emby 用户 ID",
            )
            _app()._EMBY_ROLE_LOCALIZATION_AUTO_STOP_EVENT.wait(2)
            continue

        effective_library_ids = list(auto_library_ids)
        if excluded_library_ids and not library_ids:
            try:
                all_libs, _ = _app()._emby_fetch_library_items(base_url, api_key, user_id, timeout=8)
                discovered_ids = [
                    str((lib or {}).get("id") or "").strip()
                    for lib in (all_libs or [])
                    if isinstance(lib, dict) and str((lib or {}).get("id") or "").strip()
                ]
            except Exception:
                discovered_ids = []
            if discovered_ids:
                effective_library_ids = [lib_id for lib_id in discovered_ids if lib_id not in excluded_library_ids]
                if not effective_library_ids:
                    _app()._set_emby_role_localization_auto_state(
                        running=False,
                        last_status="skipped",
                        last_message="全部媒体库均已排除，自动角色中文化已跳过",
                    )
                    continue

        recent_items, fetch_err = _app()._emby_fetch_recent_role_localization_items(
            base_url,
            api_key,
            user_id,
            effective_library_ids,
            recent_limit,
        )
        with _app()._EMBY_ROLE_LOCALIZATION_AUTO_STATE_LOCK:
            state_data = _app()._load_emby_role_localization_auto_state_data()
            seen_ids = [str(v or "").strip() for v in state_data.get("seen_item_ids") or [] if str(v or "").strip()]
            seen_set = set(seen_ids)
            recent_ids = [str((item or {}).get("Id") or "").strip() for item in recent_items if str((item or {}).get("Id") or "").strip()]
            if not seen_ids:
                state_data["seen_item_ids"] = recent_ids
                state_data["last_seen_date_created"] = str((recent_items[0] or {}).get("DateCreated") or "").strip() if recent_items else ""
                _app()._save_emby_role_localization_auto_state_data(state_data)
                _app()._set_emby_role_localization_auto_state(
                    running=False,
                    last_status="success" if not fetch_err else "warning",
                    last_message=(f"已建立入库检测基线：{len(recent_ids)} 个最近条目" + (f"；{fetch_err}" if fetch_err else "")),
                    last_detected_count=0,
                    last_item_titles=[],
                )
                continue

            new_items = [item for item in recent_items if str((item or {}).get("Id") or "").strip() not in seen_set]
            if not new_items:
                state_data["seen_item_ids"] = (recent_ids + seen_ids)[:1000]
                if recent_items:
                    state_data["last_seen_date_created"] = str((recent_items[0] or {}).get("DateCreated") or "").strip()
                _app()._save_emby_role_localization_auto_state_data(state_data)
                _app()._set_emby_role_localization_auto_state(
                    running=False,
                    last_status="success" if not fetch_err else "warning",
                    last_message=("未发现新入库条目" + (f"；{fetch_err}" if fetch_err else "")),
                    last_detected_count=0,
                    last_item_titles=[],
                )
                continue

            started = _app()._start_emby_role_localization_background(
                config,
                selected_library_ids=auto_library_ids,
                candidate_items=new_items,
                trigger="auto_new_item",
                mode_override="incremental",
            )
            if started:
                state_data["seen_item_ids"] = (recent_ids + seen_ids)[:1000]
                state_data["last_seen_date_created"] = str((recent_items[0] or {}).get("DateCreated") or "").strip()
                _app()._save_emby_role_localization_auto_state_data(state_data)
                titles = [str((item or {}).get("Name") or (item or {}).get("Id") or "").strip() for item in new_items[:10]]
                _app()._append_emby_manage_log([
                    _app()._emby_manage_log_line(
                        "INFO",
                        "role_localization_auto",
                        "发现新入库条目，已提交角色中文化",
                        count=len(new_items),
                        titles=" | ".join(titles),
                    )
                ])
                _app()._set_emby_role_localization_auto_state(
                    running=False,
                    last_run_at=now_str,
                    last_status="success",
                    last_message=f"发现 {len(new_items)} 个新入库条目，已提交角色中文化",
                    last_detected_count=len(new_items),
                    last_item_titles=titles,
                )
            else:
                _app()._set_emby_role_localization_auto_state(
                    running=False,
                    last_status="warning",
                    last_message=f"发现 {len(new_items)} 个新入库条目，但角色中文化任务正在运行，稍后重试",
                    last_detected_count=len(new_items),
                    last_item_titles=[str((item or {}).get("Name") or (item or {}).get("Id") or "").strip() for item in new_items[:10]],
                )

    _app()._set_emby_role_localization_auto_state(running=False, next_check_at="已停止")


def _emby_library_notify_scheduler_loop():
    last_signature = None
    next_check_ts = 0.0

    while not _app()._EMBY_LIBRARY_NOTIFY_STOP_EVENT.is_set():
        config = _app().load_config()
        drama_cfg = config.get("drama_calendar", {}) if isinstance(config, dict) else {}
        if not isinstance(drama_cfg, dict):
            drama_cfg = {}
        emby_cfg = _app()._normalize_emby_gap_fill_config(drama_cfg.get("emby_gap_fill"))
        notify_cfg = _app()._normalize_emby_library_notify_config(drama_cfg.get("emby_library_notify"))
        wxpusher_cfg = _app()._normalize_wxpusher_config(config.get("wxpusher"))
        enabled = bool(notify_cfg.get("enabled", False))
        interval_seconds = int(notify_cfg.get("interval_seconds") or 60)
        interval_seconds = max(15, min(interval_seconds, 3600))
        library_ids = _app()._emby_library_notify_effective_library_ids(notify_cfg, emby_cfg)
        signature = (
            enabled,
            interval_seconds,
            int(notify_cfg.get("recent_limit") or 50),
            str(notify_cfg.get("item_types") or ""),
            ",".join(library_ids),
            str(emby_cfg.get("base_url") or ""),
            bool(emby_cfg.get("api_key")),
            str(emby_cfg.get("user_id") or ""),
            bool(wxpusher_cfg.get("enabled")),
            bool(wxpusher_cfg.get("app_token")),
            str(wxpusher_cfg.get("uids") or ""),
            str(wxpusher_cfg.get("topic_ids") or ""),
        )
        if signature != last_signature:
            last_signature = signature
            next_check_ts = _app().time.time() + 5 if enabled else 0

        if not enabled:
            notify_updates = {
                "enabled": False,
                "next_check_at": "未启用",
            }
            if not _app()._EMBY_LIBRARY_NOTIFY_RUN_LOCK.locked():
                notify_updates["running"] = False
            _app()._set_emby_library_notify_scheduler_state(**notify_updates)
            _app()._EMBY_LIBRARY_NOTIFY_STOP_EVENT.wait(2)
            continue

        now = _app().time.time()
        if next_check_ts <= 0:
            next_check_ts = now + 5
        if now < next_check_ts:
            notify_updates = {
                "enabled": True,
                "next_check_at": _app()._format_scheduler_ts(next_check_ts),
            }
            if not _app()._EMBY_LIBRARY_NOTIFY_RUN_LOCK.locked():
                notify_updates["running"] = False
            _app()._set_emby_library_notify_scheduler_state(**notify_updates)
            _app()._EMBY_LIBRARY_NOTIFY_STOP_EVENT.wait(min(5, max(1, int(next_check_ts - now))))
            continue

        if not _app()._EMBY_LIBRARY_NOTIFY_RUN_LOCK.acquire(blocking=False):
            _app()._EMBY_LIBRARY_NOTIFY_STOP_EVENT.wait(2)
            continue

        next_check_ts = _app().time.time() + interval_seconds
        now_str = _app()._format_scheduler_ts(_app().time.time())
        _app()._set_emby_library_notify_scheduler_state(
            enabled=True,
            running=True,
            last_check_at=now_str,
            next_check_at=_app()._format_scheduler_ts(next_check_ts),
        )
        try:
            result = _app()._run_emby_library_notify_once(config, trigger="scheduler")
        except Exception as e:
            result = {
                "ok": False,
                "status": "error",
                "message": f"入库通知调度异常：{type(e).__name__}: {e}",
                "summary": {"fetched": 0, "new": 0, "notified": 0, "failed": 0},
                "items": [],
            }
            _app()._append_emby_manage_log([
                _app()._emby_manage_log_line(
                    "ERROR",
                    "library_notify",
                    "入库通知调度异常",
                    err=f"{type(e).__name__}: {e}",
                )
            ])
        finally:
            _app()._EMBY_LIBRARY_NOTIFY_RUN_LOCK.release()
        summary = result.get("summary") if isinstance(result.get("summary"), dict) else {}
        _app()._set_emby_library_notify_scheduler_state(
            enabled=True,
            running=False,
            last_check_at=now_str,
            last_status=str(result.get("status") or ("success" if result.get("ok") else "error")),
            last_message=str(result.get("message") or ""),
            last_detected_count=int(summary.get("new") or 0),
            last_notified_count=int(summary.get("notified") or 0),
            last_item_titles=result.get("items") if isinstance(result.get("items"), list) else [],
            next_check_at=_app()._format_scheduler_ts(next_check_ts),
        )

    _app()._set_emby_library_notify_scheduler_state(running=False, next_check_at="已停止")


__all__ = [
    "_drama_scheduler_loop",
    "_emby_gap_fill_scheduler_loop",
    "_emby_library_notify_scheduler_loop",
    "_emby_role_localization_auto_scheduler_loop",
]
