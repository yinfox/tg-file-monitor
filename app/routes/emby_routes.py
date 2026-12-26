"""Emby management, gap-fill status, poster curation & role-localization AI test routes."""

from __future__ import annotations

import hashlib
import os
import re
import secrets
import threading
import time
from urllib.parse import quote, urlencode

import requests
from flask import Response, flash, jsonify, redirect, render_template, request, send_file, url_for

from app.services import emby_duplicate_service


_DANMU_WEBHOOK_INFLIGHT_LOCK = threading.Lock()
_DANMU_WEBHOOK_INFLIGHT: set[str] = set()


def _save_gap_fill_cfg_if_present(app_mod, config: dict) -> None:
    if request.form.get("drama_emby_gap_fill_form_present") == "1":
        drama_cfg = config.setdefault("drama_calendar", {})
        drama_cfg["emby_gap_fill"] = app_mod._emby_gap_fill_cfg_from_form(drama_cfg.get("emby_gap_fill"))
        config["drama_calendar"] = drama_cfg
        app_mod.save_config(config)


def _handle_emby_settings_action(app_mod, config: dict):
    drama_cfg = config.setdefault("drama_calendar", {})
    drama_cfg["emby_gap_fill"] = app_mod._emby_gap_cfg_from_form(drama_cfg.get("emby_gap_fill"))
    drama_cfg["emby_library_notify"] = app_mod._emby_library_notify_cfg_from_form(
        drama_cfg.get("emby_library_notify")
    )
    config["drama_calendar"] = drama_cfg
    config["wxpusher"] = app_mod._wxpusher_cfg_from_form(config.get("wxpusher"))
    app_mod.save_config(config)
    with app_mod._EMBY_SHORT_CACHE_LOCK:
        app_mod._EMBY_SHORT_CACHE.clear()
    with app_mod._WATCH_CALENDAR_CACHE_LOCK:
        app_mod._WATCH_CALENDAR_CACHE.clear()
    app_mod._ensure_emby_gap_fill_scheduler_started()
    app_mod._ensure_emby_library_notify_scheduler_started()
    app_mod._ensure_emby_poster_scheduler_started()
    if request.form.get("drama_emby_poster_scheduler_run_now") == "on":
        app_mod._append_emby_manage_log([app_mod._emby_manage_log_line(
            "INFO", "poster_scheduler", "已提交海报补全立即执行任务"
        )])
        threading.Thread(
            target=app_mod._run_emby_poster_scheduler_now,
            args=(config,),
            name="emby-poster-run-now",
            daemon=True,
        ).start()
        flash("Emby 配置已保存，海报补全已开始后台执行。", "info")
    else:
        flash("Emby 配置已保存。", "success")
    app_mod._append_emby_manage_log([
        app_mod._emby_manage_log_line("INFO", "settings", "Emby 配置已保存")
    ])
    return redirect(url_for("emby_manage", tab="settings"))


def _handle_emby_gap_fill_action(app_mod, config: dict, action: str):
    if action == "update_emby_gap_fill_settings":
        drama_cfg = config.setdefault("drama_calendar", {})
        old_path_prefixes = str(((drama_cfg.get("emby_gap_fill") or {})).get("path_prefixes") or "").strip()
        drama_cfg["emby_gap_fill"] = app_mod._emby_gap_fill_cfg_from_form(drama_cfg.get("emby_gap_fill"))
        config["drama_calendar"] = drama_cfg
        app_mod.save_config(config)
        app_mod._ensure_emby_gap_fill_scheduler_started()
        new_path_prefixes = str((drama_cfg["emby_gap_fill"] or {}).get("path_prefixes") or "").strip()
        if new_path_prefixes != old_path_prefixes:
            with app_mod._WATCH_CALENDAR_CACHE_LOCK:
                app_mod._WATCH_CALENDAR_CACHE.clear()
            # 比对口径变了：角标缓存签名随之失效，后台立刻全量重查，
            # 否则页面要干等下一轮调度（小时级）才摆脱「—」。
            threading.Thread(
                target=app_mod._queue_emby_badge_refresh_all,
                kwargs={"force": True},
                name="emby-badge-refresh-on-cfg",
                daemon=True,
            ).start()
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line("INFO", "gap_fill", "查漏补缺配置已保存")
        ])
        flash("查漏补缺配置已保存。", "success")
        return redirect(url_for("emby_manage", tab="gap_fill"))

    if action == "pause_emby_gap_fill":
        changed, message = app_mod._pause_emby_gap_fill_task()
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line("INFO" if changed else "WARN", "gap_fill", message, operation="pause")
        ])
        flash(message, "warning" if changed else "info")
        return redirect(url_for("emby_manage", tab="gap_fill"))

    if action == "resume_emby_gap_fill":
        changed, message = app_mod._resume_emby_gap_fill_task()
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line("INFO" if changed else "WARN", "gap_fill", message, operation="resume")
        ])
        flash(message, "success" if changed else "info")
        return redirect(url_for("emby_manage", tab="gap_fill"))

    if action in ("run_emby_gap_fill", "list_emby_gap_fill"):
        preview_only = action == "list_emby_gap_fill"
        _save_gap_fill_cfg_if_present(app_mod, config)
        app_mod._ensure_emby_gap_fill_scheduler_started()
        started = app_mod._start_emby_gap_fill_background_task(
            trigger="manual_preview" if preview_only else "manual",
            preview_only=preview_only,
        )
        if started is False:
            flash("已有查漏或补缺任务正在后台执行，请等待当前任务结束后再试。", "warning")
            return redirect(url_for("emby_manage", tab="gap_fill"))
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line("INFO", "gap_fill", "手动提交先查漏" if preview_only else "手动提交立即补缺")
        ])
        flash(
            "Emby 查漏任务已提交后台执行，请稍后刷新页面查看缺失列表。"
            if preview_only
            else "Emby 自动补缺任务已提交后台执行，请稍后查看状态区与日志。",
            "info",
        )
        return redirect(url_for("emby_manage", tab="gap_fill"))

    if action == "submit_emby_gap_item":
        series_id = (request.form.get("emby_series_id") or "").strip()
        title = (request.form.get("emby_title") or "").strip()
        year = (request.form.get("emby_year") or "").strip()
        season_raw = (request.form.get("emby_season") or "").strip()
        season_label_raw = (request.form.get("emby_season_label") or "").strip()
        missing_raw = (request.form.get("emby_missing_episodes") or "").strip()
        missing_numbers_raw = (request.form.get("emby_missing_episode_numbers") or "").strip()
        season_num = app_mod._coerce_season_int(season_raw)
        if not season_num and season_label_raw:
            m = re.search(r"(\d{1,2})", season_label_raw)
            if m:
                season_num = app_mod._coerce_season_int(m.group(1))
        if not season_num:
            season_num = 0
        try:
            missing_episodes = max(0, int(missing_raw or 0))
        except Exception:
            missing_episodes = 0
        missing_episode_numbers = app_mod._normalize_episode_numbers(missing_numbers_raw)
        if missing_episodes <= 0 and missing_episode_numbers:
            missing_episodes = len(missing_episode_numbers)
        if not series_id or not title or season_num <= 0:
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line("WARN", "gap_item", "单项补缺参数不足", title=title or "-", series_id=series_id or "-", season=season_num)
            ])
            flash("缺少提交参数（剧名/季/series_id）。", "danger")
        else:
            started = app_mod._start_emby_gap_item_background_task(
                series_id=series_id,
                title=title,
                season=season_num,
                missing_episodes=missing_episodes,
                missing_episode_numbers=missing_episode_numbers,
                year=year,
                trigger="manual_emby_manage",
            )
            if started is False:
                flash("已有查漏或补缺任务正在后台执行，请稍后再提交单项补缺。", "warning")
            else:
                app_mod._append_emby_manage_log([
                    app_mod._emby_manage_log_line("INFO", "gap_item", "手动提交单项补缺", title=title, series_id=series_id, season=f"S{season_num:02d}", missing=missing_episodes)
                ])
                flash(f"已提交后台补缺任务：{title} S{season_num:02d}，请稍后查看状态与日志。", "info")
        return redirect(url_for("emby_manage", tab="gap_fill"))

    if action == "clear_emby_gap_cooldown":
        series_id = (request.form.get("emby_series_id") or "").strip()
        title = (request.form.get("emby_title") or "").strip()
        season_num = app_mod._coerce_season_int((request.form.get("emby_season") or "").strip()) or 0
        if not season_num:
            season_label_raw = (request.form.get("emby_season_label") or "").strip()
            m = re.search(r"(\d{1,2})", season_label_raw)
            season_num = app_mod._coerce_season_int(m.group(1)) if m else 0
        if not series_id or season_num <= 0:
            flash("缺少清除冷却参数（series_id/季）。", "danger")
        else:
            key = app_mod._build_emby_gap_key(series_id, season_num)
            existed_box = [False]
            def _clear_key(state_data):
                requested = state_data.get("requested") if isinstance(state_data.get("requested"), dict) else {}
                existed_box[0] = key in requested
                requested.pop(key, None)
                state_data["requested"] = requested
            app_mod._update_emby_gap_fill_state_data(_clear_key)
            existed = existed_box[0]
            label = f"{title or series_id} S{season_num:02d}"
            app_mod._append_emby_gap_fill_log([
                f"[{app_mod._format_scheduler_ts(time.time())}] [INFO] 手动清除冷却 {label} key={key} existed={existed}"
            ])
            if existed:
                flash(f"已清除 {label} 的冷却状态，可重新提交补缺。", "success")
            else:
                flash(f"{label} 本就不在冷却中。", "info")
        return redirect(url_for("emby_manage", tab="gap_fill"))

    if action == "ignore_emby_gap_item":
        series_id = (request.form.get("emby_series_id") or "").strip()
        title = (request.form.get("emby_title") or "").strip()
        scope = (request.form.get("emby_ignore_scope") or "series").strip().lower()
        season_num = app_mod._coerce_season_int((request.form.get("emby_season") or "").strip()) or 0
        if not season_num:
            season_label_raw = (request.form.get("emby_season_label") or "").strip()
            m = re.search(r"(\d{1,2})", season_label_raw)
            season_num = app_mod._coerce_season_int(m.group(1)) if m else 0
        base_token = title or series_id
        if not base_token:
            flash("缺少忽略参数（剧名或 series_id）。", "danger")
            return redirect(url_for("emby_manage", tab="gap_fill"))
        if scope == "season" and season_num > 0:
            entry = f"{base_token}:S{season_num:02d}"
            label = f"{base_token} S{season_num:02d}"
        else:
            entry = base_token
            label = f"{base_token}（整部剧）"

        drama_cfg = config.setdefault("drama_calendar", {})
        emby_cfg = app_mod._normalize_emby_gap_fill_config(drama_cfg.get("emby_gap_fill"))
        raw_ignore = str(emby_cfg.get("ignore_list") or "").strip()
        existing_tokens = [tok.strip() for tok in re.split(r"[\n,;，；、]+", raw_ignore) if tok.strip()]
        existing_lower = {tok.lower() for tok in existing_tokens}
        already_exists = entry.lower() in existing_lower
        if not already_exists:
            existing_tokens.append(entry)
            emby_cfg["ignore_list"] = "\n".join(existing_tokens)
            drama_cfg["emby_gap_fill"] = emby_cfg
            config["drama_calendar"] = drama_cfg
            app_mod.save_config(config)

        ignore_rules = app_mod._parse_emby_gap_ignore_list(emby_cfg.get("ignore_list"))
        current_state = app_mod.get_emby_gap_fill_scheduler_state() or {}
        last_missing = current_state.get("last_missing_items") if isinstance(current_state.get("last_missing_items"), list) else []
        filtered_missing = [
            it for it in last_missing
            if isinstance(it, dict) and not app_mod._emby_gap_ignore_match(
                ignore_rules,
                str(it.get("series_id") or "").strip(),
                str(it.get("title") or "").strip(),
                app_mod._coerce_season_int(it.get("season")) or 0,
            )
        ]
        removed_count = len(last_missing) - len(filtered_missing)
        if removed_count > 0:
            app_mod._set_emby_gap_fill_scheduler_state(last_missing_items=filtered_missing)

        app_mod._append_emby_gap_fill_log([
            f"[{app_mod._format_scheduler_ts(time.time())}] [INFO] 手动加入忽略名单 entry={entry} existed={already_exists} pruned={removed_count}"
        ])
        if already_exists:
            flash(f"{label} 已在忽略名单中。", "info")
        else:
            extra = f"，已从当前缺失列表移除 {removed_count} 条" if removed_count else ""
            flash(f"已将 {label} 加入忽略名单{extra}，后续查漏与补缺会自动跳过。", "success")
        return redirect(url_for("emby_manage", tab="gap_fill"))

    return None


def _handle_emby_role_localization_action(app_mod, config: dict, action: str):
    if action == "update_emby_role_localization_settings":
        drama_cfg = config.setdefault("drama_calendar", {})
        drama_cfg["emby_role_localization"] = app_mod._emby_role_localization_cfg_from_form(
            drama_cfg.get("emby_role_localization"),
            drama_cfg.get("emby_gap_fill"),
        )
        config["drama_calendar"] = drama_cfg
        app_mod.save_config(config)
        app_mod._ensure_emby_role_localization_auto_scheduler_started()
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line("INFO", "role_localization", "角色中文化配置已保存")
        ])
        flash("角色中文化配置已保存。", "success")
        return redirect(url_for("emby_manage", tab="role_localization"))

    if action == "run_emby_role_localization":
        if app_mod._form_has_emby_role_localization_settings(request.form):
            drama_cfg = config.setdefault("drama_calendar", {})
            drama_cfg["emby_role_localization"] = app_mod._emby_role_localization_cfg_from_form(
                drama_cfg.get("emby_role_localization"),
                drama_cfg.get("emby_gap_fill"),
            )
            config["drama_calendar"] = drama_cfg
            app_mod.save_config(config)
            app_mod._ensure_emby_role_localization_auto_scheduler_started()
        selected_role_library_ids = app_mod._parse_emby_library_ids(request.form.getlist("role_library_id"))
        manual_mode = app_mod._normalize_emby_role_localization_mode(
            request.form.get("role_localization_run_mode"),
            default="incremental",
        )
        started = app_mod._start_emby_role_localization_background(
            config,
            selected_role_library_ids,
            mode_override=manual_mode,
        )
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line(
                "INFO" if started else "WARN",
                "role_localization",
                "手动提交角色名中文化" if started else "角色名中文化已有任务运行",
                libraries=",".join(selected_role_library_ids) or "all",
                mode=manual_mode,
            )
        ])
        if started:
            mode_text = "全量模式" if manual_mode == "full" else "增量模式"
            flash(f"Emby 角色名 AI 中文化任务已提交后台执行（{mode_text}），请稍后刷新查看状态。", "info")
        else:
            flash("当前已有角色名中文化任务正在运行。", "warning")
        return redirect(url_for("emby_manage", tab="role_localization"))

    if action == "run_emby_role_localization_failures":
        failure_items = app_mod.get_emby_role_localization_failure_items(limit=500)
        candidate_items = [
            {
                "Id": item.get("item_id"),
                "Name": item.get("title") or item.get("item_id"),
                "ProductionYear": item.get("year") or "",
                "Type": item.get("media_type") or "",
            }
            for item in failure_items
            if str(item.get("item_id") or "").strip()
        ]
        if not candidate_items:
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line("INFO", "role_localization", "失败列表为空，未提交重试")
            ])
            flash("角色中文化失败列表为空。", "info")
            return redirect(url_for("emby_manage", tab="role_localization"))
        retry_emby_cfg = app_mod._normalize_emby_gap_fill_config((config.get("drama_calendar") or {}).get("emby_gap_fill"))
        existing_retry_ids, missing_retry_ids, retry_checked = app_mod._emby_check_items_exist(
            retry_emby_cfg.get("base_url"),
            retry_emby_cfg.get("api_key"),
            [item.get("Id") for item in candidate_items],
        )
        if retry_checked and missing_retry_ids:
            removed_retry = app_mod._remove_emby_role_localization_failures(list(missing_retry_ids))
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line(
                    "WARN",
                    "role_localization",
                    "失败列表预检：媒体已从 Emby 删除，已移出失败列表",
                    count=removed_retry or len(missing_retry_ids),
                )
            ])
            candidate_items = [
                item for item in candidate_items
                if str(item.get("Id") or "").strip() in existing_retry_ids
            ]
            if not candidate_items:
                flash("失败列表中的条目均已从 Emby 删除，已全部移出失败列表。", "info")
                return redirect(url_for("emby_manage", tab="role_localization"))
        started = app_mod._start_emby_role_localization_background(
            config,
            selected_library_ids=[],
            candidate_items=candidate_items,
            trigger="manual_failed_retry",
            mode_override="full",
        )
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line(
                "INFO" if started else "WARN",
                "role_localization",
                "手动提交失败列表重试" if started else "失败列表重试已有任务运行",
                count=len(candidate_items),
                mode="full",
            )
        ])
        if started:
            flash(f"已提交 {len(candidate_items)} 个角色中文化失败条目重试，请稍后查看状态。", "info")
        else:
            flash("当前已有角色名中文化任务正在运行。", "warning")
        return redirect(url_for("emby_manage", tab="role_localization"))

    if action == "clear_emby_role_localization_failures":
        cleared = app_mod._clear_emby_role_localization_failures()
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line("INFO", "role_localization", "已清空角色中文化失败列表", count=cleared)
        ])
        flash(f"已清空角色中文化失败列表（{cleared} 个）。", "success" if cleared else "info")
        return redirect(url_for("emby_manage", tab="role_localization"))

    if action == "stop_emby_role_localization":
        stopped = app_mod._stop_emby_role_localization()
        flash("已请求停止角色中文化任务。" if stopped else "当前没有正在运行的角色中文化任务。", "warning" if stopped else "info")
        return redirect(url_for("emby_manage", tab="role_localization"))

    return None


def _handle_emby_manage_post(app_mod, config: dict, action: str):
    if action == "update_emby_settings":
        return _handle_emby_settings_action(app_mod, config)
    if action == "update_danmu_auto_download_settings":
        drama_cfg = config.setdefault("drama_calendar", {})
        drama_cfg["danmu_auto_download"] = app_mod._danmu_auto_download_cfg_from_form(
            drama_cfg.get("danmu_auto_download"),
            drama_cfg.get("emby_gap_fill"),
        )
        config["drama_calendar"] = drama_cfg
        app_mod.save_config(config)
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line("INFO", "danmu_auto", "弹幕自动下载配置已保存")
        ])
        flash("弹幕自动下载配置已保存。", "success")
        return redirect(url_for("emby_manage", tab="danmu"))
    if action in (
        "update_emby_subtitle_check_settings",
        "run_emby_subtitle_check",
        "stop_emby_subtitle_check",
    ):
        flash("电视剧字幕检查功能已移除。", "info")
        return redirect(url_for("emby_manage", tab="dashboard"))

    gap_resp = _handle_emby_gap_fill_action(app_mod, config, action)
    if gap_resp is not None:
        return gap_resp

    role_resp = _handle_emby_role_localization_action(app_mod, config, action)
    if role_resp is not None:
        return role_resp

    if action in (
        "scan_duplicates",
        "stop_emby_scan",
        "save_emby_delete_auth",
        "bulk_delete_emby_versions",
        "delete_emby_item",
        "delete_emby_alternate_sources",
    ):
        return app_mod._handle_emby_media_post(config, action)

    return None


def _handle_emby_single_delete_action(app_mod, config: dict, *, mode: str):
    item_id = (request.form.get("item_id") or "").strip()
    source_id = (request.form.get("source_id") or "").strip() if mode == "alternate" else ""
    item_name = (request.form.get("item_name") or "").strip()
    selected_library_ids = app_mod._parse_emby_library_ids(request.form.getlist("library_id"))
    year_filter = app_mod._emby_duplicate_year_filter_from_form()
    rating_filter = app_mod._emby_organize_filter_from_form() if mode == "item" else None

    if mode == "item":
        log_op = "delete_item"
        gap_msg = f"[{app_mod._format_scheduler_ts(time.time())}] [INFO] Emby 单项删除表单收到 action=delete_emby_item item_id={item_id or '-'} name={item_name or '-'}"
        recv_msg = app_mod._emby_manage_log_line("INFO", log_op, "单项删除表单收到", item_id=item_id or "-", name=item_name or "-")
        extra_exc_kwargs = {"item_id": item_id or "-", "name": item_name or "-"}
        extra_json = {"item_id": item_id}
        fail_prefix = "删除失败："
    else:
        log_op = "delete_alternate"
        gap_msg = f"[{app_mod._format_scheduler_ts(time.time())}] [INFO] Emby 单项删除表单收到 action=delete_emby_alternate_sources item_id={item_id or '-'} source_id={source_id or '-'} name={item_name or '-'}"
        recv_msg = app_mod._emby_manage_log_line("INFO", log_op, "拆分版本删除表单收到", item_id=item_id or "-", source_id=source_id or "-", name=item_name or "-")
        extra_exc_kwargs = {"item_id": item_id or "-", "source_id": source_id or "-", "name": item_name or "-"}
        extra_json = {"item_id": item_id, "source_id": source_id}
        fail_prefix = "删除拆分版本失败："

    app_mod._append_emby_gap_fill_log([gap_msg])
    app_mod._append_emby_manage_log([recv_msg])
    try:
        call_kwargs = {"action": mode, "item_id": item_id}
        if mode == "alternate":
            call_kwargs["source_id"] = source_id
        ok, err = app_mod._delete_emby_version_via_emby(config, **call_kwargs)
    except Exception as exc:
        error_response = app_mod._emby_media_delete_exception_response(log_op, exc, **extra_exc_kwargs)
        if error_response is not None:
            return error_response
        return app_mod._emby_redirect_to_duplicate_scan(selected_library_ids, year_filter, rating_filter)

    if ok:
        try:
            emby_duplicate_service._prune_deleted_items_from_emby_duplicate_scan_state(
                {item_id} if (mode == "item" and item_id) else set(),
                {source_id} if (mode == "alternate" and source_id) else set(),
            )
        except Exception:
            pass
        target_label = item_name or item_id if mode == "item" else (item_name or source_id or item_id)
        msg = f"已处理删除：{target_label}。" + (err or "")
        done_title = "删除已处理" if mode == "item" else "拆分版本删除已处理"
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line("INFO", log_op, done_title, note=err or "", **extra_exc_kwargs)
        ])
        if app_mod._wants_json_response():
            return jsonify({"success": True, "message": msg, **extra_json})
        flash(msg, "success")
    else:
        err_title = "删除失败" if mode == "item" else "删除拆分版本失败"
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line(
                "WARN",
                log_op,
                err_title,
                item_id=item_id or "-",
                **({"source_id": source_id or "-"} if mode == "alternate" else {}),
                err=err or "unknown",
            )
        ])
        if app_mod._wants_json_response():
            return jsonify({"success": False, "message": err or "删除失败", **extra_json}), 400
        flash(f"{fail_prefix}{err}", "danger")
    return app_mod._emby_redirect_to_duplicate_scan(selected_library_ids, year_filter, rating_filter)


def _handle_emby_media_post_impl(app_mod, config: dict, action: str):
    if action == "stop_emby_scan":
        selected_library_ids = app_mod._parse_emby_library_ids(request.form.getlist("library_id") or request.args.getlist("library_id"))
        year_filter = app_mod._emby_duplicate_year_filter_from_form() if request.form else app_mod._emby_duplicate_year_filter_from_request_args()
        organize_filter = app_mod._emby_organize_filter_from_form() if request.form else app_mod._emby_organize_filter_from_request_args()
        active_tab = str(request.form.get("tab") or request.args.get("tab") or "duplicates").strip()
        if active_tab not in ("duplicates", "organize", "low_rating"):
            active_tab = "duplicates"
        scan_key = app_mod._emby_duplicate_scan_key(active_tab, selected_library_ids, year_filter, organize_filter if active_tab in ("organize", "low_rating") else {})
        stopped = app_mod._stop_emby_duplicate_scan(scan_key)
        query = app_mod._emby_duplicate_scan_query(active_tab, selected_library_ids, year_filter, organize_filter if active_tab in ("organize", "low_rating") else {})
        if app_mod._wants_json_response():
            return jsonify({
                "success": True,
                "stopped": stopped,
                "message": "已请求停止扫描。" if stopped else "当前没有匹配的运行中扫描。",
                "redirect_url": f"{url_for('emby_manage')}?{urlencode(query)}",
            })
        flash("已请求停止扫描。" if stopped else "当前没有匹配的运行中扫描。", "warning" if stopped else "info")
        return redirect(f"{url_for('emby_manage')}?{urlencode(query)}")

    if action == "scan_duplicates":
        selected_library_ids = app_mod._parse_emby_library_ids(request.form.getlist("library_id"))
        year_filter = app_mod._emby_duplicate_year_filter_from_form()
        organize_filter = app_mod._emby_organize_filter_from_form()
        active_tab = str(request.form.get("tab") or request.args.get("tab") or "duplicates").strip()
        if active_tab not in ("duplicates", "organize", "low_rating"):
            active_tab = "duplicates"
        started = app_mod._start_emby_duplicate_scan_background(config, active_tab, selected_library_ids, year_filter, organize_filter if active_tab in ("organize", "low_rating") else {})
        query = app_mod._emby_duplicate_scan_query(active_tab, selected_library_ids, year_filter, organize_filter)
        redirect_url = f"{url_for('emby_manage')}?{urlencode(query)}"
        status_url = f"{url_for('emby_scan_status')}?{urlencode(query)}"
        message = "Emby 扫描已转入后台运行，切换页面不会中断。" if started else "当前已有 Emby 扫描正在后台运行，请稍后查看结果。"
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line(
                "INFO" if started else "WARN",
                "scan",
                message,
                tab=active_tab,
                libraries=",".join(selected_library_ids or []) or "all",
            )
        ])
        if app_mod._wants_json_response():
            return jsonify({
                "success": True,
                "started": bool(started),
                "message": message,
                "redirect_url": redirect_url,
                "status_url": status_url,
            }), 202
        flash(message, "info" if started else "warning")
        return redirect(redirect_url)

    if action == "save_emby_delete_auth":
        username = (request.form.get("emby_delete_username") or "").strip()
        password = request.form.get("emby_delete_password") or ""
        drama_cfg = config.setdefault("drama_calendar", {})
        emby_cfg = app_mod._normalize_emby_gap_fill_config((drama_cfg or {}).get("emby_gap_fill"))
        binding, err = app_mod._emby_authenticate_public_user(
            emby_cfg.get("base_url") or "",
            username,
            password,
            timeout=20,
        )
        access_token = str((binding or {}).get("access_token") or "").strip()
        if not binding or not access_token:
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line("WARN", "delete_auth", "Emby 删除认证失败", username=username or "-", err=err or "no_access_token")
            ])
            flash(err or "Emby 登录失败，未获取到 AccessToken。", "danger")
        else:
            emby_cfg["delete_access_token"] = access_token
            emby_cfg["delete_user_id"] = str(binding.get("id") or "").strip()
            emby_cfg["delete_user_name"] = str(binding.get("name") or username).strip()
            drama_cfg["emby_gap_fill"] = emby_cfg
            config["drama_calendar"] = drama_cfg
            app_mod.save_config(config)
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line("INFO", "delete_auth", "Emby 删除认证已保存", username=emby_cfg["delete_user_name"], user_id=emby_cfg["delete_user_id"])
            ])
            flash(f"Emby 删除认证已保存：{emby_cfg['delete_user_name']}", "success")
        target_tab = str(request.form.get("tab") or "organize").strip()
        if target_tab not in ("duplicates", "organize", "low_rating"):
            target_tab = "organize"
        return redirect(url_for("emby_manage", tab=target_tab))

    if action == "bulk_delete_emby_versions":
        selected_library_ids = app_mod._parse_emby_library_ids(request.form.getlist("library_id"))
        year_filter = app_mod._emby_duplicate_year_filter_from_form()
        rating_filter = app_mod._emby_organize_filter_from_form()
        version_payloads = request.form.getlist("selected_version")
        app_mod._append_emby_gap_fill_log([
            f"[{app_mod._format_scheduler_ts(time.time())}] [INFO] Emby 批量删除表单收到 count={len(version_payloads)}"
        ])
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line("INFO", "bulk_delete", "批量删除表单收到", count=len(version_payloads))
        ])
        if not version_payloads:
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line("WARN", "bulk_delete", "未选择要删除的版本")
            ])
            if app_mod._wants_json_response():
                return jsonify({"success": False, "message": "请先勾选要删除的版本。"}), 400
            flash("请先勾选要删除的版本。", "warning")
            return app_mod._emby_redirect_to_duplicate_scan(selected_library_ids, year_filter, rating_filter)
        try:
            success_count, errors = app_mod._emby_delete_selected_versions(config, version_payloads)
        except Exception as exc:
            error_response = app_mod._emby_media_delete_exception_response(
                "bulk_delete",
                exc,
                count=len(version_payloads),
            )
            if error_response is not None:
                return error_response
            return app_mod._emby_redirect_to_duplicate_scan(selected_library_ids, year_filter, rating_filter)
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line("INFO" if success_count and not errors else "WARN", "bulk_delete", "批量删除完成", success=success_count, errors="；".join(errors[:3]) if errors else "")
        ])
        if app_mod._wants_json_response():
            partial = bool(success_count > 0 and errors)
            if success_count and errors:
                msg = f"已删除 {success_count} 个版本，部分失败：{'；'.join(errors[:3])}"
            elif success_count:
                msg = f"已删除 {success_count} 个版本"
            else:
                msg = f"没有版本被删除：{'；'.join(errors[:3])}" if errors else "没有版本被删除"
            return jsonify({
                "success": success_count > 0 and not errors,
                "partial": partial,
                "deleted": success_count,
                "errors": errors[:5],
                "message": msg,
            }), (200 if success_count else 400)
        if success_count:
            flash(f"已提交 {success_count} 个 Emby 版本删除请求。如果重新扫描仍显示，请确认 Emby 用户具备媒体删除权限。", "success")
        if errors:
            flash("部分版本删除失败：" + "；".join(errors[:5]), "danger")
        return app_mod._emby_redirect_to_duplicate_scan(selected_library_ids, year_filter, rating_filter)

    if action == "delete_emby_item":
        return _handle_emby_single_delete_action(app_mod, config, mode="item")

    if action == "delete_emby_alternate_sources":
        return _handle_emby_single_delete_action(app_mod, config, mode="alternate")

    flash("未知的媒体整理操作。", "warning")
    return redirect(url_for("emby_manage", tab="organize"))


def _upload_and_verify_emby_poster(
    app_mod,
    runtime: dict,
    *,
    item_id: str,
    token: str,
    metadata: dict,
    image_bytes: bytes,
    image_spec: dict,
    should_upload: bool,
):
    if not should_upload:
        primary_image_info, _ = app_mod._emby_fetch_primary_image_info(
            runtime["base_url"],
            runtime["api_key"],
            item_id,
            image_type=image_spec["image_type"],
        )
        return metadata, primary_image_info, None

    uploaded, upload_err = app_mod._emby_upload_primary_image(
        runtime["base_url"],
        runtime["api_key"],
        item_id,
        image_bytes,
        image_type=image_spec["image_type"],
    )
    if not uploaded:
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line(
                "WARN",
                "poster_apply",
                "海报写回 Emby 失败",
                item_id=item_id,
                title=metadata.get("item_name") or item_id,
                err=upload_err,
            )
        ])
        return metadata, {}, (jsonify({
            "success": False,
            "message": f"写回 Emby 失败：{upload_err or '未知错误'}",
        }), 502)

    verify_item, verify_err = app_mod._emby_fetch_poster_item_detail(
        runtime["base_url"],
        runtime["api_key"],
        runtime["user_id"],
        item_id,
    )
    verified = bool(verify_item) and app_mod._emby_item_has_image_type(
        verify_item,
        image_spec["image_type"],
    )
    if verified:
        verified, download_err = app_mod._emby_verify_primary_image_download(
            runtime["base_url"],
            runtime["api_key"],
            verify_item,
            image_type=image_spec["image_type"],
            max_width=image_spec["width"],
        )
    else:
        download_err = ""
    if not verified:
        verify_message = download_err or verify_err or f"Emby 未返回新的 {image_spec['image_type']} 图片标记"
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line(
                "WARN",
                "poster_apply",
                "Emby 海报写入后下载校验失败",
                item_id=item_id,
                title=metadata.get("item_name") or item_id,
                err=verify_message,
            )
        ])
        return metadata, {}, (jsonify({
            "success": False,
            "message": f"Emby 未确认{image_spec['label']}可用：{verify_message}",
        }), 502)

    primary_image_info, image_info_err = app_mod._emby_fetch_primary_image_info(
        runtime["base_url"],
        runtime["api_key"],
        item_id,
        image_type=image_spec["image_type"],
    )
    metadata, metadata_err = app_mod._update_emby_poster_preview_metadata(token, {
        "emby_applied_at": time.time(),
        "emby_image_tag": ((verify_item.get("ImageTags") or {}).get(image_spec["image_type"]) or ""),
        "emby_image_path": primary_image_info.get("Path") or "",
    })
    if metadata_err:
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line(
                "WARN",
                "poster_preview",
                "Emby 海报已写入，但预览重试状态保存失败",
                item_id=item_id,
                err=metadata_err,
            )
        ])
    if image_info_err:
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line(
                "WARN",
                "poster_apply",
                "Emby 封面已验证，但图片落盘路径查询失败",
                item_id=item_id,
                err=image_info_err,
            )
        ])
    return metadata, primary_image_info, None


def _save_emby_poster_sidecar_and_respond(
    app_mod,
    runtime: dict,
    *,
    target_item: dict,
    primary_image_info: dict,
    image_bytes: bytes,
    image_mode: str,
    image_spec: dict,
    replace_existing: bool,
    item_id: str,
    token: str,
    metadata: dict,
):
    if not replace_existing and app_mod._emby_primary_image_is_media_sidecar(
        target_item,
        primary_image_info,
        image_mode=image_mode,
    ):
        sidecar = {
            "path": str(primary_image_info.get("Path") or "").strip(),
            "filename": os.path.basename(str(primary_image_info.get("Path") or "")),
            "saved_by_emby": True,
        }
        sidecar_err = ""
    else:
        sidecar, sidecar_err = app_mod._save_emby_poster_sidecar(
            target_item,
            runtime.get("emby_cfg") or {},
            image_bytes,
            image_mode=image_mode,
            replace_existing=replace_existing,
        )
    if sidecar_err:
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line(
                "WARN",
                "poster_sidecar",
                "Emby 海报已更新，但媒体目录海报保存失败",
                item_id=item_id,
                title=metadata.get("item_name") or item_id,
                media_path=sidecar.get("media_path") or target_item.get("Path") or "-",
                err=sidecar_err,
            )
        ])
        if "媒体目录已经存在" in sidecar_err:
            return jsonify({
                "success": False,
                "conflict": "poster_exists",
                "can_replace": True,
                "existing_filename": image_spec["filename"],
                "emby_updated": True,
                "message": f"媒体目录已经存在 {image_spec['filename']}，请选择覆盖或跳过。",
            }), 409
        return jsonify({
            "success": True,
            "partial": True,
            "emby_updated": True,
            "message": f"Emby {image_spec['label']}已成功写入并通过图片校验；但 {image_spec['filename']} 未落盘：{sidecar_err}",
            "media_path": sidecar.get("media_path") or "",
            "attempted_directories": sidecar.get("attempted_directories") or [],
        })

    app_mod._delete_emby_poster_preview(token)
    app_mod._append_emby_manage_log([
        app_mod._emby_manage_log_line(
            "INFO",
            "poster_apply",
            "随机截帧海报已写入 Emby",
            item_id=item_id,
            title=metadata.get("item_name") or item_id,
            source=metadata.get("source_title") or metadata.get("source_item_id") or "-",
            position=metadata.get("position_label") or "-",
            poster_path=sidecar.get("path") or "-",
        )
    ])
    return jsonify({
        "success": True,
        "message": f"{image_spec['label']}已写入 Emby，并保存到媒体目录：{sidecar.get('filename') or image_spec['filename']}。",
        "item_id": item_id,
        "poster_path": sidecar.get("path") or "",
        "image_mode": image_mode,
        "image_type": image_spec["image_type"],
        "sidecar_filename": sidecar.get("filename") or image_spec["filename"],
    })


def register_emby_routes(flask_app, app_mod):
    login_required = app_mod.login_required
    _manual_poster_protected = app_mod._manual_poster_protected
    _local_poster_save = app_mod._local_poster_save

    @flask_app.route("/emby_manage", methods=["GET", "POST"], strict_slashes=False)
    @flask_app.route("/emby", methods=["GET", "POST"], strict_slashes=False)
    @login_required
    def emby_manage():
        config = app_mod.load_config()
        scan_duplicates = request.args.get("scan") == "duplicates"
        active_tab = request.args.get("tab") or "dashboard"
        active_tab = active_tab if active_tab in (
            "dashboard", "playback", "duplicates", "organize", "low_rating",
            "poster", "settings", "gap_fill", "role_localization", "danmu",
        ) else "dashboard"

        if request.method == "POST":
            action = (
                request.form.get("gap_fill_submit_action")
                or request.form.get("action")
                or ""
            ).strip()
            resp = _handle_emby_manage_post(app_mod, config, action)
            if resp is not None:
                return resp
        context = app_mod._build_emby_manage_context(config, scan_duplicates=scan_duplicates, active_tab=active_tab)
        context["active_tab"] = active_tab
        return render_template("emby_manage.html", **context)

    @flask_app.route("/emby_manage_scan_status", strict_slashes=False)
    @flask_app.route("/emby_scan_status", strict_slashes=False)
    @login_required
    def emby_scan_status():
        active_tab = request.args.get("tab") or "duplicates"
        active_tab = active_tab if active_tab in ("duplicates", "organize", "low_rating") else "duplicates"
        selected_library_ids = app_mod._parse_emby_library_ids(request.args.getlist("library_id"))
        year_filter = app_mod._emby_duplicate_year_filter_from_request_args()
        organize_filter = app_mod._emby_organize_filter_from_request_args()
        state = emby_duplicate_service._get_matching_emby_duplicate_scan_state_readonly(
            active_tab, selected_library_ids, year_filter, organize_filter
        )
        query = app_mod._emby_duplicate_scan_query(active_tab, selected_library_ids, year_filter, organize_filter)
        status = str(state.get("status") or "idle")
        return jsonify({
            "found": bool(state.get("matches")),
            "status": status,
            "done": status in ("success", "error", "stopped"),
            "message": state.get("message") or "",
            "error": state.get("error") or "",
            "scanned_count": int(state.get("scanned_count") or 0),
            "group_count": len(state.get("groups") or []) if isinstance(state.get("groups"), list) else 0,
            "updated_at": state.get("updated_at") or 0,
            "redirect_url": f"{url_for('emby_manage')}?{urlencode(query)}",
        })

    def _resolve_duplicate_scan_state_from_request():
        active_tab = request.args.get("tab") or "duplicates"
        active_tab = active_tab if active_tab in ("duplicates", "organize", "low_rating") else "duplicates"
        selected_library_ids = app_mod._parse_emby_library_ids(request.args.getlist("library_id"))
        year_filter = app_mod._emby_duplicate_year_filter_from_request_args()
        organize_filter = app_mod._emby_organize_filter_from_request_args()
        state = emby_duplicate_service._get_matching_emby_duplicate_scan_state_readonly(
            active_tab, selected_library_ids, year_filter, organize_filter
        )
        return state

    @flask_app.route("/api/emby/duplicate_scan/groups", methods=["GET", "POST"], strict_slashes=False)
    @login_required
    def api_emby_duplicate_scan_groups():
        state = _resolve_duplicate_scan_state_from_request()
        groups = state.get("groups") if (state.get("matches") and state.get("status") == "success" and isinstance(state.get("groups"), list)) else []
        body = request.get_json(silent=True) if request.method == "POST" else None
        body = body if isinstance(body, dict) else {}
        q = body.get("q") if "q" in body else request.args.get("q", "")
        page = body.get("page") if "page" in body else request.args.get("page", 1)
        page_size = body.get("page_size") if "page_size" in body else request.args.get("page_size", 30)
        rule_filter = body.get("filter") if isinstance(body.get("filter"), dict) else None
        page_data = emby_duplicate_service._build_emby_duplicate_groups_page(
            groups,
            query=str(q or ""),
            page=page,
            page_size=page_size,
            rule_filter=rule_filter,
        )
        return jsonify({
            "success": True,
            "found": bool(state.get("matches")),
            "status": str(state.get("status") or "idle"),
            **page_data,
        })

    @flask_app.route("/api/emby/duplicate_scan/group_detail", methods=["GET", "POST"], strict_slashes=False)
    @login_required
    def api_emby_duplicate_scan_group_detail():
        state = _resolve_duplicate_scan_state_from_request()
        groups = state.get("groups") if (state.get("matches") and state.get("status") == "success" and isinstance(state.get("groups"), list)) else []
        body = request.get_json(silent=True) if request.method == "POST" else None
        body = body if isinstance(body, dict) else {}
        raw_keys = []
        if isinstance(body.get("group_keys"), list):
            raw_keys.extend(body.get("group_keys"))
        if body.get("group_key"):
            raw_keys.append(body.get("group_key"))
        if not raw_keys:
            raw_keys.extend(request.args.getlist("group_key"))
        rule_filter = body.get("filter") if isinstance(body.get("filter"), dict) else None
        rows_by_key = emby_duplicate_service._get_emby_duplicate_group_rows(
            groups,
            raw_keys,
            rule_filter=rule_filter,
        )
        return jsonify({
            "success": True,
            "groups": rows_by_key,
        })

    @flask_app.route("/api/emby/duplicate_scan/match", methods=["POST"], strict_slashes=False)
    @login_required
    def api_emby_duplicate_scan_match():
        state = _resolve_duplicate_scan_state_from_request()
        groups = state.get("groups") if (state.get("matches") and state.get("status") == "success" and isinstance(state.get("groups"), list)) else []
        body = request.get_json(silent=True)
        body = body if isinstance(body, dict) else {}
        rule = body.get("rule") if isinstance(body.get("rule"), dict) else {}
        active_filter = body.get("active_filter") if isinstance(body.get("active_filter"), dict) else None
        selections = emby_duplicate_service._match_emby_duplicate_rule_selections(
            groups,
            rule,
            group_key=str(body.get("group_key") or ""),
            query=str(body.get("q") or ""),
            active_client_filter=active_filter,
        )
        return jsonify({
            "success": True,
            "count": len(selections),
            "selections": selections,
        })

    @flask_app.route("/api/emby/duplicate_scan/low_rating_items", methods=["GET", "POST"], strict_slashes=False)
    @login_required
    def api_emby_low_rating_items():
        state = _resolve_duplicate_scan_state_from_request()
        rows = state.get("groups") if (state.get("matches") and state.get("status") == "success" and isinstance(state.get("groups"), list)) else []
        body = request.get_json(silent=True) if request.method == "POST" else None
        body = body if isinstance(body, dict) else {}
        q = body.get("q") if "q" in body else request.args.get("q", "")
        media_type = body.get("media_type") if "media_type" in body else request.args.get("media_type", "")
        page = body.get("page") if "page" in body else request.args.get("page", 1)
        page_size = body.get("page_size") if "page_size" in body else request.args.get("page_size", 50)
        page_data = emby_duplicate_service._build_emby_low_rating_page(
            rows,
            query=str(q or ""),
            media_type=str(media_type or ""),
            page=page,
            page_size=page_size,
        )
        return jsonify({
            "success": True,
            "found": bool(state.get("matches")),
            "status": str(state.get("status") or "idle"),
            **page_data,
        })

    @flask_app.route("/api/emby/gap_fill/status")
    @login_required
    def emby_gap_fill_status():
        state = app_mod.get_emby_gap_fill_scheduler_state()
        summary = state.get("last_summary") if isinstance(state.get("last_summary"), dict) else {}
        return jsonify({
            "running": bool(state.get("running")),
            "paused": bool(state.get("paused")),
            "pause_requested": bool(state.get("pause_requested")),
            "status": str(state.get("last_status") or "idle"),
            "message": str(state.get("last_message") or ""),
            "summary": {
                "scanned": str(summary.get("scanned", 0) or 0),
                "missing": str(summary.get("missing", 0) or 0),
                "series_with_missing": str(summary.get("series_with_missing", 0) or 0),
                "missing_episodes": str(summary.get("missing_episodes", 0) or 0),
                "submitted": str(summary.get("submitted", 0) or 0),
                "pending": str(summary.get("pending", 0) or 0),
            },
            "missing_item_count": len(state.get("last_missing_items") or [])
            if isinstance(state.get("last_missing_items"), list) else 0,
        })

    @flask_app.route("/api/emby/gap_fill/moviepilot_downloaders")
    @login_required
    def emby_gap_fill_moviepilot_downloaders():
        """List MoviePilot downloader instances for the gap-fill downloader picker."""
        config = app_mod.load_config()
        drama_cfg = (config or {}).get("drama_calendar") or {}
        runtime = app_mod._resolve_moviepilot_sync_runtime(drama_cfg)
        base_url = str(runtime.get("base_url") or "").rstrip("/")
        token = str(runtime.get("api_token") or "").strip()
        if not runtime.get("enabled") or not base_url or not token:
            return jsonify({"ok": False, "message": "MoviePilot 同步未启用或未配置地址/API Token"}), 200
        timeout = max(5, min(30, int(runtime.get("timeout") or 15)))
        try:
            response = app_mod._requests_get(
                f"{base_url}/api/v1/download/clients",
                params={"token": token},
                timeout=timeout,
                proxy_scope="service",
            )
            response.raise_for_status()
            payload = response.json()
        except Exception as exc:
            return jsonify({"ok": False, "message": f"读取 MoviePilot 下载器失败（{type(exc).__name__}）"}), 200
        names = []
        for item in ((payload or {}).get("data") or []):
            name = str((item or {}).get("name") or "").strip() if isinstance(item, dict) else ""
            if name and name not in names:
                names.append(name)
        default_name = ""
        try:
            settings_response = app_mod._requests_get(
                f"{base_url}/api/v1/system/setting/Downloaders",
                params={"token": token},
                timeout=timeout,
                proxy_scope="service",
            )
            settings_payload = settings_response.json()
            for instance in (((settings_payload or {}).get("data") or {}).get("value") or []):
                if not isinstance(instance, dict):
                    continue
                if instance.get("default"):
                    default_name = str(instance.get("name") or "").strip()
                    break
        except Exception:
            default_name = ""
        saved = app_mod._normalize_emby_gap_fill_config(drama_cfg.get("emby_gap_fill")).get("moviepilot_downloader") or ""
        return jsonify({"ok": True, "downloaders": names, "default": default_name, "saved": saved})

    @flask_app.route("/api/emby/test_connection", methods=["POST"])
    @login_required
    def api_emby_test_connection():
        body = request.get_json(silent=True) or {}
        if not isinstance(body, dict):
            return jsonify({"success": False, "message": "无效的 JSON 请求"}), 400
        base_url = str(body.get("base_url") or "").strip().rstrip("/")
        api_key = str(body.get("api_key") or "").strip()
        requested_user = str(body.get("user_id") or "").strip()
        if not base_url or not api_key:
            return jsonify({"success": False, "message": "请先填写 Emby 地址与 API Key"}), 400
        ok, sys_info, err = app_mod._emby_request_json(base_url, api_key, "/System/Info", timeout=10)
        if not ok or not isinstance(sys_info, dict):
            return jsonify({"success": False, "message": f"Emby 连接失败：{err or '服务器无响应'}"}), 502
        server_name = str(sys_info.get("ServerName") or sys_info.get("Name") or "Emby").strip()
        version = str(sys_info.get("Version") or "").strip()
        resolved_user_id, user_err = app_mod._emby_resolve_user_id(base_url, api_key, requested_user, timeout=8)
        library_count = 0
        library_err = ""
        if resolved_user_id:
            libs, library_err = app_mod._emby_fetch_library_items(base_url, api_key, resolved_user_id, timeout=8)
            library_count = len(libs or [])
        elif user_err:
            return jsonify({
                "success": True,
                "server_name": server_name,
                "version": version,
                "user_id": "",
                "library_count": 0,
                "message": f"已连接 {server_name}{f' ({version})' if version else ''}，但用户解析失败：{user_err}",
            })
        msg = f"连接成功：{server_name}{f' ({version})' if version else ''} · 用户 {resolved_user_id} · {library_count} 个媒体库"
        if library_err:
            msg += f"（媒体库读取告警：{library_err}）"
        return jsonify({
            "success": True,
            "server_name": server_name,
            "version": version,
            "user_id": resolved_user_id,
            "library_count": library_count,
            "message": msg,
        })

    @flask_app.route("/api/emby/role_localization/status")
    @login_required
    def api_emby_role_localization_status():
        state = app_mod.get_emby_role_localization_state() or {}
        summary = state.get("summary") if isinstance(state.get("summary"), dict) else {}
        failures = app_mod.get_emby_role_localization_failure_items(limit=100) or []
        return jsonify({
            "running": bool(state.get("running")),
            "status": str(state.get("last_status") or "idle"),
            "message": str(state.get("last_message") or ""),
            "last_run_at": str(state.get("last_run_at") or ""),
            "summary": {
                "mode": str(summary.get("mode") or "incremental"),
                "scanned": int(summary.get("scanned", 0) or 0),
                "updated_items": int(summary.get("updated_items", 0) or 0),
                "translated_roles": int(summary.get("translated_roles", 0) or 0),
            },
            "failure_count": len(failures),
        })

    @flask_app.route("/api/emby/poster/items", methods=["GET"])
    @login_required
    @_manual_poster_protected("items")
    def api_emby_poster_items():
        runtime, runtime_err = app_mod._resolve_emby_poster_api_runtime(app_mod.load_config())
        if runtime_err:
            return jsonify({"success": False, "message": runtime_err}), 400

        raw_library_id = str(request.args.get("library_id") or "").strip()
        if raw_library_id and not app_mod._normalize_emby_poster_item_id(raw_library_id):
            return jsonify({"success": False, "message": "媒体库 ID 无效"}), 400
        try:
            start_index = max(0, int(request.args.get("start_index") or 0))
        except Exception:
            start_index = 0
        try:
            result_limit = max(1, min(int(request.args.get("limit") or 60), 100))
        except Exception:
            result_limit = 60
        try:
            scan_limit = max(100, min(int(request.args.get("scan_limit") or 2000), 10000))
        except Exception:
            scan_limit = 2000

        result, err = app_mod._emby_fetch_poster_candidates(
            runtime["base_url"],
            runtime["api_key"],
            runtime["user_id"],
            library_id=raw_library_id,
            search_term=request.args.get("q") or "",
            item_type=request.args.get("item_type") or "all",
            start_index=start_index,
            result_limit=result_limit,
            scan_limit=scan_limit,
            emby_cfg=runtime.get("emby_cfg") or {},
            image_mode=request.args.get("image_mode") or "auto",
            poster_filter=request.args.get("poster_filter") or "missing",
        )
        if err:
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line("WARN", "poster_list", "缺海报媒体查询失败", err=err)
            ])
            return jsonify({"success": False, "message": err}), 502
        return jsonify({"success": True, **result})

    @flask_app.route("/api/emby/poster/preview", methods=["POST"])
    @login_required
    @_manual_poster_protected("preview")
    def api_emby_poster_preview():
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return jsonify({"success": False, "message": "无效的 JSON 请求"}), 400
        item_id = app_mod._normalize_emby_poster_item_id(body.get("item_id"))
        if not item_id:
            return jsonify({"success": False, "message": "媒体 ID 无效"}), 400
        image_mode = app_mod._normalize_emby_poster_image_mode(body.get("image_mode"))
        image_spec = app_mod._emby_poster_image_spec(image_mode)
        replace_existing = body.get("replace_existing") is True

        runtime, runtime_err = app_mod._resolve_emby_poster_api_runtime(app_mod.load_config())
        if runtime_err:
            return jsonify({"success": False, "message": runtime_err}), 400
        target_item, detail_err = app_mod._emby_fetch_poster_item_detail(
            runtime["base_url"],
            runtime["api_key"],
            runtime["user_id"],
            item_id,
        )
        if not target_item:
            return jsonify({"success": False, "message": detail_err or "媒体详情查询失败"}), 502
        target_type = str(target_item.get("Type") or "").strip()
        if not replace_existing and target_type == "Folder" and app_mod._emby_folder_has_image_file(
            target_item,
            runtime.get("emby_cfg") or {},
            image_mode,
            allow_cloud_mounts=True,
        ):
            return jsonify({
                "success": False,
                "message": f"该文件夹中已经存在 {image_spec['filename']}，列表可能已过期，请重新查询。",
            }), 409
        if not replace_existing and target_type != "Folder" and app_mod._emby_item_has_image_type(target_item, image_spec["image_type"]):
            return jsonify({
                "success": False,
                "message": f"该媒体已经有{image_spec['label']}，列表可能已过期，请重新查询。",
            }), 409

        preview, preview_err = app_mod._create_emby_poster_preview(
            runtime["base_url"],
            runtime["api_key"],
            runtime["user_id"],
            target_item,
            image_mode=image_mode,
            fast_mode=body.get("fast_mode") is True,
            allow_existing=replace_existing,
        )
        if preview_err or not preview:
            unplayable = app_mod._emby_poster_error_is_unplayable(preview_err)
            source_item_id = app_mod._normalize_emby_poster_item_id(preview.get("source_item_id"))
            source_item_type = str(preview.get("source_item_type") or "").strip().lower()
            delete_item_id = source_item_id if source_item_type == "movie" else ""
            delete_item_name = str(preview.get("source_title") or "").strip()
            if not delete_item_id and target_type.lower() == "movie":
                delete_item_id = item_id
                delete_item_name = str(target_item.get("Name") or item_id).strip()
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line(
                    "WARN",
                    "poster_preview",
                    "随机海报截取失败",
                    item_id=item_id,
                    title=target_item.get("Name") or item_id,
                    err=preview_err,
                )
            ])
            return jsonify({
                "success": False,
                "message": preview_err or "随机海报截取失败",
                "deletable": bool(unplayable and delete_item_id),
                "delete_item_id": delete_item_id if unplayable else "",
                "delete_item_name": delete_item_name if unplayable else "",
            }), 422

        image_spec = app_mod._emby_poster_image_spec(
            preview.get("image_mode") or app_mod._resolve_emby_poster_image_mode(image_mode, target_item)
        )
        preview_url = url_for("emby_poster_preview_image", token=preview["token"])
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line(
                "INFO",
                "poster_preview",
                "随机海报预览已生成",
                item_id=item_id,
                title=preview.get("item_name") or item_id,
                source=preview.get("source_title") or preview.get("source_item_id") or "-",
                position=preview.get("position_label") or "-",
                selection=preview.get("selection_label") or "-",
            )
        ])
        return jsonify({
            "success": True,
            "token": preview["token"],
            "preview_url": f"{preview_url}?v={int(time.time())}",
            "position_seconds": preview.get("position_seconds") or 0,
            "position_label": preview.get("position_label") or "",
            "selection_label": preview.get("selection_label") or "",
            "face_count": int(preview.get("face_count") or 0),
            "person_count": int(preview.get("person_count") or 0),
            "candidate_count": int(preview.get("candidate_count") or 0),
            "source_item_id": preview.get("source_item_id") or "",
            "source_title": preview.get("source_title") or "",
            "image_mode": image_spec["mode"],
            "requested_image_mode": image_mode,
            "image_type": preview.get("image_type") or image_spec["image_type"],
            "sidecar_filename": preview.get("sidecar_filename") or image_spec["filename"],
            "width": int(preview.get("width") or image_spec["width"]),
            "height": int(preview.get("height") or image_spec["height"]),
        })

    @flask_app.route("/api/emby/poster/current/<item_id>.jpg", methods=["GET"])
    @login_required
    def emby_poster_current_image(item_id: str):
        iid = app_mod._normalize_emby_poster_item_id(item_id)
        if not iid:
            return jsonify({"success": False, "message": "媒体 ID 无效"}), 400
        runtime, runtime_err = app_mod._resolve_emby_poster_api_runtime(app_mod.load_config())
        if runtime_err:
            return jsonify({"success": False, "message": runtime_err}), 400
        item, detail_err = app_mod._emby_fetch_poster_item_detail(
            runtime["base_url"], runtime["api_key"], runtime["user_id"], iid,
        )
        if not item:
            return jsonify({"success": False, "message": detail_err or "媒体详情查询失败"}), 404
        if str(item.get("Type") or "").strip() == "Folder":
            media_path = app_mod._emby_poster_storage_path(item)
            raw_candidates = app_mod._emby_poster_sidecar_candidates(media_path, runtime.get("emby_cfg") or {})
            local_candidates = app_mod._emby_poster_scan_candidates(raw_candidates, allow_cloud_mounts=False)
            for candidate in local_candidates:
                directory = str(candidate.get("path") or "").strip()
                for filename in app_mod._emby_poster_image_spec("portrait")["alternate_filenames"]:
                    image_path = os.path.join(directory, filename)
                    if os.path.isfile(image_path):
                        return send_file(image_path, mimetype="image/jpeg", conditional=True, max_age=300)
        base = runtime["base_url"].rstrip("/")
        path = f"/Items/{quote(iid, safe='')}/Images/Primary"
        try:
            response = app_mod._requests_get(
                f"{base}{path}",
                params={"api_key": runtime["api_key"], "maxWidth": "600", "quality": "90"},
                headers={"X-Emby-Token": runtime["api_key"], "Accept": "image/*"},
                timeout=20,
                proxy_scope="service",
            )
        except Exception as exc:
            return jsonify({"success": False, "message": f"读取现有海报失败：{exc}"}), 502
        if int(getattr(response, "status_code", 0) or 0) >= 400:
            return jsonify({"success": False, "message": "Emby 现有海报读取失败"}), 502
        content = bytes(getattr(response, "content", b"") or b"")
        if not content or len(content) > 12 * 1024 * 1024:
            return jsonify({"success": False, "message": "Emby 海报为空或过大"}), 502
        raw_mime = str((getattr(response, "headers", {}) or {}).get("Content-Type") or "").split(";", 1)[0].strip().lower()
        safe_mime = raw_mime if raw_mime in ("image/jpeg", "image/png", "image/webp", "image/gif") else "image/jpeg"
        resp = Response(content, mimetype=safe_mime)
        resp.headers["Cache-Control"] = "private, max-age=300"
        return resp

    @flask_app.route("/api/emby/item/<item_id>/primary-image", methods=["GET"])
    @login_required
    def emby_item_primary_image(item_id: str):
        iid = app_mod._normalize_emby_poster_item_id(item_id)
        if not iid:
            return jsonify({"success": False, "message": "媒体 ID 无效"}), 400

        config = app_mod.load_config()
        drama_cfg = config.get("drama_calendar") if isinstance(config, dict) else {}
        emby_cfg = app_mod._normalize_emby_gap_fill_config((drama_cfg or {}).get("emby_gap_fill"))
        base_url = str(emby_cfg.get("base_url") or "").strip().rstrip("/")
        api_key = str(emby_cfg.get("api_key") or "").strip()
        if not base_url or not api_key:
            return jsonify({"success": False, "message": "Emby 地址或 API Key 未配置"}), 400

        try:
            height = max(120, min(int(request.args.get("h") or 420), 1200))
        except Exception:
            height = 420
        params = {
            "api_key": api_key,
            "maxHeight": str(height),
            "quality": "90",
        }
        image_tag = str(request.args.get("tag") or "").strip()[:200]
        if image_tag:
            params["tag"] = image_tag
        candidate_urls = [f"{base_url}/Items/{quote(iid, safe='')}/Images/Primary"]
        if not base_url.lower().endswith("/emby"):
            candidate_urls.append(f"{base_url}/emby/Items/{quote(iid, safe='')}/Images/Primary")
        response = None
        last_exc_type = ""
        for idx, target_url in enumerate(candidate_urls):
            try:
                response = app_mod._requests_get(
                    target_url,
                    params=params,
                    headers={"X-Emby-Token": api_key, "Accept": "image/*"},
                    timeout=15,
                    stream=True,
                    proxy_scope="service",
                )
            except Exception as exc:
                last_exc_type = type(exc).__name__
                response = None
                break
            status_code = int(getattr(response, "status_code", 0) or 0)
            if status_code == 404 and idx == 0 and len(candidate_urls) > 1:
                try:
                    close_fn = getattr(response, "close", None)
                    if callable(close_fn):
                        close_fn()
                except Exception:
                    pass
                response = None
                continue
            break
        if response is None:
            return jsonify({"success": False, "message": f"读取 Emby 海报失败：{last_exc_type or '连接异常'}"}), 502
        try:
            if int(getattr(response, "status_code", 0) or 0) >= 400:
                return jsonify({"success": False, "message": "Emby 海报读取失败"}), 502
            max_bytes = 12 * 1024 * 1024
            iter_content = getattr(response, "iter_content", None)
            if callable(iter_content):
                chunks = []
                total = 0
                for chunk in iter_content(chunk_size=65536):
                    if not chunk:
                        continue
                    total += len(chunk)
                    if total > max_bytes:
                        return jsonify({"success": False, "message": "Emby 海报为空或过大"}), 502
                    chunks.append(chunk)
                content = b"".join(chunks)
            else:
                content = bytes(getattr(response, "content", b"") or b"")
                if len(content) > max_bytes:
                    return jsonify({"success": False, "message": "Emby 海报为空或过大"}), 502
            if not content:
                return jsonify({"success": False, "message": "Emby 海报为空或过大"}), 502
            raw_mime = str((getattr(response, "headers", {}) or {}).get("Content-Type") or "").split(";", 1)[0].strip().lower()
            safe_mime = raw_mime if raw_mime in ("image/jpeg", "image/png", "image/webp", "image/gif") else "image/jpeg"
        finally:
            try:
                close_fn = getattr(response, "close", None)
                if callable(close_fn):
                    close_fn()
            except Exception:
                pass

        image_response = Response(content, mimetype=safe_mime)
        image_response.headers["Cache-Control"] = "private, max-age=300"
        image_response.headers["X-Content-Type-Options"] = "nosniff"
        return image_response

    @flask_app.route("/api/emby/poster/delete", methods=["POST"])
    @login_required
    def api_emby_poster_delete():
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return jsonify({"success": False, "message": "无效的 JSON 请求"}), 400
        item_id = app_mod._normalize_emby_poster_item_id(body.get("item_id"))
        if not item_id:
            return jsonify({"success": False, "message": "媒体 ID 无效"}), 400
        config = app_mod.load_config()
        runtime, runtime_err = app_mod._resolve_emby_poster_api_runtime(config)
        if runtime_err:
            return jsonify({"success": False, "message": runtime_err}), 400
        target_item, detail_err = app_mod._emby_fetch_poster_item_detail(
            runtime["base_url"],
            runtime["api_key"],
            runtime["user_id"],
            item_id,
        )
        if not target_item:
            return jsonify({"success": False, "message": detail_err or "媒体详情查询失败"}), 502
        target_type = str(target_item.get("Type") or "").strip().lower()
        if target_type != "movie":
            return jsonify({"success": False, "message": "仅允许删除无法预览的电影媒体，剧集和文件夹请单独处理"}), 400
        ok, err = app_mod._delete_emby_version_via_emby(
            config,
            action="item",
            item_id=item_id,
        )
        if not ok:
            return jsonify({"success": False, "message": err or "删除 Emby 媒体失败", "item_id": item_id}), 400
        return jsonify({
            "success": True,
            "message": f"已删除无法预览的电影：{target_item.get('Name') or item_id}",
            "item_id": item_id,
        })

    @flask_app.route("/api/emby/poster/preview/<token>.jpg", methods=["GET"])
    @login_required
    def emby_poster_preview_image(token: str):
        _, image_path, err = app_mod._load_emby_poster_preview(token)
        if err or not image_path:
            return jsonify({"success": False, "message": err or "海报预览不存在"}), 404
        response = send_file(image_path, mimetype="image/jpeg", conditional=True, max_age=0)
        response.headers["Cache-Control"] = "private, no-store, max-age=0"
        return response

    @flask_app.route("/api/emby/poster/apply", methods=["POST"])
    @login_required
    @_local_poster_save
    def api_emby_poster_apply():
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return jsonify({"success": False, "message": "无效的 JSON 请求"}), 400
        token = str(body.get("token") or "").strip().lower()
        metadata, image_path, preview_err = app_mod._load_emby_poster_preview(token)
        if preview_err:
            return jsonify({"success": False, "message": preview_err}), 404

        runtime, runtime_err = app_mod._resolve_emby_poster_api_runtime(app_mod.load_config())
        if runtime_err:
            return jsonify({"success": False, "message": runtime_err}), 400
        if metadata.get("server_signature") != app_mod._emby_poster_server_signature(
            runtime["base_url"],
            runtime["api_key"],
        ):
            return jsonify({
                "success": False,
                "message": "Emby 连接配置已变化，请重新生成海报预览。",
            }), 409

        item_id = app_mod._normalize_emby_poster_item_id(metadata.get("item_id"))
        requested_item_id = app_mod._normalize_emby_poster_item_id(body.get("item_id"))
        if not item_id or (requested_item_id and requested_item_id != item_id):
            return jsonify({"success": False, "message": "海报预览与目标媒体不匹配"}), 400
        target_item, detail_err = app_mod._emby_fetch_poster_item_detail(
            runtime["base_url"],
            runtime["api_key"],
            runtime["user_id"],
            item_id,
        )
        if not target_item:
            return jsonify({"success": False, "message": detail_err or "媒体详情查询失败"}), 502
        preview_already_uploaded = bool(metadata.get("emby_applied_at"))
        replace_existing = body.get("replace_existing") is True
        image_mode = app_mod._normalize_emby_poster_image_mode(metadata.get("image_mode") or "portrait")
        image_spec = app_mod._emby_poster_image_spec(image_mode)
        target_type = str(target_item.get("Type") or "").strip()
        if not replace_existing and target_type == "Folder" and not preview_already_uploaded and app_mod._emby_folder_has_image_file(
            target_item,
            runtime.get("emby_cfg") or {},
            image_mode,
            allow_cloud_mounts=True,
        ):
            return jsonify({
                "success": False,
                "conflict": "poster_exists",
                "can_replace": True,
                "existing_filename": image_spec["filename"],
                "message": f"该文件夹中已经存在 {image_spec['filename']}，请选择覆盖或跳过。",
            }), 409
        target_has_image = app_mod._emby_item_has_image_type(target_item, image_spec["image_type"])
        replace_folder_image = target_type == "Folder" and not preview_already_uploaded
        if target_has_image and not preview_already_uploaded and not replace_folder_image and not replace_existing:
            return jsonify({
                "success": False,
                "message": f"该媒体已经有{image_spec['label']}，为避免覆盖现有图片已停止写入。",
            }), 409

        try:
            with open(image_path, "rb") as handle:
                image_bytes = handle.read(12 * 1024 * 1024 + 1)
        except Exception as exc:
            return jsonify({
                "success": False,
                "message": f"读取海报预览失败：{type(exc).__name__}: {exc}",
            }), 500
        if not image_bytes or len(image_bytes) > 12 * 1024 * 1024:
            return jsonify({"success": False, "message": "海报预览为空或超过 12MB"}), 400

        target_item = app_mod._emby_enrich_poster_storage_detail(
            runtime["base_url"],
            runtime["api_key"],
            target_item,
        )
        if not replace_existing:
            existing_sidecar, existing_sidecar_err = app_mod._find_emby_poster_sidecar(
                target_item,
                runtime.get("emby_cfg") or {},
                image_mode=image_mode,
            )
            existing_path = str(existing_sidecar.get("path") or "").strip()
            same_sidecar = False
            if existing_path:
                try:
                    same_sidecar = app_mod._emby_file_sha256(existing_path) == hashlib.sha256(image_bytes).hexdigest()
                except Exception:
                    same_sidecar = False
            if existing_path and not same_sidecar:
                existing_filename = existing_sidecar.get("filename") or os.path.basename(existing_path)
                return jsonify({
                    "success": False,
                    "conflict": "poster_exists",
                    "can_replace": True,
                    "existing_filename": existing_filename,
                    "message": f"媒体目录已经存在 {existing_filename}，请选择覆盖或跳过。",
                }), 409
            if existing_sidecar_err:
                app_mod._append_emby_manage_log([
                    app_mod._emby_manage_log_line(
                        "WARN",
                        "poster_sidecar",
                        "媒体目录海报预检失败，将在 Emby 写入后重试落盘",
                        item_id=item_id,
                        err=existing_sidecar_err,
                    )
                ])

        should_upload = not target_has_image or replace_folder_image or (replace_existing and not preview_already_uploaded)
        metadata, primary_image_info, err_resp = _upload_and_verify_emby_poster(
            app_mod,
            runtime,
            item_id=item_id,
            token=token,
            metadata=metadata,
            image_bytes=image_bytes,
            image_spec=image_spec,
            should_upload=should_upload,
        )
        if err_resp is not None:
            return err_resp

        return _save_emby_poster_sidecar_and_respond(
            app_mod,
            runtime,
            target_item=target_item,
            primary_image_info=primary_image_info,
            image_bytes=image_bytes,
            image_mode=image_mode,
            image_spec=image_spec,
            replace_existing=replace_existing,
            item_id=item_id,
            token=token,
            metadata=metadata,
        )

    @flask_app.route("/api/emby/role_localization/test_ai", methods=["POST"])
    @login_required
    def api_test_emby_role_localization_ai():
        body = request.get_json(silent=True)
        if body is None:
            body = {}
        if not isinstance(body, dict):
            return jsonify({"success": False, "message": "无效的 JSON 请求"}), 400
        config = app_mod.load_config()
        drama_cfg = config.get("drama_calendar") or {}
        role_cfg = app_mod._emby_role_localization_cfg_from_payload(
            drama_cfg.get("emby_role_localization"),
            body,
            drama_cfg.get("emby_gap_fill"),
        )
        result = app_mod._test_role_localization_ai_translation(role_cfg)
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line(
                "INFO" if result.get("success") else "WARN",
                "role_localization",
                "AI 翻译测试成功" if result.get("success") else "AI 翻译测试失败",
                model=result.get("model") or "",
                base_url=result.get("base_url") or "",
                result=result.get("sample_result") or "",
                stream="yes" if result.get("stream_used") else "no",
                err="" if result.get("success") else (result.get("message") or ""),
            )
        ])
        if result.get("success"):
            return jsonify(result)
        status_code = 400 if result.get("error") == "missing_api_key" else 502
        return jsonify(result), status_code

    @flask_app.route("/api/danmu_webhook", methods=["POST"])
    @flask_app.route("/api/danmu_webhook/<source>", methods=["POST"])
    def api_danmu_webhook(source: str = "emby"):
        config = app_mod.load_config()
        drama_cfg = config.get("drama_calendar") if isinstance(config.get("drama_calendar"), dict) else {}
        emby_cfg = app_mod._normalize_emby_gap_fill_config((drama_cfg or {}).get("emby_gap_fill"))
        danmu_cfg = app_mod._normalize_danmu_auto_download_config(
            (drama_cfg or {}).get("danmu_auto_download"),
            (drama_cfg or {}).get("emby_gap_fill"),
        )

        if not bool(danmu_cfg.get("danmu_api_enabled")):
            return jsonify({"success": False, "message": "弹幕 API 自动触发未启用"}), 403

        expected_key = str(danmu_cfg.get("danmu_webhook_api_key") or "").strip()
        if not expected_key:
            return jsonify({"success": False, "message": "未配置 Webhook 鉴权 Key"}), 400

        provided_key = (
            (request.args.get("api_key") or "").strip()
            or (request.headers.get("X-Danmu-Webhook-Key") or "").strip()
            or (request.headers.get("X-Webhook-Api-Key") or "").strip()
        )
        if not provided_key or not secrets.compare_digest(provided_key, expected_key):
            return jsonify({"success": False, "message": "Webhook API Key 无效"}), 401

        payload, payload_err = app_mod._parse_webhook_payload(request)
        if payload_err:
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line("WARN", "danmu_auto", "Webhook 请求体解析失败", err=payload_err)
            ])
            return jsonify({"success": False, "message": payload_err}), 400

        source_norm = str(source or "").strip().lower()
        if source_norm not in ("emby", "jellyfin", "auto"):
            source_norm = "auto"
        if source_norm == "auto":
            if "NotificationType" in payload or "ItemType" in payload:
                source_norm = "jellyfin"
            else:
                source_norm = "emby"

        media_info = app_mod._extract_danmu_media_info_from_webhook(payload, source_norm)
        event_name = str(media_info.get("event_name") or "").strip()
        trigger_kind = app_mod._classify_danmu_trigger_kind(event_name, danmu_cfg)
        if not trigger_kind:
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line(
                    "INFO",
                    "danmu_auto",
                    "Webhook 事件未命中触发规则，已忽略",
                    event=event_name or "-",
                    source=source_norm,
                )
            ])
            return jsonify({
                "success": True,
                "status": "ignored",
                "message": "事件未命中触发规则",
                "event": event_name,
            }), 202

        if source_norm == "emby" and str(media_info.get("item_id") or "").strip():
            media_info, enrich_err = app_mod._enrich_danmu_media_info_with_emby_detail(emby_cfg, media_info)
            if enrich_err:
                app_mod._append_emby_manage_log([
                    app_mod._emby_manage_log_line(
                        "WARN",
                        "danmu_auto",
                        "读取 Emby 条目详情失败，继续使用 webhook 原始字段",
                        err=enrich_err,
                        item_id=media_info.get("item_id") or "-",
                    )
                ])

        excluded_library_id = app_mod._match_danmu_excluded_library(danmu_cfg, emby_cfg, media_info)
        if excluded_library_id:
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line(
                    "INFO",
                    "danmu_auto",
                    "媒体库已在弹幕自动下载排除列表中，已忽略",
                    library_id=excluded_library_id,
                    title=media_info.get("title") or "-",
                    event=event_name or "-",
                )
            ])
            return jsonify({
                "success": True,
                "status": "ignored",
                "message": "当前媒体库已排除弹幕自动下载",
                "event": event_name,
                "library_id": excluded_library_id,
            }), 202

        inflight_key = "|".join([
            source_norm,
            str(media_info.get("item_id") or media_info.get("title") or ""),
            trigger_kind,
            str(media_info.get("season_number") or ""),
            str(media_info.get("episode_number") or ""),
        ])
        with _DANMU_WEBHOOK_INFLIGHT_LOCK:
            if inflight_key in _DANMU_WEBHOOK_INFLIGHT:
                return jsonify({
                    "success": True,
                    "status": "skipped",
                    "message": "相同弹幕触发任务正在处理中，已去重跳过",
                }), 202
            _DANMU_WEBHOOK_INFLIGHT.add(inflight_key)

        def _execute_webhook_trigger():
            try:
                res = app_mod._trigger_danmu_auto_download(danmu_cfg, emby_cfg, media_info, trigger_kind)
                res_msg = str(res.get("message") or "").strip()
                lvl = "INFO" if res.get("ok") else ("WARN" if res.get("status") == "ignored" else "ERROR")
                app_mod._append_emby_manage_log([
                    app_mod._emby_manage_log_line(
                        lvl,
                        "danmu_auto",
                        res_msg or "弹幕自动下载触发完成",
                        event=event_name or "-",
                        source=source_norm,
                        type=media_info.get("media_type") or "-",
                        title=media_info.get("title") or "-",
                        season=(
                            f"S{int(media_info.get('season_number')):02d}"
                            if app_mod._coerce_season_int(media_info.get("season_number"))
                            else ""
                        ),
                        trigger=trigger_kind,
                        note="; ".join([
                            str(item.get("task_id") or "").strip() or str(item.get("message") or "").strip()
                            for item in (res.get("tasks") or [])[:3]
                            if isinstance(item, dict)
                        ]),
                        err="; ".join([str(v) for v in (res.get("errors") or [])[:2]]),
                    )
                ])
                return res
            finally:
                with _DANMU_WEBHOOK_INFLIGHT_LOCK:
                    _DANMU_WEBHOOK_INFLIGHT.discard(inflight_key)

        run_async = (
            str(request.args.get("async") or "").strip() == "1"
            or str(request.headers.get("X-Webhook-Async") or "").strip() == "1"
            or bool(danmu_cfg.get("danmu_webhook_async"))
        )
        if run_async:
            threading.Thread(
                target=_execute_webhook_trigger,
                name="danmu-webhook-async",
                daemon=True,
            ).start()
            return jsonify({
                "success": True,
                "status": "accepted",
                "message": "弹幕触发任务已提交后台处理",
                "event": event_name,
                "trigger": trigger_kind,
            }), 202

        result = _execute_webhook_trigger()
        result_message = str(result.get("message") or "").strip()

        status_code = 200 if result.get("ok") else 500
        if result.get("status") in ("ignored", "skipped"):
            status_code = 202
        return jsonify({
            "success": bool(result.get("ok")),
            "status": result.get("status") or ("ok" if result.get("ok") else "error"),
            "message": result_message or "",
            "event": event_name,
            "trigger": trigger_kind,
            "media": {
                "type": media_info.get("media_type") or "",
                "title": media_info.get("title") or "",
                "tmdb_id": media_info.get("tmdb_id") or "",
                "season": media_info.get("season_number"),
                "episode": media_info.get("episode_number"),
            },
            "tasks": result.get("tasks") or [],
            "errors": result.get("errors") or [],
        }), status_code
