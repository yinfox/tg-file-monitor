"""Extension configuration, Guangya, Huangguo, AVdb & proxy configuration routes."""

from __future__ import annotations

import json
import os
import re
import threading
import time
from typing import Optional

from flask import flash, jsonify, redirect, render_template, request, session, url_for

from app.routes.config_form_helpers import (
    apply_115_form,
    apply_bot_form,
    apply_download_risk_control_form,
    apply_guangya_flash_import_form,
    apply_guangya_form,
    apply_self_service_form,
)


def _build_local_rename_transform(pattern: str, replacement: str, mode: str = "regex"):
    """Build one shared filename transformer for preview and apply actions."""
    raw_pattern = str(pattern or "")
    raw_replacement = str(replacement or "")
    normalized_mode = (
        "literal"
        if str(mode or "").strip().lower() in {"literal", "text", "plain", "direct"}
        else "regex"
    )
    if normalized_mode == "literal":
        if not raw_pattern:
            return lambda filename, serial: filename

        def transform(filename: str, serial: int) -> str:
            if raw_pattern not in filename:
                return filename
            return filename.replace(
                raw_pattern,
                raw_replacement.replace("{n}", str(serial)),
            )

        return transform

    if not raw_pattern:
        return lambda filename, serial: filename

    try:
        compiled = re.compile(raw_pattern)
    except re.error as exc:
        raise ValueError(f"重命名正则无效：{exc}") from exc

    def transform(filename: str, serial: int) -> str:
        return compiled.sub(raw_replacement.replace("{n}", str(serial)), filename)

    return transform


def _resolve_local_rename_target(rename_transform, filename: str, index: int, occupied: set, replacement: str):
    serial = index
    target_name = rename_transform(filename, serial)
    if "{n}" not in str(replacement or ""):
        return target_name, bool(target_name and target_name in occupied)
    while target_name and target_name in occupied:
        serial += 1
        target_name = rename_transform(filename, serial)
    return target_name, False


def _natural_sort_key(filename: str) -> list:
    return [int(part) if part.isdigit() else part.casefold() for part in re.split(r"(\d+)", filename)]


def _handle_ext_update_monitor_settings(app_mod, config: dict) -> tuple[str, bool]:
    raw_limit = (request.form.get("startup_tv_whitelist_scan_limit") or "").strip()
    raw_existing = config.get("startup_tv_whitelist_scan_limit", 20)
    try:
        fallback_limit = 20 if raw_existing is None or str(raw_existing).strip() == "" else int(raw_existing)
    except (TypeError, ValueError):
        fallback_limit = 20
    try:
        limit = int(raw_limit) if raw_limit != "" else fallback_limit
    except Exception:
        limit = fallback_limit
        flash("启动回溯条数必须是整数，已保留原值。", "warning")
    limit = max(0, min(limit, 200))
    config["startup_tv_whitelist_scan_limit"] = limit
    app_mod.save_config(config)
    flash("监控启动回溯设置已更新！", "success")
    return "section-startup", True


def _handle_ext_rename_local_files(app_mod) -> Optional[dict]:
    raw_dir = (request.form.get("rename_directory") or "").strip()
    if not raw_dir:
        flash("请先选择或填写本地目录。", "error")
        return None
    directory = os.path.abspath(os.path.expanduser(raw_dir))
    pattern = request.form.get("rename_pattern") or ""
    replacement = request.form.get("rename_replacement") or ""
    rename_mode = request.form.get("rename_mode") or "regex"
    try:
        rename_transform = _build_local_rename_transform(pattern, replacement, rename_mode)
    except ValueError as exc:
        flash(str(exc), "error")
        return None
    if not os.path.isdir(directory):
        flash("本地目录不存在或不可访问。", "error")
        return None
    files = sorted(
        (entry for entry in os.scandir(directory) if entry.is_file()),
        key=lambda entry: _natural_sort_key(entry.name),
    )
    renamed = skipped = 0
    details = []
    occupied = {entry.name for entry in files}
    scan_all = not str(pattern or "").strip()
    for index, entry in enumerate(files, 1):
        if not scan_all and rename_transform(entry.name, index) == entry.name:
            continue
        occupied.discard(entry.name)
        target_name, conflict = _resolve_local_rename_target(
            rename_transform, entry.name, index, occupied, replacement
        )
        if not target_name or target_name == entry.name:
            skipped += 1
            details.append({"source": entry.name, "target": target_name or "", "status": "skipped"})
            continue
        target = os.path.join(directory, target_name)
        if conflict or os.path.exists(target):
            skipped += 1
            details.append({"source": entry.name, "target": target_name, "status": "conflict"})
            continue
        os.replace(entry.path, target)
        occupied.add(target_name)
        renamed += 1
        details.append({"source": entry.name, "target": target_name, "status": "renamed"})
    flash(f"本地文件重命名完成：成功 {renamed} 个，跳过 {skipped} 个。", "success")
    return {"directory": directory, "items": details, "renamed": renamed, "skipped": skipped, "applied": True}


def _handle_ext_rename_local_preview():
    raw_dir = (request.form.get("rename_directory") or "").strip()
    if not raw_dir:
        return jsonify({"success": False, "message": "请先选择或填写本地目录。"}), 400
    directory = os.path.abspath(os.path.expanduser(raw_dir))
    pattern = request.form.get("rename_pattern") or ""
    replacement = request.form.get("rename_replacement") or ""
    rename_mode = request.form.get("rename_mode") or "regex"
    try:
        rename_transform = _build_local_rename_transform(pattern, replacement, rename_mode)
    except ValueError as exc:
        return jsonify({"success": False, "message": str(exc)}), 400
    if not os.path.isdir(directory):
        return jsonify({"success": False, "message": "本地目录不存在或不可访问。"}), 400
    files = sorted(
        (entry for entry in os.scandir(directory) if entry.is_file()),
        key=lambda entry: _natural_sort_key(entry.name),
    )
    items = []
    occupied = {entry.name for entry in files}
    scan_all = not str(pattern or "").strip()
    for index, entry in enumerate(files, 1):
        if not scan_all and rename_transform(entry.name, index) == entry.name:
            continue
        occupied.discard(entry.name)
        target_name, conflict = _resolve_local_rename_target(
            rename_transform, entry.name, index, occupied, replacement
        )
        if target_name:
            occupied.add(target_name)
        items.append(
            {
                "source": entry.name,
                "target": target_name,
                "changed": bool(target_name and target_name != entry.name),
                "conflict": conflict,
            }
        )
    return jsonify({"success": True, "directory": directory, "items": items})


def _handle_ext_update_bot(app_mod, config: dict) -> str:
    apply_bot_form(app_mod, config)
    return "section-bot"


def _handle_ext_update_guangya(app_mod, config: dict) -> str:
    apply_guangya_form(app_mod, config, restart_bot_if_running=True)
    return "section-guangya"


def _handle_ext_import_guangya_flash_json(app_mod, config: dict) -> str:
    apply_guangya_flash_import_form(app_mod, config, include_progress_hint=True)
    return "section-guangya"


def _handle_ext_update_self_service(app_mod, config: dict) -> str:
    apply_self_service_form(app_mod, config)
    return "section-self-service"


def _handle_ext_update_huangguo_short_drama(app_mod, config: dict) -> str:
    current_cfg = app_mod._normalize_huangguo_short_drama_config(config.get("huangguo_short_drama"))
    raw_cfg = {
        "enabled": request.form.get("huangguo_short_drama_enabled") == "on",
        "category_url": (
            request.form.get("huangguo_short_drama_category_url")
            or current_cfg.get("category_url")
            or app_mod.HUANGGUO_DEFAULT_CATEGORY_URL
        ).strip(),
        "category_urls": request.form.get("huangguo_short_drama_category_urls") or None,
        "enabled_categories": [
            key
            for key in app_mod.HUANGGUO_CATEGORY_KEYS
            if request.form.get(f"huangguo_short_drama_category_{key}") == "on"
        ],
        "interval_minutes": request.form.get("huangguo_short_drama_interval_minutes"),
        "cron_expr": request.form.get("huangguo_short_drama_cron_expr") or "",
        "max_pages": request.form.get("huangguo_short_drama_max_pages"),
        "max_series": request.form.get("huangguo_short_drama_max_series"),
        "max_episodes": request.form.get("huangguo_short_drama_max_episodes"),
        "incremental_stop_after": request.form.get("huangguo_short_drama_incremental_stop_after"),
        "save_path": (
            request.form.get("huangguo_short_drama_save_path") or current_cfg.get("save_path") or ""
        ).strip(),
        "quality_mode": (
            request.form.get("huangguo_short_drama_quality_mode")
            or current_cfg.get("quality_mode")
            or "balanced_hd"
        ),
        "request_timeout_seconds": request.form.get("huangguo_short_drama_timeout_seconds"),
        "retry_count": request.form.get("huangguo_short_drama_retry_count"),
        "detail_fetch_workers": request.form.get("huangguo_short_drama_detail_fetch_workers"),
        "download_workers": request.form.get("huangguo_short_drama_download_workers"),
        "concurrent_fragments": request.form.get("huangguo_short_drama_concurrent_fragments"),
        "incremental_only": request.form.get("huangguo_short_drama_incremental_only") == "on",
        "emby_compare_enabled": (
            request.form.get("huangguo_short_drama_emby_compare_enabled") == "on"
            if (
                "huangguo_short_drama_emby_compare_present" in request.form
                or "huangguo_short_drama_emby_compare_enabled" in request.form
            )
            else current_cfg.get("emby_compare_enabled", True)
        ),
        "emby_library_ids": (
            request.form.get("huangguo_short_drama_emby_library_ids")
            or current_cfg.get("emby_library_ids")
            or ""
        ).strip(),
    }
    category_save_paths = {
        key: (request.form.get(f"huangguo_short_drama_save_path_{key}") or "").strip()
        for key in app_mod.HUANGGUO_CATEGORY_KEYS
    }
    if any(category_save_paths.values()):
        raw_cfg["category_save_paths"] = category_save_paths
    if not raw_cfg.get("category_urls"):
        raw_cfg.pop("category_urls", None)
    try:
        normalized_cfg = app_mod._normalize_huangguo_short_drama_config(raw_cfg)
    except Exception as exc:
        flash(f"黄果短剧配置无效：{exc}", "error")
    else:
        config["huangguo_short_drama"] = normalized_cfg
        app_mod.save_config(config)
        app_mod._ensure_huangguo_short_drama_scheduler_started()
        if request.form.get("huangguo_short_drama_run_now") == "on":
            threading.Thread(
                target=app_mod._run_huangguo_short_drama_now,
                args=(config,),
                name="huangguo-short-drama-run-now",
                daemon=True,
            ).start()
            flash("黄果短剧配置已保存，后台抓取已开始。", "success")
        else:
            flash("黄果短剧配置已保存。", "success")
    return "section-huangguo-short-drama"


def _handle_ext_update_hdhive_symedia_bridge(app_mod, config: dict) -> str:
    hdhive_base_url = (
        request.form.get("hdhive_base_url") or config.get("hdhive_base_url") or "https://re0.me"
    )
    hdhive_base_url = str(hdhive_base_url or "").strip().rstrip("/")
    existing_symedia_password = str(config.get("hdhive_symedia_bridge_password") or "")
    hdhive_symedia_bridge_password = request.form.get("hdhive_symedia_bridge_password") or ""
    hdhive_symedia_bridge_password_clear = request.form.get("hdhive_symedia_bridge_password_clear") == "on"
    hdhive_symedia_bridge_relay_token = (request.form.get("hdhive_symedia_bridge_relay_token") or "").strip()
    hdhive_symedia_bridge_relay_token_clear = (
        request.form.get("hdhive_symedia_bridge_relay_token_clear") == "on"
    )
    hdhive_open_api_relay_status_interval = app_mod._normalize_hdhive_open_api_relay_status_interval_minutes(
        request.form.get("hdhive_open_api_relay_status_interval_minutes")
    )

    if hdhive_base_url:
        config["hdhive_base_url"] = hdhive_base_url

    config["hdhive_symedia_bridge_enabled"] = request.form.get("hdhive_symedia_bridge_enabled") == "on"
    config["hdhive_symedia_bridge_base_url"] = (
        request.form.get("hdhive_symedia_bridge_base_url") or ""
    ).strip().rstrip("/")
    config["hdhive_symedia_bridge_username"] = (
        request.form.get("hdhive_symedia_bridge_username") or ""
    ).strip()
    config["hdhive_symedia_bridge_cloud_type"] = app_mod._normalize_symedia_bridge_cloud_type(
        request.form.get("hdhive_symedia_bridge_cloud_type") or "channel_115"
    )
    config["hdhive_symedia_bridge_transfer_mode"] = app_mod._normalize_symedia_bridge_transfer_mode(
        request.form.get("hdhive_symedia_bridge_transfer_mode") or "local_115"
    )
    config["hdhive_symedia_bridge_share_resolve_path"] = (
        request.form.get("hdhive_symedia_bridge_share_resolve_path") or ""
    ).strip()
    config["hdhive_symedia_bridge_115_parent_id"] = (
        request.form.get("hdhive_symedia_bridge_115_parent_id") or ""
    ).strip()
    config["hdhive_symedia_bridge_115_parent_name"] = (
        request.form.get("hdhive_symedia_bridge_115_parent_name") or ""
    ).strip()
    config["hdhive_symedia_bridge_relay_server_enabled"] = (
        request.form.get("hdhive_symedia_bridge_relay_server_enabled") == "on"
    )
    config["hdhive_symedia_bridge_relay_max_score_cap"] = app_mod._normalize_hdhive_auto_unlock_max_points(
        request.form.get("hdhive_symedia_bridge_relay_max_score_cap"),
        default=int(config.get("hdhive_symedia_bridge_relay_max_score_cap") or 0),
    )
    config["hdhive_symedia_bridge_relay_public_base_url"] = (
        request.form.get("hdhive_symedia_bridge_relay_public_base_url") or ""
    ).strip().rstrip("/")
    config["hdhive_symedia_bridge_relay_enabled"] = (
        request.form.get("hdhive_symedia_bridge_relay_enabled") == "on"
    )
    config["hdhive_symedia_bridge_relay_base_url"] = (
        request.form.get("hdhive_symedia_bridge_relay_base_url") or ""
    ).strip().rstrip("/")

    if hdhive_symedia_bridge_password_clear:
        config["hdhive_symedia_bridge_password"] = ""
        flash("Symedia 桥接密码已清除。", "info")
    elif hdhive_symedia_bridge_password:
        config["hdhive_symedia_bridge_password"] = hdhive_symedia_bridge_password
    else:
        config["hdhive_symedia_bridge_password"] = existing_symedia_password

    if hdhive_symedia_bridge_relay_token_clear:
        config["hdhive_symedia_bridge_relay_token"] = ""
        flash("Symedia 授权网关 Token 已清除。", "info")
    elif hdhive_symedia_bridge_relay_token:
        config["hdhive_symedia_bridge_relay_token"] = hdhive_symedia_bridge_relay_token

    config["hdhive_open_api_relay_status_interval_minutes"] = hdhive_open_api_relay_status_interval
    app_mod.save_config(config)
    flash("HDHive / Symedia 桥接配置已更新！", "success")
    return "section-hdhive"


def _handle_ext_update_115(app_mod, config: dict) -> tuple[str, bool]:
    apply_115_form(app_mod, config)
    return "section-storage", True


def _handle_ext_update_download_risk_control(app_mod, config: dict) -> tuple[str, bool]:
    # 下载风控仅由 telegram_monitor.py 消费且每 5 秒热加载，无需重启 file_monitor
    apply_download_risk_control_form(app_mod, config)
    return "section-risk", False


def _collect_avdb_state_metrics(avdb_cfg: dict, persisted: dict) -> dict:
    states = []
    task_states = persisted.get("tasks") if isinstance(persisted.get("tasks"), dict) else {}
    if task_states:
        for task in avdb_cfg.get("tasks") or []:
            task_state = task_states.get(task.get("id"))
            if isinstance(task_state, dict):
                states.append((task.get("name") or task.get("id"), task_state))
    else:
        states.append(((avdb_cfg.get("tasks") or [{}])[0].get("name") or "默认任务", persisted))
    history = []
    submitted_count = 0
    baseline_count = 0
    for task_name, task_state in states:
        submitted_count += len(task_state.get("submitted_tids") or []) + len(
            task_state.get("submitted_magnets") or []
        )
        baseline_count += len(task_state.get("keyword_baselines") or {})
        for item in task_state.get("history") or []:
            if isinstance(item, dict) and str(item.get("status") or "") == "success":
                history.append({**item, "task_name": task_name})
    history.sort(key=lambda item: str(item.get("at") or ""))
    history = list(reversed(history[-100:]))
    return {
        "submitted_count": submitted_count,
        "baseline_count": baseline_count,
        "history": history,
        "history_total": len(history),
    }


def _submit_avdb_manual_tid(app_mod, config: dict, current_cfg: dict, tid_raw, task_id: str) -> tuple[bool, int, str]:
    try:
        tid = int(str(tid_raw or "").strip())
    except (TypeError, ValueError):
        return False, 400, "无效的资源 TID，请传入正整数。"
    if tid <= 0:
        return False, 400, "无效的资源 TID，必须大于 0。"
    if not current_cfg.get("base_url") or not current_cfg.get("api_key"):
        return False, 400, "请先配置并保存 AVdb API 地址和 API Key。"
    enabled_tasks = [task for task in current_cfg.get("tasks") or [] if task.get("enabled")]
    selected_task = next((task for task in enabled_tasks if task.get("id") == task_id), None)
    if selected_task is None:
        return False, 400, "请先新增并启用一个下载任务。"
    try:
        client = app_mod.AvdbClient(
            current_cfg.get("base_url"),
            current_cfg.get("api_key"),
            timeout=current_cfg.get("timeout_seconds"),
            proxies=app_mod._build_requests_proxies(config, "service"),
        )
        client.manual_download(
            tid,
            selected_task.get("downloader"),
            selected_task.get("save_path"),
            selected_task.get("rename_rules"),
            selected_task.get("traditional_to_simplified", True),
        )
        app_mod.append_avdb_log(
            app_mod.AVDB_LOG_FILE,
            [
                f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [INFO] trigger=manual-search "
                f"task={selected_task.get('id') or '-'} tid={tid} status=success message=已提交下载"
            ],
        )
        return True, 200, f"AVdb 资源 tid={tid} 已提交到任务“{selected_task.get('name') or '默认任务'}”的目录。"
    except Exception as exc:
        app_mod.append_avdb_log(
            app_mod.AVDB_LOG_FILE,
            [
                f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [ERROR] trigger=manual-search "
                f"tid={tid} status=error message={str(exc).replace(chr(10), ' ')}"
            ],
        )
        return False, 502, f"AVdb 手动提交失败：{exc}"


def _render_avdb_page(
    app_mod,
    config: dict,
    *,
    search_keyword: str = "",
    search_results: Optional[list] = None,
):
    avdb_cfg = app_mod.normalize_avdb_config(config.get("avdb") if isinstance(config, dict) else {})
    persisted = app_mod.load_avdb_state(app_mod.AVDB_STATE_FILE)
    metrics = _collect_avdb_state_metrics(avdb_cfg, persisted)
    history = metrics["history"]
    submitted_count = metrics["submitted_count"]
    baseline_count = metrics["baseline_count"]
    history_per_page = 10
    history_total = metrics["history_total"]
    history_page_count = max(1, (history_total + history_per_page - 1) // history_per_page)
    try:
        history_page = int(request.args.get("history_page") or 1)
    except (TypeError, ValueError):
        history_page = 1
    history_page = min(max(1, history_page), history_page_count)
    history_start_index = (history_page - 1) * history_per_page
    history_end_index = min(history_start_index + history_per_page, history_total)
    tasks = avdb_cfg.get("tasks") or []
    return render_template(
        "avdb.html",
        config=config,
        avdb=avdb_cfg,
        scheduler_state=app_mod.get_avdb_scheduler_state(),
        tasks=tasks,
        task_count=len(tasks),
        enabled_task_count=sum(1 for task in tasks if task.get("enabled")),
        keyword_count=sum(len(app_mod.parse_whitelist_keywords(task.get("whitelist_keywords"))) for task in tasks),
        submitted_count=submitted_count,
        baseline_count=baseline_count,
        history=history[history_start_index:history_end_index],
        history_total=history_total,
        history_page=history_page,
        history_page_count=history_page_count,
        history_page_numbers=list(range(1, history_page_count + 1)),
        history_showing_start=history_start_index + 1 if history_total else 0,
        history_showing_end=history_end_index,
        history_per_page=history_per_page,
        search_keyword=search_keyword,
        search_results=search_results,
    )


def _handle_avdb_save(app_mod, config: dict, current_cfg: dict):
    api_key = (request.form.get("api_key") or "").strip()
    clear_api_key = request.form.get("clear_api_key") == "on"
    tasks_json = request.form.get("tasks_json")
    raw_cfg = {
        "enabled": request.form.get("enabled") == "on",
        "base_url": (request.form.get("base_url") or "").strip(),
        "api_key": "" if clear_api_key else (api_key or current_cfg.get("api_key") or ""),
        "interval_minutes": request.form.get("interval_minutes"),
        "timeout_seconds": request.form.get("timeout_seconds"),
    }
    if tasks_json is not None:
        try:
            raw_tasks = json.loads(tasks_json or "[]")
        except (TypeError, ValueError):
            flash("下载任务数据格式无效，请刷新页面后重试。", "error")
            return redirect(url_for("avdb_page"))
        if not isinstance(raw_tasks, list):
            flash("下载任务数据格式无效，请刷新页面后重试。", "error")
            return redirect(url_for("avdb_page"))
        raw_cfg["tasks"] = raw_tasks
    else:
        raw_cfg.update(
            {
                "downloader": (request.form.get("downloader") or "").strip(),
                "save_path": (request.form.get("save_path") or "").strip(),
                "whitelist_keywords": request.form.get("whitelist_keywords") or "",
                "blacklist_keywords": request.form.get("blacklist_keywords") or "",
                "section_whitelist": request.form.get("section_whitelist") or "",
                "scan_mode": request.form.get("scan_mode") or "incremental",
                "start_date": request.form.get("start_date") or "",
                "max_downloads_per_keyword": request.form.get("max_downloads_per_keyword"),
            }
        )
    avdb_cfg = app_mod.normalize_avdb_config(raw_cfg)
    if not re.match(r"^https?://", avdb_cfg.get("base_url") or "", flags=re.IGNORECASE):
        flash("AVdb API 地址必须以 http:// 或 https:// 开头。", "error")
        return redirect(url_for("avdb_page"))
    enabled_tasks = [task for task in avdb_cfg.get("tasks") or [] if task.get("enabled")]
    invalid_task = next((task for task in enabled_tasks if not task.get("save_path")), None)
    if invalid_task:
        flash(f"任务“{invalid_task.get('name')}”必须配置保存路径。", "error")
        return redirect(url_for("avdb_page"))
    invalid_date_task = next(
        (task for task in enabled_tasks if task.get("scan_mode") == "since_date" and not task.get("start_date")),
        None,
    )
    if invalid_date_task:
        flash(f"任务“{invalid_date_task.get('name')}”使用指定日期模式时必须配置起始日期。", "error")
        return redirect(url_for("avdb_page"))
    for task in avdb_cfg.get("tasks") or []:
        for rule in task.get("rename_rules") or []:
            pattern = str(rule.get("pattern") or "")
            if not pattern:
                continue
            try:
                re.compile(pattern)
            except re.error as exc:
                flash(f"任务“{task.get('name')}”的重命名规则正则无效（{pattern}）：{exc}", "error")
                return redirect(url_for("avdb_page"))
    config["avdb"] = avdb_cfg
    app_mod.save_config(config)
    if avdb_cfg.get("enabled"):
        app_mod.start_avdb_scheduler()
    else:
        state_updates = {"enabled": False, "next_run_at": "未启用"}
        if not app_mod._AVDB_RUN_LOCK.locked():
            state_updates["running"] = False
        app_mod._set_avdb_scheduler_state(**state_updates)
    flash("AVdb 自动下载配置已保存。", "success")
    return redirect(url_for("avdb_page"))


def register_extension_routes(flask_app, app_mod) -> None:
    @flask_app.route("/api/guangya/send_code", methods=["POST"])
    @app_mod.login_required
    def api_guangya_send_code():
        payload = request.get_json(silent=True) or {}
        phone = str(payload.get("phone") or "").strip()
        if app_mod.guangya_send_sms_code is None:
            return jsonify({"success": False, "message": "光鸭组件不可用"}), 400
        device_id, verification_id, err = app_mod.guangya_send_sms_code(phone)
        if err:
            return jsonify({"success": False, "message": err}), 400
        session["guangya_device_id"] = device_id
        session["guangya_verification_id"] = verification_id
        session["guangya_phone"] = phone
        return jsonify({"success": True, "message": "验证码已发送，请查收短信"})

    @flask_app.route("/api/guangya/login_code", methods=["POST"])
    @app_mod.login_required
    def api_guangya_login_code():
        payload = request.get_json(silent=True) or {}
        phone = str(payload.get("phone") or session.get("guangya_phone") or "").strip()
        code = str(payload.get("code") or "").strip()
        device_id = str(session.get("guangya_device_id") or "")
        verification_id = str(session.get("guangya_verification_id") or "")
        if app_mod.guangya_login_sms is None:
            return jsonify({"success": False, "message": "光鸭组件不可用"}), 400
        access_token, refresh_token, err = app_mod.guangya_login_sms(phone, code, device_id, verification_id)
        if err:
            return jsonify({"success": False, "message": err}), 400
        config = app_mod.load_config()
        config["guangya_access_token"] = access_token
        config["guangya_refresh_token"] = refresh_token
        pp = config.get("playback_proxy")
        if not isinstance(pp, dict):
            pp = {}
            config["playback_proxy"] = pp
        accounts = pp.get("accounts_guangya")
        if not isinstance(accounts, list):
            accounts = []
        updated = False
        for acc in accounts:
            if isinstance(acc, dict) and str(acc.get("name") or "").strip() in ("光鸭", ""):
                acc["access_token"] = access_token
                acc["refresh_token"] = refresh_token
                updated = True
        if not updated:
            accounts.append({"name": "光鸭", "access_token": access_token, "refresh_token": refresh_token})
        pp["accounts_guangya"] = accounts
        app_mod.save_config(config)
        session.pop("guangya_verification_id", None)
        return jsonify({"success": True, "message": "登录成功，Token 已保存并应用到转存与播放代理"})

    @flask_app.route("/api/guangya/flash_import/status")
    @app_mod.login_required
    def api_guangya_flash_import_status():
        return jsonify(app_mod._get_guangya_flash_import_state())

    @flask_app.route("/extension_config", methods=["GET", "POST"])
    @app_mod.login_required
    def extension_config():
        config = app_mod.load_config()
        app_mod._ensure_proxy_config_structure(config)
        download_risk_stats = app_mod.load_download_risk_stats()

        if request.method == "POST":
            action = (request.form.get("action") or "").strip()
            anchor = "section-overview"
            rename_result = None
            restart_monitor = False
            restart_file_monitor = False

            if action == "update_monitor_settings":
                anchor, restart_monitor = _handle_ext_update_monitor_settings(app_mod, config)
            elif action == "rename_local_files":
                anchor = "section-local-rename"
                rename_result = _handle_ext_rename_local_files(app_mod)
            elif action == "rename_local_preview":
                return _handle_ext_rename_local_preview()
            elif action == "update_bot":
                anchor = _handle_ext_update_bot(app_mod, config)
            elif action == "update_guangya":
                anchor = _handle_ext_update_guangya(app_mod, config)
            elif action == "import_guangya_flash_json":
                anchor = _handle_ext_import_guangya_flash_json(app_mod, config)
            elif action == "update_self_service":
                anchor = _handle_ext_update_self_service(app_mod, config)
            elif action == "update_drama_linkage":
                anchor = "section-drama-linkage"
                config["drama_calendar"] = app_mod._drama_linkage_cfg_from_form(
                    config.get("drama_calendar", {}),
                    request.form,
                )
                app_mod.save_config(config)
                flash("MP 联动 / TMDB 判定配置已更新！", "success")
            elif action == "update_huangguo_short_drama":
                anchor = _handle_ext_update_huangguo_short_drama(app_mod, config)
            elif action == "update_hdhive_symedia_bridge":
                anchor = _handle_ext_update_hdhive_symedia_bridge(app_mod, config)
            elif action == "update_proxy":
                anchor = "section-proxy"
                proxy_scope = app_mod._normalize_proxy_scope(request.form.get("proxy_scope") or "service")
                app_mod._set_proxy_scope(
                    config,
                    proxy_scope,
                    addr=(request.form.get("proxy_addr") or "").strip(),
                    port=(request.form.get("proxy_port") or "").strip(),
                    username=(request.form.get("proxy_username") or "").strip(),
                    password=(request.form.get("proxy_password") or "").strip(),
                )
                app_mod.save_config(config)
                if proxy_scope == "telegram":
                    restart_monitor = True
                    if app_mod.get_bot_monitor_status() == "运行中":
                        app_mod.stop_bot_monitor_process()
                        app_mod.start_bot_monitor_process()
                flash(f"{app_mod._proxy_scope_label(proxy_scope)}已更新！", "success")
            elif action == "clear_proxy":
                anchor = "section-proxy"
                proxy_scope = app_mod._normalize_proxy_scope(request.form.get("proxy_scope") or "service")
                app_mod._clear_proxy_scope(config, proxy_scope)
                app_mod.save_config(config)
                if proxy_scope == "telegram":
                    restart_monitor = True
                    if app_mod.get_bot_monitor_status() == "运行中":
                        app_mod.stop_bot_monitor_process()
                        app_mod.start_bot_monitor_process()
                flash(f"{app_mod._proxy_scope_label(proxy_scope)}已清除！", "info")
            elif action == "update_115":
                anchor, restart_file_monitor = _handle_ext_update_115(app_mod, config)
            elif action == "update_download_risk_control":
                anchor, restart_file_monitor = _handle_ext_update_download_risk_control(app_mod, config)
            elif action == "clear_download_risk_stats":
                anchor = "section-risk"
                if app_mod.clear_download_risk_stats():
                    flash("下载风控统计已清零。", "success")
                else:
                    flash("下载风控统计清零失败。", "error")
            else:
                flash("未知的扩展配置操作。", "warning")

            if restart_monitor and app_mod.get_monitor_status() == "运行中":
                app_mod.stop_monitor_process()
                app_mod.start_monitor_process()

            if restart_file_monitor:
                if app_mod.get_file_monitor_status() == "运行中":
                    if app_mod._has_file_monitor_tasks(config):
                        app_mod.stop_file_monitor_process()
                        app_mod.start_file_monitor_process()
                    else:
                        app_mod.stop_file_monitor_process()
                elif (
                    action == "update_115"
                    and (config.get("115_auto_cleanup_enabled") or config.get("115_jav_rename_enabled"))
                    and app_mod._has_file_monitor_tasks(config)
                ):
                    app_mod.start_file_monitor_process()

            if action == "rename_local_files" and rename_result is not None:
                return render_template(
                    "extension_config.html",
                    config=config,
                    download_risk_stats=download_risk_stats,
                    symedia_relay_stats=app_mod._get_hdhive_symedia_bridge_relay_stats(),
                    rename_result=rename_result,
                    huangguo_short_drama_state=app_mod.get_huangguo_short_drama_state(),
                )
            return app_mod._extension_config_redirect(anchor)

        return render_template(
            "extension_config.html",
            config=config,
            download_risk_stats=download_risk_stats,
            symedia_relay_stats=app_mod._get_hdhive_symedia_bridge_relay_stats(),
            huangguo_short_drama_state=app_mod.get_huangguo_short_drama_state(),
        )

    @flask_app.route("/api/huangguo-short-drama/status")
    @app_mod.login_required
    def huangguo_short_drama_status_api():
        state = app_mod.get_huangguo_short_drama_state()
        state["control"] = app_mod._get_huangguo_download_control("huangguo_short_drama")
        return jsonify(state)

    @flask_app.route("/api/huangguo-short-drama/control", methods=["POST"])
    @app_mod.login_required
    def huangguo_short_drama_control_api():
        """Manual control for the unified Huangguo download run."""
        payload = request.get_json(silent=True) or request.form
        action = str(payload.get("action") or "").strip()
        valid_keys = ("huangguo_short_drama",)
        if action in ("pause", "resume", "stop"):
            control = {"pause": "paused", "resume": "running", "stop": "stopped"}[action]
            for key in valid_keys:
                app_mod._set_huangguo_download_control(key, control)
            app_mod._append_huangguo_short_drama_log(
                "WARN" if action == "stop" else "INFO",
                {"pause": "黄果下载已暂停", "resume": "黄果下载已继续", "stop": "黄果下载收到停止指令"}[
                    action
                ],
                source="手动控制",
            )
            return jsonify({"ok": True, "action": action, "control": control})
        if action == "run_now":
            config = app_mod.load_config()
            for key in valid_keys:
                app_mod._set_huangguo_download_control(key, "running")
            threading.Thread(
                target=app_mod._run_huangguo_short_drama_now,
                args=(config,),
                name="huangguo-manual-resume",
                daemon=True,
            ).start()
            app_mod._append_huangguo_short_drama_log(
                "INFO", "黄果下载手动续传：新一轮任务已启动", source="手动控制"
            )
            return jsonify({"ok": True, "action": action, "control": "running"})
        return jsonify({"ok": False, "error": "unknown action"}), 400

    @flask_app.route("/avdb", methods=["GET", "POST"])
    @app_mod.login_required
    def avdb_page():
        config = app_mod.load_config()
        if request.method == "GET":
            return _render_avdb_page(app_mod, config)

        action = (request.form.get("action") or "").strip()
        current_cfg = app_mod.normalize_avdb_config(config.get("avdb"))
        if action == "save":
            return _handle_avdb_save(app_mod, config, current_cfg)

        if action == "test":
            try:
                client = app_mod.AvdbClient(
                    current_cfg.get("base_url"),
                    current_cfg.get("api_key"),
                    timeout=current_cfg.get("timeout_seconds"),
                    proxies=app_mod._build_requests_proxies(config, "service"),
                )
                client.stats()
                flash("AVdb API 连接和鉴权测试成功。", "success")
            except Exception as exc:
                flash(f"AVdb API 测试失败：{exc}", "error")
            return redirect(url_for("avdb_page"))

        if action == "run":
            if not current_cfg.get("base_url") or not current_cfg.get("api_key"):
                flash("请先配置并保存 AVdb API 地址和 API Key。", "warning")
                return redirect(url_for("avdb_page"))
            if not any(task.get("enabled") for task in current_cfg.get("tasks") or []):
                flash("请先新增并启用至少一个下载任务。", "warning")
                return redirect(url_for("avdb_page"))
            if app_mod._start_avdb_background_task("manual"):
                flash("AVdb 自动下载任务已在后台启动。", "success")
            else:
                flash("已有 AVdb 自动下载任务正在运行。", "warning")
            return redirect(url_for("avdb_page"))

        if action == "reset":
            app_mod.reset_avdb_state(app_mod.AVDB_STATE_FILE)
            flash("AVdb 资源去重、增量基线和历史记录已重置。", "success")
            return redirect(url_for("avdb_page"))

        if action == "search":
            keyword = (request.form.get("keyword") or "").strip()
            if not keyword:
                flash("请输入番号或关键词后再查询。", "warning")
                return redirect(url_for("avdb_page"))
            try:
                client = app_mod.AvdbClient(
                    current_cfg.get("base_url"),
                    current_cfg.get("api_key"),
                    timeout=current_cfg.get("timeout_seconds"),
                    proxies=app_mod._build_requests_proxies(config, "service"),
                )
                all_search_results = app_mod.extract_torrent_candidates(client.search_torrents(keyword))
                search_results = all_search_results[:200]
                if not all_search_results:
                    flash(f"未查询到“{keyword}”对应的可下载资源。", "warning")
                elif len(all_search_results) > len(search_results):
                    flash(
                        f"共查询到 {len(all_search_results)} 条资源，页面仅展示最新的 {len(search_results)} 条。",
                        "info",
                    )
                return _render_avdb_page(app_mod, config, search_keyword=keyword, search_results=search_results)
            except Exception as exc:
                flash(f"AVdb 查询失败：{exc}", "error")
                return _render_avdb_page(app_mod, config, search_keyword=keyword, search_results=[])

        if action == "download_tid":
            ok, status_code, message = _submit_avdb_manual_tid(
                app_mod,
                config,
                current_cfg,
                request.form.get("tid"),
                (request.form.get("task_id") or "").strip(),
            )
            category = "success" if ok else ("warning" if status_code == 400 else "error")
            flash(message, category)
            return redirect(url_for("avdb_page"))

        flash("未知的 AVdb 操作。", "warning")
        return redirect(url_for("avdb_page"))

    @flask_app.route("/api/avdb/sections")
    @app_mod.login_required
    def avdb_sections_api():
        config = app_mod.load_config()
        avdb_cfg = app_mod.normalize_avdb_config(config.get("avdb") if isinstance(config, dict) else {})
        try:
            client = app_mod.AvdbClient(
                avdb_cfg.get("base_url"),
                avdb_cfg.get("api_key"),
                timeout=avdb_cfg.get("timeout_seconds"),
                proxies=app_mod._build_requests_proxies(config, "service"),
            )
            options = app_mod.extract_section_options(client.stats())
            return jsonify(
                {
                    "ok": True,
                    "sections": options,
                    "selected": app_mod.parse_section_whitelist(avdb_cfg.get("section_whitelist")),
                }
            )
        except Exception as exc:
            return jsonify({"ok": False, "error": str(exc), "sections": []}), 502

    @flask_app.route("/api/avdb/test", methods=["POST"])
    @app_mod.login_required
    def avdb_test_api():
        config = app_mod.load_config()
        current_cfg = app_mod.normalize_avdb_config(config.get("avdb") if isinstance(config, dict) else {})
        payload = request.get_json(silent=True) or {}
        base_url = str(payload.get("base_url") or current_cfg.get("base_url") or "").strip().rstrip("/")
        clear_api_key = bool(payload.get("clear_api_key"))
        api_key_input = str(payload.get("api_key") or "").strip()
        api_key = "" if clear_api_key else (api_key_input or str(current_cfg.get("api_key") or "").strip())
        timeout_raw = payload.get("timeout_seconds")
        timeout_seconds = current_cfg.get("timeout_seconds")
        if timeout_raw not in (None, ""):
            try:
                timeout_seconds = max(3, min(int(timeout_raw), 120))
            except (TypeError, ValueError):
                timeout_seconds = current_cfg.get("timeout_seconds")
        if not re.match(r"^https?://", base_url, flags=re.IGNORECASE):
            return jsonify({"ok": False, "error": "AVdb API 地址必须以 http:// 或 https:// 开头。"}), 400
        if not api_key:
            return jsonify({"ok": False, "error": "AVdb API Key 未配置。"}), 400
        try:
            client = app_mod.AvdbClient(
                base_url,
                api_key,
                timeout=timeout_seconds,
                proxies=app_mod._build_requests_proxies(config, "service"),
            )
            stats_payload = client.stats()
            options = app_mod.extract_section_options(stats_payload)
            return jsonify(
                {
                    "ok": True,
                    "message": "AVdb API 连接和鉴权测试成功。",
                    "sections": options,
                }
            )
        except Exception as exc:
            return jsonify({"ok": False, "error": f"AVdb API 测试失败：{exc}"}), 502

    @flask_app.route("/api/avdb/download_tid", methods=["POST"])
    @app_mod.login_required
    def avdb_download_tid_api():
        config = app_mod.load_config()
        current_cfg = app_mod.normalize_avdb_config(config.get("avdb") if isinstance(config, dict) else {})
        payload = request.get_json(silent=True) or {}
        ok, status_code, message = _submit_avdb_manual_tid(
            app_mod,
            config,
            current_cfg,
            payload.get("tid"),
            str(payload.get("task_id") or "").strip(),
        )
        return jsonify({"ok": ok, "message": message}), status_code

    @flask_app.route("/api/avdb/status")
    @app_mod.login_required
    def avdb_status_api():
        config = app_mod.load_config()
        avdb_cfg = app_mod.normalize_avdb_config(config.get("avdb") if isinstance(config, dict) else {})
        tasks = avdb_cfg.get("tasks") or []
        state = app_mod.get_avdb_scheduler_state()
        persisted = app_mod.load_avdb_state(app_mod.AVDB_STATE_FILE)
        metrics = _collect_avdb_state_metrics(avdb_cfg, persisted)
        state["submitted_count"] = metrics["submitted_count"]
        state["baseline_count"] = metrics["baseline_count"]
        state["history_total"] = metrics["history_total"]
        state["task_count"] = len(tasks)
        state["enabled_task_count"] = sum(1 for task in tasks if task.get("enabled"))
        state["keyword_count"] = sum(
            len(app_mod.parse_whitelist_keywords(task.get("whitelist_keywords"))) for task in tasks
        )
        return jsonify(state)

    @flask_app.route("/proxy_config", methods=["GET", "POST"])
    @app_mod.login_required
    def proxy_config():
        config = app_mod.load_config()
        app_mod._ensure_proxy_config_structure(config)

        if request.method == "POST":
            action = (request.form.get("action") or "").strip()
            proxy_scope = app_mod._normalize_proxy_scope(request.form.get("proxy_scope") or "service")
            if action == "update_proxy":
                app_mod._set_proxy_scope(
                    config,
                    proxy_scope,
                    addr=(request.form.get("proxy_addr") or "").strip(),
                    port=(request.form.get("proxy_port") or "").strip(),
                    username=(request.form.get("proxy_username") or "").strip(),
                    password=(request.form.get("proxy_password") or "").strip(),
                )
                app_mod.save_config(config)
                if proxy_scope == "telegram":
                    if app_mod.get_monitor_status() == "运行中":
                        app_mod.stop_monitor_process()
                        app_mod.start_monitor_process()
                    if app_mod.get_bot_monitor_status() == "运行中":
                        app_mod.stop_bot_monitor_process()
                        app_mod.start_bot_monitor_process()
                flash(f"{app_mod._proxy_scope_label(proxy_scope)}已更新！", "success")
            elif action == "clear_proxy":
                app_mod._clear_proxy_scope(config, proxy_scope)
                app_mod.save_config(config)
                if proxy_scope == "telegram":
                    if app_mod.get_monitor_status() == "运行中":
                        app_mod.stop_monitor_process()
                        app_mod.start_monitor_process()
                    if app_mod.get_bot_monitor_status() == "运行中":
                        app_mod.stop_bot_monitor_process()
                        app_mod.start_bot_monitor_process()
                flash(f"{app_mod._proxy_scope_label(proxy_scope)}已清除！", "info")
            return app_mod._extension_config_redirect("section-proxy")

        return app_mod._extension_config_redirect("section-proxy")
