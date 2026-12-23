"""Shared form-parsing and config-update helpers for config/extension/file routes."""

from __future__ import annotations

import json
from flask import flash, request


def apply_bot_form(app_mod, config: dict) -> None:
    bot_token = (request.form.get("bot_token") or "").strip()
    bot_secondary_token = (request.form.get("bot_secondary_token") or "").strip()
    if "bot" not in config:
        config["bot"] = {}
    config["bot"]["token"] = bot_token
    config["bot"]["secondary_token"] = bot_secondary_token
    app_mod.save_config(config)
    if app_mod.get_bot_monitor_status() == "运行中":
        app_mod.stop_bot_monitor_process()
        app_mod.start_bot_monitor_process()
        flash("Bot Token 已更新，Bot 监控已自动重启并应用新配置。", "success")
    else:
        flash("Bot Token 已更新！启动 Bot 监控后将使用新配置。", "success")


def apply_guangya_form(app_mod, config: dict, *, restart_bot_if_running: bool = True) -> None:
    config["guangya_access_token"] = (request.form.get("guangya_access_token") or "").strip()
    config["guangya_refresh_token"] = (request.form.get("guangya_refresh_token") or "").strip()
    config["guangya_target_cid"] = (request.form.get("guangya_target_cid") or "").strip()
    config["guangya_target_path"] = (request.form.get("guangya_target_path") or "").strip()
    config["guangya_use_message_title"] = request.form.get("guangya_use_message_title") == "on"
    config["guangya_flash_sync_enabled"] = request.form.get("guangya_flash_sync_enabled") == "on"
    config["cloudfs_guangya_mount_roots"] = [
        part.strip()
        for part in (request.form.get("cloudfs_guangya_mount_roots") or "").replace(",", "\n").splitlines()
        if part.strip()
    ]
    app_mod.save_config(config)
    _gy_ok, _gy_err = app_mod._validate_guangya_tokens(
        config["guangya_access_token"], config["guangya_refresh_token"]
    )
    if not _gy_ok:
        flash(f"光鸭云盘配置已保存，但 Token 校验失败：{_gy_err}。请重新登录光鸭获取新 Token。", "error")
    elif restart_bot_if_running and app_mod.get_bot_monitor_status() == "运行中":
        app_mod.stop_bot_monitor_process()
        app_mod.start_bot_monitor_process()
        flash("光鸭云盘配置已更新（Token 校验通过），Bot 监控已自动重启并应用新配置。", "success")
    elif restart_bot_if_running:
        flash("光鸭云盘配置已更新（Token 校验通过）！启动 Bot 监控后将使用新配置。", "success")
    else:
        flash("光鸭云盘配置已更新（Token 校验通过）！", "success")


def apply_guangya_flash_import_form(app_mod, config: dict, *, include_progress_hint: bool = True) -> None:
    raw_json = (request.form.get("guangya_flash_json") or "").strip()
    target_cid = (
        request.form.get("guangya_flash_target_cid") or config.get("guangya_target_cid") or ""
    ).strip()
    if app_mod.ClientGuangya is None:
        flash("光鸭组件不可用，无法导入秒传 JSON。", "error")
    elif not raw_json:
        flash("请粘贴秒传 JSON。", "warning")
    elif not (config.get("guangya_access_token") or "").strip():
        flash("请先保存光鸭 Access Token。", "warning")
    else:
        try:
            entries = app_mod._parse_guangya_flash_json_text(raw_json)
        except json.JSONDecodeError as exc:
            flash(f"秒传 JSON 格式错误：第 {exc.lineno} 行第 {exc.colno} 列。", "error")
        else:
            started, import_state = app_mod._start_guangya_flash_import_background_task(
                entries,
                access_token=config.get("guangya_access_token") or "",
                refresh_token=config.get("guangya_refresh_token") or "",
                target_cid=target_cid,
                target_path=config.get("guangya_target_path") or "",
            )
            if started:
                suffix = "页面会自动显示进度。" if include_progress_hint else ""
                flash(
                    f"光鸭秒传已转入后台，共 {int(import_state.get('total') or 0)} 条。{suffix}",
                    "success",
                )
            else:
                flash("已有光鸭秒传任务正在运行，请等待完成后再提交。", "warning")


def apply_self_service_form(app_mod, config: dict) -> None:
    enabled = request.form.get("self_service_enabled") == "on"
    public_enabled = request.form.get("self_service_public_enabled") == "on"
    public_access_key = (request.form.get("self_service_public_access_key") or "").strip()
    public_rate_enabled = request.form.get("self_service_public_rate_limit_enabled") == "on"
    public_rate_window_raw = (request.form.get("self_service_public_rate_limit_window_seconds") or "").strip()
    public_rate_max_raw = (request.form.get("self_service_public_rate_limit_max_requests") or "").strip()
    target_user_ids = (request.form.get("self_service_target_user_ids") or "").strip()
    notify_user_ids = (request.form.get("self_service_notify_user_ids") or "").strip()
    notify_sender = (request.form.get("self_service_notify_sender") or "telegram_monitor").strip().lower()
    storage_mode = app_mod._normalize_self_service_storage_mode(
        request.form.get("self_service_storage_mode") or "any"
    )
    max_results_raw = (request.form.get("self_service_search_max_results") or "").strip()
    use_open_api = (request.form.get("self_service_use_open_api") or "off").strip().lower() == "on"
    resource_provider = app_mod._normalize_self_service_resource_provider(
        request.form.get("self_service_resource_provider") or "hdhive"
    )
    open_api_rate_limit_raw = (request.form.get("self_service_open_api_rate_limit_per_minute") or "").strip()
    open_api_no_site_fallback_raw = request.form.get("self_service_open_api_no_site_fallback")
    if (
        "self_service_open_api_no_site_fallback_present" in request.form
        or open_api_no_site_fallback_raw is not None
    ):
        open_api_no_site_fallback = str(open_api_no_site_fallback_raw or "").strip().lower() in (
            "1",
            "true",
            "on",
            "yes",
        )
    else:
        open_api_no_site_fallback = bool(config.get("self_service_open_api_no_site_fallback", True))
    try:
        max_results = int(max_results_raw) if max_results_raw != "" else 5
    except Exception:
        max_results = 5
    max_results = max(1, min(max_results, 20))
    open_api_rate_limit = app_mod._normalize_self_service_open_api_rate_limit_per_minute(
        open_api_rate_limit_raw,
        default=config.get(
            "self_service_open_api_rate_limit_per_minute",
            app_mod._HDHIVE_OPEN_API_RATE_LIMIT_MAX_REQUESTS,
        )
        or app_mod._HDHIVE_OPEN_API_RATE_LIMIT_MAX_REQUESTS,
    )
    try:
        public_rate_window = int(public_rate_window_raw) if public_rate_window_raw != "" else 300
    except Exception:
        public_rate_window = 300
    try:
        public_rate_max = int(public_rate_max_raw) if public_rate_max_raw != "" else 3
    except Exception:
        public_rate_max = 3
    public_rate_window = max(10, min(public_rate_window, 24 * 60 * 60))
    public_rate_max = max(1, min(public_rate_max, 100))

    config["self_service_enabled"] = enabled
    config["self_service_public_enabled"] = public_enabled
    config["self_service_public_access_key"] = public_access_key
    if "self_service_public_hosts" in request.form:
        norm_hosts = app_mod._normalize_public_host_list(request.form.get("self_service_public_hosts") or "")
        config["self_service_public_hosts"] = ",".join(norm_hosts)
    config["self_service_public_rate_limit"] = {
        "enabled": public_rate_enabled,
        "window_seconds": public_rate_window,
        "max_requests": public_rate_max,
    }
    config["self_service_target_user_ids"] = target_user_ids
    config["self_service_notify_user_ids"] = notify_user_ids
    if notify_sender not in ("telegram_monitor", "userbot", "bot_monitor", "bot"):
        notify_sender = "telegram_monitor"
    config["self_service_notify_sender"] = notify_sender
    config["self_service_storage_mode"] = storage_mode
    config["self_service_search_max_results"] = max_results
    config["self_service_use_open_api"] = use_open_api
    config["self_service_resource_provider"] = resource_provider
    config["self_service_open_api_rate_limit_per_minute"] = open_api_rate_limit
    config["self_service_open_api_no_site_fallback"] = open_api_no_site_fallback
    app_mod.save_config(config)
    flash("自助观影申请配置已更新！", "success")


def apply_115_form(app_mod, config: dict) -> None:
    cookie_115 = (request.form.get("cookie_115") or "").strip()
    secondary_cookie_115 = (request.form.get("secondary_cookie_115") or "").strip()
    secondary_target_cid = (request.form.get("secondary_target_cid") or "").strip()
    target_115_cid = (request.form.get("target_115_cid") or "").strip()
    auto_cleanup_enabled = request.form.get("auto_cleanup_115_enabled") == "on"
    auto_cleanup_cid = (request.form.get("auto_cleanup_115_cid") or "").strip()
    auto_cleanup_cid = auto_cleanup_cid.split("_")[-1] if auto_cleanup_cid.startswith("U_") else auto_cleanup_cid
    auto_cleanup_include_dirs = request.form.get("auto_cleanup_115_include_dirs") == "on"
    interval_raw = (request.form.get("auto_cleanup_115_interval_minutes") or "").strip()
    try:
        auto_cleanup_interval_minutes = int(interval_raw or 1440)
    except Exception:
        auto_cleanup_interval_minutes = 1440
        flash("115 定时清理间隔无效，已回退为 1440 分钟。", "warning")
    auto_cleanup_interval_minutes = max(1, min(auto_cleanup_interval_minutes, 60 * 24 * 30))

    jav_rename_enabled = request.form.get("jav_rename_115_enabled") == "on"
    jav_rename_cid = (request.form.get("jav_rename_115_cid") or "").strip()
    jav_rename_cid = jav_rename_cid.split("_")[-1] if jav_rename_cid.startswith("U_") else jav_rename_cid
    jav_interval_raw = (request.form.get("jav_rename_115_interval_minutes") or "").strip()
    try:
        jav_rename_interval_minutes = int(jav_interval_raw or 5)
    except Exception:
        jav_rename_interval_minutes = 5
        flash("115 番号改名间隔无效，已回退为 5 分钟。", "warning")
    jav_rename_interval_minutes = max(1, min(jav_rename_interval_minutes, 60 * 24 * 30))

    jav_min_age_raw = (request.form.get("jav_rename_115_min_age_seconds") or "").strip()
    raw_existing_min_age = config.get("115_jav_rename_min_age_seconds")
    try:
        fallback_min_age = (
            120 if raw_existing_min_age is None or str(raw_existing_min_age).strip() == "" else int(raw_existing_min_age)
        )
    except (TypeError, ValueError):
        fallback_min_age = 120
    try:
        jav_rename_min_age_seconds = int(jav_min_age_raw) if jav_min_age_raw != "" else fallback_min_age
    except Exception:
        jav_rename_min_age_seconds = fallback_min_age
        flash("115 番号改名最小文件年龄无效，已回退为原值。", "warning")
    jav_rename_min_age_seconds = max(0, min(jav_rename_min_age_seconds, 86400))

    app_mod._set_115_cookie(config, cookie_115)
    config["115_secondary_cookie"] = secondary_cookie_115
    config["115_secondary_target_cid"] = secondary_target_cid
    if "cid_aliases_115" in request.form:
        config["115_cid_aliases"] = app_mod._parse_115_cid_aliases_form(
            request.form.get("cid_aliases_115") or ""
        )
    config["115_target_cid"] = target_115_cid
    config["115_auto_cleanup_enabled"] = auto_cleanup_enabled
    config["115_auto_cleanup_cid"] = auto_cleanup_cid
    config["115_auto_cleanup_interval_minutes"] = auto_cleanup_interval_minutes
    config["115_auto_cleanup_include_dirs"] = auto_cleanup_include_dirs
    config["115_jav_rename_enabled"] = jav_rename_enabled
    config["115_jav_rename_cid"] = jav_rename_cid
    config["115_jav_rename_interval_minutes"] = jav_rename_interval_minutes
    config["115_jav_rename_min_age_seconds"] = jav_rename_min_age_seconds
    if "share_folder_clean_present" in request.form:
        clean_cfg = config.get("share_folder_clean") if isinstance(config.get("share_folder_clean"), dict) else {}
        clean_cfg["enabled"] = request.form.get("share_folder_clean_enabled") == "on"
        clean_cfg["append_year"] = request.form.get("share_folder_clean_append_year") == "on"
        config["share_folder_clean"] = clean_cfg
    app_mod.save_config(config)
    if auto_cleanup_enabled and not (auto_cleanup_cid or target_115_cid):
        flash("115 设置已更新；定时清理已开启但未配置清理目录 CID，任务不会执行。", "warning")
    elif jav_rename_enabled and not jav_rename_cid:
        flash("115 设置已更新；番号改名已开启但未配置目录 CID，任务不会执行。", "warning")
    else:
        flash("115 设置已更新！", "success")


def apply_download_risk_control_form(app_mod, config: dict) -> bool:
    try:
        enabled = request.form.get("risk_enabled") == "on"
        per_channel_max = int(request.form.get("per_channel_max_downloads_per_minute", 6))
        duplicate_cooldown_seconds = int(request.form.get("duplicate_cooldown_seconds", 300))
        max_single_file_size_mb = int(request.form.get("max_single_file_size_mb", 4096))
        min_free_space_gb = float(request.form.get("min_free_space_gb", 5))
        queue_maxsize = int(request.form.get("download_queue_maxsize", config.get("download_queue_maxsize", 200)))
        queue_alert_threshold = int(
            request.form.get(
                "download_queue_alert_threshold",
                config.get("download_queue_alert", {}).get("threshold", 100),
            )
        )
        queue_alert_cooldown = int(
            request.form.get(
                "download_queue_alert_cooldown_seconds",
                config.get("download_queue_alert", {}).get("cooldown_seconds", 600),
            )
        )
        queue_alert_enabled = request.form.get("download_queue_alert_enabled") == "on"
        queue_alert_notify = (request.form.get("download_queue_alert_notify_user_ids") or "").strip()
        queue_throttle_enabled = request.form.get("download_queue_throttle_enabled") == "on"
        queue_throttle_threshold = int(
            request.form.get(
                "download_queue_throttle_threshold",
                config.get("download_queue_throttle", {}).get("threshold", queue_alert_threshold),
            )
        )
        queue_throttle_recover_threshold = int(
            request.form.get(
                "download_queue_throttle_recover_threshold",
                config.get("download_queue_throttle", {}).get("recover_threshold", 0),
            )
        )
        queue_throttle_min_concurrency = int(
            request.form.get(
                "download_queue_throttle_min_concurrency",
                config.get("download_queue_throttle", {}).get("min_concurrency", 1),
            )
        )

        if per_channel_max < 0 or duplicate_cooldown_seconds < 0 or max_single_file_size_mb < 0 or min_free_space_gb < 0:
            raise ValueError
        if queue_maxsize < 10:
            raise ValueError
        if queue_alert_threshold < 1 or queue_alert_cooldown < 30:
            raise ValueError
        if queue_throttle_threshold < 1 or queue_throttle_min_concurrency < 1 or queue_throttle_recover_threshold < 0:
            raise ValueError
        if queue_throttle_recover_threshold >= queue_throttle_threshold and queue_throttle_recover_threshold > 0:
            queue_throttle_recover_threshold = 0

        config["download_risk_control"] = {
            "enabled": enabled,
            "per_channel_max_downloads_per_minute": per_channel_max,
            "duplicate_cooldown_seconds": duplicate_cooldown_seconds,
            "max_single_file_size_mb": max_single_file_size_mb,
            "min_free_space_gb": min_free_space_gb,
        }
        config["download_queue_maxsize"] = min(5000, max(10, queue_maxsize))
        config["download_queue_alert"] = {
            "enabled": queue_alert_enabled,
            "threshold": max(1, queue_alert_threshold),
            "cooldown_seconds": max(30, queue_alert_cooldown),
            "notify_user_ids": queue_alert_notify,
        }
        config["download_queue_throttle"] = {
            "enabled": queue_throttle_enabled,
            "threshold": max(1, queue_throttle_threshold),
            "recover_threshold": max(0, queue_throttle_recover_threshold),
            "min_concurrency": max(1, queue_throttle_min_concurrency),
        }
        app_mod.save_config(config)
        flash("下载风控设置已更新！", "success")
        return True
    except ValueError:
        flash("下载风控参数必须是大于等于 0 的数字。", "error")
        return False
