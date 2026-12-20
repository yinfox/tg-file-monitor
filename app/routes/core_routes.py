"""Core dashboard, Telegram/Web authentication & channel config routes."""

from __future__ import annotations

import json
import os
import re
from flask import flash, jsonify, redirect, render_template, request, session, url_for
from werkzeug.security import check_password_hash, generate_password_hash

from app.routes.config_form_helpers import (
    apply_bot_form,
    apply_guangya_flash_import_form,
    apply_guangya_form,
    apply_self_service_form,
)

_REGEX_META_CHARS = frozenset(r"^$.*+?()[]{}|\\")


def _parse_keyword_rules(raw: str, *, validate_regex: bool = False) -> tuple[list[str], list[str]]:
    """Parse keywords separated by ASCII/fullwidth commas or newlines, preserving order."""
    text = str(raw or "")
    items: list[str] = []
    seen: set[str] = set()
    invalid: list[str] = []
    for part in re.split(r"[,，\r\n]+", text):
        cleaned = part.strip()
        if not cleaned or cleaned in seen:
            continue
        seen.add(cleaned)
        items.append(cleaned)
        if validate_regex and any(ch in _REGEX_META_CHARS for ch in cleaned):
            try:
                re.compile(cleaned, re.IGNORECASE | re.DOTALL)
            except re.error as exc:
                invalid.append(f"{cleaned}（{exc}）")
    return items, invalid


def _normalize_group_order_with_channels(group_order_raw, restricted_channels: list) -> list[str]:
    ordered: list[str] = []
    seen: set[str] = set()
    if isinstance(group_order_raw, list):
        for raw_name in group_order_raw:
            name = str(raw_name or "").strip()
            if name and name not in seen:
                seen.add(name)
                ordered.append(name)
    for entry in restricted_channels:
        if not isinstance(entry, dict):
            continue
        name = str(entry.get("group_name") or "").strip() or "默认分组"
        entry["group_name"] = name
        if name not in seen:
            seen.add(name)
            ordered.append(name)
    return ordered


def _build_telegram_config_view(app_mod, config: dict) -> dict:
    raw_channels = config.get("restricted_channels", [])
    restricted_channels = [entry for entry in raw_channels if isinstance(entry, dict)]
    effective_group_order = _normalize_group_order_with_channels(
        config.get("group_order", []), restricted_channels
    )

    buckets: dict[str, list[dict]] = {name: [] for name in effective_group_order}
    enabled_count = 0
    paused_count = 0
    forwarding_count = 0
    for entry in restricted_channels:
        g_name = str(entry.get("group_name") or "").strip() or "默认分组"
        entry["group_name"] = g_name
        buckets.setdefault(g_name, []).append(entry)
        if entry.get("enabled", True) is not False:
            enabled_count += 1
        else:
            paused_count += 1
        entry_types = entry.get("monitor_types") or []
        if (
            entry.get("keep_video_message")
            or entry.get("force_forward_all")
            or entry.get("forward_only")
            or ("all" in entry_types)
        ):
            forwarding_count += 1

    grouped_channels: list[dict] = []
    for g_name in effective_group_order:
        items = buckets.get(g_name) or []
        if not items:
            continue
        g_enabled = sum(1 for item in items if item.get("enabled", True) is not False)
        grouped_channels.append(
            {
                "group_name": g_name,
                "channels": items,
                "enabled_count": g_enabled,
                "paused_count": len(items) - g_enabled,
            }
        )

    monitor_status = "未启动"
    try:
        monitor_status = str(app_mod.get_monitor_status() or "未启动")
    except Exception:
        monitor_status = "未启动"

    hdhive_enabled = bool(
        config.get("hdhive_open_api_key")
        or config.get("hdhive_open_api_relay_token")
        or config.get("hdhive_symedia_bridge_enabled")
    )
    bot_token_ready = bool((config.get("bot") or {}).get("token"))
    total_count = len(restricted_channels)
    group_count = len(grouped_channels)
    metric_max = max(total_count, group_count, forwarding_count, 1)

    return {
        "all_groups": effective_group_order,
        "grouped_channels": grouped_channels,
        "total_count": total_count,
        "enabled_count": enabled_count,
        "paused_count": paused_count,
        "group_count": group_count,
        "forwarding_count": forwarding_count,
        "metric_max": metric_max,
        "total_pct": round(total_count / metric_max * 100, 1),
        "group_pct": round(group_count / metric_max * 100, 1),
        "forwarding_pct": round(forwarding_count / metric_max * 100, 1),
        "monitor_status": monitor_status,
        "monitor_running": monitor_status == "运行中",
        "hdhive_enabled": hdhive_enabled,
        "bot_token_ready": bot_token_ready,
    }


def _sync_monitor_after_channel_change(
    app_mod, config: dict, *, start_if_stopped: bool = False
) -> None:
    """Keep monitor lifecycle aligned without killing active downloads.

    telegram_monitor.py listens globally via events.NewMessage() and hot-reloads
    config.json every 5 seconds, so channel/rule edits do not need a forced restart.
    """
    has_tasks = bool(app_mod._has_telegram_monitor_tasks(config))
    status = app_mod.get_monitor_status()
    if not has_tasks:
        if status == "运行中":
            app_mod.stop_monitor_process()
    elif start_if_stopped and status != "运行中":
        app_mod.start_monitor_process()


def _parse_selected_channel_ids(form) -> list[int]:
    """Accept repeated selected_ids fields, a JSON array string, or comma-separated IDs."""
    raw_values = [str(v or "").strip() for v in form.getlist("selected_ids") if str(v or "").strip()]
    if not raw_values:
        return []
    tokens: list[str] = []
    for raw in raw_values:
        if raw.startswith("["):
            parsed = json.loads(raw)
            if not isinstance(parsed, list):
                raise ValueError("selected_ids JSON 必须是数组")
            tokens.extend(str(item).strip() for item in parsed if str(item).strip())
        else:
            tokens.extend(part.strip() for part in re.split(r"[,，\r\n]+", raw) if part.strip())
    result: list[int] = []
    seen: set[int] = set()
    for token in tokens:
        cid = int(token)
        if cid not in seen:
            seen.add(cid)
            result.append(cid)
    return result


def _handle_config_add_restricted(app_mod, config: dict):
    channel_id = (request.form.get("restricted_channel_id") or "").strip()
    channel_mode = (request.form.get("channel_mode") or "").strip().lower()
    download_directory = (request.form.get("download_directory") or "").strip()
    keep_video_message = request.form.get("keep_video_message") == "on"
    force_forward_all = request.form.get("force_forward_all") == "on"
    has_convert_hdhive_field = "convert_hdhive" in request.form
    convert_hdhive = request.form.get("convert_hdhive") == "on"
    target_user_ids_restricted = request.form.get("target_user_ids_restricted") or ""
    group_name = (request.form.get("group_name") or "").strip() or "默认分组"
    channel_name = (request.form.get("channel_name") or "").strip()
    old_channel_id = (request.form.get("old_restricted_channel_id") or "").strip()

    blacklist_keywords, bad_black = _parse_keyword_rules(
        request.form.get("blacklist_keywords", ""), validate_regex=True
    )
    whitelist_keywords, bad_white = _parse_keyword_rules(
        request.form.get("whitelist_keywords", ""), validate_regex=True
    )
    use_drama_library = request.form.get("use_drama_library") == "on"
    guangya_use_message_title_channel = request.form.get("guangya_use_message_title_channel") == "on"
    offline_target_cid = (request.form.get("offline_target_cid") or "").strip()
    share_folder_clean_channel = (request.form.get("share_folder_clean_channel") or "").strip().lower()
    if share_folder_clean_channel not in ("on", "off"):
        share_folder_clean_channel = ""

    raw_types = [t.strip().lower() for t in request.form.getlist("monitor_types") if t and t.strip()]
    monitor_types = [t for t in raw_types if t in ("video", "photo", "audio", "text", "all")]
    forward_scope = (request.form.get("forward_scope") or "").strip().lower()
    forward_only = False

    if not channel_id:
        flash("频道 ID 不能为空。", "error")
        return redirect(url_for("manage_config"))

    try:
        channel_id_int = int(channel_id)
        target_user_ids_list, _ = _parse_keyword_rules(target_user_ids_restricted, validate_regex=False)
        channels = config.setdefault("restricted_channels", [])

        if channel_mode == "forward":
            keep_video_message = True
            download_directory = ""
            if not target_user_ids_list:
                flash("转发模式请填写至少一个转发目标 ID（如 @bot 或数字 ID）。", "error")
                return redirect(url_for("manage_config"))
            specific_types = [t for t in monitor_types if t != "all"]
            if forward_scope == "all" or not specific_types:
                monitor_types = ["all"]
                forward_only = True
            else:
                monitor_types = specific_types
                forward_only = False
        elif channel_mode == "download":
            keep_video_message = False
            force_forward_all = False
            forward_only = False
            target_user_ids_list = []
            specific_types = [t for t in monitor_types if t != "all"]
            monitor_types = specific_types or ["video"]
            if monitor_types != ["text"] and (not download_directory or not os.path.isdir(download_directory)):
                flash("下载模式必须指定已存在的下载目录。", "error")
                return redirect(url_for("manage_config"))
        elif channel_mode == "both":
            keep_video_message = True
            forward_only = False
            if not target_user_ids_list:
                flash("下载并转发模式请填写至少一个转发目标 ID（如 @bot 或数字 ID）。", "error")
                return redirect(url_for("manage_config"))
            specific_types = [t for t in monitor_types if t != "all"]
            monitor_types = specific_types or ["video"]
            if monitor_types != ["text"] and (not download_directory or not os.path.isdir(download_directory)):
                flash("下载并转发模式必须指定已存在的下载目录。", "error")
                return redirect(url_for("manage_config"))
        else:
            # 向后兼容未传 channel_mode 的旧表单或测试请求
            forward_enabled = keep_video_message or force_forward_all
            if not monitor_types:
                if forward_enabled:
                    monitor_types = ["all"]
                    forward_only = True
                    flash("未选择下载类型，已切换为全类型转发（不下载）。", "info")
                else:
                    monitor_types = ["text"]
                    flash("未选择下载类型，已默认改为文本监控。", "info")
            if not forward_enabled and (not download_directory or not os.path.isdir(download_directory)):
                if monitor_types != ["text"]:
                    flash("下载模式必须指定已存在的下载目录（或开启转发 / 改为仅文本监控）。", "error")
                    return redirect(url_for("manage_config"))

        invalid_hints = []
        if bad_black:
            invalid_hints.append(f"黑名单：{', '.join(bad_black[:3])}")
        if bad_white:
            invalid_hints.append(f"白名单：{', '.join(bad_white[:3])}")
        if invalid_hints:
            flash(f"以下规则正则语法有误，运行时将仅按普通文本匹配：{'；'.join(invalid_hints)}", "warning")

        if old_channel_id:
            old_channel_id_int = int(old_channel_id)
            if channel_id_int != old_channel_id_int:
                if any(entry.get("channel_id") == channel_id_int for entry in channels):
                    flash(f"受限频道 {channel_id_int} 已存在。", "warning")
                    return redirect(url_for("manage_config"))

            found = False
            for entry in channels:
                if entry.get("channel_id") == old_channel_id_int:
                    entry["channel_id"] = channel_id_int
                    entry["download_directory"] = download_directory
                    entry.pop("download_video", None)
                    entry["keep_video_message"] = keep_video_message
                    entry["force_forward_all"] = force_forward_all
                    if has_convert_hdhive_field:
                        entry["convert_hdhive"] = convert_hdhive
                    entry["target_user_ids"] = target_user_ids_list
                    entry["group_name"] = group_name
                    entry["channel_name"] = channel_name
                    entry["blacklist_keywords"] = blacklist_keywords
                    entry["whitelist_keywords"] = whitelist_keywords
                    entry.pop("hdhive_include_keywords", None)
                    entry.pop("hdhive_exclude_keywords", None)
                    entry.pop("use_tvchannel_filters", None)
                    entry["use_drama_library"] = use_drama_library
                    entry["guangya_use_message_title"] = guangya_use_message_title_channel
                    entry["offline_target_cid"] = offline_target_cid
                    entry["share_folder_clean"] = share_folder_clean_channel
                    for _k in list(entry.keys()):
                        if _k.startswith("auto_click"):
                            entry.pop(_k, None)
                    entry["monitor_types"] = monitor_types
                    entry["forward_only"] = forward_only
                    entry["enabled"] = entry.get("enabled", True) is not False
                    found = True
                    break

            if found:
                if group_name not in config.get("group_order", []):
                    config.setdefault("group_order", []).append(group_name)
                app_mod.save_config(config)
                _sync_monitor_after_channel_change(app_mod, config, start_if_stopped=False)
                flash("受限频道配置已更新！（运行中的监控将在约 5 秒内自动热加载）", "success")
                return redirect(url_for("manage_config"))
            flash("未找到要更新的频道配置。", "error")
            return redirect(url_for("manage_config"))

        if any(entry.get("channel_id") == channel_id_int for entry in channels):
            flash(f"受限频道 {channel_id_int} 已存在。", "warning")
            return redirect(url_for("manage_config"))

        channels.append(
            {
                "channel_id": channel_id_int,
                "download_directory": download_directory,
                "keep_video_message": keep_video_message,
                "force_forward_all": force_forward_all,
                "convert_hdhive": convert_hdhive if has_convert_hdhive_field else False,
                "target_user_ids": target_user_ids_list,
                "group_name": group_name,
                "channel_name": channel_name,
                "blacklist_keywords": blacklist_keywords,
                "whitelist_keywords": whitelist_keywords,
                "use_drama_library": use_drama_library,
                "guangya_use_message_title": guangya_use_message_title_channel,
                "offline_target_cid": offline_target_cid,
                "share_folder_clean": share_folder_clean_channel,
                "monitor_types": monitor_types,
                "forward_only": forward_only,
                "enabled": True,
            }
        )
        if group_name not in config.get("group_order", []):
            config.setdefault("group_order", []).append(group_name)
        app_mod.save_config(config)
        _sync_monitor_after_channel_change(app_mod, config, start_if_stopped=False)
        flash("受限频道配置添加成功！（运行中的监控将在约 5 秒内自动热加载）", "success")
        return redirect(url_for("manage_config"))
    except ValueError as exc:
        flash(f"频道 ID 必须是整数。错误: {exc}", "error")
        return redirect(url_for("manage_config"))


def _handle_config_toggle_restricted(app_mod, config: dict):
    try:
        channel_id_to_toggle = int(request.form["restricted_channel_id"])
    except (TypeError, ValueError):
        flash("频道 ID 无效。", "error")
        return redirect(url_for("manage_config"))
    found = False
    toggled_entry = None
    state_label = ""
    for entry in config.get("restricted_channels", []):
        if entry.get("channel_id") == channel_id_to_toggle:
            entry["enabled"] = not (entry.get("enabled", True) is not False)
            toggled_entry = entry
            found = True
            state_label = "已启用" if entry["enabled"] else "已暂停"
            break
    if found and toggled_entry is not None:
        app_mod.save_config(config)
        flash(f"Telegram 频道任务{state_label}。", "success")
        if toggled_entry["enabled"]:
            app_mod.start_monitor_process()
        elif not app_mod._has_telegram_monitor_tasks(config):
            app_mod.stop_monitor_process()
    else:
        flash("未找到要切换的频道任务。", "warning")
    return None


def _handle_config_update_hdhive_access(app_mod, config: dict) -> None:
    hdhive_base_url = (request.form.get("hdhive_base_url") or "").strip()
    hdhive_open_api_key = (request.form.get("hdhive_open_api_key") or "").strip()
    hdhive_open_api_client_id = (request.form.get("hdhive_open_api_client_id") or "").strip()
    hdhive_open_api_access_token = (request.form.get("hdhive_open_api_access_token") or "").strip()
    hdhive_open_api_refresh_token = (request.form.get("hdhive_open_api_refresh_token") or "").strip()
    hdhive_open_api_tokens_clear = request.form.get("hdhive_open_api_tokens_clear") == "on"
    hdhive_open_api_direct_unlock = (request.form.get("hdhive_open_api_direct_unlock") or "off").strip().lower() == "on"
    hdhive_auto_unlock_max_points = app_mod._normalize_hdhive_auto_unlock_max_points(
        request.form.get("hdhive_auto_unlock_max_points"),
        default=int(config.get("hdhive_auto_unlock_max_points") or 0),
    )
    hdhive_open_api_relay_server_enabled = request.form.get("hdhive_open_api_relay_server_enabled") == "on"
    hdhive_open_api_relay_max_score_cap = app_mod._normalize_hdhive_auto_unlock_max_points(
        request.form.get("hdhive_open_api_relay_max_score_cap"),
        default=int(config.get("hdhive_open_api_relay_max_score_cap") or 0),
    )
    hdhive_open_api_relay_public_base_url = (
        request.form.get("hdhive_open_api_relay_public_base_url") or ""
    ).strip()
    hdhive_open_api_relay_invite_key = (request.form.get("hdhive_open_api_relay_invite_key") or "").strip()
    hdhive_open_api_relay_invite_key_clear = request.form.get("hdhive_open_api_relay_invite_key_clear") == "on"
    hdhive_open_api_relay_enabled = request.form.get("hdhive_open_api_relay_enabled") == "on"
    hdhive_open_api_relay_base_url = (request.form.get("hdhive_open_api_relay_base_url") or "").strip()
    hdhive_open_api_relay_token = (request.form.get("hdhive_open_api_relay_token") or "").strip()
    hdhive_open_api_relay_token_clear = request.form.get("hdhive_open_api_relay_token_clear") == "on"
    hdhive_open_api_relay_status_interval = app_mod._normalize_hdhive_open_api_relay_status_interval_minutes(
        request.form.get("hdhive_open_api_relay_status_interval_minutes")
    )
    hdhive_symedia_bridge_enabled = request.form.get("hdhive_symedia_bridge_enabled") == "on"
    hdhive_symedia_bridge_base_url = (request.form.get("hdhive_symedia_bridge_base_url") or "").strip()
    hdhive_symedia_bridge_username = (request.form.get("hdhive_symedia_bridge_username") or "").strip()
    hdhive_symedia_bridge_password = request.form.get("hdhive_symedia_bridge_password") or ""
    hdhive_symedia_bridge_password_clear = request.form.get("hdhive_symedia_bridge_password_clear") == "on"
    hdhive_symedia_bridge_cloud_type = app_mod._normalize_symedia_bridge_cloud_type(
        request.form.get("hdhive_symedia_bridge_cloud_type") or "channel_115"
    )
    hdhive_symedia_bridge_transfer_mode = app_mod._normalize_symedia_bridge_transfer_mode(
        request.form.get("hdhive_symedia_bridge_transfer_mode") or "local_115"
    )
    hdhive_symedia_bridge_share_resolve_path = (
        request.form.get("hdhive_symedia_bridge_share_resolve_path") or ""
    ).strip()
    hdhive_symedia_bridge_115_parent_id = (
        request.form.get("hdhive_symedia_bridge_115_parent_id") or ""
    ).strip()
    hdhive_symedia_bridge_115_parent_name = (
        request.form.get("hdhive_symedia_bridge_115_parent_name") or ""
    ).strip()
    hdhive_symedia_bridge_relay_server_enabled = (
        request.form.get("hdhive_symedia_bridge_relay_server_enabled") == "on"
    )
    hdhive_symedia_bridge_relay_max_score_cap = app_mod._normalize_hdhive_auto_unlock_max_points(
        request.form.get("hdhive_symedia_bridge_relay_max_score_cap"),
        default=int(config.get("hdhive_symedia_bridge_relay_max_score_cap") or 0),
    )
    hdhive_symedia_bridge_relay_public_base_url = (
        request.form.get("hdhive_symedia_bridge_relay_public_base_url") or ""
    ).strip()
    hdhive_symedia_bridge_relay_enabled = request.form.get("hdhive_symedia_bridge_relay_enabled") == "on"
    hdhive_symedia_bridge_relay_base_url = (
        request.form.get("hdhive_symedia_bridge_relay_base_url") or ""
    ).strip()
    hdhive_symedia_bridge_relay_token = (request.form.get("hdhive_symedia_bridge_relay_token") or "").strip()
    hdhive_symedia_bridge_relay_token_clear = (
        request.form.get("hdhive_symedia_bridge_relay_token_clear") == "on"
    )

    if hdhive_base_url:
        config["hdhive_base_url"] = hdhive_base_url
    if hdhive_open_api_key:
        config["hdhive_open_api_key"] = hdhive_open_api_key
    config["hdhive_open_api_client_id"] = hdhive_open_api_client_id
    if hdhive_open_api_tokens_clear:
        config["hdhive_open_api_access_token"] = ""
        config["hdhive_open_api_refresh_token"] = ""
        flash("HDHive Open API OAuth Token 已清除。", "info")
    else:
        if hdhive_open_api_access_token:
            config["hdhive_open_api_access_token"] = hdhive_open_api_access_token
        if hdhive_open_api_refresh_token:
            config["hdhive_open_api_refresh_token"] = hdhive_open_api_refresh_token
    config["hdhive_open_api_direct_unlock"] = hdhive_open_api_direct_unlock
    config["hdhive_auto_unlock_max_points"] = hdhive_auto_unlock_max_points
    config["hdhive_open_api_relay_server_enabled"] = hdhive_open_api_relay_server_enabled
    config["hdhive_open_api_relay_max_score_cap"] = hdhive_open_api_relay_max_score_cap
    config["hdhive_open_api_relay_public_base_url"] = hdhive_open_api_relay_public_base_url.rstrip("/")
    if hdhive_open_api_relay_invite_key_clear:
        config["hdhive_open_api_relay_invite_key"] = ""
        flash("Open API 中转站入口口令已清除。", "info")
    elif hdhive_open_api_relay_invite_key:
        config["hdhive_open_api_relay_invite_key"] = hdhive_open_api_relay_invite_key
    config["hdhive_open_api_relay_enabled"] = hdhive_open_api_relay_enabled
    config["hdhive_open_api_relay_base_url"] = hdhive_open_api_relay_base_url.rstrip("/")
    config["hdhive_open_api_relay_status_interval_minutes"] = hdhive_open_api_relay_status_interval
    if hdhive_open_api_relay_token_clear:
        config["hdhive_open_api_relay_token"] = ""
        flash("Open API 中转 Token 已清除。", "info")
    elif hdhive_open_api_relay_token:
        config["hdhive_open_api_relay_token"] = hdhive_open_api_relay_token

    existing_symedia_password = str(config.get("hdhive_symedia_bridge_password") or "")
    config["hdhive_symedia_bridge_enabled"] = hdhive_symedia_bridge_enabled
    config["hdhive_symedia_bridge_base_url"] = hdhive_symedia_bridge_base_url.rstrip("/")
    config["hdhive_symedia_bridge_username"] = hdhive_symedia_bridge_username
    config["hdhive_symedia_bridge_cloud_type"] = hdhive_symedia_bridge_cloud_type
    config["hdhive_symedia_bridge_transfer_mode"] = hdhive_symedia_bridge_transfer_mode
    config["hdhive_symedia_bridge_share_resolve_path"] = hdhive_symedia_bridge_share_resolve_path
    config["hdhive_symedia_bridge_115_parent_id"] = hdhive_symedia_bridge_115_parent_id
    config["hdhive_symedia_bridge_115_parent_name"] = hdhive_symedia_bridge_115_parent_name
    config["hdhive_symedia_bridge_relay_server_enabled"] = hdhive_symedia_bridge_relay_server_enabled
    config["hdhive_symedia_bridge_relay_max_score_cap"] = hdhive_symedia_bridge_relay_max_score_cap
    config["hdhive_symedia_bridge_relay_public_base_url"] = (
        hdhive_symedia_bridge_relay_public_base_url.rstrip("/")
    )
    config["hdhive_symedia_bridge_relay_enabled"] = hdhive_symedia_bridge_relay_enabled
    config["hdhive_symedia_bridge_relay_base_url"] = hdhive_symedia_bridge_relay_base_url.rstrip("/")
    if hdhive_symedia_bridge_relay_token_clear:
        config["hdhive_symedia_bridge_relay_token"] = ""
        flash("Symedia 授权网关 Token 已清除。", "info")
    elif hdhive_symedia_bridge_relay_token:
        config["hdhive_symedia_bridge_relay_token"] = hdhive_symedia_bridge_relay_token
    if hdhive_symedia_bridge_password_clear:
        config["hdhive_symedia_bridge_password"] = ""
        flash("Symedia 桥接密码已清除。", "info")
    elif hdhive_symedia_bridge_password:
        config["hdhive_symedia_bridge_password"] = hdhive_symedia_bridge_password
    else:
        config["hdhive_symedia_bridge_password"] = existing_symedia_password
    app_mod.save_config(config)
    flash("HDHive / Symedia 桥接配置已更新！", "success")


def _handle_config_bulk_manage_restricted(app_mod, config: dict):
    sub_action = (request.form.get("sub_action") or "").strip()
    try:
        selected_ids = _parse_selected_channel_ids(request.form)
    except Exception:
        flash("选择的频道 ID 无效。", "error")
        return redirect(url_for("manage_config"))

    if not selected_ids:
        flash("请先选择要操作的频道。", "warning")
        return redirect(url_for("manage_config"))

    selected_set = set(selected_ids)
    channels = config.setdefault("restricted_channels", [])

    if sub_action == "delete":
        before = len(channels)
        config["restricted_channels"] = [
            entry for entry in channels if entry.get("channel_id") not in selected_set
        ]
        deleted = before - len(config["restricted_channels"])
        app_mod.save_config(config)
        _sync_monitor_after_channel_change(app_mod, config, start_if_stopped=False)
        flash(f"已批量删除 {deleted} 个频道配置。", "success")
    elif sub_action in ("move", "move_group"):
        target_group = (request.form.get("target_group") or "").strip()
        if not target_group:
            flash("请选择目标分组。", "warning")
            return redirect(url_for("manage_config"))
        if target_group == "NEW_GROUP":
            flash("请输入有效的新分组名称。", "info")
            return redirect(url_for("manage_config"))
        count = 0
        for entry in channels:
            if entry.get("channel_id") in selected_set:
                entry["group_name"] = target_group
                count += 1
        if count > 0:
            if target_group not in config.get("group_order", []):
                config.setdefault("group_order", []).append(target_group)
            app_mod.save_config(config)
            flash(f"已将 {count} 个频道移动到分组: {target_group}", "success")
        else:
            flash("未找到匹配的待移动频道。", "warning")
    elif sub_action == "enable":
        count = 0
        for entry in channels:
            if entry.get("channel_id") in selected_set:
                entry["enabled"] = True
                count += 1
        if count > 0:
            app_mod.save_config(config)
            _sync_monitor_after_channel_change(app_mod, config, start_if_stopped=True)
            flash(f"已批量启用 {count} 个频道任务。", "success")
        else:
            flash("未找到匹配的待启用频道。", "warning")
    elif sub_action == "pause":
        count = 0
        for entry in channels:
            if entry.get("channel_id") in selected_set:
                entry["enabled"] = False
                count += 1
        if count > 0:
            app_mod.save_config(config)
            _sync_monitor_after_channel_change(app_mod, config, start_if_stopped=False)
            flash(f"已批量暂停 {count} 个频道任务。", "success")
        else:
            flash("未找到匹配的待暂停频道。", "warning")
    else:
        flash("不支持的批量操作。", "warning")
    return redirect(url_for("manage_config"))


def register_core_routes(flask_app, app_mod) -> None:
    @flask_app.route("/")
    @app_mod.login_required
    async def index():
        config = app_mod.load_config()
        download_risk_stats = app_mod.load_download_risk_stats()
        api_id = config["telegram"].get("api_id")
        api_hash = config["telegram"].get("api_hash")
        bot_token = config.get("bot", {}).get("token")

        api_id_env = os.environ.get("TELEGRAM_API_ID")
        api_hash_env = os.environ.get("TELEGRAM_API_HASH")
        bot_token_env = os.environ.get("TELEGRAM_BOT_TOKEN")

        if not (api_id_env and api_hash_env):
            if api_id or api_hash:
                flash("警告: 建议将 Telegram API 凭据存储在环境变量中而不是 config.json 中。", "warning")

        if not bot_token_env and bot_token:
            flash("提示: 建议将 Bot Token 也存储在环境变量 (TELEGRAM_BOT_TOKEN) 中。", "info")

        auth_status = "未认证"
        session_file = os.path.join(app_mod.CONFIG_DIR, app_mod.TELEGRAM_SESSION_NAME + ".session")
        if os.path.exists(session_file):
            auth_status = "已认证 (会话文件存在)"

        download_queue_stats = app_mod.load_download_queue_stats()

        try:
            log_window_minutes = int(config.get("log_insights_window_minutes", 5) or 0)
        except Exception:
            log_window_minutes = 5
        log_window_minutes = max(0, min(log_window_minutes, 1440))
        log_window_seconds = log_window_minutes * 60 if log_window_minutes > 0 else None
        risk_alert_window_minutes = log_window_minutes if log_window_minutes > 0 else 5
        download_risk_stats["recent_blocked"] = app_mod._download_risk_block_is_recent(
            download_risk_stats,
            risk_alert_window_minutes,
        )
        download_risk_stats["alert_window_minutes"] = risk_alert_window_minutes

        activity_log_limit = 4000
        tg_log_lines = app_mod.tg_monitor_mgr.get_full_log_lines(max_lines=activity_log_limit)
        file_log_lines = app_mod.file_monitor_mgr.get_full_log_lines(max_lines=activity_log_limit)
        bot_log_lines = app_mod.bot_monitor_mgr.get_full_log_lines(max_lines=activity_log_limit)
        drama_log_lines = app_mod._read_drama_calendar_log_lines(max_lines=activity_log_limit)
        tg_log_insights = app_mod._build_log_insights(tg_log_lines, window_seconds=log_window_seconds)
        bot_log_insights = app_mod._build_log_insights(bot_log_lines, window_seconds=log_window_seconds)
        activity_trends = app_mod._build_dashboard_activity_trends(
            {
                "telegram": tg_log_lines,
                "file": file_log_lines,
                "bot": bot_log_lines,
                "drama": drama_log_lines,
            },
            window_seconds=log_window_seconds,
        )
        app_mod._ensure_emby_gap_fill_scheduler_started()
        try:
            from app import play_proxy as _play_proxy

            play_proxy_summary = _play_proxy.get_dashboard_summary(config.get("playback_proxy"))
        except Exception:
            play_proxy_summary = {
                "enabled": False,
                "state_label": "未启用",
                "state_tone": "warning",
                "servers": [],
                "servers_ok": 0,
                "servers_total": 0,
                "accounts": [],
                "accounts_ok": 0,
                "accounts_total": 0,
                "accounts_cooldown": 0,
                "active_plays": 0,
                "cache_alive": 0,
                "cache_entries": 0,
                "play_copies_count": 0,
                "redirect_24h": 0,
                "blocked_24h": 0,
                "other_24h": 0,
                "total_24h": 0,
                "last_access": None,
            }
        return render_template(
            "index.html",
            config=config,
            auth_status=auth_status,
            monitor_status=app_mod.get_monitor_status(),
            file_monitor_status=app_mod.get_file_monitor_status(),
            bot_monitor_status=app_mod.get_bot_monitor_status(),
            scheduler_state=app_mod.get_drama_scheduler_state(),
            download_risk_stats=download_risk_stats,
            download_queue_stats=download_queue_stats,
            tg_last_log=tg_log_insights.get("last_activity", {}),
            bot_last_log=bot_log_insights.get("last_activity", {}),
            bot_log_insights=bot_log_insights,
            bot_process_info=app_mod._get_process_info(app_mod.bot_monitor_mgr),
            bot_queue_size=app_mod._load_message_queue_size(),
            activity_trends=activity_trends,
            log_window_minutes=log_window_minutes,
            play_proxy_summary=play_proxy_summary,
        )

    @flask_app.route("/toggle_debug", methods=["POST"])
    @app_mod.login_required
    def toggle_debug():
        config = app_mod.load_config()
        debug_mode = request.form.get("debug_mode") == "on"
        config["debug_mode"] = debug_mode
        app_mod.save_config(config)

        if app_mod.get_monitor_status() == "运行中":
            app_mod.stop_monitor_process()
            app_mod.start_monitor_process()

        flash(f"DEBUG 模式已{'开启' if debug_mode else '关闭'}", "success")
        return redirect(url_for("index"))

    @flask_app.route("/update_log_insights_window", methods=["POST"])
    @app_mod.login_required
    def update_log_insights_window():
        config = app_mod.load_config()
        raw = request.form.get("log_insights_window_minutes", config.get("log_insights_window_minutes", 5))
        try:
            minutes = int(raw)
        except Exception:
            minutes = int(config.get("log_insights_window_minutes", 5) or 0)
        minutes = max(0, min(minutes, 1440))
        config["log_insights_window_minutes"] = minutes
        app_mod.save_config(config)
        label = "全部" if minutes == 0 else f"{minutes} 分钟"
        flash(f"主页概览统计窗口已更新为 {label}。", "success")
        return redirect(url_for("index"))

    @flask_app.route("/api/version/check", methods=["GET"])
    @app_mod.login_required
    def api_version_check():
        force = str(request.args.get("force") or "").strip().lower() in {"1", "true", "yes", "on"}
        return jsonify(app_mod._get_version_check_result(force=force))

    @flask_app.route("/api/release_history", methods=["GET"])
    @app_mod.login_required
    def api_release_history():
        history = list(app_mod.RELEASE_HISTORY)
        resp = jsonify({
            "success": True,
            "total": len(history),
            "items": history[5:],
        })
        resp.headers["Cache-Control"] = "private, max-age=3600"
        return resp

    @flask_app.route("/login", methods=["GET", "POST"])
    @app_mod.login_required
    async def login():
        config = app_mod.load_config()

        api_id_env = os.environ.get("TELEGRAM_API_ID")
        api_hash_env = os.environ.get("TELEGRAM_API_HASH")

        if api_id_env and api_hash_env:
            config["telegram"]["api_id"] = int(api_id_env)
            config["telegram"]["api_hash"] = api_hash_env
            flash("正在使用环境变量中的 Telegram API 凭据。", "info")

        if request.method == "POST":
            api_id_input = request.form["api_id"]
            api_hash_input = request.form["api_hash"]
            phone = request.form["phone"]
            flask_telethon_client = None

            try:
                if not (api_id_env and api_hash_env):
                    config["telegram"]["api_id"] = int(api_id_input)
                    config["telegram"]["api_hash"] = api_hash_input
                    app_mod.save_config(config)

                session_file_path = os.path.join(app_mod.CONFIG_DIR, app_mod.TELEGRAM_SESSION_NAME)
                telethon_proxy = app_mod._build_telethon_proxy_from_config(config)
                telethon_args = {}
                if telethon_proxy:
                    telethon_args["proxy"] = telethon_proxy
                flask_telethon_client = app_mod.TelegramClient(
                    session_file_path, int(api_id_input), api_hash_input, **telethon_args
                )
                await flask_telethon_client.connect()

                send_code_result = await flask_telethon_client.send_code_request(phone)
                app_mod.phone_number_for_auth = phone
                app_mod.code_hash_for_auth = send_code_result.phone_code_hash

                flash(f"验证码已发送到 {phone}，请检查您的 Telegram 应用。", "info")
                await flask_telethon_client.disconnect()
                return redirect(url_for("verify_code"))

            except Exception as exc:
                flash(f"登录失败: {exc}", "error")
                if flask_telethon_client:
                    await flask_telethon_client.disconnect()
                return redirect(url_for("login"))

        return render_template("login.html", config=config, api_id_env=api_id_env, api_hash_env=api_hash_env)

    @flask_app.route("/verify_code", methods=["GET", "POST"])
    @app_mod.login_required
    async def verify_code():
        if not app_mod.phone_number_for_auth or not app_mod.code_hash_for_auth:
            flash("请先进行登录。", "warning")
            return redirect(url_for("login"))

        config = app_mod.load_config()
        api_id_env = os.environ.get("TELEGRAM_API_ID")
        api_hash_env = os.environ.get("TELEGRAM_API_HASH")

        if api_id_env and api_hash_env:
            api_id = int(api_id_env)
            api_hash = api_hash_env
        else:
            api_id = config["telegram"].get("api_id")
            api_hash = config["telegram"].get("api_hash")

        session_name = config["telegram"].get("session_name", app_mod.TELEGRAM_SESSION_NAME)

        if not api_id or not api_hash:
            flash("Telegram API 凭据未设置。", "error")
            return redirect(url_for("login"))

        session_file_path = os.path.join(app_mod.CONFIG_DIR, session_name)
        telethon_proxy = app_mod._build_telethon_proxy_from_config(config)
        telethon_args = {}
        if telethon_proxy:
            telethon_args["proxy"] = telethon_proxy
        client_for_verify = app_mod.TelegramClient(session_file_path, api_id, api_hash, **telethon_args)

        if request.method == "POST":
            code = request.form["code"]
            password = request.form.get("password")

            try:
                await client_for_verify.connect()
                if password:
                    await client_for_verify.sign_in(password=password)
                else:
                    await client_for_verify.sign_in(
                        phone=app_mod.phone_number_for_auth,
                        phone_code_hash=app_mod.code_hash_for_auth,
                        code=code,
                    )

                flash("Telegram 认证成功！", "success")
                await client_for_verify.disconnect()
                app_mod.phone_number_for_auth = None
                app_mod.code_hash_for_auth = None
                return redirect(url_for("index"))

            except app_mod.PhoneCodeExpiredError:
                flash("验证码已过期，请重新发送请求。", "error")
                await client_for_verify.disconnect()
                app_mod.phone_number_for_auth = None
                app_mod.code_hash_for_auth = None
                return redirect(url_for("login"))
            except app_mod.PhoneCodeInvalidError:
                flash("验证码错误，请重新输入。", "error")
                if client_for_verify.is_connected():
                    await client_for_verify.disconnect()
                return render_template("verify_code.html", show_password_input=True)
            except app_mod.SessionPasswordNeededError:
                flash("您的账户启用了两步验证。请输入密码。", "info")
                if client_for_verify.is_connected():
                    await client_for_verify.disconnect()
                return render_template("verify_code.html", show_password_input=True)
            except Exception as exc:
                flash(f"认证失败: {exc}", "error")
                if client_for_verify.is_connected():
                    await client_for_verify.disconnect()
                app_mod.phone_number_for_auth = None
                app_mod.code_hash_for_auth = None
                return redirect(url_for("login"))

        if client_for_verify.is_connected():
            await client_for_verify.disconnect()

        return render_template("verify_code.html")

    @flask_app.route("/logout")
    @app_mod.login_required
    async def logout():
        session_file = os.path.join(app_mod.CONFIG_DIR, app_mod.TELEGRAM_SESSION_NAME + ".session")
        if os.path.exists(session_file):
            os.remove(session_file)
            flash("会话文件已清除，您已登出。", "info")
        else:
            flash("没有找到会话文件。", "warning")

        app_mod.stop_monitor_process()
        return redirect(url_for("index"))

    @flask_app.route("/config", methods=["GET", "POST"])
    @app_mod.login_required
    def manage_config():
        config = app_mod.load_config()
        if request.method == "POST":
            action = request.form.get("action")
            should_restart_monitor = True
            if action == "add":
                source_channel = request.form["source_channel"]
                target_users = request.form["target_users"]
                try:
                    source_channel_id = int(source_channel)
                    target_user_ids = [uid.strip() for uid in target_users.split(",") if uid.strip()]
                    if any(entry["source_channel_id"] == source_channel_id for entry in config["channels_to_forward"]):
                        flash(f"频道 {source_channel_id} 已存在。", "warning")
                    else:
                        config["channels_to_forward"].append(
                            {
                                "source_channel_id": source_channel_id,
                                "target_user_ids": target_user_ids,
                            }
                        )
                        app_mod.save_config(config)
                        flash("配置添加成功！", "success")
                except ValueError:
                    flash("频道 ID 必须是整数；用户 ID 可以是整数或用户名。", "error")

            elif action == "delete":
                raw_cid = (request.form.get("channel_id") or "").strip()
                try:
                    channel_id_to_delete = int(raw_cid)
                except (TypeError, ValueError):
                    flash("频道 ID 无效。", "error")
                    return redirect(url_for("manage_config"))
                config["channels_to_forward"] = [
                    entry for entry in config.get("channels_to_forward", [])
                    if entry.get("source_channel_id") != channel_id_to_delete
                ]
                app_mod.save_config(config)
                _sync_monitor_after_channel_change(app_mod, config, start_if_stopped=False)
                should_restart_monitor = False
                flash("配置删除成功！", "success")

            elif action == "add_restricted":
                should_restart_monitor = False
                resp = _handle_config_add_restricted(app_mod, config)
                if resp is not None:
                    return resp

            elif action == "toggle_restricted":
                should_restart_monitor = False
                resp = _handle_config_toggle_restricted(app_mod, config)
                if resp is not None:
                    return resp

            elif action == "delete_restricted":
                should_restart_monitor = False
                raw_cid = (request.form.get("restricted_channel_id") or "").strip()
                try:
                    channel_id_to_delete = int(raw_cid)
                except (TypeError, ValueError):
                    flash("频道 ID 无效。", "error")
                    return redirect(url_for("manage_config"))
                config["restricted_channels"] = [
                    entry for entry in config.get("restricted_channels", [])
                    if entry.get("channel_id") != channel_id_to_delete
                ]
                app_mod.save_config(config)
                _sync_monitor_after_channel_change(app_mod, config, start_if_stopped=False)
                flash("受限频道配置删除成功！", "success")

            elif action == "update_proxy":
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
                flash(f"{app_mod._proxy_scope_label(proxy_scope)}已更新！", "success")

            elif action == "update_hdhive_access":
                _handle_config_update_hdhive_access(app_mod, config)

            elif action == "update_self_service":
                apply_self_service_form(app_mod, config)

            elif action == "clear_proxy":
                proxy_scope = app_mod._normalize_proxy_scope(request.form.get("proxy_scope") or "service")
                app_mod._clear_proxy_scope(config, proxy_scope)
                app_mod.save_config(config)
                flash(f"{app_mod._proxy_scope_label(proxy_scope)}已清除！", "info")

            elif action == "reorder_groups":
                group_order_str = request.form.get("group_order", "[]")
                try:
                    parsed_order = json.loads(group_order_str)
                    if not isinstance(parsed_order, list):
                        return jsonify({"error": "group_order 必须是数组"}), 400
                    config["group_order"] = _normalize_group_order_with_channels(
                        parsed_order, config.get("restricted_channels", [])
                    )
                    app_mod.save_config(config)
                    return jsonify({"success": True})
                except json.JSONDecodeError as exc:
                    return jsonify({"error": f"JSON解析错误: {exc}"}), 400

            elif action == "update_bot":
                should_restart_monitor = False
                apply_bot_form(app_mod, config)

            elif action == "update_guangya":
                should_restart_monitor = False
                apply_guangya_form(app_mod, config, restart_bot_if_running=True)

            elif action == "import_guangya_flash_json":
                should_restart_monitor = False
                apply_guangya_flash_import_form(app_mod, config, include_progress_hint=False)

            elif action == "update_filename_blacklist":
                should_restart_monitor = False
                blacklist_str = request.form.get("filename_blacklist_keywords", "")
                items, _ = _parse_keyword_rules(blacklist_str, validate_regex=False)
                config["filename_blacklist"] = items
                app_mod.save_config(config)
                flash("文件名清理规则已更新！", "success")

            elif action == "update_global_blacklist":
                should_restart_monitor = False
                global_blacklist_str = request.form.get("global_blacklist_keywords", "")
                items, bad_regex = _parse_keyword_rules(global_blacklist_str, validate_regex=True)
                config["global_blacklist_keywords"] = items
                app_mod.save_config(config)
                if bad_regex:
                    flash(
                        f"全局黑名单已保存，但以下正则语法有误（仅按普通文本匹配）：{', '.join(bad_regex[:3])}",
                        "warning",
                    )
                else:
                    flash("全局黑名单关键词已更新！", "success")

            elif action == "update_monitor_settings":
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
                config["startup_tv_whitelist_scan_limit"] = max(0, min(limit, 200))
                app_mod.save_config(config)
                flash("监控启动回溯设置已更新！", "success")

            elif action == "bulk_manage_restricted":
                should_restart_monitor = False
                resp = _handle_config_bulk_manage_restricted(app_mod, config)
                if resp is not None:
                    return resp

            if should_restart_monitor and app_mod.get_monitor_status() == "运行中":
                app_mod.stop_monitor_process()
                app_mod.start_monitor_process()

            return redirect(url_for("manage_config"))

        tg_view = _build_telegram_config_view(app_mod, config)
        return render_template("config.html", config=config, tg_view=tg_view)

    @flask_app.route("/config/rules", methods=["GET", "POST"])
    @app_mod.login_required
    def telegram_rules():
        config = app_mod.load_config()
        if request.method == "POST":
            action = (request.form.get("action") or "").strip()
            if action == "update_filename_blacklist":
                blacklist_str = request.form.get("filename_blacklist_keywords", "")
                items, _ = _parse_keyword_rules(blacklist_str, validate_regex=False)
                config["filename_blacklist"] = items
                app_mod.save_config(config)
                flash("文件名清理规则已更新！（运行中的监控将在约 5 秒内自动热加载）", "success")
            elif action == "update_global_blacklist":
                global_blacklist_str = request.form.get("global_blacklist_keywords", "")
                items, bad_regex = _parse_keyword_rules(global_blacklist_str, validate_regex=True)
                config["global_blacklist_keywords"] = items
                app_mod.save_config(config)
                if bad_regex:
                    flash(
                        f"全局黑名单已保存，但以下正则语法有误（仅按普通文本匹配）：{', '.join(bad_regex[:3])}",
                        "warning",
                    )
                else:
                    flash("全局黑名单关键词已更新！（运行中的监控将在约 5 秒内自动热加载）", "success")
            else:
                flash("未知的规则操作。", "warning")

            return redirect(url_for("telegram_rules"))

        tg_view = _build_telegram_config_view(app_mod, config)
        return render_template("telegram_rules.html", config=config, tg_view=tg_view)

    @flask_app.route("/web_login", methods=["GET", "POST"])
    async def web_login():
        config = app_mod.load_config()
        web_auth = config.get("web_auth", {})

        if not web_auth.get("password_hash"):
            if request.method == "POST":
                username = request.form.get("username")
                password = request.form.get("password")
                expected_username = web_auth.get("username", "admin")
                if username == expected_username and password:
                    web_auth["password_hash"] = generate_password_hash(password)
                    web_auth["username"] = expected_username
                    config["web_auth"] = web_auth
                    app_mod.save_config(config)
                    flash("初始密码已设置成功，请登录。", "success")
                    return redirect(url_for("web_login"))
                flash("请提供有效的用户名和密码来设置初始密码。", "error")
            return render_template("web_setup_password.html", username=web_auth.get("username", "admin"))

        if request.method == "POST":
            username = request.form.get("username")
            password = request.form.get("password")

            if username == web_auth.get("username") and check_password_hash(web_auth["password_hash"], password):
                session["logged_in"] = True
                flash("登录成功！", "success")
                return redirect(url_for("index"))
            flash("用户名或密码错误。", "error")

        return render_template("web_login.html", username=web_auth.get("username", "admin"))

    @flask_app.route("/web_logout")
    def web_logout():
        session.pop("logged_in", None)
        flash("您已成功退出登录。", "info")
        return redirect(url_for("web_login"))
