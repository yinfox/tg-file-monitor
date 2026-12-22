"""Process actions, file sync config, downloader, directory browser & 115/HDHive test routes."""

from __future__ import annotations

import asyncio
import os
import re
import tempfile
import threading
import uuid
from flask import flash, jsonify, redirect, render_template, request, url_for

from app.routes.config_form_helpers import (
    apply_115_form,
    apply_download_risk_control_form,
    apply_guangya_form,
)


def _norm_task_dir(raw: str) -> str:
    text = str(raw or "").strip()
    return os.path.abspath(text) if text else ""


def _find_file_task_index(
    tasks: list, source_dir: str, destination_dir: str = "", action: str = ""
) -> int:
    src_raw = str(source_dir or "").strip()
    if not src_raw:
        return -1
    src_abs = _norm_task_dir(src_raw)
    dst_raw = str(destination_dir or "").strip()
    dst_abs = _norm_task_dir(dst_raw)
    act_raw = str(action or "").strip()

    if dst_raw or act_raw:
        for idx, task in enumerate(tasks):
            if not isinstance(task, dict):
                continue
            t_src = str(task.get("source_dir") or "").strip()
            if t_src != src_raw and _norm_task_dir(t_src) != src_abs:
                continue
            if dst_raw:
                t_dst = str(task.get("destination_dir") or "").strip()
                if t_dst != dst_raw and _norm_task_dir(t_dst) != dst_abs:
                    continue
            if act_raw and str(task.get("action") or "").strip() != act_raw:
                continue
            return idx

    for idx, task in enumerate(tasks):
        if not isinstance(task, dict):
            continue
        t_src = str(task.get("source_dir") or "").strip()
        if t_src == src_raw or _norm_task_dir(t_src) == src_abs:
            return idx
    return -1


def _build_file_config_view(app_mod, config: dict, download_risk_stats: dict | None) -> dict:
    raw_tasks = config.get("file_monitoring_tasks", [])
    tasks = [task for task in raw_tasks if isinstance(task, dict)]
    risk = config.get("download_risk_control") if isinstance(config.get("download_risk_control"), dict) else {}
    queue_alert = config.get("download_queue_alert") if isinstance(config.get("download_queue_alert"), dict) else {}
    blocked_total = int((download_risk_stats or {}).get("blocked_total") or 0)

    enabled_count = 0
    paused_count = 0
    second_transfer_count = 0
    move_like_count = 0
    for task in tasks:
        if task.get("enabled", True) is not False:
            enabled_count += 1
        else:
            paused_count += 1
        is_recursive = bool(
            task.get("recursive_file_sync") or task.get("incremental_directory_sync")
        )
        if task.get("enable_second_transfer", True) and not is_recursive:
            second_transfer_count += 1
        if task.get("action") in ("move", "copy_and_delete"):
            move_like_count += 1

    total_count = len(tasks)
    metric_max = max(total_count, second_transfer_count, move_like_count, blocked_total, 1)

    monitor_status = "未启动"
    try:
        monitor_status = str(app_mod.get_file_monitor_status() or "未启动")
    except Exception:
        monitor_status = "未启动"

    return {
        "tasks": tasks,
        "total_count": total_count,
        "enabled_count": enabled_count,
        "paused_count": paused_count,
        "second_transfer_count": second_transfer_count,
        "move_like_count": move_like_count,
        "blocked_total": blocked_total,
        "total_pct": round(total_count / metric_max * 100, 1),
        "second_transfer_pct": round(second_transfer_count / metric_max * 100, 1),
        "move_like_pct": round(move_like_count / metric_max * 100, 1),
        "blocked_pct": round(blocked_total / metric_max * 100, 1),
        "monitor_status": monitor_status,
        "monitor_running": monitor_status == "运行中",
        "risk_enabled": bool(risk.get("enabled", True)),
        "queue_alert_enabled": bool(queue_alert.get("enabled", False)),
        "has_115_cookie": bool(config.get("115_cookie") or config.get("web_115_cookie")),
        "debug_mode": bool(config.get("debug_mode", False)),
        "allowed_browse_path": str(config.get("allowed_browse_path") or "/"),
    }


def _handle_file_config_cleanup_empty_dirs(app_mod, config: dict):
    task_source_dir = (request.form.get("source_dir") or "").strip()
    task_destination_dir = (request.form.get("destination_dir") or "").strip()
    task_action = (request.form.get("task_action") or "").strip()
    tasks = config.get("file_monitoring_tasks", [])
    idx = _find_file_task_index(tasks, task_source_dir, task_destination_dir, task_action)
    task = tasks[idx] if idx >= 0 else None
    if not task or not str(task.get("source_cid") or "").strip():
        flash("该任务未配置 115 源目录 CID，无法清理。", "warning")
        return redirect(url_for("manage_file_config"))
    cookie_key = "115_secondary_cookie" if task.get("source_115_account") == "secondary" else "115_cookie"
    cookie = config.get(cookie_key) or (config.get("web_115_cookie") if cookie_key == "115_cookie" else "")
    if not app_mod.Client115 or not cookie:
        flash("源账号 115 客户端不可用或未配置 Cookie。", "error")
        return redirect(url_for("manage_file_config"))
    try:
        source_cid = str(task.get("source_cid")).strip()
        if source_cid.startswith("U_"):
            source_cid = source_cid.split("_")[-1]
        if not source_cid or source_cid == "0":
            raise ValueError("拒绝清理根目录或空 CID")
        client = app_mod.Client115(cookie=cookie)
        from file_monitor import cleanup_empty_remote_dirs_for_task

        result = cleanup_empty_remote_dirs_for_task(client, source_cid, task)
        level = "success" if result.get("success") else "error"
        flash(result.get("message") or "一次性清理完成", level)
    except Exception as exc:
        flash(f"一次性清理失败: {exc}", "error")
    return redirect(url_for("manage_file_config"))


def _handle_file_config_toggle_task(app_mod, config: dict):
    task_source_dir = (request.form.get("source_dir") or "").strip()
    task_destination_dir = (request.form.get("destination_dir") or "").strip()
    task_action = (request.form.get("task_action") or "").strip()
    tasks = config.get("file_monitoring_tasks", [])
    idx = _find_file_task_index(tasks, task_source_dir, task_destination_dir, task_action)
    if idx >= 0:
        toggled_task = tasks[idx]
        was_running = app_mod.get_file_monitor_status() == "运行中"
        toggled_task["enabled"] = not (toggled_task.get("enabled", True) is not False)
        state_label = "已启用" if toggled_task["enabled"] else "已暂停"
        app_mod.save_config(config)
        flash(f"文件同步任务{state_label}。", "success")
        if toggled_task["enabled"] and not was_running:
            app_mod.start_file_monitor_process()
        else:
            app_mod._restart_file_monitor_after_config_change(config)
    else:
        flash("未找到要切换的文件同步任务。", "warning")
    return redirect(url_for("manage_file_config"))


def _parse_sync_rename_rules_from_form(raw_text: str) -> list[dict]:
    sync_rename_rules = []
    for line in (raw_text or "").splitlines():
        if "=>" not in line:
            continue
        pattern, replacement = line.split("=>", 1)
        pattern, replacement = pattern.strip(), replacement.strip()
        if not pattern:
            continue
        try:
            re.compile(pattern)
            sync_rename_rules.append({"pattern": pattern, "replacement": replacement})
        except re.error:
            flash(f"重命名规则正则无效，已忽略: {pattern}", "warning")
    return sync_rename_rules


def _parse_sync_keyword_routes_from_form(raw_text: str) -> list[dict]:
    sync_keyword_routes = []
    for line in (raw_text or "").splitlines():
        if "=>" not in line:
            continue
        keyword_text, route_destination = line.split("=>", 1)
        route_destination = route_destination.strip()
        keywords = [part.strip() for part in re.split(r"[|｜]", keyword_text) if part.strip()]
        for keyword in keywords:
            if route_destination:
                sync_keyword_routes.append({"keyword": keyword, "destination": route_destination})
    return sync_keyword_routes


def _handle_file_config_add_or_update_task(app_mod, config: dict):
    source_dir_raw = (request.form.get("source_dir") or "").strip()
    destination_dir_raw = (request.form.get("destination_dir") or "").strip()
    if not source_dir_raw or not destination_dir_raw:
        flash("源目录和目标目录不能为空。", "error")
        return redirect(url_for("manage_file_config"))

    source_dir = os.path.abspath(source_dir_raw)
    destination_dir = os.path.abspath(destination_dir_raw)
    action_type = (request.form.get("action_type") or "copy").strip()
    if action_type not in ("copy", "move", "copy_and_delete"):
        action_type = "copy"
    handle_duplicate = (request.form.get("handle_duplicate") or "rename").strip()
    if handle_duplicate not in ("rename", "overwrite", "skip"):
        handle_duplicate = "rename"

    stable_time = request.form.get("stable_time", 10)
    dir_stable_time = request.form.get("dir_stable_time", 30)
    enable_second_transfer = request.form.get("enable_second_transfer") == "on"
    enable_mid_copy_check = request.form.get("enable_mid_copy_check") == "on"
    mid_copy_check_interval = request.form.get("mid_copy_check_interval", 30)
    mid_copy_chunk_size_mb = request.form.get("mid_copy_chunk_size_mb", 8)
    target_cid = (request.form.get("target_cid") or "").strip()
    source_cid = (request.form.get("source_cid") or "").strip()
    source_115_account = (request.form.get("source_115_account") or "primary").strip()
    target_115_account = (request.form.get("target_115_account") or "primary").strip()
    if source_115_account not in ("primary", "secondary"):
        source_115_account = "primary"
    if target_115_account not in ("primary", "secondary"):
        target_115_account = "primary"
    extension_whitelist = app_mod._normalize_extension_whitelist(request.form.get("extension_whitelist"))
    extension_filter_mode = (request.form.get("extension_filter_mode") or "whitelist").strip()
    if extension_filter_mode not in ("whitelist", "blacklist"):
        extension_filter_mode = "whitelist"
    group_recordings_by_prefix = request.form.get("group_recordings_by_prefix") == "on"
    recursive_file_sync = request.form.get("recursive_file_sync") == "on"
    has_prefix_field = "sync_name_prefix" in request.form
    has_suffix_field = "sync_name_suffix" in request.form
    sync_name_prefix = (request.form.get("sync_name_prefix") or "").strip()
    sync_name_suffix = (request.form.get("sync_name_suffix") or "").strip()
    sync_inherit_parent_name_for_alnum_single_file = (
        request.form.get("sync_inherit_parent_name_for_alnum_single_file") == "on"
    )
    sync_rename_rules = _parse_sync_rename_rules_from_form(request.form.get("sync_rename_rules") or "")
    sync_keyword_routes = _parse_sync_keyword_routes_from_form(request.form.get("sync_keyword_routes") or "")
    sync_delete_small_files = request.form.get("sync_delete_small_files") == "on"
    sync_remove_empty_subdirs = request.form.get("sync_remove_empty_subdirs") == "on"
    sync_extract_rar = request.form.get("sync_extract_rar") == "on"
    try:
        sync_min_file_size_mb = max(0, int(request.form.get("sync_min_file_size_mb", 0) or 0))
    except (TypeError, ValueError):
        sync_min_file_size_mb = 0

    if source_dir == destination_dir:
        flash("源目录和目标目录不能相同。", "error")
        return redirect(url_for("manage_file_config"))

    try:
        stable_time = int(stable_time)
        dir_stable_time = int(dir_stable_time)
        mid_copy_check_interval = int(mid_copy_check_interval)
        mid_copy_chunk_size_mb = int(mid_copy_chunk_size_mb)
        if stable_time < 1 or dir_stable_time < 1 or mid_copy_check_interval < 1 or mid_copy_chunk_size_mb < 1:
            raise ValueError("interval/size must be >= 1")
        delete_source_after_transfer = request.form.get("delete_source_after_transfer") == "on"
        old_source_dir_raw = (request.form.get("old_source_dir") or "").strip()
        old_destination_dir_raw = (request.form.get("old_destination_dir") or "").strip()
        old_action_raw = (request.form.get("old_action") or "").strip()
        tasks = config.setdefault("file_monitoring_tasks", [])

        base_task = {
            "source_dir": source_dir,
            "destination_dir": destination_dir,
            "action": action_type,
            "stable_time": stable_time,
            "dir_stable_time": dir_stable_time,
            "handle_duplicate": handle_duplicate,
            "enable_second_transfer": enable_second_transfer,
            "enable_mid_copy_check": enable_mid_copy_check,
            "mid_copy_check_interval": mid_copy_check_interval,
            "mid_copy_chunk_size": mid_copy_chunk_size_mb * 1024 * 1024,
            "target_cid": target_cid,
            "source_cid": source_cid,
            "source_115_account": source_115_account,
            "target_115_account": target_115_account,
            "extension_whitelist": extension_whitelist,
            "extension_filter_mode": extension_filter_mode,
            "group_recordings_by_prefix": group_recordings_by_prefix,
            "recursive_file_sync": recursive_file_sync,
            "sync_inherit_parent_name_for_alnum_single_file": sync_inherit_parent_name_for_alnum_single_file,
            "delete_source_after_transfer": delete_source_after_transfer,
            "sync_rename_rules": sync_rename_rules,
            "sync_keyword_routes": sync_keyword_routes,
            "sync_min_file_size_bytes": sync_min_file_size_mb * 1024 * 1024,
            "sync_delete_small_files": sync_delete_small_files,
            "sync_remove_empty_subdirs": sync_remove_empty_subdirs,
            "sync_extract_rar": sync_extract_rar,
        }
        if has_prefix_field:
            base_task["sync_name_prefix"] = sync_name_prefix
        if has_suffix_field:
            base_task["sync_name_suffix"] = sync_name_suffix

        if old_source_dir_raw:
            edit_idx = _find_file_task_index(tasks, old_source_dir_raw, old_destination_dir_raw, old_action_raw)
            if any(
                idx != edit_idx
                and task.get("source_dir") == source_dir
                and task.get("destination_dir") == destination_dir
                and task.get("action") == action_type
                for idx, task in enumerate(tasks)
                if isinstance(task, dict)
            ):
                flash(f"源目录 '{source_dir}' + 目标目录 + 动作完全相同的任务已存在。", "warning")
                return redirect(url_for("manage_file_config"))

            if edit_idx >= 0:
                existing = tasks[edit_idx]
                updated_task = {**existing, **base_task, "enabled": existing.get("enabled", True) is not False}
                existing.clear()
                existing.update(updated_task)
                app_mod.save_config(config)
                flash("文件监控任务更新成功！", "success")
            else:
                flash("未找到要更新的任务，已改为新增。", "warning")
                tasks.append({**base_task, "enabled": True})
                app_mod.save_config(config)
                flash("文件监控任务添加成功！", "success")
        else:
            if any(
                task.get("source_dir") == source_dir
                and task.get("destination_dir") == destination_dir
                and task.get("action") == action_type
                for task in tasks
                if isinstance(task, dict)
            ):
                flash(f"源目录 '{source_dir}' + 目标目录 + 动作完全相同的任务已存在。", "warning")
                return redirect(url_for("manage_file_config"))
            tasks.append({**base_task, "enabled": True})
            app_mod.save_config(config)
            flash("文件监控任务添加成功！", "success")
    except ValueError:
        flash("稳定时间、目录稳定时间、检测间隔和块大小必须是整数，且大于等于 1。", "error")
        return redirect(url_for("manage_file_config"))
    return None


def register_ops_routes(flask_app, app_mod) -> None:
    @flask_app.route("/monitor_action", methods=["POST"])
    @app_mod.login_required
    def monitor_action():
        action = request.form["action"]
        if action == "start":
            app_mod.start_monitor_process()
        elif action == "stop":
            app_mod.stop_monitor_process()
        return redirect(url_for("index"))

    @flask_app.route("/file_config/global", methods=["GET", "POST"])
    @app_mod.login_required
    def file_global_config():
        config = app_mod.load_config()
        download_risk_stats = app_mod.load_download_risk_stats()
        if request.method == "POST":
            action = request.form.get("action")
            changed = False
            if action == "update_global":
                changed = app_mod._update_file_global_settings_from_request(config) is not False
            else:
                flash("未知的文件同步全局操作。", "warning")
            if changed:
                app_mod._restart_file_monitor_after_config_change(config)
            return redirect(url_for("file_global_config"))
        file_view = _build_file_config_view(app_mod, config, download_risk_stats)
        return render_template(
            "file_global.html",
            config=config,
            download_risk_stats=download_risk_stats,
            file_view=file_view,
        )

    @flask_app.route("/file_config", methods=["GET", "POST"])
    @app_mod.login_required
    def manage_file_config():
        config = app_mod.load_config()
        download_risk_stats = app_mod.load_download_risk_stats()
        if request.method == "POST":
            action = request.form.get("action")
            changed = False
            if action == "cleanup_task_empty_dirs":
                return _handle_file_config_cleanup_empty_dirs(app_mod, config)
            if action == "toggle_task":
                return _handle_file_config_toggle_task(app_mod, config)
            if action == "add":
                resp = _handle_file_config_add_or_update_task(app_mod, config)
                if resp is not None:
                    return resp
                changed = True
            elif action == "delete":
                source_dir_to_delete = (request.form.get("source_dir") or "").strip()
                destination_to_delete = (request.form.get("destination_dir") or "").strip()
                action_to_delete = (request.form.get("task_action") or "").strip()
                if not source_dir_to_delete:
                    flash("缺少要删除的任务源目录。", "error")
                    return redirect(url_for("manage_file_config"))
                tasks = config.get("file_monitoring_tasks", [])
                if destination_to_delete or action_to_delete:
                    idx = _find_file_task_index(
                        tasks, source_dir_to_delete, destination_to_delete, action_to_delete
                    )
                    if idx >= 0:
                        tasks.pop(idx)
                        app_mod.save_config(config)
                        flash("文件监控任务删除成功！", "success")
                        changed = True
                    else:
                        flash("未找到要删除的文件监控任务。", "warning")
                else:
                    src_abs = _norm_task_dir(source_dir_to_delete)
                    before = len(tasks)
                    config["file_monitoring_tasks"] = [
                        task
                        for task in tasks
                        if not isinstance(task, dict)
                        or (
                            str(task.get("source_dir") or "").strip() != source_dir_to_delete
                            and _norm_task_dir(task.get("source_dir") or "") != src_abs
                        )
                    ]
                    if len(config["file_monitoring_tasks"]) < before:
                        app_mod.save_config(config)
                        flash("文件监控任务删除成功！", "success")
                        changed = True
                    else:
                        flash("未找到要删除的文件监控任务。", "warning")
            elif action == "update_global":
                changed = app_mod._update_file_global_settings_from_request(config) is not False
            elif action == "update_115":
                apply_115_form(app_mod, config)
                changed = True
            elif action == "update_guangya":
                apply_guangya_form(app_mod, config, restart_bot_if_running=False)
                changed = True
            elif action == "update_download_risk_control":
                changed = apply_download_risk_control_form(app_mod, config) is not False

            if changed:
                app_mod._restart_file_monitor_after_config_change(config)
            return redirect(url_for("manage_file_config"))

        file_view = _build_file_config_view(app_mod, config, download_risk_stats)
        return render_template(
            "file_config.html",
            config=config,
            download_risk_stats=download_risk_stats,
            file_view=file_view,
        )

    @flask_app.route("/file_monitor_action", methods=["POST"])
    @app_mod.login_required
    def file_monitor_action():
        action = request.form["action"]
        if action == "start":
            if not app_mod._has_file_monitor_tasks(app_mod.load_config()):
                flash("未配置文件监控任务，无法启动。", "warning")
            else:
                app_mod.start_file_monitor_process()
        elif action == "stop":
            app_mod.stop_file_monitor_process()
        return redirect(url_for("index"))

    @flask_app.route("/bot_monitor_action", methods=["POST"])
    @app_mod.login_required
    def bot_monitor_action():
        action = request.form["action"]
        if action == "start":
            app_mod.start_bot_monitor_process()
        elif action == "stop":
            app_mod.stop_bot_monitor_process()
        return redirect(url_for("index"))

    @flask_app.route("/api/get_channel_info", methods=["POST"])
    @app_mod.login_required
    async def api_get_channel_info():
        try:
            data = request.get_json(silent=True)
            if not data:
                return jsonify({"error": "无效的 JSON 请求"}), 400
            channel_id = data.get("channel_id")
            if channel_id is None or str(channel_id).strip() == "":
                return jsonify({"error": "缺少频道 ID"}), 400
            try:
                cid = int(str(channel_id).strip())
            except (TypeError, ValueError):
                return jsonify({"error": "频道 ID 必须是整数"}), 400

            config = app_mod.load_config()
            api_id = os.environ.get("TELEGRAM_API_ID") or config["telegram"].get("api_id")
            api_hash = os.environ.get("TELEGRAM_API_HASH") or config["telegram"].get("api_hash")
            if not api_id or not api_hash:
                return jsonify({"error": "未配置 API ID 或 API Hash"}), 400

            session_name = config["telegram"].get("session_name", app_mod.TELEGRAM_SESSION_NAME)
            if not os.path.isabs(app_mod.CONFIG_DIR):
                project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
                actual_config_dir = os.path.join(project_root, "config")
            else:
                actual_config_dir = app_mod.CONFIG_DIR

            session_file_path = os.path.join(actual_config_dir, session_name)
            if not os.path.exists(session_file_path + ".session"):
                return jsonify({"error": "Telegram 会话文件不存在，请先登录认证"}), 404

            telethon_proxy = app_mod._build_telethon_proxy_from_config(config)
            telethon_args = {}
            if telethon_proxy:
                telethon_args["proxy"] = telethon_proxy
            client = app_mod.TelegramClient(session_file_path, int(api_id), api_hash, **telethon_args)
            try:
                await asyncio.wait_for(client.connect(), timeout=10)
                if not await client.is_user_authorized():
                    return jsonify({"error": "Telegram 未认证，请重新登录"}), 401
                try:
                    entity = await client.get_entity(cid)
                    title = getattr(entity, "title", None) or getattr(entity, "username", None) or str(cid)
                    return jsonify({"success": True, "title": title})
                except Exception as exc:
                    return jsonify({"error": f"获取频道信息失败: {exc}"}), 500
            except asyncio.TimeoutError:
                return jsonify(
                    {"error": "连接 Telegram 超时，可能是网络问题或数据库被占用 (请尝试停止监控进程再试)"}
                ), 504
            except Exception as exc:
                error_msg = str(exc)
                if "database is locked" in error_msg.lower():
                    return jsonify(
                        {"error": "数据库已锁定。请先停止监控主程序，然后再获取名称 (同一个会话不能同时被两个进程打开)"}
                    ), 503
                return jsonify({"error": f"Telegram 连接错误: {error_msg}"}), 500
            finally:
                try:
                    await client.disconnect()
                except Exception:
                    pass
        except Exception as exc:
            return jsonify({"error": f"服务器内部错误: {exc}"}), 500

    _VALID_QUALITY_MODES = ("super_fast_720p", "fast_compatible", "balanced_hd", "ultra_quality")
    _MAX_COOKIE_FILE_BYTES = 2 * 1024 * 1024
    _HTTP_URL_RE = re.compile(r"https?://[^\s<>'\"`]+", re.IGNORECASE)

    def _extract_download_url(raw: str) -> str:
        text = str(raw or "").strip()
        if not text:
            return ""
        match = _HTTP_URL_RE.search(text)
        if not match:
            return ""
        return match.group(0).rstrip("，。；！？、）)】』》”’.,;!?)]}")

    def _check_dir_writable(target_dir: str) -> tuple[bool, str]:
        write_test = os.path.join(target_dir, f".write_test_{uuid.uuid4().hex}")
        try:
            os.makedirs(target_dir, exist_ok=True)
            with open(write_test, "w", encoding="utf-8") as handle:
                handle.write("ok")
            return True, ""
        except Exception as exc:
            return False, str(exc)
        finally:
            if os.path.exists(write_test):
                try:
                    os.remove(write_test)
                except Exception:
                    pass

    def _schedule_downloader_coro(coro):
        create_task_fn = getattr(app_mod.asyncio, "create_task", None)
        if callable(create_task_fn) and getattr(create_task_fn, "__module__", "") != "asyncio.tasks":
            return create_task_fn(coro)

        def _runner():
            try:
                asyncio.run(coro)
            except Exception:
                pass

        thread = threading.Thread(target=_runner, name="web-downloader-task", daemon=True)
        thread.start()
        return thread

    @flask_app.route("/downloader")
    @app_mod.login_required
    def downloader_page():
        config = app_mod.load_config()
        interval, auto_refresh, _, _ = app_mod._resolve_log_view_config(config)
        project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        dl_cfg = config.get("downloader") if isinstance(config.get("downloader"), dict) else {}
        default_path = dl_cfg.get("default_path")
        quality_mode = dl_cfg.get("quality_mode", "balanced_hd")
        if quality_mode not in _VALID_QUALITY_MODES:
            quality_mode = "balanced_hd"
        if not default_path:
            default_path = os.path.join(project_root, "downloads")
        status = app_mod.downloader.get_status_snapshot() if hasattr(app_mod.downloader, "get_status_snapshot") else {}
        return render_template(
            "downloader.html",
            default_path=default_path,
            quality_mode=quality_mode,
            refresh_interval=interval,
            auto_refresh=auto_refresh,
            allowed_browse_path=config.get("allowed_browse_path") or "/",
            proxy_configured=bool(app_mod._build_proxy_url_from_config(config, "downloader")),
            active_tasks=int(status.get("active_tasks") or 0),
        )

    @flask_app.route("/api/download", methods=["POST"])
    @app_mod.login_required
    async def api_download():
        raw_url = request.form.get("url") or ""
        url = _extract_download_url(raw_url)
        output_dir_raw = str(request.form.get("output_dir") or "").strip()
        browser = (request.form.get("browser") or "").strip() or None
        quality_mode = (request.form.get("quality_mode") or "balanced_hd").strip()
        if quality_mode not in _VALID_QUALITY_MODES:
            quality_mode = "balanced_hd"
        cookie_file = request.files.get("cookie_file")

        if not raw_url.strip() or not output_dir_raw:
            return jsonify({"error": "请填写视频链接和保存目录"}), 400
        if not url:
            return jsonify({"error": "未识别到有效的 http/https 视频链接"}), 400

        output_dir = os.path.abspath(os.path.expanduser(output_dir_raw))
        if not output_dir:
            return jsonify({"error": "保存目录不能为空"}), 400

        writable, write_err = _check_dir_writable(output_dir)
        if not writable:
            return jsonify({"error": f"保存目录不可写: {write_err}"}), 400

        cookie_path = None
        if cookie_file and getattr(cookie_file, "filename", ""):
            cookie_bytes = cookie_file.read(_MAX_COOKIE_FILE_BYTES + 1)
            if len(cookie_bytes) > _MAX_COOKIE_FILE_BYTES:
                return jsonify({"error": "Cookies 文件不能超过 2MB"}), 400
            if cookie_bytes:
                cookie_dir = os.path.join(tempfile.gettempdir(), "tg_fm_cookies")
                os.makedirs(cookie_dir, exist_ok=True)
                cookie_path = os.path.join(cookie_dir, f"cookie_{uuid.uuid4().hex}.txt")
                with open(cookie_path, "wb") as handle:
                    handle.write(cookie_bytes)

        try:
            config = app_mod.load_config()
            downloader_cfg = config.setdefault("downloader", {})
            if downloader_cfg.get("default_path") != output_dir:
                downloader_cfg["default_path"] = output_dir
            if downloader_cfg.get("quality_mode") != quality_mode:
                downloader_cfg["quality_mode"] = quality_mode
            app_mod.save_config(config)

            downloader_proxy_url = app_mod._build_proxy_url_from_config(config, "downloader")

            async def _download_and_cleanup_cookie():
                try:
                    await app_mod.downloader.download_task(
                        url,
                        output_dir,
                        cookie_path,
                        browser,
                        downloader_proxy_url,
                        quality_mode_override=quality_mode,
                    )
                finally:
                    if cookie_path and os.path.exists(cookie_path):
                        try:
                            os.remove(cookie_path)
                        except Exception:
                            pass

            _schedule_downloader_coro(_download_and_cleanup_cookie())
        except Exception as exc:
            if cookie_path and os.path.exists(cookie_path):
                try:
                    os.remove(cookie_path)
                except Exception:
                    pass
            return jsonify({"error": f"提交下载任务失败: {exc}"}), 500
        return jsonify({
            "success": True,
            "url": url,
            "output_dir": output_dir,
            "quality_mode": quality_mode,
        })

    @flask_app.route("/api/downloader/default_path", methods=["POST"])
    @app_mod.login_required
    def api_set_downloader_default_path():
        data = request.get_json(silent=True) or {}
        output_dir = str(data.get("output_dir", "")).strip()
        quality_mode = str(data.get("quality_mode", "balanced_hd")).strip()
        if quality_mode not in _VALID_QUALITY_MODES:
            quality_mode = "balanced_hd"

        normalized_output_dir = None
        if output_dir:
            normalized_output_dir = os.path.abspath(os.path.expanduser(output_dir))
            writable, write_err = _check_dir_writable(normalized_output_dir)
            if not writable:
                return jsonify({"error": f"保存目录不可写: {write_err}"}), 400

        config = app_mod.load_config()
        downloader_cfg = config.setdefault("downloader", {})
        if normalized_output_dir:
            downloader_cfg["default_path"] = normalized_output_dir
        downloader_cfg["quality_mode"] = quality_mode
        app_mod.save_config(config)

        return jsonify(
            {
                "success": True,
                "default_path": downloader_cfg.get("default_path", ""),
                "quality_mode": quality_mode,
            }
        )

    @flask_app.route("/api/115/test_upload_chain", methods=["POST"])
    @app_mod.login_required
    def api_test_115_upload_chain():
        config = app_mod.load_config()
        payload = request.get_json(silent=True) or {}

        merged_115 = dict(config)
        merged_115.update(payload)
        cookie = app_mod._get_115_cookie(merged_115)
        target_cid = app_mod._get_115_target_cid(merged_115)

        if not cookie:
            return (
                jsonify(
                    {
                        "success": False,
                        "message": "未填写 115 Cookie，无法检测上传链路。",
                        "error": "NO_COOKIE",
                    }
                ),
                400,
            )

        target = f"U_1_{target_cid}" if target_cid else "U_1_0"

        if not app_mod.Client115:
            return (
                jsonify(
                    {
                        "success": False,
                        "message": "115 组件不可用，无法检测上传链路。",
                        "error": "CLIENT_NOT_AVAILABLE",
                    }
                ),
                503,
            )

        try:
            client = app_mod.Client115(cookie=cookie)
        except Exception as exc:
            return (
                jsonify(
                    {
                        "success": False,
                        "message": f"初始化 115 客户端失败: {exc}",
                        "error": "CLIENT_INIT_FAILED",
                    }
                ),
                500,
            )

        result = client.test_upload_chain(target=target)
        status_code = (
            200 if result.get("success") else (401 if result.get("error") == "COOKIE_RELOGIN_REQUIRED" else 400)
        )
        return jsonify(result), status_code

    @flask_app.route("/api/115/browse_dirs", methods=["POST"])
    @app_mod.login_required
    def api_115_browse_dirs():
        config = app_mod.load_config()
        payload = request.get_json(silent=True) or {}

        account = str(payload.get("account") or "primary").strip().lower()
        cookie = str(payload.get("cookie") or "").strip()
        if not cookie:
            if account == "secondary":
                cookie = str(config.get("115_secondary_cookie") or "").strip()
            else:
                cookie = app_mod._get_115_cookie(config)
        if not cookie:
            return (
                jsonify(
                    {
                        "success": False,
                        "message": "未配置该账号的 115 Cookie，无法浏览目录。",
                        "error": "NO_COOKIE",
                    }
                ),
                400,
            )

        cid = str(payload.get("cid") or "0").strip()
        if cid.upper().startswith("U_"):
            cid = cid.split("_")[-1]
        if not cid.isdigit():
            cid = "0"

        if not app_mod.Client115:
            return (
                jsonify(
                    {
                        "success": False,
                        "message": "115 组件不可用，无法浏览目录。",
                        "error": "CLIENT_NOT_AVAILABLE",
                    }
                ),
                503,
            )

        try:
            client = app_mod.Client115(cookie=cookie)
        except Exception as exc:
            return (
                jsonify(
                    {
                        "success": False,
                        "message": f"初始化 115 客户端失败: {exc}",
                        "error": "CLIENT_INIT_FAILED",
                    }
                ),
                500,
            )

        result = client.list_folder_items(cid, limit=1150)
        if not result.get("success"):
            status_code = 401 if result.get("error_code") in (401, 40101) else 400
            return (
                jsonify(
                    {
                        "success": False,
                        "message": result.get("message") or "读取目录失败",
                        "error": result.get("error"),
                        "cid": cid,
                    }
                ),
                status_code,
            )

        dirs = [
            {"cid": item["id"], "name": item["name"]}
            for item in (result.get("items") or [])
            if item.get("is_dir")
        ]
        dirs.sort(key=lambda d: d["name"])
        return jsonify({"success": True, "cid": cid, "dirs": dirs})

    @flask_app.route("/api/browse_dir", methods=["POST"])
    @app_mod.login_required
    def api_browse_dir():
        config = app_mod.load_config()
        allowed_path = os.path.abspath(config.get("allowed_browse_path") or os.getcwd())

        data = request.get_json(silent=True)
        if not isinstance(data, dict):
            data = {}
        current_path = data.get("path")
        include_files = bool(data.get("include_files"))
        if not current_path:
            current_path = allowed_path

        abs_path = os.path.abspath(os.path.expanduser(str(current_path)))
        try:
            in_allowed = os.path.commonpath([allowed_path, abs_path]) == allowed_path
        except ValueError:
            in_allowed = False
        if not in_allowed:
            return jsonify({"error": "拒绝访问：路径超出允许浏览的范围。"}), 403
        if not os.path.isdir(abs_path):
            return jsonify({"error": "路径不是有效目录或不存在。"}), 400

        dirs = []
        files = []
        try:
            for entry in os.listdir(abs_path):
                entry_path = os.path.join(abs_path, entry)
                if os.path.isdir(entry_path):
                    dirs.append({"name": entry, "type": "dir", "path": entry_path})
                elif include_files and os.path.isfile(entry_path):
                    try:
                        size = os.path.getsize(entry_path)
                    except OSError:
                        size = 0
                    files.append({"name": entry, "type": "file", "path": entry_path, "size": size})
        except PermissionError:
            return jsonify({"error": "没有权限访问此目录。"}), 403
        except Exception as exc:
            return jsonify({"error": f"读取目录失败: {exc}"}), 500

        dirs.sort(key=lambda item: item["name"].casefold())
        files.sort(key=lambda item: item["name"].casefold())
        items = []
        if abs_path != allowed_path:
            items.append({"name": "..", "type": "dir", "path": os.path.dirname(abs_path)})
        items.extend(dirs)
        items.extend(files)
        return jsonify({"path": abs_path, "items": items})

    @flask_app.route("/api/115/browse", methods=["POST"])
    @app_mod.login_required
    def api_115_browse():
        data = request.get_json(silent=True) or {}
        account = str(data.get("account") or "primary").strip().lower()
        if account not in ("primary", "secondary"):
            return jsonify({"error": "无效的 115 账号"}), 400

        config = app_mod.load_config()
        cookie_key = "115_secondary_cookie" if account == "secondary" else "115_cookie"
        cookie = str(config.get(cookie_key) or "").strip()
        if not cookie or not app_mod.Client115:
            return jsonify({"error": "所选 115 账号未配置或客户端不可用"}), 400

        cid = str(data.get("cid") or "0").strip()
        client = app_mod.Client115(cookie=cookie)
        result = client.list_folder_items(cid, limit=1150)
        if not result.get("success"):
            return jsonify({"error": result.get("message") or "目录读取失败"}), 400
        folders = [
            {"cid": str(item.get("id") or ""), "name": str(item.get("name") or "")}
            for item in result.get("items") or []
            if item.get("is_dir") and item.get("id")
        ]
        folders.sort(key=lambda item: item["name"].casefold())
        return jsonify({"cid": str(result.get("cid") or cid), "items": folders})

    @flask_app.route("/api/hdhive/test_connection", methods=["POST"])
    @app_mod.login_required
    def api_hdhive_test_connection():
        config = app_mod.load_config()
        payload = {}
        try:
            payload = request.get_json(silent=True) or {}
        except Exception:
            payload = {}
        if not isinstance(payload, dict):
            payload = {}
        config = app_mod._merge_hdhive_test_payload_config(config, payload)
        base_url = (config.get("hdhive_base_url") or "https://re0.me").strip()
        api_key = (config.get("hdhive_open_api_key") or "").strip()
        relay_cfg = app_mod._hdhive_open_api_relay_client_config(config)
        symedia_bridge_cfg = app_mod._symedia_bridge_client_config(config)
        mode = str(payload.get("mode") or "").strip().lower()
        if mode not in ("api", "auto", "bridge", ""):
            mode = ""

        if mode in ("", "auto", "api", "bridge") and symedia_bridge_cfg.get("ready"):
            return jsonify(app_mod._test_hdhive_symedia_bridge_api(config))

        if mode == "bridge":
            return jsonify(app_mod._test_hdhive_symedia_bridge_api(config))

        if mode in ("", "auto", "api") and (relay_cfg.get("ready") or api_key):
            use_relay = bool(relay_cfg.get("ready"))
            ping = (
                app_mod._hdhive_open_api_relay_status(relay_cfg.get("base_url") or "", relay_cfg.get("token") or "")
                if use_relay
                else app_mod._hdhive_open_api_ping(base_url, api_key)
            )
            if isinstance(ping, dict) and ping.get("success") is True:
                details = []
                data = ping.get("data") if isinstance(ping.get("data"), dict) else {}
                if data:
                    if data.get("api_key_id") is not None:
                        details.append(f"api_key_id={data.get('api_key_id')}")
                    if data.get("name"):
                        details.append(f"name={data.get('name')}")
                relay_info = ping.get("relay") if isinstance(ping.get("relay"), dict) else {}
                if relay_info.get("label"):
                    details.append(f"relay={relay_info.get('label')}")
                message = "Open API 中转可用" if use_relay else "Open API 应用 Secret 有效"
                return jsonify({"success": True, "message": message, "details": details})
            msg = (ping.get("message") if isinstance(ping, dict) else None) or (
                "Open API 中转不可用" if use_relay else "Open API 应用 Secret 无效"
            )
            code = (ping.get("code") if isinstance(ping, dict) else None) or ""
            detail = f"code={code}" if code else "code=unknown"
            return jsonify({"success": False, "message": msg, "details": [detail]})

        return (
            jsonify(
                {
                    "success": False,
                    "message": "未配置 HDHive OpenAPI、中转站或 Symedia 桥接",
                    "details": ["mode=api_or_bridge"],
                }
            ),
            400,
        )
