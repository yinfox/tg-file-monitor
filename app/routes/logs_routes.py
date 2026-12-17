"""Log center, log stream/view, clear & download routes."""

from __future__ import annotations

import io
import os
import time

from flask import flash, jsonify, redirect, render_template, request, send_file, url_for
from app.log_utils import has_sensitive_log_content, reset_trim_throttle, sanitize_log_text


_LOG_CENTER_CARDS = [
    {
        "title": "Emby 管理日志",
        "icon": "bi-journal-code",
        "tone": "teal",
        "endpoint": "emby_manage_log",
        "source": "Emby 管理",
        "summary": "配置保存、查漏补缺、媒体扫描、删除认证与角色中文化记录。",
        "meta": "操作日志",
    },
    {
        "title": "Telegram 日志中心",
        "icon": "bi-card-text",
        "tone": "blue",
        "endpoint": "monitor_log",
        "source": "Telegram 监控",
        "summary": "采集进程、下载队列、并发降速与实时运行输出。",
        "meta": "运行日志",
    },
    {
        "title": "文件同步日志中心",
        "icon": "bi-journal-text",
        "tone": "rose",
        "endpoint": "file_monitor_log",
        "source": "文件同步进程",
        "summary": "目录监控、文件同步、转存流转和异常状态输出。",
        "meta": "同步日志",
    },
    {
        "title": "追剧日志中心",
        "icon": "bi-journal-check",
        "tone": "green",
        "endpoint": "drama_calendar_log",
        "source": "追剧调度",
        "summary": "追剧白名单提取、定时调度、清理和联动执行记录。",
        "meta": "调度日志",
    },
    {
        "title": "AVDB 自动下载日志",
        "icon": "bi-cloud-arrow-down",
        "tone": "violet",
        "endpoint": "avdb_log",
        "source": "AVDB 调度 / 手动提交",
        "summary": "自动查询、资源匹配、增量基线、跳过、提交下载和异常结果。",
        "meta": "下载日志",
    },
    {
        "title": "黄果内容日志",
        "icon": "bi-camera-reels",
        "tone": "violet",
        "endpoint": "huangguo_short_drama_log",
        "source": "黄果内容统一定时任务 / 手动执行",
        "summary": "黄果短剧日志（含 AI 换脸、AI 魔改）栏目抓取、海报处理、下载和失败重试记录。",
        "meta": "下载日志",
    },
    {
        "title": "转存日志",
        "icon": "bi-cloud-arrow-down",
        "tone": "cyan",
        "endpoint": "transfer_log",
        "source": "自助观影 / Bot / 中转桥接",
        "summary": "按表格记录转存时间、内容、115 链接、来源、结果和目标目录。",
        "meta": "表格日志",
    },
    {
        "title": "中转桥接日志",
        "icon": "bi-diagram-3",
        "tone": "amber",
        "endpoint": "relay_bridge_log",
        "source": "OpenAPI / Symedia 中转",
        "summary": "客户机调用状态、资源查询、解析、转存、解锁和撤销记录。",
        "meta": "审计日志",
    },
    {
        "title": "播放代理日志",
        "icon": "bi-play-btn",
        "tone": "violet",
        "endpoint": "play_proxy_log",
        "source": "播放代理（115/123 直链 · 跨号秒传）",
        "summary": "Emby 播放拦截、302 直链解析、跨号秒传、副本清理与反代异常记录。",
        "meta": "运行日志",
    },
]

# 通用文件型服务日志规格表：自动生成 view / data / clear / download 四组端点
_GENERIC_FILE_LOG_SPECS = [
    {
        "route": "/avdb_log",
        "endpoint": "avdb_log",
        "data_route": "/avdb_log_data",
        "data_endpoint": "avdb_log_data",
        "clear_route": "/clear_avdb_log",
        "clear_endpoint": "clear_avdb_log",
        "download_route": "/download_avdb_log",
        "download_endpoint": "download_avdb_log",
        "file_attr": "AVDB_LOG_FILE",
        "empty_text": "暂无 AVDB 自动下载日志。",
        "label": "AVDB 自动下载日志",
        "download_prefix": "avdb",
        "render_kwargs": {
            "service_title": "AVDB 自动下载日志",
            "service_icon": "bi-cloud-arrow-down",
            "service_description": "集中查看 AVDB 自动查询、匹配、基线、跳过、下载提交与异常输出。",
            "service_source": "AVDB 调度 / 手动提交",
            "service_config_endpoint": "avdb_page",
            "service_config_label": "AVDB 配置",
            "service_data_endpoint": "avdb_log_data",
            "service_download_endpoint": "download_avdb_log",
            "service_clear_endpoint": "clear_avdb_log",
            "service_clear_confirm": "确认清除 AVDB 自动下载日志吗？",
        },
    },
    {
        "route": "/huangguo_short_drama_log",
        "endpoint": "huangguo_short_drama_log",
        "data_route": "/huangguo_short_drama_log_data",
        "data_endpoint": "huangguo_short_drama_log_data",
        "clear_route": "/clear_huangguo_short_drama_log",
        "clear_endpoint": "clear_huangguo_short_drama_log",
        "download_route": "/download_huangguo_short_drama_log",
        "download_endpoint": "download_huangguo_short_drama_log",
        "file_attr": "HUANGGUO_SHORT_DRAMA_LOG_FILE",
        "empty_text": "暂无黄果短剧日志。",
        "label": "黄果短剧日志",
        "download_prefix": "huangguo_short_drama",
        "render_kwargs": {
            "service_title": "黄果短剧日志（含 AI 换脸 / AI 魔改）",
            "service_icon": "bi-camera-reels",
            "service_description": "集中查看黄果短剧、AI 换脸、AI 魔改栏目抓取、海报处理、下载、跳过和调度结果。",
            "service_source": "黄果内容统一定时任务 / 手动执行",
            "service_config_endpoint": "extension_config",
            "service_config_label": "黄果短剧配置",
            "service_data_endpoint": "huangguo_short_drama_log_data",
            "service_status_endpoint": "huangguo_short_drama_status_api",
            "service_control_endpoint": "huangguo_short_drama_control_api",
            "service_download_endpoint": "download_huangguo_short_drama_log",
            "service_clear_endpoint": "clear_huangguo_short_drama_log",
            "service_clear_confirm": "确认清除黄果短剧日志吗？",
        },
    },
    {
        "route": "/huangguo_ai_huanlian_log",
        "endpoint": "huangguo_ai_huanlian_log",
        "data_route": "/huangguo_ai_huanlian_log_data",
        "data_endpoint": "huangguo_ai_huanlian_log_data",
        "clear_route": "/clear_huangguo_ai_huanlian_log",
        "clear_endpoint": "clear_huangguo_ai_huanlian_log",
        "download_route": "/download_huangguo_ai_huanlian_log",
        "download_endpoint": "download_huangguo_ai_huanlian_log",
        "file_attr": "HUANGGUO_AI_HUANLIAN_LOG_FILE",
        "empty_text": "暂无黄果 AI 换脸日志。",
        "label": "黄果 AI 换脸日志",
        "download_prefix": "huangguo_ai_huanlian",
        "render_kwargs": {
            "service_title": "黄果 AI 换脸日志",
            "service_icon": "bi-person-bounding-box",
            "service_description": "集中查看黄果 AI 换脸栏目抓取、封面处理、视频下载、跳过和调度结果。",
            "service_source": "黄果 AI 换脸定时任务 / 手动执行",
            "service_config_endpoint": "extension_config",
            "service_config_label": "AI 换脸配置",
            "service_data_endpoint": "huangguo_ai_huanlian_log_data",
            "service_download_endpoint": "download_huangguo_ai_huanlian_log",
            "service_clear_endpoint": "clear_huangguo_ai_huanlian_log",
            "service_clear_confirm": "确认清除黄果 AI 换脸日志吗？",
        },
    },
    {
        "route": "/huangguo_ai_mogai_log",
        "endpoint": "huangguo_ai_mogai_log",
        "data_route": "/huangguo_ai_mogai_log_data",
        "data_endpoint": "huangguo_ai_mogai_log_data",
        "clear_route": "/clear_huangguo_ai_mogai_log",
        "clear_endpoint": "clear_huangguo_ai_mogai_log",
        "download_route": "/download_huangguo_ai_mogai_log",
        "download_endpoint": "download_huangguo_ai_mogai_log",
        "file_attr": "HUANGGUO_AI_MOGAI_LOG_FILE",
        "empty_text": "暂无黄果 AI 魔改日志。",
        "label": "黄果 AI 魔改日志",
        "download_prefix": "huangguo_ai_mogai",
        "render_kwargs": {
            "service_title": "黄果 AI 魔改日志",
            "service_icon": "bi-stars",
            "service_description": "集中查看黄果 AI 魔改栏目抓取、封面处理、视频下载、跳过和调度结果。",
            "service_source": "黄果 AI 魔改定时任务 / 手动执行",
            "service_config_endpoint": "extension_config",
            "service_config_label": "AI 魔改配置",
            "service_data_endpoint": "huangguo_ai_mogai_log_data",
            "service_download_endpoint": "download_huangguo_ai_mogai_log",
            "service_clear_endpoint": "clear_huangguo_ai_mogai_log",
            "service_clear_confirm": "确认清除黄果 AI 魔改日志吗？",
        },
    },
]

# 仅需通用 clear + download 的文件型日志（view/data 逻辑各有专用渲染器）
_EXTRA_CLEAR_DOWNLOAD_SPECS = [
    {
        "clear_route": "/clear_drama_calendar_log",
        "clear_endpoint": "clear_drama_calendar_log",
        "download_route": "/download_drama_calendar_log",
        "download_endpoint": "download_drama_calendar_log",
        "view_endpoint": "drama_calendar_log",
        "file_attr": "DRAMA_CALENDAR_LOG_FILE",
        "label": "追剧日志",
        "download_prefix": "drama_calendar",
        "mimetype": "text/plain",
        "ext": "log",
    },
    {
        "clear_route": "/clear_emby_manage_log",
        "clear_endpoint": "clear_emby_manage_log",
        "download_route": "/download_emby_manage_log",
        "download_endpoint": "download_emby_manage_log",
        "view_endpoint": "emby_manage_log",
        "file_attr": "EMBY_MANAGE_LOG_FILE",
        "label": "Emby 管理日志",
        "download_prefix": "emby_manage",
        "mimetype": "text/plain",
        "ext": "log",
    },
    {
        "clear_route": "/clear_relay_bridge_log",
        "clear_endpoint": "clear_relay_bridge_log",
        "download_route": "/download_relay_bridge_log",
        "download_endpoint": "download_relay_bridge_log",
        "view_endpoint": "relay_bridge_log",
        "file_attr": "HDHIVE_RELAY_BRIDGE_LOG_FILE",
        "label": "中转桥接日志",
        "download_prefix": "hdhive_relay_bridge",
        "mimetype": "text/plain",
        "ext": "log",
    },
    {
        "clear_route": "/clear_transfer_log",
        "clear_endpoint": "clear_transfer_log",
        "download_route": "/download_transfer_log",
        "download_endpoint": "download_transfer_log",
        "view_endpoint": "transfer_log",
        "file_attr": "TRANSFER_LOG_FILE",
        "label": "转存日志",
        "download_prefix": "transfer_records",
        "mimetype": "application/x-ndjson",
        "ext": "jsonl",
    },
]


def _render_play_proxy_log_output(app_mod, max_lines: int, max_bytes: int) -> str:
    """读取播放代理日志尾部并着色（DEBUG 行已过滤）。"""
    from app import play_proxy

    lines = play_proxy.read_recent_logs(max_lines or 500, max_bytes=max_bytes, include_debug=False)
    colored = [app_mod.colorize_log_line(line) for line in lines]
    return "\n".join(colored) if colored else "暂无播放代理日志（开启播放代理总开关并播放一次试试）。"


def _play_proxy_log_cache_key(max_lines: int, max_bytes: int) -> str:
    from app import play_proxy

    return play_proxy.log_file_cache_key(max_lines or 500, max_bytes=max_bytes, include_debug=False)


def _clear_file_and_redirect(app_mod, log_path: str, label: str, redirect_endpoint: str):
    try:
        os.makedirs(app_mod.LOG_DIR, exist_ok=True)
        with open(log_path, "w", encoding="utf-8") as f:
            f.write("")
        reset_trim_throttle(log_path)
        flash(f"{label}已清除。", "info")
    except Exception:
        flash(f"{label}清除失败。", "error")
    return redirect(url_for(redirect_endpoint))


_MAX_SANITIZE_DOWNLOAD_BYTES = 64 * 1024 * 1024


def _download_file_or_redirect(
    log_path: str,
    label: str,
    redirect_endpoint: str,
    download_prefix: str,
    *,
    mimetype: str = "text/plain",
    ext: str = "log",
):
    if not os.path.exists(log_path):
        flash(f"暂无{label}可下载。", "warning")
        return redirect(url_for(redirect_endpoint))
    download_name = f"{download_prefix}_{time.strftime('%Y%m%d_%H%M%S')}.{ext}"
    try:
        file_size = os.path.getsize(log_path)
        if file_size <= _MAX_SANITIZE_DOWNLOAD_BYTES:
            with open(log_path, "r", encoding="utf-8", errors="replace") as f:
                raw_text = f.read()
            if has_sensitive_log_content(raw_text):
                redacted = sanitize_log_text(raw_text).encode("utf-8")
                return send_file(
                    io.BytesIO(redacted),
                    as_attachment=True,
                    download_name=download_name,
                    mimetype=mimetype,
                )
    except Exception:
        pass
    return send_file(
        log_path,
        as_attachment=True,
        download_name=download_name,
        mimetype=mimetype,
    )


def register_logs_routes(flask_app, app_mod) -> None:
    login_required = app_mod.login_required

    @flask_app.route("/logs")
    @login_required
    def logs():
        cfg = app_mod.load_config()
        interval, auto_refresh, _, _ = app_mod._resolve_log_view_config(cfg)
        app_mod._sweep_old_log_files()
        return render_template(
            "logs.html",
            log_cards=_LOG_CENTER_CARDS,
            refresh_interval=interval,
            auto_refresh=auto_refresh,
        )

    # --- 播放代理日志 ---
    @flask_app.route("/play_proxy_log")
    @login_required
    def play_proxy_log():
        cfg = app_mod.load_config()
        interval, auto_refresh, max_lines, max_bytes = app_mod._resolve_log_view_config(cfg)
        log_output = _render_play_proxy_log_output(app_mod, max_lines, max_bytes)
        return render_template(
            "drama_calendar_log.html",
            log_output=log_output,
            refresh_interval=interval,
            auto_refresh=auto_refresh,
            service_title="播放代理日志",
            service_icon="bi-play-btn",
            service_description="Emby 播放拦截、302 直链解析、跨号秒传、副本清理与反代异常记录。DEBUG 行已默认过滤。",
            service_source="播放代理（115/123 直链 · 跨号秒传）",
            service_config_endpoint="playback_proxy_page",
            service_config_label="播放代理配置",
            service_data_endpoint="play_proxy_log_data",
            service_download_endpoint="download_play_proxy_log",
            service_clear_endpoint="clear_play_proxy_log",
            service_clear_confirm="确认清除播放代理日志吗？",
        )

    @flask_app.route("/play_proxy_log_data")
    @login_required
    def play_proxy_log_data():
        cfg = app_mod.load_config()
        _, _, max_lines, max_bytes = app_mod._resolve_log_view_config(cfg)
        last_key = (request.args.get("last_key") or "").strip()
        current_key = _play_proxy_log_cache_key(max_lines, max_bytes)
        if last_key and last_key == current_key:
            return jsonify({"changed": False, "key": current_key})
        return jsonify(
            {
                "changed": True,
                "key": current_key,
                "log_output": _render_play_proxy_log_output(app_mod, max_lines, max_bytes),
            }
        )

    @flask_app.route("/clear_play_proxy_log", methods=["POST"])
    @login_required
    def clear_play_proxy_log():
        from app import play_proxy

        try:
            play_proxy.clear_logs()
            flash("播放代理日志已清除。", "info")
        except Exception:
            flash("播放代理日志清除失败。", "error")
        return redirect(url_for("play_proxy_log"))

    @flask_app.route("/download_play_proxy_log")
    @login_required
    def download_play_proxy_log():
        from app import play_proxy

        return _download_file_or_redirect(
            play_proxy.PLAY_PROXY_LOG_FILE, "播放代理日志", "play_proxy_log", "play_proxy"
        )

    # --- Telegram 监控日志 ---
    @flask_app.route("/monitor_log")
    @login_required
    def monitor_log():
        cfg = app_mod.load_config()
        interval, auto_refresh, max_lines, max_bytes = app_mod._resolve_log_view_config(cfg)
        log_output = app_mod.tg_monitor_mgr.get_colored_log_output(
            app_mod.colorize_log_line,
            empty_text="暂无日志。",
            max_lines=max_lines,
            max_bytes=max_bytes,
        )
        return render_template(
            "log.html",
            log_output=log_output,
            refresh_interval=interval,
            auto_refresh=auto_refresh,
            download_queue_stats=app_mod.load_download_queue_stats(),
        )

    @flask_app.route("/monitor_log_data")
    @login_required
    def monitor_log_data():
        cfg = app_mod.load_config()
        _, _, max_lines, max_bytes = app_mod._resolve_log_view_config(cfg)
        last_key = (request.args.get("last_key") or "").strip()
        current_key = app_mod.tg_monitor_mgr.get_log_cache_key(max_lines=max_lines, max_bytes=max_bytes)
        if last_key and last_key == current_key:
            return jsonify(
                {
                    "changed": False,
                    "key": current_key,
                    "download_queue_stats": app_mod.load_download_queue_stats(),
                }
            )
        log_output = app_mod.tg_monitor_mgr.get_colored_log_output(
            app_mod.colorize_log_line,
            empty_text="暂无日志。",
            max_lines=max_lines,
            max_bytes=max_bytes,
        )
        return jsonify(
            {
                "changed": True,
                "key": current_key,
                "log_output": log_output,
                "download_queue_stats": app_mod.load_download_queue_stats(),
            }
        )

    @flask_app.route("/clear_monitor_log", methods=["POST"])
    @login_required
    def clear_monitor_log():
        app_mod.tg_monitor_mgr.clear_logs()
        flash("Telegram 监控日志已清除。", "info")
        return redirect(url_for("monitor_log"))

    @flask_app.route("/download_monitor_log")
    @login_required
    def download_monitor_log():
        return _download_file_or_redirect(
            app_mod.tg_monitor_mgr.log_file_path, "Telegram 监控日志", "monitor_log", "telegram_monitor"
        )

    # --- 文件监控日志 ---
    # 默认只展示「同步成功 / 失败」的结果行，过程性的滚动日志（等待稳定、跳过、
    # 扫描等）平时不展示；前端可通过 show_all=1 展开查看全部。
    _FILE_SYNC_RESULT_MARKERS = ("✅", "❌", "⚡", "成功", "失败")

    def _is_file_sync_result_line(line):
        if "[ERROR]" in line or "[CRITICAL]" in line:
            return True
        return any(marker in line for marker in _FILE_SYNC_RESULT_MARKERS)

    def _render_file_monitor_log_output(max_lines, max_bytes, show_all):
        lines = app_mod.file_monitor_mgr.get_full_log_lines(max_lines=max_lines, max_bytes=max_bytes)
        if not show_all:
            lines = [line for line in lines if _is_file_sync_result_line(line)]
        if not lines:
            return "暂无日志。" if show_all else "暂无成功/失败的文件日志。"
        colored_lines = [app_mod.colorize_log_line(line) for line in lines]
        return "\n".join(reversed(colored_lines))

    @flask_app.route("/file_monitor_log")
    @login_required
    def file_monitor_log():
        cfg = app_mod.load_config()
        interval, auto_refresh, max_lines, max_bytes = app_mod._resolve_log_view_config(cfg)
        show_all = request.args.get("show_all") == "1"
        log_output = _render_file_monitor_log_output(max_lines, max_bytes, show_all)
        return render_template(
            "file_monitor_log.html",
            log_output=log_output,
            refresh_interval=interval,
            auto_refresh=auto_refresh,
            show_all=show_all,
        )

    @flask_app.route("/file_monitor_log_data")
    @login_required
    def file_monitor_log_data():
        cfg = app_mod.load_config()
        show_all = request.args.get("show_all") == "1"
        _, _, max_lines, max_bytes = app_mod._resolve_log_view_config(cfg)
        last_key = (request.args.get("last_key") or "").strip()
        current_key = app_mod.file_monitor_mgr.get_log_cache_key(max_lines=max_lines, max_bytes=max_bytes)
        current_key = f"{current_key}:{'all' if show_all else 'result'}"
        if last_key and last_key == current_key:
            return jsonify({"changed": False, "key": current_key})
        log_output = _render_file_monitor_log_output(max_lines, max_bytes, show_all)
        return jsonify({"changed": True, "key": current_key, "log_output": log_output})

    @flask_app.route("/clear_file_monitor_log", methods=["POST"])
    @login_required
    def clear_file_monitor_log():
        app_mod.file_monitor_mgr.clear_logs()
        flash("文件监控日志已清除。", "info")
        return redirect(url_for("file_monitor_log"))

    @flask_app.route("/download_file_monitor_log")
    @login_required
    def download_file_monitor_log():
        return _download_file_or_redirect(
            app_mod.file_monitor_mgr.log_file_path, "文件监控日志", "file_monitor_log", "file_monitor"
        )

    # --- 追剧日志 ---
    @flask_app.route("/drama_calendar_log")
    @login_required
    def drama_calendar_log():
        cfg = app_mod.load_config()
        interval, auto_refresh, max_lines, max_bytes = app_mod._resolve_log_view_config(cfg)
        log_lines = app_mod._read_drama_calendar_log_lines(max_lines=max_lines, max_bytes=max_bytes)
        colored_log_lines = [app_mod.colorize_log_line(line) for line in log_lines]
        log_output = "\n".join(reversed(colored_log_lines)) if colored_log_lines else "暂无追剧日志。"
        return render_template(
            "drama_calendar_log.html",
            log_output=log_output,
            refresh_interval=interval,
            auto_refresh=auto_refresh,
        )

    @flask_app.route("/drama_calendar_log_data")
    @login_required
    def drama_calendar_log_data():
        cfg = app_mod.load_config()
        _, _, max_lines, max_bytes = app_mod._resolve_log_view_config(cfg)
        last_key = (request.args.get("last_key") or "").strip()
        current_key = app_mod._drama_calendar_log_cache_key(max_lines=max_lines, max_bytes=max_bytes)
        if last_key and last_key == current_key:
            return jsonify({"changed": False, "key": current_key})
        log_lines = app_mod._read_drama_calendar_log_lines(max_lines=max_lines, max_bytes=max_bytes)
        colored_log_lines = [app_mod.colorize_log_line(line) for line in log_lines]
        log_output = "\n".join(reversed(colored_log_lines)) if colored_log_lines else "暂无追剧日志。"
        return jsonify({"changed": True, "key": current_key, "log_output": log_output})

    # --- Emby 管理日志 ---
    @flask_app.route("/emby_manage_log")
    @login_required
    def emby_manage_log():
        cfg = app_mod.load_config()
        interval, auto_refresh, max_lines, max_bytes = app_mod._resolve_log_view_config(cfg)
        log_lines = app_mod._read_emby_manage_log_lines(max_lines=max_lines, max_bytes=max_bytes)
        log_output = app_mod._render_emby_manage_log_output(log_lines)
        return render_template(
            "emby_manage_log.html",
            log_output=log_output,
            refresh_interval=interval,
            auto_refresh=auto_refresh,
        )

    @flask_app.route("/emby_manage_log_data")
    @login_required
    def emby_manage_log_data():
        cfg = app_mod.load_config()
        _, _, max_lines, max_bytes = app_mod._resolve_log_view_config(cfg)
        last_key = (request.args.get("last_key") or "").strip()
        current_key = app_mod._emby_manage_log_cache_key(max_lines=max_lines, max_bytes=max_bytes)
        if last_key and last_key == current_key:
            return jsonify({"changed": False, "key": current_key})
        log_lines = app_mod._read_emby_manage_log_lines(max_lines=max_lines, max_bytes=max_bytes)
        log_output = app_mod._render_emby_manage_log_output(log_lines)
        return jsonify({"changed": True, "key": current_key, "log_output": log_output})

    # --- 转存日志 & 中转桥接日志 ---
    @flask_app.route("/transfer_log")
    @login_required
    def transfer_log():
        view = app_mod._query_transfer_log_records(request.args)
        return render_template("transfer_log.html", **view)

    @flask_app.route("/relay_bridge_log")
    @login_required
    def relay_bridge_log():
        cfg = app_mod.load_config()
        interval, auto_refresh, max_lines, max_bytes = app_mod._resolve_log_view_config(cfg)
        view = app_mod._query_relay_bridge_log_view(request.args, max_lines=max_lines, max_bytes=max_bytes)
        return render_template(
            "relay_bridge_log.html",
            refresh_interval=interval,
            auto_refresh=auto_refresh,
            **view,
        )

    @flask_app.route("/relay_bridge_log_data")
    @login_required
    def relay_bridge_log_data():
        cfg = app_mod.load_config()
        _, _, max_lines, max_bytes = app_mod._resolve_log_view_config(cfg)
        last_key = (request.args.get("last_key") or "").strip()
        filters = app_mod._relay_bridge_filters_from_args(request.args)
        current_key = (
            f"version={app_mod.VERSION}:"
            f"{app_mod._relay_bridge_log_cache_key(max_lines=max_lines, max_bytes=max_bytes)}"
            f":{app_mod._relay_bridge_filter_key(filters)}"
            f":transfer={app_mod._transfer_log_cache_key()}"
            f":title_rev={app_mod._relay_bridge_115_share_title_cache_rev()}"
        )
        if last_key and last_key == current_key:
            return jsonify({"changed": False, "key": current_key})
        view = app_mod._query_relay_bridge_log_view(request.args, max_lines=max_lines, max_bytes=max_bytes)
        return jsonify(
            {
                "changed": True,
                "key": current_key,
                "log_output": view.get("log_output") or "",
                "total": view.get("relay_log_total") or 0,
                "filtered_total": view.get("relay_log_filtered_total") or 0,
            }
        )

    # --- 通用文件型服务日志 (AVDB / 黄果系列) ---
    for spec in _GENERIC_FILE_LOG_SPECS:
        def _register_file_log_group(s=spec):
            file_attr = s["file_attr"]
            empty_text = s["empty_text"]
            view_ep = s["endpoint"]
            label = s["label"]
            download_prefix = s["download_prefix"]
            render_kwargs = s["render_kwargs"]

            @login_required
            def _view_fn():
                cfg = app_mod.load_config()
                interval, auto_refresh, max_lines, max_bytes = app_mod._resolve_log_view_config(cfg)
                log_path = getattr(app_mod, file_attr)
                log_lines = app_mod._tail_file_lines(log_path, max_lines=max_lines, max_bytes=max_bytes)
                colored = [app_mod.colorize_log_line(line) for line in log_lines]
                log_output = "\n".join(reversed(colored)) if colored else empty_text
                return render_template(
                    "drama_calendar_log.html",
                    log_output=log_output,
                    refresh_interval=interval,
                    auto_refresh=auto_refresh,
                    **render_kwargs,
                )

            @login_required
            def _data_fn():
                cfg = app_mod.load_config()
                _, _, max_lines, max_bytes = app_mod._resolve_log_view_config(cfg)
                log_path = getattr(app_mod, file_attr)
                last_key = (request.args.get("last_key") or "").strip()
                current_key = app_mod._file_log_cache_key(log_path, max_lines=max_lines, max_bytes=max_bytes)
                if last_key and last_key == current_key:
                    return jsonify({"changed": False, "key": current_key})
                log_lines = app_mod._tail_file_lines(log_path, max_lines=max_lines, max_bytes=max_bytes)
                colored = [app_mod.colorize_log_line(line) for line in log_lines]
                log_output = "\n".join(reversed(colored)) if colored else empty_text
                return jsonify({"changed": True, "key": current_key, "log_output": log_output})

            @login_required
            def _clear_fn():
                return _clear_file_and_redirect(app_mod, getattr(app_mod, file_attr), label, view_ep)

            @login_required
            def _download_fn():
                return _download_file_or_redirect(
                    getattr(app_mod, file_attr), label, view_ep, download_prefix
                )

            flask_app.add_url_rule(s["route"], endpoint=view_ep, view_func=_view_fn)
            flask_app.add_url_rule(s["data_route"], endpoint=s["data_endpoint"], view_func=_data_fn)
            flask_app.add_url_rule(
                s["clear_route"], endpoint=s["clear_endpoint"], view_func=_clear_fn, methods=["POST"]
            )
            flask_app.add_url_rule(s["download_route"], endpoint=s["download_endpoint"], view_func=_download_fn)

        _register_file_log_group()

    # --- 其余 clear/download 文件型日志 ---
    for spec in _EXTRA_CLEAR_DOWNLOAD_SPECS:
        def _register_clear_download(s=spec):
            file_attr = s["file_attr"]
            label = s["label"]
            view_ep = s["view_endpoint"]
            download_prefix = s["download_prefix"]
            mimetype = s["mimetype"]
            ext = s["ext"]

            @login_required
            def _clear_fn():
                return _clear_file_and_redirect(app_mod, getattr(app_mod, file_attr), label, view_ep)

            @login_required
            def _download_fn():
                return _download_file_or_redirect(
                    getattr(app_mod, file_attr),
                    label,
                    view_ep,
                    download_prefix,
                    mimetype=mimetype,
                    ext=ext,
                )

            flask_app.add_url_rule(
                s["clear_route"], endpoint=s["clear_endpoint"], view_func=_clear_fn, methods=["POST"]
            )
            flask_app.add_url_rule(s["download_route"], endpoint=s["download_endpoint"], view_func=_download_fn)

        _register_clear_download()

    # --- 其他清理 & 下载器日志 ---
    @flask_app.route("/clear_huangguo_download_records", methods=["POST"])
    @login_required
    def clear_huangguo_download_records():
        category = request.form.get("category") or request.args.get("category") or ""
        try:
            removed = app_mod._clear_huangguo_download_records(category)
            labels = {**app_mod.HUANGGUO_CATEGORY_LABELS, "all": "全部黄果内容"}
            flash(
                f"已清除 {labels.get(str(category).strip().lower(), '黄果内容')} 下载记录 {removed} 条；已下载文件未删除。",
                "info",
            )
        except ValueError as exc:
            flash(str(exc), "error")
        except Exception as exc:
            flash(f"黄果下载记录清除失败：{exc}", "error")
        return redirect(url_for("extension_config") + "#section-huangguo-short-drama")

    @flask_app.route("/clear_download_risk_stats", methods=["POST"])
    @login_required
    def clear_download_risk_stats_route():
        if app_mod.clear_download_risk_stats():
            flash("下载风控统计已清零。", "success")
        else:
            flash("下载风控统计清零失败。", "error")
        return redirect(url_for("index"))

    @flask_app.route("/downloader/log")
    @login_required
    def downloader_log():
        return jsonify(
            {
                "logs": app_mod.downloader.download_logs,
                "last_download": app_mod.downloader.get_last_download_summary(),
            }
        )

    @flask_app.route("/downloader/log_data")
    @login_required
    def downloader_log_data():
        cfg = app_mod.load_config()
        _, _, max_lines, max_bytes = app_mod._resolve_log_view_config(cfg)
        last_key = (request.args.get("last_key") or "").strip()
        current_key = app_mod._downloader_log_cache_key(max_lines=max_lines, max_bytes=max_bytes)
        if last_key and last_key == current_key:
            return jsonify({"changed": False, "key": current_key})
        return jsonify(
            {
                "changed": True,
                "key": current_key,
                "log_output": app_mod._downloader_log_output(max_lines=max_lines, max_bytes=max_bytes),
                "last_download": app_mod.downloader.get_last_download_summary(),
            }
        )

    @flask_app.route("/downloader/clear_log", methods=["POST"])
    @login_required
    def downloader_clear_log():
        app_mod.downloader.clear_logs()
        return jsonify({"success": True})
