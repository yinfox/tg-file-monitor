"""Playback proxy Web UI & API routes."""

from __future__ import annotations

import json
import time

from flask import Response, jsonify, redirect, render_template, request, send_file, stream_with_context


def _play_access_trend(records, hours: int = 24) -> dict:
    """把访问记录按小时分桶，给「直链调用曲线」用。

    302 直链按出链账号分开计数（记录本身是 30 分钟窗口内合并的，次数用 count 字段），
    其余出流方式合并进 other。账号集合动态收集，前端按账号分色堆叠。
    """
    now = time.time()
    hour_start = int(now // 3600) * 3600
    buckets = []
    for i in range(hours - 1, -1, -1):
        t0 = hour_start - i * 3600
        buckets.append(
            {
                "ts": t0,
                "label": time.strftime("%H:00", time.localtime(t0)),
                "accounts": {},
                "other": 0,
            }
        )
    first_ts = buckets[0]["ts"]
    for r in records:
        ts = float(r.get("ts") or 0)
        if ts < first_ts:
            continue
        idx = int((ts - first_ts) // 3600)
        if not (0 <= idx < len(buckets)):
            continue
        n = int(r.get("count") or 1)
        if r.get("action") == "302直链":
            acct = str(r.get("account") or "").strip() or "未标记"
            acc = buckets[idx]["accounts"]
            acc[acct] = acc.get(acct, 0) + n
        else:
            buckets[idx]["other"] += n
    totals = {}
    for b in buckets:
        for name, n in b["accounts"].items():
            totals[name] = totals.get(name, 0) + n
    return {
        "hours": hours,
        "buckets": buckets,
        "account_totals": totals,
        "total_other": sum(b["other"] for b in buckets),
    }


def _mask_playback_proxy_config(block: dict) -> dict:
    safe = json.loads(json.dumps(block, ensure_ascii=False))
    for acc in safe.get("accounts_115") or []:
        cookie = str(acc.get("cookie") or "")
        acc["cookie_masked"] = (cookie[:12] + "..." + cookie[-8:]) if len(cookie) > 24 else ("*" * len(cookie))
        acc.pop("cookie", None)
    for acc in safe.get("accounts_123") or []:
        acc["client_secret_masked"] = "********" if acc.get("client_secret") else ""
        acc.pop("client_secret", None)
        acc["password_masked"] = "********" if acc.get("password") else ""
        acc.pop("password", None)
    for acc in safe.get("accounts_guangya") or []:
        acc["access_token_masked"] = "********" if acc.get("access_token") else ""
        acc.pop("access_token", None)
        acc["refresh_token_masked"] = "********" if acc.get("refresh_token") else ""
        acc.pop("refresh_token", None)
    return safe


def _parse_accounts_115(raw_list, old_accounts: dict) -> list[dict]:
    accounts = []
    seen_names = set()
    for raw in raw_list or []:
        if not isinstance(raw, dict):
            continue
        name = str(raw.get("name") or "").strip()
        if not name or name in seen_names:
            continue
        seen_names.add(name)
        cookie = str(raw.get("cookie") or "").strip()
        if not cookie:
            cookie = str((old_accounts.get(name) or {}).get("cookie") or "").strip()
        safe_code = str(raw.get("safe_code") or "").strip()
        if not safe_code:
            safe_code = str((old_accounts.get(name) or {}).get("safe_code") or "").strip()
        try:
            hour = int(raw.get("auto_delete_hour", 3))
            minute = int(raw.get("auto_delete_minute", 30))
        except (TypeError, ValueError):
            hour, minute = 3, 30
        accounts.append(
            {
                "name": name,
                "cookie": cookie,
                "safe_code": safe_code,
                "play_copy_dir": str(raw.get("play_copy_dir") or "RediaPlay").strip().strip("/") or "RediaPlay",
                "auto_delete": bool(raw.get("auto_delete", True)),
                "auto_delete_hour": max(0, min(23, hour)),
                "auto_delete_minute": max(0, min(59, minute)),
                "allowed_regions": str(raw.get("allowed_regions") or "").strip(),
            }
        )
    return accounts


def _parse_accounts_123(raw_list, old_accounts: dict) -> list[dict]:
    accounts = []
    seen = set()
    for raw in raw_list or []:
        if not isinstance(raw, dict):
            continue
        name = str(raw.get("name") or "").strip()
        username = str(raw.get("username") or "").strip()
        password = str(raw.get("password") or "")
        if not password:
            password = str((old_accounts.get(name) or {}).get("password") or "")
        client_id = str(raw.get("client_id") or "").strip()
        if not name or name in seen or (not username and not client_id):
            continue
        seen.add(name)
        client_secret = str(raw.get("client_secret") or "")
        if not client_secret:
            client_secret = str((old_accounts.get(name) or {}).get("client_secret") or "")
        accounts.append(
            {
                "name": name,
                "username": username,
                "password": password,
                "client_id": client_id,
                "client_secret": client_secret,
            }
        )
    return accounts


def _parse_accounts_guangya(raw_list, old_accounts: dict) -> list[dict]:
    accounts = []
    seen = set()
    for raw in raw_list or []:
        if not isinstance(raw, dict):
            continue
        name = str(raw.get("name") or "").strip()
        if not name or name in seen:
            continue
        seen.add(name)
        access_token = str(raw.get("access_token") or "").strip()
        if not access_token:
            access_token = str((old_accounts.get(name) or {}).get("access_token") or "").strip()
        refresh_token = str(raw.get("refresh_token") or "").strip()
        if not refresh_token:
            refresh_token = str((old_accounts.get(name) or {}).get("refresh_token") or "").strip()
        if not access_token and not refresh_token:
            continue
        accounts.append({"name": name, "access_token": access_token, "refresh_token": refresh_token})
    return accounts


def _parse_emby_servers(raw_list) -> tuple[list[dict] | None, str | None]:
    servers = []
    seen_ports = set()
    seen_names = set()
    for raw in raw_list or []:
        if not isinstance(raw, dict):
            continue
        raw_port = raw.get("proxy_port")
        try:
            port = int(raw_port) if raw_port not in (None, "") else 0
        except (TypeError, ValueError):
            return None, f"无效的代理端口: {raw_port}"
        if port < 0 or port > 65535:
            return None, f"代理端口超出有效范围（0 或 1-65535）: {port}"
        if port:
            if port == 5001:
                return None, "代理端口不能与 Web 端口 5001 相同"
            if port in seen_ports:
                return None, f"代理端口重复: {port}"
            seen_ports.add(port)
        name = str(raw.get("name") or f"emby-{port or len(servers) + 1}").strip()
        if name in seen_names:
            return None, f"Emby 入口名称重复: {name}"
        seen_names.add(name)
        servers.append(
            {
                "name": name,
                "host": str(raw.get("host") or "").strip().rstrip("/"),
                "api_key": str(raw.get("api_key") or "").strip(),
                "proxy_port": port,
                "token": str(raw.get("token") or "").strip(),
                "filepath_mapping": str(raw.get("filepath_mapping") or ""),
                "switch": bool(raw.get("switch", True)),
            }
        )
    return servers, None


def register_playback_proxy_routes(flask_app, app_mod) -> None:
    login_required = app_mod.login_required

    @flask_app.route("/playback_proxy")
    @login_required
    async def playback_proxy_page():
        return render_template("playback_proxy.html")

    @flask_app.route("/api/playback_proxy/config", methods=["GET", "POST"])
    @login_required
    async def api_playback_proxy_config():
        if request.method == "GET":
            config = app_mod.load_config()
            merged = app_mod._default_playback_proxy_config()
            raw_block = config.get("playback_proxy")
            if isinstance(raw_block, dict):
                merged.update(raw_block)
            return jsonify({"success": True, "config": _mask_playback_proxy_config(merged)})

        payload = request.get_json(silent=True) or {}
        if not isinstance(payload, dict):
            return jsonify({"success": False, "message": "无效的配置数据"}), 400

        config = app_mod.load_config()
        existing = config.get("playback_proxy") if isinstance(config.get("playback_proxy"), dict) else {}

        block = payload.get("config") if isinstance(payload.get("config"), dict) else payload
        new_block = app_mod._default_playback_proxy_config()
        new_block["enabled"] = bool(block.get("enabled"))
        try:
            new_block["url_cache_expire"] = max(60, int(block.get("url_cache_expire") or 1800))
        except (TypeError, ValueError):
            new_block["url_cache_expire"] = 1800
        new_block["guangya_fallback_115_account"] = str(block.get("guangya_fallback_115_account") or "").strip()
        new_block["guangya_speed_probe_enabled"] = bool(block.get("guangya_speed_probe_enabled"))
        try:
            new_block["guangya_speed_probe_bytes"] = max(64 * 1024, int(block.get("guangya_speed_probe_bytes") or 524288))
        except (TypeError, ValueError):
            new_block["guangya_speed_probe_bytes"] = 524288
        try:
            new_block["guangya_speed_probe_min_kbps"] = max(1, int(block.get("guangya_speed_probe_min_kbps") or 1024))
        except (TypeError, ValueError):
            new_block["guangya_speed_probe_min_kbps"] = 1024
        try:
            new_block["guangya_speed_probe_timeout"] = max(3, int(block.get("guangya_speed_probe_timeout") or 15))
        except (TypeError, ValueError):
            new_block["guangya_speed_probe_timeout"] = 15
        if "guangya_slow_cache_seconds" in block:
            raw_slow_cache = block.get("guangya_slow_cache_seconds")
        else:
            raw_slow_cache = existing.get("guangya_slow_cache_seconds", 300)
        try:
            new_block["guangya_slow_cache_seconds"] = max(30, int(raw_slow_cache or 300))
        except (TypeError, ValueError):
            new_block["guangya_slow_cache_seconds"] = 300
        if "remote_block_primary_fallback" in block:
            new_block["remote_block_primary_fallback"] = bool(block.get("remote_block_primary_fallback"))
        try:
            new_block["remote_max_ips_per_account"] = max(0, int(block.get("remote_max_ips_per_account") or 0))
        except (TypeError, ValueError):
            new_block["remote_max_ips_per_account"] = 0
        new_block["remote_local_cidrs"] = str(block.get("remote_local_cidrs") or "").strip()
        if "blocked_clients" in block:
            new_block["blocked_clients"] = str(block.get("blocked_clients") or "").strip()
        elif "blocked_clients" in existing:
            new_block["blocked_clients"] = str(existing.get("blocked_clients") or "").strip()
        if "remote_city_affinity" in block:
            new_block["remote_city_affinity"] = bool(block.get("remote_city_affinity"))
        for _flag in ("prewarm_playback_info", "prewarm_next_episode", "cross_source_failover"):
            if _flag in block:
                new_block[_flag] = bool(block.get(_flag))
            elif _flag in existing:
                new_block[_flag] = bool(existing.get(_flag))

        allowed_log_levels = {"DEBUG", "INFO", "WARNING", "ERROR"}
        existing_level = str(existing.get("log_level") or "INFO").strip().upper()
        if existing_level not in allowed_log_levels:
            existing_level = "INFO"
        if "log_level" in block:
            req_level = str(block.get("log_level") or "").strip().upper()
            new_block["log_level"] = req_level if req_level in allowed_log_levels else existing_level
        else:
            new_block["log_level"] = existing_level
        old_115 = {str(a.get("name") or ""): a for a in (existing.get("accounts_115") or []) if isinstance(a, dict)}
        old_123 = {str(a.get("name") or ""): a for a in (existing.get("accounts_123") or []) if isinstance(a, dict)}
        old_gy = {str(a.get("name") or ""): a for a in (existing.get("accounts_guangya") or []) if isinstance(a, dict)}

        new_block["accounts_115"] = _parse_accounts_115(block.get("accounts_115"), old_115)
        new_block["accounts_123"] = _parse_accounts_123(block.get("accounts_123"), old_123)
        new_block["accounts_guangya"] = _parse_accounts_guangya(block.get("accounts_guangya"), old_gy)

        servers, err_msg = _parse_emby_servers(block.get("emby_servers"))
        if err_msg:
            return jsonify({"success": False, "message": err_msg}), 400
        new_block["emby_servers"] = servers

        config["playback_proxy"] = new_block
        app_mod.save_config(config)

        try:
            from app import play_proxy

            play_proxy.get_manager().reload()
        except Exception as exc:
            return jsonify({"success": True, "message": f"配置已保存，但代理重载失败: {exc}"})
        return jsonify({"success": True, "message": "播放代理配置已保存并重载"})

    @flask_app.route("/api/playback_proxy/status", methods=["GET"])
    @login_required
    async def api_playback_proxy_status():
        try:
            from app import play_proxy

            return jsonify({"success": True, "status": play_proxy.get_manager().status()})
        except Exception as exc:
            return jsonify({"success": False, "message": str(exc)}), 500

    @flask_app.route("/api/playback_proxy/test", methods=["POST"])
    @login_required
    async def api_playback_proxy_test():
        """用 Emby item id 试解析播放地址（不实际 302）。"""
        payload = request.get_json(silent=True) or {}
        server_name = str(payload.get("server") or "").strip()
        item_id = str(payload.get("item_id") or "").strip()
        if not item_id:
            return jsonify({"success": False, "message": "缺少 item_id"}), 400
        from app import play_proxy

        manager = play_proxy.get_manager()
        servers = manager.config.get("emby_servers") or []
        target = next((s for s in servers if not server_name or s.get("name") == server_name), None)
        if not target:
            return jsonify({"success": False, "message": "未找到 Emby 入口配置"}), 404
        url = manager.resolve_play_url(target, item_id)
        if url:
            note = ""
            if not manager.config.get("enabled"):
                note = "（注意：总开关未启用，客户端实际播放时不会被拦截，记得打开页面上方「启用播放代理」并保存）"
            return jsonify({"success": True, "url": url, "message": note})
        recent = play_proxy.read_recent_logs(5)
        hint = ""
        if "404" in "\n".join(recent) and item_id in "\n".join(recent):
            hint = "（Emby 返回 404：这个 ID 在该 Emby 上不存在，确认 ID 是否来自另一台 Emby，或换一个正在库里的影片试试）"
        return jsonify({"success": False, "message": f"未能解析出直链{hint}", "recent_logs": recent}), 404

    @flask_app.route("/api/playback_proxy/logs", methods=["GET"])
    @login_required
    async def api_playback_proxy_logs():
        from app import play_proxy

        try:
            lines = int(request.args.get("lines") or 200)
        except (TypeError, ValueError):
            lines = 200
        return jsonify({"success": True, "logs": play_proxy.read_recent_logs(lines)})

    @flask_app.route("/api/playback_proxy/access", methods=["GET"])
    @login_required
    async def api_playback_proxy_access():
        """播放访问记录：哪个 Emby 用户通过哪个入口播放了什么。"""
        from app import play_proxy

        try:
            limit = int(request.args.get("limit") or 100)
        except (TypeError, ValueError):
            limit = 100
        manager = play_proxy.get_manager()
        all_records = manager.access_log.recent(play_proxy._PLAY_ACCESS_MAX)
        records = all_records[:max(1, limit)]
        playing_sessions = manager.playing_sessions()
        geo = play_proxy.resolve_ip_geo([r.get("ip") for r in records])
        seen_playing_keys = set()
        for r in records:
            r["geo"] = geo.get(r.get("ip") or "", {"region": "", "isp": ""})
            rec_item = r.get("item_id") or ""
            rec_user = str(r.get("user") or "").strip().lower()
            matched_session = next(
                (
                    p
                    for p in playing_sessions
                    if p["item_id"] == rec_item
                    and (not p["user"] or not rec_user or p["user"].strip().lower() == rec_user)
                ),
                None,
            )
            if matched_session is not None:
                # 同一用户同一片仅把最新那 1 条标为「播放中」，避免历史重复行全部亮绿标刷屏
                dedup_key = (
                    rec_item,
                    rec_user or str(matched_session.get("user") or "").strip().lower(),
                )
                if dedup_key not in seen_playing_keys:
                    seen_playing_keys.add(dedup_key)
                    r["playing"] = True
                else:
                    r["playing"] = False
            else:
                r["playing"] = False
        return jsonify({"success": True, "access": records, "trend": _play_access_trend(all_records)})

    @flask_app.route("/api/playback_proxy/access/clear", methods=["POST"])
    @login_required
    async def api_playback_proxy_access_clear():
        from app import play_proxy

        manager = play_proxy.get_manager()
        with manager.access_log._lock:
            manager.access_log._records = []
            manager.access_log._save()
        return jsonify({"success": True, "message": "访问记录已清除"})

    @flask_app.route("/api/playback_proxy/clean_copies", methods=["POST"])
    @login_required
    async def api_playback_proxy_clean_copies():
        payload = request.get_json(silent=True) or {}
        account_name = str(payload.get("account") or "").strip()
        from app import play_proxy

        manager = play_proxy.get_manager()
        account = manager._accounts.get(account_name)
        if not account:
            return jsonify({"success": False, "message": f"账号不存在: {account_name}"}), 404
        result = manager.clean_play_copies(account)
        return jsonify({"success": True, "result": result})

    @flask_app.route(
        "/playproxy/<server_name>",
        defaults={"subpath": ""},
        methods=["GET", "POST", "PUT", "DELETE", "HEAD", "OPTIONS"],
    )
    @flask_app.route(
        "/playproxy/<server_name>/",
        defaults={"subpath": ""},
        methods=["GET", "POST", "PUT", "DELETE", "HEAD", "OPTIONS"],
        strict_slashes=False,
    )
    @flask_app.route(
        "/playproxy/<server_name>/<path:subpath>",
        methods=["GET", "POST", "PUT", "DELETE", "HEAD", "OPTIONS"],
    )
    def playback_proxy_mounted(server_name, subpath):
        """内置播放代理：挂在 Web 主端口，无需在 compose 映射额外端口。"""
        from app import play_proxy

        manager = play_proxy.get_manager()
        server_conf = manager.get_server_conf(server_name)
        if not server_conf:
            return jsonify({"success": False, "message": f"播放入口不存在: {server_name}"}), 404
        if not manager.config.get("enabled") or not server_conf.get("switch", True):
            return jsonify({"success": False, "message": "播放代理未启用"}), 503

        body = request.get_data() if request.method in ("POST", "PUT", "PATCH") else None
        full_path = "/" + subpath
        if request.query_string:
            full_path += "?" + request.query_string.decode("utf-8", "replace")

        fwd_proto = request.headers.get("X-Forwarded-Proto", request.scheme).split(",")[0].strip()
        fwd_host = request.headers.get("X-Forwarded-Host", request.host).split(",")[0].strip()
        result = play_proxy.handle_emby_request(
            manager,
            server_conf,
            request.method,
            full_path,
            request.headers,
            body=body,
            head_only=(request.method == "HEAD"),
            public_base=f"{fwd_proto}://{fwd_host}/playproxy/{server_name}",
            client_ip=(request.headers.get("X-Forwarded-For") or request.remote_addr or "").split(",")[0].strip(),
        )
        if result["type"] == "redirect":
            return redirect(result["url"], code=302)
        if result["type"] == "stream_file":
            if not result.get("path"):
                return Response(status=int(result.get("status") or 416), headers=result.get("headers") or [])
            return send_file(result["path"], mimetype=dict(result["headers"]).get("Content-Type"), conditional=True)
        if result["type"] == "error":
            return jsonify({"success": False, "message": result["message"]}), result["status"]

        resp = result.get("response")
        if resp is None:
            return Response(status=result["status"], headers=result["headers"])

        def generate():
            try:
                for chunk in resp.iter_content(chunk_size=64 * 1024):
                    if chunk:
                        yield chunk
            finally:
                resp.close()

        return Response(stream_with_context(generate()), status=result["status"], headers=result["headers"])
