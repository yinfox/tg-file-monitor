"""Self-service media request, manual transfer & public Emby portal routes."""

from __future__ import annotations

import hmac
import time
from typing import Optional

from flask import flash, jsonify, redirect, render_template, request, url_for


def _find_self_service_transfer_candidate(
    app_mod, resources: list, slug: str, requested_full_url: str
) -> tuple[Optional[dict], list[dict]]:
    selected = None
    copied_resources = []
    for item in resources:
        if not isinstance(item, dict):
            continue
        copied = dict(item)
        copied_resources.append(copied)
        item_slug = str(copied.get("slug") or "").strip()
        item_full_url = app_mod._build_hdhive_full_url(copied)
        if (slug and item_slug == slug) or (requested_full_url and item_full_url == requested_full_url):
            selected = copied
    return selected, copied_resources


def _build_manual_transfer_log_context(
    rid: str,
    selected: dict,
    title: str,
    slug: str,
    requested_full_url: str,
    storage_mode: str,
    interactive_meta: dict,
    source_detail: str = "",
) -> dict:
    selected_title = str(selected.get("title") or title or "").strip()
    return {
        "title": selected_title,
        "content": str(selected_title or slug or requested_full_url or "").strip(),
        "source": "self_service_manual",
        "source_label": "自助观影手动转存",
        "source_detail": source_detail or str(interactive_meta.get("source_label") or "").strip(),
        "request_id": rid,
        "cloud": "115",
        "extra": {
            "slug": slug,
            "storage_mode": storage_mode,
            "provider": interactive_meta.get("provider") or "",
        },
    }


def _map_115_transfer_note(note: str) -> str:
    if note == "not_115_url":
        return "当前仅支持转存到 115"
    if note == "missing_115_config":
        return "缺少 115 Cookie 或目标目录配置"
    if note == "client_missing":
        return "115 转存组件不可用"
    return note


def _try_existing_and_bridge_transfer(
    app_mod,
    *,
    ctx: dict,
    selected: dict,
    transfer_payload: dict,
    existing_full_url: str,
    hdhive_candidate_url: str,
    slug: str,
    base_url: str,
    storage_mode: str,
    storage_label: str,
    symedia_bridge_ready: bool,
    open_api_relay_ready: bool,
    open_api_direct_ready: bool,
) -> dict:
    resolved = False
    transfer_ok = False
    note = ""
    full_url = ""
    should_attempt_unlock = True
    skip_symedia_candidate_retry = False
    skip_symedia_bridge_retry = False
    resolution_retry_requested = False

    candidates = [hdhive_candidate_url, existing_full_url, ctx["requested_full_url"]]
    if slug:
        candidates.append(app_mod._normalize_hdhive_url(slug, base_url))
    for candidate in candidates:
        text = str(candidate or "").strip()
        if text and app_mod._is_hdhive_resource_url(text):
            resolution_retry_requested = True
            break

    if existing_full_url:
        full_url = existing_full_url
        resolved = True
        selected_hdhive_resource_transferable = bool(
            app_mod._is_hdhive_resource_url(full_url)
            and app_mod._storage_guess_matches_mode(
                app_mod._symedia_bridge_storage_from_url(full_url)
                or app_mod._resource_guess_storage_mode(selected),
                storage_mode,
            )
        )
        if not app_mod._match_storage_mode(full_url, storage_mode) and not selected_hdhive_resource_transferable:
            note = f"解析结果不是所选网盘（当前要求 {storage_label}）"
        else:
            transfer_ok, transfer_note = app_mod._try_115_share_transfer(
                full_url,
                transfer_payload,
                log_context=_build_manual_transfer_log_context(**ctx["log_args"], source_detail="候选资源已有链接"),
            )
            if transfer_note == "transfer_ok":
                note = "转存成功"
                should_attempt_unlock = False
            elif app_mod._is_hdhive_resource_url(full_url) and app_mod._hdhive_transfer_note_allows_resolution_retry(transfer_note):
                note = transfer_note or ""
                resolution_retry_requested = True
                skip_symedia_candidate_retry = True
                skip_symedia_bridge_retry = bool(open_api_relay_ready or open_api_direct_ready)
            else:
                note = transfer_note or ""
                should_attempt_unlock = False
            if note == "not_115_url":
                if app_mod._is_hdhive_resource_url(full_url):
                    note = "影巢资源链接尚未解析为 115 分享链接，继续尝试解析"
                else:
                    note = "当前仅支持转存到 115"
                    should_attempt_unlock = False
            else:
                note = _map_115_transfer_note(note)

    if (not transfer_ok) and should_attempt_unlock and symedia_bridge_ready and slug and not skip_symedia_candidate_retry:
        bridge_url = (
            hdhive_candidate_url
            if app_mod._is_hdhive_resource_url(hdhive_candidate_url)
            else app_mod._normalize_hdhive_url(slug, base_url)
        )
        bridge_storage = app_mod._symedia_bridge_storage_from_url(bridge_url) or "115"
        if app_mod._storage_guess_matches_mode(bridge_storage, storage_mode):
            full_url = bridge_url
            resolved = True
            transfer_ok, transfer_note = app_mod._try_115_share_transfer(
                bridge_url,
                transfer_payload,
                log_context=_build_manual_transfer_log_context(**ctx["log_args"], source_detail="Symedia 桥接候选"),
            )
            note = "转存成功" if transfer_note == "transfer_ok" else (transfer_note or note)
            if transfer_ok:
                should_attempt_unlock = False
            elif app_mod._is_hdhive_resource_url(bridge_url) and app_mod._hdhive_transfer_note_allows_resolution_retry(transfer_note):
                should_attempt_unlock = True
                resolution_retry_requested = True
                skip_symedia_bridge_retry = bool(open_api_relay_ready or open_api_direct_ready)
            elif not open_api_direct_ready and not open_api_relay_ready and not symedia_bridge_ready:
                should_attempt_unlock = False
        elif not open_api_direct_ready and not open_api_relay_ready and not symedia_bridge_ready:
            full_url = bridge_url
            resolved = True
            note = f"解析结果不是所选网盘（当前要求 {storage_label}）"
            should_attempt_unlock = False

    return {
        "resolved": resolved,
        "transfer_ok": transfer_ok,
        "note": note,
        "full_url": full_url,
        "should_attempt_unlock": should_attempt_unlock,
        "skip_symedia_bridge_retry": skip_symedia_bridge_retry,
        "resolution_retry_requested": resolution_retry_requested,
    }


def _try_cached_and_unlock_transfer(
    app_mod,
    *,
    state: dict,
    ctx: dict,
    selected: dict,
    interactive_meta: dict,
    title: str,
    slug: str,
    base_url: str,
    existing_full_url: str,
    hdhive_candidate_url: str,
    storage_mode: str,
    storage_label: str,
    transfer_payload: dict,
    open_api_key: str,
    open_api_access_token: str,
    open_api_refresh_token: str,
    open_api_relay: dict,
    open_api_relay_ready: bool,
    open_api_direct_ready: bool,
    symedia_bridge_ready: bool,
    local_open_api_rate_limit: int,
) -> dict:
    resolved = state["resolved"]
    transfer_ok = state["transfer_ok"]
    note = state["note"]
    full_url = state["full_url"]
    should_attempt_unlock = state["should_attempt_unlock"]
    skip_symedia_bridge_retry = state["skip_symedia_bridge_retry"]
    resolution_retry_requested = state["resolution_retry_requested"]

    if (not transfer_ok) and should_attempt_unlock:
        if not slug:
            note = note or "该资源没有影巢 slug，不能调用 HDHive 解锁"
            should_attempt_unlock = False
        elif not open_api_direct_ready and not open_api_relay_ready and not symedia_bridge_ready:
            if resolution_retry_requested:
                note = "Symedia 桥接未提供 115 分享链接解析接口，且未配置可用的 HDHive OpenAPI 中转/OAuth"
            else:
                note = note or "未配置 Symedia 授权网关、HDHive OpenAPI 中转或 OAuth，无法手动解锁转存"
            should_attempt_unlock = False

    if (not transfer_ok) and should_attempt_unlock and slug:
        manual_seasons = app_mod._parse_season_input(
            str(interactive_meta.get("season_label") or interactive_meta.get("request_season") or "").strip()
        )
        cached_hint = " ".join(
            part
            for part in (
                app_mod._resource_title(selected) if isinstance(selected, dict) else "",
                title,
                str(interactive_meta.get("season_label") or ""),
            )
            if str(part or "").strip()
        )
        cached_full_url = app_mod._get_hdhive_cached_unlocked_url(
            slug,
            episode_hint_text=cached_hint,
            requested_seasons=manual_seasons,
        )
        if cached_full_url and app_mod._match_storage_mode(cached_full_url, storage_mode):
            full_url = cached_full_url
            resolved = True
            transfer_ok, transfer_note = app_mod._try_115_share_transfer(
                cached_full_url,
                transfer_payload,
                log_context=_build_manual_transfer_log_context(**ctx["log_args"], source_detail="同 slug 已解锁缓存链接"),
            )
            if transfer_ok:
                note = "转存成功"
                should_attempt_unlock = False
            else:
                note = transfer_note or note

    if (not transfer_ok) and should_attempt_unlock:
        try:
            if open_api_relay_ready:
                unlock_resp = app_mod._hdhive_open_api_relay_unlock(
                    open_api_relay.get("base_url") or "",
                    open_api_relay.get("token") or "",
                    slug,
                    allow_uncapped=True,
                )
            elif open_api_direct_ready:
                unlock_resp = app_mod._hdhive_open_api_unlock(
                    base_url,
                    open_api_key,
                    slug,
                    local_rate_limit_per_minute=local_open_api_rate_limit,
                    access_token=open_api_access_token,
                    refresh_token=open_api_refresh_token,
                )
            elif symedia_bridge_ready and not skip_symedia_bridge_retry:
                bridge_unlock_url = (
                    hdhive_candidate_url
                    if app_mod._is_hdhive_resource_url(hdhive_candidate_url)
                    else (
                        existing_full_url
                        if app_mod._is_hdhive_resource_url(existing_full_url)
                        else app_mod._normalize_hdhive_url(slug, base_url)
                    )
                )
                # 自助解析豁免中转服务端积分封顶
                _self_service_payload = dict(transfer_payload or {})
                _self_service_payload["allow_uncapped"] = True
                unlock_resp = app_mod._symedia_bridge_resolve_115_share_response(
                    bridge_unlock_url,
                    _self_service_payload,
                )
            else:
                if resolution_retry_requested:
                    unlock_resp = {
                        "success": False,
                        "code": "HDHIVE_RESOLVE_FAILED",
                        "message": note or "资源解析未返回可转存链接，且未配置可用的 HDHive OpenAPI 中转/OAuth",
                    }
                else:
                    unlock_resp = {
                        "success": False,
                        "code": "OPENAPI_NOT_CONFIGURED",
                        "message": "未配置 HDHive OpenAPI 中转或 OAuth Token",
                    }
        except Exception as e:
            unlock_resp = {"success": False, "message": f"{type(e).__name__}: {e}"}

        if isinstance(unlock_resp, dict) and unlock_resp.get("success"):
            data = unlock_resp.get("data") if isinstance(unlock_resp.get("data"), dict) else {}
            unlocked_full_url = app_mod._build_hdhive_full_url(data)
            if unlocked_full_url:
                full_url = unlocked_full_url
                resolved = True
                app_mod._remember_hdhive_cached_unlocked_url(
                    slug,
                    unlocked_full_url,
                    requested_seasons=app_mod._parse_season_input(
                        str(interactive_meta.get("season_label") or interactive_meta.get("request_season") or "").strip()
                    ),
                    title=app_mod._resource_title(data) if isinstance(data, dict) else title,
                    episode_hint_text=" ".join(
                        part for part in (title, str(interactive_meta.get("season_label") or "")) if part
                    ),
                    unlock_points=app_mod._hdhive_open_api_extract_unlock_points(unlock_resp),
                    resolve_note=str(unlock_resp.get("message") or "Open API 解锁成功"),
                )
            if full_url and not app_mod._match_storage_mode(full_url, storage_mode):
                note = f"解析结果不是所选网盘（当前要求 {storage_label}）"
            elif not full_url:
                note = "已解锁但未返回可转存链接"
            else:
                transfer_ok, transfer_note = app_mod._try_115_share_transfer(
                    full_url,
                    transfer_payload,
                    log_context=_build_manual_transfer_log_context(**ctx["log_args"], source_detail="OpenAPI 解锁链接"),
                )
                note = "转存成功" if transfer_note == "transfer_ok" else _map_115_transfer_note(transfer_note or "")
        else:
            code = str((unlock_resp or {}).get("code") or "")
            raw_msg = str((unlock_resp or {}).get("message") or (unlock_resp or {}).get("description") or "解锁失败")
            if code.upper() == "INSUFFICIENT_POINTS" or code == "402":
                note = f"积分不足，手动解锁失败（{raw_msg}）"
            else:
                note = f"手动解锁失败（{raw_msg}）"

    return {
        "resolved": resolved,
        "transfer_ok": transfer_ok,
        "note": note,
        "full_url": full_url,
    }


def _handle_self_service_transfer_impl(app_mod):
    body = request.get_json(silent=True) if request.is_json else request.form
    rid = str((body or {}).get("rid") or (body or {}).get("request_id") or "").strip()
    slug = app_mod._normalize_hdhive_test_slug(str((body or {}).get("slug") or "").strip())
    requested_full_url = str((body or {}).get("full_url") or "").strip()
    if not rid or (not slug and not requested_full_url):
        return jsonify({"success": False, "message": "缺少请求 ID 或资源标识。"}), 400

    result = app_mod._get_self_service_result_for_context(rid)
    if not result:
        return jsonify({"success": False, "message": "未找到对应的自助观影记录。"}), 404
    if not result.get("advanced_mode"):
        return jsonify({"success": False, "message": "该记录不是高级交互模式，无法手动转存。"}), 400

    resources = result.get("resources") if isinstance(result.get("resources"), list) else []
    selected, copied_resources = _find_self_service_transfer_candidate(app_mod, resources, slug, requested_full_url)
    if not selected:
        return jsonify({"success": False, "message": "未找到要转存的资源。"}), 404

    config = app_mod.load_config()
    open_api_key = (config.get("hdhive_open_api_key") or "").strip()
    open_api_access_token, open_api_refresh_token = app_mod._get_hdhive_open_api_tokens(config)
    open_api_relay = app_mod._hdhive_open_api_relay_client_config(config)
    open_api_relay_ready = bool(open_api_relay.get("ready"))
    open_api_direct_ready = bool(open_api_key and (open_api_access_token or open_api_refresh_token))
    symedia_bridge = app_mod._symedia_bridge_client_config(config)
    symedia_bridge_ready = bool(symedia_bridge.get("ready"))
    base_url = (config.get("hdhive_base_url") or "https://re0.me").strip() or "https://re0.me"
    local_open_api_rate_limit = app_mod._normalize_self_service_open_api_rate_limit_per_minute(
        config.get("self_service_open_api_rate_limit_per_minute"),
        default=app_mod._HDHIVE_OPEN_API_RATE_LIMIT_MAX_REQUESTS,
    )
    effective_targets = app_mod._get_self_service_notify_targets(config)
    interactive_meta = result.get("interactive_meta") if isinstance(result.get("interactive_meta"), dict) else {}
    storage_mode = app_mod._normalize_self_service_storage_mode(
        interactive_meta.get("storage_mode") or config.get("self_service_storage_mode") or "any"
    )
    storage_label = app_mod._storage_mode_label(storage_mode)
    title = str(interactive_meta.get("title") or selected.get("title") or "").strip()

    if interactive_meta.get("manual_transfer_supported") is False:
        return jsonify({"success": False, "message": "当前配置不支持手动转存。"}), 400
    if storage_mode == "123":
        return jsonify({"success": False, "message": "当前仅支持手动转存到 115。"}), 400

    transfer_payload = app_mod._build_115_transfer_payload(config)
    if title:
        transfer_payload["title"] = title
        transfer_payload["request_title"] = title
        transfer_payload["content"] = title

    existing_full_url = app_mod._build_hdhive_full_url(selected) if isinstance(selected, dict) else ""
    hdhive_candidate_url = str(selected.get("hdhive_url") or "").strip() if isinstance(selected, dict) else ""
    if not slug:
        slug = app_mod._normalize_hdhive_test_slug(hdhive_candidate_url or existing_full_url or requested_full_url)

    ctx = {
        "requested_full_url": requested_full_url,
        "log_args": {
            "rid": rid,
            "selected": selected,
            "title": title,
            "slug": slug,
            "requested_full_url": requested_full_url,
            "storage_mode": storage_mode,
            "interactive_meta": interactive_meta,
        },
    }
    state = _try_existing_and_bridge_transfer(
        app_mod,
        ctx=ctx,
        selected=selected,
        transfer_payload=transfer_payload,
        existing_full_url=existing_full_url,
        hdhive_candidate_url=hdhive_candidate_url,
        slug=slug,
        base_url=base_url,
        storage_mode=storage_mode,
        storage_label=storage_label,
        symedia_bridge_ready=symedia_bridge_ready,
        open_api_relay_ready=open_api_relay_ready,
        open_api_direct_ready=open_api_direct_ready,
    )
    final_state = _try_cached_and_unlock_transfer(
        app_mod,
        state=state,
        ctx=ctx,
        selected=selected,
        interactive_meta=interactive_meta,
        title=title,
        slug=slug,
        base_url=base_url,
        existing_full_url=existing_full_url,
        hdhive_candidate_url=hdhive_candidate_url,
        storage_mode=storage_mode,
        storage_label=storage_label,
        transfer_payload=transfer_payload,
        open_api_key=open_api_key,
        open_api_access_token=open_api_access_token,
        open_api_refresh_token=open_api_refresh_token,
        open_api_relay=open_api_relay,
        open_api_relay_ready=open_api_relay_ready,
        open_api_direct_ready=open_api_direct_ready,
        symedia_bridge_ready=symedia_bridge_ready,
        local_open_api_rate_limit=local_open_api_rate_limit,
    )

    transfer_ok = final_state["transfer_ok"]
    resolved = final_state["resolved"]
    note = final_state["note"]
    full_url = final_state["full_url"]

    action_status = "success" if transfer_ok else ("partial" if resolved else "error")
    action_message = (
        "✅ 资源已入库，请等待3-5分钟后进入服务器观看。"
        if transfer_ok
        else ("⚠️ 已解析到资源链接，但入库失败。" if resolved else "❌ 手动转存失败，请重试。")
    )
    detail = app_mod._build_self_service_detail([
        f"片名: {title}" if title else "",
        "模式: 高级交互手动转存",
        f"网盘: {storage_label}" if storage_label != "不限" else "",
        f"资源: {selected.get('title') or slug}",
        f"链接: {full_url}" if full_url else "",
        f"说明: {note}" if note else "",
    ], max_lines=10, max_line_len=220)

    now = time.time()
    selected_match_url = existing_full_url or requested_full_url
    for item in copied_resources:
        item_slug = str(item.get("slug") or "").strip()
        item_full_url = app_mod._build_hdhive_full_url(item)
        matches_slug = bool(slug and item_slug == slug)
        matches_url = bool(selected_match_url and item_full_url == selected_match_url)
        if not (matches_slug or matches_url):
            continue
        item["last_action_status"] = action_status
        item["last_action_note"] = note
        item["last_action_at"] = now
        if full_url:
            item["full_url"] = full_url
        break

    extras = {
        "advanced_mode": True,
        "resources": copied_resources,
        "interactive_meta": interactive_meta,
    }
    app_mod._set_self_service_result(rid, action_status, action_message, detail, extras=extras)
    updated_result = app_mod._get_self_service_result(rid)

    if transfer_ok or resolved:
        app_mod._self_service_notify_result(effective_targets, transfer_ok, detail=detail, resolved=resolved)

    return jsonify({
        "success": transfer_ok,
        "resolved": resolved,
        "message": action_message,
        "result": updated_result,
    })


def register_self_service_routes(flask_app, app_mod) -> None:
    @flask_app.route("/self_service", methods=["GET", "POST"], strict_slashes=False)
    @app_mod.login_required
    def self_service_request():
        config = app_mod.load_config()
        runtime = app_mod._get_self_service_runtime(config)

        if request.method == "POST":
            return app_mod._submit_self_service_request(
                config,
                runtime,
                source_label="登录入口",
                endpoint="self_service_request",
                disabled_message="自助观影申请功能未启用，请先在配置页开启。",
                missing_targets_message="未配置通知用户，请先在配置页填写通知用户 ID。",
            )

        return render_template(
            "self_service_request.html",
            enabled=runtime.get("enabled"),
            target_display=", ".join([str(t) for t in (runtime.get("effective_targets") or [])])
            if runtime.get("effective_targets")
            else "未配置",
            max_results=runtime.get("max_results"),
            has_open_api_key=app_mod._runtime_hdhive_open_api_ready(runtime),
            use_open_api=runtime.get("use_open_api"),
            resource_provider=runtime.get("resource_provider"),
            public_enabled=bool(config.get("self_service_public_enabled", False)),
            storage_label=app_mod._storage_mode_label(runtime.get("storage_mode") or "any"),
            request_id=(request.args.get("rid") or "").strip(),
            request_result=app_mod._get_self_service_result(request.args.get("rid") or ""),
            recent_limit=app_mod.SELF_SERVICE_RECENT_DISPLAY_LIMIT,
            recent_results=app_mod._list_self_service_results(app_mod.SELF_SERVICE_RECENT_DISPLAY_LIMIT),
        )

    @flask_app.route("/self_service_result", strict_slashes=False)
    def self_service_result():
        rid = (request.args.get("rid") or "").strip()
        result = app_mod._get_self_service_result_for_context(rid)
        if not result:
            return jsonify({"found": False})
        return jsonify({"found": True, **result})

    @flask_app.route("/self_service_transfer", methods=["POST"], strict_slashes=False)
    def self_service_transfer():
        return _handle_self_service_transfer_impl(app_mod)

    @flask_app.route("/self_service_public_delete", methods=["POST"], strict_slashes=False)
    def self_service_public_delete():
        rid = str(request.form.get("rid") or request.form.get("request_id") or "").strip()
        if not rid:
            flash("缺少申请记录 ID。", "warning")
            return redirect(url_for("self_service_public"))

        result = app_mod._get_self_service_result_for_context(rid)
        if not result:
            flash("未找到对应申请记录或无权限。", "warning")
            return redirect(url_for("self_service_public"))

        status = str(result.get("status") or "").strip().lower()
        if status != "success":
            flash("仅可删除申请成功的资源记录。", "warning")
            return redirect(url_for("self_service_public"))

        config = app_mod.load_config()
        delete_result = app_mod._emby_delete_media_for_result(config, result)
        if not delete_result.get("ok"):
            flash(f"删除 Emby 实体资源失败：{delete_result.get('message') or '未知错误'}", "error")
            return redirect(url_for("self_service_public"))

        item_name = str(delete_result.get("item_name") or "").strip()
        item_year = str(delete_result.get("item_year") or "").strip()
        item_id = str(delete_result.get("item_id") or "").strip()
        deleted_label = item_name
        if item_year:
            deleted_label += f" ({item_year})"
        if not deleted_label:
            deleted_label = "目标资源"

        detail = app_mod._build_self_service_detail([
            f"Emby用户: {app_mod._format_self_service_emby_binding_label(app_mod._extract_self_service_requester_from_entry(result))}",
            f"片名: {delete_result.get('title')}" if delete_result.get("title") else "",
            f"年份: {delete_result.get('year')}" if delete_result.get("year") else "",
            f"类型: {delete_result.get('type')}" if delete_result.get("type") else "",
            "说明: 已删除 Emby 媒体库实体资源",
            f"资源: {deleted_label}",
            f"EmbyID: {item_id}" if item_id else "",
        ], max_lines=10, max_line_len=220)
        app_mod._set_self_service_result(
            rid,
            "deleted",
            "🗑️ 已删除 Emby 媒体库实体资源。",
            detail,
            extras={"emby_deleted": True, "emby_deleted_at": time.time(), "emby_deleted_item_id": item_id},
        )

        flash(f"已删除 Emby 实体资源：{deleted_label}", "success")
        return redirect(url_for("self_service_public"))

    @flask_app.route("/self_service_public", methods=["GET", "POST"], strict_slashes=False)
    def self_service_public():
        config = app_mod.load_config()
        runtime = app_mod._get_self_service_runtime(config)
        enabled = bool(runtime.get("enabled"))
        public_enabled = bool(config.get("self_service_public_enabled", False))
        public_access_key = (config.get("self_service_public_access_key") or "").strip()
        emby_runtime = app_mod._resolve_self_service_emby_runtime(config)
        emby_login_available = bool(emby_runtime.get("base_url"))
        emby_binding = app_mod._get_self_service_public_emby_session()
        emby_logged_in = bool(emby_binding)
        emby_binding_label = app_mod._format_self_service_emby_binding_label(emby_binding)
        access_granted = app_mod._has_self_service_public_access_granted(public_access_key)
        request_id = (request.args.get("rid") or "").strip()
        request_result = app_mod._get_self_service_result_for_context(request_id) if request_id else {}
        recent_limit = app_mod.SELF_SERVICE_RECENT_DISPLAY_LIMIT
        public_recent_results = (
            app_mod._list_self_service_results_for_binding(emby_binding, recent_limit) if emby_logged_in else []
        )

        if request.method == "POST":
            if not enabled:
                flash("自助观影申请功能未启用，请联系管理员。", "warning")
                return redirect(url_for("self_service_public"))
            if not public_enabled:
                flash("公共提交入口未启用，请联系管理员。", "warning")
                return redirect(url_for("self_service_public"))

            action = (request.form.get("action") or "submit").strip().lower()
            if action == "public_logout":
                app_mod._clear_self_service_public_auth_session()
                flash("已退出 Emby 登录。", "info")
                return redirect(url_for("self_service_public"))

            if action == "public_login":
                rate_cfg = (
                    config.get("self_service_public_rate_limit")
                    if isinstance(config.get("self_service_public_rate_limit"), dict)
                    else {}
                )
                if bool(rate_cfg.get("enabled", True)):
                    try:
                        base_max = int(rate_cfg.get("max_requests", 3) or 3)
                    except (TypeError, ValueError):
                        base_max = 3
                    login_max = max(5, min(base_max * 3, 20))
                    allowed, retry_after = app_mod._check_public_rate_limit(
                        request,
                        rate_cfg,
                        bucket_prefix="login:",
                        max_requests_override=login_max,
                    )
                    if not allowed:
                        flash(f"登录尝试过于频繁，请在 {retry_after} 秒后再试。", "warning")
                        return redirect(url_for("self_service_public"))

                if public_access_key:
                    provided_key = (request.form.get("access_key") or "").strip()
                    if not hmac.compare_digest(provided_key, public_access_key):
                        flash("访问口令错误。", "error")
                        return redirect(url_for("self_service_public"))
                    app_mod._set_self_service_public_access_granted(public_access_key)

                if not emby_login_available:
                    flash("未配置 Emby 地址，请联系管理员先在 Emby 管理中配置 Emby。", "error")
                    return redirect(url_for("self_service_public"))

                username = app_mod._normalize_self_service_requester_account(request.form.get("emby_username") or "")
                password = str(request.form.get("emby_password") or "")
                binding, err = app_mod._emby_authenticate_public_user(
                    emby_runtime.get("base_url") or "",
                    username,
                    password,
                    timeout=20,
                )
                if err:
                    flash(err, "error")
                    return redirect(url_for("self_service_public"))

                app_mod._set_self_service_public_emby_session(binding)
                flash(f"Emby 登录成功：{app_mod._format_self_service_emby_binding_label(binding)}", "success")
                return redirect(url_for("self_service_public"))

            if public_access_key and not app_mod._has_self_service_public_access_granted(public_access_key):
                flash("请先输入访问口令并完成 Emby 登录。", "warning")
                return redirect(url_for("self_service_public"))

            emby_binding = app_mod._get_self_service_public_emby_session()
            if not emby_binding:
                flash("请先使用 Emby 账号登录。", "warning")
                return redirect(url_for("self_service_public"))

            rate_cfg = (
                config.get("self_service_public_rate_limit")
                if isinstance(config.get("self_service_public_rate_limit"), dict)
                else {}
            )
            allowed, retry_after = app_mod._check_public_rate_limit(request, rate_cfg)
            if not allowed:
                flash(f"请求过于频繁，请在 {retry_after} 秒后再试。", "warning")
                return redirect(url_for("self_service_public"))

            return app_mod._submit_self_service_request(
                config,
                runtime,
                source_label="公共入口",
                endpoint="self_service_public",
                disabled_message="自助观影申请功能未启用，请联系管理员。",
                missing_targets_message="未配置通知用户，请联系管理员。",
                requester_binding_override=emby_binding,
            )

        return render_template(
            "self_service_public.html",
            enabled=enabled,
            public_enabled=public_enabled,
            require_access_key=bool(public_access_key),
            access_granted=access_granted,
            emby_login_available=emby_login_available,
            emby_logged_in=emby_logged_in,
            emby_binding_label=emby_binding_label,
            max_results=runtime.get("max_results"),
            has_open_api_key=app_mod._runtime_hdhive_open_api_ready(runtime),
            use_open_api=runtime.get("use_open_api"),
            resource_provider=runtime.get("resource_provider"),
            storage_label=app_mod._storage_mode_label(runtime.get("storage_mode") or "any"),
            target_display="管理员" if runtime.get("effective_targets") else "未配置",
            request_id=request_id,
            request_result=request_result,
            recent_limit=recent_limit,
            public_recent_results=public_recent_results,
        )

    @flask_app.route("/submit_resource_request", methods=["POST"])
    @app_mod.login_required
    def submit_resource_request():
        flash("HDHive 资源请求功能已移除", "error")
        return redirect(url_for("index"))
