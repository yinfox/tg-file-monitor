"""HDHive Open API Relay & Symedia Bridge Relay routes."""

from __future__ import annotations

import copy
import html
import re
import secrets
import time
from typing import Optional
from urllib.parse import urlencode

from flask import jsonify, redirect, request, session

from app import hdhive_openapi as _hdhive_openapi


def _hdhive_open_api_relay_html(title: str, lines: list, *, status_code: int = 200) -> tuple[str, int]:
    escaped_title = html.escape(str(title or "HDHive Open API 中转站"))
    body = "\n".join(f"<p>{html.escape(str(line or ''))}</p>" for line in (lines or []) if str(line or "").strip())
    page = f"""<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{escaped_title}</title>
  <style>
    body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; margin: 32px; line-height: 1.7; color: #1f2937; }}
    code {{ display: inline-block; max-width: 100%; overflow-wrap: anywhere; background: #f3f4f6; padding: 2px 6px; border-radius: 6px; }}
    .box {{ max-width: 760px; }}
  </style>
</head>
<body>
  <main class="box">
    <h1>{escaped_title}</h1>
    {body}
  </main>
</body>
</html>"""
    return page, status_code


def _resolve_hdhive_relay_effective_max_score(body: Optional[dict], config: Optional[dict]) -> int:
    """中转服务端生效上限 = 客户端 max_score 与服务端强制封顶 hdhive_open_api_relay_max_score_cap 取更小；
    客户端未传（0）时直接用服务端封顶；服务端封顶 0 = 不封顶，原样透传客户端值。"""
    client_max_score = _hdhive_openapi.normalize_hdhive_auto_unlock_max_points((body or {}).get("max_score", 0))
    relay_cap = _hdhive_openapi.normalize_hdhive_auto_unlock_max_points(
        (config or {}).get("hdhive_open_api_relay_max_score_cap", 0)
    )
    if relay_cap > 0:
        return min(client_max_score, relay_cap) if client_max_score > 0 else relay_cap
    return client_max_score


def _hdhive_symedia_bridge_relay_status_code(resp: dict) -> int:
    if not isinstance(resp, dict):
        return 502
    try:
        status = int(resp.get("status") or 0)
    except Exception:
        status = 0
    if 400 <= status <= 599:
        return status
    code = str(resp.get("code") or "").upper()
    if code in ("401", "SYMEDIA_RELAY_TOKEN_MISSING", "SYMEDIA_RELAY_TOKEN_INVALID"):
        return 401
    if code in ("403", "SYMEDIA_RELAY_SCOPE_DENIED"):
        return 403
    if code in ("400", "SYMEDIA_RELAY_CONFIG_ERROR"):
        return 400
    if code in ("404",):
        return 404
    if code in ("429", "RATE_LIMIT_EXCEEDED"):
        return 429
    return 200 if resp.get("success") is True else 502


def _resolve_hdhive_symedia_relay_effective_max_score(body: Optional[dict], config: Optional[dict]) -> int:
    """Symedia 桥接网关的生效积分封顶。

    - 自助解析请求带 allow_uncapped=true → 0（不封顶）；
    - 否则 = min(客户端 max_score, 服务端 hdhive_symedia_bridge_relay_max_score_cap)，
      客户端未传（0）时直接用服务端封顶；服务端封顶 0 = 不封顶，原样透传客户端值。
    """
    if bool((body or {}).get("allow_uncapped")):
        return 0
    client_max_score = _hdhive_openapi.normalize_hdhive_auto_unlock_max_points((body or {}).get("max_score", 0))
    relay_cap = _hdhive_openapi.normalize_hdhive_auto_unlock_max_points(
        (config or {}).get("hdhive_symedia_bridge_relay_max_score_cap", 0)
    )
    if relay_cap > 0:
        return min(client_max_score, relay_cap) if client_max_score > 0 else relay_cap
    return client_max_score


_RELAY_TITLE_PREFIX_RE = re.compile(r"^\s*\[([^\]]+)\]\s*")
_RELAY_TITLE_SUFFIX_RE = re.compile(
    r"\s*[-–—|｜·]\s*(?:ed2k\s*链接|115\s*网盘|123\s*网盘|夸克网盘|阿里网盘|百度网盘|网盘|磁力链接|RE0|HDHive)\s*$",
    re.IGNORECASE,
)
_RELAY_TITLE_YEAR_RE = re.compile(r"[（(]\s*((?:19|20)\d{2})\s*[)）]")
_RELAY_TITLE_EPISODE_RE = re.compile(r"\s+(?:S\d{1,2}E\d{1,4}(?:\s*[-~]\s*E?\d{1,4})?|E\d{1,4}\s*[-~]\s*E?\d{1,4}|第\d+季).*$", re.IGNORECASE)


def _parse_symedia_relay_title_query(request_title: str) -> tuple[str, str, str]:
    """从分享解析请求的标题中解析 (clean_title, year, media_type_hint)。"""
    raw = str(request_title or "").strip()
    if not raw:
        return "", "", ""
    media_type_hint = ""
    prefix_match = _RELAY_TITLE_PREFIX_RE.match(raw)
    if prefix_match:
        prefix = prefix_match.group(1)
        if any(k in prefix for k in ("剧集", "电视剧", "动漫", "综艺", "番剧")):
            media_type_hint = "tv"
        elif "电影" in prefix:
            media_type_hint = "movie"
        raw = raw[prefix_match.end():].strip()
    raw = _RELAY_TITLE_SUFFIX_RE.sub("", raw).strip()
    year = ""
    year_match = _RELAY_TITLE_YEAR_RE.search(raw)
    if year_match:
        year = year_match.group(1)
        raw = (raw[:year_match.start()] + " " + raw[year_match.end():]).strip()
    if not media_type_hint and _RELAY_TITLE_EPISODE_RE.search(raw):
        media_type_hint = "tv"
    raw = _RELAY_TITLE_EPISODE_RE.sub("", raw).strip()
    raw = re.sub(r"\s+", " ", raw).strip(" -–—|｜·")
    return raw, year, media_type_hint


def _is_symedia_relay_score_cap_error(resp: Optional[dict], note: str = "") -> bool:
    code = str((resp or {}).get("code") or "").strip().upper() if isinstance(resp, dict) else ""
    if code in {"MAX_SCORE_EXCEEDED", "SCORE_CAP_EXCEEDED", "SCORE_LIMIT_EXCEEDED"}:
        return True
    msg = f"{(resp or {}).get('message') or ''} {(resp or {}).get('description') or ''} {note or ''}" if isinstance(resp, dict) else str(note or "")
    return (
        "exceeds max_score" in msg
        or "超过积分上限" in msg
        or "超出积分上限" in msg
        or "超过积分封顶" in msg
        or "超出积分封顶" in msg
        or "超过中转封顶" in msg
    )


def _precheck_symedia_relay_resource_score(
    app_mod,
    config: dict,
    *,
    slug: str,
    request_title: str,
    body: Optional[dict] = None,
    max_score: int = 0,
) -> Optional[dict]:
    """在调用 Symedia 解锁前，通过只读资源列表接口预检该 slug 实际所需积分。

    背景：影巢上游 `/check/resource` 对 `/resource/<slug>` 恒返回 website=unknown，
    且 `/resources/unlock` 会忽略客户端传去的 max_score，导致 8/10 分资源穿透 4 分封顶。
    此处利用只读 `search_resources`（不消耗积分）查出该 slug 真实 `unlock_points`：
    - 已拥有（already_owned / is_unlocked）直接放行；
    - 所需积分超过 `max_score` 直接返回拒绝响应，阻止后续解锁扣分。
    """
    if not max_score or max_score <= 0 or not slug:
        return None
    clean_slug = str(slug or "").strip()
    if not clean_slug:
        return None

    # 1. 本地已缓存的解锁链接不消耗积分，直接放行
    try:
        cached_getter = getattr(app_mod, "_get_hdhive_cached_unlocked_url", None)
        if callable(cached_getter) and cached_getter(clean_slug):
            return None
    except Exception:
        pass

    payload = body if isinstance(body, dict) else {}
    raw_tmdb = str(payload.get("tmdb_id") or payload.get("tmdb") or "").strip()
    raw_media_type = str(payload.get("media_type") or payload.get("type") or "").strip().lower()
    if raw_media_type in ("series", "show", "drama", "tvshow"):
        raw_media_type = "tv"
    elif raw_media_type in ("film",):
        raw_media_type = "movie"

    clean_title, year, title_media_hint = _parse_symedia_relay_title_query(request_title)
    media_type_hint = raw_media_type if raw_media_type in ("movie", "tv") else title_media_hint

    candidates: list[tuple[str, str]] = []
    if re.fullmatch(r"\d+", raw_tmdb):
        if media_type_hint in ("movie", "tv"):
            candidates.append((media_type_hint, raw_tmdb))
        else:
            candidates.extend([("movie", raw_tmdb), ("tv", raw_tmdb)])

    # 2. 优先查本地追剧总名单（零网络开销）
    if not candidates and clean_title:
        try:
            from app import drama_library
            lib_data = drama_library.load_library(drama_library.library_file_path(getattr(app_mod, "CONFIG_DIR", None)))
            hit = drama_library.find_item_by_title(lib_data, clean_title, media_type_hint or None)
            if hit is None and media_type_hint:
                hit = drama_library.find_item_by_title(lib_data, clean_title, None)
            if isinstance(hit, dict) and hit.get("tmdbid"):
                mt = str(hit.get("media_type") or media_type_hint or "tv").strip().lower()
                if mt in ("movie", "tv"):
                    candidates.append((mt, str(hit["tmdbid"])))
        except Exception:
            pass

    # 3. 回退到 TMDB 检索获取 tmdb_id
    if not candidates and clean_title:
        drama_cfg = (config or {}).get("drama_calendar") if isinstance(config, dict) else {}
        tmdb_api_key = str((drama_cfg or {}).get("tmdb_api_key") or "").strip()
        search_fn = getattr(app_mod, "_tmdb_search_ids", None)
        if tmdb_api_key and callable(search_fn):
            search_types = [media_type_hint, ("tv" if media_type_hint == "movie" else "movie")] if media_type_hint in ("movie", "tv") else ["movie", "tv"]
            for mt in search_types:
                try:
                    ids = search_fn(tmdb_api_key, clean_title, year, mt)
                except Exception:
                    ids = []
                if ids:
                    candidates.append((mt, str(ids[0])))
                    if media_type_hint in ("movie", "tv") and mt == media_type_hint:
                        break

    search_resources_fn = getattr(app_mod, "_symedia_bridge_search_resources", None)
    if not candidates or not callable(search_resources_fn):
        return None

    seen_pairs = set()
    for mt, tid in candidates[:2]:
        pair = (mt, tid)
        if pair in seen_pairs:
            continue
        seen_pairs.add(pair)
        try:
            res = search_resources_fn(
                config,
                mt,
                tid,
                title=clean_title,
                year=year,
                max_results=80,
                base_url=str((config or {}).get("hdhive_base_url") or "https://re0.me").strip() or "https://re0.me",
            )
        except Exception:
            continue
        if not (isinstance(res, dict) and res.get("success") is True):
            continue
        for item in (res.get("data") or []):
            if not isinstance(item, dict):
                continue
            item_slug = str(item.get("slug") or "").strip()
            if item_slug != clean_slug:
                continue
            if bool(item.get("already_owned") or item.get("is_unlocked")):
                return None
            pts = _hdhive_openapi.coerce_hdhive_unlock_points(item.get("unlock_points"))
            if pts is None:
                pts = _hdhive_openapi.hdhive_open_api_extract_unlock_points(item)
            if pts is not None and pts > max_score:
                return {
                    "success": False,
                    "code": "MAX_SCORE_EXCEEDED",
                    "message": f"resource score {pts} exceeds max_score {max_score}",
                    "unlock_points": pts,
                    "max_score": max_score,
                    "slug": clean_slug,
                }
            return None
    return None


def build_hdhive_open_api_relay_auth_context(app_mod, required_scope: str = "") -> tuple[dict, str, dict, Optional[tuple]]:
    config = app_mod.load_config()
    if not app_mod._hdhive_open_api_relay_server_enabled(config):
        return config, "", {}, (jsonify({"success": False, "code": "RELAY_DISABLED", "message": "Open API 中转站未启用"}), 404)
    token = app_mod._hdhive_open_api_relay_extract_token()
    if not token:
        return config, "", {}, (jsonify({"success": False, "code": "RELAY_TOKEN_MISSING", "message": "缺少中转 Token"}), 401)
    token_hash, client = app_mod._hdhive_open_api_relay_find_client(token)
    if not client:
        return config, token_hash, {}, (jsonify({"success": False, "code": "RELAY_TOKEN_INVALID", "message": "中转 Token 无效或已撤销"}), 401)
    if required_scope and not app_mod._hdhive_open_api_relay_has_scope(client, required_scope):
        return config, token_hash, client, (jsonify({"success": False, "code": "RELAY_SCOPE_DENIED", "message": f"中转 Token 未授权 {required_scope} 权限"}), 403)
    return config, token_hash, client, None


def build_hdhive_symedia_bridge_relay_auth_context(app_mod, required_scope: str = "") -> tuple[dict, str, dict, Optional[tuple]]:
    config = app_mod.load_config()
    if not app_mod._hdhive_symedia_bridge_relay_server_enabled(config):
        return config, "", {}, (jsonify({"success": False, "code": "SYMEDIA_RELAY_DISABLED", "message": "Symedia 授权网关未启用"}), 404)
    token = app_mod._hdhive_symedia_bridge_relay_extract_token()
    if not token:
        return config, "", {}, (jsonify({"success": False, "code": "SYMEDIA_RELAY_TOKEN_MISSING", "message": "缺少 Symedia 授权网关 Token"}), 401)
    token_hash, client = app_mod._hdhive_symedia_bridge_relay_find_client(token)
    if not client:
        return config, token_hash, {}, (jsonify({"success": False, "code": "SYMEDIA_RELAY_TOKEN_INVALID", "message": "Symedia 授权网关 Token 无效或已撤销"}), 401)
    if required_scope and not app_mod._hdhive_symedia_bridge_relay_has_scope(client, required_scope):
        return config, token_hash, client, (jsonify({
            "success": False,
            "code": "SYMEDIA_RELAY_SCOPE_DENIED",
            "message": f"Symedia 授权网关 Token 未授权 {required_scope} 权限",
        }), 403)
    return config, token_hash, client, None


def _build_symedia_relay_resolve_success_payload(
    app_mod,
    *,
    data: dict,
    share_url: str,
    unlock_points: Optional[int],
    request_title: str,
    body: dict,
    slug: str,
    start_ts: float,
    token_hash: str,
    client: dict,
    log_message: str,
    extra_top_fields: Optional[dict] = None,
    extra_log_fields: Optional[dict] = None,
) -> dict:
    app_mod._log_relay_bridge_call(
        "symedia",
        "resolve",
        start_ts,
        200,
        success=True,
        token_hash=token_hash,
        client=client,
        message=log_message,
        **(extra_log_fields or {}),
        **app_mod._relay_bridge_unlock_log_fields({"success": True, "data": data}, body=body, fallback_url=share_url, slug=slug),
    )
    payload = {
        "success": True,
        "data": data,
        "share_url": share_url,
        "url": share_url,
    }
    if extra_top_fields:
        payload.update(extra_top_fields)
    if unlock_points is not None:
        payload["unlock_points"] = unlock_points
    if request_title:
        payload["title"] = request_title
    return payload


def register_hdhive_relay_routes(flask_app, app_mod):
    @flask_app.route("/api/hdhive/relay/oauth/start", methods=["GET"], strict_slashes=False)
    def api_hdhive_open_api_relay_oauth_start():
        config = app_mod.load_config()
        if not app_mod._hdhive_open_api_relay_server_enabled(config):
            return jsonify({"success": False, "message": "Open API 中转站未启用"}), 404

        base_url = str(config.get("hdhive_base_url") or "https://re0.me").strip().rstrip("/") or "https://re0.me"
        api_key = str(config.get("hdhive_open_api_key") or "").strip()
        client_id = str(config.get("hdhive_open_api_client_id") or "").strip()
        if not api_key or not client_id:
            return jsonify({"success": False, "message": "请先配置 HDHive Open API 应用 Secret 与 Client ID"}), 400

        invite_key = str(config.get("hdhive_open_api_relay_invite_key") or "").strip()
        if invite_key:
            provided_key = str(request.args.get("invite_key") or request.args.get("key") or request.headers.get("X-Relay-Invite-Key") or "").strip()
            if not provided_key or not secrets.compare_digest(provided_key, invite_key):
                return jsonify({"success": False, "message": "中转站授权入口口令错误"}), 403

        redirect_uri = app_mod._hdhive_open_api_relay_callback_url(config)
        if not redirect_uri:
            return jsonify({"success": False, "message": "无法生成中转站回调地址，请配置公开访问地址"}), 400

        state = secrets.token_urlsafe(32)
        scope = app_mod._normalize_hdhive_open_api_relay_scope(request.args.get("scope") or "query unlock")
        label = re.sub(r"\s+", " ", str(request.args.get("label") or request.args.get("name") or "").strip())[:120] or "未命名客户端"
        now_ts = time.time()
        pending_entry = {
            "label": label,
            "scope": scope,
            "redirect_uri": redirect_uri,
            "created_at": app_mod._hdhive_open_api_relay_time_label(now_ts),
            "created_at_ts": now_ts,
        }
        with app_mod._HDHIVE_OPEN_API_RELAY_LOCK:
            data = app_mod._load_hdhive_open_api_relay_state()
            pending = data.get("pending") if isinstance(data.get("pending"), dict) else {}
            pending[state] = pending_entry
            data["pending"] = pending
            app_mod._save_hdhive_open_api_relay_state(data)

        auth_query = {
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "scope": scope,
            "state": state,
        }
        return redirect(f"{base_url}/openapi/authorize?{urlencode(auth_query)}")

    @flask_app.route("/api/hdhive/relay/oauth/callback", methods=["GET"], strict_slashes=False)
    def api_hdhive_open_api_relay_oauth_callback():
        config = app_mod.load_config()
        if not app_mod._hdhive_open_api_relay_server_enabled(config):
            return _hdhive_open_api_relay_html("授权失败", ["Open API 中转站未启用。"], status_code=404)

        oauth_error = str(request.args.get("error") or "").strip()
        if oauth_error:
            desc = str(request.args.get("error_description") or request.args.get("message") or "").strip()
            return _hdhive_open_api_relay_html("授权失败", [oauth_error, desc], status_code=400)

        state = str(request.args.get("state") or "").strip()
        code = str(request.args.get("code") or "").strip()
        if not state or not code:
            return _hdhive_open_api_relay_html("授权失败", ["缺少授权 state 或 code。"], status_code=400)

        with app_mod._HDHIVE_OPEN_API_RELAY_LOCK:
            data = app_mod._load_hdhive_open_api_relay_state()
            pending = data.get("pending") if isinstance(data.get("pending"), dict) else {}
            pending_entry = copy.deepcopy(pending.get(state) or {})
        if not pending_entry:
            return _hdhive_open_api_relay_html("授权失败", ["授权 state 无效或已过期，请重新发起授权。"], status_code=400)

        base_url = str(config.get("hdhive_base_url") or "https://re0.me").strip().rstrip("/") or "https://re0.me"
        api_key = str(config.get("hdhive_open_api_key") or "").strip()
        token_resp = app_mod._hdhive_open_api_exchange_authorization_code(
            base_url,
            api_key,
            code,
            str(pending_entry.get("redirect_uri") or ""),
        )
        if not isinstance(token_resp, dict) or token_resp.get("success") is not True:
            msg = str((token_resp or {}).get("description") or (token_resp or {}).get("message") or "换取 Token 失败").strip()
            return _hdhive_open_api_relay_html(
                "授权失败",
                [msg],
                status_code=app_mod._hdhive_open_api_relay_status_code(token_resp if isinstance(token_resp, dict) else {}),
            )

        access_token, refresh_token = app_mod._extract_hdhive_open_api_token_pair(token_resp)
        if not access_token:
            return _hdhive_open_api_relay_html("授权失败", ["影巢未返回 Access Token。"], status_code=502)
        token_data = token_resp.get("data") if isinstance(token_resp.get("data"), dict) else {}
        relay_token = "htr_" + secrets.token_urlsafe(32)
        token_hash = app_mod._hdhive_open_api_relay_token_hash(relay_token)
        now_ts = time.time()
        scope = app_mod._normalize_hdhive_open_api_relay_scope(token_data.get("scope") or pending_entry.get("scope") or "query unlock")
        client_entry = {
            "token_hash": token_hash,
            "label": str(pending_entry.get("label") or "未命名客户端").strip() or "未命名客户端",
            "access_token": access_token,
            "refresh_token": refresh_token,
            "scope": scope,
            "created_at": app_mod._hdhive_open_api_relay_time_label(now_ts),
            "created_at_ts": now_ts,
            "last_used_at": "",
            "last_refresh_at": "",
            "revoked": False,
        }
        with app_mod._HDHIVE_OPEN_API_RELAY_LOCK:
            data = app_mod._load_hdhive_open_api_relay_state()
            pending = data.get("pending") if isinstance(data.get("pending"), dict) else {}
            pending.pop(state, None)
            clients = data.get("clients") if isinstance(data.get("clients"), list) else []
            clients.append(client_entry)
            data["pending"] = pending
            data["clients"] = clients
            app_mod._save_hdhive_open_api_relay_state(data)

        relay_base = app_mod._normalize_hdhive_open_api_relay_base_url(app_mod._hdhive_open_api_relay_public_base_url(config))
        return _hdhive_open_api_relay_html("授权成功", [
            "请保存下面的中转站地址和 Token。Token 只显示这一次，后续无法从页面取回。",
            f"中转站地址: {relay_base}",
            f"Relay Token: {relay_token}",
            f"授权范围: {scope}",
        ])

    @flask_app.route("/api/hdhive/relay/status", methods=["GET"], strict_slashes=False)
    def api_hdhive_open_api_relay_status():
        start_ts = time.time()
        config, token_hash, client, err = app_mod._hdhive_open_api_relay_auth_context("query")
        if err:
            app_mod._log_relay_bridge_call("openapi", "status", start_ts, app_mod._relay_bridge_status_from_result(err), success=False, token_hash=token_hash, client=client, message="认证失败")
            return err
        base_url = str(config.get("hdhive_base_url") or "https://re0.me").strip().rstrip("/") or "https://re0.me"
        api_key = str(config.get("hdhive_open_api_key") or "").strip()
        force_refresh = str(request.args.get("force") or "").strip().lower() in {"1", "true", "yes", "on"}
        status_interval = app_mod._hdhive_open_api_relay_status_interval_minutes(config)
        cache_key = app_mod._hdhive_open_api_relay_status_cache_key(token_hash, base_url, api_key)
        resp = None if force_refresh else app_mod._get_hdhive_open_api_relay_cached_status(cache_key, status_interval)
        if not isinstance(resp, dict):
            resp = app_mod._hdhive_open_api_request(
                "GET",
                f"{base_url}/api/open/me",
                api_key,
                access_token=str(client.get("access_token") or ""),
                refresh_token=str(client.get("refresh_token") or ""),
                token_updater=lambda access, refresh: app_mod._hdhive_open_api_relay_update_client_tokens(token_hash, access, refresh),
            )
            app_mod._set_hdhive_open_api_relay_cached_status(cache_key, resp)
        resp = resp if isinstance(resp, dict) else {"success": False, "message": "Open API 中转状态响应异常"}
        if resp.get("success") is True:
            resp = dict(resp)
            resp["relay"] = {
                "label": client.get("label") or "",
                "scope": client.get("scope") or "",
                "created_at": client.get("created_at") or "",
                "last_used_at": client.get("last_used_at") or "",
                "status_interval_minutes": status_interval,
            }
        status_code = app_mod._hdhive_open_api_relay_status_code(resp)
        app_mod._log_relay_bridge_call(
            "openapi",
            "status",
            start_ts,
            status_code,
            success=app_mod._relay_bridge_payload_success(resp),
            token_hash=token_hash,
            client=client,
            message="状态探活",
            cached="1" if resp.get("cached") else "0",
            interval_minutes=status_interval,
        )
        return jsonify(resp), status_code

    @flask_app.route("/api/hdhive/relay/check/resource", methods=["POST"], strict_slashes=False)
    def api_hdhive_open_api_relay_check_resource():
        start_ts = time.time()
        config, token_hash, client, err = app_mod._hdhive_open_api_relay_auth_context("query")
        if err:
            app_mod._log_relay_bridge_call("openapi", "check_resource", start_ts, app_mod._relay_bridge_status_from_result(err), success=False, token_hash=token_hash, client=client, message="认证失败")
            return err
        body = request.get_json(silent=True) if request.is_json else request.form
        target_url = str((body or {}).get("url") or (body or {}).get("resource_url") or "").strip()
        if not target_url:
            app_mod._log_relay_bridge_call("openapi", "check_resource", start_ts, 400, success=False, token_hash=token_hash, client=client, message="参数缺失")
            return jsonify({"success": False, "code": "400", "message": "缺少资源链接"}), 400
        base_url = str(config.get("hdhive_base_url") or "https://re0.me").strip().rstrip("/") or "https://re0.me"
        api_key = str(config.get("hdhive_open_api_key") or "").strip()
        resp = app_mod._hdhive_open_api_check_resource(
            base_url,
            api_key,
            target_url,
            access_token=str(client.get("access_token") or ""),
            refresh_token=str(client.get("refresh_token") or ""),
            token_updater=lambda access, refresh: app_mod._hdhive_open_api_relay_update_client_tokens(token_hash, access, refresh),
        )
        resp = resp if isinstance(resp, dict) else {"success": False, "message": "Open API 中转资源解析响应异常"}
        status_code = app_mod._hdhive_open_api_relay_status_code(resp)
        app_mod._log_relay_bridge_call(
            "openapi",
            "check_resource",
            start_ts,
            status_code,
            success=app_mod._relay_bridge_payload_success(resp),
            token_hash=token_hash,
            client=client,
            message="资源解析",
            has_url="1" if target_url else "0",
        )
        return jsonify(resp), status_code

    @flask_app.route("/api/hdhive/relay/resources/<media_type>/<tmdb_id>", methods=["GET"], strict_slashes=False)
    def api_hdhive_open_api_relay_resources(media_type: str, tmdb_id: str):
        start_ts = time.time()
        config, token_hash, client, err = app_mod._hdhive_open_api_relay_auth_context("query")
        if err:
            app_mod._log_relay_bridge_call("openapi", "resources", start_ts, app_mod._relay_bridge_status_from_result(err), success=False, token_hash=token_hash, client=client, message="认证失败", media_type=media_type, tmdb_id=tmdb_id)
            return err
        base_url = str(config.get("hdhive_base_url") or "https://re0.me").strip().rstrip("/") or "https://re0.me"
        api_key = str(config.get("hdhive_open_api_key") or "").strip()
        resp = app_mod._hdhive_open_api_resources(
            base_url,
            api_key,
            media_type,
            tmdb_id,
            access_token=str(client.get("access_token") or ""),
            refresh_token=str(client.get("refresh_token") or ""),
            token_updater=lambda access, refresh: app_mod._hdhive_open_api_relay_update_client_tokens(token_hash, access, refresh),
        )
        resp = resp if isinstance(resp, dict) else {"success": False, "message": "Open API 中转资源响应异常"}
        status_code = app_mod._hdhive_open_api_relay_status_code(resp)
        data = resp.get("data") if isinstance(resp.get("data"), list) else []
        for item in data:
            app_mod._relay_bridge_remember_resource_meta(item)
        app_mod._log_relay_bridge_call(
            "openapi",
            "resources",
            start_ts,
            status_code,
            success=app_mod._relay_bridge_payload_success(resp),
            token_hash=token_hash,
            client=client,
            message="资源查询",
            media_type=media_type,
            tmdb_id=tmdb_id,
            items=len(data) if isinstance(data, list) else "",
        )
        return jsonify(resp), status_code

    @flask_app.route("/api/hdhive/relay/unlock", methods=["POST"], strict_slashes=False)
    def api_hdhive_open_api_relay_unlock():
        start_ts = time.time()
        config, token_hash, client, err = app_mod._hdhive_open_api_relay_auth_context("unlock")
        if err:
            app_mod._log_relay_bridge_call("openapi", "unlock", start_ts, app_mod._relay_bridge_status_from_result(err), success=False, token_hash=token_hash, client=client, message="认证失败")
            return err
        body = request.get_json(silent=True) if request.is_json else request.form
        slug = app_mod._normalize_hdhive_test_slug(str((body or {}).get("slug") or "").strip())
        if not slug:
            app_mod._log_relay_bridge_call("openapi", "unlock", start_ts, 400, success=False, token_hash=token_hash, client=client, message="参数缺失")
            return jsonify({"success": False, "code": "400", "message": "缺少资源 slug"}), 400
        base_url = str(config.get("hdhive_base_url") or "https://re0.me").strip().rstrip("/") or "https://re0.me"
        api_key = str(config.get("hdhive_open_api_key") or "").strip()
        # 自助解析客户端显式带 allow_uncapped=true 时豁免服务端封顶；监控自动解锁不带，正常受限。
        allow_uncapped = bool((body or {}).get("allow_uncapped"))
        effective_max_score = 0 if allow_uncapped else _resolve_hdhive_relay_effective_max_score(
            body if isinstance(body, dict) else {}, config
        )
        resp = app_mod._hdhive_open_api_unlock(
            base_url,
            api_key,
            slug,
            access_token=str(client.get("access_token") or ""),
            refresh_token=str(client.get("refresh_token") or ""),
            token_updater=lambda access, refresh: app_mod._hdhive_open_api_relay_update_client_tokens(token_hash, access, refresh),
            max_score=effective_max_score,
        )
        resp = resp if isinstance(resp, dict) else {"success": False, "message": "Open API 中转解锁响应异常"}
        status_code = app_mod._hdhive_open_api_relay_status_code(resp)
        unlock_log_fields = app_mod._relay_bridge_unlock_log_fields(resp, body=body if isinstance(body, dict) else {}, slug=slug)
        app_mod._log_relay_bridge_call(
            "openapi",
            "unlock",
            start_ts,
            status_code,
            success=app_mod._relay_bridge_payload_success(resp),
            token_hash=token_hash,
            client=client,
            message="资源解锁",
            **unlock_log_fields,
        )
        return jsonify(resp), status_code

    @flask_app.route("/api/hdhive/relay/revoke", methods=["POST"], strict_slashes=False)
    def api_hdhive_open_api_relay_revoke():
        start_ts = time.time()
        config, token_hash, client, err = app_mod._hdhive_open_api_relay_auth_context()
        if err:
            app_mod._log_relay_bridge_call("openapi", "revoke", start_ts, app_mod._relay_bridge_status_from_result(err), success=False, token_hash=token_hash, client=client, message="认证失败")
            return err
        base_url = str(config.get("hdhive_base_url") or "https://re0.me").strip().rstrip("/") or "https://re0.me"
        api_key = str(config.get("hdhive_open_api_key") or "").strip()
        refresh_token = str(client.get("refresh_token") or "").strip()
        revoke_resp = {}
        if refresh_token:
            revoke_resp = app_mod._hdhive_open_api_revoke_refresh_token(base_url, api_key, refresh_token)
        app_mod._hdhive_open_api_relay_mark_client_revoked(token_hash)
        app_mod._log_relay_bridge_call("openapi", "revoke", start_ts, 200, success=True, token_hash=token_hash, client=client, message="Token 撤销")
        return jsonify({
            "success": True,
            "message": "中转 Token 已撤销",
            "upstream": revoke_resp if isinstance(revoke_resp, dict) else {},
        })

    @flask_app.route("/api/hdhive/symedia-relay/tokens", methods=["POST"], strict_slashes=False)
    def api_hdhive_symedia_bridge_relay_create_token():
        if not session.get("logged_in"):
            return jsonify({"success": False, "code": "AUTH_REQUIRED", "message": "请先登录后台"}), 401
        config = app_mod.load_config()
        if not app_mod._hdhive_symedia_bridge_relay_server_enabled(config):
            return jsonify({"success": False, "code": "SYMEDIA_RELAY_DISABLED", "message": "Symedia 授权网关未启用"}), 404
        bridge = app_mod._symedia_bridge_client_config(config)
        if not bridge.get("direct_auth_ready"):
            return jsonify({"success": False, "code": "SYMEDIA_RELAY_CONFIG_ERROR", "message": "请先配置本机 Symedia 地址、账号和密码"}), 400
        body = request.get_json(silent=True) if request.is_json else request.form
        label = str((body or {}).get("label") or (body or {}).get("name") or "").strip()
        scope = str((body or {}).get("scope") or "query resolve").strip()
        client_entry = app_mod._create_hdhive_symedia_bridge_relay_client(label, scope)
        relay_base = app_mod._normalize_hdhive_symedia_bridge_relay_base_url(app_mod._hdhive_symedia_bridge_relay_public_base_url(config))
        return jsonify({
            "success": True,
            "message": "Symedia 授权网关 Token 已生成；Token 只返回这一次。",
            "relay_base_url": relay_base,
            "token": client_entry.get("token"),
            "client": {k: v for k, v in client_entry.items() if k != "token"},
        })

    @flask_app.route("/api/hdhive/symedia-relay/tokens/revoke", methods=["POST"], strict_slashes=False)
    def api_hdhive_symedia_bridge_relay_admin_revoke_token():
        if not session.get("logged_in"):
            return jsonify({"success": False, "code": "AUTH_REQUIRED", "message": "请先登录后台"}), 401
        body = request.get_json(silent=True) if request.is_json else request.form
        token = str((body or {}).get("token") or "").strip()
        token_hash = str((body or {}).get("token_hash") or "").strip()
        if token and not token_hash:
            token_hash = app_mod._hdhive_symedia_bridge_relay_token_hash(token)
        if not token_hash:
            return jsonify({"success": False, "code": "400", "message": "缺少 token 或 token_hash"}), 400
        revoked = app_mod._hdhive_symedia_bridge_relay_mark_client_revoked(token_hash)
        return jsonify({
            "success": bool(revoked),
            "message": "Symedia 授权网关 Token 已撤销" if revoked else "未找到可撤销的 Token",
        }), 200 if revoked else 404

    @flask_app.route("/api/hdhive/symedia-relay/status", methods=["GET"], strict_slashes=False)
    def api_hdhive_symedia_bridge_relay_status():
        start_ts = time.time()
        config, token_hash, client, err = app_mod._hdhive_symedia_bridge_relay_auth_context("query")
        if err:
            app_mod._log_relay_bridge_call("symedia", "status", start_ts, app_mod._relay_bridge_status_from_result(err), success=False, token_hash=token_hash, client=client, message="认证失败")
            return err
        bridge = app_mod._symedia_bridge_client_config(config)
        if not bridge.get("direct_auth_ready"):
            app_mod._log_relay_bridge_call("symedia", "status", start_ts, 400, success=False, token_hash=token_hash, client=client, message="网关配置缺失")
            return jsonify({"success": False, "code": "SYMEDIA_RELAY_CONFIG_ERROR", "message": "网关未配置本机 Symedia 桥接凭证"}), 400
        capabilities = ["query"]
        if app_mod._hdhive_symedia_bridge_relay_has_scope(client, "resolve"):
            capabilities.append("resolve")
        if app_mod._hdhive_symedia_bridge_relay_has_scope(client, "transfer"):
            capabilities.append("transfer")
        resp = {
            "success": True,
            "message": "Symedia 授权网关可用",
            "relay": {
                "label": client.get("label") or "",
                "scope": client.get("scope") or "",
                "created_at": client.get("created_at") or "",
                "last_used_at": client.get("last_used_at") or "",
            },
            "capabilities": capabilities,
        }
        app_mod._log_relay_bridge_call("symedia", "status", start_ts, 200, success=True, token_hash=token_hash, client=client, message="状态探活")
        return jsonify(resp)

    @flask_app.route("/api/hdhive/symedia-relay/discover/search_resources", methods=["POST"], strict_slashes=False)
    def api_hdhive_symedia_bridge_relay_search_resources():
        start_ts = time.time()
        config, token_hash, client, err = app_mod._hdhive_symedia_bridge_relay_auth_context("query")
        if err:
            app_mod._log_relay_bridge_call("symedia", "search", start_ts, app_mod._relay_bridge_status_from_result(err), success=False, token_hash=token_hash, client=client, message="认证失败")
            return err
        body = request.get_json(silent=True) if request.is_json else request.form
        body = body if isinstance(body, dict) else {}
        direct_payload = app_mod._build_hdhive_symedia_bridge_direct_payload(config)
        if not app_mod._symedia_bridge_client_config(direct_payload).get("direct_auth_ready"):
            app_mod._log_relay_bridge_call("symedia", "search", start_ts, 400, success=False, token_hash=token_hash, client=client, message="网关配置缺失")
            return jsonify({"success": False, "code": "SYMEDIA_RELAY_CONFIG_ERROR", "message": "网关未配置本机 Symedia 桥接凭证"}), 400
        resp = app_mod._symedia_bridge_search_resources(
            direct_payload,
            str(body.get("media_type") or body.get("type") or "").strip(),
            str(body.get("tmdb_id") or body.get("tmdb") or "").strip(),
            title=str(body.get("title") or "").strip(),
            year=str(body.get("year") or "").strip(),
            max_results=body.get("max_results") or 20,
            base_url=str(config.get("hdhive_base_url") or "https://re0.me").strip().rstrip("/") or "https://re0.me",
        )
        resp = resp if isinstance(resp, dict) else {"success": False, "message": "Symedia 授权网关资源响应异常"}
        if resp.get("success") is True:
            items = resp.get("data") if isinstance(resp.get("data"), list) else []
            resp = dict(resp)
            resp["hdhive"] = {"items": items, "message": resp.get("message") or ""}
        status_code = _hdhive_symedia_bridge_relay_status_code(resp)
        data = resp.get("data") if isinstance(resp.get("data"), list) else []
        fallback_title = str(body.get("title") or "").strip()
        for item in data:
            app_mod._relay_bridge_remember_resource_meta(item, fallback_title=fallback_title)
        app_mod._log_relay_bridge_call(
            "symedia",
            "search",
            start_ts,
            status_code,
            success=app_mod._relay_bridge_payload_success(resp),
            token_hash=token_hash,
            client=client,
            message="资源搜索",
            media_type=str(body.get("media_type") or body.get("type") or "").strip(),
            tmdb_id=str(body.get("tmdb_id") or body.get("tmdb") or "").strip(),
            title=str(body.get("title") or "").strip(),
            items=len(data) if isinstance(data, list) else "",
        )
        return jsonify(resp), status_code

    @flask_app.route("/api/hdhive/symedia-relay/discover/hdhive/share/resolve", methods=["POST"], strict_slashes=False)
    @flask_app.route("/api/hdhive/symedia-relay/discover/share/resolve", methods=["POST"], strict_slashes=False)
    @flask_app.route("/api/hdhive/symedia-relay/plugin/hdhive/share/resolve", methods=["POST"], strict_slashes=False)
    @flask_app.route("/api/hdhive/symedia-relay/plugin/hdhive/resolve", methods=["POST"], strict_slashes=False)
    def api_hdhive_symedia_bridge_relay_share_resolve():
        start_ts = time.time()
        config, token_hash, client, err = app_mod._hdhive_symedia_bridge_relay_auth_context("resolve")
        if err:
            app_mod._log_relay_bridge_call("symedia", "resolve", start_ts, app_mod._relay_bridge_status_from_result(err), success=False, token_hash=token_hash, client=client, message="认证失败")
            return err
        body = request.get_json(silent=True) if request.is_json else request.form
        body = body if isinstance(body, dict) else {}
        request_title = app_mod._symedia_bridge_payload_title(body)
        target_url = str(
            body.get("url")
            or body.get("resource_url")
            or body.get("share_url")
            or body.get("link")
            or ""
        ).strip()
        slug = app_mod._normalize_hdhive_test_slug(str(body.get("slug") or "").strip())
        if not target_url and slug:
            target_url = app_mod._normalize_hdhive_url(
                slug,
                str(config.get("hdhive_base_url") or "https://re0.me").strip().rstrip("/"),
            )
        if not slug:
            slug = app_mod._normalize_hdhive_test_slug(target_url)
        direct_payload = app_mod._build_hdhive_symedia_bridge_direct_payload(config)
        effective_max_score = _resolve_hdhive_symedia_relay_effective_max_score(body, config)
        direct_payload["max_score"] = effective_max_score
        precheck_block = _precheck_symedia_relay_resource_score(
            app_mod,
            config,
            slug=slug,
            request_title=request_title,
            body=body,
            max_score=effective_max_score,
        )
        if precheck_block is not None:
            app_mod._log_relay_bridge_call(
                "symedia",
                "resolve",
                start_ts,
                403,
                success=False,
                token_hash=token_hash,
                client=client,
                message="分享解析拦截（积分超封顶）",
                slug=slug,
                title=request_title,
                unlock_points=precheck_block.get("unlock_points"),
                max_score=effective_max_score,
                has_url="1" if target_url else "0",
                err=precheck_block.get("message") or "",
            )
            return jsonify(precheck_block), 403
        direct_resp = app_mod._symedia_bridge_resolve_115_share_response(target_url, direct_payload)
        if isinstance(direct_resp, dict) and direct_resp.get("success") is True:
            data = dict(direct_resp.get("data") if isinstance(direct_resp.get("data"), dict) else {})
            share_url = app_mod._build_hdhive_full_url(data) or app_mod._symedia_bridge_extract_115_share_url(direct_resp)
            unlock_points = _hdhive_openapi.hdhive_open_api_extract_unlock_points(data)
            if unlock_points is None:
                unlock_points = _hdhive_openapi.hdhive_open_api_extract_unlock_points(direct_resp)
            if share_url:
                data["share_url"] = share_url
                data["url"] = share_url
                data["full_url"] = share_url
            if slug and not str(data.get("slug") or "").strip():
                data["slug"] = slug
            if unlock_points is not None:
                data["unlock_points"] = unlock_points
            if request_title:
                data.setdefault("title", request_title)
                data.setdefault("request_title", request_title)
            extra_top = {}
            if direct_resp.get("cached"):
                extra_top["cached"] = True
            if direct_resp.get("local_cache_hit"):
                extra_top["local_cache_hit"] = True
            return jsonify(_build_symedia_relay_resolve_success_payload(
                app_mod,
                data=data,
                share_url=share_url,
                unlock_points=unlock_points,
                request_title=request_title,
                body=body,
                slug=slug,
                start_ts=start_ts,
                token_hash=token_hash,
                client=client,
                log_message="分享解析",
                extra_top_fields=extra_top,
                extra_log_fields={
                    "has_url": "1" if target_url else "0",
                    "cached": "1" if direct_resp.get("cached") else "0",
                    "local_cache_hit": "1" if direct_resp.get("local_cache_hit") else "0",
                },
            ))
        note = app_mod._symedia_bridge_response_message(direct_resp, "Symedia 桥接解析失败")
        if isinstance(direct_resp, dict) and direct_resp.get("local_dedup"):
            app_mod._log_relay_bridge_call(
                "symedia",
                "resolve",
                start_ts,
                409,
                success=False,
                token_hash=token_hash,
                client=client,
                message="同资源解锁中",
                slug=slug,
                title=request_title,
                has_url="1" if target_url else "0",
                err=note,
            )
            return jsonify(direct_resp), 409
        if _is_symedia_relay_score_cap_error(direct_resp, note):
            app_mod._log_relay_bridge_call(
                "symedia",
                "resolve",
                start_ts,
                403,
                success=False,
                token_hash=token_hash,
                client=client,
                message="分享解析拦截（积分超封顶）",
                slug=slug,
                title=request_title,
                max_score=effective_max_score,
                has_url="1" if target_url else "0",
                err=note,
            )
            return jsonify({
                "success": False,
                "code": "MAX_SCORE_EXCEEDED",
                "message": note or f"resource score exceeds max_score {effective_max_score}",
                "max_score": effective_max_score,
                "slug": slug,
            }), 403
        open_api_resp = app_mod._hdhive_resolve_115_via_configured_open_api(config, target_url, slug=slug)
        if isinstance(open_api_resp, dict) and open_api_resp.get("success") is True:
            data = open_api_resp.get("data") if isinstance(open_api_resp.get("data"), dict) else {}
            share_url = app_mod._build_hdhive_full_url(data)
            unlock_points = _hdhive_openapi.hdhive_open_api_extract_unlock_points(data)
            if unlock_points is None:
                unlock_points = _hdhive_openapi.hdhive_open_api_extract_unlock_points(open_api_resp)
            result_data = {
                "share_url": share_url,
                "url": share_url,
                "full_url": share_url,
                "slug": slug or app_mod._normalize_hdhive_test_slug(target_url),
            }
            if unlock_points is not None:
                result_data["unlock_points"] = unlock_points
            if request_title:
                result_data["title"] = request_title
                result_data["request_title"] = request_title
            return jsonify(_build_symedia_relay_resolve_success_payload(
                app_mod,
                data=result_data,
                share_url=share_url,
                unlock_points=unlock_points,
                request_title=request_title,
                body=body,
                slug=slug,
                start_ts=start_ts,
                token_hash=token_hash,
                client=client,
                log_message="OpenAPI 解析",
                extra_top_fields={"message": open_api_resp.get("message") or "OpenAPI 解析成功"},
                extra_log_fields={"has_url": "1" if target_url else "0"},
            ))
        open_api_msg = app_mod._symedia_bridge_response_message(open_api_resp, "")
        combined_note = note
        if open_api_msg:
            combined_note = f"{combined_note}；OpenAPI fallback: {open_api_msg}" if combined_note else open_api_msg
        app_mod._log_relay_bridge_call(
            "symedia",
            "resolve",
            start_ts,
            502,
            success=False,
            token_hash=token_hash,
            client=client,
            message="分享解析失败",
            slug=slug,
            title=request_title,
            has_url="1" if target_url else "0",
            err=combined_note,
        )
        return jsonify({"success": False, "code": "SYMEDIA_RELAY_RESOLVE_FAILED", "message": combined_note}), 502

    @flask_app.route("/api/hdhive/symedia-relay/telegramsearch/transfer", methods=["POST"], strict_slashes=False)
    def api_hdhive_symedia_bridge_relay_transfer():
        start_ts = time.time()
        config, token_hash, client, err = app_mod._hdhive_symedia_bridge_relay_auth_context("transfer")
        if err:
            app_mod._log_relay_bridge_call("symedia", "transfer", start_ts, app_mod._relay_bridge_status_from_result(err), success=False, token_hash=token_hash, client=client, message="认证失败")
            return err
        body = request.get_json(silent=True) if request.is_json else request.form
        body = dict(body) if isinstance(body, dict) else {}
        direct_payload = app_mod._build_hdhive_symedia_bridge_direct_payload(config)
        resp = app_mod._symedia_bridge_request(
            direct_payload,
            "POST",
            "/telegramsearch/transfer",
            json_body=body,
            timeout=35,
        )
        resp = resp if isinstance(resp, dict) else {"success": False, "message": "Symedia 授权网关转存响应异常"}
        status_code = _hdhive_symedia_bridge_relay_status_code(resp)
        app_mod._log_relay_bridge_call(
            "symedia",
            "transfer",
            start_ts,
            status_code,
            success=app_mod._relay_bridge_payload_success(resp),
            token_hash=token_hash,
            client=client,
            message="转存请求",
            title=str(body.get("title") or body.get("name") or "").strip(),
            cloud_type=str(body.get("cloud_type") or body.get("cloudType") or "").strip(),
        )
        transfer_url = str(
            body.get("url")
            or body.get("resource_url")
            or body.get("share_url")
            or body.get("link")
            or ""
        ).strip()
        app_mod._append_transfer_log_record(
            status="success" if app_mod._relay_bridge_payload_success(resp) else "failed",
            title=str(body.get("title") or body.get("name") or "").strip(),
            content=str(body.get("title") or body.get("name") or transfer_url or "中转桥接转存").strip(),
            link=transfer_url,
            source="symedia_relay",
            source_label="Symedia 中转桥接",
            source_detail=str((client or {}).get("label") or "").strip(),
            cloud=str(body.get("cloud_type") or body.get("cloudType") or "115").strip(),
            target_cid=str(body.get("parent_id") or body.get("target_cid") or "").strip(),
            message=str(resp.get("message") or resp.get("detail") or resp.get("error") or "").strip(),
            duration_ms=int(max(0, (time.time() - start_ts) * 1000)),
            extra={"status_code": status_code, "path": request.path},
        )
        return jsonify(resp), status_code

    @flask_app.route("/api/hdhive/symedia-relay/revoke", methods=["POST"], strict_slashes=False)
    def api_hdhive_symedia_bridge_relay_revoke():
        start_ts = time.time()
        config, token_hash, client, err = app_mod._hdhive_symedia_bridge_relay_auth_context()
        if err:
            app_mod._log_relay_bridge_call("symedia", "revoke", start_ts, app_mod._relay_bridge_status_from_result(err), success=False, token_hash=token_hash, client=client, message="认证失败")
            return err
        app_mod._hdhive_symedia_bridge_relay_mark_client_revoked(token_hash)
        app_mod._log_relay_bridge_call("symedia", "revoke", start_ts, 200, success=True, token_hash=token_hash, client=client, message="Token 撤销")
        return jsonify({"success": True, "message": "Symedia 授权网关 Token 已撤销"})
