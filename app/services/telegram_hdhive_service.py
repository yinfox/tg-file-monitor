"""HDHive link extraction, OpenAPI/Symedia/Relay bridge clients, 115 URL resolution, and retry queue processing.

Extracted from ``telegram_monitor.py`` while preserving full symbol compatibility via
re-exports in ``telegram_monitor.py``.
"""

from __future__ import annotations

import asyncio
import hashlib
import html
import json
import os
import re
import sys
import threading
import uuid
from functools import lru_cache
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple
from urllib.parse import quote, unquote, urlencode, urlparse, urlsplit, urlunsplit


def _tm():
    mod = sys.modules.get("telegram_monitor")
    if mod is None:
        mod = sys.modules.get("__main__")
        if mod is None or not hasattr(mod, "log_message"):
            import telegram_monitor as mod
    return mod


def _append_hdhive_relay_bridge_client_log(
    relay: str,
    method: str,
    path: str,
    *,
    start_ts: float,
    status_code: int = 0,
    success: Optional[bool] = None,
    message: str = "",
    relay_base_url: str = "",
    relay_token: str = "",
    **fields,
) -> None:
    try:
        try:
            duration_ms = int(max(0, (_tm().time.time() - float(start_ts or _tm().time.time())) * 1000))
        except Exception:
            duration_ms = 0
        code = int(status_code or 0)
        level = "INFO" if 200 <= code < 400 and success is not False else ("WARN" if code < 500 else "ERROR")
        token_hash = hashlib.sha256(str(relay_token or "").encode("utf-8")).hexdigest()[:12] if relay_token else ""
        action = _tm()._hdhive_relay_log_action_from_path(path)
        parsed_base = ""
        try:
            parsed = urlparse(str(relay_base_url or ""))
            parsed_base = parsed.netloc or parsed.path
        except Exception:
            parsed_base = str(relay_base_url or "")
        parts = [
            f"[{_tm().time.strftime('%Y-%m-%d %H:%M:%S')}]",
            f"[{level}]",
            "[RELAY-BRIDGE]",
            _tm()._hdhive_relay_log_clean_value(relay),
            _tm()._hdhive_relay_log_clean_value(action),
            _tm()._hdhive_relay_log_clean_value(message or "客户端调用"),
            "direction=client",
            f"method={_tm()._hdhive_relay_log_clean_value(str(method or 'GET').upper())}",
            f"path={_tm()._hdhive_relay_log_clean_value('/' + str(path or '').lstrip('/'))}",
            f"status={code}",
            f"ok={'1' if success else '0' if success is False else ''}",
            f"duration_ms={duration_ms}",
        ]
        if parsed_base:
            parts.append(f"base={_tm()._hdhive_relay_log_clean_value(parsed_base)}")
        if token_hash:
            parts.append(f"token={token_hash}")
        for key, value in fields.items():
            if value in (None, ""):
                continue
            parts.append(f"{key}={_tm()._hdhive_relay_log_clean_value(value)}")
        os.makedirs(_tm().LOG_DIR, exist_ok=True)
        with open(_tm().HDHIVE_RELAY_BRIDGE_LOG_FILE, "a", encoding="utf-8") as f:
            f.write(" ".join(parts).rstrip() + "\n")
        try:
            from ..log_utils import trim_log_file_if_needed
        except ImportError:
            from log_utils import trim_log_file_if_needed
        trim_log_file_if_needed(_tm().HDHIVE_RELAY_BRIDGE_LOG_FILE)
    except Exception:
        _tm().debug_log("Failed to append HDHive relay bridge client log")


def _hdhive_relay_unlock_log_fields(response: dict, *, body: Optional[dict] = None) -> dict:
    response = response if isinstance(response, dict) else {}
    body = body if isinstance(body, dict) else {}
    data = response.get("data") if isinstance(response.get("data"), dict) else {}
    fields = {}

    slug = str(
        data.get("slug")
        or response.get("slug")
        or body.get("slug")
        or ""
    ).strip()
    if slug:
        fields["slug"] = _tm()._extract_hdhive_slug(slug) or slug

    title = str(
        data.get("title")
        or response.get("title")
        or body.get("title")
        or body.get("request_title")
        or ""
    ).strip()
    if title and not _tm()._is_generic_hdhive_title(title):
        fields["title"] = title

    share_url = _tm()._build_hdhive_full_url(data) or _tm()._hdhive_symedia_bridge_extract_115_share_url(response)
    if share_url:
        fields["share_url"] = share_url

    unlock_points = _tm()._hdhive_open_api_extract_unlock_points(response)
    if unlock_points is not None:
        fields["unlock_points"] = unlock_points

    storage = _tm()._hdhive_symedia_bridge_storage_from_url(share_url) if share_url else ""
    if not storage and share_url:
        storage = "115" if _tm()._hdhive_is_115_url(share_url) else ""
    if storage:
        fields["storage"] = storage
    return fields


def _get_hdhive_open_api_relay_config(config_obj: Optional[dict] = None) -> dict:
    cfg = _tm()._get_hdhive_runtime_config(config_obj)
    enabled = _tm()._config_bool((cfg or {}).get("hdhive_open_api_relay_enabled"), default=False)
    base_url = str((cfg or {}).get("hdhive_open_api_relay_base_url") or "").strip().rstrip("/")
    token = str((cfg or {}).get("hdhive_open_api_relay_token") or "").strip()
    return {
        "enabled": enabled,
        "base_url": base_url,
        "api_base": _tm()._normalize_hdhive_open_api_relay_base_url(base_url),
        "token": token,
        "ready": bool(enabled and base_url and token),
    }


def _hdhive_open_api_relay_request(
    relay_base_url: str,
    relay_token: str,
    method: str,
    path: str,
    *,
    json_body: Optional[dict] = None,
    timeout: int = 20,
) -> dict:
    base = _tm()._normalize_hdhive_open_api_relay_base_url(relay_base_url)
    token = str(relay_token or "").strip()
    if not base or not token:
        return {"success": False, "code": "OPENAPI_RELAY_NOT_CONFIGURED", "message": "Open API 中转站地址或 Token 缺失"}
    route_path = "/" + str(path or "").lstrip("/")
    method_upper = str(method or "GET").upper()
    start_ts = _tm().time.time()
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
    }
    if method_upper in ("POST", "PATCH"):
        headers["Content-Type"] = "application/json"
    try:
        resp = _tm()._requests_request(
            method_upper,
            f"{base}{route_path}",
            headers=headers,
            json=json_body,
            timeout=timeout,
            proxy_scope="service",
        )
    except Exception as e:
        result = {"success": False, "code": "NETWORK_ERROR", "message": f"{type(e).__name__}: {e}"}
        _tm()._append_hdhive_relay_bridge_client_log(
            "openapi",
            method_upper,
            route_path,
            start_ts=start_ts,
            status_code=599,
            success=False,
            message="客户端请求异常",
            relay_base_url=base,
            relay_token=token,
            err=result.get("message"),
        )
        return result
    status_code = int(getattr(resp, "status_code", 0) or 0)
    try:
        data = resp.json()
    except Exception:
        data = None
    if isinstance(data, dict):
        if status_code >= 400 and "status" not in data:
            data = dict(data)
            data["status"] = status_code
        log_fields = {"code": data.get("code") or ""}
        if any(marker in route_path.lower() for marker in ("/unlock", "/resolve", "/check/resource")):
            log_fields.update(_tm()._hdhive_relay_unlock_log_fields(data, body=json_body))
        _tm()._append_hdhive_relay_bridge_client_log(
            "openapi",
            method_upper,
            route_path,
            start_ts=start_ts,
            status_code=status_code,
            success=data.get("success") is True,
            message="客户端调用",
            relay_base_url=base,
            relay_token=token,
            **log_fields,
        )
        return data
    try:
        raw_text = (resp.text or "").strip()
    except Exception:
        raw_text = ""
    compact_text = re.sub(r"\s+", " ", raw_text)[:240] or "Invalid JSON response"
    result = {"success": False, "code": str(status_code), "message": compact_text}
    _tm()._append_hdhive_relay_bridge_client_log(
        "openapi",
        method_upper,
        route_path,
        start_ts=start_ts,
        status_code=status_code,
        success=False,
        message="客户端响应异常",
        relay_base_url=base,
        relay_token=token,
        err=compact_text,
    )
    return result


def _hdhive_open_api_relay_unlock(relay_base_url: str, relay_token: str, slug: str, *, max_score: int = 0) -> dict:
    clean_slug = _tm()._extract_hdhive_slug(str(slug or "")) or str(slug or "").strip()
    if not clean_slug:
        return {"success": False, "code": "400", "message": "Open API 中转解锁参数无效，缺少资源 slug", "local_validation": True}
    json_body = {"slug": clean_slug}
    if max_score and int(max_score) > 0:
        json_body["max_score"] = int(max_score)
    return _tm()._hdhive_open_api_relay_request(
        relay_base_url,
        relay_token,
        "POST",
        "/unlock",
        json_body=json_body,
    )


def _normalize_hdhive_symedia_bridge_cloud_type(raw) -> str:
    value = str(raw or "").strip().lower()
    aliases = {
        "115": "channel_115",
        "115网盘": "channel_115",
        "115云盘": "channel_115",
        "channel115": "channel_115",
        "channel_115": "channel_115",
        "123": "channel_123",
        "123pan": "channel_123",
        "123网盘": "channel_123",
        "channel123": "channel_123",
        "channel_123": "channel_123",
    }
    return aliases.get(value, value or "channel_115")


def _hdhive_symedia_bridge_storage_from_cloud_type(raw) -> str:
    cloud_type = _tm()._normalize_hdhive_symedia_bridge_cloud_type(raw)
    if cloud_type == "channel_115":
        return "115"
    if cloud_type == "channel_123":
        return "123"
    return ""


def _normalize_hdhive_symedia_bridge_relay_base_url(raw_base_url: str) -> str:
    return _tm()._hdhive_openapi.normalize_hdhive_symedia_bridge_relay_base_url(raw_base_url)


def _hdhive_symedia_bridge_api_base(raw_base_url: str) -> str:
    base = str(raw_base_url or "").strip().rstrip("/")
    if not base:
        return ""
    if base.endswith("/api/v1"):
        return base
    return base + "/api/v1"


def _get_hdhive_symedia_bridge_relay_config(config_obj: Optional[dict] = None) -> dict:
    cfg = _tm()._get_hdhive_runtime_config(config_obj)
    enabled = _tm()._config_bool(
        (cfg or {}).get("hdhive_symedia_bridge_relay_enabled", (cfg or {}).get("relay_enabled")),
        default=False,
    )
    base_url = str(
        (cfg or {}).get("hdhive_symedia_bridge_relay_base_url")
        or (cfg or {}).get("relay_base_url")
        or ""
    ).strip().rstrip("/")
    token = str(
        (cfg or {}).get("hdhive_symedia_bridge_relay_token")
        or (cfg or {}).get("relay_token")
        or ""
    ).strip()
    return {
        "enabled": enabled,
        "base_url": base_url,
        "api_base": _tm()._normalize_hdhive_symedia_bridge_relay_base_url(base_url),
        "token": token,
        "ready": bool(enabled and base_url and token),
    }


def _get_hdhive_symedia_bridge_config(config_obj: Optional[dict] = None) -> dict:
    # Keep this flow aligned with docs/hdhive-symedia-bridge-mechanism.md.
    cfg = _tm()._get_hdhive_runtime_config(config_obj)
    relay = _tm()._get_hdhive_symedia_bridge_relay_config(cfg)
    direct_enabled = _tm()._config_bool(
        (cfg or {}).get("hdhive_symedia_bridge_enabled", (cfg or {}).get("enabled")),
        default=False,
    )
    relay_enabled = bool(relay.get("enabled"))
    base_url = str((cfg or {}).get("hdhive_symedia_bridge_base_url") or (cfg or {}).get("base_url") or "").strip().rstrip("/")
    username = str((cfg or {}).get("hdhive_symedia_bridge_username") or (cfg or {}).get("username") or "").strip()
    password = str((cfg or {}).get("hdhive_symedia_bridge_password") or (cfg or {}).get("password") or "").strip()
    cloud_type = _tm()._normalize_hdhive_symedia_bridge_cloud_type(
        (cfg or {}).get("hdhive_symedia_bridge_cloud_type")
        or (cfg or {}).get("cloud_type")
        or "channel_115"
    )
    share_resolve_path = str(
        (cfg or {}).get("hdhive_symedia_bridge_share_resolve_path")
        or (cfg or {}).get("share_resolve_path")
        or ""
    ).strip()
    direct_auth_ready = bool(direct_enabled and base_url and username and password)
    relay_ready = bool(relay.get("ready"))
    return {
        "enabled": bool(direct_enabled or relay_enabled),
        "direct_enabled": direct_enabled,
        "base_url": base_url,
        "api_base": _tm()._hdhive_symedia_bridge_api_base(base_url),
        "username": username,
        "password": password,
        "direct_auth_ready": direct_auth_ready,
        "relay_enabled": relay_enabled,
        "relay_base_url": relay.get("base_url") or "",
        "relay_api_base": relay.get("api_base") or "",
        "relay_token": relay.get("token") or "",
        "relay_ready": relay_ready,
        "cloud_type": cloud_type,
        "storage": _tm()._hdhive_symedia_bridge_storage_from_cloud_type(cloud_type),
        "share_resolve_path": share_resolve_path,
        "auth_ready": bool(direct_auth_ready or relay_ready),
        "ready": bool(direct_auth_ready or relay_ready),
    }


def _hdhive_symedia_bridge_token_cache_key(bridge: dict) -> tuple:
    return (
        str((bridge or {}).get("api_base") or ""),
        str((bridge or {}).get("username") or ""),
        str((bridge or {}).get("password") or ""),
    )


def _hdhive_symedia_bridge_login(bridge: dict, *, force: bool = False, timeout: int = 15) -> tuple[str, str]:
    if not (bridge or {}).get("direct_auth_ready"):
        return "", "Symedia 桥接未配置地址、账号或密码"
    cache_key = _tm()._hdhive_symedia_bridge_token_cache_key(bridge)
    now_ts = _tm().time.time()
    if not force:
        with _tm()._HDHIVE_SYMEDIA_BRIDGE_TOKEN_LOCK:
            cached = _tm()._HDHIVE_SYMEDIA_BRIDGE_TOKEN_CACHE.get(cache_key)
            if isinstance(cached, dict):
                token = str(cached.get("token") or "").strip()
                try:
                    created_at = float(cached.get("created_at") or 0)
                except Exception:
                    created_at = 0
                if token and (now_ts - created_at) < _tm()._HDHIVE_SYMEDIA_BRIDGE_TOKEN_TTL_SECONDS:
                    return token, ""
    try:
        resp = _tm()._requests_request(
            "POST",
            f"{bridge.get('api_base')}/login/access-token",
            headers={"Accept": "application/json"},
            data={
                "username": bridge.get("username") or "",
                "password": bridge.get("password") or "",
            },
            timeout=timeout,
            proxy_scope="service",
        )
    except Exception as e:
        return "", f"Symedia 登录异常: {type(e).__name__}: {e}"
    status_code = int(getattr(resp, "status_code", 0) or 0)
    try:
        data = resp.json()
    except Exception:
        data = None
    if isinstance(data, dict):
        token = str(data.get("access_token") or data.get("accessToken") or "").strip()
        if token:
            with _tm()._HDHIVE_SYMEDIA_BRIDGE_TOKEN_LOCK:
                _tm()._HDHIVE_SYMEDIA_BRIDGE_TOKEN_CACHE[cache_key] = {"token": token, "created_at": now_ts}
            return token, ""
        msg = str(data.get("message") or data.get("detail") or data.get("error") or "").strip()
        return "", f"Symedia 登录失败: {msg or status_code or '未返回 Token'}"
    try:
        raw_text = re.sub(r"\s+", " ", (resp.text or "").strip())[:160]
    except Exception:
        raw_text = ""
    return "", f"Symedia 登录响应异常: {status_code} {raw_text}".strip()


def _hdhive_symedia_bridge_relay_request(
    bridge: dict,
    method: str,
    path: str,
    *,
    json_body: Optional[dict] = None,
    timeout: int = 20,
) -> dict:
    base = str((bridge or {}).get("relay_api_base") or "").strip().rstrip("/")
    token = str((bridge or {}).get("relay_token") or "").strip()
    if not base or not token:
        return {"success": False, "code": "SYMEDIA_RELAY_NOT_CONFIGURED", "message": "Symedia 授权网关地址或 Token 缺失"}
    route_path = "/" + str(path or "").lstrip("/")
    method_upper = str(method or "GET").upper()
    start_ts = _tm().time.time()
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
    }
    if method_upper in ("POST", "PATCH", "PUT"):
        headers["Content-Type"] = "application/json"
    try:
        resp = _tm()._requests_request(
            method_upper,
            f"{base}{route_path}",
            headers=headers,
            json=json_body,
            timeout=timeout,
            proxy_scope="service",
        )
    except Exception as e:
        result = {"success": False, "code": "NETWORK_ERROR", "message": f"Symedia 授权网关请求异常: {type(e).__name__}: {e}"}
        _tm()._append_hdhive_relay_bridge_client_log(
            "symedia",
            method_upper,
            route_path,
            start_ts=start_ts,
            status_code=599,
            success=False,
            message="客户端请求异常",
            relay_base_url=base,
            relay_token=token,
            err=result.get("message"),
        )
        return result
    status_code = int(getattr(resp, "status_code", 0) or 0)
    try:
        data = resp.json()
    except Exception:
        data = None
    if isinstance(data, dict):
        if status_code >= 400 and "status" not in data:
            data = dict(data)
            data["status"] = status_code
        log_fields = {"code": data.get("code") or ""}
        if any(marker in route_path.lower() for marker in ("/share/resolve", "/resolve", "/transfer")):
            log_fields.update(_tm()._hdhive_relay_unlock_log_fields(data, body=json_body))
        _tm()._append_hdhive_relay_bridge_client_log(
            "symedia",
            method_upper,
            route_path,
            start_ts=start_ts,
            status_code=status_code,
            success=data.get("success") is True,
            message="客户端调用",
            relay_base_url=base,
            relay_token=token,
            **log_fields,
        )
        return data
    try:
        raw_text = re.sub(r"\s+", " ", (resp.text or "").strip())[:240]
    except Exception:
        raw_text = ""
    result = {"success": False, "code": str(status_code), "message": raw_text or "Symedia 授权网关响应不是 JSON"}
    _tm()._append_hdhive_relay_bridge_client_log(
        "symedia",
        method_upper,
        route_path,
        start_ts=start_ts,
        status_code=status_code,
        success=False,
        message="客户端响应异常",
        relay_base_url=base,
        relay_token=token,
        err=result.get("message"),
    )
    return result


def _hdhive_symedia_bridge_request(
    bridge: dict,
    method: str,
    path: str,
    *,
    json_body: Optional[dict] = None,
    timeout: int = 20,
) -> dict:
    if (bridge or {}).get("relay_ready") and not (bridge or {}).get("direct_auth_ready"):
        return _tm()._hdhive_symedia_bridge_relay_request(
            bridge,
            method,
            path,
            json_body=json_body,
            timeout=timeout,
        )
    if not (bridge or {}).get("direct_auth_ready"):
        return {"success": False, "code": "SYMEDIA_BRIDGE_NOT_CONFIGURED", "message": "Symedia 桥接未配置地址、账号或密码"}
    route_path = "/" + str(path or "").lstrip("/")
    method_upper = str(method or "GET").upper()
    last_login_error = ""
    for attempt in range(2):
        token, login_error = _tm()._hdhive_symedia_bridge_login(bridge, force=attempt > 0, timeout=timeout)
        last_login_error = login_error
        if not token:
            break
        headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
        }
        if method_upper in ("POST", "PATCH", "PUT"):
            headers["Content-Type"] = "application/json"
        try:
            resp = _tm()._requests_request(
                method_upper,
                f"{bridge.get('api_base')}{route_path}",
                headers=headers,
                json=json_body,
                timeout=timeout,
                proxy_scope="service",
            )
        except Exception as e:
            return {"success": False, "code": "NETWORK_ERROR", "message": f"Symedia 请求异常: {type(e).__name__}: {e}"}
        status_code = int(getattr(resp, "status_code", 0) or 0)
        if status_code == 401 and attempt == 0:
            with _tm()._HDHIVE_SYMEDIA_BRIDGE_TOKEN_LOCK:
                _tm()._HDHIVE_SYMEDIA_BRIDGE_TOKEN_CACHE.pop(_tm()._hdhive_symedia_bridge_token_cache_key(bridge), None)
            continue
        try:
            data = resp.json()
        except Exception:
            data = None
        if isinstance(data, dict):
            if status_code >= 400 and "status" not in data:
                data = dict(data)
                data["status"] = status_code
            return data
        try:
            raw_text = re.sub(r"\s+", " ", (resp.text or "").strip())[:240]
        except Exception:
            raw_text = ""
        return {"success": False, "code": str(status_code), "message": raw_text or "Symedia 响应不是 JSON"}
    return {"success": False, "code": "SYMEDIA_LOGIN_FAILED", "message": last_login_error or "Symedia 登录失败"}


def _hdhive_is_hdhive_resource_url(url: str) -> bool:
    text = str(url or "").strip()
    if not text.startswith(("http://", "https://")):
        return False
    try:
        parsed = urlparse(text)
    except Exception:
        return False
    host = (parsed.netloc or "").lower()
    path = (parsed.path or "").strip("/")
    return _tm()._is_hdhive_host(host) and path.startswith("resource/")


def _is_hdhive_host(host: str) -> bool:
    """Return whether *host* belongs to HDHive/RE0."""
    return _tm()._hdhive_openapi.is_hdhive_host(
        host,
        canonical_domain=_tm().HDHIVE_CANONICAL_DOMAIN,
        legacy_domain=_tm().HDHIVE_LEGACY_DOMAIN,
    )


def _hdhive_symedia_bridge_storage_from_url(url: str) -> str:
    try:
        path = (urlparse(str(url or "")).path or "").strip("/")
    except Exception:
        path = ""
    parts = [part for part in path.split("/") if part]
    if len(parts) >= 2 and parts[0].lower() == "resource":
        pan_type = parts[1].lower()
        if pan_type in ("115", "channel_115"):
            return "115"
        if pan_type in ("123", "123pan", "channel_123"):
            return "123"
    return ""


def _hdhive_resource_url_for_slug(slug: str, base_url: str = "https://re0.me", pan_type: str = "115") -> str:
    clean_slug = _tm()._extract_hdhive_slug(str(slug or "")) or str(slug or "").strip()
    if not clean_slug:
        return ""
    clean_pan_type = str(pan_type or "115").strip().lower()
    if clean_pan_type in ("channel_115", "115网盘", "115云盘"):
        clean_pan_type = "115"
    elif clean_pan_type in ("channel_123", "123pan", "123网盘"):
        clean_pan_type = "123"
    elif clean_pan_type not in ("115", "123"):
        clean_pan_type = "115"
    normalized_base = str(base_url or 'https://re0.me').strip().rstrip('/')
    return f"{normalized_base}/resource/{clean_pan_type}/{clean_slug}"


def _hdhive_symedia_bridge_normalize_api_path(raw_path: str) -> str:
    text = str(raw_path or "").strip()
    if not text:
        return ""
    if text.startswith(("http://", "https://")):
        try:
            text = urlparse(text).path or ""
        except Exception:
            text = ""
    if text.startswith("/api/v1/"):
        text = text[len("/api/v1"):]
    elif text == "/api/v1":
        text = ""
    return "/" + text.lstrip("/") if text else ""


def _hdhive_symedia_bridge_share_resolve_paths(bridge: dict) -> list:
    configured = _tm()._hdhive_symedia_bridge_normalize_api_path((bridge or {}).get("share_resolve_path") or "")
    paths = [
        configured,
        "/discover/hdhive/share/resolve",
        "/discover/share/resolve",
        "/plugin/hdhive/share/resolve",
        "/plugin/hdhive/resolve",
    ]
    result = []
    for path in paths:
        if path and path not in result:
            result.append(path)
    return result


def _hdhive_is_115_url(url: str) -> bool:
    lower = str(url or "").lower()
    return ("115.com" in lower) or ("115cdn" in lower)


def _hdhive_symedia_bridge_extract_115_share_url(node) -> str:
    preferred_keys = (
        "full_url",
        "share_url",
        "shareUrl",
        "share_link",
        "shareLink",
        "cloud_link",
        "cloudLink",
        "url",
        "link",
    )
    found = []

    def _maybe_add(value):
        text = str(value or "").strip()
        normalized = _tm()._normalize_hdhive_direct_share_url(text) if text else None
        if normalized and _tm()._hdhive_is_115_url(normalized) and normalized not in found:
            found.append(normalized)

    def _walk(value):
        if len(found) >= 5:
            return
        if isinstance(value, dict):
            for key in preferred_keys:
                if key in value:
                    _maybe_add(value.get(key))
            for child in value.values():
                _walk(child)
                if found:
                    return
        elif isinstance(value, (list, tuple, set)):
            for child in value:
                _walk(child)
                if found:
                    return
        elif isinstance(value, str):
            _maybe_add(value)

    _walk(node)
    return found[0] if found else ""


def _hdhive_symedia_bridge_response_message(resp: dict, fallback: str = "") -> str:
    if not isinstance(resp, dict):
        return fallback
    for key in ("message", "detail", "error", "description"):
        value = resp.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    data = resp.get("data")
    if isinstance(data, dict):
        for key in ("message", "detail", "error", "description"):
            value = data.get(key)
            if isinstance(value, str) and value.strip():
                return value.strip()
    return fallback


def _hdhive_symedia_bridge_resolve_115_share_url(
    hdhive_url_or_slug: str,
    *,
    config_obj: Optional[dict] = None,
    title: str = "",
    max_score: int = 0,
) -> dict:
    cfg = _tm()._get_hdhive_runtime_config(config_obj)
    bridge = _tm()._get_hdhive_symedia_bridge_config(cfg)
    if not bridge.get("auth_ready"):
        return {"success": False, "code": "SYMEDIA_BRIDGE_NOT_CONFIGURED", "message": "Symedia 桥接未配置或未授权"}
    base_url = str((cfg or {}).get("hdhive_base_url") or "https://re0.me").strip() or "https://re0.me"
    target_url = str(hdhive_url_or_slug or "").strip()
    slug = _tm()._extract_hdhive_slug(target_url) or target_url
    if not _tm()._hdhive_is_hdhive_resource_url(target_url):
        target_url = _tm()._hdhive_resource_url_for_slug(
            slug,
            base_url=base_url,
            pan_type=bridge.get("storage") or "115",
        )
    if not target_url or not _tm()._hdhive_is_hdhive_resource_url(target_url):
        return {"success": False, "code": "400", "message": "Symedia 桥接解析参数无效，无法识别影巢资源链接"}
    storage = _tm()._hdhive_symedia_bridge_storage_from_url(target_url) or bridge.get("storage") or ""
    if storage != "115":
        return {"success": False, "code": "NOT_115_URL", "message": "Symedia 桥接资源不是 115 网盘"}
    body = {
        "url": target_url,
        "resource_url": target_url,
        "share_url": target_url,
        "source_type": "hdhive",
        "cloud_type": bridge.get("cloud_type") or "channel_115",
        "target": "hdhive",
    }
    if max_score and int(max_score) > 0:
        body["max_score"] = int(max_score)
    clean_slug = _tm()._extract_hdhive_slug(target_url)
    if clean_slug:
        body["slug"] = clean_slug
    clean_title = re.sub(r"\s+", " ", str(title or "")).strip()
    if _tm()._is_generic_hdhive_title(clean_title):
        clean_title = ""
    if clean_title:
        clean_title = clean_title[:220]
        body["title"] = clean_title
        body["request_title"] = clean_title
        body["content"] = clean_title
    tried = []
    last_message = ""
    resolve_timeout = 55 if bridge.get("relay_ready") and not bridge.get("direct_auth_ready") else 35
    for path in _tm()._hdhive_symedia_bridge_share_resolve_paths(bridge):
        tried.append(path)
        resp = _tm()._hdhive_symedia_bridge_request(
            bridge,
            "POST",
            path,
            json_body=body,
            timeout=resolve_timeout,
        )
        if not isinstance(resp, dict):
            last_message = "响应不是 JSON"
            break
        status_value = str(resp.get("status") or resp.get("status_code") or resp.get("code") or "").strip()
        if status_value in ("404", "405"):
            continue
        data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
        resolved_url = _tm()._build_hdhive_full_url(data) or _tm()._hdhive_symedia_bridge_extract_115_share_url(resp)
        if resolved_url:
            unlock_points = _tm()._hdhive_open_api_extract_unlock_points(resp)
            data = {
                "full_url": resolved_url,
                "url": resolved_url,
                "slug": clean_slug or slug,
            }
            if unlock_points is not None:
                data["unlock_points"] = unlock_points
            return {
                "success": True,
                "message": "解析成功",
                "data": data,
            }
        last_message = _tm()._hdhive_symedia_bridge_response_message(resp, status_value or "未返回 115 分享链接")
        break
    suffix = f"；已尝试: {', '.join(tried)}" if tried else ""
    return {
        "success": False,
        "code": "SYMEDIA_SHARE_RESOLVE_UNAVAILABLE",
        "message": (last_message or "Symedia 未提供 115 分享链接解析接口") + suffix,
    }


def _coerce_hdhive_unlock_points(value) -> Optional[int]:
    return _tm()._hdhive_openapi.coerce_hdhive_unlock_points(value)


def _hdhive_open_api_extract_unlock_points(data: dict) -> Optional[int]:
    return _tm()._hdhive_openapi.hdhive_open_api_extract_unlock_points(data)


def _append_hdhive_unlock_points_note(note: str, points: Optional[int]) -> str:
    note = str(note or "").strip()
    if points is None:
        return note
    point_text = f"解锁积分: {points}"
    if "解锁积分" in note or re.search(rf"(?:积分[:：]?\s*{points}|{points}\s*积分)", note):
        return note
    if not note:
        return point_text
    return f"{note}；{point_text}"


def _build_hdhive_full_url(data: dict) -> Optional[str]:
    if not isinstance(data, dict):
        return None
    access_code = data.get("access_code")
    return _tm()._build_hdhive_direct_url(
        data.get("full_url") or "",
        data.get("url") or "",
        access_code,
    )




def _normalize_115_url(u: str) -> str:
    if not u:
        return u
    u = html.unescape(u).strip()
    u = u.replace('\\', '')
    u = re.sub(r';\d+(?=[?#]|$)', '', u)
    while u.endswith('&#') or u.endswith('&'):
        u = u[:-1]
    if u.endswith('#') and '?#' not in u:
        u = u[:-1]
    u = re.sub(r';+$', '', u)

    try:
        parsed = urlparse(u)
        qs = _tm().parse_qs(parsed.query, keep_blank_values=True)
        if 'access_code' in qs and 'password' not in qs:
            qs['password'] = qs.pop('access_code')
            new_query = urlencode(qs, doseq=True)
            u = _tm().urlunparse((parsed.scheme, parsed.netloc, parsed.path, parsed.params, new_query, parsed.fragment))
    except Exception:
        if 'access_code=' in u and 'password=' not in u:
            u = u.replace('access_code=', 'password=')

    return u


def _normalize_hdhive_direct_share_url(u: str) -> Optional[str]:
    if not u:
        return None
    text = html.unescape(str(u)).strip().strip('"').strip("'")
    if not text:
        return None
    text = text.replace('\\/', '/').replace('\\', '')
    while text.endswith('&#') or text.endswith('&'):
        text = text[:-1]
    text = text.strip().strip('"').strip("'")
    if not text:
        return None

    lower = text.lower()
    if lower.startswith(('http://', 'https://')):
        return _tm()._normalize_115_url(text)
    if lower.startswith('ed2k://'):
        return text
    if lower.startswith('magnet:?'):
        return text
    return None


def _hdhive_direct_share_success_note(url: str) -> str:
    lower = str(url or "").strip().lower()
    if lower.startswith("ed2k://"):
        return "ED2K 链接解析成功"
    if lower.startswith("magnet:?"):
        return "磁力链接解析成功"
    if _tm()._hdhive_is_115_url(url):
        return "115 链接解析成功"
    return "解析成功"


def _build_hdhive_direct_url(full_url, url, access_code=None) -> Optional[str]:
    resolved = _tm()._normalize_hdhive_direct_share_url(full_url)
    if resolved:
        return resolved

    resolved = _tm()._normalize_hdhive_direct_share_url(url)
    if not resolved:
        return None

    lower = resolved.lower()
    if (
        isinstance(access_code, str)
        and access_code
        and lower.startswith(('http://', 'https://'))
        and ('115.com' in lower or '115cdn' in lower)
        and access_code not in resolved
    ):
        sep = '&' if '?' in resolved else '?'
        resolved = _tm()._normalize_115_url(f"{resolved}{sep}password={access_code}")
    return resolved


def _extract_hdhive_urls_from_text(text: str) -> List[str]:
    if not text:
        return []
    urls: List[str] = []
    for m in _tm().HDHIVE_115_URL_RE.finditer(text):
        u = m.group(0)
        if not u:
            continue
        if not u.lower().startswith('http'):
            u = f"https://{u}"
        urls.append(u)
    return list(dict.fromkeys(urls))


def _extract_hdhive_hits_from_message(msg) -> List[HdhiveLinkHit]:
    hits: List[_tm().HdhiveLinkHit] = []
    text = getattr(msg, 'message', None) or ""

    for url in _tm()._extract_hdhive_urls_from_text(text):
        hits.append(_tm().HdhiveLinkHit(hdhive_url=url, display_text=url, source='text'))

    entities = getattr(msg, 'entities', None) or []
    for ent in entities:
        url = getattr(ent, 'url', None)
        try:
            offset = int(getattr(ent, 'offset', 0))
            length = int(getattr(ent, 'length', 0))
            display = text[offset:offset + length] if length else url
        except Exception:
            display = url
        candidate = url or display
        if not candidate:
            continue
        if not _tm().HDHIVE_115_URL_RE.search(candidate):
            continue
        if not candidate.lower().startswith('http'):
            candidate = f"https://{candidate}"
        hits.append(_tm().HdhiveLinkHit(hdhive_url=candidate, display_text=display or candidate, source='entity'))

    reply_markup = getattr(msg, 'reply_markup', None)
    rows = getattr(reply_markup, 'rows', None) if reply_markup else None
    if rows:
        for row in rows:
            buttons = getattr(row, 'buttons', None) or []
            for btn in buttons:
                btn_url = getattr(btn, 'url', None)
                if not btn_url or not _tm().HDHIVE_115_URL_RE.search(btn_url):
                    continue
                btn_text = getattr(btn, 'text', None) or btn_url
                if not btn_url.lower().startswith('http'):
                    btn_url = f"https://{btn_url}"
                hits.append(_tm().HdhiveLinkHit(hdhive_url=btn_url, display_text=btn_text, source='button'))

    try:
        if isinstance(getattr(msg, 'media', None), _tm().MessageMediaWebPage):
            wp = getattr(msg.media, 'webpage', None)
            wp_url = getattr(wp, 'url', None) if wp else None
            wp_display = getattr(wp, 'display_url', None) if wp else None
            for candidate in (wp_url, wp_display):
                if candidate and _tm().HDHIVE_115_URL_RE.search(candidate):
                    if not candidate.lower().startswith('http'):
                        candidate = f"https://{candidate}"
                    hits.append(_tm().HdhiveLinkHit(hdhive_url=candidate, display_text=candidate, source='webpage'))
                    break
    except Exception:
        pass

    seen: set[str] = set()
    deduped: List[_tm().HdhiveLinkHit] = []
    for hit in hits:
        if hit.hdhive_url in seen:
            continue
        seen.add(hit.hdhive_url)
        deduped.append(hit)
    return deduped


def _pick_real_url_from_response(resp: requests.Response) -> Optional[str]:
    try:
        if resp.url and ('/login' in resp.url.lower() or 'redirect=' in resp.url.lower()):
            return None
        if resp.url and not _tm().HDHIVE_115_URL_RE.search(resp.url):
            try:
                response_host = urlparse(resp.url).netloc
            except Exception:
                response_host = ""
            if _tm()._is_hdhive_host(response_host):
                return None
            if '115.com' in resp.url or '115cdn' in resp.url:
                return _tm()._normalize_115_url(resp.url)
            return resp.url
    except Exception:
        pass

    content_type = (resp.headers.get('Content-Type') or '').lower()
    text = ''
    if 'application/json' in content_type:
        try:
            payload = resp.json()
            stack = [payload]
            while stack:
                item = stack.pop()
                if isinstance(item, dict):
                    stack.extend(item.values())
                elif isinstance(item, list):
                    stack.extend(item)
                elif isinstance(item, str):
                    ed2k_match = _tm().ED2K_URL_RE.search(item)
                    if ed2k_match:
                        return _tm()._normalize_hdhive_direct_share_url(ed2k_match.group(0))
                    magnet_match = _tm().MAGNET_URL_RE.search(item)
                    if magnet_match:
                        return _tm()._normalize_hdhive_direct_share_url(magnet_match.group(0))
                    for m in _tm().REAL_URL_RE.finditer(item):
                        u = m.group(0)
                        if '115.com' in u or '115cdn' in u:
                            return _tm()._normalize_115_url(u)
        except Exception:
            pass
    else:
        try:
            text = resp.text or ''
        except Exception:
            text = ''

    if text:
        if 'NEXT_REDIRECT' in text and '/login?redirect=' in text:
            return None

        ed2k_match = _tm().ED2K_URL_RE.search(text)
        if ed2k_match:
            return _tm()._normalize_hdhive_direct_share_url(ed2k_match.group(0))

        magnet_match = _tm().MAGNET_URL_RE.search(text)
        if magnet_match:
            return _tm()._normalize_hdhive_direct_share_url(magnet_match.group(0))

        candidates = []
        for m in _tm().REAL_URL_RE.finditer(text):
            u = m.group(0)
            if '115.com' in u or '115cdn' in u:
                candidates.append(u)
        if candidates:
            return _tm()._normalize_115_url(candidates[0])

    return None


def _extract_hdhive_page_title(html_text: str) -> str:
    text = str(html_text or "")
    if not text:
        return ""
    title = ""
    m = re.search(r"<title[^>]*>(.*?)</title>", text, flags=re.I | re.S)
    if m:
        title = m.group(1)
    if not title:
        m = re.search(r'<meta[^>]+property=["\']og:title["\'][^>]+content=["\'](.*?)["\']', text, flags=re.I | re.S)
        if m:
            title = m.group(1)
    title = html.unescape(str(title or ""))
    title = re.sub(r"\s+", " ", title).strip()
    if not title:
        return ""
    title = re.sub(r"\s*[-|_]\s*(?:HDHive|RE0)\s*$", "", title, flags=re.I).strip()
    if _tm()._is_generic_hdhive_title(title):
        return ""
    return title[:220]


def _is_generic_hdhive_title(value: str) -> bool:
    return _tm()._hdhive_openapi.is_generic_hdhive_title(value)


def _fetch_hdhive_resource_title_sync(hdhive_url: str) -> str:
    url = str(hdhive_url or "").strip()
    if not url:
        return ""
    headers = {
        'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36',
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
    }
    try:
        resp = _tm()._requests_get(url, allow_redirects=True, timeout=15, headers=headers, proxy_scope="service")
    except Exception:
        return ""
    try:
        html_text = resp.text or ""
    except Exception:
        html_text = ""
    return _tm()._extract_hdhive_page_title(html_text)


def _extract_hdhive_episode_marker(title: str) -> str:
    text = str(title or "")
    if not text:
        return ""

    season = None
    episodes: List[int] = []

    for m in re.finditer(r"(?i)\bS(?:EASON)?\s*0*(\d{1,2})\s*E(?:P)?\s*0*(\d{1,3})\b", text):
        try:
            season = int(m.group(1))
        except Exception:
            season = season
        try:
            ep = int(m.group(2))
            if ep > 0:
                episodes.append(ep)
        except Exception:
            pass

    if season is None:
        m = re.search(r"(?i)\bS(?:EASON)?\s*0*(\d{1,2})\b", text)
        if m:
            try:
                season = int(m.group(1))
            except Exception:
                season = None

    for m in re.finditer(r"第\s*([0-9]{1,3})\s*[集话期]", text):
        try:
            ep = int(m.group(1))
            if ep > 0:
                episodes.append(ep)
        except Exception:
            pass

    for m in re.finditer(r"(?i)\bE(?:P)?\s*0*(\d{1,3})\b", text):
        try:
            ep = int(m.group(1))
            if ep > 0:
                episodes.append(ep)
        except Exception:
            pass

    for m in re.finditer(r"全\s*([0-9]{1,3})\s*[集话]", text):
        try:
            ep = int(m.group(1))
            if ep > 0:
                episodes.append(ep)
        except Exception:
            pass

    for m in re.finditer(r"([0-9]{1,3})\s*[集话]\s*(?:完|全)", text):
        try:
            ep = int(m.group(1))
            if ep > 0:
                episodes.append(ep)
        except Exception:
            pass

    if not episodes:
        return ""

    latest_ep = max(episodes)
    if isinstance(season, int) and season > 0:
        return f"s{season:02d}e{latest_ep:03d}"
    return f"e{latest_ep:03d}"


def _resolve_hdhive_115_url_sync(hdhive_url: str) -> Optional[str]:
    now = _tm().time.time()
    cached = _tm()._hdhive_resolve_cache.get(hdhive_url)
    if cached:
        ts, val = cached
        if val is None and (now - ts) < _tm()._HDHIVE_NEGATIVE_CACHE_TTL_SECONDS:
            return None
        _tm()._hdhive_resolve_cache.pop(hdhive_url, None)

    headers = {
        'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36',
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,application/json;q=0.8,*/*;q=0.7',
    }

    real_url: Optional[str] = None
    try:
        session = _tm().requests.Session()
        resp = session.get(hdhive_url, allow_redirects=True, timeout=20, headers=headers)
        real_url = _tm()._pick_real_url_from_response(resp)
    except Exception:
        real_url = None

    _tm().debug_log(f"[HDHive] public resolver: {hdhive_url} -> {real_url}")

    if real_url:
        _tm().log_message(f"成功: HDHive 真实链接: {real_url}")
    else:
        _tm()._hdhive_resolve_cache[hdhive_url] = (now, None)
    return real_url


_HDHIVE_MSG_POINTS_PATTERNS = (
    re.compile(r"(?:解锁|所需|消耗|需要|支付|扣除)?\s*积分\s*[:：=]\s*(\d{1,4})\b"),
    re.compile(r"(?:解锁|所需|消耗|需要|支付|扣除)\s*(\d{1,4})\s*(?:个)?\s*积分"),
    re.compile(r"(?:💰|🔒|💎)\s*(\d{1,4})\s*(?:个)?\s*积分"),
)


def _extract_hdhive_message_unlock_points(text: str) -> Optional[int]:
    """从 TG 频道消息正文提取明确标注的影巢解锁积分（未标注返回 None）。"""
    raw = str(text or "").strip()
    if not raw:
        return None
    for pat in _HDHIVE_MSG_POINTS_PATTERNS:
        m = pat.search(raw)
        if m:
            try:
                pts = int(m.group(1))
                if 0 <= pts <= 10000:
                    return pts
            except Exception:
                continue
    return None


def _resolve_hdhive_115_url_with_note_uncached_sync(
    hdhive_url: str,
    *,
    episode_hint_text: str = "",
) -> Tuple[Optional[str], str]:
    """Resolve HDHive url through public links first, then OpenAPI-style resolvers."""
    slug = _tm()._extract_hdhive_slug(hdhive_url) or hdhive_url.rstrip('/').split('/')[-1]
    open_api_key = _tm()._get_hdhive_open_api_key()
    base_url = _tm()._get_hdhive_base_url()
    # Preserve the origin of legacy links when no custom endpoint was
    # configured. This keeps historical ``hdhive.com`` resources functional
    # after the canonical default moved to ``re0.me``.
    try:
        parsed_input = urlparse(str(hdhive_url or ""))
        input_host = (parsed_input.netloc or "").lower().rstrip(".")
        configured_base = str((_tm().current_config or {}).get("hdhive_base_url") or "").strip()  # type: ignore[name-defined]
        configured_host = urlparse(configured_base).netloc.lower().rstrip(".") if configured_base else ""
        if (
            input_host
            and input_host != _tm().HDHIVE_CANONICAL_DOMAIN
            and _tm()._is_hdhive_host(input_host)
            and (not configured_host or configured_host == _tm().HDHIVE_CANONICAL_DOMAIN)
        ):
            base_url = f"{parsed_input.scheme or 'https'}://{parsed_input.netloc}"
    except Exception:
        pass
    open_api_note = ""
    episode_title = ""
    episode_marker = ""
    skip_unlock_by_episode = False
    episode_skip_note = ""
    saved_resolved_url = ""

    def _remember_resolved_url(
        value: str,
        *,
        unlock_points: Optional[int] = None,
        resolve_note: str = "",
    ) -> str:
        resolved = _tm()._normalize_hdhive_direct_share_url(value) or str(value or "").strip()
        if resolved:
            _tm()._set_hdhive_unlock_episode_entry(
                slug,
                episode_marker=episode_marker,
                title=episode_title,
                resolved_url=resolved,
                unlock_points=unlock_points,
                resolve_note=resolve_note,
            )
        return resolved

    try:
        saved_entry = _tm()._get_hdhive_unlock_episode_entry(slug)
        saved_marker = str(saved_entry.get("episode_marker") or "").strip()
        saved_resolved_url = str(saved_entry.get("resolved_url") or "").strip()
        hint_text = str(episode_hint_text or "").strip()
        hint_marker = _tm()._extract_hdhive_episode_marker(hint_text)
        if hint_marker:
            episode_marker = hint_marker
            if hint_text:
                episode_title = hint_text[:220]
        else:
            episode_title = _tm()._fetch_hdhive_resource_title_sync(hdhive_url)
            episode_marker = _tm()._extract_hdhive_episode_marker(episode_title)
        if episode_marker and saved_marker == episode_marker:
            skip_unlock_by_episode = True
            episode_skip_note = f"标题集数未更新（{episode_marker}），跳过重复解锁"
    except Exception:
        pass

    allow_open_api_direct = False
    try:
        allow_open_api_direct = bool((_tm().current_config or {}).get('hdhive_open_api_direct_unlock', False))  # type: ignore[name-defined]
    except Exception:
        allow_open_api_direct = False
    if skip_unlock_by_episode:
        open_api_note = episode_skip_note or "标题集数未更新，跳过重复解锁"
        if saved_resolved_url:
            saved_note = str(saved_entry.get("resolve_note") or "").strip()
            saved_points = _tm()._coerce_hdhive_unlock_points(saved_entry.get("unlock_points"))
            if saved_points is not None:
                saved_note = _tm()._append_hdhive_unlock_points_note(saved_note, saved_points)
            note = f"{open_api_note}；复用已保存链接"
            if saved_note:
                note = f"{note}；{saved_note}"
            return _remember_resolved_url(
                saved_resolved_url,
                unlock_points=saved_points,
                resolve_note=saved_note,
            ), note

    def _try_open_api_unlock_fallback(reason: str) -> Tuple[Optional[str], str]:
        reason = str(reason or "").strip()
        relay_cfg = _tm()._get_hdhive_open_api_relay_config()
        symedia_cfg = _tm()._get_hdhive_symedia_bridge_config()
        relay_ready = bool(relay_cfg.get("ready"))
        symedia_ready = bool(symedia_cfg.get("ready"))
        if not (open_api_key or relay_ready or symedia_ready):
            missing_note = "未配置 HDHive Open API 应用 Secret、中转站或 Symedia 桥接"
            if reason:
                return None, f"{reason}；{missing_note}"
            return None, missing_note
        if not allow_open_api_direct:
            if reason:
                return None, f"{reason}；Open API 直链解锁已关闭"
            return None, "Open API 直链解锁已关闭"

        def _with_reason(note: str, *, success: bool = False) -> str:
            note = str(note or "").strip()
            if success and reason == "未解析到公开直链":
                return note
            if reason and note:
                return f"{reason}；{note}"
            return reason or note

        def _result_from_unlock_response(resp: dict, label: str) -> Tuple[Optional[str], str]:
            if isinstance(resp, dict) and resp.get("success") is True:
                data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
                real = _tm()._build_hdhive_full_url(data)
                already_owned = bool(data.get("already_owned", False) or data.get("is_unlocked", False)) if isinstance(data, dict) else False
                unlock_points = _tm()._hdhive_open_api_extract_unlock_points(data)
                if unlock_points is None:
                    unlock_points = _tm()._hdhive_open_api_extract_unlock_points(resp)
                msg = str(resp.get("message") or "解锁成功")
                if real:
                    if already_owned:
                        note = f"{label}：已拥有该资源，获取当前链接"
                    else:
                        note = f"{label}：{msg}"
                    note = _tm()._append_hdhive_unlock_points_note(note, unlock_points)
                    final_note = _with_reason(note, success=True)
                    return _remember_resolved_url(
                        real,
                        unlock_points=unlock_points,
                        resolve_note=final_note,
                    ), final_note
                return None, _with_reason(f"{label}：{msg}，但未返回链接")

            code = str((resp or {}).get("code") or "")
            msg = str((resp or {}).get("message") or (resp or {}).get("description") or "解锁失败")
            if code.upper() == "INSUFFICIENT_POINTS" or code == "402":
                return None, _with_reason(f"{label}：积分不足（{msg}）")
            if code == "404":
                return None, _with_reason(f"{label}：资源不存在（{msg}）")
            if code == "400":
                return None, _with_reason(f"{label}：资源参数无效（{msg}）")
            if code == "OPENAPI_USER_REQUIRED":
                return None, _with_reason(f"{label}：需要用户 OAuth 授权 Token（{msg}）")
            if code in {"INVALID_OPENAPI_USER_TOKEN", "OPENAPI_REFRESH_REQUIRED", "OPENAPI_REAUTH_REQUIRED", "USER_NOT_FOUND"}:
                return None, _with_reason(f"{label}：用户授权已失效，需要重新授权（{msg}）")
            if code in {"SCOPE_NOT_ALLOWED", "USER_SCOPE_NOT_ALLOWED", "INSUFFICIENT_SCOPE", "OPENAPI_SCOPE_REQUIRED"}:
                return None, _with_reason(f"{label}：授权 scope 不足（{msg}）")
            if code in {"401", "MISSING_API_KEY", "INVALID_API_KEY", "OPENAPI_RELAY_NOT_CONFIGURED", "SYMEDIA_RELAY_NOT_CONFIGURED", "SYMEDIA_BRIDGE_NOT_CONFIGURED"}:
                return None, _with_reason(f"{label}：认证或配置失败（{msg}）")
            if code == "NETWORK_ERROR":
                return None, _with_reason(f"{label}：网络错误（{msg}）")
            if code in {"NOT_115_URL", "SYMEDIA_SHARE_RESOLVE_UNAVAILABLE"}:
                return None, _with_reason(f"{label}：解析失败（{msg}）")
            return None, _with_reason(f"{label}：解锁失败（{msg}）")

        failure_notes: List[str] = []

        # 监控自动解锁积分上限（自助解析不受影响）：>0 时先做消息正文积分预检，
        # 再把 max_score 带给各解锁通道，积分花费超过上限时直接拒绝解锁，避免高额消耗。
        auto_unlock_max_points = _tm()._get_hdhive_auto_unlock_max_points()
        if auto_unlock_max_points > 0:
            hint_points = _extract_hdhive_message_unlock_points(episode_hint_text)
            if hint_points is not None and hint_points > auto_unlock_max_points:
                return None, _with_reason(
                    f"消息标注需 {hint_points} 积分，超过自动解锁上限 {auto_unlock_max_points}，放弃解锁"
                )

        if relay_ready:
            resp = _tm()._hdhive_open_api_relay_unlock(
                relay_cfg.get("base_url") or "",
                relay_cfg.get("token") or "",
                slug,
                max_score=auto_unlock_max_points,
            )
            real, note = _result_from_unlock_response(resp, "Open API 中转")
            if real:
                return real, note
            if _tm()._hdhive_is_score_cap_refusal(resp):
                return None, _with_reason(f"Open API 中转：积分超封顶，放弃解锁（{str((resp or {}).get('message') or '').strip()}）")
            if note:
                failure_notes.append(note)

        if symedia_ready:
            resp = _tm()._hdhive_symedia_bridge_resolve_115_share_url(
                _tm()._hdhive_resource_url_for_slug(
                    slug,
                    base_url=base_url,
                    pan_type=symedia_cfg.get("storage") or "115",
                ),
                title=episode_title or episode_hint_text,
                max_score=auto_unlock_max_points,
            )
            real, note = _result_from_unlock_response(resp, "Symedia 桥接")
            if real:
                return real, note
            if _tm()._hdhive_is_score_cap_refusal(resp):
                return None, _with_reason(f"Symedia 桥接：积分超封顶，放弃解锁（{str((resp or {}).get('message') or '').strip()}）")
            if note:
                failure_notes.append(note)

        official_access_token, official_refresh_token = _tm()._get_hdhive_open_api_tokens()
        should_try_official = bool(open_api_key) and (not failure_notes or official_access_token or official_refresh_token)
        if not should_try_official:
            if failure_notes:
                return None, failure_notes[-1]
            missing_note = "未配置 HDHive Open API OAuth Token"
            return None, _with_reason(missing_note)

        resp = _tm()._hdhive_open_api_unlock(base_url, open_api_key, slug, max_score=auto_unlock_max_points)
        real, note = _result_from_unlock_response(resp, "Open API")
        if real:
            return real, note
        if note:
            return None, note
        if failure_notes:
            return None, failure_notes[-1]
        return None, _with_reason("Open API：解锁失败")

    real = _tm()._resolve_hdhive_115_url_sync(hdhive_url)
    if real:
        note = _tm()._hdhive_direct_share_success_note(real)
        if open_api_note:
            note = f"{open_api_note}；{note}"
        return _remember_resolved_url(real, resolve_note=note), note

    fallback_reason = open_api_note if skip_unlock_by_episode else "未解析到公开直链"
    return _try_open_api_unlock_fallback(fallback_reason)


def _resolve_hdhive_115_url_with_note_sync(
    hdhive_url: str,
    *,
    episode_hint_text: str = "",
) -> Tuple[Optional[str], str]:
    slug = _tm()._extract_hdhive_slug(hdhive_url) or str(hdhive_url or "").rstrip("/").split("/")[-1]
    inflight_key = _tm()._hdhive_unlock_inflight_key(slug, hdhive_url)
    cached_url, cached_note = _tm()._get_hdhive_recent_unlocked_result(slug)
    if cached_url:
        note = "复用近期已解锁链接"
        if cached_note:
            note = f"{note}；{cached_note}"
        return cached_url, note

    is_owner, entry = _tm()._begin_hdhive_unlock_inflight(inflight_key)
    if not is_owner:
        result = _tm()._wait_hdhive_unlock_inflight(entry)
        if result is not None:
            real, note = result
            if real:
                return real, f"复用同资源解析结果；{note or '已处理'}"
            return real, note or "同一资源解析失败"
        cached_url, cached_note = _tm()._get_hdhive_recent_unlocked_result(slug)
        if cached_url:
            note = "复用近期已解锁链接"
            if cached_note:
                note = f"{note}；{cached_note}"
            return cached_url, note
        return None, "同一资源正在解析/解锁中，请稍后重试"

    result: Tuple[Optional[str], str] = (None, "HDHive 解析失败")
    try:
        result = _tm()._resolve_hdhive_115_url_with_note_uncached_sync(
            hdhive_url,
            episode_hint_text=episode_hint_text,
        )
        return result
    except Exception as e:
        result = (None, f"HDHive 解析异常: {type(e).__name__}: {e}")
        return result
    finally:
        _tm()._finish_hdhive_unlock_inflight(inflight_key, entry, result)


async def resolve_hdhive_115_url_with_note(
    hdhive_url: str,
    *,
    episode_hint_text: str = "",
) -> Tuple[Optional[str], str]:
    to_thread = getattr(asyncio, 'to_thread', None)
    if to_thread:
        return await to_thread(
            _tm()._resolve_hdhive_115_url_with_note_sync,
            hdhive_url,
            episode_hint_text=episode_hint_text,
        )
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(
        None,
        lambda: _tm()._resolve_hdhive_115_url_with_note_sync(
            hdhive_url,
            episode_hint_text=episode_hint_text,
        ),
    )


def _get_hdhive_resolve_retry_settings(config_obj: Optional[dict] = None) -> dict:
    cfg = _tm()._get_hdhive_runtime_config(config_obj) or {}

    def _int(key: str, default: int, lo: int, hi: int) -> int:
        try:
            val = int(cfg.get(key) or default)
        except Exception:
            val = default
        return max(lo, min(hi, val))

    return {
        "enabled": _tm()._config_bool(cfg.get("hdhive_resolve_retry_enabled"), default=True),
        "delay_minutes": _int("hdhive_resolve_retry_delay_minutes",
                              _tm().HDHIVE_RESOLVE_RETRY_DEFAULT_DELAY_MINUTES, 1, 120),
        "max_attempts": _int("hdhive_resolve_retry_max_attempts",
                             _tm().HDHIVE_RESOLVE_RETRY_DEFAULT_MAX_ATTEMPTS, 1, 20),
    }


def _hdhive_resolve_is_transient(note: str) -> bool:
    text = str(note or "")
    return bool(text and _tm()._HDHIVE_RESOLVE_TRANSIENT_RE.search(text))


def _hdhive_retry_short_reason(note: str, limit: int = 90) -> str:
    text = re.sub(r"<[^>]{0,200}>", " ", str(note or ""))
    text = re.sub(r"\s+", " ", text).strip(" ；;，,")
    if len(text) > limit:
        text = text[: max(1, limit - 1)] + "…"
    return text or "未知错误"


def _load_hdhive_resolve_retry_queue() -> list:
    try:
        with open(_tm().HDHIVE_RESOLVE_RETRY_QUEUE_FILE, "r", encoding="utf-8") as f:
            raw = json.load(f)
        if isinstance(raw, list):
            return [entry for entry in raw if isinstance(entry, dict) and entry.get("hdhive_url")]
    except (OSError, ValueError, TypeError):
        pass
    return []


def _save_hdhive_resolve_retry_queue(entries: list) -> None:
    try:
        os.makedirs(_tm().CONFIG_DIR, exist_ok=True)
        tmp_path = _tm().HDHIVE_RESOLVE_RETRY_QUEUE_FILE + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(entries, f, ensure_ascii=False, indent=1)
        os.replace(tmp_path, _tm().HDHIVE_RESOLVE_RETRY_QUEUE_FILE)
    except Exception as e:
        _tm().log_message(f"[HDHive重试] 重试队列写入失败: {e}")


def _enqueue_hdhive_resolve_retry(hdhive_url: str, *, episode_hint_text: str = "",
                                  target_user_ids=None, note: str = "",
                                  settings: Optional[dict] = None) -> Optional[dict]:
    """瞬时下失败入队（按 slug 去重），返回队列条目；配置关闭时返回 None。"""
    settings = settings or _tm()._get_hdhive_resolve_retry_settings()
    if not settings.get("enabled"):
        return None
    hdhive_url = str(hdhive_url or "").strip()
    if not hdhive_url:
        return None
    slug = _tm()._extract_hdhive_slug(hdhive_url) or hdhive_url.rstrip("/").split("/")[-1]
    hint = str(episode_hint_text or "")[:_tm().HDHIVE_RESOLVE_RETRY_HINT_MAX_CHARS]
    targets = [str(uid).strip() for uid in (target_user_ids or []) if str(uid).strip()]
    now_ts = _tm().time.time()
    with _tm()._HDHIVE_RESOLVE_RETRY_LOCK:
        entries = _tm()._load_hdhive_resolve_retry_queue()
        for entry in entries:
            if str(entry.get("slug") or "") == str(slug):
                # 已有同资源在排队：合并目标与最新原因，不重复排队。
                merged = list(dict.fromkeys([*(entry.get("target_user_ids") or []), *targets]))
                entry["target_user_ids"] = merged
                entry["last_note"] = _tm()._hdhive_retry_short_reason(note)
                _tm()._save_hdhive_resolve_retry_queue(entries)
                return entry
        entry = {
            "slug": slug,
            "hdhive_url": hdhive_url,
            "episode_hint_text": hint,
            "target_user_ids": targets,
            "attempts": 0,
            "max_attempts": settings.get("max_attempts"),
            "delay_minutes": settings.get("delay_minutes"),
            "next_attempt_at": now_ts + int(settings.get("delay_minutes") or 5) * 60,
            "created_at": now_ts,
            "last_note": _tm()._hdhive_retry_short_reason(note),
        }
        entries.append(entry)
        # 上限保护：超量时丢弃最旧的条目。
        entries.sort(key=lambda item: float(item.get("created_at") or 0))
        entries = entries[-_tm().HDHIVE_RESOLVE_RETRY_MAX_ENTRIES:]
        _tm()._save_hdhive_resolve_retry_queue(entries)
    _tm().log_message(
        f"[HDHive重试] 已加入自动重试队列 slug={slug} "
        f"delay={entry.get('delay_minutes')}分钟 max={entry.get('max_attempts')} 原因={entry.get('last_note')}"
    )
    return entry


async def _notify_hdhive_retry_result(entry: dict, *, success: bool, real_url: str = "",
                                      note: str = "", attempts_done: int = 1,
                                      final_reason: str = "") -> None:
    targets = [uid for uid in (entry.get("target_user_ids") or []) if str(uid).strip()]
    if not targets or _tm().client is None:
        return
    if success:
        # 成功消息只放真实链接：若再附原始 re0.me 链接，Bot 会把两条链接
        # 各解析/转存一次，造成重复转存。
        text = (
            "【HDHive重试】\n"
            f"✅ 第 {attempts_done} 次自动重试解析成功（{_tm()._hdhive_retry_short_reason(note, 120)}）\n"
            f"真实链接：{real_url}"
        )
    else:
        text = (
            "【HDHive重试】\n"
            f"❌ 自动重试 {attempts_done} 次仍失败，已放弃\n"
            f"原因：{_tm()._hdhive_retry_short_reason(final_reason, 200)}\n"
            f"原始资源：{entry.get('hdhive_url')}"
        )
    for uid in targets:
        try:
            target_entity = await _tm().client.get_entity(_tm()._coerce_telegram_entity_target(uid))
            await _tm().client.send_message(target_entity, text)
            _tm().log_message(f"[HDHive重试] 重试结果已发送到 {uid}（success={success}）")
        except Exception as e:
            _tm().log_message(f"[HDHive重试] 发送重试结果到 {uid} 失败: {e}")


async def _process_hdhive_resolve_retries() -> None:
    if _tm().client is None:
        return
    now_ts = _tm().time.time()
    with _tm()._HDHIVE_RESOLVE_RETRY_LOCK:
        entries = _tm()._load_hdhive_resolve_retry_queue()
    due = [
        entry for entry in entries
        if float(entry.get("next_attempt_at") or 0) <= now_ts
    ]
    if not due:
        return
    changed = False
    for entry in due:
        hdhive_url = str(entry.get("hdhive_url") or "").strip()
        if not hdhive_url:
            entries.remove(entry)
            changed = True
            continue
        try:
            max_attempts = int(entry.get("max_attempts") or _tm().HDHIVE_RESOLVE_RETRY_DEFAULT_MAX_ATTEMPTS)
        except Exception:
            max_attempts = _tm().HDHIVE_RESOLVE_RETRY_DEFAULT_MAX_ATTEMPTS
        try:
            delay_minutes = int(entry.get("delay_minutes") or _tm().HDHIVE_RESOLVE_RETRY_DEFAULT_DELAY_MINUTES)
        except Exception:
            delay_minutes = _tm().HDHIVE_RESOLVE_RETRY_DEFAULT_DELAY_MINUTES
        attempts_done = int(entry.get("attempts") or 0) + 1
        _tm().log_message(
            f"[HDHive重试] 开始第 {attempts_done}/{max_attempts} 次重试 slug={entry.get('slug')}"
        )
        real_url, note = await _tm().resolve_hdhive_115_url_with_note(
            hdhive_url,
            episode_hint_text=str(entry.get("episode_hint_text") or ""),
        )
        if real_url:
            await _tm()._notify_hdhive_retry_result(
                entry, success=True, real_url=real_url, note=note, attempts_done=attempts_done,
            )
            entries.remove(entry)
            changed = True
            continue
        if _tm()._hdhive_resolve_is_transient(note):
            entry["attempts"] = attempts_done
            entry["last_note"] = _tm()._hdhive_retry_short_reason(note)
            if attempts_done >= max_attempts:
                await _tm()._notify_hdhive_retry_result(
                    entry, success=False, attempts_done=attempts_done, final_reason=note,
                )
                entries.remove(entry)
                _tm().log_message(
                    f"[HDHive重试] slug={entry.get('slug')} 重试 {attempts_done} 次仍失败，放弃"
                )
            else:
                entry["next_attempt_at"] = _tm().time.time() + delay_minutes * 60
                _tm().log_message(
                    f"[HDHive重试] slug={entry.get('slug')} 第 {attempts_done} 次仍失败，"
                    f"{delay_minutes} 分钟后再试（{entry.get('last_note')}）"
                )
            changed = True
            continue
        # 非瞬时失败（资源不存在、积分不足、授权失效等）重试无意义，直接放弃并告知。
        await _tm()._notify_hdhive_retry_result(
            entry, success=False, attempts_done=attempts_done,
            final_reason=f"非瞬时故障，不再重试：{note}",
        )
        entries.remove(entry)
        changed = True
        _tm().log_message(
            f"[HDHive重试] slug={entry.get('slug')} 非瞬时故障，移出重试队列（{_tm()._hdhive_retry_short_reason(note)}）"
        )
    if changed:
        with _tm()._HDHIVE_RESOLVE_RETRY_LOCK:
            _tm()._save_hdhive_resolve_retry_queue(entries)


async def _hdhive_resolve_retry_worker() -> None:
    _tm().log_message(
        f"[HDHive重试] 自动重试协程已启动，每 {_tm().HDHIVE_RESOLVE_RETRY_SCAN_SECONDS} 秒扫描一次队列。"
    )
    while True:
        await asyncio.sleep(_tm().HDHIVE_RESOLVE_RETRY_SCAN_SECONDS)
        try:
            await _tm()._process_hdhive_resolve_retries()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            _tm().log_message(f"[HDHive重试] 处理重试队列异常: {type(e).__name__}: {e}")


async def convert_message_hdhive_links(msg, retry_targets=None) -> Tuple[bool, str]:
    """If message contains HDHive 115 links (explicit/implicit/buttons), resolve and convert.

    Returns: (changed, new_text)
    """
    original_text = getattr(msg, 'message', None) or ""
    hits = _tm()._extract_hdhive_hits_from_message(msg)
    if not hits:
        # If text or web preview hints HDHive but regex didn't match, log for diagnostics
        hint_sources = []
        if original_text:
            hint_sources.append(original_text)
        try:
            if isinstance(getattr(msg, 'media', None), _tm().MessageMediaWebPage):
                wp = getattr(msg.media, 'webpage', None)
                wp_url = getattr(wp, 'url', None) if wp else None
                wp_display = getattr(wp, 'display_url', None) if wp else None
                if wp_url:
                    hint_sources.append(str(wp_url))
                if wp_display:
                    hint_sources.append(str(wp_display))
        except Exception:
            pass
        hint_text = " | ".join(hint_sources)
        if 'hdhive' in hint_text.lower() or 're0.me' in hint_text.lower() or '/resource/' in hint_text.lower():
            _tm().log_message(f"[HDHive] 未匹配到链接，text='{original_text[:200]}'")
        return False, original_text

    _tm().log_message(f"[HDHive] 命中 {len(hits)} 个链接，开始解析。")

    resolved_map: Dict[str, Optional[str]] = {}
    note_map: Dict[str, str] = {}
    for hit in hits:
        if hit.hdhive_url in resolved_map:
            continue
        real_url, note = await _tm().resolve_hdhive_115_url_with_note(
            hit.hdhive_url,
            episode_hint_text=original_text,
        )
        _tm().log_message(f"[HDHive] 解析结果: {hit.hdhive_url} -> {real_url or 'None'} | {note}")
        resolved_map[hit.hdhive_url] = real_url
        note_map[hit.hdhive_url] = note

    new_text = original_text
    # Replace explicit occurrences in the visible text
    for hdhive_url, real_url in resolved_map.items():
        if real_url:
            new_text = new_text.replace(hdhive_url, real_url)

    # Append a single prominent summary block, avoiding repeating URLs that already appear in message text.
    summary_lines: List[str] = []
    for hit in hits:
        note = (note_map.get(hit.hdhive_url) or '').strip() or '已处理'
        real = resolved_map.get(hit.hdhive_url)

        if real:
            # If real link is already visible in message (explicit replacement), do not repeat it.
            if real in new_text:
                summary_lines.append(f"✅ HDHive：{note}")
            else:
                summary_lines.append(f"✅ 真实链接（{note}）：{real}")
        else:
            # 瞬时故障（桥接失联/服务端 5xx/网络抖动）→ 进自动重试队列，
            # 几分钟后后台协程重新解析，成功会把真实链接发回目标并触发转存。
            retried_entry = None
            if _tm()._hdhive_resolve_is_transient(note):
                retried_entry = _tm()._enqueue_hdhive_resolve_retry(
                    hit.hdhive_url,
                    episode_hint_text=original_text,
                    target_user_ids=retry_targets,
                    note=note,
                )
            if retried_entry is not None:
                reason = _tm()._hdhive_retry_short_reason(note)
                attempt_label = (
                    f"第 {int(retried_entry.get('attempts') or 0) + 1}"
                    f"/{retried_entry.get('max_attempts')} 次"
                )
                retry_text = (
                    f"⏳ 暂时未解析（{reason}），"
                    f"{retried_entry.get('delay_minutes')} 分钟后自动重试（{attempt_label}）"
                )
                if hit.hdhive_url and hit.hdhive_url in new_text:
                    summary_lines.append(retry_text)
                else:
                    summary_lines.append(f"{retry_text}：{hit.hdhive_url}")
            # Avoid repeating the original URL if it already exists in the message text.
            elif hit.hdhive_url and hit.hdhive_url in new_text:
                summary_lines.append(f"⚠️ 未解析（{note}）")
            else:
                summary_lines.append(f"⚠️ 未解析（{note}）：{hit.hdhive_url}")

    summary_lines = list(dict.fromkeys(summary_lines))
    if summary_lines:
        new_text = (new_text + "\n\n【HDHive解析】\n" + "\n".join(summary_lines)).strip()

    return True, new_text


__all__ = [
    "_append_hdhive_relay_bridge_client_log",
    "_append_hdhive_unlock_points_note",
    "_build_hdhive_direct_url",
    "_build_hdhive_full_url",
    "_coerce_hdhive_unlock_points",
    "_enqueue_hdhive_resolve_retry",
    "_extract_hdhive_episode_marker",
    "_extract_hdhive_hits_from_message",
    "_extract_hdhive_page_title",
    "_extract_hdhive_urls_from_text",
    "_fetch_hdhive_resource_title_sync",
    "_get_hdhive_open_api_relay_config",
    "_get_hdhive_resolve_retry_settings",
    "_get_hdhive_symedia_bridge_config",
    "_get_hdhive_symedia_bridge_relay_config",
    "_hdhive_direct_share_success_note",
    "_hdhive_is_115_url",
    "_hdhive_is_hdhive_resource_url",
    "_hdhive_open_api_extract_unlock_points",
    "_hdhive_open_api_relay_request",
    "_hdhive_open_api_relay_unlock",
    "_hdhive_relay_unlock_log_fields",
    "_hdhive_resolve_is_transient",
    "_hdhive_resolve_retry_worker",
    "_hdhive_resource_url_for_slug",
    "_hdhive_retry_short_reason",
    "_hdhive_symedia_bridge_api_base",
    "_hdhive_symedia_bridge_extract_115_share_url",
    "_hdhive_symedia_bridge_login",
    "_hdhive_symedia_bridge_normalize_api_path",
    "_hdhive_symedia_bridge_relay_request",
    "_hdhive_symedia_bridge_request",
    "_hdhive_symedia_bridge_resolve_115_share_url",
    "_hdhive_symedia_bridge_response_message",
    "_hdhive_symedia_bridge_share_resolve_paths",
    "_hdhive_symedia_bridge_storage_from_cloud_type",
    "_hdhive_symedia_bridge_storage_from_url",
    "_hdhive_symedia_bridge_token_cache_key",
    "_is_generic_hdhive_title",
    "_is_hdhive_host",
    "_load_hdhive_resolve_retry_queue",
    "_normalize_115_url",
    "_normalize_hdhive_direct_share_url",
    "_normalize_hdhive_symedia_bridge_cloud_type",
    "_normalize_hdhive_symedia_bridge_relay_base_url",
    "_notify_hdhive_retry_result",
    "_pick_real_url_from_response",
    "_process_hdhive_resolve_retries",
    "_resolve_hdhive_115_url_sync",
    "_resolve_hdhive_115_url_with_note_sync",
    "_resolve_hdhive_115_url_with_note_uncached_sync",
    "_save_hdhive_resolve_retry_queue",
    "convert_message_hdhive_links",
    "resolve_hdhive_115_url_with_note",
]
