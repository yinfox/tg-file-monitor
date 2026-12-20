from __future__ import annotations

import threading
from http import cookiejar
from typing import Any, Callable, Mapping, Optional
from urllib.parse import quote

import requests
from requests.adapters import HTTPAdapter


_DEFAULT_REQUESTS_REQUEST = requests.request
_THREAD_LOCAL_HTTP = threading.local()


class _NoCookiePolicy(cookiejar.DefaultCookiePolicy):
    """池化 Session 只用于复用 TCP/TLS 连接，禁止跨请求保存/发送 Cookie。"""

    def set_ok(self, cookie, request):
        return False

    def return_ok(self, cookie, request):
        return False


def _get_pooled_http_session() -> requests.Session:
    sess = getattr(_THREAD_LOCAL_HTTP, "session", None)
    if sess is None:
        sess = requests.Session()
        adapter = HTTPAdapter(pool_connections=16, pool_maxsize=16)
        sess.mount("http://", adapter)
        sess.mount("https://", adapter)
        sess.cookies.set_policy(_NoCookiePolicy())
        _THREAD_LOCAL_HTTP.session = sess
    return sess


_DEFAULT_SCOPE_ALIASES = {
    "telegram": "telegram",
    "tg": "telegram",
    "telethon": "telegram",
    "service": "service",
    "hdhive": "service",
    "tmdb": "service",
    "hdhive_tmdb": "service",
    "downloader": "downloader",
    "download": "downloader",
    "yt": "downloader",
}

_PROXY_SCHEME_ALIASES = {
    "http": "http",
    "https": "https",
    "socks": "socks5",
    "socks5": "socks5",
    "socks5h": "socks5",
    "socks4": "socks4",
    "socks4a": "socks4",
}


def _parse_proxy_addr(addr: str, default_scheme: str) -> tuple[str, str]:
    """
    Parse optional proxy scheme prefix from address field.

    Examples:
      - "127.0.0.1" -> ("http", "127.0.0.1") for default http
      - "socks5://127.0.0.1" -> ("socks5", "127.0.0.1")
      - "http://proxy.example.com" -> ("http", "proxy.example.com")
    """
    raw = str(addr or "").strip()
    scheme = default_scheme
    if "://" in raw:
        candidate, _, host = raw.partition("://")
        mapped = _PROXY_SCHEME_ALIASES.get(str(candidate or "").strip().lower())
        if mapped:
            scheme = mapped
        raw = host.strip()
    return scheme, raw


def normalize_proxy_scope(scope: Optional[str]) -> str:
    value = str(scope or "service").strip().lower()
    return _DEFAULT_SCOPE_ALIASES.get(value, "service")


def sanitize_proxy_scope_config(scope_cfg: object) -> dict[str, str]:
    if not isinstance(scope_cfg, Mapping):
        return {}
    return {
        "addr": str(scope_cfg.get("addr") or "").strip(),
        "port": str(scope_cfg.get("port") or "").strip(),
        "username": str(scope_cfg.get("username") or "").strip(),
        "password": str(scope_cfg.get("password") or "").strip(),
    }


def extract_proxy_scope_config(
    config: Optional[dict],
    scope: Optional[str],
    *,
    allow_legacy_proxy: bool = True,
) -> dict[str, str]:
    proxy_cfg = config.get("proxy", {}) if isinstance(config, dict) else {}
    if not isinstance(proxy_cfg, Mapping):
        return {}

    normalized_scope = normalize_proxy_scope(scope)
    legacy_keys = {"addr", "port", "username", "password"}
    if allow_legacy_proxy and legacy_keys & set(proxy_cfg.keys()):
        if normalized_scope in ("telegram", "service"):
            return sanitize_proxy_scope_config(proxy_cfg)
        return {}

    return sanitize_proxy_scope_config(proxy_cfg.get(normalized_scope))


def build_proxy_url_from_scope_config(scope_cfg: Mapping[str, str]) -> Optional[str]:
    scheme, addr = _parse_proxy_addr(scope_cfg.get("addr") or "", "http")
    port = str(scope_cfg.get("port") or "").strip()
    if not addr or not port:
        return None

    username = str(scope_cfg.get("username") or "").strip()
    password = str(scope_cfg.get("password") or "").strip()
    auth = ""
    if username:
        auth = quote(username, safe="")
        if password:
            auth += ":" + quote(password, safe="")
        auth += "@"
    return f"{scheme}://{auth}{addr}:{port}"


def build_requests_proxies_from_scope_config(scope_cfg: Mapping[str, str]) -> Optional[dict[str, str]]:
    proxy_url = build_proxy_url_from_scope_config(scope_cfg)
    if not proxy_url:
        return None
    return {
        "http": proxy_url,
        "https": proxy_url,
    }


def build_telethon_proxy_from_scope_config(scope_cfg: Mapping[str, str]) -> Optional[tuple]:
    protocol, addr = _parse_proxy_addr(scope_cfg.get("addr") or "", "socks5")
    port = str(scope_cfg.get("port") or "").strip()
    if not addr or not port:
        return None
    # Telethon only accepts socks5/socks4/http proxy kinds.
    if protocol not in {"socks5", "socks4", "http"}:
        protocol = "http"
    try:
        return (
            protocol,
            addr,
            int(port),
            True,
            scope_cfg.get("username") or None,
            scope_cfg.get("password") or None,
        )
    except Exception:
        return None


def requests_request(
    method: str,
    url: str,
    *,
    config: Optional[dict] = None,
    proxy_scope: Optional[str] = None,
    session: Any = None,
    proxies_resolver: Optional[Callable[[Optional[dict], Optional[str]], Optional[dict]]] = None,
    load_config_fn: Optional[Callable[[], dict]] = None,
    **kwargs,
):
    if proxy_scope and "proxies" not in kwargs:
        if proxies_resolver is not None:
            proxies = proxies_resolver(config, proxy_scope)
        else:
            cfg = config if isinstance(config, dict) else (load_config_fn() if load_config_fn is not None else {})
            scope_cfg = extract_proxy_scope_config(cfg, proxy_scope, allow_legacy_proxy=True)
            proxies = build_requests_proxies_from_scope_config(scope_cfg)
        if proxies:
            kwargs["proxies"] = proxies
    if session is not None:
        http = session
    elif requests.request is _DEFAULT_REQUESTS_REQUEST:
        # 线程本地 Keep-Alive 连接池：避免每次 TMDB/Emby 请求都重新握手 TLS。
        # requests.request 被单测 patch 时仍走 patched 函数。
        http = _get_pooled_http_session()
    else:
        http = requests
    return http.request(method, url, **kwargs)


def requests_get(url: str, **kwargs):
    return requests_request("GET", url, **kwargs)


def requests_post(url: str, **kwargs):
    return requests_request("POST", url, **kwargs)

