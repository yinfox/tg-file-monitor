"""Play proxy HTTP reverse-proxy server, request handler, local range streaming, and log reader.

Extracted from ``app/play_proxy.py`` while preserving full symbol compatibility via
re-exports in ``app/play_proxy.py``.
"""

from __future__ import annotations

import hmac
import json
import os
import re
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, urlsplit

_MAX_PROXY_REQUEST_BODY_BYTES = 64 * 1024 * 1024
_BLOCKED_CLIENT_LOG_INTERVAL = 60.0
_blocked_client_log_lock = threading.Lock()
_blocked_client_log_last: dict[tuple[str, str], float] = {}


def _should_log_blocked_client(rule: str, client_ip: str) -> bool:
    import time as _time
    now = _time.monotonic()
    key = (rule, client_ip or "")
    with _blocked_client_log_lock:
        last = _blocked_client_log_last.get(key)
        if last is not None and (now - last) < _BLOCKED_CLIENT_LOG_INTERVAL:
            return False
        if len(_blocked_client_log_last) >= 512:
            cutoff = now - _BLOCKED_CLIENT_LOG_INTERVAL
            stale = [k for k, v in _blocked_client_log_last.items() if v < cutoff]
            for k in stale:
                _blocked_client_log_last.pop(k, None)
            if len(_blocked_client_log_last) >= 512:
                _blocked_client_log_last.clear()
        _blocked_client_log_last[key] = now
        return True


class _RequestBodyError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status
        self.message = message


def _pp():
    mod = sys.modules.get("app.play_proxy")
    if mod is None:
        import app.play_proxy as mod
    return mod


_MIME_BY_EXT = {
    ".mkv": "video/x-matroska", ".mp4": "video/mp4", ".m2ts": "video/mp2t",
    ".ts": "video/mp2t", ".avi": "video/x-msvideo", ".mov": "video/quicktime",
    ".wmv": "video/x-ms-wmv", ".flv": "video/x-flv", ".rmvb": "application/vnd.rn-realmedia-vbr",
    ".mp3": "audio/mpeg", ".flac": "audio/flac", ".m4a": "audio/mp4", ".wav": "audio/x-wav",
}


def _stream_file_result(path: str, range_header: str = "", head_only: bool = False):
    """构造本地文件流式响应（支持 Range，播放器可拖进度条）。"""
    size = os.path.getsize(path)
    start, end = 0, size - 1
    status = 200
    if range_header:
        m = re.match(r"bytes=(\d*)-(\d*)", range_header.strip())
        if m and (m.group(1) or m.group(2)):
            if m.group(1):
                start = int(m.group(1))
                if m.group(2):
                    end = min(int(m.group(2)), size - 1)
                elif start < size:
                    end = size - 1
            else:
                # bytes=-N 后缀范围
                length = int(m.group(2))
                start = max(0, size - length)
                end = size - 1
            if start > end or start >= size:
                return {"type": "stream_file", "status": 416, "headers": [("Content-Range", f"bytes */{size}")], "path": None}
            status = 206
    ext = os.path.splitext(path)[1].lower()
    headers = [
        ("Content-Type", _pp()._MIME_BY_EXT.get(ext, "application/octet-stream")),
        ("Accept-Ranges", "bytes"),
        ("Content-Length", str(end - start + 1)),
    ]
    if status == 206:
        headers.append(("Content-Range", f"bytes {start}-{end}/{size}"))
    return {"type": "stream_file", "status": status, "headers": headers,
            "path": path, "start": start, "end": end, "head_only": head_only}


class _BufferedResponse:
    """轻量内存响应包装（兼容 requests.Response 的 iter_content / close / content）。"""

    def __init__(self, body: bytes):
        self.content = body

    def iter_content(self, chunk_size=65536):
        size = max(1, int(chunk_size or 65536))
        data = self.content
        for i in range(0, len(data), size):
            yield data[i:i + size]

    def close(self):
        pass


def handle_emby_request(manager: "PlayProxyManager", server_conf: dict, method: str,
                        full_path: str, headers, body=None, head_only: bool = False,
                        public_base: str = "", client_ip: str = ""):
    """拦截/反代核心（端口代理与 Flask 挂载路由共用）。

    public_base: 外部访问该入口的完整前缀（如 https://example.com/playproxy/emby），
    用于重写上游返回的 Location；端口代理模式下可传 ""。
    client_ip: 客户端来源 IP（可选），用于访问记录。

    Returns:
        {"type": "redirect", "url": ...} 命中播放路径且解析出直链
        {"type": "proxy", "status": int, "headers": [(k, v)...], "response": requests.Response}
        {"type": "error", "status": int, "message": str}
    """
    parsed_req = urlsplit(full_path)
    parsed_query = None

    def _get_query():
        nonlocal parsed_query
        if parsed_query is None:
            try:
                parsed_query = parse_qs(parsed_req.query)
            except Exception:
                parsed_query = {}
        return parsed_query

    def _get_ua() -> str:
        try:
            return headers.get("User-Agent") or headers.get("user-agent") or ""
        except AttributeError:
            return dict(headers).get("User-Agent", "")

    if server_conf.get("token"):
        query = _get_query()
        provided_token = str((query.get("token") or [""])[0])
        if not hmac.compare_digest(provided_token, str(server_conf["token"])):
            return {"type": "error", "status": 403, "message": "invalid token"}

    path = parsed_req.path
    match = None if str(method or "").upper() == "OPTIONS" else _pp()._PLAY_PATH_RE.match(path)

    _resolve_meta: dict = {}  # resolve_play_url 回填的出链账号等附加信息

    def _record_access(action: str, account: str = ""):
        """记录一次播放访问（谁/哪个入口/放了什么/怎么出的流/走哪个账号）。"""
        try:
            token = _pp()._extract_emby_token(full_path, headers)
            ua = _get_ua()
            host = str(server_conf.get("host") or "").rstrip("/")
            item_id = match.group("item") if match else ""
            admin_key = str(server_conf.get("api_key") or "")
            device_id = _pp()._extract_emby_device_id(full_path, headers)
            user = _pp()._resolve_emby_user_name(host, token) if token else ""
            if not user:
                # 兜底：按正在播放的 item / 设备 ID 从 Emby 会话反推用户
                user = _pp()._resolve_user_by_session(host, admin_key, item_id, device_id)
            if token and not user:
                _pp().logger.info("[PlayProxy] 入口「%s」令牌反查用户失败（item=%s），已尝试会话兜底",
                            server_conf.get("name"), item_id)
            item_name = _pp()._resolve_emby_item_name(host, admin_key, item_id)
            manager.access_log.record(
                str(server_conf.get("name") or ""), token, user, ua,
                client_ip, item_id, item_name, action, account)
        except Exception as exc:
            _pp().logger.debug("[PlayProxy] 访问记录失败: %s", exc)

    _mgr_cfg = getattr(manager, "config", None) or {}
    _blocked_clients_cfg = _mgr_cfg.get("blocked_clients") if isinstance(_mgr_cfg, dict) else ""
    if _blocked_clients_cfg:
        _matched_client = _pp()._match_blocked_client(_blocked_clients_cfg, full_path, headers)
        if _matched_client:
            if match:
                _pp().logger.warning(
                    "[PlayProxy] 客户端拦截(播放): rule=%s ua=%s ip=%s path=%s",
                    _matched_client, _get_ua() or "-", client_ip or "-", path,
                )
                manager._run_async(_record_access, "客户端拦截", f"禁用:{_matched_client}")
            elif _should_log_blocked_client(_matched_client, client_ip):
                _pp().logger.warning(
                    "[PlayProxy] 客户端拦截: rule=%s ua=%s ip=%s method=%s path=%s",
                    _matched_client, _get_ua() or "-", client_ip or "-", method, path,
                )
            return {
                "type": "error",
                "status": 403,
                "message": f"client blocked by playback proxy: {_matched_client}",
            }

    if match and server_conf.get("switch", True):
        try:
            ua = _get_ua()
            # 多版本选择：Emby 播放请求带 MediaSourceId 指定版本，必须透传解析，
            # 否则 item 下多个版本（如 115/光鸭）永远命中第一个源
            media_source_id = ""
            for k, v in _get_query().items():
                if k.lower() == "mediasourceid" and v:
                    media_source_id = v[0]
                    break
            _pp().logger.info("[PlayProxy] 播放拦截: item=%s msid=%s query=%s",
                        match.group("item"), media_source_id or "-",
                        parsed_req.query[:300])
            url = manager.resolve_play_url(server_conf, match.group("item"), user_agent=ua,
                                           meta=_resolve_meta, media_source_id=media_source_id,
                                           client_ip=client_ip)
        except Exception as exc:
            _pp().logger.warning("[PlayProxy] 解析播放地址异常: %s", exc, exc_info=True)
            url = None
        if url:
            account = str(_resolve_meta.get("account") or "")
            device_id = _pp()._extract_emby_device_id(full_path, headers)
            manager.register_active_play(device_id, match.group("item"), account,
                                         str(server_conf.get("name") or ""),
                                         client_ip=client_ip)
            _pp().logger.info("[PlayProxy] 302 直链: %s %s -> %s", method, path, url)
            # 访问记录与高频异常检测均非起播关键路径，异步执行，避免阻塞 302
            manager._run_async(_record_access, "302直链", account)
            if client_ip:
                manager._run_async(manager._check_client_burst, client_ip, match.group("item"),
                                   str(server_conf.get("name") or ""))
            return {"type": "redirect", "url": url}
        if _resolve_meta.get("remote_blocked"):
            # 异地风控拦截：禁止回退主号 302，同时也不落回 Emby 反代以免挤占服务器上行带宽
            _pp().logger.warning("[PlayProxy] 异地风控拦截（不回退主号/反代）: ip=%s item=%s",
                           client_ip or "-", match.group("item"))
            manager._run_async(_record_access, "异地拦截", str(_resolve_meta.get("account") or ""))
            return {
                "type": "error",
                "status": 503,
                "message": "115 playback sub-accounts busy or cooling down; primary fallback blocked for remote IP",
            }
        # relay 代拉流：内网 HTTP 源（AList 等）由服务端拉取转发，播放器始终直连本代理
        try:
            relay_url = manager.resolve_play_relay(server_conf, match.group("item"), media_source_id)
        except Exception as exc:
            _pp().logger.warning("[PlayProxy] relay 检查异常: %s", exc)
            relay_url = None
        if relay_url:
            relay_headers = {"Range": (headers.get("Range") or "") if hasattr(headers, "get") else ""}
            relay_headers = {k: v for k, v in relay_headers.items() if v}
            manager._run_async(_record_access, "relay代拉")
            try:
                r = _pp()._http_request(method, relay_url, headers=relay_headers, stream=True,
                                  timeout=60, allow_redirects=True)
            except Exception as exc:
                _pp().logger.warning("[PlayProxy] relay 拉流失败 %s: %s", relay_url, exc)
                return {"type": "error", "status": 502, "message": f"relay upstream error: {exc}"}
            out = [(k, v) for k, v in r.headers.items() if k.lower() not in _pp()._HOP_BY_HOP_HEADERS]
            if head_only:
                r.close()
                return {"type": "proxy", "status": r.status_code, "headers": out, "response": None}
            return {"type": "proxy", "status": r.status_code, "headers": out, "response": r}
        # 本地回源兜底：123/光鸭等无法 API 出链的云盘，文件在挂载路径时直接流式播放
        try:
            local = manager.resolve_play_local_file(server_conf, match.group("item"), media_source_id)
        except Exception as exc:
            _pp().logger.warning("[PlayProxy] 本地回源检查异常: %s", exc)
            local = None
        if local:
            _pp().logger.info("[PlayProxy] 本地回源流式播放: %s", local)
            manager._run_async(_record_access, "本地回源")
            return _pp()._stream_file_result(
                local,                 (headers.get("Range") or headers.get("range") or "") if hasattr(headers, "get") else "",
                head_only)

    if match:
        # 播放路径但未被拦截（开关关/解析失败回退），记为透传
        manager._run_async(_record_access, "透传反代")

    host = str(server_conf.get("host") or "").rstrip("/")
    if not host:
        return {"type": "error", "status": 502, "message": "upstream host not configured"}

    fwd_headers = {
        k: v for k, v in (headers.items() if hasattr(headers, "items") else headers)
        if k.lower() not in _pp()._HOP_BY_HOP_HEADERS
    }
    # Host 改为上游地址，避免 Emby 基于前置反代的内网 Host 生成错误的绝对链接
    fwd_headers["Host"] = _pp()._extract_host_netloc(host)
    # 强制上游不压缩：requests 流式读取会自动解压，透传 Content-Encoding/Content-Length
    # 会导致浏览器二次解压/长度不符，JS 损坏
    fwd_headers["Accept-Encoding"] = "identity"
    try:
        resp = _pp()._http_request(
            method, host + full_path,
            data=body if method in ("POST", "PUT", "PATCH") else None,
            headers=fwd_headers,
            stream=True,
            timeout=60,
            allow_redirects=False,
        )
    except Exception as exc:
        _pp().logger.warning("[PlayProxy] 反代失败 %s %s: %s", method, full_path, exc)
        return {"type": "error", "status": 502, "message": f"upstream error: {exc}"}

    out_headers = [
        (k, v) for k, v in resp.headers.items()
        if k.lower() not in _pp()._HOP_BY_HOP_HEADERS
    ]
    # 上游若仍返回压缩内容，requests 已解压，必须丢弃编码与长度头
    if any(k.lower() == "content-encoding" for k, _ in out_headers):
        out_headers = [
            (k, v) for k, v in out_headers
            if k.lower() not in ("content-encoding", "content-length")
        ]
    out_headers = [
        (k, _pp()._rewrite_location(v, host, public_base) if k.lower() == "location" else v)
        for k, v in out_headers
    ]
    out_headers = _pp()._apply_emby_image_cache_headers(method, full_path, resp.status_code, out_headers)
    if head_only:
        resp.close()
        return {"type": "proxy", "status": resp.status_code, "headers": out_headers, "response": None}
    # 拦截 /Items/{id}/PlaybackInfo 的轻量 JSON 响应：
    # 同步预填 _item_path_cache，并在真实点播请求时零阻塞触发后台云盘预热
    if (
        not match
        and server_conf.get("switch", True)
        and resp.status_code == 200
        and callable(getattr(manager, "schedule_playback_info_prewarm", None))
    ):
        pb_match = _pp()._PLAYBACK_INFO_PATH_RE.match(path)
        if pb_match:
            ctype = str(resp.headers.get("Content-Type") or resp.headers.get("content-type") or "").lower()
            clen_raw = resp.headers.get("Content-Length") or resp.headers.get("content-length") or ""
            try:
                clen = int(clen_raw) if clen_raw else 0
            except (TypeError, ValueError):
                clen = 0
            if "json" in ctype and clen <= _pp()._PLAYBACK_INFO_MAX_BYTES:
                try:
                    raw_body = resp.content
                except Exception:
                    raw_body = None
                if isinstance(raw_body, (bytes, bytearray)):
                    raw_bytes = bytes(raw_body)
                    resp.close()
                    pb_ms_id = ""
                    is_playback = True
                    for k, v in _get_query().items():
                        kl = k.lower()
                        if kl == "mediasourceid" and v:
                            pb_ms_id = v[0]
                        elif kl == "isplayback" and v:
                            is_playback = str(v[0]).strip().lower() not in ("false", "0", "no")
                    try:
                        manager.schedule_playback_info_prewarm(
                            server_conf,
                            pb_match.group("item"),
                            raw_bytes,
                            user_agent=_get_ua(),
                            client_ip=client_ip,
                            media_source_id=pb_ms_id,
                            is_playback=is_playback,
                        )
                    except Exception as exc:
                        _pp().logger.debug("[PlayProxy] PlaybackInfo 预热触发异常: %s", exc)
                    out_headers = [
                        (k, v) for k, v in out_headers if k.lower() != "content-length"
                    ]
                    out_headers.append(("Content-Length", str(len(raw_bytes))))
                    return {
                        "type": "proxy",
                        "status": resp.status_code,
                        "headers": out_headers,
                        "response": _BufferedResponse(raw_bytes),
                    }
    return {"type": "proxy", "status": resp.status_code, "headers": out_headers, "response": resp}


class _PlayProxyHTTPServer(ThreadingHTTPServer):
    """高并发 Emby 代理 HTTP 服务：将默认 listen backlog 从 5 提升至 256，
    避免外网/反代（HTTP/2 多路复用）并发拉取几十张海报时触发内核 SYN 丢包与 1s/3s/7s 退避卡顿。"""

    request_queue_size = 256
    allow_reuse_address = True
    daemon_threads = True


class _EmbyProxyRequestHandler(BaseHTTPRequestHandler):
    """反代 Emby；命中播放路径时尝试 302 到网盘直链。"""

    proxy_manager: PlayProxyManager = None
    server_conf: dict = {}
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        _pp().logger.debug("[PlayProxy] " + fmt, *args)

    def _serve_stream_file(self, result):
        try:
            self.send_response(result["status"])
            for key, value in result["headers"]:
                self.send_header(key, value)
            self.end_headers()
            path = result.get("path")
            if not path or result.get("head_only"):
                return
            start = result.get("start") or 0
            end = result.get("end")
            if end is None:
                return
            with open(path, "rb") as f:
                f.seek(start)
                remaining = end - start + 1
                while remaining > 0:
                    chunk = f.read(min(_pp()._STREAM_CHUNK_SIZE, remaining))
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    remaining -= len(chunk)
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as exc:
            _pp().logger.warning("[PlayProxy] 本地回源推流失败: %s", exc)

    def do_GET(self):
        self._handle()

    def do_HEAD(self):
        self._handle(head_only=True)

    def do_POST(self):
        self._handle()

    def do_PUT(self):
        self._handle()

    def do_DELETE(self):
        self._handle()

    def do_PATCH(self):
        self._handle()

    def do_OPTIONS(self):
        self._handle()

    def _read_body(self):
        raw_length = str(self.headers.get("Content-Length") or "").strip()
        if not raw_length:
            return None
        try:
            length = int(raw_length)
        except (TypeError, ValueError):
            raise _RequestBodyError(400, "invalid Content-Length")
        if length < 0:
            raise _RequestBodyError(400, "invalid Content-Length")
        if length > _MAX_PROXY_REQUEST_BODY_BYTES:
            raise _RequestBodyError(413, "request body too large")
        if length == 0:
            return None
        return self.rfile.read(length)

    def _handle(self, head_only: bool = False):
        try:
            body = self._read_body()
        except _RequestBodyError as exc:
            self.close_connection = True
            try:
                self.send_error(exc.status, exc.message)
            except Exception:
                pass
            return
        host_header = self.headers.get("Host") or ""
        public_base = f"http://{host_header}" if host_header else ""
        # 前置反代（Lucky/nginx）会带 X-Forwarded-For / X-Real-IP，优先取真实客户端 IP
        xff = (self.headers.get("X-Forwarded-For") or "").split(",")[0].strip()
        real_ip = (self.headers.get("X-Real-IP") or "").strip()
        client_ip = xff or real_ip or (self.client_address[0] if self.client_address else "")
        result = _pp().handle_emby_request(
            self.proxy_manager, self.server_conf, self.command, self.path,
            self.headers, body=body, head_only=head_only,
            public_base=public_base,
            client_ip=client_ip,
        )
        if result["type"] == "redirect":
            self.close_connection = True
            self.send_response(302)
            self.send_header("Location", result["url"])
            self.send_header("Content-Length", "0")
            self.send_header("Connection", "close")
            self.end_headers()
            return
        if result["type"] == "stream_file":
            self._serve_stream_file(result)
            return
        if result["type"] == "error":
            self.close_connection = True
            try:
                self.send_error(result["status"], result["message"])
            except Exception:
                pass
            return

        status = int(result["status"])
        no_body = head_only or status in (204, 304) or (100 <= status < 200)
        has_length = any(k.lower() == "content-length" for k, _ in result["headers"])
        has_date = any(k.lower() == "date" for k, _ in result["headers"])

        # 避免 send_response 额外附加重复的 Server/Date 头；仅上游缺失 Date 时补发
        self.send_response_only(status)
        if not has_date:
            self.send_header("Date", self.date_time_string())
        for key, value in result["headers"]:
            self.send_header(key, value)
        # 无 Content-Length 且含响应体时必须真正关闭 TCP 连接（close_connection=True），
        # 否则前置反代（Lucky/Nginx）会苦等 EOF 导致几十秒挂起；304/204/HEAD 保持 Keep-Alive 复用。
        if not has_length and not no_body:
            self.close_connection = True
            self.send_header("Connection", "close")
        self.end_headers()
        resp = result.get("response")
        if no_body or resp is None:
            if resp is not None:
                try:
                    resp.close()
                except Exception:
                    pass
            return
        try:
            for chunk in resp.iter_content(chunk_size=_pp()._STREAM_CHUNK_SIZE):
                if chunk:
                    self.wfile.write(chunk)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True
        finally:
            resp.close()


def read_recent_logs(lines: int = 200, max_bytes: int = 2 * 1024 * 1024, include_debug: bool = False) -> list:
    """读取播放代理日志最后 N 行（新→旧）。

    - 尾部读取：只从文件末尾最多读 max_bytes，不把整个日志文件载入内存
    - include_debug=False 时过滤 [DEBUG] 行（历史 DEBUG 级别写入的存量日志）
    """
    try:
        lines = max(1, min(int(lines), 1000))
    except Exception:
        lines = 200
    try:
        max_bytes = max(64 * 1024, int(max_bytes))
    except Exception:
        max_bytes = 2 * 1024 * 1024
    try:
        size = os.path.getsize(_pp().PLAY_PROXY_LOG_FILE)
        start = max(0, size - max_bytes)
        with open(_pp().PLAY_PROXY_LOG_FILE, "rb") as f:
            if start > 0:
                f.seek(start)
                f.readline()  # 丢弃半截首行
            raw = f.read()
        rows = raw.decode("utf-8", errors="replace").splitlines()
        if not include_debug:
            rows = [r for r in rows if "[DEBUG]" not in r]
        return rows[-lines:][::-1]
    except FileNotFoundError:
        return []
    except Exception as exc:
        return [f"读取日志失败: {exc}"]


def log_file_cache_key(max_lines: int = 200, max_bytes: int = 2 * 1024 * 1024, include_debug: bool = False) -> str:
    """日志页增量刷新用的高精度缓存键（mtime_ns + size + ino + 参数）。"""
    try:
        st = os.stat(_pp().PLAY_PROXY_LOG_FILE)
        return f"{st.st_mtime_ns}:{st.st_size}:{st.st_ino}:{max_lines}:{max_bytes}:{int(bool(include_debug))}"
    except Exception:
        return f"missing:{max_lines}:{max_bytes}:{int(bool(include_debug))}"

__all__ = [
    "_EmbyProxyRequestHandler",
    "_MIME_BY_EXT",
    "_PlayProxyHTTPServer",
    "_stream_file_result",
    "handle_emby_request",
    "log_file_cache_key",
    "read_recent_logs",
]
