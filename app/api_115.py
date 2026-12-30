"""完整的115 API 客户端（从主工程复制）"""
import requests
from requests.adapters import HTTPAdapter
import json
import time
import os
import re
import hashlib
import logging
import tempfile
import threading
import fcntl
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeoutError
from typing import Optional, Dict, Any, Iterable
from urllib.parse import parse_qs, unquote, urlparse

logger = logging.getLogger(__name__)

# 导入p115client用于文件复制
try:
    from p115client import P115Client
    from p115client.util import share_extract_payload
    P115CLIENT_AVAILABLE = True
    P115CLIENT_IMPORT_ERROR = ""
except Exception as e:
    P115CLIENT_AVAILABLE = False
    P115CLIENT_IMPORT_ERROR = str(e)
    P115Client = None
    share_extract_payload = None
    print(f"[警告] p115client不可用，文件复制功能不可用: {e}")


_P115_OPERATION_LOCK = threading.Lock()
_P115_OPERATION_LOCK_FILE = os.environ.get("P115_OPERATION_LOCK_FILE", "/tmp/tg-file-monitor-115.lock")
_P115_OPERATION_LOCK_WAIT_SECONDS = max(1, int(os.environ.get("P115_OPERATION_LOCK_WAIT_SECONDS", "120") or "120"))
_P115_API_CALL_TIMEOUT_SECONDS = max(5, int(os.environ.get("P115_API_CALL_TIMEOUT_SECONDS", "30") or "30"))
_P115_SHARE_API_CALL_TIMEOUT_SECONDS = max(10, int(os.environ.get("P115_SHARE_API_CALL_TIMEOUT_SECONDS", "30") or "30"))
_P115_SHARE_SNAP_MAX_ATTEMPTS = max(1, min(4, int(os.environ.get("P115_SHARE_SNAP_MAX_ATTEMPTS", "3") or "3")))
_P115_SHARE_SNAP_RETRY_DELAY_SECONDS = max(0.0, float(os.environ.get("P115_SHARE_SNAP_RETRY_DELAY_SECONDS", "2") or "2"))
_P115_SHARE_USE_OPERATION_LOCK = os.environ.get("P115_SHARE_USE_OPERATION_LOCK", "").lower() in ("1", "true", "yes", "on")
_P115_UPLOAD_INIT_RESTRICTED = "UPLOAD_INIT_RESTRICTED"
_P115_DEFAULT_APP_VERSION = "36.2.28"
# 115 对 fs_files（读目录）接口风控后返回 HTTP 405；冷却期内应避免继续调用，
# 否则持续刷会加重风控。该常量控制每次命中 405 后的退避时长（秒）。
_P115_FS_FILES_405_COOLDOWN_SECONDS = max(
    1.0,
    float(os.environ.get("P115_FS_FILES_405_COOLDOWN_SECONDS", "600") or "600"),
)
_P115_FOLDER_CONFIRM_ATTEMPTS = max(1, int(os.environ.get("P115_FOLDER_CONFIRM_ATTEMPTS", "5") or "5"))
_P115_FOLDER_CONFIRM_DELAY_SECONDS = max(
    0.0,
    float(os.environ.get("P115_FOLDER_CONFIRM_DELAY_SECONDS", "0.5") or "0.5"),
)


class P115UploadInitRestricted(RuntimeError):
    """Raised when upload credentials work but initupload is rejected by 115 upstream."""

    error_code = _P115_UPLOAD_INIT_RESTRICTED


def _create_p115_client(cookie: str):
    if not P115CLIENT_AVAILABLE:
        raise RuntimeError(P115CLIENT_IMPORT_ERROR or "p115client is not available")
    try:
        return P115Client(cookie, check_for_relogin=False)
    except TypeError as e:
        if "check_for_relogin" not in str(e):
            raise
        return P115Client(cookie)


def _p115_looks_like_timeout(exc: Exception) -> bool:
    text = f"{type(exc).__name__}: {exc}".lower()
    return isinstance(exc, (TimeoutError, FuturesTimeoutError)) or "timeout" in text or "timed out" in text


def _p115_looks_like_transient_network(exc: Exception) -> bool:
    """超时或连接层抖动（connection reset/aborted 等），值得自动重试；
    业务失败（提取码错误、权限不足等）不在此列。"""
    if _p115_looks_like_timeout(exc):
        return True
    text = f"{type(exc).__name__}: {exc}".lower()
    return any(token in text for token in (
        "connectionerror", "connection aborted", "connection reset",
        "connection refused", "connecttimeout", "readtimeout",
    ))


class P115ShareSnapReadTimeout(TimeoutError):
    """share_snap 读取多次重试后仍超时；附带 attempts 供上层提示。"""

    def __init__(self, original: Exception, attempts: int):
        super().__init__(str(original))
        self.original = original
        self.attempts = attempts


def _p115_looks_like_http_status(exc: Exception, status_code: int) -> bool:
    code = getattr(exc, "code", None) or getattr(exc, "status", None) or getattr(exc, "status_code", None)
    if code is None:
        response = getattr(exc, "response", None)
        code = getattr(response, "status_code", None)
    try:
        if int(code) == int(status_code):
            return True
    except Exception:
        pass
    text = f"{type(exc).__name__}: {exc}".lower()
    return (
        f"http error {status_code}" in text
        or f"http {status_code}" in text
        or f"status code {status_code}" in text
        or f"{status_code} client error" in text
    )


def _p115_looks_like_relogin_required(exc: Exception) -> bool:
    text = f"{type(exc).__name__}: {exc}".lower()
    return (
        _p115_looks_like_http_status(exc, 405)
        or "请重新登录" in text
        or "重新登陆" in text
        or ("login" in text and "expired" in text)
    )


def _p115_response_failure(resp: Dict[str, Any]) -> tuple[bool, Any, str]:
    """Return explicit upstream failure state without treating empty data as success."""
    if not isinstance(resp, dict):
        return True, None, "115 接口返回格式异常"

    data = resp.get("data") if isinstance(resp.get("data"), dict) else None
    states = [resp.get("state")]
    if data is not None:
        states.append(data.get("state"))
    failed = False
    for state in states:
        if state is False:
            failed = True
        elif state is not None and isinstance(state, (str, int)) and not isinstance(state, bool):
            failed = failed or str(state).strip().lower() in ("false", "0", "fail", "failed")

    error_code = None
    for candidate in (resp, data):
        if not isinstance(candidate, dict):
            continue
        for key in ("errno", "errNo", "errcode", "err_code", "errorcode"):
            value = candidate.get(key)
            if value in (None, "", 0, "0"):
                continue
            failed = True
            error_code = value
            break
        if error_code is not None:
            break

    message = ""
    if failed:
        for candidate in (resp, resp.get("data")):
            if not isinstance(candidate, dict):
                continue
            for key in ("error", "error_msg", "message", "msg", "err_msg", "statusmsg"):
                value = candidate.get(key)
                if value:
                    message = str(value)
                    break
            if message:
                break
    return failed, error_code, message


def _is_405_rate_limit(failure) -> bool:
    """True when an fs_files failure looks like 115's HTTP 405 rate-limit."""
    code = getattr(failure, "code", None)
    if code == 405:
        return True
    text = str(failure or "")
    return "405" in text and ("Method Not Allowed" in text or "HTTP Error 405" in text)


class _P115SerializedOperation:
    def __init__(self, name: str, wait_seconds: int = None):
        self.name = str(name or "p115_operation")
        self.wait_seconds = max(1, int(wait_seconds or _P115_OPERATION_LOCK_WAIT_SECONDS))
        self.lock_file = None

    def __enter__(self):
        deadline = time.monotonic() + self.wait_seconds
        while True:
            if _P115_OPERATION_LOCK.acquire(blocking=False):
                break
            if time.monotonic() >= deadline:
                raise TimeoutError(f"等待 115 操作队列超时：{self.name}")
            time.sleep(0.2)

        try:
            os.makedirs(os.path.dirname(_P115_OPERATION_LOCK_FILE) or "/tmp", exist_ok=True)
            self.lock_file = open(_P115_OPERATION_LOCK_FILE, "a+")
            while True:
                try:
                    fcntl.flock(self.lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"等待跨进程 115 操作队列超时：{self.name}")
                    time.sleep(0.2)
        except Exception:
            _P115_OPERATION_LOCK.release()
            if self.lock_file:
                try:
                    self.lock_file.close()
                except Exception:
                    pass
                self.lock_file = None
            raise
        return self

    def __exit__(self, exc_type, exc, tb):
        if self.lock_file:
            try:
                fcntl.flock(self.lock_file.fileno(), fcntl.LOCK_UN)
            except Exception:
                pass
            try:
                self.lock_file.close()
            except Exception:
                pass
            self.lock_file = None
        _P115_OPERATION_LOCK.release()
        return False

_SIGN_CHECK_RANGE_RE = re.compile(r"(\d+)-(\d+)")


def _parse_sign_check_range(sign_check: str) -> tuple[int, int]:
    match = _SIGN_CHECK_RANGE_RE.search(str(sign_check or "").strip())
    if not match:
        raise ValueError(f"无法解析 sign_check: {sign_check}")
    start = int(match.group(1))
    end = int(match.group(2))
    if end < start:
        raise ValueError(f"非法字节范围: {sign_check}")
    return start, end


class Client115:
    """115网盘API客户端"""

    def _make_requests_session(self):
        session = requests.Session()
        adapter = HTTPAdapter(pool_connections=16, pool_maxsize=32)
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
        })
        if self.cookie:
            session.headers.update({
                'Cookie': self.cookie
            })
        return session

    def _reset_requests_session(self):
        lock = getattr(self, '_session_lock', None)
        if lock is not None:
            with lock:
                old_session = getattr(self, 'session', None)
                self.session = self._make_requests_session()
        else:
            old_session = getattr(self, 'session', None)
            self.session = self._make_requests_session()
        close = getattr(old_session, 'close', None)
        if callable(close):
            try:
                close()
            except Exception:
                pass
    
    def __init__(self, cookie: str = None):
        """
        初始化客户端
        
        Args:
            cookie: 115网盘的Cookie字符串
        """
        self.base_url = 'https://api.115.com'
        self.cookie = cookie
        self._session_lock = threading.Lock()
        self.session = self._make_requests_session()
        
        # 初始化p115client用于文件复制
        self.p115_client = None
        self.p115_client_init_error = ""
        if not P115CLIENT_AVAILABLE:
            self.p115_client_init_error = P115CLIENT_IMPORT_ERROR or "p115client 不可用"
        if P115CLIENT_AVAILABLE and cookie:
            try:
                self.p115_client = _create_p115_client(cookie)
            except Exception as e:
                self.p115_client_init_error = str(e)
                logger.warning("[P115Client] 初始化失败: %s", e, exc_info=True)
            else:
                logger.info("[P115Client] 初始化成功，文件复制功能已启用")
        # fs_files（读目录）接口被 115 风控后进入冷却；冷却期内避免再调用，
        # 否则持续刷会延长风控。monotonic 时间戳，0 表示未风控。
        self._fs_files_405_until = 0.0
        # 115 上传凭证（user_id, user_key）内存缓存（30 分钟），避免每次跨号秒传重复打 upload_key
        self._upload_cred_lock = threading.Lock()
        self._upload_cred_cache = None

    def set_cookie(self, cookie: str):
        """设置Cookie"""
        self.cookie = cookie
        self._reset_requests_session()
        self._invalidate_upload_credentials_cache()
        
        # 更新p115client的cookie
        self.p115_client_init_error = ""
        if P115CLIENT_AVAILABLE:
            try:
                self.p115_client = _create_p115_client(cookie)
                print("[P115Client] Cookie已更新")
            except Exception as e:
                self.p115_client = None
                self.p115_client_init_error = str(e)
                print(f"[P115Client] Cookie更新失败: {e}")
        else:
            self.p115_client = None
            self.p115_client_init_error = P115CLIENT_IMPORT_ERROR or "p115client 不可用"
    
    def fs_files_cooling_down(self) -> bool:
        """115 对 fs_files（读目录）接口风控后，冷却期内应避免继续调用。"""
        return time.monotonic() < float(getattr(self, "_fs_files_405_until", 0.0) or 0.0)

    def _mark_fs_files_rate_limited(self) -> None:
        """记录 fs_files 命中 405 风控，冷却期内短路后续目录读取。"""
        self._fs_files_405_until = time.monotonic() + _P115_FS_FILES_405_COOLDOWN_SECONDS
        logger.warning(
            "[P115Client] fs_files 触发 405 风控，冷却 %.0f 秒内不再调用读目录接口",
            _P115_FS_FILES_405_COOLDOWN_SECONDS,
        )

    def _extract_userid_from_cookie(self) -> Optional[str]:
        """从Cookie中提取用户ID"""
        if not self.cookie:
            return None
        
        # 115的Cookie中通常包含 UID=xxx 的格式
        for item in self.cookie.split(';'):
            item = item.strip()
            if item.startswith('UID='):
                return item.split('=', 1)[1]
            if item.startswith('userId='):
                return item.split('=', 1)[1]
        
        # 如果无法从Cookie中提取，返回None，将使用其他方式
        return None

    def _read_range_bytes_for_upload_init(self, file_path: str, sign_check: str):
        """Read the requested byte range for p115client.upload_file_init second-pass verification."""
        if not file_path or not os.path.exists(file_path):
            raise FileNotFoundError(f"文件路径无效: {file_path}")

        start, end = _parse_sign_check_range(sign_check)
        with open(file_path, 'rb') as f:
            f.seek(start)
            return f.read(end - start + 1)

    def read_remote_range(self, pickcode: str, sign_check: str) -> bytes:
        """Read only the byte range requested by 115 from a source-account file."""
        start, end = _parse_sign_check_range(sign_check)
        download = self.p115_client.download_url(str(pickcode), strict=True)
        url = str(download)
        headers = {"Range": f"bytes={start}-{end}"}
        download_headers = getattr(download, "headers", None)
        if isinstance(download_headers, dict):
            headers.update(download_headers)
        response = self.session.get(url, headers=headers, timeout=_P115_API_CALL_TIMEOUT_SECONDS)
        try:
            response.raise_for_status()
            content = response.content
        finally:
            close = getattr(response, "close", None)
            if callable(close):
                try:
                    close()
                except Exception:
                    pass
        expected = end - start + 1
        if len(content) != expected:
            raise IOError(f"115 Range 长度异常: expected={expected}, actual={len(content)}")
        return content

    def _extract_upload_credentials(self, payload: Dict[str, Any]) -> tuple[str, str]:
        candidates = []
        if isinstance(payload, dict):
            candidates.append(payload)
            data = payload.get('data')
            if isinstance(data, dict):
                candidates.append(data)

        user_id = ""
        user_key = ""
        for item in candidates:
            if not isinstance(item, dict):
                continue
            if not user_id:
                user_id = str(item.get('userid') or item.get('user_id') or item.get('uid') or '').strip()
            if not user_key:
                user_key = str(item.get('userkey') or item.get('user_key') or '').strip()
            if user_id and user_key:
                break
        return user_id, user_key

    def _call_upload_credential_api(self, api_name: str, **kwargs) -> Dict[str, Any]:
        """调用上传凭证接口并将异常标准化为字典，确保可继续执行回退逻辑。"""
        method = getattr(self.p115_client, api_name, None)
        if not callable(method):
            return {
                'state': False,
                'error': f'{api_name} not available on p115client',
            }

        try:
            resp = self._call_p115_with_timeout(method, timeout_seconds=_P115_API_CALL_TIMEOUT_SECONDS, **kwargs)
        except FuturesTimeoutError:
            return {
                'state': False,
                'error': f'{api_name} timeout after {_P115_API_CALL_TIMEOUT_SECONDS}s',
                'exception_type': 'TimeoutError',
            }
        except Exception as e:
            result = {
                'state': False,
                'error': f'{api_name} exception: {e}',
                'exception_type': type(e).__name__,
            }
            if _p115_looks_like_http_status(e, 405):
                result['http_status'] = 405
            return result

        if isinstance(resp, dict):
            return resp

        return {
            'state': False,
            'error': f'{api_name} returned invalid response',
            'response': str(resp),
        }

    def _call_p115_with_timeout(self, method, timeout_seconds: int = None, *args, **kwargs):
        timeout_seconds = max(5, int(timeout_seconds or _P115_API_CALL_TIMEOUT_SECONDS))
        executor = ThreadPoolExecutor(max_workers=1)
        future = executor.submit(method, *args, **kwargs)
        try:
            return future.result(timeout=timeout_seconds)
        finally:
            executor.shutdown(wait=False, cancel_futures=True)

    def _call_p115_metadata(self, method, *args, **kwargs):
        """Bound both socket waits and total time while metadata holds a lock."""
        def invoke():
            try:
                return method(*args, timeout=_P115_API_CALL_TIMEOUT_SECONDS, **kwargs)
            except TypeError as exc:
                # Compatibility with clients that predate request kwargs.
                if "unexpected keyword argument 'timeout'" not in str(exc):
                    raise
                return method(*args, **kwargs)

        try:
            return self._call_p115_with_timeout(
                invoke, timeout_seconds=_P115_API_CALL_TIMEOUT_SECONDS,
            )
        except FuturesTimeoutError as exc:
            raise TimeoutError(
                f"115 {getattr(method, '__name__', 'metadata')} 请求超时"
                f"（{_P115_API_CALL_TIMEOUT_SECONDS}秒）: {exc}"
            ) from exc

    def _invalidate_upload_credentials_cache(self):
        lock = getattr(self, '_upload_cred_lock', None)
        if lock is not None:
            with lock:
                self._upload_cred_cache = None
        else:
            self._upload_cred_cache = None

    def _resolve_upload_credentials(self, *, verbose: bool = False, force_refresh: bool = False) -> Dict[str, Any]:
        """
        获取上传凭证（先 upload_key，再 upload_info 回退），成功后缓存 30 分钟。
        upload_key/upload_info 抛异常时也会转成错误结果，避免直接中断流程。
        """
        if not force_refresh:
            cached = getattr(self, '_upload_cred_cache', None)
            if cached and len(cached) == 4:
                c_uid, c_key, c_src, c_exp = cached
                if c_key and time.monotonic() < c_exp:
                    return {
                        'user_id': c_uid,
                        'user_key': c_key,
                        'credential_source': c_src,
                        'last_credential_error': None,
                        'key_result': None,
                        'info_result': None,
                        'from_cache': True,
                    }

        credential_source = 'upload_key'
        key_result = self._call_upload_credential_api('upload_key', app='android')
        if verbose:
            print(f"[凭证结果] {json.dumps(key_result, ensure_ascii=False, indent=2, default=str)}")

        user_id, user_key = self._extract_upload_credentials(key_result)
        last_credential_error = key_result
        info_result = None

        if not user_key:
            if verbose:
                print("\n[步骤1-回退] upload_key 不可用，尝试 p115client.upload_info()...")
            info_result = self._call_upload_credential_api('upload_info')
            if verbose:
                print(f"[上传信息结果] {json.dumps(info_result, ensure_ascii=False, indent=2, default=str)}")

            info_user_id, info_user_key = self._extract_upload_credentials(info_result)
            if info_user_key:
                user_id = info_user_id
                user_key = info_user_key
                credential_source = 'upload_info'
            else:
                last_credential_error = info_result

        if user_key:
            entry = (user_id, user_key, credential_source, time.monotonic() + 1800.0)
            lock = getattr(self, '_upload_cred_lock', None)
            if lock is not None:
                with lock:
                    self._upload_cred_cache = entry
            else:
                self._upload_cred_cache = entry

        return {
            'user_id': user_id,
            'user_key': user_key,
            'credential_source': credential_source,
            'last_credential_error': last_credential_error,
            'key_result': key_result,
            'info_result': info_result,
            'from_cache': False,
        }

    def _build_upload_init_payload(
        self,
        *,
        file_name: str,
        file_size: int,
        file_sha1: str,
        target: str,
        user_id: str = "",
        user_key: str = "",
    ) -> Dict[str, Any]:
        payload = {
            'filename': file_name,
            'fileid': file_sha1.upper(),
            'filesize': file_size,
            'target': target,
        }
        if user_id:
            payload['userid'] = user_id
        if user_key:
            payload['userkey'] = user_key
        return payload

    def _upload_range_sha1_for_sign_check(self, file_path: str, sign_check: str) -> str:
        chunk = self._read_range_bytes_for_upload_init(file_path, sign_check)
        return hashlib.sha1(chunk).hexdigest().upper()

    def _finalize_upload_init_response(self, resp: Dict[str, Any], status: Any) -> Dict[str, Any]:
        if isinstance(resp, dict):
            resp['reuse'] = status == 2
            resp['state'] = status in (1, 2)
        return resp

    def _call_upload_init_payload(self, caller, payload: Dict[str, Any], file_path: str, range_reader=None) -> Dict[str, Any]:
        payload = dict(payload)
        resp = self._call_p115_with_timeout(
            caller,
            _P115_API_CALL_TIMEOUT_SECONDS,
            payload,
        )
        status = resp.get('status') if isinstance(resp, dict) else None

        if status == 7:
            if not callable(range_reader) and (not file_path or not os.path.exists(file_path)):
                if isinstance(resp, dict):
                    resp.update({
                        'state': False,
                        'reuse': False,
                        'error': 'SIGN_CHECK_REQUIRES_RANGE',
                        'message': '115 要求分段二次校验，但当前为跨账号 API 秒传，禁止读取挂载文件',
                    })
                return resp
            sign_key = str(resp.get('sign_key') or '').strip()
            sign_check = str(resp.get('sign_check') or '').strip()
            if not sign_key or not sign_check:
                raise ValueError(f"二次校验信息缺失: {resp}")
            payload['sign_key'] = sign_key
            if callable(range_reader):
                payload['sign_val'] = hashlib.sha1(range_reader(sign_check)).hexdigest().upper()
            else:
                payload['sign_val'] = self._upload_range_sha1_for_sign_check(file_path, sign_check)
            resp = self._call_p115_with_timeout(
                caller,
                _P115_API_CALL_TIMEOUT_SECONDS,
                payload,
            )
            status = resp.get('status') if isinstance(resp, dict) else None

        return self._finalize_upload_init_response(resp, status)

    def _call_p115_legacy_upload_init(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """
        备用调用旧版上传初始化接口。

        p115client 0.0.9.x 默认走 /4.0/initupload.php；115 上游偶发改动时，
        这个接口可能返回 HTTP 405。保留 /3.0/initupload.php 作为兼容兜底。
        """
        if not self.p115_client or not callable(getattr(self.p115_client, "request", None)):
            raise RuntimeError("p115client request is not available for legacy upload_init fallback")

        try:
            from p115client.client import ecdh_aes_decrypt, json_loads, make_upload_payload
        except Exception as e:
            raise RuntimeError(f"legacy upload_init fallback unavailable: {e}") from e
        try:
            from p115client.client import _app_version as p115_app_version
        except Exception:
            p115_app_version = _P115_DEFAULT_APP_VERSION
        appversion = str(p115_app_version or _P115_DEFAULT_APP_VERSION).strip() or _P115_DEFAULT_APP_VERSION

        fallback_payload = {
            "appid": 0,
            "target": "U_1_0",
            "sign_key": "",
            "sign_val": "",
            "topupload": "true",
            **dict(payload or {}),
            "appversion": appversion,
        }
        if "userid" not in fallback_payload:
            try:
                user_id = getattr(self.p115_client, "user_id", "")
            except Exception:
                user_id = ""
            if user_id:
                fallback_payload["userid"] = user_id
        if "userkey" not in fallback_payload:
            try:
                user_key = getattr(self.p115_client, "user_key", "")
            except Exception:
                user_key = ""
            if user_key:
                fallback_payload["userkey"] = user_key

        request_kwargs = {
            "headers": {
                "content-type": "application/x-www-form-urlencoded",
                "user-agent": f"Mozilla/5.0 115disk/{appversion} 115Browser/{appversion} 115wangpan_android/{appversion}",
            },
        }
        request_kwargs.update(make_upload_payload(fallback_payload))

        def parse_upload_init_response(_, content: bytes, /) -> dict:
            return json_loads(ecdh_aes_decrypt(content))

        request_kwargs.setdefault("parse", parse_upload_init_response)
        return self.p115_client.request(
            url="https://uplb.115.com/3.0/initupload.php",
            method="POST",
            **request_kwargs,
        )

    def _run_upload_init_with_credentials(
        self,
        *,
        file_name: str,
        file_size: int,
        file_sha1: str,
        target: str,
        file_path: str,
        range_reader=None,
        user_id: str = "",
        user_key: str = "",
    ) -> Dict[str, Any]:
        payload = self._build_upload_init_payload(
            file_name=file_name,
            file_size=file_size,
            file_sha1=file_sha1,
            target=target,
            user_id=user_id,
            user_key=user_key,
        )

        try:
            result = self._call_upload_init_payload(
                self.p115_client.upload_init,
                payload,
                file_path,
                range_reader,
            )
            return result if isinstance(result, dict) else {
                "success": False, "status": 0,
                "message": "上传初始化返回为空或格式异常",
                "error": "EMPTY_UPLOAD_INIT_RESULT", "response": result,
            }
        except Exception as e:
            if not _p115_looks_like_http_status(e, 405):
                raise
            print("[P115Client] upload_init returned HTTP 405, retrying with legacy /3.0/initupload.php")
            try:
                return self._call_upload_init_payload(
                    self._call_p115_legacy_upload_init,
                    payload,
                    file_path,
                    range_reader,
                )
            except Exception as fallback_error:
                if _p115_looks_like_http_status(fallback_error, 405):
                    raise P115UploadInitRestricted(
                        "115 上传初始化接口返回 HTTP 405（upload_init 与 legacy /3.0 均失败）。"
                        "当前 Cookie 已能获取上传凭证，通常不是继续更换 Cookie 能解决，"
                        "更可能是 115 上游限制或客户端协议兼容问题。"
                    ) from fallback_error
                raise
    
    def check_file_exists(self, file_sha1: str, file_size: int, file_name: str, target: str = 'U_1_0', file_path: str = None, range_reader=None) -> Dict[str, Any]:
        """
        检查文件是否秒传可用（真正的秒传逻辑）
        使用115的upload_file API，会自动判断秒传
        
        Args:
            file_sha1: 文件SHA1哈希值
            file_size: 文件大小（字节）
            file_name: 文件名
            target: 目标文件夹ID (默认 U_1_0 = 根目录)
            file_path: 文件路径（用于真正上传）
        
        Returns:
            包含秒传结果的字典
        """
        if not file_sha1:
            return {
                'success': False,
                'message': '文件 SHA1 为空（源文件读取失败），保留源文件等待重试',
                'can_transfer': False,
                'error': 'EMPTY_FILE_SHA1',
            }

        if not self.cookie:
            return {
                'success': False,
                'message': '未设置Cookie，请先登录',
                'can_transfer': False,
                'error': 'NO_COOKIE'
            }
        
        if not self.p115_client:
            return {
                'success': False,
                'message': 'p115client未初始化',
                'can_transfer': False,
                'error': 'P115CLIENT_NOT_AVAILABLE'
            }
        
        print("\n" + "="*60)
        print("[秒传上传请求]")
        print(f"文件名: {file_name}")
        print(f"文件大小: {file_size} bytes ({file_size/1024/1024:.2f} MB)")
        print(f"SHA1: {file_sha1}")
        print(f"目标文件夹: {target}")
        print("="*60)
        
        try:
            # ======== 步骤1：刷新 user_key（交给 p115client 原生处理） ========
            print("\n[步骤1] 刷新上传凭证（p115client.upload_key）...")
            credential_result = self._resolve_upload_credentials(verbose=True)
            user_id = credential_result.get('user_id', '')
            user_key = credential_result.get('user_key', '')
            credential_source = credential_result.get('credential_source', 'upload_key')
            last_credential_error = credential_result.get('last_credential_error') or {'error': 'unknown credential error'}
            credential_warning = None

            if not user_key:
                errno = last_credential_error.get('errno') if isinstance(last_credential_error, dict) else ''
                raw_error = str((last_credential_error or {}).get('error') or (last_credential_error or {}).get('message') or '').strip() if isinstance(last_credential_error, dict) else ''
                http_status = last_credential_error.get('http_status') if isinstance(last_credential_error, dict) else ''
                if str(errno) == '99' or str(http_status) == '405' or '重新登录' in raw_error or '重新登陆' in raw_error:
                    return {
                        'success': False,
                        'message': f"115 登录态已失效或上传凭证接口返回 405，请重新登录 115 后更新 Cookie。{f'（接口返回：{raw_error}）' if raw_error else ''}",
                        'can_transfer': False,
                        'error': 'COOKIE_RELOGIN_REQUIRED',
                        'errno': errno,
                        'response': last_credential_error,
                    }
                credential_warning = raw_error or '未知错误'
                credential_source = 'none'
                print(f"[步骤1-继续] 上传凭证不可用，继续尝试无凭证 upload_init: {credential_warning}")

            # ======== 步骤2：初始化上传（只判断是否可秒传，不直接上传） ========
            print(f"\n[步骤2] 初始化上传（凭证来源: {credential_source}）...")

            init_result = self._run_upload_init_with_credentials(
                file_name=file_name,
                file_size=file_size,
                file_sha1=file_sha1,
                target=target,
                file_path=file_path,
                user_id=user_id,
                user_key=user_key,
                range_reader=range_reader,
            )

            # 若使用了缓存的上传凭证且初始化失败（未复用且未进入正常状态 1/2），自动刷新凭证重试一次
            if (
                credential_result.get('from_cache')
                and (
                    not isinstance(init_result, dict)
                    or (not init_result.get('reuse') and init_result.get('status') not in (1, 2))
                )
            ):
                self._invalidate_upload_credentials_cache()
                refreshed = self._resolve_upload_credentials(verbose=True, force_refresh=True)
                new_uid = refreshed.get('user_id', '')
                new_key = refreshed.get('user_key', '')
                if new_key:
                    user_id = new_uid
                    user_key = new_key
                    init_result = self._run_upload_init_with_credentials(
                        file_name=file_name,
                        file_size=file_size,
                        file_sha1=file_sha1,
                        target=target,
                        file_path=file_path,
                        user_id=user_id,
                        user_key=user_key,
                        range_reader=range_reader,
                    )

            print(f"[初始化结果] {json.dumps(init_result, ensure_ascii=False, indent=2)}")

            if not isinstance(init_result, dict):
                return {
                    'success': False,
                    'message': '上传初始化返回格式异常',
                    'can_transfer': False,
                    'error': 'UNEXPECTED_INIT_RESULT',
                    'response': init_result,
                }

            init_status = init_result.get('status')
            status_msg = str(init_result.get('statusmsg') or init_result.get('message') or init_result.get('error') or '').strip()
            errno = init_result.get('errno')

            if init_result.get('reuse') or init_status == 2:
                print("🎉 秒传成功！文件已存在无需上传")
                data = init_result.get('data') if isinstance(init_result.get('data'), dict) else {}
                pickcode = init_result.get('pickcode') or data.get('pickcode') or data.get('pick_code') or ''
                raw_fid = data.get('id') or data.get('file_id') or init_result.get('file_id') or init_result.get('fileid') or ''
                file_id = str(raw_fid) if raw_fid and str(raw_fid) != '0' else ''
                if not file_id and pickcode:
                    try:
                        from p115pickcode import pickcode_to_id
                        decoded_fid = pickcode_to_id(str(pickcode).strip())
                        if decoded_fid and int(decoded_fid) > 0:
                            file_id = str(decoded_fid)
                    except Exception:
                        pass
                return {
                    'success': True,
                    'message': f'✅ 秒传成功！\n文件：{file_name}\n大小：{file_size/1024/1024:.2f}MB',
                    'can_transfer': True,
                    'already_exists': True,
                    'transferred': True,
                    'pickcode': pickcode,
                    'file_id': file_id,
                    'credential_warning': credential_warning,
                    'response': init_result
                }

            if init_result.get('state') is True:
                print("⚠️  文件不存在，需要真实上传")
                return {
                    'success': False,
                    'message': '文件不存在于115服务器，需要真实上传',
                    'can_transfer': False,
                    'need_upload': True,
                    'credential_warning': credential_warning,
                    'response': init_result,
                }

            if str(errno) == '99' or '重新登录' in status_msg:
                return {
                    'success': False,
                    'message': f"115 登录态已失效，请重新登录 115 后更新 Cookie。{f'（接口返回：{status_msg}）' if status_msg else ''}",
                    'can_transfer': False,
                    'error': 'COOKIE_RELOGIN_REQUIRED',
                    'errno': errno,
                    'response': init_result,
                }

            print(f"⚠️  上传初始化失败: {init_status} - {status_msg}")
            return {
                'success': False,
                'message': f'上传初始化失败: {status_msg or "未知错误"}',
                'can_transfer': False,
                'error': status_msg or 'UPLOAD_INIT_FAILED',
                'errno': errno,
                'credential_warning': credential_warning,
                'credential_error': last_credential_error if credential_warning else None,
                'response': init_result
            }
            
        except P115UploadInitRestricted as e:
            print(f"[115上传初始化受限] {str(e)}")
            return {
                'success': False,
                'message': str(e),
                'can_transfer': False,
                'error': _P115_UPLOAD_INIT_RESTRICTED,
            }
        except Exception as e:
            if _p115_looks_like_relogin_required(e):
                print(f"[115上传初始化失败] {str(e)}")
                return {
                    'success': False,
                    'message': '115 上传初始化返回 405，通常表示当前 Cookie/登录设备已失效或被上游限制；请重新登录 115 后更新 Cookie。',
                    'can_transfer': False,
                    'error': 'COOKIE_RELOGIN_REQUIRED'
                }
            print(f"[异常] {str(e)}")
            import traceback
            traceback.print_exc()
            return {
                'success': False,
                'message': f'秒传上传出错: {str(e)}',
                'can_transfer': False,
                'error': str(e)
            }

    def test_upload_chain(self, target: str = 'U_1_0') -> Dict[str, Any]:
        """
        检测 115 上传初始化链路是否可用，但不执行真实上传。

        检测内容：
        1. 获取上传凭证（upload_key / upload_info fallback）
        2. 执行 upload_init / upload_file_init

        注意：
        - 这里只做初始化，不会真的上传文件
        - 如果返回 state=True 且 status 为 1/2，就认为上传链路可用
        """
        if not self.cookie:
            return {
                'success': False,
                'message': '未设置 115 Cookie',
                'error': 'NO_COOKIE',
            }

        if not self.p115_client:
            init_error = str(getattr(self, 'p115_client_init_error', '') or '').strip()
            return {
                'success': False,
                'message': 'p115client 未初始化，无法检测上传链路' + (f': {init_error}' if init_error else ''),
                'error': 'P115CLIENT_NOT_AVAILABLE',
                'init_error': init_error,
            }

        probe_content = b'codex-upload-chain-probe'
        probe_sha1 = hashlib.sha1(probe_content).hexdigest()
        target_value = target if isinstance(target, str) and target.startswith('U_') else f"U_1_{target or '0'}"

        temp_path = ""
        try:
            with tempfile.NamedTemporaryFile('wb', delete=False, suffix='.txt') as tmp:
                tmp.write(probe_content)
                temp_path = tmp.name

            credential_result = self._resolve_upload_credentials()
            user_id = credential_result.get('user_id', '')
            user_key = credential_result.get('user_key', '')
            credential_source = credential_result.get('credential_source', 'upload_key')
            last_credential_error = credential_result.get('last_credential_error') or {'error': 'unknown credential error'}
            credential_warning = None

            if not user_key:
                errno = last_credential_error.get('errno') if isinstance(last_credential_error, dict) else ''
                raw_error = str((last_credential_error or {}).get('error') or (last_credential_error or {}).get('message') or '').strip() if isinstance(last_credential_error, dict) else ''
                http_status = last_credential_error.get('http_status') if isinstance(last_credential_error, dict) else ''
                if str(errno) == '99' or str(http_status) == '405' or '重新登录' in raw_error or '重新登陆' in raw_error:
                    return {
                        'success': False,
                        'message': f"115 登录态已失效或上传凭证接口返回 405，请重新登录 115 后更新 Cookie。{f'（接口返回：{raw_error}）' if raw_error else ''}",
                        'error': 'COOKIE_RELOGIN_REQUIRED',
                        'errno': errno,
                        'credential_source': credential_source,
                        'credential_response': last_credential_error,
                    }
                credential_warning = raw_error or '未知错误'
                credential_source = 'none'

            init_result = self._run_upload_init_with_credentials(
                file_name='codex-upload-chain-probe.txt',
                file_size=len(probe_content),
                file_sha1=probe_sha1,
                target=target_value,
                file_path=temp_path,
                user_id=user_id,
                user_key=user_key,
            )

            status = init_result.get('status') if isinstance(init_result, dict) else None
            if isinstance(init_result, dict) and init_result.get('state') is True:
                if init_result.get('reuse') or status == 2:
                    msg = '上传链路可用：已通过初始化并命中秒传'
                else:
                    msg = '上传链路可用：已通过初始化，可进入真实上传'
                return {
                    'success': True,
                    'message': msg,
                    'credential_source': credential_source,
                    'credential_warning': credential_warning,
                    'init_status': status,
                    'reuse': bool(init_result.get('reuse')),
                    'target': target_value,
                    'response': init_result,
                }

            errno = init_result.get('errno') if isinstance(init_result, dict) else ''
            raw_error = str((init_result or {}).get('error') or (init_result or {}).get('message') or (init_result or {}).get('statusmsg') or '').strip() if isinstance(init_result, dict) else ''
            return {
                'success': False,
                'message': f"上传初始化失败: {raw_error or '未知错误'}",
                'error': 'UPLOAD_INIT_FAILED',
                'errno': errno,
                'credential_source': credential_source,
                'credential_warning': credential_warning,
                'credential_response': last_credential_error if credential_warning else None,
                'target': target_value,
                'response': init_result,
            }
        except P115UploadInitRestricted as e:
            return {
                'success': False,
                'message': str(e),
                'error': _P115_UPLOAD_INIT_RESTRICTED,
            }
        except Exception as e:
            if _p115_looks_like_relogin_required(e):
                return {
                    'success': False,
                    'message': '115 上传初始化返回 405，通常表示当前 Cookie/登录设备已失效或被上游限制；请重新登录 115 后更新 Cookie。',
                    'error': 'COOKIE_RELOGIN_REQUIRED',
                }
            return {
                'success': False,
                'message': f'上传链路检测异常: {e}',
                'error': 'UPLOAD_CHAIN_TEST_EXCEPTION',
            }
        finally:
            if temp_path:
                try:
                    os.remove(temp_path)
                except Exception:
                    pass
    
    def copy_file_to_folder(self, file_id: str, target_cid: str, file_name: str = "") -> Dict[str, Any]:
        """
        将秒传找到的文件复制到目标文件夹
        
        Args:
            file_id: 通过SHA1搜索找到的文件ID
            target_cid: 目标文件夹的CID
            file_name: 文件名（用于日志）
            
        Returns:
            Dict: 包含操作结果的字典
        """
        print(f"\n{'='*60}")
        print(f"[复制文件到文件夹]")
        print(f"File ID: {file_id}")
        print(f"Target CID: {target_cid}")
        print(f"File Name: {file_name}")
        print(f"{'='*60}")
        
        if not self.p115_client:
            error_msg = "p115client未初始化，无法复制文件"
            print(f"❌ {error_msg}")
            return {
                'success': False,
                'message': f'文件复制失败\n原因：{error_msg}',
                'transferred': False,
                'error': 'P115CLIENT_NOT_AVAILABLE'
            }
        
        try:
            print(f"[执行] 调用 p115client.fs_copy({file_id}, {target_cid})")
            
            # 使用p115client的fs_copy方法（不是fs_copy_app）
            with _P115SerializedOperation("fs_copy"):
                result = self._call_p115_metadata(self.p115_client.fs_copy, file_id, target_cid)
            
            print(f"[复制结果] {result}")
            
            # 检查返回结果
            # p115client.fs_copy返回格式: {'state': True/False, 'error': '...', 'errno': ...}
            if isinstance(result, dict):
                # 检查state字段判断是否成功
                if result.get('state') == True:
                    print(f"✅ 文件复制成功！")
                    
                    # 🆕 复制后重命名文件
                    try:
                        print(f"[执行] 重命名文件为用户指定的名称: {file_name}")
                        
                        # fs_copy后，file_id仍然有效（指向目标文件夹中的新副本）
                        # 调用fs_rename重命名：payload参数需要是tuple (file_id, new_name)
                        with _P115SerializedOperation("fs_rename"):
                            rename_result = self._call_p115_metadata(self.p115_client.fs_rename, (file_id, file_name))
                        print(f"[重命名结果] {rename_result}")
                        
                        if rename_result.get('state') == True:
                            print(f"✅ 文件重命名成功：{file_name}")
                        else:
                            print(f"⚠️  文件重命名失败: {rename_result.get('error', '未知错误')}")
                            print(f"   文件已复制但保留原名称")
                            
                    except Exception as rename_error:
                        print(f"⚠️  重命名文件时出错: {rename_error}")
                        print(f"   文件已复制但保留原名称")
                    
                    return {
                        'success': True,
                        'message': f'✅ 秒传+复制成功！\n文件：{file_name}\n已添加到目标文件夹',
                        'transferred': True,
                        'file_id': file_id,
                        'target_cid': target_cid,
                        'copy_result': result
                    }
                else:
                    # 复制失败，返回错误信息
                    error_msg = result.get('error', '未知错误')
                    errno = result.get('errno', '')
                    print(f"❌ 文件复制失败: {error_msg} (errno: {errno})")
                    return {
                        'success': False,
                        'message': f'文件复制失败\n文件：{file_name}\n错误：{error_msg}',
                        'transferred': False,
                        'error': error_msg,
                        'errno': errno,
                        'copy_result': result
                    }
            else:
                print(f"⚠️  复制操作返回非预期格式")
                return {
                    'success': False,
                    'message': f'文件复制失败\n文件：{file_name}\n返回格式错误',
                    'transferred': False,
                    'error': 'UNEXPECTED_FORMAT'
                }
                
        except AttributeError as e:
            error_msg = f"p115client不支持fs_copy_app方法: {e}"
            print(f"❌ {error_msg}")
            return {
                'success': False,
                'message': f'文件复制失败\n原因：方法不存在',
                'transferred': False,
                'error': 'METHOD_NOT_FOUND'
            }
        except Exception as e:
            error_msg = f"复制文件时出错: {str(e)}"
            print(f"❌ {error_msg}")
            return {
                'success': False,
                'message': f'文件复制失败\n原因：{str(e)}',
                'transferred': False,
                'error': str(e)
            }

    def _normalize_cid(self, target_cid: str) -> str:
        raw = str(target_cid or "").strip()
        if raw.startswith("U_"):
            parts = raw.split("_")
            raw = parts[-1] if parts else ""
        return raw

    def _extract_fs_items(self, fs_resp: Dict[str, Any]) -> list:
        if not isinstance(fs_resp, dict):
            return []

        candidates = []
        data = fs_resp.get("data")
        if isinstance(data, list):
            candidates = data
        elif isinstance(data, dict):
            for key in ("list", "files", "items", "data"):
                value = data.get(key)
                if isinstance(value, list):
                    candidates = value
                    break
        elif isinstance(fs_resp.get("list"), list):
            candidates = fs_resp.get("list")

        items = []
        for entry in candidates or []:
            if not isinstance(entry, dict):
                continue

            fid = entry.get("fid") or entry.get("file_id") or entry.get("id")
            cid = entry.get("cid") or entry.get("folder_id")
            name = (
                entry.get("n")
                or entry.get("fn")
                or entry.get("file_name")
                or entry.get("name")
                or entry.get("title")
            )
            size = entry.get("s") or entry.get("file_size") or entry.get("size") or entry.get("fs") or 0
            sha1 = entry.get("sha1") or entry.get("sha") or entry.get("file_sha1") or ""
            pickcode = entry.get("pc") or entry.get("pickcode") or entry.get("pick_code") or ""

            is_dir = bool(entry.get("is_dir") or entry.get("is_directory") or entry.get("isfolder"))
            if not is_dir and (not fid) and cid:
                is_dir = True

            item_id = cid if is_dir else fid
            if not item_id:
                continue

            items.append(
                {
                    "id": str(item_id),
                    "name": str(name or item_id),
                    "is_dir": bool(is_dir),
                    "size": size,
                    "sha1": str(sha1 or "").upper(),
                    "pickcode": str(pickcode or ""),
                    "mtime": entry.get("t") or entry.get("up_pt") or entry.get("user_pt") or 0,
                }
            )
        return items

    def list_folder_items(self, target_cid: str, offset: int = 0, limit: int = 200) -> Dict[str, Any]:
        """列出目录中的文件/目录信息。"""
        if self.fs_files_cooling_down():
            return {
                "success": False,
                "message": "115 读目录接口处于风控冷却中，暂不调用 fs_files",
                "error": "FS_FILES_RATE_LIMITED_COOLDOWN",
                "items": [],
            }
        if not self.p115_client:
            return {
                "success": False,
                "message": "p115client未初始化，无法读取目录",
                "error": "P115CLIENT_NOT_AVAILABLE",
                "items": [],
            }

        cid = self._normalize_cid(target_cid)
        if not cid:
            return {
                "success": False,
                "message": "目标目录CID为空",
                "error": "EMPTY_TARGET_CID",
                "items": [],
            }

        safe_limit = max(1, min(1150, int(limit or 200)))
        safe_offset = max(0, int(offset or 0))
        payload = {
            "cid": cid,
            "offset": safe_offset,
            "limit": safe_limit,
            "show_dir": 1,
            "count_folders": 1,
            "record_open_time": 0,
        }

        try:
            with _P115SerializedOperation("fs_files"):
                resp = self._call_p115_metadata(self.p115_client.fs_files, payload)
            failed, error_code, failure_message = _p115_response_failure(resp)
            if failed:
                if _is_405_rate_limit(failure_message) or error_code == 405:
                    self._mark_fs_files_rate_limited()
                return {
                    "success": False,
                    "message": f"读取目录失败: {failure_message or '115 接口返回失败'}",
                    "error": "FS_FILES_FAILED",
                    "error_code": error_code,
                    "errno": resp.get("errno") if isinstance(resp, dict) else None,
                    "items": [],
                    "response": resp,
                    "cid": cid,
                    "offset": safe_offset,
                    "limit": safe_limit,
                }
            items = self._extract_fs_items(resp if isinstance(resp, dict) else {})
            return {
                "success": True,
                "message": "目录读取成功",
                "items": items,
                "response": resp,
                "cid": cid,
                "offset": safe_offset,
                "limit": safe_limit,
            }
        except Exception as e:
            if _is_405_rate_limit(e):
                self._mark_fs_files_rate_limited()
            return {
                "success": False,
                "message": f"读取目录失败: {e}",
                "error": "FS_FILES_EXCEPTION",
                "items": [],
                "cid": cid,
            }

    def rename_item(self, item_id: str, new_name: str) -> Dict[str, Any]:
        """重命名文件或目录（fs_rename 对文件和目录通用）。"""
        if not self.p115_client:
            return {
                "success": False,
                "message": "p115client未初始化，无法重命名",
                "error": "P115CLIENT_NOT_AVAILABLE",
            }
        fid = str(item_id or "").strip()
        name = str(new_name or "").strip()
        if not fid or not name:
            return {
                "success": False,
                "message": "重命名参数为空",
                "error": "EMPTY_RENAME_ARGS",
            }
        try:
            with _P115SerializedOperation("fs_rename"):
                resp = self._call_p115_metadata(self.p115_client.fs_rename, (fid, name))
            failed, error_code, failure_message = _p115_response_failure(resp)
            if failed:
                return {
                    "success": False,
                    "message": f"重命名失败: {failure_message or '115 接口返回失败'}",
                    "error": "FS_RENAME_FAILED",
                    "error_code": error_code,
                    "response": resp,
                }
            return {
                "success": True,
                "message": "重命名成功",
                "response": resp,
            }
        except Exception as e:
            return {
                "success": False,
                "message": f"重命名异常: {e}",
                "error": "FS_RENAME_EXCEPTION",
            }

    def ensure_folder_path(self, parent_cid: str, path_parts: Iterable[str]) -> Dict[str, Any]:
        """查找或逐层创建目录，返回最末级目录 CID。"""
        if not self.p115_client:
            return {
                "success": False,
                "message": "p115client未初始化，无法创建目录",
                "error": "P115CLIENT_NOT_AVAILABLE",
            }

        current_cid = self._normalize_cid(parent_cid)
        if not current_cid:
            return {
                "success": False,
                "message": "目标目录CID为空",
                "error": "EMPTY_TARGET_CID",
            }

        cleaned_parts = []
        for raw_part in path_parts or []:
            part = str(raw_part or "").strip().replace("/", "_").replace("\\", "_")
            if part and part not in (".", ".."):
                cleaned_parts.append(part)

        try:
            for folder_name in cleaned_parts:
                listed = self.list_folder_items(current_cid, limit=1150)
                if not listed.get("success"):
                    return listed
                existing = next(
                    (
                        item for item in listed.get("items") or []
                        if item.get("is_dir") and str(item.get("name") or "") == folder_name
                    ),
                    None,
                )
                if existing:
                    current_cid = str(existing.get("id") or "")
                    continue

                with _P115SerializedOperation("fs_mkdir"):
                    response = self._call_p115_metadata(self.p115_client.fs_mkdir, folder_name, pid=current_cid)
                mkdir_failed, mkdir_error_code, mkdir_message = _p115_response_failure(response)

                # fs_mkdir can return an ID before upload_init accepts it.
                # Only a CID observed through a subsequent fs_files listing is
                # considered usable; the unconfirmed mkdir response ID is kept
                # for diagnostics but is never returned to callers.
                created = None
                last_list_result = None
                for attempt in range(_P115_FOLDER_CONFIRM_ATTEMPTS):
                    last_list_result = self.list_folder_items(current_cid, limit=1150)
                    if last_list_result.get("success"):
                        created = next(
                            (
                                item for item in last_list_result.get("items") or []
                                if item.get("is_dir") and str(item.get("name") or "") == folder_name
                            ),
                            None,
                        )
                        if created and str(created.get("id") or ""):
                            break
                    if attempt < _P115_FOLDER_CONFIRM_ATTEMPTS - 1:
                        time.sleep(_P115_FOLDER_CONFIRM_DELAY_SECONDS)

                confirmed_cid = str((created or {}).get("id") or "")
                if not confirmed_cid:
                    error = "FS_MKDIR_FAILED" if mkdir_failed else "FS_MKDIR_CONFIRM_TIMEOUT"
                    detail = mkdir_message if mkdir_failed else "创建后未能从115目录列表确认可用CID"
                    return {
                        "success": False,
                        "message": f"115 目录创建失败: {folder_name}（{detail}）",
                        "error": error,
                        "error_code": mkdir_error_code,
                        "response": response,
                        "last_list_result": last_list_result,
                        "cid": current_cid,
                    }
                current_cid = confirmed_cid
            return {
                "success": True,
                "message": "目录已就绪",
                "cid": current_cid,
            }
        except Exception as e:
            return {
                "success": False,
                "message": f"创建115目录失败: {e}",
                "error": "FS_MKDIR_EXCEPTION",
                "cid": current_cid,
            }

    def delete_items(self, item_ids: Iterable[str]) -> Dict[str, Any]:
        """批量删除文件/目录（进入回收站）。"""
        if not self.p115_client:
            return {
                "success": False,
                "message": "p115client未初始化，无法删除文件",
                "error": "P115CLIENT_NOT_AVAILABLE",
            }

        cleaned_ids = []
        for raw in item_ids or []:
            sid = str(raw or "").strip()
            if sid:
                cleaned_ids.append(sid)

        if not cleaned_ids:
            return {
                "success": True,
                "message": "没有可删除的项目",
                "deleted_count": 0,
                "response": {"state": True},
            }

        try:
            with _P115SerializedOperation("fs_delete"):
                resp = self._call_p115_metadata(self.p115_client.fs_delete, cleaned_ids)
            if isinstance(resp, dict):
                state = resp.get("state")
                errno = resp.get("errno")
                if state is False or (errno not in (None, "", 0, "0")):
                    return {
                        "success": False,
                        "message": resp.get("error") or resp.get("message") or f"删除失败(errno={errno})",
                        "error": "FS_DELETE_FAILED",
                        "response": resp,
                        "deleted_count": 0,
                    }
            return {
                "success": True,
                "message": "删除成功",
                "deleted_count": len(cleaned_ids),
                "response": resp,
            }
        except Exception as e:
            return {
                "success": False,
                "message": f"删除失败: {e}",
                "error": "FS_DELETE_EXCEPTION",
                "deleted_count": 0,
            }

    def cleanup_folder(self, target_cid: str, include_dirs: bool = False, limit: int = 1150) -> Dict[str, Any]:
        """清理目录下项目（默认仅删除文件）。"""
        cid = self._normalize_cid(target_cid)
        if cid in ("", "0"):
            return {
                "success": False,
                "message": "拒绝清理根目录或空CID，请指定具体目录",
                "error": "INVALID_TARGET_CID",
                "cid": cid,
            }

        listed_total = 0
        to_delete = []
        offset = 0
        safe_limit = max(1, min(1150, int(limit or 1150)))

        while True:
            list_result = self.list_folder_items(cid, offset=offset, limit=safe_limit)
            if not list_result.get("success"):
                return {
                    "success": False,
                    "message": list_result.get("message") or "读取目录失败",
                    "error": list_result.get("error") or "LIST_FOLDER_FAILED",
                    "cid": cid,
                    "listed_total": listed_total,
                    "candidate_delete_count": len(to_delete),
                }

            items = list_result.get("items") or []
            if not items:
                break

            listed_total += len(items)
            for item in items:
                if not isinstance(item, dict):
                    continue
                if (not include_dirs) and item.get("is_dir"):
                    continue
                item_id = str(item.get("id") or "").strip()
                if item_id:
                    to_delete.append(item_id)

            if len(items) < safe_limit:
                break
            offset += len(items)

        if not to_delete:
            return {
                "success": True,
                "message": "目录清理完成：没有匹配的可删除项目",
                "cid": cid,
                "include_dirs": bool(include_dirs),
                "listed_total": listed_total,
                "deleted_count": 0,
            }

        delete_result = self.delete_items(to_delete)
        if not delete_result.get("success"):
            return {
                "success": False,
                "message": delete_result.get("message") or "目录清理删除失败",
                "error": delete_result.get("error") or "DELETE_ITEMS_FAILED",
                "cid": cid,
                "include_dirs": bool(include_dirs),
                "listed_total": listed_total,
                "candidate_delete_count": len(to_delete),
                "deleted_count": int(delete_result.get("deleted_count") or 0),
                "response": delete_result.get("response"),
            }

        return {
            "success": True,
            "message": "目录清理完成",
            "cid": cid,
            "include_dirs": bool(include_dirs),
            "listed_total": listed_total,
            "deleted_count": int(delete_result.get("deleted_count") or 0),
            "response": delete_result.get("response"),
        }

    def _extract_share_items(self, snap_resp: Dict[str, Any]) -> list:
        if not isinstance(snap_resp, dict):
            return []
        data = snap_resp.get('data')
        candidates = []
        if isinstance(data, list):
            candidates = data
        elif isinstance(data, dict):
            for key in ('list', 'files', 'items', 'data'):
                value = data.get(key)
                if isinstance(value, list):
                    candidates = value
                    break
        elif isinstance(snap_resp.get('list'), list):
            candidates = snap_resp.get('list')

        items = []
        for entry in candidates or []:
            if not isinstance(entry, dict):
                continue
            fid = (
                entry.get('file_id')
                or entry.get('fid')
                or entry.get('id')
                or entry.get('fileid')
                or entry.get('cid')
            )
            name = (
                entry.get('file_name')
                or entry.get('name')
                or entry.get('n')
                or entry.get('fn')
                or entry.get('title')
            )
            is_dir = bool(entry.get('is_dir') or entry.get('is_directory') or entry.get('isfolder'))
            if not is_dir:
                ftype = entry.get('file_type')
                if isinstance(ftype, (int, str)) and str(ftype) in ('1', '2', 'folder', 'dir'):
                    is_dir = True
            size = entry.get('file_size') or entry.get('size') or entry.get('fs') or 0
            if fid:
                items.append({
                    'id': str(fid),
                    'name': str(name or fid),
                    'is_dir': is_dir,
                    'size': size,
                })
        return items

    def _share_api_failure_message(self, resp: Dict[str, Any]) -> str:
        if not isinstance(resp, dict):
            return ""

        failed = False
        state = resp.get('state')
        if state is False:
            failed = True
        elif isinstance(state, str) and state.strip().lower() in ('false', '0', 'fail', 'failed'):
            failed = True

        for key in ('errno', 'errNo', 'errcode', 'err_code'):
            value = resp.get(key)
            if value in (None, '', 0, '0'):
                continue
            failed = True
            break

        if not failed:
            return ""

        for key in ('error', 'message', 'msg', 'err_msg', 'errMsg'):
            value = resp.get(key)
            if value:
                return str(value)
        return "115 分享接口返回失败"

    def _extract_share_payload(self, link: str) -> Dict[str, Any]:
        if share_extract_payload:
            try:
                payload = share_extract_payload(link)
                if isinstance(payload, dict) and payload.get('share_code'):
                    return payload
            except Exception:
                pass
        text = str(link or "").strip()
        if not text:
            return {}
        share_code = ""
        receive_code = ""
        try:
            parsed = urlparse(text)
            path = parsed.path or ""
            match = re.search(r"/s/([^/?#]+)", path)
            if match:
                share_code = unquote(match.group(1)).strip()
            query = parse_qs(parsed.query or "")
            for key in ("password", "pwd", "receive_code", "code"):
                values = query.get(key)
                if values:
                    receive_code = str(values[0] or "").strip()
                    break
        except Exception:
            pass
        if not share_code:
            match = re.search(r"\b([0-9A-Za-z][0-9A-Za-z_-]{5,})(?:\?|\b)", text)
            if match:
                share_code = match.group(1).strip()
        if not receive_code:
            match = re.search(r"(?:password|pwd|code|提取码|访问码|密码)\s*[:：=]?\s*([0-9A-Za-z#_-]{2,12})", text, re.I)
            if match:
                receive_code = match.group(1).strip()
        return {"share_code": share_code, "receive_code": receive_code}

    def _coerce_share_snap_max_attempts(self, attempts: int = None) -> int:
        try:
            value = int(attempts or _P115_SHARE_SNAP_MAX_ATTEMPTS)
        except Exception:
            value = _P115_SHARE_SNAP_MAX_ATTEMPTS
        return max(1, min(4, value))

    def _share_snap_with_retry(self, snap_payload: dict, api_timeout_seconds: int,
                               max_attempts: int = None):
        """读取分享列表；超时/连接抖动按次数自动重试（指数间隔），重试耗尽后
        抛出带 attempts 的 P115ShareSnapReadTimeout（超时类）或原异常。
        开启重试时单次读取超时收紧到最多 15s，避免单次跨境丢包干等 30s。"""
        attempts_budget = self._coerce_share_snap_max_attempts(max_attempts)
        # 仅在默认 30s 超时且开启重试时收紧为 15s 快速切换重试；显式自定义超时完整透传
        per_attempt_timeout = 15 if (attempts_budget > 1 and int(api_timeout_seconds or 0) == 30) else api_timeout_seconds
        attempt = 0
        while True:
            attempt += 1
            try:
                share_snap = getattr(self.p115_client, "share_snap", None) if self.p115_client else None
                if callable(share_snap):
                    return self._call_share_api("share_snap", share_snap, snap_payload, per_attempt_timeout)
                return self._call_share_api_direct("share_snap", snap_payload, per_attempt_timeout)
            except Exception as e:
                if attempt >= attempts_budget or not _p115_looks_like_transient_network(e):
                    if _p115_looks_like_timeout(e) and attempts_budget > 1:
                        raise P115ShareSnapReadTimeout(e, attempt) from e
                    raise
                delay = _P115_SHARE_SNAP_RETRY_DELAY_SECONDS * attempt
                print(f"[P115Client] share_snap attempt {attempt}/{attempts_budget} failed "
                      f"({type(e).__name__}: {e}), retrying in {delay:.0f}s")
                time.sleep(delay)

    def inspect_share_link(
        self,
        link: str,
        list_limit: int = 20,
        api_timeout_seconds: int = None,
        share_snap_max_attempts: int = None,
    ) -> Dict[str, Any]:
        try:
            payload = self._extract_share_payload(link)
        except Exception as e:
            return {
                "success": False,
                "message": f"分享链接解析失败: {e}",
                "error": "INVALID_SHARE_LINK",
            }

        share_code = str(payload.get("share_code") or "").strip()
        receive_code = str(payload.get("receive_code") or "").strip()
        if not share_code:
            return {
                "success": False,
                "message": "分享链接缺少 share_code",
                "error": "NO_SHARE_CODE",
            }

        api_timeout_seconds = self._coerce_share_api_timeout(api_timeout_seconds)
        snap_payload = {
            "share_code": share_code,
            "receive_code": receive_code,
            "cid": 0,
            "limit": max(1, min(200, int(list_limit or 20))),
            "offset": 0,
        }
        try:
            snap_resp = self._share_snap_with_retry(snap_payload, api_timeout_seconds,
                                                    max_attempts=share_snap_max_attempts)
            items = self._extract_share_items(snap_resp)
            failure_message = self._share_api_failure_message(snap_resp)
            if failure_message and not items:
                return {
                    "success": False,
                    "message": f"读取分享列表失败: {failure_message}",
                    "error": "SHARE_SNAP_FAILED",
                    "share_code": share_code,
                    "receive_code": receive_code,
                    "response": snap_resp,
                }
            return {
                "success": True,
                "items": items,
                "share_code": share_code,
                "receive_code": receive_code,
                "response": snap_resp,
            }
        except Exception as e:
            if _p115_looks_like_timeout(e):
                attempts = getattr(e, "attempts", 1)
                retry_note = f"，已自动重试{attempts - 1}次" if attempts > 1 else ""
                return {
                    "success": False,
                    "message": f"读取分享列表超时（{api_timeout_seconds}秒{retry_note}）",
                    "error": "SHARE_SNAP_TIMEOUT",
                }
            return {
                "success": False,
                "message": f"读取分享列表失败: {e}",
                "error": "SHARE_SNAP_FAILED",
            }

    def _coerce_share_api_timeout(self, timeout_seconds: int = None) -> int:
        try:
            value = int(timeout_seconds or _P115_SHARE_API_CALL_TIMEOUT_SECONDS)
        except Exception:
            value = _P115_SHARE_API_CALL_TIMEOUT_SECONDS
        return max(10, min(600, value))

    def _call_share_api(self, name: str, method, payload: dict, timeout_seconds: int):
        api_timeout = self._coerce_share_api_timeout(timeout_seconds)
        started = time.monotonic()
        try:
            def _invoke():
                try:
                    return method(payload, timeout=api_timeout, retries=False)
                except TypeError as exc:
                    if "retries" not in str(exc):
                        raise
                    return method(payload, timeout=api_timeout)

            try:
                if _P115_SHARE_USE_OPERATION_LOCK:
                    with _P115SerializedOperation(name, wait_seconds=api_timeout):
                        return self._call_p115_with_timeout(_invoke, timeout_seconds=api_timeout)
                return self._call_p115_with_timeout(_invoke, timeout_seconds=api_timeout)
            except Exception as e:
                if not _p115_looks_like_http_status(e, 405):
                    raise
                print(f"[P115Client] {name} returned HTTP 405, retrying with direct webapi request")
                try:
                    return self._call_share_api_direct(name, payload, api_timeout)
                except Exception as direct_error:
                    if not _p115_looks_like_http_status(direct_error, 405):
                        raise
                    print(f"[P115Client] {name} direct webapi returned HTTP 405, resetting session and retrying once")
                    self._reset_requests_session()
                    return self._call_share_api_direct(name, payload, api_timeout)
        finally:
            elapsed = time.monotonic() - started
            print(f"[P115Client] {name} finished in {elapsed:.1f}s (timeout={api_timeout}s)")

    def _call_share_api_direct(self, name: str, payload: dict, timeout_seconds: int):
        endpoints = {
            "share_snap": ("GET", "https://webapi.115.com/share/snap"),
            "share_receive": ("POST", "https://webapi.115.com/share/receive"),
            "share_send": ("POST", "https://webapi.115.com/share/send"),
            "share_update": ("POST", "https://webapi.115.com/share/updateshare"),
        }
        method, url = endpoints.get(name, ("", ""))
        if not method:
            raise RuntimeError(f"{name} direct fallback is not supported")
        headers = {
            "Referer": "https://115.com/",
        }
        if method == "POST":
            headers["Origin"] = "https://115.com"
        request_kwargs = {
            "headers": headers,
            "timeout": self._coerce_share_api_timeout(timeout_seconds),
        }
        if method == "GET":
            request_kwargs["params"] = payload
        else:
            request_kwargs["data"] = payload
        resp = self.session.request(method, url, **request_kwargs)
        resp.raise_for_status()
        try:
            return resp.json()
        except Exception:
            return json.loads(resp.text)

    def _share_snap_total_count(self, snap_resp: Dict[str, Any]) -> Optional[int]:
        if not isinstance(snap_resp, dict):
            return None
        sources = [snap_resp]
        data = snap_resp.get('data')
        if isinstance(data, dict):
            sources.insert(0, data)
        for src in sources:
            for key in ('count', 'total', 'total_count'):
                val = src.get(key)
                if val is not None and not isinstance(val, bool):
                    try:
                        return int(val)
                    except (TypeError, ValueError):
                        pass
        return None

    def _share_looks_like_risk_control(self, error_code: Any = None, message: str = "") -> bool:
        """判断是否命中 115 分享风控/频控/验证码/登录失效。"""
        code_str = str(error_code if error_code is not None else "").strip()
        if code_str in {"405", "429", "911", "990001", "990002", "99", "4100012", "4100013"}:
            return True
        text = str(message or "").lower()
        return any(token in text for token in (
            "验证码", "验证", "频繁", "风控", "限制", "上限", "异常", "锁定",
            "重新登录", "重新登陆", "未登录", "login", "captcha", "rate limit",
            "too many", "forbidden", "http error 405", "http 405",
        ))

    def get_dir_id_by_path(self, path: str, timeout_seconds: int = None) -> Dict[str, Any]:
        """根据 115 网盘目录路径获取对应的目录 cid。"""
        raw_path = str(path or "").strip().replace("\\", "/")
        if not raw_path:
            return {"success": False, "error": "EMPTY_PATH", "message": "目录路径为空", "risk_control": False}
        normalized_path = "/" + "/".join(part for part in raw_path.split("/") if part)
        if not self.cookie:
            return {"success": False, "error": "MISSING_COOKIE", "message": "未配置 115 Cookie", "risk_control": False}
        if not P115CLIENT_AVAILABLE or self.p115_client is None:
            detail = self.p115_client_init_error or P115CLIENT_IMPORT_ERROR or "p115client 不可用"
            return {"success": False, "error": "P115_UNAVAILABLE", "message": f"p115client 不可用: {detail}", "risk_control": False}

        api_timeout = self._coerce_share_api_timeout(timeout_seconds)
        try:
            resp = self._call_p115_with_timeout(
                lambda: self.p115_client.fs_dir_getid(normalized_path, timeout=api_timeout),
                timeout_seconds=api_timeout,
            )
        except Exception as e:
            msg = str(e)
            is_risk = _p115_looks_like_relogin_required(e) or self._share_looks_like_risk_control(message=msg)
            return {
                "success": False,
                "error": "FS_DIR_GETID_EXCEPTION",
                "message": f"查询 115 目录失败: {msg}",
                "path": normalized_path,
                "risk_control": is_risk,
            }

        failed, errno, err_msg = _p115_response_failure(resp)
        if failed:
            msg = err_msg or self._share_api_failure_message(resp)
            return {
                "success": False,
                "error": "FS_DIR_GETID_FAILED",
                "errno": errno,
                "message": msg,
                "path": normalized_path,
                "risk_control": self._share_looks_like_risk_control(errno, msg),
            }

        cid = ""
        if isinstance(resp, dict):
            data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
            cid = str(resp.get("id") or data.get("id") or resp.get("cid") or data.get("cid") or "").strip()
        if not cid or cid == "0":
            return {
                "success": False,
                "error": "DIR_NOT_FOUND",
                "message": f"115 中未找到目录: {normalized_path}",
                "path": normalized_path,
                "risk_control": False,
            }
        return {"success": True, "cid": cid, "path": normalized_path}

    def create_share_link(
        self,
        file_ids: Any,
        *,
        share_duration: int = -1,
        receive_code: str = "",
        timeout_seconds: int = None,
    ) -> Dict[str, Any]:
        """创建 115 分享链接，并按需更新有效期/提取码。"""
        if isinstance(file_ids, (list, tuple, set)):
            ids_str = ",".join(str(x).strip() for x in file_ids if str(x).strip())
        else:
            ids_str = str(file_ids or "").strip()
        if not ids_str:
            return {"success": False, "error": "EMPTY_FILE_IDS", "message": "缺少待分享的文件或目录 ID", "risk_control": False}
        if not self.cookie:
            return {"success": False, "error": "MISSING_COOKIE", "message": "未配置 115 Cookie", "risk_control": False}
        if not P115CLIENT_AVAILABLE or self.p115_client is None:
            detail = self.p115_client_init_error or P115CLIENT_IMPORT_ERROR or "p115client 不可用"
            return {"success": False, "error": "P115_UNAVAILABLE", "message": f"p115client 不可用: {detail}", "risk_control": False}

        api_timeout = self._coerce_share_api_timeout(timeout_seconds)
        payload = {"file_ids": ids_str, "ignore_warn": 1, "is_asc": 1, "order": "file_name"}
        try:
            resp = self._call_share_api("share_send", self.p115_client.share_send, payload, api_timeout)
        except Exception as e:
            msg = str(e)
            is_risk = _p115_looks_like_relogin_required(e) or self._share_looks_like_risk_control(message=msg)
            return {
                "success": False,
                "error": "SHARE_SEND_EXCEPTION",
                "message": f"创建 115 分享异常: {msg}",
                "risk_control": is_risk,
            }

        failed, errno, err_msg = _p115_response_failure(resp)
        if failed:
            msg = err_msg or self._share_api_failure_message(resp)
            return {
                "success": False,
                "error": "SHARE_SEND_FAILED",
                "errno": errno,
                "message": msg,
                "risk_control": self._share_looks_like_risk_control(errno, msg),
                "raw": resp,
            }

        data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
        share_code = str(data.get("share_code") or resp.get("share_code") or "").strip()
        share_url = str(data.get("share_url") or resp.get("share_url") or "").strip()
        recv_code = str(data.get("receive_code") or resp.get("receive_code") or "").strip()
        share_title = str(data.get("share_title") or resp.get("share_title") or "").strip()
        if not share_url and share_code:
            share_url = f"https://115cdn.com/s/{share_code}"
            if recv_code:
                share_url = f"{share_url}?password={recv_code}"
        if not share_url:
            return {
                "success": False,
                "error": "SHARE_SEND_EMPTY_RESULT",
                "message": "115 创建分享成功但未返回 share_code / share_url",
                "risk_control": False,
                "raw": resp,
            }

        warning = ""
        update_payload: Dict[str, Any] = {}
        try:
            dur = int(share_duration)
        except Exception:
            dur = 0
        if share_code:
            if dur == -1 or dur > 0:
                update_payload["share_duration"] = dur
            clean_recv = str(receive_code or "").strip()
            if clean_recv:
                update_payload["receive_code"] = clean_recv
        if update_payload:
            update_payload["share_code"] = share_code
            try:
                upd_resp = self._call_share_api("share_update", self.p115_client.share_update, update_payload, api_timeout)
                upd_failed, upd_errno, upd_err_msg = _p115_response_failure(upd_resp)
                if upd_failed:
                    warning = f"分享已创建，但更新有效期/提取码失败: {upd_err_msg or upd_errno}"
                elif "receive_code" in update_payload:
                    recv_code = update_payload["receive_code"]
                    if "password=" in share_url:
                        share_url = re.sub(r"password=[^&]*", f"password={recv_code}", share_url)
                    elif share_code:
                        share_url = f"https://115cdn.com/s/{share_code}?password={recv_code}"
            except Exception as exc:
                warning = f"分享已创建，但更新有效期/提取码异常: {exc}"

        return {
            "success": True,
            "share_code": share_code,
            "share_url": share_url,
            "receive_code": recv_code,
            "share_title": share_title,
            "share_duration": dur,
            "warning": warning,
            "risk_control": False,
        }


    def cancel_share_link(self, share_code: str, timeout_seconds: int = None) -> Dict[str, Any]:
        """取消已创建的 115 分享链接（best-effort）。"""
        code = str(share_code or "").strip()
        if not code:
            return {"success": False, "error": "EMPTY_SHARE_CODE", "message": "缺少 share_code"}
        if not self.cookie:
            return {"success": False, "error": "MISSING_COOKIE", "message": "未配置 115 Cookie"}
        if not P115CLIENT_AVAILABLE or self.p115_client is None:
            detail = self.p115_client_init_error or P115CLIENT_IMPORT_ERROR or "p115client 不可用"
            return {"success": False, "error": "P115_UNAVAILABLE", "message": f"p115client 不可用: {detail}"}
        api_timeout = self._coerce_share_api_timeout(timeout_seconds)
        try:
            resp = self._call_share_api(
                "share_update",
                self.p115_client.share_update,
                {"share_code": code, "action": "cancel"},
                api_timeout,
            )
        except Exception as e:
            return {"success": False, "error": "SHARE_CANCEL_EXCEPTION", "message": str(e)}
        failed, errno, err_msg = _p115_response_failure(resp)
        if failed:
            return {"success": False, "error": "SHARE_CANCEL_FAILED", "errno": errno, "message": err_msg}
        return {"success": True, "share_code": code}

    def receive_share_link(
        self,
        link: str,
        target_cid: str = "",
        file_ids: Optional[list] = None,
        accept_all: bool = False,
        list_limit: int = 200,
        api_timeout_seconds: int = None,
        share_snap_max_attempts: int = None,
    ) -> Dict[str, Any]:
        if not self.p115_client:
            return {
                'success': False,
                'message': 'p115client未初始化，无法转存分享链接',
                'error': 'P115CLIENT_NOT_AVAILABLE'
            }

        try:
            payload = self._extract_share_payload(link)
        except Exception as e:
            return {
                'success': False,
                'message': f'分享链接解析失败: {e}',
                'error': 'INVALID_SHARE_LINK'
            }

        share_code = payload.get('share_code')
        receive_code = payload.get('receive_code') or ""
        if not share_code:
            return {
                'success': False,
                'message': '分享链接缺少 share_code',
                'error': 'NO_SHARE_CODE'
            }

        selected_ids = [str(fid) for fid in (file_ids or []) if fid]
        api_timeout_seconds = self._coerce_share_api_timeout(api_timeout_seconds)
        page_limit = max(1, min(1000, int(list_limit or 200)))
        items = []
        if not selected_ids:
            seen_ids = set()
            offset = 0
            try:
                while True:
                    snap_resp = self._share_snap_with_retry(
                        {
                            'share_code': share_code,
                            'receive_code': receive_code,
                            'cid': 0,
                            'limit': page_limit,
                            'offset': offset,
                        },
                        api_timeout_seconds,
                        max_attempts=share_snap_max_attempts,
                    )
                    batch = self._extract_share_items(snap_resp)
                    failure_message = self._share_api_failure_message(snap_resp)
                    if failure_message and (not batch or items):
                        return {
                            'success': False,
                            'message': f'读取分享列表失败: {failure_message}',
                            'error': 'SHARE_SNAP_FAILED',
                            'response': snap_resp,
                        }
                    new_items = [it for it in batch if it['id'] not in seen_ids]
                    if batch and not new_items:
                        return {
                            'success': False,
                            'message': '读取分享列表失败: 分页返回重复数据，请稍后重试',
                            'error': 'SHARE_SNAP_FAILED',
                            'response': snap_resp,
                        }
                    items.extend(new_items)
                    seen_ids.update(it['id'] for it in new_items)
                    total_count = self._share_snap_total_count(snap_resp)
                    if total_count is not None and len(items) >= total_count:
                        break
                    if len(batch) < page_limit:
                        break
                    offset += len(batch)
            except Exception as e:
                if _p115_looks_like_timeout(e):
                    attempts = getattr(e, "attempts", 1)
                    retry_note = f"，已自动重试{attempts - 1}次" if attempts > 1 else ""
                    return {
                        'success': False,
                        'message': f'读取分享列表超时（{api_timeout_seconds}秒{retry_note}），请稍后重试',
                        'error': 'SHARE_SNAP_TIMEOUT'
                    }
                return {
                    'success': False,
                    'message': f'读取分享列表失败: {e}',
                    'error': 'SHARE_SNAP_FAILED'
                }

            if not items:
                return {
                    'success': False,
                    'message': '分享链接内没有可转存的文件/目录',
                    'error': 'NO_ITEMS'
                }

            if len(items) == 1:
                selected_ids = [items[0]['id']]
            elif accept_all:
                selected_ids = [item['id'] for item in items]
            else:
                return {
                    'success': False,
                    'need_select': True,
                    'items': items,
                    'share_code': share_code,
                    'receive_code': receive_code,
                    'message': '分享链接包含多个项目，请选择要转存的条目',
                }

        batch_size = 100
        try:
            resp = {}
            for start in range(0, len(selected_ids), batch_size):
                chunk = selected_ids[start:start + batch_size]
                recv_payload = {
                    'share_code': share_code,
                    'receive_code': receive_code,
                    'file_id': ",".join(chunk),
                }
                if target_cid:
                    recv_payload['cid'] = target_cid
                resp = self._call_share_api(
                    "share_receive",
                    self.p115_client.share_receive,
                    recv_payload,
                    api_timeout_seconds,
                )
                failure_msg = self._share_api_failure_message(resp) if isinstance(resp, dict) else "响应格式异常"
                if not isinstance(resp, dict) or failure_msg:
                    return {
                        'success': False,
                        'message': f'转存失败: {failure_msg or resp}',
                        'error': 'SHARE_RECEIVE_FAILED',
                        'response': resp,
                    }
            return {
                'success': True,
                'message': '✅ 转存完成',
                'response': resp,
                'items': items,
                'file_ids': selected_ids,
            }
        except Exception as e:
            if _p115_looks_like_timeout(e):
                return {
                    'success': False,
                    'message': f'转存接口超时（{api_timeout_seconds}秒），链接已解析，请稍后重试或手动转存',
                    'error': 'SHARE_RECEIVE_TIMEOUT'
                }
            return {
                'success': False,
                'message': f'转存失败: {e}',
                'error': 'SHARE_RECEIVE_EXCEPTION'
            }

    def receive_offline_link(self, link: str, target_cid: str = "") -> Dict[str, Any]:
        """Add an offline download task for ed2k/magnet/http links."""
        if not self.p115_client:
            return {
                'success': False,
                'message': 'p115client未初始化，无法添加离线任务',
                'error': 'P115CLIENT_NOT_AVAILABLE'
            }

        url = str(link or "").strip()
        if not url:
            return {
                'success': False,
                'message': '离线链接为空',
                'error': 'EMPTY_OFFLINE_LINK'
            }

        payload = {'url': url}
        if target_cid:
            payload['wp_path_id'] = str(target_cid).replace('U_1_', '').strip()

        method = None
        method_name = ''
        for candidate in (
            'offline_add_url',
            'clouddownload_task_add_url',
            'offline_add_urls',
            'clouddownload_task_add_urls',
        ):
            candidate_method = getattr(self.p115_client, candidate, None)
            if callable(candidate_method):
                method = candidate_method
                method_name = candidate
                break
        if method is None:
            return {
                'success': False,
                'message': '当前 p115client 不支持 115 离线任务接口',
                'error': 'P115CLIENT_OFFLINE_NOT_AVAILABLE'
            }

        try:
            with _P115SerializedOperation(method_name, wait_seconds=_P115_API_CALL_TIMEOUT_SECONDS):
                try:
                    resp = method(payload, timeout=_P115_API_CALL_TIMEOUT_SECONDS)
                except TypeError as exc:
                    # Older p115client releases and local compatibility shims do
                    # not expose request kwargs. Keep them working while current
                    # clients receive a real network timeout.
                    if 'timeout' not in str(exc) and 'keyword' not in str(exc):
                        raise
                    resp = method(payload)
            if isinstance(resp, dict):
                state = resp.get('state')
                errno = resp.get('errno')
                data = resp.get('data') if isinstance(resp.get('data'), dict) else {}
                if state is False or data.get('state') is False or (errno not in (None, "", 0, "0")):
                    error_message = (
                        resp.get('error_msg')
                        or resp.get('error')
                        or resp.get('message')
                        or data.get('error_msg')
                        or data.get('error')
                        or data.get('message')
                        or '115 未说明失败原因'
                    )
                    error_code = (
                        resp.get('errorcode')
                        or data.get('errorcode')
                        or (errno if errno not in (None, "", 0, "0") else None)
                    )
                    return {
                        'success': False,
                        'message': str(error_message),
                        'error': 'OFFLINE_ADD_FAILED',
                        'error_code': error_code,
                        'response': resp,
                    }
            return {
                'success': True,
                'message': '✅ 离线任务已添加',
                'response': resp,
                'link': url,
                'target_cid': target_cid,
            }
        except Exception as e:
            if _p115_looks_like_timeout(e):
                return {
                    'success': False,
                    'message': f'115 离线任务接口超时（{_P115_API_CALL_TIMEOUT_SECONDS}秒）',
                    'error': 'OFFLINE_TIMEOUT'
                }
            return {
                'success': False,
                'message': f'离线任务添加失败: {e}',
                'error': 'OFFLINE_ADD_EXCEPTION'
            }

    def check_file_exists_legacy(self, file_sha1: str, file_size: int, file_name: str) -> Dict[str, Any]:
        """
        检查文件是否秒传可用（旧版本，备用方案）
        
        Args:
            file_sha1: 文件SHA1哈希值
            file_size: 文件大小（字节）
            file_name: 文件名
        
        Returns:
            包含秒传结果的字典
        """
        # 使用新的方法实现
        return self.check_file_exists(file_sha1, file_size, file_name)
    
    def upload_to_oss(self, file_path: str, oss_credentials: Dict[str, Any]) -> Dict[str, Any]:
        """
        上传文件到阿里云OSS
        
        Args:
            file_path: 本地文件路径
            oss_credentials: OSS凭证（从check_file_exists返回）
        
        Returns:
            上传结果字典
        """
        import os
        import base64
        import json
        
        try:
            host = oss_credentials.get('host')
            object_key = oss_credentials.get('object')
            accessid = oss_credentials.get('accessid')
            policy = oss_credentials.get('policy')
            signature = oss_credentials.get('signature')
            callback_b64 = oss_credentials.get('callback', '')
            
            if not all([host, object_key, accessid, policy, signature]):
                return {
                    'success': False,
                    'message': 'OSS凭证不完整',
                    'error': 'INCOMPLETE_CREDENTIALS'
                }
            
            file_size = os.path.getsize(file_path)
            file_name = os.path.basename(file_path)
            
            print(f"\n[OSS上传] 开始上传文件到阿里云")
            print(f"文件: {file_name} ({file_size/1024/1024:.2f}MB)")
            print(f"目标: {host}/{object_key}")
            
            # 解析callback信息
            if callback_b64:
                try:
                    callback_decoded = base64.b64decode(callback_b64).decode('utf-8')
                    callback_info = json.loads(callback_decoded)
                    print(f"[回调] callbackUrl: {callback_info.get('callbackUrl')}")
                    print(f"[回调] 已配置OSS callback通知")
                except Exception as e:
                    print(f"[警告] callback解析失败: {e}，OSS可能不会自动通知115")
                    callback_b64 = ''
            
            # 准备multipart/form-data
            with open(file_path, 'rb') as f:
                files = {
                    'key': (None, object_key),
                    'policy': (None, policy),
                    'OSSAccessKeyId': (None, accessid),
                    'success_action_status': (None, '200'),
                    'signature': (None, signature),
                    'file': (file_name, f, 'application/octet-stream')
                }
                
                # 关键：必须包含callback，这样OSS才会在上传完成后通知115
                if callback_b64:
                    files['callback'] = (None, callback_b64)
                
                # 上传到OSS
                response = self.session.post(
                    host,
                    files=files,
                    timeout=300,  # 5分钟超时
                    verify=True
                )
            
            print(f"[OSS响应] HTTP {response.status_code}")
            if response.text:
                print(f"响应内容: {response.text[:500]}")
            else:
                print(f"响应内容: (空)")
            
            if response.status_code in [200, 201, 204]:
                print(f"✅ OSS上传成功（callback已配置，115服务器会自动接收完成通知）")
                return {
                    'success': True,
                    'message': 'OSS上传成功',
                    'object': object_key,
                    'response': response.text
                }
            else:
                print(f"❌ OSS上传失败: HTTP {response.status_code}")
                return {
                    'success': False,
                    'message': f'OSS上传失败 (HTTP {response.status_code})',
                    'error': f'HTTP_{response.status_code}',
                    'response': response.text[:500]
                }
                
        except Exception as e:
            print(f"[OSS上传异常] {str(e)}")
            import traceback
            traceback.print_exc()
            return {
                'success': False,
                'message': f'OSS上传异常: {str(e)}',
                'error': str(e)
            }
    
    def notify_upload_complete(self, file_sha1: str, file_size: int, file_name: str, target: str = 'U_1_0') -> Dict[str, Any]:
        """
        通知115服务器上传完成
        
        Args:
            file_sha1: 文件SHA1
            file_size: 文件大小
            file_name: 文件名
            target: 目标文件夹ID
        
        Returns:
            通知结果字典
        """
        if not self.cookie:
            return {
                'success': False,
                'message': '未设置Cookie',
                'error': 'NO_COOKIE'
            }
        
        print(f"\n[115完成通知] 通知服务器上传完成")
        print(f"文件: {file_name}")
        
        # 尝试115的完成接口
        try:
            # 方法1: 使用 uplbend.php 接口
            complete_url = 'https://uplb.115.com/3.0/uplbend.php'
            
            params = {
                'userid': self._extract_userid_from_cookie() or '',
                'filename': file_name,
                'filesize': file_size,
                'file_sha1': file_sha1,
                'target': target
            }
            
            enhanced_headers = {
                'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36',
                'Accept': 'application/json',
                'Referer': 'https://115.com/',
                'Origin': 'https://115.com',
                'Cookie': self.cookie
            }
            
            print(f"[请求] POST {complete_url}")
            print(f"参数: {params}")
            
            response = self.session.post(
                complete_url,
                data=params,
                headers=enhanced_headers,
                timeout=15,
                verify=True
            )
            
            print(f"[响应] HTTP {response.status_code}")
            
            try:
                response_data = response.json()
                print(f"[JSON响应] {json.dumps(response_data, ensure_ascii=False)[:500]}")
                
                if response.status_code == 200:
                    return {
                        'success': True,
                        'message': '通知完成成功',
                        'response': response_data
                    }
            except Exception:
                pass
            
            return {
                'success': False,
                'message': '通知完成失败',
                'response': response.text[:500]
            }
            
        except Exception as e:
            print(f"[通知异常] {str(e)}")
            return {
                'success': False,
                'message': f'通知异常: {str(e)}',
                'error': str(e)
            }
    
    def upload_file(self, file_path: str, file_sha1: str, file_size: int, target: str = 'U_1_0') -> Dict[str, Any]:
        """
        完整的文件上传流程（检查秒传 → OSS上传）
        
        Args:
            file_path: 本地文件路径
            file_sha1: 文件SHA1
            file_size: 文件大小
            target: 目标文件夹ID
        
        Returns:
            上传结果字典
        """
        import os
        
        file_name = os.path.basename(file_path)
        
        print(f"\n{'='*60}")
        print(f"[115上传流程] {file_name}")
        print(f"{'='*60}")
        
        # 1. 检查是否可以秒传
        check_result = self.check_file_exists(file_sha1, file_size, file_name, target, file_path=file_path)
        
        # 如果秒传成功（文件已存在）
        if check_result.get('success') and check_result.get('can_transfer'):
            print(f"✅ 秒传成功，无需上传")
            return {
                'success': True,
                'message': f'秒传成功: {file_name}',
                'method': 'second_transfer',
                'response': check_result
            }
        
        # 如果需要上传到OSS
        if check_result.get('need_upload') and check_result.get('oss_credentials'):
            print(f"📤 文件不存在，开始上传到OSS")
            
            # 2. 上传到OSS（callback机制会自动通知115完成）
            oss_result = self.upload_to_oss(file_path, check_result['oss_credentials'])
            
            if oss_result.get('success'):
                print(f"✅ OSS上传完成（callback已配置，115服务器会自动接收完成通知）")
                return {
                    'success': True,
                    'message': f'上传成功: {file_name}',
                    'method': 'oss_upload',
                    'oss_response': oss_result,
                    'check_response': check_result
                }
            else:
                print(f"❌ OSS上传失败")
                return {
                    'success': False,
                    'message': f'上传失败: {file_name}',
                    'error': oss_result.get('error'),
                    'oss_response': oss_result
                }
        
        # 其他错误
        return {
            'success': False,
            'message': f'上传失败: {check_result.get("message", "未知错误")}',
            'error': check_result.get('error'),
            'response': check_result
        }
    
    def get_user_info(self) -> Dict[str, Any]:
        """
        获取用户信息（验证登录状态）
        支持多个115网盘API端点进行验证
        
        Returns:
            用户信息字典
        """
        if not self.cookie:
            return {
                'success': False,
                'message': '未设置Cookie'
            }
        
        # 尝试多个API端点和请求方式验证
        verification_methods = [
            # 方法1: 标准用户信息接口
            {
                'name': '用户信息接口',
                'url': 'https://api.115.com/user',
                'method': 'GET',
                'params': {}
            },
            # 方法2: webapi用户信息
            {
                'name': 'WebAPI用户接口',
                'url': 'https://webapi.115.com/user',
                'method': 'GET',
                'params': {}
            },
            # 方法3: 用户资料接口
            {
                'name': '用户资料接口',
                'url': 'https://webapi.115.com/user/profile',
                'method': 'GET',
                'params': {}
            },
            # 方法4: 获取用户配额
            {
                'name': '用户配额接口',
                'url': 'https://api.115.com/user/quota',
                'method': 'GET',
                'params': {}
            },
            # 方法5: 文件列表（验证权限）
            {
                'name': '文件列表接口',
                'url': 'https://webapi.115.com/files',
                'method': 'GET',
                'params': {'limit': 1}
            },
            # 方法6: 目录列表
            {
                'name': '目录接口',
                'url': 'https://api.115.com/directory',
                'method': 'GET',
                'params': {'aid': 1}
            },
            # 方法7: API版本检查
            {
                'name': 'API版本接口',
                'url': 'https://api.115.com/version',
                'method': 'GET',
                'params': {}
            }
        ]
        
        for method_config in verification_methods:
            try:
                url = method_config['url']
                http_method = method_config['method']
                params = method_config['params']
                
                if http_method == 'GET':
                    response = self.session.get(url, params=params, timeout=10, allow_redirects=True)
                else:
                    response = self.session.post(url, json=params, timeout=10, allow_redirects=True)
                
                # 检查HTTP状态码
                if response.status_code in [200, 201, 204]:
                    try:
                        data = response.json()
                    except json.JSONDecodeError:
                        # 如果不是JSON，检查状态码是否表示成功
                        if response.status_code == 200:
                            return {
                                'success': True,
                                'message': f'Cookie验证成功（通过{method_config["name"]}）',
                                'user_info': {'verification_method': method_config['name']},
                                'response': {'status': 'verified', 'http_status': response.status_code}
                            }
                        continue
                    
                    # 处理不同的响应格式
                    if isinstance(data, dict):
                        # 检查多种可能的成功标识
                        success_indicators = [
                            (data.get('code') == 0, '成功响应格式1'),
                            (data.get('state') == 1, '成功响应格式2'),
                            (data.get('success') is True, '成功响应格式3'),
                            (data.get('ok') is True, '成功响应格式4'),
                            ('user_id' in data, '包含user_id'),
                            ('uid' in data, '包含uid'),
                            ('user_name' in data, '包含user_name'),
                            ('username' in data, '包含username'),
                            ('email' in data, '包含email'),
                            (data.get('status') == 'ok', 'status为ok'),
                            (response.status_code == 200 and len(data) > 0, 'HTTP200且有数据'),
                        ]
                        
                        for is_success, reason in success_indicators:
                            if is_success:
                                return {
                                    'success': True,
                                    'message': f'✅ Cookie验证成功（通过{method_config["name"]}）',
                                    'user_info': data.get('data', data),
                                    'response': data
                                }
                    
                    # 如果响应看起来像正常的JSON体，就认为验证成功
                    if response.status_code == 200 and isinstance(data, dict) and data:
                        return {
                            'success': True,
                            'message': f'✅ Cookie验证成功（通过{method_config["name"]}）',
                            'user_info': data,
                            'response': data
                        }
                
            except requests.exceptions.Timeout:
                continue
            except requests.exceptions.ConnectionError:
                continue
            except Exception as e:
                # 记录错误但继续尝试下一个方法
                continue
        
        # 如果所有验证都失败，返回友好的错误消息
        return {
            'success': False,
            'message': '❌ Cookie验证失败\n\n可能原因：\n1. Cookie已过期，请重新获取\n2. Cookie格式不正确\n3. 网络连接问题\n\n💡 解决方案：\n- 在115.com重新登录\n- 按F12打开开发者工具\n- 在Network标签中找任意请求\n- 复制完整的Cookie值（包括所有分号和空格）\n- 重新粘贴到此处验证',
            'error': '所有验证端点均失败',
            'tried_methods': [m['name'] for m in verification_methods]
        }
    
    def create_folder(self, folder_name: str, parent_id: str = '0') -> Dict[str, Any]:
        """
        创建文件夹
        
        Args:
            folder_name: 文件夹名称
            parent_id: 父文件夹ID
        
        Returns:
            创建结果字典
        """
        if not self.cookie:
            return {
                'success': False,
                'message': '未设置Cookie'
            }
        
        try:
            url = f'{self.base_url}/directory'
            
            data = {
                'name': folder_name,
                'pid': parent_id
            }
            
            response = self.session.post(url, json=data, timeout=10)
            response.raise_for_status()
            
            result = response.json()
            
            return {
                'success': result.get('code') == 0,
                'message': '文件夹创建成功' if result.get('code') == 0 else '创建失败',
                'response': result
            }
            
        except Exception as e:
            return {
                'success': False,
                'message': f'创建文件夹失败: {str(e)}',
                'error': str(e)
            }
