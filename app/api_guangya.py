"""Lightweight Guangya cloud drive share-transfer client."""

from __future__ import annotations

import hashlib
import logging
import os
import re
import time
import uuid
from typing import Dict, List, Optional, Tuple

import threading
from urllib.parse import parse_qs, urlparse
import requests
from requests.adapters import HTTPAdapter

_GUANGYA_SHARE_PATH_RE = re.compile(r"(?:^|/)(?:s|share)/([0-9A-Za-z_-]{8,})")
_GUANGYA_SHARE_ID_RE = re.compile(r"[0-9A-Za-z_-]{8,}")

logger = logging.getLogger(__name__)


def calculate_gcid(file_path) -> str:
    """Compute the Guangya GCID (block-SHA1 digest) of a local file.

    Same algorithm as the official web/client (and PikPak/Thunder style
    GCID): the file is read in fixed-size chunks — 256KB up to 128MB,
    512KB up to 256MB, 1MB up to 512MB, 2MB beyond — each chunk is
    SHA1-hashed, and the final GCID is the uppercase SHA1 hex of the
    concatenated chunk digests.
    """
    file_size = os.path.getsize(file_path)
    if file_size <= 0x8000000:
        chunk_size = 262144
    elif file_size <= 0x10000000:
        chunk_size = 524288
    elif file_size <= 0x20000000:
        chunk_size = 1048576
    else:
        chunk_size = 2097152
    digests = []
    with open(file_path, "rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            digests.append(hashlib.sha1(chunk).digest())
    return hashlib.sha1(b"".join(digests)).hexdigest().upper()


_GUANGYA_SHARE_URL_RE = re.compile(
    r"https?://(?:www\.)?guangyapan\.com/\S+",
    re.IGNORECASE,
)


class GuangyaAuthError(RuntimeError):
    """Raised when Guangya rejects the configured account token."""


_PUBLIC_SESSION = requests.Session()
_PUBLIC_ADAPTER = HTTPAdapter(pool_connections=16, pool_maxsize=32)
_PUBLIC_SESSION.mount("http://", _PUBLIC_ADAPTER)
_PUBLIC_SESSION.mount("https://", _PUBLIC_ADAPTER)


class ClientGuangya:
    API_BASE = "https://api.guangyapan.com"
    LEGACY_API_BASE = "https://api.guangyapan.com/nd.bizuserres.s/v1"
    ACCOUNT_API_BASE = "https://account.guangyapan.com"
    CLIENT_ID = "aMe-8VSlkrbQXpUR"
    _RESTORE_BATCH_SIZE = 50
    _MAX_WRAPPER_UNWRAP_DEPTH = 3

    def __init__(self, access_token: str = "", refresh_token: str = "", timeout: int = 30):
        self.access_token = str(access_token or "").strip()
        self.refresh_token_value = str(refresh_token or "").strip()
        self.timeout = max(5, int(timeout or 30))
        self._refresh_lock = threading.Lock()
        self._resolved_endpoints: Dict[Tuple[str, ...], str] = {}
        self.session = requests.Session()
        adapter = HTTPAdapter(pool_connections=16, pool_maxsize=32)
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)
        self.session.headers.update({
            "accept": "application/json, text/plain, */*",
            "content-type": "application/json",
            "origin": "https://www.guangyapan.com",
            "referer": "https://www.guangyapan.com/",
            "user-agent": (
                "Mozilla/5.0 (compatible; tg-file-monitor/Guangya; "
                "+https://github.com/yinfox/tg-file-monitor)"
            ),
            "did": "tg-file-monitor",
            "dt": "4",
        })
        self._set_access_token(self.access_token)

    def _set_access_token(self, access_token: str) -> None:
        self.access_token = str(access_token or "").strip()
        if self.access_token:
            self.session.headers["authorization"] = f"Bearer {self.access_token}"
        else:
            self.session.headers.pop("authorization", None)

    @staticmethod
    def extract_share_link(text: str) -> str:
        if not text:
            return ""
        m = _GUANGYA_SHARE_URL_RE.search(str(text))
        if not m:
            return ""
        return m.group(0).rstrip(")>,.;!\"'")

    @staticmethod
    def parse_share_link(link: str) -> Tuple[str, str]:
        raw = str(link or "").strip()
        if not raw:
            return "", ""
        try:
            parsed = urlparse(raw)
            query = parse_qs(parsed.query or "")
            code = next((query.get(key, [""])[0] for key in ("code", "pwd", "password") if query.get(key)), "")
            candidates = []
            for key in ("shareId", "share_id", "id"):
                if query.get(key):
                    candidates.append(query[key][0])
            for source in (parsed.fragment or "", parsed.path or ""):
                if not source:
                    continue
                m = _GUANGYA_SHARE_PATH_RE.search(source)
                if m:
                    candidates.append(m.group(1))
                part = source.rstrip("/").rsplit("/", 1)[-1]
                if part:
                    candidates.append(part)
            for candidate in candidates:
                candidate = str(candidate or "").strip()
                if _GUANGYA_SHARE_ID_RE.fullmatch(candidate):
                    return candidate, code
        except Exception:
            pass
        return "", ""

    @staticmethod
    def _api_url(path: str) -> str:
        path = str(path or "").strip()
        if path.startswith("http://") or path.startswith("https://"):
            return path
        if path.startswith("/"):
            return f"{ClientGuangya.API_BASE}{path}"
        return f"{ClientGuangya.LEGACY_API_BASE}/{path.lstrip('/')}"

    @staticmethod
    def _public_post(path: str, payload: dict, timeout: int = 30) -> dict:
        resp = _PUBLIC_SESSION.post(
            ClientGuangya._api_url(path),
            json=payload,
            timeout=max(5, int(timeout or 30)),
            headers={
                "accept": "application/json, text/plain, */*",
                "content-type": "application/json",
                "origin": "https://www.guangyapan.com",
                "referer": "https://www.guangyapan.com/",
                "user-agent": "Mozilla/5.0 (compatible; tg-file-monitor/Guangya)",
                "did": "tg-file-monitor",
                "dt": "4",
            },
        )
        resp.raise_for_status()
        return resp.json()

    @staticmethod
    def _is_auth_http_error(exc: Exception) -> bool:
        status_code = getattr(getattr(exc, "response", None), "status_code", None)
        return status_code in (401, 403)

    @staticmethod
    def _find_token_value(data: dict, keys: Tuple[str, ...]) -> str:
        if not isinstance(data, dict):
            return ""
        for key in keys:
            value = data.get(key)
            if value:
                return str(value).strip()
        for value in data.values():
            if isinstance(value, dict):
                nested = ClientGuangya._find_token_value(value, keys)
                if nested:
                    return nested
        return ""

    def _refresh_access_token(self, *, failed_token: Optional[str] = None) -> Tuple[bool, str]:
        if not self.refresh_token_value:
            return False, "未配置光鸭 Refresh Token"
        lock = getattr(self, "_refresh_lock", None)
        if lock is not None:
            with lock:
                if failed_token is not None and self.access_token and self.access_token != failed_token:
                    return True, ""
                return self._refresh_access_token_unlocked()
        return self._refresh_access_token_unlocked()

    def _refresh_access_token_unlocked(self) -> Tuple[bool, str]:
        payload = {
            "client_id": self.CLIENT_ID,
            "grant_type": "refresh_token",
            "refresh_token": self.refresh_token_value,
        }
        try:
            resp = requests.post(
                f"{self.ACCOUNT_API_BASE}/v1/auth/token",
                json=payload,
                timeout=self.timeout,
                headers={
                    "accept": "application/json, text/plain, */*",
                    "content-type": "application/json",
                    "origin": "https://www.guangyapan.com",
                    "referer": "https://www.guangyapan.com/",
                    "user-agent": "Mozilla/5.0 (compatible; tg-file-monitor/Guangya)",
                    "did": "tg-file-monitor",
                    "dt": "4",
                },
            )
            resp.raise_for_status()
            data = resp.json()
        except Exception as exc:
            return False, str(exc)

        access_token = self._find_token_value(data, ("access_token", "accessToken", "token"))
        refresh_token = self._find_token_value(data, ("refresh_token", "refreshToken"))
        if not access_token:
            return False, self._message(data, "刷新接口未返回 Access Token")
        self._set_access_token(access_token)
        if refresh_token:
            self.refresh_token_value = refresh_token
        return True, ""

    def refresh_access_token(self) -> Tuple[bool, str]:
        """Proactively refresh the access token using the stored refresh token.

        Public wrapper for periodic renewal: the server does not rotate the
        refresh token (verified by probe), so this is safe to call from
        multiple processes on multiple machines sharing the same account.
        Returns (ok, err); on success self.access_token is updated.
        """
        return self._refresh_access_token()

    def _auth_error_message(self, detail: str = "") -> str:
        if self.refresh_token_value:
            suffix = f"：{detail}" if detail else ""
            return f"光鸭 Access Token 已失效，Refresh Token 自动刷新失败{suffix}；请重新登录光鸭后在网页配置里保存新的 Token。"
        return "光鸭 Access Token 已失效或无权限，请重新登录光鸭后在网页配置里保存新的 Access Token；如能获取 Refresh Token，请一并保存。"

    def _post(self, path: str, payload: dict, *, _retry_auth: bool = True) -> dict:
        token_before = self.access_token
        resp = self.session.post(
            self._api_url(path),
            json=payload,
            timeout=self.timeout,
        )
        try:
            resp.raise_for_status()
        except requests.HTTPError as exc:
            if _retry_auth and self._is_auth_http_error(exc):
                refreshed, refresh_err = self._refresh_access_token(failed_token=token_before)
                if refreshed:
                    return self._post(path, payload, _retry_auth=False)
                raise GuangyaAuthError(self._auth_error_message(refresh_err)) from exc
            if self._is_auth_http_error(exc):
                raise GuangyaAuthError(self._auth_error_message()) from exc
            raise
        return resp.json()

    def _post_first_available(self, paths: List[str], payload: dict) -> dict:
        key = tuple(paths)
        cache = getattr(self, "_resolved_endpoints", None)
        ordered_paths = list(paths)
        if cache is not None and key in cache:
            preferred = cache[key]
            ordered_paths = [preferred] + [p for p in paths if p != preferred]
        last_404: Optional[requests.HTTPError] = None
        for path in ordered_paths:
            try:
                result = self._post(path, payload)
                if cache is not None:
                    cache[key] = path
                return result
            except requests.HTTPError as exc:
                status_code = getattr(getattr(exc, "response", None), "status_code", None)
                if status_code == 404:
                    if cache is not None and cache.get(key) == path:
                        cache.pop(key, None)
                    last_404 = exc
                    continue
                raise
        if last_404 is not None:
            raise last_404
        return self._post(paths[-1], payload)

    def fs_files(self, parent_id: str = "", page: int = 0, page_size: int = 100, cursor=None) -> dict:
        # 注意：请求里带 resType=2 会被服务端当成「只看文件夹」过滤（纯文件目录返回空），
        # 定位文件会永远失败；不过滤、由调用方按 item.resType 自行区分文件/目录。
        payload = {
            "parentId": str(parent_id or ""),
            "page": int(page or 0),
            "pageSize": int(page_size or 100),
            "needSubFolderStat": True,
            "orderBy": 0,
            "sortType": 0,
        }
        if cursor is not None:
            payload["cursor"] = cursor
        return self._post_first_available(
            [
                "/userres/v1/file/get_file_list",
                "file/fs_files",
            ],
            payload,
        )

    @staticmethod
    def _ok(data: dict) -> bool:
        if not isinstance(data, dict):
            return False
        code = data.get("code")
        msg = str(data.get("msg") or "").lower()
        return code in (None, 0, "0") and (not msg or msg == "success")

    @staticmethod
    def _message(data: dict, default: str = "未知错误") -> str:
        if isinstance(data, dict):
            return str(data.get("msg") or data.get("message") or default)
        return default

    @staticmethod
    def _normalize_item(item: dict) -> dict:
        file_id = str(item.get("fileId") or item.get("id") or "").strip()
        name = str(item.get("fileName") or item.get("name") or file_id).strip()
        size = item.get("fileSize", item.get("size", 0))
        res_type = item.get("resType")
        is_dir = bool(item.get("isDir") or item.get("is_dir") or res_type == 2)
        return {
            "id": file_id,
            "name": name,
            "size": size,
            "is_dir": is_dir,
            "raw": item,
        }

    @staticmethod
    def _folder_name_aliases(name: str) -> set:
        raw = str(name or "").strip()
        aliases = {raw} if raw else set()
        for sep in ("：", ":"):
            if sep in raw:
                tail = raw.rsplit(sep, 1)[-1].strip()
                if tail:
                    aliases.add(tail)
        if raw.startswith("来自"):
            tail = raw[2:].lstrip("：: ").strip()
            if tail:
                aliases.add(tail)
        return aliases

    @staticmethod
    def _extract_items(data: dict) -> List[dict]:
        if not isinstance(data, dict):
            return []
        payload = data.get("data") or {}
        if isinstance(payload, list):
            return [item for item in payload if isinstance(item, dict)]
        if not isinstance(payload, dict):
            return []
        for key in ("list", "records", "items", "files", "data"):
            items = payload.get(key)
            if isinstance(items, list):
                return [item for item in items if isinstance(item, dict)]
        return []

    def _find_child_dir_id(self, parent_id: str, part: str) -> Tuple[str, str]:
        part_aliases = self._folder_name_aliases(part)
        try:
            items = self._fs_files_all(parent_id, strict=True)
        except GuangyaAuthError:
            raise
        except Exception as exc:
            return "", str(exc) or f"读取目录失败：{part}"
        for item in items:
            if not item.get("is_dir"):
                continue
            if self._folder_name_aliases(item.get("name") or "").intersection(part_aliases):
                return str(item.get("id") or "").strip(), ""
        return "", ""

    def resolve_folder_path(self, folder_path: str, parent_id: str = "") -> Tuple[str, str]:
        parts = [
            part.strip()
            for part in re.split(r"[\\/]+", str(folder_path or "").strip().strip("/\\"))
            if part.strip()
        ]
        if not parts:
            return "", "目录路径为空"

        current_parent = str(parent_id or "").strip()
        for idx, part in enumerate(parts):
            matched_id, err = self._find_child_dir_id(current_parent, part)
            if err:
                return "", err
            if not matched_id:
                return "", f"未找到光鸭目录：{'/'.join(parts[:idx + 1])}"
            current_parent = matched_id
        return current_parent, ""

    def ensure_folder_path(self, folder_path: str, parent_id: str = "") -> Tuple[str, str]:
        parts = [
            part.strip()
            for part in re.split(r"[\\/]+", str(folder_path or "").strip().strip("/\\"))
            if part.strip()
        ]
        current_parent = str(parent_id or "").strip()
        for part in parts:
            matched_id, err = self._find_child_dir_id(current_parent, part)
            if err:
                return "", err
            if not matched_id:
                created = self._post(
                    "/userres/v1/file/create_dir",
                    {"parentId": current_parent, "dirName": part, "failIfNameExist": True},
                )
                if not self._ok(created) and str(created.get("code")) != "159":
                    return "", self._message(created, f"创建目录失败：{part}")
                payload = created.get("data") if isinstance(created.get("data"), dict) else {}
                matched_id = str(payload.get("fileId") or payload.get("id") or "").strip()
                if not matched_id:
                    matched_id, refresh_err = self._find_child_dir_id(current_parent, part)
                    if refresh_err:
                        return "", refresh_err
            if not matched_id:
                return "", f"光鸭目录缺少 ID：{part}"
            current_parent = matched_id
        return current_parent, ""

    def flash_import_file(self, *, parent_id: str, file_name: str, size: int, gcid: str) -> dict:
        if not self.access_token:
            return {"success": False, "message": "未配置光鸭 Access Token"}
        file_name = str(file_name or "").strip()
        gcid = str(gcid or "").strip()
        try:
            file_size = int(size or 0)
        except Exception:
            file_size = 0
        if not file_name or file_size <= 0 or not gcid:
            return {"success": False, "message": "秒传条目缺少文件名、size 或 gcid"}
        task_data = self._post(
            "/userres/v1/get_res_center_token",
            {
                "capacity": 2,
                "name": file_name,
                "res": {"fileSize": file_size},
                "parentId": str(parent_id or "").strip(),
            },
        )
        payload = task_data.get("data") if isinstance(task_data.get("data"), dict) else {}
        task_id = str(payload.get("taskId") or "").strip()
        if not task_id:
            return {"success": False, "message": self._message(task_data, "创建光鸭上传任务失败")}
        flash_data = self._post(
            "/userres/v1/check_can_flash_upload",
            {"taskId": task_id, "gcid": gcid},
        )
        flash_payload = flash_data.get("data") if isinstance(flash_data.get("data"), dict) else {}
        if not bool(flash_payload.get("canFlashUpload")):
            try:
                self._post("/userres/v1/file/delete_upload_task", {"taskIds": [task_id]})
            except Exception:
                pass
            return {"success": False, "not_found": True, "message": "光鸭未命中该 GCID，无法秒传"}
        final_task_id = str(flash_payload.get("taskId") or task_id).strip()
        for _ in range(30):
            status_data = self._post("/userres/v1/file/get_info_by_task_id", {"taskId": final_task_id})
            if isinstance(status_data.get("data"), dict):
                return {"success": True, "message": "光鸭秒传完成", "data": status_data.get("data")}
            if str(status_data.get("code")) not in ("145", "146", "155", "163"):
                return {"success": False, "message": self._message(status_data, "光鸭秒传确认失败")}
            time.sleep(1)
        return {"success": False, "message": "光鸭秒传确认超时"}

    @staticmethod
    def _flash_import_target_path(path: str) -> str:
        """Drop library/year prefixes while keeping the media folder itself."""
        normalized = str(path or "").strip().replace("\\", "/").strip("/")
        parts = [part for part in normalized.split("/") if part]
        for index, part in enumerate(parts[:-1]):
            if re.search(r"\{(?:tmdb|tvdb|imdb)-[^{}]+\}", part, re.IGNORECASE):
                return "/".join(parts[index:])
        return "/".join(parts)

    def import_flash_json(self, entries, *, target_cid: str = "", progress_cb=None) -> dict:
        raw_entries = entries if isinstance(entries, list) else [entries]
        result = {"success": True, "total": 0, "imported": 0, "not_found": 0, "failed": 0, "items": []}
        folder_cache = {"": str(target_cid or "").strip()}
        for position, raw in enumerate(raw_entries, 1):
            if not isinstance(raw, dict):
                result["failed"] += 1
                result["items"].append({"success": False, "message": "条目不是 JSON 对象"})
                if callable(progress_cb):
                    progress_cb({**result, "processed": position, "input_total": len(raw_entries)})
                continue
            result["total"] += 1
            path = self._flash_import_target_path(raw.get("path"))
            file_name = path.rsplit("/", 1)[-1] if path else ""
            folder_path = path.rsplit("/", 1)[0] if "/" in path else ""
            parent_id = folder_cache.get(folder_path)
            if parent_id is None:
                parent_id, folder_err = self.ensure_folder_path(folder_path, parent_id=target_cid)
                if not parent_id and folder_path:
                    result["failed"] += 1
                    result["items"].append({"path": path, "success": False, "message": folder_err})
                    if callable(progress_cb):
                        progress_cb({**result, "processed": position, "input_total": len(raw_entries)})
                    continue
                folder_cache[folder_path] = parent_id
            item_result = self.flash_import_file(
                parent_id=parent_id or target_cid,
                file_name=file_name,
                size=raw.get("size"),
                gcid=raw.get("gcid"),
            )
            result["items"].append({"path": path, **item_result})
            if item_result.get("success"):
                result["imported"] += 1
            elif item_result.get("not_found"):
                result["not_found"] += 1
            else:
                result["failed"] += 1
            if callable(progress_cb):
                progress_cb({**result, "processed": position, "input_total": len(raw_entries)})
        result["success"] = result["failed"] == 0 and result["not_found"] == 0
        return result

    def _share_access_token(self, share_id: str, code: str = "") -> Tuple[str, str]:
        data = self._public_post(
            "/userres/v1/get_share_access_token",
            {"shareId": share_id, "code": code or ""},
            timeout=self.timeout,
        )
        if not self._ok(data):
            return "", self._message(data, "获取分享访问令牌失败")
        token = str((data.get("data") or {}).get("accessToken") or "").strip()
        if not token:
            return "", "获取分享访问令牌失败：接口未返回 accessToken"
        return token, ""

    @staticmethod
    def _pagination_done(data: dict, batch_len: int, total_collected: int, page_size: int = 100):
        payload = data.get("data") if isinstance(data, dict) and isinstance(data.get("data"), dict) else {}
        if "hasMore" in payload:
            has_more = payload.get("hasMore")
            if has_more is False or has_more is None:
                return True, None
        total = payload.get("total")
        if total is not None and not isinstance(total, bool):
            try:
                if total_collected >= int(total):
                    return True, None
            except (TypeError, ValueError):
                pass
        if batch_len < page_size:
            return True, None
        if "cursor" in payload and payload.get("cursor") is not None:
            return False, payload.get("cursor")
        return False, None

    @staticmethod
    def _is_transient_share_error(msg: str) -> bool:
        low = str(msg or "").lower()
        return any(tok in low for tok in ("频繁", "限流", "繁忙", "稍后", "超时", "rate", "too many", "timeout"))

    def _share_files_list(self, access_token: str, parent_id: str = "") -> Tuple[List[dict], str]:
        items = []
        seen = set()
        seen_cursors = set()
        page = 1
        cursor = None
        while True:
            payload = {
                "accessToken": access_token,
                "parentId": parent_id or "",
                "page": page,
                "pageSize": 100,
                "orderBy": 0,
                "sortType": 0,
            }
            if cursor is not None:
                payload["cursor"] = cursor
            data = {}
            last_err = ""
            for attempt in range(3):
                try:
                    data = self._public_post(
                        "/userres/v1/get_share_page_files_list",
                        payload,
                        timeout=self.timeout,
                    )
                except requests.RequestException as exc:
                    data = {}
                    last_err = str(exc)
                    if attempt < 2:
                        time.sleep(2 * (attempt + 1))
                        continue
                    return [], last_err or "获取分享文件列表失败"
                if self._ok(data):
                    break
                last_err = self._message(data, "获取分享文件列表失败")
                if attempt < 2 and self._is_transient_share_error(last_err):
                    time.sleep(2 * (attempt + 1))
                    continue
                return [], last_err
            if not self._ok(data):
                return [], last_err or self._message(data, "获取分享文件列表失败")
            batch = [self._normalize_item(item) for item in self._extract_items(data)]
            if any(not item["id"] for item in batch):
                return [], "分享文件列表缺少文件 ID"
            new_items = [item for item in batch if item["id"] not in seen]
            if batch and not new_items:
                return [], "分享文件列表分页重复，请稍后重试"
            items.extend(new_items)
            seen.update(item["id"] for item in new_items)
            done, next_cursor = self._pagination_done(data, len(batch), len(items), page_size=100)
            if done:
                return items, ""
            if next_cursor is not None:
                if next_cursor == cursor or next_cursor in seen_cursors:
                    return [], "分享文件列表分页重复，请稍后重试"
                seen_cursors.add(next_cursor)
                cursor = next_cursor
            page += 1

    def get_download_url(self, file_id: str) -> Tuple[str, str]:
        """按文件 ID 取 CDN 签名直链（与 AList 光鸭驱动同款接口）。

        返回 (url, err)。url 优先取 signedURL，回退 downloadUrl。
        """
        file_id = str(file_id or "").strip()
        if not file_id:
            return "", "缺少文件 ID"
        if not self.access_token and not self.refresh_token_value:
            return "", "未配置光鸭 Access Token"
        try:
            data = self._post("/nd.bizuserres.s/v1/get_res_download_url", {"fileId": file_id})
        except GuangyaAuthError:
            raise
        except Exception as exc:
            return "", f"获取下载直链失败：{exc}"
        if not self._ok(data):
            return "", self._message(data, "获取下载直链失败")
        payload = data.get("data") if isinstance(data.get("data"), dict) else {}
        url = str(
            payload.get("signedURL") or payload.get("signedUrl")
            or payload.get("downloadUrl") or payload.get("downloadURL") or ""
        ).strip()
        if not url:
            return "", "下载直链接口返回为空"
        return url, ""

    def fs_rename(self, file_id: str, new_name: str) -> Tuple[bool, str]:
        file_id = str(file_id or "").strip()
        new_name = self._safe_folder_name(new_name)
        if not file_id or not new_name:
            return False, "重命名缺少文件 ID 或新名称"
        try:
            data = self._post("/userres/v1/file/rename", {"fileId": file_id, "newName": new_name})
        except GuangyaAuthError:
            raise
        except Exception as exc:
            return False, f"重命名请求失败：{exc}"
        if not self._ok(data):
            return False, self._message(data, "重命名失败")
        return True, ""

    _VIDEO_EXTENSIONS = {
        ".mp4", ".mkv", ".avi", ".mov", ".wmv", ".flv", ".ts", ".m2ts",
        ".rmvb", ".webm", ".mpg", ".mpeg", ".iso",
    }
    _SEASON_DIR_RE = re.compile(
        r"(?:S(\d{1,2})|Season[ ._-]*(\d+)|第\s*([一二三四五六七八九十\d]+)\s*季)",
        re.IGNORECASE,
    )
    _CN_DIGITS = {"一": 1, "二": 2, "三": 3, "四": 4, "五": 5,
                  "六": 6, "七": 7, "八": 8, "九": 9, "十": 10}

    @classmethod
    def _season_from_dir_name(cls, name: str) -> int:
        m = cls._SEASON_DIR_RE.search(str(name or ""))
        if not m:
            return 0
        token = next((g for g in m.groups() if g), "")
        if token.isdigit():
            return int(token)
        if token in cls._CN_DIGITS:
            return cls._CN_DIGITS[token]
        if token.startswith("十") and len(token) == 2 and token[1] in cls._CN_DIGITS:
            return 10 + cls._CN_DIGITS[token[1]]
        return 0

    @classmethod
    def _parse_episode_number(cls, name: str) -> Tuple[int, int]:
        """Return (season, episode); 0 means unknown. Episode range capped at 999."""
        stem = re.sub(r"\.[A-Za-z0-9]{1,5}$", "", str(name or "").strip())
        m = re.search(r"S(\d{1,2})\s*E(\d{1,3})(?:\s*[-~–—]\s*E?\d{1,3})?", stem, re.IGNORECASE)
        if m:
            return int(m.group(1)), int(m.group(2))
        m = re.search(r"(?:^|[^0-9A-Za-z])EP?\s*(\d{1,3})(?:[^0-9]|$)", stem, re.IGNORECASE)
        if m:
            return 0, int(m.group(1))
        m = re.search(r"第\s*(\d{1,3})\s*[集话期]", stem)
        if m:
            return 0, int(m.group(1))
        # Leading bare episode number: 09~4K / 09-4K / 09_4K / 09.4K / 09 4K / 09
        m = re.match(r"^(\d{1,3})\s*[-_.~ ]", stem)
        if m:
            return 0, int(m.group(1))
        if re.fullmatch(r"\d{1,3}", stem):
            return 0, int(stem)
        return 0, 0

    @staticmethod
    def _split_title_year(folder_name: str) -> Tuple[str, str]:
        """'嫁金钗 (2026)' -> ('嫁金钗', '2026'); year may be ''."""
        name = str(folder_name or "").strip()
        m = re.match(r"^(.*?)[\s(（]*((?:19|20)\d{2})[\s)）]*$", name)
        if m and m.group(1).strip():
            return m.group(1).strip(), m.group(2)
        return name, ""

    def _fs_files_all(self, parent_id: str, strict: bool = False) -> List[dict]:
        items: List[dict] = []
        seen = set()
        seen_cursors = set()
        page = 0
        cursor = None
        while True:
            data = {}
            last_err = ""
            for attempt in range(3 if strict else 1):
                try:
                    if cursor is not None:
                        data = self.fs_files(parent_id=parent_id, page=page, page_size=100, cursor=cursor)
                    else:
                        data = self.fs_files(parent_id=parent_id, page=page, page_size=100)
                except GuangyaAuthError:
                    raise
                except Exception as exc:
                    data = {}
                    last_err = str(exc)
                if self._ok(data):
                    break
                last_err = last_err or self._message(data, "读取目录失败")
                if attempt < 2:
                    time.sleep(2 * (attempt + 1))
            if not self._ok(data):
                if strict:
                    raise RuntimeError(
                        f"光鸭目录读取失败（fileId={parent_id or '根目录'}）：{last_err or '未知错误'}"
                    )
                break
            batch = [self._normalize_item(raw) for raw in self._extract_items(data)]
            new_items = []
            for item in batch:
                item_id = item.get("id")
                if item_id:
                    if item_id in seen:
                        continue
                    seen.add(item_id)
                new_items.append(item)
            if batch and not new_items:
                if strict:
                    raise RuntimeError(
                        f"光鸭目录读取失败（fileId={parent_id or '根目录'}）：目录列表分页重复"
                    )
                logger.warning("光鸭目录列表分页重复，已提前结束: fileId=%s", parent_id or "根目录")
                break
            items.extend(new_items)
            done, next_cursor = self._pagination_done(data, len(batch), len(items), page_size=100)
            if done:
                break
            if next_cursor is not None:
                if next_cursor == cursor or next_cursor in seen_cursors:
                    if strict:
                        raise RuntimeError(
                            f"光鸭目录读取失败（fileId={parent_id or '根目录'}）：目录列表游标未前进"
                        )
                    logger.warning("光鸭目录列表游标未前进，已提前结束: fileId=%s", parent_id or "根目录")
                    break
                seen_cursors.add(next_cursor)
                cursor = next_cursor
            page += 1
        return items

    def rename_files_with_title(self, folder_id: str, folder_name: str) -> dict:
        """Standardize transferred file names to '标题 SxxEyy.ext' inside a title folder.

        Episode numbers come from each file's own name (S01E09 / E09 / 09-4K ...);
        season comes from the file name or a Season/Sxx/第X季 parent directory.
        Files without a recognizable episode number keep their name unless they
        are the only video in their folder, in which case they become
        '标题 (年份).ext'. Rename failures never fail the transfer itself.
        """
        result = {"renamed": 0, "skipped": 0, "conflicts": 0, "failed": 0, "items": []}
        folder_id = str(folder_id or "").strip()
        base, year = self._split_title_year(self._safe_folder_name(folder_name))
        base = self._safe_folder_name(base)
        if not folder_id or not base:
            return result
        display = f"{base} ({year})" if year else base

        def walk(parent_id: str, season: int) -> None:
            entries = [item for item in self._fs_files_all(parent_id, strict=True) if item.get("id")]
            videos = [
                item for item in entries
                if not item.get("is_dir")
                and os.path.splitext(item.get("name") or "")[1].lower() in self._VIDEO_EXTENSIONS
            ]
            used = {item.get("name") for item in entries}
            planned = set()
            for item in entries:
                if item.get("is_dir"):
                    child_season = self._season_from_dir_name(item.get("name") or "")
                    walk(item["id"], child_season or season)
                    continue
                name = item.get("name") or ""
                ext = os.path.splitext(name)[1].lower()
                if ext not in self._VIDEO_EXTENSIONS:
                    continue
                file_season, episode = self._parse_episode_number(name)
                if episode:
                    season_no = file_season or season or 1
                    new_name = f"{base} S{season_no:02d}E{episode:02d}{ext}"
                elif len(videos) == 1:
                    new_name = f"{display}{ext}"
                else:
                    result["skipped"] += 1
                    continue
                if new_name == name:
                    result["skipped"] += 1
                    continue
                if (new_name in used or new_name in planned):
                    result["conflicts"] += 1
                    result["items"].append({"name": name, "target": new_name, "status": "conflict"})
                    continue
                ok, err = self.fs_rename(item["id"], new_name)
                if ok:
                    planned.add(new_name)
                    result["renamed"] += 1
                    result["items"].append({"name": name, "target": new_name, "status": "renamed"})
                else:
                    result["failed"] += 1
                    result["items"].append({"name": name, "target": new_name, "status": "failed", "message": err})

        try:
            walk(folder_id, 0)
        except GuangyaAuthError:
            raise
        except Exception as exc:
            result["failed"] += 1
            result["items"].append({"name": "", "target": "", "status": "failed", "message": str(exc)})
        return result

    @staticmethod
    def _safe_folder_name(name: str) -> str:
        # A message title is a single directory, never a relative path.
        name = re.sub(r'[<>:"/\\|?*\x00-\x1f\x7f]', " ", str(name or ""))
        name = re.sub(r"\s+", " ", name).strip(" .")
        return name.encode("utf-8")[:240].decode("utf-8", errors="ignore").rstrip(" .")

    def _plan_share_restore(
        self,
        items: List[dict],
        dest_folder_id: str,
        share_access_token: str,
    ) -> Tuple[list, int]:
        """Group share items by destination folder, merging season dirs into the
        existing one and dropping files already stored.

        Without this, every re-transfer of the same share lets the cloud create
        'Season 1 (N)' folders and 'name (N).mp4' copies. A file counts as a
        duplicate when the destination already holds a video with the same
        season+episode (parsed from its name), or — when no episode can be
        parsed — the exact same file name.
        Returns (plan, skipped) where plan = [(parent_id, [file_ids, ...]), ...].
        Raises RuntimeError when any listing call fails — silently degrading
        to a raw restore would let the cloud spawn 'Season 1 (N)' duplicates,
        which is exactly what this planner exists to prevent.
        """
        def index_folder(folder_id: str, season_hint: int) -> set:
            sigs = set()
            for entry in self._fs_files_all(folder_id, strict=True):
                if entry.get("is_dir"):
                    continue
                name = (entry.get("name") or "").strip()
                if not name:
                    continue
                file_season, episode = self._parse_episode_number(name)
                if episode:
                    sigs.add(("ep", file_season or season_hint, episode))
                sigs.add(("name", name.lower()))
            return sigs

        def find_season_dir(entries: List[dict], season: int) -> str:
            fallback = ""
            canonical = f"Season {season}".lower()
            for entry in entries:
                if not entry.get("is_dir"):
                    continue
                name = (entry.get("name") or "").strip()
                if self._season_from_dir_name(name) != season:
                    continue
                # Prefer the canonical 'Season N' folder; otherwise reuse any
                # existing season dir (including 'Season 01' or 'Season 1 (2)')
                # instead of letting the cloud spawn yet another copy.
                if name.lower() == canonical:
                    return str(entry.get("id") or "").strip()
                if not fallback:
                    fallback = str(entry.get("id") or "").strip()
            return fallback

        is_new_root = not str(dest_folder_id or "").strip()
        root_entries = [] if is_new_root else self._fs_files_all(dest_folder_id, strict=True)
        root_sigs = set() if is_new_root else index_folder(dest_folder_id, 1)
        plan: List[Tuple[object, List[str]]] = []
        skipped = 0
        for item in items:
            name = (item.get("name") or "").strip()
            item_id = str(item.get("id") or "").strip()
            if not item_id:
                continue
            if item.get("is_dir"):
                season = self._season_from_dir_name(name)
                if not season:
                    plan.append((("__season__", 0) if is_new_root else dest_folder_id, [item_id]))
                    continue
                children, cerr = self._share_files_list(share_access_token, parent_id=item_id)
                if cerr:
                    raise RuntimeError(f"读取分享目录 {name} 失败：{cerr}")
                if not children:
                    continue
                if is_new_root:
                    dest_season_id = ("__season__", season)
                    season_sigs = set()
                else:
                    dest_season_id = find_season_dir(root_entries, season)
                    if not dest_season_id:
                        dest_season_id, err = self.ensure_folder_path(
                            f"Season {season}", parent_id=dest_folder_id
                        )
                        if err or not dest_season_id:
                            raise RuntimeError(
                                f"无法确认目标季目录 Season {season}：{err or '缺少目录 ID'}"
                            )
                        # Refresh so later seasons see the folder we just ensured.
                        root_entries = self._fs_files_all(dest_folder_id, strict=True)
                    season_sigs = index_folder(dest_season_id, season)
                ids = []
                for child in children:
                    child_id = str(child.get("id") or "").strip()
                    if not child_id:
                        continue
                    if child.get("is_dir"):
                        ids.append(child_id)
                        continue
                    cname = (child.get("name") or "").strip()
                    cs, ce = self._parse_episode_number(cname)
                    if ce and ("ep", cs or season, ce) in season_sigs:
                        skipped += 1
                        continue
                    if not ce and ("name", cname.lower()) in season_sigs:
                        skipped += 1
                        continue
                    ids.append(child_id)
                if ids:
                    plan.append((dest_season_id, ids))
                continue
            fs, fe = self._parse_episode_number(name)
            if fe and ("ep", fs or 1, fe) in root_sigs:
                skipped += 1
                continue
            if not fe and ("name", name.lower()) in root_sigs:
                skipped += 1
                continue
            plan.append((("__season__", 0) if is_new_root else dest_folder_id, [item_id]))
        # Merge groups sharing the same destination, preserving order.
        merged: Dict[str, List[str]] = {}
        order: List[str] = []
        for parent_id, ids in plan:
            if parent_id not in merged:
                merged[parent_id] = []
                order.append(parent_id)
            merged[parent_id].extend(ids)
        return [(pid, merged[pid]) for pid in order], skipped

    def _restore_share_batches(self, access_token: str, dest_id: str, file_ids: List[str]) -> Tuple[bool, str, dict]:
        batch_size = max(1, int(self._RESTORE_BATCH_SIZE or 50))
        last_data: dict = {}
        for start in range(0, len(file_ids), batch_size):
            chunk = file_ids[start:start + batch_size]
            last_data = self._post(
                "/userres/v1/restore_share",
                {"accessToken": access_token, "fileIds": chunk, "parentId": dest_id},
            )
            if not self._ok(last_data):
                return False, self._message(last_data, "光鸭转存失败"), last_data
        return True, "", last_data

    def receive_share_link(
        self,
        link: str,
        target_cid: str = "",
        file_ids: Optional[List[str]] = None,
        accept_all: bool = False,
        folder_name: str = "",
    ) -> dict:
        if not self.access_token:
            return {"success": False, "message": "未配置光鸭 Access Token"}
        target_cid = str(target_cid or "").strip()
        if not target_cid:
            return {"success": False, "message": "未指定光鸭目标目录 ID"}
        share_id, code = self.parse_share_link(link)
        if not share_id:
            return {"success": False, "message": "未识别到有效的光鸭分享 ID"}

        access_token, err = self._share_access_token(share_id, code)
        if err:
            return {"success": False, "message": err}

        selected_ids = [str(item).strip() for item in (file_ids or []) if str(item).strip()]
        folder_name = self._safe_folder_name(folder_name)
        if not selected_ids or folder_name:
            items, err = self._share_files_list(access_token)
            if err:
                return {"success": False, "message": err}
            if not items:
                return {"success": False, "message": "分享文件列表为空"}
            if selected_ids:
                selected_set = set(selected_ids)
                items = [item for item in items if item.get("id") in selected_set]
                if {item.get("id") for item in items} != selected_set:
                    return {"success": False, "message": "所选分享项目已失效，请重新发送链接"}
            elif not accept_all and len(items) > 1:
                return {"success": False, "need_select": True, "items": items, "message": "分享包含多个项目"}
            selected_ids = [item["id"] for item in items if item.get("id")]

        base_target_cid = target_cid
        skipped_existing = 0
        if folder_name:
            # Replace nested shared wrapper directories (up to 3 levels). Preserve
            # season and other subdirectories, as well as every individual file name.
            for _ in range(self._MAX_WRAPPER_UNWRAP_DEPTH):
                if not (len(items) == 1 and items[0].get("is_dir") and not re.fullmatch(
                    r"(?:S\d{1,2}|Season[ ._-]*\d+|第[一二三四五六七八九十\d]+季)",
                    items[0].get("name", "").strip(), re.IGNORECASE,
                )):
                    break
                children, err = self._share_files_list(access_token, parent_id=items[0]["id"])
                if err:
                    return {"success": False, "message": err}
                if not children:
                    return {"success": False, "message": "分享文件夹为空，未转存"}
                items = children
                selected_ids = [item["id"] for item in children if item.get("id")]
            if not selected_ids:
                return {"success": False, "message": "分享文件列表缺少文件 ID"}

            # Look up existing title dir before creating anything so a failed
            # dedupe/share listing never leaves an empty title folder behind.
            existing_folder_id = ""
            try:
                existing_folder_id, lookup_err = self._find_child_dir_id(base_target_cid, folder_name)
                if lookup_err:
                    raise RuntimeError(lookup_err)
                selected_set = set(selected_ids)
                selected_items = [
                    item for item in items
                    if str(item.get("id") or "").strip() in selected_set
                ]
                plan, skipped_existing = self._plan_share_restore(
                    selected_items, existing_folder_id, access_token
                )
            except GuangyaAuthError:
                raise
            except Exception as exc:
                logger.warning("光鸭转存去重规划失败，已中止本次转存: %s", exc)
                return {
                    "success": False,
                    "message": f"光鸭去重检查失败（{exc}），为避免产生重复文件夹本次未转存，请稍后重试",
                }
            if not plan:
                target_cid = existing_folder_id or base_target_cid
                result = {
                    "success": True,
                    "message": f"光鸭转存完成，{skipped_existing} 个已存在文件已跳过",
                    "folder_name": folder_name, "target_cid": target_cid,
                    "skipped_existing": skipped_existing,
                }
                if existing_folder_id:
                    try:
                        result["rename"] = self.rename_files_with_title(existing_folder_id, folder_name)
                    except Exception as exc:
                        result["rename"] = {"renamed": 0, "skipped": 0, "conflicts": 0, "failed": 1,
                                            "items": [], "error": str(exc)}
                return result

            if existing_folder_id:
                folder_id = existing_folder_id
            else:
                folder_id, err = self.ensure_folder_path(folder_name, parent_id=base_target_cid)
                if err or not folder_id:
                    return {"success": False, "message": err or "创建标题文件夹失败"}
            target_cid = folder_id

            resolved_plan: List[Tuple[str, List[str]]] = []
            season_dir_cache: Dict[int, str] = {}
            for dest_id, ids in plan:
                if isinstance(dest_id, tuple) and len(dest_id) == 2 and dest_id[0] == "__season__":
                    season_no = int(dest_id[1] or 0)
                    if season_no <= 0:
                        resolved_plan.append((folder_id, ids))
                    else:
                        if season_no not in season_dir_cache:
                            sdir_id, serr = self.ensure_folder_path(f"Season {season_no}", parent_id=folder_id)
                            if serr or not sdir_id:
                                return {"success": False, "message": serr or f"创建季目录 Season {season_no} 失败"}
                            season_dir_cache[season_no] = sdir_id
                        resolved_plan.append((season_dir_cache[season_no], ids))
                else:
                    resolved_plan.append((dest_id, ids))

            last_data: dict = {}
            for dest_id, ids in resolved_plan:
                ok, err_msg, last_data = self._restore_share_batches(access_token, dest_id, ids)
                if not ok:
                    return {"success": False, "message": err_msg, "raw": last_data}
            data = last_data
        else:
            ok, err_msg, data = self._restore_share_batches(access_token, target_cid, selected_ids)
            if not ok:
                return {"success": False, "message": err_msg, "raw": data}
        result = {
            "success": True, "message": "光鸭转存完成", "raw": data,
            "folder_name": folder_name, "target_cid": target_cid,
        }
        if skipped_existing:
            result["skipped_existing"] = skipped_existing
        if folder_name:
            try:
                result["rename"] = self.rename_files_with_title(target_cid, folder_name)
            except Exception as exc:
                result["rename"] = {"renamed": 0, "skipped": 0, "conflicts": 0, "failed": 1,
                                    "items": [], "error": str(exc)}
        return result


# ---------------------------------------------------------------------------
# 手机号 + 短信验证码登录（与 AList 光鸭驱动同款两段式流程）。
# 关键：发码前先调 /v1/shield/captcha/init 拿 captcha_token（Authing「盾」验证码，
# 无感、无需图形验证码交互），再带 X-Captcha-Token 头发送短信验证码。
# ---------------------------------------------------------------------------

_ACCOUNT_API = "https://account.guangyapan.com"
_CLIENT_ID = "aMe-8VSlkrbQXpUR"


def _normalize_guangya_phone(phone: str) -> str:
    p = str(phone or "").strip().replace(" ", "")
    if not p:
        return ""
    if p.startswith("+86") and len(p) > 3:
        return "+86 " + p[3:]
    if p.startswith("+"):
        return p
    if p.isdigit() and len(p) == 11:
        return "+86 " + p
    return p


def _guangya_device_headers(device_id: str, captcha_token: str = "") -> dict:
    headers = {
        "accept": "application/json, text/plain, */*",
        "content-type": "application/json",
        "origin": "https://www.guangyapan.com",
        "referer": "https://www.guangyapan.com/",
        "user-agent": "Mozilla/5.0 (compatible; tg-file-monitor/Guangya-login)",
        "X-Device-Model": "chrome%2F147.0.0.0",
        "X-Device-Name": "PC-Chrome",
        "X-Device-Sign": "wdi10." + device_id + "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx",
        "X-Device-Id": device_id,
    }
    if captcha_token:
        headers["X-Captcha-Token"] = captcha_token
    return headers


def _guangya_account_error(data: dict, default: str = "请求失败") -> str:
    if isinstance(data, dict):
        msg = data.get("error_description") or data.get("error") or data.get("message")
        if msg:
            return str(msg)
    return default


def _guangya_json(resp) -> dict:
    try:
        if resp.headers.get("content-type", "").startswith("application/json"):
            data = resp.json()
            return data if isinstance(data, dict) else {}
    except Exception:
        pass
    return {}


def guangya_send_sms_code(phone: str, timeout: int = 30):
    """发送短信验证码。返回 (device_id, verification_id, error)。"""
    phone = _normalize_guangya_phone(phone)
    if not phone:
        return "", "", "手机号为空"
    device_id = uuid.uuid4().hex

    try:
        resp = requests.post(
            f"{_ACCOUNT_API}/v1/shield/captcha/init",
            json={
                "client_id": _CLIENT_ID,
                "action": "POST:/v1/auth/verification",
                "device_id": device_id,
                "meta": {
                    "username": phone,
                    "phone_number": phone,
                    "VERIFICATION_PHONE": phone,
                },
            },
            headers=_guangya_device_headers(device_id),
            timeout=timeout,
        )
        captcha_data = _guangya_json(resp)
    except Exception as exc:
        return device_id, "", f"安全验证码初始化失败：{exc}"

    captcha_token = str(captcha_data.get("captcha_token") or "").strip()
    if not captcha_token:
        return device_id, "", _guangya_account_error(captcha_data, "安全验证码获取失败（操作太频繁，请稍后再试）")

    try:
        resp2 = requests.post(
            f"{_ACCOUNT_API}/v1/auth/verification",
            json={"phone_number": phone, "target": "ANY", "client_id": _CLIENT_ID},
            headers=_guangya_device_headers(device_id, captcha_token),
            timeout=timeout,
        )
        data2 = _guangya_json(resp2)
    except Exception as exc:
        return device_id, "", f"发送验证码失败：{exc}"

    verification_id = str(data2.get("verification_id") or "").strip()
    if not verification_id:
        return device_id, "", _guangya_account_error(data2, "发送验证码失败")
    return device_id, verification_id, ""


def guangya_login_sms(phone: str, code: str, device_id: str, verification_id: str, timeout: int = 30):
    """用短信验证码登录。返回 (access_token, refresh_token, error)。"""
    phone = _normalize_guangya_phone(phone)
    code = str(code or "").strip()
    if not phone or not code or not device_id or not verification_id:
        return "", "", "缺少手机号、验证码或登录会话"

    try:
        resp = requests.post(
            f"{_ACCOUNT_API}/v1/auth/verification/verify",
            json={
                "verification_id": verification_id,
                "verification_code": code,
                "client_id": _CLIENT_ID,
            },
            headers=_guangya_device_headers(device_id),
            timeout=timeout,
        )
        data = _guangya_json(resp)
    except Exception as exc:
        return "", "", f"校验验证码失败：{exc}"

    verification_token = str(data.get("verification_token") or "").strip()
    if not verification_token:
        return "", "", _guangya_account_error(data, "验证码校验失败")

    try:
        resp2 = requests.post(
            f"{_ACCOUNT_API}/v1/auth/signin",
            json={
                "verification_code": code,
                "verification_token": verification_token,
                "username": phone,
                "client_id": _CLIENT_ID,
            },
            headers=_guangya_device_headers(device_id),
            timeout=timeout,
        )
        data2 = _guangya_json(resp2)
    except Exception as exc:
        return "", "", f"登录失败：{exc}"

    access_token = str(data2.get("access_token") or "").strip()
    refresh_token = str(data2.get("refresh_token") or "").strip()
    if not access_token:
        return "", "", _guangya_account_error(data2, "登录失败")
    return access_token, refresh_token, ""
