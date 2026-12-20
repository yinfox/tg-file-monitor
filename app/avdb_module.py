"""AVdb Open API client and watch-list automation helpers."""

from __future__ import annotations

import copy
import datetime
import json
import os
import re
import shutil
import subprocess
import threading
import time
from typing import Any, Dict, Iterable, List, Optional
from urllib.parse import urljoin

import requests


DEFAULT_AVDB_CONFIG: Dict[str, Any] = {
    "enabled": False,
    "base_url": "",
    "api_key": "",
    "downloader": "115",
    "save_path": "",
    "whitelist_keywords": "",
    "blacklist_keywords": "",
    "section_whitelist": "",
    "scan_mode": "incremental",
    "start_date": "",
    "interval_minutes": 30,
    "timeout_seconds": 20,
    "max_downloads_per_keyword": 3,
    "tasks": [],
}

DEFAULT_AVDB_TASK: Dict[str, Any] = {
    "id": "",
    "name": "",
    "enabled": True,
    "downloader": "115",
    "save_path": "",
    "whitelist_keywords": "",
    "blacklist_keywords": "",
    "section_whitelist": "",
    "scan_mode": "incremental",
    "start_date": "",
    "max_downloads_per_keyword": 3,
    "rename_rules": [],
    "traditional_to_simplified": True,
}

_STATE_LOCK = threading.Lock()


def extract_rar_archives_in_directory(root: str, *, log=None) -> dict:
    """Extract completed local RAR downloads in place, deleting only successes."""
    root_path = os.path.abspath(os.path.expanduser(str(root or "").strip()))
    result = {"scanned": 0, "extracted": 0, "failed": 0, "skipped": 0, "errors": []}
    if not root_path or not os.path.isdir(root_path):
        return result
    extractor = shutil.which("7z") or shutil.which("7zz") or shutil.which("unrar")
    if not extractor:
        result["errors"].append("未找到 7z、7zz 或 unrar")
        return result
    for dirpath, _dirnames, filenames in os.walk(root_path):
        for filename in filenames:
            if not filename.casefold().endswith(".rar"):
                continue
            archive = os.path.join(dirpath, filename)
            result["scanned"] += 1
            before = {
                os.path.join(dirpath, name)
                for name in os.listdir(dirpath)
                if name != filename
            }
            if os.path.basename(extractor).casefold().startswith("unrar"):
                command = [extractor, "x", "-o+", "-y", archive, dirpath + os.sep]
            else:
                command = [extractor, "x", "-y", f"-o{dirpath}", archive]
            try:
                completed = subprocess.run(command, capture_output=True, text=True, timeout=900)
            except (OSError, subprocess.SubprocessError) as exc:
                result["failed"] += 1
                result["errors"].append(f"{archive}: {exc}")
                continue
            if completed.returncode != 0:
                result["failed"] += 1
                detail = (completed.stderr or completed.stdout or "解压命令失败").strip().splitlines()[-1]
                result["errors"].append(f"{archive}: {detail[:300]}")
                continue
            after = {
                os.path.join(dirpath, name)
                for name in os.listdir(dirpath)
                if name != filename
            }
            if not after - before:
                result["failed"] += 1
                result["errors"].append(f"{archive}: 解压后未发现文件")
                continue
            try:
                os.remove(archive)
            except OSError as exc:
                result["failed"] += 1
                result["errors"].append(f"{archive}: 解压成功但删除原文件失败: {exc}")
                continue
            result["extracted"] += 1
            if log:
                log(f"RAR 解压成功并删除原文件: {archive}")
    return result


class AvdbApiError(RuntimeError):
    """Raised when AVdb rejects a request or returns an unusable response."""


def normalize_avdb_config(raw: Optional[dict]) -> dict:
    cfg = copy.deepcopy(DEFAULT_AVDB_CONFIG)
    raw_cfg = raw if isinstance(raw, dict) else {}
    if raw_cfg:
        cfg.update(raw_cfg)

    cfg["enabled"] = _as_bool(cfg.get("enabled"))
    cfg["base_url"] = str(cfg.get("base_url") or DEFAULT_AVDB_CONFIG["base_url"]).strip().rstrip("/")
    cfg["api_key"] = str(cfg.get("api_key") or "").strip()
    cfg["downloader"] = str(cfg.get("downloader") or "115").strip() or "115"
    cfg["save_path"] = str(cfg.get("save_path") or "").strip()
    legacy_watch_codes = str(cfg.get("watch_codes") or "").strip()
    cfg["whitelist_keywords"] = str(cfg.get("whitelist_keywords") or legacy_watch_codes).strip()
    cfg["blacklist_keywords"] = str(cfg.get("blacklist_keywords") or "").strip()
    cfg["section_whitelist"] = str(cfg.get("section_whitelist") or "").strip()
    cfg.pop("watch_codes", None)
    raw_scan_mode = str(raw_cfg.get("scan_mode") or "").strip().lower()
    if raw_scan_mode not in {"full", "incremental", "since_date"}:
        raw_scan_mode = "since_date" if raw_cfg.get("start_date") else "incremental"
    cfg["scan_mode"] = raw_scan_mode
    cfg["start_date"] = normalize_date_text(cfg.get("start_date"))
    cfg.pop("end_date", None)
    cfg["interval_minutes"] = _bounded_int(cfg.get("interval_minutes"), 30, 1, 24 * 60)
    cfg["timeout_seconds"] = _bounded_int(cfg.get("timeout_seconds"), 20, 3, 120)
    raw_max = raw_cfg.get("max_downloads_per_keyword", raw_cfg.get("max_downloads_per_code"))
    cfg["max_downloads_per_keyword"] = _bounded_int(
        raw_max if raw_max is not None else cfg.get("max_downloads_per_keyword"),
        3,
        1,
        50,
    )
    cfg.pop("max_downloads_per_code", None)
    raw_tasks = raw_cfg.get("tasks")
    if "tasks" in raw_cfg and isinstance(raw_tasks, list):
        cfg["tasks"] = _normalize_avdb_tasks(raw_tasks)
    else:
        legacy_task = {
            "id": "default",
            "name": "默认任务",
            "enabled": True,
            "downloader": cfg["downloader"],
            "save_path": cfg["save_path"],
            "whitelist_keywords": cfg["whitelist_keywords"],
            "blacklist_keywords": cfg["blacklist_keywords"],
            "section_whitelist": cfg["section_whitelist"],
            "scan_mode": cfg["scan_mode"],
            "start_date": cfg["start_date"],
            "max_downloads_per_keyword": cfg["max_downloads_per_keyword"],
        }
        cfg["tasks"] = _normalize_avdb_tasks([legacy_task])

    if cfg["tasks"]:
        first_task = cfg["tasks"][0]
        for key in (
            "downloader",
            "save_path",
            "whitelist_keywords",
            "blacklist_keywords",
            "section_whitelist",
            "scan_mode",
            "start_date",
            "max_downloads_per_keyword",
        ):
            cfg[key] = first_task[key]
    return cfg


def _normalize_avdb_tasks(raw_tasks: list) -> List[dict]:
    tasks: List[dict] = []
    used_ids = set()
    for index, raw_task in enumerate(raw_tasks):
        if not isinstance(raw_task, dict):
            continue
        task = copy.deepcopy(DEFAULT_AVDB_TASK)
        task.update(raw_task)
        raw_id = re.sub(r"[^a-zA-Z0-9_-]+", "-", str(task.get("id") or "").strip()).strip("-")
        task_id = raw_id[:64] or f"task-{index + 1}"
        base_id = task_id
        suffix = 2
        while task_id.casefold() in used_ids:
            task_id = f"{base_id[:56]}-{suffix}"
            suffix += 1
        used_ids.add(task_id.casefold())
        task["id"] = task_id
        task["name"] = str(task.get("name") or f"任务 {index + 1}").strip()[:80] or f"任务 {index + 1}"
        task["enabled"] = _as_bool(task.get("enabled"))
        task["downloader"] = str(task.get("downloader") or "115").strip() or "115"
        task["save_path"] = str(task.get("save_path") or "").strip()
        task["whitelist_keywords"] = str(task.get("whitelist_keywords") or "").strip()
        task["blacklist_keywords"] = str(task.get("blacklist_keywords") or "").strip()
        task["section_whitelist"] = str(task.get("section_whitelist") or "").strip()
        scan_mode = str(task.get("scan_mode") or "incremental").strip().lower()
        task["scan_mode"] = scan_mode if scan_mode in {"full", "incremental", "since_date"} else "incremental"
        task["start_date"] = normalize_date_text(task.get("start_date"))
        raw_rules = task.get("rename_rules")
        if isinstance(raw_rules, str):
            raw_rules = raw_rules.splitlines()
        rules = []
        for rule in raw_rules if isinstance(raw_rules, list) else []:
            if isinstance(rule, dict):
                pattern = str(rule.get("pattern") or "")
                replacement = str(rule.get("replacement") or "")
            else:
                parts = str(rule).split("=>", 1)
                if len(parts) != 2:
                    continue
                pattern, replacement = parts[0].strip(), parts[1].strip()
            if pattern:
                rules.append({"pattern": pattern, "replacement": replacement})
        task["rename_rules"] = rules
        task["traditional_to_simplified"] = _as_bool(task.get("traditional_to_simplified", True))
        task["max_downloads_per_keyword"] = _bounded_int(
            task.get("max_downloads_per_keyword"), 3, 1, 50
        )
        tasks.append(task)
    return tasks


def parse_whitelist_keywords(raw: Any) -> List[str]:
    if isinstance(raw, (list, tuple, set)):
        parts: Iterable[Any] = raw
    else:
        parts = re.split(r"[\r\n,;，；]+", str(raw or ""))

    result: List[str] = []
    seen = set()
    for value in parts:
        code = re.sub(r"\s+", " ", str(value or "")).strip()
        if not code:
            continue
        key = code.casefold()
        if key in seen:
            continue
        seen.add(key)
        result.append(code)
    return result


def parse_section_whitelist(raw: Any) -> List[str]:
    return parse_whitelist_keywords(raw)


def candidate_matches_blacklist(candidate: dict, blacklist: Any) -> bool:
    terms = parse_whitelist_keywords(blacklist)
    if not terms:
        return False
    haystack = " ".join(str(candidate.get(key) or "") for key in ("number", "title")).casefold()
    return any(term.casefold() in haystack for term in terms)


def extract_section_options(stats_payload: Any) -> List[dict]:
    if not isinstance(stats_payload, dict):
        return []
    raw_tables = stats_payload.get("tables")
    if not isinstance(raw_tables, list):
        raw_tables = []
    grouped: Dict[str, dict] = {}
    for raw in raw_tables:
        if not isinstance(raw, dict):
            continue
        name = str(raw.get("alias") or raw.get("section") or "").strip()
        if not name:
            continue
        key = name.casefold()
        entry = grouped.setdefault(key, {"name": name, "count": 0, "sites": []})
        try:
            entry["count"] += max(0, int(raw.get("count") or 0))
        except (TypeError, ValueError):
            pass
        site = str(raw.get("site") or "").strip()
        if site and site not in entry["sites"]:
            entry["sites"].append(site)
    return sorted(grouped.values(), key=lambda entry: (-int(entry.get("count") or 0), entry["name"]))


def extract_torrent_candidates(payload: Any) -> List[dict]:
    """Extract AVdb article tids while tolerating different response envelopes."""
    found: List[dict] = []
    seen_tids = set()
    seen_magnets = set()

    metadata_keys = {
        "number": ("number", "code", "article_number", "dvd_id"),
        "title": ("title", "name", "article_title"),
        "date": (
            "release_date",
            "published_at",
            "post_time",
            "publish_date",
            "publication_date",
            "air_date",
            "date",
            "created_at",
        ),
        "section": ("section", "board", "forum_section"),
        "category": ("category", "type"),
        "website": ("website",),
        "site": ("site",),
    }

    def merged_metadata(obj: dict, inherited: dict) -> dict:
        merged = dict(inherited)
        for target_key, source_keys in metadata_keys.items():
            value = _first_text(obj, *source_keys)
            if value:
                merged[target_key] = value
        return merged

    def add_candidate(obj: dict, inherited: dict) -> None:
        raw_tid = obj.get("tid")
        if raw_tid in (None, ""):
            raw_tid = obj.get("article_tid")
        if raw_tid in (None, "") and obj.get("id") not in (None, ""):
            torrent_shape_keys = {"download_url", "post_time", "seeders", "number", "size_mb"}
            if len(torrent_shape_keys.intersection(obj.keys())) >= 2:
                raw_tid = obj.get("id")
        tid = _positive_int(raw_tid)
        magnet = str(obj.get("magnet") or obj.get("magnet_url") or obj.get("download_url") or "").strip()
        if tid is None and not magnet.lower().startswith("magnet:?"):
            return
        if tid is not None:
            if tid in seen_tids:
                return
            seen_tids.add(tid)
        else:
            magnet_key = magnet.casefold()
            if magnet_key in seen_magnets:
                return
            seen_magnets.add(magnet_key)

        candidate = {
            "tid": tid,
            "number": _first_text(obj, "number", "code", "article_number", "dvd_id") or inherited.get("number", ""),
            "title": _first_text(obj, "title", "name", "article_title") or inherited.get("title", ""),
            "date": normalize_date_text(
                _first_text(
                    obj,
                    "release_date",
                    "published_at",
                    "post_time",
                    "publish_date",
                    "publication_date",
                    "air_date",
                    "date",
                    "created_at",
                ) or inherited.get("date", "")
            ),
            "magnet": magnet,
            "section": _first_text(obj, "section", "board", "forum_section") or inherited.get("section", ""),
            "category": _first_text(obj, "category", "type") or inherited.get("category", ""),
            "website": _first_text(obj, "website") or inherited.get("website", ""),
            "site": _first_text(obj, "site") or inherited.get("site", ""),
        }
        for key in ("size", "size_text", "source", "website"):
            value = obj.get(key)
            if value not in (None, ""):
                candidate[key] = value
        if obj.get("size_mb") not in (None, ""):
            candidate["size"] = obj.get("size_mb")
            candidate["size_text"] = f"{obj.get('size_mb')} MB"
        if not candidate.get("source"):
            candidate["source"] = _first_text(obj, "site", "website", "section", "category")
        found.append(candidate)

    def walk(value: Any, inherited: Optional[dict] = None) -> None:
        inherited = inherited or {}
        if isinstance(value, dict):
            current_metadata = merged_metadata(value, inherited)
            add_candidate(value, current_metadata)
            for child in value.values():
                walk(child, current_metadata)
        elif isinstance(value, (list, tuple)):
            for child in value:
                walk(child, inherited)

    walk(payload)
    return found


def normalize_date_text(value: Any) -> str:
    """Normalize common AVdb date formats to YYYY-MM-DD."""
    if value in (None, ""):
        return ""
    if isinstance(value, (int, float)):
        try:
            timestamp = float(value)
            if timestamp > 10_000_000_000:
                timestamp /= 1000
            return datetime.datetime.fromtimestamp(timestamp).date().isoformat()
        except (OverflowError, OSError, TypeError, ValueError):
            return ""

    text = str(value).strip()
    if not text:
        return ""
    if re.fullmatch(r"\d{10,13}", text):
        try:
            timestamp = float(text)
            if len(text) == 13:
                timestamp /= 1000
            return datetime.datetime.fromtimestamp(timestamp).date().isoformat()
        except (OverflowError, OSError, ValueError):
            return ""
    compact_match = re.search(r"(?<!\d)(\d{4})(\d{2})(\d{2})(?!\d)", text)
    if compact_match:
        text = "-".join(compact_match.groups())
    else:
        separated_match = re.search(r"(?<!\d)(\d{4})[-/.年](\d{1,2})[-/.月](\d{1,2})(?:日)?", text)
        if not separated_match:
            return ""
        text = "-".join(separated_match.groups())
    try:
        return datetime.date.fromisoformat(text).isoformat()
    except ValueError:
        return ""


def candidate_in_date_range(candidate: dict, start_date: str = "", end_date: str = "") -> bool:
    start = normalize_date_text(start_date)
    end = normalize_date_text(end_date)
    if not start and not end:
        return True
    candidate_date = normalize_date_text((candidate or {}).get("date"))
    if not candidate_date:
        return False
    if start and candidate_date < start:
        return False
    if end and candidate_date > end:
        return False
    return True


def candidate_matches_sections(candidate: dict, sections: Any) -> bool:
    allowed = {value.casefold() for value in parse_section_whitelist(sections)}
    if not allowed:
        return True
    section = str((candidate or {}).get("section") or "").strip().casefold()
    return bool(section and section in allowed)


class AvdbClient:
    def __init__(
        self,
        base_url: str,
        api_key: str,
        *,
        timeout: int = 20,
        proxies: Optional[dict] = None,
        session: Optional[requests.Session] = None,
    ) -> None:
        self.base_url = str(base_url or "").strip().rstrip("/")
        self.api_key = str(api_key or "").strip()
        self.timeout = _bounded_int(timeout, 20, 3, 120)
        self.proxies = proxies
        self.session = session or requests.Session()

    def stats(self) -> Any:
        return self._request("GET", "/api/v1/stats")

    def search_torrents(self, keyword: str) -> Any:
        query = str(keyword or "").strip()
        return self._request("GET", "/api/v1/articles/torrents", params={"keyword": query})

    def iter_torrent_pages(self, keyword: str, *, sections=None, start_date=""):
        """Fetch bounded pages; never fall back to the unbounded legacy API."""
        params = {
            "keyword": str(keyword or "").strip(),
            "sections": json.dumps(parse_section_whitelist(sections), ensure_ascii=False),
            "start_date": normalize_date_text(start_date),
            "page_size": 100,
        }
        cursor = None
        snapshot = None
        while True:
            payload = self._request("GET", "/api/v1/automation/torrents", params=dict(params))
            data = payload.get("data") if isinstance(payload, dict) else None
            if not isinstance(data, dict) or not isinstance(data.get("items"), list):
                raise AvdbApiError("AVdb 分页接口不可用，请安装分页查询扩展；已阻止全库查询")
            if len(data["items"]) > 100:
                raise AvdbApiError("AVdb 分页响应超过请求上限")
            page_snapshot = data.get("snapshot")
            if not isinstance(page_snapshot, int) or page_snapshot < 0:
                raise AvdbApiError("AVdb 分页快照无效")
            if snapshot is not None and snapshot != page_snapshot:
                raise AvdbApiError("AVdb 分页快照发生变化")
            snapshot = page_snapshot
            next_cursor = data.get("next_cursor")
            if next_cursor is not None and (
                not isinstance(next_cursor, int) or next_cursor <= 0
                or next_cursor > snapshot or (cursor is not None and next_cursor >= cursor)
                or not data["items"]
            ):
                raise AvdbApiError("AVdb 分页游标无效，已停止扫描")
            yield data["items"]
            if next_cursor is None:
                break
            cursor = next_cursor
            params.update(cursor=cursor, snapshot=snapshot)

    def manual_download(self, tid: int, downloader: str, save_path: str, rename_rules=None, traditional_to_simplified=True) -> Any:
        parsed_tid = _positive_int(tid)
        if parsed_tid is None:
            raise AvdbApiError("tid 必须是正整数")
        return self._request(
            "GET",
            "/api/v1/articles/download/manul",
            params={
                "tid": parsed_tid,
                "downloader": str(downloader or "").strip(),
                "save_path": str(save_path or "").strip(),
                "rename_rules": rename_rules or [],
                "traditional_to_simplified": bool(traditional_to_simplified),
            },
        )

    def raw_manual_download(self, magnet: str, downloader: str, save_path: str, rename_rules=None, traditional_to_simplified=True) -> Any:
        raw_magnet = str(magnet or "").strip()
        if not raw_magnet.lower().startswith("magnet:?"):
            raise AvdbApiError("原始资源不是有效的磁力链接")
        return self._request(
            "POST",
            "/api/v1/articles/download/raw/manul",
            json={
                "magnet": raw_magnet,
                "downloader": str(downloader or "").strip() or "115",
                "save_path": str(save_path or "").strip(),
                "rename_rules": rename_rules or [],
                "traditional_to_simplified": bool(traditional_to_simplified),
            },
        )

    def _request(self, method: str, path: str, **kwargs: Any) -> Any:
        if not self.base_url:
            raise AvdbApiError("AVdb API 地址未配置")
        if not self.api_key:
            raise AvdbApiError("AVdb API Key 未配置")

        url = urljoin(self.base_url + "/", path.lstrip("/"))
        headers = dict(kwargs.pop("headers", {}) or {})
        headers["X-API-Key"] = self.api_key
        headers.setdefault("Accept", "application/json")
        try:
            response = self.session.request(
                method,
                url,
                headers=headers,
                timeout=self.timeout,
                proxies=self.proxies,
                **kwargs,
            )
        except requests.RequestException as exc:
            raise AvdbApiError(f"AVdb 请求失败：{type(exc).__name__}: {exc}") from exc

        payload: Any
        try:
            payload = response.json()
        except ValueError:
            payload = (response.text or "").strip()

        if response.status_code >= 400:
            message = _payload_message(payload) or response.reason or "请求失败"
            raise AvdbApiError(f"AVdb HTTP {response.status_code}：{message}")
        failure = _payload_failure_message(payload)
        if failure:
            raise AvdbApiError(f"AVdb 返回失败：{failure}")
        return payload


def run_avdb_automation(
    raw_config: Optional[dict],
    *,
    state_file: str,
    log_file: str,
    proxies: Optional[dict] = None,
    trigger: str = "scheduler",
    session: Optional[requests.Session] = None,
) -> dict:
    cfg = normalize_avdb_config(raw_config)
    enabled_tasks = [task for task in cfg.get("tasks", []) if task.get("enabled")]
    if not cfg.get("api_key"):
        return _empty_automation_result("AVdb API Key 未配置")
    if not enabled_tasks:
        return _empty_automation_result("没有启用的下载任务", ok=True, status="warning")
    if not cfg.get("base_url"):
        return _empty_automation_result("AVdb API 地址未配置")

    combined = {
        "ok": True,
        "status": "success",
        "message": "",
        "summary": {"checked": 0, "matched": 0, "submitted": 0, "skipped": 0, "failed": 0},
        "items": [],
        "tasks": [],
    }
    use_scoped_state = len(cfg.get("tasks", [])) > 1 or enabled_tasks[0].get("id") != "default"
    for task in enabled_tasks:
        task_cfg = dict(cfg)
        task_cfg.update(task)
        task_cfg.pop("tasks", None)
        task_result = _run_avdb_task(
            task_cfg,
            state_file=state_file,
            log_file=log_file,
            proxies=proxies,
            trigger=trigger,
            session=session,
            state_scope=task.get("id") if use_scoped_state else "",
        )
        task_name = str(task.get("name") or task.get("id") or "未命名任务")
        task_result["task_id"] = task.get("id")
        task_result["task_name"] = task_name
        combined["tasks"].append(task_result)
        combined["items"].extend([
            {**item, "task_id": task.get("id"), "task_name": task_name}
            for item in task_result.get("items", [])
        ])
        for key in combined["summary"]:
            combined["summary"][key] += int(task_result.get("summary", {}).get(key) or 0)
        if not task_result.get("ok"):
            combined["ok"] = False

    failed = combined["summary"]["failed"]
    submitted = combined["summary"]["submitted"]
    if len(combined["tasks"]) == 1 and not combined["tasks"][0].get("ok"):
        combined["status"] = str(combined["tasks"][0].get("status") or "error")
        combined["message"] = str(combined["tasks"][0].get("message") or "任务执行失败")
        return combined
    if not combined["ok"] or (failed and not submitted):
        combined["status"] = "error"
        combined["message"] = f"{len(enabled_tasks)} 个任务执行完成，提交 {submitted} 个，失败 {failed} 个"
    elif failed:
        combined["status"] = "warning"
        combined["message"] = f"{len(enabled_tasks)} 个任务执行完成，提交 {submitted} 个，失败 {failed} 个"
    else:
        combined["message"] = f"{len(enabled_tasks)} 个任务执行完成，已提交 {submitted} 个"
    return combined


def _empty_automation_result(message: str, *, ok: bool = False, status: str = "error") -> dict:
    return {
        "ok": ok,
        "status": status,
        "message": message,
        "summary": {"checked": 0, "matched": 0, "submitted": 0, "skipped": 0, "failed": 0},
        "items": [],
    }


def _run_avdb_task(
    raw_config: Optional[dict],
    *,
    state_file: str,
    log_file: str,
    proxies: Optional[dict] = None,
    trigger: str = "scheduler",
    session: Optional[requests.Session] = None,
    state_scope: str = "",
) -> dict:
    cfg = normalize_avdb_config(raw_config)
    keywords = parse_whitelist_keywords(cfg.get("whitelist_keywords"))
    blacklist = parse_whitelist_keywords(cfg.get("blacklist_keywords"))
    sections = parse_section_whitelist(cfg.get("section_whitelist"))
    summary = {
        "checked": 0,
        "matched": 0,
        "submitted": 0,
        "skipped": 0,
        "failed": 0,
    }
    result = {
        "ok": False,
        "status": "error",
        "message": "",
        "summary": summary,
        "items": [],
    }
    if not cfg.get("api_key"):
        result["message"] = "AVdb API Key 未配置"
        return result
    if not cfg.get("downloader") or not cfg.get("save_path"):
        result["message"] = "AVdb 下载器或保存路径未配置"
        return result
    if cfg.get("scan_mode") == "since_date" and not cfg.get("start_date"):
        result["message"] = "“指定日期起增量”模式必须配置开始日期"
        return result
    # Empty keywords are safe only with server-side filtering and bounded pages.
    search_keywords = keywords or [""]

    client = AvdbClient(
        cfg["base_url"],
        cfg["api_key"],
        timeout=cfg["timeout_seconds"],
        proxies=proxies,
        session=session,
    )
    with _STATE_LOCK:
        persisted_state = load_avdb_state(state_file)
        if state_scope:
            task_states = persisted_state.setdefault("tasks", {})
            if not isinstance(task_states, dict):
                task_states = {}
                persisted_state["tasks"] = task_states
            if state_scope == "default" and state_scope not in task_states:
                legacy_state = {
                    key: copy.deepcopy(persisted_state.get(key))
                    for key in (
                        "submitted_tids",
                        "submitted_magnets",
                        "seen_tids",
                        "seen_magnets",
                        "keyword_baselines",
                        "history",
                        "last_run_at",
                        "last_summary",
                    )
                    if key in persisted_state
                }
                if any(legacy_state.get(key) for key in legacy_state):
                    migrated_state = _new_avdb_state()
                    migrated_state.update(legacy_state)
                    task_states[state_scope] = migrated_state
            state = task_states.setdefault(state_scope, _new_avdb_state())
            if not isinstance(state, dict):
                state = _new_avdb_state()
                task_states[state_scope] = state
        else:
            state = persisted_state
        submitted_tids = {str(value) for value in state.setdefault("submitted_tids", [])}
        submitted_magnets = {str(value).casefold() for value in state.setdefault("submitted_magnets", [])}
        seen_tids = {str(value) for value in state.setdefault("seen_tids", [])}
        seen_magnets = {str(value).casefold() for value in state.setdefault("seen_magnets", [])}
        keyword_baselines = state.setdefault("keyword_baselines", {})
        if not isinstance(keyword_baselines, dict):
            keyword_baselines = {}
            state["keyword_baselines"] = keyword_baselines
        history = state.setdefault("history", [])

        def checkpoint():
            state["submitted_tids"] = sorted(submitted_tids)
            state["submitted_magnets"] = sorted(submitted_magnets)
            state["seen_tids"] = sorted(seen_tids)
            state["seen_magnets"] = sorted(seen_magnets)
            state["keyword_baselines"] = keyword_baselines
            state["history"] = history[-500:]
            save_avdb_state(state_file, persisted_state)

        for keyword in search_keywords:
            summary["checked"] += 1
            baseline_key = keyword.casefold()
            initializing = cfg["scan_mode"] == "incremental" and baseline_key not in keyword_baselines
            submitted_for_keyword = 0
            candidate_count = 0
            baseline_count = 0
            successful = []
            matched_keyword = False
            raw_count = section_count = allowed_count = 0
            try:
                pages = client.iter_torrent_pages(
                    keyword, sections=sections,
                    start_date=cfg["start_date"] if cfg["scan_mode"] == "since_date" else "",
                )
                for page in pages:
                    raw_candidates = extract_torrent_candidates(page)
                    raw_count += len(raw_candidates)
                    for candidate in raw_candidates:
                        # Defense in depth for servers with imperfect filters.
                        if not candidate_matches_sections(candidate, sections):
                            continue
                        section_count += 1
                        if candidate_matches_blacklist(candidate, blacklist):
                            continue
                        allowed_count += 1
                        if cfg["scan_mode"] == "since_date" and not candidate_in_date_range(candidate, cfg["start_date"], ""):
                            continue
                        candidate_count += 1
                        tid = candidate.get("tid")
                        magnet = str(candidate.get("magnet") or "").strip().casefold()
                        if initializing:
                            if tid is not None:
                                seen_tids.add(str(tid))
                            elif magnet:
                                seen_magnets.add(magnet)
                            baseline_count += 1
                            summary["skipped"] += 1
                            continue
                        if not matched_keyword:
                            summary["matched"] += 1
                            matched_keyword = True
                        if cfg["scan_mode"] == "incremental" and (
                            (tid is not None and str(tid) in seen_tids)
                            or (tid is None and magnet in seen_magnets)
                        ):
                            summary["skipped"] += 1
                            continue
                        if (tid is not None and str(tid) in submitted_tids) or (tid is None and magnet in submitted_magnets):
                            summary["skipped"] += 1
                            continue
                        if tid is not None:
                            response = client.manual_download(tid, cfg["downloader"], cfg["save_path"], cfg.get("rename_rules"), cfg.get("traditional_to_simplified", True))
                            submitted_tids.add(str(tid))
                            seen_tids.add(str(tid))
                        else:
                            response = client.raw_manual_download(candidate["magnet"], cfg["downloader"], cfg["save_path"], cfg.get("rename_rules"), cfg.get("traditional_to_simplified", True))
                            submitted_magnets.add(magnet)
                            seen_magnets.add(magnet)
                        submitted_for_keyword += 1
                        summary["submitted"] += 1
                        # Keep IPC/UI results bounded, and persist accepted downloads
                        # before requesting the next page or risking process timeout.
                        if len(successful) < 10:
                            successful.append({**candidate, "response": _compact_payload(response)})
                        checkpoint()
                        if keywords and submitted_for_keyword >= cfg["max_downloads_per_keyword"]:
                            break
                    if keywords and submitted_for_keyword >= cfg["max_downloads_per_keyword"]:
                        break
                if initializing and allowed_count:
                    keyword_baselines[baseline_key] = {
                        "keyword": keyword, "initialized_at": _timestamp(),
                        "resource_count": baseline_count,
                    }
                    item = {"keyword": keyword, "status": "baseline", "message": f"增量基线已建立，记录当前 {baseline_count} 条资源；本次不下载历史"}
                elif submitted_for_keyword:
                    item = {"keyword": keyword, "status": "success", "message": f"已提交下载 {submitted_for_keyword} 个", "candidates": successful}
                elif raw_count and not allowed_count:
                    message = (f"查询到 {section_count} 条板块资源，但均命中黑名单：{'、'.join(blacklist)}" if section_count and blacklist else f"查询到 {raw_count} 条资源，但均不属于板块白名单：{'、'.join(sections)}")
                    item = {"keyword": keyword, "status": "filtered", "message": message}
                elif allowed_count and not candidate_count:
                    item = {"keyword": keyword, "status": "filtered", "message": f"没有 {cfg['start_date']} 当日及之后的资源"}
                elif not candidate_count:
                    item = {"keyword": keyword, "status": "pending", "message": "暂未查询到可下载资源"}
                else:
                    message = {"full": "匹配资源均已提交过", "incremental": "未发现基线之后的新资源", "since_date": "指定日期起的匹配资源均已提交过"}[cfg["scan_mode"]]
                    item = {"keyword": keyword, "status": "skipped", "message": message}
                result["items"].append(item)
                _append_history(history, item, trigger)
                checkpoint()
            except Exception as exc:
                summary["failed"] += 1
                item = {"keyword": keyword, "status": "error", "message": str(exc)}
                result["items"].append(item)
                _append_history(history, item, trigger)
                checkpoint()

        state["submitted_tids"] = sorted(
            submitted_tids,
            key=lambda value: (0, int(value)) if value.isdigit() else (1, value),
        )
        state["submitted_magnets"] = sorted(submitted_magnets)
        state["seen_tids"] = sorted(
            seen_tids,
            key=lambda value: (0, int(value)) if value.isdigit() else (1, value),
        )
        state["seen_magnets"] = sorted(seen_magnets)
        state["keyword_baselines"] = keyword_baselines
        state["last_run_at"] = _timestamp()
        state["last_summary"] = summary
        state["history"] = history[-500:]
        save_avdb_state(state_file, persisted_state)

    log_lines = []
    for item in result["items"]:
        level = "ERROR" if item.get("status") == "error" else "INFO"
        log_lines.append(
            f"[{_timestamp()}] [{level}] trigger={trigger} task={state_scope or 'default'} "
            f"keyword={item.get('keyword') or '-'} "
            f"status={item.get('status') or '-'} message={item.get('message') or '-'}"
        )
    append_avdb_log(log_file, log_lines)

    if summary["failed"] and not summary["submitted"]:
        result.update(status="error", message=f"执行完成，失败 {summary['failed']} 个")
    elif summary["failed"]:
        result.update(ok=True, status="warning", message=f"已提交 {summary['submitted']} 个，失败 {summary['failed']} 个")
    else:
        result.update(ok=True, status="success", message=f"执行完成，已提交 {summary['submitted']} 个")
    return result


def load_avdb_state(path: str) -> dict:
    try:
        with open(path, "r", encoding="utf-8") as handle:
            data = json.load(handle)
        if isinstance(data, dict):
            return data
    except (OSError, ValueError, TypeError):
        pass
    return _new_avdb_state()


def _new_avdb_state() -> dict:
    return {
        "submitted_tids": [],
        "submitted_magnets": [],
        "seen_tids": [],
        "seen_magnets": [],
        "keyword_baselines": {},
        "history": [],
    }


def save_avdb_state(path: str, state: dict) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp_path = f"{path}.tmp.{os.getpid()}.{threading.get_ident()}.{time.time_ns()}"
    try:
        with open(tmp_path, "w", encoding="utf-8") as handle:
            json.dump(state, handle, ensure_ascii=False, indent=2)
        os.replace(tmp_path, path)
    finally:
        try:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
        except OSError:
            pass


def reset_avdb_state(path: str) -> None:
    with _STATE_LOCK:
        save_avdb_state(path, _new_avdb_state())


def append_avdb_log(path: str, lines: Iterable[str]) -> None:
    clean_lines = [str(line).rstrip() for line in lines if str(line).strip()]
    if not clean_lines:
        return
    try:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        with open(path, "a", encoding="utf-8") as handle:
            handle.write("\n".join(clean_lines) + "\n")
        try:
            from .log_utils import trim_log_file_if_needed
        except ImportError:
            from log_utils import trim_log_file_if_needed
        trim_log_file_if_needed(path)
    except OSError:
        pass


def _append_history(history: list, item: dict, trigger: str) -> None:
    if str(item.get("status") or "") != "success":
        return
    history.append({
        "at": _timestamp(),
        "trigger": str(trigger or "scheduler"),
        "keyword": str(item.get("keyword") or ""),
        "status": str(item.get("status") or ""),
        "message": str(item.get("message") or ""),
        "candidates": item.get("candidates") if isinstance(item.get("candidates"), list) else [],
    })


def _as_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    return str(value or "").strip().lower() in {"1", "true", "yes", "on"}


def _bounded_int(value: Any, default: int, minimum: int, maximum: int) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        parsed = default
    return max(minimum, min(parsed, maximum))


def _positive_int(value: Any) -> Optional[int]:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed > 0 else None


def _first_text(obj: dict, *keys: str) -> str:
    for key in keys:
        value = obj.get(key)
        if value not in (None, ""):
            return str(value).strip()
    return ""


def _payload_message(payload: Any) -> str:
    if isinstance(payload, dict):
        for key in ("detail", "message", "msg", "error"):
            value = payload.get(key)
            if isinstance(value, str) and value.strip():
                return value.strip()
            if isinstance(value, (dict, list)):
                return _compact_payload(value)
    if isinstance(payload, str):
        return payload[:500]
    return ""


def _payload_failure_message(payload: Any) -> str:
    if not isinstance(payload, dict):
        return ""
    if payload.get("success") is False or payload.get("ok") is False:
        return _payload_message(payload) or "操作失败"
    status = str(payload.get("status") or "").strip().lower()
    if status in {"error", "failed", "failure"}:
        return _payload_message(payload) or status
    code = payload.get("code")
    if code is not None:
        try:
            numeric_code = int(code)
        except (TypeError, ValueError):
            numeric_code = None
        if numeric_code is not None and numeric_code not in {0, 1, 200}:
            return _payload_message(payload) or f"code={numeric_code}"
    return ""


def _compact_payload(payload: Any, max_length: int = 500) -> str:
    try:
        text = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    except (TypeError, ValueError):
        text = str(payload)
    return text[:max_length]


def _timestamp() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())
