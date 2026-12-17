"""Application version comparison, remote update check, and release-check payload service.

Extracted from ``app/app.py`` while preserving full symbol compatibility via
re-exports in ``app/app.py``.
"""

from __future__ import annotations

import base64
import copy
import datetime
import hashlib
import html
import io
import json
import math
import os
import re
import signal
import sys
import threading
import urllib
import uuid
from collections import Counter, defaultdict, deque
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple
from urllib.parse import quote, unquote, urlencode, urlparse, urlsplit, urlunsplit


def _app():
    mod = sys.modules.get("app.app")
    if mod is None:
        import app.app as mod
    return mod


def _extract_version_candidate(value) -> str:
    if value is None:
        return ""
    if isinstance(value, dict):
        for key in ("latest_version", "version", "tag_name", "name"):
            candidate = _app()._extract_version_candidate(value.get(key))
            if candidate:
                return candidate
        return ""
    text = str(value or "").strip()
    if not text:
        return ""
    match = _app()._VERSION_PATTERN.search(text)
    if match:
        return match.group(1).strip()
    return text[1:].strip() if text.lower().startswith("v") else text


def _version_key(version: str) -> tuple:
    candidate = _app()._extract_version_candidate(version)
    if not candidate:
        return ()
    main = re.split(r'[-+]', candidate, maxsplit=1)[0]
    parts = main.split(".")
    if len(parts) < 3:
        return ()
    numbers = []
    for part in parts[:4]:
        match = re.match(r'\d+', part)
        if not match:
            return ()
        numbers.append(int(match.group(0)))
    while len(numbers) < 4:
        numbers.append(0)
    return tuple(numbers)


def _compare_versions(left: str, right: str) -> int:
    left_key = _app()._version_key(left)
    right_key = _app()._version_key(right)
    if not left_key or not right_key:
        return 0
    if left_key == right_key:
        return 0
    return 1 if left_key > right_key else -1


def _version_check_disabled() -> bool:
    raw = os.environ.get("TG_VERSION_CHECK_DISABLED") or os.environ.get("VERSION_CHECK_DISABLED") or ""
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _version_check_sources() -> list:
    sources = ["github_release", "docker", "github_raw"]
    raw = (os.environ.get("TG_VERSION_CHECK_SOURCES") or "").strip()
    if raw:
        sources = [item.strip().lower() for item in re.split(r'[\s,]+', raw) if item.strip()]
    if (os.environ.get("TG_VERSION_CHECK_URL") or "").strip() and "custom" not in sources:
        sources.insert(0, "custom")
    return sources


def _fetch_version_url(url: str, config: Optional[dict] = None, timeout: Optional[int] = None):
    headers = {
        "Accept": "application/json,text/plain,*/*",
        "User-Agent": f"tg-file-monitor/{_app().VERSION}",
    }
    resp = _app()._requests_get(
        url,
        config=config,
        proxy_scope="service",
        timeout=timeout or _app().VERSION_CHECK_TIMEOUT_SECONDS,
        headers=headers,
    )
    if getattr(resp, "status_code", 0) >= 400:
        return None, f"HTTP {resp.status_code}"
    try:
        return resp.json(), ""
    except Exception:
        return getattr(resp, "text", "") or "", ""


def _read_version_from_custom_url(config: Optional[dict] = None) -> tuple:
    url = (os.environ.get("TG_VERSION_CHECK_URL") or "").strip()
    if not url:
        return None, "未配置自定义版本地址"
    data, err = _app()._fetch_version_url(url, config=config)
    if err:
        return None, err
    version = _app()._extract_version_candidate(data)
    if not version:
        return None, "自定义版本地址未返回版本号"
    return {
        "latest_version": version,
        "source": "custom",
        "detail_url": url,
    }, ""


def _read_version_from_github_release(config: Optional[dict] = None) -> tuple:
    repo = (os.environ.get("TG_VERSION_CHECK_GITHUB_REPO") or _app().VERSION_CHECK_DEFAULT_GITHUB_REPO).strip()
    if not repo or "/" not in repo:
        return None, "GitHub 仓库配置无效"
    url = f"https://api.github.com/repos/{repo}/releases/latest"
    data, err = _app()._fetch_version_url(url, config=config)
    if err:
        return None, err
    version = _app()._extract_version_candidate(data)
    if not version:
        return None, "GitHub Release 未返回版本号"
    detail_url = data.get("html_url") if isinstance(data, dict) else ""
    return {
        "latest_version": version,
        "source": "github_release",
        "detail_url": detail_url or f"https://github.com/{repo}/releases",
    }, ""


def _read_version_from_docker_tags(config: Optional[dict] = None) -> tuple:
    repo = (os.environ.get("TG_VERSION_CHECK_DOCKER_REPO") or _app().VERSION_CHECK_DEFAULT_DOCKER_REPO).strip()
    if not repo or "/" not in repo:
        return None, "Docker 仓库配置无效"
    url = f"https://hub.docker.com/v2/repositories/{repo}/tags?page_size=100"
    data, err = _app()._fetch_version_url(url, config=config)
    if err:
        return None, err
    results = data.get("results") if isinstance(data, dict) else []
    candidates = []
    for item in results or []:
        tag_name = item.get("name") if isinstance(item, dict) else item
        version = _app()._extract_version_candidate(tag_name)
        if version and _app()._version_key(version):
            candidates.append(version)
    if not candidates:
        return None, "Docker Tags 未找到版本号"
    latest = max(candidates, key=_app()._version_key)
    return {
        "latest_version": latest,
        "source": "docker",
        "detail_url": f"https://hub.docker.com/r/{repo}/tags",
    }, ""


def _read_version_from_github_raw(config: Optional[dict] = None) -> tuple:
    repo = (os.environ.get("TG_VERSION_CHECK_GITHUB_REPO") or _app().VERSION_CHECK_DEFAULT_GITHUB_REPO).strip()
    if not repo or "/" not in repo:
        return None, "GitHub 仓库配置无效"
    raw_branch = (os.environ.get("TG_VERSION_CHECK_GITHUB_BRANCH") or "").strip()
    branches = [raw_branch] if raw_branch else ["main", "master"]
    last_err = ""
    for branch in branches:
        url = f"https://raw.githubusercontent.com/{repo}/{branch}/app/app.py"
        data, err = _app()._fetch_version_url(url, config=config)
        if err:
            last_err = err
            continue
        text = data if isinstance(data, str) else json.dumps(data, ensure_ascii=False)
        match = re.search(r'^VERSION\s*=\s*[\'"]([^\'"]+)[\'"]', text, flags=re.MULTILINE)
        version = _app()._extract_version_candidate(match.group(1) if match else text)
        if version and _app()._version_key(version):
            return {
                "latest_version": version,
                "source": "github_raw",
                "detail_url": f"https://github.com/{repo}",
            }, ""
        last_err = "源码版本文件未找到 VERSION"
    return None, last_err or "GitHub 源码版本读取失败"


def _fetch_latest_version_info(config: Optional[dict] = None) -> dict:
    readers = {
        "custom": _app()._read_version_from_custom_url,
        "github_release": _app()._read_version_from_github_release,
        "docker": _app()._read_version_from_docker_tags,
        "github_raw": _app()._read_version_from_github_raw,
    }
    candidates = []
    errors = []

    episode_name_re = re.compile(
        r"^(?P<title>.+?)\s*(?:[-–—_]\s*)?第\s*0*(?P<number>\d{1,4})\s*集"
        r"(?:\s*\[[^\]]+\])?\s*$",
        re.IGNORECASE,
    )
    for source in _app()._version_check_sources():
        reader = readers.get(source)
        if not reader:
            continue
        try:
            info, err = reader(config=config)
        except _app().requests.RequestException as exc:
            info, err = None, str(exc)
        except Exception as exc:
            info, err = None, str(exc)
        if info and _app()._version_key(info.get("latest_version")):
            candidates.append(info)
        elif err:
            errors.append(f"{source}: {err}")
    if not candidates:
        return {
            "latest_version": "",
            "source": "",
            "detail_url": "",
            "error": "；".join(errors[:3]) or "未找到可用的版本检查源",
        }
    latest = max(candidates, key=lambda item: _app()._version_key(item.get("latest_version")))
    latest["candidates"] = [
        {"source": item.get("source", ""), "version": item.get("latest_version", "")}
        for item in candidates
    ]
    return latest


def _build_version_check_payload(latest_info: Optional[dict] = None, *, current_version: Optional[str] = None) -> dict:
    current = _app()._extract_version_candidate(current_version or _app().VERSION) or (current_version or _app().VERSION)
    info = latest_info if isinstance(latest_info, dict) else {}
    latest = _app()._extract_version_candidate(info.get("latest_version")) if info else ""
    update_available = bool(latest and _app()._compare_versions(current, latest) < 0)
    success = bool(latest)
    if update_available:
        message = f"发现新版本 v{latest}，当前版本 v{current}，建议更新。"
    elif success:
        message = f"当前版本 v{current} 已是最新或高于已发布版本。"
    else:
        message = info.get("error") or "暂时无法检查最新版本。"
    return {
        "success": success,
        "current_version": current,
        "latest_version": latest,
        "update_available": update_available,
        "source": info.get("source") or "",
        "detail_url": info.get("detail_url") or "",
        "message": message,
        "checked_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        "error": "" if success else (info.get("error") or message),
    }


def _get_version_check_result(force: bool = False) -> dict:
    now = _app().time.time()
    with _app()._VERSION_CHECK_LOCK:
        cached = _app()._VERSION_CHECK_CACHE.get("payload")
        expires_at = float(_app()._VERSION_CHECK_CACHE.get("expires_at") or 0)
        if not force and cached and expires_at > now:
            return copy.deepcopy(cached)

    if _app()._version_check_disabled():
        payload = {
            "success": False,
            "current_version": _app()._extract_version_candidate(_app().VERSION) or _app().VERSION,
            "latest_version": "",
            "update_available": False,
            "source": "",
            "detail_url": "",
            "message": "版本检查已关闭。",
            "checked_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
            "error": "disabled",
        }
    else:
        config = _app().load_config()
        payload = _app()._build_version_check_payload(_app()._fetch_latest_version_info(config=config))

    with _app()._VERSION_CHECK_LOCK:
        _app()._VERSION_CHECK_CACHE["payload"] = copy.deepcopy(payload)
        _app()._VERSION_CHECK_CACHE["expires_at"] = now + _app().VERSION_CHECK_TTL_SECONDS
    return payload


__all__ = [
    "_build_version_check_payload",
    "_compare_versions",
    "_extract_version_candidate",
    "_fetch_latest_version_info",
    "_fetch_version_url",
    "_get_version_check_result",
    "_read_version_from_custom_url",
    "_read_version_from_docker_tags",
    "_read_version_from_github_raw",
    "_read_version_from_github_release",
    "_version_check_disabled",
    "_version_check_sources",
    "_version_key",
]
