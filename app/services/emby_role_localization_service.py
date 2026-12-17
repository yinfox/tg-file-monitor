"""Emby role localization, Douban celebrity role scraper/challenge solver, overview matching, and AI translation service.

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


def _contains_cjk(text: str) -> bool:
    return bool(_app()._CJK_RE.search(str(text or "")))


def _contains_latin(text: str) -> bool:
    return bool(_app()._LATIN_RE.search(str(text or "")))


def _strip_trailing_latin_alias(role_name: str) -> str:
    text = str(role_name or "").strip()
    if not text or not _app()._contains_cjk(text):
        return text
    # Drop bracketed trailing Latin aliases like "(Siu-lung-noi)".
    text = re.sub(r"[（(]\s*[A-Za-z][A-Za-z0-9 .,'’`-]{0,60}\s*[）)]\s*$", "", text).strip()
    # Drop trailing Latin tails like "小龙女Siu-lung-noi" / "杨过 YeungKuo".
    text = re.sub(r"[\s:：\-_/|·]*[A-Za-z][A-Za-z0-9 .,'’`-]{0,60}$", "", text).strip()
    return text


def _strip_role_descriptive_prefix(role_name: str) -> str:
    text = str(role_name or "").strip()
    # Drop descriptive prefix fragments like "战功的冯石将"/"神秘的张三".
    # Keep only the tail role phrase when both sides are CJK chunks.
    for _ in range(2):
        trimmed = re.sub(r"^[\u3400-\u9fff·]{2,12}的(?=[\u3400-\u9fff·]{2,10}$)", "", text).strip()
        if trimmed == text:
            break
        text = trimmed
    return text


def _format_localized_emby_role_name(role_name: str, *, prefix_mode: str = "with_prefix") -> str:
    text = re.sub(r"\s+", " ", str(role_name or "")).strip()
    if not text or not _app()._contains_cjk(text):
        return ""
    text = re.sub(r"^饰(?:演)?[\s:：-]*", "", text).strip()
    # Some overviews contain actor aliases like "梁咏琪饰"; drop trailing actor markers.
    text = re.sub(r"[\s:：-]*(?:饰演|饰)$", "", text).strip()
    text = _app()._strip_trailing_latin_alias(text)
    text = _app()._strip_role_descriptive_prefix(text)
    text = _app()._strip_role_narrative_tail(text)
    if not text or not _app()._contains_cjk(text):
        return ""
    mode = str(prefix_mode or "with_prefix").strip().lower()
    if mode == "none":
        return text
    return f"饰 {text}"


def _strip_emby_role_actor_prefix(role_name: str) -> str:
    text = re.sub(r"\s+", "", str(role_name or "")).strip()
    text = re.sub(r"^饰(?:演)?[\s:：-]*", "", text).strip()
    return re.sub(r"[\s:：-]*(?:饰演|饰)$", "", text).strip()


def _strip_role_narrative_tail(role_name: str) -> str:
    text = _app()._strip_emby_role_actor_prefix(role_name)
    text = _app()._strip_role_descriptive_prefix(text)
    text = re.sub(r"(?:就范|妥协|知道了?|发现|调查|绑架了?|开始|一直|秘密|公司|女儿)$", "", text).strip()
    narrative_split = re.match(
        r"^([\u3400-\u9fff][\u3400-\u9fff·]{1,7})(?:是个|是一|是|已|已经|在|并|却|对|把|将|被|让|使|令|因|为|与|和|及|但|而)",
        text,
    )
    if narrative_split:
        text = str(narrative_split.group(1) or "").strip()
    return text


def _localized_role_has_narrative_tail(role_name: str) -> bool:
    text = _app()._strip_emby_role_actor_prefix(role_name)
    if not text or not _app()._contains_cjk(text):
        return False
    cleaned = _app()._strip_role_narrative_tail(text)
    return bool(cleaned and cleaned != text)


def _is_suspicious_cjk_role_name(role_name: str) -> bool:
    text = _app()._strip_emby_role_actor_prefix(role_name)
    if not text or not _app()._contains_cjk(text):
        return False
    token = re.sub(r"\s+", "", text).strip()
    if not token:
        return False
    if _app()._contains_latin(token):
        return True
    # Alias-style role names (e.g. "瓦西里/刘玉虎") are commonly valid;
    # do not treat them as suspicious by length alone.
    if re.search(r"[/|]", token):
        return False
    if re.search(r"[，。！？；：,.!?;]", token):
        return True
    if re.search(r"(?:为了|试图|自己|这个|那个|开始|一直|知道|发现|绑架|公司|女儿|就范|妥协)", token):
        return True
    cleaned = _app()._trim_overview_name_edges(token)
    if cleaned and cleaned != token and _app()._looks_like_chinese_name(cleaned):
        return True
    if token[:1] in _app()._OVERVIEW_NAME_BAD_PREFIX_CHARS or token[-1:] in _app()._OVERVIEW_NAME_BAD_SUFFIX_CHARS:
        return True
    return False


def _is_generic_actor_role(role_name: str) -> bool:
    raw = str(role_name or "").strip()
    if not raw:
        return False
    text = _app()._strip_emby_role_actor_prefix(raw)
    text = re.sub(r"\s+", "", text).strip().lower()
    if not text:
        return False
    generic_roles = {
        "演员", "男演员", "女演员", "主演", "配音", "声演", "出演", "嘉宾", "角色", "未知",
        "actor", "actress", "cast", "voice",
    }
    return text in generic_roles


def _is_low_quality_localized_role(role_name: str) -> bool:
    text = _app()._strip_emby_role_actor_prefix(role_name)
    text = re.sub(r"\s+", "", str(text or "")).strip()
    if not text:
        return True
    if not _app()._contains_cjk(text):
        return False
    if len(text) == 1:
        return True
    placeholder_words = {
        "演员", "角色", "未知", "某", "某人", "人员", "职员", "成员", "路人", "甲乙", "暂无",
        "员", "人", "甲", "乙", "丙", "丁", "戊", "己", "庚", "辛", "壬", "癸",
    }
    if text in placeholder_words:
        return True
    if re.fullmatch(r"[某甲乙丙丁戊己庚辛壬癸]+", text):
        return True
    return False


def _extract_douban_subject_id_from_item(item: dict) -> str:
    provider_ids = item.get("ProviderIds") if isinstance(item, dict) and isinstance(item.get("ProviderIds"), dict) else {}
    for key in ("Douban", "douban", "DouBan"):
        value = str(provider_ids.get(key) or "").strip()
        if re.fullmatch(r"\d{4,12}", value):
            return value
    for value in provider_ids.values():
        text = str(value or "")
        m = re.search(r"(?:movie\.douban\.com/subject/|douban:)(\d{4,12})", text, flags=re.IGNORECASE)
        if m:
            return m.group(1)
    return ""


def _normalize_douban_title_key(text: str) -> str:
    value = html.unescape(str(text or "")).strip().lower()
    if not value:
        return ""
    value = re.sub(r"[\s\-_/:：·•'\"“”‘’`~!@#$%^&*(){}\[\]<>?/\\|,.，。！？、；;]+", "", value)
    return value


def _extract_douban_year_value(value) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    m = re.search(r"(19|20)\d{2}", text)
    return m.group(0) if m else ""


def _douban_subject_suggest_score(row: dict, *, item_year: str = "", title_keys: Optional[list] = None, query_key: str = "") -> int:
    title_keys = [key for key in (title_keys or []) if key]
    row_title = str(row.get("title") or "").strip()
    row_sub_title = str(row.get("sub_title") or "").strip()
    candidate_keys = [
        _app()._normalize_douban_title_key(row_title),
        _app()._normalize_douban_title_key(row_sub_title),
    ]
    candidate_keys = [key for key in candidate_keys if key]
    score = 0

    for key in title_keys:
        if key in candidate_keys:
            score = max(score, 130)
        elif any(key and cand and (key in cand or cand in key) for cand in candidate_keys):
            score = max(score, 90)

    if query_key:
        if query_key in candidate_keys:
            score = max(score, 120)
        elif any(query_key and cand and (query_key in cand or cand in query_key) for cand in candidate_keys):
            score = max(score, 85)

    row_year = _app()._extract_douban_year_value(row.get("year"))
    if item_year and row_year:
        if item_year == row_year:
            score += 30
        else:
            try:
                if abs(int(item_year) - int(row_year)) <= 1:
                    score += 8
            except Exception:
                pass
    elif item_year and not row_year:
        score -= 4

    if _app()._contains_cjk(row_title):
        score += 3
    return score


def _search_douban_subject_id_by_title(
    query_title: str,
    *,
    item_year: str = "",
    title_keys: Optional[list] = None,
) -> Tuple[str, str]:
    query = str(query_title or "").strip()
    if not query:
        return "", "豆瓣自动检索缺少标题"
    cache_key = f"{_app()._normalize_douban_title_key(query)}|{item_year}"
    with _app()._DOUBAN_SUBJECT_SEARCH_CACHE_LOCK:
        cached = _app()._DOUBAN_SUBJECT_SEARCH_CACHE.get(cache_key)
        if isinstance(cached, tuple) and len(cached) == 2:
            return str(cached[0] or ""), str(cached[1] or "")

    rate_limited_err = _app()._douban_role_rate_limit_before_request()
    if rate_limited_err:
        return "", rate_limited_err

    url = "https://movie.douban.com/j/subject_suggest"
    headers = {
        "Accept": "application/json,text/plain,*/*",
        "Accept-Language": "zh-CN,zh;q=0.9",
        "Referer": "https://movie.douban.com/",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) tg-file-monitor/emby-role-localization",
    }
    try:
        resp = _app()._requests_get(
            url,
            params={"q": query},
            timeout=20,
            headers=headers,
            proxy_scope="service",
        )
    except Exception as e:
        err = f"{type(e).__name__}: {e}"
        _app()._douban_role_record_request_result(err=err)
        return "", err

    status = int(getattr(resp, "status_code", 0) or 0)
    text = str(resp.text or "")
    if status >= 400:
        _app()._douban_role_record_request_result(status_code=status)
        return "", f"豆瓣检索 HTTP {status}"
    if re.search(r"(验证码|异常请求|forbidden|captcha|sec\.douban\.com)", text, flags=re.I):
        err = "豆瓣检索疑似风控页面"
        _app()._douban_role_record_request_result(status_code=403, err=err)
        return "", err

    try:
        payload = resp.json()
    except Exception:
        _app()._douban_role_record_request_result(status_code=200, err="豆瓣检索返回非JSON")
        return "", "豆瓣检索返回非 JSON"
    if not isinstance(payload, list):
        _app()._douban_role_record_request_result(status_code=200, err="豆瓣检索响应格式异常")
        return "", "豆瓣检索响应格式异常"

    keys = [key for key in (title_keys or []) if key]
    if not keys:
        keys = [_app()._normalize_douban_title_key(query)]
    query_key = _app()._normalize_douban_title_key(query)
    best_score = -10_000
    best_id = ""
    for row in payload[:20]:
        if not isinstance(row, dict):
            continue
        row_id = str(row.get("id") or "").strip()
        if not re.fullmatch(r"\d{4,12}", row_id):
            continue
        score = _app()._douban_subject_suggest_score(
            row,
            item_year=item_year,
            title_keys=keys,
            query_key=query_key,
        )
        if score > best_score:
            best_score = score
            best_id = row_id

    if best_id and best_score >= 80:
        result = (best_id, "")
        _app()._douban_role_record_request_result(status_code=200)
        with _app()._DOUBAN_SUBJECT_SEARCH_CACHE_LOCK:
            _app()._DOUBAN_SUBJECT_SEARCH_CACHE[cache_key] = result
            if len(_app()._DOUBAN_SUBJECT_SEARCH_CACHE) > 1024:
                _app()._DOUBAN_SUBJECT_SEARCH_CACHE.clear()
                _app()._DOUBAN_SUBJECT_SEARCH_CACHE[cache_key] = result
        return result

    err = "豆瓣自动检索未命中"
    _app()._douban_role_record_request_result(status_code=200, err=err)
    with _app()._DOUBAN_SUBJECT_SEARCH_CACHE_LOCK:
        _app()._DOUBAN_SUBJECT_SEARCH_CACHE[cache_key] = ("", err)
        if len(_app()._DOUBAN_SUBJECT_SEARCH_CACHE) > 1024:
            _app()._DOUBAN_SUBJECT_SEARCH_CACHE.clear()
            _app()._DOUBAN_SUBJECT_SEARCH_CACHE[cache_key] = ("", err)
    return "", err


def _resolve_douban_subject_id_from_item(item: dict) -> Tuple[str, str]:
    if not isinstance(item, dict):
        return "", "豆瓣自动检索缺少条目"
    subject_id = _app()._extract_douban_subject_id_from_item(item)
    if subject_id:
        return subject_id, ""
    title_candidates = []
    for key in ("Name", "OriginalTitle"):
        value = str(item.get(key) or "").strip()
        if value and value not in title_candidates:
            title_candidates.append(value)
    if not title_candidates:
        return "", "豆瓣自动检索缺少标题"
    item_year = _app()._extract_douban_year_value(item.get("ProductionYear"))
    title_keys = [_app()._normalize_douban_title_key(v) for v in title_candidates]
    title_keys = [v for v in title_keys if v]
    last_err = ""
    for title in title_candidates[:2]:
        sid, err = _app()._search_douban_subject_id_by_title(
            title,
            item_year=item_year,
            title_keys=title_keys,
        )
        if sid:
            return sid, ""
        if err:
            last_err = err
    return "", (last_err or "豆瓣自动检索未命中")


def _normalize_douban_role_text(role: str) -> str:
    text = html.unescape(str(role or ""))
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"\s+", " ", text).strip(" \t\r\n/，,。；;")
    # Prefer explicit "(饰 XXX)" fragment when bilingual labels like
    # "演员 Actor (饰 顾维钧)" are present.
    decorated_match = re.search(r"[（(]\s*饰(?:演)?\s*([^()（）]{1,40})\s*[）)]", text)
    if decorated_match:
        text = str(decorated_match.group(1) or "").strip()
    else:
        text = re.sub(r"^饰(?:演)?[\s:：-]*", "", text).strip()
        if not text:
            return ""
        # Remove common role labels before extracting final role phrase.
        text = re.sub(
            r"^(?:演员|主演|配音|声演|出演|嘉宾|角色|cast|actor|actress|voice|director|编剧|导演)[\s:：-]*",
            "",
            text,
            flags=re.I,
        ).strip()
        direct_match = re.search(r"(?:饰|饰演)\s*([^\s,，。；;()（）]{1,40})", text)
        if direct_match:
            text = str(direct_match.group(1) or "").strip()
        else:
            text = re.sub(r"[\s　]*(?:（.*?）|\(.*?\))$", "", text).strip()
    if not text or not _app()._contains_cjk(text):
        return ""
    generic_roles = {
        "演员", "主演", "配音", "声演", "出演", "嘉宾", "自己", "本人", "角色", "未知",
        "actor", "actress", "cast", "voice", "director",
    }
    if not text or text in generic_roles:
        return ""
    text = _app()._strip_trailing_latin_alias(text)
    text = _app()._strip_role_descriptive_prefix(text)
    text = _app()._strip_role_narrative_tail(text)
    if not text or not _app()._contains_cjk(text):
        return ""
    if len(re.sub(r"\s+", "", text)) > 40:
        return ""
    return text


def _normalize_douban_person_key(name: str) -> str:
    text = html.unescape(str(name or ""))
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    if _app()._contains_cjk(text):
        cjk_only = re.sub(r"[^\u3400-\u9fff·・]", "", text)
        if cjk_only:
            text = cjk_only
    text = re.sub(r"\s+", "", text).strip().lower()
    return re.sub(r"[·・.'’`-]+", "", text)


def _extract_douban_celebrity_roles_from_html(html_text: str) -> dict:
    text = str(html_text or "")
    if not text:
        return {}
    roles = {}

    blocks = re.findall(r"<li\b[^>]*class=[\"'][^\"']*celebrity[^\"']*[\"'][^>]*>(.*?)</li>", text, flags=re.I | re.S)
    if not blocks:
        blocks = re.findall(r"<div\b[^>]*class=[\"'][^\"']*celebrity[^\"']*[\"'][^>]*>(.*?)</div>", text, flags=re.I | re.S)
    for block in blocks:
        names = []
        for m in re.finditer(r"<a\b[^>]*(?:title=[\"']([^\"']+)[\"'])?[^>]*>(.*?)</a>", block, flags=re.I | re.S):
            title = (m.group(1) or "").strip()
            body = re.sub(r"<[^>]+>", " ", m.group(2) or "")
            for value in (title, body):
                value = html.unescape(re.sub(r"\s+", " ", value)).strip()
                if value and value not in names:
                    names.append(value)
        if not names:
            continue
        role = ""
        role_match = re.search(r"class=[\"'][^\"']*role[^\"']*[\"'][^>]*(?:title=[\"']([^\"']+)[\"'])?[^>]*>(.*?)<", block, flags=re.I | re.S)
        if role_match:
            role = role_match.group(1) or role_match.group(2) or ""
        role = _app()._normalize_douban_role_text(role)
        if not role:
            continue
        for name in names:
            key = _app()._normalize_douban_person_key(name)
            if key:
                roles.setdefault(key, role)
    return roles


def _extract_douban_sec_challenge_fields(html_text: str) -> Optional[dict]:
    text = str(html_text or "")
    if not text:
        return None
    tok_match = re.search(r'id="tok"[^>]*value="([^"]+)"', text, flags=re.I)
    cha_match = re.search(r'id="cha"[^>]*value="([^"]+)"', text, flags=re.I)
    red_match = re.search(r'id="red"[^>]*value="([^"]+)"', text, flags=re.I)
    if not tok_match or not cha_match:
        return None
    difficulty = 4
    diff_match = re.search(r"process\(\s*data\s*,\s*difficulty\s*=\s*(\d+)\s*\)", text, flags=re.I)
    if diff_match:
        try:
            difficulty = int(diff_match.group(1))
        except Exception:
            difficulty = 4
    return {
        "tok": str(tok_match.group(1) or "").strip(),
        "cha": str(cha_match.group(1) or "").strip(),
        "red": str((red_match.group(1) if red_match else "") or "").strip(),
        "difficulty": max(1, min(difficulty, 6)),
    }


def _looks_like_douban_sec_challenge_page(html_text: str) -> bool:
    text = str(html_text or "")
    if not text:
        return False
    fields = _app()._extract_douban_sec_challenge_fields(text)
    if not fields:
        return False
    markers = (
        'id="sec"',
        "crypto.subtle.digest",
        "requestSubmit()",
        "sec.douban.com/c",
    )
    compact = text.lower()
    return any(marker.lower() in compact for marker in markers)


def _solve_douban_sec_challenge_nonce(challenge: str, difficulty: int = 4, max_nonce: int = 2_000_000) -> str:
    cha = str(challenge or "").strip()
    if not cha:
        return ""
    try:
        diff = int(difficulty or 4)
    except Exception:
        diff = 4
    diff = max(1, min(diff, 6))
    try:
        nonce_cap = int(max_nonce or 2_000_000)
    except Exception:
        nonce_cap = 2_000_000
    nonce_cap = max(10_000, min(nonce_cap, 10_000_000))
    target = "0" * diff
    for nonce in range(1, nonce_cap + 1):
        digest = hashlib.sha512(f"{cha}{nonce}".encode("utf-8")).hexdigest()
        if digest.startswith(target):
            return str(nonce)
    return ""


def _fetch_douban_html_with_sec_solver(url: str, headers: dict, timeout: int = 20) -> Tuple[str, str, int]:
    request_headers = dict(headers or {})
    proxies = _app()._build_requests_proxies(None, "service")
    req_kwargs = {
        "headers": request_headers,
        "timeout": timeout,
        "allow_redirects": True,
    }
    if proxies:
        req_kwargs["proxies"] = proxies
    with _app().requests.Session() as session:
        resp = session.get(url, **req_kwargs)
        status = int(getattr(resp, "status_code", 0) or 0)
        html_text = str(resp.text or "")
        if not _app()._looks_like_douban_sec_challenge_page(html_text):
            return html_text, "", status

        fields = _app()._extract_douban_sec_challenge_fields(html_text)
        if not fields:
            return html_text, "豆瓣安全校验页解析失败", status
        nonce = _app()._solve_douban_sec_challenge_nonce(fields.get("cha"), difficulty=int(fields.get("difficulty") or 4))
        if not nonce:
            return html_text, "豆瓣安全校验计算失败", status

        base_url = str(resp.url or url)
        post_url = _app().urljoin(base_url, "/c")
        payload = {
            "tok": fields.get("tok") or "",
            "cha": fields.get("cha") or "",
            "sol": nonce,
            "red": fields.get("red") or url,
        }
        post_resp = session.post(post_url, data=payload, **req_kwargs)
        solved_html = str(post_resp.text or "")
        solved_status = int(getattr(post_resp, "status_code", 0) or 0)
        if _app()._looks_like_douban_sec_challenge_page(solved_html):
            red_url = str(fields.get("red") or url).strip()
            if red_url:
                final_resp = session.get(red_url, **req_kwargs)
                solved_html = str(final_resp.text or "")
                solved_status = int(getattr(final_resp, "status_code", 0) or 0)
        if _app()._looks_like_douban_sec_challenge_page(solved_html):
            return solved_html, "豆瓣安全校验未通过", solved_status
        return solved_html, "", solved_status


def _fetch_douban_celebrity_roles(subject_id: str) -> Tuple[dict, str]:
    sid = str(subject_id or "").strip()
    if not sid:
        return {}, ""
    with _app()._DOUBAN_ROLE_CACHE_LOCK:
        cached = _app()._DOUBAN_ROLE_CACHE.get(sid)
        if isinstance(cached, tuple) and len(cached) == 2:
            return cached
    rate_limited_err = _app()._douban_role_rate_limit_before_request()
    if rate_limited_err:
        return {}, rate_limited_err
    url = f"https://movie.douban.com/subject/{sid}/celebrities"
    headers = {
        "Accept": "text/html,application/xhtml+xml",
        "Accept-Language": "zh-CN,zh;q=0.9",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) tg-file-monitor/emby-role-localization",
    }
    try:
        html_text, sec_err, status = _app()._fetch_douban_html_with_sec_solver(url, headers, timeout=20)
    except Exception as e:
        err = f"{type(e).__name__}: {e}"
        _app()._douban_role_record_request_result(err=err)
        return {}, err
    if status >= 400:
        _app()._douban_role_record_request_result(status_code=status)
        return {}, f"HTTP {status}"
    roles = _app()._extract_douban_celebrity_roles_from_html(html_text)
    risk_page = (
        _app()._looks_like_douban_sec_challenge_page(html_text)
        or re.search(r"(验证码|异常请求|登录|forbidden|captcha|sec\.douban\.com)", html_text or "", flags=re.I)
    )
    if not roles and (sec_err or risk_page):
        err = sec_err or "豆瓣疑似风控页面"
        _app()._douban_role_record_request_result(status_code=403, err=err)
        return {}, err
    if not roles:
        err = "豆瓣页面未返回演员表"
        _app()._douban_role_record_request_result(status_code=200, err=err)
        return {}, err
    _app()._douban_role_record_request_result(status_code=status)
    result = (roles, "")
    with _app()._DOUBAN_ROLE_CACHE_LOCK:
        _app()._DOUBAN_ROLE_CACHE[sid] = result
        # 有界化：value 是整个演员表 dict，单条较大，上限收紧到 512。
        if len(_app()._DOUBAN_ROLE_CACHE) > 512:
            _app()._DOUBAN_ROLE_CACHE.clear()
            _app()._DOUBAN_ROLE_CACHE[sid] = result
    return result


def _match_douban_roles_to_emby_candidates(item: dict, candidates: list) -> Tuple[dict, str, str]:
    subject_id, subject_err = _app()._resolve_douban_subject_id_from_item(item)
    if not subject_id or not candidates:
        return {}, subject_id, subject_err
    role_by_person, err = _app()._fetch_douban_celebrity_roles(subject_id)
    if not role_by_person:
        return {}, subject_id, err
    matched = {}
    for candidate in candidates:
        if not isinstance(candidate, dict):
            continue
        person_key = _app()._normalize_douban_person_key(candidate.get("person") or "")
        if not person_key:
            continue
        zh = role_by_person.get(person_key)
        if not zh:
            continue
        try:
            idx = int(candidate.get("index"))
        except Exception:
            continue
        matched[idx] = zh
    return matched, subject_id, ""


def _emby_role_localization_state(**updates) -> dict:
    with _app()._EMBY_ROLE_LOCALIZATION_LOCK:
        if updates:
            _app()._EMBY_ROLE_LOCALIZATION_STATE.update(updates)
            _app()._EMBY_ROLE_LOCALIZATION_STATE["updated_at"] = _app().time.time()
        return copy.deepcopy(_app()._EMBY_ROLE_LOCALIZATION_STATE)


def get_emby_role_localization_state() -> dict:
    return _app()._emby_role_localization_state()


def _emby_subtitle_check_state(**updates) -> dict:
    with _app()._EMBY_SUBTITLE_CHECK_LOCK:
        if updates:
            _app()._EMBY_SUBTITLE_CHECK_STATE.update(updates)
            _app()._EMBY_SUBTITLE_CHECK_STATE["updated_at"] = _app().time.time()
        state = copy.deepcopy(_app()._EMBY_SUBTITLE_CHECK_STATE)
    state["series_reports"] = (state.get("series_reports") or [])[:200]
    state["episode_reports"] = (state.get("episode_reports") or [])[:300]
    return state


def _stop_emby_subtitle_check() -> bool:
    state = _app()._emby_subtitle_check_state()
    running = bool(state.get("running"))
    if running:
        _app()._EMBY_SUBTITLE_CHECK_STOP_EVENT.set()
        _app()._emby_subtitle_check_state(
            last_status="stopping",
            last_message="正在停止字幕检查，当前条目完成后会退出...",
        )
        _app()._append_emby_manage_log([
            _app()._emby_manage_log_line("WARN", "subtitle_check", "用户请求停止字幕检查")
        ])
    else:
        _app()._EMBY_SUBTITLE_CHECK_STOP_EVENT.clear()
    return running


def _raise_if_emby_subtitle_check_cancelled() -> None:
    if _app()._EMBY_SUBTITLE_CHECK_STOP_EVENT.is_set():
        raise _app().EmbyTaskCancelled("用户已停止字幕检查")


def _stop_emby_role_localization() -> bool:
    state = _app()._emby_role_localization_state()
    running = bool(state.get("running"))
    if running:
        _app()._EMBY_ROLE_LOCALIZATION_STOP_EVENT.set()
        _app()._emby_role_localization_state(
            last_status="stopping",
            last_message="正在停止角色中文化，当前请求完成后会退出...",
        )
        _app()._append_emby_manage_log([
            _app()._emby_manage_log_line("WARN", "role_localization", "用户请求停止角色中文化")
        ])
    else:
        _app()._EMBY_ROLE_LOCALIZATION_STOP_EVENT.clear()
    return running


def _raise_if_emby_role_localization_cancelled() -> None:
    if _app()._EMBY_ROLE_LOCALIZATION_STOP_EVENT.is_set():
        raise _app().EmbyTaskCancelled("用户已停止角色中文化")


def _load_emby_role_localization_auto_state_data() -> dict:
    default = {
        "seen_item_ids": [],
        "last_seen_date_created": "",
        "updated_at": 0,
    }
    try:
        if not os.path.exists(_app().EMBY_ROLE_LOCALIZATION_AUTO_STATE_FILE):
            return default
        with open(_app().EMBY_ROLE_LOCALIZATION_AUTO_STATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return default
        seen = data.get("seen_item_ids")
        if not isinstance(seen, list):
            seen = []
        cleaned_seen = []
        seen_set = set()
        for raw in seen:
            item_id = str(raw or "").strip()
            if item_id and item_id not in seen_set:
                cleaned_seen.append(item_id)
                seen_set.add(item_id)
        return {
            "seen_item_ids": cleaned_seen[:1000],
            "last_seen_date_created": str(data.get("last_seen_date_created") or "").strip(),
            "updated_at": float(data.get("updated_at") or 0),
        }
    except Exception:
        return default


def _save_emby_role_localization_auto_state_data(data: dict) -> None:
    try:
        os.makedirs(_app().CONFIG_DIR, exist_ok=True)
        seen = []
        seen_set = set()
        for raw in (data or {}).get("seen_item_ids") or []:
            item_id = str(raw or "").strip()
            if item_id and item_id not in seen_set:
                seen.append(item_id)
                seen_set.add(item_id)
        payload = {
            "seen_item_ids": seen[:1000],
            "last_seen_date_created": str((data or {}).get("last_seen_date_created") or "").strip(),
            "updated_at": _app().time.time(),
        }
        with open(_app().EMBY_ROLE_LOCALIZATION_AUTO_STATE_FILE, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
    except Exception as exc:
        _app().app.logger.warning("[EmbyRole] 保存自动汉化状态失败: %s", exc)


def _normalize_emby_role_localization_failure_entry(raw: dict) -> Optional[dict]:
    if not isinstance(raw, dict):
        return None
    item_id = str(raw.get("item_id") or raw.get("Id") or "").strip()
    if not item_id:
        return None

    def _compact(value, limit: int = 300) -> str:
        text = re.sub(r"\s+", " ", str(value or "")).strip()
        return text[:limit]

    try:
        failure_count = int(raw.get("failure_count") or 0)
    except Exception:
        failure_count = 0
    try:
        candidates = int(raw.get("candidates") or 0)
    except Exception:
        candidates = 0

    return {
        "item_id": item_id,
        "title": _compact(raw.get("title") or raw.get("Name") or "", 160),
        "year": _compact(raw.get("year") or raw.get("ProductionYear") or "", 16),
        "media_type": _compact(raw.get("media_type") or raw.get("Type") or "", 32),
        "original_title": _compact(raw.get("original_title") or raw.get("OriginalTitle") or "", 160),
        "err": _compact(raw.get("err") or raw.get("error") or "", 500),
        "sample_roles": _compact(raw.get("sample_roles") or "", 300),
        "mode": _app()._normalize_emby_role_localization_mode(raw.get("mode"), default="incremental"),
        "trigger": _compact(raw.get("trigger") or "", 64),
        "candidates": max(0, candidates),
        "failure_count": max(1, failure_count),
        "first_failed_at": _compact(raw.get("first_failed_at") or raw.get("failed_at") or "", 32),
        "last_failed_at": _compact(raw.get("last_failed_at") or raw.get("failed_at") or "", 32),
    }


def _load_emby_role_localization_failure_data() -> dict:
    default = {"items": [], "updated_at": 0}
    try:
        if not os.path.exists(_app().EMBY_ROLE_LOCALIZATION_FAILURES_FILE):
            return default
        with open(_app().EMBY_ROLE_LOCALIZATION_FAILURES_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, list):
            raw_items = data
        elif isinstance(data, dict):
            raw_items = data.get("items") if isinstance(data.get("items"), list) else []
        else:
            return default

        items = []
        seen = set()
        for raw in raw_items:
            entry = _app()._normalize_emby_role_localization_failure_entry(raw)
            if not entry or entry["item_id"] in seen:
                continue
            seen.add(entry["item_id"])
            items.append(entry)
        items.sort(key=lambda item: str(item.get("last_failed_at") or ""), reverse=True)
        return {"items": items[:500], "updated_at": float((data or {}).get("updated_at") or 0) if isinstance(data, dict) else 0}
    except Exception:
        return default


def _save_emby_role_localization_failure_data(data: dict) -> None:
    try:
        items = []
        seen = set()
        for raw in (data or {}).get("items") or []:
            entry = _app()._normalize_emby_role_localization_failure_entry(raw)
            if not entry or entry["item_id"] in seen:
                continue
            seen.add(entry["item_id"])
            items.append(entry)
        items.sort(key=lambda item: str(item.get("last_failed_at") or ""), reverse=True)
        payload = {"items": items[:500], "updated_at": _app().time.time()}
        _app()._atomic_write_json(_app().EMBY_ROLE_LOCALIZATION_FAILURES_FILE, payload, indent=2)
    except Exception:
        pass


def get_emby_role_localization_failure_items(limit: int = 100) -> list:
    try:
        max_items = int(limit or 100)
    except Exception:
        max_items = 100
    max_items = max(1, min(max_items, 500))
    with _app()._EMBY_ROLE_LOCALIZATION_FAILURES_LOCK:
        data = _app()._load_emby_role_localization_failure_data()
        return copy.deepcopy((data.get("items") or [])[:max_items])


def _upsert_emby_role_localization_failure(entry: dict) -> None:
    normalized = _app()._normalize_emby_role_localization_failure_entry(entry)
    if not normalized:
        return
    now_str = _app()._format_scheduler_ts(_app().time.time())
    normalized["last_failed_at"] = now_str
    with _app()._EMBY_ROLE_LOCALIZATION_FAILURES_LOCK:
        data = _app()._load_emby_role_localization_failure_data()
        items_by_id = {
            str(item.get("item_id") or ""): item
            for item in (data.get("items") or [])
            if str(item.get("item_id") or "")
        }
        previous = items_by_id.get(normalized["item_id"]) or {}
        normalized["first_failed_at"] = str(previous.get("first_failed_at") or now_str)
        try:
            previous_count = int(previous.get("failure_count") or 0)
        except Exception:
            previous_count = 0
        normalized["failure_count"] = previous_count + 1
        items_by_id[normalized["item_id"]] = normalized
        _app()._save_emby_role_localization_failure_data({"items": list(items_by_id.values())})


def _remove_emby_role_localization_failures(item_ids: list) -> int:
    remove_ids = {
        str(item_id or "").strip()
        for item_id in (item_ids or [])
        if str(item_id or "").strip()
    }
    if not remove_ids:
        return 0
    with _app()._EMBY_ROLE_LOCALIZATION_FAILURES_LOCK:
        data = _app()._load_emby_role_localization_failure_data()
        before = len(data.get("items") or [])
        kept = [item for item in (data.get("items") or []) if str(item.get("item_id") or "") not in remove_ids]
        removed = before - len(kept)
        if removed:
            _app()._save_emby_role_localization_failure_data({"items": kept})
        return removed


def _clear_emby_role_localization_failures() -> int:
    with _app()._EMBY_ROLE_LOCALIZATION_FAILURES_LOCK:
        data = _app()._load_emby_role_localization_failure_data()
        count = len(data.get("items") or [])
        _app()._save_emby_role_localization_failure_data({"items": []})
        return count


def _resolve_role_localization_ai_config(role_cfg: dict) -> dict:
    base_url = (
        str(role_cfg.get("ai_base_url") or "").strip().rstrip("/")
        or str(os.environ.get("OPENAI_BASE_URL") or "").strip().rstrip("/")
        or "https://api.openai.com/v1"
    )
    try:
        timeout_seconds = int(role_cfg.get("ai_timeout_seconds", 30) or 30)
    except Exception:
        timeout_seconds = 30
    timeout_seconds = max(5, min(timeout_seconds, 180))
    try:
        retry_times = int(role_cfg.get("ai_retry_times", 3) or 3)
    except Exception:
        retry_times = 3
    retry_times = max(0, min(retry_times, 8))
    return {
        "base_url": base_url,
        "api_key": (
            str(role_cfg.get("ai_api_key") or "").strip()
            or str(os.environ.get("OPENAI_API_KEY") or "").strip()
        ),
        "model": (
            str(role_cfg.get("ai_model") or "").strip()
            or str(os.environ.get("OPENAI_MODEL") or "").strip()
            or "gpt-4o-mini"
        ),
        "timeout_seconds": timeout_seconds,
        "retry_times": retry_times,
        "skip_tls_verify": bool(role_cfg.get("ai_skip_tls_verify", False)),
    }


def _extract_json_object_from_text(text: str) -> Optional[dict]:
    raw = str(text or "").strip()
    if not raw:
        return None
    if raw.startswith("```"):
        raw = re.sub(r"^```(?:json)?\s*", "", raw, flags=re.IGNORECASE)
        raw = re.sub(r"\s*```$", "", raw)
    try:
        data = json.loads(raw)
        return data if isinstance(data, dict) else None
    except Exception:
        pass
    start = raw.find("{")
    end = raw.rfind("}")
    if start >= 0 and end > start:
        try:
            data = json.loads(raw[start:end + 1])
            return data if isinstance(data, dict) else None
        except Exception:
            return None
    return None


def _extract_role_name_candidates_from_overview(overview: str) -> list:
    text = str(overview or "").strip()
    if not text:
        return []
    candidates = []
    seen = set()

    def _add(value: str) -> None:
        token = re.sub(r"\s+", "", str(value or "")).strip("，。！？、；：:,.!?;（）()《》“”\"'[]【】")
        if re.match(r"^(?:了|的|他|她|太|不|可|这个|那个)", token):
            return
        token = re.sub(r"^(?:为了|为|通过|逼迫|迫使|让|使|令|调查|发现|知道|开始|一直|最终)+", "", token)
        token = re.sub(r"(?:就范|妥协|知道了?|发现|调查|绑架了?|开始|一直|秘密|公司|女儿)$", "", token)
        token = _app()._strip_role_descriptive_prefix(token)
        if not token or token in seen:
            return
        if len(token) < 2 or len(token) > 8:
            return
        if not _app()._contains_cjk(token):
            return
        generic_words = {
            "故事", "电影", "影片", "讲述", "一个", "一位", "一名", "为了", "因为", "于是", "他们",
            "她们", "学校", "老师", "学生", "校长", "小镇", "众人", "一场", "生活", "命运",
            "演员", "主演", "配角", "角色", "导演", "编剧", "制片", "嘉宾", "本人", "自己",
        }
        if token in generic_words:
            return
        seen.add(token)
        candidates.append(token)

    # Prefer explicitly named terms in Chinese punctuation.
    for m in re.finditer(r"[《“\"'「『（(]([\u3400-\u9fff][\u3400-\u9fff·]{1,7})[》”\"'」』）)]", text):
        _add(m.group(1))

    # Common compact Chinese names/role names that appear around relationship verbs.
    patterns = [
        r"(?:为了|为)?(?:逼迫|迫使|通过|让|使|令)([\u3400-\u9fff][\u3400-\u9fff·]{1,5})(?:就范|妥协|知道|发现)",
        r"(?:饰演|扮演|角色|名叫|化名|叫做|叫|成为|与|和)([\u3400-\u9fff][\u3400-\u9fff·]{1,5})",
        r"([\u3400-\u9fff][\u3400-\u9fff·]{1,5})(?:知道了?|就范|妥协)",
        r"([\u3400-\u9fff][\u3400-\u9fff·]{1,5})(?:老师|校长|先生|女士|夫人|姑娘|小姐|兄弟|父亲|母亲|一角)",
        r"([\u3400-\u9fff]{2,4})(?:、|，|和|与|及)",
    ]
    for pattern in patterns:
        for m in re.finditer(pattern, text):
            _add(m.group(1))

    # Fallback: short CJK chunks, keeping order and a modest cap.
    for m in re.finditer(r"[\u3400-\u9fff][\u3400-\u9fff·]{1,5}", text):
        _add(m.group(0))
        if len(candidates) >= 30:
            break
    return candidates[:30]


_COMMON_CHINESE_SURNAMES = set(
    "赵钱孙李周吴郑王冯陈褚卫蒋沈韩杨朱秦尤许何吕施张孔曹严华金魏陶姜"
    "戚谢邹喻柏水窦章云苏潘葛范彭郎鲁韦昌马苗凤花方俞任袁柳酆鲍史唐费"
    "廉岑薛雷贺倪汤滕殷罗毕郝邬安常乐于时傅皮卞齐康伍余元卜顾孟平黄和"
    "穆萧尹姚邵湛汪祁毛禹狄米贝明臧计伏成戴谈宋茅庞熊纪舒屈项祝董梁杜"
    "阮蓝闵席季麻强贾路娄危江童颜郭梅盛林刁钟徐邱骆高夏蔡田樊胡凌霍虞"
    "万支柯昝管卢莫经房裘缪干解应宗丁宣贲邓郁单杭洪包诸左石崔吉钮龚程"
    "嵇邢滑裴陆荣翁荀羊於惠甄曲家封芮羿储靳汲邴糜松井段富巫乌焦巴弓牧"
    "隗山谷车侯宓蓬全郗班仰秋仲伊宫宁仇栾暴甘钭厉戎祖武符刘景詹束龙叶"
    "司韶郜黎蓟薄印宿白怀蒲台从鄂索咸籍赖卓蔺屠乔阴郁胥能苍双闻莘党翟"
    "谭贡劳逄姬申扶堵冉宰郦雍璩桑桂濮牛寿通边扈燕冀郏浦尚农温别庄晏柴"
    "瞿阎充慕连茹习宦艾鱼容向古易慎戈廖庾终暨居衡步都耿满弘匡国文寇广"
    "禄阙东欧殳沃利蔚越夔隆师巩厍聂晁勾敖融冷辛阚那简饶空曾毋沙乜养鞠"
    "须丰巢关蒯相查后荆红游竺权逯盖益桓公"
)
_COMPOUND_CHINESE_SURNAMES = {
    "欧阳", "司马", "上官", "诸葛", "东方", "皇甫", "尉迟", "公孙",
    "慕容", "司徒", "令狐", "宇文", "长孙", "独孤", "南宫", "夏侯",
    "闻人", "轩辕", "仲孙", "司空", "端木",
}
_OVERVIEW_NAME_BAD_PREFIX_CHARS = set("矿律警医师工员者老小大阿该这那其本此骗哄逼")
_OVERVIEW_NAME_BAD_SUFFIX_CHARS = set("为了着过把将在于和与及并却而的地得呢吗啊吧呀么他她它你我咱自已们人试图")


def _normalize_latin_role_key(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", str(text or "").lower())


def _candidate_chinese_pinyin_keys(text: str) -> set:
    try:
        from .pinyin_lite import candidate_pinyin_keys
    except ImportError:
        from pinyin_lite import candidate_pinyin_keys
    return candidate_pinyin_keys(text)


def _looks_like_chinese_name(text: str) -> bool:
    token = re.sub(r"\s+", "", str(text or "")).strip()
    if not token or not _app()._contains_cjk(token):
        return False
    token = re.sub(r"[^\u3400-\u9fff·]", "", token)
    if not token or len(token) < 2 or len(token) > 6:
        return False
    if token[:1] in _app()._OVERVIEW_NAME_BAD_PREFIX_CHARS:
        return False
    if token[-1:] in _app()._OVERVIEW_NAME_BAD_SUFFIX_CHARS:
        return False
    if len(token) >= 3 and token[:2] in _app()._COMPOUND_CHINESE_SURNAMES:
        return True
    return token[:1] in _app()._COMMON_CHINESE_SURNAMES


def _trim_overview_name_edges(text: str) -> str:
    token = re.sub(r"\s+", "", str(text or "")).strip()
    token = re.sub(r"[^\u3400-\u9fff·]", "", token)
    if not token:
        return ""
    while len(token) > 2 and token[:1] in _app()._OVERVIEW_NAME_BAD_PREFIX_CHARS:
        token = token[1:]
    while len(token) > 2 and token[-1:] in _app()._OVERVIEW_NAME_BAD_SUFFIX_CHARS:
        token = token[:-1]
    return token


def _extract_name_like_fragments(text: str) -> list:
    token = _app()._trim_overview_name_edges(text)
    if not token:
        return []
    candidates = []
    seen = set()

    def _push(value: str) -> None:
        v = _app()._trim_overview_name_edges(value)
        if not v or v in seen:
            return
        if _app()._looks_like_chinese_name(v):
            seen.add(v)
            candidates.append(v)

    _push(token)
    for part in re.split(r"[的之]", token):
        _push(part)

    # Sliding fragments help recover names from noisy phrases like "矿工张保民为".
    max_len = len(token)
    for i in range(max_len):
        for size in (4, 3, 2):
            if i + size > max_len:
                continue
            frag = token[i:i + size]
            _push(frag)
    return candidates


def _overview_name_quality_score(text: str) -> int:
    token = _app()._trim_overview_name_edges(text)
    if not token:
        return -10
    score = 0
    length = len(token)
    if _app()._looks_like_chinese_name(token):
        score += 6
    if length == 3:
        score += 3
    elif length in (2, 4):
        score += 2
    elif length > 4:
        score -= (length - 4) * 2
    if token[:1] in _app()._OVERVIEW_NAME_BAD_PREFIX_CHARS:
        score -= 4
    if token[-1:] in _app()._OVERVIEW_NAME_BAD_SUFFIX_CHARS:
        score -= 4
    return score


def _sanitize_overview_matched_name(text: str) -> str:
    fragments = _app()._extract_name_like_fragments(text)
    if fragments:
        return max(fragments, key=_app()._overview_name_quality_score)
    token = _app()._trim_overview_name_edges(text)
    if _app()._looks_like_chinese_name(token):
        return token
    return ""


def _match_roles_from_overview_candidates(roles: list, overview_candidates: list) -> dict:
    if not roles or not overview_candidates:
        return {}
    candidate_pairs = []
    for candidate in overview_candidates:
        value = str(candidate or "").strip()
        if not value:
            continue
        fragments = _app()._extract_name_like_fragments(value)
        if not fragments:
            cleaned = _app()._trim_overview_name_edges(value)
            if _app()._looks_like_chinese_name(cleaned):
                fragments = [cleaned]
        for frag in fragments:
            for key in _app()._candidate_chinese_pinyin_keys(frag):
                candidate_pairs.append((key, frag))

    matched = {}
    for role in roles:
        if not isinstance(role, dict):
            continue
        role_text = str(role.get("role") or "").strip()
        role_key = _app()._normalize_latin_role_key(role_text)
        if not role_key:
            continue
        exact_values = [value for key, value in candidate_pairs if key == role_key]
        zh = ""
        if exact_values:
            zh = max(exact_values, key=_app()._overview_name_quality_score)
        if zh and len(re.sub(r"\s+", "", zh)) <= 2:
            for key, value in candidate_pairs:
                if len(value) > len(zh) and len(key) >= 5 and key.endswith(role_key):
                    zh = value
                    break
        if not zh:
            # Some sources include spaces or punctuation around aliases; compare by containment only for long keys.
            containment_values = []
            for key, value in candidate_pairs:
                if len(key) >= 5 and (role_key in key or key in role_key):
                    containment_values.append((key, value))
            if containment_values:
                zh = max(
                    containment_values,
                    key=lambda kv: (
                        _app()._overview_name_quality_score(kv[1]),
                        -abs(len(kv[0]) - len(role_key)),
                        -len(kv[0]),
                    ),
                )[1]
        zh = _app()._sanitize_overview_matched_name(zh)
        if not zh:
            continue
        try:
            idx = int(role.get("index"))
        except Exception:
            continue
        matched[idx] = zh
    return matched


def _correct_cjk_role_from_overview_candidates(role_name: str, overview_candidates: list) -> str:
    base = _app()._strip_role_narrative_tail(role_name)
    if _app()._localized_role_has_narrative_tail(role_name) or _app()._is_suspicious_cjk_role_name(role_name):
        base = _app()._sanitize_overview_matched_name(base) or base
    if not base or not _app()._contains_cjk(base):
        return ""
    best = ""
    exact = ""
    for candidate in overview_candidates or []:
        value = str(candidate or "").strip()
        if not value or not _app()._contains_cjk(value):
            continue
        if value == base:
            exact = value
            continue
        if base in value and len(value) > len(best):
            best = value
    return best or exact or base


class _RoleLocalizationAIJSONResponse:
    def __init__(self, data: dict, status_code: int = 200):
        self.status_code = status_code
        self._data = data if isinstance(data, dict) else {}
        self.text = json.dumps(self._data, ensure_ascii=False)

    def json(self) -> dict:
        return self._data


def _role_localization_ai_requires_stream(status_code: int, text: str) -> bool:
    if int(status_code or 0) not in (400, 422):
        return False
    normalized = re.sub(r"\s+", " ", str(text or "").lower())
    return (
        "requires streaming requests" in normalized
        or ("stream: true" in normalized and "streaming" in normalized)
        or ("stream=true" in normalized and "streaming" in normalized)
    )


def _role_localization_ai_content_to_text(value) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    if isinstance(value, list):
        parts = []
        for item in value:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict):
                parts.append(str(item.get("text") or item.get("content") or ""))
        return "".join(parts)
    if isinstance(value, dict):
        return str(value.get("text") or value.get("content") or "")
    return str(value)


def _decode_role_localization_ai_stream_line(raw_line) -> str:
    if isinstance(raw_line, bytes):
        return raw_line.decode("utf-8", "replace")
    text = str(raw_line or "")
    # Some gateways omit charset on text/event-stream, so requests may decode
    # UTF-8 bytes as latin-1 before we see the line. Repair that mojibake.
    if text and any(marker in text for marker in ("Ã", "Â", "ä", "å", "æ", "ç", "è", "é")):
        try:
            repaired = text.encode("latin1").decode("utf-8")
            if _app()._contains_cjk(repaired):
                return repaired
        except Exception:
            pass
    return text


def _parse_role_localization_ai_stream_response(resp) -> Tuple[dict, str]:
    chunks = []
    saw_event = False
    for raw_line in resp.iter_lines(decode_unicode=False):
        if not raw_line:
            continue
        line = _app()._decode_role_localization_ai_stream_line(raw_line).strip()
        if not line or line.startswith(":") or line.startswith("event:"):
            continue
        if line.startswith("data:"):
            line = line[5:].strip()
        if not line:
            continue
        if line == "[DONE]":
            break
        try:
            data = json.loads(line)
        except Exception:
            continue
        if not isinstance(data, dict):
            continue
        saw_event = True
        err = data.get("error")
        if isinstance(err, dict):
            return {}, str(err.get("message") or err)
        if err:
            return {}, str(err)
        choices = data.get("choices")
        if isinstance(choices, list):
            for choice in choices:
                if not isinstance(choice, dict):
                    continue
                delta = choice.get("delta")
                if isinstance(delta, dict):
                    content = _app()._role_localization_ai_content_to_text(delta.get("content"))
                    if content:
                        chunks.append(content)
                    continue
                message = choice.get("message")
                if isinstance(message, dict):
                    content = _app()._role_localization_ai_content_to_text(message.get("content"))
                    if content:
                        chunks.append(content)
        else:
            content = _app()._role_localization_ai_content_to_text(data.get("content") or data.get("response"))
            if content:
                chunks.append(content)
    content = "".join(chunks).strip()
    if not content:
        return {}, "AI 流式响应为空" if saw_event else "AI 流式响应未返回有效事件"
    return {"choices": [{"message": {"content": content}}]}, ""


def _is_tls_certificate_error(exc: Exception) -> bool:
    """True for TLS/证书 verification failures, which never recover by retrying."""
    raw = f"{type(exc).__name__}: {exc}".lower()
    return any(marker in raw for marker in (
        "certificate_verify_failed",
        "self signed certificate",
        "self-signed certificate",
        "unable to get local issuer certificate",
        "certificate has expired",
        "hostname mismatch",
        "doesn't match",
        "does not match",
    ))


def _post_role_localization_ai_request(
    url: str,
    headers: dict,
    payload: dict,
    *,
    timeout_seconds: int = 30,
    retry_times: int = 3,
    skip_tls_verify: bool = False,
    progress_cb: Optional[Callable[[dict], None]] = None,
) -> Tuple[Optional[requests.Response], str]:
    def _emit_progress(phase: str, **fields) -> None:
        if not callable(progress_cb):
            return
        event = {"phase": phase}
        event.update(fields)
        try:
            progress_cb(event)
        except Exception:
            return

    request_payload = payload
    request_headers = dict(headers or {})
    skip_tls_verify = bool(skip_tls_verify)
    if skip_tls_verify:
        try:
            import urllib3

            urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
        except Exception:
            pass
    try:
        timeout_seconds = int(timeout_seconds or 30)
    except Exception:
        timeout_seconds = 30
    timeout_seconds = max(5, min(timeout_seconds, 180))
    try:
        retry_times = int(retry_times or 0)
    except Exception:
        retry_times = 3
    retry_times = max(0, min(retry_times, 8))
    max_attempts = 1 + retry_times
    transient_statuses = {408, 409, 425, 429, 500, 502, 503, 504}
    last_err = ""
    response_format_fallback_used = False
    stream_fallback_used = False
    stream_mode = False

    attempt = 1
    while attempt <= max_attempts:
        _emit_progress(
            "attempt",
            attempt=attempt,
            max_attempts=max_attempts,
            timeout_seconds=timeout_seconds,
        )
        try:
            request_kwargs = {
                "headers": request_headers,
                "json": request_payload,
                "timeout": timeout_seconds,
                "proxy_scope": "service",
            }
            if skip_tls_verify:
                request_kwargs["verify"] = False
            if stream_mode:
                request_kwargs["stream"] = True
            resp = _app()._requests_post(
                url,
                **request_kwargs,
            )
        except (_app().requests.exceptions.Timeout, _app().requests.exceptions.ConnectionError) as e:
            last_err = f"{type(e).__name__}: {e}"
            if _app()._is_tls_certificate_error(e):
                # A self-signed / untrusted certificate never recovers by retrying.
                _emit_progress(
                    "fatal",
                    attempt=attempt,
                    max_attempts=max_attempts,
                    err=last_err,
                    cert_error=True,
                )
                if skip_tls_verify:
                    return None, f"AI 接口 TLS 证书校验失败（已尝试跳过校验）：{last_err}"
                return None, (
                    "AI 接口 TLS 证书校验失败（疑似自签证书，重试无效）。"
                    "请在「角色中文化」设置里勾选「忽略 AI 接口证书校验」后重试，"
                    f"或为该接口配置受信任证书。原始错误：{last_err}"
                )
            wait_seconds = min(2 * attempt, 5)
            _emit_progress(
                "retry",
                attempt=attempt,
                max_attempts=max_attempts,
                timeout_seconds=timeout_seconds,
                wait_seconds=wait_seconds,
                err=last_err,
            )
            attempt += 1
            if attempt <= max_attempts:
                _app().time.sleep(wait_seconds)
            continue
        except Exception as e:
            _emit_progress("fatal", attempt=attempt, max_attempts=max_attempts, err=f"{type(e).__name__}: {e}")
            return None, f"{type(e).__name__}: {e}"

        status = int(getattr(resp, "status_code", 0) or 0)
        if stream_mode and status < 400:
            try:
                data, stream_err = _app()._parse_role_localization_ai_stream_response(resp)
            except (_app().requests.exceptions.Timeout, _app().requests.exceptions.ConnectionError) as e:
                last_err = f"{type(e).__name__}: {e}"
                wait_seconds = min(2 * attempt, 5)
                _emit_progress(
                    "retry",
                    attempt=attempt,
                    max_attempts=max_attempts,
                    timeout_seconds=timeout_seconds,
                    wait_seconds=wait_seconds,
                    err=last_err,
                )
                attempt += 1
                if attempt <= max_attempts:
                    _app().time.sleep(wait_seconds)
                continue
            except Exception as e:
                _emit_progress("fatal", attempt=attempt, max_attempts=max_attempts, err=f"{type(e).__name__}: {e}")
                return None, f"{type(e).__name__}: {e}"
            if stream_err:
                _emit_progress("failed", max_attempts=max_attempts, err=stream_err)
                return None, stream_err
            _emit_progress("success", attempt=attempt, max_attempts=max_attempts, status_code=status, stream=True)
            return _app()._RoleLocalizationAIJSONResponse(data), ""

        text = (resp.text or "").strip()
        if status in (400, 422) and "response_format" in text and not response_format_fallback_used:
            fallback_payload = dict(payload)
            fallback_payload.pop("response_format", None)
            if stream_mode:
                fallback_payload["stream"] = True
            request_payload = fallback_payload
            response_format_fallback_used = True
            _emit_progress("response_format_fallback", attempt=attempt, max_attempts=max_attempts)
            attempt = 1
            continue
        if _app()._role_localization_ai_requires_stream(status, text) and not stream_fallback_used:
            stream_payload = dict(request_payload)
            stream_payload["stream"] = True
            stream_headers = dict(request_headers)
            stream_headers["Accept"] = "text/event-stream"
            request_payload = stream_payload
            request_headers = stream_headers
            stream_fallback_used = True
            stream_mode = True
            try:
                resp.close()
            except Exception:
                pass
            _emit_progress("stream_fallback", attempt=attempt, max_attempts=max_attempts)
            attempt = 1
            continue
        if status in transient_statuses:
            snippet = re.sub(r"\s+", " ", text)[:160]
            last_err = f"AI HTTP {status}: {snippet}"
            wait_seconds = min(2 * attempt, 5)
            _emit_progress(
                "retry",
                attempt=attempt,
                max_attempts=max_attempts,
                timeout_seconds=timeout_seconds,
                wait_seconds=wait_seconds,
                status_code=status,
                err=last_err,
            )
            attempt += 1
            if attempt <= max_attempts:
                _app().time.sleep(wait_seconds)
            continue
        _emit_progress("success", attempt=attempt, max_attempts=max_attempts, status_code=status)
        return resp, ""

    _emit_progress("failed", max_attempts=max_attempts, err=last_err)
    return None, f"{last_err}（已重试 {retry_times} 次）" if last_err else f"AI 请求失败（已重试 {retry_times} 次）"


def _ai_translate_emby_roles(
    ai_cfg: dict,
    title: str,
    year: str,
    media_type: str,
    roles: list,
    *,
    original_title: str = "",
    overview: str = "",
    english_role_strategy: str = "keep",
    progress_cb: Optional[Callable[[dict], None]] = None,
) -> Tuple[dict, str]:
    api_key = str((ai_cfg or {}).get("api_key") or "").strip()
    base_url = str((ai_cfg or {}).get("base_url") or "").strip().rstrip("/")
    model = str((ai_cfg or {}).get("model") or "gpt-4o-mini").strip()
    try:
        timeout_seconds = int((ai_cfg or {}).get("timeout_seconds") or 30)
    except Exception:
        timeout_seconds = 30
    timeout_seconds = max(5, min(timeout_seconds, 180))
    try:
        retry_times = int((ai_cfg or {}).get("retry_times") or 3)
    except Exception:
        retry_times = 3
    retry_times = max(0, min(retry_times, 8))
    if not api_key:
        return {}, "AI API Key 为空"
    if not base_url:
        return {}, "AI Base URL 为空"
    if not roles:
        return {}, ""
    english_strategy = str(english_role_strategy or "keep").strip().lower()
    enforce_transliteration = english_strategy == "ai_transliterate"

    overview_role_candidates = _app()._extract_role_name_candidates_from_overview(overview)
    system_prompt = (
        "你是影视元数据中文本地化助手。任务是把 Emby 演员表里的角色名本地化为简体中文。"
        "必须优先从剧情简介中的中文人名、称谓或角色名里选择最匹配的中文角色名；"
        "简介中有匹配项时，直接使用简介原文，不要自行音译或改写。"
        "只有简介找不到可信匹配时，才把英文角色名翻译，或把汉语拼音角色名根据影片标题、简介和演员名还原为中文姓名。"
        "例如 Zhang Yiman 应还原为张一曼，Tony Stark / Iron Man 应写作托尼·斯塔克 / 钢铁侠。"
        "不要翻译演员姓名，只输出角色名。"
        "禁止输出占位词或垃圾词，如“员、人、某、甲、乙、丙、丁、角色、演员、未知、某人、路人”。"
        "若无法给出可靠角色名，请返回空字符串。"
    )
    if enforce_transliteration:
        system_prompt += "若角色名是英文或拉丁字母，必须返回中文音译或约定俗成中文名，禁止原样返回英文。"
    else:
        system_prompt += "不能确定时也要给出最可能的中文角色名；"
    system_prompt += "原角色名已经是中文才原样返回。输出严格 JSON。"
    url = f"{base_url}/chat/completions"
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
        "Accept": "application/json",
        "User-Agent": "tg-file-monitor/emby-role-localization",
    }

    def _translate_batch(batch_roles: list) -> Tuple[dict, str]:
        def _post_progress(event: dict) -> None:
            if not callable(progress_cb):
                return
            payload = dict(event or {})
            payload["batch_size"] = len(batch_roles)
            try:
                progress_cb(payload)
            except Exception:
                return

        payload = {
            "model": model,
            "temperature": 0.1,
            "response_format": {"type": "json_object"},
            "messages": [
                {
                    "role": "system",
                    "content": system_prompt,
                },
                {
                    "role": "user",
                    "content": json.dumps({
                        "title": title,
                        "original_title": original_title,
                        "year": year,
                        "media_type": media_type,
                        "overview": str(overview or "")[:500],
                        "overview_role_candidates": overview_role_candidates,
                        "items": batch_roles,
                        "output_schema": {"translations": [{"index": 0, "zh": "中文角色名"}]},
                    }, ensure_ascii=False),
                },
            ],
        }
        resp, request_err = _app()._post_role_localization_ai_request(
            url,
            headers,
            payload,
            timeout_seconds=timeout_seconds,
            retry_times=retry_times,
            skip_tls_verify=bool((ai_cfg or {}).get("skip_tls_verify", False)),
            progress_cb=_post_progress,
        )
        if request_err:
            return {}, request_err
        if resp is None:
            return {}, "AI 请求失败"
        status = int(getattr(resp, "status_code", 0) or 0)
        text = (resp.text or "").strip()
        if status >= 400:
            snippet = re.sub(r"\s+", " ", text)[:160]
            return {}, f"AI HTTP {status}: {snippet}"
        try:
            data = resp.json()
        except Exception:
            return {}, "AI 响应不是 JSON"
        if isinstance(data, dict) and not data.get("choices"):
            # Gateways such as cpa answer HTTP 200 with a business error body
            # ({"code":1008,"message":"会话已过期"}); surface it instead of
            # the misleading "AI 响应缺少 translations".
            code = data.get("code")
            message = str(data.get("message") or data.get("msg") or "").strip()
            error_obj = data.get("error")
            if isinstance(error_obj, dict):
                message = message or str(error_obj.get("message") or "").strip()
                if code in (None, "", 0, "0"):
                    code = error_obj.get("code")
            elif isinstance(error_obj, str) and not message:
                message = error_obj.strip()
            snippet = f"{code}: {message}".strip(": ").strip() if code not in (None, "", 0, "0") else message
            if snippet:
                return {}, f"AI 接口业务错误 {snippet}"
        choices = data.get("choices") if isinstance(data, dict) else None
        content = ""
        if isinstance(choices, list) and choices:
            msg = choices[0].get("message") if isinstance(choices[0], dict) else {}
            content = str((msg or {}).get("content") or "").strip()
        parsed = _app()._extract_json_object_from_text(content)
        translations = parsed.get("translations") if isinstance(parsed, dict) else None
        if not isinstance(translations, list):
            return {}, "AI 响应缺少 translations"
        batch_result = {}
        low_quality_ignored = 0
        for entry in translations:
            if not isinstance(entry, dict):
                continue
            try:
                idx = int(entry.get("index"))
            except Exception:
                continue
            zh = str(entry.get("zh") or "").strip()
            if idx >= 0 and zh:
                if _app()._is_low_quality_localized_role(zh):
                    low_quality_ignored += 1
                    continue
                batch_result[idx] = zh[:80]
        if not batch_result and low_quality_ignored > 0:
            return {}, f"AI 响应均为低质量占位词（{low_quality_ignored}）"
        return batch_result, ""

    # Large batches can hang for a long time on some providers; split to keep UI responsive.
    batch_size = 8
    merged = {}
    first_err = ""
    for i in range(0, len(roles), batch_size):
        batch = roles[i:i + batch_size]
        part, err = _translate_batch(batch)
        if part:
            merged.update(part)
        elif err and not first_err:
            first_err = err
    if merged:
        return merged, ""
    return {}, first_err


def _test_role_localization_ai_translation(role_cfg: dict) -> dict:
    ai_cfg = _app()._resolve_role_localization_ai_config(role_cfg or {})
    if not ai_cfg.get("api_key"):
        return {
            "success": False,
            "error": "missing_api_key",
            "message": "未配置 AI API Key",
        }
    test_ai_cfg = dict(ai_cfg)
    try:
        test_ai_cfg["timeout_seconds"] = min(int(test_ai_cfg.get("timeout_seconds") or 30), 45)
    except Exception:
        test_ai_cfg["timeout_seconds"] = 30
    try:
        test_ai_cfg["retry_times"] = min(int(test_ai_cfg.get("retry_times") or 0), 1)
    except Exception:
        test_ai_cfg["retry_times"] = 0

    progress_events = []

    def _progress(event: dict) -> None:
        if isinstance(event, dict):
            progress_events.append({
                "phase": str(event.get("phase") or ""),
                "attempt": event.get("attempt"),
                "status_code": event.get("status_code"),
                "stream": bool(event.get("stream")),
            })

    started_at = _app().time.time()
    translations, err = _app()._ai_translate_emby_roles(
        test_ai_cfg,
        "驴得水",
        "2016",
        "Movie",
        [{"index": 0, "person": "任素汐", "role": "Zhang Yiman"}],
        original_title="Mr. Donkey",
        overview="张一曼是影片《驴得水》中的主要角色。",
        english_role_strategy=str((role_cfg or {}).get("english_role_strategy") or "keep"),
        progress_cb=_progress,
    )
    elapsed_ms = int((_app().time.time() - started_at) * 1000)
    stream_used = any(item.get("phase") == "stream_fallback" or item.get("stream") for item in progress_events)
    if err:
        return {
            "success": False,
            "error": "ai_request_failed",
            "message": err,
            "model": ai_cfg.get("model") or "",
            "base_url": ai_cfg.get("base_url") or "",
            "elapsed_ms": elapsed_ms,
            "stream_used": stream_used,
            "events": progress_events[-8:],
        }
    translated = str((translations or {}).get(0) or "").strip()
    if not translated:
        return {
            "success": False,
            "error": "empty_translation",
            "message": "AI 已响应，但没有返回可用翻译",
            "model": ai_cfg.get("model") or "",
            "base_url": ai_cfg.get("base_url") or "",
            "elapsed_ms": elapsed_ms,
            "stream_used": stream_used,
            "events": progress_events[-8:],
        }
    return {
        "success": True,
        "message": f"AI 翻译可用：Zhang Yiman -> {translated}",
        "sample_source": "Zhang Yiman",
        "sample_result": translated,
        "model": ai_cfg.get("model") or "",
        "base_url": ai_cfg.get("base_url") or "",
        "elapsed_ms": elapsed_ms,
        "stream_used": stream_used,
        "events": progress_events[-8:],
    }


def _emby_fetch_role_localization_items(
    base_url: str,
    api_key: str,
    user_id: str,
    library_ids: list,
    max_items: int,
    progress_cb=None,
    cancel_cb=None,
) -> Tuple[list, str]:
    uid = str(user_id or "").strip()
    if not uid:
        return [], "缺少 Emby 用户 ID"
    page_size = 100
    try:
        limit_total = int(max_items or 0)
    except Exception:
        limit_total = 0
    unlimited = limit_total <= 0
    if not unlimited:
        limit_total = max(1, min(limit_total, 10000))
    parent_ids = [str(v or "").strip() for v in (library_ids or []) if str(v or "").strip()] or [""]
    user_path = "/Items"
    items_out = []
    seen_ids = set()
    errors = []
    for parent_id in parent_ids:
        if cancel_cb and cancel_cb():
            return items_out, "用户已停止角色中文化"
        if not unlimited and len(items_out) >= limit_total:
            break
        start_index = 0
        while unlimited or len(items_out) < limit_total:
            if cancel_cb and cancel_cb():
                return items_out, "用户已停止角色中文化"
            page_limit = page_size if unlimited else min(page_size, limit_total - len(items_out))
            params = {
                "Recursive": "true",
                "IncludeItemTypes": "Movie,Series",
                "Fields": "People,ProviderIds,ProductionYear,OriginalTitle,Overview",
                "SortBy": "SortName",
                "SortOrder": "Ascending",
                "Limit": str(page_limit),
                "StartIndex": str(start_index),
            }
            if parent_id:
                params["ParentId"] = parent_id
            ok, payload, err = _app()._emby_request_json(base_url, api_key, user_path, params=params, timeout=30)
            if not ok or not isinstance(payload, dict):
                errors.append(err or "媒体列表查询失败")
                break
            page_items = payload.get("Items")
            if not isinstance(page_items, list) or not page_items:
                break
            for item in page_items:
                if cancel_cb and cancel_cb():
                    return items_out, "用户已停止角色中文化"
                if not isinstance(item, dict):
                    continue
                item_id = str(item.get("Id") or "").strip()
                if not item_id or item_id in seen_ids:
                    continue
                seen_ids.add(item_id)
                items_out.append(item)
                if not unlimited and len(items_out) >= limit_total:
                    break
            total = int(payload.get("TotalRecordCount") or 0)
            start_index += len(page_items)
            if progress_cb:
                try:
                    progress_cb(len(items_out), total, parent_id)
                except Exception:
                    pass
            if len(page_items) < page_size or (total and start_index >= total):
                break
    return items_out, "；".join(errors[:5])


def _emby_fetch_recent_role_localization_items(
    base_url: str,
    api_key: str,
    user_id: str,
    library_ids: list,
    limit: int,
) -> Tuple[list, str]:
    uid = str(user_id or "").strip()
    if not uid:
        return [], "缺少 Emby 用户 ID"
    try:
        fetch_limit = int(limit or 30)
    except Exception:
        fetch_limit = 30
    fetch_limit = max(5, min(fetch_limit, 200))
    parent_ids = [str(v or "").strip() for v in (library_ids or []) if str(v or "").strip()] or [""]
    # Keep this aligned with the server-wide library choices shown in the UI.
    # A configured playback user may not have access to the selected library.
    user_path = "/Items"
    items_out = []
    seen_ids = set()
    errors = []
    for parent_id in parent_ids:
        params = {
            "Recursive": "true",
            "IncludeItemTypes": "Movie,Series",
            "Fields": "People,ProviderIds,ProductionYear,OriginalTitle,Overview,DateCreated",
            "SortBy": "DateCreated",
            "SortOrder": "Descending",
            "Limit": str(fetch_limit),
            "StartIndex": "0",
        }
        if parent_id:
            params["ParentId"] = parent_id
        ok, payload, err = _app()._emby_request_json(base_url, api_key, user_path, params=params, timeout=30)
        if not ok or not isinstance(payload, dict):
            errors.append(err or "最近入库媒体查询失败")
            continue
        for item in payload.get("Items") or []:
            if not isinstance(item, dict):
                continue
            item_id = str(item.get("Id") or "").strip()
            if not item_id or item_id in seen_ids:
                continue
            seen_ids.add(item_id)
            items_out.append(item)
    items_out.sort(key=lambda item: str((item or {}).get("DateCreated") or ""), reverse=True)
    return items_out[:fetch_limit], "；".join(errors[:5])


def _emby_item_role_candidates(
    item: dict,
    *,
    mode: str = "incremental",
    role_prefix_mode: str = "with_prefix",
) -> list:
    people = item.get("People") if isinstance(item, dict) else None
    if not isinstance(people, list):
        return []
    full_mode = str(mode or "").strip().lower() == "full"
    candidates = []
    for idx, person in enumerate(people):
        if not isinstance(person, dict):
            continue
        if str(person.get("Type") or "").strip().lower() != "actor":
            continue
        role = str(person.get("Role") or "").strip()
        if not role:
            continue
        generic_actor_role = _app()._is_generic_actor_role(role)
        suspicious_cjk_role = _app()._is_suspicious_cjk_role_name(role)
        if _app()._contains_cjk(role) and (
            (not full_mode and not generic_actor_role and not suspicious_cjk_role)
            or (
                _app()._format_localized_emby_role_name(role, prefix_mode=role_prefix_mode) == role
                and not _app()._localized_role_has_narrative_tail(role)
                and not suspicious_cjk_role
            )
        ):
            continue
        candidates.append({
            "index": idx,
            "person": str(person.get("Name") or "").strip(),
            "role": role,
        })
        if len(candidates) >= 40:
            break
    return candidates


def _emby_fetch_role_item_detail(base_url: str, api_key: str, user_id: str, item_id: str) -> Tuple[dict, str]:
    uid = str(user_id or "").strip()
    iid = str(item_id or "").strip()
    if not uid or not iid:
        return {}, "缺少用户 ID 或媒体 ID"
    path = f"/Users/{quote(uid, safe='')}/Items/{quote(iid, safe='')}"
    params = {"Fields": "People,ProviderIds,ProductionYear,OriginalTitle,Overview"}
    ok, payload, err = _app()._emby_request_json(base_url, api_key, path, params=params, timeout=25)
    if ok and isinstance(payload, dict):
        return payload, ""
    return {}, err or "媒体详情查询失败"


def _emby_detail_error_means_item_gone(err: str) -> bool:
    """True when Emby answered 404 / ResourceNotFound for the item itself.

    Emby 4.10 replies `404 text/plain 找不到所请求的项目。可能已从服务器中删除了。`
    (English: Resource not found. Type: LibraryItem) for ids that no longer exist,
    which is what stale retry lists hit after an item was deleted or re-imported
    with a new id.
    """
    text = str(err or "").strip()
    if not text:
        return False
    if "HTTP 404" in text or "ResourceNotFound" in text:
        return True
    return "找不到所请求的项目" in text or "Resource not found" in text


def _emby_fetch_series_identity(base_url: str, api_key: str, series_id: str) -> dict:
    """Fetch the identity fields of an Emby series used for MoviePilot matching.

    Returns ``{"tmdb_id": "", "original_title": "", "name": "", "year": ""}``
    on any failure so callers can fall back to the legacy keyword search.  The
    original title matters because the Emby display name can be a localized one
    (e.g. 英雄) while every release of the show is named after the original title
    (Heroes), and searching the localized name pulls in unrelated shows.
    """
    identity = {"tmdb_id": "", "original_title": "", "name": "", "year": ""}
    base = str(base_url or "").strip().rstrip("/")
    token = str(api_key or "").strip()
    sid = str(series_id or "").strip()
    if not base or not token or not sid:
        return identity
    ok, payload, _err = _app()._emby_request_json(
        base,
        token,
        "/Items",
        params={
            "Ids": sid,
            "Recursive": "true",
            "Fields": "ProviderIds,OriginalTitle,ProductionYear",
            "Limit": "1",
        },
        timeout=25,
    )
    if not ok or not isinstance(payload, dict):
        return identity
    items = payload.get("Items") or []
    if not items or not isinstance(items[0], dict):
        return identity
    item = items[0]
    provider_ids = item.get("ProviderIds")
    if isinstance(provider_ids, dict):
        for key in ("Tmdb", "TMDB", "tmdb"):
            value = str(provider_ids.get(key) or "").strip()
            if value:
                identity["tmdb_id"] = value
                break
    identity["original_title"] = str(item.get("OriginalTitle") or "").strip()
    identity["name"] = str(item.get("Name") or "").strip()
    year_value = item.get("ProductionYear")
    if year_value not in (None, ""):
        identity["year"] = str(year_value).strip()
    return identity


def _emby_fetch_series_tmdb_id(base_url: str, api_key: str, series_id: str) -> str:
    """Fetch the TMDB id of an Emby series via `/Items?Ids=&Fields=ProviderIds`.

    Returns "" when the lookup fails or the item carries no Tmdb provider id,
    so callers can fall back to the legacy keyword search.
    """
    return str(_app()._emby_fetch_series_identity(base_url, api_key, series_id).get("tmdb_id") or "")


def _emby_check_items_exist(base_url: str, api_key: str, item_ids: list) -> Tuple[set, set, bool]:
    """Check which ids still exist on Emby via batched `/Items?Ids=` lookups.

    Returns (existing_ids, missing_ids, checked). checked=False means the lookup
    itself failed, so callers must keep every id instead of treating it as gone.
    """
    base = str(base_url or "").strip().rstrip("/")
    token = str(api_key or "").strip()
    ids = []
    seen = set()
    for raw in item_ids or []:
        iid = str(raw or "").strip()
        if not iid or iid in seen:
            continue
        seen.add(iid)
        ids.append(iid)
    if not base or not token or not ids:
        return set(), set(), False
    existing = set()
    batch_size = 40
    for start in range(0, len(ids), batch_size):
        batch = ids[start:start + batch_size]
        ok, payload, _err = _app()._emby_request_json(
            base,
            token,
            "/Items",
            params={
                "Ids": ",".join(batch),
                "Recursive": "true",
                "Fields": "Id",
                "Limit": str(len(batch)),
            },
            timeout=25,
        )
        if not ok or not isinstance(payload, dict):
            return set(), set(), False
        for item in payload.get("Items") or []:
            if not isinstance(item, dict):
                continue
            iid = str(item.get("Id") or "").strip()
            if iid:
                existing.add(iid)
    missing = {iid for iid in ids if iid not in existing}
    return existing, missing, True


def _emby_update_item_people_roles(base_url: str, api_key: str, item: dict) -> Tuple[bool, str]:
    item_id = str((item or {}).get("Id") or "").strip()
    if not item_id:
        return False, "缺少媒体 ID"
    ok, _, err = _app()._emby_post_json(
        base_url,
        api_key,
        f"/Items/{quote(item_id, safe='')}",
        json_body=item,
        timeout=30,
    )
    return bool(ok), err


def _emby_actor_from_domestic_media_path(item: dict) -> str:
    """Infer an actor from .../<studio>/<actor>/<number>/<media> paths."""
    if not isinstance(item, dict) or (item.get("People") or []):
        return ""
    path = str(item.get("Path") or "").replace("\\", "/").rstrip("/")
    parts = [part.strip() for part in path.split("/") if part.strip()]
    if len(parts) < 4:
        return ""
    number_dir = parts[-2] if "." in parts[-1] else parts[-1]
    actor = parts[-3] if "." in parts[-1] else parts[-2]
    if not re.fullmatch(r"[0-9A-Za-z]+(?:[-_][0-9A-Za-z]+)+", number_dir):
        return ""
    if not actor or len(actor) > 40 or re.search(r"(?:传媒|制片|工作室|片商|电影|影片|成人|CM$)", actor, re.I):
        return ""
    return actor


def _emby_backfill_domestic_actor(base_url: str, api_key: str, item: dict) -> Tuple[bool, str]:
    actor = _app()._emby_actor_from_domestic_media_path(item)
    if not actor:
        return False, ""
    updated = dict(item)
    updated["People"] = [{"Name": actor, "Type": "Actor", "Role": actor}]
    ok, err = _app()._emby_update_item_people_roles(base_url, api_key, updated)
    if ok:
        item["People"] = updated["People"]
        return True, actor
    return False, err or "演员写回失败"


def _run_emby_role_localization_once(
    config: dict,
    selected_library_ids: Optional[list] = None,
    candidate_items: Optional[list] = None,
    trigger: str = "manual",
    mode_override: Optional[str] = None,
) -> dict:
    from app.services.emby_role_service import run_emby_role_localization_once
    return run_emby_role_localization_once(
        _app(),
        config,
        selected_library_ids=selected_library_ids,
        candidate_items=candidate_items,
        trigger=trigger,
        mode_override=mode_override,
    )


__all__ = [
    "_COMMON_CHINESE_SURNAMES",
    "_COMPOUND_CHINESE_SURNAMES",
    "_OVERVIEW_NAME_BAD_PREFIX_CHARS",
    "_OVERVIEW_NAME_BAD_SUFFIX_CHARS",
    "_RoleLocalizationAIJSONResponse",
    "_ai_translate_emby_roles",
    "_candidate_chinese_pinyin_keys",
    "_clear_emby_role_localization_failures",
    "_contains_cjk",
    "_contains_latin",
    "_correct_cjk_role_from_overview_candidates",
    "_decode_role_localization_ai_stream_line",
    "_douban_subject_suggest_score",
    "_emby_actor_from_domestic_media_path",
    "_emby_backfill_domestic_actor",
    "_emby_check_items_exist",
    "_emby_detail_error_means_item_gone",
    "_emby_fetch_recent_role_localization_items",
    "_emby_fetch_role_item_detail",
    "_emby_fetch_role_localization_items",
    "_emby_fetch_series_identity",
    "_emby_fetch_series_tmdb_id",
    "_emby_item_role_candidates",
    "_emby_role_localization_state",
    "_emby_subtitle_check_state",
    "_emby_update_item_people_roles",
    "_extract_douban_celebrity_roles_from_html",
    "_extract_douban_sec_challenge_fields",
    "_extract_douban_subject_id_from_item",
    "_extract_douban_year_value",
    "_extract_json_object_from_text",
    "_extract_name_like_fragments",
    "_extract_role_name_candidates_from_overview",
    "_fetch_douban_celebrity_roles",
    "_fetch_douban_html_with_sec_solver",
    "_format_localized_emby_role_name",
    "_is_generic_actor_role",
    "_is_low_quality_localized_role",
    "_is_suspicious_cjk_role_name",
    "_is_tls_certificate_error",
    "_load_emby_role_localization_auto_state_data",
    "_load_emby_role_localization_failure_data",
    "_localized_role_has_narrative_tail",
    "_looks_like_chinese_name",
    "_looks_like_douban_sec_challenge_page",
    "_match_douban_roles_to_emby_candidates",
    "_match_roles_from_overview_candidates",
    "_normalize_douban_person_key",
    "_normalize_douban_role_text",
    "_normalize_douban_title_key",
    "_normalize_emby_role_localization_failure_entry",
    "_normalize_latin_role_key",
    "_overview_name_quality_score",
    "_parse_role_localization_ai_stream_response",
    "_post_role_localization_ai_request",
    "_raise_if_emby_role_localization_cancelled",
    "_raise_if_emby_subtitle_check_cancelled",
    "_remove_emby_role_localization_failures",
    "_resolve_douban_subject_id_from_item",
    "_resolve_role_localization_ai_config",
    "_role_localization_ai_content_to_text",
    "_role_localization_ai_requires_stream",
    "_run_emby_role_localization_once",
    "_sanitize_overview_matched_name",
    "_save_emby_role_localization_auto_state_data",
    "_save_emby_role_localization_failure_data",
    "_search_douban_subject_id_by_title",
    "_solve_douban_sec_challenge_nonce",
    "_stop_emby_role_localization",
    "_stop_emby_subtitle_check",
    "_strip_emby_role_actor_prefix",
    "_strip_role_descriptive_prefix",
    "_strip_role_narrative_tail",
    "_strip_trailing_latin_alias",
    "_test_role_localization_ai_translation",
    "_trim_overview_name_edges",
    "_upsert_emby_role_localization_failure",
    "get_emby_role_localization_failure_items",
    "get_emby_role_localization_state",
]
