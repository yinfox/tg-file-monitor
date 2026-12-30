#!/usr/bin/env python3
import argparse
import datetime
import html
import json
import os
import re
import shutil
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple
from urllib.parse import urljoin, urlparse, parse_qs, urlencode, urlunparse

import requests

HOME_URL = ""
MAOYAN_BOX_OFFICE_URL = "https://piaofang.maoyan.com/box-office?ver=normal"
MAOYAN_WEB_HEAT_URL = "https://piaofang.maoyan.com/web-heat"
MAOYAN_WEB_MOVIE_URL = "https://piaofang.maoyan.com/web-heat#4"
MAOYAN_DASHBOARD_MOVIE_URL = "https://piaofang.maoyan.com/i/dashboard/movie"
DOUBAN_AMERICAN_TV_URL = "https://m.douban.com/subject_collection/tv_american"
DOUBAN_KOREAN_TV_URL = "https://m.douban.com/subject_collection/tv_korean"
DOUBAN_JAPANESE_TV_URL = "https://m.douban.com/subject_collection/tv_japanese"
DOUBAN_DOMESTIC_TV_URL = "https://m.douban.com/subject_collection/tv_domestic"
DOUBAN_VARIETY_SHOW_URL = "https://m.douban.com/subject_collection/tv_variety_show"
DOUBAN_ANIMATION_URL = "https://m.douban.com/subject_collection/tv_animation"
DOUBAN_SEARCH_API_URL = "https://m.douban.com/rexxar/api/v2/search"
DOUBAN_SUGGEST_API_URL = "https://movie.douban.com/j/subject_suggest"
DOUBAN_TV_DETAIL_API_URL = "https://m.douban.com/rexxar/api/v2/tv/{subject_id}"
DOUBAN_DEFAULT_TOP_N = 20
DEFAULT_STATE_FILE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "config", "drama_calendar_state.json")
TV_FILTERS_STATE_KEY = "tvchannel_filters.json"
TV_FILTERS_HISTORY_SOURCE_TAG = "source_history"
DEFAULT_DRAMA_LIBRARY_FILE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "config", "drama_library.json")
DRAMA_LIBRARY_TMDB_CACHE_FILE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "config", "drama_library_tmdb_cache.json")

# 追剧总名单数据层（app/drama_library.py）
# 注意：必须 append 而非 insert(0)，否则 app/ 目录会遮蔽 app 包导致 import app.app 失败。
_APP_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "app")
if _APP_DIR not in sys.path:
    sys.path.append(_APP_DIR)
try:
    import drama_library
except Exception:  # pragma: no cover - 仅在极端部署缺失时兜底
    drama_library = None
try:
    from app import drama_env_utils as _drama_env_utils
except ImportError:
    import drama_env_utils as _drama_env_utils
DEFAULT_TMDB_CACHE_FILE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "config", "tmdb_tv_status_cache.json")
SHORT_DRAMA_ONLINE_MAX_WORKERS = max(1, min(4, int(os.environ.get("DRAMA_SHORT_VERIFY_MAX_WORKERS", "1") or 1)))
SHORT_DRAMA_ONLINE_MAX_TITLES = max(0, int(os.environ.get("DRAMA_SHORT_VERIFY_MAX_TITLES", "200") or 200))
SHORT_DRAMA_MAX_DURATION_MINUTES = 20
LONG_DRAMA_MIN_DURATION_MINUTES = 25
FINISH_KEYWORDS = ("完结", "收官", "大结局")
FINISH_EXCLUDE_KEYWORDS = (
    "未完结",
    "未收官",
    "未大结局",
    "即将完结",
    "即将收官",
    "将完结",
    "将收官",
)
TMDB_FINISHED_STATUSES = {"ended", "canceled", "cancelled"}
TMDB_MIN_CONFIDENCE_SCORE = 70
TMDB_MAX_WORKERS_DEFAULT = max(1, min(8, int(os.environ.get("DRAMA_TMDB_MAX_WORKERS", "6") or 6)))
SOURCE_CHOICES = (
    "calendar",
    "maoyan",
    "maoyan_web_movie",
    "douban",
    "douban_asia",
    "douban_domestic",
    "douban_variety",
    "douban_animation",
    "mp_ranking",
    "all",
)
SHORT_DRAMA_SECTION_KEYWORDS = (
    "短剧",
    "微短剧",
    "短剧场",
    "微短剧场",
    "小程序剧",
    "竖屏剧",
    "横屏短剧",
    "短剧集",
    "迷你短剧",
    "爽剧",
    "微剧",
)
SHORT_DRAMA_ONLINE_MARKERS = (
    "短剧",
    "微短剧",
    "微短剧场",
    "短片",
    "短剧版",
    "短剧集",
    "横屏短剧",
    "迷你短剧",
    "竖屏剧",
    "小程序剧",
    "爽剧",
    "微剧",
)
SHORT_DRAMA_INTRO_MARKERS = (
    "短剧",
    "微短剧",
    "微短剧场",
    "竖屏剧",
    "竖屏",
    "横屏短剧",
    "小程序剧",
    "短剧集",
    "迷你短剧",
    "爽剧",
)
_CN_ORIGIN_COUNTRIES = {"CN", "TW", "HK", "MO"}
SECTION_HEADER_RE = re.compile(r"(【[^】]{2,80}】)")
_TMDB_CACHE_LOCK = threading.Lock()
_TMDB_PROXY_URL = (os.environ.get("DRAMA_TMDB_PROXY_URL") or os.environ.get("TMDB_PROXY_URL") or "").strip()
_RETRYABLE_HTTP_STATUS_CODES = {408, 429, 500, 502, 503, 504, 520, 521, 522, 523, 524}


def _tmdb_request_get(url: str, **kwargs):
    kwargs.setdefault("timeout", 20)
    if _TMDB_PROXY_URL and "proxies" not in kwargs:
        kwargs["proxies"] = {
            "http": _TMDB_PROXY_URL,
            "https": _TMDB_PROXY_URL,
        }
    return requests.get(url, **kwargs)


def _normalize_moviepilot_base_url(base_url: str) -> str:
    return _drama_env_utils.normalize_moviepilot_base_url(base_url)


# MoviePilot 推荐栏目榜单（MP 前端「推荐」页的来源板块）。
# cate 对应 /api/v1/recommend/{cate}，value 为抓取页数。
MP_RANKING_BOARDS = (
    ("tmdb_trending", 3),
    ("tmdb_tvs", 2),
    ("tmdb_movies", 2),
    ("douban_tv_hot", 2),
    ("douban_movie_hot", 2),
    ("douban_tv_weekly_global", 2),
    ("douban_tv_weekly_chinese", 1),
    ("douban_showing", 2),
)

# MP 榜单条目 type -> 来源标签 -> 分类。虚拟源 mp_ranking 在入库时按条目类型
# 展开成这些真实来源标签，复用 drama_library.SOURCE_CATEGORY_MAP 正确归类
# （电影/电视剧/动漫/综艺 分开），避免混合源被一律打成 tv。
MP_RANKING_TYPE_SOURCE = {
    "movie": "mp_ranking_movie",
    "tv": "mp_ranking_tv",
    "animation": "mp_ranking_animation",
    "variety": "mp_ranking_variety",
}
# 来源收敛后已废弃的旧来源标签（猫眼/豆瓣直抓）。存量条目上的这些标签
# 在每次写入时被自动摘除：条目若同时命中本次写入则换新来源标签，否则清出名单。
DEPRECATED_SOURCE_TAGS = frozenset({
    "maoyan", "maoyan_web_movie", "maoyan_web_heat",
    "douban", "douban_asia", "douban_domestic", "douban_variety", "douban_animation",
})
# MP type 中文取值 -> 规范 key
_MP_RANKING_TYPE_ALIAS = {
    "电影": "movie",
    "电视剧": "tv",
    "动漫": "animation",
    "动画": "animation",
    "综艺": "variety",
    "tv": "tv",
    "movie": "movie",
    "animation": "animation",
    "variety": "variety",
}


def _mp_ranking_item_type(item: Dict[str, Any]) -> str:
    """把 MP 榜单条目的 type 归一化成 movie/tv/animation/variety。"""
    raw = str(item.get("type") or item.get("media_type") or "").strip().lower()
    if raw in ("电视剧", "tv", "series"):
        return "tv"
    if raw in ("电影", "movie", "film"):
        return "movie"
    if raw in ("动漫", "动画", "animation", "anime"):
        return "animation"
    if raw in ("综艺", "variety", "show", "reality"):
        return "variety"
    # 兜底：用 tmdb 的 media_type / category 字段
    cat = str(item.get("category") or "").strip().lower()
    if cat in ("电影", "movie"):
        return "movie"
    if cat in ("动漫", "动画", "animation"):
        return "animation"
    if cat in ("综艺", "variety"):
        return "variety"
    return "tv"


_REGION_EUROAMERICA = {
    "US", "GB", "FR", "DE", "ES", "IT", "CA", "AU", "NZ", "RU", "SE", "NO", "DK",
    "FI", "NL", "BE", "PL", "IE", "PT", "GR", "AT", "CH", "TR", "IL", "ZA",
}


def _mp_ranking_region(origin_country) -> str:
    """ISO 3166-1 国家码 -> 大陆/港台/日韩/欧美/其他（多地区用 | 连接）。"""
    if isinstance(origin_country, (list, tuple)):
        codes = [str(c or "") for c in origin_country]
    elif origin_country:
        codes = [str(origin_country)]
    else:
        codes = []
    labels: Set[str] = set()
    for c in codes:
        c = c.strip().upper()
        if not c:
            continue
        if c == "CN":
            labels.add("大陆")
        elif c in ("HK", "TW", "MO"):
            labels.add("港台")
        elif c in ("JP", "KR"):
            labels.add("日韩")
        elif c in _REGION_EUROAMERICA:
            labels.add("欧美")
        else:
            labels.add("其他")
    return "|".join(sorted(labels))


# 豆瓣榜条目没有 origin_country，overview「2026 / 韩国 / 剧情…」第二段是制作地区
_OVERVIEW_REGION_MAP = {
    "中国大陆": "大陆", "内地": "大陆", "中国": "大陆",
    "香港": "港台", "台湾": "港台", "澳门": "港台",
    "日本": "日韩", "韩国": "日韩",
    "美国": "欧美", "英国": "欧美", "法国": "欧美", "德国": "欧美", "加拿大": "欧美",
    "澳大利亚": "欧美", "俄罗斯": "欧美", "意大利": "欧美", "西班牙": "欧美",
}


def _region_from_overview(overview) -> str:
    """豆瓣 overview「2026 / 韩国 / 剧情 动作 / …」-> 地区标签（尽力而为）。"""
    text = str(overview or "").strip()
    if not text:
        return ""
    for part in text.split("/"):
        label = _OVERVIEW_REGION_MAP.get(part.strip())
        if label:
            return label
    return ""


def _mp_full_date(raw, year) -> str:
    """豆瓣榜的日期是「05.17」短格式，补上年份拼成完整 ISO 日期。"""
    val = str(raw or "").strip()
    if not val:
        return ""
    m = re.fullmatch(r"(\d{1,2})\.(\d{1,2})", val)
    if m and str(year or "")[:4].isdigit():
        return f"{str(year)[:4]}-{int(m.group(1)):02d}-{int(m.group(2)):02d}"
    return val


def _mp_ranking_air_status(item: Dict[str, Any]) -> str:
    """MP 榜单条目 -> airing/upcoming/ended/unknown（在播/即将播/已完结/未知）。"""
    mtype = _mp_ranking_item_type(item)
    status = str(item.get("status") or "").strip()
    if mtype == "movie":
        rd = str(item.get("release_date") or item.get("first_air_date") or "").strip()
        if not rd:
            return "unknown"
        try:
            d = datetime.date.fromisoformat(rd[:10])
        except Exception:
            return "unknown"
        # 电影：已上映视作「在映」（正在热映/可看），未上映才是「即将播」
        return "airing" if d < datetime.date.today() else "upcoming"
    if status in ("Ended", "Canceled", "Cancelled"):
        return "ended"
    if status in ("Returning Series",):
        return "airing"
    if status in ("Planned", "In Production", "Pilot"):
        return "upcoming"
    next_ep = item.get("next_episode_to_air")
    if isinstance(next_ep, dict) and next_ep.get("air_date"):
        return "airing"
    last_air = str(item.get("last_air_date") or "").strip()
    first_air = str(item.get("first_air_date") or "").strip()
    if first_air:
        try:
            d = datetime.date.fromisoformat(first_air[:10])
            if d > datetime.date.today():
                return "upcoming"
        except Exception:
            pass
    if last_air:
        return "airing"
    return "unknown"


def _tmdb_enrich_fields(tmdb_id: int, media_type: str, api_key: str, language: str, timeout: int) -> Dict[str, str]:
    """按 TMDB detail 接口补 region/first_air_date/last_air_date/air_status 字段（尽力而为，失败返回空）。"""
    token = str(api_key or "").strip()
    if not token or not tmdb_id:
        return {}
    path = "movie" if media_type == "movie" else "tv"
    headers = {"User-Agent": "Mozilla/5.0 (compatible; drama-calendar-bot/1.0)", "Accept": "application/json"}
    try:
        resp = _tmdb_request_get(
            f"https://api.themoviedb.org/3/{path}/{int(tmdb_id)}",
            params={"api_key": token, "language": (language or "zh-CN").strip() or "zh-CN"},
            headers=headers,
            timeout=max(3, int(timeout or 8)),
        )
        detail = resp.json()
    except Exception:
        return {}
    if not isinstance(detail, dict):
        return {}
    if media_type == "movie":
        rd = str(detail.get("release_date") or "").strip()
        air_status = "unknown"
        if rd:
            try:
                air_status = "airing" if rd[:10] < datetime.date.today().isoformat() else "upcoming"
            except Exception:
                air_status = "unknown"
        return {
            "region": _mp_ranking_region(detail.get("origin_country")),
            "first_air_date": rd,
            "last_air_date": "",
            "air_status": air_status,
        }
    is_short, short_reason = _classify_tmdb_tv_short_drama(detail, category="tv")
    out = {
        "region": _mp_ranking_region(detail.get("origin_country")),
        "first_air_date": str(detail.get("first_air_date") or "").strip(),
        "last_air_date": str(detail.get("last_air_date") or "").strip(),
        "air_status": _mp_ranking_air_status({
            "type": "tv",
            "status": detail.get("status"),
            "next_episode_to_air": detail.get("next_episode_to_air"),
            "first_air_date": detail.get("first_air_date"),
            "last_air_date": detail.get("last_air_date"),
        }),
    }
    if is_short is True and short_reason:
        out["short_drama_reason"] = short_reason
    return out


def _mp_ranking_undecided_titles(
    titles_by_source: Dict[str, List[str]],
    meta_by_title: Dict[str, Dict[str, Any]],
) -> List[str]:
    """payload 判不了完结状态的剧集条目标题（豆瓣榜 status/日期字段全 null，
    air_status 落成 unknown；ended 但缺 last_air_date 的也同样判不了）。
    电影不走完结清理，不纳入。"""
    return sorted({
        t for src, titles in titles_by_source.items() for t in titles
        if src != "mp_ranking_movie"
        and str((meta_by_title.get(t) or {}).get("air_status") or "") in ("", "unknown", "ended")
    })


def _cut_titles_from_sources(titles_by_source: Dict[str, List[str]], cut: Set[str]) -> None:
    """就地从来源标题列表剔除 cut 中的标题；空来源整个删除。"""
    if not cut:
        return
    for src in list(titles_by_source):
        kept = [t for t in titles_by_source[src] if t not in cut]
        if kept:
            titles_by_source[src] = kept
        else:
            del titles_by_source[src]


def _fetch_mp_ranking_boards(
    base_url: str,
    token: str,
    *,
    timeout: int = 15,
    min_year: int = 0,
    categories: str = "",
    regions: str = "",
    air_statuses: str = "",
    ended_grace_days: int = 0,
    movie_older_than_days: int = 0,
) -> Tuple[Dict[str, List[str]], str, Dict[str, Dict[str, Any]]]:
    """拉 MP 推荐栏目 8 榜，按条目类型拆成来源标签 -> 标题列表。

    min_year：首播/上映年份低于该值的条目（长青老剧/老片）不收入，避免
    TMDB 热门榜把「绝命毒师」「辛普森一家」这类常青老剧灌进名单。
    categories/regions/air_statuses：入库过滤规则（逗号分隔白名单，空=不过滤）。
    类别 movie/tv/animation/variety；地区 大陆/港台/日韩/欧美/其他；
    状态 airing/upcoming/ended/unknown。
    ended_grace_days：已完结（ended）且完结超过该天数的剧集不收入（0=不限制）。
    与完结清理共用同一阈值语义：完结老剧赖在热门榜上时，没有这道闸就会
    「入库→加订阅→完结清理→删订阅」每轮调度空转一次。完结天数按条目的
    last_air_date 计算；缺 last_air_date 无法证明已完结超期，保留不剔。
    返回 (titles_by_source, source_url, meta_by_title)：meta 携带地区/首播/
    完结/在播状态等字段，供 sink 写入名单条目。
    """
    base = f"{str(base_url or '').strip().rstrip('/')}/api/v1/recommend"
    cat_set = {c.strip() for c in str(categories or "").split(",") if c.strip()}
    region_set = {r.strip() for r in str(regions or "").split(",") if r.strip()}
    status_set = {s.strip() for s in str(air_statuses or "").split(",") if s.strip()}
    try:
        ended_grace_days = max(0, int(ended_grace_days or 0))
    except Exception:
        ended_grace_days = 0
    today = datetime.date.today()
    result: Dict[str, List[str]] = {}
    meta: Dict[str, Dict[str, Any]] = {}
    seen: Set[str] = set()
    filtered_out = 0
    stale_ended_out = 0
    stale_movie_out = 0
    for cate, pages in MP_RANKING_BOARDS:
        for page in range(1, pages + 1):
            try:
                resp = requests.get(
                    f"{base}/{cate}",
                    params={"token": token, "page": page, "count": 30},
                    timeout=max(5, int(timeout or 15)),
                )
                payload = resp.json()
            except Exception as exc:
                print(f"[WARN] MP 推荐榜抓取失败 {cate} p{page}: {type(exc).__name__}")
                break
            batch = payload if isinstance(payload, list) else (payload.get("data") if isinstance(payload, dict) else None)
            if not isinstance(batch, list) or not batch:
                break
            for m in batch:
                if not isinstance(m, dict):
                    continue
                title = _clean_extracted_title(str(m.get("title") or m.get("name") or ""))
                if not title:
                    continue
                year_raw = str(m.get("year") or "").strip()
                year_num = 0
                try:
                    year_num = int(year_raw[:4]) if year_raw[:4].isdigit() else 0
                except Exception:
                    year_num = 0
                if min_year > 0 and year_num and year_num < min_year:
                    continue
                item_type = _mp_ranking_item_type(m)
                m_region = _mp_ranking_region(m.get("origin_country"))
                m_status = _mp_ranking_air_status(m)
                # 入库过滤规则：类别/地区/状态白名单（空 = 不过滤该维度）
                if cat_set and item_type not in cat_set:
                    filtered_out += 1
                    continue
                if region_set:
                    item_regions = {r for r in m_region.split("|") if r}
                    if not (item_regions & region_set):
                        filtered_out += 1
                        continue
                if status_set and m_status not in status_set:
                    filtered_out += 1
                    continue
                if ended_grace_days > 0 and m_status == "ended":
                    # 豆瓣榜条目的 last_air_date 可能是 "05.17" 短格式，补年份再解析
                    last_air_raw = _mp_full_date(str(m.get("last_air_date") or "").strip(), year_raw)
                    ended_days = None
                    if last_air_raw:
                        try:
                            ended_days = (today - datetime.date.fromisoformat(last_air_raw[:10])).days
                        except Exception:
                            ended_days = None
                    if ended_days is not None and ended_days > ended_grace_days:
                        stale_ended_out += 1
                        continue
                if movie_older_than_days > 0 and item_type == "movie":
                    # 电影「上映超期」闸：与名单存量清理 remove_movie_premiere_after_days
                    # 阈值对齐。电影不参与剧集完结复核（_mp_ranking_undecided_titles
                    # 显式排除 movie），若榜单侧不拦，老片会「收录→存量清理移除→删订阅
                    # →下轮又收录」每轮空转（如《阿姆鲁姆》2025 上映仍赖在 douban_showing）。
                    # release_date 可能是「05.15」短格式，_mp_full_date 补年份再解析；
                    # 日期缺失/解析失败保留（宁漏剔，不误杀热映新片）。
                    release_raw = _mp_full_date(
                        str(m.get("first_air_date") or m.get("release_date") or "").strip(),
                        year_raw,
                    )
                    released_days = None
                    if release_raw:
                        try:
                            released_days = (today - datetime.date.fromisoformat(release_raw[:10])).days
                        except Exception:
                            released_days = None
                    if released_days is not None and released_days > movie_older_than_days:
                        stale_movie_out += 1
                        continue
                norm = _normalize_title_for_match(title)
                if not norm or norm in seen:
                    continue
                seen.add(norm)
                source = MP_RANKING_TYPE_SOURCE.get(item_type, "mp_ranking_tv")
                result.setdefault(source, []).append(title)
                meta[title] = {
                    "tmdb_id": m.get("tmdb_id"),
                    # category 供续集编号保号（潜伏6/狱卒2 不剥成第一部）与入库分类覆盖；
                    # item_type 取值与 drama_library 分类常量一致（movie/tv/animation/variety）
                    "category": item_type,
                    "region": m_region or _region_from_overview(m.get("overview")),
                    "first_air_date": _mp_full_date(m.get("first_air_date") or m.get("release_date"), m.get("year")),
                    "last_air_date": str(m.get("last_air_date") or "").strip(),
                    "air_status": m_status,
                    "poster": str(m.get("poster_path") or "").strip(),
                    "aliases": [str(t).strip() for t in (m.get("en_title"), m.get("hk_title"),
                                                         m.get("tw_title"), m.get("sg_title"),
                                                         m.get("original_title")) if str(t or "").strip()],
                }
                # 豆瓣榜可能只给年份，没有可补全的首映日期。
                if item_type == "movie" and year_num:
                    meta[title]["year"] = str(year_num)
                fetched = len(seen)
    if filtered_out:
        print(f"[INFO] MP 推荐榜: 按类别/地区/状态规则过滤掉 {filtered_out} 条")
    if stale_ended_out:
        print(f"[INFO] MP 推荐榜: 完结超过 {ended_grace_days} 天的剧集剔除 {stale_ended_out} 条")
    if stale_movie_out:
        print(f"[INFO] MP 推荐榜: 上映超过 {movie_older_than_days} 天的电影剔除 {stale_movie_out} 条")
    return result, f"{base_url}/api/v1/recommend/*", meta



def _tmdb_result_title_values(item: Dict[str, Any]) -> List[str]:
    values: List[str] = []
    seen: Set[str] = set()
    for key in ("name", "original_name", "title", "original_title"):
        value = _clean_extracted_title(str(item.get(key) or ""))
        norm = _normalize_title_for_match(value)
        if not value or not norm or norm in seen:
            continue
        seen.add(norm)
        values.append(value)
    return values


def _tmdb_exact_title_match(title: str, item: Dict[str, Any]) -> bool:
    target_norm = _normalize_title_for_match(title)
    return bool(target_norm) and any(
        _normalize_title_for_match(value) == target_norm
        for value in _tmdb_result_title_values(item)
    )


def _tmdb_containing_title_conflicts(
    title: str,
    results: Sequence[Dict[str, Any]],
) -> List[str]:
    """Return longer TMDB titles that could match a short subscription title."""
    target_norm = _normalize_title_for_match(title)
    if not target_norm:
        return []

    conflicts: List[str] = []
    seen: Set[str] = set()
    for item in results or []:
        if not isinstance(item, dict):
            continue
        for value in _tmdb_result_title_values(item):
            norm = _normalize_title_for_match(value)
            if norm == target_norm or target_norm not in norm or norm in seen:
                continue
            seen.add(norm)
            conflicts.append(value)
    return conflicts[:20]


def _resolve_tmdb_tv_identity_for_sync(
    title: str,
    *,
    api_key: str,
    language: str,
    region: str,
    timeout: int,
    year_tolerance: int,
    min_confidence_score: int,
    reference_year: Optional[int] = None,
) -> Tuple[Optional[Dict[str, Any]], str]:
    token = str(api_key or "").strip()
    raw_title = str(title or "").strip()
    if not token or not raw_title:
        return None, "tmdb_disabled"

    headers = {
        "User-Agent": "Mozilla/5.0 (compatible; drama-calendar-bot/1.0)",
        "Accept": "application/json",
    }

    try:
        timeout_seconds = max(3, int(timeout or 8))
    except Exception:
        timeout_seconds = 8

    try:
        search_resp = _tmdb_request_get(
            "https://api.themoviedb.org/3/search/tv",
            params={
                "api_key": token,
                "query": raw_title,
                "language": (language or "zh-CN").strip() or "zh-CN",
                "region": (region or "CN").strip() or "CN",
                "include_adult": "false",
            },
            headers=headers,
            timeout=timeout_seconds,
        )
        search_resp.raise_for_status()
    except Exception as e:
        return None, f"tmdb_search_error:{e}"

    payload = search_resp.json() if search_resp.content else {}
    results = payload.get("results") if isinstance(payload, dict) else None
    if not isinstance(results, list) or not results:
        return None, "tmdb_no_match"

    picked, score, score_reason = _tmdb_pick_best_result(
        raw_title,
        results,
        preferred_region=(region or "CN"),
        reference_year=reference_year,
        year_tolerance=year_tolerance,
    )
    if not picked:
        return None, "tmdb_no_match"
    if not _tmdb_exact_title_match(raw_title, picked):
        return None, f"tmdb_non_exact_title(score={score},reason={score_reason})"

    try:
        min_score = max(1, int(min_confidence_score or TMDB_MIN_CONFIDENCE_SCORE))
    except Exception:
        min_score = TMDB_MIN_CONFIDENCE_SCORE
    if score < min_score:
        return None, f"tmdb_low_confidence(score={score},reason={score_reason})"

    try:
        tmdb_id = int(picked.get("id"))
    except Exception:
        return None, "tmdb_invalid_id"

    tmdb_name = _clean_extracted_title(str(picked.get("name") or picked.get("original_name") or raw_title)) or raw_title
    first_air_date = _parse_iso_date(str(picked.get("first_air_date") or ""))
    year = str(first_air_date.year) if isinstance(first_air_date, datetime.date) else ""
    resolved = {
        "tmdbid": tmdb_id,
        "name": tmdb_name,
        "year": year,
        "exclude_titles": _tmdb_containing_title_conflicts(raw_title, results),
    }
    # 补地区/首播/完结/在播状态字段（detail 接口，尽力而为）
    resolved.update(_tmdb_enrich_fields(tmdb_id, "tv", token, language, timeout_seconds))
    return resolved, f"tmdbid={tmdb_id},score={score},reason={score_reason}"


def _movie_year_matches(candidate: Dict[str, Any], reference_year: Optional[int], tolerance: int) -> bool:
    """榜单指定了年份时，电影候选和历史缓存都必须能确认年份在容差内。"""
    if not reference_year:
        return True
    date = _parse_iso_date(candidate.get("release_date"))
    year = str(date.year if date else candidate.get("year") or "").strip()
    return year.isdigit() and abs(int(year) - reference_year) <= max(0, int(tolerance or 0))


def _resolve_tmdb_movie_identity_for_sync(
    title: str,
    *,
    api_key: str,
    language: str,
    region: str,
    timeout: int,
    year_tolerance: int,
    min_confidence_score: int,
    reference_year: Optional[int] = None,
) -> Tuple[Optional[Dict[str, Any]], str]:
    token = str(api_key or "").strip()
    raw_title = str(title or "").strip()
    if not token or not raw_title:
        return None, "tmdb_disabled"

    headers = {
        "User-Agent": "Mozilla/5.0 (compatible; drama-calendar-bot/1.0)",
        "Accept": "application/json",
    }

    try:
        timeout_seconds = max(3, int(timeout or 8))
    except Exception:
        timeout_seconds = 8

    try:
        search_resp = _tmdb_request_get(
            "https://api.themoviedb.org/3/search/movie",
            params={
                "api_key": token,
                "query": raw_title,
                "language": (language or "zh-CN").strip() or "zh-CN",
                "region": (region or "CN").strip() or "CN",
                "include_adult": "false",
            },
            headers=headers,
            timeout=timeout_seconds,
        )
        search_resp.raise_for_status()
    except Exception as e:
        return None, f"tmdb_movie_search_error:{e}"

    payload = search_resp.json() if search_resp.content else {}
    results = payload.get("results") if isinstance(payload, dict) else None
    if not isinstance(results, list) or not results:
        return None, "tmdb_movie_no_match"

    # 先按年份过滤再评分。仅扣 25 分仍会让同名老片以 95 分通过默认阈值。
    candidates = results
    if reference_year:
        candidates = [
            item for item in results if isinstance(item, dict)
            and _movie_year_matches(item, reference_year, year_tolerance)
        ]
        if not candidates:
            return None, f"tmdb_movie_year_mismatch(reference_year={reference_year})"

    picked, score, score_reason = _tmdb_pick_best_result(
        raw_title,
        candidates,
        preferred_region=(region or "CN"),
        reference_year=reference_year,
        year_tolerance=year_tolerance,
    )
    if not picked:
        return None, "tmdb_movie_no_match"

    try:
        min_score = max(1, int(min_confidence_score or TMDB_MIN_CONFIDENCE_SCORE))
    except Exception:
        min_score = TMDB_MIN_CONFIDENCE_SCORE
    if score < min_score:
        return None, f"tmdb_movie_low_confidence(score={score},reason={score_reason})"

    try:
        tmdb_id = int(picked.get("id"))
    except Exception:
        return None, "tmdb_movie_invalid_id"

    tmdb_name = _clean_extracted_title(str(picked.get("title") or picked.get("original_title") or raw_title)) or raw_title
    release_date = _parse_iso_date(str(picked.get("release_date") or ""))
    year = str(release_date.year) if isinstance(release_date, datetime.date) else ""
    resolved = {
        "tmdbid": tmdb_id,
        "name": tmdb_name,
        "year": year,
        "type": "电影",
        "exclude_titles": _tmdb_containing_title_conflicts(raw_title, results),
    }
    # 补地区/首播/完结/在播状态字段（detail 接口，尽力而为）
    resolved.update(_tmdb_enrich_fields(tmdb_id, "movie", token, language, timeout_seconds))
    return resolved, f"tmdb_movie_id={tmdb_id},score={score},reason={score_reason}"


def _resolve_tmdb_identity_by_id_for_sync(
    tmdbid: int,
    *,
    media_type: str,
    api_key: str,
    language: str,
    timeout: int,
) -> Tuple[Optional[Dict[str, Any]], str]:
    """按权威 tmdbid 直接取 TMDB 身份（detail 接口，跳过标题搜索）。

    清单/总名单已给出确认的 tmdbid 时用它代替标题搜索：同名老剧/翻拍
    （如「好一个乖乖女」2025 vs 2026）按标题搜索必然撞错版本。
    返回字段与 _resolve_tmdb_tv_identity_for_sync 对齐，便于调用方复用。
    """
    token = str(api_key or "").strip()
    try:
        tmdb_id = int(tmdbid)
    except Exception:
        tmdb_id = 0
    if not token or tmdb_id <= 0:
        return None, "tmdb_disabled"
    kind = "movie" if str(media_type or "") == "电影" else "tv"
    try:
        timeout_seconds = max(3, int(timeout or 8))
    except Exception:
        timeout_seconds = 8
    try:
        resp = _tmdb_request_get(
            f"https://api.themoviedb.org/3/{kind}/{tmdb_id}",
            params={"api_key": token, "language": (language or "zh-CN").strip() or "zh-CN"},
            timeout=timeout_seconds,
        )
        resp.raise_for_status()
    except Exception as e:
        return None, f"tmdb_detail_error:{type(e).__name__}"
    detail = resp.json() if resp.content else {}
    if not isinstance(detail, dict) or detail.get("id") != tmdb_id:
        return None, "tmdb_detail_mismatch"
    if kind == "movie":
        name = _clean_extracted_title(str(detail.get("title") or detail.get("original_title") or ""))
        date = _parse_iso_date(str(detail.get("release_date") or ""))
    else:
        name = _clean_extracted_title(str(detail.get("name") or detail.get("original_name") or ""))
        date = _parse_iso_date(str(detail.get("first_air_date") or ""))
    year = str(date.year) if isinstance(date, datetime.date) else ""
    resolved: Dict[str, Any] = {"tmdbid": tmdb_id, "name": name, "year": year, "exclude_titles": []}
    if kind == "movie":
        resolved["type"] = "电影"
    resolved.update(_tmdb_enrich_fields(tmdb_id, kind, token, language, timeout_seconds))
    return resolved, f"tmdbid={tmdb_id},source=library_hint"


def _sync_moviepilot_subscriptions(
    titles: Sequence[str],
    *,
    enabled: bool,
    base_url: str,
    api_token: str,
    timeout: int = 15,
    tmdb_api_key: str = "",
    tmdb_language: str = "zh-CN",
    tmdb_region: str = "CN",
    tmdb_timeout: int = 8,
    tmdb_year_tolerance: int = 2,
    tmdb_min_score: int = TMDB_MIN_CONFIDENCE_SCORE,
    all_seasons: bool = False,
    emby_base_url: str = "",
    emby_api_key: str = "",
    emby_user_id: str = "",
    emby_library_ids: str = "",
    dry_run: bool = False,
    tmdbid_hints: Optional[Dict[str, Dict[str, Any]]] = None,
    emby_path_prefixes: str = "",
    history_reopen_cooldown_hours: float = 24.0,
) -> Dict[str, Any]:
    result: Dict[str, Any] = {
        "enabled": bool(enabled),
        "skipped": False,
        "message": "",
        "attempted": 0,
        "added": 0,
        "existing": 0,
        "failed": 0,
        "tmdb_enriched": 0,
        "tmdb_miss": 0,
        "failures": [],
    }
    if not enabled:
        result["skipped"] = True
        result["message"] = "未启用 moviepilot-sync"
        return result

    normalized_titles = dedupe_titles_normalized(titles or [])
    if not normalized_titles:
        result["skipped"] = True
        result["message"] = "无可同步剧名"
        return result

    normalized_base_url = _normalize_moviepilot_base_url(base_url)
    token = str(api_token or "").strip()
    if not normalized_base_url:
        result["skipped"] = True
        result["message"] = "moviepilot-url 为空"
        return result
    if not token:
        result["skipped"] = True
        result["message"] = "moviepilot-token 为空"
        return result

    if all_seasons:
        return _sync_moviepilot_all_seasons(
            normalized_titles, base_url=normalized_base_url, api_token=token,
            timeout=timeout, tmdb_api_key=tmdb_api_key,
            tmdb_language=tmdb_language, tmdb_region=tmdb_region,
            tmdb_timeout=tmdb_timeout, tmdb_year_tolerance=tmdb_year_tolerance,
            tmdb_min_score=tmdb_min_score, emby_base_url=emby_base_url,
            emby_api_key=emby_api_key, emby_user_id=emby_user_id,
            emby_library_ids=emby_library_ids, dry_run=dry_run,
            tmdbid_hints=tmdbid_hints, emby_path_prefixes=emby_path_prefixes,
            history_reopen_cooldown_hours=history_reopen_cooldown_hours,
        )

    try:
        timeout_seconds = max(3, int(timeout or 15))
    except Exception:
        timeout_seconds = 15

    subscribe_url = f"{normalized_base_url}/api/v1/subscribe/"
    params = {"token": token}

    for title in normalized_titles:
        result["attempted"] += 1
        tmdb_note = ""
        payload = {
            "name": title,
            "type": "电视剧",
        }
        # 总名单/清单已确认 tmdbid 的条目优先按 ID 取身份：同名老剧/翻拍按标题
        # 搜索会订错版本（如清单「深夜食堂(2009){tmdb-47008}」被撞成 2017 版）。
        hint = (tmdbid_hints or {}).get(_normalize_title_for_match(title))
        if isinstance(hint, dict) and hint.get("pending"):
            result["deferred"] = result.get("deferred", 0) + 1
            continue
        hint_ref_year: Optional[int] = None
        tmdb_payload = None
        if isinstance(hint, dict):
            try:
                hint_ref_year = int(str(hint.get("year") or "").strip()) or None
            except Exception:
                hint_ref_year = None
        if isinstance(hint, dict) and hint.get("tmdbid"):
            hint_media_type = "电影" if str(hint.get("media_type") or "") == "电影" else "电视剧"
            hint_payload, hint_note = _resolve_tmdb_identity_by_id_for_sync(
                int(hint["tmdbid"]),
                media_type=hint_media_type,
                api_key=(tmdb_api_key or "").strip(),
                language=(tmdb_language or "zh-CN"),
                timeout=tmdb_timeout,
            )
            if isinstance(hint_payload, dict) and hint_payload.get("tmdbid"):
                tmdb_payload = hint_payload
                tmdb_note = hint_note
                payload["type"] = hint_media_type
        if tmdb_payload is None:
            tmdb_payload, tmdb_note = _resolve_tmdb_tv_identity_for_sync(
                title,
                api_key=(tmdb_api_key or "").strip(),
                language=(tmdb_language or "zh-CN"),
                region=(tmdb_region or "CN"),
                timeout=tmdb_timeout,
                year_tolerance=tmdb_year_tolerance,
                min_confidence_score=tmdb_min_score,
                reference_year=hint_ref_year,
            )
        if isinstance(tmdb_payload, dict) and tmdb_payload.get("tmdbid"):
            payload["tmdbid"] = int(tmdb_payload.get("tmdbid"))
            # MoviePilot v2 resolves the media again when only the legacy
            # tmdbid field is sent. Send its canonical identity fields too.
            payload["media_source"] = "themoviedb"
            payload["media_id"] = str(int(tmdb_payload.get("tmdbid")))
            resolved_name = str(tmdb_payload.get("name") or "").strip()
            if resolved_name:
                payload["name"] = resolved_name
            resolved_year = str(tmdb_payload.get("year") or "").strip()
            if resolved_year:
                payload["year"] = resolved_year
            exclude_titles = tmdb_payload.get("exclude_titles") or []
            if isinstance(exclude_titles, list):
                collision_exclude = "|".join(
                    re.escape(str(item).strip())
                    for item in exclude_titles
                    if str(item).strip()
                )
                if collision_exclude:
                    payload["exclude"] = collision_exclude
            result["tmdb_enriched"] += 1
        else:
            movie_payload, movie_note = _resolve_tmdb_movie_identity_for_sync(
                title,
                api_key=(tmdb_api_key or "").strip(),
                language=(tmdb_language or "zh-CN"),
                region=(tmdb_region or "CN"),
                timeout=tmdb_timeout,
                year_tolerance=tmdb_year_tolerance,
                min_confidence_score=tmdb_min_score,
                reference_year=hint_ref_year,
            )
            if isinstance(movie_payload, dict) and movie_payload.get("tmdbid"):
                payload["type"] = "电影"
                payload["tmdbid"] = int(movie_payload.get("tmdbid"))
                payload["media_source"] = "themoviedb"
                payload["media_id"] = str(int(movie_payload.get("tmdbid")))
                resolved_name = str(movie_payload.get("name") or "").strip()
                if resolved_name:
                    payload["name"] = resolved_name
                resolved_year = str(movie_payload.get("year") or "").strip()
                if resolved_year:
                    payload["year"] = resolved_year
                exclude_titles = movie_payload.get("exclude_titles") or []
                if isinstance(exclude_titles, list):
                    collision_exclude = "|".join(
                        re.escape(str(item).strip())
                        for item in exclude_titles
                        if str(item).strip()
                    )
                    if collision_exclude:
                        payload["exclude"] = collision_exclude
                tmdb_note = movie_note
                result["tmdb_enriched"] += 1
            else:
                result["tmdb_miss"] += 1

        try:
            resp = requests.post(
                subscribe_url,
                params=params,
                json=payload,
                timeout=timeout_seconds,
            )
        except Exception as e:
            result["failed"] += 1
            result["failures"].append(f"{title}: 请求异常 {e}")
            continue

        resp_json = None
        resp_text = ""
        try:
            resp_json = resp.json()
        except Exception:
            resp_text = str(resp.text or "").strip()

        if resp.status_code >= 400:
            detail = ""
            if isinstance(resp_json, dict):
                detail = str(resp_json.get("detail") or resp_json.get("message") or "").strip()
            if not detail and resp_text:
                detail = resp_text[:240]
            msg = f"HTTP {resp.status_code}"
            if detail:
                msg = f"{msg} {detail}"
            if tmdb_note and tmdb_note != "tmdb_disabled":
                msg = f"{msg} [{tmdb_note}]"
            result["failed"] += 1
            result["failures"].append(f"{title}: {msg}")
            continue

        success = True
        message = ""
        if isinstance(resp_json, dict):
            success = bool(resp_json.get("success", True))
            message = str(resp_json.get("message") or "").strip()
        elif resp_text:
            message = resp_text[:240]

        if not success:
            result["failed"] += 1
            detail = message or "MoviePilot 返回失败"
            if tmdb_note and tmdb_note != "tmdb_disabled":
                detail = f"{detail} [{tmdb_note}]"
            result["failures"].append(f"{title}: {detail}")
            continue

        if "已存在" in message:
            result["existing"] += 1
        else:
            result["added"] += 1

    return result


def _sync_json_get(url: str, *, params: dict, timeout: int, tmdb: bool = False):
    """Read service data without including credential-bearing URLs in errors."""
    try:
        response = (_tmdb_request_get if tmdb else requests.get)(url, params=params, timeout=timeout)
        if response.status_code >= 400:
            raise ValueError(f"HTTP {response.status_code}")
        return response.json()
    except requests.RequestException as exc:
        raise ValueError(f"请求失败: {type(exc).__name__}") from None


def _sync_emby_items(base: str, key: str, path: str, params: dict) -> list:
    """Read every page; an incomplete library must never look like an empty one."""
    items, seen, start = [], set(), 0
    for _ in range(300):
        data = _sync_json_get(base + path, params={
            **params, "api_key": key, "StartIndex": start, "Limit": 500,
        }, timeout=20)
        page = data.get("Items") if isinstance(data, dict) else None
        if not isinstance(page, list):
            raise ValueError("Emby 列表格式异常")
        total = data.get("TotalRecordCount")
        if not page:
            if isinstance(total, int) and start < total:
                raise ValueError("Emby 分页提前结束")
            return items
        if any(not isinstance(item, dict) or not item.get("Id") for item in page):
            raise ValueError("Emby 条目缺少 ID")
        new_ids = {str(item["Id"]) for item in page} - seen
        if not new_ids:
            raise ValueError("Emby 分页重复")
        items.extend(item for item in page if str(item["Id"]) not in seen)
        seen.update(new_ids)
        start += len(page)
        if isinstance(total, int) and start >= total:
            return items
        if not isinstance(total, int) and len(page) < 500:
            return items
    raise ValueError("Emby 分页超过限制")


def _sync_emby_inventory(base: str, key: str, user: str, library_ids: str, *, include_all_versions: bool = False):
    if not base or not key:
        raise ValueError("Emby 未配置，已阻止自动新增订阅")
    if not re.fullmatch(r"[0-9a-fA-F-]{32,36}", user):
        users = _sync_emby_items(base, key, "/Users/Query", {})
        matches = [item for item in users if str(item.get("Name") or "").casefold() == user.casefold()]
        if not user and len(users) == 1:
            matches = users
        if len(matches) != 1:
            raise ValueError("无法唯一解析 Emby 用户")
        user = str(matches[0]["Id"])
    series, seen = [], set()
    parents = list(dict.fromkeys(value for value in re.split(r"[,;\s]+", library_ids.strip()) if value))
    # 启用路径白名单时改查全局 /Items（不带 /Users/{user}），避免 Emby 按用户视图折叠
    # 同影片/同剧多网盘合并版本时只返回非白名单主版本、隐藏白名单网盘（如 115）副本。
    items_endpoint = "/Items" if include_all_versions else f"/Users/{user}/Items"
    for parent in parents or [""]:
        params = {"Recursive": "true", "IncludeItemTypes": "Series,Movie", "Fields": "ProviderIds,ProductionYear,Path,MediaSources"}
        if parent:
            params["ParentId"] = parent
        for item in _sync_emby_items(base, key, items_endpoint, params):
            if str(item["Id"]) not in seen:
                seen.add(str(item["Id"]))
                series.append(item)
    return user, series


def _sync_emby_path_allowed(entry: Any, path_prefixes: Sequence[str]) -> bool:
    """配置了路径白名单时，主 Path 或任一 MediaSources[].Path 命中前缀即放行；
    所有路径均缺失的条目保守保留，避免个别条目不带 Path 时被误判缺失而触发重复下载。
    前缀不匹配时按最后一段目录名整段匹配，兼容 Emby 容器挂载根与填写根不同；
    该兜底仅对含字母/数字的有辨识度段名启用——纯中文通用库名（电影/电视剧）
    在每个网盘下都会重复出现，整段匹配会把其它盘文件误判成已入库。
    （与 app/drama_subscriptions._emby_path_allowed 同一规则，脚本独立实现）"""
    if not path_prefixes:
        return True
    if not isinstance(entry, dict):
        return False
    paths: List[str] = []
    main_path = str(entry.get("Path") or "").strip().replace("\\", "/")
    if main_path:
        paths.append(main_path)
    media_sources = entry.get("MediaSources")
    if isinstance(media_sources, list):
        for src in media_sources:
            if not isinstance(src, dict):
                continue
            src_path = str(src.get("Path") or "").strip().replace("\\", "/")
            if src_path and src_path not in paths:
                paths.append(src_path)
    if not paths:
        return True
    for path in paths:
        path_padded = f"/{path.strip('/')}/"
        for raw in path_prefixes:
            prefix = str(raw or "").strip().replace("\\", "/")
            if not prefix:
                continue
            head = prefix if prefix.endswith("/") else prefix + "/"
            if path == prefix.rstrip("/") or path.startswith(head):
                return True
            last_seg = prefix.rstrip("/").rsplit("/", 1)[-1]
            if last_seg and re.search(r"[A-Za-z0-9]", last_seg) and f"/{last_seg}/" in path_padded:
                return True
    return False


HISTORY_REOPEN_COOLDOWN_HOURS = 24.0


def _sync_parse_path_prefixes(raw: Any) -> List[str]:
    return [value for value in re.split(r"[,;\n]+", str(raw or "")) if value.strip()]


def _sync_parse_history_timestamp(raw: Any) -> Optional[float]:
    """Parse MoviePilot subscribe history timestamp (ISO-8601 or 'YYYY-MM-DD HH:MM:SS')."""
    text = str(raw or "").strip()
    if not text:
        return None
    normalized = text[:-1] + "+00:00" if text.endswith(("Z", "z")) else text
    try:
        dt = datetime.datetime.fromisoformat(normalized)
        return dt.timestamp()
    except ValueError:
        pass
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            dt = datetime.datetime.strptime(text, fmt)
            return dt.timestamp()
        except ValueError:
            continue
    return None


def _sync_emby_season_numbers(episodes: list) -> Dict[int, Set[int]]:
    numbers: Dict[int, Set[int]] = {}
    for item in episodes:
        if item.get("IsMissing") is True or str(item.get("LocationType") or "").lower() in ("missing", "virtual"):
            continue
        try:
            season = int(item.get("ParentIndexNumber"))
            first = int(item.get("IndexNumber"))
            last = int(item.get("IndexNumberEnd") or first)
        except (TypeError, ValueError):
            raise ValueError("Emby 集号不完整，无法可靠比对") from None
        if season == 0:
            continue
        # Emby may expose a numbered special such as S08E00 alongside the
        # regular season. It cannot satisfy an expected 1..N range, so ignore
        # it without invalidating the rest of the season inventory.
        if season < 0 or first < 1 or last < first or last - first > 1000:
            continue
        numbers.setdefault(season, set()).update(range(first, last + 1))
    return numbers


def _sync_moviepilot_all_seasons(
    titles: Sequence[str], *, base_url: str, api_token: str, timeout: int,
    tmdb_api_key: str, tmdb_language: str, tmdb_region: str, tmdb_timeout: int,
    tmdb_year_tolerance: int, tmdb_min_score: int, emby_base_url: str,
    emby_api_key: str, emby_user_id: str, emby_library_ids: str, dry_run: bool = False,
    tmdbid_hints: Optional[Dict[str, Dict[str, Any]]] = None,
    emby_path_prefixes: str = "",
    history_reopen_cooldown_hours: float = HISTORY_REOPEN_COOLDOWN_HOURS,
) -> Dict[str, Any]:
    """Expand a whitelist into explicit seasons, comparing the same season in Emby."""
    path_prefixes = _sync_parse_path_prefixes(emby_path_prefixes)
    now_ts = time.time()
    try:
        reopen_cooldown_seconds = max(0.0, float(history_reopen_cooldown_hours or 0.0)) * 3600.0
    except (TypeError, ValueError):
        reopen_cooldown_seconds = HISTORY_REOPEN_COOLDOWN_HOURS * 3600.0
    result = dict(enabled=True, skipped=False, message="", attempted=0, added=0, existing=0,
                  failed=0, tmdb_enriched=0, tmdb_miss=0, library_complete=0, history_complete=0,
                  history_reopened=0, deferred=0,
                  history_error="", history_unavailable=0, history_items=0, history_keyed=0,
                  movie_history_error="", movie_history_items=0, movie_history_keyed=0,
                  path_prefix_filtered=0,
                  failures=[], decisions=[], planned=0, dry_run=dry_run)
    params = {"token": api_token}
    base = emby_base_url.strip().rstrip("/")
    try:
        if not tmdb_api_key:
            raise ValueError("TMDB 未配置，无法确定全部季；已阻止默认 S01")
        payload = _sync_json_get(base_url + "/api/v1/subscribe/list", params=params, timeout=timeout)
        subscriptions = payload if isinstance(payload, list) else payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(subscriptions, list):
            raise ValueError("MoviePilot 订阅列表格式异常")
        completed_history = []
        history_error = ""
        try:
            history_payload = _sync_json_get(
                base_url + "/api/v1/subscribe/history/电视剧",
                params={**params, "page": 1, "count": 10000}, timeout=timeout,
            )
            if isinstance(history_payload, list):
                completed_history = history_payload
            elif isinstance(history_payload, dict) and isinstance(history_payload.get("data"), list):
                completed_history = history_payload["data"]
            else:
                history_error = "订阅历史响应格式异常"
        except (ValueError, TypeError, requests.RequestException) as exc:
            # History is an additional guard. A temporary API failure must not
            # make the Emby reconciliation unsafe or invent a completed title,
            # but it must never be silently treated as "no completed history"
            # either: that recreates finished subscriptions on every pass.
            completed_history = []
            history_error = str(exc) or type(exc).__name__
        # 电影同理：MP 会把已完成（或洗版完成）的电影订阅移出活跃列表转入
        # 历史。不读电影历史的话，库里还没入库的电影（未上映/下载中）每轮核对
        # 都会被当成缺失重新添加，形成「添加→完成→再添加」刷屏（复联5 等）。
        movie_history_error = ""
        movie_history_items = 0
        try:
            movie_history_payload = _sync_json_get(
                base_url + "/api/v1/subscribe/history/电影",
                params={**params, "page": 1, "count": 10000}, timeout=timeout,
            )
            if isinstance(movie_history_payload, list):
                movie_history = movie_history_payload
            elif isinstance(movie_history_payload, dict) and isinstance(movie_history_payload.get("data"), list):
                movie_history = movie_history_payload["data"]
            else:
                movie_history = []
                movie_history_error = "电影订阅历史响应格式异常"
            completed_history = completed_history + movie_history
            movie_history_items = len(movie_history)
        except (ValueError, TypeError, requests.RequestException) as exc:
            movie_history_error = str(exc) or type(exc).__name__
        if path_prefixes:
            user, inventory = _sync_emby_inventory(
                base, emby_api_key, str(emby_user_id or "").strip(), emby_library_ids, include_all_versions=True
            )
        else:
            user, inventory = _sync_emby_inventory(base, emby_api_key, str(emby_user_id or "").strip(), emby_library_ids)
        if not inventory:
            # An empty (or mis-scoped) Emby inventory would mark every title as
            # missing and re-create every subscription; refuse to act instead.
            raise ValueError("Emby 目标库未检索到任何条目，请检查库范围配置；已阻止自动新增订阅")
    except (ValueError, TypeError, requests.RequestException) as exc:
        result.update(skipped=True, message=str(exc), failed=len(titles))
        return result

    def moviepilot_media_id(item: dict) -> str:
        """Return the canonical TMDB identity used by MP v2 and v3 APIs."""
        raw_tmdbid = item.get("tmdbid")
        if raw_tmdbid not in (None, "", 0, "0"):
            return str(raw_tmdbid).strip()
        source = str(item.get("media_source") or "").strip().lower()
        if source and source not in {"themoviedb", "tmdb"}:
            return ""
        raw_media_id = item.get("media_id")
        if raw_media_id in (None, "", 0, "0"):
            return ""
        return str(raw_media_id).strip()

    existing_by_key = {}
    for item in subscriptions:
        if not isinstance(item, dict):
            continue
        try:
            media_id = moviepilot_media_id(item)
            if not media_id:
                continue
            key = (str(item.get("type")), media_id, int(item.get("season") or 0))
        except (TypeError, ValueError):
            continue
        existing_by_key[key] = item
    # MP 偶发把订阅存成 tmdbid 为空（识别待完成或失败，如「阿姆鲁姆」），
    # existing_by_key 永远匹配不到它，每轮核对都会重复 subscribe/add 刷屏通知。
    # 对这类无身份条目按 类型+名称+年份 建兜底索引，判为 existing 不再重订。
    existing_by_name = {}
    for item in subscriptions:
        if not isinstance(item, dict):
            continue
        if moviepilot_media_id(item):
            continue
        name_norm = _normalize_title_for_match(str(item.get("name") or ""))
        if not name_norm:
            continue
        try:
            name_key = (str(item.get("type") or ""), name_norm,
                        str(item.get("year") or "").strip(), int(item.get("season") or 0))
        except (TypeError, ValueError):
            continue
        existing_by_name[name_key] = item
    history_keys = set()
    history_latest_ts: Dict[Tuple[str, str, int], float] = {}
    history_items = 0
    history_tv_items = 0
    history_tv_keyed = 0
    movie_history_keyed = 0
    for item in completed_history:
        if not isinstance(item, dict):
            continue
        history_items += 1
        try:
            media_id = moviepilot_media_id(item)
            if not media_id:
                if str(item.get("type") or "") != "电影":
                    history_tv_items += 1
                continue
            key = (str(item.get("type")), media_id, int(item.get("season") or 0))
            history_keys.add(key)
            parsed_ts = _sync_parse_history_timestamp(item.get("date"))
            if parsed_ts is not None:
                prev_ts = history_latest_ts.get(key)
                history_latest_ts[key] = parsed_ts if prev_ts is None else max(prev_ts, parsed_ts)
            if str(item.get("type") or "") == "电影":
                movie_history_keyed += 1
            else:
                history_tv_items += 1
                history_tv_keyed += 1
        except (TypeError, ValueError):
            continue

    def _is_history_in_reopen_cooldown(key: Tuple[str, str, int]) -> bool:
        if reopen_cooldown_seconds <= 0:
            return False
        ts = history_latest_ts.get(key)
        if ts is None:
            return False
        return (now_ts - ts) < reopen_cooldown_seconds
    # 历史读不到、或读到了却没有任何条目能被识别（字段结构不兼容）时，都不能
    # 当成“没有已完成订阅”，否则已完成的季会在每轮核对里被反复重建。
    history_unusable = bool(history_error) or (history_tv_items > 0 and not history_tv_keyed)
    movie_history_unusable = bool(movie_history_error) or (movie_history_items > 0 and not movie_history_keyed)

    def plan_title(title):
        options = dict(api_key=tmdb_api_key, language=tmdb_language, region=tmdb_region,
                       timeout=tmdb_timeout, year_tolerance=tmdb_year_tolerance,
                       min_confidence_score=tmdb_min_score)
        # Reuse a unique exact-title provider identity already in the user's
        # library/subscriptions. Regional TMDB ranking must not reject a known
        # US/UK series simply because the configured preferred region is CN.
        known = {}
        title_norm = _normalize_title_for_match(title)
        for item in inventory:
            provider = item.get("ProviderIds") or {}
            provider_id = provider.get("Tmdb") or provider.get("TMDB")
            if provider_id and item.get("Type") in ("Series", "Movie") and _normalize_title_for_match(item.get("Name") or "") == title_norm:
                mtype = "电视剧" if item["Type"] == "Series" else "电影"
                known[(mtype, str(provider_id))] = {"tmdbid": int(provider_id), "name": item["Name"], "year": str(item.get("ProductionYear") or "")}
        for item in subscriptions:
            media_id = moviepilot_media_id(item)
            if media_id and item.get("type") in ("电视剧", "电影") and _normalize_title_for_match(item.get("name") or "") == title_norm:
                known[(item["type"], media_id)] = {"tmdbid": int(media_id), "name": item["name"], "year": str(item.get("year") or "")}
        # 总名单/清单给出的权威 tmdbid 优先级最高：Emby/订阅里的同名条目
        # 很可能是同名老剧（如「好一个乖乖女」2025 老版 vs 清单 2026 续作），
        # known 复用会把新条目绑回老剧身份，标题搜索同理。
        hint = (tmdbid_hints or {}).get(title_norm)
        if isinstance(hint, dict) and hint.get("pending"):
            return [dict(title=title, type="电影", action="deferred", reason="movie_identity_pending")]
        hint_ref_year: Optional[int] = None
        if isinstance(hint, dict):
            try:
                hint_ref_year = int(str(hint.get("year") or "").strip()) or None
            except Exception:
                hint_ref_year = None
        identity_from_hint = False
        title_year_disambiguated = False
        if isinstance(hint, dict) and hint.get("tmdbid"):
            hint_media_type = "电影" if str(hint.get("media_type") or "") == "电影" else "电视剧"
            identity, _hint_note = _resolve_tmdb_identity_by_id_for_sync(
                int(hint["tmdbid"]), media_type=hint_media_type,
                api_key=tmdb_api_key, language=tmdb_language, timeout=tmdb_timeout)
            if not identity:
                # 权威身份的明细拉取失败不能退化成标题搜索（那正是要规避的
                # 撞名场景）：本轮暂缓，下一轮重试。
                raise ValueError(f"总名单指定的 TMDB 身份拉取失败（tmdbid={hint['tmdbid']}），稍后重试")
            media_type = hint_media_type
            identity_from_hint = True
        else:
            identity = None
            media_type = "电视剧"
            if len(known) == 1:
                (known_type, _), candidate = next(iter(known.items()))
                # 名单年份与同名库存/订阅年份差超容差 → 同名不同片（如名单是
                # 豆瓣榜《双喜》2025、库里是 2010 老片），放弃复用改走年份加权搜索
                candidate_year = str(candidate.get("year") or "").strip()
                year_conflict = bool(
                    hint_ref_year and candidate_year.isdigit()
                    and abs(int(candidate_year) - hint_ref_year) > max(0, int(tmdb_year_tolerance or 0))
                )
                if year_conflict:
                    title_year_disambiguated = True
                else:
                    media_type = known_type
                    identity = candidate
            if identity is None:
                search_options = dict(options, reference_year=hint_ref_year)
                identity, note = _resolve_tmdb_tv_identity_for_sync(title, **search_options)
                media_type = "电视剧"
                if not identity and note == "tmdb_no_match":
                    identity, note = _resolve_tmdb_movie_identity_for_sync(title, **search_options)
                    media_type = "电影"
        if not identity:
            # A transient metadata failure must never silently create S01.
            raise ValueError("TMDB 未能可靠识别媒体，稍后重试")
        tmdbid = int(identity["tmdbid"])
        if media_type == "电视剧":
            detail = _sync_json_get(f"https://api.themoviedb.org/3/tv/{tmdbid}",
                                   params={"api_key": tmdb_api_key, "language": tmdb_language},
                                   timeout=tmdb_timeout, tmdb=True)
            if not isinstance(detail, dict) or not isinstance(detail.get("seasons"), list):
                raise ValueError("TMDB 季列表异常")
            if detail.get("id") != tmdbid:
                raise ValueError("TMDB 返回的身份与请求不一致")
            targets = {}
            for season in detail["seasons"]:
                number, count = int(season["season_number"]), int(season.get("episode_count") or 0)
                if number > 0:
                    targets[number] = count
            if not targets:
                raise ValueError("TMDB 尚无正式季信息")
        else:
            targets = {0: 1}

        matches = []
        title_norms = {_normalize_title_for_match(title), _normalize_title_for_match(identity.get("name") or "")}
        for item in inventory:
            expected_type = "Series" if media_type == "电视剧" else "Movie"
            if item.get("Type") != expected_type:
                continue
            provider = item.get("ProviderIds") or {}
            item_id = str(provider.get("Tmdb") or provider.get("TMDB") or "")
            if item_id == str(tmdbid):
                matches.append(item)
            elif not item_id and _normalize_title_for_match(item.get("Name") or "") in title_norms:
                if identity_from_hint or title_year_disambiguated:
                    # 权威身份/年份已消歧：同名无 ID 条目是另一部剧
                    # （典型：老版已入库、名单订阅翻拍/续作），不算冲突。
                    continue
                # Same-title remakes are not interchangeable; without an ID the
                # year must be present and agree before the library can qualify.
                if str(item.get("ProductionYear") or "") == str(identity.get("year") or "") and identity.get("year"):
                    matches.append(item)
                else:
                    raise ValueError("Emby 同名条目缺少可靠身份，暂缓自动订阅")
        # Emby 里明明存在同名条目，却没通过 TMDB 身份匹配（缺 ID、ID 与 TMDB
        # 解析结果不一致或年份不符）。此时若判为“库里没有”，每轮核对都会重新
        # 创建同一个订阅：MP 完成后移出活跃列表，下一轮又被当成缺集新建。
        # 权威 hint 身份/年份消歧除外：同名条目就是另一部剧（老版/原版），不阻断新版本订阅。
        same_name_items = []
        expected_type = "Series" if media_type == "电视剧" else "Movie"
        for item in inventory:
            if item.get("Type") != expected_type:
                continue
            if _normalize_title_for_match(item.get("Name") or "") in title_norms:
                same_name_items.append(item)
        if not matches and same_name_items and not (identity_from_hint or title_year_disambiguated):
            raise ValueError("Emby 已存在同名剧集但刮削身份不一致，已暂缓自动订阅")
        present = {}
        other_present = {}
        movie_matches = matches
        if media_type == "电视剧":
            for item in matches:
                ep_params = {"Fields": "ParentIndexNumber,IndexNumber,IndexNumberEnd,LocationType,IsMissing,Path,MediaSources"}
                # 启用路径白名单时不传 UserId：Emby 在带 UserId 查询分集时会按用户视图
                # 折叠多网盘合并版本（只返回非白名单主版本，且不展开其它网盘 MediaSources），
                # 会把白名单网盘里早已全齐的剧集误判为缺集并触发 history_reopen 反复重开订阅。
                if not path_prefixes and user:
                    ep_params["UserId"] = user
                episodes = _sync_emby_items(base, emby_api_key, f"/Shows/{item['Id']}/Episodes", ep_params)
                if path_prefixes:
                    # 入库比对路径白名单：Emby 合并多网盘（115/光鸭等）同一部剧时，
                    # 只统计白名单前缀下的集数，其它盘的文件不算已入库。
                    kept = []
                    dropped = []
                    for ep in episodes:
                        if _sync_emby_path_allowed(ep, path_prefixes):
                            kept.append(ep)
                        else:
                            dropped.append(ep)
                    result["path_prefix_filtered"] += len(dropped)
                    episodes = kept
                    for ep in dropped:
                        try:
                            for season, numbers in _sync_emby_season_numbers([ep]).items():
                                other_present.setdefault(season, set()).update(numbers)
                        except ValueError:
                            continue
                for season, numbers in _sync_emby_season_numbers(episodes).items():
                    present.setdefault(season, set()).update(numbers)
        elif path_prefixes and matches:
            movie_matches = [m for m in matches if _sync_emby_path_allowed(m, path_prefixes)]
            result["path_prefix_filtered"] += len(matches) - len(movie_matches)
        actions = []
        for season, count in sorted(targets.items()):
            key = (media_type, str(tmdbid), season)
            valid_range = set(range(1, count + 1))
            numbers = present.get(season, set()) & valid_range
            other_only_numbers = (other_present.get(season, set()) & valid_range) - numbers
            if media_type == "电视剧":
                other_disk_shadow_gap = (
                    bool(path_prefixes) and count > 0 and len(numbers) < count and bool(other_only_numbers)
                )
            else:
                other_disk_shadow_gap = bool(path_prefixes) and bool(matches) and not bool(movie_matches)
            decision = dict(title=title, name=identity.get("name") or title, tmdbid=tmdbid,
                            type=media_type, season=season, total=count, in_library=len(numbers))
            subscription = existing_by_key.get(key)
            if subscription is None:
                # 无 tmdbid 订阅的名称+年份兜底（identity 年份缺失时退化为仅名称）。
                identity_year = str(identity.get("year") or "").strip()
                for cand_norm in title_norms:
                    if not cand_norm:
                        continue
                    candidate = existing_by_name.get((media_type, cand_norm, identity_year, season))
                    if candidate is None and not identity_year:
                        candidate = existing_by_name.get((media_type, cand_norm, "", season))
                    if candidate is not None:
                        subscription = candidate
                        break
            if subscription is not None:
                wash_enabled = subscription.get("best_version") in (True, 1, "1", "true", "True", "on")
                if len(numbers) == count and not wash_enabled and moviepilot_media_id(subscription):
                    decision["action"] = "delete_complete"
                    decision["subscription_id"] = subscription.get("id")
                else:
                    decision["action"] = "existing"
            elif key in history_keys and not (other_disk_shadow_gap and not _is_history_in_reopen_cooldown(key)):
                # MoviePilot removes a completed subscription from the active
                # list and stores it in history. Treat that season as complete
                # so a whitelist reconciliation cannot recreate the download.
                decision["action"] = "history_complete"
                if other_disk_shadow_gap:
                    decision["reason"] = "history_reopen_cooldown"
            elif media_type == "电影" and movie_history_unusable and matches:
                decision["action"] = "deferred"
                decision["reason"] = "history_unavailable"
            elif media_type != "电影" and history_unusable and matches:
                # 订阅历史读不到（或条目结构无法识别）时，无法确认该季是否已经
                # 完成过。库里已经存在该剧条目却仍缺集，一旦判为新增就会在每轮
                # 核对里反复重建订阅。宁可暂缓并写入日志，也不制造重复订阅。
                decision["action"] = "deferred"
                decision["reason"] = "history_unavailable"
            elif count <= 0:
                decision["action"] = "deferred"
            elif (media_type == "电影" and bool(movie_matches)) or (media_type == "电视剧" and len(numbers) == count):
                decision["action"] = "library_complete"
            else:
                decision["action"] = "add"
                if key in history_keys and other_disk_shadow_gap:
                    decision["reason"] = "history_reopen_path_whitelist_gap"
                body = {"name": identity.get("name") or title, "type": media_type, "tmdbid": tmdbid}
                if identity.get("year"):
                    body["year"] = identity["year"]
                if media_type == "电视剧":
                    body["season"] = season
                conflicts = identity.get("exclude_titles") or []
                if conflicts:
                    body["exclude"] = "|".join(re.escape(str(value)) for value in conflicts)
                decision["payload"] = body
            actions.append(decision)
        return actions

    # All reads finish before any write. Title failures are isolated and retry
    # on the next whitelist reconciliation; existing subscriptions are untouched.
    with ThreadPoolExecutor(max_workers=min(4, len(titles))) as executor:
        futures = [(title, executor.submit(plan_title, title)) for title in titles]
        for title, future in futures:
            try:
                result["decisions"].extend(future.result())
                result["tmdb_enriched"] += 1
            except Exception as exc:
                result["failed"] += 1
                reason = str(exc) if isinstance(exc, ValueError) else type(exc).__name__
                result["failures"].append(f"{title}: {reason}")
    submitted = set()
    for decision in result["decisions"]:
        action = decision["action"]
        if action == "delete_complete":
            result["planned"] += 1
            if dry_run:
                continue
            subscription_id = decision.get("subscription_id")
            try:
                subscription_id = int(subscription_id)
                response = requests.delete(base_url + f"/api/v1/subscribe/{subscription_id}",
                                            params=params, timeout=timeout)
                data = response.json()
                if response.status_code >= 400 or (isinstance(data, dict) and data.get("success") is False):
                    raise ValueError(f"删除失败 HTTP {response.status_code}")
                result.setdefault("deleted", 0)
                result["deleted"] += 1
            except Exception as exc:
                result["failed"] += 1
                result["failures"].append(f"{decision['title']} S{decision['season']:02d}: {type(exc).__name__}")
            continue
        if action != "add":
            result[action] += 1
            if decision.get("reason") == "history_unavailable":
                result["history_unavailable"] += 1
            continue
        key = (decision["type"], decision["tmdbid"], decision["season"])
        if key in submitted:
            decision["action"] = "existing"
            result["existing"] += 1
            continue
        submitted.add(key)
        result["planned"] += 1
        if dry_run:
            if decision.get("reason") == "history_reopen_path_whitelist_gap":
                result["history_reopened"] += 1
            continue
        result["attempted"] += 1
        label = f"{decision['title']} S{decision['season']:02d}"
        try:
            response = requests.post(base_url + "/api/v1/subscribe/", params=params,
                                     json=decision["payload"], timeout=timeout)
            data = response.json()
            if response.status_code >= 400 or not isinstance(data, dict) or not data.get("success"):
                raise ValueError(f"新增失败 HTTP {response.status_code}")
            if "已存在" in str(data.get("message") or ""):
                result["existing"] += 1
            else:
                result["added"] += 1
                if decision.get("reason") == "history_reopen_path_whitelist_gap":
                    result["history_reopened"] += 1
        except Exception as exc:
            result["failed"] += 1
            result["failures"].append(f"{label}: {type(exc).__name__}")
    result["history_error"] = history_error
    result["history_items"] = history_items
    result["history_keyed"] = len(history_keys)
    result["movie_history_error"] = movie_history_error
    result["movie_history_items"] = movie_history_items
    result["movie_history_keyed"] = movie_history_keyed
    return result


def _collect_removed_titles(before_titles: Sequence[str], after_titles: Sequence[str]) -> List[str]:
    return _drama_env_utils.collect_removed_titles(before_titles, after_titles)


def _collect_added_titles(before_titles: Sequence[str], after_titles: Sequence[str]) -> List[str]:
    return _drama_env_utils.collect_added_titles(before_titles, after_titles)


def _is_moviepilot_tv_type(raw_type: str) -> bool:
    return _drama_env_utils.is_moviepilot_tv_type(raw_type)


def _is_moviepilot_media_type(raw_type: str) -> bool:
    return _drama_env_utils.is_moviepilot_media_type(raw_type)


def _remove_moviepilot_subscriptions_by_titles(
    titles: Sequence[str],
    *,
    enabled: bool,
    base_url: str,
    api_token: str,
    timeout: int = 15,
) -> Dict[str, Any]:
    result: Dict[str, Any] = {
        "enabled": bool(enabled),
        "skipped": False,
        "message": "",
        "attempted": 0,
        "deleted": 0,
        "missing": 0,
        "failed": 0,
        "failures": [],
    }
    if not enabled:
        result["skipped"] = True
        result["message"] = "未启用 moviepilot-sync"
        return result

    target_titles = dedupe_titles_normalized(titles or [])
    if not target_titles:
        result["skipped"] = True
        result["message"] = "无可删除剧名"
        return result

    normalized_base_url = _normalize_moviepilot_base_url(base_url)
    token = str(api_token or "").strip()
    if not normalized_base_url:
        result["skipped"] = True
        result["message"] = "moviepilot-url 为空"
        return result
    if not token:
        result["skipped"] = True
        result["message"] = "moviepilot-token 为空"
        return result

    try:
        timeout_seconds = max(3, int(timeout or 15))
    except Exception:
        timeout_seconds = 15

    params = {"token": token}
    list_url = f"{normalized_base_url}/api/v1/subscribe/list"
    try:
        list_resp = requests.get(list_url, params=params, timeout=timeout_seconds)
    except Exception as e:
        result["skipped"] = True
        result["message"] = f"获取订阅列表失败: {e}"
        return result

    list_payload = None
    try:
        list_payload = list_resp.json()
    except Exception:
        list_payload = None

    if list_resp.status_code >= 400:
        detail = ""
        if isinstance(list_payload, dict):
            detail = str(list_payload.get("detail") or list_payload.get("message") or "").strip()
        if not detail:
            detail = (list_resp.text or "").strip()[:200]
        result["skipped"] = True
        result["message"] = f"获取订阅列表失败: HTTP {list_resp.status_code} {detail}"
        return result

    if isinstance(list_payload, list):
        subscribe_list = list_payload
    elif isinstance(list_payload, dict) and isinstance(list_payload.get("data"), list):
        subscribe_list = list_payload.get("data") or []
    else:
        subscribe_list = []

    subscribe_ids_by_norm: Dict[str, List[int]] = {}
    for item in subscribe_list:
        if not isinstance(item, dict):
            continue
        if not _is_moviepilot_media_type(item.get("type")):
            continue
        name = str(item.get("name") or "").strip()
        norm = _normalize_title_for_match(name)
        if not norm:
            continue
        try:
            sid = int(item.get("id"))
        except Exception:
            continue
        subscribe_ids_by_norm.setdefault(norm, []).append(sid)

    deleted_ids: Set[int] = set()
    for title in target_titles:
        result["attempted"] += 1
        norm = _normalize_title_for_match(title)
        target_ids = subscribe_ids_by_norm.get(norm) or []
        if not target_ids:
            result["missing"] += 1
            continue
        for sid in target_ids:
            if sid in deleted_ids:
                continue
            deleted_ids.add(sid)
            delete_url = f"{normalized_base_url}/api/v1/subscribe/{sid}"
            try:
                del_resp = requests.delete(delete_url, params=params, timeout=timeout_seconds)
            except Exception as e:
                result["failed"] += 1
                result["failures"].append(f"{title}: 删除 id={sid} 请求异常 {e}")
                continue

            del_payload = None
            try:
                del_payload = del_resp.json()
            except Exception:
                del_payload = None

            if del_resp.status_code >= 400:
                detail = ""
                if isinstance(del_payload, dict):
                    detail = str(del_payload.get("detail") or del_payload.get("message") or "").strip()
                if not detail:
                    detail = (del_resp.text or "").strip()[:200]
                result["failed"] += 1
                result["failures"].append(f"{title}: 删除 id={sid} HTTP {del_resp.status_code} {detail}")
                continue

            if isinstance(del_payload, dict) and ('success' in del_payload) and (not bool(del_payload.get('success'))):
                result["failed"] += 1
                detail = str(del_payload.get("message") or "").strip()
                result["failures"].append(f"{title}: 删除 id={sid} {detail or 'success=false'}")
                continue

            result["deleted"] += 1

    return result


def _guard_moviepilot_tv_subscription_states(
    titles: Sequence[str],
    *,
    enabled: bool,
    base_url: str,
    api_token: str,
    timeout: int = 15,
    pending_total_episode_le: int = 1,
    resume_total_episode_gt: int = 1,
    finish_checker=None,
) -> Dict[str, Any]:
    result: Dict[str, Any] = {
        "enabled": bool(enabled),
        "skipped": False,
        "message": "",
        "attempted": 0,
        "deleted": 0,
        "set_pending": 0,
        "set_running": 0,
        "failed": 0,
        "failures": [],
    }
    if not enabled:
        result["skipped"] = True
        result["message"] = "未启用 moviepilot-sync"
        return result

    target_titles = dedupe_titles_normalized(titles or [])
    if not target_titles:
        result["skipped"] = True
        result["message"] = "无可保护剧名"
        return result

    normalized_base_url = _normalize_moviepilot_base_url(base_url)
    token = str(api_token or "").strip()
    if not normalized_base_url:
        result["skipped"] = True
        result["message"] = "moviepilot-url 为空"
        return result
    if not token:
        result["skipped"] = True
        result["message"] = "moviepilot-token 为空"
        return result

    try:
        timeout_seconds = max(3, int(timeout or 15))
    except Exception:
        timeout_seconds = 15

    try:
        pending_threshold = max(0, int(pending_total_episode_le))
    except Exception:
        pending_threshold = 1
    try:
        resume_threshold = max(0, int(resume_total_episode_gt))
    except Exception:
        resume_threshold = 1

    params = {"token": token}
    list_url = f"{normalized_base_url}/api/v1/subscribe/list"
    try:
        list_resp = requests.get(list_url, params=params, timeout=timeout_seconds)
    except Exception as e:
        result["skipped"] = True
        result["message"] = f"获取订阅列表失败: {e}"
        return result

    list_payload = None
    try:
        list_payload = list_resp.json()
    except Exception:
        list_payload = None

    if list_resp.status_code >= 400:
        detail = ""
        if isinstance(list_payload, dict):
            detail = str(list_payload.get("detail") or list_payload.get("message") or "").strip()
        if not detail:
            detail = (list_resp.text or "").strip()[:200]
        result["skipped"] = True
        result["message"] = f"获取订阅列表失败: HTTP {list_resp.status_code} {detail}"
        return result

    if isinstance(list_payload, list):
        subscribe_list = list_payload
    elif isinstance(list_payload, dict) and isinstance(list_payload.get("data"), list):
        subscribe_list = list_payload.get("data") or []
    else:
        subscribe_list = []

    # 只处理电视剧订阅，避免影响电影逻辑。
    subscribe_items_by_norm: Dict[str, List[Dict[str, Any]]] = {}
    for item in subscribe_list:
        if not isinstance(item, dict):
            continue
        if not _is_moviepilot_tv_type(item.get("type")):
            continue
        name = str(item.get("name") or "").strip()
        norm = _normalize_title_for_match(name)
        if not norm:
            continue
        subscribe_items_by_norm.setdefault(norm, []).append(item)

    touched_ids: Set[int] = set()
    for title in target_titles:
        norm = _normalize_title_for_match(title)
        if not norm:
            continue
        items = subscribe_items_by_norm.get(norm) or []
        if not items:
            continue

        for item in items:
            try:
                sid = int(item.get("id"))
            except Exception:
                continue
            if sid in touched_ids:
                continue
            touched_ids.add(sid)
            result["attempted"] += 1

            state = str(item.get("state") or "").strip().upper()
            try:
                total_episode = int(item.get("total_episode") or 0)
            except Exception:
                total_episode = 0
            try:
                lack_episode = int(item.get("lack_episode"))
            except (TypeError, ValueError):
                lack_episode = None
            wash_enabled = item.get("best_version") in (True, 1, "1", "true", "True", "on")

            if lack_episode == 0 and not wash_enabled:
                if total_episode <= 0:
                    # MP 尚未枚举到该季（刚添加/季未开播）时 total=lack=0。这不是
                    # “已完结”，删掉只会让下一轮同步重新添加，形成“添加→删除→
                    # 再添加”的死循环（MP 每轮都推送「已添加订阅」通知）。
                    continue
                if finish_checker is not None:
                    try:
                        title_finished = bool(finish_checker(title, item))
                    except Exception:
                        title_finished = False
                    if not title_finished:
                        # 在播剧“已播集全部入库”时 MP 同样报 lack=0，但后续还会
                        # 出新集。删订阅既丢更新，又会被下一轮同步重新添加（同样
                        # 的死循环）。只有确认整剧完结才允许删除。
                        continue
                delete_url = f"{normalized_base_url}/api/v1/subscribe/{sid}"
                try:
                    delete_resp = requests.delete(delete_url, params=params, timeout=timeout_seconds)
                except Exception as e:
                    result["failed"] += 1
                    result["failures"].append(f"{title}: 删除已完结订阅 id={sid} 失败 {e}")
                    continue
                delete_payload = None
                try:
                    delete_payload = delete_resp.json()
                except Exception:
                    delete_payload = None
                if delete_resp.status_code >= 400 or (
                    isinstance(delete_payload, dict)
                    and "success" in delete_payload
                    and not bool(delete_payload.get("success"))
                ):
                    detail = ""
                    if isinstance(delete_payload, dict):
                        detail = str(delete_payload.get("message") or delete_payload.get("detail") or "").strip()
                    if not detail:
                        detail = (delete_resp.text or "").strip()[:200]
                    result["failed"] += 1
                    result["failures"].append(f"{title}: 删除已完结订阅 id={sid} 失败 HTTP {delete_resp.status_code} {detail}")
                    continue
                result["deleted"] += 1
                continue

            target_state = ""
            if wash_enabled:
                if state == "R":
                    continue
                target_state = "R"
            elif total_episode <= pending_threshold and state != "P":
                target_state = "P"
            elif total_episode > resume_threshold and state == "P" and lack_episode is not None and lack_episode > 0:
                target_state = "R"
            if not target_state:
                continue

            status_url = f"{normalized_base_url}/api/v1/subscribe/status/{sid}"
            status_params = {"token": token, "state": target_state}
            try:
                status_resp = requests.put(status_url, params=status_params, timeout=timeout_seconds)
            except Exception as e:
                result["failed"] += 1
                result["failures"].append(f"{title}: 更新状态 id={sid} 失败 {e}")
                continue

            status_payload = None
            try:
                status_payload = status_resp.json()
            except Exception:
                status_payload = None

            if status_resp.status_code >= 400:
                detail = ""
                if isinstance(status_payload, dict):
                    detail = str(status_payload.get("detail") or status_payload.get("message") or "").strip()
                if not detail:
                    detail = (status_resp.text or "").strip()[:200]
                result["failed"] += 1
                result["failures"].append(f"{title}: 更新状态 id={sid} HTTP {status_resp.status_code} {detail}")
                continue

            if isinstance(status_payload, dict) and ("success" in status_payload) and (not bool(status_payload.get("success"))):
                result["failed"] += 1
                detail = str(status_payload.get("message") or "").strip()
                result["failures"].append(f"{title}: 更新状态 id={sid} {detail or 'success=false'}")
                continue

            if target_state == "P":
                result["set_pending"] += 1
            elif target_state == "R":
                result["set_running"] += 1

    return result


def _normalize_sources(raw_sources: Sequence[str]) -> List[str]:
    normalized: List[str] = []
    seen: Set[str] = set()
    for raw in raw_sources or []:
        for item in str(raw or "").split(","):
            source = item.strip()
            if not source:
                continue
            if source not in SOURCE_CHOICES:
                raise ValueError(f"不支持的数据源: {source}")
            if source == "all":
                return ["all"]
            if source not in seen:
                normalized.append(source)
                seen.add(source)
    return normalized or ["calendar"]


def _normalize_douban_collection_url(raw_url: str, fallback_url: str = DOUBAN_AMERICAN_TV_URL) -> str:
    return _drama_env_utils.normalize_douban_collection_url(raw_url, fallback_url=fallback_url)


def _parse_keyword_filters(raw_keywords: str) -> List[str]:
    if not raw_keywords:
        return []
    items: List[str] = []
    seen: Set[str] = set()
    for part in re.split(r"[\n,]+", str(raw_keywords or "")):
        keyword = _clean_extracted_title(part)
        if not keyword or keyword in seen:
            continue
        items.append(keyword)
        seen.add(keyword)
    return items


def _apply_source_keyword_filters(
    titles: Sequence[str],
    *,
    source_name: str,
    whitelist_keywords: Sequence[str],
    blacklist_keywords: Sequence[str],
) -> Tuple[List[str], List[Tuple[str, str]], List[Tuple[str, str]]]:
    whitelist = [str(item).strip() for item in (whitelist_keywords or []) if str(item).strip()]
    blacklist = [str(item).strip() for item in (blacklist_keywords or []) if str(item).strip()]
    if not whitelist and not blacklist:
        return list(titles), [], []

    kept: List[str] = []
    removed_by_whitelist: List[Tuple[str, str]] = []
    removed_by_blacklist: List[Tuple[str, str]] = []

    for title in titles:
        current = str(title or "").strip()
        if not current:
            continue
        if whitelist:
            matched_whitelist = next((keyword for keyword in whitelist if keyword in current), "")
            if not matched_whitelist:
                removed_by_whitelist.append((current, "未命中任何白名单"))
                continue
        matched_blacklist = next((keyword for keyword in blacklist if keyword in current), "")
        if matched_blacklist:
            removed_by_blacklist.append((current, matched_blacklist))
            continue
        kept.append(current)

    print(
        f"[INFO] {source_name} 过滤: whitelist={len(whitelist)} blacklist={len(blacklist)} "
        f"removed_by_whitelist={len(removed_by_whitelist)} removed_by_blacklist={len(removed_by_blacklist)} kept={len(kept)}"
    )
    if removed_by_whitelist:
        for item, reason in removed_by_whitelist[:10]:
            print(f"  - whitelist剔除: {item} [原因: {reason}]")
    if removed_by_blacklist:
        for item, reason in removed_by_blacklist[:10]:
            print(f"  - blacklist剔除: {item} [命中: {reason}]")
    return kept, removed_by_whitelist, removed_by_blacklist


def _clean_extracted_title(title: str) -> str:
    return _drama_env_utils.clean_extracted_title(title, require_space_before_season=False)


def _strip_trailing_series_season_suffix(title: str) -> str:
    s = _clean_extracted_title(title)
    if not s:
        return ""

    # 兼容清洗符号后形成的“剧名第2季”。
    s = re.sub(r"第[一二三四五六七八九十百零两0-9]+季$", "", s).strip()

    m = re.match(r"^(.+?)\s*([0-9]{1,2})$", s)
    if not m:
        return s

    base = m.group(1).strip()
    # 仅把中文标题末尾的 1-2 位数字视为季数，避开 1988/2024 等年份型标题。
    if len(re.findall(r"[\u4e00-\u9fff]", base)) >= 2 and re.search(r"[\u4e00-\u9fff]$", base):
        return base
    return s


def _season_suffix_preserve_movies(
    titles: Sequence[str],
    *meta_maps: Optional[Dict[str, Dict[str, Any]]],
) -> List[str]:
    """按 meta 类别挑出电影标题：结尾数字是续集编号（潜伏6/床下有人4/狱卒2），
    季数后缀清理时必须保留原题——剥掉既会撞第一部老片，也会让榜单自带的
    tmdb_id 元数据与入库标题脱钩（元数据按原题做键）。"""
    preserved: List[str] = []
    for title in titles or []:
        for meta_map in meta_maps:
            mv = (meta_map or {}).get(title)
            if isinstance(mv, dict) and str(mv.get("category") or "") == "movie":
                preserved.append(title)
                break
    return preserved


def _normalize_series_season_suffix_titles(
    items: Sequence[str],
    preserve_titles: Sequence[str] = (),
) -> Tuple[List[str], int]:
    result: List[str] = []
    changed = 0
    preserve_norms = {
        _normalize_title_for_match(item)
        for item in (preserve_titles or [])
        if _normalize_title_for_match(item)
    }
    for item in items or []:
        original = str(item or "").strip()
        if not original:
            continue
        original_norm = _normalize_title_for_match(original)
        normalized = (
            original
            if original_norm and original_norm in preserve_norms
            else _strip_trailing_series_season_suffix(original)
        )
        if not normalized:
            continue
        if normalized != original:
            changed += 1
        result.append(normalized)
    return dedupe_titles_normalized(result), changed


def parse_date_from_post_url(post_url: str) -> Optional[datetime.date]:
    if not post_url:
        return None
    m = re.search(r"/(\d{4})-(\d{2})-(\d{2})-", post_url)
    if not m:
        return None
    try:
        return datetime.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
    except Exception:
        return None


def parse_date_from_line(line: str, fallback_year: int) -> Optional[datetime.date]:
    if not line:
        return None

    m = re.search(r"(20\d{2})[./-](\d{1,2})[./-](\d{1,2})", line)
    if m:
        try:
            return datetime.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
        except Exception:
            pass

    m = re.search(r"(\d{1,2})月(\d{1,2})日", line)
    if m:
        try:
            return datetime.date(int(fallback_year), int(m.group(1)), int(m.group(2)))
        except Exception:
            pass

    return None


def _normalize_title_for_match(title: str) -> str:
    return _drama_env_utils.normalize_title_for_match(title)


def _parse_title_alias_map(raw: str) -> Dict[str, str]:
    mapping: Dict[str, str] = {}
    if not raw:
        return mapping
    for line in str(raw).splitlines():
        text = line.strip()
        if not text:
            continue
        sep = None
        for token in ("=>", "->", "=", "：", ":"):
            if token in text:
                sep = token
                break
        if not sep:
            continue
        left, right = text.split(sep, 1)
        key = _clean_extracted_title(left)
        val = _clean_extracted_title(right)
        if not key or not val:
            continue
        mapping[_normalize_title_for_match(key)] = val
    return mapping


def _apply_title_aliases(titles: Sequence[str], alias_map: Dict[str, str]) -> Tuple[List[str], int]:
    if not titles:
        return [], 0
    if not alias_map:
        return list(titles), 0
    replaced = 0
    result: List[str] = []
    for title in titles:
        norm = _normalize_title_for_match(title)
        alias = alias_map.get(norm)
        if alias:
            if alias != title:
                replaced += 1
            result.append(alias)
        else:
            result.append(title)
    return result, replaced


def _load_tmdb_cache(cache_file: str) -> Dict[str, Any]:
    if not cache_file or not os.path.exists(cache_file):
        return {"items": {}}
    try:
        with open(cache_file, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict) and isinstance(data.get("items"), dict):
            return data
    except Exception:
        pass
    return {"items": {}}


def _save_tmdb_cache(cache_file: str, data: Dict[str, Any]) -> None:
    os.makedirs(os.path.dirname(cache_file) or ".", exist_ok=True)
    with open(cache_file, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def _tmdb_pick_best_result(
    title: str,
    results: Sequence[Dict[str, Any]],
    *,
    preferred_region: str,
    reference_year: Optional[int],
    year_tolerance: int,
) -> Tuple[Optional[Dict[str, Any]], int, str]:
    if not results:
        return None, 0, "no_results"
    norm_title = _normalize_title_for_match(title)
    pref_region = (preferred_region or "").strip().upper()
    year_tol = max(0, int(year_tolerance or 0))

    def _score(item: Dict[str, Any]) -> Tuple[int, str]:
        # 遍历全部候选名（中文名/原名）取最佳基础分：TMDB 中文名可能是
        # 译名或全角写法，原名撞上也应视为标题命中。
        variants = _tmdb_result_title_values(item)
        if not variants:
            return 0, "empty_name"

        score = 0
        best_reason = "weak_title"
        for value in variants:
            norm_name = _normalize_title_for_match(value)
            if not norm_name:
                continue
            if norm_name == norm_title:
                base, reason = 120, "exact_title"
            elif norm_title and norm_title in norm_name:
                base, reason = 80, "title_contains"
            elif norm_name and norm_name in norm_title:
                base, reason = 70, "title_contained"
            else:
                base, reason = 10, "weak_title"
            if base > score:
                score, best_reason = base, reason
        reasons: List[str] = [best_reason]

        origin_countries = item.get("origin_country") if isinstance(item.get("origin_country"), list) else []
        origin_countries = [str(c).upper() for c in origin_countries if str(c).strip()]
        if pref_region and pref_region in origin_countries:
            score += 20
            reasons.append("region_match")

        candidate_date = _parse_iso_date(str(item.get("first_air_date") or item.get("release_date") or ""))
        if reference_year and isinstance(candidate_date, datetime.date):
            diff = abs(candidate_date.year - int(reference_year))
            if diff == 0:
                score += 35
                reasons.append("year_exact")
            elif diff == 1:
                score += 25
                reasons.append("year_close")
            elif diff <= year_tol:
                score += 15
                reasons.append("year_tolerated")
            else:
                score -= 25
                reasons.append("year_far")

        popularity = float(item.get("popularity") or 0)
        if popularity > 0:
            score += min(10, int(popularity // 5))

        return score, "+".join(reasons)

    ranked_with_score: List[Tuple[Dict[str, Any], int, str]] = []
    for r in results:
        if not isinstance(r, dict):
            # 畸形响应里可能混进 null/数组元素，跳过而不是让 item.get 炸掉整轮
            continue
        s, reason = _score(r)
        ranked_with_score.append((r, s, reason))
    ranked_with_score.sort(key=lambda x: x[1], reverse=True)
    if not ranked_with_score:
        return None, 0, "not_ranked"
    best, best_score, best_reason = ranked_with_score[0]
    return best, best_score, best_reason


def _parse_iso_date(value: str) -> Optional[datetime.date]:
    if not value:
        return None
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})$", str(value).strip())
    if not m:
        return None
    try:
        return datetime.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
    except Exception:
        return None


def _tmdb_fetch_finish_state(
    title: str,
    api_key: str,
    language: str,
    region: str,
    timeout: int,
    reference_year: Optional[int],
    year_tolerance: int,
    min_confidence_score: int,
    stale_finished_days: int = 0,
) -> Tuple[Optional[bool], Optional[datetime.date], str, bool]:
    headers = {
        "User-Agent": "Mozilla/5.0 (compatible; drama-calendar-bot/1.0)",
        "Accept": "application/json",
    }
    search_resp = _tmdb_request_get(
        "https://api.themoviedb.org/3/search/tv",
        params={
            "api_key": api_key,
            "query": title,
            "language": language,
            "region": region,
            "include_adult": "false",
        },
        headers=headers,
        timeout=timeout,
    )
    search_resp.raise_for_status()
    payload = search_resp.json() if search_resp.content else {}
    results = payload.get("results") if isinstance(payload, dict) else None
    if not isinstance(results, list) or not results:
        return None, None, "tmdb_no_match", False

    picked, score, score_reason = _tmdb_pick_best_result(
        title,
        results,
        preferred_region=region,
        reference_year=reference_year,
        year_tolerance=year_tolerance,
    )
    if not picked or not picked.get("id"):
        return None, None, "tmdb_no_match", False
    if score < int(min_confidence_score or TMDB_MIN_CONFIDENCE_SCORE):
        return None, None, f"tmdb_low_confidence(score={score},reason={score_reason})", False

    tv_id = int(picked.get("id"))
    detail_resp = _tmdb_request_get(
        f"https://api.themoviedb.org/3/tv/{tv_id}",
        params={
            "api_key": api_key,
            "language": language,
        },
        headers=headers,
        timeout=timeout,
    )
    detail_resp.raise_for_status()
    detail = detail_resp.json() if detail_resp.content else {}
    if not isinstance(detail, dict):
        # 代理/CDN 偶发返回 200 + 非 dict body（如字面 null）：按未判定处理，
        # 不能让 None 向下传播炸掉整轮写入。
        return None, None, "tmdb_bad_response", False
    status_raw = str(detail.get("status") or "").strip().lower()
    last_air_date = _parse_iso_date(str(detail.get("last_air_date") or ""))
    is_finished = status_raw in TMDB_FINISHED_STATUSES
    # TMDB 经常把已完结的剧挂成 Returning Series（如黑岛监狱 S1E16 播完半个月
    # 状态仍是在播）：末集播出超 stale_finished_days 天且没有下一集排期，视为完结。
    has_next_episode = bool(detail.get("next_episode_to_air"))
    last_episode = detail.get("last_episode_to_air") or {}
    last_episode_date = _parse_iso_date(str(last_episode.get("air_date") or "")) or last_air_date
    if (not is_finished and stale_finished_days > 0 and not has_next_episode
            and isinstance(last_episode_date, datetime.date)):
        stale_age = (datetime.date.today() - last_episode_date).days
        if stale_age >= stale_finished_days:
            return (True, last_episode_date,
                    f"tmdb_stale_finished(status={status_raw or 'unknown'},末集播出{stale_age}天无下一集排期,score={score})",
                    has_next_episode)
    return is_finished, last_air_date, f"tmdb_status={status_raw or 'unknown'},score={score},reason={score_reason}", has_next_episode


def _extract_ref_year(item: Optional[Dict[str, Any]]) -> Optional[int]:
    """Extract 4-digit release/first-air year from a drama/subscription item."""
    if not isinstance(item, dict):
        return None
    for key in ("year", "first_air_date", "release_date"):
        raw = str(item.get(key) or "").strip()
        if not raw:
            continue
        match = re.match(r"^(\d{4})", raw)
        if match:
            val = int(match.group(1))
            if 1900 <= val <= 2100:
                return val
    return None


def _resolve_tmdb_finish_state(
    title: str,
    *,
    api_key: str,
    language: str,
    region: str,
    timeout: int,
    cache: Dict[str, Any],
    cache_ttl_hours: int,
    reference_year: Optional[int],
    year_tolerance: int,
    min_confidence_score: int,
    stale_finished_days: int = 0,
) -> Tuple[Optional[bool], Optional[datetime.date], str]:
    cache_key = f"{language}|{region}|{reference_year or 0}|{title}"
    now_ts = datetime.datetime.now().timestamp()
    ttl_seconds = max(1, int(cache_ttl_hours)) * 3600

    with _TMDB_CACHE_LOCK:
        cache_items = cache.setdefault("items", {})
        hit = cache_items.get(cache_key)
    if isinstance(hit, dict):
        ts = float(hit.get("ts") or 0)
        if ts > 0 and (now_ts - ts) < ttl_seconds:
            cached_finished = hit.get("finished")
            cached_date = _parse_iso_date(str(hit.get("finished_date") or ""))
            cached_note = str(hit.get("note") or "tmdb_cache")
            if isinstance(cached_finished, bool):
                # 缓存未完结但存了「无下一集排期」标记：末集日期超阈值同样判完结，
                # 不用等缓存过期（旧缓存没这个标记就按原样返回，24h 后自然重查）。
                if (cached_finished is False and stale_finished_days > 0
                        and hit.get("has_next_episode") is False
                        and isinstance(cached_date, datetime.date)):
                    stale_age = (datetime.date.today() - cached_date).days
                    if stale_age >= stale_finished_days:
                        print(f"[INFO] TMDB 缓存命中: title={title} result=True date={cached_date.isoformat()} (末集播出{stale_age}天无下一集排期)")
                        return True, cached_date, f"tmdb_stale_finished(cache,末集播出{stale_age}天)"
                if (cached_finished is False and stale_finished_days > 0
                        and "has_next_episode" not in hit):
                    # 旧版缓存缺「下一集排期」字段，无法套用停播判定：直接穿透重查一次。
                    pass
                else:
                    print(f"[INFO] TMDB 缓存命中: title={title} result={cached_finished} date={(cached_date.isoformat() if isinstance(cached_date, datetime.date) else '')}")
                    return cached_finished, cached_date, cached_note
            # finished=None 是旧版缓存遗留（查询失败占位）：穿透重查，避免 None 值向下传播

    print(f"[INFO] TMDB 发起请求: title={title} language={language} region={region} ref_year={reference_year or 0}")
    finished, finished_date, note, has_next_episode = _tmdb_fetch_finish_state(
        title,
        api_key=api_key,
        language=language,
        region=region,
        timeout=timeout,
        reference_year=reference_year,
        year_tolerance=year_tolerance,
        min_confidence_score=min_confidence_score,
        stale_finished_days=stale_finished_days,
    )

    with _TMDB_CACHE_LOCK:
        cache_items = cache.setdefault("items", {})
        cache_items[cache_key] = {
            "ts": now_ts,
            "finished": finished,
            "finished_date": (finished_date.isoformat() if isinstance(finished_date, datetime.date) else ""),
            "note": note,
            "has_next_episode": has_next_episode,
        }
    return finished, finished_date, note


def _tmdb_fetch_movie_release_date(
    title: str,
    api_key: str,
    language: str,
    region: str,
    timeout: int,
    reference_year: Optional[int],
    year_tolerance: int,
    min_confidence_score: int,
) -> Tuple[Optional[datetime.date], str]:
    headers = {
        "User-Agent": "Mozilla/5.0 (compatible; drama-calendar-bot/1.0)",
        "Accept": "application/json",
    }
    search_resp = _tmdb_request_get(
        "https://api.themoviedb.org/3/search/movie",
        params={
            "api_key": api_key,
            "query": title,
            "language": language,
            "region": region,
            "include_adult": "false",
        },
        headers=headers,
        timeout=timeout,
    )
    search_resp.raise_for_status()
    payload = search_resp.json() if search_resp.content else {}
    results = payload.get("results") if isinstance(payload, dict) else None
    if not isinstance(results, list) or not results:
        return None, "tmdb_movie_no_match"

    picked, score, score_reason = _tmdb_pick_best_result(
        title,
        results,
        preferred_region=region,
        reference_year=reference_year,
        year_tolerance=year_tolerance,
    )
    if not picked or not picked.get("id"):
        return None, "tmdb_movie_no_match"
    if score < int(min_confidence_score or TMDB_MIN_CONFIDENCE_SCORE):
        return None, f"tmdb_movie_low_confidence(score={score},reason={score_reason})"

    movie_id = int(picked.get("id"))
    detail_resp = _tmdb_request_get(
        f"https://api.themoviedb.org/3/movie/{movie_id}",
        params={
            "api_key": api_key,
            "language": language,
        },
        headers=headers,
        timeout=timeout,
    )
    detail_resp.raise_for_status()
    detail = detail_resp.json() if detail_resp.content else {}
    if not isinstance(detail, dict):
        # 代理/CDN 偶发返回 200 + 非 dict body：按无首映日期处理，不炸批次。
        return None, "tmdb_movie_bad_response"
    release_date = _parse_iso_date(str(detail.get("release_date") or ""))
    return release_date, f"tmdb_movie_release(score={score},reason={score_reason})"


def _resolve_tmdb_movie_release_date(
    title: str,
    *,
    api_key: str,
    language: str,
    region: str,
    timeout: int,
    cache: Dict[str, Any],
    cache_ttl_hours: int,
    reference_year: Optional[int],
    year_tolerance: int,
    min_confidence_score: int,
) -> Tuple[Optional[datetime.date], str]:
    cache_key = f"movie|{language}|{region}|{reference_year or 0}|{title}"
    now_ts = datetime.datetime.now().timestamp()
    ttl_seconds = max(1, int(cache_ttl_hours)) * 3600

    with _TMDB_CACHE_LOCK:
        cache_items = cache.setdefault("items", {})
        hit = cache_items.get(cache_key)
    if isinstance(hit, dict):
        ts = float(hit.get("ts") or 0)
        if ts > 0 and (now_ts - ts) < ttl_seconds:
            cached_date = _parse_iso_date(str(hit.get("release_date") or ""))
            cached_note = str(hit.get("note") or "tmdb_movie_cache")
            print(f"[INFO] TMDB 电影缓存命中: title={title} release={(cached_date.isoformat() if isinstance(cached_date, datetime.date) else '')}")
            return cached_date, cached_note

    print(f"[INFO] TMDB 电影发起请求: title={title} language={language} region={region} ref_year={reference_year or 0}")
    release_date, note = _tmdb_fetch_movie_release_date(
        title,
        api_key=api_key,
        language=language,
        region=region,
        timeout=timeout,
        reference_year=reference_year,
        year_tolerance=year_tolerance,
        min_confidence_score=min_confidence_score,
    )

    with _TMDB_CACHE_LOCK:
        cache_items = cache.setdefault("items", {})
        cache_items[cache_key] = {
            "ts": now_ts,
            "release_date": (release_date.isoformat() if isinstance(release_date, datetime.date) else ""),
            "note": note,
        }
    return release_date, note


def _resolve_tmdb_finish_state_batch(
    title_specs: Sequence[Tuple[str, Optional[int]]],
    *,
    api_key: str,
    language: str,
    region: str,
    timeout: int,
    cache: Dict[str, Any],
    cache_ttl_hours: int,
    year_tolerance: int,
    min_confidence_score: int,
    max_workers: int,
    stale_finished_days: int = 0,
) -> Tuple[Dict[Tuple[str, int], Tuple[Optional[bool], Optional[datetime.date], str]], Dict[Tuple[str, int], Exception], bool]:
    ordered_specs: List[Tuple[str, int]] = []
    seen_specs: Set[Tuple[str, int]] = set()
    for title, reference_year in title_specs:
        key = (str(title or "").strip(), int(reference_year or 0))
        if not key[0] or key in seen_specs:
            continue
        ordered_specs.append(key)
        seen_specs.add(key)

    if not ordered_specs:
        return {}, {}, False

    resolved: Dict[Tuple[str, int], Tuple[Optional[bool], Optional[datetime.date], str]] = {}
    errors: Dict[Tuple[str, int], Exception] = {}
    worker_count = max(1, min(int(max_workers or 1), len(ordered_specs)))

    def _task(spec_key: Tuple[str, int]):
        title, reference_year = spec_key
        return spec_key, _resolve_tmdb_finish_state(
            title,
            api_key=api_key,
            language=language,
            region=region,
            timeout=timeout,
            cache=cache,
            cache_ttl_hours=cache_ttl_hours,
            reference_year=(reference_year or None),
            year_tolerance=year_tolerance,
            min_confidence_score=min_confidence_score,
            stale_finished_days=stale_finished_days,
        )

    if worker_count == 1:
        for spec_key in ordered_specs:
            try:
                key, result = _task(spec_key)
                resolved[key] = result
            except Exception as e:
                errors[spec_key] = e
        return resolved, errors, True

    with ThreadPoolExecutor(max_workers=worker_count, thread_name_prefix="tmdb-tv") as executor:
        future_map = {executor.submit(_task, spec_key): spec_key for spec_key in ordered_specs}
        for future in as_completed(future_map):
            spec_key = future_map[future]
            try:
                key, result = future.result()
                resolved[key] = result
            except Exception as e:
                errors[spec_key] = e

    return resolved, errors, True


def _resolve_tmdb_movie_release_date_batch(
    titles: Sequence[str],
    *,
    api_key: str,
    language: str,
    region: str,
    timeout: int,
    cache: Dict[str, Any],
    cache_ttl_hours: int,
    year_tolerance: int,
    min_confidence_score: int,
    max_workers: int,
) -> Tuple[Dict[str, Tuple[Optional[datetime.date], str]], Dict[str, Exception], bool]:
    ordered_titles: List[str] = []
    seen_titles: Set[str] = set()
    for title in titles:
        normalized = str(title or "").strip()
        if not normalized or normalized in seen_titles:
            continue
        ordered_titles.append(normalized)
        seen_titles.add(normalized)

    if not ordered_titles:
        return {}, {}, False

    resolved: Dict[str, Tuple[Optional[datetime.date], str]] = {}
    errors: Dict[str, Exception] = {}
    worker_count = max(1, min(int(max_workers or 1), len(ordered_titles)))

    def _task(title: str):
        return title, _resolve_tmdb_movie_release_date(
            title,
            api_key=api_key,
            language=language,
            region=region,
            timeout=timeout,
            cache=cache,
            cache_ttl_hours=cache_ttl_hours,
            reference_year=None,
            year_tolerance=year_tolerance,
            min_confidence_score=min_confidence_score,
        )

    if worker_count == 1:
        for title in ordered_titles:
            try:
                key, result = _task(title)
                resolved[key] = result
            except Exception as e:
                errors[title] = e
        return resolved, errors, True

    with ThreadPoolExecutor(max_workers=worker_count, thread_name_prefix="tmdb-movie") as executor:
        future_map = {executor.submit(_task, title): title for title in ordered_titles}
        for future in as_completed(future_map):
            title = future_map[future]
            try:
                key, result = future.result()
                resolved[key] = result
            except Exception as e:
                errors[title] = e

    return resolved, errors, True


def _is_retryable_request_error(err: Exception) -> bool:
    if isinstance(err, (requests.Timeout, requests.ConnectionError)):
        return True
    status_code = getattr(getattr(err, "response", None), "status_code", None)
    return status_code in _RETRYABLE_HTTP_STATUS_CODES


def fetch_text(url: str, timeout: int = 20, retries: int = 3, retry_backoff_seconds: float = 1.0) -> str:
    headers = {
        "User-Agent": "Mozilla/5.0 (compatible; drama-calendar-bot/1.0)",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    }
    attempts = max(1, int(retries or 1))
    last_error: Optional[Exception] = None
    for attempt in range(1, attempts + 1):
        try:
            resp = requests.get(url, headers=headers, timeout=timeout)
            resp.raise_for_status()
            # 自动探测曾把合法 UTF-8 猜成其他编码，产生不可恢复的乱码标题。
            # 先严格验证 UTF-8；旧站点再按显式 charset 和探测结果回退。
            try:
                return resp.content.decode("utf-8-sig")
            except UnicodeDecodeError:
                pass
            content_type = resp.headers.get("Content-Type", "")
            declared = re.search(r"charset\s*=\s*[\"']?([\w-]+)", content_type, re.IGNORECASE)
            if not declared:
                declared = re.search(
                    r"<meta\b[^>]*charset\s*=\s*[\"']?([\w-]+)",
                    resp.content[:8192].decode("ascii", errors="ignore"),
                    re.IGNORECASE,
                )
            encodings = [declared.group(1)] if declared else []
            encodings.extend([resp.apparent_encoding, resp.encoding])
            for encoding in encodings:
                if not encoding:
                    continue
                try:
                    return resp.content.decode(encoding)
                except (LookupError, UnicodeDecodeError):
                    continue
            raise ValueError(f"无法正确解码页面，已中止抓取: {url}")
        except requests.RequestException as e:
            last_error = e
            if attempt >= attempts or (not _is_retryable_request_error(e)):
                raise
            status_code = getattr(getattr(e, "response", None), "status_code", None)
            wait_seconds = max(0.2, float(retry_backoff_seconds or 1.0) * attempt)
            status_note = f" status={status_code}" if status_code is not None else ""
            print(
                f"[WARN] 网络请求失败，准备重试 ({attempt}/{attempts}) url={url}{status_note} err={e}",
                file=sys.stderr,
            )
            time.sleep(wait_seconds)

    if last_error is not None:
        raise last_error
    raise RuntimeError(f"请求失败: {url}")


def find_calendar_post_urls(home_html: str, home_url: str = HOME_URL) -> List[str]:
    # 收集首页中标题带“追剧日历”的文章链接，保持页面顺序并去重。
    pattern = re.compile(
        r'<a[^>]+href=["\'](?P<href>[^"\']+)["\'][^>]*>(?P<title>.*?)</a>',
        re.IGNORECASE | re.DOTALL,
    )

    seen: Set[str] = set()
    urls: List[str] = []
    for m in pattern.finditer(home_html):
        raw_title = strip_html(m.group("title"))
        if "追剧日历" not in raw_title:
            continue

        href = html.unescape(m.group("href") or "").strip()
        if not href:
            continue
        if href.lower().startswith("javascript:"):
            continue

        full_url = urljoin(home_url, href)
        parsed = urlparse(full_url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            continue
        full_url = parsed._replace(fragment="").geturl()
        parsed_path = re.sub(r"https?://[^/]+", "", full_url)
        if not re.search(r"/\d{4}-\d{2}-\d{2}-", parsed_path):
            continue
        if full_url in seen:
            continue
        seen.add(full_url)
        urls.append(full_url)

    if not urls:
        raise RuntimeError("未在首页找到包含“追剧日历”的文章链接")
    return urls


def find_latest_calendar_post_url(home_html: str, home_url: str = HOME_URL) -> str:
    return find_calendar_post_urls(home_html, home_url)[0]


def parse_calendar_post_urls(raw: str) -> List[str]:
    urls: List[str] = []
    seen: Set[str] = set()
    for line in (raw or "").splitlines():
        url = line.strip()
        if not url:
            continue
        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc or re.search(r"\s", url):
            raise ValueError("指定文章 URL 无效：请每行填写一个完整的 http:// 或 https:// 地址")
        url = parsed._replace(fragment="").geturl()
        if url not in seen:
            seen.add(url)
            urls.append(url)
    return urls


# 「TMDB 命名格式」清单的 `# 分类` -> drama_library category 映射。
TMDB_NAMED_CATEGORY_MAP = {
    "国产剧": "tv", "港剧": "tv", "台剧": "tv", "韩剧": "tv", "日剧": "tv",
    "美剧": "tv", "英剧": "tv", "电视剧": "tv", "剧集": "tv",
    "定档电影": "movie", "在映电影": "movie", "流媒体新上线": "movie",
    "流媒体将上线": "movie", "电影": "movie",
    "综艺": "variety", "动漫": "animation", "动画": "animation",
}

# `# 分类` -> 地区（与 _mp_ranking_region 值域一致）。电影地区页面上没有，留空走 TMDB enrich。
TMDB_NAMED_REGION_MAP = {
    "国产剧": "大陆", "港剧": "港台", "台剧": "港台", "韩剧": "日韩", "日剧": "日韩",
    "美剧": "欧美", "英剧": "欧美", "电视剧": "", "剧集": "",
    "定档电影": "", "在映电影": "", "流媒体新上线": "", "流媒体将上线": "", "电影": "",
    "综艺": "", "动漫": "", "动画": "",
}

_TMDB_NAMED_LINE_RE = re.compile(r"^(.+?)\s*[\(（](\d{4})[\)）]\s*\{tmdb-(\d+)\}\s*$")


def extract_tmdb_named_entries(page_html: str) -> List[Dict[str, Any]]:
    """解析博客「TMDB 命名格式」清单段：`标题 (年份) {tmdb-ID}`，`# 分类` 分组。

    清单每条自带 tmdbid，入库时直接补身份、不再走 TMDB 搜索。
    返回 [{"title", "year", "tmdb_id", "category"}]；页面无清单段返回空列表。
    """
    if not page_html:
        return []
    idx = page_html.find("TMDB 命名格式")
    if idx < 0:
        return []
    seg = page_html[idx:]
    m = re.search(r"<pre><code>(.*?)</code></pre>", seg, re.S)
    body = strip_html(m.group(1)) if m else strip_html(seg[:20000])
    entries: List[Dict[str, Any]] = []
    seen: Set[str] = set()
    category = "tv"
    section_region = ""
    for raw_line in body.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith("#"):
            section_name = line.lstrip("#").strip()
            category = TMDB_NAMED_CATEGORY_MAP.get(section_name, "tv")
            section_region = TMDB_NAMED_REGION_MAP.get(section_name, "")
            continue
        m2 = _TMDB_NAMED_LINE_RE.match(line)
        if not m2:
            continue
        title = _clean_extracted_title(m2.group(1))
        if not title or title in seen:
            continue
        seen.add(title)
        entries.append({
            "title": title,
            "year": m2.group(2),
            "tmdb_id": int(m2.group(3)),
            "category": category,
            "region": section_region,
        })
    return entries


def fetch_calendar_posts_mixed(
    post_urls: Sequence[str],
    include_keywords: Sequence[str],
    finish_keywords: Sequence[str],
    finish_exclude_keywords: Sequence[str],
) -> Tuple[List[str], List[str], Dict[str, Dict[str, object]], List[str], Dict[str, Dict[str, Any]]]:
    """逐页抓取自定义源文章，返回 (titles, target_lines, states, short_titles, list_meta)。

    - 页面含「TMDB 命名格式」清单（如 upcoming-tmdb 汇总页）→ 清单模式：
      全量收录（不过上线/开播关键词），list_meta 带每条的 tmdb_id/category/year。
    - 其余页面 → 现有日历解析（加粗剧名 + 上线/开播关键词）。
    任一页面失败时中止本次写入，避免用不完整的结果替换白名单。
    """
    titles: List[str] = []
    target_lines: List[str] = []
    short_drama_titles: List[str] = []
    states_by_norm: Dict[str, Dict[str, object]] = {}
    state_dates: Dict[str, datetime.date] = {}
    list_meta: Dict[str, Dict[str, Any]] = {}
    for index, post_url in enumerate(post_urls, 1):
        print(f"[INFO] 抓取追剧日历文章 ({index}/{len(post_urls)}): {post_url}")
        # 任一页面失败时中止本次写入，避免用不完整的结果替换白名单。
        try:
            post_html = fetch_text(post_url)
        except Exception as exc:
            raise RuntimeError(f"追剧日历文章抓取失败: {post_url}: {exc}") from exc
        entries = extract_tmdb_named_entries(post_html)
        if entries:
            print(f"[INFO] TMDB 命名清单命中: {len(entries)} 条（{post_url}）")
            for entry in entries:
                title = entry["title"]
                if title not in list_meta:
                    titles.append(title)
                list_meta[title] = {
                    "tmdb_id": entry["tmdb_id"],
                    "category": entry["category"],
                    "year": entry["year"],
                    "region": entry.get("region") or "",
                }
            continue
        post_date = parse_date_from_post_url(post_url)
        page_titles, page_lines, page_states, page_short_titles = _extract_calendar_title_states_with_short_drama_skips(
            calendar_html_to_text(post_html), include_keywords, post_date, finish_keywords, finish_exclude_keywords,
        )
        titles.extend(page_titles)
        target_lines.extend(page_lines)
        short_drama_titles.extend(page_short_titles)
        for title, state in page_states.items():
            norm = _normalize_title_for_match(title)
            date = post_date or datetime.date.min
            # 无日期或日期相同时保留先出现的文章状态。
            if norm not in states_by_norm or date > state_dates[norm]:
                states_by_norm[norm] = state
                state_dates[norm] = date
    titles = dedupe_titles_normalized(titles)
    title_states = {title: states_by_norm.get(_normalize_title_for_match(title), {}) for title in titles}
    return titles, list(dict.fromkeys(target_lines)), title_states, dedupe_titles_normalized(short_drama_titles), list_meta


def fetch_calendar_posts(
    post_urls: Sequence[str],
    include_keywords: Sequence[str],
    finish_keywords: Sequence[str],
    finish_exclude_keywords: Sequence[str],
) -> Tuple[List[str], List[str], Dict[str, Dict[str, object]], List[str]]:
    titles, target_lines, states, short_titles, _list_meta = fetch_calendar_posts_mixed(
        post_urls, include_keywords, finish_keywords, finish_exclude_keywords)
    return titles, target_lines, states, short_titles


def calendar_html_to_text(raw_html: str) -> str:
    """将按开播日期分组的加粗剧名列表转成现有日历解析器可识别的文本。"""
    premiere_date = ""

    def normalize_block(match: re.Match) -> str:
        nonlocal premiere_date
        tag = match.group("tag").lower()
        body = match.group("body")
        if tag != "li":
            heading = strip_html(body).strip()
            date_match = re.fullmatch(
                r"(?P<date>(?:20\d{2}年)?\d{1,2}月(?:\d{1,2}日)?)"
                r"(?:[，,\s]*(?:具体日期未定|日期待定|待定))?",
                heading,
            )
            premiere_date = date_match.group("date") if date_match else ""
            return match.group(0)
        if not premiere_date:
            return match.group(0)
        # 仅识别日期分组下以加粗剧名和冒号开头的条目，避免抓入普通列表。
        title_match = re.match(
            r"\s*<(?:strong|b)\b[^>]*>(?P<title>.*?)</(?:strong|b)>\s*[：:]",
            body,
            re.IGNORECASE | re.DOTALL,
        )
        if not title_match:
            return match.group(0)
        title = strip_html(title_match.group("title")).strip().strip("《》")
        if not title:
            return match.group(0)
        return f"<li>《{html.escape(title)}》{premiere_date}开播：{body[title_match.end():]}</li>"

    normalized = re.sub(
        r"<(?P<tag>h[1-6]|li)\b[^>]*>(?P<body>.*?)</(?P=tag)\s*>",
        normalize_block,
        raw_html,
        flags=re.IGNORECASE | re.DOTALL,
    )
    return strip_html(normalized)


def strip_html(raw_html: str) -> str:
    if not raw_html:
        return ""

    text = raw_html
    text = re.sub(r"<\s*br\s*/?>", "\n", text, flags=re.IGNORECASE)
    text = re.sub(r"</\s*(p|div|li|h[1-6]|tr|section|article)\s*>", "\n", text, flags=re.IGNORECASE)
    text = re.sub(r"<script[\s\S]*?</script>", "", text, flags=re.IGNORECASE)
    text = re.sub(r"<style[\s\S]*?</style>", "", text, flags=re.IGNORECASE)
    text = re.sub(r"<[^>]+>", "", text)
    text = html.unescape(text)
    text = text.replace("\u3000", " ")
    return text


def extract_calendar_title_states(
    text: str,
    include_keywords: Sequence[str],
    post_date: Optional[datetime.date],
    finish_keywords: Sequence[str],
    finish_exclude_keywords: Sequence[str],
) -> Tuple[List[str], List[str], Dict[str, Dict[str, object]]]:
    titles, target_lines, title_states, _short_drama_titles = _extract_calendar_title_states_with_short_drama_skips(
        text,
        include_keywords,
        post_date,
        finish_keywords,
        finish_exclude_keywords,
    )
    return titles, target_lines, title_states


def _extract_calendar_title_states_with_short_drama_skips(
    text: str,
    include_keywords: Sequence[str],
    post_date: Optional[datetime.date],
    finish_keywords: Sequence[str],
    finish_exclude_keywords: Sequence[str],
) -> Tuple[List[str], List[str], Dict[str, Dict[str, object]], List[str]]:
    def _logical_lines(raw_text: str) -> List[str]:
        result: List[str] = []
        for raw_line in raw_text.splitlines():
            line = raw_line.strip()
            if not line:
                continue
            parts = SECTION_HEADER_RE.split(line)
            pending = ""
            for part in parts:
                chunk = (part or "").strip()
                if not chunk:
                    continue
                if SECTION_HEADER_RE.fullmatch(chunk):
                    if pending.strip():
                        result.append(pending.strip())
                        pending = ""
                    result.append(chunk)
                    continue
                pending = f"{pending} {chunk}".strip() if pending else chunk
            if pending.strip():
                result.append(pending.strip())
        return result

    lines = _logical_lines(text)
    target_lines: List[str] = []
    title_states: Dict[str, Dict[str, object]] = {}
    active_section = ""
    short_drama_skipped_lines = 0
    short_drama_skipped_titles: Set[str] = set()
    short_drama_skipped_ordered_titles: List[str] = []

    fallback_year = (post_date.year if post_date else datetime.date.today().year)
    fallback_finish_date = post_date

    def _contains_any(line_text: str, words: Sequence[str]) -> bool:
        return any(w and (w in line_text) for w in words)

    def _line_marks_finished(line_text: str) -> bool:
        if not _contains_any(line_text, finish_keywords):
            return False
        if _contains_any(line_text, finish_exclude_keywords):
            return False
        return True

    def _looks_like_section_header(line_text: str) -> bool:
        text_line = str(line_text or "").strip()
        if not text_line:
            return False
        if re.search(r"《[^》]+》", text_line):
            return False
        if len(text_line) > 80:
            return False
        # Common section markers in the article body, for example:
        # "【网络短剧追更日历】..." / "【近期待播或待定档的新剧】"
        if re.match(r"^【[^】]{2,80}】", text_line):
            return True
        if any(keyword in text_line for keyword in SHORT_DRAMA_SECTION_KEYWORDS):
            if ("更新" in text_line) or ("情况" in text_line) or ("整理" in text_line):
                return True
        if ("日历" in text_line) or ("追更" in text_line):
            return True
        return False

    def _is_short_drama_section(line_text: str) -> bool:
        text_line = str(line_text or "").strip()
        if not text_line:
            return False
        if not any(keyword in text_line for keyword in SHORT_DRAMA_SECTION_KEYWORDS):
            return False
        if re.search(r"《[^》]+》", text_line):
            return False
        header_match = re.match(r"^【([^】]{2,80})】", text_line)
        if header_match:
            header_text = header_match.group(1)
            return any(keyword in header_text for keyword in SHORT_DRAMA_SECTION_KEYWORDS)
        if ("长剧" in text_line) and any(keyword in text_line for keyword in SHORT_DRAMA_SECTION_KEYWORDS):
            return False
        keyword_pattern = "|".join(re.escape(keyword) for keyword in SHORT_DRAMA_SECTION_KEYWORDS)
        return bool(
            re.search(rf"(?:{keyword_pattern})[^，。；:：、\s]{{0,8}}(?:追更|日历|情况|整理)", text_line)
            or (
                len(text_line) <= 20
                and re.search(rf"(?:{keyword_pattern})[^，。；:：、\s]{{0,8}}更新", text_line)
            )
        )

    def _line_explicitly_marks_short_drama_title(line_text: str) -> bool:
        text_line = str(line_text or "").strip()
        if not text_line or not re.search(r"《[^》]+》", text_line):
            return False
        keyword_pattern = "|".join(re.escape(keyword) for keyword in SHORT_DRAMA_SECTION_KEYWORDS)
        return bool(re.search(rf"(?:{keyword_pattern})[^《]{{0,12}}《[^》]+》", text_line))

    for line in lines:
        if _looks_like_section_header(line):
            active_section = line

        has_explicit_include_kw = any(kw in line for kw in include_keywords)
        has_update_line = ("更新" in line) and bool(re.search(r"《[^》]+》", line))
        has_include_kw = has_explicit_include_kw or has_update_line
        has_finish_kw = _line_marks_finished(line)
        if not has_include_kw and not has_finish_kw:
            continue

        line_titles = [_clean_extracted_title(t) for t in re.findall(r"《([^》]+)》", line)]
        line_titles = [t for t in line_titles if t]
        if not line_titles:
            continue

        line_is_short_drama_content = _line_explicitly_marks_short_drama_title(line)
        line_in_short_drama_section = (
            _is_short_drama_section(active_section)
            or _is_short_drama_section(line)
            or line_is_short_drama_content
        )
        if line_in_short_drama_section:
            short_drama_skipped_lines += 1
            for title in line_titles:
                if title in short_drama_skipped_titles:
                    continue
                short_drama_skipped_titles.add(title)
                short_drama_skipped_ordered_titles.append(title)
            continue

        if has_include_kw:
            target_lines.append(line)

        include_line_date = parse_date_from_line(line, fallback_year) or post_date

        finished_date = parse_date_from_line(line, fallback_year) or fallback_finish_date

        for title in line_titles:
            state = title_states.get(title)
            if not state:
                state = {
                    "finished": False,
                    "finished_date": None,
                    "seen_in_include_line": False,
                    "reference_date": None,
                }
                title_states[title] = state

            if has_include_kw:
                state["seen_in_include_line"] = True
                if include_line_date:
                    existing_ref = state.get("reference_date")
                    if isinstance(existing_ref, datetime.date):
                        if include_line_date > existing_ref:
                            state["reference_date"] = include_line_date
                    else:
                        state["reference_date"] = include_line_date

            if has_finish_kw:
                state["finished"] = True
                if finished_date:
                    existing = state.get("finished_date")
                    if isinstance(existing, datetime.date):
                        if finished_date > existing:
                            state["finished_date"] = finished_date
                    else:
                        state["finished_date"] = finished_date

    ordered_titles: List[str] = []
    seen: Set[str] = set()
    for line in lines:
        for title in re.findall(r"《([^》]+)》", line):
            cleaned = _clean_extracted_title(title)
            if not cleaned or cleaned in seen:
                continue
            st = title_states.get(cleaned)
            if st and bool(st.get("seen_in_include_line")):
                ordered_titles.append(cleaned)
                seen.add(cleaned)

    if short_drama_skipped_lines > 0:
        print(
            f"[INFO] 追剧日历短剧分区过滤: skipped_lines={short_drama_skipped_lines} "
            f"skipped_titles={len(short_drama_skipped_titles)}"
        )

    return ordered_titles, target_lines, title_states, short_drama_skipped_ordered_titles


def extract_maoyan_movie_names(raw_html: str) -> List[str]:
    names: List[str] = []
    seen: Set[str] = set()

    # 1) Prefer structured fields if present.
    for m in re.findall(r'"movieName"\s*:\s*"(.*?)"', raw_html, flags=re.IGNORECASE):
        name = _clean_extracted_title(html.unescape(m))
        if not name or name in seen:
            continue
        seen.add(name)
        names.append(name)

    # 2) Fallback from visible text lines, e.g. "飞驰人生3 上映23天..."
    plain = strip_html(raw_html)
    for line in [ln.strip() for ln in plain.splitlines() if ln.strip()]:
        mm = re.match(r'^(.+?)\s+上映\d+天', line)
        if not mm:
            continue
        name = _clean_extracted_title(mm.group(1).strip().strip('|').strip())
        if not name:
            continue
        # Skip obvious non-title rows.
        if name in {"票房排名", "今天", "票房", "排片", "上映日历", "影库", "影院"}:
            continue
        if name in seen:
            continue
        seen.add(name)
        names.append(name)

    return names


def _maoyan_days_from_text(text: str) -> Optional[int]:
    """从 '上线4天' / '上映15天' 之类的文案里提取天数。"""
    if not text:
        return None
    m = re.search(r'(?:上线|上映)\s*(\d+)\s*天', str(text))
    if not m:
        return None
    try:
        return int(m.group(1))
    except Exception:
        return None


def _extract_maoyan_appdata(raw_html: str) -> Optional[dict]:
    """解析猫眼 SSR 页面内嵌的 `var AppData = {...}` JSON。"""
    if not raw_html:
        return None
    idx = raw_html.find('var AppData')
    if idx < 0:
        return None
    start = raw_html.find('{', idx)
    if start < 0:
        return None
    try:
        data, _ = json.JSONDecoder().raw_decode(raw_html[start:])
    except Exception:
        return None
    return data if isinstance(data, dict) else None


def extract_maoyan_web_heat_entries(raw_html: str) -> List[Tuple[str, Optional[int], str]]:
    """解析 /web-heat SSR 内嵌的剧集热度榜。

    返回 [(name, days, platform_desc)]。猫眼专业版网播热度大屏默认 tab
    为「电视剧+网络剧」，SSR 直出约 30 条，含 releaseInfo（上线N天）。
    """
    entries: List[Tuple[str, Optional[int], str]] = []
    seen: Set[str] = set()
    data = _extract_maoyan_appdata(raw_html)
    if not data:
        return entries
    page_data = data.get('pageData') or {}
    items = page_data.get('webHeatData') or []
    if not isinstance(items, list):
        return entries
    for item in items:
        if not isinstance(item, dict):
            continue
        info = item.get('seriesInfo') or {}
        name = _clean_extracted_title(str(info.get('name') or ''))
        if not name or name in seen:
            continue
        if len(name) <= 1 or re.fullmatch(r"\d+", name):
            continue
        seen.add(name)
        days = _maoyan_days_from_text(str(info.get('releaseInfo') or ''))
        platform = str(info.get('platformDesc') or '').strip()
        entries.append((name, days, platform))
    return entries


def fetch_maoyan_web_heat_entries(url: str, top_n: int = 0) -> Tuple[List[Tuple[str, Optional[int], str]], str]:
    """抓取网播热度剧集榜（SSR JSON 优先，旧正则兜底）。"""
    last_url = url
    try:
        html_text = fetch_text(url)
        entries = extract_maoyan_web_heat_entries(html_text)
        if entries:
            if int(top_n or 0) > 0:
                entries = entries[: int(top_n or 0)]
            return entries, url
    except Exception:
        pass
    # 兜底：旧版正则提取（只有标题，没有天数/平台）
    titles, last_url = _fetch_maoyan_web_heat_titles_legacy(url, top_n=top_n)
    return [(t, None, '') for t in titles], last_url


def extract_maoyan_dashboard_box_office(rendered_html: str, top_n: int = 0) -> List[Tuple[str, Optional[int]]]:
    """解析 FlareSolverr 渲染后的 /i/dashboard/movie 大屏 DOM。

    结构：<p class="moviename-name">片名</p> ... <p class="moviename-info"><span>上映N天</span>...
    返回 [(name, days)]。
    """
    entries: List[Tuple[str, Optional[int]]] = []
    seen: Set[str] = set()
    if not rendered_html:
        return entries
    blocks = re.findall(
        r'<p class="moviename-name">([^<]+)</p>(.*?)<p class="moviename-info">(.*?)</p>',
        rendered_html,
        flags=re.DOTALL,
    )
    if not blocks:
        # 宽松兜底：仅按名字提取
        for m in re.findall(r'<p class="moviename-name">([^<]+)</p>', rendered_html):
            name = _clean_extracted_title(html.unescape(m))
            if name and name not in seen and len(name) > 1:
                seen.add(name)
                entries.append((name, None))
    for name_raw, _mid, info_raw in blocks:
        name = _clean_extracted_title(html.unescape(name_raw))
        if not name or name in seen or len(name) <= 1:
            continue
        seen.add(name)
        info_text = html.unescape(strip_html(info_raw))
        entries.append((name, _maoyan_days_from_text(info_text)))
    if int(top_n or 0) > 0:
        entries = entries[: int(top_n or 0)]
    return entries


def fetch_maoyan_box_office_via_flaresolverr(
    flaresolverr_url: str,
    dashboard_url: str = MAOYAN_DASHBOARD_MOVIE_URL,
    top_n: int = 0,
    timeout: int = 90,
) -> Tuple[List[Tuple[str, Optional[int]]], str]:
    """通过 FlareSolverr 渲染猫眼大屏票房页（encrypt 接口有 H5guard 签名，裸 requests 拿不到）。"""
    base = (flaresolverr_url or '').strip().rstrip('/')
    if not base:
        return [], dashboard_url
    try:
        resp = requests.post(
            f"{base}/v1",
            json={"cmd": "request.get", "url": dashboard_url, "maxTimeout": min(timeout, 60) * 1000},
            timeout=timeout,
        )
        resp.raise_for_status()
        payload = resp.json()
    except Exception as e:
        print(f"[WARN] FlareSolverr 请求失败: {e}")
        return [], dashboard_url
    if not isinstance(payload, dict):
        print("[WARN] FlareSolverr 返回了非 dict 响应，跳过本次票房解析")
        return [], dashboard_url
    if str(payload.get('status') or '').lower() != 'ok':
        print(f"[WARN] FlareSolverr 渲染失败: status={payload.get('status')} message={payload.get('message')}")
        return [], dashboard_url
    rendered = (payload.get('solution') or {}).get('response') or ''
    entries = extract_maoyan_dashboard_box_office(rendered, top_n=top_n)
    if not entries:
        print("[WARN] FlareSolverr 渲染成功但未解析到票房条目，页面结构可能变更")
    return entries, dashboard_url



    try:
        parsed = urlparse(url)
    except Exception:
        return None
    if parsed.fragment and parsed.fragment.isdigit():
        return int(parsed.fragment)
    qs = parse_qs(parsed.query or "")
    for key in ("showType", "type"):
        if key in qs and qs[key]:
            try:
                return int(qs[key][0])
            except Exception:
                pass
    return None


def _build_maoyan_web_heat_candidate_urls(url: str) -> List[str]:
    if not url:
        return []
    try:
        parsed = urlparse(url)
    except Exception:
        return [url]
    base = urlunparse(parsed._replace(fragment=""))
    qs = parse_qs(parsed.query or "")
    candidates: List[str] = []
    type_hint = _extract_maoyan_web_heat_type_from_url(url)
    if type_hint is not None and "showType" not in qs and "type" not in qs:
        for key in ("showType", "type"):
            new_qs = dict(qs)
            new_qs[key] = [str(type_hint)]
            new_query = urlencode(new_qs, doseq=True)
            candidates.append(urlunparse(parsed._replace(query=new_query, fragment="")))
    candidates.append(base)
    seen: Set[str] = set()
    unique = []
    for item in candidates:
        if not item or item in seen:
            continue
        seen.add(item)
        unique.append(item)
    return unique


def _build_maoyan_web_movie_api_url(url: str) -> str:
    if not url:
        return "https://piaofang.maoyan.com/dashboard/webMaoYanHotData"
    try:
        parsed = urlparse(url)
    except Exception:
        return "https://piaofang.maoyan.com/dashboard/webMaoYanHotData"
    scheme = parsed.scheme or "https"
    netloc = parsed.netloc or "piaofang.maoyan.com"
    base = f"{scheme}://{netloc}"
    return urljoin(base, "/dashboard/webMaoYanHotData")


def fetch_maoyan_web_movie_entries(url: str, top_n: int = 0) -> Tuple[List[Tuple[str, Optional[int]]], str]:
    api_url = _build_maoyan_web_movie_api_url(url)
    params = {
        "seriesType": 0,
        "platform": 20,
        "date": datetime.date.today().strftime("%Y-%m-%d"),
        "networkHot": 3,
    }
    headers = {
        "User-Agent": "Mozilla/5.0 (compatible; drama-calendar-bot/1.0)",
        "Accept": "application/json,text/plain,*/*",
        "Referer": "https://piaofang.maoyan.com/web-heat",
    }
    try:
        resp = requests.get(api_url, params=params, headers=headers, timeout=20)
        resp.raise_for_status()
        payload = resp.json()
    except Exception:
        return [], api_url

    raw_list = []
    if isinstance(payload, dict):
        raw_list = payload.get("data", {}).get("list") or []

    entries: List[Tuple[str, Optional[int]]] = []
    seen: Set[str] = set()
    for item in raw_list:
        if not isinstance(item, dict):
            continue
        name = _clean_extracted_title(str(item.get("name") or ""))
        if not name or name in seen:
            continue
        if len(name) <= 1:
            continue
        if re.fullmatch(r"\d+", name):
            continue
        seen.add(name)
        raw_days = item.get("daysAfterReleased")
        try:
            days = int(raw_days)
        except Exception:
            days = None
        entries.append((name, days))

    if int(top_n or 0) > 0:
        entries = entries[: int(top_n or 0)]
    return entries, getattr(resp, "url", api_url)


def extract_maoyan_web_heat_names(raw_html: str, required_type: Optional[int] = None) -> List[str]:
    names: List[str] = []
    seen: Set[str] = set()

    blocked_names = {
        "网播热度", "电视剧", "热播", "电影", "综艺", "动漫", "纪录片",
        "今日", "昨日", "排名", "热度", "趋势", "全部", "更多",
    }

    if required_type is not None:
        pattern_a = re.compile(
            rf'"name"\s*:\s*"(.*?)".{{0,120}}?"(?:showType|type)"\s*:\s*{required_type}',
            re.IGNORECASE,
        )
        pattern_b = re.compile(
            rf'"(?:showType|type)"\s*:\s*{required_type}.{{0,120}}?"name"\s*:\s*"(.*?)"',
            re.IGNORECASE,
        )
        for pattern in (pattern_a, pattern_b):
            for m in pattern.finditer(raw_html):
                name = _clean_extracted_title(html.unescape(m.group(1)))
                if not name or name in seen or name in blocked_names:
                    continue
                if len(name) <= 1:
                    continue
                if re.fullmatch(r"\d+", name):
                    continue
                seen.add(name)
                names.append(name)
        if names:
            return names

    for m in re.findall(r'"name"\s*:\s*"(.*?)"', raw_html, flags=re.IGNORECASE):
        name = _clean_extracted_title(html.unescape(m))
        if not name or name in seen or name in blocked_names:
            continue
        if len(name) <= 1:
            continue
        if re.fullmatch(r"\d+", name):
            continue
        seen.add(name)
        names.append(name)

    return names


def _fetch_maoyan_web_heat_titles_legacy(url: str, top_n: int = 0) -> Tuple[List[str], str]:
    type_hint = _extract_maoyan_web_heat_type_from_url(url)
    candidates = _build_maoyan_web_heat_candidate_urls(url)
    last_url = url
    for candidate in candidates or [url]:
        if not candidate:
            continue
        last_url = candidate
        try:
            html_text = fetch_text(candidate)
        except Exception:
            continue
        titles = extract_maoyan_web_heat_names(html_text, required_type=type_hint)
        if titles:
            titles = apply_top_n(titles, int(top_n or 0))
            return titles, candidate
    return [], last_url


def _resolve_douban_fetch_count(top_n: Optional[int]) -> int:
    try:
        value = int(top_n or 0)
    except Exception:
        value = 0
    if value > 0:
        return min(200, value)
    return DOUBAN_DEFAULT_TOP_N


def _format_douban_top_n_label(top_n: Optional[int]) -> str:
    try:
        value = int(top_n or 0)
    except Exception:
        value = 0
    if value > 0:
        return str(value)
    return f"默认{DOUBAN_DEFAULT_TOP_N}"


def fetch_douban_collection_titles(douban_url: str, *, count: int, timeout: int = 20) -> List[str]:
    items = fetch_douban_collection_items(douban_url, count=count, timeout=timeout)
    names: List[str] = []
    seen: Set[str] = set()
    for it in items:
        if not isinstance(it, dict):
            continue
        name = _clean_extracted_title(str(it.get("title") or ""))
        if not name or name in seen:
            continue
        seen.add(name)
        names.append(name)
    return names


def _guarded_source_fetch(label: str, fallback, func, *args, fail_key: str = "", failed: Optional[Set[str]] = None, **kwargs):
    """单源抓取护栏：任何网络/解析异常只跳过该来源，不中断整轮写入。

    历史上 m.douban.com 一次 Read timeout 就会冒泡到 main() 顶层
    except requests.RequestException → return 1，导致其它来源全部白抓。
    失败来源会记入 failed 集合，写入时移出受管范围，
    避免「抓空 → 摘标签 → 删条目」误清存量。
    """
    try:
        return func(*args, **kwargs)
    except Exception as exc:
        print(f"[WARN] 来源[{label}]抓取失败，本次跳过该来源: {exc}", file=sys.stderr)
        if failed is not None and fail_key:
            failed.add(fail_key)
        return fallback


def fetch_douban_collection_items(douban_url: str, *, count: int, timeout: int = 20) -> List[dict]:
    douban_url = _normalize_douban_collection_url(douban_url or "", fallback_url=DOUBAN_AMERICAN_TV_URL)
    m = re.search(r"/subject_collection/([^,\s/?#]+)", douban_url or "")
    if not m:
        raise RuntimeError(f"无效的豆瓣合集 URL: {douban_url}")

    slug = m.group(1).strip()
    api_url = f"https://m.douban.com/rexxar/api/v2/subject_collection/{slug}/items"
    headers = {
        "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/120 Safari/537.36",
        "Referer": (douban_url or f"https://m.douban.com/subject_collection/{slug}"),
        "Accept": "application/json",
    }
    req_count = _resolve_douban_fetch_count(count)
    resp = requests.get(
        api_url,
        params={"start": 0, "count": req_count},
        headers=headers,
        timeout=timeout,
    )
    resp.raise_for_status()

    payload = resp.json() if resp.content else {}
    items = payload.get("subject_collection_items") if isinstance(payload, dict) else None
    if not isinstance(items, list):
        return []
    return [it for it in items if isinstance(it, dict)]


def merge_unique(primary: Sequence[str], secondary: Sequence[str]) -> List[str]:
    result: List[str] = []
    seen: Set[str] = set()
    for item in list(primary) + list(secondary):
        s = (item or "").strip()
        if not s or s in seen:
            continue
        seen.add(s)
        result.append(s)
    return result


def dedupe_titles_normalized(items: Sequence[str]) -> List[str]:
    result: List[str] = []
    seen_norm: Set[str] = set()
    for item in items:
        s = (item or "").strip()
        if not s:
            continue
        norm = _normalize_title_for_match(s)
        if not norm or norm in seen_norm:
            continue
        seen_norm.add(norm)
        result.append(s)
    return result


def _remove_titles_by_normalized_match(
    titles: Sequence[str],
    remove_titles: Sequence[str],
) -> Tuple[List[str], List[str]]:
    remove_norms = {
        _normalize_title_for_match(title)
        for title in (remove_titles or [])
        if _normalize_title_for_match(title)
    }
    if not remove_norms:
        return list(titles or []), []

    kept: List[str] = []
    removed: List[str] = []
    removed_norms: Set[str] = set()
    for title in titles or []:
        norm = _normalize_title_for_match(title)
        if norm and norm in remove_norms:
            if norm not in removed_norms:
                removed.append(str(title or "").strip())
                removed_norms.add(norm)
            continue
        kept.append(title)
    return kept, removed


def _normalize_douban_title_for_match(title: str) -> str:
    cleaned = _clean_extracted_title(title)
    if not cleaned:
        return ""
    cleaned = re.sub(
        r"[（(][^）)]*(?:短剧版|微短剧|短剧|竖屏剧|小程序剧|剧版|版)[^）)]*[）)]",
        "",
        cleaned,
    ).strip()
    return _normalize_title_for_match(cleaned)


def _extract_duration_minutes(raw_durations: Sequence[object]) -> Optional[int]:
    values: List[int] = []
    for raw in raw_durations or []:
        text = str(raw or "")
        if not text:
            continue
        for match in re.findall(r"(\d{1,3})\s*分钟", text):
            try:
                values.append(int(match))
            except Exception:
                continue
    if not values:
        return None
    return min(values)


def _extract_douban_search_targets(payload: dict) -> List[dict]:
    targets: List[dict] = []

    def _extend(raw_items):
        if not isinstance(raw_items, list):
            return
        for item in raw_items:
            if not isinstance(item, dict):
                continue
            target = item.get("target")
            if not isinstance(target, dict):
                continue
            target_type = str(item.get("target_type") or target.get("type") or "").strip().lower()
            uri = str(target.get("uri") or "")
            if target_type and target_type != "tv":
                continue
            if uri and "/tv/" not in uri and "douban.com/tv/" not in uri:
                continue
            targets.append(target)

    _extend(payload.get("smart_box") if isinstance(payload, dict) else None)
    subjects = payload.get("subjects") if isinstance(payload, dict) else None
    if isinstance(subjects, dict):
        _extend(subjects.get("items"))
    return targets


def _fetch_douban_suggest_targets(title: str, timeout: int = 8) -> List[dict]:
    raw_title = str(title or "").strip()
    if not raw_title:
        return []
    headers = {
        "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/120 Safari/537.36",
        "Referer": "https://movie.douban.com/",
        "Accept": "application/json,text/plain,*/*",
    }
    resp = requests.get(DOUBAN_SUGGEST_API_URL, params={"q": raw_title}, headers=headers, timeout=timeout)
    resp.raise_for_status()
    payload = resp.json() if resp.content else []
    if not isinstance(payload, list):
        return []

    targets: List[dict] = []
    for item in payload:
        if not isinstance(item, dict):
            continue
        subject_id = str(item.get("id") or "").strip()
        title_text = str(item.get("title") or item.get("sub_title") or "").strip()
        if not subject_id or not title_text:
            continue
        targets.append(
            {
                "id": subject_id,
                "title": title_text,
                "card_subtitle": str(item.get("sub_title") or ""),
                "uri": f"douban://douban.com/tv/{subject_id}",
            }
        )
    return targets


def _classify_douban_subject_short_drama(subject: dict, query_title: str = "") -> Tuple[Optional[bool], str]:
    if not isinstance(subject, dict):
        return None, "豆瓣详情为空"

    raw_title = str(subject.get("title") or "").strip()
    if query_title:
        query_norm = _normalize_title_for_match(query_title)
        title_norm = _normalize_douban_title_for_match(raw_title)
        if query_norm and title_norm and query_norm != title_norm:
            return None, f"豆瓣标题不匹配: {raw_title}"

    genres = [str(item or "").strip() for item in (subject.get("genres") or []) if str(item or "").strip()]
    card_subtitle = str(subject.get("card_subtitle") or "")
    intro = str(subject.get("intro") or "")
    marker_text = " ".join([raw_title, card_subtitle, " ".join(genres)])
    marker = next((kw for kw in SHORT_DRAMA_ONLINE_MARKERS if kw and kw in marker_text), "")
    if marker:
        return True, f"豆瓣命中短剧标记: {marker}"

    duration_minutes = _extract_duration_minutes(subject.get("durations") or [])
    if duration_minutes is not None:
        if duration_minutes <= SHORT_DRAMA_MAX_DURATION_MINUTES:
            return True, f"豆瓣单集片长 {duration_minutes} 分钟"
        if duration_minutes >= LONG_DRAMA_MIN_DURATION_MINUTES:
            return False, f"豆瓣单集片长 {duration_minutes} 分钟"

    intro_marker = next((kw for kw in SHORT_DRAMA_INTRO_MARKERS if kw and kw in intro), "")
    if intro_marker:
        return True, f"豆瓣简介命中短剧标记: {intro_marker}"

    return None, "豆瓣信息不足"


def _classify_tmdb_tv_short_drama(detail: dict, *, category: str = "tv") -> Tuple[Optional[bool], str]:
    """根据 TMDB TV detail 判定是否为华语短剧（避免误杀日漫/欧美情景喜剧）。"""
    if not isinstance(detail, dict):
        return None, "TMDB详情为空"
    if str(category or "").strip().lower() in ("movie", "animation", "variety"):
        return False, f"分类 {category} 跳过短剧判定"

    genre_ids = set()
    for g in (detail.get("genres") or []):
        if isinstance(g, dict):
            try:
                genre_ids.add(int(g.get("id")))
            except Exception:
                continue
    if 16 in genre_ids or 10764 in genre_ids or 10767 in genre_ids:
        return False, "TMDB 流派为动画/综艺"

    overview = str(detail.get("overview") or "")
    marker = next((kw for kw in SHORT_DRAMA_INTRO_MARKERS if kw and kw in overview), "")
    if marker:
        return True, f"TMDB 简介命中短剧标记: {marker}"

    runtimes: List[int] = []
    for raw_rt in (detail.get("episode_run_time") or []):
        try:
            rt = int(raw_rt)
            if rt > 0:
                runtimes.append(rt)
        except Exception:
            continue
    if not runtimes:
        for ep_key in ("last_episode_to_air", "next_episode_to_air"):
            ep_obj = detail.get(ep_key)
            if isinstance(ep_obj, dict):
                try:
                    rt = int(ep_obj.get("runtime") or 0)
                    if rt > 0:
                        runtimes.append(rt)
                except Exception:
                    continue

    origin_countries = {
        str(c or "").strip().upper()
        for c in (detail.get("origin_country") or [])
        if str(c or "").strip()
    }
    if runtimes:
        typical_rt = sorted(runtimes)[len(runtimes) // 2]
        if typical_rt <= SHORT_DRAMA_MAX_DURATION_MINUTES:
            if not origin_countries or (origin_countries & _CN_ORIGIN_COUNTRIES):
                return True, f"TMDB 单集片长 {typical_rt} 分钟（华语短剧阈值<={SHORT_DRAMA_MAX_DURATION_MINUTES}）"
            return False, f"TMDB 非华语剧集单集片长 {typical_rt} 分钟"
        if typical_rt >= LONG_DRAMA_MIN_DURATION_MINUTES:
            return False, f"TMDB 单集片长 {typical_rt} 分钟"

    return None, "TMDB 短剧信息不足"


def _fetch_douban_tv_detail(subject_id: str, timeout: int = 8) -> dict:
    subject_id = str(subject_id or "").strip()
    if not subject_id:
        return {}
    headers = {
        "User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 16_0 like Mac OS X) AppleWebKit/605.1.15 Mobile/15E148",
        "Referer": "https://m.douban.com/search/",
        "Accept": "application/json",
    }
    resp = requests.get(DOUBAN_TV_DETAIL_API_URL.format(subject_id=subject_id), headers=headers, timeout=timeout)
    resp.raise_for_status()
    payload = resp.json() if resp.content else {}
    return payload if isinstance(payload, dict) else {}


def _index_douban_subject_hints(items: Sequence[dict]) -> Dict[str, dict]:
    hints: Dict[str, dict] = {}
    for item in items or []:
        if not isinstance(item, dict):
            continue
        title = _clean_extracted_title(str(item.get("title") or ""))
        norm = _normalize_title_for_match(title)
        subject_id = str(item.get("id") or "").strip()
        if not norm or not subject_id:
            continue
        hints[norm] = dict(item)
    return hints


def _verify_short_drama_from_douban_hint(title: str, hint: dict, timeout: int = 8) -> Tuple[Optional[bool], str]:
    raw_title = str(title or "").strip()
    if not isinstance(hint, dict) or not raw_title:
        return None, "豆瓣合集信息不足"
    subject_id = str(hint.get("id") or "").strip()
    if not subject_id:
        return None, "豆瓣合集缺少 subject id"
    try:
        detail = _fetch_douban_tv_detail(subject_id, timeout=timeout)
    except Exception as e:
        detail = {}
        note = f"豆瓣详情失败: {type(e).__name__}"
    else:
        note = ""
    merged = dict(hint)
    if isinstance(detail, dict):
        merged.update(detail)
    decision, reason = _classify_douban_subject_short_drama(merged, raw_title)
    if decision is not None:
        return decision, reason
    return None, reason or note or "豆瓣合集信息不足"


def _verify_short_drama_by_douban(title: str, timeout: int = 8) -> Tuple[Optional[bool], str]:
    raw_title = str(title or "").strip()
    if not raw_title:
        return None, "标题为空"

    headers = {
        "User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 16_0 like Mac OS X) AppleWebKit/605.1.15 Mobile/15E148",
        "Referer": "https://m.douban.com/search/",
        "Accept": "application/json",
    }
    search_error = ""
    try:
        resp = requests.get(DOUBAN_SEARCH_API_URL, params={"q": raw_title}, headers=headers, timeout=timeout)
        resp.raise_for_status()
        payload = resp.json() if resp.content else {}
    except Exception as e:
        payload = {}
        search_error = f"豆瓣搜索失败: {type(e).__name__}"

    query_norm = _normalize_title_for_match(raw_title)
    candidates = []
    for target in _extract_douban_search_targets(payload if isinstance(payload, dict) else {}):
        target_title = str(target.get("title") or "").strip()
        if not target_title:
            continue
        if _normalize_douban_title_for_match(target_title) != query_norm:
            continue
        subject_id = str(target.get("id") or "")
        if not subject_id:
            uri = str(target.get("uri") or "")
            m = re.search(r"/tv/(\d+)|tv/(\d+)", uri)
            subject_id = next((part for part in (m.groups() if m else ()) if part), "")
        if subject_id:
            candidates.append((subject_id, target))

    if not candidates:
        try:
            for target in _fetch_douban_suggest_targets(raw_title, timeout=timeout):
                target_title = str(target.get("title") or "").strip()
                if not target_title:
                    continue
                if _normalize_douban_title_for_match(target_title) != query_norm:
                    continue
                subject_id = str(target.get("id") or "").strip()
                if subject_id:
                    candidates.append((subject_id, target))
        except Exception as e:
            if search_error:
                return None, f"{search_error}; 豆瓣 suggest 失败: {type(e).__name__}"
            return None, f"豆瓣 suggest 失败: {type(e).__name__}"

    if not candidates:
        return None, search_error or "豆瓣未找到精确匹配"

    undecided_notes: List[str] = []
    saw_non_short = ""
    for subject_id, target in candidates[:3]:
        try:
            detail = _fetch_douban_tv_detail(subject_id, timeout=timeout)
        except Exception as e:
            detail = dict(target)
            undecided_notes.append(f"{subject_id} 详情失败: {type(e).__name__}")
        if target and detail:
            merged = dict(target)
            merged.update(detail)
            detail = merged
        elif not detail:
            detail = dict(target)
        decision, note = _classify_douban_subject_short_drama(detail, raw_title)
        if decision is True:
            return True, note
        if decision is False and not saw_non_short:
            saw_non_short = note
        elif decision is None and note:
            undecided_notes.append(note)

    if saw_non_short:
        return False, saw_non_short
    if undecided_notes:
        return None, "; ".join(undecided_notes[:2])
    return None, "豆瓣信息不足"


def _remove_short_drama_titles_with_online_verify(
    titles: Sequence[str],
    remove_titles: Sequence[str],
    *,
    verify_online: bool = True,
    verifier: Optional[Callable[[str], Tuple[Optional[bool], str]]] = None,
) -> Tuple[List[str], List[str], List[Tuple[str, str]], List[Tuple[str, str]]]:
    remove_norms = {
        _normalize_title_for_match(title)
        for title in (remove_titles or [])
        if _normalize_title_for_match(title)
    }
    if not remove_norms:
        return list(titles or []), [], [], []

    if not verify_online:
        kept, removed = _remove_titles_by_normalized_match(titles, remove_titles)
        return kept, removed, [], []

    verifier_func = verifier or _verify_short_drama_by_douban
    kept: List[str] = []
    removed: List[str] = []
    protected: List[Tuple[str, str]] = []
    checked: List[Tuple[str, str]] = []
    removed_norms: Set[str] = set()
    cache: Dict[str, Tuple[Optional[bool], str]] = {}

    for title in titles or []:
        current = str(title or "").strip()
        norm = _normalize_title_for_match(current)
        if not norm or norm not in remove_norms:
            kept.append(title)
            continue

        if norm not in cache:
            cache[norm] = verifier_func(current)
        decision, note = cache.get(norm, (None, ""))
        note = str(note or "")
        if decision is False:
            kept.append(title)
            protected.append((current, note))
            continue

        if norm not in removed_norms:
            removed.append(current)
            removed_norms.add(norm)
            if decision is True:
                checked.append((current, note))
        # decision=None keeps the old behavior: calendar short-drama evidence still removes it.

    return kept, removed, protected, checked


def _prune_douban_verified_short_drama_titles(
    titles: Sequence[str],
    *,
    verify_online: bool = True,
    verifier: Optional[Callable[[str], Tuple[Optional[bool], str]]] = None,
    subject_hints: Optional[Dict[str, dict]] = None,
    priority_titles: Optional[Sequence[str]] = None,
    max_titles: int = SHORT_DRAMA_ONLINE_MAX_TITLES,
    max_workers: int = SHORT_DRAMA_ONLINE_MAX_WORKERS,
) -> Tuple[List[str], List[Tuple[str, str]], List[Tuple[str, str]]]:
    if not verify_online:
        return list(titles or []), [], []

    ordered: List[str] = []
    seen_norms: Set[str] = set()

    def _append_candidates(candidates: Sequence[str]) -> None:
        for title in candidates or []:
            if int(max_titles or 0) > 0 and len(ordered) >= int(max_titles or 0):
                break
            current = str(title or "").strip()
            norm = _normalize_title_for_match(current)
            if not current or not norm or norm in seen_norms:
                continue
            ordered.append(current)
            seen_norms.add(norm)

    # Append mode preserves historical titles first; prioritize the current source
    # batch so short dramas in today's calendar/domestic list do not fall behind
    # the online verification cap.
    _append_candidates(priority_titles or [])
    _append_candidates(titles or [])

    if not ordered:
        return list(titles or []), [], []

    verifier_func = verifier or _verify_short_drama_by_douban
    hint_map = subject_hints if isinstance(subject_hints, dict) else {}
    results: Dict[str, Tuple[Optional[bool], str]] = {}

    def _task(title: str):
        try:
            norm = _normalize_title_for_match(title)
            hint = hint_map.get(norm)
            if isinstance(hint, dict):
                decision, note = _verify_short_drama_from_douban_hint(title, hint)
                if decision is not None:
                    return title, decision, str(note or "")
            decision, note = verifier_func(title)
            return title, decision, str(note or "")
        except Exception as e:
            return title, None, f"豆瓣复核异常: {type(e).__name__}"

    worker_count = max(1, min(int(max_workers or 1), len(ordered)))
    if worker_count == 1:
        for title in ordered:
            key, decision, note = _task(title)
            results[_normalize_title_for_match(key)] = (decision, note)
    else:
        with ThreadPoolExecutor(max_workers=worker_count, thread_name_prefix="douban-short") as executor:
            future_map = {executor.submit(_task, title): title for title in ordered}
            for future in as_completed(future_map):
                title = future_map[future]
                try:
                    key, decision, note = future.result()
                except Exception as e:
                    key, decision, note = title, None, f"豆瓣复核异常: {type(e).__name__}"
                results[_normalize_title_for_match(key)] = (decision, note)

    kept: List[str] = []
    removed: List[Tuple[str, str]] = []
    protected: List[Tuple[str, str]] = []
    removed_norms: Set[str] = set()
    protected_norms: Set[str] = set()
    for title in titles or []:
        current = str(title or "").strip()
        norm = _normalize_title_for_match(current)
        decision, note = results.get(norm, (None, ""))
        note = str(note or "")
        if decision is True:
            if norm and norm not in removed_norms:
                removed.append((current, note))
                removed_norms.add(norm)
            continue
        kept.append(title)
        if decision is False and norm and norm not in protected_norms:
            protected.append((current, note))
            protected_norms.add(norm)

    return kept, removed, protected


def _extract_env_value_by_key(env_content: str, key: str) -> str:
    return _drama_env_utils.extract_env_value_by_key(env_content, key)


def _extract_titles_from_regex_value(regex_value: str) -> List[str]:
    return _drama_env_utils.extract_titles_from_regex_value(regex_value)


def _merge_regex_values(existing_value: str, add_value: str, remove_values: Sequence[str]) -> str:
    return _drama_env_utils.merge_regex_values(existing_value, add_value, remove_values)


def _parse_env_keys(raw_env_key: str) -> List[str]:
    return _drama_env_utils.parse_env_keys(raw_env_key)


def apply_top_n(items: List[str], top_n: int) -> List[str]:
    if top_n <= 0:
        return items
    return items[:top_n]


def _remove_finished_titles_by_tmdb(
    titles: Sequence[str],
    *,
    remove_days: int,
    tmdb_enabled: bool,
    finish_detect_mode: str,
    tmdb_api_key: str,
    tmdb_language: str,
    tmdb_region: str,
    tmdb_timeout: int,
    tmdb_cache: Dict[str, Any],
    tmdb_cache_ttl_hours: int,
    tmdb_year_tolerance: int,
    tmdb_min_score: int,
    tmdb_marked_finished_titles: List[str],
    tmdb_max_workers: int,
    tmdb_stale_finished_days: int = 0,
) -> Tuple[List[str], List[Tuple[str, int]], bool, Dict[str, str]]:
    """返回 (保留标题, 移除标题, 缓存脏标记, 完结映射{标题: 完结日期ISO})。

    完结映射包含所有检出完结的条目（含未到期保留的），调用方据此把
    drama_library 条目标记为 finished，供海报墙角标展示「完结保留 N 天」。
    """
    if remove_days < 0:
        return list(titles), [], False, {}

    today = datetime.date.today()
    kept: List[str] = []
    removed: List[Tuple[str, int]] = []
    finished_map: Dict[str, str] = {}
    cache_dirty = False
    batch_results: Dict[Tuple[str, int], Tuple[Optional[bool], Optional[datetime.date], str]] = {}
    batch_errors: Dict[Tuple[str, int], Exception] = {}

    if tmdb_enabled and finish_detect_mode in ("tmdb", "hybrid"):
        batch_results, batch_errors, cache_dirty = _resolve_tmdb_finish_state_batch(
            [(title, None) for title in titles],
            api_key=tmdb_api_key,
            language=tmdb_language,
            region=tmdb_region,
            timeout=tmdb_timeout,
            cache=tmdb_cache,
            cache_ttl_hours=tmdb_cache_ttl_hours,
            year_tolerance=tmdb_year_tolerance,
            min_confidence_score=tmdb_min_score,
            max_workers=tmdb_max_workers,
            stale_finished_days=tmdb_stale_finished_days,
        )

    for title in titles:
        finished = False
        finish_date: Optional[datetime.date] = None

        if tmdb_enabled and finish_detect_mode in ("tmdb", "hybrid"):
            if (title, 0) in batch_errors:
                print(f"[WARN] TMDB 查询失败，title={title}: {batch_errors[(title, 0)]}")
            else:
                tmdb_finished, tmdb_date, tmdb_note = batch_results.get((title, 0), (None, None, "tmdb_not_checked"))
                if tmdb_finished is True:
                    finished = True
                    finish_date = tmdb_date
                    tmdb_marked_finished_titles.append(f"{title} ({tmdb_note})")

        if not finished:
            kept.append(title)
            continue

        if not isinstance(finish_date, datetime.date):
            kept.append(title)
            continue

        finished_map[title] = finish_date.isoformat()
        age_days = (today - finish_date).days
        if age_days >= remove_days:
            removed.append((title, age_days))
            continue
        kept.append(title)

    return kept, removed, cache_dirty, finished_map


def _remove_old_movie_titles_by_tmdb(
    titles: Sequence[str],
    *,
    older_than_days: int,
    tmdb_api_key: str,
    tmdb_language: str,
    tmdb_region: str,
    tmdb_timeout: int,
    tmdb_cache: Dict[str, Any],
    tmdb_cache_ttl_hours: int,
    tmdb_year_tolerance: int,
    tmdb_min_score: int,
    tmdb_max_workers: int,
) -> Tuple[List[str], List[Tuple[str, int]], bool]:
    if older_than_days < 0:
        return list(titles), [], False
    if not tmdb_api_key:
        print("[WARN] 未提供 TMDB_API_KEY，无法执行电影首映日期剔除")
        return list(titles), [], False

    today = datetime.date.today()
    kept: List[str] = []
    removed: List[Tuple[str, int]] = []
    release_results, release_errors, cache_dirty = _resolve_tmdb_movie_release_date_batch(
        titles,
        api_key=tmdb_api_key,
        language=tmdb_language,
        region=tmdb_region,
        timeout=tmdb_timeout,
        cache=tmdb_cache,
        cache_ttl_hours=tmdb_cache_ttl_hours,
        year_tolerance=tmdb_year_tolerance,
        min_confidence_score=tmdb_min_score,
        max_workers=tmdb_max_workers,
    )

    for title in titles:
        if title in release_errors:
            print(f"[WARN] TMDB 电影首映日期查询失败，title={title}: {release_errors[title]}")
            kept.append(title)
            continue
        release_date, note = release_results.get(title, (None, "tmdb_movie_not_checked"))

        if not isinstance(release_date, datetime.date):
            kept.append(title)
            continue

        age_days = (today - release_date).days
        if age_days >= older_than_days:
            removed.append((title, age_days))
            print(f"[INFO] 电影首映超期剔除: {title} ({note}, age_days={age_days})")
            continue
        kept.append(title)

    return kept, removed, cache_dirty


def _prune_library_stock_by_tmdb(
    library_path: str,
    *,
    remove_finished_days: int,
    movie_older_than_days: int,
    finish_detect_mode: str,
    tmdb_enabled: bool,
    tmdb_api_key: str,
    tmdb_language: str,
    tmdb_region: str,
    tmdb_timeout: int,
    tmdb_cache: Dict[str, Any],
    tmdb_cache_ttl_hours: int,
    tmdb_year_tolerance: int,
    tmdb_min_score: int,
    tmdb_max_workers: int,
    stale_finished_days: int = 0,
    dry_run: bool,
    skip_norms: Optional[Set[str]] = None,
    ranked_movie_norms: Optional[Set[str]] = None,
) -> Tuple[List[Tuple[str, int]], Dict[str, str], bool]:
    """名单级存量清理：对名单里既有条目复检 TMDB，不依赖本次是否抓到。

    - 剧集：完结且完结已满 remove_finished_days 天 → 移除；完结未到期 → 记入完结映射
      （由后续 sink 统一标 status=finished，海报墙展示「完结保留 N 天」角标）。
    - 电影：TMDB 首映日期距今超 movie_older_than_days 天 → 移除。
    - skip_norms：跳过的标题归一化集合（清单条目由主人手工维护，不参与自动清理）。
    返回 (移除清单[(标题, 天数)], 完结映射{标题: 完结日期ISO}, 缓存脏标记)。
    """
    removed: List[Tuple[str, int]] = []
    finished_map: Dict[str, str] = {}
    skip_norms = skip_norms or set()
    # 本轮榜单已经按来源首映日判过超期。再用无年份片名搜索会命中同名老片，
    # 使本轮删订阅、下轮重新入榜。只跳过电影，不能影响同名剧集。
    ranked_movie_norms = ranked_movie_norms or set()
    if drama_library is None or not tmdb_enabled:
        return removed, finished_map, False
    if remove_finished_days < 0 and movie_older_than_days < 0:
        return removed, finished_map, False

    try:
        data = drama_library.load_library(library_path)
    except Exception:
        return removed, finished_map, False
    items = [it for it in (data.get("items") or []) if isinstance(it, dict)]
    if not items:
        return removed, finished_map, False

    today = datetime.date.today()
    cache_dirty = False

    def _is_manual_item(it: Dict[str, Any]) -> bool:
        # manual 来源是主人在 Web UI 显式手动添加的条目（如卫视重播的完结老剧），
        # 与清单条目同属主人手工维护，自动完结/超期清理不得动它。
        return "manual" in [str(s or "").strip() for s in (it.get("sources") or [])]

    tv_items = [it for it in items
                if _normalize_title_for_match(it.get("title")) not in skip_norms
                and not _is_manual_item(it)
                and (it.get("media_type") or ("movie" if it.get("category") == "movie" else "tv")) != "movie"]
    movie_items = [it for it in items
                   if _normalize_title_for_match(it.get("title")) not in skip_norms
                   and _normalize_title_for_match(it.get("title")) not in ranked_movie_norms
                   and not _is_manual_item(it)
                   and (it.get("media_type") or ("movie" if it.get("category") == "movie" else "tv")) == "movie"]

    expired_tv_norms: Set[str] = set()
    expired_tv_by_year: Set[Tuple[str, int]] = set()
    expired_movie_norms: Set[str] = set()
    finished_by_year: Dict[Tuple[str, int], str] = {}

    # 剧集完结复检（hybrid/tmdb 模式才查 TMDB）：带上条目自身年份，防止同名新老剧撞车误判完结
    if tv_items and remove_finished_days >= 0 and finish_detect_mode in ("tmdb", "hybrid"):
        specs = []
        seen_specs: Set[Tuple[str, int]] = set()
        for it in tv_items:
            t = str(it.get("title") or "").strip()
            if not t:
                continue
            ref_year = _extract_ref_year(it)
            key = (t, int(ref_year or 0))
            if key not in seen_specs:
                seen_specs.add(key)
                specs.append((t, ref_year))
        if specs:
            results, errors, dirty = _resolve_tmdb_finish_state_batch(
                specs,
                api_key=tmdb_api_key,
                language=tmdb_language,
                region=tmdb_region,
                timeout=tmdb_timeout,
                cache=tmdb_cache,
                cache_ttl_hours=tmdb_cache_ttl_hours,
                year_tolerance=tmdb_year_tolerance,
                min_confidence_score=tmdb_min_score,
                max_workers=tmdb_max_workers,
                stale_finished_days=stale_finished_days,
            )
            cache_dirty = cache_dirty or dirty
            for title, ref_year in specs:
                spec_key = (title, int(ref_year or 0))
                if spec_key in errors:
                    continue
                tmdb_finished, finish_date, _note = results.get(spec_key, (None, None, ""))
                if tmdb_finished is not True or not isinstance(finish_date, datetime.date):
                    continue
                norm = _normalize_title_for_match(title)
                age_days = (today - finish_date).days
                if age_days >= remove_finished_days:
                    removed.append((title, age_days))
                    if spec_key[1]:
                        expired_tv_by_year.add((norm, spec_key[1]))
                    else:
                        expired_tv_norms.add(norm)
                    print(f"[INFO] 存量完结剧超期移除: {title} (year={spec_key[1] or 0}, 完结已 {age_days} 天)")
                else:
                    finished_map[title] = finish_date.isoformat()
                    if spec_key[1]:
                        finished_by_year[(norm, spec_key[1])] = finish_date.isoformat()

    # 电影首映超期复检
    if movie_items and movie_older_than_days >= 0:
        # 单独刷新其他源、榜单抓取失败时仍使用上次榜单首映日期。只有年份时
        # 无法确定超期天数，不能用同名老片的日期替代。
        ranking_dates = {
            str(it.get("title") or "").strip(): _parse_iso_date(it.get("first_air_date"))
            for it in movie_items if "mp_ranking_movie" in (it.get("sources") or [])
        }
        movie_titles = [str(it.get("title") or "").strip() for it in movie_items if str(it.get("title") or "").strip()]
        if movie_titles:
            release_results, release_errors, dirty = _resolve_tmdb_movie_release_date_batch(
                [t for t in movie_titles if t not in ranking_dates],
                api_key=tmdb_api_key,
                language=tmdb_language,
                region=tmdb_region,
                timeout=tmdb_timeout,
                cache=tmdb_cache,
                cache_ttl_hours=tmdb_cache_ttl_hours,
                year_tolerance=tmdb_year_tolerance,
                min_confidence_score=tmdb_min_score,
                max_workers=tmdb_max_workers,
            )
            cache_dirty = cache_dirty or dirty
            release_results.update({t: (date, "mp_ranking_movie") for t, date in ranking_dates.items()})
            for title in movie_titles:
                if title in release_errors:
                    continue
                release_date, note = release_results.get(title, (None, ""))
                if not isinstance(release_date, datetime.date):
                    continue
                age_days = (today - release_date).days
                if age_days >= movie_older_than_days:
                    removed.append((title, age_days))
                    expired_movie_norms.add(_normalize_title_for_match(title))
                    print(f"[INFO] 存量电影首映超期移除: {title} ({note}, age_days={age_days})")

    expired_norms = expired_tv_norms | expired_movie_norms
    finished_norms: Dict[str, str] = {}
    for _t, _d in finished_map.items():
        _norm = _normalize_title_for_match(_t)
        if _norm and _d:
            finished_norms[_norm] = _d

    def _is_movie_item(item: Dict[str, Any]) -> bool:
        return (item.get("media_type") or ("movie" if item.get("category") == "movie" else "tv")) == "movie"

    def _item_norms(item: Dict[str, Any]) -> List[str]:
        norms = [_normalize_title_for_match(item.get("title"))]
        norms.extend(_normalize_title_for_match(a) for a in (item.get("aliases") or []))
        return [n for n in norms if n]

    def _finished_date_for(item: Dict[str, Any]) -> str:
        # 完结映射只来自非 manual 剧集检测：电影条目及主人手动添加条目永不被同名剧波及
        if _is_movie_item(item) or _is_manual_item(item):
            return ""
        item_year = int(_extract_ref_year(item) or 0)
        for norm in _item_norms(item):
            if item_year and (norm, item_year) in finished_by_year:
                return finished_by_year[(norm, item_year)]
            if not item_year and norm in finished_norms:
                return finished_norms[norm]
        return ""

    changed = False
    if expired_norms or expired_tv_by_year:
        def _expired(item: Dict[str, Any]) -> bool:
            # 分类型 + 按年份隔离：剧集完结超期不波及同名电影、manual 条目或不同年份同名新剧
            if _is_manual_item(item):
                return False
            if _is_movie_item(item):
                return any(norm in expired_movie_norms for norm in _item_norms(item))
            item_year = int(_extract_ref_year(item) or 0)
            for norm in _item_norms(item):
                if item_year and (norm, item_year) in expired_tv_by_year:
                    return True
                if not item_year and norm in expired_tv_norms:
                    return True
            return False

        before_len = len(data.get("items") or [])
        data["items"] = [it for it in (data.get("items") or [])
                         if isinstance(it, dict) and not _expired(it)]
        removed_count = before_len - len(data["items"])
        if removed_count:
            changed = True
            print(f"[INFO] 存量清理: 移除 {removed_count} 个过期条目（完结超期/首映超期）")

    # 完结未到期条目直接在此落 finished 标记：即使本次抓取为空（早退分支不跑 sink）
    # 海报墙也能展示「完结保留 N 天」角标。
    marked = 0
    if finished_norms or finished_by_year:
        for item in data.get("items") or []:
            if not isinstance(item, dict):
                continue
            fin_date = _finished_date_for(item)
            if not fin_date:
                continue
            finished_at = f"{fin_date} 00:00:00"
            if item.get("status") != drama_library.STATUS_FINISHED or item.get("finished_at") != finished_at:
                item["status"] = drama_library.STATUS_FINISHED
                item["finished_at"] = finished_at
                marked += 1
        if marked:
            changed = True
            print(f"[INFO] 存量清理: {marked} 个完结未到期条目标记 status=finished")

    if changed and not dry_run:
        drama_library.save_library(data, library_path)

    return removed, finished_map, cache_dirty


def _escape_title_for_regex(title: str) -> str:
    return _drama_env_utils.escape_title_for_regex(title)


def build_regex_from_titles(titles: Sequence[str]) -> str:
    return _drama_env_utils.build_regex_from_titles(titles)


def _load_state(state_file: str) -> Dict[str, object]:
    if not state_file or not os.path.exists(state_file):
        return {"records": []}
    try:
        with open(state_file, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict) and isinstance(data.get("records"), list):
            return data
    except Exception:
        pass
    return {"records": []}


def _save_state(state_file: str, data: Dict[str, object]) -> None:
    os.makedirs(os.path.dirname(state_file) or ".", exist_ok=True)
    with open(state_file, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def _update_state_source_titles(
    state_file: str,
    env_files: Sequence[str],
    env_key: str,
    source_title_map: Dict[str, Sequence[str]],
    retained_titles: Optional[Sequence[str]] = None,
    replace_sources: Optional[Sequence[str]] = None,
) -> None:
    if not state_file:
        return
    state = _load_state(state_file)
    source_titles = state.get("source_titles") if isinstance(state, dict) else None
    if not isinstance(source_titles, dict):
        source_titles = {}

    for env_path in env_files:
        abs_env = os.path.abspath(env_path)
        env_entry = source_titles.get(abs_env)
        if not isinstance(env_entry, dict):
            env_entry = {}
        key_entry = env_entry.get(env_key)
        if not isinstance(key_entry, dict):
            key_entry = {}
        if retained_titles is not None:
            key_entry = _merge_retained_source_title_map(
                key_entry,
                source_title_map,
                retained_titles,
                replace_sources=replace_sources,
            )
        else:
            for source, titles in (source_title_map or {}).items():
                key_entry[source] = list(titles or [])
        env_entry[env_key] = key_entry
        source_titles[abs_env] = env_entry

    state["source_titles"] = source_titles
    _save_state(state_file, state)


def _merge_retained_source_title_map(
    existing_key_entry: Dict[str, Sequence[str]],
    source_title_map: Dict[str, Sequence[str]],
    retained_titles: Sequence[str],
    replace_sources: Optional[Sequence[str]] = None,
) -> Dict[str, List[str]]:
    retained_by_norm: Dict[str, str] = {}
    retained_order: List[str] = []
    for title in retained_titles or []:
        value = str(title or "").strip()
        if not value:
            continue
        norm = _normalize_title_for_match(value)
        if not norm or norm in retained_by_norm:
            continue
        retained_by_norm[norm] = value
        retained_order.append(norm)

    merged: Dict[str, List[str]] = {}
    assigned_norms: Set[str] = set()
    seen_by_tag: Dict[str, Set[str]] = {}
    replace_source_set = {
        str(item or "").strip()
        for item in (replace_sources or [])
        if str(item or "").strip()
    }

    def add_title(tag: str, title: str) -> None:
        tag_name = str(tag or "").strip() or TV_FILTERS_HISTORY_SOURCE_TAG
        value = str(title or "").strip()
        if not value:
            return
        norm = _normalize_title_for_match(value)
        if not norm:
            return
        if retained_by_norm and norm not in retained_by_norm:
            return
        display = retained_by_norm.get(norm, value)
        tag_seen = seen_by_tag.setdefault(tag_name, set())
        if norm in tag_seen:
            return
        tag_seen.add(norm)
        merged.setdefault(tag_name, []).append(display)
        assigned_norms.add(norm)

    for source, titles in (source_title_map or {}).items():
        if not isinstance(titles, (list, tuple)):
            continue
        for title in titles:
            add_title(str(source or "").strip(), str(title or ""))

    existing_items = list((existing_key_entry or {}).items())
    existing_items.sort(
        key=lambda item: 1 if str(item[0] or "").strip() == TV_FILTERS_HISTORY_SOURCE_TAG else 0
    )
    for source, titles in existing_items:
        tag_name = str(source or "").strip() or TV_FILTERS_HISTORY_SOURCE_TAG
        if tag_name in replace_source_set or tag_name in {"manual", "unknown", "key"}:
            continue
        if not isinstance(titles, list):
            continue
        for title in titles:
            norm = _normalize_title_for_match(str(title or ""))
            if not norm or norm in assigned_norms:
                continue
            add_title(tag_name, str(title or ""))

    for norm in retained_order:
        if norm in assigned_norms:
            continue
        add_title(TV_FILTERS_HISTORY_SOURCE_TAG, retained_by_norm[norm])

    return merged


def _replace_managed_append_value(
    env_content: str,
    key: str,
    source_tag: str,
    env_path: str,
    new_value: str,
    state_file: str,
    managed_scope: str,
) -> str:
    state = _load_state(state_file)
    records = state.get("records") if isinstance(state, dict) else None
    if not isinstance(records, list):
        records = []

    old_values: List[str] = []
    new_records: List[Dict[str, str]] = []
    for rec in records:
        if not isinstance(rec, dict):
            continue
        rec_env = str(rec.get("env_path") or "")
        rec_key = str(rec.get("key") or "")
        rec_source = str(rec.get("source") or "")
        rec_value = str(rec.get("value") or "")
        should_replace = False
        if managed_scope == "key":
            should_replace = (rec_env == env_path and rec_key == key)
        else:
            should_replace = (rec_env == env_path and rec_key == key and rec_source == source_tag)

        if should_replace:
            if rec_value:
                old_values.append(rec_value)
            continue
        new_records.append(rec)

    lines = env_content.splitlines()
    replaced_lines: List[str] = []
    found_key = False
    for line in lines:
        stripped = line.strip()
        if stripped.startswith("#") or "=" not in line:
            replaced_lines.append(line)
            continue
        left, raw_v = line.split("=", 1)
        if left.strip() != key:
            replaced_lines.append(line)
            continue
        found_key = True
        quote_style = _detect_quote_style(raw_v)
        current = _strip_quotes(raw_v)
        merged = _merge_regex_values(current, new_value, old_values)
        replaced_lines.append(f"{left}={_format_env_value(merged, quote_style)}")

    if not found_key:
        if replaced_lines and replaced_lines[-1].strip() != "":
            replaced_lines.append("")
        replaced_lines.append(f'{key}="{new_value}"')

    new_records.append(
        {
            "env_path": env_path,
            "key": key,
            "source": source_tag,
            "value": new_value,
            "updated_at": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }
    )
    state["records"] = new_records
    _save_state(state_file, state)

    return "\n".join(replaced_lines) + "\n"


def update_env_content(env_content: str, key: str, value: str) -> str:
    lines = env_content.splitlines()
    updated = False
    new_lines: List[str] = []

    for line in lines:
        stripped = line.strip()
        if stripped.startswith("#") or "=" not in line:
            new_lines.append(line)
            continue

        left, raw_v = line.split("=", 1)
        if left.strip() == key:
            quote_style = _detect_quote_style(raw_v)
            new_lines.append(f"{left}={_format_env_value(value, quote_style)}")
            updated = True
        else:
            new_lines.append(line)

    if not updated:
        if new_lines and new_lines[-1].strip() != "":
            new_lines.append("")
        new_lines.append(f'{key}="{value}"')

    return "\n".join(new_lines) + "\n"


def _strip_quotes(v: str) -> str:
    v = (v or '').strip()
    if len(v) >= 2 and ((v[0] == '"' and v[-1] == '"') or (v[0] == "'" and v[-1] == "'")):
        return v[1:-1]
    return v


def _detect_quote_style(v: str) -> str:
    s = (v or '').strip()
    if len(s) >= 2 and s[0] == '"' and s[-1] == '"':
        return 'double'
    if len(s) >= 2 and s[0] == "'" and s[-1] == "'":
        return 'single'
    return 'bare'


def _format_env_value(value: str, style: str) -> str:
    return _drama_env_utils.format_env_value(value, style)


def _default_tv_filters() -> Dict[str, Any]:
    return {
        "global": {"whitelist": [], "blacklist": []},
        "drama": {"whitelist": []},
        "channels": {},
    }


def _load_tv_filters(path: str) -> Dict[str, Any]:
    if not path:
        return _default_tv_filters()
    if not os.path.exists(path):
        return _default_tv_filters()
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return _default_tv_filters()
    except Exception:
        return _default_tv_filters()

    if "global" not in data or not isinstance(data.get("global"), dict):
        data["global"] = {"whitelist": [], "blacklist": []}
    if "drama" not in data or not isinstance(data.get("drama"), dict):
        data["drama"] = {"whitelist": []}
    if "channels" not in data or not isinstance(data.get("channels"), dict):
        data["channels"] = {}
    return data


def _save_tv_filters(path: str, data: Dict[str, Any]) -> None:
    if not path:
        return
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


# ---------------------------------------------------------------------------
# 追剧总名单（drama_library.json）落点
# ---------------------------------------------------------------------------

def _load_drama_library_tmdb_cache(path: str) -> Dict[str, Any]:
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _save_drama_library_tmdb_cache(path: str, cache: Dict[str, Any]) -> None:
    try:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            json.dump(cache, f, ensure_ascii=False, indent=2)
    except Exception:
        pass


def _collect_library_titles(path: str, *, include_finished: bool = False) -> List[str]:
    """总名单当前标题列表（按添加顺序）。"""
    if drama_library is None or not path or not os.path.exists(path):
        return []
    data = drama_library.load_library(path)
    titles: List[str] = []
    seen: Set[str] = set()
    items = data.get("items") if include_finished else drama_library.active_items(data)
    for item in items or []:
        title = str(item.get("title") or "").strip()
        norm = _normalize_title_for_match(title)
        if title and norm and norm not in seen:
            seen.add(norm)
            titles.append(title)
    return titles


def _collect_library_title_norms(path: str) -> Set[str]:
    return {
        norm
        for norm in (_normalize_title_for_match(t) for t in _collect_library_titles(path))
        if norm
    }


def _collect_library_tmdbid_hints(path: str) -> Dict[str, Dict[str, Any]]:
    """总名单条目的身份提示（含别名）→ 归一化标题到 {tmdbid, media_type, year}。

    MP 同步时优先使用名单身份而不是裸标题搜索：清单条目多为待播续集/翻拍，
    按标题解析会撞到同名老剧（如清单「好一个乖乖女(2026){tmdb-338103}」被
    订成 2025 老版）。tmdbid 缺失（pending）的条目只带 year：同名不同年的
    条目（豆瓣榜《双喜》2025 vs 老片 2010）靠年份加权选对版本。
    只收 active 条目。
    """
    if drama_library is None or not path or not os.path.exists(path):
        return {}
    data = drama_library.load_library(path)
    hints: Dict[str, Dict[str, Any]] = {}
    for item in drama_library.active_items(data) or []:
        if not isinstance(item, dict):
            continue
        try:
            tmdbid = int(item.get("tmdbid") or 0)
        except Exception:
            tmdbid = 0
        year = str(item.get("year") or "").strip()
        if not year:
            date = _parse_iso_date(str(item.get("first_air_date") or ""))
            if isinstance(date, datetime.date):
                year = str(date.year)
        if tmdbid <= 0 and not year:
            continue
        media_type = str(item.get("media_type") or "").strip().lower()
        if media_type not in ("movie", "tv"):
            media_type = "movie" if str(item.get("category") or "").strip() == "movie" else "tv"
        hint = {"tmdbid": tmdbid, "media_type": "电影" if media_type == "movie" else "电视剧",
                "year": year}
        # 让名单的身份解析负责重试，避免同步时按标题复用同名库存、订阅或剧集。
        if (not tmdbid and media_type == "movie" and "mp_ranking_movie" in (item.get("sources") or [])
                and item.get("status") == drama_library.STATUS_PENDING):
            hint["pending"] = True
        for term in [item.get("title")] + list(item.get("aliases") or []):
            norm = _normalize_title_for_match(term)
            if norm and norm not in hints:
                hints[norm] = hint
    return hints


def _collect_library_source_norms(path: str, source_tags: Sequence[str]) -> Set[str]:
    """总名单中带有任一指定来源标签的条目（含别名）归一化集合。"""
    if drama_library is None or not path or not os.path.exists(path):
        return set()
    wanted = {str(s or "").strip() for s in (source_tags or []) if str(s or "").strip()}
    if not wanted:
        return set()
    data = drama_library.load_library(path)
    norms: Set[str] = set()
    for item in data.get("items") or []:
        if not isinstance(item, dict):
            continue
        srcs = {str(s or "").strip() for s in (item.get("sources") or [])}
        if not (srcs & wanted):
            continue
        for term in [item.get("title")] + list(item.get("aliases") or []):
            norm = _normalize_title_for_match(term)
            if norm:
                norms.add(norm)
    return norms


def _meta_reference_year(meta: Optional[Dict[str, Any]]) -> Optional[int]:
    """从来源 meta 提取参考年份：优先显式 year，其次 first_air_date 的年份部分。
    同名不同年的条目（如豆瓣榜《双喜》2025 vs 老片 2010）靠它加权选对版本。"""
    if not isinstance(meta, dict):
        return None
    raw = str(meta.get("year") or "").strip()
    if raw.isdigit():
        return int(raw)
    date = _parse_iso_date(str(meta.get("first_air_date") or ""))
    if isinstance(date, datetime.date):
        return date.year
    return None


def _identity_year_conflicts(item: Optional[Dict[str, Any]], meta: Optional[Dict[str, Any]], year_tolerance: int) -> bool:
    """存量条目年份与来源 meta 参考年份冲突（超容差）→ 同名撞了老片/第一部，
    需要重解析身份（如 活色生香 1997 vs 清单 2026、潜伏 2011 vs 榜单 潜伏6 2026）。
    任一侧年份缺失都无法证明冲突，保守不动。"""
    if not isinstance(item, dict):
        return False
    ref = _meta_reference_year(meta)
    if not ref:
        return False
    item_year = str(item.get("year") or "").strip()
    if not item_year.isdigit():
        return False
    try:
        tol = max(0, int(year_tolerance or 0))
    except Exception:
        tol = 0
    return abs(int(item_year) - ref) > tol


def _resolve_library_identity(
    title: str,
    category: str,
    *,
    tmdb_api_key: str,
    tmdb_language: str,
    tmdb_region: str,
    tmdb_timeout: int,
    tmdb_year_tolerance: int,
    tmdb_min_score: int,
    identity_cache: Dict[str, Any],
    reference_year: Optional[int] = None,
) -> Tuple[Optional[Dict[str, Any]], str]:
    """按分类解析 TMDB 身份，带 drama_library_tmdb_cache.json 缓存。
    reference_year（来源榜单/清单提供的年份）参与同名消歧，且计入缓存键：
    同一标题不同年份是两个解析问题，也避免沿用无年份时代的错误缓存。"""
    if drama_library is None:
        return None, "drama_library_unavailable"
    media_type = drama_library.media_type_for_category(category)
    try:
        ref_year_key = int(reference_year or 0)
    except Exception:
        ref_year_key = 0
    cache_key = f"{media_type}|{title}|{ref_year_key}"
    cached = identity_cache.get(cache_key)
    if isinstance(cached, dict) and "resolved" in cached:
        resolved_cached = cached.get("resolved")
        if resolved_cached:
            # 旧版把 year_far 也记作成功。年份不符时立即重查，不能沿用旧 ID。
            if media_type != drama_library.MEDIA_TYPE_MOVIE or _movie_year_matches(
                    resolved_cached, ref_year_key, tmdb_year_tolerance):
                return resolved_cached, f"cache:{cached.get('reason', '')}"
        else:
            # 失败结果只缓存 24h，旧格式缓存没有 ts 时立即重试。
            try:
                cached_ts = float(cached.get("ts") or 0)
            except Exception:
                cached_ts = 0.0
            if cached_ts > 0 and (time.time() - cached_ts) < 24 * 3600:
                return None, f"cache:{cached.get('reason', '')}"

    if not str(tmdb_api_key or "").strip():
        return None, "tmdb_disabled"

    resolver = (
        _resolve_tmdb_movie_identity_for_sync
        if media_type == drama_library.MEDIA_TYPE_MOVIE
        else _resolve_tmdb_tv_identity_for_sync
    )
    resolved, reason = resolver(
        title,
        api_key=tmdb_api_key,
        language=tmdb_language,
        region=tmdb_region,
        timeout=tmdb_timeout,
        year_tolerance=tmdb_year_tolerance,
        min_confidence_score=tmdb_min_score,
        reference_year=reference_year,
    )
    identity_cache[cache_key] = {"resolved": resolved, "reason": reason, "ts": time.time()}
    return resolved, reason


def _update_drama_library_from_sources(
    library_path: str,
    write_titles: Sequence[str],
    source_title_map: Dict[str, Sequence[str]],
    managed_sources: Sequence[str],
    *,
    dry_run: bool,
    tmdb_api_key: str = "",
    tmdb_language: str = "zh-CN",
    tmdb_region: str = "CN",
    tmdb_timeout: int = 8,
    tmdb_year_tolerance: int = 2,
    movie_year_tolerance: Optional[int] = None,
    tmdb_min_score: int = TMDB_MIN_CONFIDENCE_SCORE,
    finished_map: Optional[Dict[str, str]] = None,
    item_meta: Optional[Dict[str, Dict[str, Any]]] = None,
    calendar_categories: str = "",
    calendar_regions: str = "",
    calendar_air_statuses: str = "",
) -> Dict[str, Any]:
    """把本次抓取结果 upsert 进总名单。

    语义：来源范围内替换 —— managed_sources 里的来源，本次没抓到的条目
    摘掉该来源标签；不再有任何来源的条目从名单移除。新条目自动补 tmdbid。
    finished_map（标题 -> 完结日期 ISO）里的条目落库时标记 status=finished，
    海报墙据此展示「完结保留 N 天」角标。
    item_meta（标题 -> 元数据）里的条目落库时写入 region/first_air_date/
    last_air_date/air_status 字段（MP 榜单等富来源），并直接用 meta 里的
    tmdb_id 补身份，省一次 TMDB 解析。meta 带 from_list=True 的（自定义源
    「TMDB 命名格式」清单条目）落库时写入 item["from_list"]，app 侧自动
    完结清理据此跳过；不在本轮 meta 里的条目会清掉历史 from_list 标记。
    calendar_categories/regions/air_statuses：自定义源（博客源）入库过滤白名单
    （逗号分隔，空=该维度不过滤）。不符合的条目直接砍掉不入库。
    """
    summary: Dict[str, Any] = {"added": [], "removed": [], "updated": 0, "pending": []}
    if movie_year_tolerance is None:
        movie_year_tolerance = tmdb_year_tolerance
    if drama_library is None:
        summary["error"] = "drama_library 模块不可用"
        return summary

    # 自定义源过滤白名单
    _cal_cat = {c.strip() for c in str(calendar_categories or "").split(",") if c.strip()}
    _cal_region = {r.strip() for r in str(calendar_regions or "").split(",") if r.strip()}
    _cal_status = {s.strip() for s in str(calendar_air_statuses or "").split(",") if s.strip()}

    def _calendar_filter_passes(sources, category, resolved) -> bool:
        """自定义源条目是否通过入库过滤（非 calendar 源恒 True）。"""
        srcs = [str(s or "").strip() for s in (sources or [])]
        if "calendar" not in srcs:
            return True
        if _cal_cat and category not in _cal_cat:
            return False
        res = resolved if isinstance(resolved, dict) else {}
        if _cal_region:
            r = str(res.get("region") or "").strip()
            item_regions = {x for x in r.split("|") if x}
            if not (item_regions & _cal_region):
                return False
        if _cal_status:
            s = str(res.get("air_status") or "").strip()
            if s not in _cal_status:
                return False
        return True

    data = drama_library.load_library(library_path)
    # 元数据表（归一化标题 -> meta），落库时写入字段
    meta_by_norm: Dict[str, Dict[str, Any]] = {}
    for _mt, _mv in (item_meta or {}).items():
        _n = _normalize_title_for_match(_mt)
        if _n and isinstance(_mv, dict):
            meta_by_norm[_n] = _mv
    # 完结检出表（归一化标题 -> 完结日期 ISO），命中即标 finished 不再复活 ongoing
    finished_norms: Dict[str, str] = {}
    for _t, _d in (finished_map or {}).items():
        _norm = _normalize_title_for_match(_t)
        if _norm and _d:
            finished_norms[_norm] = str(_d)

    def _finished_date_for(item_title: Any, item_aliases: Any = None) -> str:
        norm = _normalize_title_for_match(item_title)
        if norm in finished_norms:
            return finished_norms[norm]
        for alias in (item_aliases or []):
            anorm = _normalize_title_for_match(alias)
            if anorm in finished_norms:
                return finished_norms[anorm]
        return ""

    def _apply_item_meta(item: Dict[str, Any], title: Any) -> None:
        """把 MP 榜单等富来源的元数据写进条目：tmdb_id 直接补身份，字段写 region/首播/完结/在播状态；
        豆瓣榜条目还带海报 URL 和英文/港台译名（海报直接展示、译名进 aliases 提高 TMDB/Emby 命中）。"""
        if not isinstance(item, dict):
            # upsert 对黑名单等场景返回 None：防御性跳过，不让 None.get 炸掉整轮
            return
        mv = meta_by_norm.get(_normalize_title_for_match(title))
        if not mv:
            # 本轮元数据通道没有该标题 → 不是清单条目；清掉历史 from_list 标记，
            # 避免条目被移出清单后仍永久豁免自动完结清理。
            item.pop("from_list", None)
            return
        if mv.get("from_list"):
            item["from_list"] = True
        else:
            item.pop("from_list", None)
        if not item.get("tmdbid") and mv.get("tmdb_id"):
            try:
                item["tmdbid"] = int(mv["tmdb_id"])
            except Exception:
                pass
            else:
                if item.get("status") == drama_library.STATUS_PENDING:
                    item["status"] = drama_library.STATUS_ONGOING
        if (mv.get("category") == "movie" and item.get("media_type") == "movie"
                and "mp_ranking_movie" in (item.get("sources") or [])
                and "manual" not in item["sources"] and not mv.get("from_list")):
            ref_year = _meta_reference_year(mv)
            if ref_year and not mv.get("tmdb_id") and (
                    not item.get("tmdbid") or _identity_year_conflicts(item, mv, movie_year_tolerance)):
                # 历史误配不能在重查失败时继续作为权威 ID 下发。
                item.update(tmdbid=None, year=str(ref_year), status=drama_library.STATUS_PENDING)
        for field in ("region", "first_air_date", "last_air_date", "air_status"):
            val = mv.get(field)
            if val not in (None, ""):
                item[field] = val
        poster = str(mv.get("poster") or "").strip()
        if poster and not item.get("poster"):
            item["poster"] = poster
        title_norm = drama_library.normalize_title(item.get("title"))
        for alias in (mv.get("aliases") or []):
            if not alias or alias in (item.get("aliases") or []):
                continue
            if drama_library.normalize_title(alias) == title_norm:
                continue
            item.setdefault("aliases", []).append(alias)
    # 身份缓存跟随总名单所在目录，避免测试/多环境互相污染
    identity_cache_path = os.path.join(
        os.path.dirname(os.path.abspath(library_path)) or ".",
        "drama_library_tmdb_cache.json",
    )

    # 标题 -> 来源（以 source_title_map 为准）
    title_sources: Dict[str, List[str]] = {}
    for src, titles in (source_title_map or {}).items():
        tag = str(src or "").strip() or "manual"
        for t in titles or []:
            norm = _normalize_title_for_match(t)
            if not norm:
                continue
            bucket = title_sources.setdefault(norm, [])
            if tag not in bucket:
                bucket.append(tag)

    write_norms: Set[str] = set()
    write_display: Dict[str, str] = {}
    for t in write_titles or []:
        norm = _normalize_title_for_match(t)
        if norm:
            write_norms.add(norm)
            write_display.setdefault(norm, str(t).strip())

    managed = {str(s or "").strip() for s in (managed_sources or []) if str(s or "").strip()}

    def _item_in_write_set(item: Dict[str, Any]) -> bool:
        if _normalize_title_for_match(item.get("title")) in write_norms:
            return True
        return any(_normalize_title_for_match(a) in write_norms for a in (item.get("aliases") or []))

    # 1) 摘掉「受管来源且本次未出现」的来源标签；已废弃来源（猫眼/豆瓣直抓）无条件摘除
    kept_items: List[Dict[str, Any]] = []
    for item in data.get("items") or []:
        if not isinstance(item, dict):
            continue
        srcs = [str(s or "").strip() for s in (item.get("sources") or []) if str(s or "").strip()]
        hit_managed = [s for s in srcs if s in managed]
        hit_deprecated = [s for s in srcs if s in DEPRECATED_SOURCE_TAGS]
        if (hit_managed or hit_deprecated) and not _item_in_write_set(item):
            remaining = [s for s in srcs if s not in managed and s not in DEPRECATED_SOURCE_TAGS]
            if remaining:
                item["sources"] = remaining
                kept_items.append(item)
            else:
                summary["removed"].append(str(item.get("title") or ""))
        else:
            kept_items.append(item)
    data["items"] = kept_items

    # 2) upsert 本次写入的剧名
    identity_cache = _load_drama_library_tmdb_cache(identity_cache_path)
    identity_cache_dirty = False
    _write_order = {norm: idx for idx, norm in enumerate(write_display.keys())}
    ordered_norms = sorted(write_norms, key=lambda n: _write_order.get(n, 0))

    # 2a) 先串行处理已存在条目，收集需要 TMDB 解析的新标题
    tmdb_enabled = bool(str(tmdb_api_key or "").strip())
    pending_new: List[Dict[str, Any]] = []
    for norm in ordered_norms:
        title = write_display[norm]
        # title_sources 里没有的标题是「保留条目」（追加模式下其它来源的旧条目），
        # 不能打上本次受管来源的标签。
        sources = title_sources.get(norm)
        # item_meta 显式带 category 时优先（TMDB 命名清单：电影不能被 calendar 来源标成剧）
        _meta_category = str((meta_by_norm.get(norm) or {}).get("category") or "").strip()
        if _meta_category in getattr(drama_library, "VALID_CATEGORIES", ()):
            category = _meta_category
        else:
            category = drama_library.category_for_sources(sources or sorted(managed))
        existing = drama_library.find_item_by_title(data, title)
        if existing is not None:
            _apply_item_meta(existing, title)
            # 来源收敛：存量条目上已废弃来源（猫眼/豆瓣直抓）的旧标签摘掉，再写本次的新来源标签
            if existing.get("sources"):
                existing["sources"] = [s for s in existing["sources"] if s not in DEPRECATED_SOURCE_TAGS]
            for s in (sources or []):
                drama_library.upsert_item(data, existing["title"], tmdbid=existing.get("tmdbid"),
                                          category=existing.get("category"), source=s)
            if existing.get("status") == drama_library.STATUS_FINISHED:
                if not _finished_date_for(existing.get("title"), existing.get("aliases")):
                    # 本次完结检查未命中（如复播/续订），才复活为 ongoing
                    existing["status"] = drama_library.STATUS_ONGOING
                    existing["finished_at"] = None
            summary["updated"] += 1
            # 历史解析失败/未解析的存量条目（tmdbid 缺失）随本轮重试身份解析，
            # 否则一次失败（如全角字符漏判）会让条目永远拿不到海报/身份。
            # 另有「同名撞老片」自愈：条目年份与来源 meta 参考年份冲突超容差
            # （如 活色生香 1997 vs 2026、潜伏 2011 vs 潜伏6 2026），带年份重解析
            # 纠正身份；finished 条目也允许走这条（只改身份字段，不动完结状态）。
            tolerance = movie_year_tolerance if existing.get("media_type") == "movie" else tmdb_year_tolerance
            _year_conflict = _identity_year_conflicts(existing, meta_by_norm.get(norm), tolerance)
            if (existing.get("media_type") == "movie" and "manual" in (existing.get("sources") or [])
                    and "mp_ranking_movie" in (sources or [])):
                _year_conflict = False
            if tmdb_enabled and (
                (not existing.get("tmdbid") and existing.get("status") != drama_library.STATUS_FINISHED)
                or _year_conflict
            ):
                pending_new.append({
                    "title": title,
                    "category": existing.get("category") or category,
                    "sources": sources,
                    "existing_title": existing.get("title") or title,
                    "fix_conflict": _year_conflict,
                    "ranking_year": (_meta_reference_year(existing) if existing.get("media_type") == "movie"
                                     and "mp_ranking_movie" in (existing.get("sources") or []) else None),
                })
            continue
        pending_new.append({"title": title, "category": category, "sources": sources})

    # 2b) 新条目的 TMDB 身份解析并发执行（从零部署时几百部串行要十几分钟）
    resolutions: Dict[int, Tuple[Optional[Dict[str, Any]], str]] = {}
    if pending_new:
        workers = min(6, len(pending_new)) if tmdb_enabled else 1

        def _resolve_one(idx_entry):
            idx, entry = idx_entry
            try:
                # MP 榜单等富来源的 meta 已带 tmdb_id，直接用，省一次 TMDB 解析
                mv = meta_by_norm.get(_normalize_title_for_match(entry["title"]))
                if mv and mv.get("tmdb_id"):
                    return idx, ({"tmdbid": mv["tmdb_id"], "name": entry["title"], "year": ""}, "mp_meta")
                return idx, _resolve_library_identity(
                    entry["title"],
                    entry["category"],
                    tmdb_api_key=tmdb_api_key,
                    tmdb_language=tmdb_language,
                    tmdb_region=tmdb_region,
                    tmdb_timeout=tmdb_timeout,
                    tmdb_year_tolerance=(movie_year_tolerance if entry["category"] == "movie" else tmdb_year_tolerance),
                    tmdb_min_score=tmdb_min_score,
                    identity_cache=identity_cache,
                    reference_year=_meta_reference_year(mv) or entry.get("ranking_year"),
                )
            except Exception as exc:
                # 单个标题解析失败不能炸掉整轮写入（pool.map 会把异常抛回主线程）：
                # 记为未解析，本轮按 pending 落库，下一轮自动重试。
                print(f"[WARN] TMDB 身份解析异常: {entry['title']}: {type(exc).__name__}: {exc}")
                return idx, (None, f"tmdb_resolve_error:{type(exc).__name__}")

        if workers > 1:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                for idx, outcome in pool.map(_resolve_one, enumerate(pending_new)):
                    resolutions[idx] = outcome
        else:
            for idx, entry in enumerate(pending_new):
                resolutions[idx] = _resolve_one((idx, entry))[1]
        identity_cache_dirty = tmdb_enabled
        if identity_cache_dirty:
            _save_drama_library_tmdb_cache(identity_cache_path, identity_cache)

    # 2c) 按原顺序串行落库，保证名单顺序稳定
    for idx, entry in enumerate(pending_new):
        title = entry["title"]
        category = entry["category"]
        sources = entry["sources"]
        resolved, reason = resolutions.get(idx, (None, "unresolved"))
        new_sources = sources if sources else sorted(managed)
        existing_title = str(entry.get("existing_title") or "").strip()
        if existing_title:
            # 存量条目身份重试：原地补 tmdbid/年份/状态，标题不动，
            # 解析出的规范名补进 aliases（避免海报墙/Emby 匹配抖动）。
            target = drama_library.find_item_by_title(data, existing_title)
            if target is None:
                continue
            _apply_item_meta(target, existing_title)
            if resolved:
                target["tmdbid"] = resolved.get("tmdbid")
                if entry.get("fix_conflict") and str(resolved.get("year") or "").strip():
                    # 同名撞片纠正：新年份直接覆盖（旧年份是错误身份的产物）
                    target["year"] = str(resolved.get("year") or "")
                elif not str(target.get("year") or "").strip():
                    target["year"] = str(resolved.get("year") or "")
                if target.get("status") == drama_library.STATUS_PENDING:
                    target["status"] = drama_library.STATUS_ONGOING
                for _f in ("region", "first_air_date", "last_air_date", "air_status"):
                    _v = resolved.get(_f)
                    if _v not in (None, "") and not target.get(_f):
                        target[_f] = _v
                resolved_name = str(resolved.get("name") or "").strip()
                if resolved_name and drama_library.normalize_title(resolved_name) != drama_library.normalize_title(target.get("title")):
                    aliases = target.setdefault("aliases", [])
                    if resolved_name not in aliases:
                        aliases.append(resolved_name)
                summary.setdefault("resolved_existing", []).append(
                    f"{existing_title} -> tmdbid={resolved.get('tmdbid')}")
                print(f"[INFO] 存量条目身份补全: {existing_title} -> tmdbid={resolved.get('tmdbid')}")
            else:
                summary["pending"].append(f"{existing_title} — {reason}")
            continue
        # 自定义源入库过滤：类别/地区/在播状态白名单不命中直接砍掉（连名单都不进）
        if not _calendar_filter_passes(new_sources, category, resolved):
            summary["pending"].append(f"{title} — 自定义源过滤（类别/地区/状态不命中）")
            continue
        if resolved:
            item, _created = drama_library.upsert_item(
                data,
                resolved.get("name") or title,
                tmdbid=resolved.get("tmdbid"),
                category=category,
                year=resolved.get("year") or "",
                status=drama_library.STATUS_ONGOING,
            )
            if item is None:
                # 黑名单条目：刷新跳过，不再回名单
                summary["pending"].append(f"{title} — 黑名单已拉黑")
                continue
            _apply_item_meta(item, title)
            # resolver 里带的 TMDB 字段（地区/首播/完结/状态）一并写进条目，
            # 非 MP 榜单来源（博客源/手动）靠这里补齐，避免末尾再查一次 detail。
            for _f in ("region", "first_air_date", "last_air_date", "air_status"):
                _v = (resolved or {}).get(_f)
                if _v not in (None, "") and not item.get(_f):
                    item[_f] = _v
            if drama_library.normalize_title(title) != drama_library.normalize_title(item.get("title")):
                aliases = item.setdefault("aliases", [])
                if title not in aliases:
                    aliases.append(title)
            # 来源收敛：存量条目上已废弃来源（猫眼/豆瓣直抓）的旧标签摘掉，再写本次的新来源标签
            if item.get("sources"):
                item["sources"] = [s for s in item["sources"] if s not in DEPRECATED_SOURCE_TAGS]
            for s in new_sources:
                drama_library.upsert_item(data, item["title"], tmdbid=item.get("tmdbid"),
                                          category=category, source=s)
            summary["added"].append(f"{title} -> tmdbid={resolved.get('tmdbid')}")
        else:
            blocked = False
            for s in new_sources:
                item, _ = drama_library.upsert_item(data, title, category=category, source=s,
                                                    status=drama_library.STATUS_PENDING)
                if item is None:
                    # 黑名单条目：upsert 拒绝入库返回 None，跳过且不再回名单
                    summary["pending"].append(f"{title} — 黑名单已拉黑")
                    blocked = True
                    break
                _apply_item_meta(item, title)
            if blocked:
                continue
            summary["added"].append(title)
            summary["pending"].append(f"{title} — {reason}")

    # 2d) 分类纠偏：纯受管来源的条目按最新来源集合重算分类。
    # 猫眼电影榜误收剧集时条目会被错标成 movie，来源集合更新后这里自动纠正。
    # item_meta 显式带 category 的条目（TMDB 命名清单）不参与：清单里的电影
    # 来源集合含 calendar（默认 tv），按来源纠偏会把电影纠成剧。
    for item in data.get("items") or []:
        if not isinstance(item, dict):
            continue
        item_sources = [s for s in (item.get("sources") or []) if str(s or "").strip()]
        if not item_sources or "manual" in item_sources:
            continue
        _item_norm = _normalize_title_for_match(item.get("title"))
        _item_meta = meta_by_norm.get(_item_norm) if _item_norm else None
        if isinstance(_item_meta, dict) and str(_item_meta.get("category") or "").strip():
            continue
        corrected = drama_library.category_for_sources(item_sources)
        if corrected != item.get("category"):
            print(f"[INFO] 分类纠偏: {item.get('title')} {item.get('category')} -> {corrected} sources={item_sources}")
            item["category"] = corrected
            item["media_type"] = drama_library.media_type_for_category(corrected)

    # 2e) 完结标记：本次检出完结的条目（含新入库与已存在）统一落 finished_at，
    # 海报墙「完结保留 N 天」角标依赖这两个字段；到期条目已在来源侧剔除不进名单。
    # 电影条目不参与：完结映射只来自剧集 TMDB 检测，片名撞剧集也不许沾。
    if finished_norms:
        marked = 0
        for item in data.get("items") or []:
            if not isinstance(item, dict):
                continue
            if (item.get("media_type") or ("movie" if item.get("category") == "movie" else "tv")) == "movie":
                continue
            fin_date = _finished_date_for(item.get("title"), item.get("aliases"))
            if fin_date:
                item["status"] = drama_library.STATUS_FINISHED
                item["finished_at"] = f"{fin_date} 00:00:00"
                marked += 1
        if marked:
            summary["marked_finished"] = marked
            print(f"[INFO] 完结标记: {marked} 条目标记 status=finished（海报墙展示保留天数）")

    # 存量条目字段补齐：有 tmdbid 但缺 region/air_status 的（博客源/手动/MP 订阅等
    # 非 MP 榜单来源），按 tmdbid 调 TMDB detail 补字段。detail 结果进 identity_cache，
    # 每部只查一次。
    if tmdb_enabled:
        enrich_targets: List[Dict[str, Any]] = []
        for _item in (data.get("items") or []):
            if not isinstance(_item, dict):
                continue
            if _item.get("region") or _item.get("air_status"):
                continue
            if not _item.get("tmdbid"):
                continue
            enrich_targets.append(_item)
        if enrich_targets:
            def _enrich_one(_item: Dict[str, Any]) -> int:
                try:
                    _tid = _item.get("tmdbid")
                    _mt = _item.get("media_type") or ("movie" if _item.get("category") == "movie" else "tv")
                    _ck = f"detail|{_mt}|{_tid}"
                    _fields = identity_cache.get(_ck)
                    if not isinstance(_fields, dict):
                        _fields = _tmdb_enrich_fields(
                            _tid, _mt, tmdb_api_key, tmdb_language, tmdb_timeout)
                        identity_cache[_ck] = _fields
                    if isinstance(_fields, dict):
                        _hit = False
                        for _f, _v in _fields.items():
                            if _v not in (None, "") and not _item.get(_f):
                                _item[_f] = _v
                                _hit = True
                        return 1 if _hit else 0
                    return 0
                except Exception as exc:
                    # 字段补齐是尽力而为，单条异常不能炸掉整轮写入
                    print(f"[WARN] TMDB 字段补齐异常: {_item.get('title')}: {type(exc).__name__}: {exc}")
                    return 0

            _enriched = 0
            if len(enrich_targets) > 1:
                with ThreadPoolExecutor(max_workers=min(6, len(enrich_targets))) as _pool:
                    _enriched = sum(_pool.map(_enrich_one, enrich_targets))
            else:
                _enriched = _enrich_one(enrich_targets[0])
            identity_cache_dirty = True
            if _enriched:
                print(f"[INFO] TMDB 字段补齐: {_enriched} 条存量条目补上地区/首播/完结/状态")
            try:
                _save_drama_library_tmdb_cache(identity_cache_path, identity_cache)
            except Exception:
                pass

    # TMDB 短剧剔除：对非手动、非电影/动漫/综艺且被 TMDB 时长/简介判定为短剧的条目直接踢出名单
    _sd_removed: List[str] = []
    _sd_kept: List[Dict[str, Any]] = []
    for _item in (data.get("items") or []):
        if not isinstance(_item, dict):
            continue
        _reason = str(_item.get("short_drama_reason") or "").strip()
        _srcs = [str(s or "").strip() for s in (_item.get("sources") or []) if str(s or "").strip()]
        _cat = str(_item.get("category") or "tv").strip().lower()
        if _reason and "manual" not in _srcs and _cat == "tv":
            _sd_removed.append(f"{_item.get('title')}（{_reason}）")
            continue
        _sd_kept.append(_item)
    if _sd_removed:
        data["items"] = _sd_kept
        summary.setdefault("removed_short_drama", []).extend(_sd_removed)
        print(f"[INFO] TMDB 短剧剔除: {len(_sd_removed)} 条 — {', '.join(_sd_removed[:10])}")

    if not dry_run:
        drama_library.save_library(data, library_path)
    summary["total"] = len(data.get("items") or [])
    return summary



def _make_backup_if_needed(env_path: str) -> str:
    ts = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    backup_path = f"{env_path}.bak_{ts}"
    shutil.copy2(env_path, backup_path)
    return backup_path


def _extract_env_key_from_line(line: str) -> Optional[str]:
    stripped = (line or "").strip()
    if not stripped or stripped.startswith("#"):
        return None
    if "=" not in stripped:
        return None

    left = stripped.split("=", 1)[0].strip()
    if left.startswith("export "):
        left = left[len("export "):].strip()
    if not left:
        return None
    return left


def _collect_non_target_env_keys(env_content: str, target_key: str) -> Set[str]:
    keys: Set[str] = set()
    for line in (env_content or "").splitlines():
        k = _extract_env_key_from_line(line)
        if not k:
            continue
        if k == target_key:
            continue
        keys.add(k)
    return keys


def _sync_moviepilot_whitelist_from_args(
    titles: Sequence[str],
    args,
    tmdbid_hints: Optional[Dict[str, Dict[str, Any]]] = None,
) -> dict:
    return _sync_moviepilot_subscriptions(
        titles, enabled=True, base_url=(args.moviepilot_url or "").strip(),
        api_token=(args.moviepilot_token or "").strip(),
        timeout=int(args.moviepilot_timeout or 15),
        tmdb_api_key=(args.tmdb_api_key or "").strip(),
        tmdb_language=(args.tmdb_language or "zh-CN").strip() or "zh-CN",
        tmdb_region=(args.tmdb_region or "CN").strip() or "CN",
        tmdb_timeout=8, tmdb_year_tolerance=int(args.tmdb_year_tolerance or 2),
        tmdb_min_score=int(args.tmdb_min_score or TMDB_MIN_CONFIDENCE_SCORE),
        all_seasons=True, emby_base_url=args.emby_url or "",
        emby_api_key=args.emby_api_key or "", emby_user_id=args.emby_user_id or "",
        emby_library_ids=args.emby_library_ids or "",
        emby_path_prefixes=getattr(args, "emby_path_prefixes", "") or "",
        tmdbid_hints=tmdbid_hints,
    )


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="抓取追剧日历/票房影片并更新一个或多个 .env 的正则变量")
    parser.add_argument(
        "--source",
        action="append",
        default=[],
        help="数据源：支持重复传参或逗号分隔，如 --source calendar --source maoyan 或 --source calendar,maoyan；all 表示全部合并",
    )
    parser.add_argument("--home-url", default=HOME_URL, help="博客首页 URL")
    parser.add_argument("--post-url", default="", help="指定文章 URL，每行一个（不传则抓取首页所有追剧日历文章）")
    parser.add_argument("--calendar-whitelist-keywords", default="", help="追剧日历白名单关键词，逗号或换行分隔")
    parser.add_argument("--calendar-blacklist-keywords", default="", help="追剧日历黑名单关键词，逗号或换行分隔")
    parser.add_argument("--calendar-categories", default="", help="自定义源类别白名单（逗号分隔 movie/tv/animation/variety，空=全部）")
    parser.add_argument("--calendar-regions", default="", help="自定义源地区白名单（逗号分隔 大陆/港台/日韩/欧美/其他，空=全部）")
    parser.add_argument("--calendar-air-statuses", default="", help="自定义源在播状态白名单（逗号分隔 airing/upcoming/ended/unknown，空=全部）")
    parser.add_argument("--maoyan-url", default=MAOYAN_BOX_OFFICE_URL, help="猫眼票房 URL")
    parser.add_argument("--maoyan-top-n", type=int, default=0, help="猫眼票房仅提取前N名，0表示不限制")
    parser.add_argument("--maoyan-flaresolverr-url", default="", help="FlareSolverr 服务地址（如 http://127.0.0.1:8191），用于渲染猫眼大屏票房页；留空则只用旧票房页解析")
    parser.add_argument("--maoyan-dashboard-url", default=MAOYAN_DASHBOARD_MOVIE_URL, help="猫眼电影票房大屏页 URL（FlareSolverr 渲染目标）")
    parser.add_argument("--include-maoyan-web-heat", action="store_true", help="猫眼来源时同时抓取网播热度榜")
    parser.add_argument("--maoyan-web-heat-url", default=MAOYAN_WEB_HEAT_URL, help="猫眼网播热度 URL")
    parser.add_argument("--maoyan-web-heat-top-n", type=int, default=0, help="猫眼网播热度仅提取前N名，0表示不限制")
    parser.add_argument("--maoyan-web-movie-url", default=MAOYAN_WEB_MOVIE_URL, help="猫眼网播热度-网络电影 URL")
    parser.add_argument("--maoyan-web-movie-top-n", type=int, default=0, help="猫眼网播热度-网络电影仅提取前N名，0表示不限制")
    parser.add_argument("--maoyan-web-movie-whitelist-keywords", default="", help="猫眼网播-网络电影白名单关键词，逗号或换行分隔")
    parser.add_argument("--maoyan-web-movie-blacklist-keywords", default="", help="猫眼网播-网络电影黑名单关键词，逗号或换行分隔")
    parser.add_argument("--remove-web-movie-after-days", type=int, default=-1, help="仅猫眼网播-网络电影生效：上线超过多少天后移除；-1表示不移除，默认-1")
    parser.add_argument("--maoyan-whitelist-keywords", default="", help="猫眼来源白名单关键词，逗号或换行分隔")
    parser.add_argument("--maoyan-blacklist-keywords", default="", help="猫眼来源黑名单关键词，逗号或换行分隔")
    parser.add_argument("--douban-url", default=DOUBAN_AMERICAN_TV_URL, help="豆瓣热播美剧 URL")
    parser.add_argument("--douban-top-n", type=int, default=0, help=f"豆瓣热播美剧仅提取前N名，0表示默认抓取首批{DOUBAN_DEFAULT_TOP_N}条")
    parser.add_argument("--douban-asia-top-n", type=int, default=None, help="豆瓣日韩剧仅提取前N名，默认跟随 douban-top-n")
    parser.add_argument("--douban-domestic-top-n", type=int, default=None, help="豆瓣国产剧仅提取前N名，默认跟随 douban-top-n")
    parser.add_argument("--douban-variety-top-n", type=int, default=None, help="豆瓣综艺仅提取前N名，默认跟随 douban-top-n")
    parser.add_argument("--douban-animation-top-n", type=int, default=None, help="豆瓣动漫仅提取前N名，默认跟随 douban-top-n")
    parser.add_argument("--douban-whitelist-keywords", default="", help="豆瓣美剧白名单关键词，逗号或换行分隔")
    parser.add_argument("--douban-blacklist-keywords", default="", help="豆瓣美剧黑名单关键词，逗号或换行分隔")
    parser.add_argument("--douban-asia-whitelist-keywords", default="", help="豆瓣日韩剧白名单关键词，逗号或换行分隔")
    parser.add_argument("--douban-asia-blacklist-keywords", default="", help="豆瓣日韩剧黑名单关键词，逗号或换行分隔")
    parser.add_argument("--douban-domestic-whitelist-keywords", default="", help="豆瓣国产剧白名单关键词，逗号或换行分隔")
    parser.add_argument("--douban-domestic-blacklist-keywords", default="", help="豆瓣国产剧黑名单关键词，逗号或换行分隔")
    parser.add_argument("--douban-variety-whitelist-keywords", default="", help="豆瓣综艺白名单关键词，逗号或换行分隔")
    parser.add_argument("--douban-variety-blacklist-keywords", default="", help="豆瓣综艺黑名单关键词，逗号或换行分隔")
    parser.add_argument("--douban-animation-whitelist-keywords", default="", help="豆瓣动漫白名单关键词，逗号或换行分隔")
    parser.add_argument("--douban-animation-blacklist-keywords", default="", help="豆瓣动漫黑名单关键词，逗号或换行分隔")
    parser.add_argument("--remove-movie-premiere-after-days", type=int, default=365, help="仅猫眼来源生效：电影首映超过多少天后移除；-1表示不移除，默认365")
    parser.add_argument("--remove-finished-after-days", type=int, default=-1, help="仅对追剧日历生效：完结多少天后从结果中移除；-1表示不移除")
    parser.add_argument("--stale-finished-days", type=int, default=14, help="TMDB 状态未完结但末集播出超 N 天且无下一集排期时视为完结（TMDB 常把已完结剧挂成 Returning Series）；0=关闭，默认 14")
    parser.add_argument("--finish-keywords", default=",".join(FINISH_KEYWORDS), help="用于判定完结的关键词，逗号分隔（默认：完结,收官,大结局）")
    parser.add_argument("--finish-exclude-keywords", default=",".join(FINISH_EXCLUDE_KEYWORDS), help="完结判定排除词（命中则不视为完结），逗号分隔")
    parser.add_argument("--finish-detect-mode", default="hybrid", choices=["keyword", "tmdb", "hybrid"], help="完结判定方式：keyword(仅关键词) / tmdb(仅TMDB) / hybrid(关键词+TMDB)")
    parser.add_argument("--tmdb-api-key", default="", help="TMDB API Key（不传则尝试读取环境变量 TMDB_API_KEY）")
    parser.add_argument("--tmdb-language", default="zh-CN", help="TMDB 查询语言，默认 zh-CN")
    parser.add_argument("--tmdb-region", default="CN", help="TMDB 查询地区，默认 CN")
    parser.add_argument("--tmdb-timeout", type=int, default=15, help="TMDB 请求超时秒数")
    parser.add_argument("--tmdb-cache-file", default=DEFAULT_TMDB_CACHE_FILE, help="TMDB 缓存文件路径")
    parser.add_argument("--tmdb-cache-ttl-hours", type=int, default=24, help="TMDB 缓存有效时长（小时）")
    parser.add_argument("--tmdb-year-tolerance", type=int, default=2, help="TMDB 同名剧年份容差（年）")
    parser.add_argument("--tmdb-min-score", type=int, default=TMDB_MIN_CONFIDENCE_SCORE, help="TMDB 匹配最低置信分，低于该分不判完结")
    parser.add_argument("--tmdb-max-workers", type=int, default=TMDB_MAX_WORKERS_DEFAULT, help="TMDB 并发查询数，默认 6，最大 8")
    parser.add_argument("--state-file", default=DEFAULT_STATE_FILE, help="追加模式状态文件，用于替换旧的自动生成值")
    parser.add_argument("--managed-scope", default="source", choices=["source", "key"], help="追加替换范围：source=仅替换同数据源写入值；key=替换同变量下全部自动值")
    parser.add_argument("--line-keywords", default="上线,开播", help="用于筛选行的关键词，逗号分隔（默认：上线,开播）")
    parser.add_argument("--title-alias-map", default="", help="识别词替换映射，每行一个，格式: 原名=新名 或 原名=>新名")
    parser.add_argument("--env-files", default="", help="目标 .env 文件路径，多个用逗号分隔（可选，若使用 tv-filters-file 可留空）")
    parser.add_argument("--env-key", default="DRAMA_CALENDAR_REGEX", help="写入到 .env 的变量名（默认：DRAMA_CALENDAR_REGEX），支持逗号或换行分隔多个变量")
    parser.add_argument("--backup", action="store_true", help="写入前备份已存在的 .env 文件")
    parser.add_argument("--append", action="store_true", help="将结果追加到目标变量（适用于关键词白名单）")
    parser.add_argument("--allow-create-env", action="store_true", help="允许自动创建不存在的 .env 文件（默认禁止）")
    parser.add_argument("--dry-run", action="store_true", help="仅打印结果，不落盘")
    parser.add_argument("--tv-filters-file", default="", help="[已废弃] 旧版写入 tvchannel_filters.json，现名单统一写入 drama_library.json")
    parser.add_argument("--drama-library-file", default=DEFAULT_DRAMA_LIBRARY_FILE, help="追剧总名单文件路径（默认 config/drama_library.json）")
    parser.add_argument("--moviepilot-sync", action="store_true", help="写入后同步到 MoviePilot 订阅")
    parser.add_argument("--moviepilot-url", default="", help="MoviePilot 地址（如 http://127.0.0.1:3000）")
    parser.add_argument("--moviepilot-token", default="", help="MoviePilot API Token（等同 MP 的 API_TOKEN）")
    parser.add_argument("--moviepilot-timeout", type=int, default=15, help="MoviePilot 请求超时秒数")
    parser.add_argument("--mp-ranking-min-year", type=int, default=0, help="MP 推荐榜最低年份：首播/上映年份低于此值的条目剔除（0=不限制，默认在调用方按今年-2 计算）")
    parser.add_argument("--mp-ranking-categories", default="", help="MP 推荐榜类别白名单（逗号分隔 movie/tv/animation/variety，空=全部）")
    parser.add_argument("--mp-ranking-regions", default="", help="MP 推荐榜地区白名单（逗号分隔 大陆/港台/日韩/欧美/其他，空=全部）")
    parser.add_argument("--mp-ranking-air-statuses", default="", help="MP 推荐榜在播状态白名单（逗号分隔 airing/upcoming/ended/unknown，空=全部）")
    parser.add_argument("--mp-ranking-ended-grace-days", type=int, default=14, help="MP 推荐榜完结宽限天数：已完结且完结超过此天数的剧集不收入（0=不限制，默认与完结清理阈值一致）")
    parser.add_argument("--emby-url", default="", help="Emby 地址，用于白名单同步前置去重")
    parser.add_argument("--emby-api-key", default="", help="Emby API Key，用于白名单同步前置去重")
    parser.add_argument("--emby-user-id", default="", help="Emby 用户 ID，用于白名单同步前置去重")
    parser.add_argument("--emby-library-ids", default="", help="Emby 媒体库 ID，用于白名单同步前置去重")
    parser.add_argument("--emby-path-prefixes", default="", help="Emby 入库比对路径白名单（逗号分隔，留空不过滤）：只统计命中前缀的集数，其它网盘的同名集不算已入库")
    parser.add_argument("--no-short-drama-online-verify", action="store_true", help="关闭短剧剔除前的豆瓣线上复核")
    parser.add_argument("--dump-source-titles", default="", help="输出按来源拆分的剧名 JSON（用于回填分类）")
    return parser


def _filter_source_titles_pipeline(
    titles: List[str],
    *,
    source_name: str,
    disabled_log_label: str,
    alias_log_label: str,
    whitelist_raw: str,
    blacklist_raw: str,
    ctx: Dict[str, Any],
) -> List[str]:
    if ctx["remove_finished_after_days"] >= 0:
        kept, removed, cache_dirty, fm = _remove_finished_titles_by_tmdb(
            titles,
            remove_days=ctx["remove_finished_after_days"],
            tmdb_enabled=ctx["tmdb_enabled"],
            finish_detect_mode=ctx["finish_detect_mode"],
            tmdb_api_key=ctx["tmdb_api_key"],
            tmdb_language=ctx["tmdb_language"],
            tmdb_region=ctx["tmdb_region"],
            tmdb_timeout=ctx["tmdb_timeout"],
            tmdb_cache=ctx["tmdb_cache"],
            tmdb_cache_ttl_hours=ctx["tmdb_cache_ttl_hours"],
            tmdb_year_tolerance=ctx["tmdb_year_tolerance"],
            tmdb_min_score=ctx["tmdb_min_score"],
            tmdb_marked_finished_titles=ctx["tmdb_marked_finished_titles"],
            tmdb_max_workers=ctx["tmdb_max_workers"],
            tmdb_stale_finished_days=ctx["stale_finished_days"],
        )
        if cache_dirty:
            ctx["tmdb_cache_dirty"] = True
        if removed:
            ctx["removed_finished_titles"].extend(removed)
        ctx["finished_map"].update(fm)
    else:
        kept = titles
        if ctx["finish_detect_mode"] in ("tmdb", "hybrid"):
            print(f"[INFO] {disabled_log_label}未开启完结移除(remove_finished_after_days=-1)，本次不会触发 TMDB 完结检查")

    filtered, _, _ = _apply_source_keyword_filters(
        kept,
        source_name=source_name,
        whitelist_keywords=_parse_keyword_filters(whitelist_raw),
        blacklist_keywords=_parse_keyword_filters(blacklist_raw),
    )
    title_alias_map = ctx["title_alias_map"]
    if title_alias_map:
        filtered, alias_count = _apply_title_aliases(filtered, title_alias_map)
        if alias_count:
            print(f"[INFO] 识别词替换({alias_log_label}): {alias_count}")
    return filtered


def _process_calendar_source(
    args: argparse.Namespace,
    include_keywords: List[str],
    finish_keywords: List[str],
    finish_exclude_keywords: List[str],
    ctx: Dict[str, Any],
) -> Tuple[List[str], List[str], List[str], Dict[str, Dict[str, Any]], Set[str], str]:
    post_urls = parse_calendar_post_urls(args.post_url)
    if not post_urls:
        home_html = _guarded_source_fetch(
            "追剧日历-首页", "", fetch_text, args.home_url,
            fail_key="calendar", failed=ctx["failed_sources"],
        )
        post_urls = find_calendar_post_urls(home_html, args.home_url) if home_html else []
    titles, target_lines, title_states, short_drama_titles, list_meta = _guarded_source_fetch(
        "追剧日历",
        ([], [], {}, [], {}),
        fetch_calendar_posts_mixed,
        post_urls,
        include_keywords,
        finish_keywords,
        finish_exclude_keywords,
        fail_key="calendar",
        failed=ctx["failed_sources"],
    )
    list_norms: Set[str] = set()
    for _lt in list_meta:
        for _variant in (_lt, _strip_trailing_series_season_suffix(_lt)):
            _ln = _normalize_title_for_match(_variant)
            if _ln:
                list_norms.add(_ln)
    if list_meta:
        print(f"[INFO] 自定义源清单模式: {len(list_meta)} 条带 tmdbid（完结清理跳过这些条目）")

    remove_days = ctx["remove_finished_after_days"]
    if remove_days >= 0:
        today = datetime.date.today()
        kept_titles: List[str] = []
        batch_results: Dict[Tuple[str, int], Tuple[Optional[bool], Optional[datetime.date], str]] = {}
        batch_errors: Dict[Tuple[str, int], Exception] = {}
        title_specs = []
        for title in titles:
            if _normalize_title_for_match(title) in list_norms:
                continue
            state = title_states.get(title, {})
            ref_date = state.get("reference_date") if isinstance(state.get("reference_date"), datetime.date) else None
            reference_year = ref_date.year if isinstance(ref_date, datetime.date) else None
            if ctx["tmdb_enabled"]:
                title_specs.append((title, reference_year))

        if title_specs:
            batch_results, batch_errors, batch_dirty = _resolve_tmdb_finish_state_batch(
                title_specs,
                api_key=ctx["tmdb_api_key"],
                language=ctx["tmdb_language"],
                region=ctx["tmdb_region"],
                timeout=ctx["tmdb_timeout"],
                cache=ctx["tmdb_cache"],
                cache_ttl_hours=ctx["tmdb_cache_ttl_hours"],
                year_tolerance=ctx["tmdb_year_tolerance"],
                min_confidence_score=ctx["tmdb_min_score"],
                max_workers=ctx["tmdb_max_workers"],
                stale_finished_days=ctx["stale_finished_days"],
            )
            if batch_dirty:
                ctx["tmdb_cache_dirty"] = True

        for title in titles:
            state = title_states.get(title, {})
            finished = False
            finish_date: Optional[datetime.date] = None
            ref_date = state.get("reference_date") if isinstance(state.get("reference_date"), datetime.date) else None
            reference_year = ref_date.year if isinstance(ref_date, datetime.date) else None

            if ctx["tmdb_enabled"]:
                batch_key = (title, int(reference_year or 0))
                if batch_key in batch_errors:
                    print(f"[WARN] TMDB 查询失败，title={title}: {batch_errors[batch_key]}")
                else:
                    tmdb_finished, tmdb_date, tmdb_note = batch_results.get(batch_key, (None, None, "tmdb_not_checked"))
                    if tmdb_finished is True and ctx["finish_detect_mode"] in ("tmdb", "hybrid"):
                        finished = True
                        if isinstance(tmdb_date, datetime.date):
                            finish_date = tmdb_date
                        ctx["tmdb_marked_finished_titles"].append(f"{title} ({tmdb_note})")

            if not finished or not isinstance(finish_date, datetime.date):
                kept_titles.append(title)
                continue

            ctx["finished_map"][title] = finish_date.isoformat()
            age_days = (today - finish_date).days
            if age_days >= remove_days:
                ctx["removed_finished_titles"].append((title, age_days))
                continue
            kept_titles.append(title)
        titles = kept_titles
    elif ctx["finish_detect_mode"] in ("tmdb", "hybrid"):
        print("[INFO] 已关闭完结移除(remove_finished_after_days=-1)，本次不会触发 TMDB 完结检查")

    calendar_titles, _, _ = _apply_source_keyword_filters(
        titles,
        source_name="追剧日历",
        whitelist_keywords=_parse_keyword_filters(args.calendar_whitelist_keywords),
        blacklist_keywords=_parse_keyword_filters(args.calendar_blacklist_keywords),
    )
    if ctx["title_alias_map"]:
        calendar_titles, alias_count = _apply_title_aliases(calendar_titles, ctx["title_alias_map"])
        if alias_count:
            print(f"[INFO] 识别词替换(追剧日历): {alias_count}")
    return calendar_titles, target_lines, short_drama_titles, list_meta, list_norms, " | ".join(post_urls)


def _process_maoyan_source(args: argparse.Namespace, ctx: Dict[str, Any]) -> Tuple[List[str], List[str], str]:
    maoyan_url = (args.maoyan_url or MAOYAN_BOX_OFFICE_URL).strip()
    box_entries: List[Tuple[str, Optional[int]]] = []
    flaresolverr_url = (getattr(args, "maoyan_flaresolverr_url", "") or "").strip()
    if flaresolverr_url:
        box_entries, _ = _guarded_source_fetch(
            "猫眼票房(FlareSolverr)",
            ([], ""),
            fetch_maoyan_box_office_via_flaresolverr,
            flaresolverr_url,
            dashboard_url=(getattr(args, "maoyan_dashboard_url", "") or MAOYAN_DASHBOARD_MOVIE_URL).strip(),
            top_n=int(args.maoyan_top_n or 0),
        )
        if box_entries:
            print(f"[INFO] 猫眼票房(FlareSolverr 大屏): 解析到 {len(box_entries)} 条")
    if not box_entries:
        if flaresolverr_url:
            print("[WARN] FlareSolverr 票房抓取失败，回退旧票房页解析")
        maoyan_html = _guarded_source_fetch("猫眼票房页", "", fetch_text, maoyan_url, fail_key="maoyan", failed=ctx["failed_sources"])
        box_entries = [(t, None) for t in extract_maoyan_movie_names(maoyan_html)]
        box_entries = [(n, d) for n, d in apply_top_n(box_entries, int(args.maoyan_top_n or 0))]
        if not box_entries:
            print("[WARN] 猫眼票房旧页未解析到数据（页面已改为加密接口），建议配置 FlareSolverr 地址")
            if flaresolverr_url:
                ctx["failed_sources"].add("maoyan")
    box_titles = [name for name, _ in box_entries]

    maoyan_web_heat_titles: List[str] = []
    if bool(args.include_maoyan_web_heat):
        web_heat_url = (args.maoyan_web_heat_url or MAOYAN_WEB_HEAT_URL).strip()
        web_heat_entries, web_heat_url = _guarded_source_fetch(
            "猫眼网播剧集榜",
            ([], web_heat_url),
            fetch_maoyan_web_heat_entries,
            web_heat_url,
            top_n=int(args.maoyan_web_heat_top_n or 0),
            fail_key="maoyan_web_heat",
            failed=ctx["failed_sources"],
        )
        maoyan_web_heat_titles = [name for name, _, _ in web_heat_entries]
        web_heat_days_map = {name: days for name, days, _ in web_heat_entries if days is not None}
        if web_heat_entries:
            print(f"[INFO] 猫眼网播剧集榜(SSR): {len(web_heat_entries)} 条，含上线天数 {len(web_heat_days_map)} 条")

    if maoyan_web_heat_titles:
        maoyan_web_heat_titles = _filter_source_titles_pipeline(
            maoyan_web_heat_titles,
            source_name="猫眼网播剧集",
            disabled_log_label="猫眼网播热度",
            alias_log_label="猫眼网播剧集",
            whitelist_raw=args.maoyan_whitelist_keywords,
            blacklist_raw=args.maoyan_blacklist_keywords,
            ctx=ctx,
        )

    movie_remove_days = int(args.remove_movie_premiere_after_days if args.remove_movie_premiere_after_days is not None else 365)
    if movie_remove_days >= 0:
        days_map = {name: days for name, days in box_entries if days is not None}
        known_days_titles = [t for t in box_titles if t in days_map]
        unknown_days_titles = [t for t in box_titles if t not in days_map]
        removed_by_page_days: List[Tuple[str, int]] = []
        kept_known: List[str] = []
        for t in known_days_titles:
            d = days_map[t]
            if d > movie_remove_days:
                removed_by_page_days.append((t, d))
            else:
                kept_known.append(t)
        if removed_by_page_days:
            print(f"[INFO] 已移除超期电影(页面上映天数): {len(removed_by_page_days)} (阈值={movie_remove_days}天)")
            for name, days in removed_by_page_days[:30]:
                print(f"  - {name} (上映已 {days} 天)")
        if unknown_days_titles:
            if ctx["tmdb_movie_enabled"]:
                unknown_days_titles, removed_old_movies, movie_cache_dirty = _remove_old_movie_titles_by_tmdb(
                    unknown_days_titles,
                    older_than_days=movie_remove_days,
                    tmdb_api_key=ctx["tmdb_api_key"],
                    tmdb_language=ctx["tmdb_language"],
                    tmdb_region=ctx["tmdb_region"],
                    tmdb_timeout=ctx["tmdb_timeout"],
                    tmdb_cache=ctx["tmdb_cache"],
                    tmdb_cache_ttl_hours=ctx["tmdb_cache_ttl_hours"],
                    tmdb_year_tolerance=ctx["tmdb_year_tolerance"],
                    tmdb_min_score=ctx["tmdb_min_score"],
                    tmdb_max_workers=ctx["tmdb_max_workers"],
                )
                if movie_cache_dirty:
                    ctx["tmdb_cache_dirty"] = True
                if removed_old_movies:
                    print(f"[INFO] 已移除超期电影(TMDB): {len(removed_old_movies)} (阈值={movie_remove_days}天)")
                    for name, days in removed_old_movies[:30]:
                        print(f"  - {name} (首映已 {days} 天)")
            else:
                print("[WARN] 猫眼电影首映日期剔除已启用，但未提供 TMDB_API_KEY，无页面上映天数的条目已跳过")
        box_titles = merge_unique(kept_known, unknown_days_titles)
    else:
        print("[INFO] 已关闭电影首映日期剔除(remove_movie_premiere_after_days=-1)")

    maoyan_titles, _, _ = _apply_source_keyword_filters(
        box_titles,
        source_name="猫眼票房",
        whitelist_keywords=_parse_keyword_filters(args.maoyan_whitelist_keywords),
        blacklist_keywords=_parse_keyword_filters(args.maoyan_blacklist_keywords),
    )
    if ctx["title_alias_map"]:
        maoyan_titles, alias_count = _apply_title_aliases(maoyan_titles, ctx["title_alias_map"])
        if alias_count:
            print(f"[INFO] 识别词替换(猫眼): {alias_count}")
    return maoyan_titles, maoyan_web_heat_titles, maoyan_url


def _process_maoyan_web_movie_source(args: argparse.Namespace, ctx: Dict[str, Any]) -> Tuple[List[str], str]:
    web_movie_url = (args.maoyan_web_movie_url or MAOYAN_WEB_MOVIE_URL).strip()
    web_movie_entries, web_movie_used_url = _guarded_source_fetch(
        "猫眼网播-网络电影",
        ([], web_movie_url),
        fetch_maoyan_web_movie_entries,
        web_movie_url,
        top_n=int(args.maoyan_web_movie_top_n or 0),
        fail_key="maoyan_web_movie",
        failed=ctx["failed_sources"],
    )
    if not web_movie_entries:
        print("[WARN] 未获取到网络电影数据，可能是接口变更或网络受限")
    web_movie_remove_days = int(args.remove_web_movie_after_days if args.remove_web_movie_after_days is not None else -1)
    if web_movie_remove_days >= 0 and web_movie_entries:
        kept_entries = []
        removed_by_days: List[Tuple[str, int]] = []
        for name, days in web_movie_entries:
            if days is not None and days > web_movie_remove_days:
                removed_by_days.append((name, days))
            else:
                kept_entries.append((name, days))
        web_movie_entries = kept_entries
        if removed_by_days:
            print(f"[INFO] 网络电影上线超期移除: {len(removed_by_days)} (阈值={web_movie_remove_days}天)")
            for name, days in removed_by_days[:30]:
                print(f"  - {name} (上线已 {days} 天)")
    elif web_movie_remove_days < 0 and web_movie_entries:
        print("[INFO] 已关闭网络电影上线天数剔除(remove_web_movie_after_days=-1)")

    web_movie_titles, _, _ = _apply_source_keyword_filters(
        [name for name, _ in web_movie_entries],
        source_name="猫眼网播-网络电影",
        whitelist_keywords=_parse_keyword_filters(args.maoyan_web_movie_whitelist_keywords),
        blacklist_keywords=_parse_keyword_filters(args.maoyan_web_movie_blacklist_keywords),
    )
    if ctx["title_alias_map"]:
        web_movie_titles, alias_count = _apply_title_aliases(web_movie_titles, ctx["title_alias_map"])
        if alias_count:
            print(f"[INFO] 识别词替换(猫眼网播-网络电影): {alias_count}")
    return web_movie_titles, (web_movie_used_url or web_movie_url)


def _process_mp_ranking_source(args: argparse.Namespace, ctx: Dict[str, Any]) -> Tuple[Dict[str, List[str]], str, Dict[str, Dict[str, Any]]]:
    mp_ranking_min_year = int(args.mp_ranking_min_year or 0) or (datetime.date.today().year - 2)
    mp_base = (args.moviepilot_url or "").strip()
    mp_token = (args.moviepilot_token or "").strip()
    mp_ranking_titles: Dict[str, List[str]] = {}
    mp_ranking_source_url = ""
    mp_ranking_meta: Dict[str, Dict[str, Any]] = {}
    if mp_base and mp_token:
        mp_ranking_titles, mp_ranking_source_url, mp_ranking_meta = _fetch_mp_ranking_boards(
            mp_base,
            mp_token,
            timeout=int(args.moviepilot_timeout or 15),
            min_year=mp_ranking_min_year,
            categories=args.mp_ranking_categories,
            regions=args.mp_ranking_regions,
            air_statuses=args.mp_ranking_air_statuses,
            ended_grace_days=int(args.mp_ranking_ended_grace_days or 0),
            movie_older_than_days=int(args.remove_movie_premiere_after_days if args.remove_movie_premiere_after_days is not None else 365),
        )
        if mp_ranking_titles:
            total = sum(len(v) for v in mp_ranking_titles.values())
            print(f"[INFO] MP 推荐榜: 抓取 {total} 条（最低年份 {mp_ranking_min_year}）")
            gate_thresholds = []
            mp_grace = int(args.mp_ranking_ended_grace_days or 0)
            if mp_grace > 0:
                gate_thresholds.append(mp_grace)
            if ctx["remove_finished_after_days"] >= 0:
                gate_thresholds.append(ctx["remove_finished_after_days"])
            undecided = _mp_ranking_undecided_titles(mp_ranking_titles, mp_ranking_meta)
            if undecided and gate_thresholds and ctx["tmdb_enabled"]:
                gate_days = min(gate_thresholds)
                gate_specs = [(t, _extract_ref_year(mp_ranking_meta.get(t))) for t in undecided]
                gate_results, gate_errors, gate_dirty = _resolve_tmdb_finish_state_batch(
                    gate_specs,
                    api_key=ctx["tmdb_api_key"],
                    language=ctx["tmdb_language"],
                    region=ctx["tmdb_region"],
                    timeout=ctx["tmdb_timeout"],
                    cache=ctx["tmdb_cache"],
                    cache_ttl_hours=ctx["tmdb_cache_ttl_hours"],
                    year_tolerance=ctx["tmdb_year_tolerance"],
                    min_confidence_score=ctx["tmdb_min_score"],
                    max_workers=ctx["tmdb_max_workers"],
                    stale_finished_days=ctx["stale_finished_days"],
                )
                if gate_dirty:
                    ctx["tmdb_cache_dirty"] = True
                today = datetime.date.today()
                gate_cut: Set[str] = set()
                for t, ref_year in gate_specs:
                    gkey = (t, int(ref_year or 0))
                    if gkey in gate_errors:
                        continue
                    fin, fdate, _note = gate_results.get(gkey, (None, None, ""))
                    if fin is True and isinstance(fdate, datetime.date) and (today - fdate).days > gate_days:
                        gate_cut.add(t)
                        print(f"[INFO] MP 推荐榜: 完结复核剔除 {t}（TMDB 完结 {(today - fdate).days} 天 > {gate_days}）")
                if gate_cut:
                    _cut_titles_from_sources(mp_ranking_titles, gate_cut)
                    print(f"[INFO] MP 推荐榜: 完结复核剔除共 {len(gate_cut)} 条（豆瓣榜无状态字段，TMDB 兜底）")
            if not mp_ranking_titles:
                print("[WARN] MP 推荐榜完结复核后无剩余条目，本次移出受管范围")
                ctx["failed_sources"].update(MP_RANKING_TYPE_SOURCE.values())
        else:
            print("[WARN] MP 推荐榜未抓取到任何条目，本次移出受管范围")
            ctx["failed_sources"].update(MP_RANKING_TYPE_SOURCE.values())
    elif "mp_ranking" in set(args.source):
        print("[WARN] mp_ranking 来源需要 --moviepilot-url 与 --moviepilot-token，本次跳过")
        ctx["failed_sources"].update(MP_RANKING_TYPE_SOURCE.values())
    return mp_ranking_titles, mp_ranking_source_url, mp_ranking_meta


def _sync_moviepilot_after_write(
    args: argparse.Namespace,
    guard_titles_for_mp: List[str],
    removed_titles_for_mp: List[str],
    library_path: str,
    ctx: Dict[str, Any],
) -> None:
    moviepilot_result = _sync_moviepilot_whitelist_from_args(
        guard_titles_for_mp, args, tmdbid_hints=_collect_library_tmdbid_hints(library_path)
    )
    if moviepilot_result.get("skipped"):
        print(f"[WARN] MoviePilot 同步已跳过: {moviepilot_result.get('message')}")
    else:
        print(
            f"[INFO] MoviePilot 同步完成: attempted={int(moviepilot_result.get('attempted') or 0)} "
            f"added={int(moviepilot_result.get('added') or 0)} "
            f"existing={int(moviepilot_result.get('existing') or 0)} "
            f"tmdb_enriched={int(moviepilot_result.get('tmdb_enriched') or 0)} "
            f"library_complete={int(moviepilot_result.get('library_complete') or 0)} "
            f"history_complete={int(moviepilot_result.get('history_complete') or 0)} "
            f"history_reopened={int(moviepilot_result.get('history_reopened') or 0)} "
            f"deferred={int(moviepilot_result.get('deferred') or 0)} "
            f"failed={int(moviepilot_result.get('failed') or 0)}"
        )
        if moviepilot_result.get("history_error") or (
                int(moviepilot_result.get("history_items") or 0) > 0
                and int(moviepilot_result.get("history_keyed") or 0) == 0):
            print(f"[WARN] MoviePilot 订阅历史不可用"
                  f"（{moviepilot_result.get('history_error') or '条目无法识别身份字段'}；"
                  f"条目 {moviepilot_result.get('history_items', 0)}/可识别 {moviepilot_result.get('history_keyed', 0)}），"
                  f"已暂缓 {moviepilot_result.get('history_unavailable', 0)} 个无法确认的季，避免重复建订阅")
        for item in (moviepilot_result.get("failures") or [])[:20]:
            print(f"[WARN] MoviePilot 同步失败: {item}")

    moviepilot_remove_result = _remove_moviepilot_subscriptions_by_titles(
        removed_titles_for_mp,
        enabled=True,
        base_url=(args.moviepilot_url or "").strip(),
        api_token=(args.moviepilot_token or "").strip(),
        timeout=int(args.moviepilot_timeout or 15),
    )
    if moviepilot_remove_result.get("skipped"):
        print(f"[INFO] MoviePilot 删除同步已跳过: {moviepilot_remove_result.get('message')}")
    else:
        print(
            f"[INFO] MoviePilot 删除同步完成: attempted={int(moviepilot_remove_result.get('attempted') or 0)} "
            f"deleted={int(moviepilot_remove_result.get('deleted') or 0)} "
            f"missing={int(moviepilot_remove_result.get('missing') or 0)} "
            f"failed={int(moviepilot_remove_result.get('failed') or 0)}"
        )
        for item in (moviepilot_remove_result.get("failures") or [])[:20]:
            print(f"[WARN] MoviePilot 删除同步失败: {item}")

    guard_finish_checker = None
    if ctx["tmdb_enabled"]:
        def guard_finish_checker(title, _item=None):
            try:
                finished, _finished_date, _note = _resolve_tmdb_finish_state(
                    title,
                    api_key=ctx["tmdb_api_key"],
                    language=ctx["tmdb_language"],
                    region=ctx["tmdb_region"],
                    timeout=ctx["tmdb_timeout"],
                    cache=ctx["tmdb_cache"],
                    cache_ttl_hours=ctx["tmdb_cache_ttl_hours"],
                    reference_year=_extract_ref_year(_item),
                    year_tolerance=ctx["tmdb_year_tolerance"],
                    min_confidence_score=ctx["tmdb_min_score"],
                    stale_finished_days=ctx["stale_finished_days"],
                )
            except Exception:
                return False
            return bool(finished)

    moviepilot_guard_result = _guard_moviepilot_tv_subscription_states(
        guard_titles_for_mp,
        enabled=True,
        base_url=(args.moviepilot_url or "").strip(),
        api_token=(args.moviepilot_token or "").strip(),
        timeout=int(args.moviepilot_timeout or 15),
        pending_total_episode_le=1,
        resume_total_episode_gt=1,
        finish_checker=guard_finish_checker,
    )
    if moviepilot_guard_result.get("skipped"):
        print(f"[INFO] MoviePilot 状态保护已跳过: {moviepilot_guard_result.get('message')}")
    else:
        print(
            f"[INFO] MoviePilot 状态保护完成: attempted={int(moviepilot_guard_result.get('attempted') or 0)} "
            f"deleted={int(moviepilot_guard_result.get('deleted') or 0)} "
            f"set_pending={int(moviepilot_guard_result.get('set_pending') or 0)} "
            f"set_running={int(moviepilot_guard_result.get('set_running') or 0)} "
            f"failed={int(moviepilot_guard_result.get('failed') or 0)}"
        )
        for item in (moviepilot_guard_result.get("failures") or [])[:20]:
            print(f"[WARN] MoviePilot 状态保护失败: {item}")


def main() -> int:
    parser = _build_arg_parser()
    args = parser.parse_args()
    try:
        args.source = _normalize_sources(args.source)
    except ValueError as e:
        parser.error(str(e))

    include_keywords = [k.strip() for k in args.line_keywords.split(",") if k.strip()]
    if not include_keywords:
        print("[ERROR] line-keywords 不能为空", file=sys.stderr)
        return 2

    finish_keywords = [k.strip() for k in str(args.finish_keywords or "").split(",") if k.strip()] or list(FINISH_KEYWORDS)
    finish_exclude_keywords = [k.strip() for k in str(args.finish_exclude_keywords or "").split(",") if k.strip()] or list(FINISH_EXCLUDE_KEYWORDS)

    if (args.tv_filters_file or "").strip():
        print("[WARN] --tv-filters-file 已废弃，名单统一写入 drama_library.json", file=sys.stderr)
    library_path = os.path.abspath((args.drama_library_file or "").strip() or DEFAULT_DRAMA_LIBRARY_FILE)
    if [p.strip() for p in (args.env_files or "").split(",") if p.strip()]:
        print("[WARN] --env-files 名单写入路径已废弃，不再写 .env 正则", file=sys.stderr)

    _parse_env_keys(args.env_key)
    remove_finished_after_days = int(args.remove_finished_after_days if args.remove_finished_after_days is not None else -1)
    stale_finished_days = max(0, int(args.stale_finished_days if args.stale_finished_days is not None else 14))

    try:
        finish_detect_mode = (args.finish_detect_mode or "hybrid").strip().lower()
        tmdb_api_key = (args.tmdb_api_key or os.environ.get("TMDB_API_KEY") or "").strip()
        tmdb_language = (args.tmdb_language or "zh-CN").strip() or "zh-CN"
        tmdb_region = (args.tmdb_region or "CN").strip() or "CN"
        tmdb_timeout = max(5, int(args.tmdb_timeout or 15))
        # 电视剧沿用既有年份加权规则。电影有明确参考年份时，0 表示必须同年。
        tmdb_year_tolerance = max(0, int(args.tmdb_year_tolerance or 2))
        tmdb_min_score = max(1, int(args.tmdb_min_score or TMDB_MIN_CONFIDENCE_SCORE))
        tmdb_max_workers = max(1, min(8, int(args.tmdb_max_workers or TMDB_MAX_WORKERS_DEFAULT)))
        tmdb_cache = _load_tmdb_cache(args.tmdb_cache_file)
        tmdb_enabled = bool(tmdb_api_key) and finish_detect_mode in ("tmdb", "hybrid")

        if finish_detect_mode in ("tmdb", "hybrid"):
            if tmdb_enabled:
                print(
                    f"[INFO] TMDB 已启用: mode={finish_detect_mode} language={tmdb_language} region={tmdb_region} "
                    f"cache_ttl_hours={int(args.tmdb_cache_ttl_hours or 24)} workers={tmdb_max_workers}"
                )
            else:
                reason = "未提供 TMDB_API_KEY" if not tmdb_api_key else "finish-detect-mode 非 tmdb/hybrid"
                print(f"[INFO] TMDB 未启用: {reason}")
        if finish_detect_mode in ("tmdb", "hybrid") and not tmdb_api_key:
            print("[WARN] 未提供 TMDB_API_KEY，完结判定将回退为关键词模式")
            if finish_detect_mode == "tmdb":
                finish_detect_mode = "keyword"

        ctx: Dict[str, Any] = {
            "remove_finished_after_days": remove_finished_after_days,
            "stale_finished_days": stale_finished_days,
            "finish_detect_mode": finish_detect_mode,
            "tmdb_api_key": tmdb_api_key,
            "tmdb_language": tmdb_language,
            "tmdb_region": tmdb_region,
            "tmdb_timeout": tmdb_timeout,
            "tmdb_year_tolerance": tmdb_year_tolerance,
            "tmdb_min_score": tmdb_min_score,
            "tmdb_max_workers": tmdb_max_workers,
            "tmdb_cache": tmdb_cache,
            "tmdb_cache_ttl_hours": int(args.tmdb_cache_ttl_hours or 24),
            "tmdb_cache_dirty": False,
            "tmdb_enabled": tmdb_enabled,
            "tmdb_movie_enabled": bool(tmdb_api_key),
            "title_alias_map": _parse_title_alias_map(args.title_alias_map),
            "removed_finished_titles": [],
            "tmdb_marked_finished_titles": [],
            "finished_map": {},
            "failed_sources": set(),
        }

        selected_sources = set(args.source)
        include_all_sources = "all" in selected_sources

        target_lines: List[str] = []
        calendar_titles: List[str] = []
        calendar_short_drama_titles: List[str] = []
        calendar_list_meta: Dict[str, Dict[str, Any]] = {}
        calendar_list_norms: Set[str] = set()
        calendar_source_url = ""
        if "calendar" in selected_sources or include_all_sources:
            (
                calendar_titles, target_lines, calendar_short_drama_titles,
                calendar_list_meta, calendar_list_norms, calendar_source_url,
            ) = _process_calendar_source(args, include_keywords, finish_keywords, finish_exclude_keywords, ctx)

        if ctx["tmdb_cache_dirty"]:
            try:
                _save_tmdb_cache(args.tmdb_cache_file, tmdb_cache)
            except Exception as e:
                print(f"[WARN] TMDB 缓存写入失败: {e}")

        maoyan_titles: List[str] = []
        maoyan_web_heat_titles: List[str] = []
        maoyan_source_url = ""
        if "maoyan" in selected_sources or include_all_sources:
            maoyan_titles, maoyan_web_heat_titles, maoyan_source_url = _process_maoyan_source(args, ctx)

        maoyan_web_movie_titles: List[str] = []
        maoyan_web_movie_source_url = ""
        if "maoyan_web_movie" in selected_sources or include_all_sources:
            maoyan_web_movie_titles, maoyan_web_movie_source_url = _process_maoyan_web_movie_source(args, ctx)

        douban_titles: List[str] = []
        douban_source_url = ""
        if "douban" in selected_sources or include_all_sources:
            douban_url = _normalize_douban_collection_url((args.douban_url or DOUBAN_AMERICAN_TV_URL).strip(), fallback_url=DOUBAN_AMERICAN_TV_URL)
            req_count = _resolve_douban_fetch_count(args.douban_top_n)
            raw_titles = apply_top_n(
                _guarded_source_fetch("豆瓣美剧", [], fetch_douban_collection_titles, douban_url, count=req_count, timeout=20, fail_key="douban", failed=ctx["failed_sources"]),
                int(args.douban_top_n or 0),
            )
            douban_titles = _filter_source_titles_pipeline(
                raw_titles, source_name="豆瓣美剧", disabled_log_label="豆瓣来源", alias_log_label="豆瓣美剧",
                whitelist_raw=args.douban_whitelist_keywords, blacklist_raw=args.douban_blacklist_keywords, ctx=ctx,
            )
            douban_source_url = douban_url

        douban_asia_titles: List[str] = []
        douban_asia_source_url = ""
        if "douban_asia" in selected_sources or include_all_sources:
            top_n_asia = args.douban_asia_top_n if args.douban_asia_top_n is not None else args.douban_top_n
            req_count = _resolve_douban_fetch_count(top_n_asia)
            korean_titles = _guarded_source_fetch("豆瓣韩剧", [], fetch_douban_collection_titles, DOUBAN_KOREAN_TV_URL, count=req_count, timeout=20, fail_key="douban_asia", failed=ctx["failed_sources"])
            japanese_titles = _guarded_source_fetch("豆瓣日剧", [], fetch_douban_collection_titles, DOUBAN_JAPANESE_TV_URL, count=req_count, timeout=20, fail_key="douban_asia", failed=ctx["failed_sources"])
            raw_titles = apply_top_n(merge_unique(korean_titles, japanese_titles), int(top_n_asia or 0))
            douban_asia_titles = _filter_source_titles_pipeline(
                raw_titles, source_name="豆瓣日韩剧", disabled_log_label="豆瓣日韩来源", alias_log_label="豆瓣日韩",
                whitelist_raw=args.douban_asia_whitelist_keywords, blacklist_raw=args.douban_asia_blacklist_keywords, ctx=ctx,
            )
            douban_asia_source_url = f"{DOUBAN_KOREAN_TV_URL},{DOUBAN_JAPANESE_TV_URL}"

        douban_domestic_titles: List[str] = []
        douban_domestic_subject_hints: Dict[str, dict] = {}
        douban_domestic_source_url = ""
        if "douban_domestic" in selected_sources or include_all_sources:
            top_n_domestic = args.douban_domestic_top_n if args.douban_domestic_top_n is not None else args.douban_top_n
            req_count = _resolve_douban_fetch_count(top_n_domestic)
            verify_req_count = max(req_count, 50) if not bool(args.no_short_drama_online_verify) else req_count
            domestic_items = _guarded_source_fetch("豆瓣国产剧", [], fetch_douban_collection_items, DOUBAN_DOMESTIC_TV_URL, count=verify_req_count, timeout=20, fail_key="douban_domestic", failed=ctx["failed_sources"])
            douban_domestic_subject_hints = _index_douban_subject_hints(domestic_items)
            raw_titles: List[str] = []
            seen_dom: Set[str] = set()
            for it in domestic_items[:req_count]:
                name = _clean_extracted_title(str(it.get("title") or ""))
                if name and name not in seen_dom:
                    seen_dom.add(name)
                    raw_titles.append(name)
            raw_titles = apply_top_n(raw_titles, int(top_n_domestic or 0))
            douban_domestic_titles = _filter_source_titles_pipeline(
                raw_titles, source_name="豆瓣国产剧", disabled_log_label="豆瓣国产剧来源", alias_log_label="豆瓣国产剧",
                whitelist_raw=args.douban_domestic_whitelist_keywords, blacklist_raw=args.douban_domestic_blacklist_keywords, ctx=ctx,
            )
            douban_domestic_source_url = DOUBAN_DOMESTIC_TV_URL

        douban_variety_titles: List[str] = []
        douban_variety_source_url = ""
        if "douban_variety" in selected_sources or include_all_sources:
            top_n_variety = args.douban_variety_top_n if args.douban_variety_top_n is not None else args.douban_top_n
            req_count = _resolve_douban_fetch_count(top_n_variety)
            raw_titles = apply_top_n(
                _guarded_source_fetch("豆瓣综艺", [], fetch_douban_collection_titles, DOUBAN_VARIETY_SHOW_URL, count=req_count, timeout=20, fail_key="douban_variety", failed=ctx["failed_sources"]),
                int(top_n_variety or 0),
            )
            douban_variety_titles = _filter_source_titles_pipeline(
                raw_titles, source_name="豆瓣综艺", disabled_log_label="豆瓣综艺来源", alias_log_label="豆瓣综艺",
                whitelist_raw=args.douban_variety_whitelist_keywords, blacklist_raw=args.douban_variety_blacklist_keywords, ctx=ctx,
            )
            douban_variety_source_url = DOUBAN_VARIETY_SHOW_URL

        douban_animation_titles: List[str] = []
        douban_animation_source_url = ""
        if "douban_animation" in selected_sources or include_all_sources:
            top_n_animation = args.douban_animation_top_n if args.douban_animation_top_n is not None else args.douban_top_n
            req_count = _resolve_douban_fetch_count(top_n_animation)
            raw_titles = apply_top_n(
                _guarded_source_fetch("豆瓣动漫", [], fetch_douban_collection_titles, DOUBAN_ANIMATION_URL, count=req_count, timeout=20, fail_key="douban_animation", failed=ctx["failed_sources"]),
                int(top_n_animation or 0),
            )
            douban_animation_titles = _filter_source_titles_pipeline(
                raw_titles, source_name="豆瓣动漫", disabled_log_label="豆瓣动漫来源", alias_log_label="豆瓣动漫",
                whitelist_raw=args.douban_animation_whitelist_keywords, blacklist_raw=args.douban_animation_blacklist_keywords, ctx=ctx,
            )
            douban_animation_source_url = DOUBAN_ANIMATION_URL

        if ctx["tmdb_cache_dirty"]:
            try:
                _save_tmdb_cache(args.tmdb_cache_file, tmdb_cache)
            except Exception as e:
                print(f"[WARN] TMDB 缓存写入失败: {e}")

        mp_ranking_titles: Dict[str, List[str]] = {}
        mp_ranking_source_url = ""
        mp_ranking_meta: Dict[str, Dict[str, Any]] = {}
        if "mp_ranking" in selected_sources or include_all_sources:
            mp_ranking_titles, mp_ranking_source_url, mp_ranking_meta = _process_mp_ranking_source(args, ctx)

        source_results = {
            "calendar": (calendar_titles, calendar_source_url),
            "maoyan": (maoyan_titles, maoyan_source_url),
            "maoyan_web_heat": (maoyan_web_heat_titles, (args.maoyan_web_heat_url or MAOYAN_WEB_HEAT_URL).strip()),
            "maoyan_web_movie": (maoyan_web_movie_titles, maoyan_web_movie_source_url),
            "douban": (douban_titles, douban_source_url),
            "douban_asia": (douban_asia_titles, douban_asia_source_url),
            "douban_domestic": (douban_domestic_titles, douban_domestic_source_url),
            "douban_variety": (douban_variety_titles, douban_variety_source_url),
            "douban_animation": (douban_animation_titles, douban_animation_source_url),
            "mp_ranking_movie": (mp_ranking_titles.get("mp_ranking_movie", []), mp_ranking_source_url),
            "mp_ranking_tv": (mp_ranking_titles.get("mp_ranking_tv", []), mp_ranking_source_url),
            "mp_ranking_animation": (mp_ranking_titles.get("mp_ranking_animation", []), mp_ranking_source_url),
            "mp_ranking_variety": (mp_ranking_titles.get("mp_ranking_variety", []), mp_ranking_source_url),
        }

        if len(args.source) == 1 and args.source[0] != "all":
            merge_order = [args.source[0]]
        else:
            merge_order = [name for name in SOURCE_CHOICES if name != "all" and (include_all_sources or name in selected_sources)]
        if "maoyan" in merge_order and bool(args.include_maoyan_web_heat):
            merge_order.insert(merge_order.index("maoyan") + 1, "maoyan_web_heat")
        if "mp_ranking" in merge_order:
            _idx = merge_order.index("mp_ranking")
            merge_order[_idx:_idx + 1] = ["mp_ranking_tv", "mp_ranking_movie", "mp_ranking_animation", "mp_ranking_variety"]

        if len(merge_order) == 1:
            source_url = source_results[merge_order[0]][1]
        else:
            source_url = "; ".join(f"{name}={source_results[name][1]}" for name in merge_order)

        source_title_map: Dict[str, List[str]] = {}
        source_season_suffix_normalized_count = 0
        for name in merge_order:
            source_titles = source_results[name][0]
            if name not in {"maoyan", "maoyan_web_movie"}:
                movie_preserve = _season_suffix_preserve_movies(source_titles, mp_ranking_meta, calendar_list_meta)
                source_titles, source_season_changes = _normalize_series_season_suffix_titles(source_titles, preserve_titles=movie_preserve)
                source_season_suffix_normalized_count += source_season_changes
            source_title_map[name] = dedupe_titles_normalized(source_titles)

        for _list_title, _list_entry in calendar_list_meta.items():
            _marked_entry = dict(_list_entry)
            _marked_entry["from_list"] = True
            mp_ranking_meta.setdefault(_list_title, {}).update(_marked_entry)
            _stripped_title = _strip_trailing_series_season_suffix(_list_title)
            if _stripped_title and _stripped_title != _list_title:
                mp_ranking_meta.setdefault(_stripped_title, {}).update(_marked_entry)
        calendar_list_movie_titles = [t for t, m in calendar_list_meta.items() if m.get("category") == "movie"]
        movie_source_titles = dedupe_titles_normalized(
            list(source_title_map.get("maoyan", []))
            + list(source_title_map.get("maoyan_web_movie", []))
            + list(source_title_map.get("mp_ranking_movie", []))
            + list(calendar_list_movie_titles)
        )

        dump_path = (args.dump_source_titles or "").strip()
        if dump_path:
            try:
                os.makedirs(os.path.dirname(dump_path) or ".", exist_ok=True)
                with open(dump_path, "w", encoding="utf-8") as f:
                    json.dump(source_title_map, f, ensure_ascii=False, indent=2)
            except Exception as e:
                print(f"[ERROR] 写入来源映射失败: {e}", file=sys.stderr)
                return 1

        titles: List[str] = []
        seen_norm: Set[str] = set()
        for name in merge_order:
            for title in source_title_map.get(name, []):
                norm = _normalize_title_for_match(title)
                if norm and norm not in seen_norm:
                    seen_norm.add(norm)
                    titles.append(title)
        titles_before_append = len(titles)

        skipped_existing_titles: List[str] = []
        if bool(args.append):
            existing_monitored_norm = _collect_library_title_norms(library_path)
            if existing_monitored_norm:
                for title in titles:
                    norm = _normalize_title_for_match(title)
                    if norm and norm in existing_monitored_norm:
                        skipped_existing_titles.append(title)

        before_tv_titles_for_write: List[str] = _collect_library_titles(library_path)
        # 待确认电影没有下发过订阅，掉榜时不能按片名删除同名的其他订阅。
        before_mp_hints = (_collect_library_tmdbid_hints(library_path)
                           if args.moviepilot_sync and not args.dry_run else {})
        failed_sources = ctx["failed_sources"]
        effective_managed_sources = [n for n in merge_order if n not in failed_sources]
        if failed_sources:
            print(f"[WARN] 以下来源本次抓取失败，其存量条目原样保留（不受本轮写入影响）: {', '.join(sorted(failed_sources))}")

        write_titles = list(titles)
        if bool(args.append):
            replace_norms = _collect_library_source_norms(library_path, effective_managed_sources)
            preserved_titles = [
                title for title in before_tv_titles_for_write
                if not (_normalize_title_for_match(title) in replace_norms)
            ]
            write_titles = dedupe_titles_normalized(list(preserved_titles) + list(titles))

        season_suffix_normalized_count = source_season_suffix_normalized_count
        if write_titles:
            write_titles, write_season_suffix_changes = _normalize_series_season_suffix_titles(
                write_titles, preserve_titles=movie_source_titles
            )
            season_suffix_normalized_count += write_season_suffix_changes

        removed_short_drama_from_write: List[str] = []
        short_drama_online_protected: List[Tuple[str, str]] = []
        short_drama_online_confirmed: List[Tuple[str, str]] = []
        final_online_removed_short_drama: List[Tuple[str, str]] = []
        final_online_protected_non_short: List[Tuple[str, str]] = []
        # 保护电影/动漫/综艺不被短剧复核误杀；upcoming-tmdb 清单中的电视剧不再一刀切豁免
        _protected_non_tv_norms = {_normalize_title_for_match(t) for t in movie_source_titles}
        _protected_non_tv_norms.discard("")
        for _meta_map in (mp_ranking_meta, calendar_list_meta):
            for _mk, _mv in (_meta_map or {}).items():
                if isinstance(_mv, dict) and str(_mv.get("category") or "").strip() in ("movie", "animation", "variety"):
                    _protected_non_tv_norms.add(_normalize_title_for_match(_mk))
        if _protected_non_tv_norms:
            calendar_short_drama_titles = [
                t for t in calendar_short_drama_titles
                if _normalize_title_for_match(t) not in _protected_non_tv_norms
            ]
        if write_titles and calendar_short_drama_titles:
            (
                write_titles, removed_short_drama_from_write,
                short_drama_online_protected, short_drama_online_confirmed,
            ) = _remove_short_drama_titles_with_online_verify(
                write_titles, calendar_short_drama_titles, verify_online=(not bool(args.no_short_drama_online_verify)),
            )

        if (
            write_titles
            and (not bool(args.no_short_drama_online_verify))
            and (
                include_all_sources
                or "calendar" in merge_order
                or "douban_domestic" in merge_order
                or "mp_ranking" in merge_order
                or "mp_ranking_tv" in merge_order
            )
        ):
            write_titles_orig_snapshot = list(write_titles)
            write_titles, final_online_removed_short_drama, final_online_protected_non_short = _prune_douban_verified_short_drama_titles(
                write_titles, subject_hints=douban_domestic_subject_hints, priority_titles=titles,
            )
            if _protected_non_tv_norms:
                removed_norms = {_normalize_title_for_match(t) for t, _r in final_online_removed_short_drama}
                restored = [
                    t for t in write_titles_orig_snapshot
                    if _normalize_title_for_match(t) in _protected_non_tv_norms and _normalize_title_for_match(t) in removed_norms
                ]
                if restored:
                    write_titles = dedupe_titles_normalized(list(write_titles) + restored)
                    final_online_removed_short_drama = [
                        (t, r) for t, r in final_online_removed_short_drama
                        if _normalize_title_for_match(t) not in _protected_non_tv_norms
                    ]
                    print(f"[INFO] 非电视剧条目跳过短剧复核恢复: {len(restored)} 条")

        removed_finished_titles = ctx["removed_finished_titles"]
        finished_map = ctx["finished_map"]
        if write_titles and remove_finished_after_days >= 0 and tmdb_enabled:
            final_movie_norms = {_normalize_title_for_match(t) for t in movie_source_titles}
            final_movie_norms.discard("")
            final_tv_titles = [
                t for t in write_titles
                if _normalize_title_for_match(t) not in final_movie_norms and _normalize_title_for_match(t) not in calendar_list_norms
            ]
            pruned_write_titles, removed_from_final_whitelist, final_prune_cache_dirty, final_finished_map = _remove_finished_titles_by_tmdb(
                final_tv_titles,
                remove_days=remove_finished_after_days,
                tmdb_enabled=tmdb_enabled,
                finish_detect_mode=finish_detect_mode,
                tmdb_api_key=tmdb_api_key,
                tmdb_language=tmdb_language,
                tmdb_region=tmdb_region,
                tmdb_timeout=tmdb_timeout,
                tmdb_cache=tmdb_cache,
                tmdb_cache_ttl_hours=ctx["tmdb_cache_ttl_hours"],
                tmdb_year_tolerance=tmdb_year_tolerance,
                tmdb_min_score=tmdb_min_score,
                tmdb_marked_finished_titles=ctx["tmdb_marked_finished_titles"],
                tmdb_max_workers=tmdb_max_workers,
                tmdb_stale_finished_days=stale_finished_days,
            )
            if final_prune_cache_dirty:
                ctx["tmdb_cache_dirty"] = True
            finished_map.update(final_finished_map)
            if removed_from_final_whitelist:
                existing_removed_norms = {_normalize_title_for_match(name) for name, _d in removed_finished_titles if _normalize_title_for_match(name)}
                for name, days in removed_from_final_whitelist:
                    norm = _normalize_title_for_match(name)
                    if norm and norm not in existing_removed_norms:
                        removed_finished_titles.append((name, days))
                        existing_removed_norms.add(norm)
            kept_tv_norms = {_normalize_title_for_match(t) for t in pruned_write_titles}
            write_titles = [
                t for t in write_titles
                if _normalize_title_for_match(t) in final_movie_norms
                or _normalize_title_for_match(t) in kept_tv_norms
                or _normalize_title_for_match(t) in calendar_list_norms
            ]

        stock_movie_days = int(args.remove_movie_premiere_after_days if args.remove_movie_premiere_after_days is not None else 365)
        if tmdb_enabled and (remove_finished_after_days >= 0 or stock_movie_days >= 0):
            stock_removed, stock_finished_map, stock_cache_dirty = _prune_library_stock_by_tmdb(
                library_path,
                remove_finished_days=remove_finished_after_days,
                movie_older_than_days=stock_movie_days,
                finish_detect_mode=finish_detect_mode,
                tmdb_enabled=tmdb_enabled,
                tmdb_api_key=tmdb_api_key,
                tmdb_language=tmdb_language,
                tmdb_region=tmdb_region,
                tmdb_timeout=tmdb_timeout,
                tmdb_cache=tmdb_cache,
                tmdb_cache_ttl_hours=ctx["tmdb_cache_ttl_hours"],
                tmdb_year_tolerance=tmdb_year_tolerance,
                tmdb_min_score=tmdb_min_score,
                tmdb_max_workers=tmdb_max_workers,
                stale_finished_days=stale_finished_days,
                dry_run=bool(args.dry_run),
                skip_norms=calendar_list_norms,
                ranked_movie_norms={_normalize_title_for_match(t)
                                    for t in source_title_map.get("mp_ranking_movie", [])},
            )
            if stock_cache_dirty:
                ctx["tmdb_cache_dirty"] = True
            if stock_finished_map:
                finished_map.update(stock_finished_map)
            if stock_removed:
                existing_removed_norms = {_normalize_title_for_match(name) for name, _d in removed_finished_titles if _normalize_title_for_match(name)}
                for name, days in stock_removed:
                    norm = _normalize_title_for_match(name)
                    if norm and norm not in existing_removed_norms:
                        removed_finished_titles.append((name, days))
                        existing_removed_norms.add(norm)
                write_titles = [t for t in write_titles if _normalize_title_for_match(t) not in existing_removed_norms]
                for src_k in list(source_title_map.keys()):
                    source_title_map[src_k] = [t for t in (source_title_map.get(src_k) or []) if _normalize_title_for_match(t) not in existing_removed_norms]

        if ctx["tmdb_cache_dirty"]:
            try:
                _save_tmdb_cache(args.tmdb_cache_file, tmdb_cache)
            except Exception as e:
                print(f"[WARN] TMDB 缓存写入失败: {e}")

        build_regex_from_titles(write_titles)

        if not titles:
            if titles_before_append > 0 or skipped_existing_titles or removed_finished_titles:
                print("[INFO] 本次无新增剧名可写入，已跳过 drama_library.json 更新")
                if args.moviepilot_sync and not args.dry_run:
                    current_titles = _collect_library_titles(library_path)
                    sync_result = _sync_moviepilot_whitelist_from_args(
                        current_titles, args, tmdbid_hints=_collect_library_tmdbid_hints(library_path)
                    )
                    print(
                        f"[INFO] MoviePilot 全季复核: added={sync_result.get('added', 0)} "
                        f"existing={sync_result.get('existing', 0)} "
                        f"library_complete={sync_result.get('library_complete', 0)} "
                        f"deferred={sync_result.get('deferred', 0)} "
                        f"failed={sync_result.get('failed', 0)}"
                    )
                    if sync_result.get("history_error") or (
                            int(sync_result.get("history_items") or 0) > 0
                            and int(sync_result.get("history_keyed") or 0) == 0):
                        print(f"[WARN] MoviePilot 订阅历史不可用"
                              f"（{sync_result.get('history_error') or '条目无法识别身份字段'}；"
                              f"条目 {sync_result.get('history_items', 0)}/可识别 {sync_result.get('history_keyed', 0)}），"
                              f"已暂缓 {sync_result.get('history_unavailable', 0)} 个无法确认的季，避免重复建订阅")
                    if sync_result.get("skipped"):
                        print(f"[WARN] MoviePilot 全季复核暂缓: {sync_result.get('message', '')}")
                    for failure in sync_result.get("failures", [])[:20]:
                        print(f"[WARN] MoviePilot 同步失败: {failure}")
                return 0
            print("[WARN] 未提取到任何剧名，不更新 drama_library.json", file=sys.stderr)
            return 1

        library_summary: Dict[str, Any] = {}
        if not args.dry_run:
            library_summary = _update_drama_library_from_sources(
                library_path,
                write_titles,
                source_title_map,
                effective_managed_sources,
                dry_run=False,
                tmdb_api_key=tmdb_api_key,
                tmdb_language=tmdb_language,
                tmdb_region=tmdb_region,
                tmdb_timeout=tmdb_timeout,
                tmdb_year_tolerance=tmdb_year_tolerance,
                movie_year_tolerance=max(0, int(args.tmdb_year_tolerance)),
                tmdb_min_score=tmdb_min_score,
                finished_map=finished_map,
                item_meta=mp_ranking_meta,
                calendar_categories=args.calendar_categories,
                calendar_regions=args.calendar_regions,
                calendar_air_statuses=args.calendar_air_statuses,
            )
            _update_state_source_titles(
                args.state_file or DEFAULT_STATE_FILE,
                [library_path],
                "drama_library.json",
                source_title_map,
                retained_titles=write_titles,
                replace_sources=merge_order,
            )

        print(f"[INFO] 数据源: {",".join(args.source)}")
        print(f"[INFO] 来源链接: {source_url}")
        if "calendar" in selected_sources or include_all_sources:
            print(f"[INFO] 关键词: {",".join(include_keywords)}")
            print(f"[INFO] 命中行数: {len(target_lines)}")
            print(f"[INFO] 完结判定词: {",".join(finish_keywords)}")
            print(f"[INFO] 完结排除词: {",".join(finish_exclude_keywords)}")
            print(f"[INFO] 完结判定模式: {finish_detect_mode}")
            print(f"[INFO] 完结移除天数: {remove_finished_after_days}")
            if tmdb_enabled:
                print(f"[INFO] TMDB 语言/地区: {tmdb_language}/{tmdb_region}")
                print(f"[INFO] TMDB 年份容差/最低分: {tmdb_year_tolerance}/{tmdb_min_score}")
        if "maoyan" in selected_sources or include_all_sources:
            print(f"[INFO] 猫眼提取前N: {int(args.maoyan_top_n or 0) if int(args.maoyan_top_n or 0) > 0 else '不限制'}")
            print(f"[INFO] 同步网播热度: {'是' if bool(args.include_maoyan_web_heat) else '否'}")
            print(f"[INFO] 电影首映剔除阈值: {int(args.remove_movie_premiere_after_days if args.remove_movie_premiere_after_days is not None else 365)} 天")
            if bool(args.include_maoyan_web_heat):
                print(f"[INFO] 网播热度链接: {(args.maoyan_web_heat_url or MAOYAN_WEB_HEAT_URL).strip()}")
                print(f"[INFO] 网播热度前N: {int(args.maoyan_web_heat_top_n or 0) if int(args.maoyan_web_heat_top_n or 0) > 0 else '不限制'}")
        if "maoyan_web_movie" in selected_sources or include_all_sources:
            print(f"[INFO] 猫眼网播-网络电影链接: {(args.maoyan_web_movie_url or MAOYAN_WEB_MOVIE_URL).strip()}")
            print(f"[INFO] 猫眼网播-网络电影前N: {int(args.maoyan_web_movie_top_n or 0) if int(args.maoyan_web_movie_top_n or 0) > 0 else '不限制'}")
            print(f"[INFO] 网络电影上线超期移除天数: {int(args.remove_web_movie_after_days if args.remove_web_movie_after_days is not None else -1)}")
        if "douban" in selected_sources or include_all_sources:
            print(f"[INFO] 豆瓣链接: {(args.douban_url or DOUBAN_AMERICAN_TV_URL).strip()}")
            print(f"[INFO] 豆瓣前N: {_format_douban_top_n_label(args.douban_top_n)}")
        if "douban_asia" in selected_sources or include_all_sources:
            print(f"[INFO] 豆瓣日韩链接: {DOUBAN_KOREAN_TV_URL},{DOUBAN_JAPANESE_TV_URL}")
            print(f"[INFO] 豆瓣日韩前N: {_format_douban_top_n_label(args.douban_asia_top_n if args.douban_asia_top_n is not None else args.douban_top_n)}")
        if "douban_domestic" in selected_sources or include_all_sources:
            print(f"[INFO] 豆瓣国产剧链接: {DOUBAN_DOMESTIC_TV_URL}")
            print(f"[INFO] 豆瓣国产剧前N: {_format_douban_top_n_label(args.douban_domestic_top_n if args.douban_domestic_top_n is not None else args.douban_top_n)}")
        if "douban_variety" in selected_sources or include_all_sources:
            print(f"[INFO] 豆瓣综艺链接: {DOUBAN_VARIETY_SHOW_URL}")
            print(f"[INFO] 豆瓣综艺前N: {_format_douban_top_n_label(args.douban_variety_top_n if args.douban_variety_top_n is not None else args.douban_top_n)}")
        if "douban_animation" in selected_sources or include_all_sources:
            print(f"[INFO] 豆瓣动漫链接: {DOUBAN_ANIMATION_URL}")
            print(f"[INFO] 豆瓣动漫前N: {_format_douban_top_n_label(args.douban_animation_top_n if args.douban_animation_top_n is not None else args.douban_top_n)}")

        print(f"[INFO] 提取剧名数: {len(titles)}")
        if len(write_titles) != len(titles):
            print(f"[INFO] 最终写入剧名数: {len(write_titles)}")
        if season_suffix_normalized_count:
            print(f"[INFO] 已去掉白名单季数后缀: {season_suffix_normalized_count}")
        for label, items in (
            ("已从白名单剔除短剧", removed_short_drama_from_write),
            ("已跳过历史已监控剧名", skipped_existing_titles),
        ):
            if items:
                print(f"[INFO] {label}: {len(items)}")
                for item in items[:20]:
                    print(f"  - {item}")
        for label, pair_items in (
            ("豆瓣复核保留非短剧", short_drama_online_protected),
            ("豆瓣复核确认短剧", short_drama_online_confirmed),
            ("豆瓣复核从最终白名单移除短剧", final_online_removed_short_drama),
            ("豆瓣复核确认保留非短剧", final_online_protected_non_short),
        ):
            if pair_items:
                print(f"[INFO] {label}: {len(pair_items)}")
                for item, reason in pair_items[:20]:
                    print(f"  - {item} [{reason}]")
        if removed_finished_titles:
            print(f"[INFO] 已移除完结剧: {len(removed_finished_titles)}")
            for name, days in removed_finished_titles:
                print(f"  - {name} (完结已 {days} 天)")
        if ctx["tmdb_marked_finished_titles"]:
            print(f"[INFO] TMDB 补充判定为完结: {len(ctx['tmdb_marked_finished_titles'])}")
            for item in ctx["tmdb_marked_finished_titles"][:20]:
                print(f"  - {item}")
        for t in write_titles:
            print(f"  - {t}")

        before_tv_titles_for_mp = list(before_tv_titles_for_write) if (bool(args.moviepilot_sync) and not args.dry_run) else []
        if args.dry_run:
            print(f"[DRY-RUN] 将写入追剧总名单: {library_path}")
        else:
            print(
                f"[INFO] 已写入追剧总名单: {library_path}"
                f"（新增 {len(library_summary.get('added', []))}，"
                f"移除 {len(library_summary.get('removed', []))}，"
                f"总计 {library_summary.get('total', 0)}）"
            )
            if library_summary.get("pending"):
                print(f"[WARN] 以下 {len(library_summary['pending'])} 部 tmdbid 待确认：")
                for line in library_summary["pending"][:20]:
                    print(f"  - {line}")

        removed_titles_for_mp: List[str] = []
        guard_titles_for_mp: List[str] = list(titles)
        if bool(args.moviepilot_sync) and not args.dry_run:
            after_tv_titles_for_mp = _collect_library_titles(library_path)
            added_titles_for_mp = _collect_added_titles(before_tv_titles_for_mp, after_tv_titles_for_mp)
            removed_titles_for_mp = _collect_removed_titles(before_tv_titles_for_mp, after_tv_titles_for_mp)
            removed_titles_for_mp = [
                title for title in removed_titles_for_mp
                if not before_mp_hints.get(_normalize_title_for_match(title), {}).get("pending")
            ]
            guard_titles_for_mp = list(after_tv_titles_for_mp)
            if added_titles_for_mp:
                print(f"[INFO] MoviePilot 待新增/确认订阅: {len(added_titles_for_mp)}")
                for item in added_titles_for_mp[:20]:
                    print(f"  - {item}")
            if removed_titles_for_mp:
                print(f"[INFO] MoviePilot 待删除订阅: {len(removed_titles_for_mp)}")
                for item in removed_titles_for_mp[:20]:
                    print(f"  - {item}")

        if bool(args.moviepilot_sync):
            if args.dry_run:
                print(f"[DRY-RUN] 将同步 MoviePilot 新增订阅: {len(_collect_added_titles(before_tv_titles_for_write, write_titles))}")
                print(f"[DRY-RUN] 将同步 MoviePilot 删除订阅: {len(_collect_removed_titles(before_tv_titles_for_write, write_titles))}")
            else:
                _sync_moviepilot_after_write(args, guard_titles_for_mp, removed_titles_for_mp, library_path, ctx)

        return 0
    except requests.RequestException as e:
        status_code = getattr(getattr(e, "response", None), "status_code", None)
        if status_code == 522:
            print(
                f"[ERROR] 网络请求失败: {e} (HTTP 522，目标站点可能暂时不可用，建议稍后重试或先切换到其他数据源)",
                file=sys.stderr,
            )
        else:
            print(f"[ERROR] 网络请求失败: {e}", file=sys.stderr)
        return 1
    except Exception as e:
        import traceback
        traceback.print_exc()
        print(f"[ERROR] 执行失败: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
