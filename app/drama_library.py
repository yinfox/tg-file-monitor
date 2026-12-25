# -*- coding: utf-8 -*-
"""drama_library — 追剧总名单数据层（唯一数据源）。

存储文件：config/drama_library.json
结构：
{
  "version": 1,
  "updated_at": "YYYY-MM-DD HH:MM:SS",
  "items": [
    {
      "title": "剧名",                # 展示名（优先 TMDB 中文名）
      "tmdbid": 123456,               # int，未知为 None
      "media_type": "tv",             // movie | tv（TMDB 口径）
      "category": "tv",               // movie | tv | animation | variety（四类分类）
      "year": "2026",
      "sources": ["douban_domestic"], # 来源标签（沿用 source_titles 的 tag）
      "aliases": ["别名"],            # 匹配用别名
      "added_at": "YYYY-MM-DD HH:MM:SS",
      "status": "ongoing",            // ongoing | finished | pending（pending=tmdbid 待确认）
      "finished_at": null
    }
  ]
}

注意：本模块不依赖 Flask，可被 app.py / telegram_monitor.py / scripts 共同使用。
"""

from __future__ import annotations

import datetime
import json
import os
import re
import tempfile
import threading
import unicodedata
from typing import Any, Dict, Iterable, List, Optional, Tuple

CATEGORY_MOVIE = "movie"
CATEGORY_TV = "tv"
CATEGORY_ANIMATION = "animation"
CATEGORY_VARIETY = "variety"
VALID_CATEGORIES = {CATEGORY_MOVIE, CATEGORY_TV, CATEGORY_ANIMATION, CATEGORY_VARIETY}

MEDIA_TYPE_MOVIE = "movie"
MEDIA_TYPE_TV = "tv"

STATUS_ONGOING = "ongoing"
STATUS_FINISHED = "finished"
STATUS_PENDING = "pending"  # tmdbid 未确认

LIBRARY_VERSION = 1

# 来源标签 → 默认分类
SOURCE_CATEGORY_MAP = {
    "calendar": CATEGORY_TV,
    "maoyan": CATEGORY_MOVIE,
    "maoyan_web_heat": CATEGORY_TV,
    "maoyan_web_movie": CATEGORY_MOVIE,
    "douban": CATEGORY_TV,
    "douban_asia": CATEGORY_TV,
    "douban_domestic": CATEGORY_TV,
    "douban_variety": CATEGORY_VARIETY,
    "douban_animation": CATEGORY_ANIMATION,
    "mp_ranking_movie": CATEGORY_MOVIE,
    "mp_ranking_tv": CATEGORY_TV,
    "mp_ranking_animation": CATEGORY_ANIMATION,
    "mp_ranking_variety": CATEGORY_VARIETY,
    "custom": CATEGORY_TV,
    "manual": CATEGORY_TV,
}

_CATEGORY_MEDIA_TYPE_MAP = {
    CATEGORY_MOVIE: MEDIA_TYPE_MOVIE,
    CATEGORY_TV: MEDIA_TYPE_TV,
    CATEGORY_ANIMATION: MEDIA_TYPE_TV,
    CATEGORY_VARIETY: MEDIA_TYPE_TV,
}

_lock = threading.RLock()


def resolve_config_dir() -> str:
    env_dir = (os.environ.get("TG_CONFIG_DIR") or "").strip()
    if env_dir:
        return os.path.abspath(env_dir)
    # app/ 的上一级为项目根
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    candidate = os.path.join(root, "config")
    if os.path.isdir(candidate):
        return candidate
    return os.path.abspath("config")


def library_file_path(config_dir: Optional[str] = None) -> str:
    return os.path.join(config_dir or resolve_config_dir(), "drama_library.json")


def _now_str() -> str:
    return datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _empty_library() -> Dict[str, Any]:
    return {"version": LIBRARY_VERSION, "updated_at": "", "items": [], "blacklist": []}


def load_library(path: Optional[str] = None) -> Dict[str, Any]:
    fp = path or library_file_path()
    with _lock:
        if not os.path.exists(fp):
            return _empty_library()
        try:
            with open(fp, "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception:
            return _empty_library()
    if not isinstance(data, dict):
        return _empty_library()
    items = data.get("items")
    if not isinstance(items, list):
        data["items"] = []
    if not isinstance(data.get("blacklist"), list):
        data["blacklist"] = []
    data.setdefault("version", LIBRARY_VERSION)
    data.setdefault("updated_at", "")
    return data


def save_library(data: Dict[str, Any], path: Optional[str] = None) -> bool:
    fp = path or library_file_path()
    data["updated_at"] = _now_str()
    payload = json.dumps(data, ensure_ascii=False, indent=2)
    with _lock:
        try:
            os.makedirs(os.path.dirname(fp) or ".", exist_ok=True)
            fd, tmp = tempfile.mkstemp(prefix=".drama_library_", dir=os.path.dirname(fp) or ".")
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as f:
                    f.write(payload)
                os.replace(tmp, fp)
            finally:
                if os.path.exists(tmp):
                    try:
                        os.unlink(tmp)
                    except OSError:
                        pass
            return True
        except Exception:
            return False


def normalize_title(title: Any) -> str:
    """标题归一化：NFKC、去空白、小写（用于匹配去重）。"""
    text = unicodedata.normalize("NFKC", str(title or ""))
    text = re.sub(r"\s+", "", text)
    return text.strip().lower()


def category_for_source(source_tag: Any) -> str:
    tag = str(source_tag or "").strip()
    if tag.startswith("custom:"):
        return CATEGORY_TV
    if "," in tag:
        # 多来源合并时取第一个已知分类
        for part in tag.split(","):
            part = part.strip()
            if part in SOURCE_CATEGORY_MAP:
                return SOURCE_CATEGORY_MAP[part]
        return CATEGORY_TV
    return SOURCE_CATEGORY_MAP.get(tag, CATEGORY_TV)


def category_for_sources(sources: Iterable[Any]) -> str:
    """多来源时优先级：动漫 > 综艺 > 电视剧 > 电影。

    电视剧压过电影：猫眼票房/网播电影榜偶尔误收网络剧（如《黑岛监狱》），
    而豆瓣/猫眼剧集榜几乎不会误收院线电影，冲突时信剧集侧更准。
    """
    cats = [category_for_source(s) for s in (sources or [])]
    if not cats:
        return CATEGORY_TV
    for preferred in (CATEGORY_ANIMATION, CATEGORY_VARIETY, CATEGORY_TV):
        if preferred in cats:
            return preferred
    return CATEGORY_MOVIE


TMDB_GENRE_ANIMATION = 16
TMDB_GENRE_REALITY = 10764
TMDB_GENRE_TALK = 10767


def media_type_for_category(category: Any) -> str:
    return _CATEGORY_MEDIA_TYPE_MAP.get(str(category or "").strip(), MEDIA_TYPE_TV)


def category_from_tmdb_genres(media_type: Any, genre_ids: Optional[Iterable[Any]]) -> str:
    """根据 TMDB media_type 与 genre_ids 推断四类分类（movie/tv/animation/variety）。

    仅对 tv 类型细分动漫（16）与综艺（10764/10767），movie 保持 movie。
    优先级：动漫 > 综艺 > 电视剧。
    """
    mtype = str(media_type or "").strip().lower()
    if mtype == MEDIA_TYPE_MOVIE:
        return CATEGORY_MOVIE
    gids = set()
    for gid in genre_ids or []:
        try:
            gids.add(int(gid))
        except Exception:
            continue
    if TMDB_GENRE_ANIMATION in gids:
        return CATEGORY_ANIMATION
    if TMDB_GENRE_REALITY in gids or TMDB_GENRE_TALK in gids:
        return CATEGORY_VARIETY
    return CATEGORY_TV


def find_item_by_tmdbid(data: Dict[str, Any], tmdbid: Any, media_type: Any = None) -> Optional[Dict[str, Any]]:
    try:
        tid = int(tmdbid)
    except Exception:
        return None
    for item in data.get("items") or []:
        if not isinstance(item, dict):
            continue
        if item.get("tmdbid") == tid:
            if media_type and str(item.get("media_type") or "") != str(media_type):
                continue
            return item
    return None


def find_item_by_title(data: Dict[str, Any], title: Any, media_type: Any = None) -> Optional[Dict[str, Any]]:
    norm = normalize_title(title)
    if not norm:
        return None
    for item in data.get("items") or []:
        if not isinstance(item, dict):
            continue
        if media_type and str(item.get("media_type") or "") != str(media_type):
            continue
        if normalize_title(item.get("title")) == norm:
            return item
        for alias in item.get("aliases") or []:
            if normalize_title(alias) == norm:
                return item
    return None


def _as_int(value: Any) -> Optional[int]:
    try:
        if value in (None, "", 0):
            return None
        return int(value)
    except Exception:
        return None


def is_blacklisted(data: Dict[str, Any], title: Any, tmdbid: Any = None) -> bool:
    """标题归一化或 tmdbid 命中黑名单即视为拉黑。"""
    norm = normalize_title(title)
    tid = _as_int(tmdbid)
    for entry in data.get("blacklist") or []:
        if not isinstance(entry, dict):
            continue
        if tid and _as_int(entry.get("tmdbid")) == tid:
            return True
        entry_norm = normalize_title(entry.get("title"))
        if norm and entry_norm and norm == entry_norm:
            return True
    return False


def add_to_blacklist(
    data: Dict[str, Any],
    title: Any,
    *,
    tmdbid: Any = None,
    media_type: Any = "",
) -> Tuple[Dict[str, Any], bool]:
    """加入黑名单，返回 (entry, created)。已存在则补 tmdbid 不重复加。"""
    title = str(title or "").strip()
    if not title:
        raise ValueError("title required")
    norm = normalize_title(title)
    tid = _as_int(tmdbid)
    entries = data.setdefault("blacklist", [])
    for entry in entries:
        if isinstance(entry, dict) and normalize_title(entry.get("title")) == norm:
            if tid and not entry.get("tmdbid"):
                entry["tmdbid"] = tid
            return entry, False
    entry = {
        "title": title,
        "tmdbid": tid,
        "media_type": str(media_type or "").strip(),
        "added_at": _now_str(),
    }
    entries.append(entry)
    return entry, True


def remove_from_blacklist(
    data: Dict[str, Any],
    *,
    title: Any = None,
    tmdbid: Any = None,
) -> List[Dict[str, Any]]:
    """按标题或 tmdbid 移出黑名单，返回被移除的条目。"""
    norm = normalize_title(title)
    tid = _as_int(tmdbid)
    removed: List[Dict[str, Any]] = []
    kept: List[Dict[str, Any]] = []
    for entry in data.get("blacklist") or []:
        if not isinstance(entry, dict):
            continue
        hit = False
        if tid and _as_int(entry.get("tmdbid")) == tid:
            hit = True
        elif norm and normalize_title(entry.get("title")) == norm:
            hit = True
        (removed if hit else kept).append(entry)
    data["blacklist"] = kept
    return removed


def upsert_item(
    data: Dict[str, Any],
    title: Any,
    *,
    tmdbid: Any = None,
    category: Any = None,
    media_type: Any = None,
    year: Any = "",
    source: Any = None,
    aliases: Optional[Iterable[str]] = None,
    status: Optional[str] = None,
) -> Tuple[Dict[str, Any], bool]:
    """插入或更新条目。返回 (item, created)。已有条目只补充字段，不覆盖已有 tmdbid。

    命中黑名单时返回 (None, False)：榜单/订阅刷新不会把拉黑的条目重新加回名单，
    直到主人把标题从黑名单移除。调用方使用返回值前需判 None。
    """
    items = data.setdefault("items", [])
    title = str(title or "").strip()
    if not title:
        raise ValueError("title required")

    tid = None
    try:
        if tmdbid not in (None, "", 0):
            tid = int(tmdbid)
    except Exception:
        tid = None

    if is_blacklisted(data, title, tid):
        return None, False

    cat = str(category or "").strip() or CATEGORY_TV
    if cat not in VALID_CATEGORIES:
        cat = CATEGORY_TV
    mtype = str(media_type or "").strip() or media_type_for_category(cat)

    # media_type 与 category 矛盾时以 media_type 为准：修复手动添加 movie
    # 但 category 缺省成 tv 的历史错数据（下次 upsert 该条目时自动纠正）
    if mtype == "movie" and cat == CATEGORY_TV:
        cat = CATEGORY_MOVIE
    elif mtype == "tv" and cat == CATEGORY_MOVIE:
        cat = CATEGORY_TV

    # 优先按 tmdbid 合并，其次按标题
    item = find_item_by_tmdbid(data, tid, mtype) if tid else None
    if item is None:
        item = find_item_by_title(data, title, mtype)

    created = False
    if item is None:
        item = {
            "title": title,
            "tmdbid": tid,
            "media_type": mtype,
            "category": cat,
            "year": str(year or ""),
            "sources": [],
            "aliases": [],
            "added_at": _now_str(),
            "status": status or (STATUS_PENDING if tid is None else STATUS_ONGOING),
            "finished_at": None,
            "region": "",
            "first_air_date": "",
            "last_air_date": "",
            "air_status": "",
        }
        items.append(item)
        created = True
    else:
        if tid is not None and not item.get("tmdbid"):
            item["tmdbid"] = tid
            if item.get("status") == STATUS_PENDING:
                item["status"] = STATUS_ONGOING
        if year and not item.get("year"):
            item["year"] = str(year)
        # category/media_type 以首次建立为准，来源更精确时允许升级
        if cat != CATEGORY_TV or item.get("category") not in VALID_CATEGORIES:
            item["category"] = cat
            item["media_type"] = mtype

    if source:
        src = str(source).strip()
        if src:
            srcs = item.setdefault("sources", [])
            if src not in srcs:
                srcs.append(src)
    if aliases:
        al = item.setdefault("aliases", [])
        for a in aliases:
            a = str(a or "").strip()
            if a and a not in al and normalize_title(a) != normalize_title(item.get("title")):
                al.append(a)
    if status:
        item["status"] = status
        if status == STATUS_FINISHED and not item.get("finished_at"):
            item["finished_at"] = _now_str()
    return item, created


def remove_items(
    data: Dict[str, Any],
    *,
    titles: Optional[Iterable[str]] = None,
    tmdbids: Optional[Iterable[int]] = None,
) -> List[Dict[str, Any]]:
    """按标题或 tmdbid 删除，返回被删条目。"""
    norm_titles = {normalize_title(t) for t in (titles or []) if normalize_title(t)}
    tid_set = set()
    for t in (tmdbids or []):
        try:
            tid_set.add(int(t))
        except Exception:
            continue
    removed: List[Dict[str, Any]] = []
    kept: List[Dict[str, Any]] = []
    for item in data.get("items") or []:
        if not isinstance(item, dict):
            continue
        hit = False
        if tid_set and item.get("tmdbid") in tid_set:
            hit = True
        elif norm_titles:
            if normalize_title(item.get("title")) in norm_titles:
                hit = True
            else:
                for alias in item.get("aliases") or []:
                    if normalize_title(alias) in norm_titles:
                        hit = True
                        break
        if hit:
            removed.append(item)
        else:
            kept.append(item)
    data["items"] = kept
    return removed


def active_items(
    data: Dict[str, Any],
    *,
    categories: Optional[Iterable[str]] = None,
    include_pending: bool = True,
    include_finished: bool = False,
) -> List[Dict[str, Any]]:
    """有效条目（默认不含完结）。categories 为空表示全部。

    include_finished=True 用于 TG 频道监控匹配：完结但仍在保留期内的条目
    还在名单里，频道里出现大结局/合集资源时仍应命中下载；
    MP 订阅同步侧保持默认 False，完结条目不再回加 MP（防删除-重加循环）。
    """
    cat_set = {str(c).strip() for c in (categories or []) if str(c or "").strip()} or None
    out = []
    for item in data.get("items") or []:
        if not isinstance(item, dict):
            continue
        if item.get("status") == STATUS_FINISHED and not include_finished:
            continue
        if not include_pending and item.get("status") == STATUS_PENDING:
            continue
        if cat_set and str(item.get("category") or "") not in cat_set:
            continue
        out.append(item)
    return out


def match_terms(data: Dict[str, Any], *, categories: Optional[Iterable[str]] = None) -> List[str]:
    """供频道监控匹配用：标题 + 别名列表。

    含完结保留期内的条目（它们仍在名单里，TG 频道监控应继续命中），
    与 MP 订阅同步（排除完结）刻意区分开。
    """
    terms: List[str] = []
    seen = set()
    for item in active_items(data, categories=categories, include_finished=True):
        for term in [item.get("title")] + list(item.get("aliases") or []):
            term = str(term or "").strip()
            norm = normalize_title(term)
            if term and len(norm) >= 2 and norm not in seen:
                seen.add(norm)
                terms.append(term)
    return terms


def build_match_regex(data: Dict[str, Any], *, categories: Optional[Iterable[str]] = None) -> str:
    """由总名单生成兼容旧格式的正则（^(?=.*X).*$|...），供过渡期内复用旧匹配链。"""
    terms = match_terms(data, categories=categories)
    parts = []
    for t in terms:
        escaped = re.escape(t)
        parts.append(f"^(?=.*{escaped}).*$")
    return "|".join(parts)
