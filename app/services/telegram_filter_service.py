"""Telegram message keyword/regex matching, drama title-scope extraction, channel whitelist evaluation, and filename sanitization.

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


_URL_HTTP_RE = re.compile(r'http[s]?://\S+')
_URL_WWW_RE = re.compile(r'www\.\S+')
_URL_TG_RE = re.compile(r'(?:t\.me|telegram\.me|telegram\.dog)/\S+', re.IGNORECASE)
_MENTION_RE = re.compile(r'@\w+')
_ILLEGAL_FILENAME_RE = re.compile(r'[\\/*?:"<>|]')
_CTRL_WS_RE = re.compile(r'[\r\n\t]+')
_SEP_PUNCT_RE = re.compile(r'[，。！？、；：,!.?;:【】\[\]()（）“”"\'<>《》·•…—\-]+')
_MULTI_WS_RE = re.compile(r'\s+')
_TOKEN_WORD_RE = re.compile(r'[A-Za-z0-9]+|[\u4e00-\u9fff]{2,}')
_SINGLE_CJK_RE = re.compile(r'[\u4e00-\u9fff]')
_KEYWORD_STOPWORDS = frozenset({
    '的', '和', '是', '了', '在', '有', '也', '被', '以', '为', '与', '并', '或', '等',
    '这', '那', '就', '还', '把', '给', '向', '一个', '一些', '我们', '你们', '他们',
})
_KEYWORD_NOISE_WORDS = frozenset({'tg', 'telegram', '频道', '视频', '图片'})
_REGEX_META_CHARS = frozenset(r'^$.*+?()[]{}|\\')


def extract_keywords(text, limit=30):
    """
    极简提取关键词 - 去除停用词和描述词，只保留核心内容。
    常见停用词：的、和、是、了、在、有、也、被、以、为、与、并、或、等
    """
    if not text:
        return ""

    # 1. Remove URLs
    text = _tm()._URL_HTTP_RE.sub('', text)
    text = _tm()._URL_WWW_RE.sub('', text)
    text = _tm()._URL_TG_RE.sub('', text)

    # 2. Remove User Mentions (@username)
    text = _tm()._MENTION_RE.sub('', text)

    # 3. Remove Emojis
    if _tm()._emoji_mod is not None:
        try:
            text = _tm()._emoji_mod.replace_emoji(text, replace='')
        except Exception:
            pass

    # 4. Remove illegal chars
    text = _tm()._ILLEGAL_FILENAME_RE.sub('', text)

    # 5. Remove blacklist keywords
    filename_blacklist = _tm().current_config.get('filename_blacklist', [])
    for keyword in filename_blacklist:
        try:
            if keyword:
                text = re.sub(re.escape(keyword), '', text, flags=re.IGNORECASE)
        except Exception:
            pass

    # 6. Normalize separators and tokenize
    # 目标：尽量保持语义词组，避免“硬截断”导致断句断词
    text = _tm()._CTRL_WS_RE.sub(' ', text)
    text = _tm()._SEP_PUNCT_RE.sub(' ', text)
    text = _tm()._MULTI_WS_RE.sub(' ', text).strip()

    # 词元提取：英文/数字串 + 连续中文串(>=2)
    tokens = _tm()._TOKEN_WORD_RE.findall(text)
    if not tokens:
        # 兜底：若无法分词，至少返回清洗后的整句（不再硬截词）
        return text[:limit].strip() if len(text) <= limit else text[:limit].rstrip()

    filtered_tokens = []
    seen = set()
    for token in tokens:
        token = token.strip()
        if not token:
            continue
        if token in _tm()._KEYWORD_STOPWORDS:
            continue
        if len(token) == 1 and _tm()._SINGLE_CJK_RE.match(token):
            continue
        key = token.lower()
        if key in _tm()._KEYWORD_NOISE_WORDS:
            # 通用噪声词降权（可根据需要保留）
            continue
        if key in seen:
            continue
        seen.add(key)
        filtered_tokens.append(token)

    if not filtered_tokens:
        filtered_tokens = tokens[:]

    # 7. 按词元拼接到 limit，避免中间截断
    result_tokens = []
    current_len = 0
    for token in filtered_tokens:
        add_len = len(token) if not result_tokens else len(token) + 1  # +1 for underscore
        if current_len + add_len > limit:
            break
        result_tokens.append(token)
        current_len += add_len

    if not result_tokens:
        # 极端情况下取首词前缀
        token = filtered_tokens[0]
        return token[:limit].strip()

    return '_'.join(result_tokens).strip('_ ').strip()


def sanitize_filename(text, limit=60):
    """
    Sanitizes a string to be safe for filenames.
    Removes illegal chars, emojis, URLs, mentions, and promotional spam.
    Truncates to a specified limit.
    """
    if not text:
        return ""

    # 1. Remove URLs
    text = _tm()._URL_HTTP_RE.sub('', text)
    text = _tm()._URL_WWW_RE.sub('', text)
    text = _tm()._URL_TG_RE.sub('', text)

    # 2. Remove User Mentions (@username)
    text = _tm()._MENTION_RE.sub('', text)

    # 3. Remove blacklist phrases
    filename_blacklist = _tm().current_config.get('filename_blacklist', [])
    for keyword in filename_blacklist:
        try:
            if keyword:
                text = re.sub(re.escape(keyword), '', text, flags=re.IGNORECASE)
        except Exception:
            pass

    # 4. Remove Emojis
    if _tm()._emoji_mod is not None:
        try:
            text = _tm()._emoji_mod.replace_emoji(text, replace='')
        except Exception:
            pass

    # 5. Simple Illegal Char Removal (Windows: \ / : * ? " < > |)
    text = _tm()._ILLEGAL_FILENAME_RE.sub('', text)

    # 6. Collapse multiple spaces and trim
    text = _tm()._MULTI_WS_RE.sub(' ', text).strip()

    # 7. Truncate
    if len(text) > limit:
        text = text[:limit].rstrip()

    return text.strip()

@lru_cache(maxsize=1024)
def _compile_keyword_regex(pattern_str: str):
    try:
        return re.compile(pattern_str, re.IGNORECASE | re.DOTALL)
    except Exception:
        return None


def match_keyword(pattern, text, text_lower: Optional[str] = None):
    """Checks if a pattern (regex or string) matches the text."""
    if not pattern:
        return False
    if text is None:
        text = ""  # Ensure text is at least an empty string

    pattern_str = str(pattern).strip()
    if not pattern_str:
        return False
    text_str = str(text)
    if text_lower is None:
        text_lower = text_str.lower()

    try:
        # 1. 优先尝试完全匹配字符串（忽略大小写）
        if pattern_str.lower() in text_lower:
            return True

        # 2. 纯字面量词条不含正则元字符，子串未命中时无需编译和执行正则（大幅加速追剧大名单扫描）
        if not any(ch in _tm()._REGEX_META_CHARS for ch in pattern_str):
            return False

        # 3. 尝试作为正则表达式匹配
        regex = _tm()._compile_keyword_regex(pattern_str)
        if regex and regex.search(text_str):
            return True
    except Exception:
        # 如果正则解析失败，上面已经做了字符串包含检查，这里直接返回 False
        pass
    return False


def _normalize_keyword_list(value) -> List[str]:
    if not value:
        return []
    if isinstance(value, list):
        items = value
    elif isinstance(value, str):
        items = [v.strip() for v in value.split(',')]
    else:
        items = [str(value).strip()]
    return [str(v).strip() for v in items if str(v).strip()]


# 正文行起始标记：命中后即认为进入简介/正文区，不再属于标题域
_DRAMA_BODY_LINE_RE = re.compile(
    r'^\s*(?:简介|剧情简介|剧情介绍|剧情|内容简介|内容|介绍|梗概|synopsis|plot)\s*[:：]?'
    r'|^\s*(?:[📺⭐🍿🖥📦💾👤🏷🔗🎧🎵⏱🗓]|TMDB|豆瓣|IMDb)',
    re.IGNORECASE,
)
_HASHTAG_RE = re.compile(r'#[^\s#]+')
_TITLE_SCOPE_MAX_LINES = 3


def extract_title_match_scope(text: Optional[str]) -> str:
    """追剧大名单匹配用的「标题域」：消息头部的标题/集数行 + 全文 #标签。

    大名单词条是机器批量生成的（榜单抓取 + 季数后缀剥离），难免出现
    「重生」「潜伏」这类本身是常用词的短标题；若对整条 caption 做子串匹配，
    简介里出现该词（如“意外重生在封神大战之前”）就会误中不相关的剧。
    因此大名单词条只在标题域匹配；用户自定义黑白名单仍走全文匹配。
    """
    if not text:
        return ""
    raw = str(text)
    scope_lines: List[str] = []
    for line in raw.splitlines():
        line = line.strip()
        if not line:
            continue
        # 首个非空行的 📺 也可能是剧名图标。只取这一行，仍排除「📺 TMDB」等元数据。
        if not scope_lines and line.startswith("📺"):
            title = line[1:].lstrip("\ufe0f").strip()
            if title and not _tm()._DRAMA_BODY_LINE_RE.match(title):
                scope_lines.append(title)
            break
        if _tm()._DRAMA_BODY_LINE_RE.match(line):
            break
        scope_lines.append(line)
        if len(scope_lines) >= _tm()._TITLE_SCOPE_MAX_LINES:
            break
    tags = _tm()._HASHTAG_RE.findall(raw)
    if tags:
        scope_lines.append(" ".join(tags))
    return "\n".join(scope_lines)


def _evaluate_channel_whitelists(
    message_text: str,
    channel_whitelist,
    tv_whitelist,
    tv_drama_whitelist,
    *,
    require_drama_library: bool = False,
) -> Tuple[bool, bool, str]:
    """Require each configured whitelist source to match independently.

    tv_whitelist（全局/频道自定义关键词）走全文匹配；
    tv_drama_whitelist（追剧大名单词条）只在标题域匹配，防短标题误中简介正文。
    当频道开启了追剧大名单（require_drama_library=True）但大名单为空且没有自定义
    TV 白名单时，按 fail-closed 拒绝放行，避免空名单把整频道电影全部解锁。
    """
    text = str(message_text or "")
    text_lower = text.lower()
    channel_keywords = _tm()._normalize_keyword_list(channel_whitelist)
    tv_keywords = _tm()._normalize_keyword_list(tv_whitelist)
    drama_keywords = _tm()._normalize_keyword_list(tv_drama_whitelist)

    def matches_any(keywords: List[str], target: str, target_lower: str) -> bool:
        return bool(target) and any(
            _tm().match_keyword(keyword, target, target_lower) for keyword in keywords
        )

    channel_hit = matches_any(channel_keywords, text, text_lower)
    if channel_keywords and not channel_hit:
        # 频道白名单未命中时直接短路，免去 300+ 条追剧大名单扫描
        return False, False, "channel"
    if require_drama_library and not tv_keywords and not drama_keywords:
        return False, False, "tv"
    tv_hit = matches_any(tv_keywords, text, text_lower)
    drama_scope = _tm().extract_title_match_scope(text) if drama_keywords else ""
    drama_hit = matches_any(drama_keywords, drama_scope, drama_scope.lower())

    if (tv_keywords or drama_keywords) and not (tv_hit or drama_hit):
        return False, drama_hit, "tv"
    return True, drama_hit, ""


async def _extract_message_text_for_filter(msg, chat_id: int) -> str:
    message_text_for_filter = msg.message or ""
    if message_text_for_filter:
        return message_text_for_filter
    if not msg.grouped_id:
        return ""
    try:
        nearby_msgs = await _tm().client.get_messages(
            chat_id,
            limit=50,
            min_id=max(msg.id - 20, 0),
            max_id=msg.id + 20
        )
        nearby_msgs = list(nearby_msgs) if nearby_msgs else []
        for m in nearby_msgs:
            if m.grouped_id == msg.grouped_id and m.message:
                return m.message or ""
    except Exception:
        pass
    return ""


def _build_tv_whitelist_for_channel(channel_id: int, channel_filters_cfg: dict, use_drama_library: bool = True) -> List[str]:
    if not isinstance(channel_filters_cfg, dict):
        return []
    channel_filters = channel_filters_cfg.get('channels', {}) if isinstance(channel_filters_cfg, dict) else {}
    channel_rule = channel_filters.get(str(channel_id), {}) if isinstance(channel_filters, dict) else {}
    global_rule = channel_filters_cfg.get('global', {}) if isinstance(channel_filters_cfg, dict) else {}
    drama_rule = channel_filters_cfg.get('drama', {}) if isinstance(channel_filters_cfg, dict) else {}
    return (
        _tm()._normalize_keyword_list(global_rule.get('whitelist'))
        + _tm()._normalize_keyword_list(channel_rule.get('whitelist'))
        + (_tm()._drama_whitelist_terms(drama_rule) if use_drama_library else [])
    )


_PROMO_LINE_RE = re.compile(
    r'(?:关注|订阅|点击|更多资源|更多精彩|防失联|防走丢|商务合作|广告招租|投稿|进群|交流群|福利群|备份群|导航|私信|免费看|解锁完整版|完整版链接|点击下方)',
    re.IGNORECASE,
)
_PROMO_TAIL_RE = re.compile(
    r'[\s\-_|｜·•]*(?:关注频道|点击订阅|更多资源|防失联|防走丢|商务合作|完整版(?:见|在)?评论区|投稿).*$',
    re.IGNORECASE,
)
_HASHTAG_INLINE_RE = re.compile(r'#[^\s#]+')
_TRIM_EDGE_CHARS = " \t\r\n._-—–·•|/\\:;,.!?，。！？；：、()（）[]【】《》\"'“”‘’"
_COLLAPSE_PUNCT_RE = re.compile(r'[\-_]{2,}')


def _trim_utf8_chars(text: str, max_chars: int = 50, max_bytes: int = 150) -> str:
    text = (text or '').strip()
    if len(text) > max_chars:
        text = text[:max_chars].rstrip()
    while text and len(text.encode('utf-8')) > max_bytes:
        text = text[:-1].rstrip()
    return text.strip(_TRIM_EDGE_CHARS)


def build_clean_video_stem(
    message_text: str = "",
    original_filename: str = "",
    channel_name: str = "",
    msg_id: int = 0,
    date_obj=None,
    limit: int = 50,
) -> str:
    """生成干净易读的视频文件名（不含扩展名）。

    优先级：
    1) 消息正文首条有效标题行（去 URL/@/#标签/引流词/emoji/多余符号）
    2) 清洗后的原始文件名
    3) 兜底：{频道简称}_{YYYYMMDD}_{msg_id}
    """
    if message_text:
        raw_lines = [ln.strip() for ln in re.split(r'[\r\n]+', str(message_text)) if ln.strip()]
        for raw_line in raw_lines:
            cleaned = _tm()._URL_HTTP_RE.sub('', raw_line)
            cleaned = _tm()._URL_WWW_RE.sub('', cleaned)
            cleaned = _tm()._URL_TG_RE.sub('', cleaned)
            cleaned = _tm()._MENTION_RE.sub('', cleaned)
            cleaned = _HASHTAG_INLINE_RE.sub('', cleaned)
            cleaned = _PROMO_TAIL_RE.sub('', cleaned)
            cleaned = sanitize_filename(cleaned, limit=max(limit, 80))
            cleaned = re.sub(r'[【】\[\]]+', ' ', cleaned)
            cleaned = _COLLAPSE_PUNCT_RE.sub(' ', cleaned)
            cleaned = _tm()._MULTI_WS_RE.sub(' ', cleaned).strip(_TRIM_EDGE_CHARS)
            if not cleaned:
                continue
            if _PROMO_LINE_RE.search(raw_line) and len(cleaned) <= 24:
                continue
            stem = _trim_utf8_chars(cleaned, max_chars=limit, max_bytes=150)
            if stem:
                return stem

    if original_filename:
        raw_stem = os.path.splitext(str(original_filename))[0]
        cleaned = _HASHTAG_INLINE_RE.sub('', raw_stem)
        cleaned = sanitize_filename(cleaned, limit=max(limit, 80))
        cleaned = _COLLAPSE_PUNCT_RE.sub(' ', cleaned)
        cleaned = _tm()._MULTI_WS_RE.sub(' ', cleaned).strip(_TRIM_EDGE_CHARS)
        stem = _trim_utf8_chars(cleaned, max_chars=limit, max_bytes=150)
        if stem:
            return stem

    import datetime as _dt
    dt = date_obj if isinstance(date_obj, _dt.datetime) else _dt.datetime.now()
    date_tag = dt.strftime('%Y%m%d')
    ch = sanitize_filename(str(channel_name or ''), limit=24)
    ch = _HASHTAG_INLINE_RE.sub('', ch)
    ch = _tm()._MULTI_WS_RE.sub('', ch).strip(_TRIM_EDGE_CHARS)
    ch = _trim_utf8_chars(ch, max_chars=12, max_bytes=36) or 'tg'
    if msg_id:
        return f"{ch}_{date_tag}_{msg_id}"
    return f"{ch}_{date_tag}"

__all__ = [
    "_CTRL_WS_RE",
    "_DRAMA_BODY_LINE_RE",
    "_HASHTAG_RE",
    "_ILLEGAL_FILENAME_RE",
    "_KEYWORD_NOISE_WORDS",
    "_KEYWORD_STOPWORDS",
    "_MENTION_RE",
    "_MULTI_WS_RE",
    "_REGEX_META_CHARS",
    "_SEP_PUNCT_RE",
    "_SINGLE_CJK_RE",
    "_TITLE_SCOPE_MAX_LINES",
    "_TOKEN_WORD_RE",
    "_URL_HTTP_RE",
    "_URL_TG_RE",
    "_URL_WWW_RE",
    "_build_tv_whitelist_for_channel",
    "_compile_keyword_regex",
    "_evaluate_channel_whitelists",
    "_extract_message_text_for_filter",
    "_normalize_keyword_list",
    "extract_keywords",
    "extract_title_match_scope",
    "match_keyword",
    "sanitize_filename",
    "build_clean_video_stem",
]
