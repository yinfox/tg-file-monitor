"""Drama calendar management, MoviePilot sync/gap-download, and TMDB matching service.

Extracted from ``app/app.py`` while preserving full symbol compatibility via
re-exports in ``app/app.py``.
"""

from __future__ import annotations

import datetime
import json
import os
import re
import sys
import threading
import uuid
from typing import List, Optional, Set


def _app():
    mod = sys.modules.get("app.app")
    if mod is None:
        import app.app as mod
    return mod


def _normalize_drama_sources(raw_sources):
    if isinstance(raw_sources, str):
        candidates = [item.strip() for item in raw_sources.split(',')]
    elif isinstance(raw_sources, (list, tuple, set)):
        candidates = [str(item).strip() for item in raw_sources]
    else:
        candidates = []

    normalized = []
    seen = set()
    for item in candidates:
        if not item or item not in _app().DRAMA_SOURCE_CHOICES:
            continue
        if item == 'all':
            return ['all']
        if item not in seen:
            normalized.append(item)
            seen.add(item)
    return normalized or ['calendar']


def _drama_sources_csv(raw_sources) -> str:
    return ','.join(_normalize_drama_sources(raw_sources))


def _drama_cfg_int(cfg, key: str, default: int, *, min_value=None, max_value=None) -> int:
    """Safely read an integer from config without swallowing explicit 0 via ``or``."""
    raw_value = cfg.get(key) if isinstance(cfg, dict) and key in cfg else None
    if raw_value is None or str(raw_value).strip() == "":
        raw_value = default
    try:
        value = int(str(raw_value).strip())
    except Exception:
        value = int(default)
    if min_value is not None:
        value = max(min_value, value)
    if max_value is not None:
        value = min(max_value, value)
    return value


def _parse_drama_form_int(form, field_name: str, current_value, default_value: int, min_value=None, max_value=None) -> int:
    raw_value = form.get(field_name) if field_name in form else current_value
    if raw_value is None or str(raw_value).strip() == "":
        raw_value = default_value
    try:
        value = int(str(raw_value).strip())
    except Exception:
        value = int(default_value)
    if min_value is not None:
        value = max(min_value, value)
    if max_value is not None:
        value = min(max_value, value)
    return value


def _drama_linkage_cfg_from_form(base: dict, form) -> dict:
    drama = dict(base or {})

    finish_mode = str(
        form.get("drama_finish_detect_mode")
        if "drama_finish_detect_mode" in form
        else drama.get("finish_detect_mode", "hybrid")
    ).strip().lower()
    if finish_mode not in ("keyword", "tmdb", "hybrid"):
        finish_mode = "hybrid"
    drama["finish_detect_mode"] = finish_mode

    if "drama_tmdb_api_key" in form:
        drama["tmdb_api_key"] = (form.get("drama_tmdb_api_key") or "").strip()
    if "drama_tmdb_language" in form:
        drama["tmdb_language"] = (form.get("drama_tmdb_language") or "").strip() or "zh-CN"
    if "drama_tmdb_region" in form:
        drama["tmdb_region"] = (form.get("drama_tmdb_region") or "").strip() or "CN"

    drama["tmdb_year_tolerance"] = _parse_drama_form_int(
        form,
        "drama_tmdb_year_tolerance",
        drama.get("tmdb_year_tolerance", 2),
        2,
        min_value=0,
    )
    drama["tmdb_min_score"] = _parse_drama_form_int(
        form,
        "drama_tmdb_min_score",
        drama.get("tmdb_min_score", 70),
        70,
        min_value=1,
    )
    drama["remove_finished_after_days"] = _parse_drama_form_int(
        form,
        "drama_remove_finished_after_days",
        drama.get("remove_finished_after_days", -1),
        -1,
    )
    drama["stale_finished_days"] = _parse_drama_form_int(
        form,
        "drama_stale_finished_days",
        drama.get("stale_finished_days", 14),
        14,
        min_value=0,
    )

    moviepilot_sync = dict(drama.get("moviepilot_sync") or {})
    default_moviepilot_sync = _app()._default_moviepilot_sync_config()
    moviepilot_fields_present = any(
        field_name in form
        for field_name in (
            "drama_moviepilot_sync_enabled",
            "drama_moviepilot_base_url",
            "drama_moviepilot_api_token",
            "drama_moviepilot_timeout_seconds",
        )
    )
    if moviepilot_fields_present:
        moviepilot_sync["enabled"] = form.get("drama_moviepilot_sync_enabled") == "on"
        if "drama_moviepilot_base_url" in form:
            moviepilot_sync["base_url"] = (form.get("drama_moviepilot_base_url") or "").strip()
        if "drama_moviepilot_api_token" in form:
            moviepilot_sync["api_token"] = (form.get("drama_moviepilot_api_token") or "").strip()
        moviepilot_sync["timeout_seconds"] = _parse_drama_form_int(
            form,
            "drama_moviepilot_timeout_seconds",
            moviepilot_sync.get("timeout_seconds", default_moviepilot_sync["timeout_seconds"]),
            default_moviepilot_sync["timeout_seconds"],
            min_value=3,
            max_value=120,
        )
    drama["moviepilot_sync"] = moviepilot_sync
    return drama


def _load_drama_calendar_state() -> dict:
    if not _app().DRAMA_CALENDAR_STATE_FILE or not os.path.exists(_app().DRAMA_CALENDAR_STATE_FILE):
        return {'records': []}
    try:
        with open(_app().DRAMA_CALENDAR_STATE_FILE, 'r', encoding='utf-8') as f:
            data = json.load(f)
        if isinstance(data, dict) and isinstance(data.get('records'), list):
            return data
    except Exception:
        pass
    return {'records': []}


def _save_drama_calendar_state(state: dict) -> None:
    try:
        os.makedirs(os.path.dirname(_app().DRAMA_CALENDAR_STATE_FILE) or '.', exist_ok=True)
        with open(_app().DRAMA_CALENDAR_STATE_FILE, 'w', encoding='utf-8') as f:
            json.dump(state, f, ensure_ascii=False, indent=2)
    except Exception:
        pass


def _merge_regex_values(existing_value: str, add_value: str, remove_values: list) -> str:
    return _app()._drama_env_utils.merge_regex_values(existing_value, add_value, remove_values)


def _label_for_source_tag(source_tag: str) -> str:
    custom_prefix = "custom:"
    if isinstance(source_tag, str) and source_tag.startswith(custom_prefix):
        name = source_tag[len(custom_prefix):].strip()
        return f'自定义：{name}' if name else '自定义分类'
    base_labels = {
        'calendar': '自定义源',
        'maoyan': '猫眼',
        'maoyan_web_heat': '猫眼网播·剧集',
        'maoyan_web_movie': '猫眼网播·网络电影',
        'douban': '豆瓣美剧',
        'douban_asia': '豆瓣日韩',
        'douban_domestic': '豆瓣国产剧',
        'douban_variety': '豆瓣综艺',
        'douban_animation': '豆瓣动漫',
        'mp_ranking': 'MP推荐榜',
        'mp_ranking_movie': 'MP推荐榜·电影',
        'mp_ranking_tv': 'MP推荐榜·剧集',
        'mp_ranking_animation': 'MP推荐榜·动漫',
        'mp_ranking_variety': 'MP推荐榜·综艺',
        'all': '全部来源',
        _app().TV_FILTERS_HISTORY_SOURCE_TAG: '历史订阅源',
        'manual': '手动/未归档',
        'key': '全部自动值',
    }
    tag = (source_tag or '').strip()
    if not tag:
        return '未知来源'
    if tag in base_labels:
        return base_labels[tag]
    if ',' in tag:
        parts = [p.strip() for p in tag.split(',') if p.strip()]
        labels = [base_labels.get(p, p) for p in parts]
        return '合并：' + ' + '.join(labels)
    return f'来源：{tag}'


def _short_source_label(source_tag: str) -> str:
    """海报墙卡片用的来源短标签：一张卡可能带双来源，长标签（MP推荐榜·电影）
    并排两个太挤，主人要求只区分「MP源 / 自源」。"""
    tag = (source_tag or '').strip()
    if tag.startswith('mp_ranking'):
        return 'MP源'
    if tag == 'calendar':
        return '自源'
    if tag == 'manual':
        return '手动'
    return _label_for_source_tag(tag)


def _is_custom_source_tag(tag: str) -> bool:
    return isinstance(tag, str) and tag.startswith('custom:')


def _normalize_custom_source_tag(name: str) -> str:
    cleaned = (name or '').strip()
    if not cleaned:
        return ''
    return f'custom:{cleaned}'


def _default_tv_channel_filters():
    return {
        "global": {"whitelist": [], "blacklist": []},
        "drama": {"whitelist": []},
        "channels": {},
    }


def _collect_state_source_norms(state: dict) -> dict:
    source_titles = state.get('source_titles') if isinstance(state, dict) else None
    if not isinstance(source_titles, dict):
        source_titles = {}
    norms_by_source = {}
    tv_abs = os.path.abspath(_app().TV_CHANNEL_FILTERS_FILE)
    for env_path, env_entry in source_titles.items():
        if not isinstance(env_entry, dict):
            continue
        for key, key_entry in env_entry.items():
            if not isinstance(key_entry, dict):
                continue
            if str(key) == _app().TV_FILTERS_STATE_KEY and os.path.abspath(str(env_path)) == tv_abs:
                continue
            for source_tag, titles in key_entry.items():
                if not isinstance(titles, list):
                    continue
                tag = str(source_tag or '').strip() or 'manual'
                norm_set = norms_by_source.setdefault(tag, set())
                for t in titles:
                    norm = _app()._normalize_title_for_match(t)
                    if norm:
                        norm_set.add(norm)
    records = state.get('records') if isinstance(state, dict) else None
    if isinstance(records, list):
        for rec in records:
            if not isinstance(rec, dict):
                continue
            source_tag = str(rec.get('source') or '').strip() or 'manual'
            value = str(rec.get('value') or '')
            titles = _app()._extract_titles_from_regex_value(value)
            if not titles:
                continue
            norm_set = norms_by_source.setdefault(source_tag, set())
            for t in titles:
                norm = _app()._normalize_title_for_match(t)
                if norm:
                    norm_set.add(norm)
    return norms_by_source


def _load_tv_filters_source_map_from_state(state: dict) -> dict:
    if not isinstance(state, dict):
        return {}
    source_titles_state = state.get('source_titles')
    if not isinstance(source_titles_state, dict):
        return {}
    tv_abs = os.path.abspath(_app().TV_CHANNEL_FILTERS_FILE)
    env_entry = source_titles_state.get(tv_abs)
    if not isinstance(env_entry, dict):
        return {}
    key_entry = env_entry.get(_app().TV_FILTERS_STATE_KEY)
    if not isinstance(key_entry, dict):
        return {}
    return key_entry


def _apply_tv_filters_source_norms(
    state: dict,
    titles: list,
    raw_entries: list,
    source_norms: dict,
    unmatched_tag: str = 'manual',
    allow_unmatched: bool = False,
) -> dict:
    if not titles or not source_norms:
        return {}
    base_order = [
        'calendar',
        'maoyan',
        'maoyan_web_heat',
        'maoyan_web_movie',
        'douban',
        'douban_asia',
        'douban_domestic',
        'douban_variety',
        'douban_animation',
        'mp_ranking',
        'mp_ranking_movie',
        'mp_ranking_tv',
        'mp_ranking_animation',
        'mp_ranking_variety',
        'all',
    ]
    custom_tags = []
    for tag in source_norms.keys():
        if _is_custom_source_tag(tag):
            custom_tags.append(tag)
    custom_tags = sorted(custom_tags, key=lambda x: x or '')
    history_tags = [_app().TV_FILTERS_HISTORY_SOURCE_TAG] if _app().TV_FILTERS_HISTORY_SOURCE_TAG in source_norms else []
    order = base_order + custom_tags + history_tags
    per_source_titles = {}
    matched = False
    for title in titles:
        norm = _app()._normalize_title_for_match(title)
        if not norm:
            continue
        assigned = None
        for tag in order:
            if norm in source_norms.get(tag, set()):
                assigned = tag
                matched = True
                break
        if not assigned:
            assigned = unmatched_tag or 'manual'
        per_source_titles.setdefault(assigned, []).append(title)

    if raw_entries:
        per_source_titles.setdefault('manual', [])

    if not matched and not allow_unmatched:
        return {}

    source_titles_state = state.get('source_titles') if isinstance(state, dict) else None
    if not isinstance(source_titles_state, dict):
        source_titles_state = {}
    tv_abs = os.path.abspath(_app().TV_CHANNEL_FILTERS_FILE)
    env_entry = source_titles_state.get(tv_abs)
    if not isinstance(env_entry, dict):
        env_entry = {}
    env_entry[_app().TV_FILTERS_STATE_KEY] = dict(per_source_titles)
    source_titles_state[tv_abs] = env_entry
    state['source_titles'] = source_titles_state
    _app()._save_drama_calendar_state(state)
    return per_source_titles


def _backfill_tv_filters_source_titles_from_map(state: dict, titles: list, raw_entries: list, source_title_map: dict) -> dict:
    if not titles:
        return {}
    norms_by_source = {}
    for tag, values in (source_title_map or {}).items():
        if not isinstance(values, list):
            continue
        tag_name = str(tag or '').strip() or 'manual'
        norm_set = norms_by_source.setdefault(tag_name, set())
        for t in values:
            norm = _app()._normalize_title_for_match(t)
            if norm:
                norm_set.add(norm)
    # Keep historical assignments for titles that have fallen out of the latest
    # source lists but are still retained in the whitelist.
    existing_map = _load_tv_filters_source_map_from_state(state)
    for tag, values in (existing_map or {}).items():
        tag_name = str(tag or '').strip() or _app().TV_FILTERS_HISTORY_SOURCE_TAG
        if tag_name in {'manual', 'unknown', 'key'}:
            continue
        if not isinstance(values, list):
            continue
        norm_set = norms_by_source.setdefault(tag_name, set())
        for t in values:
            norm = _app()._normalize_title_for_match(t)
            if norm:
                norm_set.add(norm)
    return _apply_tv_filters_source_norms(
        state,
        titles,
        raw_entries,
        norms_by_source,
        unmatched_tag=_app().TV_FILTERS_HISTORY_SOURCE_TAG,
        allow_unmatched=True,
    )


def _build_tv_filters_edit_view() -> tuple:
    """名单编辑视图：从追剧总名单 drama_library.json 按来源分组。"""
    errors = []
    data = _app().drama_library.load_library(_app().DRAMA_LIBRARY_FILE)
    items = [it for it in (data.get('items') or []) if isinstance(it, dict)]

    # 来源 -> 条目标题（含状态标注）
    source_items_map: dict = {}
    for item in items:
        title = str(item.get('title') or '').strip()
        if not title:
            continue
        sources = [str(s or '').strip() for s in (item.get('sources') or []) if str(s or '').strip()]
        if not sources:
            sources = ['manual']
        for tag in sources:
            source_items_map.setdefault(tag, []).append(item)

    sources_map = {}
    group_index = 0

    def _ensure_source(tag: str) -> dict:
        if tag not in sources_map:
            sources_map[tag] = {
                'tag': tag,
                'label': _label_for_source_tag(tag),
                'env_groups': [],
            }
        return sources_map[tag]

    for tag, group_items in source_items_map.items():
        group_index += 1
        source_entry = _ensure_source(tag)
        titles = [str(it.get('title') or '').strip() for it in group_items]
        group = {
            'id': f'tv{group_index}',
            'tag': tag,
            'env_path': _app().DRAMA_LIBRARY_FILE,
            'env_display': os.path.basename(_app().DRAMA_LIBRARY_FILE),
            'titles': titles,
            'items': [
                {
                    'title': str(it.get('title') or '').strip(),
                    'tmdbid': it.get('tmdbid'),
                    'category': it.get('category') or '',
                    'media_type': it.get('media_type') or '',
                    'year': it.get('year') or '',
                    'status': it.get('status') or '',
                    'sources': it.get('sources') or [],
                }
                for it in group_items
            ],
        }
        group['allow_add'] = (tag == 'manual' or _is_custom_source_tag(tag))
        source_entry['env_groups'].append(group)

    order = [
        'calendar',
        'maoyan',
        'maoyan_web_heat',
        'maoyan_web_movie',
        'douban',
        'douban_asia',
        'douban_domestic',
        'douban_variety',
        'douban_animation',
        'mp_ranking',
        'mp_ranking_movie',
        'mp_ranking_tv',
        'mp_ranking_animation',
        'mp_ranking_variety',
        'all',
        _app().TV_FILTERS_HISTORY_SOURCE_TAG,
        'manual',
        'key',
        'unknown',
    ]

    def _source_sort(item: dict) -> tuple:
        tag = item.get('tag')
        return (order.index(tag) if tag in order else len(order), item.get('label') or '')

    sources = sorted(sources_map.values(), key=_source_sort)
    return sources, errors


def _build_drama_library_merged_view() -> dict:
    """合并大名单视图：drama_library.json 全部条目按标题去重后平铺，附来源/类型标签供前端筛选。"""
    data = _app().drama_library.load_library(_app().DRAMA_LIBRARY_FILE)
    items = []
    source_tags = []
    seen_tags = set()
    for it in (data.get('items') or []):
        if not isinstance(it, dict):
            continue
        title = str(it.get('title') or '').strip()
        if not title:
            continue
        sources = [str(s or '').strip() for s in (it.get('sources') or []) if str(s or '').strip()]
        if not sources:
            sources = ['manual']
        for tag in sources:
            if tag not in seen_tags:
                seen_tags.add(tag)
                source_tags.append(tag)
        items.append({
            'title': title,
            'tmdbid': it.get('tmdbid'),
            'category': it.get('category') or '',
            'media_type': it.get('media_type') or '',
            'year': it.get('year') or '',
            'status': it.get('status') or '',
            'aliases': [str(a or '').strip() for a in (it.get('aliases') or []) if str(a or '').strip()],
            'finished_at': it.get('finished_at') or '',
            'sources': sources,
            'source_labels': [_label_for_source_tag(t) for t in sources],
            # 富字段透传：海报墙按 region 筛选、清单条目自带海报/在播状态直接展示
            'region': it.get('region') or '',
            'poster': it.get('poster') or '',
            'air_status': it.get('air_status') or '',
            'first_air_date': it.get('first_air_date') or '',
            'last_air_date': it.get('last_air_date') or '',
        })
    items.sort(key=lambda x: x['title'].lower())
    tag_order = [
        'calendar', 'maoyan', 'maoyan_web_heat', 'maoyan_web_movie', 'douban', 'douban_asia',
        'douban_domestic', 'douban_variety', 'douban_animation',
        'mp_ranking', 'mp_ranking_tv', 'mp_ranking_movie', 'mp_ranking_animation', 'mp_ranking_variety', 'all',
        _app().TV_FILTERS_HISTORY_SOURCE_TAG, 'manual', 'key', 'unknown',
    ]
    source_tags.sort(key=lambda t: (tag_order.index(t) if t in tag_order else len(tag_order), t))
    return {
        'items': items,
        'source_tags': [{'tag': t, 'label': _label_for_source_tag(t)} for t in source_tags],
    }


def _collect_removed_titles(before_titles: list, after_titles: list) -> list:
    return _app()._drama_env_utils.collect_removed_titles(before_titles, after_titles)


def _collect_added_titles(before_titles: list, after_titles: list) -> list:
    return _app()._drama_env_utils.collect_added_titles(before_titles, after_titles)


def _normalize_moviepilot_base_url(base_url: str) -> str:
    return _app()._drama_env_utils.normalize_moviepilot_base_url(base_url)


def _resolve_moviepilot_sync_runtime(drama_cfg: dict) -> dict:
    moviepilot_cfg = drama_cfg.get('moviepilot_sync') if isinstance(drama_cfg, dict) else {}
    if not isinstance(moviepilot_cfg, dict):
        moviepilot_cfg = {}
    enabled = bool(moviepilot_cfg.get('enabled', False))
    base_url = _normalize_moviepilot_base_url(
        moviepilot_cfg.get('base_url') or os.environ.get('MOVIEPILOT_BASE_URL') or ''
    )
    api_token = (moviepilot_cfg.get('api_token') or os.environ.get('MOVIEPILOT_API_TOKEN') or '').strip()
    try:
        timeout = max(3, min(120, int(moviepilot_cfg.get('timeout_seconds', 15) or 15)))
    except Exception:
        timeout = 15
    return {
        "enabled": enabled,
        "base_url": base_url,
        "api_token": api_token,
        "timeout": timeout,
    }


def _moviepilot_torrent_episode_coverage(torrent: dict, season: int) -> tuple[set, bool]:
    """Return explicitly covered episodes and whether this looks like a season pack."""
    text = " ".join([
        str((torrent or {}).get("title") or ""),
        str((torrent or {}).get("description") or ""),
    ]).upper()
    target_season = max(1, int(season or 1))
    # 季标识支持 S04 / Season 4 / S01-04（范围）等形式；范围展开后，
    # 「Heroes S01-04 Complete」这类全季大包才能正确命中其中的目标季。
    season_numbers = set()
    for season_match in re.finditer(
            r"(?<![A-Z0-9])S(?:EASON)?[ ._-]*([0-9]{1,2})(?:[ ._-]*(?:-|~|TO)[ ._-]*(?:S(?:EASON)?[ ._-]*)?([0-9]{1,2}))?(?![0-9])",
            text):
        range_start = int(season_match.group(1))
        range_finish = int(season_match.group(2) or range_start)
        if range_start > range_finish:
            range_start, range_finish = range_finish, range_start
        if range_finish - range_start <= 25:
            season_numbers.update(range(range_start, range_finish + 1))
        else:
            season_numbers.add(range_start)
    season_matches = sorted(season_numbers)
    if season_matches and target_season not in season_matches:
        return set(), False

    episodes = set()
    # S01E02-E05 / S01E02~05 / S01E02E03 are common tracker naming forms.
    season_blocks = list(re.finditer(r"S(?:EASON)?[ ._-]*([0-9]{1,2})", text))
    for index, match in enumerate(season_blocks):
        if int(match.group(1)) != target_season:
            continue
        end = season_blocks[index + 1].start() if index + 1 < len(season_blocks) else len(text)
        block = text[match.end():end]
        for range_match in re.finditer(r"(?<![A-Z])E(?:P)?[ ._-]*([0-9]{1,3})(?:[ ._-]*(?:-|~|TO)[ ._-]*(?:E(?:P)?[ ._-]*)?([0-9]{1,3}))?", block):
            start = int(range_match.group(1))
            finish = int(range_match.group(2) or start)
            if 0 < start <= finish <= 999 and finish - start <= 200:
                episodes.update(range(start, finish + 1))

    # A resource that names the target season but no episode is a season pack in
    # MoviePilot search results (for example Show.S01.1080p.WEB-DL).
    season_pack = bool(target_season in season_matches and not episodes)
    return episodes, season_pack


def _moviepilot_normalize_media_title(value: str) -> str:
    """Normalize a media title for identity comparison.

    Punctuation, spacing, a leading article and trailing year/season markers are
    removed, so "Heroes (2006)" and "heroes" compare equal while
    "The Heroes Of The Water Margin" stays distinct from "Heroes".
    """
    text = str(value or "").strip().lower()
    text = re.sub(r"[\[\]【】()（）<>《》{}'\"“”‘’:：,，.。、/\\|_\-–—+&*!?！？;；~]", " ", text)
    text = re.sub(r"第\s*\d{1,2}\s*[季部]", " ", text)
    text = re.sub(r"\bseason\s*\d{1,2}\b", " ", text)
    text = re.sub(r"\bs\d{1,2}\b", " ", text)
    text = re.sub(r"\b(?:19|20)\d{2}\b", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    if text.startswith("the "):
        text = text[4:].strip()
    return text.replace(" ", "")


def _moviepilot_acceptable_titles(title: str, original_title: str = "") -> list:
    titles = []
    for value in (str(title or "").strip(), str(original_title or "").strip()):
        normalized = _moviepilot_normalize_media_title(value)
        if normalized and normalized not in titles:
            titles.append(normalized)
    return titles


def _moviepilot_tmdb_enriched_titles(drama_cfg: dict, tmdb_id: str, accepted_titles=None) -> list:
    """Enrich accepted identity titles with TMDB zh/en names and the original name.

    Emby 刮削经常只填中文名（OriginalTitle 也写成中文），而 MoviePilot 识别出的
    往往是 TMDB 英文名——例如「重生之门」被识别为「Be Reborn(2022)」，纯按
    中文名校验会把正主误判成错配。条目不携带 TMDB ID 或未配置 TMDB Key 时
    保持原样，不产生额外请求。
    """
    titles = list(accepted_titles or [])
    tmdb_id = str(tmdb_id or "").strip()
    tmdb_api_key = str((drama_cfg or {}).get("tmdb_api_key")
                       or os.environ.get("TMDB_API_KEY") or "").strip()
    if not tmdb_id or not tmdb_api_key:
        return titles
    for language in ("zh-CN", "en-US"):
        detail = _app()._tmdb_fetch_tv_detail(tmdb_api_key, tmdb_id, language=language)
        if not isinstance(detail, dict):
            continue
        for value in (detail.get("name"), detail.get("original_name")):
            normalized = _moviepilot_normalize_media_title(value)
            if normalized and normalized not in titles:
                titles.append(normalized)
    return titles


def _moviepilot_tmdb_accepted_years(drama_cfg: dict, tmdb_id: str) -> set:
    """剧集资源的可接受年份区间（剧首播年 ~ 剧终年+1，含跨年宽容）。

    单季资源在 MP 里的识别年份通常是「该季播出年」（Heroes S04 → 2009），
    而 Emby 条目的 ProductionYear 是「剧首播年」（2006）。纯按剧年单值比对
    会把正主单季资源误杀。有 TMDB ID 时用 first_air_date~last_air_date(+1)
    放宽为区间校验；无 TMDB 数据时返回空集合，调用方维持原有单年比对。
    """
    years = set()
    tmdb_id = str(tmdb_id or "").strip()
    api_key = str((drama_cfg or {}).get("tmdb_api_key")
                  or os.environ.get("TMDB_API_KEY") or "").strip()
    if not tmdb_id or not api_key:
        return years
    detail = _app()._tmdb_fetch_tv_detail(api_key, tmdb_id, language="en-US")
    if not isinstance(detail, dict):
        return years

    def _year_of(value) -> int:
        match = re.match(r"(\d{4})", str(value or ""))
        return int(match.group(1)) if match else 0

    first_year = _year_of(detail.get("first_air_date"))
    last_year = _year_of(detail.get("last_air_date")) or first_year
    if first_year:
        for value in range(first_year, max(first_year, last_year) + 2):
            years.add(str(value))
    return years


def _moviepilot_tmdb_season_episode_count(drama_cfg: dict, tmdb_id: str, season_num: int) -> int:
    """TMDB 季的总集数（用于整季包拆包后的下载体积预估）；查不到返回 0。"""
    tmdb_id = str(tmdb_id or "").strip()
    api_key = str((drama_cfg or {}).get("tmdb_api_key")
                  or os.environ.get("TMDB_API_KEY") or "").strip()
    if not tmdb_id or not api_key:
        return 0
    detail = _app()._tmdb_fetch_tv_detail(api_key, tmdb_id, language="en-US")
    if not isinstance(detail, dict):
        return 0
    for season in detail.get("seasons") or []:
        if not isinstance(season, dict):
            continue
        try:
            if int(season.get("season_number") or -1) == int(season_num):
                return max(0, int(season.get("episode_count") or 0))
        except (TypeError, ValueError):
            continue
    return 0


def _moviepilot_pack_file_selection_enabled(gap_cfg: dict) -> bool:
    """拆包开关：moviepilot_pack_file_selection=false 关闭，默认开启。"""
    flag = (gap_cfg or {}).get("moviepilot_pack_file_selection")
    return not (flag is not None and str(flag).strip().lower() in ("0", "false", "no", "off", "关", "否"))


def _moviepilot_identity_label(torrent: dict, meta_info: dict) -> str:
    name = str((meta_info or {}).get("cn_name") or (meta_info or {}).get("name")
               or (torrent or {}).get("title") or "").strip()[:40]
    media_year = str((meta_info or {}).get("year") or "").strip()
    return f"{name}({media_year})" if media_year else name


def _moviepilot_filter_identity(rows, *, expected_tmdb_id: str = "",
                                accepted_titles=None, expected_year: str = "",
                                accepted_years=None):
    """Split MoviePilot search contexts into identity-verified torrents and rejected ones.

    MoviePilot's title search is a media-title recognition endpoint, not a full
    text match: searching 「英雄」 also returns 蜘蛛侠 and 水浒英雄谱 releases.
    Downloading whatever happens to cover the wanted episodes therefore pulls in
    unrelated shows, so every candidate must prove its identity first.
    """
    accepted = list(accepted_titles or [])
    expected_tmdb_id = str(expected_tmdb_id or "").strip()
    expected_year = str(expected_year or "").strip()
    contexts = []
    verifiable = False
    for item in rows or []:
        if not isinstance(item, dict):
            continue
        torrent = item if item.get("title") else item.get("torrent_info")
        if not isinstance(torrent, dict) or not torrent.get("title"):
            continue
        normalized_torrent = dict(torrent)
        meta_info = item.get("meta_info") if isinstance(item.get("meta_info"), dict) else {}
        # 注意不要覆盖同名参数 tmdb_id（那是 Emby 条目的期望身份）。
        meta_tmdb_id = meta_info.get("tmdbid")
        if meta_tmdb_id and not normalized_torrent.get("tmdbid"):
            normalized_torrent["tmdbid"] = meta_tmdb_id
        media_source = str(normalized_torrent.get("media_source") or "").strip().lower()
        torrent_tmdb = str(normalized_torrent.get("tmdbid") or "").strip()
        if not torrent_tmdb and media_source in ("themoviedb", "tmdb"):
            torrent_tmdb = str(normalized_torrent.get("media_id") or "").strip()
        if torrent_tmdb or any(str(meta_info.get(key) or "").strip()
                               for key in ("name", "cn_name", "en_name")):
            verifiable = True
        contexts.append((normalized_torrent, meta_info, torrent_tmdb))
    if not verifiable:
        # 该 MP 版本不返回任何识别信息（旧版返回纯 TorrentInfo 数组）：无从校验，
        # 保持原有的按剧集覆盖度挑选行为。
        return [context[0] for context in contexts], []
    verified, rejected = [], []
    for normalized_torrent, meta_info, torrent_tmdb in contexts:
        # 1) 权威身份：TMDB ID（多数 MP 版本的搜索结果并不提供，仅在有值时采用）。
        if torrent_tmdb and expected_tmdb_id:
            if torrent_tmdb == expected_tmdb_id:
                verified.append(normalized_torrent)
            else:
                rejected.append(_moviepilot_identity_label(normalized_torrent, meta_info))
            continue
        # 2) 退化为 MP 自己识别出的媒体名 + 年份比对（MP 未提供 TMDB 时的唯一可靠信号）。
        if not accepted:
            verified.append(normalized_torrent)
            continue
        matched = False
        for value in (meta_info.get("cn_name"), meta_info.get("name"),
                      meta_info.get("en_name"), normalized_torrent.get("cn_name")):
            normalized = _moviepilot_normalize_media_title(value)
            if normalized and normalized in accepted:
                matched = True
                break
        if matched:
            meta_year = str(meta_info.get("year") or "").strip()
            if meta_year:
                # 有 TMDB 年份区间（剧首播~剧终+1）时按区间校验：单季资源的识别年
                # 是该季播出年，与剧首播年往往不同；否则维持单年精确比对。
                if accepted_years:
                    if meta_year not in accepted_years:
                        matched = False
                elif expected_year and meta_year != expected_year:
                    matched = False
        if matched:
            verified.append(normalized_torrent)
        else:
            rejected.append(_moviepilot_identity_label(normalized_torrent, meta_info))
    return verified, rejected


MOVIEPILOT_DOWNLOADER_DEFAULT = "__default__"


def _moviepilot_search_and_download_missing_episodes(
    drama_cfg: dict,
    *,
    title: str,
    year: str,
    season: int,
    missing_episode_numbers=None,
    tmdb_id: str = "",
    original_title: str = "",
    downloader: str = "",
    exclude_torrents=None,
) -> dict:
    from app.services.emby_gap_fill_service import moviepilot_search_and_download_missing_episodes
    return moviepilot_search_and_download_missing_episodes(
        _app(),
        drama_cfg,
        title=title,
        year=year,
        season=season,
        missing_episode_numbers=missing_episode_numbers,
        tmdb_id=tmdb_id,
        original_title=original_title,
        downloader=downloader,
        exclude_torrents=exclude_torrents,
    )


# 拆包下载：整季包提交到下载器后，把非缺集文件优先级置 0（不下载），
# 只实际拉取缺的集数。只支持 qBittorrent（WebAPI filePrio）。
MOVIEPILOT_PACK_VIDEO_EXTS = {
    ".mkv", ".mp4", ".avi", ".ts", ".m2ts", ".wmv", ".mpg", ".mpeg", ".vob", ".flv",
}
_MOVIEPILOT_PACK_EPISODE_RE = re.compile(r"[Ss](\d{1,2})\s*[Ee](\d{1,3})")


def _moviepilot_pack_normalize_name(text) -> str:
    """种子名归一化：MP 把任务加进 qb 时会改名（实测加「[英雄  第四季].」媒体名
    前缀），精确相等永远匹配不上；去掉一切非英数字符后做包含判断。"""
    return re.sub(r"[^0-9a-z]+", "", str(text or "").lower())


def _moviepilot_pack_names_match(qb_name: str, torrent_title: str) -> bool:
    left = _moviepilot_pack_normalize_name(qb_name)
    right = _moviepilot_pack_normalize_name(torrent_title)
    if not left or not right:
        return False
    return right in left or left in right


def _moviepilot_pack_file_episode(file_name: str):
    """从包内文件路径解析 (季, 集)；解析不出返回 None（保留该文件，不动它）。"""
    match = _MOVIEPILOT_PACK_EPISODE_RE.search(os.path.basename(str(file_name or "")))
    if not match:
        return None
    try:
        return int(match.group(1)), int(match.group(2))
    except (TypeError, ValueError):
        return None


def _moviepilot_qb_downloader_config(base_url: str, token: str, downloader_name: str, timeout: int = 15):
    """从 MP 下载器设置里挑出实际接收任务的 qBittorrent 连接信息。

    downloader_name 为空 / __default__ 时取 MP 默认下载器。返回 (cfg, error)。
    """
    try:
        resp = _app().requests.get(
            f"{base_url}/api/v1/system/setting/Downloaders",
            params={"token": token},
            timeout=timeout,
        )
        resp.raise_for_status()
        payload = resp.json()
    except Exception as exc:
        return None, f"读取 MP 下载器设置失败（{type(exc).__name__}）"
    downloaders = (((payload or {}).get("data") or {}).get("value")) or []
    if not isinstance(downloaders, list):
        return None, "MP 下载器设置格式异常"
    enabled = [d for d in downloaders if isinstance(d, dict) and d.get("enabled", True)]
    target = None
    name = str(downloader_name or "").strip()
    if name:
        for item in enabled:
            if str(item.get("name") or "").strip() == name:
                target = item
                break
        if target is None:
            return None, f"MP 下载器 {name} 不存在或未启用"
    if target is None:
        for item in enabled:
            if item.get("default"):
                target = item
                break
    if target is None and enabled:
        target = enabled[0]
    if target is None:
        return None, "MP 没有启用的下载器"
    target_name = str(target.get("name") or "").strip()
    if str(target.get("type") or "").strip().lower() != "qbittorrent":
        return None, f"下载器 {target_name or '?'} 不是 qBittorrent，不支持拆包"
    config = target.get("config") or {}
    host = str(config.get("host") or "").strip().rstrip("/")
    if not host:
        return None, f"下载器 {target_name or '?'} 缺少 qBittorrent 地址"
    return {
        "name": target_name,
        "host": host,
        "username": str(config.get("username") or ""),
        "password": str(config.get("password") or ""),
    }, None


def _moviepilot_pack_file_selection_worker(
    base_url: str,
    token: str,
    *,
    downloader_name: str,
    torrent_title: str,
    wanted,
    season_num: int,
    wait_minutes: int = 15,
) -> None:
    """后台线程：等 MP 把任务加进 qBittorrent 后，关掉非缺集文件。

    安全原则：只动「能明确解析出 SxxEyy 且不属于缺集」的视频文件；
    解析不了的、非视频的、缺集本身一律保持下载。
    """
    label = str(torrent_title or "")[:60]
    session = None
    try:
        qb, err = _app()._moviepilot_qb_downloader_config(base_url, token, downloader_name)
        if err:
            _app()._append_emby_gap_fill_log([f"[{_app()._format_scheduler_ts(_app().time.time())}] [WARN] 拆包跳过 {label}：{err}"])
            return
        session = _app().requests.Session()
        session.post(
            f"{qb['host']}/api/v2/auth/login",
            data={"username": qb["username"], "password": qb["password"]},
            timeout=15,
        )
        # qb 4.x 登录成功返回 200 "Ok."，qb 5.x 实测返回 204 且无正文；
        # 不判断登录响应本身，直接用一次受保护请求验证会话是否已认证。
        probe = session.get(f"{qb['host']}/api/v2/app/version", timeout=15)
        if probe.status_code != 200:
            _app()._append_emby_gap_fill_log([
                f"[{_app()._format_scheduler_ts(_app().time.time())}] [WARN] 拆包跳过 {label}：qBittorrent 登录失败（HTTP {probe.status_code}）"
            ])
            return
        wanted_set = {int(n) for n in (wanted or [])}
        deadline = _app().time.time() + max(1, int(wait_minutes or 15)) * 60
        torrent_hash = ""
        # MP 提交到 qb 有延迟（站点取种、校验），轮询等任务出现。
        while _app().time.time() < deadline:
            try:
                info = session.get(f"{qb['host']}/api/v2/torrents/info", timeout=15)
                if info.status_code == 200:
                    for item in info.json() or []:
                        if _moviepilot_pack_names_match(
                            str((item or {}).get("name") or ""), str(torrent_title or "")
                        ):
                            torrent_hash = str(item.get("hash") or "").strip()
                            break
                if torrent_hash:
                    break
            except Exception:
                pass
            _app().time.sleep(20)
        if not torrent_hash:
            _app()._append_emby_gap_fill_log([
                f"[{_app()._format_scheduler_ts(_app().time.time())}] [WARN] 拆包放弃 {label}：等待 {wait_minutes} 分钟内未在 qBittorrent 找到该任务"
            ])
            return
        files_resp = session.get(
            f"{qb['host']}/api/v2/torrents/files",
            params={"hash": torrent_hash},
            timeout=30,
        )
        files_resp.raise_for_status()
        deselect_ids = []
        kept_episodes = []
        for file_item in files_resp.json() or []:
            if not isinstance(file_item, dict):
                continue
            file_name = str(file_item.get("name") or "")
            ext = os.path.splitext(file_name)[1].lower()
            if ext not in MOVIEPILOT_PACK_VIDEO_EXTS:
                continue
            episode = _moviepilot_pack_file_episode(file_name)
            if episode is None:
                continue
            if episode[0] == int(season_num) and episode[1] in wanted_set:
                kept_episodes.append(episode[1])
                continue
            # qb 5.x 的 files 接口字段是 index，老版本是 id，都兼容
            file_id = file_item.get("id")
            if file_id is None:
                file_id = file_item.get("index")
            if file_id is None:
                continue
            deselect_ids.append(str(int(file_id)))
        if not deselect_ids:
            _app()._append_emby_gap_fill_log([
                f"[{_app()._format_scheduler_ts(_app().time.time())}] [INFO] 拆包无需处理 {label}：包内文件均匹配缺集或无法解析"
            ])
            return
        # qb 的 filePrio 只认单个 id 字段（多值用 | 分隔）；
        # 重复 id 表单字段只会生效一个（实测 17 个只关了 1 个）。
        form = [("hash", torrent_hash), ("priority", "0"), ("id", "|".join(deselect_ids))]
        prio = session.post(f"{qb['host']}/api/v2/torrents/filePrio", data=form, timeout=30)
        if prio.status_code >= 400:
            _app()._append_emby_gap_fill_log([
                f"[{_app()._format_scheduler_ts(_app().time.time())}] [WARN] 拆包失败 {label}：filePrio HTTP {prio.status_code}"
            ])
            return
        kept_label = "、".join(f"E{n:02d}" for n in sorted(set(kept_episodes))[:8]) or "缺集"
        _app()._append_emby_gap_fill_log([
            f"[{_app()._format_scheduler_ts(_app().time.time())}] [INFO] 拆包完成 {label}：关闭 {len(deselect_ids)} 个非缺集文件，仅下载 {kept_label}"
        ])
    except Exception as exc:
        _app()._append_emby_gap_fill_log([
            f"[{_app()._format_scheduler_ts(_app().time.time())}] [WARN] 拆包异常 {label}：{type(exc).__name__}"
        ])
    finally:
        if session is not None:
            try:
                session.close()
            except Exception:
                pass


def _moviepilot_maybe_start_pack_file_selection(
    gap_cfg: dict,
    base_url: str,
    token: str,
    *,
    downloader: str,
    selected,
    wanted,
    season_num: int,
) -> None:
    """对成功提交的整季包启动拆包线程；moviepilot_pack_file_selection=false 可关。"""
    if not _moviepilot_pack_file_selection_enabled(gap_cfg):
        return
    wanted_set = {int(n) for n in (wanted or [])}
    if not wanted_set:
        return
    downloader_name = str(downloader or "").strip()
    if downloader_name == MOVIEPILOT_DOWNLOADER_DEFAULT:
        downloader_name = ""
    wait_minutes = int((gap_cfg or {}).get("moviepilot_pack_selection_wait_minutes") or 15)
    for row in selected or []:
        try:
            season_pack = bool(row[2])
        except Exception:
            season_pack = False
        if not season_pack:
            continue
        torrent = row[0] if isinstance(row, (list, tuple)) and row else {}
        torrent_title = str((torrent or {}).get("title") or "").strip()
        if not torrent_title:
            continue
        thread = threading.Thread(
            target=_app()._moviepilot_pack_file_selection_worker,
            args=(base_url, token),
            kwargs={
                "downloader_name": downloader_name,
                "torrent_title": torrent_title,
                "wanted": sorted(wanted_set),
                "season_num": int(season_num),
                "wait_minutes": wait_minutes,
            },
            daemon=True,
        )
        thread.start()


def _moviepilot_parse_speed_kbps(raw) -> float:
    """Parse MoviePilot's human speed strings ("1.15M", "0.0B", "500K") into KB/s."""
    text = str(raw or "").strip()
    if not text:
        return -1.0
    match = re.match(r"^([0-9]+(?:\.[0-9]+)?)\s*([BKMGT]?)I?B?(?:/S)?$", text, re.IGNORECASE)
    if not match:
        return -1.0
    value = float(match.group(1))
    unit = (match.group(2) or "B").upper()
    factor = {
        "B": 1.0 / 1024.0,
        "K": 1.0,
        "M": 1024.0,
        "G": 1024.0 * 1024.0,
        "T": 1024.0 * 1024.0 * 1024.0,
    }.get(unit, 1.0 / 1024.0)
    return value * factor


def _track_moviepilot_gap_download(
    series_id: str,
    season: int,
    *,
    title: str,
    year: str,
    missing_episode_numbers,
    tmdb_id: str,
    original_title: str,
    picked: list,
) -> None:
    """记录补缺提交的下载，供低速看门狗跟踪换种。"""
    if not picked:
        return
    first = picked[0] if isinstance(picked[0], dict) else {}
    torrent_title = str(first.get("title") or "").strip()
    if not torrent_title:
        return
    gap_key = _app()._build_emby_gap_key(series_id, season)

    def _record_download(state: dict) -> None:
        downloads = state.get("downloads")
        if not isinstance(downloads, dict):
            downloads = {}
        excluded = []
        existing = downloads.get(gap_key)
        if isinstance(existing, dict):
            excluded = [str(token) for token in (existing.get("excluded") or []) if str(token or "").strip()]
        downloads[gap_key] = {
            "series_id": str(series_id or "").strip(),
            "title": str(title or "").strip(),
            "season": int(season or 0),
            "year": str(year or "").strip(),
            "missing_episode_numbers": _app()._normalize_episode_numbers(missing_episode_numbers or []),
            "tmdb_id": str(tmdb_id or "").strip(),
            "original_title": str(original_title or "").strip(),
            "torrent_title": torrent_title,
            "enclosure": str(first.get("enclosure") or "").strip(),
            "excluded": excluded,
            "added_at": _app().time.time(),
            "below_since": None,
            "swap_count": int((existing or {}).get("swap_count") or 0) if isinstance(existing, dict) else 0,
        }
        state["downloads"] = downloads

    _app()._update_emby_gap_fill_state_data(_record_download)


def _moviepilot_stall_watchdog(drama_cfg: dict) -> None:
    """低速死种看门狗：速度持续低于阈值则删种并按偏好重选下一个候选。

    只处理 _track_moviepilot_gap_download 记录下来的补缺下载；订阅等其它
    MP 下载不受影响。换种次数有限（moviepilot_max_swaps），耗尽力后放弃，
    等下一轮查漏重新发现。
    """
    gap_cfg = _app()._normalize_emby_gap_fill_config((drama_cfg or {}).get("emby_gap_fill"))
    min_speed_kbps = int(gap_cfg.get("moviepilot_min_speed_kbps") or 0)
    if min_speed_kbps <= 0:
        return
    runtime = _app()._resolve_moviepilot_sync_runtime(drama_cfg or {})
    if not runtime.get("enabled"):
        return
    base_url = str(runtime.get("base_url") or "").rstrip("/")
    token = str(runtime.get("api_token") or "").strip()
    timeout = int(runtime.get("timeout") or 15)
    if not base_url or not token:
        return
    state = _app()._load_emby_gap_fill_state_data()
    downloads = state.get("downloads")
    if not isinstance(downloads, dict) or not downloads:
        return
    try:
        response = _app().requests.get(
            f"{base_url}/api/v1/download/",
            params={"token": token},
            timeout=timeout,
        )
        response.raise_for_status()
        payload = response.json()
    except Exception:
        return
    active_items = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(active_items, list):
        return
    active_by_title = {}
    for item in active_items:
        if not isinstance(item, dict):
            continue
        item_title = str(item.get("title") or "").strip()
        if item_title:
            active_by_title[item_title] = item

    grace_seconds = int(gap_cfg.get("moviepilot_stall_grace_minutes") or 30) * 60
    max_swaps = int(gap_cfg.get("moviepilot_max_swaps") or 0)
    now_ts = _app().time.time()
    now_str = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    changed = False
    for key, entry in list(downloads.items()):
        if not isinstance(entry, dict):
            downloads.pop(key, None)
            changed = True
            continue
        torrent_title = str(entry.get("torrent_title") or "").strip()
        title_label = str(entry.get("title") or "").strip()
        season_label = f"S{int(entry.get('season') or 0):02d}"
        if not torrent_title:
            downloads.pop(key, None)
            changed = True
            continue
        active = active_by_title.get(torrent_title)
        if active is None and torrent_title:
            # MP 把任务加进下载器时会改名（加「[剧名 第X季].」媒体名前缀），
            # 精确相等永远匹配不上 → 归一化后包含匹配（与拆包同一规则）。
            for active_title, active_item in active_by_title.items():
                if _moviepilot_pack_names_match(active_title, torrent_title):
                    active = active_item
                    break
        if active is None:
            try:
                added_at = float(entry.get("added_at") or 0)
            except Exception:
                added_at = 0.0
            if added_at > 0 and (now_ts - added_at) < 600:
                continue
            # 任务已不在下载列表（完成或被手动处理）→ 停止跟踪；若仍缺集，
            # 下一轮查漏会重新发现并走正常补缺流程。
            downloads.pop(key, None)
            changed = True
            _app()._append_emby_gap_fill_log([
                f"[{now_str}] [INFO] trigger=stall_watchdog not_found title={title_label} season={season_label} torrent={torrent_title[:60]} 任务不在下载列表，停止跟踪"
            ])
            continue
        try:
            progress = float(active.get("progress") or 0)
        except Exception:
            progress = 0.0
        if progress >= 100:
            downloads.pop(key, None)
            changed = True
            _app()._append_emby_gap_fill_log([
                f"[{now_str}] [INFO] trigger=stall_watchdog completed title={title_label} season={season_label} torrent={torrent_title[:60]}"
            ])
            continue
        speed_kbps = _moviepilot_parse_speed_kbps(active.get("dlspeed"))
        if speed_kbps < 0 or speed_kbps >= min_speed_kbps:
            if entry.get("below_since"):
                entry["below_since"] = None
                changed = True
            continue
        below_since = entry.get("below_since")
        try:
            below_since = float(below_since or 0)
        except Exception:
            below_since = 0
        if below_since <= 0:
            entry["below_since"] = now_ts
            changed = True
            _app()._append_emby_gap_fill_log([
                f"[{now_str}] [INFO] trigger=stall_watchdog slow_detected title={title_label} season={season_label} speed={active.get('dlspeed') or '-'} torrent={torrent_title[:60]}"
            ])
            continue
        if now_ts - below_since < grace_seconds:
            continue

        swap_count = int(entry.get("swap_count") or 0)
        if swap_count >= max_swaps:
            downloads.pop(key, None)
            changed = True
            _app()._append_emby_gap_fill_log([
                f"[{now_str}] [WARN] trigger=stall_watchdog swap_exhausted title={title_label} season={season_label} swaps={swap_count} 已换种 {swap_count} 次仍低速，放弃并等待下轮查漏"
            ])
            continue

        # 删除死种（连已下载的残文件一起），再把旧资源加进排除清单重搜。
        hash_value = str(active.get("hash") or "").strip()
        if hash_value:
            del_params = {"token": token, "delete_file": "true"}
            downloader_name = str(gap_cfg.get("moviepilot_downloader") or "").strip()
            if downloader_name and downloader_name != "__default__":
                del_params["name"] = downloader_name
            try:
                del_resp = _app().requests.delete(
                    f"{base_url}/api/v1/download/{hash_value}",
                    params=del_params,
                    timeout=timeout,
                )
                del_status = int(getattr(del_resp, "status_code", 200) or 200)
                if del_status >= 400:
                    _app()._append_emby_gap_fill_log([
                        f"[{now_str}] [WARN] trigger=stall_watchdog delete_failed title={title_label} season={season_label} http={del_status}"
                    ])
            except Exception as del_exc:
                _app()._append_emby_gap_fill_log([
                    f"[{now_str}] [WARN] trigger=stall_watchdog delete_error title={title_label} season={season_label} err={type(del_exc).__name__}"
                ])
        excluded = [str(token) for token in (entry.get("excluded") or []) if str(token or "").strip()]
        for token_value in (torrent_title, str(entry.get("enclosure") or "").strip()):
            if token_value and token_value not in excluded:
                excluded.append(token_value)
        mp_result = _app()._moviepilot_search_and_download_missing_episodes(
            drama_cfg,
            title=title_label,
            year=str(entry.get("year") or "").strip(),
            season=int(entry.get("season") or 0),
            missing_episode_numbers=entry.get("missing_episode_numbers") or [],
            tmdb_id=str(entry.get("tmdb_id") or "").strip(),
            original_title=str(entry.get("original_title") or "").strip(),
            downloader=gap_cfg.get("moviepilot_downloader") or "",
            exclude_torrents=excluded,
        )
        picked = mp_result.get("picked") if isinstance(mp_result, dict) else None
        if mp_result.get("ok") and picked:
            new_pick = picked[0]
            entry["torrent_title"] = str(new_pick.get("title") or "").strip()
            entry["enclosure"] = str(new_pick.get("enclosure") or "").strip()
            entry["excluded"] = excluded
            entry["added_at"] = now_ts
            entry["below_since"] = None
            entry["swap_count"] = swap_count + 1
            changed = True
            _app()._append_emby_gap_fill_log([
                f"[{now_str}] [INFO] trigger=stall_watchdog swapped title={title_label} season={season_label} swap={swap_count + 1}/{max_swaps} old={torrent_title[:50]} new={str(new_pick.get('title') or '')[:50]}（做种 {int(new_pick.get('seeders') or 0)}）"
            ])
        else:
            downloads.pop(key, None)
            changed = True
            _app()._append_emby_gap_fill_log([
                f"[{now_str}] [WARN] trigger=stall_watchdog swap_failed title={title_label} season={season_label} err={mp_result.get('message') or '未知错误'}"
            ])
    if changed:
        updated_downloads = dict(downloads)

        def _write_downloads(latest_state: dict) -> None:
            latest_state["downloads"] = updated_downloads

        _app()._update_emby_gap_fill_state_data(_write_downloads)


def _is_moviepilot_tv_type(raw_type: str) -> bool:
    return _app()._drama_env_utils.is_moviepilot_tv_type(raw_type)


def _is_moviepilot_media_type(raw_type: str) -> bool:
    return _app()._drama_env_utils.is_moviepilot_media_type(raw_type)


def _sync_added_titles_to_moviepilot(added_titles: list, drama_cfg: dict, trigger: str) -> None:
    if not added_titles:
        return

    runtime = _app()._resolve_moviepilot_sync_runtime(drama_cfg or {})
    if not runtime.get("enabled"):
        return

    base_url = runtime.get("base_url") or ""
    api_token = runtime.get("api_token") or ""
    timeout = int(runtime.get("timeout") or 15)
    if not base_url or not api_token:
        return

    dedup_titles = []
    seen_norm = set()
    for title in added_titles:
        cleaned = str(title or "").strip()
        norm = _app()._normalize_title_for_match(cleaned)
        if not cleaned or not norm or norm in seen_norm:
            continue
        seen_norm.add(norm)
        dedup_titles.append(cleaned)
    if not dedup_titles:
        return

    ts = _app().time.strftime('%Y-%m-%d %H:%M:%S')
    try:
        from scripts import update_drama_calendar_env as drama_env

        emby_cfg = drama_cfg.get('emby_gap_fill') or {}
        result = drama_env._sync_moviepilot_subscriptions(
            dedup_titles,
            enabled=True,
            base_url=base_url,
            api_token=api_token,
            timeout=timeout,
            tmdb_api_key=(drama_cfg.get('tmdb_api_key') or os.environ.get('TMDB_API_KEY') or '').strip(),
            tmdb_language=(drama_cfg.get('tmdb_language') or 'zh-CN').strip() or 'zh-CN',
            tmdb_region=(drama_cfg.get('tmdb_region') or 'CN').strip() or 'CN',
            tmdb_timeout=8,
            tmdb_year_tolerance=_drama_cfg_int(drama_cfg, 'tmdb_year_tolerance', 2, min_value=0),
            tmdb_min_score=_drama_cfg_int(drama_cfg, 'tmdb_min_score', 70, min_value=1),
            all_seasons=True,
            emby_base_url=str(emby_cfg.get('base_url') or ''),
            emby_api_key=str(emby_cfg.get('api_key') or ''),
            emby_user_id=str(emby_cfg.get('user_id') or ''),
            emby_library_ids=str(emby_cfg.get('library_ids') or emby_cfg.get('gap_fill_library_ids') or ''),
            emby_path_prefixes=str(emby_cfg.get('path_prefixes') or ''),
            # 总名单里已确认 tmdbid 的条目按 ID 订，避免同名老剧/翻拍订错版本
            tmdbid_hints=drama_env._collect_library_tmdbid_hints(_app().DRAMA_LIBRARY_FILE),
        )
    except Exception as e:
        _app()._append_drama_calendar_log([
            f'[{ts}] [ERROR] [DRAMA][MP-ADD] trigger={trigger} 同步异常: {e}',
        ])
        return

    if result.get("skipped"):
        _app()._append_drama_calendar_log([
            f'[{ts}] [INFO] [DRAMA][MP-ADD] trigger={trigger} skipped: {result.get("message")}',
        ])
        return

    log_lines = [
        f'[{ts}] [INFO] [DRAMA][MP-ADD] trigger={trigger} added_input={len(dedup_titles)} '
        f'attempted={int(result.get("attempted") or 0)} added={int(result.get("added") or 0)} '
        f'existing={int(result.get("existing") or 0)} library_complete={int(result.get("library_complete") or 0)} '
        f'history_complete={int(result.get("history_complete") or 0)} history_reopened={int(result.get("history_reopened") or 0)} '
        f'deferred={int(result.get("deferred") or 0)} failed={int(result.get("failed") or 0)}'
    ]
    history_items = int(result.get("history_items") or 0)
    history_keyed = int(result.get("history_keyed") or 0)
    if result.get("history_error") or (history_items > 0 and history_keyed == 0):
        detail = result.get("history_error") or "订阅历史条目无法识别身份字段"
        log_lines.append(
            f'[{ts}] [WARN] [DRAMA][MP-ADD] trigger={trigger} '
            f'订阅历史不可用（{detail}；条目 {history_items}/可识别 {history_keyed}），'
            f'本轮已暂缓 {int(result.get("history_unavailable") or 0)} 个无法确认是否已完成的季，避免重复建订阅'
        )
    movie_history_items = int(result.get("movie_history_items") or 0)
    movie_history_keyed = int(result.get("movie_history_keyed") or 0)
    if result.get("movie_history_error") or (movie_history_items > 0 and movie_history_keyed == 0):
        detail = result.get("movie_history_error") or "电影订阅历史条目无法识别身份字段"
        log_lines.append(
            f'[{ts}] [WARN] [DRAMA][MP-ADD] trigger={trigger} '
            f'电影订阅历史不可用（{detail}；条目 {movie_history_items}/可识别 {movie_history_keyed}），'
            f'已完成的电影可能无法判重，请检查 MoviePilot 历史接口'
        )
    for item in (result.get("failures") or [])[:40]:
        log_lines.append(f'[{ts}] [WARN] [DRAMA][MP-ADD] {item}')
    _app()._append_drama_calendar_log(log_lines)

    # Reconcile the newly added subscription: remove completed non-wash items,
    # keep wash items running for higher-quality replacements, and resume
    # incomplete items when a previous run left them paused.
    try:
        # 删除“已完结”订阅（lack=0）前用 TMDB 完结状态兜底：在播剧已播集全入库
        # 时 MP 同样报 lack=0，误删会被后续同步重新添加，形成重复通知死循环。
        guard_finish_checker = None
        guard_tmdb_key = (drama_cfg.get('tmdb_api_key') or os.environ.get('TMDB_API_KEY') or '').strip()
        guard_finish_mode = str(drama_cfg.get('finish_detect_mode') or 'hybrid').strip().lower()
        if guard_tmdb_key and guard_finish_mode in ('tmdb', 'hybrid'):
            guard_cache_file = getattr(drama_env, 'DEFAULT_TMDB_CACHE_FILE',
                                       os.path.join(_app().CONFIG_DIR, 'tmdb_tv_status_cache.json'))
            guard_tmdb_cache = drama_env._load_tmdb_cache(guard_cache_file)
            guard_stale_days = _drama_cfg_int(drama_cfg, 'stale_finished_days', 14, min_value=0)

            def guard_finish_checker(title, _item=None):
                try:
                    finished, _finished_date, _note = drama_env._resolve_tmdb_finish_state(
                        title,
                        api_key=guard_tmdb_key,
                        language=(drama_cfg.get('tmdb_language') or 'zh-CN').strip() or 'zh-CN',
                        region=(drama_cfg.get('tmdb_region') or 'CN').strip() or 'CN',
                        timeout=15,
                        cache=guard_tmdb_cache,
                        cache_ttl_hours=24,
                        reference_year=(drama_env._extract_ref_year(_item) if hasattr(drama_env, '_extract_ref_year') else None),
                        year_tolerance=_drama_cfg_int(drama_cfg, 'tmdb_year_tolerance', 2, min_value=0),
                        min_confidence_score=_drama_cfg_int(drama_cfg, 'tmdb_min_score', 70, min_value=1),
                        stale_finished_days=guard_stale_days,
                    )
                except Exception:
                    return False
                return bool(finished)

        guard_result = drama_env._guard_moviepilot_tv_subscription_states(
            dedup_titles,
            enabled=True,
            base_url=base_url,
            api_token=api_token,
            timeout=timeout,
            pending_total_episode_le=1,
            resume_total_episode_gt=1,
            finish_checker=guard_finish_checker,
        )
        if not guard_result.get("skipped"):
            _app()._append_drama_calendar_log([
                f'[{ts}] [INFO] [DRAMA][MP-GUARD] trigger={trigger} '
                f'attempted={int(guard_result.get("attempted") or 0)} '
                f'deleted={int(guard_result.get("deleted") or 0)} '
                f'set_pending={int(guard_result.get("set_pending") or 0)} '
                f'set_running={int(guard_result.get("set_running") or 0)} '
                f'failed={int(guard_result.get("failed") or 0)}',
            ])
    except Exception as e:
        _app()._append_drama_calendar_log([
            f'[{ts}] [WARN] [DRAMA][MP-GUARD] trigger={trigger} 状态保护异常: {e}',
        ])


def _sync_removed_titles_to_moviepilot(removed_titles: list, drama_cfg: dict, trigger: str) -> None:
    if not removed_titles:
        return

    runtime = _app()._resolve_moviepilot_sync_runtime(drama_cfg or {})
    if not runtime.get("enabled"):
        return

    base_url = runtime.get("base_url") or ""
    api_token = runtime.get("api_token") or ""
    timeout = int(runtime.get("timeout") or 15)
    if not base_url or not api_token:
        return

    dedup_titles = []
    seen_norm = set()
    for title in removed_titles:
        cleaned = str(title or "").strip()
        norm = _app()._normalize_title_for_match(cleaned)
        if not cleaned or not norm or norm in seen_norm:
            continue
        seen_norm.add(norm)
        dedup_titles.append(cleaned)
    if not dedup_titles:
        return

    ts = _app().time.strftime('%Y-%m-%d %H:%M:%S')
    list_url = f"{base_url}/api/v1/subscribe/list"
    params = {"token": api_token}
    log_lines = []

    try:
        resp = _app().requests.get(list_url, params=params, timeout=timeout)
    except Exception as e:
        _app()._append_drama_calendar_log([
            f'[{ts}] [ERROR] [DRAMA][MP-REMOVE] trigger={trigger} 获取订阅列表失败: {e}',
        ])
        return

    subs_payload = None
    try:
        subs_payload = resp.json()
    except Exception:
        subs_payload = None
    if resp.status_code >= 400:
        detail = ""
        if isinstance(subs_payload, dict):
            detail = str(subs_payload.get("detail") or subs_payload.get("message") or "").strip()
        if not detail:
            detail = (resp.text or "").strip()[:200]
        _app()._append_drama_calendar_log([
            f'[{ts}] [ERROR] [DRAMA][MP-REMOVE] trigger={trigger} 获取订阅列表失败: HTTP {resp.status_code} {detail}',
        ])
        return

    if isinstance(subs_payload, list):
        subscribe_list = subs_payload
    elif isinstance(subs_payload, dict) and isinstance(subs_payload.get("data"), list):
        subscribe_list = subs_payload.get("data") or []
    else:
        subscribe_list = []

    subscribe_ids_by_norm = {}
    for item in subscribe_list:
        if not isinstance(item, dict):
            continue
        if not _is_moviepilot_media_type(item.get("type")):
            continue
        sid = item.get("id")
        name = str(item.get("name") or "").strip()
        try:
            sid = int(sid)
        except Exception:
            sid = None
        norm = _app()._normalize_title_for_match(name)
        if not sid or not norm:
            continue
        subscribe_ids_by_norm.setdefault(norm, []).append(sid)

    deleted = 0
    missing = 0
    failed = 0
    deleted_ids = set()
    for title in dedup_titles:
        norm = _app()._normalize_title_for_match(title)
        target_ids = subscribe_ids_by_norm.get(norm) or []
        if not target_ids:
            missing += 1
            continue
        for sub_id in target_ids:
            if sub_id in deleted_ids:
                continue
            deleted_ids.add(sub_id)
            delete_url = f"{base_url}/api/v1/subscribe/{sub_id}"
            try:
                del_resp = _app().requests.delete(delete_url, params=params, timeout=timeout)
            except Exception as e:
                failed += 1
                log_lines.append(f'[{ts}] [WARN] [DRAMA][MP-REMOVE] 删除失败 id={sub_id} title={title} err={e}')
                continue

            del_payload = None
            try:
                del_payload = del_resp.json()
            except Exception:
                del_payload = None

            if del_resp.status_code >= 400:
                failed += 1
                detail = ""
                if isinstance(del_payload, dict):
                    detail = str(del_payload.get("detail") or del_payload.get("message") or "").strip()
                if not detail:
                    detail = (del_resp.text or "").strip()[:200]
                log_lines.append(
                    f'[{ts}] [WARN] [DRAMA][MP-REMOVE] 删除失败 id={sub_id} title={title} HTTP {del_resp.status_code} {detail}'
                )
                continue

            if isinstance(del_payload, dict) and ('success' in del_payload) and (not bool(del_payload.get('success'))):
                failed += 1
                detail = str(del_payload.get("message") or "").strip()
                log_lines.append(
                    f'[{ts}] [WARN] [DRAMA][MP-REMOVE] 删除失败 id={sub_id} title={title} {detail or "success=false"}'
                )
                continue

            deleted += 1

    summary = (
        f'[{ts}] [INFO] [DRAMA][MP-REMOVE] trigger={trigger} removed_input={len(dedup_titles)} '
        f'deleted={deleted} missing={missing} failed={failed}'
    )
    _app()._append_drama_calendar_log([summary] + log_lines[:40])


def _ensure_custom_tv_titles_kept() -> None:
    """旧版兜底：正则整体替换会误伤自定义分类，需事后补回。

    总名单（drama_library.json）按来源做作用域替换，自定义来源条目
    不会被自动抓取覆盖，本函数不再需要做任何事。
    """
    return


def _clear_drama_calendar_tv_filters():
    """清空追剧总名单（drama_library.json）并同步退订 MoviePilot。"""
    errors = []
    data = _app().drama_library.load_library(_app().DRAMA_LIBRARY_FILE)
    existing_titles = [str(item.get('title') or '').strip() for item in (data.get('items') or []) if isinstance(item, dict)]
    existing_titles = [t for t in existing_titles if t]

    data['items'] = []
    if not _app().drama_library.save_library(data, _app().DRAMA_LIBRARY_FILE):
        return False, [], [f"写入失败: {_app().DRAMA_LIBRARY_FILE}"]

    ts = _app().time.strftime('%Y-%m-%d %H:%M:%S')
    _app()._append_drama_calendar_log([
        f'[{ts}] [INFO] [DRAMA] 已清空追剧总名单 drama_library.json（{len(existing_titles)} 项）',
    ])
    try:
        config = _app().load_config()
        _app()._sync_removed_titles_to_moviepilot(
            existing_titles,
            config.get('drama_calendar', {}) if isinstance(config, dict) else {},
            trigger='clear',
        )
    except Exception:
        pass
    return True, [_app().DRAMA_LIBRARY_FILE], errors


def _estimate_drama_run_timeout(drama_cfg: dict) -> int:
    sources = _normalize_drama_sources(drama_cfg.get('source'))
    source_count = 7 if 'all' in sources else len(sources)
    finish_mode = str(drama_cfg.get('finish_detect_mode') or 'hybrid').strip().lower()
    has_tmdb_key = bool((drama_cfg.get('tmdb_api_key') or os.environ.get('TMDB_API_KEY') or '').strip())
    remove_finished_days = _drama_cfg_int(drama_cfg, 'remove_finished_after_days', -1)
    remove_movie_days = _drama_cfg_int(drama_cfg, 'remove_movie_premiere_after_days', 365)

    timeout_seconds = 180
    if source_count >= 3:
        timeout_seconds = max(timeout_seconds, 300)
    if source_count >= 5 or 'all' in sources:
        timeout_seconds = max(timeout_seconds, 600)
    if has_tmdb_key and finish_mode in ('tmdb', 'hybrid') and remove_finished_days >= 0:
        timeout_seconds = max(timeout_seconds, 420 if source_count < 5 else 600)
    if has_tmdb_key and remove_movie_days >= 0 and ('maoyan' in sources or 'all' in sources):
        timeout_seconds = max(timeout_seconds, 420 if source_count < 5 else 600)
    return timeout_seconds


def _decode_subprocess_output(raw: bytes) -> str:
    data = raw or b''
    for encoding in ('utf-8', 'utf-8-sig', 'gb18030'):
        try:
            return data.decode(encoding)
        except Exception:
            continue
    return data.decode('utf-8', errors='replace')


def _summarize_drama_output_lines(lines, *, prefer_write: bool = False, max_parts: int = 4) -> str:
    cleaned = [str(ln).strip() for ln in (lines or []) if str(ln).strip()]
    if not cleaned:
        return ''

    priority_markers = [
        '[INFO] 已写入追剧总名单:',
        '[DRY-RUN] 将写入追剧总名单:',
        '[OK] 已写入',
        '[INFO] 提取剧名数:',
        '[INFO] 已移除完结剧:',
        '[INFO] 已移除超期电影:',
        '[INFO] TMDB 补充判定为完结:',
        '[INFO] 已跳过历史已监控剧名:',
        '[INFO] 本次无新增剧名可写入',
        '[WARN] 未提取到任何剧名',
        '[INFO] 数据源:',
        '[INFO] 来源链接:',
    ]
    if prefer_write:
        priority_markers = [
            '[INFO] 已写入追剧总名单:',
            '[OK] 已写入',
            '[INFO] 本次无新增剧名可写入',
        ] + [
            m for m in priority_markers
            if m not in ('[INFO] 已写入追剧总名单:', '[OK] 已写入', '[INFO] 本次无新增剧名可写入')
        ]

    picked: List[str] = []
    seen: Set[str] = set()
    for marker in priority_markers:
        for line in cleaned:
            if marker in line and line not in seen:
                picked.append(line)
                seen.add(line)
                break
        if len(picked) >= max_parts:
            break

    if len(picked) < max_parts:
        noisy_markers = (
            'TMDB 缓存命中',
            'TMDB 发起请求',
            'TMDB 电影缓存命中',
            'TMDB 电影发起请求',
        )
        for line in cleaned:
            if line in seen:
                continue
            if any(marker in line for marker in noisy_markers):
                continue
            picked.append(line)
            seen.add(line)
            if len(picked) >= max_parts:
                break

    return ' | '.join(picked[:max_parts]).strip()


def _extract_drama_count(lines, marker: str) -> int:
    for line in (lines or []):
        if marker not in str(line):
            continue
        m = re.search(r':\s*(\d+)', str(line))
        if m:
            try:
                return int(m.group(1))
            except Exception:
                return 0
    return 0


def _build_drama_summary_items(output_lines, err_lines, *, ok: bool, dry_run: bool) -> dict:
    lines = [str(ln).strip() for ln in (output_lines or []) if str(ln).strip()]
    errs = [str(ln).strip() for ln in (err_lines or []) if str(ln).strip()]

    extracted = _extract_drama_count(lines, '[INFO] 提取剧名数:')
    removed_finished = _extract_drama_count(lines, '[INFO] 已移除完结剧:')
    removed_movies = _extract_drama_count(lines, '[INFO] 已移除超期电影:')
    skipped_existing = _extract_drama_count(lines, '[INFO] 已跳过历史已监控剧名:')

    if ok:
        library_write_line = next((line for line in lines if '[INFO] 已写入追剧总名单:' in line), '')
        if library_write_line:
            stats_match = re.search(r'[（(]([^）)]+)[）)]', library_write_line)
            if stats_match:
                stats_text = stats_match.group(1)
                add_m = re.search(r'新增\s*(\d+)', stats_text)
                rem_m = re.search(r'移除\s*(\d+)', stats_text)
                tot_m = re.search(r'总计\s*(\d+)', stats_text)
                stat_parts = []
                if add_m:
                    stat_parts.append(f'新增 {add_m.group(1)}')
                if rem_m:
                    stat_parts.append(f'移除 {rem_m.group(1)}')
                if tot_m:
                    stat_parts.append(f'共 {tot_m.group(1)}')
                result_text = f"已写入总名单（{' / '.join(stat_parts)}）" if stat_parts else '已写入追剧总名单'
            else:
                result_text = '已写入追剧总名单'
        elif dry_run and any('[DRY-RUN] 将写入追剧总名单:' in line for line in lines):
            result_text = '预览完成（未写入）'
        elif any('[OK] 已写入' in line for line in lines):
            env_write_count = sum(1 for line in lines if '[OK] 已写入' in line)
            result_text = f'已写入 {env_write_count} 个 .env'
        elif any('本次无新增剧名可写入' in line for line in lines):
            result_text = '无新增，已跳过写入'
        elif dry_run and any('[DRY-RUN] 将更新' in line for line in lines):
            preview_count = sum(1 for line in lines if '[DRY-RUN] 将更新' in line)
            result_text = f'预览 {preview_count} 个 .env'
        else:
            result_text = '执行成功'
    else:
        result_text = _summarize_drama_output_lines(errs or lines, prefer_write=not dry_run, max_parts=2) or '执行失败'

    removed_parts = []
    if removed_finished:
        removed_parts.append(f'完结 {removed_finished}')
    if removed_movies:
        removed_parts.append(f'电影 {removed_movies}')
    if skipped_existing:
        removed_parts.append(f'历史 {skipped_existing}')
    removed_text = ' / '.join(removed_parts) if removed_parts else '无'

    return {
        'extract': (str(extracted) if extracted else '0'),
        'removed': removed_text,
        'result': result_text,
    }


def _append_drama_calendar_log(lines):
    try:
        os.makedirs(_app().LOG_DIR, exist_ok=True)
        with open(_app().DRAMA_CALENDAR_LOG_FILE, 'a', encoding='utf-8') as f:
            for line in (lines or []):
                f.write(str(line).rstrip('\n') + '\n')
        _app()._trim_business_log_file_if_needed(_app().DRAMA_CALENDAR_LOG_FILE)
    except Exception:
        pass


def _reset_drama_calendar_log():
    try:
        os.makedirs(_app().LOG_DIR, exist_ok=True)
        with open(_app().DRAMA_CALENDAR_LOG_FILE, 'w', encoding='utf-8') as f:
            f.write('')
    except Exception:
        pass


def _prune_tv_filters_finished_titles(drama_cfg: dict, trigger: str = 'scheduler', dry_run: bool = False) -> dict:
    result = {
        "removed": 0,
        "before": 0,
        "after": 0,
        "status": "skipped",
        "message": "",
        "items": [],
    }

    remove_days = _drama_cfg_int(drama_cfg, 'remove_finished_after_days', -1)
    if remove_days < 0:
        result["message"] = "remove_finished_after_days disabled"
        return result

    finish_mode = str(drama_cfg.get('finish_detect_mode') or 'hybrid').strip().lower()
    if finish_mode not in ('tmdb', 'hybrid'):
        result["message"] = "finish_detect_mode not tmdb/hybrid"
        return result

    tmdb_api_key = (drama_cfg.get('tmdb_api_key') or os.environ.get('TMDB_API_KEY') or '').strip()
    if not tmdb_api_key:
        result["message"] = "tmdb api key missing"
        return result

    data = _app().drama_library.load_library(_app().DRAMA_LIBRARY_FILE)

    def _is_prune_candidate(item: dict) -> bool:
        if not isinstance(item, dict):
            return False
        media_type = item.get('media_type') or ('movie' if item.get('category') == 'movie' else 'tv')
        if media_type == 'movie':
            return False
        if item.get('from_list'):
            return False
        sources = [str(s or '').strip() for s in (item.get('sources') or []) if str(s or '').strip()]
        if 'manual' in sources:
            return False
        return True

    # 电影不参与剧集完结判定：TMDB search/tv 撞完结剧集会误判「完结 N 天」，
    # 电影的生命周期由首映/上线超期规则负责。
    # from_list 条目（自定义源清单）与 manual 条目（手动订阅）同样跳过，
    # 避免撞到同名老剧被误删或形成清理->回加抖动。
    unique_titles = [
        str(item.get('title') or '').strip()
        for item in _app().drama_library.active_items(data)
        if _is_prune_candidate(item)
    ]
    unique_titles = [t for t in unique_titles if t]

    if not unique_titles:
        result["message"] = "no titles"
        return result

    result["before"] = len(unique_titles)

    try:
        from scripts import update_drama_calendar_env as drama_env
    except Exception as e:
        result["message"] = f"import_failed: {e}"
        return result

    tmdb_language = (drama_cfg.get('tmdb_language') or 'zh-CN').strip() or 'zh-CN'
    tmdb_region = (drama_cfg.get('tmdb_region') or 'CN').strip() or 'CN'
    tmdb_year_tolerance = _drama_cfg_int(drama_cfg, 'tmdb_year_tolerance', 2, min_value=0)
    tmdb_min_score = _drama_cfg_int(drama_cfg, 'tmdb_min_score', 70, min_value=1)
    stale_finished_days = _drama_cfg_int(drama_cfg, 'stale_finished_days', 14, min_value=0)

    tmdb_cache_file = getattr(drama_env, 'DEFAULT_TMDB_CACHE_FILE', os.path.join(_app().CONFIG_DIR, 'tmdb_tv_status_cache.json'))
    tmdb_cache = drama_env._load_tmdb_cache(tmdb_cache_file)
    tmdb_marked = []
    kept, removed, cache_dirty, _finished_map = drama_env._remove_finished_titles_by_tmdb(
        unique_titles,
        remove_days=remove_days,
        tmdb_enabled=True,
        finish_detect_mode=finish_mode,
        tmdb_api_key=tmdb_api_key,
        tmdb_language=tmdb_language,
        tmdb_region=tmdb_region,
        tmdb_timeout=15,
        tmdb_cache=tmdb_cache,
        tmdb_cache_ttl_hours=24,
        tmdb_year_tolerance=tmdb_year_tolerance,
        tmdb_min_score=tmdb_min_score,
        tmdb_marked_finished_titles=tmdb_marked,
        tmdb_max_workers=getattr(drama_env, 'TMDB_MAX_WORKERS_DEFAULT', 6),
        tmdb_stale_finished_days=stale_finished_days,
    )

    if cache_dirty and not dry_run:
        try:
            drama_env._save_tmdb_cache(tmdb_cache_file, tmdb_cache)
        except Exception:
            pass

    result["after"] = len(kept)
    result["removed"] = len(removed)
    if removed:
        result["items"] = [{"title": title, "days": days} for title, days in removed[:50]]
    if not removed:
        result["status"] = "no_change"
        return result

    if dry_run:
        result["status"] = "preview"
        return result

    removed_titles_list = [title for title, _days in removed]
    removed_norms = {
        _app().drama_library.normalize_title(title)
        for title in removed_titles_list
        if _app().drama_library.normalize_title(title)
    }
    removed_items = []
    kept_items = []
    for item in data.get('items') or []:
        if not _is_prune_candidate(item):
            kept_items.append(item)
            continue
        item_norms = {_app().drama_library.normalize_title(item.get('title'))}
        for alias in item.get('aliases') or []:
            item_norms.add(_app().drama_library.normalize_title(alias))
        item_norms.discard('')
        if item_norms & removed_norms:
            removed_items.append(item)
        else:
            kept_items.append(item)
    data['items'] = kept_items
    if not removed_items:
        result["status"] = "no_change"
        return result
    if not _app().drama_library.save_library(data, _app().DRAMA_LIBRARY_FILE):
        result["status"] = "error"
        result["message"] = "save_failed"
        return result

    ts = _app().time.strftime('%Y-%m-%d %H:%M:%S')
    log_lines = [
        f'[{ts}] [INFO] [DRAMA][AUTO-PRUNE] 完结清理 {len(removed)} 项 trigger={trigger}',
    ]
    for title, days in removed[:20]:
        log_lines.append(f'[{ts}] [INFO] [DRAMA][AUTO-PRUNE] - {title} (完结已 {days} 天)')
    _app()._append_drama_calendar_log(log_lines)
    try:
        _app()._sync_removed_titles_to_moviepilot(removed_titles_list, drama_cfg, trigger=f'prune:{trigger}')
    except Exception:
        pass

    result["status"] = "updated"
    return result


def _read_drama_calendar_log_lines(max_lines: int = 2000, max_bytes: int = _app().LOG_TAIL_MAX_BYTES):
    try:
        if not os.path.exists(_app().DRAMA_CALENDAR_LOG_FILE):
            return []
        lines = _app()._tail_file_lines(_app().DRAMA_CALENDAR_LOG_FILE, max_lines=max_lines, max_bytes=max_bytes)
        return lines
    except Exception:
        return []


def _drama_calendar_log_cache_key(max_lines: int = _app().LOG_TAIL_LINES, max_bytes: int = _app().LOG_TAIL_MAX_BYTES) -> str:
    try:
        st = os.stat(_app().DRAMA_CALENDAR_LOG_FILE)
        return f"{int(st.st_mtime)}:{st.st_size}:{max_lines}:{max_bytes}"
    except Exception:
        return f"missing:{max_lines}:{max_bytes}"


def _run_drama_calendar_update(drama_cfg: dict, dry_run: bool = True, trigger: str = 'manual'):
    if not os.path.exists(_app().DRAMA_CALENDAR_SCRIPT):
        return False, "", f"脚本不存在: {_app().DRAMA_CALENDAR_SCRIPT}"

    if not _app()._DRAMA_RUN_LOCK.acquire(blocking=False):
        ts = _app().time.strftime('%Y-%m-%d %H:%M:%S')
        _app()._append_drama_calendar_log([
            f'[{ts}] [WARN] [DRAMA] 忽略执行，已有任务运行中 trigger={trigger}',
        ])
        return False, '', _app().DRAMA_RUN_BUSY_MESSAGE

    # 保留历史日志与同步记录，不再清空整个 drama_calendar.log；体积由 _append_drama_calendar_log 自动裁剪。
    calendar_blacklist_keywords = _app()._compose_calendar_blacklist_keywords(
        drama_cfg.get('calendar_blacklist_keywords') or '',
        exclude_short_drama=bool(drama_cfg.get('exclude_short_drama', True)),
    )

    cmd = [
        sys.executable,
        '-u',  # 无缓冲：stdout 逐行实时流出，追剧日志页能看到进度
        _app().DRAMA_CALENDAR_SCRIPT,
        '--source', _drama_sources_csv(drama_cfg.get('source')),
        '--home-url', (drama_cfg.get('home_url') or '').strip(),
        '--calendar-whitelist-keywords', (drama_cfg.get('calendar_whitelist_keywords') or '').strip(),
        '--calendar-blacklist-keywords', calendar_blacklist_keywords,
        '--calendar-categories', str(drama_cfg.get('calendar_categories') or '').strip(),
        '--calendar-regions', str(drama_cfg.get('calendar_regions') or '').strip(),
        '--calendar-air-statuses', str(drama_cfg.get('calendar_air_statuses') or '').strip(),
        '--maoyan-url', (drama_cfg.get('maoyan_url') or 'https://piaofang.maoyan.com/box-office?ver=normal').strip(),
        '--maoyan-top-n', str(int(drama_cfg.get('maoyan_top_n', 0) or 0)),
        '--maoyan-flaresolverr-url', (drama_cfg.get('maoyan_flaresolverr_url') or '').strip(),
        '--maoyan-dashboard-url', (drama_cfg.get('maoyan_dashboard_url') or 'https://piaofang.maoyan.com/i/dashboard/movie').strip(),
        '--maoyan-web-heat-url', (drama_cfg.get('maoyan_web_heat_url') or 'https://piaofang.maoyan.com/web-heat').strip(),
        '--maoyan-web-heat-top-n', str(int(drama_cfg.get('maoyan_web_heat_top_n', 0) or 0)),
        '--maoyan-whitelist-keywords', (drama_cfg.get('maoyan_whitelist_keywords') or '').strip(),
        '--maoyan-blacklist-keywords', (drama_cfg.get('maoyan_blacklist_keywords') or '').strip(),
        '--maoyan-web-movie-url', (drama_cfg.get('maoyan_web_movie_url') or 'https://piaofang.maoyan.com/web-heat#4').strip(),
        '--maoyan-web-movie-top-n', str(int(drama_cfg.get('maoyan_web_movie_top_n', 0) or 0)),
        '--maoyan-web-movie-whitelist-keywords', (drama_cfg.get('maoyan_web_movie_whitelist_keywords') or '').strip(),
        '--maoyan-web-movie-blacklist-keywords', (drama_cfg.get('maoyan_web_movie_blacklist_keywords') or '').strip(),
        '--douban-url', _app()._normalize_douban_collection_url(
            str(drama_cfg.get('douban_url') or ''),
            fallback_url='https://m.douban.com/subject_collection/tv_american',
        ),
        '--douban-top-n', str(int(drama_cfg.get('douban_top_n', 0) or 0)),
        '--douban-asia-top-n', str(int(drama_cfg.get('douban_asia_top_n', drama_cfg.get('douban_top_n', 0)) or 0)),
        '--douban-domestic-top-n', str(int(drama_cfg.get('douban_domestic_top_n', drama_cfg.get('douban_top_n', 0)) or 0)),
        '--douban-variety-top-n', str(int(drama_cfg.get('douban_variety_top_n', drama_cfg.get('douban_top_n', 0)) or 0)),
        '--douban-animation-top-n', str(int(drama_cfg.get('douban_animation_top_n', drama_cfg.get('douban_top_n', 0)) or 0)),
        '--douban-whitelist-keywords', (drama_cfg.get('douban_whitelist_keywords') or '').strip(),
        '--douban-blacklist-keywords', (drama_cfg.get('douban_blacklist_keywords') or '').strip(),
        '--douban-asia-whitelist-keywords', (drama_cfg.get('douban_asia_whitelist_keywords') or '').strip(),
        '--douban-asia-blacklist-keywords', (drama_cfg.get('douban_asia_blacklist_keywords') or '').strip(),
        '--douban-domestic-whitelist-keywords', (drama_cfg.get('douban_domestic_whitelist_keywords') or '').strip(),
        '--douban-domestic-blacklist-keywords', (drama_cfg.get('douban_domestic_blacklist_keywords') or '').strip(),
        '--douban-variety-whitelist-keywords', (drama_cfg.get('douban_variety_whitelist_keywords') or '').strip(),
        '--douban-variety-blacklist-keywords', (drama_cfg.get('douban_variety_blacklist_keywords') or '').strip(),
        '--douban-animation-whitelist-keywords', (drama_cfg.get('douban_animation_whitelist_keywords') or '').strip(),
        '--douban-animation-blacklist-keywords', (drama_cfg.get('douban_animation_blacklist_keywords') or '').strip(),
        '--remove-movie-premiere-after-days', str(_drama_cfg_int(drama_cfg, 'remove_movie_premiere_after_days', 365)),
        '--remove-web-movie-after-days', str(_drama_cfg_int(drama_cfg, 'remove_web_movie_after_days', -1)),
        '--remove-finished-after-days', str(_drama_cfg_int(drama_cfg, 'remove_finished_after_days', -1)),
        '--stale-finished-days', str(_drama_cfg_int(drama_cfg, 'stale_finished_days', 14, min_value=0)),
        '--finish-detect-mode', (drama_cfg.get('finish_detect_mode') or 'hybrid').strip(),
        '--line-keywords', (drama_cfg.get('line_keywords') or '上线,开播').strip(),
        '--title-alias-map', (drama_cfg.get('title_alias_map') or '').strip(),
        '--drama-library-file', _app().DRAMA_LIBRARY_FILE,
        '--managed-scope', ('source' if bool(drama_cfg.get('managed_scope_source_only', True)) else 'key'),
    ]

    tmdb_api_key = (drama_cfg.get('tmdb_api_key') or os.environ.get('TMDB_API_KEY') or '').strip()
    if tmdb_api_key:
        cmd.extend(['--tmdb-api-key', tmdb_api_key])
    tmdb_language = (drama_cfg.get('tmdb_language') or 'zh-CN').strip() or 'zh-CN'
    tmdb_region = (drama_cfg.get('tmdb_region') or 'CN').strip() or 'CN'
    # 电影匹配允许显式要求同年，不能把 0 当成缺省值。
    tmdb_year_tolerance = _drama_cfg_int(drama_cfg, 'tmdb_year_tolerance', 2, min_value=0)
    tmdb_min_score = _drama_cfg_int(drama_cfg, 'tmdb_min_score', 70, min_value=1)
    cmd.extend(['--tmdb-language', tmdb_language, '--tmdb-region', tmdb_region])
    cmd.extend(['--tmdb-year-tolerance', str(tmdb_year_tolerance), '--tmdb-min-score', str(tmdb_min_score)])

    moviepilot_sync_cfg = drama_cfg.get('moviepilot_sync') if isinstance(drama_cfg.get('moviepilot_sync'), dict) else {}
    moviepilot_enabled = bool(moviepilot_sync_cfg.get('enabled', False))
    moviepilot_base_url = (
        moviepilot_sync_cfg.get('base_url')
        or os.environ.get('MOVIEPILOT_BASE_URL')
        or ''
    ).strip()
    moviepilot_api_token = (
        moviepilot_sync_cfg.get('api_token')
        or os.environ.get('MOVIEPILOT_API_TOKEN')
        or ''
    ).strip()
    moviepilot_timeout = _drama_cfg_int(moviepilot_sync_cfg, 'timeout_seconds', 15, min_value=3, max_value=120)

    # mp_ranking 来源需要 MoviePilot 地址/token，但独立于「订阅同步」开关
    _selected_sources = _normalize_drama_sources(drama_cfg.get('source'))
    _want_mp_ranking = ('mp_ranking' in _selected_sources) or ('all' in _selected_sources)
    _want_mp_connection = moviepilot_enabled or (_want_mp_ranking and moviepilot_base_url and moviepilot_api_token)

    if _want_mp_ranking:
        _mp_min_year = _drama_cfg_int(drama_cfg, 'mp_ranking_min_year', 0, min_value=0)
        _mp_ended_grace = _drama_cfg_int(drama_cfg, 'mp_ranking_ended_grace_days', 14, min_value=0)
        cmd.extend(['--mp-ranking-min-year', str(_mp_min_year)])
        cmd.extend(['--mp-ranking-categories', str(drama_cfg.get('mp_ranking_categories') or '').strip()])
        cmd.extend(['--mp-ranking-regions', str(drama_cfg.get('mp_ranking_regions') or '').strip()])
        cmd.extend(['--mp-ranking-air-statuses', str(drama_cfg.get('mp_ranking_air_statuses') or '').strip()])
        cmd.extend(['--mp-ranking-ended-grace-days', str(_mp_ended_grace)])

    if moviepilot_enabled:
        cmd.append('--moviepilot-sync')
    if _want_mp_connection:
        if moviepilot_base_url:
            cmd.extend(['--moviepilot-url', moviepilot_base_url])
        if moviepilot_api_token:
            cmd.extend(['--moviepilot-token', moviepilot_api_token])
        cmd.extend(['--moviepilot-timeout', str(moviepilot_timeout)])

    if moviepilot_enabled:
        emby_gap_fill_cfg = drama_cfg.get('emby_gap_fill') if isinstance(drama_cfg.get('emby_gap_fill'), dict) else {}
        emby_url = (emby_gap_fill_cfg.get('base_url') or '').strip()
        emby_api_key = (emby_gap_fill_cfg.get('api_key') or '').strip()
        if emby_url and emby_api_key:
            cmd.extend(['--emby-url', emby_url, '--emby-api-key', emby_api_key])
            cmd.extend(['--emby-user-id', str(emby_gap_fill_cfg.get('user_id') or '').strip()])
            cmd.extend([
                '--emby-library-ids',
                str(emby_gap_fill_cfg.get('library_ids') or emby_gap_fill_cfg.get('gap_fill_library_ids') or '').strip(),
            ])
            cmd.extend([
                '--emby-path-prefixes',
                str(emby_gap_fill_cfg.get('path_prefixes') or '').strip(),
            ])

    post_url = (drama_cfg.get('post_url') or '').strip()
    if post_url:
        cmd.extend(['--post-url', post_url])
    if bool(drama_cfg.get('include_maoyan_web_heat', True)):
        cmd.append('--include-maoyan-web-heat')
    if (not dry_run) and bool(drama_cfg.get('backup_before_write', False)):
        cmd.append('--backup')
    if bool(drama_cfg.get('append_to_whitelist', True)):
        cmd.append('--append')
    if dry_run:
        cmd.append('--dry-run')

    started_at = _app().time.strftime('%Y-%m-%d %H:%M:%S')
    source = _drama_sources_csv(drama_cfg.get('source'))
    run_label = '预览' if dry_run else '写入'
    _app()._append_drama_calendar_log([
        f"[{started_at}] [INFO] [DRAMA] 开始执行 ({run_label}) trigger={trigger} source={source} library={os.path.basename(_app().DRAMA_LIBRARY_FILE)}",
    ])

    try:
        timeout_seconds = _estimate_drama_run_timeout(drama_cfg)
        # 流式执行：子进程 stdout 逐行实时写入追剧日志，不再整轮静默到最后。
        proc = _app().subprocess.Popen(
            cmd,
            cwd=_app().ROOT_DIR,
            stdout=_app().subprocess.PIPE,
            stderr=_app().subprocess.PIPE,
            env=_app()._build_tmdb_proxy_env(),
        )
        stdout_chunks, stderr_chunks = [], []
        out_count = [0]

        def _stream(stream, collector, is_out):
            while True:
                try:
                    raw = stream.readline()
                except Exception:
                    break
                if not raw:
                    break
                text = _decode_subprocess_output(raw)
                if text:
                    collector.append(text)
                line = (text or '').rstrip('\r\n').strip()
                if not line:
                    continue
                if is_out:
                    out_count[0] += 1
                    if out_count[0] <= 600:
                        ts_now = _app().time.strftime('%Y-%m-%d %H:%M:%S')
                        _app()._append_drama_calendar_log([f"[{ts_now}] [INFO] [DRAMA][OUT] {line}"])

        t_out = threading.Thread(target=_stream, args=(proc.stdout, stdout_chunks, True), daemon=True)
        t_err = threading.Thread(target=_stream, args=(proc.stderr, stderr_chunks, False), daemon=True)
        t_out.start()
        t_err.start()
        try:
            proc.wait(timeout=timeout_seconds)
            timed_out = False
        except _app().subprocess.TimeoutExpired:
            timed_out = True
            try:
                proc.kill()
            except Exception:
                pass
            proc.wait()
        t_out.join(timeout=5)
        t_err.join(timeout=5)

        if timed_out:
            ts = _app().time.strftime('%Y-%m-%d %H:%M:%S')
            _app()._append_drama_calendar_log([
                f"[{ts}] [ERROR] [DRAMA] 执行超时 ({timeout_seconds}s) trigger={trigger} mode={run_label}",
            ])
            return False, ''.join(stdout_chunks), f'执行超时（{timeout_seconds}秒），请检查网络连通性后重试。'

        finished_at = _app().time.strftime('%Y-%m-%d %H:%M:%S')
        level = 'INFO' if proc.returncode == 0 else 'ERROR'
        summary = f"[{finished_at}] [{level}] [DRAMA] 执行结束 exit={proc.returncode} trigger={trigger} mode={run_label}"
        log_lines = [summary]
        stdout_text = ''.join(stdout_chunks)
        stderr_text = ''.join(stderr_chunks)
        err_lines = [ln for ln in (stderr_text or '').splitlines() if ln.strip()]
        for ln in err_lines[:120]:
            log_lines.append(f"[{finished_at}] [ERROR] [DRAMA][ERR] {ln}")
        _app()._append_drama_calendar_log(log_lines)
        if proc.returncode == 0 and not dry_run:
            try:
                _ensure_custom_tv_titles_kept()
            except Exception:
                pass
        return proc.returncode == 0, stdout_text, stderr_text
    except Exception as e:
        ts = _app().time.strftime('%Y-%m-%d %H:%M:%S')
        _app()._append_drama_calendar_log([
            f"[{ts}] [ERROR] [DRAMA] 执行异常 trigger={trigger} mode={run_label}: {e}",
        ])
        return False, '', f'执行异常: {e}'
    finally:
        _app()._DRAMA_RUN_LOCK.release()


def _run_drama_calendar_source_map(drama_cfg: dict) -> tuple:
    if not os.path.exists(_app().DRAMA_CALENDAR_SCRIPT):
        return False, {}, f"脚本不存在: {_app().DRAMA_CALENDAR_SCRIPT}"

    dump_path = os.path.join('/tmp', f"drama_source_map_{uuid.uuid4().hex}.json")
    calendar_blacklist_keywords = _app()._compose_calendar_blacklist_keywords(
        drama_cfg.get('calendar_blacklist_keywords') or '',
        exclude_short_drama=bool(drama_cfg.get('exclude_short_drama', True)),
    )
    cmd = [
        sys.executable,
        _app().DRAMA_CALENDAR_SCRIPT,
        '--source', _drama_sources_csv(drama_cfg.get('source')),
        '--home-url', (drama_cfg.get('home_url') or '').strip(),
        '--calendar-whitelist-keywords', (drama_cfg.get('calendar_whitelist_keywords') or '').strip(),
        '--calendar-blacklist-keywords', calendar_blacklist_keywords,
        '--calendar-categories', str(drama_cfg.get('calendar_categories') or '').strip(),
        '--calendar-regions', str(drama_cfg.get('calendar_regions') or '').strip(),
        '--calendar-air-statuses', str(drama_cfg.get('calendar_air_statuses') or '').strip(),
        '--maoyan-url', (drama_cfg.get('maoyan_url') or 'https://piaofang.maoyan.com/box-office?ver=normal').strip(),
        '--maoyan-top-n', str(int(drama_cfg.get('maoyan_top_n', 0) or 0)),
        '--maoyan-flaresolverr-url', (drama_cfg.get('maoyan_flaresolverr_url') or '').strip(),
        '--maoyan-dashboard-url', (drama_cfg.get('maoyan_dashboard_url') or 'https://piaofang.maoyan.com/i/dashboard/movie').strip(),
        '--maoyan-web-heat-url', (drama_cfg.get('maoyan_web_heat_url') or 'https://piaofang.maoyan.com/web-heat').strip(),
        '--maoyan-web-heat-top-n', str(int(drama_cfg.get('maoyan_web_heat_top_n', 0) or 0)),
        '--maoyan-whitelist-keywords', (drama_cfg.get('maoyan_whitelist_keywords') or '').strip(),
        '--maoyan-blacklist-keywords', (drama_cfg.get('maoyan_blacklist_keywords') or '').strip(),
        '--maoyan-web-movie-url', (drama_cfg.get('maoyan_web_movie_url') or 'https://piaofang.maoyan.com/web-heat#4').strip(),
        '--maoyan-web-movie-top-n', str(int(drama_cfg.get('maoyan_web_movie_top_n', 0) or 0)),
        '--maoyan-web-movie-whitelist-keywords', (drama_cfg.get('maoyan_web_movie_whitelist_keywords') or '').strip(),
        '--maoyan-web-movie-blacklist-keywords', (drama_cfg.get('maoyan_web_movie_blacklist_keywords') or '').strip(),
        '--douban-url', _app()._normalize_douban_collection_url(
            str(drama_cfg.get('douban_url') or ''),
            fallback_url='https://m.douban.com/subject_collection/tv_american',
        ),
        '--douban-top-n', str(int(drama_cfg.get('douban_top_n', 0) or 0)),
        '--douban-asia-top-n', str(int(drama_cfg.get('douban_asia_top_n', drama_cfg.get('douban_top_n', 0)) or 0)),
        '--douban-domestic-top-n', str(int(drama_cfg.get('douban_domestic_top_n', drama_cfg.get('douban_top_n', 0)) or 0)),
        '--douban-variety-top-n', str(int(drama_cfg.get('douban_variety_top_n', drama_cfg.get('douban_top_n', 0)) or 0)),
        '--douban-animation-top-n', str(int(drama_cfg.get('douban_animation_top_n', drama_cfg.get('douban_top_n', 0)) or 0)),
        '--douban-whitelist-keywords', (drama_cfg.get('douban_whitelist_keywords') or '').strip(),
        '--douban-blacklist-keywords', (drama_cfg.get('douban_blacklist_keywords') or '').strip(),
        '--douban-asia-whitelist-keywords', (drama_cfg.get('douban_asia_whitelist_keywords') or '').strip(),
        '--douban-asia-blacklist-keywords', (drama_cfg.get('douban_asia_blacklist_keywords') or '').strip(),
        '--douban-domestic-whitelist-keywords', (drama_cfg.get('douban_domestic_whitelist_keywords') or '').strip(),
        '--douban-domestic-blacklist-keywords', (drama_cfg.get('douban_domestic_blacklist_keywords') or '').strip(),
        '--douban-variety-whitelist-keywords', (drama_cfg.get('douban_variety_whitelist_keywords') or '').strip(),
        '--douban-variety-blacklist-keywords', (drama_cfg.get('douban_variety_blacklist_keywords') or '').strip(),
        '--douban-animation-whitelist-keywords', (drama_cfg.get('douban_animation_whitelist_keywords') or '').strip(),
        '--douban-animation-blacklist-keywords', (drama_cfg.get('douban_animation_blacklist_keywords') or '').strip(),
        '--remove-movie-premiere-after-days', str(_drama_cfg_int(drama_cfg, 'remove_movie_premiere_after_days', 365)),
        '--remove-web-movie-after-days', str(_drama_cfg_int(drama_cfg, 'remove_web_movie_after_days', -1)),
        '--remove-finished-after-days', str(_drama_cfg_int(drama_cfg, 'remove_finished_after_days', -1)),
        '--stale-finished-days', str(_drama_cfg_int(drama_cfg, 'stale_finished_days', 14, min_value=0)),
        '--finish-detect-mode', (drama_cfg.get('finish_detect_mode') or 'hybrid').strip(),
        '--line-keywords', (drama_cfg.get('line_keywords') or '上线,开播').strip(),
        '--title-alias-map', (drama_cfg.get('title_alias_map') or '').strip(),
        '--drama-library-file', _app().DRAMA_LIBRARY_FILE,
        '--managed-scope', ('source' if bool(drama_cfg.get('managed_scope_source_only', True)) else 'key'),
        '--dump-source-titles', dump_path,
        '--dry-run',
    ]

    tmdb_api_key = (drama_cfg.get('tmdb_api_key') or os.environ.get('TMDB_API_KEY') or '').strip()
    if tmdb_api_key:
        cmd.extend(['--tmdb-api-key', tmdb_api_key])
    tmdb_language = (drama_cfg.get('tmdb_language') or 'zh-CN').strip() or 'zh-CN'
    tmdb_region = (drama_cfg.get('tmdb_region') or 'CN').strip() or 'CN'
    tmdb_year_tolerance = _drama_cfg_int(drama_cfg, 'tmdb_year_tolerance', 2, min_value=0)
    tmdb_min_score = _drama_cfg_int(drama_cfg, 'tmdb_min_score', 70, min_value=1)
    cmd.extend(['--tmdb-language', tmdb_language, '--tmdb-region', tmdb_region])
    cmd.extend(['--tmdb-year-tolerance', str(tmdb_year_tolerance), '--tmdb-min-score', str(tmdb_min_score)])

    moviepilot_sync_cfg = drama_cfg.get('moviepilot_sync') if isinstance(drama_cfg.get('moviepilot_sync'), dict) else {}
    moviepilot_base_url = (
        moviepilot_sync_cfg.get('base_url')
        or os.environ.get('MOVIEPILOT_BASE_URL')
        or ''
    ).strip()
    moviepilot_api_token = (
        moviepilot_sync_cfg.get('api_token')
        or os.environ.get('MOVIEPILOT_API_TOKEN')
        or ''
    ).strip()
    moviepilot_timeout = _drama_cfg_int(moviepilot_sync_cfg, 'timeout_seconds', 15, min_value=3, max_value=120)
    _selected_sources = _normalize_drama_sources(drama_cfg.get('source'))
    if ('mp_ranking' in _selected_sources) or ('all' in _selected_sources):
        _mp_min_year = _drama_cfg_int(drama_cfg, 'mp_ranking_min_year', 0, min_value=0)
        _mp_ended_grace = _drama_cfg_int(drama_cfg, 'mp_ranking_ended_grace_days', 14, min_value=0)
        cmd.extend(['--mp-ranking-min-year', str(_mp_min_year)])
        cmd.extend(['--mp-ranking-categories', str(drama_cfg.get('mp_ranking_categories') or '').strip()])
        cmd.extend(['--mp-ranking-regions', str(drama_cfg.get('mp_ranking_regions') or '').strip()])
        cmd.extend(['--mp-ranking-air-statuses', str(drama_cfg.get('mp_ranking_air_statuses') or '').strip()])
        cmd.extend(['--mp-ranking-ended-grace-days', str(_mp_ended_grace)])
        if moviepilot_base_url:
            cmd.extend(['--moviepilot-url', moviepilot_base_url])
        if moviepilot_api_token:
            cmd.extend(['--moviepilot-token', moviepilot_api_token])
        cmd.extend(['--moviepilot-timeout', str(moviepilot_timeout)])

    post_url = (drama_cfg.get('post_url') or '').strip()
    if post_url:
        cmd.extend(['--post-url', post_url])
    if bool(drama_cfg.get('include_maoyan_web_heat', True)):
        cmd.append('--include-maoyan-web-heat')
    if bool(drama_cfg.get('append_to_whitelist', True)):
        cmd.append('--append')

    try:
        timeout_seconds = _estimate_drama_run_timeout(drama_cfg)
        proc = _app().subprocess.run(
            cmd,
            cwd=_app().ROOT_DIR,
            capture_output=True,
            timeout=timeout_seconds,
            check=False,
            env=_app()._build_tmdb_proxy_env(),
        )
        stdout_text = _decode_subprocess_output(proc.stdout)
        stderr_text = _decode_subprocess_output(proc.stderr)
        if proc.returncode != 0:
            err_summary = (stderr_text or stdout_text or '').strip() or f'执行失败 (exit={proc.returncode})'
            return False, {}, err_summary
        if not os.path.exists(dump_path):
            return False, {}, '未生成来源映射文件，请重试。'
        with open(dump_path, 'r', encoding='utf-8') as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return False, {}, '来源映射格式错误。'
        return True, data, ''
    except _app().subprocess.TimeoutExpired:
        return False, {}, '执行超时，请检查网络连通性后重试。'
    except Exception as e:
        return False, {}, f'执行异常: {e}'
    finally:
        try:
            if os.path.exists(dump_path):
                os.remove(dump_path)
        except Exception:
            pass


__all__ = [
    "MOVIEPILOT_DOWNLOADER_DEFAULT",
    "MOVIEPILOT_PACK_VIDEO_EXTS",
    "_MOVIEPILOT_PACK_EPISODE_RE",
    "_append_drama_calendar_log",
    "_apply_tv_filters_source_norms",
    "_backfill_tv_filters_source_titles_from_map",
    "_build_drama_library_merged_view",
    "_build_drama_summary_items",
    "_build_tv_filters_edit_view",
    "_clear_drama_calendar_tv_filters",
    "_collect_added_titles",
    "_collect_removed_titles",
    "_collect_state_source_norms",
    "_decode_subprocess_output",
    "_default_tv_channel_filters",
    "_drama_calendar_log_cache_key",
    "_drama_cfg_int",
    "_drama_linkage_cfg_from_form",
    "_drama_sources_csv",
    "_ensure_custom_tv_titles_kept",
    "_estimate_drama_run_timeout",
    "_extract_drama_count",
    "_is_custom_source_tag",
    "_is_moviepilot_media_type",
    "_is_moviepilot_tv_type",
    "_label_for_source_tag",
    "_load_drama_calendar_state",
    "_load_tv_filters_source_map_from_state",
    "_merge_regex_values",
    "_moviepilot_acceptable_titles",
    "_moviepilot_filter_identity",
    "_moviepilot_identity_label",
    "_moviepilot_maybe_start_pack_file_selection",
    "_moviepilot_normalize_media_title",
    "_moviepilot_pack_file_episode",
    "_moviepilot_pack_file_selection_enabled",
    "_moviepilot_pack_file_selection_worker",
    "_moviepilot_pack_names_match",
    "_moviepilot_pack_normalize_name",
    "_moviepilot_parse_speed_kbps",
    "_moviepilot_qb_downloader_config",
    "_moviepilot_search_and_download_missing_episodes",
    "_moviepilot_stall_watchdog",
    "_moviepilot_tmdb_accepted_years",
    "_moviepilot_tmdb_enriched_titles",
    "_moviepilot_tmdb_season_episode_count",
    "_moviepilot_torrent_episode_coverage",
    "_normalize_custom_source_tag",
    "_normalize_drama_sources",
    "_normalize_moviepilot_base_url",
    "_parse_drama_form_int",
    "_prune_tv_filters_finished_titles",
    "_read_drama_calendar_log_lines",
    "_reset_drama_calendar_log",
    "_resolve_moviepilot_sync_runtime",
    "_run_drama_calendar_source_map",
    "_run_drama_calendar_update",
    "_save_drama_calendar_state",
    "_short_source_label",
    "_summarize_drama_output_lines",
    "_sync_added_titles_to_moviepilot",
    "_sync_removed_titles_to_moviepilot",
    "_track_moviepilot_gap_download",
]
