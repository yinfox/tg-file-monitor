"""Read-only subscription cards and TMDB poster lookup."""

import re
from urllib.parse import urlsplit


def positive_int(value):
    try:
        return max(0, int(value))
    except (ValueError, TypeError):
        return 0


def media_type(value):
    value = str(value or "").strip().lower()
    if value in ("movie", "movies", "电影"):
        return "movie"
    if value in ("tv", "tvshow", "tv_show", "series", "电视剧"):
        return "tv"
    return ""


def tmdb_id(item):
    legacy_id = positive_int(item.get("tmdbid")) or positive_int(item.get("tmdb_id"))
    if legacy_id:
        return legacy_id
    source = str(item.get("media_source") or "").strip().lower()
    if source in ("tmdb", "themoviedb"):
        return positive_int(item.get("media_id"))
    return 0


def tmdb_poster(value):
    """Only return TMDB image URLs, never arbitrary upstream image hosts."""
    value = str(value or "").strip()
    if re.fullmatch(r"/[A-Za-z0-9_-]+\.(?:jpg|png|webp)", value, re.I):
        return f"https://image.tmdb.org/t/p/w342{value}"
    try:
        parsed = urlsplit(value)
    except ValueError:
        return ""
    if parsed.scheme not in ("http", "https") or parsed.netloc != "image.tmdb.org":
        return ""
    match = re.fullmatch(r"/t/p/(?:original|w\d+)(/[A-Za-z0-9_-]+\.(?:jpg|png|webp))", parsed.path, re.I)
    return f"https://image.tmdb.org/t/p/w342{match.group(1)}" if match else ""


def subscription_cards(items):
    cards = []
    seen = set()
    for item in items:
        kind = media_type(item.get("type"))
        title = str(item.get("name") or "").strip()
        if not kind or not title:
            continue
        media_id = tmdb_id(item)
        season = positive_int(item.get("season")) if kind == "tv" else 0
        year = str(item.get("year") or "").strip()
        key = (kind, str(media_id) if media_id else (title.casefold(), year), season)
        if key in seen:
            continue
        seen.add(key)
        cards.append({
            "title": title, "media_type": kind, "year": year, "season": season,
            "tmdb_id": media_id, "poster": tmdb_poster(item.get("poster")),
            "total_episode": positive_int(item.get("total_episode")),
            "tmdb_url": f"https://www.themoviedb.org/{kind}/{media_id}" if media_id else "",
        })
    return cards


def _norm(text):
    return re.sub(r"[\W_]+", "", str(text or "").casefold())


def library_key(item):
    key = f"{item.get('media_type', '')}:{positive_int(item.get('tmdb_id'))}:{positive_int(item.get('season'))}"
    if not positive_int(item.get('tmdb_id')):
        # 无 TMDB ID 的条目用标题区分，避免所有 tv:0:0 共用一个键串数据
        key += f":{_norm(item.get('title'))}"
    return key


def _emby_fetch_all(request_json, base_url, api_key, path, params, timeout=15, page_size=200, max_pages=100):
    """分页拉全量：首页拿到 TotalRecordCount 后，剩余页并发拉取（3 路）。

    远程 Emby（1s+ RTT）下串行 19 页要 30s，并发后 10s 内，又不打满 Emby CPU。
    电影库等大库用 page_size=500 + max_pages=400（上限 20 万条）。
    """

    def _fetch_page(page):
        ok, payload, error = request_json(base_url, api_key, path,
            params={**params, 'StartIndex': str(page * page_size), 'Limit': str(page_size)}, timeout=timeout)
        if not ok or not isinstance(payload, dict) or not isinstance(payload.get('Items'), list):
            raise ValueError('Emby response incomplete')
        return page, payload

    first_page, first = _fetch_page(0)
    entries = first['Items']
    if not entries:
        return []
    total = first.get('TotalRecordCount')
    if not isinstance(total, int):
        # 服务端不给总数：退回串行短页终止逻辑
        result, seen = [], set()
        page_entries = entries
        page = 0
        while page_entries:
            ids = {str(entry.get('Id')) for entry in page_entries}
            if not ids - seen:
                raise ValueError('Repeated Emby page')
            seen.update(ids)
            result.extend(page_entries)
            if len(page_entries) < page_size:
                return result
            page += 1
            if page >= max_pages:
                raise ValueError('Emby pagination limit')
            _, payload = _fetch_page(page)
            page_entries = payload['Items']
        return result
    pages_needed = min(max_pages, max(1, -(-total // page_size)))
    if -(-total // page_size) > max_pages:
        raise ValueError('Emby pagination limit')
    by_page = {0: entries}
    if pages_needed > 1:
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=3, thread_name_prefix='emby-page') as pool:
            for page, payload in pool.map(_fetch_page, range(1, pages_needed)):
                by_page[page] = payload['Items']
    result, seen = [], set()
    for page in range(pages_needed):
        page_entries = by_page.get(page) or []
        ids = {str(entry.get('Id')) for entry in page_entries}
        if page_entries and not ids - seen:
            raise ValueError('Repeated Emby page')
        seen.update(ids)
        result.extend(page_entries)
    return result


def _emby_is_real(entry):
    return entry.get('IsMissing') not in (True, 'true', 'True', 1) and str(entry.get('LocationType') or '').lower() not in ('virtual', 'missing')


def _entry_tmdb_id(entry):
    """大小写无关读取 Emby 条目 ProviderIds 中的 TMDB ID。"""
    if not isinstance(entry, dict):
        return 0
    provider = entry.get('ProviderIds')
    if not isinstance(provider, dict):
        return 0
    for key, value in provider.items():
        if str(key or '').strip().lower() == 'tmdb':
            tid = positive_int(value)
            if tid:
                return tid
    return 0


def _emby_path_allowed(entry, path_prefixes):
    """配置了路径白名单时，主 Path 或任一 MediaSources[].Path 命中前缀即放行；
    所有路径均缺失的条目保守保留。

    匹配规则（任一命中即通过）：
    1. Path 以配置前缀开头（前缀末尾的 / 可有可无）；
    2. 前缀的最后一段目录名作为完整路径段出现在 Path 中——
       Emby 容器内的挂载根常与本机填写根不同（如本机 /CloudNAS/115open
       而 Emby 里是 /media/115open），按整段目录名匹配可兼容这种差异，
       同时避免误中同名子串（如 115open-backup 不会命中 115open）。
       该兜底仅对含字母/数字的「有辨识度」段名启用：纯中文通用库名
       （电影/电视剧/剧集 等）在每个网盘下都会重复出现（如
       /media/光鸭/电视剧/...），整段匹配会把其它盘的文件误判成已入库，
       这类前缀只走规则 1 的严格前缀匹配。
    """
    if not path_prefixes:
        return True
    if not isinstance(entry, dict):
        return False
    paths = []
    main_path = str(entry.get('Path') or '').strip().replace('\\', '/')
    if main_path:
        paths.append(main_path)
    media_sources = entry.get('MediaSources')
    if isinstance(media_sources, list):
        for src in media_sources:
            if not isinstance(src, dict):
                continue
            src_path = str(src.get('Path') or '').strip().replace('\\', '/')
            if src_path and src_path not in paths:
                paths.append(src_path)
    if not paths:
        return True
    for path in paths:
        path_padded = f"/{path.strip('/')}/"
        for raw in path_prefixes:
            prefix = str(raw or '').strip().replace('\\', '/')
            if not prefix:
                continue
            head = prefix if prefix.endswith('/') else prefix + '/'
            if path == prefix.rstrip('/') or path.startswith(head):
                return True
            last_seg = prefix.rstrip('/').rsplit('/', 1)[-1]
            if last_seg and re.search(r'[A-Za-z0-9]', last_seg) and f"/{last_seg}/" in path_padded:
                return True
    return False


def _emby_match_entry(entry, emby_type, identity, title_norm, alias_norms=None):
    if entry.get('Type') != emby_type or not _emby_is_real(entry):
        return False
    entry_tmdb = _entry_tmdb_id(entry)
    if identity:
        if entry_tmdb:
            return entry_tmdb == identity
        # Emby 中缺少 TMDB ID 的同名副本允许按标题/别名兜底匹配，但冲突 TMDB ID 严禁匹配。
    name_norms = {n for n in [title_norm, *(alias_norms or ())] if n}
    if not name_norms:
        return False
    entry_norms = {_norm(entry.get('Name')), _norm(entry.get('OriginalTitle'))}
    entry_norms.discard('')
    return bool(name_norms & entry_norms)


def emby_library_status(request_json, base_url, api_key, user_id, item, path_prefixes=None):
    """单条目版（保留给旧调用方）：新代码请用 emby_library_status_bulk。"""
    unknown = {"state": "unknown", "label": "Emby 状态未知", "episodes": [], "count": 0}
    kind = item.get('media_type')
    identity = positive_int(item.get('tmdb_id'))
    season = positive_int(item.get('season'))
    title = str(item.get('title') or '').strip()
    if kind not in ('movie', 'tv') or (not identity and not title):
        return {**unknown, "label": "Emby 待匹配"}
    emby_type = 'Movie' if kind == 'movie' else 'Series'
    try:
        alias_norms = [_norm(a) for a in (item.get('aliases') or []) if _norm(a)]
        items_endpoint = '/Items' if (path_prefixes or not user_id) else f'/Users/{user_id}/Items'
        if identity:
            candidates = _emby_fetch_all(request_json, base_url, api_key, items_endpoint, {
                'Recursive': 'true', 'IncludeItemTypes': emby_type,
                'AnyProviderIdEquals': f'tmdb.{identity}', 'Fields': 'ProviderIds,OriginalTitle,LocationType,IsMissing,DateCreated,Path,MediaSources',
            })
        else:
            candidates = _emby_fetch_all(request_json, base_url, api_key, items_endpoint, {
                'Recursive': 'true', 'IncludeItemTypes': emby_type,
                'SearchTerm': title, 'Fields': 'ProviderIds,OriginalTitle,LocationType,IsMissing,DateCreated,Path,MediaSources',
            })
        matches = [entry for entry in candidates if _emby_match_entry(entry, emby_type, identity, _norm(title), alias_norms)]
        return _build_tv_status(request_json, base_url, api_key, user_id, item, kind, matches, path_prefixes=path_prefixes)
    except (ValueError, TypeError, KeyError, OSError):
        return unknown


def _numbers_have_gap(numbers):
    """集号中间是否有空洞：存在缺集 k，但后面还有更大的集号（如 1..6,9..20 缺 7/8）。

    只认「max 以内的中间缺集」：连续更到 max 不算，只更了头几集也不算。
    这种空洞通常是 strm 重命名窗口里 Emby 瞬时看不到某几集造成的漏统计，
    调用方据此安排一次短延时复核。
    """
    if not numbers:
        return False
    mx = max(numbers)
    if mx < 2:
        return False
    for k in range(1, mx):
        if k not in numbers:
            return True
    return False


def _tv_numbers_have_gap(numbers, whole_series):
    if whole_series:
        by_season = {}
        for s, n in numbers:
            by_season.setdefault(s, set()).add(n)
        return any(_numbers_have_gap(nums) for nums in by_season.values())
    return _numbers_have_gap(numbers)


def _build_tv_status(request_json, base_url, api_key, user_id, item, kind, matches, path_prefixes=None):
    """由已匹配的 Emby 条目构建入库状态。电视剧 season=0 表示整剧聚合。"""
    season = positive_int(item.get('season'))
    if kind == 'movie':
        if path_prefixes:
            matches = [entry for entry in matches if _emby_path_allowed(entry, path_prefixes)]
        date_created = str((matches[0] or {}).get('DateCreated') or '') if matches else ''
        return {"state": 'complete' if matches else 'none', "label": 'Emby 已入库' if matches else 'Emby 未入库', "episodes": [], "count": int(bool(matches)), "date_created": date_created}
    numbers = set()
    filtered_by_path = 0
    whole_series = not season
    for series in matches:
        # 启用路径白名单时不传 UserId，避免 Emby 按用户视图折叠多网盘合并版本隐藏白名单分集
        params = {
            **({'UserId': user_id} if (user_id and not path_prefixes) else {}),
            'Fields': 'ParentIndexNumber,IndexNumber,IndexNumberEnd,LocationType,IsMissing,Path,MediaSources',
        }
        if not whole_series:
            params['Season'] = str(season)
        episodes = _emby_fetch_all(request_json, base_url, api_key, f"/Shows/{series['Id']}/Episodes", params)
        for episode in episodes:
            start = positive_int(episode.get('IndexNumber'))
            end = positive_int(episode.get('IndexNumberEnd')) or start
            if not (_emby_is_real(episode) and start and start <= end <= start + 1000):
                continue
            raw_season = episode.get('ParentIndexNumber')
            if raw_season in (None, ''):
                ep_season = 1 if whole_series else season
            else:
                ep_season = positive_int(raw_season)
            if whole_series and ep_season < 1:
                continue
            if not whole_series and ep_season != season:
                continue
            if not _emby_path_allowed(episode, path_prefixes):
                filtered_by_path += (end - start + 1)
                continue
            if whole_series:
                for n in range(start, end + 1):
                    numbers.add((ep_season, n))
            else:
                numbers.update(range(start, end + 1))
    total = positive_int(item.get('total_episode'))
    extra_meta = {'filtered_by_path': filtered_by_path} if filtered_by_path > 0 else {}
    if whole_series:
        # 整剧模式也展示总集数（来自 MP 订阅或 TMDB 详情）。
        # MP 单季订阅的 total_episode 是季级数字，整剧聚合跨季合计后会出现
        # 「入库 35/22 集」倒挂：此时以实际入库数为准，避免角标自相矛盾。
        count = len(numbers)
        if total > 0 and count > total:
            total = count
        complete = total > 0 and count >= total
        state = 'complete' if complete else 'partial' if numbers else 'none'
        if not numbers:
            label = 'Emby 未入库'
        elif total:
            label = f'Emby {count}/{total} 集' + (' · 已齐' if complete else '')
        else:
            label = f'Emby 已入库 {count} 集'
        return {"state": state, "label": label,
                "episodes": sorted(f'S{s:02d}E{n:02d}' for s, n in numbers),
                "count": count, "total": total,
                "gap_suspect": _tv_numbers_have_gap(numbers, True),
                "total_missing": bool(item.get('_series_total_missing')) and not total,
                **extra_meta}
    complete = total > 0 and set(range(1, total + 1)).issubset(numbers)
    state = 'complete' if complete else 'partial' if numbers else 'none'
    label = f'Emby {len(numbers)}/{total} 集' if total else f'Emby 已入库 {len(numbers)} 集'
    if complete:
        label += ' · 已齐'
    if not numbers:
        label = 'Emby 未入库'
    return {"state": state, "label": label, "episodes": sorted(numbers),
            "count": len(numbers), "total": total,
            "gap_suspect": _numbers_have_gap(numbers),
            **extra_meta}


def emby_library_status_bulk(request_json, base_url, api_key, user_id, items, series_total_resolver=None, path_prefixes=None):
    """批量版：Series/Movie 清单各拉一次，本地匹配，避免每条目一次全库 SearchTerm 搜索打爆 Emby。

    返回 {library_key: status}。清单拉取失败时所有条目回 unknown（调用方短缓存兜底）。
    series_total_resolver：可选回调 item->int，给整剧聚合（season=0）且缺 total_episode 的
    条目补 TMDB 全季总集数——多季剧角标必须展示「入库/总集数」，不能只显示入库数。
    """
    unknown = {"state": "unknown", "label": "Emby 状态未知", "episodes": [], "count": 0}
    results = {}
    todo = []
    for item in items:
        kind = item.get('media_type')
        identity = positive_int(item.get('tmdb_id'))
        title = str(item.get('title') or '').strip()
        key = library_key(item)
        if kind not in ('movie', 'tv') or (not identity and not title):
            results[key] = {**unknown, "label": "Emby 待匹配"}
        else:
            todo.append(item)
    if not todo:
        return results
    if series_total_resolver:
        for item in todo:
            if (item.get('media_type') == 'tv' and not positive_int(item.get('season'))
                    and not positive_int(item.get('total_episode'))):
                try:
                    resolved_total = positive_int(series_total_resolver(item))
                except Exception:
                    resolved_total = 0
                if resolved_total:
                    item['total_episode'] = resolved_total
                else:
                    # 解析失败也打标记，避免前端每次刷新都触发重查死循环
                    item['_series_total_missing'] = True
    indexes = {}
    # 启用路径白名单时改查全局 /Items（不带 /Users/{user_id}），避免 Emby 折叠多网盘合并版本。
    items_path = '/Items' if (path_prefixes or not user_id) else f'/Users/{user_id}/Items'
    # 剧集库规模可控，全量清单一次拉取本地匹配。
    if any(i.get('media_type') == 'tv' for i in todo):
        try:
            entries = _emby_fetch_all(request_json, base_url, api_key,
                items_path,
                {'Recursive': 'true', 'IncludeItemTypes': 'Series',
                 'Fields': 'ProviderIds,OriginalTitle,LocationType,IsMissing'}, timeout=20)
            indexes['tv'] = [e for e in entries if isinstance(e, dict)]
        except (ValueError, TypeError, KeyError, OSError):
            for item in todo:
                if item.get('media_type') == 'tv':
                    results[library_key(item)] = dict(unknown)
    # 电影库几万部：整批（如海报墙全量 50+ 条）走大页全量扫一次（Limit=500、上限 400 页=20 万条）
    # 本地匹配；少量条目（如增量失效只重查一两部）直接逐条定向查，不为一部片扫全库；
    # 扫失败也退回逐条定向兜底：有 TMDB ID 走 AnyProviderIdEquals 精确命中，否则 SearchTerm 标题召回后本地归一化过滤。
    movie_todo = [i for i in todo if i.get('media_type') == 'movie']
    if movie_todo:
        if len(movie_todo) <= 3:
            indexes['movie'] = None  # 少量条目直接走 _lookup_movie 定向查询
        else:
            try:
                movie_entries = _emby_fetch_all(request_json, base_url, api_key, items_path,
                {'Recursive': 'true', 'IncludeItemTypes': 'Movie',
                 'Fields': 'ProviderIds,OriginalTitle,LocationType,IsMissing,DateCreated,Path,MediaSources'},
                timeout=20, page_size=500, max_pages=400)
                indexes['movie'] = [e for e in movie_entries if isinstance(e, dict)]
            except (ValueError, TypeError, KeyError, OSError):
                indexes['movie'] = None  # 全量扫失败：_resolve_one 退回逐条定向查询

    def _lookup_movie(item):
        identity = positive_int(item.get('tmdb_id'))
        title = str(item.get('title') or '').strip()
        title_norm = _norm(title)
        alias_norms = [_norm(a) for a in (item.get('aliases') or []) if _norm(a)]
        candidates = []
        try:
            if identity:
                ok, payload, _err = request_json(base_url, api_key, items_path, params={
                    'Recursive': 'true', 'IncludeItemTypes': 'Movie',
                    'AnyProviderIdEquals': f'tmdb.{identity}',
                    'Fields': 'ProviderIds,OriginalTitle,LocationType,IsMissing,DateCreated,Path,MediaSources', 'Limit': '10',
                }, timeout=15)
                if ok and isinstance(payload, dict):
                    candidates = [e for e in (payload.get('Items') or []) if isinstance(e, dict)]
            if not candidates and title_norm:
                ok, payload, _err = request_json(base_url, api_key, items_path, params={
                    'Recursive': 'true', 'IncludeItemTypes': 'Movie',
                    'SearchTerm': title,
                    'Fields': 'ProviderIds,OriginalTitle,LocationType,IsMissing,DateCreated,Path,MediaSources', 'Limit': '20',
                }, timeout=15)
                if ok and isinstance(payload, dict):
                    candidates = [e for e in (payload.get('Items') or []) if isinstance(e, dict)]
        except (ValueError, TypeError, KeyError, OSError):
            candidates = []
        return [e for e in candidates if _emby_match_entry(e, 'Movie', identity, title_norm, alias_norms)]

    def _resolve_one(item):
        """解析单条目：电影含定向查询，剧集命中后拉分集列表。远程 Emby 高延迟下
        串行要几分钟；3 路并发压到几十秒内，又不至于把 Emby CPU 打满。"""
        kind = item.get('media_type')
        emby_type = 'Movie' if kind == 'movie' else 'Series'
        identity = positive_int(item.get('tmdb_id'))
        title_norm = _norm(item.get('title'))
        alias_norms = [_norm(a) for a in (item.get('aliases') or []) if _norm(a)]
        key = library_key(item)
        try:
            if kind == 'movie':
                if indexes.get('movie') is not None:
                    matches = [e for e in indexes['movie'] if _emby_match_entry(e, emby_type, identity, title_norm, alias_norms)]
                else:
                    matches = _lookup_movie(item)
            else:
                matches = [e for e in indexes.get('tv') or [] if _emby_match_entry(e, emby_type, identity, title_norm, alias_norms)]
            return key, _build_tv_status(request_json, base_url, api_key, user_id, item, kind, matches, path_prefixes=path_prefixes)
        except (ValueError, TypeError, KeyError, OSError):
            return key, dict(unknown)

    remaining = [item for item in todo if library_key(item) not in results]
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=3, thread_name_prefix='emby-status') as pool:
        for key, status in pool.map(_resolve_one, remaining):
            results[key] = status
    return results


def resolve_poster(request_get, api_key, language, *, title, kind="", tmdb_id=0, year="", aliases=None):
    """Resolve only exact title matches when the subscription has no TMDB ID.

    匹配增强：
    - aliases 参与搜索与比对（名单别名通常是原名/英文名，解决中文名在 TMDB 零结果，如「伊甸园之东」）。
    - 严格匹配全灭时对热度前 5 的候选拉 translations 比对各地译名（解决 TMDB 搜索不返回中文名，
      如「终极名单」搜出来是 The Terminal List）。
    """
    empty = {"poster": "", "tmdb_id": 0, "tmdb_url": "", "media_type": kind, "year": year, "total_episode": 0}
    if not api_key:
        return {**empty, "message": "未配置 TMDB API Key"}
    queries = []
    for q in [title] + list(aliases or []):
        q = str(q or "").strip()
        if q and q not in queries:
            queries.append(q)
    if kind in ("movie", "tv") and tmdb_id:
        paths = [f"{kind}/{tmdb_id}"]
    else:
        base = f"search/{kind if kind in ('movie', 'tv') else 'multi'}"
        paths = [f"{base}?query={q}" for q in queries] or [f"{base}?query="]
    try:
        data = None
        path = paths[0]
        for candidate_path in paths:
            if '?' in candidate_path:
                # 搜索路径：逐查询词尝试，直到有结果
                query = candidate_path.split('query=', 1)[1]
                params = {"api_key": api_key, "language": language, "query": query, "include_adult": "false"}
                if year and kind:
                    params["year" if kind == "movie" else "first_air_date_year"] = year
                response = request_get(f"https://api.themoviedb.org/3/search/{kind if kind in ('movie', 'tv') else 'multi'}",
                                       params=params, timeout=10, proxy_scope="service")
                if response.status_code != 200:
                    return {**empty, "message": "TMDB 暂时不可用"}
                payload = response.json()
                if not isinstance(payload, dict):
                    return {**empty, "message": "TMDB 暂时不可用"}
                path = f"search/{kind if kind in ('movie', 'tv') else 'multi'}"
                if payload.get("results"):
                    data = payload
                    break
                data = payload  # 保留最后一次空结果
            else:
                path = candidate_path
                response = request_get(f"https://api.themoviedb.org/3/{candidate_path}",
                                       params={"api_key": api_key, "language": language},
                                       timeout=10, proxy_scope="service")
                if response.status_code != 200:
                    return {**empty, "message": "TMDB 暂时不可用"}
                data = response.json()
                if not isinstance(data, dict):
                    return {**empty, "message": "TMDB 暂时不可用"}
        if data is None:
            return {**empty, "message": "暂无匹配海报"}
        if path.startswith("search/"):
            normalize = lambda text: re.sub(r"[\W_]+", "", str(text or "").casefold())
            targets = {normalize(q) for q in queries if normalize(q)}

            def _collect(items, check_year):
                found = []
                for item in items:
                    if not isinstance(item, dict):
                        continue
                    item_kind = kind or media_type(item.get("media_type"))
                    if not item_kind:
                        continue
                    names = [item.get(k) for k in ("name", "original_name", "title", "original_title")]
                    if not targets & {normalize(name) for name in names}:
                        continue
                    if check_year and year:
                        date = str(item.get("release_date") or item.get("first_air_date") or "")
                        if date[:4] != year:
                            continue
                    found.append((item, item_kind))
                return found

            results = data.get("results") or []
            matches = _collect(results, check_year=True)
            if not matches and year:
                # 名单年份常与 TMDB 差一年，年份过滤把结果全杀掉时放宽重试。
                matches = _collect(results, check_year=False)
            if not matches and results:
                # 译名兜底：TMDB 搜索的 name 常是原文（如 The Terminal List），
                # 拉热度前 5 候选的 translations 比对各地中文/原文译名。
                ranked = sorted(
                    [r for r in results if isinstance(r, dict)],
                    key=lambda r: float(r.get("popularity") or 0), reverse=True)[:5]
                for candidate in ranked:
                    cand_kind = kind or media_type(candidate.get("media_type"))
                    cand_id = positive_int(candidate.get("id"))
                    if cand_kind not in ("movie", "tv") or not cand_id:
                        continue
                    try:
                        tr_resp = request_get(
                            f"https://api.themoviedb.org/3/{cand_kind}/{cand_id}/translations",
                            params={"api_key": api_key}, timeout=8, proxy_scope="service")
                        if getattr(tr_resp, "status_code", 0) != 200:
                            continue
                        names = []
                        for tr in (tr_resp.json() or {}).get("translations") or []:
                            tr_data = tr.get("data") or {}
                            names.extend([tr_data.get("name"), tr_data.get("title")])
                        if targets & {normalize(n) for n in names}:
                            matches = [(candidate, cand_kind)]
                            break
                    except (ValueError, TypeError, AttributeError, OSError):
                        continue
            if not matches:
                return {**empty, "message": "暂无匹配海报"}
            if len(matches) > 1:
                # 同名多部时取热度最高者，避免一律不给海报。
                matches.sort(key=lambda pair: float(pair[0].get("popularity") or 0), reverse=True)
            data, kind = matches[0]
        tmdb_id = positive_int(data.get("id"))
        result = {
            "poster": tmdb_poster(data.get("poster_path")), "tmdb_id": tmdb_id,
            "tmdb_url": f"https://www.themoviedb.org/{kind}/{tmdb_id}" if tmdb_id else "",
            "media_type": kind,
            "year": str(data.get("release_date") or data.get("first_air_date") or year)[:4],
            "total_episode": 0,
        }
        # 电视剧顺手拿总集数（详情接口很轻，且在后台线程里跑）。
        if kind == "tv" and tmdb_id:
            try:
                detail = request_get(f"https://api.themoviedb.org/3/tv/{tmdb_id}",
                                     params={"api_key": api_key, "language": language},
                                     timeout=8, proxy_scope="service")
                if getattr(detail, "status_code", 0) == 200:
                    result["total_episode"] = positive_int((detail.json() or {}).get("number_of_episodes"))
            except (ValueError, TypeError, AttributeError, OSError):
                pass
        return result
    except (ValueError, TypeError, AttributeError, OSError):
        return {**empty, "message": "海报暂时无法加载"}
