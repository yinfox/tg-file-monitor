"""Huangguo short-drama and AI category crawl & download service."""

from __future__ import annotations

import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

# Episode URLs embed the site's host, and the site rotates throwaway hosts
# regularly (19 distinct hosts seen in one state file).  The download-state
# keys must therefore ignore the host entirely, otherwise every host change
# turns into a full re-download of episodes that were already fetched.
_VIDEO_PATH_RE = re.compile(r"/video/\d+(?:/ep-\d+)?/?", re.IGNORECASE)


def _huangguo_download_key(url) -> str:
    """Host-independent identity for a Huangguo episode URL.

    Returns the ``/video/<id>[/ep-N]/`` path (lowercased) when the URL is a
    video page; otherwise the raw URL as a last-resort fallback.
    """
    raw = str(url or "").strip()
    match = _VIDEO_PATH_RE.search(raw)
    if match:
        return match.group(0).strip("/").lower()
    return raw


def _normalize_downloaded_keys(downloaded: dict) -> tuple:
    """Merge legacy host-qualified keys into host-independent ones.

    Returns (normalized_dict, changed).  When two legacy keys collapse into
    the same identity the record whose path exists on disk wins; otherwise
    the newer ``finished_at`` timestamp wins.
    """
    normalized = {}
    changed = False
    for raw_key, record in (downloaded or {}).items():
        key = _huangguo_download_key(raw_key)
        if key != raw_key:
            changed = True
        existing = normalized.get(key)
        if existing is None:
            normalized[key] = record
            continue
        changed = True
        keep_old = _record_prefer(existing, record)
        normalized[key] = keep_old
    return normalized, changed


def _record_prefer(a, b):
    """Pick the better of two records sharing a normalized key."""
    def _exists(rec):
        try:
            path = str((rec or {}).get("path") or "")
            return bool(path) and os.path.exists(path)
        except (OSError, TypeError):
            return False

    a_ok, b_ok = _exists(a), _exists(b)
    if a_ok != b_ok:
        return a if a_ok else b
    a_ts = str((a or {}).get("finished_at") or "")
    b_ts = str((b or {}).get("finished_at") or "")
    return a if a_ts >= b_ts else b


def _emby_episode_file_state(app_mod, emby_inventory: dict, episode) -> tuple:
    """Check whether the Emby library file for an episode actually exists.

    Returns ("exists", path) / ("gone", path) / ("unknown", "").
    "unknown" means the inventory carries no path for this episode.
    """
    if not isinstance(emby_inventory, dict):
        return "unknown", ""
    title = str(getattr(episode, "series_title", "") or getattr(episode, "title", "") or "").strip()
    title_key = app_mod._normalize_title_for_match(title) if title else ""
    entry = (emby_inventory.get("titles") or {}).get(title_key) if title_key else None
    if not isinstance(entry, dict):
        return "unknown", ""
    try:
        number = max(1, int(getattr(episode, "episode_number", 0) or 0))
    except (TypeError, ValueError):
        number = 1
    path = ""
    paths = entry.get("episode_paths")
    if isinstance(paths, dict):
        path = str(paths.get(number) or "")
    if not path:
        path = str(entry.get("movie_path") or "")
    if not path:
        return "unknown", ""
    try:
        return ("exists" if os.path.exists(path) else "gone"), path
    except OSError:
        return "unknown", ""


def _parse_int_default(value, default: int) -> int:
    try:
        return int(value if value is not None else default)
    except (TypeError, ValueError):
        return default


def _fetch_category_series(
    app_mod,
    config: dict,
    category_url: str,
    source_label: str,
    *,
    headers: dict,
    timeout: int,
    max_pages: int,
    max_series: int,
    stop_after: int,
    known_series_lookup,
    log_file: str | None,
    pages_fetched: int,
    errors: list[str],
) -> tuple[dict, int, bool]:
    unlimited_pages = max_pages <= 0
    unlimited_series = max_series <= 0
    series_by_id = {}
    known_streak = 0
    stopped_early = False
    page_iter = None if unlimited_pages else iter(app_mod.iter_page_urls(category_url, max_pages))
    next_page_url = category_url if unlimited_pages else None
    page_guard = 0
    unlimited_page_hard_cap = 2000

    while True:
        if unlimited_pages:
            page_guard += 1
            if page_guard > unlimited_page_hard_cap or not next_page_url:
                break
            page_url = next_page_url
        else:
            try:
                page_url = next(page_iter)
            except StopIteration:
                break

        page_series = []
        page_text = ""
        try:
            response = app_mod._requests_get(
                page_url,
                config=config,
                proxy_scope="downloader",
                headers=headers,
                timeout=timeout,
            )
            status = int(getattr(response, "status_code", 0) or 0)
            if status >= 400:
                if unlimited_pages and page_guard > 1:
                    break
                error = f"栏目请求失败：HTTP {status}"
                errors.append(f"{source_label}: {error}")
                app_mod._append_huangguo_short_drama_log(
                    "ERROR",
                    f"{source_label}栏目请求失败",
                    file_path=log_file,
                    page_url=page_url,
                    status=status,
                )
                break
            page_text = str(getattr(response, "text", "") or "")
            page_series = app_mod.parse_category_page(page_text, page_url)
            pages_fetched += 1
            for series in page_series:
                if series.series_id not in series_by_id:
                    series_by_id[series.series_id] = series
                if stop_after > 0:
                    is_known = False
                    try:
                        is_known = bool(known_series_lookup(series, category_url))
                    except Exception:
                        is_known = False
                    known_streak = known_streak + 1 if is_known else 0
                    if known_streak >= stop_after:
                        break
                if not unlimited_series and len(series_by_id) >= max_series:
                    break
            app_mod._append_huangguo_short_drama_log(
                "INFO",
                f"{source_label}分页抓取进度",
                file_path=log_file,
                page=pages_fetched,
                page_url=page_url,
                page_series=len(page_series),
                series_total=len(series_by_id),
            )
            if stop_after > 0 and known_streak >= stop_after:
                stopped_early = True
                break
            if not unlimited_series and len(series_by_id) >= max_series:
                break
        except Exception as exc:
            error = f"栏目抓取失败：{type(exc).__name__}: {exc}"
            errors.append(f"{source_label}: {error}")
            app_mod._append_huangguo_short_drama_log(
                "ERROR",
                f"{source_label}栏目抓取失败",
                file_path=log_file,
                page_url=page_url,
                err=f"{type(exc).__name__}: {exc}",
            )
            break

        if unlimited_pages:
            if not page_series:
                break
            follow = app_mod.parse_next_page(page_text, page_url)
            if not follow or follow == page_url:
                break
            next_page_url = follow

    if stopped_early:
        app_mod._append_huangguo_short_drama_log(
            "INFO",
            f"{source_label}增量早停",
            file_path=log_file,
            reason=f"连续 {stop_after} 部均为已下载/库中已有",
            pages=pages_fetched,
            series=len(series_by_id),
        )
    return series_by_id, pages_fetched, stopped_early


def _fetch_series_details_concurrent(
    app_mod,
    config: dict,
    detail_todo: list,
    category_url: str,
    source_label: str,
    *,
    headers: dict,
    timeout: int,
    detail_workers: int,
    log_file: str | None,
) -> list:
    detail_total = len(detail_todo)
    detail_tls = threading.local()

    def _fetch_series_detail(series):
        session = getattr(detail_tls, "session", None)
        if session is None:
            session = requests.Session()
            detail_tls.session = session
        response = app_mod._requests_get(
            series.detail_url,
            config=config,
            proxy_scope="downloader",
            session=session,
            headers={**headers, "Referer": category_url},
            timeout=timeout,
        )
        status = int(getattr(response, "status_code", 0) or 0)
        if status >= 400:
            return ("http_error", series, status)
        detail_text = str(getattr(response, "text", "") or "")
        cover_url = app_mod.parse_detail_cover_url(detail_text, series.detail_url, series.title)
        episodes_for_series = app_mod.parse_detail_episodes(
            detail_text,
            series.detail_url,
            series,
            cover_url=cover_url,
            category_url=category_url,
        )
        return ("ok", series, episodes_for_series)

    detail_results = {}
    detail_scanned = 0
    detail_progress_lock = threading.Lock()
    if detail_total and detail_workers <= 1:
        for index, series in enumerate(detail_todo):
            try:
                detail_results[index] = _fetch_series_detail(series)
            except Exception as exc:
                detail_results[index] = ("exception", series, exc)
            detail_scanned += 1
            if detail_scanned == 1 or detail_scanned % 50 == 0 or detail_scanned == detail_total:
                app_mod._append_huangguo_short_drama_log(
                    "INFO",
                    f"{source_label}详情抓取进度",
                    file_path=log_file,
                    scanned=detail_scanned,
                    total=detail_total,
                    episodes=sum(len(item[2]) for item in detail_results.values() if item[0] == "ok"),
                )
    elif detail_total:
        with ThreadPoolExecutor(max_workers=detail_workers) as executor:
            future_map = {
                executor.submit(_fetch_series_detail, series): index
                for index, series in enumerate(detail_todo)
            }
            for future in as_completed(future_map):
                index = future_map[future]
                series = detail_todo[index]
                try:
                    detail_results[index] = future.result()
                except Exception as exc:
                    detail_results[index] = ("exception", series, exc)
                with detail_progress_lock:
                    detail_scanned += 1
                    scanned_now = detail_scanned
                if scanned_now == 1 or scanned_now % 50 == 0 or scanned_now == detail_total:
                    app_mod._append_huangguo_short_drama_log(
                        "INFO",
                        f"{source_label}详情抓取进度",
                        file_path=log_file,
                        scanned=scanned_now,
                        total=detail_total,
                        episodes=sum(len(item[2]) for item in detail_results.values() if item[0] == "ok"),
                    )

    source_episodes = []
    for index in range(detail_total):
        kind, series, payload = detail_results.get(index, ("exception", detail_todo[index], "no result"))
        if kind == "ok":
            source_episodes.extend(payload)
        elif kind == "http_error":
            app_mod._append_huangguo_short_drama_log(
                "WARN",
                f"{source_label}详情请求失败",
                file_path=log_file,
                series_id=series.series_id,
                status=payload,
                url=series.detail_url,
            )
        else:
            app_mod._append_huangguo_short_drama_log(
                "WARN",
                f"{source_label}详情抓取失败",
                file_path=log_file,
                series_id=series.series_id,
                url=series.detail_url,
                err=f"{type(payload).__name__}: {payload}" if isinstance(payload, Exception) else str(payload),
            )
    return source_episodes


def fetch_huangguo_short_drama_episodes(
    app_mod,
    config: dict,
    cfg: dict,
    *,
    log_file: str | None = None,
    task_label: str = "黄果短剧",
    known_series_lookup=None,
) -> tuple[list, int, int, str]:
    category_urls = app_mod._normalize_huangguo_category_urls(
        cfg.get("category_urls") or [cfg.get("category_url")]
    )
    timeout = max(5, int(cfg.get("request_timeout_seconds") or 25))
    max_pages = _parse_int_default(cfg.get("max_pages"), 1)
    max_series = _parse_int_default(cfg.get("max_series"), 20)
    unlimited_series = max_series <= 0
    stop_after = _parse_int_default(cfg.get("incremental_stop_after"), 20)
    if not bool(cfg.get("incremental_only")) or stop_after <= 0 or known_series_lookup is None:
        stop_after = 0

    app_mod._append_huangguo_short_drama_log(
        "INFO",
        f"{task_label}多栏目抓取开始",
        file_path=log_file,
        category_urls=",".join(category_urls),
        max_pages=max_pages,
        max_series=max_series,
        incremental_stop_after=stop_after,
    )
    headers = {
        "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/122 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    }
    pages_fetched = 0
    series_count = 0
    errors: list[str] = []
    episodes_by_category: list[list] = []
    detail_workers = max(1, min(16, _parse_int_default(cfg.get("detail_fetch_workers"), 8) or 8))

    for category_url in category_urls:
        source_label = app_mod._huangguo_category_label(category_url, task_label)
        app_mod._append_huangguo_short_drama_log(
            "INFO",
            f"{source_label}栏目抓取开始",
            file_path=log_file,
            category_url=category_url,
            max_pages=max_pages,
            max_series=max_series,
        )
        series_by_id, pages_fetched, _stopped_early = _fetch_category_series(
            app_mod,
            config,
            category_url,
            source_label,
            headers=headers,
            timeout=timeout,
            max_pages=max_pages,
            max_series=max_series,
            stop_after=stop_after,
            known_series_lookup=known_series_lookup,
            log_file=log_file,
            pages_fetched=pages_fetched,
            errors=errors,
        )
        series_slice = list(series_by_id.values())
        if not unlimited_series:
            series_slice = series_slice[:max_series]

        complete_skipped = 0
        detail_todo = []
        for series in series_slice:
            if stop_after > 0:
                try:
                    if known_series_lookup(series, category_url):
                        complete_skipped += 1
                        continue
                except Exception:
                    pass
            detail_todo.append(series)

        source_episodes = _fetch_series_details_concurrent(
            app_mod,
            config,
            detail_todo,
            category_url,
            source_label,
            headers=headers,
            timeout=timeout,
            detail_workers=detail_workers,
            log_file=log_file,
        )
        series_count += len(series_by_id)
        episodes_by_category.append(source_episodes)
        app_mod._append_huangguo_short_drama_log(
            "INFO",
            f"{source_label}栏目抓取完成",
            file_path=log_file,
            pages=pages_fetched,
            series=len(series_by_id),
            episodes=len(source_episodes),
            complete_skipped=complete_skipped,
        )

    episodes = []
    for index in range(max((len(items) for items in episodes_by_category), default=0)):
        for items in episodes_by_category:
            if index < len(items):
                episodes.append(items[index])
    app_mod._append_huangguo_short_drama_log(
        "INFO",
        f"{task_label}多栏目抓取完成",
        file_path=log_file,
        pages=pages_fetched,
        series=series_count,
        episodes=len(episodes),
    )
    fetch_err = "; ".join(errors[:3]) if errors and not episodes else ""
    return episodes, pages_fetched, series_count, fetch_err


def _build_local_series_stats(downloaded: dict) -> dict:
    local_series_stats: dict[str, dict] = {}
    for record in downloaded.values():
        if not isinstance(record, dict):
            continue
        record_series_id = str(record.get("series_id") or "").strip()
        if not record_series_id:
            continue
        stats = local_series_stats.setdefault(record_series_id, {"max_episode": 0, "has_file": False})
        episode_number = max(0, _parse_int_default(record.get("episode_number"), 0))
        record_path = str(record.get("path") or "")
        if record_path and os.path.exists(record_path):
            stats["has_file"] = True
            stats["max_episode"] = max(stats["max_episode"], episode_number or 1)
    return local_series_stats


def _series_emby_max_episode(app_mod, emby_titles: dict, series) -> int:
    if not emby_titles:
        return 0
    title = str(getattr(series, "title", "") or "").strip()
    if not title:
        return 0
    entry = emby_titles.get(app_mod._normalize_title_for_match(title))
    if not isinstance(entry, dict):
        return 0
    if entry.get("movie"):
        return 1
    episodes = entry.get("episodes") or set()
    try:
        return max((int(number) for number in episodes), default=0)
    except (TypeError, ValueError):
        return 0


def _huangguo_prepare_episode_directory(
    app_mod,
    runtime_cfg: dict,
    path_signature,
    config_key: str,
    log_file: str,
    task_label: str,
    episode,
    work_lock=None,
):
    if work_lock is not None:
        with work_lock:
            runtime_cfg, path_signature = app_mod._refresh_huangguo_runtime_paths(
                runtime_cfg,
                config_key,
                log_file=log_file,
                task_label=task_label,
                previous_paths=path_signature,
            )
    else:
        runtime_cfg, path_signature = app_mod._refresh_huangguo_runtime_paths(
            runtime_cfg,
            config_key,
            log_file=log_file,
            task_label=task_label,
            previous_paths=path_signature,
        )
    root_save_path = app_mod._resolve_huangguo_episode_save_path(runtime_cfg, episode)
    series_save_path = app_mod._resolve_huangguo_series_save_path(root_save_path, episode)
    os.makedirs(series_save_path, exist_ok=True)
    if config_key == "huangguo_short_drama" and app_mod._huangguo_category_key(
        getattr(episode, "category_url", "")
    ) in ("", "duanju"):
        app_mod._ensure_huangguo_tvshow_nfo(
            series_save_path,
            str(getattr(episode, "series_title", "") or getattr(episode, "title", "") or "黄果短剧"),
            root_save_path=root_save_path,
        )
    return runtime_cfg, path_signature, series_save_path


def _huangguo_sync_missing_marker(app_mod, series_save_path: str, *, remove: bool) -> None:
    try:
        missing_marker = app_mod._huangguo_video_missing_marker_path(series_save_path)
        if remove:
            if os.path.exists(missing_marker):
                os.remove(missing_marker)
        else:
            with open(missing_marker, "a", encoding="utf-8"):
                pass
    except OSError:
        pass


def _huangguo_plan_candidates(
    app_mod,
    *,
    config: dict,
    cfg: dict,
    config_key: str,
    task_label: str,
    log_file: str,
    episodes: list,
    discovered: int,
    emby_inventory: dict,
    state: dict,
    downloaded: dict,
    refresh_state_if_newer,
) -> dict:
    max_episodes = _parse_int_default(cfg.get("max_episodes"), 20)
    candidates = []
    skipped = 0
    covers_downloaded = covers_failed = 0
    emby_skipped = 0
    cover_attempted: set[str] = set()
    download_lock_paths: dict[str, str] = {}
    force_redownload_urls: set[str] = set()
    successful_series_ids: set[str] = set()
    series_candidate_counts: dict[str, int] = {}
    failed_series_ids: set[str] = set()
    runtime_cfg = cfg
    path_signature = None

    for episode in episodes:
        refresh_state_if_newer()
        emby_presence = app_mod._huangguo_emby_presence(emby_inventory, episode)
        if emby_presence == "present":
            recorded = downloaded.get(_huangguo_download_key(getattr(episode, "url", "")))
            recorded_path = str((recorded or {}).get("path") or "")
            recorded_missing = bool(recorded_path and not os.path.exists(recorded_path))
            if recorded_missing:
                emby_file_state, emby_file_path = _emby_episode_file_state(
                    app_mod, emby_inventory, episode
                )
                if emby_file_state == "exists":
                    successful_series_ids.add(str(getattr(episode, "series_id", "") or "").strip())
                    skipped += 1
                    emby_skipped += 1
                    app_mod._append_huangguo_short_drama_log(
                        "INFO",
                        f"{task_label}条目已跳过",
                        file_path=log_file,
                        title=getattr(episode, "title", ""),
                        reason="Emby 库文件在位（本地记录文件已流转清理）",
                        path=emby_file_path,
                    )
                    continue
            else:
                successful_series_ids.add(str(getattr(episode, "series_id", "") or "").strip())
                skipped += 1
                emby_skipped += 1
                app_mod._append_huangguo_short_drama_log(
                    "INFO",
                    f"{task_label}条目已跳过",
                    file_path=log_file,
                    title=getattr(episode, "title", ""),
                    reason="Emby 库已存在",
                )
                continue
            app_mod._append_huangguo_short_drama_log(
                "INFO",
                f"{task_label}记录待补齐",
                file_path=log_file,
                title=getattr(episode, "title", ""),
                reason="Emby 条目残留但库文件已缺失，重新下载",
                path=recorded_path,
            )

        runtime_cfg, path_signature, series_save_path = _huangguo_prepare_episode_directory(
            app_mod,
            runtime_cfg,
            path_signature,
            config_key,
            log_file,
            task_label,
            episode,
        )

        series_id = str(getattr(episode, "series_id", "") or "").strip()
        lock_path = app_mod._huangguo_download_lock_path(series_save_path)
        try:
            with open(lock_path, "a", encoding="utf-8"):
                pass
            download_lock_paths[lock_path] = series_id
        except OSError:
            pass

        if series_id not in cover_attempted:
            cover_attempted.add(series_id)
            cover_record = state.get("covers", {}).get(series_id) if isinstance(state.get("covers"), dict) else None
            cover_before = bool(
                (isinstance(cover_record, dict) and os.path.isfile(str(cover_record.get("path") or "")))
                or os.path.isfile(os.path.join(series_save_path, "poster.jpg"))
            )
            cover_ok, cover_result = app_mod._download_huangguo_series_cover(
                config, episode, series_save_path, state
            )
            if cover_ok:
                if not cover_before:
                    covers_downloaded += 1
                app_mod._append_huangguo_short_drama_log(
                    "INFO", f"{task_label}海报已保存", file_path=log_file, series_id=series_id, path=cover_result
                )
            else:
                covers_failed += 1
                app_mod._append_huangguo_short_drama_log(
                    "WARN", f"{task_label}海报下载失败", file_path=log_file, series_id=series_id, err=cover_result
                )

        record = downloaded.get(_huangguo_download_key(episode.url))
        if isinstance(record, dict) and record.get("path"):
            episode_category_key = app_mod._huangguo_category_key(getattr(episode, "category_url", ""))
            if episode_category_key:
                record["category_key"] = episode_category_key
                record["category_url"] = str(getattr(episode, "category_url", "") or "")
            recorded_path = str(record.get("path"))
            recorded_exists = os.path.exists(recorded_path)
            if recorded_exists:
                is_ai_duanju = config_key == "huangguo_short_drama" and app_mod._huangguo_category_key(
                    getattr(episode, "category_url", "")
                ) in ("", "duanju")
                migrated_path = app_mod._rename_huangguo_download_if_needed(
                    recorded_path,
                    series_save_path,
                    episode,
                    strip_site_id=True,
                    include_episode=is_ai_duanju,
                )
                if migrated_path and migrated_path != recorded_path:
                    record["path"] = migrated_path
                    record["renamed_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
                    recorded_exists = os.path.exists(migrated_path)
            if recorded_exists:
                _huangguo_sync_missing_marker(app_mod, series_save_path, remove=True)
                successful_series_ids.add(series_id)
                skipped += 1
                app_mod._append_huangguo_short_drama_log(
                    "INFO",
                    f"{task_label}条目已跳过",
                    file_path=log_file,
                    title=getattr(episode, "title", ""),
                    reason=(
                        "本地已有下载，Emby 尚未索引，等待文件同步"
                        if emby_presence == "missing"
                        else (
                            "已下载记录（Emby 未配置或查询失败）"
                            if emby_presence == "unknown"
                            else "Emby 库已存在"
                        )
                    ),
                    path=record.get("path") or "",
                )
                continue
            if isinstance(record, dict) and record.get("path") and not recorded_exists:
                record["path_missing"] = True
                record["last_checked_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
                app_mod._append_huangguo_short_drama_log(
                    "INFO",
                    f"{task_label}记录待补齐",
                    file_path=log_file,
                    title=getattr(episode, "title", ""),
                    reason="本地文件不存在，Emby 未找到该资源" if emby_presence == "missing" else "本地文件不存在",
                    path=record.get("path") or "",
                )

        candidates.append(episode)
        series_candidate_counts[series_id] = series_candidate_counts.get(series_id, 0) + 1
        app_mod._set_huangguo_progress(
            config_key,
            phase="preparing",
            queued=len(candidates),
            discovered=discovered,
            skipped=skipped,
            current_title=getattr(episode, "title", "") or "",
        )
        app_mod._append_huangguo_short_drama_log(
            "INFO",
            f"{task_label}条目加入下载队列",
            file_path=log_file,
            title=getattr(episode, "title", ""),
            episode_url=getattr(episode, "url", ""),
        )
        if max_episodes > 0 and len(candidates) >= max_episodes:
            break

    app_mod._append_huangguo_short_drama_log(
        "INFO",
        f"{task_label}差异比对完成",
        file_path=log_file,
        checked=skipped + len(candidates),
        emby_existing=emby_skipped,
        missing=len(candidates),
        download_limit=max_episodes,
    )
    return {
        "candidates": candidates,
        "skipped": skipped,
        "covers_downloaded": covers_downloaded,
        "covers_failed": covers_failed,
        "emby_skipped": emby_skipped,
        "download_lock_paths": download_lock_paths,
        "force_redownload_urls": force_redownload_urls,
        "successful_series_ids": successful_series_ids,
        "series_candidate_counts": series_candidate_counts,
        "failed_series_ids": failed_series_ids,
        "runtime_cfg": runtime_cfg,
        "path_signature": path_signature,
    }


def _huangguo_download_with_retries(
    app_mod,
    *,
    worker_downloader,
    cfg: dict,
    config_key: str,
    task_label: str,
    log_file: str,
    proxy,
    episode,
    series_save_path: str,
    current_index: int,
    total_candidates: int,
    force_redownload_urls: set,
):
    progress_callback = app_mod._huangguo_progress_callback(config_key)
    progress_log_state = {"milestone": -1}
    lock_path = app_mod._huangguo_download_lock_path(series_save_path)

    def on_progress(payload):
        if app_mod._get_huangguo_download_control(config_key) == "stopped":
            raise app_mod._HuangguoDownloadAbort()
        try:
            progress_callback(payload)
        except Exception:
            pass
        try:
            os.utime(lock_path, None)
        except OSError:
            pass
        if not isinstance(payload, dict) or str(payload.get("status") or "").lower() != "downloading":
            return
        raw_percent = str(payload.get("_percent_str") or "").replace("%", "").strip()
        try:
            percent = max(0.0, min(100.0, float(raw_percent)))
        except (TypeError, ValueError):
            return
        milestone = int(percent // 10) * 10
        if milestone <= progress_log_state["milestone"] or milestone <= 0:
            return
        progress_log_state["milestone"] = milestone
        app_mod._append_huangguo_short_drama_log(
            "INFO",
            f"{task_label}下载进度",
            file_path=log_file,
            index=current_index,
            total=total_candidates,
            title=getattr(episode, "title", ""),
            percent=f"{percent:.1f}%",
            downloaded_bytes=payload.get("downloaded_bytes") or 0,
            total_bytes=payload.get("total_bytes") or payload.get("total_bytes_estimate") or 0,
            speed=str(payload.get("_speed_str") or "").strip(),
            eta=str(payload.get("_eta_str") or "").strip(),
        )

    app_mod._append_huangguo_short_drama_log(
        "INFO",
        f"{task_label}开始下载",
        file_path=log_file,
        index=current_index,
        total=total_candidates,
        title=getattr(episode, "title", ""),
    )
    result_path = ""
    last_error = ""
    aborted = False
    retry_count = int(cfg.get("retry_count") or 0)
    for attempt in range(retry_count + 1):
        progress_log_state["milestone"] = -1
        app_mod._append_huangguo_short_drama_log(
            "INFO",
            f"{task_label}下载尝试",
            file_path=log_file,
            index=current_index,
            total=total_candidates,
            attempt=attempt + 1,
            attempts=retry_count + 1,
            title=getattr(episode, "title", ""),
        )
        try:
            is_ai_duanju = config_key == "huangguo_short_drama" and app_mod._huangguo_category_key(
                getattr(episode, "category_url", "")
            ) in ("", "duanju")
            download_url = episode.url
            try:
                stream_url = app_mod.resolve_playback_stream_url(episode.url, proxy=proxy or "")
            except Exception:
                stream_url = ""
            if stream_url:
                download_url = stream_url
                app_mod._append_huangguo_short_drama_log(
                    "INFO",
                    f"{task_label}解析播放地址",
                    file_path=log_file,
                    index=current_index,
                    total=total_candidates,
                    title=getattr(episode, "title", ""),
                    url=episode.url,
                )
            result_path = worker_downloader.download_video(
                download_url,
                series_save_path,
                proxy=proxy,
                quality_mode_override=cfg.get("quality_mode"),
                outtmpl_override=app_mod._huangguo_output_template(
                    series_save_path,
                    episode,
                    strip_site_id=True,
                    include_episode=is_ai_duanju,
                ),
                progress_callback=on_progress,
                force_overwrite=episode.url in force_redownload_urls,
                concurrent_fragments_override=cfg.get("concurrent_fragments"),
                http_headers={
                    "Referer": episode.url,
                    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/122 Safari/537.36",
                },
            ) or ""
            if result_path and os.path.exists(result_path):
                break
            last_error = worker_downloader.get_last_error() or "下载器未返回文件"
        except app_mod._HuangguoDownloadAbort:
            aborted = True
            last_error = "已手动停止"
            break
        except Exception as exc:
            last_error = f"{type(exc).__name__}: {exc}"
        if attempt < retry_count:
            time.sleep(min(5, attempt + 1))
    return result_path, last_error, aborted


def _huangguo_execute_candidates(
    app_mod,
    *,
    config: dict,
    cfg: dict,
    config_key: str,
    task_label: str,
    log_file: str,
    target_state_file: str,
    state: dict,
    downloaded: dict,
    emby_inventory: dict,
    refresh_state_if_newer,
    plan: dict,
) -> dict:
    candidates = plan["candidates"]
    skipped = plan["skipped"]
    emby_skipped = plan["emby_skipped"]
    force_redownload_urls = plan["force_redownload_urls"]
    successful_series_ids = plan["successful_series_ids"]
    series_candidate_counts = plan["series_candidate_counts"]
    failed_series_ids = plan["failed_series_ids"]
    runtime_cfg = plan["runtime_cfg"]
    path_signature = plan["path_signature"]

    proxy = app_mod._build_proxy_url_from_config(config, "downloader")
    success = failed = 0
    app_mod._set_huangguo_progress(
        config_key,
        phase="downloading" if candidates else "completed",
        total=len(candidates),
        processed=0,
        completed=0,
        skipped=skipped,
        failed=0,
        current_index=0,
        current_title="",
        current_percent=0.0,
        downloaded_bytes=0,
        total_bytes=0,
        speed="",
        eta="",
    )
    processed = 0
    download_workers = max(1, min(4, _parse_int_default(cfg.get("download_workers"), 2) or 2))
    work_lock = threading.Lock()
    download_tls = threading.local()
    last_failed_error = ""
    cancelled = 0

    def _worker_downloader():
        inst = getattr(download_tls, "instance", None)
        if inst is None:
            from downloader_module import Downloader as _thread_downloader_cls
            inst = _thread_downloader_cls()
            download_tls.instance = inst
        return inst

    def _mark_series_candidate_done(episode) -> None:
        current_series_id = str(getattr(episode, "series_id", "") or "").strip()
        if current_series_id in series_candidate_counts:
            series_candidate_counts[current_series_id] = max(
                0, series_candidate_counts[current_series_id] - 1
            )
            if (
                series_candidate_counts[current_series_id] == 0
                and current_series_id not in failed_series_ids
            ):
                successful_series_ids.add(current_series_id)

    def _process_candidate(current_index, episode):
        nonlocal processed, success, failed, skipped, emby_skipped, runtime_cfg, path_signature, last_failed_error, cancelled
        if app_mod._get_huangguo_download_control(config_key) == "stopped":
            with work_lock:
                cancelled += 1
            return
        while app_mod._get_huangguo_download_control(config_key) == "paused":
            app_mod._set_huangguo_progress(
                config_key,
                phase="paused",
                current_title=getattr(episode, "title", "") or "",
            )
            time.sleep(2)
        if app_mod._get_huangguo_download_control(config_key) == "stopped":
            with work_lock:
                cancelled += 1
            return

        with work_lock:
            refresh_state_if_newer()
            record = downloaded.get(_huangguo_download_key(episode.url))
            emby_presence = app_mod._huangguo_emby_presence(emby_inventory, episode)

        recorded_path = str((record or {}).get("path") or "")
        recorded_missing = bool(recorded_path and not os.path.exists(recorded_path))
        emby_skip_reason = "Emby 库已存在"
        if emby_presence == "present" and recorded_missing:
            emby_file_state, _emby_file_path = _emby_episode_file_state(
                app_mod, emby_inventory, episode
            )
            if emby_file_state == "exists":
                recorded_missing = False
                emby_skip_reason = "Emby 库文件在位（本地记录文件已流转清理）"

        if emby_presence == "present" and not recorded_missing:
            with work_lock:
                skipped += 1
                emby_skipped += 1
                _mark_series_candidate_done(episode)
                processed += 1
            app_mod._append_huangguo_short_drama_log(
                "INFO",
                f"{task_label}条目已跳过",
                file_path=log_file,
                title=getattr(episode, "title", ""),
                reason=emby_skip_reason,
            )
            app_mod._set_huangguo_progress(
                config_key,
                processed=processed,
                completed=success,
                skipped=skipped,
                failed=failed,
                current_index=current_index,
                current_percent=100.0,
            )
            return

        if (
            isinstance(record, dict)
            and record.get("path")
            and os.path.exists(str(record.get("path")))
            and emby_presence == "unknown"
        ):
            with work_lock:
                skipped += 1
                _mark_series_candidate_done(episode)
                processed += 1
            app_mod._append_huangguo_short_drama_log(
                "INFO",
                f"{task_label}条目已跳过",
                file_path=log_file,
                title=getattr(episode, "title", ""),
                reason="Emby 查询失败，保留本地已下载记录",
                path=record.get("path") or "",
            )
            app_mod._set_huangguo_progress(
                config_key,
                processed=processed,
                completed=success,
                skipped=skipped,
                failed=failed,
                current_index=current_index,
                current_percent=100.0,
            )
            return

        runtime_cfg, path_signature, series_save_path = _huangguo_prepare_episode_directory(
            app_mod,
            runtime_cfg,
            path_signature,
            config_key,
            log_file,
            task_label,
            episode,
            work_lock=work_lock,
        )

        app_mod._set_huangguo_progress(
            config_key,
            phase="downloading",
            total=len(candidates),
            processed=processed,
            completed=success,
            skipped=skipped,
            failed=failed,
            current_index=current_index,
            current_title=getattr(episode, "title", "") or "",
            current_percent=0.0,
            downloaded_bytes=0,
            total_bytes=0,
            speed="",
            eta="",
            last_error="",
            download_workers=download_workers,
        )
        result_path, last_error, aborted = _huangguo_download_with_retries(
            app_mod,
            worker_downloader=_worker_downloader(),
            cfg=cfg,
            config_key=config_key,
            task_label=task_label,
            log_file=log_file,
            proxy=proxy,
            episode=episode,
            series_save_path=series_save_path,
            current_index=current_index,
            total_candidates=len(candidates),
            force_redownload_urls=force_redownload_urls,
        )

        if result_path and os.path.exists(result_path):
            _huangguo_sync_missing_marker(app_mod, series_save_path, remove=True)
            with work_lock:
                downloaded[_huangguo_download_key(episode.url)] = {
                    "url": episode.url,
                    "path": os.path.abspath(result_path),
                    "title": episode.title,
                    "series_id": episode.series_id,
                    "episode_number": episode.episode_number,
                    "category_url": str(getattr(episode, "category_url", "") or ""),
                    "category_key": app_mod._huangguo_category_key(getattr(episode, "category_url", "")),
                    "finished_at": time.strftime("%Y-%m-%d %H:%M:%S"),
                }
                current_series_id = str(getattr(episode, "series_id", "") or "").strip()
                series_candidate_counts[current_series_id] = max(
                    0, series_candidate_counts.get(current_series_id, 1) - 1
                )
                if series_candidate_counts[current_series_id] == 0:
                    successful_series_ids.add(current_series_id)
                success += 1
                processed += 1
            app_mod._set_huangguo_progress(
                config_key,
                processed=processed,
                completed=success,
                skipped=skipped,
                failed=failed,
                current_index=current_index,
                current_percent=100.0,
                downloaded_bytes=0,
                total_bytes=0,
                speed="",
                eta="",
            )
            app_mod._append_huangguo_short_drama_log(
                "INFO", f"{task_label}下载完成", file_path=log_file, title=episode.title, path=result_path
            )
            with work_lock:
                app_mod._save_huangguo_short_drama_state(state, state_file=target_state_file)
        elif aborted:
            _huangguo_sync_missing_marker(app_mod, series_save_path, remove=False)
            with work_lock:
                cancelled += 1
                processed += 1
            app_mod._set_huangguo_progress(
                config_key,
                processed=processed,
                completed=success,
                skipped=skipped,
                failed=failed,
                current_index=current_index,
                current_percent=0.0,
                last_error="已手动停止",
            )
            app_mod._append_huangguo_short_drama_log(
                "INFO", f"{task_label}下载已停止", file_path=log_file, title=episode.title, url=episode.url
            )
        else:
            _huangguo_sync_missing_marker(app_mod, series_save_path, remove=False)
            with work_lock:
                failed_series_ids.add(str(getattr(episode, "series_id", "") or "").strip())
                failed += 1
                processed += 1
                last_failed_error = last_error or "下载失败"
            app_mod._set_huangguo_progress(
                config_key,
                processed=processed,
                completed=success,
                skipped=skipped,
                failed=failed,
                current_index=current_index,
                current_percent=0.0,
                last_error=last_error or "下载失败",
            )
            app_mod._append_huangguo_short_drama_log(
                "WARN",
                f"{task_label}下载失败",
                file_path=log_file,
                title=episode.title,
                url=episode.url,
                err=last_error,
            )

    if download_workers <= 1 or len(candidates) <= 1:
        for current_index, episode in enumerate(candidates, start=1):
            _process_candidate(current_index, episode)
    else:
        app_mod._append_huangguo_short_drama_log(
            "INFO",
            f"{task_label}并行下载已启用",
            file_path=log_file,
            workers=download_workers,
            total=len(candidates),
        )
        with ThreadPoolExecutor(max_workers=download_workers, thread_name_prefix="huangguo-dl") as executor:
            futures = [
                executor.submit(_process_candidate, current_index, episode)
                for current_index, episode in enumerate(candidates, start=1)
            ]
            for future in futures:
                try:
                    future.result()
                except Exception as exc:
                    app_mod._append_huangguo_short_drama_log(
                        "ERROR",
                        f"{task_label}下载工作线程异常",
                        file_path=log_file,
                        err=f"{type(exc).__name__}: {exc}",
                    )

    return {
        "success": success,
        "failed": failed,
        "skipped": skipped,
        "emby_skipped": emby_skipped,
        "processed": processed,
        "cancelled": cancelled,
        "last_failed_error": last_failed_error,
    }


def run_huangguo_short_drama_once(
    app_mod,
    config: dict,
    *,
    state_file: str | None = None,
    log_file: str | None = None,
    task_label: str = "黄果短剧",
    config_key: str = "huangguo_short_drama",
) -> dict:
    raw_cfg = (config or {}).get(config_key)
    cfg = (
        app_mod._normalize_huangguo_ai_huanlian_config(raw_cfg)
        if config_key == "huangguo_ai_huanlian"
        else app_mod._normalize_huangguo_ai_mogai_config(raw_cfg)
        if config_key == "huangguo_ai_mogai"
        else app_mod._normalize_huangguo_short_drama_config(raw_cfg)
    )
    progress_started_at = app_mod._format_scheduler_ts(time.time())
    app_mod._set_huangguo_download_control(config_key, "running")
    stale_markers_removed = app_mod._cleanup_stale_huangguo_markers(cfg)
    app_mod._set_huangguo_progress(
        config_key,
        phase="checking_emby",
        total=0,
        processed=0,
        completed=0,
        skipped=0,
        failed=0,
        current_index=0,
        current_title="",
        current_percent=0.0,
        downloaded_bytes=0,
        total_bytes=0,
        speed="",
        eta="",
        last_error="",
        started_at=progress_started_at,
        stale_markers_removed=stale_markers_removed,
    )
    app_mod._append_huangguo_short_drama_log(
        "INFO",
        f"{task_label}任务开始",
        file_path=log_file,
        category_urls=",".join(cfg.get("category_urls") or [cfg.get("category_url")]),
        columns=",".join(
            app_mod.HUANGGUO_CATEGORY_LABELS.get(key, key)
            for key in (cfg.get("enabled_categories") or app_mod.HUANGGUO_CATEGORY_KEYS)
        ),
        max_episodes=(cfg.get("max_episodes") if cfg.get("max_episodes") is not None else 20),
        incremental_only=bool(cfg.get("incremental_only")),
    )
    if stale_markers_removed:
        app_mod._append_huangguo_short_drama_log(
            "INFO",
            f"{task_label}清理残留下载标记",
            file_path=log_file,
            count=stale_markers_removed,
        )

    target_state_file = state_file or app_mod.HUANGGUO_SHORT_DRAMA_STATE_FILE
    state = app_mod._load_huangguo_short_drama_state(state_file=target_state_file)
    downloaded = state.setdefault("downloaded", {})
    # One-shot migration: older releases keyed records by the full URL,
    # which broke every time the site rotated hosts.
    downloaded, migrated = _normalize_downloaded_keys(downloaded)
    state["downloaded"] = downloaded
    if migrated:
        try:
            state["generation"] = max(0, _parse_int_default(state.get("generation"), 0)) + 1
        except Exception:
            state["generation"] = 1
        try:
            app_mod._save_huangguo_short_drama_state(state, state_file=target_state_file)
            app_mod._append_huangguo_short_drama_log(
                "INFO",
                f"{task_label}下载记录域名归一化迁移完成",
                file_path=log_file,
                entries=len(downloaded),
            )
        except Exception:
            pass
    state_generation = max(0, _parse_int_default(state.get("generation"), 0))

    def refresh_state_if_newer() -> bool:
        nonlocal state, downloaded, state_generation
        with app_mod._HUANGGUO_STATE_FILE_LOCK:
            latest = app_mod._load_huangguo_short_drama_state(state_file=target_state_file)
        latest_generation = max(0, _parse_int_default(latest.get("generation"), 0))
        if latest_generation <= state_generation:
            return False
        state = latest
        downloaded = state.setdefault("downloaded", {})
        state_generation = latest_generation
        return True

    app_mod._set_huangguo_progress(
        config_key,
        phase="checking_emby",
        current_title="正在读取黄果独立 Emby 媒体库",
    )
    emby_inventory = app_mod._huangguo_fetch_emby_inventory(
        config,
        cfg,
        None,
        log_file=log_file,
        task_label=task_label,
    )
    app_mod._set_huangguo_progress(
        config_key,
        phase="fetching",
        current_title="正在读取黄果目录",
    )
    local_series_stats = _build_local_series_stats(downloaded)
    emby_titles = emby_inventory.get("titles") or {}

    def known_series_lookup(series, category_url: str = "") -> bool:
        series_id = str(getattr(series, "series_id", "") or "").strip()
        stats = local_series_stats.get(series_id) or {}
        have_local = int(stats.get("max_episode") or 0) if stats.get("has_file") else 0
        have_emby = _series_emby_max_episode(app_mod, emby_titles, series)
        if app_mod._huangguo_category_key(category_url) not in ("", "duanju"):
            return max(have_local, have_emby) >= 1
        advertised = max(0, int(getattr(series, "latest_episode", 0) or 0))
        if advertised <= 0:
            return False
        return max(have_local, have_emby) >= advertised

    episodes, pages, series_count, fetch_err = app_mod._fetch_huangguo_short_drama_episodes(
        config,
        cfg,
        log_file=log_file,
        task_label=task_label,
        known_series_lookup=known_series_lookup,
    )
    app_mod._set_huangguo_progress(
        config_key,
        phase="comparing",
        discovered=len(episodes or []),
        current_title="正在与 Emby 独立媒体库做差异比对",
        current_percent=0.0,
    )
    if fetch_err:
        app_mod._append_huangguo_short_drama_log(
            "ERROR", f"{task_label}任务抓取失败", file_path=log_file, err=fetch_err
        )
        app_mod._set_huangguo_progress(config_key, phase="error", last_error=fetch_err, current_title="")
        return {
            "pages": pages,
            "series": series_count,
            "discovered": 0,
            "candidates": 0,
            "downloaded": 0,
            "skipped": 0,
            "failed": 1,
            "covers_downloaded": 0,
            "covers_failed": 0,
            "message": fetch_err,
        }

    discovered = len(episodes)
    app_mod._append_huangguo_short_drama_log(
        "INFO",
        f"{task_label}候选集统计",
        file_path=log_file,
        pages=pages,
        series=series_count,
        discovered=discovered,
    )
    app_mod._append_huangguo_short_drama_log(
        "INFO",
        f"{task_label}开始差异比对",
        file_path=log_file,
        huangguo_items=discovered,
        emby_media_items=emby_inventory.get("media_items", 0),
        emby_titles=len(emby_inventory.get("titles") or {}),
    )
    plan = _huangguo_plan_candidates(
        app_mod,
        config=config,
        cfg=cfg,
        config_key=config_key,
        task_label=task_label,
        log_file=log_file,
        episodes=episodes,
        discovered=discovered,
        emby_inventory=emby_inventory,
        state=state,
        downloaded=downloaded,
        refresh_state_if_newer=refresh_state_if_newer,
    )
    candidates = plan["candidates"]
    covers_downloaded = plan["covers_downloaded"]
    covers_failed = plan["covers_failed"]
    download_lock_paths = plan["download_lock_paths"]

    exec_stats = _huangguo_execute_candidates(
        app_mod,
        config=config,
        cfg=cfg,
        config_key=config_key,
        task_label=task_label,
        log_file=log_file,
        target_state_file=target_state_file,
        state=state,
        downloaded=downloaded,
        emby_inventory=emby_inventory,
        refresh_state_if_newer=refresh_state_if_newer,
        plan=plan,
    )
    success = exec_stats["success"]
    failed = exec_stats["failed"]
    skipped = exec_stats["skipped"]
    emby_skipped = exec_stats["emby_skipped"]
    processed = exec_stats["processed"]
    cancelled = exec_stats["cancelled"]
    last_failed_error = exec_stats["last_failed_error"]

    app_mod._save_huangguo_short_drama_state(state, state_file=target_state_file)
    for lock_path in download_lock_paths:
        try:
            if os.path.exists(lock_path):
                os.remove(lock_path)
        except OSError:
            pass

    was_stopped = app_mod._get_huangguo_download_control(config_key) == "stopped" and (
        cancelled > 0 or processed < len(candidates)
    )
    if was_stopped:
        app_mod._append_huangguo_short_drama_log(
            "WARN",
            f"{task_label}任务已手动停止",
            file_path=log_file,
            processed=processed,
            total=len(candidates),
            cancelled=cancelled,
        )

    result = {
        "pages": pages,
        "series": series_count,
        "discovered": discovered,
        "candidates": len(candidates),
        "downloaded": success,
        "skipped": skipped,
        "failed": failed,
        "cancelled": cancelled,
        "stopped": was_stopped,
        "covers_downloaded": covers_downloaded,
        "covers_failed": covers_failed,
        "emby_skipped": emby_skipped,
        "message": (
            f"抓取 {series_count} 部条目、发现 {discovered} 集，Emby 已有跳过 {emby_skipped}，"
            f"海报新增 {covers_downloaded}，本轮下载 {success}，跳过 {skipped}，失败 {failed}"
            + (f"，手动停止 {cancelled}" if cancelled else "")
        ),
    }
    log_result = dict(result)
    log_result["summary"] = log_result.pop("message", "")
    app_mod._append_huangguo_short_drama_log(
        "INFO" if not failed else "WARN", f"{task_label}任务完成", file_path=log_file, **log_result
    )
    app_mod._set_huangguo_progress(
        config_key,
        phase="stopped" if was_stopped else "completed",
        total=len(candidates),
        processed=processed,
        completed=success,
        skipped=skipped,
        failed=failed,
        current_index=len(candidates),
        current_title="",
        current_percent=100.0,
        downloaded_bytes=0,
        total_bytes=0,
        speed="",
        eta="",
        last_error="" if not failed else (last_failed_error or "下载失败"),
        stale_markers_removed=stale_markers_removed,
    )
    return result

# ---------------------------------------------------------------------------
# Runtime state, Emby inventory compare, cover/NFO helpers, and schedulers
# (extracted from app/app.py; re-exported in app/app.py for compatibility).
# ---------------------------------------------------------------------------

import copy
import html
import io
import json
import sys
from typing import Optional


def _app():
    mod = sys.modules.get("app.app")
    if mod is None:
        import app.app as mod
    return mod


def _set_huangguo_short_drama_state(**kwargs):
    with _app()._HUANGGUO_SHORT_DRAMA_SCHEDULER_LOCK:
        _app()._HUANGGUO_SHORT_DRAMA_STATE.update(kwargs)


def get_huangguo_short_drama_state() -> dict:
    _app()._ensure_huangguo_short_drama_scheduler_started()
    with _app()._HUANGGUO_SHORT_DRAMA_SCHEDULER_LOCK:
        return copy.deepcopy(_app()._HUANGGUO_SHORT_DRAMA_STATE)


def _get_huangguo_download_control(config_key: str) -> str:
    with _app()._HUANGGUO_DOWNLOAD_CONTROL_LOCK:
        return _app()._HUANGGUO_DOWNLOAD_CONTROL.get(config_key, "running")


def _set_huangguo_download_control(config_key: str, value: str) -> str:
    if value not in ("running", "paused", "stopped"):
        return _app()._get_huangguo_download_control(config_key)
    with _app()._HUANGGUO_DOWNLOAD_CONTROL_LOCK:
        _app()._HUANGGUO_DOWNLOAD_CONTROL[config_key] = value
    return value


def _set_huangguo_progress(config_key: str, **kwargs) -> None:
    """Publish live Huangguo progress for the unified status endpoint."""
    state_lock = {
        "huangguo_short_drama": _app()._HUANGGUO_SHORT_DRAMA_SCHEDULER_LOCK,
        "huangguo_ai_huanlian": _app()._HUANGGUO_AI_HUANLIAN_SCHEDULER_LOCK,
        "huangguo_ai_mogai": _app()._HUANGGUO_AI_MOGAI_SCHEDULER_LOCK,
    }.get(config_key, _app()._HUANGGUO_SHORT_DRAMA_SCHEDULER_LOCK)
    state_obj = {
        "huangguo_short_drama": _app()._HUANGGUO_SHORT_DRAMA_STATE,
        "huangguo_ai_huanlian": _app()._HUANGGUO_AI_HUANLIAN_STATE,
        "huangguo_ai_mogai": _app()._HUANGGUO_AI_MOGAI_STATE,
    }.get(config_key, _app()._HUANGGUO_SHORT_DRAMA_STATE)
    with state_lock:
        progress = state_obj.setdefault("progress", {})
        progress.update(kwargs)
        progress["updated_at"] = _app()._format_scheduler_ts(_app().time.time())


def _set_huangguo_ai_huanlian_state(**kwargs):
    with _app()._HUANGGUO_AI_HUANLIAN_SCHEDULER_LOCK:
        _app()._HUANGGUO_AI_HUANLIAN_STATE.update(kwargs)


def get_huangguo_ai_huanlian_state() -> dict:
    _app()._ensure_huangguo_ai_huanlian_scheduler_started()
    with _app()._HUANGGUO_AI_HUANLIAN_SCHEDULER_LOCK:
        return copy.deepcopy(_app()._HUANGGUO_AI_HUANLIAN_STATE)


def _set_huangguo_ai_mogai_state(**kwargs):
    with _app()._HUANGGUO_AI_MOGAI_SCHEDULER_LOCK:
        _app()._HUANGGUO_AI_MOGAI_STATE.update(kwargs)


def get_huangguo_ai_mogai_state() -> dict:
    _app()._ensure_huangguo_ai_mogai_scheduler_started()
    with _app()._HUANGGUO_AI_MOGAI_SCHEDULER_LOCK:
        return copy.deepcopy(_app()._HUANGGUO_AI_MOGAI_STATE)


def _append_huangguo_short_drama_log(level: str, message: str, file_path: str = None, **fields) -> None:
    try:
        os.makedirs(_app().LOG_DIR, exist_ok=True)
        suffix = " ".join(
            f"{key}={str(value).replace(chr(10), ' ')[:300]}"
            for key, value in fields.items()
            if value is not None and value != ""
        )
        line = f"[{_app().time.strftime('%Y-%m-%d %H:%M:%S')}] [{str(level or 'INFO').upper()}] {message}"
        if suffix:
            line += f" {suffix}"
        with open(file_path or _app().HUANGGUO_SHORT_DRAMA_LOG_FILE, "a", encoding="utf-8") as handle:
            handle.write(line + "\n")
        _app()._trim_business_log_file_if_needed(file_path or _app().HUANGGUO_SHORT_DRAMA_LOG_FILE)
    except Exception:
        pass


def _load_huangguo_short_drama_state(state_file: str = None) -> dict:
    default = {"downloaded": {}, "covers": {}, "updated_at": "", "generation": 0}
    try:
        with open(state_file or _app().HUANGGUO_SHORT_DRAMA_STATE_FILE, "r", encoding="utf-8") as handle:
            raw = json.load(handle)
        if not isinstance(raw, dict):
            return default
        downloaded = raw.get("downloaded") if isinstance(raw.get("downloaded"), dict) else {}
        covers = raw.get("covers") if isinstance(raw.get("covers"), dict) else {}
        try:
            generation = max(0, int(raw.get("generation") or 0))
        except (TypeError, ValueError):
            generation = 0
        return {
            "downloaded": downloaded,
            "covers": covers,
            "updated_at": str(raw.get("updated_at") or ""),
            "generation": generation,
        }
    except (OSError, ValueError, TypeError):
        return default


def _save_huangguo_short_drama_state(state: dict, state_file: str = None) -> None:
    target = state_file or _app().HUANGGUO_SHORT_DRAMA_STATE_FILE
    try:
        generation = max(0, int(state.get("generation") or 0))
    except (TypeError, ValueError):
        generation = 0
    # A cleanup increments generation.  If an older task attempts to save
    # afterwards, leave the newer on-disk state untouched.
    with _app()._HUANGGUO_STATE_FILE_LOCK:
        disk_state = _app()._load_huangguo_short_drama_state(state_file=target)
        try:
            disk_generation = max(0, int(disk_state.get("generation") or 0))
        except (TypeError, ValueError):
            disk_generation = 0
        if disk_generation > generation:
            return
        payload = {
            "downloaded": state.get("downloaded") if isinstance(state.get("downloaded"), dict) else {},
            "covers": state.get("covers") if isinstance(state.get("covers"), dict) else {},
            "updated_at": _app().time.strftime("%Y-%m-%d %H:%M:%S"),
            "generation": generation,
        }
        # Keep the state bounded while retaining the most recently completed URLs.
        entries = list(payload["downloaded"].items())
        if len(entries) > 20000:
            entries.sort(key=lambda pair: str((pair[1] or {}).get("finished_at") or ""), reverse=True)
            payload["downloaded"] = dict(entries[:20000])
        cover_entries = list(payload["covers"].items())
        if len(cover_entries) > 5000:
            cover_entries.sort(key=lambda pair: str((pair[1] or {}).get("finished_at") or ""), reverse=True)
            payload["covers"] = dict(cover_entries[:5000])
        _app()._atomic_write_json(target, payload, indent=2)


def _huangguo_record_category_key(record: dict, cfg: dict = None) -> str:
    if not isinstance(record, dict):
        return ""
    category_key = _app()._huangguo_category_key(record.get("category_url"))
    if category_key:
        return category_key
    category_key = str(record.get("category_key") or "").strip().lower()
    if category_key in _app().HUANGGUO_CATEGORY_KEYS:
        return category_key
    path = str(record.get("path") or "").strip()
    if not path or not isinstance(cfg, dict):
        return ""
    category_paths = cfg.get("category_save_paths") or {}
    for key in _app().HUANGGUO_CATEGORY_KEYS:
        raw_path = str(category_paths.get(key) or "").strip()
        if not raw_path:
            continue
        path_cfg = dict(cfg)
        path_cfg["save_path"] = raw_path
        root = _app()._resolve_huangguo_save_path(path_cfg)
        try:
            if os.path.commonpath([os.path.abspath(path), root]) == root:
                return key
        except (OSError, ValueError):
            continue
    return ""


def _clear_huangguo_download_records(category_key: str, config: dict = None) -> int:
    category_key = str(category_key or "").strip().lower()
    valid_keys = {"duanju", "huanlian", "mogai", "manju", "all"}
    if category_key not in valid_keys:
        raise ValueError("无效的黄果内容类别")
    cfg = _app()._normalize_huangguo_short_drama_config(
        (config or _app().load_config()).get("huangguo_short_drama")
    )
    targets = [(_app().HUANGGUO_SHORT_DRAMA_STATE_FILE, "")]
    # Clear records left by releases that used per-category state files too.
    if category_key in ("huanlian", "all"):
        targets.append((_app().HUANGGUO_AI_HUANLIAN_STATE_FILE, "huanlian"))
    if category_key in ("mogai", "all"):
        targets.append((_app().HUANGGUO_AI_MOGAI_STATE_FILE, "mogai"))
    removed = 0
    for state_file, legacy_category in targets:
        # Keep the complete read/filter/generation/write transaction locked so
        # a running task cannot save an older snapshot over a cleanup.
        with _app()._HUANGGUO_STATE_FILE_LOCK:
            state = _app()._load_huangguo_short_drama_state(state_file=state_file)
            downloaded = state.get("downloaded") if isinstance(state.get("downloaded"), dict) else {}
            kept = {}
            for url, record in downloaded.items():
                record_category = legacy_category or _huangguo_record_category_key(record, cfg)
                if category_key == "all" or record_category == category_key:
                    removed += 1
                    continue
                kept[url] = record
            state["downloaded"] = kept
            try:
                state["generation"] = max(0, int(state.get("generation") or 0)) + 1
            except (TypeError, ValueError):
                state["generation"] = 1
            # Incrementing even when no record matched invalidates snapshots
            # held by tasks that were already in progress.
            _app()._save_huangguo_short_drama_state(state, state_file=state_file)
    label = {**_app().HUANGGUO_CATEGORY_LABELS, "all": "全部黄果内容"}[category_key]
    _app()._append_huangguo_short_drama_log(
        "INFO", "黄果下载记录已清除", category=label, count=removed
    )
    return removed


def _resolve_huangguo_save_path(cfg: dict) -> str:
    raw = str((cfg or {}).get("save_path") or "").strip()
    if not raw:
        raw = os.path.join("downloads", "黄果短剧")
    expanded = os.path.expanduser(raw)
    if not os.path.isabs(expanded):
        expanded = os.path.join(_app().ROOT_DIR, expanded)
    return os.path.abspath(expanded)


def _resolve_huangguo_episode_save_path(cfg: dict, episode) -> str:
    source_key = _app()._huangguo_category_key(getattr(episode, "category_url", ""))
    category_paths = cfg.get("category_save_paths") if isinstance(cfg, dict) else None
    selected = str(category_paths.get(source_key) or "").strip() if source_key and isinstance(category_paths, dict) else ""
    if selected:
        path_cfg = dict(cfg)
        path_cfg["save_path"] = selected
        return _app()._resolve_huangguo_save_path(path_cfg)
    return _app()._resolve_huangguo_save_path(cfg)


def _resolve_huangguo_series_save_path(root_path: str, episode) -> str:
    """Create one readable subdirectory per series beneath the configured root."""
    series_title = _app()._get_downloader()._sanitize_filename_component(
        getattr(episode, "series_title", "") or "黄果短剧", max_len=100
    ) or "黄果短剧"
    return os.path.join(os.path.abspath(root_path), series_title)


def _huangguo_emby_compare_config(config: dict, cfg: dict) -> dict:
    """Resolve the Emby settings used by Huangguo library reconciliation."""
    if not bool((cfg or {}).get("emby_compare_enabled", True)):
        return {"enabled": False, "reason": "配置已关闭 Emby 库校对"}
    root = config if isinstance(config, dict) else {}
    drama_cfg = root.get("drama_calendar") if isinstance(root.get("drama_calendar"), dict) else {}
    emby_cfg = drama_cfg.get("emby_gap_fill") if isinstance(drama_cfg.get("emby_gap_fill"), dict) else {}
    base_url = str(emby_cfg.get("base_url") or "").strip().rstrip("/")
    api_key = str(emby_cfg.get("api_key") or "").strip()
    if not base_url or not api_key:
        return {"enabled": False, "reason": "未配置 Emby 地址或 API Key"}
    # Huangguo must be isolated from the general Emby gap-fill libraries.
    # An empty value is intentionally not allowed to fall back, otherwise a
    # title in another library could suppress a needed Huangguo download.
    library_ids = _app()._parse_emby_library_ids((cfg or {}).get("emby_library_ids"))
    if not library_ids:
        return {"enabled": False, "reason": "未设置黄果独立 Emby 媒体库 ID"}
    user_id, user_error = _app()._emby_resolve_user_id(
        base_url, api_key, emby_cfg.get("user_id") or "", timeout=12
    )
    if not user_id:
        return {
            "enabled": True,
            "available": False,
            "reason": user_error or "无法解析 Emby 用户",
        }
    return {
        "enabled": True,
        "available": True,
        "base_url": base_url,
        "api_key": api_key,
        "user_id": user_id,
        "library_ids": library_ids,
    }


def _huangguo_fetch_emby_inventory(
    config: dict,
    cfg: dict,
    episodes: Optional[list],
    *,
    log_file: str = None,
    task_label: str = "黄果短剧",
) -> dict:
    """Build a per-title Emby inventory for the current Huangguo batch.

    Each title is deliberately tracked as ``present``, ``missing`` or
    ``unknown``.  An Emby request failure must never turn into a false
    "already downloaded" result; unknown titles therefore fall back to the
    local state/path checks in the scheduler.
    """
    if episodes is None:
        return _app()._huangguo_fetch_full_emby_inventory(
            config, cfg, log_file=log_file, task_label=task_label
        )
    settings = _app()._huangguo_emby_compare_config(config, cfg)
    inventory = {
        "enabled": bool(settings.get("enabled")),
        "available": bool(settings.get("available")),
        "titles": {},
        "error": str(settings.get("reason") or ""),
    }
    if not settings.get("enabled") or not settings.get("available"):
        if settings.get("reason"):
            _app()._append_huangguo_short_drama_log(
                "INFO", f"{task_label}跳过 Emby 库校对", file_path=log_file,
                reason=settings.get("reason"),
            )
        return inventory

    title_items = {}
    for episode in episodes or []:
        title = str(
            getattr(episode, "series_title", "")
            or getattr(episode, "title", "")
            or ""
        ).strip()
        title_key = _app()._normalize_title_for_match(title)
        if title and title_key:
            title_items.setdefault(title_key, title)
    if not title_items:
        return inventory

    def fetch_title(title_key: str, title: str) -> tuple[str, dict]:
        base_params = {
            "Recursive": "true",
            "SearchTerm": title,
            "IncludeItemTypes": "Series,Movie,Video,Episode",
            "Fields": "Name,OriginalTitle,SeriesName,SeriesId,ParentIndexNumber,IndexNumber,LocationType,IsMissing,Path",
            "Limit": "50",
        }
        rows = []
        query_errors = []
        for library_id in settings.get("library_ids") or []:
            params = dict(base_params)
            params["ParentId"] = str(library_id)
            ok, payload, err = _app()._emby_request_json(
                settings["base_url"], settings["api_key"],
                "/Items",
                params=params,
                timeout=25,
            )
            if not ok or not isinstance(payload, dict):
                query_errors.append(f"库 {library_id}: {err or 'Emby 查询失败'}")
                continue
            page_rows = payload.get("Items")
            if not isinstance(page_rows, list):
                query_errors.append(f"库 {library_id}: Emby 媒体列表格式异常")
                continue
            rows.extend(page_rows)

        exact_rows = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            candidate_names = {
                _app()._normalize_title_for_match(row.get("Name") or ""),
                _app()._normalize_title_for_match(row.get("OriginalTitle") or ""),
                _app()._normalize_title_for_match(row.get("SeriesName") or ""),
            }
            if title_key in candidate_names:
                exact_rows.append(row)

        present_episodes = set()
        episode_paths = {}
        movie_path = ""
        has_movie = False
        matched_series_ids = set()
        for row in exact_rows:
            item_type = str(row.get("Type") or "").strip().lower()
            if item_type == "series":
                series_id = str(row.get("Id") or "").strip()
                if series_id:
                    matched_series_ids.add(series_id)
            elif item_type in {"movie", "video"}:
                has_movie = True
                if not movie_path:
                    movie_path = str(row.get("Path") or "")
            elif item_type == "episode":
                series_name_key = _app()._normalize_title_for_match(row.get("SeriesName") or "")
                if series_name_key == title_key and not _huangguo_emby_item_is_missing(row):
                    number = _app()._coerce_episode_int(row.get("IndexNumber"))
                    if not number:
                        number = _app()._extract_episode_index_from_name(str(row.get("Name") or ""))
                    if number:
                        present_episodes.add(number)
                        if number not in episode_paths or not episode_paths.get(number):
                            episode_paths[number] = str(row.get("Path") or "")

        episode_errors = []
        for series_id in sorted(matched_series_ids):
            series_rows, series_error = _app()._emby_fetch_episode_items(
                settings["base_url"], settings["api_key"], settings["user_id"], series_id
            )
            if series_error:
                episode_errors.append(series_error)
                continue
            for row in series_rows or []:
                if not isinstance(row, dict) or _huangguo_emby_item_is_missing(row):
                    continue
                number = _app()._coerce_episode_int(row.get("IndexNumber"))
                if not number:
                    number = _app()._extract_episode_index_from_name(str(row.get("Name") or ""))
                if number:
                    present_episodes.add(number)
                    if number not in episode_paths or not episode_paths.get(number):
                        episode_paths[number] = str(row.get("Path") or "")

        if episode_errors:
            # We found the Series row but could not prove which episodes are
            # physically present.  Treat this title as unknown so a transient
            # Emby API error never becomes a false "already in library" skip.
            return title_key, {"status": "unknown", "error": "; ".join(episode_errors[:2])}
        if query_errors and not exact_rows:
            # A failed isolated-library request cannot prove that a title is
            # absent.  Keep it unknown so a transient/invalid library ID does
            # not suppress a retry through the local state fallback.
            return title_key, {"status": "unknown", "error": "; ".join(query_errors[:2])}
        return title_key, {
            "status": "present" if (present_episodes or has_movie) else "missing",
            "episodes": present_episodes,
            "episode_paths": episode_paths,
            "movie_path": movie_path,
            "movie": has_movie,
            "error": "; ".join(query_errors[:2]),
        }

    with _app().ThreadPoolExecutor(max_workers=min(6, len(title_items))) as executor:
        future_map = {
            executor.submit(fetch_title, title_key, title): title_key
            for title_key, title in title_items.items()
        }
        for future in _app().as_completed(future_map):
            title_key = future_map[future]
            try:
                returned_key, entry = future.result()
            except Exception as exc:
                returned_key, entry = title_key, {"status": "unknown", "error": f"{type(exc).__name__}: {exc}"}
            inventory["titles"][returned_key] = entry

    known = sum(1 for item in inventory["titles"].values() if item.get("status") != "unknown")
    inventory["available"] = bool(known or not inventory["titles"])
    if any(item.get("error") for item in inventory["titles"].values()):
        inventory["error"] = "; ".join(
            str(item.get("error") or "")
            for item in inventory["titles"].values()
            if item.get("error")
        )[:500]
    _app()._append_huangguo_short_drama_log(
        "INFO", f"{task_label} Emby 库校对完成", file_path=log_file,
        titles=len(inventory["titles"]), known=known,
        present=sum(1 for item in inventory["titles"].values() if item.get("status") == "present"),
        missing=sum(1 for item in inventory["titles"].values() if item.get("status") == "missing"),
        unknown=sum(1 for item in inventory["titles"].values() if item.get("status") == "unknown"),
    )
    return inventory


def _huangguo_fetch_full_emby_inventory(
    config: dict,
    cfg: dict,
    *,
    log_file: str = None,
    task_label: str = "黄果短剧",
) -> dict:
    """Read the selected Emby libraries once before crawling Huangguo.

    A complete snapshot lets the task compare discovered source items locally.
    If one selected library cannot be read completely, titles found in the
    successful portion remain safe to skip, while absent titles are unknown.
    """
    settings = _app()._huangguo_emby_compare_config(config, cfg)
    inventory = {
        "enabled": bool(settings.get("enabled")),
        "available": bool(settings.get("available")),
        "complete": False,
        "titles": {},
        "error": str(settings.get("reason") or ""),
        "media_items": 0,
    }
    if not settings.get("enabled") or not settings.get("available"):
        if settings.get("reason"):
            _app()._append_huangguo_short_drama_log(
                "INFO", f"{task_label}跳过 Emby 独立库读取", file_path=log_file,
                reason=settings.get("reason"),
            )
        return inventory

    library_ids = [str(value) for value in settings.get("library_ids") or [] if str(value).strip()]
    _app()._append_huangguo_short_drama_log(
        "INFO", f"{task_label}开始读取 Emby 独立媒体库", file_path=log_file,
        library_ids=",".join(library_ids),
    )
    # IDs from /Library/MediaFolders can represent CollectionFolder roots.
    # Emby returns zero rows for those roots through /Users/{id}/Items with
    # ParentId, while the server library endpoint returns their real contents.
    user_path = "/Items"
    page_size = 500

    def fetch_library(library_id: str) -> tuple[list, str]:
        rows = []
        seen_ids = set()
        start_index = 0
        last_signature = None
        for _page in range(600):
            params = {
                "ParentId": library_id,
                "Recursive": "true",
                "IncludeItemTypes": "Movie,Video,Episode",
                "Fields": "Name,OriginalTitle,SeriesName,SeriesId,ParentIndexNumber,IndexNumber,LocationType,IsMissing,Path",
                "SortBy": "SortName",
                "SortOrder": "Ascending",
                "Limit": str(page_size),
                "StartIndex": str(start_index),
            }
            ok, payload, err = _app()._emby_request_json(
                settings["base_url"], settings["api_key"], user_path,
                params=params, timeout=30,
            )
            if not ok or not isinstance(payload, dict):
                return rows, err or "Emby 媒体列表查询失败"
            page_rows = payload.get("Items")
            if not isinstance(page_rows, list):
                return rows, "Emby 媒体列表格式异常"
            if not page_rows:
                return rows, ""
            signature = (
                len(page_rows),
                str((page_rows[0] or {}).get("Id") or "") if isinstance(page_rows[0], dict) else "",
                str((page_rows[-1] or {}).get("Id") or "") if isinstance(page_rows[-1], dict) else "",
            )
            if signature == last_signature:
                return rows, "Emby 媒体列表分页重复"
            last_signature = signature
            for row in page_rows:
                if not isinstance(row, dict):
                    continue
                item_id = str(row.get("Id") or "").strip()
                if item_id and item_id in seen_ids:
                    continue
                if item_id:
                    seen_ids.add(item_id)
                rows.append(row)
            start_index += len(page_rows)
            try:
                total = max(0, int(payload.get("TotalRecordCount") or 0))
            except (TypeError, ValueError):
                total = 0
            if len(page_rows) < page_size or (total and start_index >= total):
                return rows, ""
        return rows, "Emby 媒体列表分页超过安全上限"

    library_results = []
    with _app().ThreadPoolExecutor(max_workers=min(6, max(1, len(library_ids)))) as executor:
        future_map = {
            executor.submit(fetch_library, library_id): library_id
            for library_id in library_ids
        }
        for future in _app().as_completed(future_map):
            library_id = future_map[future]
            try:
                rows, err = future.result()
            except Exception as exc:
                rows, err = [], f"{type(exc).__name__}: {exc}"
            library_results.append((library_id, rows, err))

    errors = []
    episode_name_re = re.compile(
        r"^(?P<title>.+?)\s*(?:[-–—_]\s*)?第\s*0*(?P<number>\d{1,4})\s*集"
        r"(?:\s*\[[^\]]+\])?\s*$",
        re.IGNORECASE,
    )

    def title_entry(raw_title) -> tuple[str, dict]:
        title_key = _app()._normalize_title_for_match(str(raw_title or ""))
        if not title_key:
            return "", {}
        entry = inventory["titles"].setdefault(
            title_key,
            {"status": "present", "episodes": set(), "episode_paths": {}, "movie_path": "", "movie": False, "error": ""},
        )
        return title_key, entry

    def add_movie_like_title(raw_title: str, *, episode_number: int = 0, path: str = "") -> None:
        """Index a movie/video title, including our readable episode suffix."""
        text = str(raw_title or "").strip()
        if not text:
            return
        # Path fields can be used as a fallback by Emby installations that
        # expose the filename as Name.  Never include the extension itself in
        # the title key.
        if "/" in text or "\\" in text:
            text = os.path.splitext(os.path.basename(text.replace("\\", "/")))[0]
        else:
            text = re.sub(r"\.(?:mp4|mkv|avi|mov|webm)$", "", text, flags=re.IGNORECASE)
        match = episode_name_re.match(text)
        if match:
            base_title = str(match.group("title") or "").strip(" -_")
            try:
                number = max(1, int(match.group("number") or 0))
            except (TypeError, ValueError):
                number = 0
            if base_title:
                _title_key, entry = title_entry(base_title)
                if entry:
                    entry["movie"] = True
                    if path and not entry.get("movie_path"):
                        entry["movie_path"] = path
                    if number:
                        entry["episodes"].add(number)
                        if path and not entry["episode_paths"].get(number):
                            entry["episode_paths"][number] = path
                return
        _title_key, entry = title_entry(text)
        if entry:
            entry["movie"] = True
            if path and not entry.get("movie_path"):
                entry["movie_path"] = path
            if episode_number:
                number = max(1, int(episode_number))
                entry["episodes"].add(number)
                if path and not entry["episode_paths"].get(number):
                    entry["episode_paths"][number] = path

    for library_id, rows, err in library_results:
        if err:
            errors.append(f"库 {library_id}: {err}")
        for row in rows:
            if _huangguo_emby_item_is_missing(row):
                continue
            inventory["media_items"] += 1
            item_type = str(row.get("Type") or "").strip().lower()
            if item_type == "episode":
                series_key, series_entry = title_entry(row.get("SeriesName"))
                number = _app()._coerce_episode_int(row.get("IndexNumber"))
                if not number:
                    number = _app()._extract_episode_index_from_name(str(row.get("Name") or ""))
                row_path = str(row.get("Path") or "")
                if series_entry and number:
                    series_entry["episodes"].add(number)
                    if row_path and not series_entry["episode_paths"].get(number):
                        series_entry["episode_paths"][number] = row_path
                if not series_key:
                    add_movie_like_title(row.get("Name"), episode_number=number, path=row_path)
                # An AI clip can be classified as an Episode whose own Name
                # is the Huangguo item title, so index that exact title too.
                for own_title in (row.get("Name"), row.get("OriginalTitle")):
                    own_key = _app()._normalize_title_for_match(str(own_title or ""))
                    if own_key and own_key != series_key:
                        add_movie_like_title(own_title, episode_number=number, path=row_path)
            elif item_type in {"movie", "video"}:
                for raw_title in (row.get("Name"), row.get("OriginalTitle")):
                    add_movie_like_title(raw_title, path=str(row.get("Path") or ""))
                # Some Emby metadata providers expose only Path after a file
                # was renamed by the monitor.  A readable parent folder still
                # carries the original series title and episode suffix.
                path_text = str(row.get("Path") or "").strip()
                if path_text:
                    path_name = os.path.basename(path_text.replace("\\", "/"))
                    path_match = episode_name_re.match(os.path.splitext(path_name)[0])
                    parent_name = os.path.basename(os.path.dirname(path_text.replace("\\", "/").rstrip("/")))
                    if path_match and parent_name:
                        try:
                            path_number = max(1, int(path_match.group("number") or 0))
                        except (TypeError, ValueError):
                            path_number = 0
                        _parent_key, parent_entry = title_entry(parent_name)
                        if parent_entry:
                            parent_entry["movie"] = True
                            if path_text and not parent_entry.get("movie_path"):
                                parent_entry["movie_path"] = path_text
                            if path_number:
                                parent_entry["episodes"].add(path_number)
                                if path_text and not parent_entry["episode_paths"].get(path_number):
                                    parent_entry["episode_paths"][path_number] = path_text

    inventory["complete"] = not errors
    inventory["available"] = True
    inventory["error"] = "; ".join(errors[:3])
    _app()._append_huangguo_short_drama_log(
        "INFO" if not errors else "WARN",
        f"{task_label} Emby 独立媒体库读取完成", file_path=log_file,
        library_ids=",".join(library_ids), media_items=inventory["media_items"],
        titles=len(inventory["titles"]), complete=inventory["complete"],
        error=inventory["error"],
    )
    return inventory


def _huangguo_emby_item_is_missing(item: dict) -> bool:
    if not isinstance(item, dict):
        return True
    return bool(
        item.get("IsMissing") is True
        or str(item.get("LocationType") or "").strip().lower() in ("virtual", "missing")
    )


def _huangguo_emby_presence(inventory: dict, episode) -> str:
    """Return ``present``, ``missing`` or ``unknown`` for one Huangguo item."""
    if not isinstance(inventory, dict) or not inventory.get("enabled"):
        return "unknown"
    title = str(getattr(episode, "series_title", "") or getattr(episode, "title", "") or "").strip()
    title_key = _app()._normalize_title_for_match(title)
    entry = (inventory.get("titles") or {}).get(title_key) if title_key else None
    if not isinstance(entry, dict):
        if not inventory.get("available") or inventory.get("complete", True) is False:
            return "unknown"
        return "missing"
    status = str(entry.get("status") or "unknown")
    if status == "unknown":
        return "unknown"
    category_key = _app()._huangguo_category_key(getattr(episode, "category_url", ""))
    is_series = category_key in ("", "duanju")
    if not is_series:
        # Depending on library metadata, a single AI clip may be classified
        # as Movie, Video, or an Episode under a generated Series.  Any
        # physically present exact-title item is sufficient for dedupe.
        return "present" if (entry.get("movie") or entry.get("episodes")) else "missing"
    try:
        number = max(1, int(getattr(episode, "episode_number", 0) or 0))
    except (TypeError, ValueError):
        number = 1
    return "present" if number in (entry.get("episodes") or set()) else "missing"


def _huangguo_download_lock_path(series_save_path: str) -> str:
    """Hidden marker preventing directory organizers from moving a live job."""
    return os.path.join(os.path.abspath(series_save_path), ".huangguo-downloading.part")


def _huangguo_video_missing_marker_path(series_save_path: str) -> str:
    """Marker that keeps a poster-only failed item out of file synchronization."""
    return os.path.join(os.path.abspath(series_save_path), ".huangguo-video-missing")


HUANGGUO_STALE_MARKER_SECONDS = 30 * 60

_HUANGGUO_ORPHAN_FRAG_RE = re.compile(r"^(?P<base>.+)\.part-frag\d+(?:\.part)?$", re.IGNORECASE)


def _cleanup_stale_huangguo_markers(cfg: dict, *, max_age_seconds: int = HUANGGUO_STALE_MARKER_SECONDS) -> int:
    """Remove orphaned Huangguo lock markers from an earlier interrupted run.

    A marker is only removed when it is old and its series directory contains
    no real video/temp file.  This keeps an active yt-dlp download protected
    while allowing a restarted scheduler to recover empty folders left by a
    killed worker.
    """
    roots = []
    category_paths = cfg.get("category_save_paths") if isinstance(cfg, dict) else None
    if isinstance(category_paths, dict):
        roots.extend(str(value or "").strip() for value in category_paths.values())
    roots.append(str((cfg or {}).get("save_path") or "").strip())
    removed = 0
    seen_roots = set()
    cutoff = _app().time.time() - max(60, int(max_age_seconds or HUANGGUO_STALE_MARKER_SECONDS))
    for raw_root in roots:
        if not raw_root:
            continue
        try:
            root = os.path.abspath(_app()._resolve_huangguo_save_path({**dict(cfg), "save_path": raw_root}))
        except Exception:
            continue
        if root in seen_roots or not os.path.isdir(root):
            continue
        seen_roots.add(root)
        for current_root, _dirs, files in os.walk(root):
            if ".huangguo-downloading.part" not in files:
                continue
            marker = os.path.join(current_root, ".huangguo-downloading.part")
            try:
                if os.path.getmtime(marker) > cutoff:
                    continue
                # Posters/NFO files are not active downloads.  Only a real
                # downloader temp file should keep an old marker protected.
                real_files = [name for name in files if name != ".huangguo-downloading.part"]
                # Orphaned yt-dlp fragment temps (final file already exists)
                # are deleted on sight instead of protecting the marker.
                for name in real_files:
                    if _HUANGGUO_ORPHAN_FRAG_RE.match(name) and os.path.isfile(
                        os.path.join(current_root, _HUANGGUO_ORPHAN_FRAG_RE.match(name).group("base"))
                    ):
                        try:
                            os.remove(os.path.join(current_root, name))
                        except OSError:
                            pass
                real_files = [name for name in real_files if os.path.isfile(os.path.join(current_root, name))]
                if any(name.lower().endswith((".part", ".ytdl", ".download", ".crdownload", ".aria2")) for name in real_files):
                    continue
                os.remove(marker)
                removed += 1
            except OSError:
                continue
    return removed


def _huangguo_progress_callback(config_key: str):
    """Build a yt-dlp progress hook that feeds the status API."""
    def callback(payload):
        if not isinstance(payload, dict):
            return
        status = str(payload.get("status") or "").lower()
        if status not in {"downloading", "finished"}:
            return
        percent = 0.0
        raw_percent = str(payload.get("_percent_str") or "").replace("%", "").strip()
        try:
            percent = max(0.0, min(100.0, float(raw_percent)))
        except (TypeError, ValueError):
            if status == "finished":
                percent = 100.0
        def _as_bytes(value):
            try:
                return max(0, int(float(value or 0)))
            except (TypeError, ValueError):
                return 0

        downloaded_bytes = _as_bytes(payload.get("downloaded_bytes"))
        total_bytes = _as_bytes(payload.get("total_bytes") or payload.get("total_bytes_estimate"))
        _app()._set_huangguo_progress(
            config_key,
            current_percent=percent,
            downloaded_bytes=downloaded_bytes,
            total_bytes=total_bytes,
            speed=str(payload.get("_speed_str") or "").strip(),
            eta=str(payload.get("_eta_str") or "").strip(),
        )
    return callback


def _ensure_huangguo_tvshow_nfo(
    series_save_path: str,
    series_title: str,
    *,
    root_save_path: str = None,
) -> str:
    """Create a minimal Emby marker, never at the configured root directory.

    The root guard is kept here rather than only at the call sites because a
    live task refreshes save paths while it runs.  It also protects against a
    malformed/missing series title or a future path resolver regression.
    """
    series_dir = os.path.realpath(os.path.abspath(str(series_save_path or "")))
    if root_save_path:
        root_dir = os.path.realpath(os.path.abspath(str(root_save_path)))
        if os.path.normcase(series_dir) == os.path.normcase(root_dir):
            return ""
    target = os.path.join(series_dir, "tvshow.nfo")
    if os.path.isfile(target):
        return target
    title = str(series_title or "黄果短剧").strip() or "黄果短剧"
    escaped_title = html.escape(title, quote=False)
    payload = (
        '<?xml version="1.0" encoding="utf-8" standalone="yes"?>\n'
        '<tvshow>\n'
        f'  <title>{escaped_title}</title>\n'
        f'  <sorttitle>{escaped_title}</sorttitle>\n'
        '</tvshow>\n'
    )
    temp = target + f".tmp.{os.getpid()}"
    try:
        with open(temp, "w", encoding="utf-8") as handle:
            handle.write(payload)
        os.replace(temp, target)
    except OSError:
        try:
            if os.path.exists(temp):
                os.remove(temp)
        except OSError:
            pass
    return target if os.path.isfile(target) else ""


def _huangguo_output_template(
    save_path: str,
    episode,
    *,
    strip_site_id: bool = True,
    include_episode: bool = True,
) -> str:
    """Return a stable, readable yt-dlp template for one Huangguo episode."""
    title = _app()._get_downloader()._sanitize_filename_component(
        getattr(episode, "series_title", "") or getattr(episode, "title", "") or "黄果短剧",
        max_len=100,
    ) or "黄果短剧"
    try:
        number = max(1, int(getattr(episode, "episode_number", 0) or 0))
    except (TypeError, ValueError):
        number = 1
    # All Huangguo categories use clean names without site IDs. AI短剧 keeps
    # the episode number; AI换脸/魔改 are single-video items and omit it.
    suffix = "" if strip_site_id else " [%(id)s]"
    episode_suffix = f" - 第{number:02d}集" if include_episode else ""
    return os.path.join(save_path, f"{title}{episode_suffix}{suffix}.%(ext)s")


def _rename_huangguo_download_if_needed(
    path: str,
    save_path: str,
    episode,
    *,
    strip_site_id: bool = True,
    include_episode: bool = True,
) -> str:
    """Migrate files created by older releases to the readable naming scheme."""
    source = os.path.abspath(str(path or "")) if path else ""
    if not source or not os.path.isfile(source):
        return source
    extension = os.path.splitext(source)[1] or ".mp4"
    # Existing names may include the yt-dlp id; preserve it when available.
    match = re.search(r"\[([^\]]+)\]", os.path.basename(source))
    suffix = f" [{match.group(1)}]" if match and not strip_site_id else ""
    title = _app()._get_downloader()._sanitize_filename_component(
        getattr(episode, "series_title", "") or "黄果短剧", max_len=100
    ) or "黄果短剧"
    try:
        number = max(1, int(getattr(episode, "episode_number", 0) or 0))
    except (TypeError, ValueError):
        number = 1
    episode_suffix = f" - 第{number:02d}集" if include_episode else ""
    target = os.path.join(save_path, f"{title}{episode_suffix}{suffix}{extension}")
    if os.path.abspath(target) == source:
        return source
    if os.path.exists(target):
        target = _app()._get_downloader()._unique_path(target)
    try:
        os.replace(source, target)
        return target
    except OSError:
        return source


def _download_huangguo_series_cover(config: dict, episode, series_save_path: str, state: dict) -> tuple[bool, str]:
    """Download a detail-page cover as ``poster.jpg`` for Emby sidecar use."""
    cover_url = str(getattr(episode, "cover_url", "") or "").strip()
    if not cover_url:
        return False, "详情页没有封面地址"
    covers = state.setdefault("covers", {})
    series_key = str(getattr(episode, "series_id", "") or "").strip()
    target = os.path.join(series_save_path, "poster.jpg")
    existing = covers.get(series_key) if series_key else None
    if isinstance(existing, dict) and existing.get("path") and os.path.isfile(str(existing.get("path"))):
        existing_path = os.path.abspath(str(existing.get("path")))
        if existing_path != os.path.abspath(target) and not os.path.exists(target):
            try:
                os.replace(existing_path, target)
                existing_path = os.path.abspath(target)
            except OSError:
                pass
        return True, existing_path
    if os.path.isfile(target) and os.path.getsize(target) > 1024:
        if series_key:
            covers[series_key] = {
                "path": os.path.abspath(target),
                "url": cover_url,
                "finished_at": _app().time.strftime("%Y-%m-%d %H:%M:%S"),
            }
        return True, target

    try:
        response = _app()._requests_get(
            cover_url,
            config=config,
            proxy_scope="downloader",
            headers={
                "Referer": str(getattr(episode, "url", "") or ""),
                "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/122 Safari/537.36",
                "Accept": "image/avif,image/webp,image/apng,image/*,*/*;q=0.8",
            },
            timeout=30,
        )
        status = int(getattr(response, "status_code", 0) or 0)
        content = bytes(getattr(response, "content", b"") or b"")
        if status >= 400 or len(content) < 256:
            return False, f"封面请求失败：HTTP {status} / {len(content)} bytes"
        if len(content) > 12 * 1024 * 1024:
            return False, f"封面文件过大：{len(content)} bytes"
        decoded_content = _app().decrypt_cover_bytes(content)
        from PIL import Image
        tmp_path = target + f".tmp.{os.getpid()}"
        with Image.open(io.BytesIO(decoded_content)) as image:
            image.convert("RGB").save(tmp_path, format="JPEG", quality=95, optimize=True)
        if os.path.getsize(tmp_path) < 256:
            raise ValueError("转换后的封面过小")
        os.replace(tmp_path, target)
        if series_key:
            covers[series_key] = {
                "path": os.path.abspath(target),
                "url": cover_url,
                "finished_at": _app().time.strftime("%Y-%m-%d %H:%M:%S"),
            }
        return True, target
    except Exception as exc:
        try:
            if os.path.exists(target + f".tmp.{os.getpid()}"):
                os.remove(target + f".tmp.{os.getpid()}")
        except Exception:
            pass
        return False, f"封面下载失败：{type(exc).__name__}: {exc}"


def _huangguo_category_label(category_url: str, fallback: str = "黄果短剧") -> str:
    value = str(category_url or "").lower()
    if "ai-huanlian" in value:
        return "黄果AI换脸"
    if "ai-mogai" in value:
        return "黄果AI魔改"
    if "ai-manju" in value:
        return "黄果AI成人漫剧"
    return fallback


def _fetch_huangguo_short_drama_episodes(
    config: dict,
    cfg: dict,
    *,
    log_file: str = None,
    task_label: str = "黄果短剧",
    known_series_lookup=None,
) -> tuple[list, int, int, str]:
    from app.services.huangguo_service import fetch_huangguo_short_drama_episodes
    return fetch_huangguo_short_drama_episodes(
        _app(), config, cfg,
        log_file=log_file, task_label=task_label, known_series_lookup=known_series_lookup,
    )


def _run_huangguo_short_drama_once(
    config: dict,
    *,
    state_file: str = None,
    log_file: str = None,
    task_label: str = "黄果短剧",
    config_key: str = "huangguo_short_drama",
) -> dict:
    from app.services.huangguo_service import run_huangguo_short_drama_once
    return run_huangguo_short_drama_once(
        _app(), config,
        state_file=state_file, log_file=log_file, task_label=task_label, config_key=config_key,
    )


def _huangguo_category_selected(config: dict, category_key: str) -> bool:
    """Whether a column is enabled in the unified Huangguo column selection."""
    unified_cfg = _app()._normalize_huangguo_short_drama_config((config or {}).get("huangguo_short_drama"))
    return category_key in (unified_cfg.get("enabled_categories") or _app().HUANGGUO_CATEGORY_KEYS)


def _huangguo_category_selection_guard(config: dict, category_key: str, log_file: str) -> dict:
    """Skip a legacy single-column task whose column was turned off."""
    if _huangguo_category_selected(config, category_key):
        return {}
    label = _app().HUANGGUO_CATEGORY_LABELS.get(category_key, category_key)
    message = f"{label}栏目已在「黄果内容」未被勾选，本次任务跳过"
    _app()._append_huangguo_short_drama_log("WARN", message, file_path=log_file)
    return {
        "pages": 0, "series": 0, "discovered": 0, "candidates": 0,
        "downloaded": 0, "skipped": 0, "failed": 0, "message": message,
    }


def _run_huangguo_ai_huanlian_once(config: dict) -> dict:
    guarded = _huangguo_category_selection_guard(
        config, "huanlian", _app().HUANGGUO_AI_HUANLIAN_LOG_FILE
    )
    if guarded:
        return guarded
    return _app()._run_huangguo_short_drama_once(
        config,
        state_file=_app().HUANGGUO_AI_HUANLIAN_STATE_FILE,
        log_file=_app().HUANGGUO_AI_HUANLIAN_LOG_FILE,
        task_label="黄果AI换脸",
        config_key="huangguo_ai_huanlian",
    )


def _run_huangguo_ai_mogai_once(config: dict) -> dict:
    guarded = _huangguo_category_selection_guard(
        config, "mogai", _app().HUANGGUO_AI_MOGAI_LOG_FILE
    )
    if guarded:
        return guarded
    return _app()._run_huangguo_short_drama_once(
        config,
        state_file=_app().HUANGGUO_AI_MOGAI_STATE_FILE,
        log_file=_app().HUANGGUO_AI_MOGAI_LOG_FILE,
        task_label="黄果AI魔改",
        config_key="huangguo_ai_mogai",
    )


def _run_huangguo_short_drama_now(config: dict) -> None:
    if not _app()._HUANGGUO_SHORT_DRAMA_RUN_LOCK.acquire(False):
        _app()._append_huangguo_short_drama_log("WARN", "已有黄果短剧任务运行，本次立即执行已跳过")
        return
    _app()._set_huangguo_short_drama_state(running=True, last_status="running", last_message="立即执行中")
    try:
        result = _app()._run_huangguo_short_drama_once(config)
        _app()._set_huangguo_short_drama_state(
            running=False,
            last_run_at=_app()._format_scheduler_ts(_app().time.time()),
            last_status="success" if not result.get("failed") else "warning",
            last_message=result.get("message", ""),
            last_error="" if not result.get("failed") else result.get("message", ""),
            last_summary=result,
        )
    except Exception as exc:
        _app()._set_huangguo_short_drama_state(
            running=False, last_status="error", last_message=str(exc),
            last_error=str(exc), last_run_at=_app()._format_scheduler_ts(_app().time.time()),
        )
        _app()._append_huangguo_short_drama_log("ERROR", "黄果短剧立即执行异常", err=str(exc))
    finally:
        _app()._HUANGGUO_SHORT_DRAMA_RUN_LOCK.release()


def _run_huangguo_ai_huanlian_now(config: dict) -> None:
    if not _app()._HUANGGUO_AI_HUANLIAN_RUN_LOCK.acquire(False):
        _app()._append_huangguo_short_drama_log("WARN", "已有黄果AI换脸任务运行，本次立即执行已跳过", file_path=_app().HUANGGUO_AI_HUANLIAN_LOG_FILE)
        return
    _app()._set_huangguo_ai_huanlian_state(running=True, last_status="running", last_message="立即执行中")
    try:
        result = _app()._run_huangguo_ai_huanlian_once(config)
        _app()._set_huangguo_ai_huanlian_state(
            running=False,
            last_run_at=_app()._format_scheduler_ts(_app().time.time()),
            last_status="success" if not result.get("failed") else "warning",
            last_message=result.get("message", ""),
            last_error="" if not result.get("failed") else result.get("message", ""),
            last_summary=result,
        )
    except Exception as exc:
        _app()._set_huangguo_ai_huanlian_state(
            running=False, last_status="error", last_message=str(exc),
            last_error=str(exc), last_run_at=_app()._format_scheduler_ts(_app().time.time()),
        )
        _app()._append_huangguo_short_drama_log("ERROR", "黄果AI换脸立即执行异常", file_path=_app().HUANGGUO_AI_HUANLIAN_LOG_FILE, err=str(exc))
    finally:
        _app()._HUANGGUO_AI_HUANLIAN_RUN_LOCK.release()


def _run_huangguo_ai_mogai_now(config: dict) -> None:
    if not _app()._HUANGGUO_AI_MOGAI_RUN_LOCK.acquire(False):
        _app()._append_huangguo_short_drama_log("WARN", "已有黄果AI魔改任务运行，本次立即执行已跳过", file_path=_app().HUANGGUO_AI_MOGAI_LOG_FILE)
        return
    _app()._set_huangguo_ai_mogai_state(running=True, last_status="running", last_message="立即执行中")
    try:
        result = _app()._run_huangguo_ai_mogai_once(config)
        _app()._set_huangguo_ai_mogai_state(
            running=False,
            last_run_at=_app()._format_scheduler_ts(_app().time.time()),
            last_status="success" if not result.get("failed") else "warning",
            last_message=result.get("message", ""),
            last_error="" if not result.get("failed") else result.get("message", ""),
            last_summary=result,
        )
    except Exception as exc:
        _app()._set_huangguo_ai_mogai_state(
            running=False, last_status="error", last_message=str(exc),
            last_error=str(exc), last_run_at=_app()._format_scheduler_ts(_app().time.time()),
        )
        _app()._append_huangguo_short_drama_log("ERROR", "黄果AI魔改立即执行异常", file_path=_app().HUANGGUO_AI_MOGAI_LOG_FILE, err=str(exc))
    finally:
        _app()._HUANGGUO_AI_MOGAI_RUN_LOCK.release()


def _huangguo_short_drama_scheduler_loop():
    next_run_ts = 0.0
    signature = None
    while not _app()._HUANGGUO_SHORT_DRAMA_SCHEDULER_STOP_EVENT.is_set():
        config = _app().load_config()
        cfg = _app()._normalize_huangguo_short_drama_config(config.get("huangguo_short_drama"))
        enabled = bool(cfg.get("enabled"))
        cron_expr = _app()._normalize_cron_expr(cfg.get("cron_expr"))
        sig = (
            enabled, cfg.get("interval_minutes"), cron_expr, tuple(cfg.get("category_urls") or [cfg.get("category_url")]),
            cfg.get("max_pages"), cfg.get("max_series"), cfg.get("max_episodes"),
            cfg.get("incremental_stop_after"),
            cfg.get("save_path"), tuple(sorted((cfg.get("category_save_paths") or {}).items())),
            cfg.get("quality_mode"), cfg.get("retry_count"),
            cfg.get("incremental_only"),
        )
        if sig != signature:
            signature = sig
            next_run_ts = _app().time.time() + 5 if enabled else 0
        if not enabled:
            _app()._set_huangguo_short_drama_state(enabled=False, running=False, next_run_at="未启用")
            _app()._HUANGGUO_SHORT_DRAMA_SCHEDULER_STOP_EVENT.wait(2)
            continue
        use_cron = bool(cron_expr)
        if use_cron and not _app()._cron_expr_valid(cron_expr):
            _app()._set_huangguo_short_drama_state(enabled=True, last_status="error", last_message=f"Cron 表达式无效: {cron_expr}", next_run_at="Cron 表达式无效")
            _app()._HUANGGUO_SHORT_DRAMA_SCHEDULER_STOP_EVENT.wait(5)
            continue
        now = _app().time.time()
        if now < next_run_ts:
            _app()._set_huangguo_short_drama_state(enabled=True, schedule_mode="cron" if use_cron else "interval", next_run_at=_app()._format_scheduler_ts(next_run_ts))
            _app()._HUANGGUO_SHORT_DRAMA_SCHEDULER_STOP_EVENT.wait(min(5, max(1, int(next_run_ts - now))))
            continue
        if not _app()._HUANGGUO_SHORT_DRAMA_RUN_LOCK.acquire(False):
            next_run_ts = now + 30
            continue
        _app()._set_huangguo_short_drama_state(enabled=True, running=True)
        try:
            result = _app()._run_huangguo_short_drama_once(config)
        except Exception as exc:
            result = {"pages": 0, "series": 0, "discovered": 0, "candidates": 0, "downloaded": 0, "skipped": 0, "failed": 1, "message": str(exc)}
            _app()._set_huangguo_progress("huangguo_short_drama", phase="error", last_error=str(exc), current_title="")
            _app()._append_huangguo_short_drama_log("ERROR", "黄果短剧定时任务异常", err=str(exc))
        finally:
            _app()._HUANGGUO_SHORT_DRAMA_RUN_LOCK.release()
        next_run_ts = _app()._next_run_by_cron(cron_expr, _app().time.time()) if use_cron else _app().time.time() + int(cfg.get("interval_minutes") or 360) * 60
        _app()._set_huangguo_short_drama_state(
            enabled=True, running=False, last_run_at=_app()._format_scheduler_ts(_app().time.time()),
            last_status="success" if not result.get("failed") else "warning",
            last_message=result.get("message", ""), last_error="" if not result.get("failed") else result.get("message", ""),
            last_summary=result, schedule_mode="cron" if use_cron else "interval", next_run_at=_app()._format_scheduler_ts(next_run_ts),
        )
    _app()._set_huangguo_short_drama_state(running=False, next_run_at="已停止")


def _huangguo_ai_huanlian_scheduler_loop():
    next_run_ts = 0.0
    signature = None
    while not _app()._HUANGGUO_AI_HUANLIAN_SCHEDULER_STOP_EVENT.is_set():
        config = _app().load_config()
        cfg = _app()._normalize_huangguo_ai_huanlian_config(config.get("huangguo_ai_huanlian"))
        enabled = bool(cfg.get("enabled"))
        cron_expr = _app()._normalize_cron_expr(cfg.get("cron_expr"))
        sig = (
            enabled, cfg.get("interval_minutes"), cron_expr, cfg.get("category_url"),
            cfg.get("max_pages"), cfg.get("max_series"), cfg.get("max_episodes"),
            cfg.get("incremental_stop_after"),
            cfg.get("save_path"), cfg.get("quality_mode"), cfg.get("retry_count"),
            cfg.get("incremental_only"),
        )
        if sig != signature:
            signature = sig
            next_run_ts = _app().time.time() + 5 if enabled else 0
        if not enabled:
            _app()._set_huangguo_ai_huanlian_state(enabled=False, running=False, next_run_at="未启用")
            _app()._HUANGGUO_AI_HUANLIAN_SCHEDULER_STOP_EVENT.wait(2)
            continue
        use_cron = bool(cron_expr)
        if use_cron and not _app()._cron_expr_valid(cron_expr):
            _app()._set_huangguo_ai_huanlian_state(enabled=True, last_status="error", last_message=f"Cron 表达式无效: {cron_expr}", next_run_at="Cron 表达式无效")
            _app()._HUANGGUO_AI_HUANLIAN_SCHEDULER_STOP_EVENT.wait(5)
            continue
        now = _app().time.time()
        if now < next_run_ts:
            _app()._set_huangguo_ai_huanlian_state(enabled=True, schedule_mode="cron" if use_cron else "interval", next_run_at=_app()._format_scheduler_ts(next_run_ts))
            _app()._HUANGGUO_AI_HUANLIAN_SCHEDULER_STOP_EVENT.wait(min(5, max(1, int(next_run_ts - now))))
            continue
        if not _app()._HUANGGUO_AI_HUANLIAN_RUN_LOCK.acquire(False):
            next_run_ts = now + 30
            continue
        _app()._set_huangguo_ai_huanlian_state(enabled=True, running=True)
        try:
            result = _app()._run_huangguo_ai_huanlian_once(config)
        except Exception as exc:
            result = {"pages": 0, "series": 0, "discovered": 0, "candidates": 0, "downloaded": 0, "skipped": 0, "failed": 1, "message": str(exc)}
            _app()._set_huangguo_progress("huangguo_ai_huanlian", phase="error", last_error=str(exc), current_title="")
            _app()._append_huangguo_short_drama_log("ERROR", "黄果AI换脸定时任务异常", file_path=_app().HUANGGUO_AI_HUANLIAN_LOG_FILE, err=str(exc))
        finally:
            _app()._HUANGGUO_AI_HUANLIAN_RUN_LOCK.release()
        next_run_ts = _app()._next_run_by_cron(cron_expr, _app().time.time()) if use_cron else _app().time.time() + int(cfg.get("interval_minutes") or 360) * 60
        _app()._set_huangguo_ai_huanlian_state(
            enabled=True, running=False, last_run_at=_app()._format_scheduler_ts(_app().time.time()),
            last_status="success" if not result.get("failed") else "warning",
            last_message=result.get("message", ""), last_error="" if not result.get("failed") else result.get("message", ""),
            last_summary=result, schedule_mode="cron" if use_cron else "interval", next_run_at=_app()._format_scheduler_ts(next_run_ts),
        )
    _app()._set_huangguo_ai_huanlian_state(running=False, next_run_at="已停止")


def _huangguo_ai_mogai_scheduler_loop():
    next_run_ts = 0.0
    signature = None
    while not _app()._HUANGGUO_AI_MOGAI_SCHEDULER_STOP_EVENT.is_set():
        config = _app().load_config()
        cfg = _app()._normalize_huangguo_ai_mogai_config(config.get("huangguo_ai_mogai"))
        enabled = bool(cfg.get("enabled"))
        cron_expr = _app()._normalize_cron_expr(cfg.get("cron_expr"))
        sig = (
            enabled, cfg.get("interval_minutes"), cron_expr, cfg.get("category_url"),
            cfg.get("max_pages"), cfg.get("max_series"), cfg.get("max_episodes"),
            cfg.get("incremental_stop_after"),
            cfg.get("save_path"), cfg.get("quality_mode"), cfg.get("retry_count"),
            cfg.get("incremental_only"),
        )
        if sig != signature:
            signature = sig
            next_run_ts = _app().time.time() + 5 if enabled else 0
        if not enabled:
            _app()._set_huangguo_ai_mogai_state(enabled=False, running=False, next_run_at="未启用")
            _app()._HUANGGUO_AI_MOGAI_SCHEDULER_STOP_EVENT.wait(2)
            continue
        use_cron = bool(cron_expr)
        if use_cron and not _app()._cron_expr_valid(cron_expr):
            _app()._set_huangguo_ai_mogai_state(enabled=True, last_status="error", last_message=f"Cron 表达式无效: {cron_expr}", next_run_at="Cron 表达式无效")
            _app()._HUANGGUO_AI_MOGAI_SCHEDULER_STOP_EVENT.wait(5)
            continue
        now = _app().time.time()
        if now < next_run_ts:
            _app()._set_huangguo_ai_mogai_state(enabled=True, schedule_mode="cron" if use_cron else "interval", next_run_at=_app()._format_scheduler_ts(next_run_ts))
            _app()._HUANGGUO_AI_MOGAI_SCHEDULER_STOP_EVENT.wait(min(5, max(1, int(next_run_ts - now))))
            continue
        if not _app()._HUANGGUO_AI_MOGAI_RUN_LOCK.acquire(False):
            next_run_ts = now + 30
            continue
        _app()._set_huangguo_ai_mogai_state(enabled=True, running=True)
        try:
            result = _app()._run_huangguo_ai_mogai_once(config)
        except Exception as exc:
            result = {"pages": 0, "series": 0, "discovered": 0, "candidates": 0, "downloaded": 0, "skipped": 0, "failed": 1, "message": str(exc)}
            _app()._set_huangguo_progress("huangguo_ai_mogai", phase="error", last_error=str(exc), current_title="")
            _app()._append_huangguo_short_drama_log("ERROR", "黄果AI魔改定时任务异常", file_path=_app().HUANGGUO_AI_MOGAI_LOG_FILE, err=str(exc))
        finally:
            _app()._HUANGGUO_AI_MOGAI_RUN_LOCK.release()
        next_run_ts = _app()._next_run_by_cron(cron_expr, _app().time.time()) if use_cron else _app().time.time() + int(cfg.get("interval_minutes") or 360) * 60
        _app()._set_huangguo_ai_mogai_state(
            enabled=True, running=False, last_run_at=_app()._format_scheduler_ts(_app().time.time()),
            last_status="success" if not result.get("failed") else "warning",
            last_message=result.get("message", ""), last_error="" if not result.get("failed") else result.get("message", ""),
            last_summary=result, schedule_mode="cron" if use_cron else "interval", next_run_at=_app()._format_scheduler_ts(next_run_ts),
        )
    _app()._set_huangguo_ai_mogai_state(running=False, next_run_at="已停止")
