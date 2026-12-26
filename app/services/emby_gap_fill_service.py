"""MoviePilot gap search/download & Emby gap-fill orchestration service."""

from __future__ import annotations

import datetime
import os
import re
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed


def _mp_collect_search_torrents(
    app_mod,
    drama_cfg: dict,
    *,
    base_url: str,
    token: str,
    timeout: int,
    search_timeout: int,
    title: str,
    original_title: str,
    year: str,
    season_num: int,
    wanted: set[int],
    tmdb_id: str,
) -> tuple[list, dict | None]:
    accepted_titles = app_mod._moviepilot_acceptable_titles(title, original_title)
    expected_tmdb_id = str(tmdb_id or "").strip()
    if expected_tmdb_id:
        accepted_titles = app_mod._moviepilot_tmdb_enriched_titles(drama_cfg, expected_tmdb_id, accepted_titles)
    expected_year = str(year or "").strip()
    accepted_years = app_mod._moviepilot_tmdb_accepted_years(drama_cfg, expected_tmdb_id)
    title_keyword = str(title or "").strip()
    original_keyword = str(original_title or "").strip()
    season_keyword = f"S{season_num:02d}" if isinstance(season_num, int) else ""

    search_keywords: list[str] = []
    for keyword in (
        f"{original_keyword} {season_keyword}" if original_keyword else "",
        f"{title_keyword} {season_keyword}" if title_keyword else "",
        " ".join(part for part in (title_keyword, expected_year) if part),
        original_keyword,
        title_keyword,
    ):
        keyword = str(keyword or "").strip()
        if keyword and keyword not in search_keywords:
            search_keywords.append(keyword)

    collected: list = []
    collected_keys: set[str] = set()
    rejected_samples: list[str] = []
    last_message = ""
    for keyword in search_keywords:
        try:
            response = app_mod.requests.get(
                f"{base_url}/api/v1/search/title",
                params={"token": token, "keyword": keyword, "page": 0},
                timeout=search_timeout,
            )
            response.raise_for_status()
            candidate_payload = response.json()
        except app_mod.requests.exceptions.ReadTimeout:
            return [], {
                "ok": False,
                "message": f"MoviePilot 搜索超过 {search_timeout} 秒仍未返回，请检查 MP 站点搜索状态",
                "downloaded": 0,
            }
        except Exception as exc:
            return [], {"ok": False, "message": f"MoviePilot 搜索请求失败（{type(exc).__name__}）", "downloaded": 0}
        if not isinstance(candidate_payload, dict) or not bool(candidate_payload.get("success", False)):
            last_message = (
                str(candidate_payload.get("message") or "未搜索到资源")
                if isinstance(candidate_payload, dict)
                else "搜索响应格式异常"
            )
            continue
        torrents, rejected = app_mod._moviepilot_filter_identity(
            candidate_payload.get("data") or [],
            expected_tmdb_id=expected_tmdb_id,
            accepted_titles=accepted_titles,
            expected_year=expected_year,
            accepted_years=accepted_years,
        )
        rejected_samples.extend(rejected)
        for torrent in torrents:
            dedupe_key = "|".join([
                str(torrent.get("enclosure") or "").strip(),
                str(torrent.get("title") or "").strip(),
            ]).strip("|")
            if dedupe_key and dedupe_key in collected_keys:
                continue
            if dedupe_key:
                collected_keys.add(dedupe_key)
            collected.append(torrent)
        if collected:
            if not wanted:
                break
            covered: set[int] = set()
            for collected_torrent in collected:
                coverage, season_pack = app_mod._moviepilot_torrent_episode_coverage(collected_torrent, season_num)
                if season_pack:
                    covered |= wanted
                else:
                    covered |= coverage
            if wanted <= covered:
                break

    if not collected:
        if rejected_samples:
            sample = "、".join(dict.fromkeys(rejected_samples))[:160]
            return [], {
                "ok": False,
                "message": (
                    f"MoviePilot 已阻止错配下载：搜索到的资源识别为「{sample}」，"
                    f"与条目 {title_keyword}（{original_title or title_keyword}）不一致，"
                    "请检查 Emby 刮削或改用 MP 手动搜索"
                ),
                "downloaded": 0,
            }
        return [], {"ok": False, "message": f"MoviePilot {last_message or '未搜索到资源'}", "downloaded": 0}
    return collected, None


def _mp_rank_torrents(
    app_mod,
    drama_cfg: dict,
    gap_cfg: dict,
    torrents: list,
    *,
    season_num: int,
    wanted: set[int],
    expected_tmdb_id: str,
    year: str,
    max_download_size_gb: int,
    max_download_size_bytes: int,
    min_seeders: int,
    prefer_keywords: list[str],
) -> tuple[list, dict | None]:
    ranked = []
    oversized_count = 0
    unknown_pack_size_count = 0
    low_seeders_count = 0
    for torrent in torrents:
        coverage, season_pack = app_mod._moviepilot_torrent_episode_coverage(torrent, season_num)
        covered_wanted = wanted & coverage
        if wanted and not covered_wanted and not season_pack:
            continue
        if not wanted and not coverage and not season_pack:
            continue
        try:
            seeders = int(torrent.get("seeders") or 0)
        except Exception:
            seeders = 0
        try:
            torrent_size = max(0, int(float(torrent.get("size") or 0)))
        except Exception:
            torrent_size = 0

        oversized = torrent_size > max_download_size_bytes
        if oversized and season_pack and wanted and app_mod._moviepilot_pack_file_selection_enabled(gap_cfg):
            episode_count = app_mod._moviepilot_tmdb_season_episode_count(drama_cfg, expected_tmdb_id, season_num)
            if episode_count > len(wanted):
                estimated_bytes = int(torrent_size * len(wanted) / episode_count)
                if estimated_bytes <= max_download_size_bytes:
                    oversized = False
        if oversized:
            oversized_count += 1
            continue
        if season_pack and torrent_size <= 0:
            unknown_pack_size_count += 1
            continue
        torrent_text = " ".join([
            str(torrent.get("title") or ""),
            str(torrent.get("description") or ""),
        ])
        if min_seeders > 0 and seeders < min_seeders:
            low_seeders_count += 1
            continue
        torrent_text_lower = torrent_text.lower()
        prefer_rank = len(prefer_keywords)
        for keyword_index, keyword in enumerate(prefer_keywords):
            if keyword in torrent_text_lower:
                prefer_rank = keyword_index
                break
        year_match = bool(str(year or "").strip() and str(year or "").strip() in torrent_text)
        ranked.append((torrent, coverage, season_pack, len(covered_wanted), seeders, year_match, torrent_size, prefer_rank))

    if not ranked:
        if oversized_count or unknown_pack_size_count or low_seeders_count:
            detail_parts = []
            if oversized_count:
                detail_parts.append(f"{oversized_count} 个资源超过 {max_download_size_gb}GB")
            if unknown_pack_size_count:
                detail_parts.append(f"{unknown_pack_size_count} 个整季包大小未知")
            if low_seeders_count:
                detail_parts.append(f"{low_seeders_count} 个资源做种数低于 {min_seeders}")
            return [], {
                "ok": False,
                "message": f"MoviePilot 已阻止自动下载：{'，'.join(detail_parts)}",
                "downloaded": 0,
            }
        return [], {"ok": False, "message": f"MoviePilot 未找到匹配 S{season_num:02d} 缺集的资源", "downloaded": 0}

    if wanted and not any(row[2] for row in ranked):
        available = set()
        for row in ranked:
            available.update(row[1])
        unavailable = wanted - available
        if unavailable:
            missing_label = "、".join(f"E{number:02d}" for number in sorted(unavailable)[:6])
            return [], {
                "ok": False,
                "message": f"MoviePilot 搜索结果未覆盖全部缺集（未匹配 {missing_label}）",
                "downloaded": 0,
            }
    return ranked, None


def _mp_select_covering_torrents(
    ranked: list,
    wanted: set[int],
    max_download_size_bytes: int,
) -> tuple[list, set[int], dict | None]:
    selected: list = []
    remaining = set(wanted)
    if not wanted:
        selected = [max(ranked, key=lambda row: (1 if row[2] else 0, -row[7], row[4], 1 if row[5] else 0))]
        return selected, remaining, None

    def _target_coverage(row) -> set:
        return set(wanted) if row[2] else (set(row[1]) & wanted)

    def _per_ep_size(row) -> int:
        total_bytes = max(0, int(row[6] or 0))
        cover_len = max(1, len(row[1]) if row[1] else (len(wanted) if row[2] else 1))
        return total_bytes // cover_len

    def _single_quality(row) -> tuple:
        extra_count = len(set(row[1]) - wanted) if not row[2] else 1000000
        return (1 if not row[2] else 0, -extra_count, -row[7], _per_ep_size(row), row[4], 1 if row[5] else 0)

    full_cover_rows = [row for row in ranked if _target_coverage(row) >= wanted]
    if full_cover_rows:
        selected = [max(full_cover_rows, key=_single_quality)]
        remaining.clear()
        return selected, remaining, None

    states = [dict() for _ in range(6)]
    states[0][frozenset()] = []

    def _combo_quality(combo: list) -> tuple:
        extra = sum(len(set(row[1]) - wanted) for row in combo if not row[2])
        prefer_total = sum(row[7] for row in combo)
        size_total = sum(_per_ep_size(row) for row in combo)
        seeders_total = sum(row[4] for row in combo)
        years = sum(1 for row in combo if row[5])
        return (-extra, -prefer_total, size_total, seeders_total, years)

    def _combo_size(combo: list) -> int:
        return sum(max(0, int(row[6] or 0)) for row in combo)

    for row in ranked:
        row_cover = frozenset(_target_coverage(row))
        if not row_cover:
            continue
        for count in range(4, -1, -1):
            for covered, combo in list(states[count].items()):
                combined = frozenset(set(covered) | set(row_cover))
                if combined == covered:
                    continue
                candidate_combo = combo + [row]
                if _combo_size(candidate_combo) > max_download_size_bytes:
                    continue
                existing_combo = states[count + 1].get(combined)
                if existing_combo is None or _combo_quality(candidate_combo) > _combo_quality(existing_combo):
                    states[count + 1][combined] = candidate_combo
        for count in range(1, 6):
            if len(states[count]) > 8000:
                best_states = sorted(
                    states[count].items(),
                    key=lambda item: (len(item[0]), _combo_quality(item[1])),
                    reverse=True,
                )[:8000]
                states[count] = dict(best_states)

    for count in range(2, 6):
        complete_combos = [combo for covered, combo in states[count].items() if set(covered) >= wanted]
        if complete_combos:
            selected = max(complete_combos, key=_combo_quality)
            remaining.clear()
            break

    if not selected:
        return [], remaining, {
            "ok": False,
            "message": "MoviePilot 需要超过 5 个种子才能覆盖全部缺集，已停止自动下载",
            "downloaded": 0,
        }
    return selected, remaining, None


def moviepilot_search_and_download_missing_episodes(
    app_mod,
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
    runtime = app_mod._resolve_moviepilot_sync_runtime(drama_cfg or {})
    if not runtime.get("enabled"):
        return {"ok": False, "message": "MoviePilot 同步未启用", "downloaded": 0}
    base_url = str(runtime.get("base_url") or "").rstrip("/")
    token = str(runtime.get("api_token") or "").strip()
    timeout = int(runtime.get("timeout") or 15)
    search_timeout = max(90, timeout)
    if not base_url or not token:
        return {"ok": False, "message": "MoviePilot 地址或 API Token 未配置", "downloaded": 0}

    season_num = max(1, int(season or 1))
    wanted = set(app_mod._normalize_episode_numbers(missing_episode_numbers or []))
    gap_cfg = app_mod._normalize_emby_gap_fill_config((drama_cfg or {}).get("emby_gap_fill"))
    max_download_size_gb = int(gap_cfg.get("moviepilot_max_torrent_size_gb") or 50)
    max_download_size_bytes = max_download_size_gb * 1024 * 1024 * 1024
    min_seeders = int(gap_cfg.get("moviepilot_min_seeders") or 0)
    prefer_keywords = [
        keyword.strip().lower()
        for keyword in re.split(r"[,，;；\n]+", str(gap_cfg.get("moviepilot_prefer_keywords") or ""))
        if keyword.strip()
    ]
    expected_tmdb_id = str(tmdb_id or "").strip()

    torrents, err_result = _mp_collect_search_torrents(
        app_mod,
        drama_cfg,
        base_url=base_url,
        token=token,
        timeout=timeout,
        search_timeout=search_timeout,
        title=title,
        original_title=original_title,
        year=year,
        season_num=season_num,
        wanted=wanted,
        tmdb_id=expected_tmdb_id,
    )
    if err_result is not None:
        return err_result
    if not torrents:
        return {"ok": False, "message": "MoviePilot 未搜索到资源", "downloaded": 0}

    excluded_tokens = {
        str(tok or "").strip()
        for tok in (exclude_torrents or [])
        if str(tok or "").strip()
    }
    if excluded_tokens:
        kept_torrents = []
        for torrent in torrents:
            candidates = {
                str(torrent.get("enclosure") or "").strip(),
                str(torrent.get("title") or "").strip(),
            }
            if candidates & excluded_tokens:
                continue
            kept_torrents.append(torrent)
        if not kept_torrents:
            return {
                "ok": False,
                "message": "MoviePilot 剩余候选均已换种尝试过，没有可再选的资源",
                "downloaded": 0,
            }
        torrents = kept_torrents

    ranked, rank_err = _mp_rank_torrents(
        app_mod,
        drama_cfg,
        gap_cfg,
        torrents,
        season_num=season_num,
        wanted=wanted,
        expected_tmdb_id=expected_tmdb_id,
        year=year,
        max_download_size_gb=max_download_size_gb,
        max_download_size_bytes=max_download_size_bytes,
        min_seeders=min_seeders,
        prefer_keywords=prefer_keywords,
    )
    if rank_err is not None:
        return rank_err

    selected, remaining, select_err = _mp_select_covering_torrents(ranked, wanted, max_download_size_bytes)
    if select_err is not None:
        return select_err

    downloaded = 0
    failures = []
    picked_labels = []
    picked_torrents = []
    configured_downloader = str(downloader or "").strip()
    mp_save_path = str(gap_cfg.get("moviepilot_save_path") or "").strip()
    for torrent, _coverage, _season_pack, _hit_count, seeders, _year_match, _torrent_size, _prefer_rank in selected:
        try:
            torrent_payload = dict(torrent)
            if configured_downloader == app_mod.MOVIEPILOT_DOWNLOADER_DEFAULT:
                torrent_payload.pop("site_downloader", None)
            torrent_tmdb_id = torrent_payload.pop("tmdbid", None)
            request_payload = {"torrent_in": torrent_payload}
            if torrent_tmdb_id:
                request_payload["tmdbid"] = torrent_tmdb_id
            if configured_downloader and configured_downloader != app_mod.MOVIEPILOT_DOWNLOADER_DEFAULT:
                request_payload["downloader"] = configured_downloader
            if mp_save_path:
                request_payload["save_path"] = mp_save_path
            download_response = app_mod.requests.post(
                f"{base_url}/api/v1/download/add",
                params={"token": token},
                json=request_payload,
                timeout=timeout,
            )
            try:
                download_payload = download_response.json()
            except Exception:
                download_payload = None
            if download_response.status_code >= 400:
                detail = download_payload.get("detail") if isinstance(download_payload, dict) else None
                if isinstance(detail, list):
                    detail_parts = []
                    for validation_item in detail[:3]:
                        if not isinstance(validation_item, dict):
                            continue
                        location = ".".join(str(part) for part in (validation_item.get("loc") or []) if str(part))
                        reason = str(validation_item.get("msg") or "参数无效")
                        detail_parts.append(f"{location}: {reason}" if location else reason)
                    detail_text = "；".join(detail_parts)
                else:
                    detail_text = str(detail or "").strip()
                failures.append(
                    f"HTTP {download_response.status_code}" + (f" {detail_text}" if detail_text else "")
                )
            elif isinstance(download_payload, dict) and bool(download_payload.get("success", False)):
                downloaded += 1
                picked_labels.append(f"{str(torrent.get('title') or '')[:40]}（做种 {seeders}）")
                picked_torrents.append({
                    "title": str(torrent.get("title") or ""),
                    "enclosure": str(torrent.get("enclosure") or ""),
                    "seeders": int(seeders or 0),
                })
            else:
                failures.append(str((download_payload or {}).get("message") or "任务添加失败"))
        except Exception as exc:
            failures.append(f"请求异常（{type(exc).__name__}）")

    if downloaded <= 0:
        detail = failures[0] if failures else "任务添加失败"
        return {"ok": False, "message": f"MoviePilot 下载失败：{detail}", "downloaded": 0}

    app_mod._moviepilot_maybe_start_pack_file_selection(
        gap_cfg,
        base_url,
        token,
        downloader=downloader,
        selected=selected,
        wanted=wanted,
        season_num=season_num,
    )
    if failures:
        return {
            "ok": False,
            "message": f"MoviePilot 仅成功添加 {downloaded}/{len(selected)} 个任务，缺集未完整覆盖，稍后可重试",
            "downloaded": downloaded,
            "picked": picked_torrents,
        }
    message = f"MoviePilot 已添加 {downloaded} 个下载任务"
    if picked_labels:
        message += f"：{'；'.join(picked_labels[:3])}"
    if remaining:
        message += f"，仍未匹配 E{min(remaining):02d} 等 {len(remaining)} 集"
    return {
        "ok": True,
        "message": message,
        "downloaded": downloaded,
        "remaining": sorted(remaining),
        "picked": picked_torrents,
    }


def _short_progress_title(raw_title: str, *, max_len: int = 18) -> str:
    text = str(raw_title or "").strip()
    if not text:
        return ""
    if len(text) <= max_len:
        return text
    return text[: max(1, max_len - 1)] + "…"


def _fetch_and_index_emby_episodes(
    app_mod,
    *,
    base_url: str,
    api_key: str,
    user_id: str,
    valid_series: list,
    series_item_map: dict,
    emby_path_prefixes: list,
    series_workers: int,
    now_str: str,
    publish_running,
) -> tuple[dict, dict, list, bool, bool, str]:
    total_series = len(valid_series)
    fetch_results: dict = {}
    filtered_out_results: dict = {}
    bulk_episode_index_used = False
    bulk_missing_used = False
    bulk_missing_error = ""
    if not valid_series:
        return fetch_results, filtered_out_results, valid_series, bulk_episode_index_used, bulk_missing_used, bulk_missing_error

    def _publish_bulk_missing_progress(meta: dict) -> None:
        app_mod._emby_gap_fill_pause_checkpoint("批量读取 Episode 索引")
        try:
            pages = int((meta or {}).get("pages") or 0)
        except Exception:
            pages = 0
        try:
            collected = int((meta or {}).get("collected") or 0)
        except Exception:
            collected = 0
        parent_label = str((meta or {}).get("parent_label") or "全部库").strip() or "全部库"
        publish_running(
            f"后台执行中：读取 Episode 索引（{parent_label} 第 {max(1, pages)} 页，累计 {collected} 集）...",
            scanned=0,
            missing=0,
            pending=0,
            submitted=0,
        )

    def _fetch_missing_with_pause(series_id: str):
        app_mod._emby_gap_fill_pause_checkpoint("逐剧读取缺失信息")
        items, err = app_mod._emby_fetch_missing_episode_items(base_url, api_key, user_id, series_id)
        return app_mod._emby_filter_items_by_path_prefixes(items, emby_path_prefixes), err

    publish_running(
        f"后台执行中：正在读取 {total_series} 部剧集的 Episode 索引...",
        scanned=0,
        missing=0,
        pending=0,
        submitted=0,
    )
    bulk_results, bulk_err = app_mod._emby_fetch_episode_index_bulk(
        base_url=base_url,
        api_key=api_key,
        user_id=user_id,
        library_ids=[],
        progress_cb=_publish_bulk_missing_progress,
    )
    if bulk_err:
        bulk_missing_error = bulk_err
        app_mod._append_emby_gap_fill_log([
            f"[{now_str}] [WARN] Episode 索引读取失败，回退逐剧查漏: {bulk_err}"
        ])
    else:
        valid_sid_set = {sid for sid, _title, _production_year in valid_series}
        bulk_episode_index_used = True
        bulk_missing_used = True
        indexed_episode_count = 0
        raw_actual_counts: dict = {}
        for sid, _title, _production_year in valid_series:
            raw_items = bulk_results.get(sid) if isinstance(bulk_results, dict) else None
            if not isinstance(raw_items, list):
                raw_items = []
            raw_actual_counts[sid] = sum(
                1
                for episode in raw_items
                if isinstance(episode, dict)
                and not bool(episode.get("IsMissing"))
                and str(episode.get("LocationType") or "").strip().lower() != "virtual"
            )
            if emby_path_prefixes:
                kept_items = []
                dropped_items = []
                for ep in raw_items:
                    if app_mod._emby_episode_path_allowed(ep, emby_path_prefixes):
                        kept_items.append(ep)
                    else:
                        dropped_items.append(ep)
            else:
                kept_items = list(raw_items)
                dropped_items = []
            fetch_results[sid] = (kept_items, "")
            filtered_out_results[sid] = dropped_items
            indexed_episode_count += len(kept_items)

        merged_series_repairs = []
        for sid, title, _production_year in valid_series:
            series_meta = series_item_map.get(sid) if isinstance(series_item_map.get(sid), dict) else {}
            try:
                expected_episode_count = max(0, int(series_meta.get("RecursiveItemCount") or 0))
            except Exception:
                expected_episode_count = 0
            raw_actual_count = raw_actual_counts.get(sid, 0)
            if expected_episode_count > raw_actual_count:
                merged_series_repairs.append((sid, title, expected_episode_count, raw_actual_count))

        if merged_series_repairs:
            app_mod._append_emby_gap_fill_log([
                f"[{now_str}] [INFO] 检测到 Emby 跨路径合并剧 {len(merged_series_repairs)} 部，按 Series 补全 Episode 索引"
            ])
            with ThreadPoolExecutor(max_workers=min(series_workers, len(merged_series_repairs))) as executor:
                repair_futures = {
                    executor.submit(
                        app_mod._emby_fetch_episode_items,
                        base_url,
                        api_key,
                        user_id,
                        sid,
                    ): (sid, title, expected_count, indexed_count)
                    for sid, title, expected_count, indexed_count in merged_series_repairs
                }
                for future in as_completed(repair_futures):
                    sid, title, expected_count, indexed_count = repair_futures[future]
                    try:
                        repaired_items, repair_err = future.result()
                    except Exception as exc:
                        repaired_items, repair_err = [], f"{type(exc).__name__}: {exc}"
                    if isinstance(repaired_items, list) and len(repaired_items) >= raw_actual_counts.get(sid, 0):
                        prev_kept_count = len((fetch_results.get(sid) or ([], ""))[0] or [])
                        if emby_path_prefixes:
                            repaired_kept = []
                            repaired_dropped = []
                            for ep in repaired_items:
                                if app_mod._emby_episode_path_allowed(ep, emby_path_prefixes):
                                    repaired_kept.append(ep)
                                else:
                                    repaired_dropped.append(ep)
                        else:
                            repaired_kept = list(repaired_items)
                            repaired_dropped = []
                        fetch_results[sid] = (repaired_kept, repair_err or "")
                        filtered_out_results[sid] = repaired_dropped
                        indexed_episode_count += len(repaired_kept) - prev_kept_count
                    if repair_err:
                        app_mod._append_emby_gap_fill_log([
                            f"[{now_str}] [WARN] 合并剧索引补全异常 title={title} expected={expected_count} indexed={indexed_count} err={repair_err}"
                        ])

        orphan_count = sum(
            len(items)
            for sid, items in (bulk_results.items() if isinstance(bulk_results, dict) else [])
            if sid not in valid_sid_set and isinstance(items, list)
        )
        app_mod._append_emby_gap_fill_log([
            f"[{now_str}] [INFO] Episode 索引完成 series={total_series} episodes={indexed_episode_count} orphan_items={orphan_count}"
        ])
        logical_series: dict = {}
        for sid, title, production_year in valid_series:
            series_meta = series_item_map.get(sid) if isinstance(series_item_map.get(sid), dict) else {}
            series_tmdb = app_mod._extract_emby_tmdb_id(series_meta)
            if series_tmdb:
                logical_key = f"tmdb:{series_tmdb}"
            else:
                logical_key = app_mod._normalize_title_for_match(title) or str(title or "").strip().casefold() or sid
            entry = logical_series.setdefault(
                logical_key,
                {
                    "sid": sid,
                    "title": title,
                    "year": production_year,
                    "items": [],
                    "filtered_out_items": [],
                    "best_kept_count": -1,
                },
            )
            kept_for_sid = fetch_results.get(sid, ([], ""))[0] or []
            dropped_for_sid = filtered_out_results.get(sid) or []
            if len(kept_for_sid) > entry["best_kept_count"]:
                entry["sid"] = sid
                entry["best_kept_count"] = len(kept_for_sid)
            entry["items"].extend(kept_for_sid)
            entry["filtered_out_items"].extend(dropped_for_sid)
            if not entry.get("year") and production_year:
                entry["year"] = production_year
        valid_series = [(entry["sid"], entry["title"], entry["year"]) for entry in logical_series.values()]
        fetch_results = {entry["sid"]: (entry["items"], "") for entry in logical_series.values()}
        filtered_out_results = {entry["sid"]: entry["filtered_out_items"] for entry in logical_series.values()}
        if emby_path_prefixes:
            # 配置路径白名单时，跳过在目标网盘 0 集的纯他盘/空壳剧集，
            # 避免把其他网盘的老剧全部误判为“整部缺集/整季缺失”。
            before_prefix_series = len(valid_series)
            kept_series = []
            for sid, title, production_year in valid_series:
                if (fetch_results.get(sid) or ([], ""))[0]:
                    kept_series.append((sid, title, production_year))
                else:
                    fetch_results.pop(sid, None)
                    filtered_out_results.pop(sid, None)
            skipped_other_disk_series = before_prefix_series - len(kept_series)
            valid_series = kept_series
            if skipped_other_disk_series > 0:
                app_mod._append_emby_gap_fill_log([
                    f"[{now_str}] [INFO] 路径白名单已跳过非目标网盘剧集 skipped={skipped_other_disk_series} remaining={len(valid_series)}"
                ])
        publish_running(
            f"后台执行中：Episode 索引完成，共 {indexed_episode_count} 集，合并为 {len(valid_series)} 部剧后开始汇总...",
            scanned=total_series,
            missing=0,
            pending=0,
            submitted=0,
        )

    if not bulk_missing_used and (total_series <= 1 or series_workers <= 1):
        completed_fetch = 0
        for sid, title, _production_year in valid_series:
            app_mod._emby_gap_fill_pause_checkpoint(f"读取 {title} 的缺失信息")
            missing_items, missing_err = app_mod._emby_fetch_missing_episode_items(base_url, api_key, user_id, sid)
            if emby_path_prefixes and missing_items:
                missing_items, _ = app_mod._emby_filter_items_by_path_prefixes(missing_items, emby_path_prefixes)
            fetch_results[sid] = (missing_items, missing_err)
            completed_fetch += 1
            if completed_fetch == 1 or completed_fetch % 20 == 0 or completed_fetch == total_series:
                publish_running(
                    f"后台执行中：查漏请求 {completed_fetch}/{total_series}...",
                    scanned=completed_fetch,
                    missing=0,
                    pending=0,
                    submitted=0,
                )
    elif not bulk_missing_used:
        publish_running(
            f"后台执行中：正在并发查漏 {total_series} 部剧集（并发 {series_workers}）...",
            scanned=0,
            missing=0,
            pending=0,
            submitted=0,
        )
        with ThreadPoolExecutor(max_workers=series_workers) as executor:
            future_map = {
                executor.submit(_fetch_missing_with_pause, sid): (sid, title)
                for sid, title, _production_year in valid_series
            }
            completed_fetch = 0
            for future in as_completed(future_map):
                sid, _title = future_map[future]
                try:
                    missing_items, missing_err = future.result()
                except Exception as exc:
                    missing_items, missing_err = [], f"{type(exc).__name__}: {exc}"
                fetch_results[sid] = (missing_items, missing_err)
                completed_fetch += 1
                if completed_fetch == 1 or completed_fetch % 20 == 0 or completed_fetch == total_series:
                    publish_running(
                        f"后台执行中：查漏请求 {completed_fetch}/{total_series}（并发 {series_workers}）...",
                        scanned=completed_fetch,
                        missing=0,
                        pending=0,
                        submitted=0,
                    )

    return fetch_results, filtered_out_results, valid_series, bulk_episode_index_used, bulk_missing_used, bulk_missing_error


def _validate_series_gaps_with_tmdb(
    app_mod,
    *,
    sid: str,
    title: str,
    base_url: str,
    api_key: str,
    user_id: str,
    emby_path_prefixes: list,
    tmdb_api_key: str,
    tmdb_language: str,
    tmdb_id: str,
    tmdb_progress_prefix: str,
    only_aired: bool,
    tmdb_validation_candidate_counts: dict,
    missing_seasons: dict,
    missing_episode_numbers_by_season: dict,
    now_str: str,
    publish_summary_progress,
    prefetched_present_items: list | None = None,
) -> tuple[dict, dict, int]:
    publish_summary_progress(title, tmdb_detail=f"{tmdb_progress_prefix}，准备校验")
    tv_detail = app_mod._tmdb_fetch_tv_detail(tmdb_api_key, tmdb_id, language=tmdb_language)
    if not isinstance(tv_detail, dict):
        app_mod._append_emby_gap_fill_log([
            f"[{now_str}] [WARN] TMDB 校验失败 series={title}({sid}) tmdb_id={tmdb_id} err=tv_detail_unavailable"
        ])
        return missing_seasons, missing_episode_numbers_by_season, 0

    if prefetched_present_items is not None:
        # 批量 Episode 索引路径已拿到该剧完整（已按白名单过滤）的在库分集，
        # 不再逐剧重复请求 Emby。
        present_items, present_err = list(prefetched_present_items), ""
    else:
        present_items, present_err = app_mod._emby_fetch_episode_items(
            base_url=base_url,
            api_key=api_key,
            user_id=user_id,
            series_id=sid,
            is_missing=None,
        )
        present_items = app_mod._emby_filter_items_by_path_prefixes(present_items, emby_path_prefixes)
    if present_err:
        app_mod._append_emby_gap_fill_log([
            f"[{now_str}] [WARN] TMDB 校验失败 series={title}({sid}) tmdb_id={tmdb_id} err=emby_present_unavailable:{present_err}"
        ])
        return missing_seasons, missing_episode_numbers_by_season, 0

    try:
        tmdb_total_seasons = int(tv_detail.get("number_of_seasons") or 0)
    except Exception:
        tmdb_total_seasons = 0
    present_counts = app_mod._count_emby_present_episodes_by_season(present_items, only_aired=False)
    present_episode_numbers = app_mod._count_emby_present_episode_numbers_by_season(present_items, only_aired=False)

    tmdb_candidate_seasons = set()
    for season in list((tmdb_validation_candidate_counts or {}).keys()) + list((missing_seasons or {}).keys()):
        season_num = app_mod._coerce_season_int(season)
        if season_num and season_num <= 99:
            tmdb_candidate_seasons.add(season_num)

    validated_missing: dict = {}
    validated_missing_numbers: dict = {}
    conflict_items = []
    tmdb_sorted_seasons = sorted(tmdb_candidate_seasons)
    tmdb_season_total = len(tmdb_sorted_seasons)
    for season_idx, season_num in enumerate(tmdb_sorted_seasons, start=1):
        app_mod._emby_gap_fill_pause_checkpoint(f"校验 {title} S{season_num:02d}")
        if season_num <= 0:
            continue
        publish_summary_progress(title, tmdb_detail=f"{tmdb_progress_prefix}，第 {season_idx}/{tmdb_season_total} 季")
        miss_count = max(0, int((missing_seasons or {}).get(season_num, 0) or 0))
        if tmdb_total_seasons > 0 and season_num > tmdb_total_seasons:
            if miss_count > 0:
                conflict_items.append((season_num, "season_out_of_range", 0, int(present_counts.get(season_num, 0) or 0)))
            continue
        season_detail = app_mod._tmdb_fetch_tv_season_detail(
            tmdb_api_key,
            tmdb_id,
            season_num,
            language=tmdb_language,
        )
        if not isinstance(season_detail, dict):
            if miss_count > 0:
                validated_missing[season_num] = miss_count
                existing_numbers = app_mod._normalize_episode_numbers(missing_episode_numbers_by_season.get(season_num) or [])
                if existing_numbers:
                    validated_missing_numbers[season_num] = existing_numbers
            continue
        expected_count = app_mod._tmdb_expected_episode_count_for_season(season_detail, only_aired=only_aired)
        if expected_count is None:
            if miss_count > 0:
                validated_missing[season_num] = miss_count
                existing_numbers = app_mod._normalize_episode_numbers(missing_episode_numbers_by_season.get(season_num) or [])
                if existing_numbers:
                    validated_missing_numbers[season_num] = existing_numbers
            continue
        present_count = int(present_counts.get(season_num, 0) or 0)
        expected_numbers = app_mod._tmdb_expected_episode_numbers_for_season(season_detail, only_aired=only_aired)
        tmdb_missing_numbers = []
        if expected_numbers is not None:
            present_numbers = set(app_mod._normalize_episode_numbers(present_episode_numbers.get(season_num) or []))
            tmdb_missing_numbers = [
                ep for ep in app_mod._normalize_episode_numbers(expected_numbers)
                if ep not in present_numbers
            ]
            tmdb_gap = len(tmdb_missing_numbers)
        else:
            tmdb_gap = max(0, int(expected_count) - present_count)
        if tmdb_gap > 0:
            validated_missing[season_num] = tmdb_gap if only_aired else max(miss_count, tmdb_gap)
            if tmdb_missing_numbers:
                validated_missing_numbers[season_num] = app_mod._normalize_episode_numbers(tmdb_missing_numbers)
        elif miss_count > 0:
            conflict_items.append((season_num, "no_gap_by_tmdb", int(expected_count), present_count))

    if conflict_items:
        for season_num, reason, expected_count, present_count in conflict_items[:6]:
            app_mod._append_emby_gap_fill_log([
                f"[{now_str}] [INFO] TMDB 校验冲突跳过 series={title}({sid}) season=S{season_num:02d} reason={reason} expected={expected_count} present={present_count}"
            ])
    return validated_missing, validated_missing_numbers, len(conflict_items)


def _submit_gap_fill_candidates(
    app_mod,
    *,
    config: dict,
    drama_cfg: dict,
    emby_cfg: dict,
    runtime: dict,
    candidates: list,
    requested_map: dict,
    wants_moviepilot_provider: bool,
    effective_resource_provider: str,
    trigger_label: str,
    now_ts: float,
    now_str: str,
    scanned_count: int,
    missing_count: int,
    publish_running,
) -> tuple[list, int]:
    submit_errors = 0
    submitted: list = []
    submit_target_count = min(len(candidates), 1) if wants_moviepilot_provider else len(candidates)
    publish_running(
        f"后台执行中：查漏完成，准备提交 {submit_target_count} 条补缺任务...",
        scanned=scanned_count,
        missing=missing_count,
        pending=len(candidates),
        submitted=0,
    )
    for item in candidates[:submit_target_count]:
        app_mod._emby_gap_fill_pause_checkpoint("提交补缺任务")
        season = int(item.get("season") or 0)
        if season <= 0:
            continue
        season_label = f"S{season:02d}"
        title = str(item.get("title") or "").strip()
        year = str(item.get("year") or "").strip()
        query = app_mod._build_emby_gap_self_service_queries(title, year)
        missing_episode_numbers = app_mod._normalize_episode_numbers(item.get("missing_episode_numbers") or [])
        missing_episode_label = app_mod._format_emby_missing_episode_detail(
            missing_episode_numbers,
            int(item.get("missing_episodes") or 0),
        )
        missing_note = f"缺失 {int(item.get('missing_episodes') or 0)} 集"
        if missing_episode_label:
            missing_note += f"：{missing_episode_label}"

        if wants_moviepilot_provider:
            series_identity = app_mod._emby_fetch_series_identity(
                emby_cfg.get("base_url"),
                emby_cfg.get("api_key"),
                str(item.get("series_id") or "").strip(),
            )
            mp_result = app_mod._moviepilot_search_and_download_missing_episodes(
                drama_cfg,
                title=title,
                year=year,
                season=season,
                missing_episode_numbers=missing_episode_numbers,
                tmdb_id=series_identity.get("tmdb_id") or "",
                original_title=series_identity.get("original_title") or "",
                downloader=emby_cfg.get("moviepilot_downloader") or "",
            )
            if not mp_result.get("ok"):
                submit_errors += 1
                app_mod._append_emby_gap_fill_log([
                    f"[{now_str}] [ERROR] MoviePilot 补缺失败 title={title} season={season_label} err={mp_result.get('message') or '未知错误'}"
                ])
                continue
            app_mod._track_moviepilot_gap_download(
                str(item.get("series_id") or "").strip(),
                season,
                title=title,
                year=year,
                missing_episode_numbers=missing_episode_numbers,
                tmdb_id=series_identity.get("tmdb_id") or "",
                original_title=series_identity.get("original_title") or "",
                picked=mp_result.get("picked") or [],
            )
            key = app_mod._build_emby_gap_key(item.get("series_id") or "", season)
            requested_map[key] = now_ts
            submitted.append({
                "series_id": str(item.get("series_id") or "").strip(),
                "title": title,
                "season": int(season),
                "season_label": season_label,
                "missing_episodes": int(item.get("missing_episodes") or 0),
                "missing_episode_numbers": missing_episode_numbers,
                "missing_episode_label": missing_episode_label,
                "moviepilot_downloaded": int(mp_result.get("downloaded") or 0),
            })
            publish_running(
                f"后台执行中：MoviePilot 已提交补缺 {len(submitted)}/{submit_target_count}。",
                scanned=scanned_count,
                missing=missing_count,
                pending=len(candidates),
                submitted=len(submitted),
            )
            continue

        request_id = uuid.uuid4().hex
        batch_tmdb_id = app_mod._emby_fetch_series_tmdb_id(
            emby_cfg.get("base_url"), emby_cfg.get("api_key"), str(item.get("series_id") or "").strip()
        )
        payload = {
            "query": query,
            "title": title,
            "targets": runtime.get("targets") or [],
            "notify_targets": runtime.get("effective_targets") or [],
            "max_results": runtime.get("max_results", 5),
            "base_url": runtime.get("base_url") or "https://re0.me",
            "type": "电视剧",
            "year": year,
            "note": f"Emby 自动补缺 {season_label}（{missing_note}）",
            "missing_episodes": int(item.get("missing_episodes") or 0),
            "missing_episode_numbers": missing_episode_numbers,
            "missing_episode_label": missing_episode_label,
            "hdhive_url": "",
            "tmdb_api_key": runtime.get("tmdb_api_key") or "",
            "tmdb_id": batch_tmdb_id,
            "use_open_api": bool(runtime.get("use_open_api")),
            "resource_provider": effective_resource_provider,
            "hdhive_open_api_key": runtime.get("hdhive_api_key") or "",
            "hdhive_open_api_access_token": runtime.get("hdhive_open_api_access_token") or "",
            "hdhive_open_api_refresh_token": runtime.get("hdhive_open_api_refresh_token") or "",
            "hdhive_open_api_relay_enabled": bool(runtime.get("hdhive_open_api_relay_enabled")),
            "hdhive_open_api_relay_base_url": runtime.get("hdhive_open_api_relay_base_url") or "",
            "hdhive_open_api_relay_token": runtime.get("hdhive_open_api_relay_token") or "",
            "open_api_direct_unlock": bool(runtime.get("allow_open_api_direct")),
            "unlock_threshold": 0,
            "storage_mode": runtime.get("storage_mode") or "any",
            "dolby_preference": "any",
            "season": season_label,
            "resolution": "",
            "advanced_mode": False,
            "allow_interactive_fallback": True,
            "request_id": request_id,
        }
        payload.update(app_mod._build_115_transfer_payload(config))
        processing_detail = app_mod._build_self_service_detail([
            f"片名: {title}",
            f"季: {season_label}",
            f"来源: Emby 自动补缺（{trigger_label}）",
            f"缺失集数: {int(item.get('missing_episodes') or 0)}",
            f"具体缺集: {missing_episode_label}" if missing_episode_label else "",
        ])
        app_mod._set_self_service_result(request_id, "processing", "Emby 自动补缺已提交，正在解析资源。", processing_detail)
        try:
            app_mod._run_self_service_request(payload)
        except Exception as exc:
            submit_errors += 1
            app_mod._append_emby_gap_fill_log([
                f"[{now_str}] [ERROR] 提交补缺失败 title={title} season={season_label} err={type(exc).__name__}: {exc}"
            ])
            continue

        key = app_mod._build_emby_gap_key(item.get("series_id") or "", season)
        requested_map[key] = now_ts
        submitted.append({
            "series_id": str(item.get("series_id") or "").strip(),
            "title": title,
            "season": int(season),
            "season_label": season_label,
            "missing_episodes": int(item.get("missing_episodes") or 0),
            "missing_episode_numbers": missing_episode_numbers,
            "missing_episode_label": missing_episode_label,
        })
        publish_running(
            f"后台执行中：已提交补缺 {len(submitted)}/{submit_target_count}。",
            scanned=scanned_count,
            missing=missing_count,
            pending=len(candidates),
            submitted=len(submitted),
        )
    return submitted, submit_errors


def _tmdb_cache_has(app_mod, key) -> bool:
    cached = app_mod._cache_get(
        app_mod._TMDB_TV_DETAIL_CACHE,
        app_mod._TMDB_TV_DETAIL_CACHE_LOCK,
        key,
        app_mod.TMDB_TV_DETAIL_CACHE_TTL_SECONDS,
    )
    return isinstance(cached, dict)


def _prefetch_emby_gap_fill_tmdb_details(
    app_mod,
    *,
    emby_cfg: dict,
    tmdb_id_by_series: dict,
    tmdb_api_key: str,
    tmdb_language: str,
    total_series: int,
    now_str: str,
    publish_running,
) -> None:
    try:
        tmdb_prefetch_workers = max(0, min(int(emby_cfg.get("tmdb_prefetch_workers", 8) or 0), 20))
    except Exception:
        tmdb_prefetch_workers = 8
    prefetch_targets = sorted({str(tid).strip() for tid in tmdb_id_by_series.values() if str(tid or "").strip()})
    if tmdb_prefetch_workers <= 0 or not prefetch_targets:
        return
    try:
        app_mod._load_tmdb_tv_detail_disk_cache()
    except Exception:
        pass
    uncached_targets = [
        tid for tid in prefetch_targets
        if not _tmdb_cache_has(app_mod, ("tv", str(tid), tmdb_language))
    ]
    if not uncached_targets:
        app_mod._append_emby_gap_fill_log([
            f"[{now_str}] [INFO] TMDB 详情全部命中缓存 count={len(prefetch_targets)}"
        ])
        return
    workers = min(tmdb_prefetch_workers, len(uncached_targets))
    publish_running(
        f"后台执行中：并发预热 TMDB 详情 {len(uncached_targets)} 部（命中缓存 {len(prefetch_targets) - len(uncached_targets)}，并发 {workers}）...",
        scanned=total_series,
    )
    prefetch_done = 0

    def _prefetch_tmdb_detail(tid: str) -> None:
        app_mod._emby_gap_fill_pause_checkpoint("并发预热 TMDB 详情")
        app_mod._tmdb_fetch_tv_detail(tmdb_api_key, tid, language=tmdb_language)

    try:
        with ThreadPoolExecutor(max_workers=workers) as executor:
            future_map = {executor.submit(_prefetch_tmdb_detail, tid): tid for tid in uncached_targets}
            for future in as_completed(future_map):
                try:
                    future.result()
                except Exception:
                    pass
                prefetch_done += 1
                if prefetch_done == 1 or prefetch_done % 40 == 0 or prefetch_done == len(uncached_targets):
                    publish_running(
                        f"后台执行中：并发预热 TMDB 详情 {prefetch_done}/{len(uncached_targets)}（并发 {workers}）...",
                        scanned=total_series,
                    )
    finally:
        try:
            app_mod._save_tmdb_tv_detail_disk_cache(force=True)
        except Exception:
            pass
    app_mod._append_emby_gap_fill_log([
        f"[{now_str}] [INFO] TMDB 详情并发预热完成 count={len(uncached_targets)} cached={len(prefetch_targets) - len(uncached_targets)} workers={workers}"
    ])


def _prefetch_emby_gap_fill_tmdb_seasons(
    app_mod,
    *,
    emby_cfg: dict,
    valid_series: list,
    fetch_results: dict,
    filtered_out_results: dict,
    tmdb_id_by_series: dict,
    tmdb_api_key: str,
    tmdb_language: str,
    only_aired: bool,
    whole_season_detect_enabled: bool,
    tmdb_validation_enabled: bool,
    bulk_episode_index_used: bool,
    total_series: int,
    now_str: str,
    publish_running,
) -> None:
    """在逐条汇总前并发预热将要用到的 TMDB 季详情，避免汇总循环串行打 TMDB。"""
    try:
        workers_cap = max(0, min(int(emby_cfg.get("tmdb_prefetch_workers", 8) or 0), 20))
    except Exception:
        workers_cap = 8
    if workers_cap <= 0 or not tmdb_api_key:
        return
    today = datetime.datetime.now(datetime.timezone.utc).date()
    wanted = set()
    for sid, _title, _year in valid_series:
        tid = str(tmdb_id_by_series.get(sid) or "").strip()
        if not tid:
            continue
        tv_detail = app_mod._cache_get(
            app_mod._TMDB_TV_DETAIL_CACHE,
            app_mod._TMDB_TV_DETAIL_CACHE_LOCK,
            ("tv", tid, tmdb_language),
            app_mod.TMDB_TV_DETAIL_CACHE_TTL_SECONDS,
        )
        if not isinstance(tv_detail, dict):
            continue
        items = (fetch_results.get(sid) or ([], ""))[0] or []
        dropped = filtered_out_results.get(sid) or []
        try:
            tmdb_total_seasons = int(tv_detail.get("number_of_seasons") or 0)
        except Exception:
            tmdb_total_seasons = 0
        season_cap = tmdb_total_seasons if tmdb_total_seasons > 0 else 99
        if whole_season_detect_enabled and bulk_episode_index_used:
            present_seasons = set()
            for item in items:
                if not isinstance(item, dict):
                    continue
                sn = app_mod._coerce_season_int(item.get("ParentIndexNumber"))
                if sn and 0 < sn <= 99:
                    present_seasons.add(sn)
            for season_entry in tv_detail.get("seasons") or []:
                if not isinstance(season_entry, dict):
                    continue
                sn = app_mod._coerce_season_int(season_entry.get("season_number"))
                if not sn or sn <= 0 or sn > 99 or sn in present_seasons:
                    continue
                try:
                    if int(season_entry.get("episode_count") or 0) <= 0:
                        continue
                except Exception:
                    continue
                season_air = app_mod._parse_tmdb_date(season_entry.get("air_date") or "")
                if season_air is None or season_air > today:
                    continue
                wanted.add((tid, sn))
        if tmdb_validation_enabled and (items or dropped):
            candidate_seasons = set()
            try:
                candidate_seasons.update(app_mod._extract_emby_missing_seasons(items, only_aired=False).keys())
                if bulk_episode_index_used:
                    candidate_seasons.update(
                        app_mod._extract_emby_missing_episode_numbers_from_index(items, only_aired=only_aired).keys()
                    )
                if dropped:
                    other = app_mod._count_emby_present_episode_numbers_by_season(dropped, only_aired=only_aired)
                    kept = app_mod._count_emby_present_episode_numbers_by_season(items, only_aired=False)
                    for sn, nums in other.items():
                        if set(nums) - set(kept.get(sn) or []):
                            candidate_seasons.add(sn)
            except Exception:
                pass
            for sn in candidate_seasons:
                sn_int = app_mod._coerce_season_int(sn)
                if sn_int and 0 < sn_int <= min(99, season_cap):
                    wanted.add((tid, sn_int))
    uncached = sorted(
        (tid, sn) for tid, sn in wanted
        if not _tmdb_cache_has(app_mod, ("tv-season", tid, str(sn), tmdb_language))
    )
    if not uncached:
        if wanted:
            app_mod._append_emby_gap_fill_log([
                f"[{now_str}] [INFO] TMDB 季详情全部命中缓存 count={len(wanted)}"
            ])
        return
    workers = min(workers_cap, len(uncached))
    done = 0
    publish_running(
        f"后台执行中：并发预热 TMDB 季详情 0/{len(uncached)}（并发 {workers}）...",
        scanned=total_series,
    )

    def _fetch_season(tid: str, sn: int) -> None:
        app_mod._emby_gap_fill_pause_checkpoint("并发预热 TMDB 季详情")
        app_mod._tmdb_fetch_tv_season_detail(tmdb_api_key, tid, sn, language=tmdb_language)

    try:
        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = [executor.submit(_fetch_season, tid, sn) for tid, sn in uncached]
            for future in as_completed(futures):
                try:
                    future.result()
                except Exception:
                    pass
                done += 1
                if done == 1 or done % 40 == 0 or done == len(uncached):
                    publish_running(
                        f"后台执行中：并发预热 TMDB 季详情 {done}/{len(uncached)}（并发 {workers}）...",
                        scanned=total_series,
                    )
    finally:
        try:
            app_mod._save_tmdb_tv_detail_disk_cache(force=True)
        except Exception:
            pass
    app_mod._append_emby_gap_fill_log([
        f"[{now_str}] [INFO] TMDB 季详情并发预热完成 count={len(uncached)} cached={len(wanted) - len(uncached)} workers={workers}"
    ])


def _detect_series_missing_seasons(
    app_mod,
    *,
    sid: str,
    title: str,
    missing_items: list,
    base_url: str,
    api_key: str,
    user_id: str,
    emby_path_prefixes: list,
    only_aired: bool,
    bulk_episode_index_used: bool,
    strict_missing_markers_only: bool,
    season_level_probe_enabled: bool,
    season_level_probe_limit: int,
    season_level_probe_skip_logged: bool,
    total_series: int,
    tmdb_validation_enabled: bool,
    whole_season_detect_enabled: bool,
    tmdb_id_by_series: dict,
    tmdb_api_key: str,
    tmdb_language: str,
    tmdb_checked_series: int,
    tmdb_total_series: int,
    now_str: str,
    publish_summary_progress,
    filtered_out_items: list | None = None,
) -> dict:
    inferred_delta = 0
    whole_season_delta = 0
    missing_filter_ignored_delta = 0
    season_level_probe_skipped_delta = 0
    tmdb_checked_delta = 0
    tmdb_conflicts_delta = 0

    tmdb_validation_candidate_counts = app_mod._extract_emby_missing_seasons(missing_items, only_aired=False)
    missing_seasons = app_mod._extract_emby_missing_seasons(missing_items, only_aired=only_aired)
    missing_episode_numbers_by_season = app_mod._extract_emby_missing_episode_numbers(
        missing_items, only_aired=only_aired
    )
    if bulk_episode_index_used and not strict_missing_markers_only:
        indexed_missing_numbers = app_mod._extract_emby_missing_episode_numbers_from_index(
            missing_items, only_aired=only_aired
        )
        explicit_missing_total = sum(len(v) for v in missing_episode_numbers_by_season.values())
        indexed_missing_total = sum(len(v) for v in indexed_missing_numbers.values())
        if indexed_missing_numbers:
            missing_episode_numbers_by_season = indexed_missing_numbers
            missing_seasons = {season: len(numbers) for season, numbers in indexed_missing_numbers.items()}
            tmdb_validation_candidate_counts = dict(missing_seasons)
            inferred_delta += max(0, indexed_missing_total - explicit_missing_total)

    if not bulk_episode_index_used and not strict_missing_markers_only and not missing_seasons and not missing_items:
        if season_level_probe_enabled:
            season_items, season_err = app_mod._emby_fetch_season_items(
                base_url=base_url, api_key=api_key, user_id=user_id, series_id=sid
            )
            if season_err:
                app_mod._append_emby_gap_fill_log([
                    f"[{now_str}] [WARN] 查询季度列表失败 series={title}({sid}) err={season_err}"
                ])
            else:
                season_level_missing = app_mod._extract_emby_missing_seasons_from_season_items(
                    season_items, only_aired=only_aired
                )
                season_level_candidates = app_mod._extract_emby_missing_seasons_from_season_items(
                    season_items, only_aired=False
                )
                for season_key, season_count in season_level_candidates.items():
                    tmdb_validation_candidate_counts[season_key] = max(
                        int(tmdb_validation_candidate_counts.get(season_key, 0) or 0),
                        int(season_count or 0),
                    )
                if season_level_missing:
                    missing_seasons = season_level_missing
        else:
            season_level_probe_skipped_delta += 1
            if not season_level_probe_skip_logged:
                season_level_probe_skip_logged = True
                app_mod._append_emby_gap_fill_log([
                    f"[{now_str}] [INFO] 大库扫描已跳过逐剧季度兜底 probe_limit={season_level_probe_limit} total_series={total_series}"
                ])

    if not bulk_episode_index_used and not strict_missing_markers_only and not missing_seasons and missing_items:
        has_missing_markers = any(
            isinstance(item, dict) and (
                item.get("IsMissing") is True
                or str(item.get("LocationType") or "").strip().lower() in ("virtual", "missing")
            )
            for item in missing_items
        )
        if not has_missing_markers:
            series_filter_ignored = False
            verify_items, verify_err = app_mod._emby_fetch_episode_items(
                base_url=base_url, api_key=api_key, user_id="" if emby_path_prefixes else user_id, series_id=sid, is_missing=False
            )
            verify_items = app_mod._emby_filter_items_by_path_prefixes(verify_items, emby_path_prefixes)
            if not verify_err:
                ids_missing = {str(i.get("Id") or "") for i in missing_items if isinstance(i, dict)}
                ids_all = {str(i.get("Id") or "") for i in verify_items if isinstance(i, dict)}
                if ids_missing and ids_all and ids_missing == ids_all:
                    series_filter_ignored = True
            if series_filter_ignored:
                inferred = app_mod._extract_emby_missing_seasons_by_index_gap(missing_items, only_aired=only_aired)
                if inferred:
                    missing_seasons = inferred
                    missing_episode_numbers_by_season = app_mod._extract_emby_missing_episode_numbers_by_index_gap(
                        missing_items, only_aired=only_aired
                    )
                    for season_key, season_count in inferred.items():
                        tmdb_validation_candidate_counts[season_key] = max(
                            int(tmdb_validation_candidate_counts.get(season_key, 0) or 0),
                            int(season_count or 0),
                        )
                    inferred_delta += sum(int(v or 0) for v in inferred.values())
                    missing_filter_ignored_delta += 1

    if bulk_episode_index_used and not strict_missing_markers_only and filtered_out_items:
        other_disk_numbers = app_mod._count_emby_present_episode_numbers_by_season(
            filtered_out_items, only_aired=only_aired
        )
        kept_numbers = app_mod._count_emby_present_episode_numbers_by_season(
            missing_items, only_aired=False
        )
        for season_num, ep_nums in other_disk_numbers.items():
            other_only = sorted(set(ep_nums) - set(kept_numbers.get(season_num) or []))
            if not other_only:
                continue
            existing_nums = app_mod._normalize_episode_numbers(
                missing_episode_numbers_by_season.get(season_num) or []
            )
            merged_nums = app_mod._normalize_episode_numbers(existing_nums + other_only)
            added_delta = max(0, len(merged_nums) - len(existing_nums))
            missing_episode_numbers_by_season[season_num] = merged_nums
            missing_seasons[season_num] = len(merged_nums)
            tmdb_validation_candidate_counts[season_num] = max(
                int(tmdb_validation_candidate_counts.get(season_num, 0) or 0),
                len(merged_nums),
            )
            inferred_delta += added_delta

    if tmdb_validation_enabled and (tmdb_validation_candidate_counts or missing_seasons):
        tid = str(tmdb_id_by_series.get(sid) or "").strip()
        if tid:
            tmdb_checked_delta = 1
            missing_seasons, missing_episode_numbers_by_season, conflicts = _validate_series_gaps_with_tmdb(
                app_mod,
                sid=sid,
                title=title,
                base_url=base_url,
                api_key=api_key,
                user_id=user_id,
                emby_path_prefixes=emby_path_prefixes,
                tmdb_api_key=tmdb_api_key,
                tmdb_language=tmdb_language,
                tmdb_id=tid,
                tmdb_progress_prefix=f"{tmdb_checked_series + 1}/{max(1, tmdb_total_series)} 部剧",
                only_aired=only_aired,
                tmdb_validation_candidate_counts=tmdb_validation_candidate_counts,
                missing_seasons=missing_seasons,
                missing_episode_numbers_by_season=missing_episode_numbers_by_season,
                now_str=now_str,
                publish_summary_progress=publish_summary_progress,
                prefetched_present_items=missing_items if bulk_episode_index_used else None,
            )
            tmdb_conflicts_delta += conflicts

    if whole_season_detect_enabled and bulk_episode_index_used:
        whole_tmdb_id = str(tmdb_id_by_series.get(sid) or "").strip()
        if whole_tmdb_id:
            whole_tv_detail = app_mod._tmdb_fetch_tv_detail(tmdb_api_key, whole_tmdb_id, language=tmdb_language)
            if isinstance(whole_tv_detail, dict):
                whole_counts, whole_numbers = app_mod._detect_emby_missing_whole_seasons(
                    missing_items,
                    whole_tv_detail,
                    only_aired=only_aired,
                    tmdb_api_key=tmdb_api_key,
                    tmdb_language=tmdb_language,
                )
                for whole_season, whole_count in whole_counts.items():
                    if whole_season in missing_seasons:
                        continue
                    missing_seasons[whole_season] = whole_count
                    if whole_numbers.get(whole_season):
                        missing_episode_numbers_by_season[whole_season] = whole_numbers[whole_season]
                    whole_season_delta += 1
                    inferred_delta += int(whole_count or 0)
                    app_mod._append_emby_gap_fill_log([
                        f"[{now_str}] [INFO] 整季缺失 title={title} season=S{int(whole_season):02d} episodes={whole_count}"
                    ])

    return {
        "missing_seasons": missing_seasons,
        "missing_episode_numbers_by_season": missing_episode_numbers_by_season,
        "inferred_delta": inferred_delta,
        "whole_season_delta": whole_season_delta,
        "missing_filter_ignored_delta": missing_filter_ignored_delta,
        "season_level_probe_skipped_delta": season_level_probe_skipped_delta,
        "season_level_probe_skip_logged": season_level_probe_skip_logged,
        "tmdb_checked_delta": tmdb_checked_delta,
        "tmdb_conflicts_delta": tmdb_conflicts_delta,
    }


def _compose_emby_gap_fill_outcome(
    app_mod,
    *,
    result: dict,
    config: dict,
    emby_cfg: dict,
    preview_only: bool,
    trigger_label: str,
    run_mode: str,
    now_str: str,
    series_items: list,
    series_err: str,
    scanned_count: int,
    missing_count: int,
    series_with_missing: int,
    missing_episode_total: int,
    candidates: list,
    missing_items_out: list,
    submitted: list,
    cooldown_skipped: int,
    ignored_skipped: int,
    inferred_missing_count: int,
    whole_season_missing_count: int,
    api_errors: int,
    submit_errors: int,
    tmdb_checked_series: int,
    tmdb_conflicts: int,
    tmdb_validation_enabled: bool,
    strict_missing_markers_only: bool,
    bulk_episode_index_used: bool,
    bulk_missing_used: bool,
    bulk_missing_error: str,
    season_level_probe_skipped: int,
    effective_resource_provider: str,
    missing_filter_ignored_series: int,
    marker_field_probe_sampled: bool,
    marker_field_probe_supported: bool,
) -> dict:
    status = "success"
    if api_errors or submit_errors:
        status = "warning"
    if not series_items and series_err:
        status = "error"

    if preview_only:
        message = (
            f"扫描 {scanned_count} 部剧，缺集剧 {series_with_missing} 部，"
            f"缺季 {missing_count}，共缺 {missing_episode_total} 集，待提交 {len(candidates)}"
        )
    else:
        message = (
            f"扫描 {scanned_count} 部剧，缺集剧 {series_with_missing} 部，"
            f"缺季 {missing_count}，共缺 {missing_episode_total} 集，已提交 {len(submitted)}"
        )
        remaining_count = max(0, len(candidates) - len(submitted))
        if remaining_count > 0:
            message += f"，剩余待提交 {remaining_count}（本次有失败或中断）"
    if cooldown_skipped > 0:
        message += f"，冷却跳过 {cooldown_skipped}"
    if ignored_skipped > 0:
        message += f"，忽略名单跳过 {ignored_skipped}"
    if api_errors > 0:
        message += f"，接口异常 {api_errors}"
    if submit_errors > 0:
        message += f"，提交失败 {submit_errors}"
    if tmdb_conflicts > 0:
        message += f"，TMDB 冲突跳过 {tmdb_conflicts}"

    missing_markers_supported = bool(marker_field_probe_supported) if marker_field_probe_sampled else None
    result["missing_markers_supported"] = missing_markers_supported
    if not series_items and not series_err:
        message = "未获取到可扫描的 Emby 剧集"
        status = "warning"
    else:
        if missing_filter_ignored_series > 0:
            message += "（Emby 缺集标记不可用，已按集号断档推断）"
            if status == "success":
                status = "warning"
        if missing_markers_supported is False:
            if strict_missing_markers_only:
                message += (
                    "；严格模式已开启，但该 Emby 不再提供缺失剧集标记（新版 Emby 已移除该功能），"
                    "本次不会发现任何缺集，请取消「严格模式：仅认 Emby 缺失标记」后重试"
                )
                if status == "success":
                    status = "warning"
            elif missing_episode_total <= 0:
                message += (
                    "；该 Emby 未返回缺失剧集标记（新版 Emby 已移除），只能靠集号断档推断发现缺集，"
                    "季尾缺集与整季缺失不会被识别"
                )
                if status == "success":
                    status = "warning"
        if bulk_missing_error and not bulk_episode_index_used:
            message += f"（Episode 索引读取失败，已回退逐剧查询：{bulk_missing_error}）"
            if status == "success" and missing_episode_total <= 0:
                status = "warning"
        if season_level_probe_skipped > 0:
            message += f"（大库跳过逐剧季度兜底 {season_level_probe_skipped} 部）"
    if tmdb_conflicts > 0 and status == "success":
        status = "warning"

    if not preview_only:
        notify_raw = emby_cfg.get("notify_user_ids") or ""
        if not notify_raw:
            notify_raw = (config.get("self_service_notify_user_ids") or config.get("self_service_target_user_ids") or "").strip()
        notify_targets = app_mod._parse_target_user_ids(notify_raw)
        if notify_targets:
            notify_msg = f"Emby 补缺({trigger_label})：{message}"
            for tid in notify_targets:
                app_mod._enqueue_message(tid, notify_msg)

    log_lines = [
        f"[{now_str}] [INFO] trigger={trigger_label} mode={run_mode} scanned={scanned_count} missing={missing_count} "
        f"series_with_missing={series_with_missing} missing_episodes={missing_episode_total} "
        f"pending={len(candidates)} submitted={len(submitted)} cooldown_skipped={cooldown_skipped} ignored={ignored_skipped} "
        f"inferred_missing={inferred_missing_count} api_errors={api_errors} submit_errors={submit_errors} "
        f"tmdb_checked_series={tmdb_checked_series} tmdb_conflicts={tmdb_conflicts} "
        f"tmdb_validation_enabled={str(bool(tmdb_validation_enabled)).lower()} "
        f"strict_missing={str(bool(strict_missing_markers_only)).lower()} "
        f"missing_fetch_mode={'episode_index' if bulk_episode_index_used else ('bulk' if bulk_missing_used else 'per_series')} "
        f"bulk_missing_error={bulk_missing_error or '-'} "
        f"season_level_probe_skipped={int(season_level_probe_skipped)} "
        f"whole_season_missing={int(whole_season_missing_count)} "
        f"resource_provider={effective_resource_provider} "
        f"missing_filter_ignored_series={int(missing_filter_ignored_series)} "
        f"missing_filter_ignored={str(missing_filter_ignored_series > 0).lower()} "
        f"missing_markers_supported="
        f"{'true' if missing_markers_supported is True else ('false' if missing_markers_supported is False else 'unknown')}"
    ]
    if preview_only:
        for item in missing_items_out[:20]:
            episode_label = str(item.get("missing_episode_label") or "").strip()
            cooldown_note = f" cooldown={item.get('cooldown_remaining_hours', 0)}h" if item.get("cooldown_active") else ""
            log_lines.append(
                f"[{now_str}] [INFO] missing title={str(item.get('title') or '').strip()} "
                f"season={str(item.get('season_label') or '').strip()} miss={int(item.get('missing_episodes') or 0)} "
                f"episodes={episode_label or '-'}{cooldown_note}"
            )
        if len(missing_items_out) > 20:
            log_lines.append(f"[{now_str}] [INFO] more_missing={len(missing_items_out) - 20}")
    else:
        for item in submitted[:10]:
            season_text = str(item.get("season_label") or "").strip()
            if not season_text:
                season_num = app_mod._coerce_season_int(item.get("season")) or 0
                season_text = f"S{season_num:02d}" if season_num > 0 else ""
            episode_label = str(item.get("missing_episode_label") or "").strip()
            log_lines.append(
                f"[{now_str}] [INFO] submitted title={item['title']} season={season_text} "
                f"miss={item['missing_episodes']} episodes={episode_label or '-'}"
            )
        if len(submitted) > 10:
            log_lines.append(f"[{now_str}] [INFO] more_submitted={len(submitted) - 10}")
    app_mod._append_emby_gap_fill_log(log_lines)

    result["ok"] = status in ("success", "warning")
    result["status"] = status
    result["message"] = message
    result["summary"] = {
        "scanned": scanned_count,
        "missing": missing_count,
        "series_with_missing": series_with_missing,
        "missing_episodes": missing_episode_total,
        "submitted": len(submitted),
        "pending": len(candidates),
        "ignored": ignored_skipped,
        "inferred_missing": inferred_missing_count,
        "whole_season_missing": whole_season_missing_count,
        "cooldown_skipped": cooldown_skipped,
        "api_errors": api_errors,
        "submit_errors": submit_errors,
        "tmdb_checked_series": tmdb_checked_series,
        "tmdb_conflicts": tmdb_conflicts,
    }
    result["missing_filter_ignored"] = bool(missing_filter_ignored_series > 0)
    result["missing_filter_ignored_series"] = int(missing_filter_ignored_series)
    result["missing_items"] = missing_items_out
    result["submitted_items"] = submitted
    return result


def run_emby_gap_fill_once(
    app_mod,
    config: dict,
    trigger: str = "manual",
    *,
    preview_only: bool = False,
) -> dict:
    now_ts = time.time()
    now_str = app_mod._format_scheduler_ts(now_ts)
    trigger_label = str(trigger or "manual").strip().lower() or "manual"
    run_mode = "preview" if preview_only else "apply"
    drama_cfg = config.get("drama_calendar") if isinstance(config, dict) else {}
    if not isinstance(drama_cfg, dict):
        drama_cfg = {}
    emby_cfg = app_mod._normalize_emby_gap_fill_config(drama_cfg.get("emby_gap_fill"))
    emby_path_prefixes = app_mod._parse_emby_path_prefixes(emby_cfg.get("path_prefixes"))
    runtime = app_mod._get_self_service_runtime(config if isinstance(config, dict) else {})
    configured_resource_provider = str(emby_cfg.get("resource_provider") or "self_service").strip().lower()
    effective_resource_provider = (
        runtime.get("resource_provider") or "hdhive"
        if configured_resource_provider == "self_service"
        else configured_resource_provider
    )
    if effective_resource_provider != "moviepilot":
        effective_resource_provider = app_mod._normalize_self_service_resource_provider(effective_resource_provider)
    wants_hdhive_provider = effective_resource_provider == "hdhive"
    wants_moviepilot_provider = effective_resource_provider == "moviepilot"

    result = {
        "ok": False,
        "status": "error",
        "message": "",
        "summary": {
            "scanned": 0,
            "missing": 0,
            "submitted": 0,
            "pending": 0,
            "ignored": 0,
            "inferred_missing": 0,
            "series_with_missing": 0,
            "cooldown_skipped": 0,
            "api_errors": 0,
            "submit_errors": 0,
            "tmdb_checked_series": 0,
            "tmdb_conflicts": 0,
        },
        "missing_items": [],
        "submitted_items": [],
        "strict_missing_markers_only": False,
        "missing_markers_supported": None,
        "tmdb_validation_enabled": False,
    }

    def _publish_running(message: str, *, scanned: int = 0, missing: int = 0, pending: int = 0, submitted: int = 0) -> None:
        app_mod._emby_gap_fill_pause_checkpoint(str(message or "当前进度"))
        app_mod._set_emby_gap_fill_scheduler_state(
            running=True,
            last_status="running",
            last_message=str(message or "后台执行中..."),
            last_summary={
                "scanned": str(int(scanned or 0)),
                "missing": str(int(missing or 0)),
                "submitted": str(int(submitted or 0)),
                "pending": str(int(pending or 0)),
            },
        )

    def _return_early(status: str, message: str) -> dict:
        result["status"] = status
        result["message"] = message
        level = "ERROR" if status == "error" else "WARN"
        app_mod._append_emby_gap_fill_log([f"[{now_str}] [{level}] trigger={trigger_label} mode={run_mode} {message}"])
        return result

    if not emby_cfg.get("enabled") and not preview_only:
        return _return_early("disabled", "Emby 自动补缺未启用")

    if preview_only:
        run_lock_acquired = app_mod._EMBY_GAP_FILL_RUN_LOCK.acquire(blocking=False)
        if not run_lock_acquired:
            app_mod._append_emby_gap_fill_log([
                f"[{now_str}] [WARN] trigger={trigger_label} mode={run_mode} 已有补缺任务在运行，预览改为只读并发执行"
            ])
    else:
        run_lock_acquired = app_mod._EMBY_GAP_FILL_RUN_LOCK.acquire(blocking=False)
        if not run_lock_acquired:
            return _return_early("warning", "已有 Emby 补缺任务在运行，已跳过")

    try:
        app_mod._append_emby_gap_fill_log([f"[{now_str}] [INFO] trigger={trigger_label} mode={run_mode} Emby 补缺任务开始"])
        _publish_running("后台执行中：正在读取 Emby 剧集列表...", scanned=0, missing=0, pending=0, submitted=0)
        if not preview_only:
            if not wants_moviepilot_provider and not runtime.get("enabled"):
                return _return_early("error", "自助观影申请未启用，无法执行 Emby 补缺")
            if not wants_moviepilot_provider and not runtime.get("effective_targets"):
                return _return_early("error", "未配置自助观影通知用户，无法执行 Emby 补缺")
            if wants_moviepilot_provider:
                moviepilot_runtime = app_mod._resolve_moviepilot_sync_runtime(drama_cfg)
                if not moviepilot_runtime.get("enabled"):
                    return _return_early("error", "Emby 补缺选择 MoviePilot，但 MoviePilot 同步未启用")
                if not moviepilot_runtime.get("base_url") or not moviepilot_runtime.get("api_token"):
                    return _return_early("error", "Emby 补缺选择 MoviePilot，但未配置地址或 API Token")
            if wants_hdhive_provider and not app_mod._runtime_hdhive_open_api_ready(runtime):
                return _return_early("error", "Emby 补缺选择影巢，但未配置 HDHive Open API 应用 Secret + OAuth Token、中转站或 Symedia 桥接")

        base_url = str(emby_cfg.get("base_url") or "").strip().rstrip("/")
        api_key = str(emby_cfg.get("api_key") or "").strip()
        if not base_url or not api_key:
            return _return_early("error", "请先配置 Emby 地址与 API Key")

        user_id, user_err = app_mod._emby_resolve_user_id(base_url, api_key, emby_cfg.get("user_id") or "")
        if not user_id:
            return _return_early("error", f"解析 Emby 用户失败: {user_err or '未知错误'}")

        max_series = int(emby_cfg.get("max_series") or 0)
        try:
            cooldown_hours = max(0, int(emby_cfg.get("request_cooldown_hours", 24)))
        except Exception:
            cooldown_hours = 24
        cooldown_seconds = cooldown_hours * 3600
        only_aired = bool(emby_cfg.get("only_aired", True))
        strict_missing_markers_only = bool(emby_cfg.get("strict_missing_markers_only", False))
        library_ids = app_mod._parse_emby_library_ids(emby_cfg.get("gap_fill_library_ids"))
        ignore_rules = app_mod._parse_emby_gap_ignore_list(emby_cfg.get("ignore_list"))
        tmdb_validate = bool(emby_cfg.get("tmdb_validate", True))
        tmdb_api_key = str((drama_cfg.get("tmdb_api_key") or os.environ.get("TMDB_API_KEY") or "")).strip()
        tmdb_language = str((drama_cfg.get("tmdb_language") or "zh-CN")).strip() or "zh-CN"
        tmdb_validation_enabled = bool(tmdb_validate and tmdb_api_key and not preview_only)
        whole_season_detect_enabled = bool(emby_cfg.get("whole_season_detect", True)) and bool(tmdb_api_key)
        result["strict_missing_markers_only"] = bool(strict_missing_markers_only)
        result["tmdb_validation_enabled"] = bool(tmdb_validation_enabled)

        def _on_series_page_progress(meta: dict) -> None:
            app_mod._emby_gap_fill_pause_checkpoint("读取 Emby 剧集列表")
            try:
                pages = int((meta or {}).get("pages") or 0)
            except Exception:
                pages = 0
            try:
                collected = int((meta or {}).get("collected") or 0)
            except Exception:
                collected = 0
            parent_label = str((meta or {}).get("parent_label") or "全部库").strip() or "全部库"
            if pages <= 0:
                _publish_running(f"后台执行中：正在读取 Emby 剧集列表（{parent_label}）...")
                return
            _publish_running(f"后台执行中：正在读取 Emby 剧集列表（{parent_label} 第 {pages} 页，累计 {collected} 部）...")

        series_items, series_err = app_mod._emby_fetch_series_items(
            base_url,
            api_key,
            user_id,
            library_ids,
            max_series=max_series,
            progress_cb=_on_series_page_progress,
        )
        valid_series = []
        series_item_map = {}
        for series in series_items:
            if not isinstance(series, dict):
                continue
            sid = str(series.get("Id") or "").strip()
            title = str(series.get("Name") or "").strip()
            if not sid or not title:
                continue
            production_year = str(series.get("ProductionYear") or "").strip()
            valid_series.append((sid, title, production_year))
            series_item_map[sid] = series

        if valid_series:
            filtered_series = []
            ignored_series_count = 0
            for sid, title, production_year in valid_series:
                if app_mod._emby_gap_ignore_match(ignore_rules, sid, title, 0):
                    ignored_series_count += 1
                    continue
                filtered_series.append((sid, title, production_year))
            if ignored_series_count > 0:
                app_mod._append_emby_gap_fill_log([
                    f"[{now_str}] [INFO] 忽略名单已过滤剧集 {ignored_series_count} 部（按 series_id/剧名）"
                ])
            valid_series = filtered_series

        total_series = len(valid_series)
        try:
            series_workers = max(1, min(int(emby_cfg.get("series_workers", 6) or 6), 12))
        except Exception:
            series_workers = 6
        _publish_running(f"后台执行中：已获取剧集 {total_series} 部，准备查漏（并发 {series_workers}）...")
        if series_err:
            app_mod._append_emby_gap_fill_log([f"[{now_str}] [WARN] {series_err}"])

        state = app_mod._cleanup_emby_gap_fill_state(app_mod._load_emby_gap_fill_state_data())
        requested_map = dict(state.get("requested") if isinstance(state.get("requested"), dict) else {})
        initial_requested_snapshot = dict(requested_map)

        candidates = []
        missing_items_out = []
        scanned_count = 0
        missing_count = 0
        inferred_missing_count = 0
        series_with_missing = 0
        cooldown_skipped = 0
        ignored_skipped = 0
        api_errors = 0
        missing_filter_ignored_series = 0
        whole_season_missing_count = 0
        tmdb_checked_series = 0
        tmdb_conflicts = 0
        tmdb_id_by_series = {}
        if tmdb_validation_enabled or whole_season_detect_enabled:
            for sid, _title, _production_year in valid_series:
                series_meta = series_item_map.get(sid) if isinstance(series_item_map.get(sid), dict) else {}
                tid = app_mod._extract_emby_tmdb_id(series_meta)
                if tid:
                    tmdb_id_by_series[sid] = tid
        tmdb_total_series = len(tmdb_id_by_series)

        summary_publish_interval_seconds = 2.0
        preview_sync_interval_seconds = 8.0
        last_summary_publish_ts = 0.0
        last_preview_sync_ts = 0.0

        def _publish_summary_progress(
            current_title: str = "",
            *,
            tmdb_detail: str = "",
            force: bool = False,
            sync_preview: bool = False,
        ) -> None:
            nonlocal last_summary_publish_ts, last_preview_sync_ts
            now_progress_ts = time.time()
            if not force and (now_progress_ts - last_summary_publish_ts) < summary_publish_interval_seconds:
                return
            title_text = _short_progress_title(current_title, max_len=22)
            message = (
                f"后台执行中：结果汇总 {scanned_count}/{analysis_total_series}，已发现缺季 {missing_count}，"
                f"待提交 {len(candidates)}。"
            )
            if title_text:
                message += f" 当前：{title_text}"
            tmdb_text = str(tmdb_detail or "").strip()
            if tmdb_text:
                message += f" TMDB：{tmdb_text}"
            _publish_running(
                message,
                scanned=scanned_count,
                missing=missing_count,
                pending=len(candidates),
                submitted=0,
            )
            last_summary_publish_ts = now_progress_ts
            if preview_only and (
                force or sync_preview or (now_progress_ts - last_preview_sync_ts) >= preview_sync_interval_seconds
            ):
                app_mod._set_emby_gap_fill_scheduler_state(last_missing_items=list(missing_items_out))
                last_preview_sync_ts = now_progress_ts

        fetch_results, filtered_out_results, valid_series, bulk_episode_index_used, bulk_missing_used, bulk_missing_error = (
            _fetch_and_index_emby_episodes(
                app_mod,
                base_url=base_url,
                api_key=api_key,
                user_id=user_id,
                valid_series=valid_series,
                series_item_map=series_item_map,
                emby_path_prefixes=emby_path_prefixes,
                series_workers=series_workers,
                now_str=now_str,
                publish_running=_publish_running,
            )
        )
        analysis_total_series = len(valid_series)
        surviving_sids = {sid for sid, _title, _year in valid_series}
        if tmdb_id_by_series:
            tmdb_id_by_series = {sid: tid for sid, tid in tmdb_id_by_series.items() if sid in surviving_sids}
            tmdb_total_series = len(tmdb_id_by_series)
        season_level_probe_limit = max(24, series_workers * 4)
        season_level_probe_enabled = total_series <= season_level_probe_limit
        season_level_probe_skipped = 0
        season_level_probe_skip_logged = False
        marker_field_probe_sampled = False
        marker_field_probe_supported = False

        _publish_running(
            (
                f"后台执行中：{'批量查漏' if bulk_missing_used else '查漏请求'}完成，开始逐条汇总（共 {analysis_total_series} 部"
                + (f"，TMDB 校验 {tmdb_total_series} 部" if tmdb_total_series > 0 else "")
                + "）..."
            ),
            scanned=analysis_total_series,
            missing=0,
            pending=0,
            submitted=0,
        )

        prefetch_for_whole_season = bool(whole_season_detect_enabled and bulk_episode_index_used)
        prefetch_for_validation = bool(
            tmdb_validation_enabled
            and (
                any(isinstance(items, list) and items for items, _err in fetch_results.values())
                or any(isinstance(items, list) and items for items in filtered_out_results.values())
            )
        )
        if tmdb_id_by_series and tmdb_api_key and (prefetch_for_whole_season or prefetch_for_validation):
            _prefetch_emby_gap_fill_tmdb_details(
                app_mod,
                emby_cfg=emby_cfg,
                tmdb_id_by_series=tmdb_id_by_series,
                tmdb_api_key=tmdb_api_key,
                tmdb_language=tmdb_language,
                total_series=total_series,
                now_str=now_str,
                publish_running=_publish_running,
            )
            _prefetch_emby_gap_fill_tmdb_seasons(
                app_mod,
                emby_cfg=emby_cfg,
                valid_series=valid_series,
                fetch_results=fetch_results,
                filtered_out_results=filtered_out_results,
                tmdb_id_by_series=tmdb_id_by_series,
                tmdb_api_key=tmdb_api_key,
                tmdb_language=tmdb_language,
                only_aired=only_aired,
                whole_season_detect_enabled=whole_season_detect_enabled,
                tmdb_validation_enabled=tmdb_validation_enabled,
                bulk_episode_index_used=bulk_episode_index_used,
                total_series=total_series,
                now_str=now_str,
                publish_running=_publish_running,
            )

        for sid, title, production_year in valid_series:
            app_mod._emby_gap_fill_pause_checkpoint(f"汇总 {title}")
            scanned_count += 1
            _publish_summary_progress(title, force=(scanned_count == 1 or scanned_count == analysis_total_series))
            missing_items, missing_err = fetch_results.get(sid, ([], "未获取到缺集结果"))
            if missing_err:
                api_errors += 1
                app_mod._append_emby_gap_fill_log([
                    f"[{now_str}] [WARN] 查询缺失剧集失败 series={title}({sid}) err={missing_err}"
                ])
                _publish_summary_progress(
                    title,
                    force=(scanned_count == 1 or scanned_count == analysis_total_series or scanned_count % 20 == 0),
                    sync_preview=(scanned_count % 20 == 0),
                )
                continue

            if not marker_field_probe_sampled:
                probe_state = app_mod._emby_missing_marker_fields_state(missing_items)
                if probe_state is not None:
                    marker_field_probe_sampled = True
                    marker_field_probe_supported = bool(probe_state)
                    if not probe_state:
                        app_mod._append_emby_gap_fill_log([
                            f"[{now_str}] [WARN] 该 Emby 未返回 IsMissing/LocationType 字段，"
                            "缺失剧集标记不可用（新版 Emby 已移除虚拟缺失条目），只能依赖集号断档推断"
                        ])

            detected = _detect_series_missing_seasons(
                app_mod,
                sid=sid,
                title=title,
                missing_items=missing_items,
                base_url=base_url,
                api_key=api_key,
                user_id=user_id,
                emby_path_prefixes=emby_path_prefixes,
                only_aired=only_aired,
                bulk_episode_index_used=bulk_episode_index_used,
                strict_missing_markers_only=strict_missing_markers_only,
                season_level_probe_enabled=season_level_probe_enabled,
                season_level_probe_limit=season_level_probe_limit,
                season_level_probe_skip_logged=season_level_probe_skip_logged,
                total_series=total_series,
                tmdb_validation_enabled=tmdb_validation_enabled,
                whole_season_detect_enabled=whole_season_detect_enabled,
                tmdb_id_by_series=tmdb_id_by_series,
                tmdb_api_key=tmdb_api_key,
                tmdb_language=tmdb_language,
                tmdb_checked_series=tmdb_checked_series,
                tmdb_total_series=tmdb_total_series,
                now_str=now_str,
                publish_summary_progress=_publish_summary_progress,
                filtered_out_items=filtered_out_results.get(sid) or [],
            )
            missing_seasons = detected["missing_seasons"]
            missing_episode_numbers_by_season = detected["missing_episode_numbers_by_season"]
            inferred_missing_count += detected["inferred_delta"]
            whole_season_missing_count += detected["whole_season_delta"]
            missing_filter_ignored_series += detected["missing_filter_ignored_delta"]
            season_level_probe_skipped += detected["season_level_probe_skipped_delta"]
            season_level_probe_skip_logged = detected["season_level_probe_skip_logged"]
            tmdb_checked_series += detected["tmdb_checked_delta"]
            tmdb_conflicts += detected["tmdb_conflicts_delta"]

            if not missing_seasons:
                continue
            series_with_missing += 1
            for season, miss_episodes in sorted(missing_seasons.items(), key=lambda kv: kv[0]):
                season_num = int(season or 0)
                if season_num <= 0:
                    continue
                if app_mod._emby_gap_ignore_match(ignore_rules, sid, title, season_num):
                    ignored_skipped += 1
                    continue
                missing_count += 1
                key = app_mod._build_emby_gap_key(sid, season_num)
                try:
                    last_submit_ts = float(requested_map.get(key) or 0)
                except Exception:
                    last_submit_ts = 0
                cooldown_active = cooldown_seconds > 0 and last_submit_ts > 0 and (now_ts - last_submit_ts) < cooldown_seconds
                remaining_seconds = max(0, int(cooldown_seconds - (now_ts - last_submit_ts))) if cooldown_active else 0
                season_label = f"S{season_num:02d}"
                missing_episode_numbers = app_mod._normalize_episode_numbers(missing_episode_numbers_by_season.get(season_num) or [])
                missing_episode_label = app_mod._format_emby_missing_episode_detail(
                    missing_episode_numbers, int(miss_episodes or 0)
                )
                missing_items_out.append({
                    "series_id": sid,
                    "title": title,
                    "season": season_num,
                    "season_label": season_label,
                    "missing_episodes": int(miss_episodes or 0),
                    "missing_episode_numbers": missing_episode_numbers,
                    "missing_episode_label": missing_episode_label,
                    "year": production_year,
                    "cooldown_active": bool(cooldown_active),
                    "cooldown_remaining_hours": round(remaining_seconds / 3600, 1) if cooldown_active else 0,
                    "last_submitted_at": app_mod._format_scheduler_ts(last_submit_ts) if last_submit_ts > 0 else "",
                })
                if cooldown_active:
                    cooldown_skipped += 1
                    continue
                candidates.append({
                    "series_id": sid,
                    "title": title,
                    "season": season_num,
                    "missing_episodes": int(miss_episodes or 0),
                    "missing_episode_numbers": missing_episode_numbers,
                    "missing_episode_label": missing_episode_label,
                    "year": production_year,
                })

            _publish_summary_progress(
                title,
                force=(scanned_count == 1 or scanned_count == analysis_total_series or scanned_count % 20 == 0),
                sync_preview=(scanned_count % 20 == 0),
            )

        scanned_count = analysis_total_series if emby_path_prefixes else total_series
        sort_key = lambda item: (-int(item.get("missing_episodes") or 0), str(item.get("title") or ""), int(item.get("season") or 0))
        candidates.sort(key=sort_key)
        missing_items_out.sort(key=sort_key)
        series_with_missing = len({
            str(item.get("series_id") or "").strip()
            for item in missing_items_out
            if str(item.get("series_id") or "").strip()
        })
        missing_episode_total = sum(max(0, int(item.get("missing_episodes") or 0)) for item in missing_items_out)
        app_mod._set_emby_gap_fill_scheduler_state(last_missing_items=list(missing_items_out))

        submit_errors = 0
        submitted: list = []
        if not preview_only:
            submitted, submit_errors = _submit_gap_fill_candidates(
                app_mod,
                config=config,
                drama_cfg=drama_cfg,
                emby_cfg=emby_cfg,
                runtime=runtime,
                candidates=candidates,
                requested_map=requested_map,
                wants_moviepilot_provider=wants_moviepilot_provider,
                effective_resource_provider=effective_resource_provider,
                trigger_label=trigger_label,
                now_ts=now_ts,
                now_str=now_str,
                scanned_count=scanned_count,
                missing_count=missing_count,
                publish_running=_publish_running,
            )

        if not preview_only:
            added_or_updated_requested = {
                k: v for k, v in requested_map.items()
                if initial_requested_snapshot.get(k) != v
            }
            last_run_payload = {
                "at": now_ts,
                "trigger": trigger_label,
                "mode": run_mode,
                "summary": {
                    "scanned": scanned_count,
                    "missing": missing_count,
                    "series_with_missing": series_with_missing,
                    "missing_episodes": missing_episode_total,
                    "submitted": len(submitted),
                    "pending": len(candidates),
                    "ignored": ignored_skipped,
                    "inferred_missing": inferred_missing_count,
                    "whole_season_missing": whole_season_missing_count,
                    "cooldown_skipped": cooldown_skipped,
                    "api_errors": api_errors,
                    "submit_errors": submit_errors,
                    "tmdb_checked_series": tmdb_checked_series,
                    "tmdb_conflicts": tmdb_conflicts,
                },
            }

            def _merge_gap_state(latest_state: dict) -> None:
                latest_requested = latest_state.get("requested") if isinstance(latest_state.get("requested"), dict) else {}
                latest_requested.update(added_or_updated_requested)
                latest_state["requested"] = latest_requested
                latest_state["last_run"] = last_run_payload

            app_mod._update_emby_gap_fill_state_data(_merge_gap_state)

        return _compose_emby_gap_fill_outcome(
            app_mod,
            result=result,
            config=config,
            emby_cfg=emby_cfg,
            preview_only=preview_only,
            trigger_label=trigger_label,
            run_mode=run_mode,
            now_str=now_str,
            series_items=series_items,
            series_err=series_err,
            scanned_count=scanned_count,
            missing_count=missing_count,
            series_with_missing=series_with_missing,
            missing_episode_total=missing_episode_total,
            candidates=candidates,
            missing_items_out=missing_items_out,
            submitted=submitted,
            cooldown_skipped=cooldown_skipped,
            ignored_skipped=ignored_skipped,
            inferred_missing_count=inferred_missing_count,
            whole_season_missing_count=whole_season_missing_count,
            api_errors=api_errors,
            submit_errors=submit_errors,
            tmdb_checked_series=tmdb_checked_series,
            tmdb_conflicts=tmdb_conflicts,
            tmdb_validation_enabled=tmdb_validation_enabled,
            strict_missing_markers_only=strict_missing_markers_only,
            bulk_episode_index_used=bulk_episode_index_used,
            bulk_missing_used=bulk_missing_used,
            bulk_missing_error=bulk_missing_error,
            season_level_probe_skipped=season_level_probe_skipped,
            effective_resource_provider=effective_resource_provider,
            missing_filter_ignored_series=missing_filter_ignored_series,
            marker_field_probe_sampled=marker_field_probe_sampled,
            marker_field_probe_supported=marker_field_probe_supported,
        )
    except Exception as exc:
        app_mod._append_emby_gap_fill_log([
            f"[{app_mod._format_scheduler_ts(time.time())}] [ERROR] trigger={trigger_label} mode={run_mode} Emby 补缺任务异常: {type(exc).__name__}: {exc}"
        ])
        result["ok"] = False
        result["status"] = "error"
        result["message"] = f"补缺任务异常：{type(exc).__name__}: {exc}"
        result["summary"] = {
            "scanned": 0,
            "missing": 0,
            "submitted": 0,
            "pending": 0,
            "ignored": 0,
            "inferred_missing": 0,
            "series_with_missing": 0,
            "cooldown_skipped": 0,
            "api_errors": 0,
            "submit_errors": 1,
            "tmdb_checked_series": 0,
            "tmdb_conflicts": 0,
        }
        result["missing_items"] = []
        result["submitted_items"] = []
        return result
    finally:
        if run_lock_acquired:
            app_mod._EMBY_GAP_FILL_RUN_LOCK.release()
