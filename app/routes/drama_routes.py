"""Drama calendar, drama library subscriptions & watch calendar routes."""

from __future__ import annotations

import copy
import hashlib
import json
import os
import re
import threading
import time

from flask import flash, jsonify, redirect, render_template, request, url_for

_DRAMA_MANUAL_LAUNCH_LOCK = threading.Lock()


def _spawn_drama_background_thread(target, args=(), kwargs=None, *, name: str = "drama-bg"):
    thread = threading.Thread(target=target, args=args, kwargs=(kwargs or {}), daemon=True, name=name)
    thread.start()
    return thread


def _normalize_drive_prefix(raw: str) -> str:
    return str(raw or "").strip().replace("\\", "/").rstrip("/")


def _split_drive_prefixes(raw: str) -> list[str]:
    text = str(raw or "").strip()
    if not text:
        return []
    parts = re.split(r"[,，;\r\n]+", text)
    items: list[str] = []
    seen: set[str] = set()
    for part in parts:
        cleaned = str(part or "").strip()
        if not cleaned:
            continue
        norm = _normalize_drive_prefix(cleaned)
        if not norm or norm in seen:
            continue
        seen.add(norm)
        items.append(cleaned)
    return items


def _build_emby_drive_scope_view(app_mod, drama_cfg: dict) -> dict:
    emby_cfg = (drama_cfg or {}).get("emby_gap_fill") if isinstance(drama_cfg, dict) else {}
    if not isinstance(emby_cfg, dict):
        emby_cfg = {}
    path_prefixes = str(emby_cfg.get("path_prefixes") or "").strip()
    rules = app_mod._normalize_emby_duplicate_source_rules(
        emby_cfg.get("duplicate_source_rules"),
        use_defaults=True,
    )
    prefix_items = _split_drive_prefixes(path_prefixes)
    mode = "all"
    active_label = "全部网盘"
    matched_label = ""
    selected_labels: list[str] = []
    if prefix_items:
        rule_by_norm: dict[str, tuple[int, str]] = {}
        for idx, rule in enumerate(rules):
            if not isinstance(rule, dict):
                continue
            rule_path = str(rule.get("path") or "").strip()
            rule_label = str(rule.get("label") or "").strip()
            norm_rule = _normalize_drive_prefix(rule_path)
            if norm_rule and rule_label and norm_rule not in rule_by_norm:
                rule_by_norm[norm_rule] = (idx, rule_label)
        matched_entries: list[tuple[int, str]] = []
        all_matched = True
        seen_labels: set[str] = set()
        for item in prefix_items:
            norm_item = _normalize_drive_prefix(item)
            hit = rule_by_norm.get(norm_item)
            if not hit:
                all_matched = False
                break
            if hit[1] not in seen_labels:
                seen_labels.add(hit[1])
                matched_entries.append(hit)
        if all_matched and matched_entries:
            matched_entries.sort(key=lambda pair: pair[0])
            selected_labels = [lbl for _, lbl in matched_entries]
            mode = "preset"
            matched_label = " + ".join(selected_labels)
            active_label = f"仅 {matched_label}"
        else:
            mode = "custom"
            active_label = "自定义路径"
    return {
        "mode": mode,
        "active_label": active_label,
        "matched_label": matched_label,
        "selected_labels": selected_labels,
        "path_prefixes": path_prefixes,
        "rules": rules,
    }


def _lookup_emby_library_cache(app_mod, emby_sig: str, item: dict):
    """纯读 Emby 角标缓存；有 TMDB ID 未命中时回退检查旧的无 ID 标题键。"""
    key = app_mod.drama_subscriptions.library_key(item)
    cached = app_mod._cache_get(
        app_mod._DRAMA_SUBSCRIPTIONS_CACHE,
        app_mod._DRAMA_SUBSCRIPTIONS_CACHE_LOCK,
        ("emby-library", emby_sig, key),
        300,
    )
    if cached is not None:
        return cached
    if app_mod.drama_subscriptions.positive_int(item.get("tmdb_id")) and item.get("title"):
        fallback_key = f"{item.get('media_type', '')}:0:0:{app_mod.drama_subscriptions._norm(item.get('title'))}"
        return app_mod._cache_get(
            app_mod._DRAMA_SUBSCRIPTIONS_CACHE,
            app_mod._DRAMA_SUBSCRIPTIONS_CACHE_LOCK,
            ("emby-library", emby_sig, fallback_key),
            300,
        )
    return None


def _drama_cfg_from_form(app_mod, base: dict) -> dict:
    drama = dict(base or {})
    form_present = request.form.get("drama_form_present") == "1"

    if form_present or "drama_source" in request.form:
        drama["source"] = app_mod._normalize_drama_sources(request.form.getlist("drama_source"))
    else:
        drama["source"] = app_mod._normalize_drama_sources(drama.get("source", ["calendar"]))

    if "drama_home_url" in request.form:
        drama["home_url"] = (request.form.get("drama_home_url") or "").strip()
    if "drama_post_url" in request.form:
        drama["post_url"] = (request.form.get("drama_post_url") or "").strip()

    # MP 推荐榜入库过滤规则（类别/地区/在播状态多选，逗号分隔白名单，空=该维度不过滤）
    if form_present or "drama_mp_ranking_categories" in request.form:
        drama["mp_ranking_categories"] = ",".join(
            c for c in (v.strip() for v in request.form.getlist("drama_mp_ranking_categories")) if c
        )
    if form_present or "drama_mp_ranking_regions" in request.form:
        drama["mp_ranking_regions"] = ",".join(
            c for c in (v.strip() for v in request.form.getlist("drama_mp_ranking_regions")) if c
        )
    if form_present or "drama_mp_ranking_air_statuses" in request.form:
        drama["mp_ranking_air_statuses"] = ",".join(
            c for c in (v.strip() for v in request.form.getlist("drama_mp_ranking_air_statuses")) if c
        )

    # 自定义源（博客源）入库过滤规则（同样三维白名单，入库时直接砍掉不符合的）
    if form_present or "drama_calendar_categories" in request.form:
        drama["calendar_categories"] = ",".join(
            c for c in (v.strip() for v in request.form.getlist("drama_calendar_categories")) if c
        )
    if form_present or "drama_calendar_regions" in request.form:
        drama["calendar_regions"] = ",".join(
            c for c in (v.strip() for v in request.form.getlist("drama_calendar_regions")) if c
        )
    if form_present or "drama_calendar_air_statuses" in request.form:
        drama["calendar_air_statuses"] = ",".join(
            c for c in (v.strip() for v in request.form.getlist("drama_calendar_air_statuses")) if c
        )

    drama["mp_ranking_min_year"] = app_mod._parse_drama_form_int(
        request.form,
        "drama_mp_ranking_min_year",
        drama.get("mp_ranking_min_year", 0),
        0,
        min_value=0,
    )
    drama["mp_ranking_ended_grace_days"] = app_mod._parse_drama_form_int(
        request.form,
        "drama_mp_ranking_ended_grace_days",
        drama.get("mp_ranking_ended_grace_days", 14),
        14,
        min_value=0,
    )
    if "drama_calendar_whitelist_keywords" in request.form:
        drama["calendar_whitelist_keywords"] = (request.form.get("drama_calendar_whitelist_keywords") or "").strip()
    if "drama_calendar_blacklist_keywords" in request.form:
        drama["calendar_blacklist_keywords"] = (request.form.get("drama_calendar_blacklist_keywords") or "").strip()

    if "drama_exclude_short_drama_present" in request.form:
        drama["exclude_short_drama"] = request.form.get("drama_exclude_short_drama") == "on"
    elif "drama_exclude_short_drama" in request.form:
        drama["exclude_short_drama"] = request.form.get("drama_exclude_short_drama") == "on"
    else:
        drama["exclude_short_drama"] = bool(drama.get("exclude_short_drama", True))

    # 已下线的历史猫眼/豆瓣/env 字段：仅当表单实际提交该字段时才更新，避免保存时静默清空或置 False。
    if "drama_maoyan_url" in request.form:
        drama["maoyan_url"] = (
            (request.form.get("drama_maoyan_url") or "").strip() or "https://piaofang.maoyan.com/box-office?ver=normal"
        )
    if "drama_maoyan_top_n" in request.form:
        drama["maoyan_top_n"] = app_mod._parse_drama_form_int(
            request.form, "drama_maoyan_top_n", drama.get("maoyan_top_n", 0), 0, min_value=0
        )
    if "drama_maoyan_flaresolverr_url" in request.form:
        drama["maoyan_flaresolverr_url"] = (request.form.get("drama_maoyan_flaresolverr_url") or "").strip()
    if "drama_maoyan_dashboard_url" in request.form:
        drama["maoyan_dashboard_url"] = (
            (request.form.get("drama_maoyan_dashboard_url") or "").strip()
            or "https://piaofang.maoyan.com/i/dashboard/movie"
        )
    if "drama_include_maoyan_web_heat" in request.form:
        drama["include_maoyan_web_heat"] = request.form.get("drama_include_maoyan_web_heat") == "on"
    if "drama_maoyan_web_heat_url" in request.form:
        drama["maoyan_web_heat_url"] = (
            (request.form.get("drama_maoyan_web_heat_url") or "").strip() or "https://piaofang.maoyan.com/web-heat"
        )
    if "drama_maoyan_web_heat_top_n" in request.form:
        drama["maoyan_web_heat_top_n"] = app_mod._parse_drama_form_int(
            request.form, "drama_maoyan_web_heat_top_n", drama.get("maoyan_web_heat_top_n", 0), 0, min_value=0
        )
    if "drama_maoyan_web_movie_url" in request.form:
        drama["maoyan_web_movie_url"] = (
            (request.form.get("drama_maoyan_web_movie_url") or "").strip() or "https://piaofang.maoyan.com/web-heat#4"
        )
    if "drama_maoyan_web_movie_top_n" in request.form:
        drama["maoyan_web_movie_top_n"] = app_mod._parse_drama_form_int(
            request.form, "drama_maoyan_web_movie_top_n", drama.get("maoyan_web_movie_top_n", 0), 0, min_value=0
        )
    for kw_field in (
        "maoyan_whitelist_keywords",
        "maoyan_blacklist_keywords",
        "maoyan_web_movie_whitelist_keywords",
        "maoyan_web_movie_blacklist_keywords",
        "douban_whitelist_keywords",
        "douban_blacklist_keywords",
        "douban_asia_whitelist_keywords",
        "douban_asia_blacklist_keywords",
        "douban_domestic_whitelist_keywords",
        "douban_domestic_blacklist_keywords",
        "douban_variety_whitelist_keywords",
        "douban_variety_blacklist_keywords",
        "douban_animation_whitelist_keywords",
        "douban_animation_blacklist_keywords",
    ):
        form_key = f"drama_{kw_field}"
        if form_key in request.form:
            drama[kw_field] = (request.form.get(form_key) or "").strip()

    if "drama_douban_url" in request.form:
        drama["douban_url"] = app_mod._normalize_douban_collection_url(
            (request.form.get("drama_douban_url") or "").strip(),
            fallback_url="https://m.douban.com/subject_collection/tv_american",
        )
    if "drama_douban_top_n" in request.form:
        drama["douban_top_n"] = app_mod._parse_drama_form_int(
            request.form, "drama_douban_top_n", drama.get("douban_top_n", 0), 0, min_value=0
        )
    for top_key in (
        "douban_asia_top_n",
        "douban_domestic_top_n",
        "douban_variety_top_n",
        "douban_animation_top_n",
    ):
        form_key = f"drama_{top_key}"
        if form_key in request.form:
            drama[top_key] = app_mod._parse_drama_form_int(
                request.form,
                form_key,
                drama.get(top_key, drama.get("douban_top_n", 0)),
                0,
                min_value=0,
            )

    if "drama_remove_movie_premiere_after_days" in request.form:
        drama["remove_movie_premiere_after_days"] = app_mod._parse_drama_form_int(
            request.form,
            "drama_remove_movie_premiere_after_days",
            drama.get("remove_movie_premiere_after_days", 365),
            365,
        )
    if "drama_remove_web_movie_after_days" in request.form:
        drama["remove_web_movie_after_days"] = app_mod._parse_drama_form_int(
            request.form,
            "drama_remove_web_movie_after_days",
            drama.get("remove_web_movie_after_days", -1),
            -1,
        )

    drama["remove_finished_after_days"] = app_mod._parse_drama_form_int(
        request.form,
        "drama_remove_finished_after_days",
        drama.get("remove_finished_after_days", -1),
        -1,
    )
    drama["movie_finish_after_days"] = app_mod._parse_drama_form_int(
        request.form,
        "drama_movie_finish_after_days",
        drama.get("movie_finish_after_days", 14),
        14,
        min_value=0,
    )
    if "drama_line_keywords" in request.form:
        drama["line_keywords"] = (request.form.get("drama_line_keywords") or "").strip() or "上线,开播"
    if "drama_title_alias_map" in request.form:
        drama["title_alias_map"] = (request.form.get("drama_title_alias_map") or "").strip()
    if "drama_env_files" in request.form:
        drama["env_files"] = (request.form.get("drama_env_files") or "").strip()
    if "drama_env_key" in request.form:
        drama["env_key"] = (request.form.get("drama_env_key") or "").strip() or "DRAMA_CALENDAR_REGEX"
    if "drama_backup_before_write" in request.form:
        drama["backup_before_write"] = request.form.get("drama_backup_before_write") == "on"
    if form_present or "drama_append_to_whitelist" in request.form:
        drama["append_to_whitelist"] = request.form.get("drama_append_to_whitelist") == "on"
    else:
        drama["append_to_whitelist"] = bool(drama.get("append_to_whitelist", True))
    if "drama_managed_scope_source_only" in request.form:
        drama["managed_scope_source_only"] = request.form.get("drama_managed_scope_source_only") == "on"
    else:
        drama["managed_scope_source_only"] = bool(drama.get("managed_scope_source_only", True))

    drama = app_mod._drama_linkage_cfg_from_form(drama, request.form)

    if form_present or "drama_auto_sync_enabled" in request.form:
        drama["auto_sync_enabled"] = request.form.get("drama_auto_sync_enabled") == "on"
    else:
        drama["auto_sync_enabled"] = bool(drama.get("auto_sync_enabled", False))
    drama["auto_sync_interval_minutes"] = app_mod._parse_drama_form_int(
        request.form,
        "drama_auto_sync_interval_minutes",
        drama.get("auto_sync_interval_minutes", 60),
        60,
        min_value=1,
    )
    if form_present or "drama_auto_sync_cron_expr" in request.form:
        cron_expr = (request.form.get("drama_auto_sync_cron_expr") or "").strip()
        if cron_expr and not app_mod._cron_expr_valid(cron_expr):
            flash("Cron 表达式无效，已自动改为按分钟间隔执行。", "warning")
            cron_expr = ""
        drama["auto_sync_cron_expr"] = cron_expr
    if request.form.get("drama_emby_path_prefixes_present") == "1":
        emby_gap_fill = dict(drama.get("emby_gap_fill") or {})
        emby_gap_fill["path_prefixes"] = (request.form.get("drama_emby_path_prefixes") or "").strip()
        drama["emby_gap_fill"] = emby_gap_fill
    return drama


def _handle_add_custom_tv_category(app_mod, config: dict):
    raw_name = (request.form.get("custom_category_name") or "").strip()
    raw_keywords = (request.form.get("custom_category_keywords") or "").strip()
    if not raw_name:
        flash("自定义分类名不能为空。", "warning")
        return redirect(url_for("drama_calendar_settings"))
    tag = app_mod._normalize_custom_source_tag(raw_name)
    if not tag:
        flash("自定义分类名无效。", "warning")
        return redirect(url_for("drama_calendar_settings"))

    keywords = [part.strip() for part in re.split(r"[\n,，]+", raw_keywords) if (part or "").strip()]
    if not keywords:
        flash("请至少填写一个关键词。", "warning")
        return redirect(url_for("drama_calendar_settings"))

    library_data = app_mod.drama_library.load_library(app_mod.DRAMA_LIBRARY_FILE)
    added_custom_titles_for_mp = []
    for kw in keywords:
        existing = app_mod.drama_library.find_item_by_title(library_data, kw)
        if existing is None:
            added_custom_titles_for_mp.append(kw)
        app_mod.drama_library.upsert_item(library_data, kw, source=tag)
    if app_mod.drama_library.save_library(library_data, app_mod.DRAMA_LIBRARY_FILE):
        flash(f"已新增自定义分类：{raw_name}（{len(keywords)} 条）", "success")
    else:
        flash("写入 drama_library.json 失败。", "error")
        return redirect(url_for("drama_calendar_settings"))

    if added_custom_titles_for_mp:
        try:
            app_mod._sync_added_titles_to_moviepilot(
                added_custom_titles_for_mp,
                config.get("drama_calendar", {}) if isinstance(config, dict) else {},
                trigger="tv-custom-add",
            )
        except Exception:
            pass
    return None


def _sync_custom_and_changed_titles(app_mod, config: dict, library_data: dict, before_titles: list, after_titles: list, trigger: str):
    added_for_mp = app_mod._collect_added_titles(before_titles, after_titles)
    removed_for_mp = app_mod._collect_removed_titles(before_titles, after_titles)
    custom_titles_for_mp = [
        str(item.get("title") or "").strip()
        for item in app_mod.drama_library.active_items(library_data)
        if any(app_mod._is_custom_source_tag(s) for s in (item.get("sources") or []))
    ]
    confirm_for_mp = app_mod._collect_added_titles([], list(added_for_mp) + custom_titles_for_mp)
    drama_cfg = config.get("drama_calendar", {}) if isinstance(config, dict) else {}
    if confirm_for_mp:
        try:
            app_mod._sync_added_titles_to_moviepilot(confirm_for_mp, drama_cfg, trigger=trigger)
        except Exception:
            pass
    if removed_for_mp:
        try:
            app_mod._sync_removed_titles_to_moviepilot(removed_for_mp, drama_cfg, trigger=trigger)
        except Exception:
            pass


def _handle_update_drama_env_titles(app_mod, config: dict):
    group_ids = request.form.getlist("env_group_id")
    if not group_ids:
        flash("没有可更新的条目。", "warning")
        return

    library_data = app_mod.drama_library.load_library(app_mod.DRAMA_LIBRARY_FILE)
    current_titles = [
        str(it.get("title") or "").strip() for it in app_mod.drama_library.active_items(library_data)
    ]
    before_count = len(current_titles)

    edited_groups: dict = {}
    has_valid_group = False
    for gid in group_ids:
        tag = (request.form.get(f"group_tag_{gid}") or "").strip() or "manual"
        titles_key = f"titles_{gid}"
        titles_list_key = f"title_{gid}[]"
        group_titles = None
        if titles_key in request.form:
            group_titles = [
                p.strip() for p in re.split(r"[\n,，]+", request.form.get(titles_key) or "") if p.strip()
            ]
        elif titles_list_key in request.form:
            orig_list = request.form.getlist(f"orig_{gid}[]")
            title_list = request.form.getlist(titles_list_key)
            remove_list = set(request.form.getlist(f"remove_{gid}[]"))
            group_titles = []
            for orig, new in zip(orig_list, title_list):
                if orig in remove_list:
                    continue
                value = (new or "").strip()
                if value:
                    group_titles.append(value)
        if group_titles is None:
            continue
        has_valid_group = True
        seen = set()
        dedup = []
        for t in group_titles:
            norm = app_mod._normalize_title_for_match(t)
            if norm and norm not in seen:
                seen.add(norm)
                dedup.append(t)
        edited_groups[tag] = dedup

    if not has_valid_group:
        flash("没有可更新的条目。", "warning")
        return

    for tag, new_titles in edited_groups.items():
        new_norms = {app_mod._normalize_title_for_match(t) for t in new_titles}
        new_norms.discard("")
        for item in list(library_data.get("items") or []):
            if not isinstance(item, dict):
                continue
            srcs = [str(s or "").strip() for s in (item.get("sources") or []) if str(s or "").strip()]
            if tag not in srcs:
                continue
            item_norms = {app_mod._normalize_title_for_match(item.get("title"))}
            item_norms.update(app_mod._normalize_title_for_match(a) for a in (item.get("aliases") or []))
            if item_norms & new_norms:
                continue
            remaining = [s for s in srcs if s != tag]
            if remaining:
                item["sources"] = remaining
            else:
                library_data["items"].remove(item)
        for t in new_titles:
            app_mod.drama_library.upsert_item(library_data, t, source=tag)

    after_titles = [
        str(it.get("title") or "").strip() for it in app_mod.drama_library.active_items(library_data)
    ]
    after_count = len(after_titles)
    if app_mod.drama_library.save_library(library_data, app_mod.DRAMA_LIBRARY_FILE):
        flash(f"追剧名单已更新（{before_count} → {after_count}）。", "success")
        ts = time.strftime("%Y-%m-%d %H:%M:%S")
        app_mod._append_drama_calendar_log([
            f"[{ts}] [INFO] [DRAMA][TV-EDIT] {app_mod.DRAMA_LIBRARY_FILE} {before_count}->{after_count}",
        ])
        _sync_custom_and_changed_titles(app_mod, config, library_data, current_titles, after_titles, "tv-edit")
    else:
        flash("写入 drama_library.json 失败。", "error")
        ts = time.strftime("%Y-%m-%d %H:%M:%S")
        app_mod._append_drama_calendar_log([
            f"[{ts}] [ERROR] [DRAMA][TV-EDIT] 写入失败: {app_mod.DRAMA_LIBRARY_FILE}",
        ])


def _handle_update_drama_library_items(app_mod, config: dict):
    orig_list = request.form.getlist("orig[]")
    title_list = request.form.getlist("title[]")
    remove_set = set(request.form.getlist("remove[]"))
    add_raw = request.form.get("add_titles") or ""
    add_titles = [p.strip() for p in re.split(r"[\n,，]+", add_raw) if p.strip()]

    library_data = app_mod.drama_library.load_library(app_mod.DRAMA_LIBRARY_FILE)
    before_titles = [
        str(it.get("title") or "").strip() for it in app_mod.drama_library.active_items(library_data)
    ]
    before_count = len(before_titles)

    renamed = 0
    conflicts = 0
    items_list = library_data.setdefault("items", [])
    for orig, new in zip(orig_list, title_list):
        orig = (orig or "").strip()
        new = (new or "").strip()
        if not orig:
            continue
        item = app_mod.drama_library.find_item_by_title(library_data, orig)
        if not item:
            continue
        if orig in remove_set:
            if item in items_list:
                items_list.remove(item)
        elif new and new != orig:
            new_norm = app_mod.drama_library.normalize_title(new)
            item_mtype = str(item.get("media_type") or "")
            conflict = False
            for other in items_list:
                if other is item or not isinstance(other, dict):
                    continue
                other_mtype = str(other.get("media_type") or "")
                if item_mtype and other_mtype and item_mtype != other_mtype:
                    continue
                other_norms = {app_mod.drama_library.normalize_title(other.get("title"))}
                other_norms.update(app_mod.drama_library.normalize_title(a) for a in (other.get("aliases") or []))
                if new_norm and new_norm in other_norms:
                    conflict = True
                    break
            if conflict:
                conflicts += 1
            else:
                item["title"] = new
                renamed += 1

    for t in add_titles:
        app_mod.drama_library.upsert_item(library_data, t, source="manual")

    after_titles = [
        str(it.get("title") or "").strip() for it in app_mod.drama_library.active_items(library_data)
    ]
    after_count = len(after_titles)
    if app_mod.drama_library.save_library(library_data, app_mod.DRAMA_LIBRARY_FILE):
        conflict_tip = f"，跳过重名 {conflicts} 条" if conflicts else ""
        flash(f"追剧大名单已更新（{before_count} → {after_count}，改名 {renamed} 条{conflict_tip}）。", "success" if not conflicts else "warning")
        ts = time.strftime("%Y-%m-%d %H:%M:%S")
        app_mod._append_drama_calendar_log([
            f"[{ts}] [INFO] [DRAMA][LIB-EDIT] {app_mod.DRAMA_LIBRARY_FILE} {before_count}->{after_count} renamed={renamed} conflicts={conflicts}",
        ])
        _sync_custom_and_changed_titles(app_mod, config, library_data, before_titles, after_titles, "lib-edit")
    else:
        flash("写入 drama_library.json 失败。", "error")


def _execute_backfill_tv_filters_sources(app_mod, drama_cfg: dict) -> dict:
    result = {"ok": False, "summary": "", "message": ""}
    if not app_mod._DRAMA_RUN_LOCK.acquire(blocking=False):
        result["message"] = app_mod.DRAMA_RUN_BUSY_MESSAGE
        app_mod._set_drama_scheduler_state(
            running=False,
            last_run_at=app_mod._format_scheduler_ts(time.time()),
            last_status="warning",
            last_message=app_mod.DRAMA_RUN_BUSY_MESSAGE,
        )
        return result
    try:
        ts = time.strftime("%Y-%m-%d %H:%M:%S")
        app_mod._append_drama_calendar_log([
            f"[{ts}] [INFO] [DRAMA][BACKFILL] 开始后台联网回填分类",
        ])
        ok, source_map, err = app_mod._run_drama_calendar_source_map(drama_cfg)
        if not ok:
            msg = f"回填失败：{err}"
            app_mod._append_drama_calendar_log([f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [ERROR] [DRAMA][BACKFILL] {msg}"])
            app_mod._set_drama_scheduler_state(
                running=False,
                last_run_at=app_mod._format_scheduler_ts(time.time()),
                last_status="error",
                last_message=msg,
            )
            result["message"] = msg
            return result
        if not source_map:
            msg = "未获取到来源数据，无法回填分类。"
            app_mod._append_drama_calendar_log([f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [WARN] [DRAMA][BACKFILL] {msg}"])
            app_mod._set_drama_scheduler_state(
                running=False,
                last_run_at=app_mod._format_scheduler_ts(time.time()),
                last_status="warning",
                last_message=msg,
            )
            result["message"] = msg
            return result

        library_data = app_mod.drama_library.load_library(app_mod.DRAMA_LIBRARY_FILE)
        tagged = {}
        for tag, titles in (source_map or {}).items():
            if not isinstance(titles, list):
                continue
            tag_name = str(tag or "").strip() or "manual"
            count = 0
            for t in titles:
                item = app_mod.drama_library.find_item_by_title(library_data, t)
                if item is None:
                    continue
                srcs = item.setdefault("sources", [])
                if tag_name not in srcs:
                    srcs.append(tag_name)
                    count += 1
            if count:
                tagged[tag_name] = count
        if not tagged:
            msg = "未匹配到可分类的剧名，请稍后重试。"
            app_mod._append_drama_calendar_log([f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [INFO] [DRAMA][BACKFILL] {msg}"])
            app_mod._set_drama_scheduler_state(
                running=False,
                last_run_at=app_mod._format_scheduler_ts(time.time()),
                last_status="warning",
                last_message=msg,
            )
            result["message"] = msg
            return result

        app_mod.drama_library.save_library(library_data, app_mod.DRAMA_LIBRARY_FILE)
        summary = " / ".join(f"{app_mod._label_for_source_tag(tag)} +{n}" for tag, n in tagged.items())
        msg = f"已回填分类：{summary}"
        app_mod._append_drama_calendar_log([
            f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [INFO] [DRAMA][TV-EDIT] 已回填分类 {summary}",
        ])
        app_mod._set_drama_scheduler_state(
            running=False,
            last_run_at=app_mod._format_scheduler_ts(time.time()),
            last_status="success",
            last_message=msg,
            last_summary={"extract": "", "removed": "无", "result": "回填分类完成"},
        )
        result.update(ok=True, summary=summary, message=msg)
        return result
    except Exception as exc:
        msg = f"回填分类异常：{exc}"
        app_mod._append_drama_calendar_log([f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [ERROR] [DRAMA][BACKFILL] {msg}"])
        app_mod._set_drama_scheduler_state(
            running=False,
            last_run_at=app_mod._format_scheduler_ts(time.time()),
            last_status="error",
            last_message=msg,
        )
        result["message"] = msg
        return result
    finally:
        app_mod._DRAMA_RUN_LOCK.release()


def _handle_backfill_tv_filters_sources(app_mod, config: dict):
    drama_cfg = copy.deepcopy(config.get("drama_calendar", {}) if isinstance(config, dict) else {})
    with _DRAMA_MANUAL_LAUNCH_LOCK:
        if app_mod._DRAMA_RUN_LOCK.locked() or bool(app_mod.get_drama_scheduler_state().get("running")):
            flash(app_mod.DRAMA_RUN_BUSY_MESSAGE, "warning")
            return False
        app_mod._set_drama_scheduler_state(
            running=True,
            last_message="正在后台联网回填分类...",
            last_summary={"extract": "...", "removed": "...", "result": "回填分类中..."},
        )
        try:
            _spawn_drama_background_thread(
                _execute_backfill_tv_filters_sources,
                args=(app_mod, drama_cfg),
                name="drama-backfill-sources",
            )
        except Exception as exc:
            app_mod._set_drama_scheduler_state(running=False, last_status="error", last_message=f"启动回填失败：{exc}")
            flash(f"启动回填分类任务失败：{exc}", "error")
            return False
    flash("已提交后台联网回填分类任务，页面顶部状态卡和日志页将自动更新结果。", "info")
    return True


def _execute_drama_calendar_run(app_mod, drama_cfg: dict, *, dry_run: bool, trigger: str = "manual") -> dict:
    run_label = "预览" if dry_run else "写入"
    try:
        ok, out, err = app_mod._run_drama_calendar_update(drama_cfg, dry_run=dry_run, trigger=trigger)
        output_lines = [ln for ln in (out or "").splitlines() if ln.strip()]
        err_lines = [ln for ln in (err or "").splitlines() if ln.strip()]
        summary_items = app_mod._build_drama_summary_items(output_lines, err_lines, ok=ok, dry_run=dry_run)

        if ok:
            summary = app_mod._summarize_drama_output_lines(output_lines, prefer_write=not dry_run, max_parts=6) or "无输出"
            prune_info = app_mod._prune_tv_filters_finished_titles(
                drama_cfg,
                trigger="preview" if dry_run else trigger,
                **({"dry_run": True} if dry_run else {}),
            )
            removed_auto = int(prune_info.get("removed") or 0)
            prune_items = prune_info.get("items") or []
            prune_status = prune_info.get("status") or ""
            prune_message = prune_info.get("message") or ""
            if prune_status == "skipped":
                prune_mode = "skipped"
                prune_at = ""
            else:
                prune_mode = "preview" if dry_run else "apply"
                prune_at = app_mod._format_scheduler_ts(time.time())
            if removed_auto > 0:
                prune_text = f"预计清理 {removed_auto}" if dry_run else f"自动清理 {removed_auto}"
                current_removed = summary_items.get("removed") if isinstance(summary_items, dict) else ""
                if current_removed and current_removed != "无":
                    summary_items["removed"] = f"{current_removed} / {prune_text}"
                else:
                    summary_items["removed"] = prune_text
                summary = f"{summary} / {prune_text}"
            if not dry_run:
                try:
                    app_mod._queue_emby_badge_refresh_all(force=True)
                except Exception:
                    pass
            app_mod._set_drama_scheduler_state(
                running=False,
                last_run_at=app_mod._format_scheduler_ts(time.time()),
                last_status="success",
                last_message=summary,
                last_summary=summary_items,
                last_prune_items=prune_items,
                last_prune_count=removed_auto,
                last_prune_mode=prune_mode,
                last_prune_status=prune_status,
                last_prune_message=prune_message,
                last_prune_at=prune_at,
            )
            return {"ok": True, "status": "success", "summary": summary, "summary_items": summary_items}
        if (err or "").strip() == app_mod.DRAMA_RUN_BUSY_MESSAGE:
            app_mod._set_drama_scheduler_state(
                running=False,
                last_run_at=app_mod._format_scheduler_ts(time.time()),
                last_status="warning",
                last_message=app_mod.DRAMA_RUN_BUSY_MESSAGE,
                last_summary={"extract": "", "removed": "", "result": "已有任务运行"},
                last_prune_items=[],
                last_prune_count=0,
                last_prune_mode="",
                last_prune_status="",
                last_prune_message="",
                last_prune_at="",
            )
            return {"ok": False, "status": "warning", "summary": app_mod.DRAMA_RUN_BUSY_MESSAGE}
        summary_out = " | ".join(output_lines[:4]) if output_lines else ""
        summary_err = " | ".join(err_lines[:4]) if err_lines else "未知错误"
        message = (summary_out + " " + summary_err).strip()
        app_mod._set_drama_scheduler_state(
            running=False,
            last_run_at=app_mod._format_scheduler_ts(time.time()),
            last_status="error",
            last_message=message,
            last_summary=summary_items,
            last_prune_items=[],
            last_prune_count=0,
            last_prune_mode="",
            last_prune_status="",
            last_prune_message="",
            last_prune_at="",
        )
        return {"ok": False, "status": "error", "summary": message, "summary_items": summary_items}
    except Exception as exc:
        message = f"{run_label}任务异常：{exc}"
        try:
            app_mod._append_drama_calendar_log([
                f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [ERROR] [DRAMA] {message}"
            ])
        except Exception:
            pass
        app_mod._set_drama_scheduler_state(
            running=False,
            last_run_at=app_mod._format_scheduler_ts(time.time()),
            last_status="error",
            last_message=message,
            last_summary={"extract": "", "removed": "", "result": f"{run_label}异常"},
        )
        return {"ok": False, "status": "error", "summary": message}
    finally:
        app_mod._set_drama_scheduler_state(running=False)


def _handle_run_drama_calendar(app_mod, config: dict):
    drama_cfg = config.get("drama_calendar", {}) if isinstance(config, dict) else {}
    run_mode = (request.form.get("run_mode") or "preview").strip().lower()
    dry_run = run_mode != "apply"
    effective_cfg = drama_cfg
    if request.form.get("drama_form_present") == "1" or request.form.get("drama_source") is not None:
        effective_cfg = _drama_cfg_from_form(app_mod, drama_cfg)
        # 预览模式严格只用内存中的临时配置执行，不写回 config.json。
        if not dry_run:
            config["drama_calendar"] = effective_cfg
            app_mod.save_config(config)

    run_label = "预览" if dry_run else "写入"
    with _DRAMA_MANUAL_LAUNCH_LOCK:
        if app_mod._DRAMA_RUN_LOCK.locked() or bool(app_mod.get_drama_scheduler_state().get("running")):
            flash(app_mod.DRAMA_RUN_BUSY_MESSAGE, "warning")
            return False
        app_mod._set_drama_scheduler_state(
            running=True,
            last_message=f"正在后台执行{run_label}...",
            last_summary={"extract": "...", "removed": "...", "result": f"{run_label}中..."},
        )
        try:
            _spawn_drama_background_thread(
                _execute_drama_calendar_run,
                args=(app_mod, copy.deepcopy(effective_cfg)),
                kwargs={"dry_run": dry_run, "trigger": "manual"},
                name=f"drama-manual-{'preview' if dry_run else 'apply'}",
            )
        except Exception as exc:
            app_mod._set_drama_scheduler_state(
                running=False,
                last_status="error",
                last_message=f"启动{run_label}任务失败：{exc}",
            )
            flash(f"启动{run_label}任务失败：{exc}", "error")
            return False

    if dry_run:
        flash("已提交后台预览任务（不会修改配置），页面顶部状态卡和日志页将自动更新结果。", "info")
    else:
        flash("已提交后台写入任务，页面顶部状态卡和日志页将自动更新结果。", "info")
    return True


def register_drama_routes(flask_app, app_mod) -> None:
    @flask_app.route("/drama_calendar", methods=["GET", "POST"])
    @app_mod.login_required
    def drama_calendar_settings():
        config = app_mod.load_config()
        if request.method == "POST":
            action_values = request.form.getlist("action")
            action = (action_values[-1] if action_values else request.form.get("action") or "").strip()

            if action == "update_drama_calendar_settings":
                old_drama = config.get("drama_calendar", {}) if isinstance(config.get("drama_calendar"), dict) else {}
                old_path_prefixes = str(((old_drama.get("emby_gap_fill") or {})).get("path_prefixes") or "").strip()
                drama = _drama_cfg_from_form(app_mod, old_drama)
                config["drama_calendar"] = drama
                app_mod.save_config(config)
                app_mod._ensure_drama_scheduler_started()
                app_mod._ensure_emby_gap_fill_scheduler_started()
                new_emby_cfg = drama.get("emby_gap_fill") or {}
                new_path_prefixes = str(new_emby_cfg.get("path_prefixes") or "").strip()
                drive_tip = ""
                if new_path_prefixes != old_path_prefixes and new_emby_cfg.get("base_url") and new_emby_cfg.get("api_key"):
                    try:
                        app_mod._queue_emby_badge_refresh_all(force=True)
                        drive_tip = "；入库统计网盘已变更，已触发 Emby 角标重算"
                    except Exception:
                        pass
                auto_tip = "已开启" if bool(drama.get("auto_sync_enabled")) else "未开启"
                plan_tip = (
                    f"Cron: {drama.get('auto_sync_cron_expr')}"
                    if drama.get("auto_sync_cron_expr")
                    else f"间隔 {int(drama.get('auto_sync_interval_minutes', 60) or 60)} 分钟"
                )
                flash(f"追剧日历配置已保存。自动抓取：{auto_tip}（{plan_tip}）{drive_tip}", "success")
            elif action == "add_custom_tv_category":
                early_resp = _handle_add_custom_tv_category(app_mod, config)
                if early_resp is not None:
                    return early_resp
            elif action == "update_drama_env_titles":
                _handle_update_drama_env_titles(app_mod, config)
            elif action == "update_drama_library_items":
                _handle_update_drama_library_items(app_mod, config)
            elif action == "backfill_tv_filters_sources":
                _handle_backfill_tv_filters_sources(app_mod, config)
            elif action == "run_drama_calendar":
                _handle_run_drama_calendar(app_mod, config)
            elif action == "run_emby_gap_fill":
                flash("Emby 补缺操作已集中到 Emby 管理页。", "info")
                return redirect(url_for("emby_manage", tab="settings"))
            elif action == "list_emby_gap_fill":
                flash("Emby 查漏操作已集中到 Emby 管理页。", "info")
                return redirect(url_for("emby_manage", tab="settings"))
            elif action == "submit_emby_gap_item":
                flash("单项 Emby 补缺提交已集中到 Emby 管理页。", "info")
                return redirect(url_for("emby_manage", tab="settings"))
            elif action == "clear_drama_calendar_env":
                ok, _success_paths, errors = app_mod._clear_drama_calendar_tv_filters()
                if ok:
                    flash("已清空追剧总名单（drama_library.json）。", "success")
                else:
                    flash(f"清空失败：{' | '.join(errors[:3])}", "error")
            else:
                flash("未识别的提交操作，请刷新页面后重试（如刚升级代码请重启 Web 服务）。", "warning")

            return redirect(url_for("drama_calendar_settings"))

        env_edit_sources, env_edit_errors = app_mod._build_tv_filters_edit_view()
        drama_library_merged = app_mod._build_drama_library_merged_view()
        emby_drive_scope = _build_emby_drive_scope_view(app_mod, config.get("drama_calendar") or {})
        return render_template(
            "drama_calendar.html",
            config=config,
            scheduler_state=app_mod.get_drama_scheduler_state(),
            env_edit_sources=env_edit_sources,
            env_edit_errors=env_edit_errors,
            drama_library_merged=drama_library_merged,
            emby_drive_scope=emby_drive_scope,
        )

    @flask_app.route("/api/drama_calendar/library_items", methods=["GET"])
    @app_mod.login_required
    def drama_library_items_api():
        merged = app_mod._build_drama_library_merged_view()
        return jsonify({
            "success": True,
            "items": merged.get("items") or [],
            "source_tags": merged.get("source_tags") or [],
        })

    @flask_app.route("/api/drama_calendar/subscriptions")
    @app_mod.login_required
    def drama_subscription_data():
        """海报墙数据：以本机追剧总名单为准，MP 订阅数据富化海报/ID，缺的在后台走 TMDB。"""
        drama_cfg = app_mod.load_config().get("drama_calendar") or {}
        merged = app_mod._build_drama_library_merged_view()
        mp_cards = app_mod._moviepilot_subscription_cards_cached(drama_cfg)
        mp_by_tmdb, mp_by_title = {}, {}
        for card in mp_cards:
            if card.get("tmdb_id"):
                mp_by_tmdb.setdefault((card.get("media_type"), card["tmdb_id"]), card)
            norm = app_mod.drama_subscriptions._norm(card.get("title"))
            if norm:
                mp_by_title.setdefault(norm, card)
        items = []
        remove_days = app_mod._drama_cfg_int(drama_cfg, "remove_finished_after_days", -1)
        now_ts = time.time()
        for it in merged["items"]:
            media_type = it.get("media_type") or ""
            if not media_type:
                media_type = "movie" if it.get("category") == "movie" else "tv"
            tmdb_id = it.get("tmdbid") or 0
            mp = None
            if tmdb_id:
                mp = mp_by_tmdb.get((media_type, tmdb_id))
                if mp is None:
                    for (_kind, tid), card in mp_by_tmdb.items():
                        if tid == tmdb_id:
                            mp = card
                            break
            if mp is None:
                mp = mp_by_title.get(app_mod.drama_subscriptions._norm(it["title"]))
            if mp and not tmdb_id and mp.get("tmdb_id"):
                tmdb_id = mp["tmdb_id"]
            prune_in_days = None
            if it.get("status") == "finished" and remove_days >= 0 and it.get("finished_at"):
                try:
                    finished_ts = time.mktime(time.strptime(str(it["finished_at"])[:19], "%Y-%m-%d %H:%M:%S"))
                    prune_in_days = max(0, remove_days - int((now_ts - finished_ts) // 86400))
                except Exception:
                    prune_in_days = None
            items.append({
                "title": it["title"],
                "media_type": media_type,
                "category": it.get("category") or "",
                "year": (it.get("year") or (mp.get("year") if mp else "") or ""),
                "season": 0,
                "tmdb_id": tmdb_id,
                "tmdb_url": f"https://www.themoviedb.org/{media_type}/{tmdb_id}" if tmdb_id else "",
                "poster": it.get("poster") or ((mp.get("poster") or "") if mp else ""),
                "total_episode": (
                    0
                    if mp and media_type == "tv" and app_mod.drama_subscriptions.positive_int(mp.get("season")) >= 2
                    else app_mod.drama_subscriptions.positive_int((mp or {}).get("total_episode"))
                ),
                "aliases": it.get("aliases") or [],
                "prune_in_days": prune_in_days,
                "sources": it.get("sources") or [],
                "source_labels": [app_mod._short_source_label(t) for t in dict.fromkeys(it.get("sources") or [])],
                "status": it.get("status") or "",
                "region": it.get("region") or "",
                "first_air_date": it.get("first_air_date") or "",
                "last_air_date": it.get("last_air_date") or "",
                "air_status": it.get("air_status") or "",
            })
        api_key = str(drama_cfg.get("tmdb_api_key") or os.environ.get("TMDB_API_KEY") or "").strip()
        try:
            _emby_cfg = drama_cfg.get("emby_gap_fill") or {}
            _emby_base = str(_emby_cfg.get("base_url") or "").strip().rstrip("/")
            _emby_key = str(_emby_cfg.get("api_key") or "").strip()
            if _emby_base and _emby_key and items:
                app_mod._load_drama_poster_disk_cache()
                _emby_sig = hashlib.sha256(
                    json.dumps([_emby_base, _emby_key, _emby_cfg.get("user_id"), _emby_cfg.get("path_prefixes") or ""]).encode()
                ).hexdigest()
                for it in items:
                    _cached = _lookup_emby_library_cache(app_mod, _emby_sig, it)
                    if _cached is not None:
                        it["library"] = _cached
        except Exception:
            pass
        if api_key and items:
            app_mod._load_drama_poster_disk_cache()
            language = str(drama_cfg.get("tmdb_language") or "zh-CN")
            key_digest = hashlib.sha256(api_key.encode()).hexdigest()
            for it in items:
                if it["poster"]:
                    continue
                aliases = tuple(a for a in (it.get("aliases") or []) if a)[:5]
                key = ("poster", key_digest, language, it["title"], it["media_type"], it["tmdb_id"], it["year"], aliases)
                cached = app_mod._cache_get(
                    app_mod._DRAMA_SUBSCRIPTIONS_CACHE, app_mod._DRAMA_SUBSCRIPTIONS_CACHE_LOCK, key, 6 * 3600
                )
                if cached is not None:
                    if cached.get("poster"):
                        it["poster"] = cached["poster"]
                    if cached.get("tmdb_id"):
                        it["tmdb_id"] = cached["tmdb_id"]
                    if cached.get("year") and not it["year"]:
                        it["year"] = cached["year"]
                    if cached.get("media_type"):
                        it["media_type"] = cached["media_type"]
                    if cached.get("tmdb_url"):
                        it["tmdb_url"] = cached["tmdb_url"]
                else:
                    app_mod._queue_poster_prefetch(
                        key, api_key, language, it["title"], it["media_type"], it["tmdb_id"], it["year"], aliases
                    )
        return jsonify(
            success=True,
            items=items,
            source="local",
            source_label="追剧总名单",
            source_tags=merged["source_tags"],
            message="",
            tmdb_configured=bool(api_key),
        )

    @flask_app.route("/api/drama_calendar/library_status", methods=["POST"])
    @app_mod.login_required
    def drama_subscription_library_status():
        payload = request.get_json(silent=True) or {}
        items = payload.get("items") if isinstance(payload, dict) else None
        if not isinstance(items, list) or len(items) > 200 or any(not isinstance(item, dict) for item in items):
            return jsonify(success=False, message="订阅列表格式错误"), 400
        cleaned = [{
            "media_type": app_mod.drama_subscriptions.media_type(item.get("media_type")),
            "tmdb_id": app_mod.drama_subscriptions.positive_int(item.get("tmdb_id")),
            "season": app_mod.drama_subscriptions.positive_int(item.get("season")),
            "total_episode": min(10000, app_mod.drama_subscriptions.positive_int(item.get("total_episode"))),
            "title": str(item.get("title") or "").strip()[:200],
        } for item in items]
        config = app_mod.load_config()
        emby_cfg = (config.get("drama_calendar") or {}).get("emby_gap_fill") or {}
        base_url = str(emby_cfg.get("base_url") or "").strip().rstrip("/")
        api_key = str(emby_cfg.get("api_key") or "").strip()
        states = {}
        if not base_url or not api_key:
            for item in cleaned:
                states[app_mod.drama_subscriptions.library_key(item)] = {
                    "state": "unknown",
                    "label": "Emby 未配置",
                    "episodes": [],
                    "count": 0,
                }
            return jsonify(success=True, states=states)
        signature = hashlib.sha256(
            json.dumps([base_url, api_key, emby_cfg.get("user_id"), emby_cfg.get("path_prefixes") or ""]).encode()
        ).hexdigest()
        app_mod._load_drama_poster_disk_cache()
        for item in cleaned:
            key = app_mod.drama_subscriptions.library_key(item)
            cached = _lookup_emby_library_cache(app_mod, signature, item)
            if cached is not None:
                states[key] = cached
            else:
                states[key] = {"state": "unknown", "label": "等待调度自动刷新", "episodes": [], "count": 0}
        return jsonify(success=True, states=states, pending=0)

    @flask_app.route("/api/drama_calendar/subscription_poster")
    @app_mod.login_required
    def drama_subscription_poster():
        drama_cfg = app_mod.load_config().get("drama_calendar") or {}
        api_key = str(drama_cfg.get("tmdb_api_key") or os.environ.get("TMDB_API_KEY") or "").strip()
        language = str(drama_cfg.get("tmdb_language") or "zh-CN")
        title = str(request.args.get("title") or "").strip()[:200]
        kind = app_mod.drama_subscriptions.media_type(request.args.get("media_type"))
        tmdb_id = app_mod.drama_subscriptions.positive_int(request.args.get("tmdb_id"))
        year = str(request.args.get("year") or "").strip()
        year = year if re.fullmatch(r"\d{4}", year) else ""
        try:
            aliases = [str(a or "").strip()[:200] for a in (json.loads(request.args.get("aliases") or "[]") or [])]
            aliases = tuple(a for a in aliases if a)[:5]
        except Exception:
            aliases = ()
        if not title and not (kind and tmdb_id):
            return jsonify(success=False, message="缺少订阅名称"), 400
        if not api_key:
            return jsonify(
                success=True, poster="", tmdb_id=0, tmdb_url="", media_type=kind, year=year, message="未配置 TMDB API Key"
            )
        app_mod._load_drama_poster_disk_cache()
        key = ("poster", hashlib.sha256(api_key.encode()).hexdigest(), language, title, kind, tmdb_id, year, aliases)
        cached = app_mod._cache_get(
            app_mod._DRAMA_SUBSCRIPTIONS_CACHE, app_mod._DRAMA_SUBSCRIPTIONS_CACHE_LOCK, key, 6 * 3600
        )
        if cached is not None:
            return jsonify(success=True, **cached)
        queued = app_mod._queue_poster_prefetch(key, api_key, language, title, kind, tmdb_id, year, aliases)
        return jsonify(
            success=True,
            poster="",
            tmdb_id=0,
            tmdb_url="",
            media_type=kind,
            year=year,
            message="海报加载中" if queued else "暂无匹配海报",
            pending=bool(queued),
        )

    @flask_app.route("/api/drama_calendar/blacklist", methods=["GET", "POST"])
    @app_mod.login_required
    def drama_subscription_blacklist():
        """追剧黑名单：拉黑的标题/tmdbid 不再被任何来源刷新回名单，直到移出黑名单。"""
        data = app_mod.drama_library.load_library(app_mod.DRAMA_LIBRARY_FILE)
        if request.method == "GET":
            entries = [e for e in (data.get("blacklist") or []) if isinstance(e, dict)]
            return jsonify(
                success=True,
                items=[{
                    "title": str(e.get("title") or ""),
                    "tmdb_id": e.get("tmdbid") or 0,
                    "media_type": e.get("media_type") or "",
                    "added_at": e.get("added_at") or "",
                } for e in entries],
            )
        payload = request.get_json(silent=True) or {}
        action = str(payload.get("action") or "").strip().lower()
        title = str(payload.get("title") or "").strip()[:200]
        tmdb_id = app_mod.drama_subscriptions.positive_int(payload.get("tmdb_id"))
        media_type = app_mod.drama_subscriptions.media_type(payload.get("media_type"))
        if not title:
            return jsonify(success=False, message="缺少标题"), 400
        if action == "add":
            app_mod.drama_library.add_to_blacklist(data, title, tmdbid=tmdb_id, media_type=media_type)
            removed = app_mod.drama_library.remove_items(data, titles=[title], tmdbids=[tmdb_id] if tmdb_id else None)
            if not app_mod.drama_library.save_library(data, app_mod.DRAMA_LIBRARY_FILE):
                return jsonify(success=False, message="写入 drama_library.json 失败"), 500
            if removed:
                try:
                    app_mod._sync_removed_titles_to_moviepilot(
                        [str(it.get("title") or "") for it in removed],
                        (app_mod.load_config().get("drama_calendar") or {}),
                        trigger="blacklist",
                    )
                except Exception:
                    pass
            app_mod._append_drama_calendar_log([
                f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [INFO] [DRAMA][BLACKLIST] 拉黑「{title}」，同步移除名单 {len(removed)} 项"
            ])
            return jsonify(
                success=True,
                removed=len(removed),
                message=f"已将「{title}」加入黑名单" + ("，并从名单移除" if removed else ""),
            )
        if action == "remove":
            removed = app_mod.drama_library.remove_from_blacklist(data, title=title, tmdbid=tmdb_id or None)
            if not removed:
                return jsonify(success=False, message="黑名单里找不到该条目"), 404
            if not app_mod.drama_library.save_library(data, app_mod.DRAMA_LIBRARY_FILE):
                return jsonify(success=False, message="写入 drama_library.json 失败"), 500
            app_mod._append_drama_calendar_log([
                f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [INFO] [DRAMA][BLACKLIST] 「{title}」移出黑名单"
            ])
            return jsonify(success=True, message=f"「{title}」已移出黑名单，后续来源刷新可重新入库")
        return jsonify(success=False, message="不支持的 action"), 400

    @flask_app.route("/api/drama_calendar/tmdb_search")
    @app_mod.login_required
    def drama_subscription_tmdb_search():
        """手动添加订阅的 TMDB 候选搜索：同步请求但结果集小（top 8），只在弹窗输入时触发。"""
        drama_cfg = app_mod.load_config().get("drama_calendar") or {}
        api_key = str(drama_cfg.get("tmdb_api_key") or os.environ.get("TMDB_API_KEY") or "").strip()
        language = str(drama_cfg.get("tmdb_language") or "zh-CN")
        query = str(request.args.get("query") or "").strip()[:100]
        raw_kind = str(request.args.get("media_type") or "").strip().lower()
        filter_cat = raw_kind if raw_kind in ("animation", "variety") else ""
        kind = "tv" if filter_cat else app_mod.drama_subscriptions.media_type(raw_kind)
        if not query:
            return jsonify(success=False, message="缺少搜索词"), 400
        if not api_key:
            return jsonify(success=False, message="未配置 TMDB API Key"), 400
        cache_key = ("tmdb-search", hashlib.sha256(api_key.encode()).hexdigest(), language, query, filter_cat or kind or "multi")
        cached = app_mod._cache_get(app_mod._DRAMA_MISC_CACHE, app_mod._DRAMA_MISC_CACHE_LOCK, cache_key, 3600)
        if cached is not None:
            return jsonify(success=True, results=cached)
        candidates = []
        try:
            path = f"search/{kind or 'multi'}"
            resp = app_mod._requests_get(
                f"https://api.themoviedb.org/3/{path}",
                params={"api_key": api_key, "language": language, "query": query, "include_adult": "false"},
                timeout=10,
                proxy_scope="service",
            )
            if resp.status_code != 200:
                return jsonify(success=False, message="TMDB 暂时不可用"), 502
            for item in (resp.json() or {}).get("results") or []:
                if not isinstance(item, dict):
                    continue
                item_kind = kind or app_mod.drama_subscriptions.media_type(item.get("media_type"))
                if item_kind not in ("movie", "tv"):
                    continue
                category = app_mod.drama_library.category_from_tmdb_genres(item_kind, item.get("genre_ids"))
                if filter_cat and category != filter_cat:
                    continue
                title = str(item.get("name") or item.get("title") or "").strip()
                if not title:
                    continue
                candidates.append({
                    "tmdb_id": app_mod.drama_subscriptions.positive_int(item.get("id")),
                    "media_type": item_kind,
                    "category": category,
                    "title": title,
                    "original_title": str(item.get("original_name") or item.get("original_title") or "").strip(),
                    "year": str(item.get("first_air_date") or item.get("release_date") or "")[:4],
                    "poster": app_mod.drama_subscriptions.tmdb_poster(item.get("poster_path")),
                    "overview": str(item.get("overview") or "").strip()[:120],
                })
                if len(candidates) >= 8:
                    break
        except (ValueError, TypeError, AttributeError, OSError):
            return jsonify(success=False, message="TMDB 暂时不可用"), 502
        app_mod._cache_set(app_mod._DRAMA_MISC_CACHE, app_mod._DRAMA_MISC_CACHE_LOCK, cache_key, candidates, max_items=256, ttl=3600)
        return jsonify(success=True, results=candidates)

    @flask_app.route("/api/drama_calendar/run_status")
    @app_mod.login_required
    def drama_calendar_run_status():
        return jsonify(success=True, state=app_mod.get_drama_scheduler_state())

    @flask_app.route("/api/drama_calendar/refresh_emby_badges", methods=["POST"])
    @app_mod.login_required
    def drama_subscription_refresh_badges():
        config = app_mod.load_config()
        emby_cfg = (config.get("drama_calendar") or {}).get("emby_gap_fill") or {}
        base_url = str(emby_cfg.get("base_url") or "").strip().rstrip("/")
        api_key = str(emby_cfg.get("api_key") or "").strip()
        if not base_url or not api_key:
            return jsonify(success=False, message="Emby 未配置，请先在 Emby 管理页填写地址与 API Key"), 400
        queued = app_mod._queue_emby_badge_refresh_all(force=True)
        return jsonify(
            success=True,
            queued=int(queued or 0),
            message=f"已提交 {queued} 条 Emby 入库角标刷新任务，稍后自动更新" if queued else "当前无待刷新条目或刷新任务已在队列中",
        )

    @flask_app.route("/api/drama_calendar/emby_path_scope", methods=["POST"])
    @app_mod.login_required
    def drama_calendar_emby_path_scope():
        """快捷切换 Emby 入库统计网盘（统一写入 emby_gap_fill.path_prefixes）。"""
        payload = request.get_json(silent=True) or {}
        mode = str(payload.get("mode") or "").strip().lower()
        label = str(payload.get("label") or "").strip()
        raw_prefixes = str(payload.get("path_prefixes") or "").strip()
        if mode not in ("all", "preset", "custom"):
            return jsonify(success=False, message="不支持的网盘筛选模式"), 400

        config = app_mod.load_config()
        drama_cfg = config.setdefault("drama_calendar", {})
        emby_cfg = drama_cfg.setdefault("emby_gap_fill", {})
        rules = app_mod._normalize_emby_duplicate_source_rules(
            emby_cfg.get("duplicate_source_rules"),
            use_defaults=True,
        )

        if mode == "all":
            new_prefixes = ""
        elif mode == "preset":
            raw_labels = payload.get("labels")
            requested_labels: list[str] = []
            seen_req: set[str] = set()
            if isinstance(raw_labels, list):
                for item in raw_labels:
                    cleaned = str(item or "").strip()
                    if cleaned and cleaned not in seen_req:
                        seen_req.add(cleaned)
                        requested_labels.append(cleaned)
            elif label:
                requested_labels.append(label)

            if not requested_labels:
                new_prefixes = ""
            else:
                rule_map = {
                    str(r.get("label") or "").strip(): str(r.get("path") or "").strip()
                    for r in rules
                    if isinstance(r, dict) and str(r.get("label") or "").strip()
                }
                selected_paths: list[str] = []
                seen_norm_paths: set[str] = set()
                for req_label in requested_labels:
                    matched_path = rule_map.get(req_label, "")
                    if not matched_path:
                        return jsonify(success=False, message=f"未找到网盘规则：{req_label}"), 400
                    norm_path = _normalize_drive_prefix(matched_path)
                    if norm_path and norm_path not in seen_norm_paths:
                        seen_norm_paths.add(norm_path)
                        selected_paths.append(matched_path)
                new_prefixes = ", ".join(selected_paths)
        else:
            new_prefixes = raw_prefixes

        emby_cfg["path_prefixes"] = new_prefixes
        app_mod.save_config(config)
        with app_mod._WATCH_CALENDAR_CACHE_LOCK:
            app_mod._WATCH_CALENDAR_CACHE.clear()
        scope = _build_emby_drive_scope_view(app_mod, drama_cfg)
        app_mod._append_drama_calendar_log([
            f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [INFO] [DRAMA][DRIVE-SCOPE] 已切换入库统计网盘: {scope['active_label']} ({new_prefixes or '不过滤'})"
        ])

        emby_base = str(emby_cfg.get("base_url") or "").strip().rstrip("/")
        emby_key = str(emby_cfg.get("api_key") or "").strip()
        queued = 0
        if emby_base and emby_key:
            queued = int(app_mod._queue_emby_badge_refresh_all(force=True) or 0)
            msg = (
                f"已切换为「{scope['active_label']}」，已提交 {queued} 条角标重算任务（同步生效于订阅核对与查漏补缺）"
                if queued
                else f"已切换为「{scope['active_label']}」，稍后随刷新更新（同步生效于订阅核对与查漏补缺）"
            )
        else:
            msg = f"已保存为「{scope['active_label']}」（Emby 尚未配置，配置后自动生效）"

        return jsonify(
            success=True,
            path_prefixes=new_prefixes,
            scope=scope,
            queued=queued,
            message=msg,
        )

    @flask_app.route("/api/drama_calendar/manual_add", methods=["POST"])
    @app_mod.login_required
    def drama_subscription_manual_add():
        """手动添加订阅：选定 TMDB 候选后入名单（source=manual）。黑名单条目会被拦截。"""
        payload = request.get_json(silent=True) or {}
        title = str(payload.get("title") or "").strip()[:200]
        tmdb_id = app_mod.drama_subscriptions.positive_int(payload.get("tmdb_id"))
        media_type = app_mod.drama_subscriptions.media_type(payload.get("media_type"))
        year = str(payload.get("year") or "").strip()
        year = year if re.fullmatch(r"\d{4}", year) else ""
        category = str(payload.get("category") or "").strip().lower()
        if category not in app_mod.drama_library.VALID_CATEGORIES:
            category = ""
        poster = app_mod.drama_subscriptions.tmdb_poster(payload.get("poster"))
        if not category and media_type == "movie":
            category = "movie"
        if not category and media_type == "tv":
            category = "tv"
        if not title:
            return jsonify(success=False, message="缺少名称"), 400
        data = app_mod.drama_library.load_library(app_mod.DRAMA_LIBRARY_FILE)
        if app_mod.drama_library.is_blacklisted(data, title, tmdb_id):
            return jsonify(success=False, message=f"「{title}」在黑名单里，请先在黑名单面板恢复后再添加"), 409
        item, created = app_mod.drama_library.upsert_item(
            data,
            title,
            tmdbid=tmdb_id or None,
            media_type=media_type or None,
            category=category or None,
            year=year,
            source="manual",
            status=app_mod.drama_library.STATUS_ONGOING if tmdb_id else app_mod.drama_library.STATUS_PENDING,
        )
        if item is None:
            return jsonify(success=False, message=f"「{title}」在黑名单里，请先在黑名单面板恢复后再添加"), 409
        if poster and not item.get("poster"):
            item["poster"] = poster
        if not app_mod.drama_library.save_library(data, app_mod.DRAMA_LIBRARY_FILE):
            return jsonify(success=False, message="写入 drama_library.json 失败"), 500
        app_mod._append_drama_calendar_log([
            f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [INFO] [DRAMA][MANUAL-ADD] {'新增' if created else '更新'}「{item.get('title')}」tmdbid={item.get('tmdbid')}"
        ])
        if created:
            cfg_now = app_mod.load_config()
            drama_cfg_now = (cfg_now.get("drama_calendar") or {}) if isinstance(cfg_now, dict) else {}
            try:
                threading.Thread(
                    target=app_mod._sync_added_titles_to_moviepilot,
                    args=([str(item.get("title") or "")], drama_cfg_now),
                    kwargs={"trigger": "manual-add"},
                    daemon=True,
                    name="drama-manual-add-mp-sync",
                ).start()
            except Exception:
                pass
            try:
                emby_cfg = drama_cfg_now.get("emby_gap_fill") or {}
                emby_base = str(emby_cfg.get("base_url") or "").strip().rstrip("/")
                emby_key = str(emby_cfg.get("api_key") or "").strip()
                if emby_base and emby_key:
                    emby_sig = hashlib.sha256(
                        json.dumps([emby_base, emby_key, emby_cfg.get("user_id"), emby_cfg.get("path_prefixes") or ""]).encode()
                    ).hexdigest()
                    item_kind = item.get("media_type") or ("movie" if item.get("category") == "movie" else "tv")
                    entry_item = {
                        "media_type": item_kind,
                        "tmdb_id": app_mod.drama_subscriptions.positive_int(item.get("tmdbid")),
                        "season": 0,
                        "total_episode": 0,
                        "title": str(item.get("title") or ""),
                    }
                    lib_key = app_mod.drama_subscriptions.library_key(entry_item)
                    cache_key = ("emby-library", emby_sig, lib_key)
                    app_mod._queue_emby_status_prefetch(
                        emby_base,
                        emby_key,
                        str(emby_cfg.get("user_id") or ""),
                        [(entry_item, lib_key, cache_key)],
                        force=True,
                        tmdb_api_key=str(drama_cfg_now.get("tmdb_api_key") or os.environ.get("TMDB_API_KEY") or "").strip(),
                        tmdb_language=str(drama_cfg_now.get("tmdb_language") or "zh-CN"),
                    )
            except Exception:
                pass
        return jsonify(
            success=True,
            created=bool(created),
            item={
                "title": item.get("title"),
                "tmdb_id": item.get("tmdbid") or 0,
                "media_type": item.get("media_type") or "",
                "category": item.get("category") or "",
                "year": item.get("year") or "",
                "poster": item.get("poster") or "",
            },
            message=f"「{item.get('title')}」已加入名单" if created else f"「{item.get('title')}」已在名单，已补充信息",
        )

    @flask_app.route("/watch_calendar")
    @app_mod.login_required
    def watch_calendar():
        month = app_mod._watch_calendar_month(request.args.get("month") or "")
        return render_template("watch_calendar.html", initial_month=month["key"])

    @flask_app.route("/api/watch_calendar")
    @app_mod.login_required
    def watch_calendar_data():
        config = app_mod.load_config()
        force_refresh = str(request.args.get("refresh") or "").strip().lower() in ("1", "true", "yes", "on")
        payload = app_mod._build_watch_calendar_view(config, request.args.get("month") or "", force_refresh=force_refresh)
        return jsonify(payload)
