"""Emby cast role localization (Douban + AI) orchestration service."""

from __future__ import annotations

import time
from typing import Optional


def _summary_dict(
    *,
    scanned: int = 0,
    updated_items: int = 0,
    translated_roles: int = 0,
    mode: str = "incremental",
    trigger: str = "manual",
    skipped_items: int = 0,
    detail_failed: int = 0,
    detail_gone_items: Optional[int] = None,
    no_people_or_roles: int = 0,
    douban_matched_items: int = 0,
    douban_matched_roles: int = 0,
    ai_failed: int = 0,
    unchanged_items: int = 0,
    write_failed: int = 0,
    failure_list_added: Optional[int] = None,
    failure_list_cleared: Optional[int] = None,
    errors: Optional[list] = None,
) -> dict:
    summary = {
        "scanned": scanned,
        "updated_items": updated_items,
        "translated_roles": translated_roles,
        "mode": mode,
        "trigger": trigger,
        "skipped_items": skipped_items,
        "detail_failed": detail_failed,
        "no_people_or_roles": no_people_or_roles,
        "douban_matched_items": douban_matched_items,
        "douban_matched_roles": douban_matched_roles,
        "ai_failed": ai_failed,
        "unchanged_items": unchanged_items,
        "write_failed": write_failed,
        "errors": list(errors or []),
    }
    if detail_gone_items is not None:
        summary["detail_gone_items"] = detail_gone_items
    if failure_list_added is not None:
        summary["failure_list_added"] = failure_list_added
    if failure_list_cleared is not None:
        summary["failure_list_cleared"] = failure_list_cleared
    return summary


def _fetch_role_localization_items_stage(
    app_mod,
    *,
    base_url: str,
    api_key: str,
    user_id: str,
    library_ids: list,
    role_cfg: dict,
    candidate_items: Optional[list],
    mode: str,
    mode_label: str,
    max_items: int,
    max_items_label,
    trigger: str,
) -> tuple[list, str, Optional[dict]]:
    if isinstance(candidate_items, list):
        items = [item for item in candidate_items if isinstance(item, dict) and str(item.get("Id") or "").strip()]
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line("INFO", "role_localization", "使用入库自动检测条目", items=len(items))
        ])
        return items, "", None

    if mode == "incremental":
        try:
            recent_limit = int(role_cfg.get("auto_recent_limit", 30) or 30)
        except Exception:
            recent_limit = 30
        recent_limit = max(5, min(recent_limit, 200))
        if max_items > 0:
            recent_limit = max(recent_limit, min(max_items, 200))
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line(
                "INFO",
                "role_localization",
                "增量模式仅检测最近入库条目",
                recent_limit=recent_limit,
                max_items=max_items_label,
            )
        ])
        recent_items, fetch_err = app_mod._emby_fetch_recent_role_localization_items(
            base_url,
            api_key,
            user_id,
            library_ids,
            recent_limit,
        )
        app_mod._raise_if_emby_role_localization_cancelled()
        with app_mod._EMBY_ROLE_LOCALIZATION_AUTO_STATE_LOCK:
            state_data = app_mod._load_emby_role_localization_auto_state_data()
            seen_ids = [str(v or "").strip() for v in (state_data.get("seen_item_ids") or []) if str(v or "").strip()]
            seen_set = set(seen_ids)
            recent_ids = [
                str((item or {}).get("Id") or "").strip()
                for item in recent_items
                if str((item or {}).get("Id") or "").strip()
            ]
            if not seen_ids:
                state_data["seen_item_ids"] = recent_ids
                state_data["last_seen_date_created"] = (
                    str((recent_items[0] or {}).get("DateCreated") or "").strip() if recent_items else ""
                )
                app_mod._save_emby_role_localization_auto_state_data(state_data)
                message = f"增量模式首次运行：已建立入库基线（最近 {len(recent_ids)} 条），本次不处理历史条目。"
                if fetch_err:
                    message += f" 拉取告警：{fetch_err}"
                app_mod._append_emby_manage_log([
                    app_mod._emby_manage_log_line("INFO", "role_localization", message)
                ])
                return [], fetch_err, {
                    "success": True,
                    "message": message,
                    "summary": _summary_dict(
                        mode=mode,
                        trigger=trigger,
                        errors=[fetch_err] if fetch_err else [],
                    ),
                }

            all_new_items = [
                item for item in recent_items
                if str((item or {}).get("Id") or "").strip() not in seen_set
            ]
            new_items = all_new_items[:max_items] if max_items > 0 else list(all_new_items)
            processed_new_ids = [
                str((item or {}).get("Id") or "").strip()
                for item in new_items
                if str((item or {}).get("Id") or "").strip()
            ]
            kept_seen_ids = [
                str((item or {}).get("Id") or "").strip()
                for item in recent_items
                if str((item or {}).get("Id") or "").strip() in seen_set
            ]
            state_data["seen_item_ids"] = (processed_new_ids + kept_seen_ids + seen_ids)[:1000]
            if recent_items and len(new_items) == len(all_new_items):
                state_data["last_seen_date_created"] = str((recent_items[0] or {}).get("DateCreated") or "").strip()
            app_mod._save_emby_role_localization_auto_state_data(state_data)
        if not new_items:
            message = "增量模式未发现新入库条目。"
            if fetch_err:
                message += f" 拉取告警：{fetch_err}"
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line("INFO", "role_localization", message, recent=len(recent_items))
            ])
            return [], fetch_err, {
                "success": True,
                "message": message,
                "summary": _summary_dict(
                    mode=mode,
                    trigger=trigger,
                    errors=[fetch_err] if fetch_err else [],
                ),
            }
        items = [item for item in new_items if isinstance(item, dict) and str(item.get("Id") or "").strip()]
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line(
                "INFO",
                "role_localization",
                "增量模式命中新入库条目",
                recent=len(recent_items),
                new=len(items),
            )
        ])
        return items, fetch_err, None

    app_mod._append_emby_manage_log([
        app_mod._emby_manage_log_line("INFO", "role_localization", "正在从 Emby 拉取待扫描媒体", max_items=max_items_label)
    ])
    fetch_progress_state = {"last_logged": 0, "last_ts": 0.0}

    def _fetch_progress(count: int, total: int, parent_id: str) -> None:
        now = time.time()
        should_log = (
            count <= 100
            or count - int(fetch_progress_state.get("last_logged") or 0) >= 500
            or now - float(fetch_progress_state.get("last_ts") or 0) >= 20
            or (max_items > 0 and count >= max_items)
        )
        if not should_log:
            return
        fetch_progress_state["last_logged"] = count
        fetch_progress_state["last_ts"] = now
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line(
                "INFO",
                "role_localization",
                "Emby 媒体拉取进度",
                fetched=count,
                total=total or "?",
                library=parent_id or "all",
            )
        ])

    items, fetch_err = app_mod._emby_fetch_role_localization_items(
        base_url,
        api_key,
        user_id,
        library_ids,
        max_items,
        progress_cb=_fetch_progress,
        cancel_cb=app_mod._EMBY_ROLE_LOCALIZATION_STOP_EVENT.is_set,
    )
    app_mod._raise_if_emby_role_localization_cancelled()
    app_mod._append_emby_manage_log([
        app_mod._emby_manage_log_line("INFO", "role_localization", "Emby 媒体拉取完成", fetched=len(items), err=fetch_err or "")
    ])
    return items, fetch_err, None


def _build_ai_progress_logger(app_mod, ai_cfg: dict, title: str, item_id: str, pos: int, scanned: int, candidate_count: int):
    def _ai_request_progress(event: dict) -> None:
        phase = str((event or {}).get("phase") or "").strip().lower()
        attempt = int((event or {}).get("attempt") or 0)
        max_attempts = int((event or {}).get("max_attempts") or 0)
        attempt_label = f"{attempt}/{max_attempts}" if attempt > 0 and max_attempts > 0 else ""
        timeout_label = (event or {}).get("timeout_seconds")
        if phase == "attempt":
            if attempt <= 1:
                return
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line(
                    "INFO",
                    "role_localization",
                    "AI 请求重试中",
                    title=title or item_id,
                    progress=f"{pos}/{scanned}",
                    attempt=attempt_label,
                    candidates=candidate_count,
                    timeout_seconds=timeout_label,
                )
            ])
            return
        if phase == "fatal" and (event or {}).get("cert_error"):
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line(
                    "WARN",
                    "role_localization",
                    "AI 接口证书校验失败，已跳过无意义重试",
                    title=title or item_id,
                    progress=f"{pos}/{scanned}",
                    hint="在「角色中文化」设置里勾选「忽略 AI 接口证书校验」即可继续",
                    base_url=ai_cfg.get("base_url") or "",
                    err=(event or {}).get("err") or "",
                )
            ])
            return
        if phase == "retry":
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line(
                    "WARN",
                    "role_localization",
                    "AI 请求失败准备重试",
                    title=title or item_id,
                    progress=f"{pos}/{scanned}",
                    attempt=attempt_label,
                    candidates=candidate_count,
                    timeout_seconds=timeout_label,
                    wait_seconds=(event or {}).get("wait_seconds"),
                    err=(event or {}).get("err") or "",
                )
            ])

    return _ai_request_progress


def run_emby_role_localization_once(
    app_mod,
    config: dict,
    selected_library_ids: Optional[list] = None,
    candidate_items: Optional[list] = None,
    trigger: str = "manual",
    mode_override: Optional[str] = None,
) -> dict:
    drama_cfg = (config or {}).get("drama_calendar") or {}
    emby_cfg = app_mod._normalize_emby_gap_fill_config(drama_cfg.get("emby_gap_fill"))
    role_cfg = app_mod._normalize_emby_role_localization_config(
        drama_cfg.get("emby_role_localization"),
        drama_cfg.get("emby_gap_fill"),
    )
    base_url = str(emby_cfg.get("base_url") or "").strip().rstrip("/")
    api_key = str(emby_cfg.get("api_key") or "").strip()
    if not base_url or not api_key:
        return {"success": False, "message": "未配置 Emby 地址或 API Key"}
    user_id, user_err = app_mod._emby_resolve_user_id(base_url, api_key, emby_cfg.get("user_id") or "")
    if not user_id:
        return {"success": False, "message": user_err or "未找到 Emby 用户 ID"}
    ai_cfg = app_mod._resolve_role_localization_ai_config(role_cfg)
    if not ai_cfg.get("api_key"):
        return {"success": False, "message": "未配置 AI API Key（可填设置页，或用 OPENAI_API_KEY 环境变量）"}

    try:
        max_items = int(role_cfg.get("max_items", 0))
    except Exception:
        max_items = 0
    mode = app_mod._normalize_emby_role_localization_mode(
        mode_override if mode_override is not None else role_cfg.get("mode"),
        default="incremental",
    )
    english_role_strategy = str(role_cfg.get("english_role_strategy") or "keep").strip().lower()
    role_prefix_mode = str(role_cfg.get("role_prefix_mode") or "with_prefix").strip().lower()
    raw_item_delay = role_cfg.get("item_delay_ms", 200)
    try:
        item_delay_ms = max(0, min(200 if raw_item_delay in (None, "") else int(raw_item_delay), 3000))
    except Exception:
        item_delay_ms = 200
    mode_label = "全量" if mode == "full" else "增量"
    max_items_label = max_items if max_items > 0 else "all"
    library_ids = app_mod._parse_emby_library_ids(
        emby_cfg.get("library_ids") if selected_library_ids is None else selected_library_ids
    )

    app_mod._append_emby_manage_log([
        app_mod._emby_manage_log_line(
            "INFO",
            "role_localization",
            "AI 角色名中文化开始",
            max_items=max_items_label,
            libraries=",".join(library_ids) or "all",
            model=ai_cfg.get("model"),
            ai_timeout_seconds=ai_cfg.get("timeout_seconds"),
            ai_retry_times=ai_cfg.get("retry_times"),
            mode=mode_label,
            english_strategy=("AI音译" if english_role_strategy == "ai_transliterate" else "保留英文"),
            prefix_mode=("不加饰" if role_prefix_mode == "none" else "加饰"),
            item_delay_ms=item_delay_ms,
            trigger=trigger,
        )
    ])

    items, fetch_err, early_result = _fetch_role_localization_items_stage(
        app_mod,
        base_url=base_url,
        api_key=api_key,
        user_id=user_id,
        library_ids=library_ids,
        role_cfg=role_cfg,
        candidate_items=candidate_items,
        mode=mode,
        mode_label=mode_label,
        max_items=max_items,
        max_items_label=max_items_label,
        trigger=trigger,
    )
    if early_result is not None:
        return early_result

    scanned = len(items)
    translated_roles = 0
    updated_items = 0
    skipped_items = 0
    detail_failed = 0
    detail_gone_items = 0
    no_people_or_roles = 0
    douban_matched_items = 0
    douban_matched_roles = 0
    ai_failed = 0
    unchanged_items = 0
    write_failed = 0
    errors: list[str] = []
    last_progress_ts = 0.0
    detail_requested_items = 0
    resolved_failure_ids: set[str] = set()
    current_ai_failure_ids: set[str] = set()

    for pos, item in enumerate(items, 1):
        app_mod._raise_if_emby_role_localization_cancelled()
        item_id = str(item.get("Id") or "").strip()

        if isinstance(item.get("People"), list) and item.get("People"):
            preview_candidates = app_mod._emby_item_role_candidates(
                item, mode=mode, role_prefix_mode=role_prefix_mode
            )
            if not preview_candidates:
                if item_id:
                    resolved_failure_ids.add(item_id)
                skipped_items += 1
                no_people_or_roles += 1
                now = time.time()
                if pos <= 20 or pos % 100 == 0 or now - last_progress_ts >= 30:
                    last_progress_ts = now
                    app_mod._append_emby_manage_log([
                        app_mod._emby_manage_log_line(
                            "INFO",
                            "role_localization",
                            "扫描进度",
                            progress=f"{pos}/{scanned}",
                            updated=updated_items,
                            roles=translated_roles,
                            skipped=skipped_items,
                            no_roles=no_people_or_roles,
                        )
                    ])
                continue

        if detail_requested_items > 0 and item_delay_ms > 0:
            if app_mod._EMBY_ROLE_LOCALIZATION_STOP_EVENT.wait(item_delay_ms / 1000.0):
                app_mod._raise_if_emby_role_localization_cancelled()
        detail_requested_items += 1
        detail, detail_err = app_mod._emby_fetch_role_item_detail(base_url, api_key, user_id, item_id)
        app_mod._raise_if_emby_role_localization_cancelled()
        if not detail:
            detail_failed += 1
            if app_mod._emby_detail_error_means_item_gone(detail_err):
                detail_gone_items += 1
                if item_id:
                    resolved_failure_ids.add(item_id)
                if detail_gone_items <= 10:
                    app_mod._append_emby_manage_log([
                        app_mod._emby_manage_log_line(
                            "WARN",
                            "role_localization",
                            "媒体已不存在，已从失败列表移除",
                            title=item.get("Name") or item_id,
                            item_id=item_id,
                            err=detail_err,
                        )
                    ])
            else:
                if detail_err and len(errors) < 8:
                    errors.append(f"{item.get('Name') or item_id}: {detail_err}")
                if detail_err and detail_failed <= 5:
                    app_mod._append_emby_manage_log([
                        app_mod._emby_manage_log_line(
                            "WARN", "role_localization", "媒体详情获取失败", title=item.get("Name") or item_id, err=detail_err
                        )
                    ])
            continue

        locked_fields = {str(f or "").strip().lower() for f in (detail.get("LockedFields") or [])}
        if detail.get("LockData") is True or "cast" in locked_fields or "people" in locked_fields:
            skipped_items += 1
            continue

        if not (detail.get("People") or []):
            actor_added, actor_result = app_mod._emby_backfill_domestic_actor(base_url, api_key, detail)
            if actor_added:
                app_mod._append_emby_manage_log([
                    app_mod._emby_manage_log_line(
                        "INFO",
                        "role_localization",
                        "已从媒体目录补全演员",
                        title=detail.get("Name") or item.get("Name") or item_id,
                        actor=actor_result,
                    )
                ])
            elif actor_result:
                app_mod._append_emby_manage_log([
                    app_mod._emby_manage_log_line(
                        "WARN",
                        "role_localization",
                        "媒体目录演员补全失败",
                        title=detail.get("Name") or item.get("Name") or item_id,
                        err=actor_result,
                    )
                ])

        candidates = app_mod._emby_item_role_candidates(detail, mode=mode, role_prefix_mode=role_prefix_mode)
        if not candidates:
            if item_id:
                resolved_failure_ids.add(item_id)
            skipped_items += 1
            no_people_or_roles += 1
            now = time.time()
            if pos <= 20 or pos % 100 == 0 or now - last_progress_ts >= 30:
                last_progress_ts = now
                app_mod._append_emby_manage_log([
                    app_mod._emby_manage_log_line(
                        "INFO",
                        "role_localization",
                        "扫描进度",
                        progress=f"{pos}/{scanned}",
                        updated=updated_items,
                        roles=translated_roles,
                        skipped=skipped_items,
                        no_roles=no_people_or_roles,
                    )
                ])
            continue

        title = str(detail.get("Name") or item.get("Name") or "").strip()
        year = str(detail.get("ProductionYear") or item.get("ProductionYear") or "").strip()
        media_type = str(detail.get("Type") or item.get("Type") or "").strip()
        original_title = str(detail.get("OriginalTitle") or item.get("OriginalTitle") or "").strip()
        overview = str(detail.get("Overview") or item.get("Overview") or "").strip()
        douban_translations, douban_subject_id, douban_err = app_mod._match_douban_roles_to_emby_candidates(
            detail, candidates
        )
        if douban_translations:
            douban_matched_items += 1
            douban_matched_roles += len(douban_translations)
            douban_samples = []
            for candidate in candidates[:5]:
                try:
                    sample_idx = int(candidate.get("index"))
                except Exception:
                    continue
                if sample_idx in douban_translations:
                    douban_samples.append(f"{candidate.get('person')}:{candidate.get('role')}->{douban_translations[sample_idx]}")
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line(
                    "INFO",
                    "role_localization",
                    "豆瓣演员表命中",
                    title=title or item_id,
                    subject=douban_subject_id,
                    matches=len(douban_translations),
                    samples=" | ".join(douban_samples),
                    progress=f"{pos}/{scanned}",
                )
            ])
        elif not douban_subject_id and pos <= 10:
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line(
                    "INFO",
                    "role_localization",
                    "豆瓣演员表跳过",
                    title=title or item_id,
                    err=douban_err or "缺少 Douban Subject ID",
                    progress=f"{pos}/{scanned}",
                )
            ])
        elif douban_err and douban_subject_id and pos <= 10:
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line(
                    "INFO",
                    "role_localization",
                    "豆瓣演员表未命中",
                    title=title or item_id,
                    subject=douban_subject_id,
                    err=douban_err,
                    progress=f"{pos}/{scanned}",
                )
            ])

        overview_candidates = app_mod._extract_role_name_candidates_from_overview(overview)
        unresolved_candidates = []
        for candidate in candidates:
            try:
                candidate_idx = int(candidate.get("index"))
            except Exception:
                candidate_idx = -1
            if candidate_idx not in douban_translations:
                unresolved_candidates.append(candidate)
        ai_candidates = list(unresolved_candidates)
        if pos <= 10 or pos % 25 == 0:
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line(
                    "INFO",
                    "role_localization",
                    "调用 AI 翻译角色",
                    title=title or item_id,
                    candidates=len(ai_candidates),
                    overview_candidates=len(overview_candidates),
                    progress=f"{pos}/{scanned}",
                    mode=mode_label,
                )
            ])

        translations = dict(douban_translations)
        ai_err = ""
        if ai_candidates:
            ai_progress_cb = _build_ai_progress_logger(
                app_mod, ai_cfg, title, item_id, pos, scanned, len(ai_candidates)
            )
            ai_translations, ai_err = app_mod._ai_translate_emby_roles(
                ai_cfg,
                title,
                year,
                media_type,
                ai_candidates,
                original_title=original_title,
                overview=overview,
                english_role_strategy=english_role_strategy,
                progress_cb=ai_progress_cb,
            )
            app_mod._raise_if_emby_role_localization_cancelled()
            translations.update(ai_translations)

        if ai_err:
            ai_failed += 1
            if item_id:
                current_ai_failure_ids.add(item_id)
                sample_roles = []
                for sample in ai_candidates[:5]:
                    person_name = str(sample.get("person") or "").strip()
                    role_name = str(sample.get("role") or "").strip()
                    if person_name or role_name:
                        sample_roles.append(f"{person_name}:{role_name}".strip(":"))
                app_mod._upsert_emby_role_localization_failure({
                    "item_id": item_id,
                    "title": title or item.get("Name") or "",
                    "year": year,
                    "media_type": media_type,
                    "original_title": original_title,
                    "err": ai_err,
                    "sample_roles": " | ".join(sample_roles),
                    "candidates": len(ai_candidates),
                    "mode": mode,
                    "trigger": trigger,
                })
            if len(errors) < 8:
                errors.append(f"{title or item_id}: {ai_err}")
            if ai_failed <= 10:
                app_mod._append_emby_manage_log([
                    app_mod._emby_manage_log_line(
                        "WARN",
                        "role_localization",
                        "AI 翻译失败，已加入失败列表",
                        title=title or item_id,
                        item_id=item_id,
                        err=ai_err,
                    )
                ])
            if not translations:
                continue
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line(
                    "WARN",
                    "role_localization",
                    "AI 部分失败，继续写回已命中的豆瓣角色",
                    title=title or item_id,
                    item_id=item_id,
                    douban_roles=len(douban_translations),
                    unresolved=len(ai_candidates),
                )
            ])

        people = detail.get("People") if isinstance(detail.get("People"), list) else []
        changed = 0
        for candidate in candidates:
            try:
                idx = int(candidate.get("index"))
            except Exception:
                idx = -1
            original = str(candidate.get("role") or "").strip()
            zh = str(translations.get(idx) or "").strip()
            if idx < 0 or idx >= len(people) or not zh:
                continue
            if app_mod._is_low_quality_localized_role(zh):
                continue
            localized_role = app_mod._format_localized_emby_role_name(zh, prefix_mode=role_prefix_mode)
            if not localized_role or localized_role == original:
                continue
            people[idx]["Role"] = localized_role
            changed += 1

        if not changed:
            if item_id:
                resolved_failure_ids.add(item_id)
            skipped_items += 1
            unchanged_items += 1
            if unchanged_items <= 10 or pos % 100 == 0:
                returned_samples = []
                for sample in candidates[:3]:
                    try:
                        sample_idx = int(sample.get("index"))
                    except Exception:
                        sample_idx = -1
                    original_role = str(sample.get("role") or "").strip()
                    returned_role = str(translations.get(sample_idx) or "").strip()
                    returned_samples.append(f"{original_role}->{returned_role or '-'}")
                app_mod._append_emby_manage_log([
                    app_mod._emby_manage_log_line(
                        "INFO",
                        "role_localization",
                        "AI 未返回可写回中文角色",
                        title=title or item_id,
                        candidates=len(candidates),
                        samples=" | ".join(returned_samples),
                        progress=f"{pos}/{scanned}",
                    )
                ])
            continue

        ok, update_err = app_mod._emby_update_item_people_roles(base_url, api_key, detail)
        app_mod._raise_if_emby_role_localization_cancelled()
        if ok:
            if item_id:
                resolved_failure_ids.add(item_id)
            updated_items += 1
            translated_roles += changed
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line(
                    "INFO",
                    "role_localization",
                    "已中文化角色",
                    title=title or item_id,
                    roles=changed,
                    progress=f"{pos}/{scanned}",
                )
            ])
        else:
            write_failed += 1
            if len(errors) < 8:
                errors.append(f"{title or item_id}: {update_err or '写回失败'}")
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line(
                    "WARN", "role_localization", "Emby 写回失败", title=title or item_id, err=update_err or "写回失败"
                )
            ])

        now = time.time()
        if pos == scanned or pos % 50 == 0 or now - last_progress_ts >= 30:
            last_progress_ts = now
            app_mod._emby_role_localization_state(
                running=True,
                last_status="running",
                last_message=f"正在处理 {pos}/{scanned}：已更新 {updated_items} 部，中文化 {translated_roles} 个角色",
                summary=_summary_dict(
                    scanned=pos,
                    updated_items=updated_items,
                    translated_roles=translated_roles,
                    mode=mode,
                    trigger=trigger,
                    skipped_items=skipped_items,
                    detail_failed=detail_failed,
                    no_people_or_roles=no_people_or_roles,
                    douban_matched_items=douban_matched_items,
                    douban_matched_roles=douban_matched_roles,
                    ai_failed=ai_failed,
                    unchanged_items=unchanged_items,
                    write_failed=write_failed,
                ),
            )
            app_mod._append_emby_manage_log([
                app_mod._emby_manage_log_line(
                    "INFO",
                    "role_localization",
                    "扫描进度",
                    progress=f"{pos}/{scanned}",
                    updated=updated_items,
                    roles=translated_roles,
                    skipped=skipped_items,
                    ai_failed=ai_failed,
                    write_failed=write_failed,
                    douban_roles=douban_matched_roles,
                )
            ])

    resolved_failure_ids = resolved_failure_ids - current_ai_failure_ids
    cleared_failure_count = app_mod._remove_emby_role_localization_failures(list(resolved_failure_ids))
    if cleared_failure_count:
        app_mod._append_emby_manage_log([
            app_mod._emby_manage_log_line("INFO", "role_localization", "已从失败列表移除成功处理条目", count=cleared_failure_count)
        ])

    message = (
        f"扫描 {scanned} 个条目，更新 {updated_items} 个条目 / {translated_roles} 个角色，"
        f"豆瓣命中 {douban_matched_items} 个条目 / {douban_matched_roles} 个角色，"
        f"跳过 {skipped_items}，详情失败 {detail_failed}，AI失败 {ai_failed}，写回失败 {write_failed}"
    )
    if detail_gone_items:
        message += f"；{detail_gone_items} 个条目已从 Emby 删除，已移出失败列表"
    if fetch_err:
        errors.append(fetch_err)
    if errors:
        message += "；部分失败：" + "；".join(errors[:3])
    app_mod._append_emby_manage_log([
        app_mod._emby_manage_log_line(
            "INFO" if (not errors or updated_items > 0) else "WARN",
            "role_localization",
            message,
        )
    ])
    return {
        "success": not errors or updated_items > 0,
        "message": message,
        "summary": _summary_dict(
            scanned=scanned,
            updated_items=updated_items,
            translated_roles=translated_roles,
            mode=mode,
            trigger=trigger,
            skipped_items=skipped_items,
            detail_failed=detail_failed,
            detail_gone_items=detail_gone_items,
            no_people_or_roles=no_people_or_roles,
            douban_matched_items=douban_matched_items,
            douban_matched_roles=douban_matched_roles,
            ai_failed=ai_failed,
            unchanged_items=unchanged_items,
            write_failed=write_failed,
            failure_list_added=len(current_ai_failure_ids),
            failure_list_cleared=cleared_failure_count,
            errors=errors[:8],
        ),
    }
