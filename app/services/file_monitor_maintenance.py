"""File monitor 115 periodic maintenance: JAV code rename, empty remote dir cleanup, and scheduled runner.

Extracted from ``file_monitor.py`` while preserving full symbol compatibility via
re-exports in ``file_monitor.py``.
"""

from __future__ import annotations

import os
import re
import sys


def _fm():
    mod = sys.modules.get("file_monitor")
    if mod is None:
        mod = sys.modules.get("__main__")
        if mod is None or not hasattr(mod, "log_message"):
            import file_monitor as mod
    return mod


_JAV_CODE_FC2_RE = re.compile(r"FC2-\d{5,8}(?![\d.])", re.IGNORECASE)
_JAV_CODE_GENERIC_RE = re.compile(r"[A-Za-z]{2,6}-\d{2,5}(?![\d.])")
_JAV_VIDEO_EXTS = {
    ".mp4", ".mkv", ".avi", ".wmv", ".mov", ".ts",
    ".rmvb", ".m4v", ".mpg", ".mpeg", ".flv", ".iso",
}


def _extract_jav_code(filename: str):
    """从文件名中提取番号。返回大写番号；无法可靠识别返回 None。

    编号数字后紧跟数字或小数点的（如 HMN-7880.11.2）视为脏编号，不识别，
    避免错误改名——这种文件留给人工处理。
    """
    stem = os.path.splitext(str(filename or ""))[0]
    if not stem:
        return None
    m = _fm()._JAV_CODE_FC2_RE.search(stem)
    if not m:
        m = _fm()._JAV_CODE_GENERIC_RE.search(stem)
    if not m:
        return None
    return m.group(0).upper()


def _rename_jav_files_in_115_folder(client_115, target_cid: str, min_age_seconds: int = 120):
    """把指定 115 目录里"番号+长标题"的视频文件重命名为 纯番号.扩展名。

    幂等：已是纯番号名 / 识别不出番号 / 目标名已存在 / 太新的文件均跳过。
    返回 (renamed, scanned, message)。
    """
    renamed = 0
    scanned = 0
    errors = []
    offset = 0
    now_ts = _fm().time.time()
    while True:
        result = client_115.list_folder_items(target_cid, offset=offset, limit=1150)
        if not result.get("success"):
            return renamed, scanned, f"读取目录失败: {result.get('message') or '未知错误'}"
        items = result.get("items") or []
        if not items:
            break
        names_seen = {str(it.get("name") or "").casefold() for it in items}
        for item in items:
            scanned += 1
            if item.get("is_dir"):
                continue
            name = str(item.get("name") or "")
            ext = os.path.splitext(name)[1].lower()
            if ext not in _fm()._JAV_VIDEO_EXTS:
                continue
            stem = name[: len(name) - len(ext)]
            code = _fm()._extract_jav_code(name)
            if not code or stem.upper() == code:
                continue
            mtime = item.get("mtime") or 0
            if mtime and (now_ts - float(mtime)) < min_age_seconds:
                continue
            new_name = f"{code}{ext}"
            new_key = new_name.casefold()
            if new_key in names_seen:
                errors.append(f"目标名已存在，跳过: {name}")
                continue
            rename_result = client_115.rename_item(item.get("id"), new_name)
            if rename_result.get("success"):
                renamed += 1
                names_seen.discard(name.casefold())
                names_seen.add(new_key)
                _fm().log_message(f"🏷️ 115 番号改名: {name} -> {new_name}")
            else:
                errors.append(f"{name}: {rename_result.get('message') or '重命名失败'}")
        # 改名后目录已变化，继续翻页风险高；一轮最多扫 1150 条，剩余下轮处理
        break
    message = "; ".join(errors[:5]) if errors else ""
    return renamed, scanned, message


def cleanup_empty_remote_dirs_for_task(client, source_cid, task, limit=1150):
    """Delete remote child directory trees containing no task-eligible files."""
    cid = str(source_cid or "").strip()
    if cid.startswith("U_"):
        cid = cid.split("_")[-1]
    if not cid or cid == "0":
        return {"success": False, "message": "拒绝清理根目录或空 CID"}
    safe_limit = max(1, min(1150, int(limit or 1150)))
    scanned = 0
    deleted = 0

    extensions = task.get("extension_whitelist", task.get("allowed_extensions", []))
    mode = task.get("extension_filter_mode", "whitelist")
    suffixes, is_blacklist = _fm()._compile_extension_filter(extensions, mode)
    try:
        min_size = int(task.get("sync_min_file_size_bytes") or 0)
    except (TypeError, ValueError):
        min_size = 0

    def list_all(parent):
        entries = []
        offset = 0
        while True:
            result = client.list_folder_items(parent, offset=offset, limit=safe_limit)
            if not result.get("success"):
                raise RuntimeError(result.get("message") or "读取源目录失败")
            page = result.get("items") or []
            entries.extend(page)
            if len(page) < safe_limit:
                return entries
            offset += len(page)

    def walk(parent):
        nonlocal scanned
        items = list_all(parent)
        scanned += len(items)
        has_pending = False
        deletable = []
        for item in items:
            if not item.get("is_dir"):
                name = str(item.get("name") or "")
                if _fm()._is_incomplete_download_name(name):
                    continue
                if suffixes and not _fm()._name_passes_compiled_filter(name, suffixes, is_blacklist):
                    continue
                try:
                    if int(item.get("size") or 0) < min_size:
                        continue
                except (TypeError, ValueError):
                    pass
                has_pending = True
                continue
            child = str(item.get("id") or "").strip()
            if not child:
                continue
            child_pending, child_deletable = walk(child)
            if child_pending:
                has_pending = True
                deletable.extend(child_deletable)
            else:
                deletable.append(child)
        return has_pending, deletable

    _has_pending, candidates = walk(cid)
    if candidates:
        deleted_result = client.delete_items(candidates)
        if not deleted_result.get("success"):
            raise RuntimeError(deleted_result.get("message") or "删除空目录失败")
        deleted = len(candidates)
    return {
        "success": True,
        "message": f"一次性清理完成：扫描 {scanned} 项，删除 {deleted} 个远端空目录",
        "scanned": scanned,
        "deleted_count": deleted,
    }


def _run_115_periodic_maintenance(config, client_115, client_115_lock, maint_state):
    fm = _fm()
    defaults = fm._DEFAULT_CONFIG
    cleanup_enabled = bool(config.get("115_auto_cleanup_enabled", defaults.get("115_auto_cleanup_enabled", False)))
    cleanup_cid_raw = str(
        config.get("115_auto_cleanup_cid")
        or config.get("115_target_cid")
        or defaults.get("115_auto_cleanup_cid", "")
    ).strip()
    cleanup_cid = fm._extract_target_cid(cleanup_cid_raw)
    try:
        cleanup_interval_minutes = int(
            config.get(
                "115_auto_cleanup_interval_minutes",
                defaults.get("115_auto_cleanup_interval_minutes", 1440),
            ) or defaults.get("115_auto_cleanup_interval_minutes", 1440)
        )
    except Exception:
        cleanup_interval_minutes = int(defaults.get("115_auto_cleanup_interval_minutes", 1440))
    cleanup_interval_minutes = max(1, cleanup_interval_minutes)
    cleanup_interval_seconds = cleanup_interval_minutes * 60
    cleanup_include_dirs = bool(
        config.get("115_auto_cleanup_include_dirs", defaults.get("115_auto_cleanup_include_dirs", False))
    )

    cleanup_signature = (
        cleanup_enabled,
        cleanup_cid,
        cleanup_interval_minutes,
        cleanup_include_dirs,
    )
    if cleanup_signature != maint_state["last_115_cleanup_signature"]:
        maint_state["last_115_cleanup_signature"] = cleanup_signature
        maint_state["last_115_cleanup_run_mono"] = 0.0
        maint_state["last_115_cleanup_skip_key"] = None
        if cleanup_enabled:
            mode_text = "文件+目录" if cleanup_include_dirs else "仅文件"
            fm.log_message(
                f"🧹 115 定时清理已启用: CID={cleanup_cid or '未设置'} | 间隔={cleanup_interval_minutes}分钟 | 模式={mode_text}"
            )

    if cleanup_enabled:
        if not cleanup_cid:
            skip_key = "cleanup_missing_cid"
            if maint_state["last_115_cleanup_skip_key"] != skip_key:
                fm.log_message("⚠️ 115 定时清理已启用，但未配置目录 CID，已跳过本轮。", level="ERROR")
                maint_state["last_115_cleanup_skip_key"] = skip_key
        elif not client_115:
            skip_key = "cleanup_client_unavailable"
            if maint_state["last_115_cleanup_skip_key"] != skip_key:
                fm.log_message("⚠️ 115 定时清理已启用，但 115 客户端不可用（请检查 Cookie/依赖）。", level="ERROR")
                maint_state["last_115_cleanup_skip_key"] = skip_key
        else:
            now_cleanup = fm.time.monotonic()
            if (now_cleanup - maint_state["last_115_cleanup_run_mono"]) >= cleanup_interval_seconds:
                maint_state["last_115_cleanup_run_mono"] = now_cleanup
                maint_state["last_115_cleanup_skip_key"] = None
                mode_text = "文件+目录" if cleanup_include_dirs else "仅文件"
                fm.log_message(f"🧹 开始执行 115 定时清理: CID={cleanup_cid} | 模式={mode_text}")
                try:
                    with client_115_lock:
                        cleanup_result = client_115.cleanup_folder(
                            target_cid=cleanup_cid,
                            include_dirs=cleanup_include_dirs,
                        )
                    if cleanup_result.get("success"):
                        deleted_count = int(cleanup_result.get("deleted_count") or 0)
                        listed_total = int(cleanup_result.get("listed_total") or 0)
                        fm.log_message(f"✅ 115 定时清理完成: 已删除 {deleted_count} 项（扫描 {listed_total} 项）")
                    else:
                        fm.log_message(
                            f"❌ 115 定时清理失败: {cleanup_result.get('message') or '未知错误'}",
                            level="ERROR",
                        )
                except Exception as e:
                    fm.log_message(f"❌ 115 定时清理异常: {e}", level="ERROR")

    # ============ 115 番号改名（云下载目录长文件名 -> 纯番号） ============
    jav_rename_enabled = bool(config.get("115_jav_rename_enabled", defaults.get("115_jav_rename_enabled", False)))
    jav_rename_cid_raw = str(
        config.get("115_jav_rename_cid")
        or defaults.get("115_jav_rename_cid", "")
    ).strip()
    jav_rename_cid = fm._extract_target_cid(jav_rename_cid_raw)
    try:
        jav_rename_interval_minutes = int(
            config.get(
                "115_jav_rename_interval_minutes",
                defaults.get("115_jav_rename_interval_minutes", 5),
            ) or 5
        )
    except Exception:
        jav_rename_interval_minutes = 5
    jav_rename_interval_minutes = max(1, jav_rename_interval_minutes)
    try:
        jav_rename_min_age = int(
            config.get(
                "115_jav_rename_min_age_seconds",
                defaults.get("115_jav_rename_min_age_seconds", 120),
            ) or 120
        )
    except Exception:
        jav_rename_min_age = 120

    jav_rename_signature = (
        jav_rename_enabled,
        jav_rename_cid,
        jav_rename_interval_minutes,
        jav_rename_min_age,
    )
    if jav_rename_signature != maint_state["last_115_jav_rename_signature"]:
        maint_state["last_115_jav_rename_signature"] = jav_rename_signature
        maint_state["last_115_jav_rename_run_mono"] = 0.0
        maint_state["last_115_jav_rename_skip_key"] = None
        if jav_rename_enabled:
            fm.log_message(
                f"🏷️ 115 番号改名已启用: CID={jav_rename_cid or '未设置'} | 间隔={jav_rename_interval_minutes}分钟 | 最小年龄={jav_rename_min_age}秒"
            )

    if jav_rename_enabled:
        if not jav_rename_cid:
            skip_key = "jav_rename_missing_cid"
            if maint_state["last_115_jav_rename_skip_key"] != skip_key:
                fm.log_message("⚠️ 115 番号改名已启用，但未配置目录 CID（115_jav_rename_cid），已跳过本轮。", level="ERROR")
                maint_state["last_115_jav_rename_skip_key"] = skip_key
        elif not client_115:
            skip_key = "jav_rename_client_unavailable"
            if maint_state["last_115_jav_rename_skip_key"] != skip_key:
                fm.log_message("⚠️ 115 番号改名已启用，但 115 客户端不可用（请检查 Cookie/依赖）。", level="ERROR")
                maint_state["last_115_jav_rename_skip_key"] = skip_key
        else:
            now_jav = fm.time.monotonic()
            if (now_jav - maint_state["last_115_jav_rename_run_mono"]) >= jav_rename_interval_minutes * 60:
                maint_state["last_115_jav_rename_run_mono"] = now_jav
                maint_state["last_115_jav_rename_skip_key"] = None
                try:
                    with client_115_lock:
                        renamed_count, scanned_count, rename_err = fm._rename_jav_files_in_115_folder(
                            client_115,
                            jav_rename_cid,
                            min_age_seconds=jav_rename_min_age,
                        )
                    if renamed_count:
                        fm.log_message(f"✅ 115 番号改名完成: 本轮改名 {renamed_count} 个（扫描 {scanned_count} 项）")
                    if rename_err:
                        fm.log_message(f"⚠️ 115 番号改名部分失败: {rename_err}", level="WARNING")
                except Exception as e:
                    fm.log_message(f"❌ 115 番号改名异常: {e}", level="ERROR")


__all__ = [
    "_JAV_CODE_FC2_RE",
    "_JAV_CODE_GENERIC_RE",
    "_JAV_VIDEO_EXTS",
    "_extract_jav_code",
    "_rename_jav_files_in_115_folder",
    "_run_115_periodic_maintenance",
    "cleanup_empty_remote_dirs_for_task",
]
