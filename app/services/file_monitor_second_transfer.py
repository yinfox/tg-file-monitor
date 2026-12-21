"""File monitor filename organization and 115 directory second-transfer processing.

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


def _organized_filename(filename, task, sequence_number=None, *, shorten=True):
    """Convert Traditional Chinese, then apply ordered regex rename rules."""
    name = os.path.basename(str(filename or ""))
    if _fm()._TRAD_TO_SIMP is not None:
        try:
            name = _fm()._TRAD_TO_SIMP.convert(name)
        except Exception as exc:
            _fm().debug_log(f"繁体转简体失败，保留原文件名: {name}: {exc}")
    rules = (task or {}).get("sync_rename_rules") or []
    if isinstance(rules, str):
        rules = [rules]
    if sequence_number is None and any(
        "{n}" in (str(rule.get("replacement", "")) if isinstance(rule, dict) else str(rule))
        for rule in rules
    ):
        # A standalone file is the first (and only) member of its sequence.
        sequence_number = 1
    for rule in rules:
        if isinstance(rule, dict):
            pattern, replacement = rule.get("pattern", ""), rule.get("replacement", "")
        elif isinstance(rule, (list, tuple)) and len(rule) >= 2:
            pattern, replacement = rule[0], rule[1]
        else:
            parts = str(rule).split("=>", 1)
            if len(parts) != 2:
                continue
            pattern, replacement = parts
        try:
            replacement_text = str(replacement)
            if sequence_number is not None:
                replacement_text = replacement_text.replace("{n}", str(sequence_number))
            name = re.sub(str(pattern), replacement_text, name)
        except re.error:
            _fm().log_message(f"⚠️ 无效重命名正则，已跳过: {pattern}", level="ERROR")
    # Legacy prefix/suffix fields remain supported for old saved tasks.
    prefix = str((task or {}).get("sync_name_prefix") or "")
    suffix = str((task or {}).get("sync_name_suffix") or "")
    if prefix or suffix:
        stem, ext = os.path.splitext(name)
        name = f"{prefix}{stem}{suffix}{ext}"
    return _fm()._shorten_sync_name(name) if shorten else name


def _organized_relative_path(filename, task, sequence_number=None, *, shorten=True):
    """Organize only the basename while preserving recursive path parents."""
    raw = str(filename or "").replace("\\", os.sep)
    normalized = os.path.normpath(raw)
    if normalized in ("", ".") or os.path.isabs(normalized):
        return _fm()._organized_filename(os.path.basename(normalized), task, sequence_number, shorten=shorten)
    directory, basename = os.path.split(normalized)
    organized = _fm()._organized_filename(basename, task, sequence_number, shorten=shorten)
    relative = os.path.join(directory, organized) if directory else organized
    return _fm()._normalize_destination_relative_path(relative) if shorten else relative


def _single_file_flatten_name(directory_path, media_path, task):
    """Use the directory title when a single media file only has an ASCII code name."""
    organized_name = _fm()._organized_filename(os.path.basename(media_path), task)
    if not (task or {}).get("sync_inherit_parent_name_for_alnum_single_file", False):
        return organized_name
    stem, extension = os.path.splitext(organized_name)
    if not stem or not re.fullmatch(r"[A-Za-z0-9]+", stem):
        return organized_name
    directory_name = os.path.basename(os.path.normpath(str(directory_path or ""))).strip(" .")
    if not directory_name or re.match(r"^b(?:t)?ih_[0-9a-f]+$", directory_name, re.IGNORECASE):
        return organized_name
    inherited_name = _fm()._organized_filename(f"{directory_name}{extension}", task)
    return inherited_name or organized_name


def _directory_name_from_eligible_file(filepath, eligible_files, task):
    """Use a meaningful media filename for hash-named torrent directories."""
    current = os.path.basename(os.path.normpath(str(filepath or "")))
    if not re.match(r"^b(?:t)?ih_[0-9a-f]+$", current, re.IGNORECASE):
        return ""
    stems = []
    for media_path in sorted(eligible_files or []):
        name = _fm()._organized_filename(os.path.basename(media_path), task, shorten=False)
        stem, _ext = os.path.splitext(name)
        stem = re.sub(r"\s+", " ", stem).strip(" .")
        if stem:
            stems.append(stem)
    if not stems:
        return ""
    if len(stems) == 1:
        return re.sub(r"(?:[ ._-]+(?:第\s*)?\d{1,4}|[ ._-]+\(\d+\))$", "", stems[0]).strip(" ._-()") or stems[0]
    common = os.path.commonprefix(stems)
    common = re.sub(r"(?:[ ._-]+(?:第\s*)?\d{1,4}|[ ._-]+\(\d+\))$", "", common)
    common = common.rstrip(" ._-()")
    return common or stems[0]


def _organize_directory_filenames(directory_path, sync_rename_rules, handle_duplicate, original_names=None):
    """Apply sync rename rules to files inside a transferred directory."""
    renamed = {}
    if not os.path.isdir(directory_path):
        return renamed
    rules = list(sync_rename_rules or [])
    task = {"sync_rename_rules": rules}
    uses_sequence = any(
        "{n}" in (str(rule.get("replacement", "")) if isinstance(rule, dict) else str(rule))
        for rule in rules
    )
    sequence_patterns = []
    if uses_sequence:
        for rule in rules:
            raw_pattern = rule.get("pattern", "") if isinstance(rule, dict) else str(rule).split("=>", 1)[0]
            try:
                sequence_patterns.append(re.compile(str(raw_pattern)))
            except re.error:
                continue
    for root, _dirs, files in os.walk(directory_path):
        ordered_files = sorted(files, key=lambda value: value.casefold())
        sequence = 0
        for current_name in ordered_files:
            source_path = os.path.join(root, current_name)
            original_name = (original_names or {}).get(source_path, current_name)
            if uses_sequence and any(pattern.search(original_name) for pattern in sequence_patterns):
                sequence += 1
            organized_name = _fm()._organized_filename(
                original_name, task, sequence_number=sequence if sequence else None
            )
            if organized_name == current_name:
                continue
            target_path = _fm().resolve_destination_path(root, organized_name, handle_duplicate)
            if target_path == source_path:
                continue
            if os.path.exists(target_path):
                if handle_duplicate == "skip":
                    _fm().log_message(f"⏭️ 目录内整理目标已存在，跳过重命名: {source_path} -> {target_path}")
                    continue
                if handle_duplicate == "overwrite":
                    os.remove(target_path)
            os.replace(source_path, target_path)
            renamed[source_path] = target_path
            _fm().log_message(f"✏️ 目录内文件名整理: {original_name} -> {os.path.basename(target_path)}")
    return renamed


def _directory_has_long_names(directory_path):
    return any(
        _fm()._shorten_sync_name(name) != name
        for _root, dirs, files in os.walk(directory_path)
        for name in dirs + files
    )

def _file_meets_sync_size(filepath, task):
    try:
        minimum = int((task or {}).get("sync_min_file_size_bytes") or 0)
        return minimum <= 0 or os.path.getsize(filepath) >= minimum
    except (OSError, TypeError, ValueError):
        return True


def _cleanup_remote_source_folder_if_empty(
    source_client_115,
    source_folder_id,
    task,
    *,
    retries=1,
    retry_delay=2,
):
    """Delete a remote 115 source folder once no task-eligible entries remain."""
    extensions = _fm()._normalize_extension_whitelist(
        task.get("extension_whitelist", task.get("allowed_extensions", []))
    )
    filter_mode = task.get("extension_filter_mode", "whitelist")
    suffixes, is_blacklist = _fm()._compile_extension_filter(extensions, filter_mode)
    try:
        min_size = int(task.get("sync_min_file_size_bytes") or 0)
    except (TypeError, ValueError):
        min_size = 0
    attempts = max(1, int(retries or 1))
    for attempt in range(attempts):
        listed = source_client_115.list_folder_items(source_folder_id, limit=1150)
        pending_items = []
        for item in listed.get("items") or []:
            if item.get("is_dir"):
                pending_items.append(item)
                continue
            item_name = str(item.get("name") or "")
            if _fm()._is_incomplete_download_name(item_name):
                continue
            if suffixes and not _fm()._name_passes_compiled_filter(item_name, suffixes, is_blacklist):
                continue
            try:
                if int(item.get("size") or 0) < min_size:
                    continue
            except (TypeError, ValueError):
                pass
            pending_items.append(item)
        if listed.get("success") and not pending_items:
            folder_result = source_client_115.delete_items([source_folder_id])
            if folder_result.get("success"):
                return True
        if attempt < attempts - 1:
            _fm().time.sleep(retry_delay)
    return False


def _collect_cross_account_source_metadata(source_client_115, source_cid, filepath, filename):
    """Walk a cross-account 115 source folder and index entries by path and name.

    Returns ``(stale_remote, meta_by_path, meta_by_name)``.
    """
    meta_by_path = {}
    meta_by_name = {}
    source_root = source_client_115.list_folder_items(source_cid, limit=1150)
    source_folder = next(
        (
            item for item in source_root.get("items") or []
            if item.get("is_dir")
            and _fm()._remote_name_key(item.get("name")) == _fm()._remote_name_key(os.path.basename(filepath))
        ),
        None,
    )

    def collect_source_metadata(folder_id, prefix=""):
        listed = source_client_115.list_folder_items(folder_id, limit=1150)
        if not listed.get("success"):
            return False
        for item in listed.get("items") or []:
            item_name = str(item.get("name") or "")
            rel_item = os.path.join(prefix, item_name) if prefix else item_name
            if item.get("is_dir"):
                if not collect_source_metadata(item.get("id"), rel_item):
                    return False
            else:
                norm_rel = os.path.normpath(rel_item)
                meta_by_path[norm_rel] = item
                meta_by_path[_fm()._remote_name_key(norm_rel)] = item
                name_key = _fm()._remote_name_key(item_name)
                meta_by_name.setdefault(name_key, []).append(item)
                # CloudFS appends "(1)", "(2)", ... to duplicate names;
                # the 115 API returns the original duplicate name. Keep a
                # second key so size can disambiguate those entries.
                deduped_name = re.sub(r"\(\d+\)(?=\.[^.]+$)", "", item_name)
                deduped_key = _fm()._remote_name_key(deduped_name)
                if deduped_key != name_key:
                    meta_by_name.setdefault(deduped_key, []).append(item)
        return True

    if not source_folder:
        if _fm()._remote_missing_result(source_root):
            _fm().log_message(f"ℹ️ 源账号已不存在该目录，停止监控本地残留: {filename}")
            return True, meta_by_path, meta_by_name
        _fm().log_message(
            f"⚠️ 源账号 API 未能读取目录树，改用挂载文件本地校验: {filename}",
            level="WARNING",
        )
    elif not collect_source_metadata(source_folder.get("id")):
        _fm().log_message(
            f"⚠️ 源账号 API 未能读取完整目录树，改用挂载文件本地校验: {filename}",
            level="WARNING",
        )
    return False, meta_by_path, meta_by_name


def _resolve_cross_account_file_meta(source_file, rel_path, meta_by_path, meta_by_name):
    norm_rel = os.path.normpath(rel_path)
    source_meta = meta_by_path.get(norm_rel) or meta_by_path.get(_fm()._remote_name_key(norm_rel))
    local_size = os.path.getsize(source_file)
    local_basename = os.path.basename(source_file)
    name_key = _fm()._remote_name_key(local_basename)
    candidates = meta_by_name.get(name_key) or []
    if not candidates:
        deduped_local = re.sub(r"\(\d+\)(?=\.[^.]+$)", "", local_basename)
        candidates = meta_by_name.get(_fm()._remote_name_key(deduped_local)) or []
    # Prefer the metadata whose remote size matches the mounted file.
    # This resolves duplicate API names such as G1103.mp4 / G1103(1).mp4 deterministically.
    size_match = next(
        (item for item in candidates if str(item.get("size") or "") == str(local_size)),
        None,
    )
    return size_match or source_meta


def _process_single_file_directory_second_transfer(
    filepath,
    filename,
    only_file,
    destination_dir,
    action_type,
    handle_duplicate,
    task,
    client_115,
    target_cid,
    extension_whitelist,
    source_client_115,
    source_cid,
):
    flat_name = _fm()._single_file_flatten_name(filepath, only_file, task)
    _fm().log_message(f"📁 单文件目录扁平化: {os.path.basename(only_file)} -> {flat_name}")
    delete_source = action_type in ("move", "copy_and_delete") or task.get("delete_source_after_transfer", False)
    if source_client_115 and source_cid:
        source_root = source_client_115.list_folder_items(source_cid, limit=1150)
        source_folder = next(
            (
                item for item in source_root.get("items") or []
                if item.get("is_dir")
                and _fm()._remote_name_key(item.get("name")) == _fm()._remote_name_key(os.path.basename(filepath))
            ),
            None,
        )
        if not source_folder and _fm()._remote_missing_result(source_root):
            _fm().log_message(f"ℹ️ 源账号已不存在该目录，停止监控本地残留: {filename}")
            return {"success": True, "stale_remote": True, "failed": 0}
        source_items = (
            source_client_115.list_folder_items(source_folder["id"], limit=1150)
            if source_folder
            else {"items": []}
        )
        source_meta = next(
            (
                item for item in source_items.get("items") or []
                if not item.get("is_dir")
                and _fm()._remote_name_key(item.get("name")) == _fm()._remote_name_key(os.path.basename(only_file))
            ),
            None,
        )
        if not source_meta or not source_meta.get("sha1") or not source_meta.get("size"):
            _fm().log_message(
                f"⚠️ 源账号 API 未找到完整文件元数据，改用挂载文件本地校验: {filename}",
                level="WARNING",
            )
            fallback_sha1 = _fm().compute_sha1(only_file)
            if not fallback_sha1:
                _fm().log_message(
                    f"⏳ 源文件暂不可读（SHA1 计算失败），保留源文件等待重试: {filename}",
                    level="WARNING",
                )
                return {"success": False, "failed": 1, "retry_after": _fm().time.monotonic() + 60}
            check = client_115.check_file_exists(
                fallback_sha1, os.path.getsize(only_file), flat_name,
                target=f"U_1_{target_cid}", file_path=only_file,
            )
            if _fm()._complete_second_transfer_hit(
                check, only_file, flat_name, "copy", False, client_115, f"U_1_{target_cid}",
                notify_path=os.path.join(destination_dir, flat_name),
            ):
                if delete_source:
                    os.remove(only_file)
                _fm()._cleanup_completed_source_subdir(filepath, task, True)
                return {"success": True, "second_transferred": 1, "local_synced": 0, "failed": 0}
            _fm().log_message(f"⚠️ 挂载文件本地校验未命中，保留源文件: {filename}", level="ERROR")
            return {"success": False, "failed": 1, "retry_after": _fm().time.monotonic() + 60}
        check = client_115.check_file_exists(
            source_meta["sha1"], int(source_meta["size"]), flat_name,
            target=f"U_1_{target_cid}", file_path=None,
            range_reader=(
                (lambda sign_check, pc=source_meta.get("pickcode"): source_client_115.read_remote_range(pc, sign_check))
                if source_meta.get("pickcode") else None
            ),
        )
        if _fm()._complete_second_transfer_hit(
            check, only_file, flat_name, "copy", False, client_115, f"U_1_{target_cid}",
            notify_path=os.path.join(destination_dir, flat_name),
        ):
            if delete_source:
                deleted = source_client_115.delete_items([source_meta["id"]])
                if deleted.get("success"):
                    folder_deleted = _cleanup_remote_source_folder_if_empty(
                        source_client_115,
                        source_folder["id"],
                        task,
                        retries=5,
                        retry_delay=2,
                    )
                    if folder_deleted:
                        _fm().log_message(f"🗑️ 跨账号秒传完成，已删除源账号空目录: {filename}")
                    else:
                        _fm().log_message(f"⚠️ 源文件已删除，但源账号目录暂未清空，将由后续扫描重试: {filename}")
                    if os.path.isdir(filepath):
                        try:
                            os.rmdir(filepath)
                        except OSError:
                            pass
            return {"success": True, "second_transferred": 1, "local_synced": 0, "failed": 0}
        _fm().log_message(f"⚠️ 跨账号 API 秒传未命中，保留源文件且不回退下载: {flat_name}", level="ERROR")
        return {"success": False, "failed": 1, "second_transfer_missed": True}

    # Reuse these on the local fallback below instead of hashing the file
    # twice; a multi-gigabyte episode would otherwise pay for it again.
    flat_sha1 = None
    flat_size = 0
    try:
        flat_sha1 = _fm().compute_sha1(only_file)
        if not flat_sha1:
            _fm().log_message(
                f"⏳ 源文件暂不可读（SHA1 计算失败），保留源文件等待重试: {flat_name}",
                level="WARNING",
            )
            return {"success": False, "failed": 1, "retry_after": _fm().time.monotonic() + 60}
        flat_size = os.path.getsize(only_file)
        check = client_115.check_file_exists(
            flat_sha1,
            flat_size,
            flat_name,
            target=f"U_1_{target_cid}",
            file_path=only_file,
        )
    except Exception as exc:
        check = {"success": False, "message": str(exc)}
    if _fm()._complete_second_transfer_hit(
        check,
        only_file,
        flat_name,
        action_type,
        task.get("delete_source_after_transfer", False),
        client_115,
        f"U_1_{target_cid}",
        notify_path=os.path.join(destination_dir, flat_name),
    ):
        if os.path.isdir(filepath):
            _fm()._remove_empty_directory_tree(filepath)
        return {"success": True, "second_transferred": 1, "local_synced": 0, "failed": 0}
    if not check.get("need_upload"):
        _fm().log_message(
            f"⚠️ 115 秒传失败，保留源文件: {flat_name}; {_fm()._format_second_transfer_failure(check)}",
            level="ERROR",
        )
        return {"success": False, "failed": 1, "retry_after": _fm().time.monotonic() + 60}
    _fm().log_message(f"⚠️ 单文件目录秒传未命中，回退本地 {action_type}: {flat_name}")
    flattened = _fm().perform_local_action(
        only_file, flat_name, destination_dir, action_type, handle_duplicate,
        # The fallback still publishes through the same 115 backend.
        client_115=client_115,
        file_sha1=flat_sha1,
        file_size=flat_size,
        target=f"U_1_{target_cid}",
        extension_whitelist=extension_whitelist,
        extension_filter_mode=task.get("extension_filter_mode", "whitelist"),
        delete_source_after_transfer=task.get("delete_source_after_transfer", False),
        sync_rename_rules=task.get("sync_rename_rules"),
        sync_min_file_size_bytes=task.get("sync_min_file_size_bytes", 0),
        sync_delete_small_files=bool(task.get("sync_delete_small_files", False)),
        sync_inherit_parent_name_for_alnum_single_file=bool(
            task.get("sync_inherit_parent_name_for_alnum_single_file", False)
        ),
    )
    if flattened and os.path.isdir(filepath):
        _fm()._remove_empty_directory_tree(filepath)
    return {"success": bool(flattened), "local_synced": 1 if flattened else 0, "failed": 0 if flattened else 1}


def _process_directory_with_second_transfer(
    filepath,
    filename,
    destination_dir,
    action_type,
    handle_duplicate,
    task,
    client_115,
    target_cid,
    extension_whitelist,
    source_client_115=None,
    source_cid="",
):
    files = list(_fm()._iter_recursive_sync_files(filepath, extension_whitelist, task.get("extension_filter_mode", "whitelist")))
    eligible_files = []
    filtered_small_files = []
    for source_file, rel_path in files:
        if _fm()._file_meets_sync_size(source_file, task):
            eligible_files.append((source_file, rel_path))
            continue
        filtered_small_files.append(source_file)
        _fm().log_message(f"⏭️ 115 目录同步跳过低于大小下限文件: {source_file}")
    files = eligible_files
    if not files:
        if task.get("sync_delete_small_files", False):
            for source_file in filtered_small_files:
                try:
                    os.remove(source_file)
                    _fm().log_message(f"🗑️ 115 目录同步删除低于大小下限文件: {source_file}")
                except OSError as exc:
                    _fm().log_message(f"⚠️ 删除低于大小下限文件失败: {source_file}: {exc}", level="ERROR")
        _fm()._cleanup_completed_source_subdir(filepath, task, True)
        _fm().log_message(f"✅ 目录无可同步文件，按过滤策略完成: {filename}")
        return {"success": True, "filtered": True, "failed": 0}
    if len(files) == 1 and not (action_type == "copy" and not task.get("delete_source_after_transfer", False)):
        only_file, _rel_path = files[0]
        return _process_single_file_directory_second_transfer(
            filepath,
            filename,
            only_file,
            destination_dir,
            action_type,
            handle_duplicate,
            task,
            client_115,
            target_cid,
            extension_whitelist,
            source_client_115,
            source_cid,
        )

    ensure_folder = getattr(client_115, "ensure_folder_path", None)
    if not callable(ensure_folder):
        _fm().log_message(f"⚠️ 115 客户端不支持目录秒传，保留源文件: {filename}", level="ERROR")
        return {"success": False, "failed": len(files), "retry_after": _fm().time.monotonic() + 60}

    root_result = ensure_folder(str(target_cid), [filename])
    if not root_result.get("success") or not root_result.get("cid"):
        _fm().log_message(
            f"⚠️ 115 目标目录不可用，保留源文件并等待重试: {filename}; "
            f"{root_result.get('message') or root_result.get('error') or '未返回目录 CID'}",
            level="ERROR",
        )
        return {"success": False, "failed": len(files), "retry_after": _fm().time.monotonic() + 60}

    source_meta_by_path = {}
    source_meta_by_name = {}
    cross_account = bool(source_client_115 and source_cid) and (
        task.get("source_115_account", "primary") != task.get("target_115_account", "primary")
    )
    if cross_account:
        stale_remote, source_meta_by_path, source_meta_by_name = _collect_cross_account_source_metadata(
            source_client_115,
            source_cid,
            filepath,
            filename,
        )
        if stale_remote:
            return {"success": True, "stale_remote": True, "failed": 0}

    local_root = os.path.join(destination_dir, filename)
    transferred = 0
    local_synced = 0
    skipped = 0
    failed = 0
    delete_source = action_type in ("move", "copy_and_delete") or task.get("delete_source_after_transfer", False)

    for source_file, rel_path in files:
        rel_dir = os.path.dirname(_fm()._normalize_destination_relative_path(rel_path))
        source_basename = os.path.basename(source_file)
        basename = _fm()._organized_filename(source_basename, task)
        local_dir = os.path.join(local_root, rel_dir) if rel_dir else local_root
        receipt_enabled = action_type == "copy" and not delete_source and not cross_account
        if receipt_enabled and _fm()._sync_copy_receipt(source_file, os.path.join(local_dir, basename), task, target_cid):
            skipped += 1
            _fm().log_message(f"⏭️ 文件未变化且已同步，跳过重复上传: {rel_path}")
            continue
        if _fm()._cloudfs_mount_key(local_dir) and not _fm()._cloudfs_mount_key(source_file):
            _, stage_state = _fm()._cloudfs_file_stage_state(source_file, os.path.join(local_dir, basename))
            if stage_state:
                synced = _fm().perform_local_action(
                    source_file, basename, local_dir, action_type, handle_duplicate,
                    client_115=client_115, delete_source_after_transfer=delete_source,
                )
                if synced:
                    local_synced += 1
                    if receipt_enabled:
                        _fm()._sync_copy_receipt(source_file, os.path.join(local_dir, basename), task, target_cid, save=True)
                else:
                    failed += 1
                continue
        source_stat = os.stat(source_file)
        source_fingerprint = f"{source_stat.st_size}:{source_stat.st_mtime_ns}"
        parent_parts = [filename] + [part for part in re.split(r"[\\/]+", rel_dir) if part]
        folder_result = ensure_folder(str(target_cid), parent_parts)
        if not folder_result.get("success") or not folder_result.get("cid"):
            failed += 1
            _fm().log_message(
                f"⚠️ 115 子目录不可用，保留源文件并等待重试: {rel_path}; "
                f"{folder_result.get('message') or folder_result.get('error')}",
                level="ERROR",
            )
            continue
        remote_cid = str(folder_result["cid"])

        if basename != source_basename:
            _fm().log_message(f"✏️ 115 目录同步重命名: {source_basename} -> {basename}")
        check = {}
        file_sha1 = None
        source_meta = None
        if remote_cid:
            try:
                if cross_account:
                    source_meta = _resolve_cross_account_file_meta(
                        source_file,
                        rel_path,
                        source_meta_by_path,
                        source_meta_by_name,
                    )
                if cross_account and (
                    not source_meta or not source_meta.get("sha1") or not source_meta.get("size") or not source_meta.get("id")
                ):
                    _fm().log_message(f"⚠️ 源账号 API 未找到完整文件元数据，改用挂载文件本地校验: {rel_path}", level="WARNING")
                    fallback_sha1 = _fm().compute_sha1(source_file)
                    if not fallback_sha1:
                        failed += 1
                        _fm().log_message(f"⏳ 源文件暂不可读（SHA1 计算失败），保留源文件等待重试: {rel_path}", level="WARNING")
                        continue
                    file_sha1 = fallback_sha1
                    check = client_115.check_file_exists(
                        fallback_sha1, os.path.getsize(source_file), basename,
                        target=f"U_1_{remote_cid}", file_path=source_file,
                    )
                else:
                    _fm().log_message(f"🔍 秒传前校验文件 SHA1（读取源文件，不上传内容）: {rel_path}")
                    file_sha1 = source_meta["sha1"] if cross_account else _fm().compute_sha1(source_file)
                    if not file_sha1:
                        failed += 1
                        _fm().log_message(f"⏳ 源文件暂不可读（SHA1 计算失败），保留源文件等待重试: {rel_path}", level="WARNING")
                        continue
                    if not cross_account:
                        after_hash = os.stat(source_file)
                        if f"{after_hash.st_size}:{after_hash.st_mtime_ns}" != source_fingerprint:
                            failed += 1
                            _fm().log_message(f"⏳ 校验期间源文件发生变化，等待稳定后重试: {rel_path}")
                            continue
                        # Hashing a NAS file can take minutes. A downstream organizer
                        # may remove empty target directories during that time.
                        folder_result = ensure_folder(str(target_cid), parent_parts)
                        if not folder_result.get("success") or not folder_result.get("cid"):
                            failed += 1
                            _fm().log_message(
                                f"⚠️ 校验后无法重新定位 115 目录: {rel_path}; "
                                f"{folder_result.get('message') or folder_result.get('error')}",
                                level="ERROR",
                            )
                            continue
                        remote_cid = str(folder_result["cid"])
                    check = client_115.check_file_exists(
                        file_sha1,
                        int(source_meta["size"]) if cross_account else os.path.getsize(source_file),
                        basename, target=f"U_1_{remote_cid}", file_path=source_file,
                        range_reader=None,
                    )
            except Exception as e:
                check = {"success": False, "message": str(e)}

            check_text = str(check.get("message") or check.get("error") or "")
            if "10014" in check_text or "目录不存在" in check_text:
                folder_result = ensure_folder(str(target_cid), parent_parts)
                if folder_result.get("success") and folder_result.get("cid"):
                    remote_cid = str(folder_result["cid"])
                    retry_sha1 = file_sha1 or _fm().compute_sha1(source_file)
                    if not retry_sha1:
                        failed += 1
                        _fm().log_message(
                            f"⏳ 源文件暂不可读（SHA1 计算失败），保留源文件等待重试: {rel_path}",
                            level="WARNING",
                        )
                        continue
                    retry_size = (
                        int(source_meta["size"])
                        if (cross_account and isinstance(source_meta, dict) and source_meta.get("size"))
                        else os.path.getsize(source_file)
                    )
                    check = client_115.check_file_exists(
                        retry_sha1,
                        retry_size,
                        basename,
                        target=f"U_1_{remote_cid}",
                        file_path=source_file,
                    )

        if remote_cid and _fm()._complete_second_transfer_hit(
            check,
            source_file,
            basename,
            "copy" if cross_account else action_type,
            False if cross_account else task.get("delete_source_after_transfer", False),
            client_115,
            f"U_1_{remote_cid}",
            notify_path=os.path.join(local_dir, basename),
        ):
            if cross_account and delete_source:
                source_id = source_meta.get("id") if isinstance(source_meta, dict) else None
                if not source_id:
                    _fm().log_message(
                        f"⚠️ 目标秒传成功，但源账号文件元数据缺失（API 未返回 id），"
                        f"改用挂载侧删除源文件: {rel_path}",
                        level="WARNING",
                    )
                    try:
                        os.remove(source_file)
                    except OSError:
                        pass
                else:
                    deleted = source_client_115.delete_items([source_id])
                    if not deleted.get("success"):
                        _fm().log_message(
                            f"⚠️ 目标秒传成功，源账号文件 API 删除暂未完成，将由目录清理继续处理: {rel_path}; "
                            f"{deleted.get('message') or deleted.get('error') or deleted.get('response') or '未知错误'}",
                            level="WARNING",
                        )
                    else:
                        try:
                            os.remove(source_file)
                        except OSError:
                            pass
            transferred += 1
            if receipt_enabled:
                _fm()._sync_copy_receipt(
                    source_file,
                    os.path.join(local_dir, basename),
                    task,
                    target_cid,
                    save=True,
                    expected=source_fingerprint,
                )
            continue

        check_message = str(check.get("message") or check.get("error") or "")
        api_transfer_failure = any(
            marker in check_message.lower()
            for marker in ("目录不存在", "upload_init", "初始化上传", "源账号 api", "metadata", "sign_check", "二次校验")
        ) or bool(check.get("source_metadata_missing"))
        if cross_account:
            failed += 1
            _fm().log_message(
                f"⚠️ 115 秒传链路失败，跳过 CloudFS 跨挂载回退并保留源文件: {source_basename}"
                f"; {check_message or '等待下次重试'}",
                level="ERROR",
            )
            continue

        if api_transfer_failure or not check.get("need_upload"):
            failed += 1
            _fm().log_message(
                f"⚠️ 115 秒传链路失败，跳过 CloudFS 跨挂载回退并保留源文件: {source_basename}"
                f"; {check_message or '等待下次重试'}",
                level="ERROR",
            )
            continue

        local_dir = os.path.join(local_root, rel_dir) if rel_dir else local_root
        os.makedirs(local_dir, exist_ok=True)
        if _fm().perform_local_action(
            source_file,
            basename,
            local_dir,
            action_type,
            handle_duplicate,
            enable_mid_copy_check=bool(task.get("enable_mid_copy_check")),
            client_115=client_115,
            file_sha1=file_sha1,
            file_size=source_stat.st_size,
            target=f"U_1_{remote_cid}",
            check_interval=task.get("mid_copy_check_interval", 30),
            chunk_size=task.get("mid_copy_chunk_size", 8 * 1024 * 1024),
            extension_whitelist=extension_whitelist,
            extension_filter_mode=task.get("extension_filter_mode", "whitelist"),
            delete_source_after_transfer=task.get("delete_source_after_transfer", False),
        ):
            local_synced += 1
            if receipt_enabled:
                _fm()._sync_copy_receipt(
                    source_file,
                    os.path.join(local_dir, basename),
                    task,
                    target_cid,
                    save=True,
                    expected=source_fingerprint,
                )
        else:
            failed += 1

    processed = transferred + local_synced + skipped
    all_files_processed = bool(files) and processed == len(files) and failed == 0
    if (
        all_files_processed
        and source_client_115
        and source_cid
        and delete_source
    ):
        try:
            source_root = source_client_115.list_folder_items(source_cid, limit=1150)
            source_folder = next(
                (
                    item for item in source_root.get("items") or []
                    if item.get("is_dir")
                    and _fm()._remote_name_key(item.get("name")) == _fm()._remote_name_key(os.path.basename(filepath))
                ),
                None,
            )
            if source_folder and _cleanup_remote_source_folder_if_empty(
                source_client_115,
                source_folder["id"],
                task,
                retries=1,
            ):
                _fm().log_message(f"🗑️ 跨账号目录整理完成，已删除源账号目录: {filename}")
        except Exception as exc:
            _fm().log_message(f"⚠️ 删除源账号目录失败，保留目录: {filename}: {exc}", level="ERROR")
    if all_files_processed and task.get("sync_remove_empty_subdirs", False) and os.path.isdir(filepath):
        _fm()._cleanup_completed_source_subdir(filepath, task, True)
    elif delete_source and all_files_processed:
        _fm()._remove_empty_directory_tree(filepath)
    if not all_files_processed:
        _fm().log_message(
            f"⚠️ 115 目录同步未完整完成，保留源目录: {filename} | 候选 {len(files)}，成功 {processed}，失败 {failed}",
            level="ERROR",
        )
    _fm().log_message(
        f"✅ 目录处理完成: {filename} | 秒传 {transferred} 个，本地同步 {local_synced} 个，已同步跳过 {skipped} 个，失败 {failed} 个"
    )
    return {
        "success": all_files_processed,
        "second_transferred": transferred,
        "local_synced": local_synced,
        "skipped": skipped,
        "failed": failed,
        "retry_after": (_fm().time.monotonic() + 60) if not all_files_processed else 0,
    }


__all__ = [
    "_directory_has_long_names",
    "_directory_name_from_eligible_file",
    "_file_meets_sync_size",
    "_organize_directory_filenames",
    "_organized_filename",
    "_organized_relative_path",
    "_process_directory_with_second_transfer",
    "_single_file_flatten_name",
]
