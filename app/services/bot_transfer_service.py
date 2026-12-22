"""Bot 115 / 光鸭分享转存、进程隔离、延迟复检、目录清理与离线双账号故障转移服务（从 app/bot_monitor.py 拆分）。"""

import datetime
import hashlib
import html
import json
import os
import re
import sys
import uuid
from typing import Any, Dict, List, Optional, Set, Tuple


def _bm():
    mod = sys.modules.get("app.bot_monitor") or sys.modules.get("bot_monitor")
    if mod is not None:
        return mod
    try:
        from .. import bot_monitor as _m
        return _m
    except ImportError:
        import bot_monitor as _m
        return _m


def _115_transfer_result_is_timeout(result: dict) -> bool:
    if not isinstance(result, dict):
        return False
    error = str(result.get("error") or "").upper()
    message = str(result.get("message") or "").lower()
    timeout_errors = {
        "TRANSFER_TIMEOUT",
        "SHARE_RECEIVE_TIMEOUT",
        "SHARE_SNAP_TIMEOUT",
        "OFFLINE_TIMEOUT",
    }
    return error in timeout_errors or "timeout" in message or "timed out" in message or "超时" in message


def _115_transfer_result_is_retriable_405(result: dict) -> bool:
    if not isinstance(result, dict) or result.get("success"):
        return False
    error = str(result.get("error") or "").upper()
    message = str(result.get("message") or "").lower()
    if "405" not in message and "method not allowed" not in message:
        return False
    retriable_errors = {
        "SHARE_SNAP_FAILED",
        "SHARE_RECEIVE_FAILED",
        "SHARE_RECEIVE_EXCEPTION",
        "TRANSFER_EXCEPTION",
    }
    return (
        error in retriable_errors
        or "webapi.115.com/share/" in message
        or "method not allowed" in message
    )


def _115_transfer_result_is_retriable_connection(result: dict) -> bool:
    """Identify a stale/broken transport that is safe to retry with a new client.

    p115client can return transport exceptions as a normal failure dictionary
    (rather than raising them), so checking only the outer async exception is
    not enough.  A fresh client gets a new requests/p115 session and avoids
    reusing the socket that produced ``BrokenPipeError``.
    """
    if not isinstance(result, dict) or result.get("success"):
        return False
    error = str(result.get("error") or "").upper()
    message = str(result.get("message") or "").lower()
    if error not in {
        "SHARE_SNAP_FAILED",
        "SHARE_RECEIVE_FAILED",
        "SHARE_RECEIVE_EXCEPTION",
        "TRANSFER_EXCEPTION",
    } and not message:
        return False
    return any(
        marker in message
        for marker in (
            "broken pipe",
            "connection reset",
            "connection aborted",
            "remote end closed",
            "unexpected eof",
            "unexpected_eof",
            "eof occurred",
            "connection closed",
        )
    )


def _115_transfer_exception_is_retriable_connection(exc: Exception) -> bool:
    text = f"{type(exc).__name__}: {exc}".lower()
    return any(
        marker in text
        for marker in (
            "broken pipe",
            "connection reset",
            "connection aborted",
            "remote end closed",
            "unexpected eof",
            "unexpected_eof",
            "eof occurred",
            "connection closed",
        )
    )


def _sanitize_115_transfer_connection_error(result: dict) -> dict:
    """Keep low-level socket details out of Telegram-facing error messages."""
    if not _bm()._115_transfer_result_is_retriable_connection(result):
        return result
    sanitized = dict(result)
    sanitized["message"] = "115 网络连接暂时中断，自动重试仍失败，请稍后重试或手动转存。"
    sanitized.setdefault("error", "TRANSFER_CONNECTION_FAILED")
    return sanitized


def _should_process_isolate_115_share(client_115, config: dict) -> bool:
    if not _bm().Client115 or not _bm()._get_115_cookie(config):
        return False
    disabled = str((config or {}).get("115_transfer_process_isolation") or "").strip().lower()
    if disabled in ("0", "false", "no", "off"):
        return False
    try:
        if not isinstance(client_115, _bm().Client115):
            return False
    except TypeError:
        return False
    return "fork" in _bm().multiprocessing.get_all_start_methods()


def _make_115_worker_result_safe(result):
    if isinstance(result, dict):
        try:
            json.dumps(result, ensure_ascii=False)
            return result
        except Exception:
            return {
                "success": bool(result.get("success")),
                "message": str(result.get("message") or "115 转存结果包含不可序列化内容"),
                "error": str(result.get("error") or "TRANSFER_RESULT_SERIALIZE_FAILED"),
            }
    return {
        "success": False,
        "message": str(result or "115 转存返回异常"),
        "error": "TRANSFER_RESULT_INVALID",
    }


def _run_115_share_transfer_worker(cookie: str, link: str, kwargs: dict, result_queue) -> None:
    result = None
    try:
        if not _bm().Client115:
            result = {
                "success": False,
                "message": "115 组件未安装（p115client 不可用）",
                "error": "P115CLIENT_NOT_AVAILABLE",
            }
        else:
            client = _bm().Client115(cookie=cookie)
            result = client.receive_share_link(link, **dict(kwargs or {}))
    except Exception as e:
        result = {
            "success": False,
            "message": f"115 转存异常: {type(e).__name__}: {e}",
            "error": "TRANSFER_EXCEPTION",
        }
    try:
        result_queue.put(_bm()._make_115_worker_result_safe(result), block=False)
    except Exception:
        pass


async def _receive_115_share_link_process_isolated(config: dict, link: str, timeout_seconds: int, **kwargs) -> dict:
    cookie = _bm()._get_115_cookie(config)
    if not cookie:
        return {
            "success": False,
            "message": "未配置 115 Cookie，请先在网页配置中保存",
            "error": "COOKIE_MISSING",
        }

    ctx = _bm().multiprocessing.get_context("fork")
    result_queue = ctx.Queue(maxsize=1)
    proc = ctx.Process(
        target=_bm()._run_115_share_transfer_worker,
        args=(cookie, link, dict(kwargs or {}), result_queue),
        daemon=True,
    )
    proc.start()

    result = None
    deadline = _bm().time.monotonic() + max(1, int(timeout_seconds or 90))
    try:
        while _bm().time.monotonic() < deadline:
            try:
                result = result_queue.get_nowait()
                break
            except _bm().queue.Empty:
                pass

            if not proc.is_alive():
                proc.join(timeout=0.2)
                try:
                    result = result_queue.get_nowait()
                except _bm().queue.Empty:
                    result = {
                        "success": False,
                        "message": f"115 转存子进程异常退出（exit={proc.exitcode}）",
                        "error": "TRANSFER_PROCESS_EXITED",
                    }
                break

            await _bm().asyncio.sleep(min(0.2, max(0.05, deadline - _bm().time.monotonic())))

        if result is None:
            if proc.is_alive():
                proc.terminate()
                proc.join(timeout=3)
            if proc.is_alive():
                proc.kill()
                proc.join(timeout=1)
            return {
                "success": False,
                "message": f"115 转存超时（{timeout_seconds}秒），链接已解析，请稍后重试或手动转存。",
                "error": "TRANSFER_TIMEOUT",
            }

        if proc.is_alive():
            proc.join(timeout=1)
            if proc.is_alive():
                proc.terminate()
                proc.join(timeout=3)
            if proc.is_alive():
                proc.kill()
                proc.join(timeout=1)
        return _bm()._make_115_worker_result_safe(result)
    finally:
        if proc.is_alive() and result is None:
            try:
                proc.terminate()
                proc.join(timeout=1)
            except Exception:
                pass
        try:
            result_queue.close()
            result_queue.join_thread()
        except Exception:
            pass


async def _receive_115_share_link_threaded(client_115, link: str, timeout_seconds: int, **kwargs) -> dict:
    loop = _bm().asyncio.get_running_loop()
    executor = _bm().ThreadPoolExecutor(max_workers=1, thread_name_prefix="p115-share")
    future = loop.run_in_executor(executor, lambda: client_115.receive_share_link(link, **kwargs))
    try:
        return await _bm().asyncio.wait_for(future, timeout=timeout_seconds)
    finally:
        executor.shutdown(wait=False, cancel_futures=True)


def _get_115_transfer_timeout(config: dict) -> int:
    for key in ("115_transfer_timeout_seconds", "transfer_115_timeout_seconds"):
        try:
            value = int((config or {}).get(key) or 0)
        except Exception:
            value = 0
        if value > 0:
            return max(20, min(300, value))
    return 90


def _get_115_share_api_timeout(config: dict, transfer_timeout_seconds: int) -> int:
    for key in ("115_share_api_timeout_seconds", "share_115_api_timeout_seconds"):
        try:
            value = int((config or {}).get(key) or 0)
        except Exception:
            value = 0
        if value > 0:
            return max(10, min(600, value))
    try:
        return max(10, min(30, int(transfer_timeout_seconds) - 10))
    except Exception:
        return 30


def _get_guangya_transfer_timeout(config: dict) -> int:
    for key in ("guangya_transfer_timeout_seconds", "115_transfer_timeout_seconds", "transfer_115_timeout_seconds"):
        try:
            value = int((config or {}).get(key) or 0)
        except Exception:
            value = 0
        if value > 0:
            return max(20, min(300, value))
    return 90


def _get_guangya_recheck_delays(config: dict) -> list:
    """光鸭转存成功后的延迟复查秒数列表。

    分享方经常「先发更新公告、后把文件放进分享」，首次转存可能只拿到旧文件。
    默认 180 秒后按原链接复查一次；逗号分隔可配多次（如 "180,600"）；
    配 0 或留空字符串显式关闭。单次延迟限制在 30~3600 秒。
    """
    raw = str((config or {}).get("guangya_transfer_recheck_delays", "180") or "").strip()
    if not raw or raw == "0":
        return []
    delays = []
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        try:
            seconds = int(float(part))
        except (TypeError, ValueError):
            continue
        if seconds > 0:
            delays.append(max(30, min(3600, seconds)))
    return delays


def _walk_guangya_share_files_meta(client_guangya, link: str, max_depth: int = 3) -> tuple:
    """遍历分享内全部叶子文件，返回 ({file_id: season_no}, 错误信息)。"""
    try:
        share_id, code = client_guangya.parse_share_link(link)
        if not share_id:
            return {}, "未识别到有效的光鸭分享 ID"
        token, err = client_guangya._share_access_token(share_id, code)
        if err:
            return {}, err
        collected = {}
        season_parser = getattr(client_guangya, "_season_from_dir_name", None)

        def _walk(parent_id: str, depth: int, season_no: int) -> str:
            if depth > max_depth:
                return ""
            items, walk_err = client_guangya._share_files_list(token, parent_id=parent_id)
            if walk_err:
                return walk_err
            for item in items:
                if item.get("is_dir"):
                    dir_season = season_parser(item.get("name") or "") if callable(season_parser) else 0
                    sub_err = _walk(item.get("id"), depth + 1, dir_season or season_no)
                    if sub_err:
                        return sub_err
                else:
                    file_id = str(item.get("id") or "").strip()
                    if file_id:
                        collected[file_id] = int(season_no or 0)
            return ""

        err = _walk("", 0, 0)
        if err:
            return {}, err
        return collected, ""
    except Exception as exc:  # 防御：分享接口任何异常都不应炸掉主流程
        return {}, str(exc)


def _walk_guangya_share_file_ids(client_guangya, link: str, max_depth: int = 3) -> tuple:
    """遍历分享内全部叶子文件，返回 (file_id 集合, 错误信息)。同步阻塞，须放进线程调用。"""
    meta, err = _walk_guangya_share_files_meta(client_guangya, link, max_depth=max_depth)
    if err:
        return set(), err
    return set(meta.keys()), ""


async def _guangya_transfer_recheck_loop(client_guangya, config: dict, link: str,
                                         folder_name: str, base_cid: str,
                                         snapshot_ids: set, delays: list) -> None:
    """按 delays 依次复查分享，只恢复快照之后新出现的文件。

    不能用整链重转：symedia 归档后会搬走并删除目标文件夹，整链重转会把旧集
    全部拉回待归档，造成权重守卫重复拦截、不归档目录堆积。这里改为「分享
    快照差集」——首轮转存后记录分享内全部文件 ID，复查时只恢复差集，
    无新增则零动作，天然幂等。
    """
    known = set(snapshot_ids)
    try:
        for delay in delays:
            await _bm().asyncio.sleep(delay)
            try:
                current_meta, err = await _bm().asyncio.to_thread(
                    _walk_guangya_share_files_meta, client_guangya, link)
                if err:
                    _bm().logger.warning("Guangya recheck list failed link=%s err=%s", link, err)
                    continue
                current_ids = set(current_meta.keys())
                new_ids = sorted(current_ids - known)
                if not new_ids:
                    _bm().logger.info("Guangya recheck: no new files link=%s (share has %d files)",
                                link, len(current_ids))
                    continue
                _bm().logger.info("Guangya recheck: %d new file(s) in share link=%s, restoring",
                            len(new_ids), link)

                def _restore_new_files():
                    folder_id = str(base_cid or "").strip()
                    if folder_name:
                        # symedia 归档后会删掉空标题文件夹，这里幂等重建
                        folder_id, ferr = client_guangya.ensure_folder_path(
                            folder_name, parent_id=base_cid)
                        if ferr or not folder_id:
                            return {"success": False, "message": ferr or "重建标题文件夹失败"}
                    grouped = {}
                    for fid in new_ids:
                        sno = int(current_meta.get(fid) or 0)
                        grouped.setdefault(sno, []).append(fid)
                    season_parser = getattr(client_guangya, "_season_from_dir_name", None)
                    list_all = getattr(client_guangya, "_fs_files_all", None)
                    existing_season_dirs = {}
                    if any(s > 0 for s in grouped) and callable(season_parser) and callable(list_all):
                        try:
                            for entry in list_all(folder_id, strict=True):
                                if not entry.get("is_dir"):
                                    continue
                                eno = season_parser(entry.get("name") or "")
                                ename = str(entry.get("name") or "").strip().lower()
                                if eno and (eno not in existing_season_dirs or ename == f"season {eno}"):
                                    existing_season_dirs[eno] = str(entry.get("id") or "").strip()
                        except Exception as exc:
                            return {"success": False, "message": f"读取目标季目录失败：{exc}"}
                    res = {"success": True, "target_cid": folder_id}
                    for sno, group_ids in sorted(grouped.items()):
                        dest_cid = folder_id
                        if sno > 0 and callable(season_parser) and callable(list_all):
                            dest_cid = existing_season_dirs.get(sno) or ""
                            if not dest_cid:
                                dest_cid, serr = client_guangya.ensure_folder_path(
                                    f"Season {sno}", parent_id=folder_id)
                                if serr or not dest_cid:
                                    return {"success": False, "message": serr or f"创建季目录 Season {sno} 失败"}
                                existing_season_dirs[sno] = dest_cid
                        res = client_guangya.receive_share_link(
                            link, target_cid=dest_cid, file_ids=group_ids, accept_all=True)
                        if not (isinstance(res, dict) and res.get("success")):
                            return res
                    if isinstance(res, dict) and res.get("success") and folder_name:
                        try:
                            res["rename"] = client_guangya.rename_files_with_title(
                                folder_id, folder_name)
                        except Exception as exc:
                            res["rename"] = {"renamed": 0, "error": str(exc)}
                    return res

                result = await _bm().asyncio.to_thread(_restore_new_files)
                if isinstance(result, dict) and result.get("success"):
                    known.update(new_ids)
                    rename = result.get("rename") or {}
                    _bm().logger.info(
                        "Guangya recheck restore done link=%s folder=%r files=%d "
                        "rename(renamed=%s skipped=%s conflicts=%s failed=%s)",
                        link, folder_name, len(new_ids),
                        rename.get("renamed", "-"), rename.get("skipped", "-"),
                        rename.get("conflicts", "-"), rename.get("failed", "-"),
                    )
                else:
                    _bm().logger.warning(
                        "Guangya recheck restore failed link=%s message=%s",
                        link, (result or {}).get("message") if isinstance(result, dict) else result)
            except _bm().asyncio.CancelledError:
                raise
            except Exception:
                _bm().logger.exception("Guangya recheck error link=%s", link)
    finally:
        _bm()._GUANGYA_RECHECK_TASKS.pop(link, None)


def _schedule_guangya_transfer_recheck(client_guangya, config: dict, link: str,
                                       kwargs: dict, result: dict) -> None:
    """光鸭转存成功后调度延迟复查（分享方文件晚到的竞态自愈）。"""
    delays = _bm()._get_guangya_recheck_delays(config)
    if not delays:
        return
    folder_name = str((result or {}).get("folder_name") or kwargs.get("folder_name") or "").strip()
    base_cid = str(kwargs.get("target_cid") or "").strip()
    if not folder_name or not base_cid:
        # 仅「按消息标题建文件夹」模式支持复查（该模式才有去重与文件夹重建保障）
        return
    existing = _bm()._GUANGYA_RECHECK_TASKS.get(link)
    if existing is not None and not existing.done():
        _bm().logger.info("Guangya recheck already running link=%s, skip scheduling", link)
        return
    try:
        loop = _bm().asyncio.get_running_loop()
    except RuntimeError:
        return

    async def _prepare_and_run():
        snapshot, err = await _bm().asyncio.to_thread(
            _bm()._walk_guangya_share_file_ids, client_guangya, link)
        if err:
            _bm().logger.warning("Guangya recheck snapshot failed link=%s err=%s; recheck skipped",
                           link, err)
            return
        _bm().logger.info("Guangya recheck scheduled link=%s snapshot=%d files delays=%s",
                    link, len(snapshot), delays)
        await _bm()._guangya_transfer_recheck_loop(
            client_guangya, config, link, folder_name, base_cid, snapshot, delays)

    task = loop.create_task(_prepare_and_run())
    _bm()._GUANGYA_RECHECK_TASKS[link] = task


def _get_115_share_snap_max_attempts(config: dict) -> int:
    """分享列表读取的最大尝试次数（含首次），超时/连接抖动才重试，默认 2（重试 1 次）。"""
    try:
        value = int((config or {}).get("115_share_snap_max_attempts") or 0)
    except Exception:
        value = 0
    if value > 0:
        return max(1, min(4, value))
    return 2


def _get_share_folder_clean_config(config: dict) -> dict:
    raw = config.get('share_folder_clean') if isinstance(config, dict) and isinstance(config.get('share_folder_clean'), dict) else {}
    def _flag(value, default=True):
        if value is None:
            return default
        if isinstance(value, bool):
            return value
        return str(value).strip().lower() in ('true', '1', 'on', 'yes')
    return {
        "enabled": _flag(raw.get('enabled'), True),
        "append_year": _flag(raw.get('append_year'), True),
    }


def _clean_received_115_share_folders_sync(config: dict, target_cid: str, items: list, clean_override: str = '') -> list:
    """115 分享转存成功后，清洗目标目录下刚收到的顶层文件夹名。

    clean_override: 'on' 强制开 / 'off' 强制关 / '' 跟随全局配置。
    返回 [(old_name, new_name), ...]。任何失败只记日志，绝不抛异常影响转存结果。
    """
    renames = []
    try:
        if _bm().share_folder_cleaner is None:
            return renames
        override = str(clean_override or '').strip().lower()
        if override == 'off':
            return renames
        clean_cfg = _bm()._get_share_folder_clean_config(config)
        if override != 'on' and not clean_cfg.get("enabled"):
            return renames
        cid = str(target_cid or "").strip()
        if not cid:
            return renames
        dir_names = []
        for item in items or []:
            if isinstance(item, dict) and item.get('is_dir'):
                name = str(item.get('name') or '').strip()
                if name and name not in dir_names:
                    dir_names.append(name)
        if not dir_names:
            return renames
        client, err = _bm().get_115_client(config)
        if client is None:
            _bm().logger.warning("share folder clean skipped: %s", err)
            return renames
        listed = client.list_folder_items(cid, limit=1150)
        if not listed.get('success'):
            _bm().logger.warning("share folder clean list failed cid=%s: %s", cid, listed.get('message'))
            return renames
        existing = [it for it in (listed.get('items') or []) if isinstance(it, dict)]
        existing_names = {str(it.get('name') or '') for it in existing}
        tmdb_key = _bm().share_folder_cleaner.resolve_tmdb_api_key(config if isinstance(config, dict) else {})
        for name in dir_names:
            entry = next(
                (it for it in existing if it.get('is_dir') and str(it.get('name') or '') == name),
                None,
            )
            if not entry:
                continue
            try:
                new_name = _bm().share_folder_cleaner.build_clean_folder_name(
                    name,
                    tmdb_api_key=tmdb_key,
                    append_year=clean_cfg.get("append_year"),
                )
            except Exception:
                _bm().logger.exception("share folder clean build name failed: %s", name)
                continue
            if not new_name or new_name == name or new_name in existing_names:
                continue
            result = client.rename_item(entry.get('id'), new_name)
            if isinstance(result, dict) and result.get('success'):
                _bm().logger.info("share folder renamed: %s -> %s (cid=%s)", name, new_name, cid)
                renames.append((name, new_name))
                existing_names.discard(name)
                existing_names.add(new_name)
            else:
                _bm().logger.warning(
                    "share folder rename failed: %s -> %s: %s",
                    name, new_name, (result or {}).get('message') if isinstance(result, dict) else result,
                )
    except Exception:
        _bm().logger.exception("share folder clean failed")
    return renames


async def _post_clean_115_share_folders(config: dict, kwargs: dict, result: dict, clean_override: str = '') -> dict:
    if not isinstance(result, dict) or not result.get('success'):
        return result
    try:
        renames = await _bm().asyncio.to_thread(
            _bm()._clean_received_115_share_folders_sync,
            config,
            (kwargs or {}).get('target_cid'),
            result.get('items'),
            clean_override,
        )
    except Exception:
        _bm().logger.exception("share folder clean hook failed")
        return result
    if renames:
        result = dict(result)
        suffix = "；目录已改名: " + ", ".join(f"{old}→{new}" for old, new in renames)
        result['message'] = str(result.get('message') or '').rstrip('；。') + suffix
        result['folder_renames'] = [{"old": old, "new": new} for old, new in renames]
    return result


async def _receive_115_share_link_with_timeout(client_115, config: dict, link: str, **kwargs) -> dict:
    timeout_seconds = _bm()._get_115_transfer_timeout(config)
    kwargs.setdefault("api_timeout_seconds", _bm()._get_115_share_api_timeout(config, timeout_seconds))
    kwargs.setdefault("share_snap_max_attempts", _bm()._get_115_share_snap_max_attempts(config))
    # 目录名清洗的频道级覆盖（'on'/'off'/'')，内部消费，不能传给 115 接口
    clean_override = str(kwargs.pop('share_folder_clean_override', '') or '').strip().lower()
    if clean_override not in ('on', 'off'):
        clean_override = ''

    async def _receive_once(active_client):
        if _bm()._should_process_isolate_115_share(active_client, config):
            return await _bm()._receive_115_share_link_process_isolated(
                config,
                link,
                timeout_seconds,
                **kwargs,
            )
        return await _bm()._receive_115_share_link_threaded(
            active_client,
            link,
            timeout_seconds,
            **kwargs,
        )

    try:
        result = await _receive_once(client_115)
        if _bm()._115_transfer_result_is_timeout(result):
            _bm()._reset_115_client_cache(client_115)
            _bm().logger.warning(
                "115 share receive returned timeout result error=%s link=%s",
                result.get("error") if isinstance(result, dict) else "",
                link,
            )
        elif _bm()._115_transfer_result_is_retriable_405(result):
            _bm()._reset_115_client_cache(client_115)
            _bm().logger.warning(
                "115 share receive returned HTTP 405; resetting cached client and retrying once error=%s link=%s",
                result.get("error") if isinstance(result, dict) else "",
                link,
            )
            retry_client, retry_error = _bm().get_115_client(config)
            if retry_client is not None:
                result = await _receive_once(retry_client)
                if _bm()._115_transfer_result_is_timeout(result) or _bm()._115_transfer_result_is_retriable_405(result):
                    _bm()._reset_115_client_cache(retry_client)
            elif retry_error:
                _bm().logger.warning("115 share receive retry skipped: %s", retry_error)
        elif _bm()._115_transfer_result_is_retriable_connection(result):
            _bm()._reset_115_client_cache(client_115)
            _bm().logger.warning(
                "115 share receive returned a broken connection; resetting cached client and retrying once error=%s link=%s",
                result.get("error") if isinstance(result, dict) else "",
                link,
            )
            retry_client, retry_error = _bm().get_115_client(config)
            if retry_client is not None:
                result = await _receive_once(retry_client)
                if (
                    _bm()._115_transfer_result_is_timeout(result)
                    or _bm()._115_transfer_result_is_retriable_405(result)
                    or _bm()._115_transfer_result_is_retriable_connection(result)
                ):
                    _bm()._reset_115_client_cache(retry_client)
            elif retry_error:
                _bm().logger.warning("115 share receive connection retry skipped: %s", retry_error)
        return await _bm()._post_clean_115_share_folders(config, kwargs, _bm()._sanitize_115_transfer_connection_error(result), clean_override)
    except _bm().asyncio.TimeoutError:
        _bm()._reset_115_client_cache(client_115)
        _bm().logger.warning("115 share receive timed out after %ss link=%s", timeout_seconds, link)
        return {
            "success": False,
            "message": f"115 转存超时（{timeout_seconds}秒），链接已解析，请稍后重试或手动转存。",
            "error": "TRANSFER_TIMEOUT",
        }
    except Exception as exc:
        if _bm()._115_transfer_exception_is_retriable_connection(exc):
            _bm()._reset_115_client_cache(client_115)
            _bm().logger.warning(
                "115 share receive raised a broken connection; resetting cached client and retrying once link=%s",
                link,
            )
            retry_client, retry_error = _bm().get_115_client(config)
            if retry_client is not None:
                try:
                    retry_result = await _receive_once(retry_client)
                    if isinstance(retry_result, dict):
                        if (
                            _bm()._115_transfer_result_is_timeout(retry_result)
                            or _bm()._115_transfer_result_is_retriable_405(retry_result)
                            or _bm()._115_transfer_result_is_retriable_connection(retry_result)
                        ):
                            _bm()._reset_115_client_cache(retry_client)
                        return await _bm()._post_clean_115_share_folders(config, kwargs, _bm()._sanitize_115_transfer_connection_error(retry_result), clean_override)
                except Exception as retry_exc:
                    _bm().logger.warning("115 share receive connection retry failed link=%s: %s", link, retry_exc)
            elif retry_error:
                _bm().logger.warning("115 share receive connection retry skipped: %s", retry_error)
        _bm()._reset_115_client_cache(client_115)
        _bm().logger.exception("115 share receive failed link=%s", link)
        return {
            "success": False,
            "message": "115 转存异常，请稍后重试或手动转存。",
            "error": "TRANSFER_EXCEPTION",
        }


def _extract_share_item_ids(items: list) -> List[str]:
    item_ids: List[str] = []
    seen: Set[str] = set()
    for item in items or []:
        raw_id = None
        if isinstance(item, dict):
            raw_id = (
                item.get('id')
                or item.get('file_id')
                or item.get('fid')
                or item.get('fileid')
                or item.get('cid')
            )
        else:
            raw_id = (
                getattr(item, 'id', None)
                or getattr(item, 'file_id', None)
                or getattr(item, 'fid', None)
                or getattr(item, 'fileid', None)
                or getattr(item, 'cid', None)
            )
        file_id = str(raw_id or '').strip()
        if file_id and file_id not in seen:
            item_ids.append(file_id)
            seen.add(file_id)
    return item_ids


async def _receive_share_link_auto_all(receiver, client, config: dict, link: str, **kwargs) -> dict:
    receive_kwargs = dict(kwargs)
    receive_kwargs['accept_all'] = True
    result = await receiver(client, config, link, **receive_kwargs)
    if not result.get('need_select'):
        return result

    item_ids = _bm()._extract_share_item_ids(result.get('items') or [])
    if not item_ids:
        return result

    retry_kwargs = dict(kwargs)
    retry_kwargs['file_ids'] = item_ids
    retry_kwargs['accept_all'] = False
    _bm().logger.info("Share link returned selectable items; retrying transfer for all %s items link=%s", len(item_ids), link)
    retry_result = await receiver(client, config, link, **retry_kwargs)
    if retry_result.get('success') and result.get('items') and not retry_result.get('items'):
        retry_result['items'] = result.get('items')
    return retry_result


async def _receive_115_share_link_auto_all(client_115, config: dict, link: str, **kwargs) -> dict:
    return await _bm()._receive_share_link_auto_all(
        _bm()._receive_115_share_link_with_timeout,
        client_115,
        config,
        link,
        **kwargs,
    )


async def _receive_guangya_share_link_auto_all(client_guangya, config: dict, link: str, **kwargs) -> dict:
    return await _bm()._receive_share_link_auto_all(
        _bm()._receive_guangya_share_link_with_timeout,
        client_guangya,
        config,
        link,
        **kwargs,
    )


async def _receive_115_offline_link_with_timeout(client_115, config: dict, link: str, **kwargs) -> dict:
    timeout_seconds = _bm()._get_115_transfer_timeout(config)
    method = getattr(client_115, 'receive_offline_link', None)
    if method is None:
        return {
            "success": False,
            "message": "当前 115 组件不支持离线任务接口，请更新后重试。",
            "error": "OFFLINE_NOT_AVAILABLE",
        }
    try:
        task = _bm().asyncio.to_thread(method, link, **kwargs)
    except AttributeError:
        loop = _bm().asyncio.get_running_loop()
        task = loop.run_in_executor(None, lambda: method(link, **kwargs))
    try:
        result = await _bm().asyncio.wait_for(task, timeout=timeout_seconds)
        if isinstance(result, dict) and result.get('error') in ('OFFLINE_TIMEOUT', 'OFFLINE_EXCEPTION', 'OFFLINE_ADD_EXCEPTION'):
            _bm()._reset_115_client_cache(client_115)
        return result
    except _bm().asyncio.TimeoutError:
        _bm()._reset_115_client_cache(client_115)
        _bm().logger.warning("115 offline add timed out after %ss link=%s", timeout_seconds, link)
        return {
            "success": False,
            "message": f"115 离线任务添加超时（{timeout_seconds}秒），请稍后重试或手动添加。",
            "error": "OFFLINE_TIMEOUT",
        }
    except Exception:
        _bm().logger.exception("115 offline add failed link=%s", link)
        return {
            "success": False,
            "message": "115 离线任务添加异常，请稍后重试或手动添加。",
            "error": "OFFLINE_EXCEPTION",
        }


def _is_115_offline_quota_exceeded(result: dict) -> bool:
    """Detect 115 cloud-download quota exhaustion from an offline-add result."""
    if not isinstance(result, dict) or result.get('success'):
        return False
    parts = [str(result.get('message') or '')]
    response = result.get('response')
    if isinstance(response, dict):
        data = response.get('data') if isinstance(response.get('data'), dict) else {}
        parts.append(str(data.get('error_msg') or data.get('message') or ''))
        parts.append(str(response.get('error_msg') or response.get('message') or ''))
    blob = ' '.join(parts).lower()
    return any(marker in blob for marker in ('配额', '额度', 'quota', '云下载次数', '次数已用完'))


def _mark_115_offline_quota_exhausted(account: str) -> None:
    state = _bm()._load_115_offline_quota_state()
    today = _bm().time.strftime('%Y-%m-%d')
    if state.get(account) != today:
        state[account] = today
        _bm()._save_115_offline_quota_state(state)
        _bm().logger.warning("115 offline quota marked exhausted today account=%s", account)


def _clear_115_offline_quota_exhausted(account: str) -> None:
    state = _bm()._load_115_offline_quota_state()
    if account in state:
        state.pop(account, None)
        _bm()._save_115_offline_quota_state(state)
        _bm().logger.info("115 offline quota exhaustion mark cleared account=%s", account)


def _offline_quota_exhausted_today(account: str) -> bool:
    return _bm()._load_115_offline_quota_state().get(account) == _bm().time.strftime('%Y-%m-%d')


def _pick_offline_start_client(config: dict, preferred: str = 'primary'):
    """Pick the starting 115 client for offline adds.

    Skips an account whose quota was already exhausted today (once per day the
    preferred account is probed again, so a monthly quota reset self-heals).
    Returns (client, account_label, err_msg).
    """
    other = 'primary' if preferred == 'secondary' else 'secondary'
    if _bm()._offline_quota_exhausted_today(preferred):
        cookie = _bm()._get_115_secondary_cookie(config) if other == 'secondary' else _bm()._get_115_cookie(config)
        if cookie:
            client, err_msg = (_bm().get_115_secondary_client(config) if other == 'secondary' else _bm().get_115_client(config))
            if client:
                _bm().logger.info("115 offline: %s quota was exhausted today, starting directly on %s", preferred, other)
                return client, other, ''
    if preferred == 'secondary':
        client, err_msg = _bm().get_115_secondary_client(config)
    else:
        client, err_msg = _bm().get_115_client(config)
    return client, preferred, err_msg


async def _receive_115_offline_with_account_failover(client_115, account_label: str, config: dict, link: str, alt_target_cid: str = '', **kwargs):
    """Add an offline task; on quota exhaustion retry once with the alternate 115 account.

    `alt_target_cid`, when non-empty, replaces target_cid for the failover attempt
    (secondary account may have its own directory tree).
    Returns (result, account_label, failed_over, client_used).
    """
    result = await _bm()._receive_115_offline_link_with_timeout(client_115, config, link, **kwargs)
    if not _bm()._is_115_offline_quota_exceeded(result):
        if isinstance(result, dict) and result.get('success'):
            _bm()._clear_115_offline_quota_exhausted(account_label)
        return result, account_label, False, client_115
    _bm()._mark_115_offline_quota_exhausted(account_label)
    if account_label == 'secondary':
        alt_client, alt_err = _bm().get_115_client(config)
        alt_label = 'primary'
    else:
        alt_client, alt_err = _bm().get_115_secondary_client(config)
        alt_label = 'secondary'
    if not alt_client:
        _bm().logger.info("115 offline quota exhausted on %s account; no alternate account available (%s)", account_label, alt_err)
        return result, account_label, False, client_115
    _bm().logger.warning("115 offline quota exhausted on %s account, failing over to %s", account_label, alt_label)
    alt_kwargs = dict(kwargs)
    if alt_target_cid:
        alt_kwargs['target_cid'] = alt_target_cid
    alt_result = await _bm()._receive_115_offline_link_with_timeout(alt_client, config, link, **alt_kwargs)
    if isinstance(alt_result, dict) and alt_result.get('success'):
        _bm()._clear_115_offline_quota_exhausted(alt_label)
    elif _bm()._is_115_offline_quota_exceeded(alt_result):
        _bm()._mark_115_offline_quota_exhausted(alt_label)
    return alt_result, alt_label, True, alt_client


async def _receive_hdhive_resolved_link(client_115, config: dict, link: str, **kwargs) -> dict:
    """Route a resolved HDHive link to 115 share receive or 115 offline add."""
    link_type = _bm()._resource_link_type(link)
    alt_target_cid = kwargs.pop('alt_target_cid', '')
    explicit_cid = kwargs.pop('explicit_cid', '')
    cid_token = (kwargs.pop('cid_token', '') or '').strip()
    # 目录名清洗的频道级覆盖只在分享转存分支有效，不能漏进离线接口
    clean_override = kwargs.pop('share_folder_clean_override', '')
    if link_type in ('ed2k', 'magnet'):
        start_preferred = _bm()._route_token_preferred_account(cid_token, config, 'primary')
        start_client, start_account, _err = _bm()._pick_offline_start_client(config, start_preferred)
        if start_client:
            client_115 = start_client
        else:
            start_account = start_preferred
        if cid_token:
            resolved = _bm()._resolve_115_cid_token(cid_token, config, start_account)
            if resolved:
                kwargs['target_cid'] = resolved
            elif not _bm()._normalize_115_cid(cid_token).isdigit():
                # 别名在该账号无映射：落该账号默认目录，配合秒传回流
                kwargs['target_cid'] = _bm()._offline_account_default_cid(config, start_account) or (kwargs.get('target_cid') or '')
            alt_target_cid = _bm()._route_alt_target_cid(config, start_account, cid_token, kwargs.get('target_cid') or '')
        elif start_account != 'primary' and not explicit_cid:
            kwargs['target_cid'] = _bm()._offline_account_default_cid(config, start_account) or (kwargs.get('target_cid') or '')
            alt_target_cid = _bm()._offline_alt_target_cid(config, start_account, kwargs['target_cid'], '')
        # 影巢解析结果常把一整季 ed2k 拼成一段多行文本；115 单链接接口只认第一条，
        # 必须拆开后逐条提交，每集一个云下载任务。
        resources = _bm()._extract_direct_resource_links_from_text(link)
        resources = [r for r in resources if _bm()._resource_link_type(r) in ('ed2k', 'magnet')]
        if len(resources) <= 1:
            result, account_label, failed_over, _client = await _bm()._receive_115_offline_with_account_failover(
                client_115,
                start_account,
                config,
                link,
                alt_target_cid=alt_target_cid,
                **kwargs,
            )
            if isinstance(result, dict):
                result['offline_account'] = account_label
            if failed_over and isinstance(result, dict) and account_label == 'secondary':
                note = str(result.get('message') or '')
                if result.get('success'):
                    result['message'] = (note + '（主账号配额不足，已切换副账号）').strip()
            return result
        added = 0
        duplicated = 0
        failures = []
        failover_count = 0
        cur_client = client_115
        cur_account = start_account
        for one_link in resources:
            one_result, account_label, failed_over, result_client = await _bm()._receive_115_offline_with_account_failover(
                cur_client,
                cur_account,
                config,
                one_link,
                alt_target_cid=alt_target_cid,
                **kwargs,
            )
            if failed_over:
                failover_count += 1
                cur_client = result_client or cur_client
                cur_account = account_label
            if one_result.get('success'):
                added += 1
            elif _bm()._is_115_offline_duplicate(one_result):
                duplicated += 1
            else:
                failures.append((_bm()._offline_link_display_name(one_link), _bm()._friendly_115_offline_error(one_result)))
        total = len(resources)
        summary = {
            'total': total,
            'added': added,
            'duplicated': duplicated,
            'failed': len(failures),
            'failover_count': failover_count,
            'account': cur_account,
            'failures': failures[:5],
        }
        if not failures:
            message = f'✅ 离线任务已添加：{added} 条'
            if duplicated:
                message += f'，已存在 {duplicated} 条'
            return {
                'success': True,
                'message': message,
                'offline_multi': summary,
                'offline_account': cur_account,
            }
        reason_counts = {}
        for _name, reason in failures:
            reason_counts[reason] = reason_counts.get(reason, 0) + 1
        top_reasons = '；'.join(
            f'{reason}（{count} 条）' if count > 1 else reason
            for reason, count in list(reason_counts.items())[:3]
        )
        message = f'新增 {added} 条'
        if duplicated:
            message += f'，已存在 {duplicated} 条'
        message += f'，失败 {len(failures)} 条：{top_reasons}'
        return {
            'success': False,
            'message': message,
            'error': 'OFFLINE_MULTI_PARTIAL' if (added or duplicated) else 'OFFLINE_ADD_FAILED',
            'offline_multi': summary,
            'offline_account': cur_account,
        }
    if link_type == '115':
        return await _bm()._receive_115_share_link_auto_all(
            client_115,
            config,
            link,
            share_folder_clean_override=clean_override,
            **kwargs,
        )
    return {
        "success": False,
        "message": "影巢解析结果不是可转存的 115、ed2k 或 magnet 链接。",
        "error": "HDHIVE_RESOLVED_LINK_UNSUPPORTED",
    }
