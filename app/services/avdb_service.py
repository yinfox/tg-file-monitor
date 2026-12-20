"""AVdb automation child-process runner and scheduler service.

Extracted from ``app/app.py`` while preserving full symbol compatibility via
re-exports in ``app/app.py``.
"""

from __future__ import annotations

import json
import os
import queue
import sys
import threading


def _app():
    mod = sys.modules.get("app.app")
    if mod is None:
        import app.app as mod
    return mod


def _avdb_child_entry(config: dict, trigger: str, result_queue) -> None:
    """Run the memory-heavy AVdb request in a short-lived child process."""
    try:
        result = _app().run_avdb_automation(
            config.get('avdb') if isinstance(config, dict) else {},
            state_file=_app().AVDB_STATE_FILE,
            log_file=_app().AVDB_LOG_FILE,
            proxies=_app()._build_requests_proxies(config, 'service'),
            trigger=trigger,
        )
        result_queue.put(result)
    except Exception as exc:
        result_queue.put({
            'ok': False,
            'status': 'error',
            'message': f'AVdb 自动下载异常：{type(exc).__name__}: {exc}',
            'summary': {'checked': 0, 'matched': 0, 'submitted': 0, 'skipped': 0, 'failed': 1},
            'items': [],
        })


def _run_avdb_in_child_process(config: dict, trigger: str) -> dict:
    # Avoid fork() inside multi-threaded Flask/Gunicorn processes to prevent child deadlocks.
    context = _app().multiprocessing.get_context('spawn')
    result_queue = context.Queue()
    process = context.Process(target=_app()._avdb_child_entry, args=(config, trigger, result_queue), name='avdb-runner')
    process.start()
    try:
        # Drain IPC before joining: a full Queue pipe prevents the child's
        # feeder thread from exiting even when all downloads have finished.
        # Poll with a short timeout so an unexpected child crash fails fast
        # instead of blocking for the full 900s budget.
        deadline = _app().time.monotonic() + 900
        while True:
            remaining = deadline - _app().time.monotonic()
            if remaining <= 0:
                raise TimeoutError('AVdb child process timed out')
            try:
                return result_queue.get(timeout=min(0.5, remaining))
            except queue.Empty:
                if not process.is_alive():
                    try:
                        return result_queue.get_nowait()
                    except queue.Empty:
                        raise RuntimeError(f'AVdb child process exited unexpectedly (code={process.exitcode})')
    except Exception:
        return {
            'ok': False,
            'status': 'error',
            'message': 'AVdb 自动下载异常：子进程超时或未返回结果，已提交记录已保存',
            'summary': {'checked': 0, 'matched': 0, 'submitted': 0, 'skipped': 0, 'failed': 1},
            'items': [],
        }
    finally:
        process.join(2)
        if process.is_alive():
            process.terminate()
            process.join(10)
        result_queue.close()
        result_queue.join_thread()


def _execute_avdb_run(config: dict, trigger: str) -> dict:
    now_str = _app()._format_scheduler_ts(_app().time.time())
    _app()._set_avdb_scheduler_state(running=True, last_status='running', last_message='正在查询 AVdb 资源...')
    try:
        result = _app()._run_avdb_in_child_process(config, trigger)
    except Exception as exc:
        result = {
            'ok': False,
            'status': 'error',
            'message': f'AVdb 自动下载异常：{type(exc).__name__}: {exc}',
            'summary': {'checked': 0, 'matched': 0, 'submitted': 0, 'skipped': 0, 'failed': 1},
            'items': [],
        }
    summary = result.get('summary') if isinstance(result.get('summary'), dict) else {}
    # AVdb submits downloads asynchronously. Sweep configured local targets
    # after each run so completed RAR downloads are unpacked in place.
    rar_summary = {'scanned': 0, 'extracted': 0, 'failed': 0}
    avdb_cfg = config.get('avdb') if isinstance(config, dict) else {}
    scanned_rar_paths = set()
    for task in (_app().normalize_avdb_config(avdb_cfg).get('tasks') or []):
        if not task.get('enabled'):
            continue
        save_path = str(task.get('save_path') or '').strip()
        if not os.path.isabs(save_path) or not os.path.isdir(save_path):
            continue
        normalized_save_path = os.path.abspath(save_path)
        if normalized_save_path in scanned_rar_paths:
            continue
        scanned_rar_paths.add(normalized_save_path)
        extracted = _app().extract_rar_archives_in_directory(
            normalized_save_path,
            log=lambda line: _app().append_avdb_log(_app().AVDB_LOG_FILE, [f'[{now_str}] [INFO] {line}']),
        )
        for key in rar_summary:
            rar_summary[key] += int(extracted.get(key) or 0)
    if rar_summary['scanned']:
        _app().append_avdb_log(_app().AVDB_LOG_FILE, [
            f'[{now_str}] [INFO] RAR 处理 scanned={rar_summary["scanned"]} '
            f'extracted={rar_summary["extracted"]} failed={rar_summary["failed"]}'
        ])
        result['rar_summary'] = rar_summary
    result_status = str(result.get('status') or ('success' if result.get('ok') else 'error'))
    log_level = 'ERROR' if not result.get('ok') or result_status == 'error' else ('WARNING' if result_status == 'warning' else 'INFO')
    _app().append_avdb_log(_app().AVDB_LOG_FILE, [
        f"[{now_str}] [{log_level}] trigger={trigger} status={result_status} "
        f"checked={int(summary.get('checked') or 0)} matched={int(summary.get('matched') or 0)} "
        f"submitted={int(summary.get('submitted') or 0)} skipped={int(summary.get('skipped') or 0)} "
        f"failed={int(summary.get('failed') or 0)} message={str(result.get('message') or '-').replace(chr(10), ' ')}"
    ])
    _app()._set_avdb_scheduler_state(
        running=False,
        last_run_at=now_str,
        last_status=result_status,
        last_message=str(result.get('message') or ''),
        last_summary={
            'checked': int(summary.get('checked') or 0),
            'matched': int(summary.get('matched') or 0),
            'submitted': int(summary.get('submitted') or 0),
            'skipped': int(summary.get('skipped') or 0),
            'failed': int(summary.get('failed') or 0),
        },
    )
    return result


def _start_avdb_background_task(trigger: str = 'manual') -> bool:
    if not _app()._AVDB_RUN_LOCK.acquire(blocking=False):
        return False

    def runner():
        try:
            _app()._execute_avdb_run(_app().load_config(), trigger)
        finally:
            _app()._AVDB_RUN_LOCK.release()

    threading.Thread(target=runner, name='avdb-manual-run', daemon=True).start()
    return True


def _avdb_scheduler_loop():
    next_run_ts = 0.0
    last_signature = None
    while not _app()._AVDB_SCHEDULER_STOP_EVENT.is_set():
        config = _app().load_config()
        avdb_cfg = _app().normalize_avdb_config(config.get('avdb') if isinstance(config, dict) else {})
        enabled = bool(avdb_cfg.get('enabled'))
        interval_minutes = int(avdb_cfg.get('interval_minutes') or 30)
        signature = (
            enabled,
            interval_minutes,
            avdb_cfg.get('base_url'),
            bool(avdb_cfg.get('api_key')),
            json.dumps(avdb_cfg.get('tasks') or [], ensure_ascii=False, sort_keys=True),
        )
        if signature != last_signature:
            last_signature = signature
            next_run_ts = _app().time.time() + 5 if enabled else 0

        if not enabled:
            state_updates = {'enabled': False, 'next_run_at': '未启用'}
            if not _app()._AVDB_RUN_LOCK.locked():
                state_updates['running'] = False
            _app()._set_avdb_scheduler_state(**state_updates)
            _app()._AVDB_SCHEDULER_STOP_EVENT.wait(2)
            continue

        now = _app().time.time()
        if next_run_ts <= 0:
            next_run_ts = now + 5
        if now < next_run_ts:
            state_updates = {
                'enabled': True,
                'next_run_at': _app()._format_scheduler_ts(next_run_ts),
            }
            if not _app()._AVDB_RUN_LOCK.locked():
                state_updates['running'] = False
            _app()._set_avdb_scheduler_state(**state_updates)
            _app()._AVDB_SCHEDULER_STOP_EVENT.wait(min(5, max(1, int(next_run_ts - now))))
            continue

        if not _app()._AVDB_RUN_LOCK.acquire(blocking=False):
            next_run_ts = _app().time.time() + 10
            _app()._AVDB_SCHEDULER_STOP_EVENT.wait(2)
            continue
        try:
            _app()._execute_avdb_run(config, 'scheduler')
        finally:
            _app()._AVDB_RUN_LOCK.release()
        next_run_ts = _app().time.time() + interval_minutes * 60
        _app()._set_avdb_scheduler_state(
            enabled=True,
            running=False,
            next_run_at=_app()._format_scheduler_ts(next_run_ts),
        )

    stop_updates = {'next_run_at': '已停止'}
    if not _app()._AVDB_RUN_LOCK.locked():
        stop_updates['running'] = False
    _app()._set_avdb_scheduler_state(**stop_updates)

__all__ = [
    "_avdb_child_entry",
    "_avdb_scheduler_loop",
    "_execute_avdb_run",
    "_run_avdb_in_child_process",
    "_start_avdb_background_task",
]
