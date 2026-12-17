"""Background subprocess ProcessManager, monitor watchdogs, and monitor start/stop/status service.

Extracted from ``app/app.py`` while preserving full symbol compatibility via
re-exports in ``app/app.py``.
"""

from __future__ import annotations

import base64
import copy
import datetime
import hashlib
import html
import io
import json
import math
import os
import re
import signal
import sys
import threading
import urllib
import uuid
from collections import Counter, defaultdict, deque
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple
from urllib.parse import quote, unquote, urlencode, urlparse, urlsplit, urlunsplit


def _app():
    mod = sys.modules.get("app.app")
    if mod is None:
        import app.app as mod
    return mod


class ProcessManager:
    def __init__(self, script_path, name, log_buffer_size=200):
        self.script_path = script_path
        self.name = name
        self.process = None
        self.start_time = None
        # Whether the process is expected to stay up.  This distinguishes an
        # unexpected crash (for example, a transient network outage) from a
        # deliberate stop made in the web UI.
        self.desired_running = False
        self.log_buffer = []
        self.log_buffer_size = log_buffer_size
        self.log_file_path = os.path.join(_app().LOG_DIR, f"{self.name.replace(' ', '_')}.log")
        self._log_file_lock = threading.Lock()
        self._log_cache_mtime = None
        self._log_cache_size = None
        self._log_cache_lines = None
        self._log_cache_max_lines = _app().LOG_TAIL_LINES
        self._log_cache_max_bytes = _app().LOG_TAIL_MAX_BYTES
        self._render_cache_key = None
        self._render_cache_output = None
        self._last_size_check = 0.0

    def _append_to_log_file(self, entry):
        try:
            os.makedirs(_app().LOG_DIR, exist_ok=True)
            with self._log_file_lock:
                with open(self.log_file_path, 'a', encoding='utf-8') as f:
                    f.write(entry + "\n")
                self._trim_log_file_if_needed()
        except Exception:
            pass

    def _trim_log_file_if_needed(self):
        now = _app().time.monotonic()
        if now - self._last_size_check < _app().LOG_FILE_SIZE_CHECK_INTERVAL:
            return
        self._last_size_check = now
        try:
            from ..log_utils import trim_log_file_if_needed
        except ImportError:
            from log_utils import trim_log_file_if_needed
        if trim_log_file_if_needed(
            self.log_file_path,
            max_bytes=_app().LOG_FILE_MAX_BYTES,
            trim_bytes=_app().LOG_FILE_TRIM_BYTES,
            check_interval=0.0,
            force=True,
        ):
            self._log_cache_mtime = None
            self._log_cache_size = None
            self._log_cache_lines = None
            self._render_cache_key = None
            self._render_cache_output = None

    def _current_log_cache_key(self):
        try:
            st = os.stat(self.log_file_path)
            return ("file", st.st_mtime_ns, st.st_size, st.st_ino)
        except OSError:
            return ("buffer", len(self.log_buffer))

    def get_log_cache_key(self, max_lines: int = _app().LOG_TAIL_LINES, max_bytes: int = _app().LOG_TAIL_MAX_BYTES) -> str:
        key = self._current_log_cache_key()
        if key[0] == "file":
            return f"file:{key[1]}:{key[2]}:{key[3]}:{max_lines}:{max_bytes}"
        return f"{key[0]}:{key[1]}::{max_lines}:{max_bytes}"

    def get_full_log_lines(self, max_lines: int = _app().LOG_TAIL_LINES, max_bytes: int = _app().LOG_TAIL_MAX_BYTES):
        """读取日志，进度行只保留最新一条"""
        lines = []
        try:
            st = os.stat(self.log_file_path)
            sig = (st.st_mtime_ns, st.st_size, st.st_ino)
            if (
                self._log_cache_lines is not None
                and self._log_cache_mtime == sig
                and self._log_cache_size == st.st_size
                and self._log_cache_max_lines == max_lines
                and self._log_cache_max_bytes == max_bytes
            ):
                lines = list(self._log_cache_lines)
            else:
                self._trim_log_file_if_needed()
                lines = _app()._tail_file_lines(self.log_file_path, max_lines=max_lines, max_bytes=max_bytes)
                try:
                    st_after = os.stat(self.log_file_path)
                    sig = (st_after.st_mtime_ns, st_after.st_size, st_after.st_ino)
                    self._log_cache_size = st_after.st_size
                except OSError:
                    self._log_cache_size = st.st_size
                self._log_cache_mtime = sig
                self._log_cache_lines = list(lines)
                self._log_cache_max_lines = max_lines
                self._log_cache_max_bytes = max_bytes
        except Exception:
            pass
        if not lines:
            lines = list(self.log_buffer)

        # 合并连续的进度日志，只保留最新一条
        result = []
        for line in lines:
            is_progress = '下载进度' in line
            if is_progress and result and '下载进度' in result[-1]:
                result[-1] = line  # 替换上一条进度
            else:
                result.append(line)
        return result

    def get_colored_log_output(self, colorizer, empty_text: str = "暂无日志。", max_lines: int = _app().LOG_TAIL_LINES, max_bytes: int = _app().LOG_TAIL_MAX_BYTES) -> str:
        cache_key = self._current_log_cache_key()

        render_key = (cache_key, max_lines, max_bytes)
        if self._render_cache_key == render_key and self._render_cache_output is not None:
            return self._render_cache_output

        lines = self.get_full_log_lines(max_lines=max_lines, max_bytes=max_bytes)
        if not lines:
            output = empty_text
        else:
            colored_log_lines = [colorizer(line) for line in lines]
            output = "\n".join(reversed(colored_log_lines))

        self._render_cache_key = render_key
        self._render_cache_output = output
        return output

    def clear_logs(self):
        with self._log_file_lock:
            self.log_buffer.clear()
            self._log_cache_mtime = None
            self._log_cache_size = None
            self._log_cache_lines = None
            self._render_cache_key = None
            self._render_cache_output = None
            try:
                if os.path.exists(self.log_file_path):
                    with open(self.log_file_path, 'w', encoding='utf-8') as f:
                        f.write('')
            except Exception:
                pass
            try:
                from ..log_utils import reset_trim_throttle
                reset_trim_throttle(self.log_file_path)
            except Exception:
                pass

    def start(self):
        if self.process and self.process.poll() is None:
            return True
        try:
            self.desired_running = True
            self.log_buffer.clear()
            launch_cmd = [sys.executable, '-u', self.script_path]
            if self.script_path == 'app/bot_monitor.py':
                launch_cmd = [sys.executable, '-u', '-m', 'app.bot_monitor']
            self.process = _app().subprocess.Popen(
                launch_cmd,
                stdout=_app().subprocess.PIPE,
                stderr=_app().subprocess.PIPE,
                text=True,
                bufsize=1,
                cwd=_app().ROOT_DIR,
            )
            self.start_time = _app().time.time()
            threading.Thread(target=self._read_output, args=(self.process.stdout, False), daemon=True).start()
            threading.Thread(target=self._read_output, args=(self.process.stderr, True), daemon=True).start()
            print(f"{self.name} 已启动。")
            return True
        except Exception as e:
            print(f"启动 {self.name} 失败: {e}")
            return False

    def stop(self):
        self.desired_running = False
        if self.process and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except _app().subprocess.TimeoutExpired:
                self.process.kill()
            self.process = None
            self.start_time = None
            return True
        return False

    def status(self):
        if not self.process: return "未启动"
        ret = self.process.poll()
        if ret is None: return "运行中"
        return f"已停止 (Exit Code: {ret})"

    def ensure_running(self):
        """Restart an unexpectedly exited child process."""
        if self.desired_running and (not self.process or self.process.poll() is not None):
            self.start()

    def _read_output(self, pipe, is_error):
        for line in iter(pipe.readline, ''):
            if line:
                entry = f"ERROR: {line.strip()}" if is_error else line.strip()
                if self.script_path == 'app/bot_monitor.py':
                    from downloader_module import downloader
                    downloader.log(line.strip())

                # 检测是否为进度日志（单行更新）
                is_progress_log = '下载进度' in entry or '下载完成' in entry

                if is_progress_log and len(self.log_buffer) > 0:
                    # 检查最后一条是否也是进度日志
                    last_entry = self.log_buffer[-1]
                    if '下载进度' in last_entry:
                        # 替换最后一条进度日志
                        self.log_buffer[-1] = entry
                    else:
                        # 最后一条不是进度，正常追加
                        self.log_buffer.append(entry)
                else:
                    # 非进度日志或 buffer 为空，正常追加
                    self.log_buffer.append(entry)

                # 写入文件时始终追加（保留完整历史）
                self._append_to_log_file(entry)

                if len(self.log_buffer) > self.log_buffer_size:
                    self.log_buffer.pop(0)
        pipe.close()


def _bot_credentials_configured():
    """Check whether the bot child has enough credentials to start.

    Returns True when unsure (e.g. config unreadable) so we do not block
    legitimate restarts; the child itself will refuse to run without creds.
    """
    try:
        cfg = _app().load_config()
    except Exception:
        return True
    telegram_cfg = (cfg or {}).get('telegram', {}) or {}
    bot_cfg = (cfg or {}).get('bot', {}) or {}
    api_id = os.environ.get('TELEGRAM_API_ID') or telegram_cfg.get('api_id')
    api_hash = os.environ.get('TELEGRAM_API_HASH') or telegram_cfg.get('api_hash')
    bot_token = (bot_cfg.get('token') or '').strip() or (os.environ.get('TELEGRAM_BOT_TOKEN') or '').strip()
    return bool(api_id and api_hash and bot_token)


def _bot_monitor_watchdog():
    """Keep the bot child alive after transient Telegram/network failures.

    Two guards against crash-loop CPU burn:
    1. Skip restarts entirely while bot credentials are missing (the child
       exits immediately in that case; re-check each loop so adding creds
       via the config page takes effect without a restart).
    2. Exponential backoff (20s -> 300s cap) when the child keeps dying
       within 30s of launch.
    """
    backoff_seconds = 0
    missing_creds_warned_at = 0.0
    while True:
        try:
            if _app().bot_monitor_mgr.desired_running and (
                not _app().bot_monitor_mgr.process or _app().bot_monitor_mgr.process.poll() is not None
            ):
                if not _app()._bot_credentials_configured():
                    now = _app().time.time()
                    if now - missing_creds_warned_at >= 3600:
                        print("Bot 监控程序凭证缺失（API ID/Hash/Token），看门狗暂停自动重启，直至配置补齐。")
                        missing_creds_warned_at = now
                else:
                    start_time = _app().bot_monitor_mgr.start_time or 0
                    fast_exit = _app().bot_monitor_mgr.process is not None and (_app().time.time() - start_time) < 30
                    if fast_exit:
                        backoff_seconds = min(backoff_seconds * 2 if backoff_seconds else 20, 300)
                        print(f"Bot 监控程序启动后 30 秒内退出，看门狗退避 {backoff_seconds} 秒后重试。")
                        _app().time.sleep(backoff_seconds)
                    else:
                        backoff_seconds = 0
                    _app().bot_monitor_mgr.ensure_running()
        except Exception as exc:
            print(f"Bot watchdog error: {exc}")
        _app().time.sleep(10)


def _telegram_credentials_configured():
    """telegram_monitor 子进程至少需要 api_id + api_hash，缺失时子进程会立即退出。"""
    try:
        cfg = _app().load_config()
    except Exception:
        return True
    telegram_cfg = (cfg or {}).get('telegram', {}) or {}
    api_id = os.environ.get('TELEGRAM_API_ID') or telegram_cfg.get('api_id')
    api_hash = os.environ.get('TELEGRAM_API_HASH') or telegram_cfg.get('api_hash')
    return bool(api_id and api_hash)


def _monitor_children_watchdog():
    """telegram_monitor / file_monitor 子进程看门狗。

    此前只有 bot_monitor 有看门狗；这两个子进程崩溃后 Web 只显示"已停止"，
    监控静默中断。这里沿用 bot 看门狗的成熟策略：
    1. 仅在 desired_running（管理端期望其运行）且任务仍存在时拉起；
    2. telegram 凭证缺失时暂停重启（每小时提示一次）；
    3. 启动后 30 秒内退出视为闪崩，指数退避 20s -> 300s。
    """
    backoff = {"tg": 0, "file": 0}
    warned_at = {"tg": 0.0}
    _app().time.sleep(15)  # 等模块级定义就绪，也给子进程首轮自然启动留时间
    while True:
        try:
            cfg = _app().load_config()
        except Exception:
            cfg = {}
        # --- telegram_monitor ---
        try:
            mgr = _app().tg_monitor_mgr
            if mgr.desired_running and (
                not mgr.process or mgr.process.poll() is not None
            ) and _app()._has_telegram_monitor_tasks(cfg):
                if not _app()._telegram_credentials_configured():
                    now = _app().time.time()
                    if now - warned_at["tg"] >= 3600:
                        print("Telegram 监控程序凭证缺失（API ID/Hash），看门狗暂停自动重启，直至配置补齐。")
                        warned_at["tg"] = now
                else:
                    start_time = mgr.start_time or 0
                    fast_exit = mgr.process is not None and (_app().time.time() - start_time) < 30
                    if fast_exit:
                        backoff["tg"] = min(backoff["tg"] * 2 if backoff["tg"] else 20, 300)
                        print(f"Telegram 监控程序启动后 30 秒内退出，看门狗退避 {backoff['tg']} 秒后重试。")
                        _app().time.sleep(backoff["tg"])
                    else:
                        backoff["tg"] = 0
                    print("看门狗检测到 Telegram 监控程序已退出，正在自动拉起。")
                    mgr.ensure_running()
        except Exception as exc:
            print(f"Telegram monitor watchdog error: {exc}")
        # --- file_monitor ---
        try:
            mgr = _app().file_monitor_mgr
            if mgr.desired_running and (
                not mgr.process or mgr.process.poll() is not None
            ) and _app()._has_file_monitor_tasks(cfg):
                start_time = mgr.start_time or 0
                fast_exit = mgr.process is not None and (_app().time.time() - start_time) < 30
                if fast_exit:
                    backoff["file"] = min(backoff["file"] * 2 if backoff["file"] else 20, 300)
                    print(f"文件监控程序启动后 30 秒内退出，看门狗退避 {backoff['file']} 秒后重试。")
                    _app().time.sleep(backoff["file"])
                else:
                    backoff["file"] = 0
                print("看门狗检测到文件监控程序已退出，正在自动拉起。")
                mgr.ensure_running()
        except Exception as exc:
            print(f"File monitor watchdog error: {exc}")
        _app().time.sleep(10)


def _has_file_monitor_tasks(cfg: dict) -> bool:
    tasks = (cfg or {}).get('file_monitoring_tasks', [])
    has_sync_tasks = False
    if isinstance(tasks, list):
        for task in tasks:
            if isinstance(task, dict) and task.get('enabled', True) is not False and (task.get('source_dir') or task.get('destination_dir')):
                has_sync_tasks = True
                break

    if has_sync_tasks:
        return True

    cleanup_enabled = bool((cfg or {}).get("115_auto_cleanup_enabled", False))
    cleanup_cid = str((cfg or {}).get("115_auto_cleanup_cid") or (cfg or {}).get("115_target_cid") or "").strip()
    if cleanup_enabled and cleanup_cid:
        return True

    jav_rename_enabled = bool((cfg or {}).get("115_jav_rename_enabled", False))
    jav_rename_cid = str((cfg or {}).get("115_jav_rename_cid") or "").strip()
    if jav_rename_enabled and jav_rename_cid:
        return True

    return False

def _has_telegram_monitor_tasks(cfg: dict) -> bool:
    channels = (cfg or {}).get('restricted_channels', [])
    restricted_active = any(
        isinstance(entry, dict)
        and entry.get('enabled', True) is not False
        and entry.get('channel_id') is not None
        for entry in channels
    ) if isinstance(channels, list) else False
    forwarding = (cfg or {}).get('channels_to_forward', [])
    forwarding_active = any(
        isinstance(entry, dict) and entry.get('enabled', True) is not False
        for entry in forwarding
    ) if isinstance(forwarding, list) else False
    return restricted_active or forwarding_active

def start_monitor_process():
    if not _app()._has_telegram_monitor_tasks(_app().load_config()):
        if _app().tg_monitor_mgr.process and _app().tg_monitor_mgr.process.poll() is None:
            _app().tg_monitor_mgr.stop()
        return False
    return _app().tg_monitor_mgr.start()
def stop_monitor_process():
    if _app().tg_monitor_mgr.stop():
        _app().flash("Telegram 监控程序已停止。", "info")
        return True
    return False
def get_monitor_status(): return _app().tg_monitor_mgr.status()

def start_file_monitor_process():
    cfg = _app().load_config()
    if not _app()._has_file_monitor_tasks(cfg):
        # No tasks: keep process stopped to save CPU.
        if _app().file_monitor_mgr.process and _app().file_monitor_mgr.process.poll() is None:
            _app().file_monitor_mgr.stop()
        return False
    return _app().file_monitor_mgr.start()
def stop_file_monitor_process():
    if _app().file_monitor_mgr.stop():
        _app().flash("文件监控程序已停止。", "info")
        return True
    return False
def get_file_monitor_status(): return _app().file_monitor_mgr.status()

def start_bot_monitor_process(): return _app().bot_monitor_mgr.start()
def stop_bot_monitor_process():
    if _app().bot_monitor_mgr.stop():
        _app().flash("Bot 监控程序已停止。", "info")
        return True
    return False
def get_bot_monitor_status(): return _app().bot_monitor_mgr.status()


__all__ = [
    "ProcessManager",
    "_bot_credentials_configured",
    "_bot_monitor_watchdog",
    "_has_file_monitor_tasks",
    "_has_telegram_monitor_tasks",
    "_monitor_children_watchdog",
    "_telegram_credentials_configured",
    "get_bot_monitor_status",
    "get_file_monitor_status",
    "get_monitor_status",
    "start_bot_monitor_process",
    "start_file_monitor_process",
    "start_monitor_process",
    "stop_bot_monitor_process",
    "stop_file_monitor_process",
    "stop_monitor_process",
]
