import fcntl
import json
import os
import tempfile
import unittest
from unittest.mock import patch

import app.app as app_module
from app import avdb_module, bot_monitor, play_proxy
from app.log_utils import (
    file_log_cache_key,
    reset_trim_throttle,
    sanitize_log_text,
    trim_log_file_if_needed,
)
from app.services.process_monitor_service import ProcessManager


class LoggingSystemOptimizationsTest(unittest.TestCase):
    def test_atomic_trim_aligns_newlines_preserves_valid_jsonl_and_cleans_tmp(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            log_path = os.path.join(tmpdir, "transfer_records.jsonl")
            with open(log_path, "w", encoding="utf-8") as f:
                for i in range(400):
                    f.write(json.dumps({"idx": i, "title": f"Movie-{i:04d}"}, ensure_ascii=False) + "\n")

            reset_trim_throttle(log_path)
            trimmed = trim_log_file_if_needed(
                log_path, max_bytes=4096, trim_bytes=2048, check_interval=0.0, force=True
            )
            self.assertTrue(trimmed)
            self.assertLessEqual(os.path.getsize(log_path), 2048)

            with open(log_path, "r", encoding="utf-8") as f:
                lines = [ln for ln in f.read().splitlines() if ln]
            self.assertGreater(len(lines), 10)
            # Every surviving line must be intact valid JSON (no half-line truncation)
            parsed = [json.loads(ln) for ln in lines]
            self.assertEqual(parsed[-1]["idx"], 399)
            leftovers = [n for n in os.listdir(tmpdir) if n.endswith(".tmp")]
            self.assertEqual(leftovers, [])

    def test_atomic_trim_skips_cleanly_when_file_is_locked_by_another_writer(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            log_path = os.path.join(tmpdir, "shared.log")
            with open(log_path, "w", encoding="utf-8") as f:
                f.write(("line-content-0123456789\n") * 300)
            orig_size = os.path.getsize(log_path)

            with open(log_path, "rb") as holder:
                fcntl.flock(holder.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                try:
                    reset_trim_throttle(log_path)
                    trimmed = trim_log_file_if_needed(
                        log_path, max_bytes=1024, trim_bytes=1024, check_interval=0.0, force=True
                    )
                finally:
                    fcntl.flock(holder.fileno(), fcntl.LOCK_UN)

            self.assertFalse(trimmed)
            self.assertEqual(os.path.getsize(log_path), orig_size)

    def test_file_log_cache_key_detects_same_second_inode_or_mtime_change(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            log_path = os.path.join(tmpdir, "sample.log")
            with open(log_path, "w", encoding="utf-8") as f:
                f.write("abcd\n")
            key1 = file_log_cache_key(log_path, 200, 1024)

            # Replace atomically with equal-length content in the same second
            tmp = log_path + ".swap"
            with open(tmp, "w", encoding="utf-8") as f:
                f.write("wxyz\n")
            os.replace(tmp, log_path)
            key2 = file_log_cache_key(log_path, 200, 1024)

            self.assertNotEqual(key1, key2)

    def test_sanitize_log_text_masks_credentials_but_preserves_115_share_code(self):
        raw = (
            "GET https://emby.local/Items?api_key=secret12345&Limit=10 "
            "proxy=socks5://alice:superpass@127.0.0.1:1080 "
            "tg=https://api.telegram.org/bot12345678:AAH_SecretTokenValue99/sendMessage "
            "Authorization: Bearer jwt_secret_token_abc "
            "X-Emby-Token: emby_header_secret "
            "cookie UID=123; CID=abcdef123456; SEID=998877665544 "
            "share=https://115.com/s/demo?password=abcd"
        )
        masked = sanitize_log_text(raw)
        self.assertNotIn("secret12345", masked)
        self.assertNotIn("superpass", masked)
        self.assertNotIn("AAH_SecretTokenValue99", masked)
        self.assertNotIn("jwt_secret_token_abc", masked)
        self.assertNotIn("emby_header_secret", masked)
        self.assertNotIn("abcdef123456", masked)
        self.assertNotIn("998877665544", masked)
        # 115 share password extract code must stay readable
        self.assertIn("https://115.com/s/demo?password=abcd", masked)
        # Colorizer also masks automatically
        html_out = app_module.colorize_log_line(raw)
        self.assertNotIn("secret12345", html_out)
        self.assertNotIn("superpass", html_out)
        self.assertIn("https://115.com/s/demo?password=abcd", html_out)

    def test_download_log_redacts_sensitive_lines_while_preserving_clean_files(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            log_file = os.path.join(tmpdir, "drama_calendar.log")
            with open(log_file, "w", encoding="utf-8") as f:
                f.write("request failed: https://emby.local/Users?api_key=topsecret999\n")

            app_module.app.config["TESTING"] = True
            client = app_module.app.test_client()
            with client.session_transaction() as sess:
                sess["logged_in"] = True

            with patch.object(app_module, "DRAMA_CALENDAR_LOG_FILE", log_file):
                resp = client.get("/download_drama_calendar_log")

            self.assertEqual(resp.status_code, 200)
            body = resp.get_data(as_text=True)
            self.assertNotIn("topsecret999", body)
            self.assertIn("api_key=***", body)

    def test_play_proxy_clear_logs_removes_backups_and_keeps_handler_writable(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            log_file = os.path.join(tmpdir, "play_proxy.log")
            backup1 = log_file + ".1"
            backup2 = log_file + ".2"
            with open(log_file, "w", encoding="utf-8") as f:
                f.write("old line\n")
            with open(backup1, "w", encoding="utf-8") as f:
                f.write("backup 1\n")
            with open(backup2, "w", encoding="utf-8") as f:
                f.write("backup 2\n")

            from logging.handlers import RotatingFileHandler
            test_handler = RotatingFileHandler(log_file, maxBytes=1024 * 1024, backupCount=3, encoding="utf-8")
            old_handler = getattr(play_proxy.logger, "_pp_file_handler", None)
            try:
                play_proxy.logger._pp_file_handler = test_handler
                with patch.object(play_proxy, "PLAY_PROXY_LOG_FILE", log_file):
                    play_proxy.clear_logs()
                self.assertTrue(os.path.exists(log_file))
                self.assertEqual(os.path.getsize(log_file), 0)
                self.assertFalse(os.path.exists(backup1))
                self.assertFalse(os.path.exists(backup2))
            finally:
                test_handler.close()
                play_proxy.logger._pp_file_handler = old_handler

    def test_process_manager_clear_logs_invalidates_render_cache(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with patch.object(app_module, "LOG_DIR", tmpdir):
                mgr = ProcessManager("dummy.py", "test_proc")
                mgr._append_to_log_file("2026-12-17 10:00:00 [INFO] hello")
                before = mgr.get_colored_log_output(app_module.colorize_log_line)
                self.assertIn("hello", before)

                mgr.clear_logs()
                self.assertIsNone(mgr._log_cache_lines)
                self.assertIsNone(mgr._render_cache_key)
                after = mgr.get_colored_log_output(app_module.colorize_log_line, empty_text="EMPTY")
                self.assertEqual(after, "EMPTY")

    def test_avdb_and_bot_transfer_writers_trigger_size_trim(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            avdb_log = os.path.join(tmpdir, "avdb.log")
            with patch("app.log_utils.trim_log_file_if_needed") as mock_trim:
                avdb_module.append_avdb_log(avdb_log, ["[INFO] ok"])
            mock_trim.assert_called_once_with(avdb_log)

            transfer_log = os.path.join(tmpdir, "transfer_records.jsonl")
            with patch.object(bot_monitor, "TRANSFER_LOG_FILE", transfer_log), \
                 patch("app.log_utils.trim_log_file_if_needed") as mock_trim2:
                bot_monitor._append_transfer_log_record(status="success", content="demo", link="https://115.com/s/a")
            mock_trim2.assert_called_once_with(transfer_log)


if __name__ == "__main__":
    unittest.main()
