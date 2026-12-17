import inspect
import json
import os
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from app import bot_monitor
from app.downloader_module import (
    Downloader,
    _FFMPEG_REMUX_TIMEOUT_SECONDS,
    _FFMPEG_TRANSCODE_TIMEOUT_SECONDS,
    _FFPROBE_TIMEOUT_SECONDS,
)
from app.services import bot_emoji_service, bot_transfer_service


class DownloaderTimeoutAndRegexOptimizationTest(unittest.TestCase):
    def test_probe_media_streams_passes_timeout_and_handles_timeout_expired(self):
        dl = Downloader()
        seen_kwargs = {}

        def fake_run(cmd, **kwargs):
            seen_kwargs.update(kwargs)
            raise subprocess.TimeoutExpired(cmd=cmd, timeout=kwargs.get("timeout", 0))

        with patch.object(dl, "_ensure_ffmpeg_tools", return_value=("/usr/bin/ffmpeg", "/usr/bin/ffprobe")), \
             patch("app.downloader_module.subprocess.run", side_effect=fake_run):
            result = dl._probe_media_streams("/tmp/fake.mp4")

        self.assertIsNone(result)
        self.assertEqual(seen_kwargs.get("timeout"), _FFPROBE_TIMEOUT_SECONDS)

    def test_remux_to_mp4_passes_timeout_and_cleans_partial_file(self):
        dl = Downloader()
        seen = {}

        with tempfile.TemporaryDirectory() as tmpdir:
            src = os.path.join(tmpdir, "clip.mkv")
            with open(src, "wb") as f:
                f.write(b"mkv-data")

            def fake_run(cmd, **kwargs):
                seen["timeout"] = kwargs.get("timeout")
                seen["target"] = cmd[-1]
                with open(cmd[-1], "wb") as out:
                    out.write(b"partial")
                raise subprocess.TimeoutExpired(cmd=cmd, timeout=kwargs.get("timeout", 0))

            with patch.object(dl, "_probe_media_streams", return_value={"format_name": "matroska"}), \
                 patch.object(dl, "_ensure_ffmpeg_tools", return_value=("/usr/bin/ffmpeg", "/usr/bin/ffprobe")), \
                 patch("app.downloader_module.subprocess.run", side_effect=fake_run):
                out_path = dl._remux_to_mp4(src)

            self.assertEqual(out_path, "")
            self.assertEqual(seen.get("timeout"), _FFMPEG_REMUX_TIMEOUT_SECONDS)
            self.assertFalse(os.path.exists(seen["target"]))

    def test_transcode_passes_timeout_and_cleans_partial_output_on_timeout(self):
        dl = Downloader()
        dl.ffmpeg_path = "/usr/bin/ffmpeg"
        seen = {}
        source_probe = {
            "video_stream": {"duration": "1.0"},
            "audio_stream": None,
            "vcodec": "av1",
            "pix_fmt": "yuv420p",
            "color_range": "tv",
            "sar": "1:1",
            "dar": "16:9",
            "width": 1280,
            "height": 720,
            "rotation": 0,
        }

        with tempfile.TemporaryDirectory() as tmpdir:
            src = os.path.join(tmpdir, "clip.mp4")
            with open(src, "wb") as f:
                f.write(b"av1-data")

            def fake_run(cmd, **kwargs):
                seen["timeout"] = kwargs.get("timeout")
                seen["target"] = cmd[-1]
                with open(cmd[-1], "wb") as out:
                    out.write(b"half-transcoded")
                raise subprocess.TimeoutExpired(cmd=cmd, timeout=kwargs.get("timeout", 0))

            with patch.object(dl, "_probe_media_streams", return_value=source_probe), \
                 patch("app.downloader_module.subprocess.run", side_effect=fake_run):
                result_path = dl._maybe_make_telegram_compatible(src)

            self.assertEqual(result_path, src)
            self.assertEqual(seen.get("timeout"), _FFMPEG_TRANSCODE_TIMEOUT_SECONDS)
            self.assertFalse(os.path.exists(seen["target"]))

    def test_precompiled_regex_helpers_preserve_behavior(self):
        dl = Downloader()
        self.assertEqual(dl._sanitize_filename_component("  foo/bar:baz\t\x01  "), "foo_bar_baz")
        self.assertEqual(
            dl._normalize_bilibili_url(" \u200bhttps://m.bilibili.com/video/BV1xx411c7mD?p=2 "),
            "https://www.bilibili.com/video/BV1xx411c7mD",
        )
        self.assertEqual(
            dl._normalize_bilibili_url("https://www.bilibili.com/bangumi/play/ep123456"),
            "https://www.bilibili.com/bangumi/play/ep123456",
        )


class BotMonitorReliabilityAndModularizationTest(unittest.TestCase):
    def test_save_config_to_disk_is_atomic_and_invalidates_cache(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            cfg_path = os.path.join(tmpdir, "nested", "config.json")
            with patch.object(bot_monitor, "CONFIG_FILE", cfg_path):
                bot_monitor._LOAD_CONFIG_CACHE["signature"] = (1, 2)
                bot_monitor._LOAD_CONFIG_CACHE["config"] = {"stale": True}
                bot_monitor._save_config_to_disk({"resource_requests": [{"title": "测试"}]})

            self.assertTrue(os.path.exists(cfg_path))
            self.assertIsNone(bot_monitor._LOAD_CONFIG_CACHE["signature"])
            self.assertIsNone(bot_monitor._LOAD_CONFIG_CACHE["config"])
            with open(cfg_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            self.assertEqual(data["resource_requests"][0]["title"], "测试")
            leftovers = [n for n in os.listdir(os.path.dirname(cfg_path)) if n.endswith(".tmp")]
            self.assertEqual(leftovers, [])

    def test_save_115_offline_quota_state_is_atomic(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            state_path = os.path.join(tmpdir, "sub", "quota.json")
            with patch.object(bot_monitor, "_115_OFFLINE_QUOTA_STATE_FILE", state_path), \
                 patch.object(bot_monitor, "_115_OFFLINE_QUOTA_STATE_CACHE", None):
                bot_monitor._save_115_offline_quota_state({"primary": "2026-12-17"})

            self.assertTrue(os.path.exists(state_path))
            with open(state_path, "r", encoding="utf-8") as f:
                self.assertEqual(json.load(f), {"primary": "2026-12-17"})
            leftovers = [n for n in os.listdir(os.path.dirname(state_path)) if n.endswith(".tmp")]
            self.assertEqual(leftovers, [])

    def test_merge_cookies_logic_writes_atomically(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            existing = os.path.join(tmpdir, "cookies.txt")
            incoming = os.path.join(tmpdir, "new_cookies.txt")
            with open(existing, "w", encoding="utf-8") as f:
                f.write("# Netscape HTTP Cookie File\n")
                f.write(".example.com\tTRUE\t/\tFALSE\t2000000000\told\t1\n")
                f.write(".keep.com\tTRUE\t/\tFALSE\t2000000000\tstay\t2\n")
            with open(incoming, "w", encoding="utf-8") as f:
                f.write("# Netscape HTTP Cookie File\n")
                f.write(".example.com\tTRUE\t/\tFALSE\t2000000000\tnew\t3\n")

            ok, _msg = bot_monitor.merge_cookies_logic(existing, incoming)
            self.assertTrue(ok)
            with open(existing, "r", encoding="utf-8") as f:
                text = f.read()
            self.assertIn(".keep.com\tTRUE\t/\tFALSE\t2000000000\tstay\t2", text)
            self.assertIn(".example.com\tTRUE\t/\tFALSE\t2000000000\tnew\t3", text)
            self.assertNotIn("\told\t1", text)
            leftovers = [n for n in os.listdir(tmpdir) if n.endswith(".tmp")]
            self.assertEqual(leftovers, [])

    def test_store_pending_share_prunes_expired_and_enforces_max_entries(self):
        pending = {
            1: {"link": "old", "_created_at": 100.0},
            2: {"link": "fresh", "_created_at": 950.0},
            3: {"link": "legacy_no_ts"},
        }
        bot_monitor._store_pending_share(
            pending, 4, {"link": "newest"}, now=1000.0, ttl_seconds=200.0, max_entries=2
        )
        self.assertNotIn(1, pending)
        self.assertIn(4, pending)
        self.assertLessEqual(len(pending), 2)
        self.assertEqual(pending[4]["_created_at"], 1000.0)

    def test_bot_monitor_reexports_extracted_services_and_uses_atomic_movie_save(self):
        self.assertIs(bot_monitor._handle_emoji_to_gif_request, bot_emoji_service._handle_emoji_to_gif_request)
        self.assertIs(bot_monitor._convert_tgs_to_gif, bot_emoji_service._convert_tgs_to_gif)
        self.assertIs(
            bot_monitor._receive_115_share_link_with_timeout,
            bot_transfer_service._receive_115_share_link_with_timeout,
        )
        self.assertIs(
            bot_monitor._receive_115_offline_with_account_failover,
            bot_transfer_service._receive_115_offline_with_account_failover,
        )
        self.assertIs(
            bot_monitor._guangya_transfer_recheck_loop,
            bot_transfer_service._guangya_transfer_recheck_loop,
        )
        main_src = inspect.getsource(bot_monitor.main)
        self.assertNotIn('open(CONFIG_FILE, "w"', main_src)
        self.assertIn("_save_config_to_disk(cfg)", main_src)


if __name__ == "__main__":
    unittest.main()
