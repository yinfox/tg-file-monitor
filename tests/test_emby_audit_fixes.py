import datetime
import threading
import time
import unittest
from unittest.mock import Mock, patch

from app import app as app_module


class EmbyAuditBatch2TestCase(unittest.TestCase):
    def test_gap_fill_state_atomic_update_preserves_downloads(self):
        state_box = {"requested": {"old:1": 100.0}, "downloads": {"s1:1": {"torrent_title": "keep-me"}}, "last_run": {}}

        with patch.object(app_module, "_load_emby_gap_fill_state_data", side_effect=lambda: dict(state_box)), \
             patch.object(app_module, "_save_emby_gap_fill_state_data", side_effect=lambda s: state_box.update(s)):
            def mutator(st):
                req = dict(st.get("requested") or {})
                req["new:2"] = 200.0
                st["requested"] = req
            app_module._update_emby_gap_fill_state_data(mutator)

        self.assertEqual(state_box["downloads"]["s1:1"]["torrent_title"], "keep-me")
        self.assertEqual(state_box["requested"]["new:2"], 200.0)

    def test_stall_watchdog_respects_not_found_grace_period(self):
        from app.services import drama_calendar_service

        cfg = {
            "emby_gap_fill": {
                "moviepilot_min_speed_kbps": 100,
                "moviepilot_stall_grace_minutes": 30,
                "moviepilot_max_swaps": 2,
            },
            "moviepilot_sync": {"enabled": True, "base_url": "http://mp", "api_token": "tok"},
        }
        state = {
            "requested": {},
            "downloads": {
                "s1:1": {
                    "series_id": "s1",
                    "title": "新剧",
                    "season": 1,
                    "torrent_title": "Fresh.S01E01",
                    "added_at": time.time() - 60,
                    "below_since": None,
                    "swap_count": 0,
                }
            },
            "last_run": {},
        }
        resp = Mock()
        resp.raise_for_status.return_value = None
        resp.json.return_value = {"data": []}
        with patch.object(app_module, "_resolve_moviepilot_sync_runtime", return_value={"enabled": True, "base_url": "http://mp", "api_token": "tok", "timeout": 5}), \
             patch.object(app_module, "_load_emby_gap_fill_state_data", return_value=state), \
             patch.object(app_module, "_save_emby_gap_fill_state_data") as save_mock, \
             patch.object(app_module.requests, "get", return_value=resp):
            drama_calendar_service._moviepilot_stall_watchdog(cfg)
        self.assertIn("s1:1", state["downloads"])
        save_mock.assert_not_called()

    def test_s00_specials_ignored_in_gap_helpers(self):
        from app.services import emby_gap_service

        items = [
            {"ParentIndexNumber": 0, "IndexNumber": 1, "Name": "Special 1", "PremiereDate": "2020-01-01T00:00:00Z"},
            {"ParentIndexNumber": 0, "IndexNumber": 3, "Name": "Special 3", "PremiereDate": "2020-01-02T00:00:00Z"},
            {"ParentIndexNumber": 1, "IndexNumber": 1, "Name": "Ep 1", "PremiereDate": "2020-01-01T00:00:00Z"},
        ]
        self.assertEqual(emby_gap_service._extract_emby_missing_episode_numbers_by_index_gap(items), {})
        self.assertEqual(emby_gap_service._count_emby_present_episode_numbers_by_season(items), {1: [1]})
        self.assertEqual(emby_gap_service._count_emby_present_episodes_by_season(items), {1: 1})

    def test_library_notify_skips_baseline_on_fetch_error_and_formats_local_end_time(self):
        from app.services import emby_library_notify_service

        cfg = {
            "wxpusher": {"enabled": True, "app_token": "tok", "uids": "u1"},
            "drama_calendar": {
                "emby_gap_fill": {"base_url": "http://emby", "api_key": "k", "user_id": "u1"},
                "emby_library_notify": {"enabled": True, "startup_baseline_only": True},
            },
        }
        with patch.object(app_module, "_emby_resolve_user_id", return_value=("u1", "")), \
             patch.object(app_module, "_emby_fetch_recent_library_notify_items", return_value=([], "timeout")), \
             patch.object(app_module, "_load_emby_library_notify_state_data", return_value={"initialized": False, "seen_item_ids": []}), \
             patch.object(app_module, "_save_emby_library_notify_state_data") as save_mock:
            res = emby_library_notify_service._run_emby_library_notify_once(cfg)
        self.assertFalse(res["ok"])
        self.assertEqual(res["status"], "warning")
        save_mock.assert_not_called()

        with patch.object(app_module, "_format_scheduler_ts", side_effect=lambda ts: datetime.datetime.fromtimestamp(ts, tz=datetime.timezone(datetime.timedelta(hours=8))).strftime("%Y-%m-%d %H:%M:%S")):
            text = emby_library_notify_service._emby_library_notify_group_date_text([
                {"DateCreated": "2026-06-05T01:00:00Z"},
                {"DateCreated": "2026-06-05T02:30:45Z"},
            ])
        self.assertEqual(text, "2026-06-05 09:00:00 - 10:30:45")

    def test_ensure_schedulers_do_not_clobber_active_run_locks(self):
        cfg = {"drama_calendar": {"emby_gap_fill": {"enabled": False, "poster_scheduler_enabled": False}}}
        app_module._set_emby_poster_scheduler_state(running=True)
        with patch.object(app_module, "load_config", return_value=cfg), \
             patch.object(app_module, "_EMBY_POSTER_SCHEDULER_THREAD", None):
            acquired = app_module._EMBY_POSTER_RUN_LOCK.acquire(False)
            self.assertTrue(acquired)
            try:
                app_module._ensure_emby_poster_scheduler_started()
                self.assertTrue(app_module._EMBY_POSTER_SCHEDULER_STATE["running"])
            finally:
                app_module._EMBY_POSTER_RUN_LOCK.release()
        app_module._set_emby_poster_scheduler_state(running=False)


class EmbyAuditBatch3TestCase(unittest.TestCase):
    def test_danmu_progress_fraction_and_playstate_ticks(self):
        from app.services import emby_danmu_service

        self.assertEqual(emby_danmu_service._coerce_progress_percent(0.85, allow_fraction=False), 0.85)
        self.assertEqual(emby_danmu_service._coerce_progress_percent(0.85, allow_fraction=True), 85.0)
        pct = emby_danmu_service._extract_danmu_progress_percent(
            {"Session": {"PlayState": {"PositionTicks": 900}}},
            {"RunTimeTicks": 1000},
        )
        self.assertEqual(pct, 90.0)

    def test_danmu_cleared_trigger_events_and_zero_cooldown_preserved(self):
        from app.services import config_defaults, emby_danmu_service

        cfg = config_defaults._normalize_danmu_auto_download_config({"danmu_webhook_cooldown_minutes": 0})
        self.assertEqual(cfg["danmu_webhook_cooldown_minutes"], 0)
        self.assertEqual(
            emby_danmu_service._classify_danmu_trigger_kind("item.viewed", {"danmu_trigger_detail_events": ""}),
            "",
        )
        self.assertEqual(emby_danmu_service._classify_danmu_trigger_kind("library.scan.progress", {}), "")

    def test_danmu_next_episode_splits_source_and_target_cooldown(self):
        from app.services import emby_danmu_service

        marked = []
        danmu_cfg = {
            "danmu_api_enabled": True,
            "danmu_api_base_url": "http://danmu",
            "danmu_api_key": "k",
            "danmu_tv_download_scope": "single_episode",
            "danmu_next_episode_enabled": True,
            "danmu_next_episode_progress_percent": 85,
            "danmu_webhook_cooldown_minutes": 60,
        }
        media_info = {
            "media_type": "tv_series",
            "title": "Demo",
            "series_id": "s1",
            "season_number": 1,
            "episode_number": 1,
            "progress_percent": 90.0,
        }
        with patch.object(app_module, "_danmu_cooldown_should_skip", return_value=(False, 0)), \
             patch.object(app_module, "_resolve_next_episode_for_danmu", return_value=(1, 2, "")), \
             patch.object(app_module, "_call_danmu_auto_import", return_value=(True, {"taskId": "t1"}, "")), \
             patch.object(app_module, "_danmu_cooldown_mark_success", side_effect=lambda key: marked.append(key)):
            res = emby_danmu_service._trigger_danmu_auto_download(danmu_cfg, {}, media_info, "progress")
        self.assertTrue(res["ok"])
        self.assertEqual(len(marked), 2)
        self.assertTrue(any("tv:next_from:" in k for k in marked))
        self.assertTrue(any(":s01:e002" in k for k in marked))

    def test_role_localization_zero_config_and_lock_fields_and_subtitle_removed(self):
        from pathlib import Path
        from app.services import config_defaults, emby_role_localization_service

        role_cfg = config_defaults._normalize_emby_role_localization_config({"ai_retry_times": 0, "item_delay_ms": 0})
        self.assertEqual(role_cfg["ai_retry_times"], 0)
        self.assertEqual(role_cfg["item_delay_ms"], 0)
        resolved = emby_role_localization_service._resolve_role_localization_ai_config(role_cfg)
        self.assertEqual(resolved["retry_times"], 0)
        self.assertFalse(Path("app/services/emby_subtitle_service.py").exists())
        self.assertFalse(hasattr(app_module, "_run_emby_subtitle_check_once"))


class EmbyAuditBatch4TestCase(unittest.TestCase):
    def test_emby_request_json_no_double_emby_and_no_retry_on_timeout(self):
        from app.services import emby_gap_service

        calls = []

        def timeout_get(url, **kwargs):
            calls.append(url)
            raise TimeoutError("timed out")

        with patch.object(app_module, "_requests_get", side_effect=timeout_get):
            ok, payload, err = emby_gap_service._emby_request_json_impl("http://emby:8096/emby", "secret", "/System/Info")
        self.assertFalse(ok)
        self.assertEqual(len(calls), 1)
        self.assertNotIn("/emby/emby/", calls[0])
        self.assertIn("TimeoutError", err)

    def test_playback_stats_play_method_and_zero_runtime(self):
        from app.services import emby_manage_service

        stats = emby_manage_service._build_emby_playback_stats([
            {
                "UserName": "alice",
                "Client": "Web",
                "DeviceName": "Chrome",
                "NowPlayingItem": {"Name": "Live", "Type": "Movie", "RunTimeTicks": 0},
                "PlayState": {"IsPaused": False, "PositionTicks": 500, "PlayMethod": "DirectStream"},
                "TranscodingInfo": {"VideoCodec": "h264"},
            }
        ])
        row = stats["sessions"][0]
        self.assertEqual(row["progress"], 0)
        self.assertEqual(row["method"], "DirectStream")
        self.assertEqual(stats["transcoding_count"], 0)

    def test_primary_image_proxy_whitelists_mime_and_no_raw_key_leak(self):
        client = app_module.app.test_client()
        with client.session_transaction() as sess:
            sess["logged_in"] = True

        class FakeImgResp:
            status_code = 200
            headers = {"Content-Type": "text/html; charset=utf-8"}

            def iter_content(self, chunk_size=65536):
                yield b"<script>alert(1)</script>"

            def close(self):
                pass

        cfg = {"drama_calendar": {"emby_gap_fill": {"base_url": "http://emby:8096/emby", "api_key": "topsecret"}}}
        with patch.object(app_module, "load_config", return_value=cfg), \
             patch.object(app_module, "_requests_get", return_value=FakeImgResp()):
            resp = client.get("/api/emby/item/m1/primary-image")
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.mimetype, "image/jpeg")
        self.assertEqual(resp.headers.get("X-Content-Type-Options"), "nosniff")

    def test_poster_interval_bounded_and_emby_manage_log_sanitizes(self):
        import tempfile
        from pathlib import Path
        from app.services import config_defaults, dashboard_log_service

        cfg = config_defaults._normalize_emby_gap_fill_config({"poster_scheduler_interval_minutes": 999999999})
        self.assertEqual(cfg["poster_scheduler_interval_minutes"], 525600)

        with tempfile.TemporaryDirectory() as tmp:
            log_file = Path(tmp) / "emby_manage.log"
            with patch.object(app_module, "LOG_DIR", tmp), \
                 patch.object(app_module, "EMBY_MANAGE_LOG_FILE", str(log_file)), \
                 patch.object(app_module, "_trim_business_log_file_if_needed"):
                dashboard_log_service._append_emby_manage_log([
                    "ERR http://emby:8096/Items?api_key=supersecret123"
                ])
            written = log_file.read_text(encoding="utf-8")
            self.assertNotIn("supersecret123", written)

    def test_send_sanitized_log_file_never_falls_back_to_raw_secret(self):
        import tempfile
        from pathlib import Path
        from app.routes import logs_routes

        with tempfile.TemporaryDirectory() as tmp:
            log_file = Path(tmp) / "big.log"
            log_file.write_text("GET /Items?api_key=secret999\n", encoding="utf-8")
            with app_module.app.test_request_context("/download_emby_manage_log"), \
                 patch.object(logs_routes, "_MAX_SANITIZE_DOWNLOAD_BYTES", 5):
                resp = logs_routes._download_file_or_redirect(
                    str(log_file), "Emby 日志", "emby_manage_log", "emby"
                )
                body = b"".join(resp.response).decode("utf-8")
            self.assertNotIn("secret999", body)


if __name__ == "__main__":
    unittest.main()
