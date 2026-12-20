import unittest
from unittest.mock import MagicMock, patch

import app.app as app_module


class EmbyManageOptimizationTestCase(unittest.TestCase):
    def setUp(self):
        self.client = app_module.app.test_client()
        with self.client.session_transaction() as session:
            session["logged_in"] = True

    def test_save_emby_settings_starts_poster_scheduler_clears_caches_and_dedupes_flash(self):
        config = {
            "drama_calendar": {
                "emby_gap_fill": {"base_url": "http://old", "api_key": "old-key"},
                "emby_library_notify": {},
            },
            "wxpusher": {},
        }
        with app_module._EMBY_SHORT_CACHE_LOCK:
            app_module._EMBY_SHORT_CACHE[("k",)] = (9999999999, {"cached": True})
        with app_module._WATCH_CALENDAR_CACHE_LOCK:
            app_module._WATCH_CALENDAR_CACHE[("2026-07", "2026-07-01", "sig")] = (9999999999, {"cached": True})

        with patch.object(app_module, "load_config", return_value=config), \
             patch.object(app_module, "save_config"), \
             patch.object(app_module, "_append_emby_manage_log"), \
             patch.object(app_module, "_ensure_emby_gap_fill_scheduler_started") as gap_sched, \
             patch.object(app_module, "_ensure_emby_library_notify_scheduler_started") as notify_sched, \
             patch.object(app_module, "_ensure_emby_poster_scheduler_started") as poster_sched, \
             patch.object(app_module, "_run_emby_poster_scheduler_now"):
            resp = self.client.post(
                "/emby_manage",
                data={
                    "action": "update_emby_settings",
                    "drama_emby_base_url": "http://emby:8096",
                    "drama_emby_api_key": "new-key",
                    "drama_emby_poster_scheduler_enabled": "on",
                    "drama_emby_poster_scheduler_run_now": "on",
                },
                follow_redirects=False,
            )

        self.assertEqual(resp.status_code, 302)
        gap_sched.assert_called_once()
        notify_sched.assert_called_once()
        poster_sched.assert_called_once()
        with app_module._EMBY_SHORT_CACHE_LOCK:
            self.assertEqual(len(app_module._EMBY_SHORT_CACHE), 0)
        with app_module._WATCH_CALENDAR_CACHE_LOCK:
            self.assertEqual(len(app_module._WATCH_CALENDAR_CACHE), 0)
        with self.client.session_transaction() as session:
            flashes = session.get("_flashes") or []
        self.assertEqual(len(flashes), 1)
        self.assertIn("海报补全已开始后台执行", flashes[0][1])

    def test_emby_test_connection_endpoint(self):
        bad_resp = self.client.post("/api/emby/test_connection", json={"base_url": "", "api_key": ""})
        self.assertEqual(bad_resp.status_code, 400)

        with patch.object(app_module, "_emby_request_json", return_value=(True, {"ServerName": "MyEmby", "Version": "4.8.10"}, "")), \
             patch.object(app_module, "_emby_resolve_user_id", return_value=("uid-1", "")), \
             patch.object(app_module, "_emby_fetch_library_items", return_value=([{"id": "1"}, {"id": "2"}], "")):
            ok_resp = self.client.post(
                "/api/emby/test_connection",
                json={"base_url": "http://emby:8096/", "api_key": "secret", "user_id": "admin"},
            )

        self.assertEqual(ok_resp.status_code, 200)
        payload = ok_resp.get_json()
        self.assertTrue(payload["success"])
        self.assertEqual(payload["server_name"], "MyEmby")
        self.assertEqual(payload["version"], "4.8.10")
        self.assertEqual(payload["user_id"], "uid-1")
        self.assertEqual(payload["library_count"], 2)

    def test_role_localization_status_endpoint(self):
        fake_state = {
            "running": True,
            "last_status": "running",
            "last_message": "处理中",
            "last_run_at": "2026-12-20 10:00:00",
            "summary": {"mode": "incremental", "scanned": 10, "updated_items": 3, "translated_roles": 12},
        }
        with patch.object(app_module, "get_emby_role_localization_state", return_value=fake_state), \
             patch.object(app_module, "get_emby_role_localization_failure_items", return_value=[{"item_id": "1"}]):
            resp = self.client.get("/api/emby/role_localization/status")

        self.assertEqual(resp.status_code, 200)
        data = resp.get_json()
        self.assertTrue(data["running"])
        self.assertEqual(data["summary"]["translated_roles"], 12)
        self.assertEqual(data["failure_count"], 1)

    def test_moviepilot_downloaders_uses_service_proxy_helper(self):
        cfg = {
            "drama_calendar": {
                "moviepilot_sync": {"enabled": True, "base_url": "http://mp:3000", "api_token": "tok"},
                "emby_gap_fill": {"moviepilot_downloader": "qB"},
            }
        }
        clients_resp = MagicMock()
        clients_resp.json.return_value = {"data": [{"name": "qB"}]}
        settings_resp = MagicMock()
        settings_resp.json.return_value = {"data": {"value": [{"name": "qB", "default": True}]}}
        with patch.object(app_module, "load_config", return_value=cfg), \
             patch.object(app_module, "_requests_get", side_effect=[clients_resp, settings_resp]) as req_get:
            resp = self.client.get("/api/emby/gap_fill/moviepilot_downloaders")

        self.assertEqual(resp.status_code, 200)
        self.assertTrue(resp.get_json()["ok"])
        self.assertEqual(req_get.call_count, 2)
        for call in req_get.call_args_list:
            self.assertEqual(call.kwargs.get("proxy_scope"), "service")

    def test_offline_save_preserves_excluded_libraries_and_scope_present_clears(self):
        with app_module.app.test_request_context("/emby_manage", method="POST", data={"drama_danmu_api_enabled": "on"}):
            kept = app_module._danmu_auto_download_cfg_from_form({"danmu_excluded_library_ids": "lib-1,lib-2"})
        self.assertEqual(kept["danmu_excluded_library_ids"], "lib-1,lib-2")

        with app_module.app.test_request_context("/emby_manage", method="POST", data={"drama_danmu_excluded_library_scope_present": "1"}):
            cleared = app_module._danmu_auto_download_cfg_from_form({"danmu_excluded_library_ids": "lib-1,lib-2"})
        self.assertEqual(cleared["danmu_excluded_library_ids"], "")

        with app_module.app.test_request_context("/emby_manage", method="POST", data={"drama_emby_role_ai_model": "gpt-4o"}):
            kept_role = app_module._emby_role_localization_cfg_from_form({"auto_excluded_library_ids": "lib-a"}, {})
        self.assertEqual(kept_role["auto_excluded_library_ids"], "lib-a")

        with app_module.app.test_request_context("/emby_manage", method="POST", data={"drama_emby_role_auto_excluded_library_scope_present": "1"}):
            cleared_role = app_module._emby_role_localization_cfg_from_form({"auto_excluded_library_ids": "lib-a"}, {})
        self.assertEqual(cleared_role["auto_excluded_library_ids"], "")

    def test_reporting_stats_dynamic_axes_render_without_hardcoded_180(self):
        import datetime as _dt
        today = _dt.date.today().isoformat()
        count_payload = [{"user_name": "alice", "user_usage": {today: 12}}]
        time_payload = [{"user_name": "alice", "user_usage": {today: 7200}}]
        def fake_request(base_url, api_key, path, *, params=None, **kwargs):
            if path == "/user_usage_stats/PlayActivity":
                data_type = (params or {}).get("data_type")
                if data_type == "count":
                    return (True, count_payload, "")
                if data_type == "time":
                    return (True, time_payload, "")
            return (True, [], "")

        with patch.object(app_module, "_emby_ttl_cache_get", return_value=None), \
             patch.object(app_module, "_emby_ttl_cache_set"), \
             patch.object(
                 app_module,
                 "_emby_request_json_cached",
                 side_effect=fake_request,
             ):
            stats = app_module._build_emby_reporting_stats("http://emby", "key", days=7, user_id="u1")

        self.assertTrue(stats["available"])
        self.assertEqual(stats["count_axis"][0], "15")
        self.assertEqual(stats["count_axis"][-1], "0")
        self.assertEqual(stats["time_axis"][0], "2.5")

        ctx = {
            "reporting_days": 7,
            "reporting_stats": stats,
            "playback_stats": app_module._build_emby_playback_stats([]),
            "playback_error": "",
            "emby_cfg": {},
            "scheduler_state": {},
            "duplicate_scan_state": {},
            "duplicate_scan_status_url": "",
        }
        with patch.object(app_module, "load_config", return_value={}), \
             patch.object(app_module, "_build_emby_manage_context", return_value=ctx):
            resp = self.client.get("/emby_manage?tab=playback&days=7")
        body = resp.get_data(as_text=True)
        self.assertEqual(resp.status_code, 200)
        self.assertNotIn("<span>180</span>", body)
        self.assertIn("<span>15</span>", body)
        self.assertIn("tab=playback&amp;days=7", body)

    def test_dashboard_skips_users_query_and_settings_skips_libraries(self):
        cfg = {"drama_calendar": {"emby_gap_fill": {"base_url": "http://emby", "api_key": "k"}}}
        seen_paths = []

        def fake_req(base, key, path, **kwargs):
            seen_paths.append(path)
            if path == "/System/Info":
                return True, {"ServerName": "S"}, ""
            if path == "/Sessions":
                return True, [], ""
            if path == "/Items/Counts":
                return True, {"MovieCount": 1}, ""
            return False, None, "unused"

        with app_module.app.test_request_context("/emby_manage?tab=dashboard"), \
             patch.object(app_module, "_emby_resolve_user_id", return_value=("u1", "")), \
             patch.object(app_module, "_emby_request_json_cached", side_effect=fake_req), \
             patch.object(app_module, "_emby_fetch_library_items", return_value=([], "")) as fetch_libs:
            ctx = app_module._build_emby_manage_context(cfg, active_tab="dashboard")

        self.assertNotIn("/Users/Query", seen_paths)
        self.assertEqual(ctx["item_counts"]["MovieCount"], 1)
        fetch_libs.assert_called_once()

        with app_module.app.test_request_context("/emby_manage?tab=settings"), \
             patch.object(app_module, "_emby_resolve_user_id", return_value=("u1", "")), \
             patch.object(app_module, "_emby_fetch_library_items") as fetch_libs_settings:
            app_module._build_emby_manage_context(cfg, active_tab="settings")
        fetch_libs_settings.assert_not_called()

    def test_gap_fill_apostrophe_safe_and_low_rating_row_marker(self):
        gap_ctx = {
            "emby_cfg": {"resource_provider": "self_service"},
            "scheduler_state": {"running": False, "last_summary": {}},
            "emby_summary": {},
            "missing_items": [{
                "series_id": "s1",
                "title": "Grey's Anatomy",
                "season": 1,
                "season_label": "S01",
                "missing_episodes": 1,
                "missing_episode_numbers": [2],
                "cooldown_active": True,
                "cooldown_remaining_hours": 12,
            }],
            "submitted_items": [],
            "gap_fill_library_ids": [],
            "gap_fill_libraries": [],
            "duplicate_source_rules": [],
            "duplicate_scan_state": {},
            "duplicate_scan_status_url": "",
        }
        with patch.object(app_module, "load_config", return_value={}), \
             patch.object(app_module, "_build_emby_manage_context", return_value=gap_ctx):
            body = self.client.get("/emby_manage?tab=gap_fill").get_data(as_text=True)
        self.assertIn("data-confirm-text=", body)
        self.assertNotIn("onclick=\"return confirm(", body)

        low_ctx = {
            "scan_duplicates": True,
            "duplicate_scanned_count": 10,
            "duplicate_groups": [{
                "id": "m1",
                "name": "烂片示例",
                "original_title": "",
                "type": "Movie",
                "type_label": "电影",
                "year": "2024",
                "rating": 3.5,
                "critic_rating": None,
                "path": "/media/bad.mkv",
                "image_tag": "",
            }],
            "duplicate_scan_state": {"status": "success"},
            "duplicate_scan_error": "",
            "duplicate_scan_status_url": "",
            "selected_duplicate_library_ids": [],
            "emby_libraries": [],
            "low_rating_filter": {"max_rating": 6.0, "include_unrated": False},
            "delete_auth_configured": False,
        }
        with patch.object(app_module, "load_config", return_value={}), \
             patch.object(app_module, "_build_emby_manage_context", return_value=low_ctx):
            low_body = self.client.get("/emby_manage?tab=low_rating&scan=duplicates").get_data(as_text=True)
        self.assertIn("data-emby-version-row", low_body)
        self.assertIn('name="action" value="save_emby_delete_auth"', low_body)
        self.assertIn('name="tab" value="low_rating"', low_body)

    def test_gap_fill_prefix_change_clears_watch_calendar_cache(self):
        cfg = {"drama_calendar": {"emby_gap_fill": {"path_prefixes": "/CloudNAS/115open"}}}
        with app_module._WATCH_CALENDAR_CACHE_LOCK:
            app_module._WATCH_CALENDAR_CACHE[("2026-07", "2026-07-01", "sig")] = (9999999999, {"ok": True})
        with patch.object(app_module, "load_config", return_value=cfg), \
             patch.object(app_module, "save_config"), \
             patch.object(app_module, "_ensure_emby_gap_fill_scheduler_started"), \
             patch.object(app_module, "_queue_emby_badge_refresh_all", return_value=1), \
             patch.object(app_module, "_append_emby_manage_log"):
            resp = self.client.post(
                "/emby_manage",
                data={
                    "action": "update_emby_gap_fill_settings",
                    "drama_emby_gap_fill_form_present": "1",
                    "drama_emby_path_prefixes": "/CloudNAS/123",
                },
                follow_redirects=False,
            )
        self.assertEqual(resp.status_code, 302)
        with app_module._WATCH_CALENDAR_CACHE_LOCK:
            self.assertEqual(len(app_module._WATCH_CALENDAR_CACHE), 0)


if __name__ == "__main__":
    unittest.main()
