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
        self.assertIn('data-emby-low-rating-lazy="1"', low_body)
        self.assertIn('id="embyLowRatingSearch"', low_body)
        self.assertIn('id="embyLowRatingTypeFilter"', low_body)
        self.assertIn('id="embyLowRatingPagination"', low_body)
        self.assertIn('id="embyScanStopForm"', low_body)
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

    def test_duplicate_page_ssr_is_lightweight_and_strips_groups_from_boot_data(self):
        import json as _json
        import re as _re

        groups = []
        for g in range(80):
            items = []
            for e in range(30):
                sources = [
                    {
                        "id": f"s{g}_{e}_{v}",
                        "name": f"版本 {v + 1}",
                        "path": f"/CloudNAS/115open/剧集/示例剧集{g} (2025)/Season 01/S01E{e + 1:02d}.v{v + 1}.mkv",
                        "resolution": "3840x2160",
                        "video_codec": "HEVC",
                        "audio_codec": "EAC3",
                        "audio_channels": "5.1",
                        "container": "mkv",
                        "size": "4.25 GB",
                        "size_bytes": 4563402752,
                        "bitrate": "12.4 Mbps",
                        "flags": ["HDR", "Dolby Vision"],
                        "is_primary": v == 0,
                        "action": "item",
                        "item_id": f"item_{g}_{e}_{v}",
                        "source_id": f"src_{g}_{e}_{v}",
                    }
                    for v in range(2)
                ]
                items.append({
                    "id": f"item_{g}_{e}_0",
                    "name": f"示例剧集{g} S01E{e + 1:02d}",
                    "year": "2025",
                    "type": "Episode",
                    "path": sources[0]["path"],
                    "paths": [s["path"] for s in sources],
                    "sources": sources,
                    "version_count": 2,
                })
            groups.append({
                "key": f"episode-season:s{g}:s01",
                "title": f"示例剧集{g} S01",
                "year": "2025",
                "type": "Season",
                "count": 60,
                "item_count": 30,
                "items": items,
            })

        state = {
            "status": "success",
            "matches": True,
            "groups": groups,
            "scanned_count": 12000,
            "message": "扫描完成",
            "updated_at": 1700000000,
        }
        cfg = {"drama_calendar": {"emby_gap_fill": {"base_url": "http://emby:8096", "api_key": "test-key"}}}
        with patch.object(app_module, "load_config", return_value=cfg), \
             patch.object(app_module, "_get_matching_emby_duplicate_scan_state", return_value=state), \
             patch.object(app_module, "_emby_resolve_user_id", return_value=("u1", "")), \
             patch.object(app_module, "_emby_fetch_library_items", return_value=([{"id": "1", "name": "剧集", "type": "tvshows"}], "")):
            resp = self.client.get("/emby_manage?tab=duplicates&scan=duplicates")

        self.assertEqual(resp.status_code, 200)
        html = resp.get_data(as_text=True)
        self.assertLess(len(html.encode("utf-8")), 150 * 1024)
        self.assertIn('data-emby-dup-lazy="1"', html)
        self.assertNotIn("data-emby-version-row", html)
        self.assertNotIn("data-emby-delete-form", html)

        m = _re.search(r'<script id="embyManageBootData" type="application/json">\s*(.*?)\s*</script>', html, _re.S)
        self.assertIsNotNone(m)
        boot = _json.loads(m.group(1))
        self.assertNotIn("groups", boot["duplicateScanState"])
        self.assertEqual(boot["duplicateScanState"]["group_count"], 80)
        self.assertEqual(boot["duplicateScanState"]["status"], "success")
        self.assertTrue(boot["duplicateGroupsUrl"].endswith("/api/emby/duplicate_scan/groups"))
        self.assertTrue(boot["duplicateGroupDetailUrl"].endswith("/api/emby/duplicate_scan/group_detail"))
        self.assertTrue(boot["duplicateRuleMatchUrl"].endswith("/api/emby/duplicate_scan/match"))

    def test_duplicate_scan_lazy_groups_detail_match_and_prune_apis(self):
        import json as _json
        import tempfile as _tempfile
        from pathlib import Path as _Path
        from app.services import emby_duplicate_service

        scan_key = app_module._emby_duplicate_scan_key("duplicates", [], {}, {})
        groups = [
            {
                "key": "g-alpha",
                "title": "Alpha Movie",
                "year": "2025",
                "type": "Movie",
                "count": 2,
                "item_count": 1,
                "items": [{
                    "id": "m1",
                    "name": "Alpha Movie",
                    "year": "2025",
                    "type": "Movie",
                    "version_count": 2,
                    "sources": [
                        {
                            "name": "115 HDR",
                            "path": "/CloudNAS/115open/Alpha.4k.mkv",
                            "resolution": "3840x2160",
                            "video_codec": "HEVC",
                            "container": "mkv",
                            "size": "4.00 GB",
                            "size_bytes": 4000,
                            "flags": ["HDR"],
                            "action": "item",
                            "item_id": "m1_a",
                            "source_id": "s1_a",
                        },
                        {
                            "name": "123 1080p",
                            "path": "/CloudNAS/123/Alpha.1080p.mp4",
                            "resolution": "1920x1080",
                            "video_codec": "H264",
                            "container": "mp4",
                            "size": "2.00 GB",
                            "size_bytes": 2000,
                            "flags": [],
                            "action": "item",
                            "item_id": "m1_b",
                            "source_id": "s1_b",
                        },
                    ],
                }],
            },
            {
                "key": "g-beta",
                "title": "Beta Movie",
                "year": "2025",
                "type": "Movie",
                "count": 1,
                "item_count": 1,
                "items": [{
                    "id": "m2",
                    "name": "Beta Movie",
                    "year": "2025",
                    "type": "Movie",
                    "version_count": 1,
                    "sources": [{
                        "name": "115 4K",
                        "path": "/CloudNAS/115open/Beta.4k.mkv",
                        "resolution": "3840x2160",
                        "video_codec": "HEVC",
                        "container": "mkv",
                        "size": "4.00 GB",
                        "size_bytes": 4000,
                        "flags": ["Dolby"],
                        "action": "item",
                        "item_id": "m2_a",
                        "source_id": "s2_a",
                    }],
                }],
            },
            {
                "key": "g-gamma",
                "title": "Gamma Movie",
                "year": "2024",
                "type": "Movie",
                "count": 1,
                "item_count": 1,
                "items": [{
                    "id": "m3",
                    "name": "Gamma Movie",
                    "year": "2024",
                    "type": "Movie",
                    "version_count": 1,
                    "sources": [{
                        "name": "123 720p",
                        "path": "/CloudNAS/123/Gamma.mp4",
                        "resolution": "1280x720",
                        "video_codec": "H264",
                        "container": "mp4",
                        "size": "1.00 GB",
                        "size_bytes": 1000,
                        "flags": [],
                        "action": "item",
                        "item_id": "m3_a",
                        "source_id": "s3_a",
                    }],
                }],
            },
        ]

        with _tempfile.TemporaryDirectory() as tmpdir:
            state_path = _Path(tmpdir) / "emby_duplicate_scan_state.json"
            state_path.write_text(
                _json.dumps({
                    "key": scan_key,
                    "status": "success",
                    "active_tab": "duplicates",
                    "groups": groups,
                    "scanned_count": 3,
                    "updated_at": 1700000000,
                }),
                encoding="utf-8",
            )
            with patch.object(app_module, "EMBY_DUPLICATE_SCAN_STATE_FILE", str(state_path)):
                # 1) 分页 + 搜索 + duplicate-size 过滤（摘要中不含 items/sources）
                r_page = self.client.post(
                    "/api/emby/duplicate_scan/groups?tab=duplicates",
                    json={"page": 1, "page_size": 2},
                )
                self.assertEqual(r_page.status_code, 200)
                p = r_page.get_json()
                self.assertTrue(p["success"])
                self.assertEqual(p["total_groups"], 3)
                self.assertEqual(p["total_pages"], 2)
                self.assertEqual([g["key"] for g in p["groups"]], ["g-alpha", "g-beta"])
                self.assertNotIn("items", p["groups"][0])

                r_search = self.client.post(
                    "/api/emby/duplicate_scan/groups?tab=duplicates",
                    json={"q": "gamma", "page": 1, "page_size": 10},
                )
                self.assertEqual([g["key"] for g in r_search.get_json()["groups"]], ["g-gamma"])

                r_dup_size = self.client.post(
                    "/api/emby/duplicate_scan/groups?tab=duplicates",
                    json={"filter": {"features": ["duplicate-size"]}, "page": 1, "page_size": 10},
                )
                dp = r_dup_size.get_json()
                self.assertEqual([g["key"] for g in dp["groups"]], ["g-alpha", "g-beta"])
                self.assertEqual(dp["filtered_versions"], 2)

                # 2) 单组及批量明细（尊重 filter）
                r_detail = self.client.post(
                    "/api/emby/duplicate_scan/group_detail?tab=duplicates",
                    json={"group_keys": ["g-alpha", "g-beta"], "filter": {"features": ["duplicate-size"]}},
                )
                self.assertEqual(r_detail.status_code, 200)
                gd = r_detail.get_json()["groups"]
                self.assertEqual([r["target_item_id"] for r in gd["g-alpha"]], ["m1_a"])
                self.assertEqual([r["target_item_id"] for r in gd["g-beta"]], ["m2_a"])

                # 3) 全局与单组规则勾选（跨组 duplicate-size + active_filter）
                r_match_all = self.client.post(
                    "/api/emby/duplicate_scan/match?tab=duplicates",
                    json={
                        "rule": {"features": ["duplicate-size"]},
                        "active_filter": {"sources": ["/CloudNAS/115open"]},
                    },
                )
                self.assertEqual(r_match_all.status_code, 200)
                self.assertEqual(
                    sorted(s["item_id"] for s in r_match_all.get_json()["selections"]),
                    ["m1_a", "m2_a"],
                )

                r_match_group = self.client.post(
                    "/api/emby/duplicate_scan/match?tab=duplicates",
                    json={"rule": {"minHeight": 2160}, "group_key": "g-alpha"},
                )
                self.assertEqual(
                    [s["item_id"] for s in r_match_group.get_json()["selections"]],
                    ["m1_a"],
                )

                # 4) 删除后裁剪状态文件：删除单个版本保留组，清空整组自动移除空组
                with patch.object(app_module, "_delete_emby_version_via_emby", return_value=(True, "")), \
                     patch.object(app_module, "_append_emby_gap_fill_log"), \
                     patch.object(app_module, "_append_emby_manage_log"):
                    r_del_one = self.client.post(
                        "/emby_manage",
                        data={"action": "delete_emby_item", "tab": "duplicates", "item_id": "m1_a", "item_name": "Alpha"},
                        headers={"X-Requested-With": "XMLHttpRequest", "Accept": "application/json"},
                    )
                    self.assertEqual(r_del_one.status_code, 200)
                    self.assertTrue(r_del_one.get_json()["success"])

                    r_del_bulk = self.client.post(
                        "/emby_manage",
                        data={
                            "action": "bulk_delete_emby_versions",
                            "tab": "duplicates",
                            "selected_version": [_json.dumps({"action": "item", "item_id": "m2_a", "label": "Beta"})],
                        },
                        headers={"X-Requested-With": "XMLHttpRequest", "Accept": "application/json"},
                    )
                    self.assertEqual(r_del_bulk.status_code, 200)

                r_after = self.client.post(
                    "/api/emby/duplicate_scan/groups?tab=duplicates",
                    json={"page": 1, "page_size": 10},
                )
                after_groups = r_after.get_json()["groups"]
                self.assertEqual([g["key"] for g in after_groups], ["g-alpha", "g-gamma"])
                self.assertEqual(after_groups[0]["count"], 1)

                r_after_detail = self.client.post(
                    "/api/emby/duplicate_scan/group_detail?tab=duplicates",
                    json={"group_key": "g-alpha"},
                )
                self.assertEqual(
                    [r["target_item_id"] for r in r_after_detail.get_json()["groups"]["g-alpha"]],
                    ["m1_b"],
                )
                # 验证直接调用裁剪函数清理缓存一致
                self.assertTrue(emby_duplicate_service._prune_deleted_items_from_emby_duplicate_scan_state({"m3_a"}))
                r_final = self.client.post(
                    "/api/emby/duplicate_scan/groups?tab=duplicates",
                    json={"page": 1, "page_size": 10},
                )
                self.assertEqual([g["key"] for g in r_final.get_json()["groups"]], ["g-alpha"])

    def test_batch1_merged_source_guard_and_stable_row_key(self):
        from app.services import emby_duplicate_service, emby_manage_service, self_service_service

        merged_item = {
            "Id": "movie-100",
            "Name": "Merged Movie",
            "MediaSources": [
                {"Id": "src-a", "Name": "4K", "Path": "/media/a.mkv"},
                {"Id": "src-b", "Name": "1080p", "Path": "/media/b.mkv"},
            ],
        }
        details = emby_manage_service._emby_media_source_details(merged_item)
        self.assertEqual([d["action"] for d in details], ["merged_source", "merged_source"])
        ok, err = self_service_service._delete_emby_version_via_emby(
            {"drama_calendar": {"emby_gap_fill": {"base_url": "http://emby:8096", "api_key": "secret", "user_id": "u1"}}},
            action="merged_source",
            item_id="movie-100",
            source_id="src-a",
        )
        self.assertFalse(ok)
        self.assertTrue(err)

        split_item = {
            "Id": "movie-200",
            "Name": "Split Movie",
            "MediaSources": [
                {"Id": "src-1", "ItemId": "child-1", "Name": "4K", "Path": "/media/1.mkv"},
                {"Id": "src-2", "ItemId": "child-2", "Name": "1080p", "Path": "/media/2.mkv"},
            ],
        }
        split_details = emby_manage_service._emby_media_source_details(split_item)
        self.assertEqual([d["action"] for d in split_details], ["item", "item"])
        self.assertEqual([d["item_id"] for d in split_details], ["child-1", "child-2"])

        group_before = {
            "key": "g-stable",
            "items": [
                {"id": "i1", "name": "A", "sources": [{"item_id": "i1", "source_id": "s1", "path": "/m/1.mkv"}]},
                {"id": "i2", "name": "B", "sources": [{"item_id": "i2", "source_id": "s2", "path": "/m/2.mkv"}]},
            ],
        }
        group_after = {"key": "g-stable", "items": [group_before["items"][1]]}
        keys_before = emby_duplicate_service._iter_emby_group_version_rows(group_before)
        keys_after = emby_duplicate_service._iter_emby_group_version_rows(group_after)
        self.assertEqual(keys_before[1]["row_key"], keys_after[0]["row_key"])

    def test_batch1_ultrawide_low_rating_api_and_partial_bulk_delete(self):
        import json as _json
        import tempfile as _tempfile
        from pathlib import Path as _Path
        from app.services import emby_duplicate_service, self_service_service

        self.assertEqual(emby_duplicate_service._parse_emby_resolution_height("3840x1600"), 2160)
        self.assertEqual(emby_duplicate_service._parse_emby_resolution_height("1920x800"), 1080)
        self.assertEqual(emby_duplicate_service._parse_emby_resolution_height("1280x534"), 720)

        calls = []

        class FakeResp:
            status_code = 403
            text = "Forbidden"

        def fake_delete(_method, url, **kwargs):
            calls.append(url)
            return FakeResp()

        with patch.object(app_module, "_requests_request", side_effect=fake_delete):
            ok, err = self_service_service._emby_delete_item("http://emby:8096/emby", "k", "id-403")
        self.assertFalse(ok)
        self.assertEqual(len(calls), 1)
        self.assertNotIn("/emby/emby/", calls[0])
        self.assertIn("403", err)

        scan_key = app_module._emby_duplicate_scan_key("low_rating", [], {}, {"max_rating": 6.0, "include_unrated": False})
        rows = [
            {"id": f"m{i}", "name": f"电影{i}", "original_title": f"Movie {i}", "type": "Movie" if i % 2 == 0 else "Series", "year": "2024", "rating": 4.0}
            for i in range(60)
        ]
        with _tempfile.TemporaryDirectory() as tmp:
            state_path = _Path(tmp) / "dup_state.json"
            state_path.write_text(_json.dumps({
                "key": scan_key,
                "status": "success",
                "active_tab": "low_rating",
                "groups": rows,
                "scanned_count": 60,
            }), encoding="utf-8")
            with patch.object(app_module, "EMBY_DUPLICATE_SCAN_STATE_FILE", str(state_path)):
                r_page = self.client.post(
                    "/api/emby/duplicate_scan/low_rating_items?tab=low_rating",
                    json={"page": 2, "page_size": 50},
                )
                self.assertEqual(r_page.status_code, 200)
                data = r_page.get_json()
                self.assertEqual(data["total_items"], 60)
                self.assertEqual(len(data["items"]), 10)
                r_filter = self.client.post(
                    "/api/emby/duplicate_scan/low_rating_items?tab=low_rating",
                    json={"q": "Movie 12", "media_type": "Movie", "page": 1, "page_size": 50},
                )
                self.assertEqual([x["id"] for x in r_filter.get_json()["items"]], ["m12"])

        def fake_del_ver(_config, *, action="", item_id="", source_id=""):
            if item_id == "ok-1":
                return True, ""
            return False, "权限不足"

        with patch.object(app_module, "_delete_emby_version_via_emby", side_effect=fake_del_ver), \
             patch.object(emby_duplicate_service, "_prune_deleted_items_from_emby_duplicate_scan_state", return_value=True), \
             patch.object(app_module, "_append_emby_gap_fill_log"), \
             patch.object(app_module, "_append_emby_manage_log"):
            r_bulk = self.client.post(
                "/emby_manage",
                data={
                    "action": "bulk_delete_emby_versions",
                    "tab": "duplicates",
                    "selected_version": [
                        _json.dumps({"action": "item", "item_id": "ok-1", "label": "好片"}),
                        _json.dumps({"action": "item", "item_id": "bad-2", "label": "坏片"}),
                    ],
                },
                headers={"X-Requested-With": "XMLHttpRequest", "Accept": "application/json"},
            )
        payload = r_bulk.get_json()
        self.assertTrue(payload["partial"])
        self.assertEqual(payload["deleted"], 1)
        self.assertIn("权限不足", payload["message"])

    def test_batch1_poster_guard_folder_preview_and_js_guards(self):
        import tempfile as _tempfile
        from pathlib import Path as _Path
        import threading as _threading
        from app.poster_guard import PosterGuard, PosterPaused
        from app.routes import emby_routes

        with _tempfile.TemporaryDirectory() as tmp:
            guard = PosterGuard(
                str(_Path(tmp) / "pg.json"),
                _threading.Event(),
                policy={"failure_threshold": 2},
                mode="manual",
            )
            self.assertIsNone(guard.inspect("/media/ep_405_1080p_429.mkv"))
            with self.assertRaises(PosterPaused):
                guard.inspect("HTTP error 405 Method Not Allowed")
            guard.state["blocked_until"] = 0
            with self.assertRaises(PosterPaused):
                guard.inspect("429 Too Many Requests")
            guard.state["strikes"] = 3
            guard.state["blocked_until"] = 0
            guard.finish_item("ok-item", error="")
            self.assertEqual(guard.state["strikes"], 0)

        with _tempfile.TemporaryDirectory() as tmp_cfg, \
             patch.object(app_module, "CONFIG_DIR", tmp_cfg), \
             patch.object(app_module, "_resolve_emby_poster_api_runtime", return_value=({"base_url": "http://emby:8096", "api_key": "k", "user_id": "u1", "emby_cfg": {}}, "")), \
             patch.object(app_module, "_emby_fetch_poster_item_detail", return_value=({"Id": "f1", "Type": "Folder", "Name": "合集"}, "")), \
             patch.object(app_module, "_emby_folder_has_image_file", return_value=False), \
             patch.object(app_module, "_emby_select_folder_poster_source", return_value=({"Id": "v1", "Type": "Movie", "Name": "Video 1"}, "")) as pick_mock, \
             patch.object(app_module, "_create_emby_poster_preview", return_value=({"source_item_id": "v1", "source_item_type": "Movie", "source_title": "Video 1"}, "媒体读取超时，无法生成任何预览画面")):
            resp = self.client.post(
                "/api/emby/poster/preview",
                json={"item_id": "f1", "image_mode": "primary"},
            )
        self.assertEqual(resp.status_code, 422)
        self.assertEqual(pick_mock.call_count, 0)
        self.assertEqual(resp.get_json()["delete_item_id"], "v1")
        self.assertTrue(resp.get_json()["deletable"])

        js_body = _Path("app/static/pages/emby_manage.js").read_text(encoding="utf-8")
        self.assertIn("getPosterItemRequiredModes(item, state)", js_body)
        self.assertIn("deferBulkUpdate: true", js_body)
        self.assertIn("if (payload.code !== 'poster_wait') return response;", js_body)
        start = js_body.index("function setSelectedPostersDirection")
        end = js_body.index("setGlobalStatus(", start)
        self.assertNotIn("getPosterCardForBatch", js_body[start:end])


if __name__ == "__main__":
    unittest.main()
