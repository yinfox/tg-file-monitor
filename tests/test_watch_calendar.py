import unittest
from unittest.mock import patch

import app.app as app_module


class WatchCalendarTestCase(unittest.TestCase):
    def setUp(self):
        self.client = app_module.app.test_client()
        with self.client.session_transaction() as session:
            session["logged_in"] = True
        self.config = {
            "drama_calendar": {
                "tmdb_api_key": "tmdb-key",
                "tmdb_language": "zh-CN",
                "emby_gap_fill": {"base_url": "http://emby", "api_key": "emby-key"},
                "moviepilot_sync": {
                    "enabled": True,
                    "base_url": "http://moviepilot:3000",
                    "api_token": "mp-token",
                    "timeout_seconds": 10,
                },
            },
        }

    def test_month_range_starts_monday_and_ends_sunday(self):
        month = app_module._watch_calendar_month("2026-07")

        self.assertEqual(month["grid_start"].isoformat(), "2026-06-29")
        self.assertEqual(month["grid_end"].isoformat(), "2026-08-02")
        self.assertEqual(month["previous"], "2026-06")
        self.assertEqual(month["next"], "2026-08")

    def test_calendar_builds_tmdb_events_and_library_states(self):
        subscriptions = [
            {
                "id": 101,
                "name": "示例追剧",
                "type": "电视剧",
                "tmdbid": 12345,
                "season": 1,
                "year": "2026",
                "poster": "https://image.example/poster.jpg",
                "total_episode": 12,
                "lack_episode": 8,
                "last_update": "2026-07-16 12:00:00",
            },
            {"id": 102, "name": "电影忽略", "type": "电影", "tmdbid": 8},
        ]
        season_detail = {
            "episodes": [
                {"air_date": "2026-06-29", "episode_number": 2, "name": "第二集", "runtime": 45},
                {"air_date": "2026-07-03", "episode_number": 3, "name": "第三集", "runtime": 45},
                {"air_date": "2026-07-03", "episode_number": 4, "name": "第四集", "runtime": 46},
                {"air_date": "2026-07-10", "episode_number": 4, "name": "第四集"},
                {"air_date": "2026-07-10", "episode_number": 5, "name": "第五集"},
                {"air_date": "2026-07-17", "episode_number": 6, "name": "第六集"},
                {"air_date": "2026-08-03", "episode_number": 7, "name": "范围外"},
            ],
        }

        with patch.object(app_module, "_watch_calendar_subscription_items", return_value=(subscriptions, "")), \
             patch.object(app_module, "_drama_emby_library_states", return_value={"tv:12345:1": {"state": "partial", "episodes": [1, 2, 3, 4]}}), \
             patch.object(app_module, "_tmdb_fetch_tv_season_detail", return_value=season_detail):
            payload = app_module._build_watch_calendar_view(self.config, "2026-07", force_refresh=True)

        self.assertTrue(payload["success"])
        self.assertEqual(payload["summary"]["subscriptions"], 1)
        self.assertEqual(payload["summary"]["events"], 4)
        days = {day["date"]: day for day in payload["days"]}
        self.assertFalse(days["2026-06-29"]["in_month"])
        self.assertEqual(days["2026-07-03"]["events"][0]["episode_label"], "第3-4集")
        self.assertEqual(days["2026-07-03"]["events"][0]["state"], "complete")
        self.assertEqual(days["2026-07-10"]["events"][0]["state"], "partial")
        self.assertEqual(days["2026-07-17"]["events"][0]["state"], "none")
        self.assertNotIn("2026-08-03", days)

    def test_calendar_accepts_new_moviepilot_tmdb_identity_fields(self):
        subscriptions = [
            {'id': 1, 'name': '新版剧集', 'type': '电视剧', 'media_source': 'themoviedb', 'media_id': '123', 'season': 1},
            {'id': 2, 'name': '兼容别名', 'type': '电视剧', 'media_source': 'tmdb', 'media_id': '456', 'season': 2},
            {'id': 3, 'name': '豆瓣不能当 TMDB', 'type': '电视剧', 'media_source': 'douban', 'media_id': '789', 'season': 1},
            {'id': 4, 'name': '无来源不能猜测', 'type': '电视剧', 'media_id': '999', 'season': 1},
        ]
        season_detail = {'episodes': [{'air_date': '2026-07-10', 'episode_number': 1, 'name': '第一集'}]}
        with patch.object(app_module, '_watch_calendar_subscription_items', return_value=(subscriptions, '')), \
             patch.object(app_module, '_watch_calendar_local_titles', return_value=[]), \
             patch.object(app_module, '_drama_emby_library_states', return_value={}), \
             patch.object(app_module, '_tmdb_fetch_tv_season_detail', return_value=season_detail) as fetch:
            payload = app_module._build_watch_calendar_view(self.config, '2026-07', force_refresh=True)
        self.assertEqual(payload['summary']['subscriptions'], 2)
        self.assertEqual(payload['summary']['events'], 2)
        self.assertEqual({(call.args[1], call.args[2]) for call in fetch.call_args_list}, {('123', 1), ('456', 2)})
        day = next(day for day in payload['days'] if day['date'] == '2026-07-10')
        self.assertEqual({event['title'] for event in day['events']}, {'新版剧集', '兼容别名'})

    def test_calendar_reports_missing_configuration(self):
        with patch.object(app_module, "_watch_calendar_local_titles", return_value=[]):
            payload = app_module._build_watch_calendar_view({"drama_calendar": {}}, "2026-07", force_refresh=True)

        self.assertFalse(payload["success"])
        self.assertFalse(payload["configured"])
        self.assertIn("TMDB", payload["error"])

    def test_calendar_falls_back_to_local_titles_and_emby(self):
        config = {
            "drama_calendar": {
                "tmdb_api_key": "tmdb-key",
                "moviepilot_sync": {"enabled": False},
                "emby_gap_fill": {"base_url": "http://emby", "api_key": "emby-key"},
            },
        }
        local_subscriptions = [{
            "id": "local:123:1",
            "name": "本机追剧",
            "_local_title": "本机追剧",
            "type": "电视剧",
            "tmdbid": 123,
            "season": 1,
            "total_episode": 10,
            "lack_episode": None,
            "_library_known": False,
        }]
        season_detail = {
            "episodes": [{"air_date": "2026-07-03", "episode_number": 1, "name": "第一集"}],
        }

        with patch.object(app_module, "_watch_calendar_local_titles", return_value=["本机追剧"]), \
             patch.object(app_module, "_watch_calendar_local_subscription_items", return_value=(local_subscriptions, "")), \
             patch.object(app_module, "_drama_emby_library_states", return_value={"tv:123:1": {"state": "complete", "episodes": [1]}}), \
             patch.object(app_module, "_tmdb_fetch_tv_season_detail", return_value=season_detail):
            payload = app_module._build_watch_calendar_view(config, "2026-07", force_refresh=True)

        self.assertTrue(payload["success"])
        self.assertEqual(payload["source"], "local")
        self.assertEqual(payload["source_label"], "本机追剧白名单 + Emby")
        days = {day["date"]: day for day in payload["days"]}
        self.assertEqual(days["2026-07-03"]["events"][0]["state"], "complete")

    def test_calendar_refreshes_builtin_source_when_local_title_has_no_tmdb_match(self):
        config = {
            "drama_calendar": {
                "tmdb_api_key": "tmdb-key",
                "moviepilot_sync": {"enabled": False},
            },
        }
        refreshed_subscription = [{
            "id": "local:456:1",
            "name": "刷新剧集",
            "_local_title": "刷新剧集",
            "type": "电视剧",
            "tmdbid": 456,
            "season": 1,
            "total_episode": 8,
            "_library_known": False,
        }]
        season_detail = {
            "episodes": [{"air_date": "2026-07-08", "episode_number": 2, "name": "第二集"}],
        }

        with patch.object(app_module, "_watch_calendar_local_titles", return_value=["失效剧名"]), \
             patch.object(
                 app_module,
                 "_watch_calendar_local_subscription_items",
                 side_effect=[([], "未匹配"), (refreshed_subscription, "")],
             ) as local_items, \
             patch.object(app_module, "_run_drama_calendar_source_map", return_value=(True, {"calendar": ["刷新剧集"]}, "")), \
             patch.object(app_module, "_watch_calendar_emby_episode_map", return_value={}), \
             patch.object(app_module, "_tmdb_fetch_tv_season_detail", return_value=season_detail):
            payload = app_module._build_watch_calendar_view(config, "2026-07", force_refresh=True)

        self.assertTrue(payload["success"])
        self.assertEqual(payload["source"], "local")
        self.assertEqual(payload["source_label"], "本机追剧源")
        self.assertEqual(local_items.call_count, 2)

    def test_calendar_page_and_json_endpoint_render(self):
        response = self.client.get("/watch_calendar")
        body = response.get_data(as_text=True)

        self.assertEqual(response.status_code, 200)
        self.assertIn("追剧日历", body)
        self.assertIn("watchCalendarGrid", body)
        self.assertIn('data-api-url="/api/watch_calendar"', body)
        self.assertIn("pages/watch_calendar.js", body)
        self.assertIn("watchCalendarDetailModal", body)
        self.assertIn("watchCalendarFeedback", body)
        self.assertNotIn("loadCalendar(", body)

        fake_payload = {
            "success": True,
            "month": "2026-07",
            "days": [],
            "summary": {},
        }
        with patch.object(app_module, "load_config", return_value=self.config), \
             patch.object(app_module, "_build_watch_calendar_view", return_value=fake_payload) as build:
            api_response = self.client.get("/api/watch_calendar?month=2026-07&refresh=1")

        self.assertEqual(api_response.status_code, 200)
        self.assertEqual(api_response.get_json()["month"], "2026-07")
        self.assertEqual(build.call_args.args[1], "2026-07")
        self.assertTrue(build.call_args.kwargs["force_refresh"])

    def test_month_extreme_year_falls_back_safely(self):
        import datetime as _dt
        current_key = _dt.date.today().strftime("%Y-%m")
        self.assertEqual(app_module._watch_calendar_month("9999-12")["key"], current_key)
        self.assertEqual(app_module._watch_calendar_month("0001-01")["key"], current_key)

    def test_missing_or_zero_season_normalized_and_deduplicated(self):
        subscriptions = [
            {"id": 1, "name": "无季号剧集", "type": "电视剧", "tmdbid": 555, "season": None},
            {"id": 2, "name": "零季号重复", "type": "电视剧", "tmdbid": 555, "season": 0},
            {"id": 3, "name": "缺省季号重复", "type": "电视剧", "tmdbid": 555},
        ]
        season_detail = {
            "episode_count": 6,
            "poster_path": "/abc123.jpg",
            "episodes": [
                {"air_date": "2026-07-03", "episode_number": 1, "name": "开篇"},
                {"air_date": "2026-07-03", "episode_number": 2, "name": "转折"},
            ],
        }
        with patch.object(app_module, "_watch_calendar_subscription_items", return_value=(subscriptions, "")), \
             patch.object(app_module, "_drama_emby_library_states", return_value={"tv:555:1": {"state": "partial", "episodes": [1]}}) as emby_states, \
             patch.object(app_module, "_tmdb_fetch_tv_season_detail", return_value=season_detail):
            payload = app_module._build_watch_calendar_view(self.config, "2026-07", force_refresh=True)

        self.assertTrue(payload["success"])
        self.assertEqual(payload["summary"]["subscriptions"], 1)
        self.assertEqual(payload["summary"]["events"], 1)
        cards = emby_states.call_args.args[1]
        self.assertEqual(cards[0]["season"], 1)
        event = next(day for day in payload["days"] if day["date"] == "2026-07-03")["events"][0]
        self.assertEqual(event["season"], 1)
        self.assertEqual(event["total_episode"], 2)
        self.assertEqual(event["tmdb_id"], 555)
        self.assertEqual(event["tmdb_url"], "https://www.themoviedb.org/tv/555/season/1")
        self.assertEqual(event["in_library_episodes"], [1])
        self.assertEqual(event["poster"], "https://image.tmdb.org/t/p/w342/abc123.jpg")
        self.assertEqual(event["state"], "partial")

    def test_local_titles_skip_movies_and_reuse_known_tmdb_id(self):
        fake_lib = {
            "items": [
                {"title": "某部电影", "media_type": "movie", "category": "movie", "tmdbid": 11, "status": "ongoing"},
                {"title": "已知剧集", "media_type": "tv", "category": "tv", "tmdbid": 222, "status": "ongoing"},
            ]
        }
        detail = {
            "name": "已知剧集",
            "first_air_date": "2026-01-01",
            "poster_path": "/p.jpg",
            "seasons": [
                {"season_number": 1, "episode_count": 10, "air_date": "2026-01-01"},
                {"season_number": 2, "episode_count": 0, "air_date": "2029-01-01"},
            ],
        }
        with patch.object(app_module.drama_library, "load_library", return_value=fake_lib):
            titles = app_module._watch_calendar_local_titles()
            self.assertEqual(titles, ["已知剧集"])
            with patch.object(app_module, "_tmdb_search_ids") as search_ids, \
                 patch.object(app_module, "_tmdb_fetch_tv_detail", return_value=detail) as fetch_detail:
                items, err = app_module._watch_calendar_local_subscription_items(self.config["drama_calendar"], titles)

        self.assertEqual(err, "")
        search_ids.assert_not_called()
        self.assertEqual(fetch_detail.call_args.args[1], "222")
        self.assertEqual(items[0]["season"], 1)
        self.assertEqual(items[0]["id"], "local:222:1")

    def test_drama_emby_library_states_uses_bulk_for_multiple_items(self):
        app_module._DRAMA_SUBSCRIPTIONS_CACHE.clear()
        cards = [
            {"media_type": "tv", "tmdb_id": 101, "season": 1, "title": "甲"},
            {"media_type": "tv", "tmdb_id": 102, "season": 1, "title": "乙"},
            {"media_type": "tv", "tmdb_id": 101, "season": 1, "title": "甲重复"},
        ]
        bulk_return = {
            "tv:101:1": {"state": "complete", "episodes": [1, 2], "count": 2, "label": "Emby 2/2 集"},
            "tv:102:1": {"state": "partial", "episodes": [1], "count": 1, "label": "Emby 1/4 集"},
        }
        with patch.object(app_module.drama_subscriptions, "emby_library_status_bulk", return_value=bulk_return) as bulk_mock, \
             patch.object(app_module.drama_subscriptions, "emby_library_status") as single_mock:
            states = app_module._drama_emby_library_states(self.config, cards, force_refresh=True)

        single_mock.assert_not_called()
        self.assertEqual(bulk_mock.call_count, 1)
        self.assertEqual(len(bulk_mock.call_args.args[4]), 2)
        self.assertEqual(states["tv:101:1"]["state"], "complete")
        self.assertEqual(states["tv:102:1"]["state"], "partial")

    def test_mp_failure_fallback_reports_warning_and_drive_scope(self):
        cfg = {
            "drama_calendar": {
                "tmdb_api_key": "tmdb-key",
                "moviepilot_sync": {"enabled": True, "base_url": "http://mp", "api_token": "tok"},
                "emby_gap_fill": {
                    "base_url": "http://emby",
                    "api_key": "emby-key",
                    "path_prefixes": "/CloudNAS/115open, /CloudNAS/123",
                    "duplicate_source_rules": [
                        {"label": "115", "path": "/CloudNAS/115open"},
                        {"label": "123", "path": "/CloudNAS/123"},
                    ],
                },
            }
        }
        local_sub = [{
            "id": "local:303:1",
            "name": "兜底剧",
            "type": "电视剧",
            "tmdbid": 303,
            "season": 1,
            "total_episode": 4,
            "poster": "javascript:alert(1)",
        }]
        with patch.object(app_module, "_watch_calendar_subscription_items", return_value=([], "HTTP 502")), \
             patch.object(app_module, "_watch_calendar_local_titles", return_value=["兜底剧"]), \
             patch.object(app_module, "_watch_calendar_local_subscription_items", return_value=(local_sub, "")), \
             patch.object(app_module, "_drama_emby_library_states", return_value={"tv:303:1": {"state": "unknown", "episodes": []}}), \
             patch.object(app_module, "_tmdb_fetch_tv_season_detail", return_value={"episodes": [{"air_date": "2026-07-05", "episode_number": 1}]}):
            payload = app_module._build_watch_calendar_view(cfg, "2026-07", force_refresh=True)

        self.assertTrue(payload["success"])
        self.assertIn("HTTP 502", payload["warning"])
        self.assertIn("Emby 暂时无法连接", payload["warning"])
        self.assertTrue(payload["emby_configured"])
        self.assertEqual(payload["emby_drive_scope"]["active_label"], "仅 115 + 123")
        event = next(day for day in payload["days"] if day["date"] == "2026-07-05")["events"][0]
        self.assertEqual(event["poster"], "")

    def test_emby_path_scope_clears_watch_calendar_cache(self):
        with app_module._WATCH_CALENDAR_CACHE_LOCK:
            app_module._WATCH_CALENDAR_CACHE[("2026-07", "2026-07-01", "sig")] = (9999999999, {"ok": True})
        cfg = {
            "drama_calendar": {
                "emby_gap_fill": {
                    "base_url": "http://emby",
                    "api_key": "emby-key",
                    "duplicate_source_rules": [{"label": "115", "path": "/CloudNAS/115open"}],
                }
            }
        }
        with patch.object(app_module, "load_config", return_value=cfg), \
             patch.object(app_module, "save_config"), \
             patch.object(app_module, "_append_drama_calendar_log"), \
             patch.object(app_module, "_queue_emby_badge_refresh_all", return_value=3):
            resp = self.client.post("/api/drama_calendar/emby_path_scope", json={"mode": "preset", "labels": ["115"]})

        self.assertEqual(resp.status_code, 200)
        with app_module._WATCH_CALENDAR_CACHE_LOCK:
            self.assertEqual(len(app_module._WATCH_CALENDAR_CACHE), 0)


if __name__ == "__main__":
    unittest.main()
