import datetime
import unittest
from unittest.mock import Mock, patch
import threading
import time

import app.app as app_module

from app.app import (
    _extract_emby_missing_seasons,
    _extract_emby_missing_seasons_by_index_gap,
    _extract_emby_missing_seasons_from_season_items,
    _count_emby_present_episodes_by_season,
    _emby_fetch_episode_index_bulk,
    _emby_fetch_episode_items,
    _emby_fetch_missing_episode_items_bulk,
    _extract_emby_missing_episode_numbers_from_index,
    _normalize_emby_gap_fill_config,
    _moviepilot_search_and_download_missing_episodes,
    _moviepilot_torrent_episode_coverage,
    _emby_fetch_series_items,
    _prune_emby_gap_missing_items,
    _submit_emby_gap_item,
    _run_emby_gap_fill_once,
    _tmdb_expected_episode_count_for_season,
    _update_emby_gap_fill_state_from_result,
)


class EmbyGapFillTestCase(unittest.TestCase):
    def _build_base_config(self, max_missing_requests: int = 2, cooldown_hours: int = 24):
        return {
            "hdhive_auto_unlock_points_threshold": 0,
            "drama_calendar": {
                "tmdb_api_key": "",
                "emby_gap_fill": {
                    "enabled": True,
                    "base_url": "http://127.0.0.1:8096",
                    "api_key": "emby-key",
                    "user_id": "",
                    "library_ids": "",
                    "only_aired": True,
                    "max_series": 20,
                    "max_missing_requests": max_missing_requests,
                    "request_cooldown_hours": cooldown_hours,
                    "auto_sync_interval_minutes": 360,
                    "auto_sync_cron_expr": "",
                    "notify_user_ids": "",
                },
            },
        }

    def _runtime(self):
        return {
            "enabled": True,
            "targets": ["@emby_bot"],
            "notify_targets": ["@emby_bot"],
            "effective_targets": ["@emby_bot"],
            "max_results": 5,
            "hdhive_api_key": "open-api-key",
            "use_open_api": True,
            "allow_open_api_direct": True,
            "storage_mode": "115",
            "base_url": "https://hdhive.com",
            "tmdb_api_key": "",
        }

    def test_normalize_gap_fill_accepts_moviepilot_provider(self):
        self.assertEqual(
            _normalize_emby_gap_fill_config({"resource_provider": "mp"}).get("resource_provider"),
            "moviepilot",
        )

    def test_moviepilot_episode_coverage_parses_range(self):
        coverage, season_pack = _moviepilot_torrent_episode_coverage(
            {"title": "Example.Show.S01E02-E05.1080p.WEB-DL"},
            1,
        )
        self.assertEqual(coverage, {2, 3, 4, 5})
        self.assertFalse(season_pack)

    def test_moviepilot_search_downloads_resource_covering_missing_episodes(self):
        drama_cfg = {
            "moviepilot_sync": {
                "enabled": True,
                "base_url": "http://moviepilot:3000",
                "api_token": "mp-token",
                "timeout_seconds": 15,
            },
        }
        search_response = Mock()
        search_response.raise_for_status.return_value = None
        search_response.json.return_value = {
            "success": True,
            "data": [
                {"title": "Example.Show.S01E01.1080p", "seeders": 50, "enclosure": "one"},
                {"title": "Example.Show.S01E02-E04.1080p", "seeders": 10, "enclosure": "gap"},
            ],
        }
        download_response = Mock()
        download_response.status_code = 200
        download_response.raise_for_status.return_value = None
        download_response.json.return_value = {"success": True, "data": {"download_id": "1"}}
        with patch("app.app.requests.get", return_value=search_response) as search_get, \
             patch("app.app.requests.post", return_value=download_response) as download_post:
            result = _moviepilot_search_and_download_missing_episodes(
                drama_cfg,
                title="Example Show",
                year="2026",
                season=1,
                missing_episode_numbers=[2, 4],
            )

        self.assertTrue(result.get("ok"))
        self.assertEqual(result.get("downloaded"), 1)
        # 季号限定关键词优先（裸剧名召回常被首季资源占满，目标季进不了候选）
        self.assertEqual(search_get.call_args.kwargs["params"]["keyword"], "Example Show S01")
        self.assertEqual(search_get.call_args.kwargs["timeout"], 90)
        self.assertEqual(download_post.call_args.kwargs["json"]["torrent_in"]["enclosure"], "gap")
        self.assertEqual(download_post.call_args.args[0], "http://moviepilot:3000/api/v1/download/add")

    def test_moviepilot_search_accepts_nested_context_results(self):
        drama_cfg = {
            "moviepilot_sync": {
                "enabled": True,
                "base_url": "http://moviepilot:3000",
                "api_token": "mp-token",
            },
        }
        search_response = Mock()
        search_response.raise_for_status.return_value = None
        search_response.json.return_value = {
            "success": True,
            "data": [{
                "torrent_info": {
                    "title": "The Good Witch S01 2018 Complete 1080p",
                    "description": "善良魔女传 全20集",
                    "enclosure": "nested-torrent",
                    "seeders": 16,
                    "size": 10 * 1024 * 1024 * 1024,
                },
                "meta_info": {"tmdbid": 70818, "begin_season": 1,
                              "name": "The Good Witch", "year": "2018"},
            }],
        }
        download_response = Mock()
        download_response.status_code = 200
        download_response.raise_for_status.return_value = None
        download_response.json.return_value = {"success": True, "data": {"download_id": "nested-1"}}
        with patch("app.app.requests.get", return_value=search_response), \
             patch("app.app.requests.post", return_value=download_response) as download_post:
            result = _moviepilot_search_and_download_missing_episodes(
                drama_cfg,
                title="善良魔女传",
                year="2018",
                season=1,
                missing_episode_numbers=list(range(1, 9)),
                original_title="The Good Witch",
            )

        self.assertTrue(result.get("ok"))
        self.assertEqual(result.get("downloaded"), 1)
        submitted = download_post.call_args.kwargs["json"]
        self.assertEqual(submitted.get("torrent_in", {}).get("enclosure"), "nested-torrent")
        self.assertEqual(submitted.get("tmdbid"), 70818)

    def test_moviepilot_prefers_one_full_cover_over_multiple_partial_torrents(self):
        drama_cfg = {
            "moviepilot_sync": {
                "enabled": True,
                "base_url": "http://moviepilot:3000",
                "api_token": "mp-token",
            },
        }
        search_response = Mock()
        search_response.raise_for_status.return_value = None
        search_response.json.return_value = {
            "success": True,
            "data": [
                {"title": "Example.S01E01-E04.1080p", "enclosure": "part-1", "seeders": 100},
                {"title": "Example.S01E05-E08.1080p", "enclosure": "part-2", "seeders": 90},
                {"title": "Example.S01.Complete.1080p", "enclosure": "season-pack", "seeders": 1, "size": 10 * 1024 * 1024 * 1024},
            ],
        }
        download_response = Mock()
        download_response.status_code = 200
        download_response.raise_for_status.return_value = None
        download_response.json.return_value = {"success": True, "data": {"download_id": "one"}}
        with patch("app.app.requests.get", return_value=search_response), \
             patch("app.app.requests.post", return_value=download_response) as download_post:
            result = _moviepilot_search_and_download_missing_episodes(
                drama_cfg,
                title="Example",
                year="2026",
                season=1,
                missing_episode_numbers=list(range(1, 9)),
            )

        self.assertTrue(result.get("ok"))
        self.assertEqual(result.get("downloaded"), 1)
        download_post.assert_called_once()
        self.assertEqual(download_post.call_args.kwargs["json"]["torrent_in"]["enclosure"], "season-pack")

    def test_moviepilot_prefers_precise_full_range_over_season_pack(self):
        drama_cfg = {
            "moviepilot_sync": {
                "enabled": True,
                "base_url": "http://moviepilot:3000",
                "api_token": "mp-token",
            },
        }
        search_response = Mock()
        search_response.raise_for_status.return_value = None
        search_response.json.return_value = {
            "success": True,
            "data": [
                {"title": "Example.S01.Complete.1080p", "enclosure": "season-pack", "seeders": 100},
                {"title": "Example.S01E01-E08.1080p", "enclosure": "exact-gap", "seeders": 2},
            ],
        }
        download_response = Mock()
        download_response.status_code = 200
        download_response.raise_for_status.return_value = None
        download_response.json.return_value = {"success": True, "data": {"download_id": "one"}}
        with patch("app.app.requests.get", return_value=search_response), \
             patch("app.app.requests.post", return_value=download_response) as download_post:
            result = _moviepilot_search_and_download_missing_episodes(
                drama_cfg,
                title="Example",
                year="2026",
                season=1,
                missing_episode_numbers=list(range(1, 9)),
            )

        self.assertTrue(result.get("ok"))
        download_post.assert_called_once()
        self.assertEqual(download_post.call_args.kwargs["json"]["torrent_in"]["enclosure"], "exact-gap")

    def test_moviepilot_download_validation_error_does_not_expose_token(self):
        drama_cfg = {
            "moviepilot_sync": {
                "enabled": True,
                "base_url": "http://moviepilot:3000",
                "api_token": "secret-mp-token",
            },
        }
        search_response = Mock()
        search_response.raise_for_status.return_value = None
        search_response.json.return_value = {
            "success": True,
            "data": [{"title": "Example.S01.Complete.1080p", "enclosure": "torrent", "size": 1024 * 1024 * 1024}],
        }
        download_response = Mock()
        download_response.status_code = 422
        download_response.json.return_value = {
            "detail": [{"loc": ["body", "torrent_in"], "msg": "Field required"}],
        }
        with patch("app.app.requests.get", return_value=search_response), \
             patch("app.app.requests.post", return_value=download_response):
            result = _moviepilot_search_and_download_missing_episodes(
                drama_cfg,
                title="Example",
                year="2026",
                season=1,
                missing_episode_numbers=[1],
            )

        self.assertFalse(result.get("ok"))
        self.assertIn("HTTP 422", result.get("message", ""))
        self.assertIn("torrent_in", result.get("message", ""))
        self.assertNotIn("secret-mp-token", result.get("message", ""))

    def test_moviepilot_blocks_oversized_season_pack(self):
        drama_cfg = {
            "emby_gap_fill": {"moviepilot_max_torrent_size_gb": 20},
            "moviepilot_sync": {
                "enabled": True,
                "base_url": "http://moviepilot:3000",
                "api_token": "mp-token",
            },
        }
        search_response = Mock()
        search_response.raise_for_status.return_value = None
        search_response.json.return_value = {
            "success": True,
            "data": [{
                "title": "Example.S01.Complete.1080p",
                "enclosure": "huge-pack",
                "size": 45 * 1024 * 1024 * 1024,
            }],
        }
        with patch("app.app.requests.get", return_value=search_response), \
             patch("app.app.requests.post") as download_post:
            result = _moviepilot_search_and_download_missing_episodes(
                drama_cfg,
                title="Example",
                year="2026",
                season=1,
                missing_episode_numbers=[1, 2],
            )

        self.assertFalse(result.get("ok"))
        self.assertIn("超过 20GB", result.get("message", ""))
        download_post.assert_not_called()

    def test_submit_emby_gap_item_uses_moviepilot_without_self_service_targets(self):
        config = self._build_base_config()
        config["drama_calendar"]["emby_gap_fill"]["resource_provider"] = "moviepilot"
        config["drama_calendar"]["moviepilot_sync"] = {
            "enabled": True,
            "base_url": "http://moviepilot:3000",
            "api_token": "mp-token",
        }
        runtime = {"enabled": False, "effective_targets": []}
        with patch("app.app._get_self_service_runtime", return_value=runtime), \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data") as save_state, \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._moviepilot_search_and_download_missing_episodes", return_value={"ok": True, "downloaded": 1, "message": "已下载"}) as mp_download, \
             patch("app.app._run_self_service_request") as self_service:
            result = _submit_emby_gap_item(
                config,
                series_id="series-1",
                title="示例剧",
                season=1,
                missing_episode_numbers=[2, 4],
                year="2026",
            )

        self.assertTrue(result.get("ok"))
        self.assertEqual(result["submitted_item"]["moviepilot_downloaded"], 1)
        mp_download.assert_called_once()
        self_service.assert_not_called()
        save_state.assert_called_once()

    def test_extract_emby_missing_seasons_filters_future_and_non_missing_items(self):
        now = datetime.datetime.now(datetime.timezone.utc)
        past = (now - datetime.timedelta(days=1)).isoformat().replace("+00:00", "Z")
        future = (now + datetime.timedelta(days=3)).isoformat().replace("+00:00", "Z")
        items = [
            {"IsMissing": True, "ParentIndexNumber": 1, "PremiereDate": past},
            {"IsMissing": True, "ParentIndexNumber": 1, "PremiereDate": future},
            {"IsMissing": True, "ParentIndexNumber": 2},
            {"IsMissing": False, "ParentIndexNumber": 3, "LocationType": "FileSystem"},
        ]

        result = _extract_emby_missing_seasons(items, only_aired=True)
        self.assertEqual(result, {1: 1})

    def test_extract_emby_missing_seasons_keeps_unknown_dates_when_not_limited_to_aired(self):
        now = datetime.datetime.now(datetime.timezone.utc)
        past = (now - datetime.timedelta(days=1)).isoformat().replace("+00:00", "Z")
        future = (now + datetime.timedelta(days=3)).isoformat().replace("+00:00", "Z")
        items = [
            {"IsMissing": True, "ParentIndexNumber": 1, "PremiereDate": past},
            {"IsMissing": True, "ParentIndexNumber": 1, "PremiereDate": future},
            {"IsMissing": True, "ParentIndexNumber": 2},
        ]

        result = _extract_emby_missing_seasons(items, only_aired=False)
        self.assertEqual(result, {1: 2, 2: 1})

    def test_extract_emby_missing_seasons_ignores_entries_without_missing_markers(self):
        items = [
            {"IsMissing": None, "LocationType": None, "ParentIndexNumber": 1, "PremiereDate": "2025-03-03T00:00:00.0000000Z"},
            {"IsMissing": None, "LocationType": "", "ParentIndexNumber": 1, "PremiereDate": "2025-03-04T00:00:00.0000000Z"},
            {"ParentIndexNumber": 1, "PremiereDate": "2025-03-05T00:00:00.0000000Z"},
        ]
        result = _extract_emby_missing_seasons(items, only_aired=True)
        self.assertEqual(result, {})

    def test_extract_emby_missing_seasons_by_index_gap_detects_leading_missing_episode(self):
        items = [
            {"ParentIndexNumber": 1, "IndexNumber": 2, "Name": "第 2 集"},
            {"ParentIndexNumber": 1, "IndexNumber": 3, "Name": "第 3 集"},
        ]
        result = _extract_emby_missing_seasons_by_index_gap(items, only_aired=False)
        self.assertEqual(result, {1: 1})

    def test_extract_emby_missing_seasons_by_index_gap_infers_fully_missing_prior_seasons(self):
        items = [
            {"ParentIndexNumber": 8, "IndexNumber": 1, "Name": "第 1 集"},
            {"ParentIndexNumber": 8, "IndexNumber": 2, "Name": "第 2 集"},
        ]
        result = _extract_emby_missing_seasons_by_index_gap(items, only_aired=False)
        expected = {season: 1 for season in range(1, 8)}
        self.assertEqual(result, expected)

    def test_extract_emby_missing_seasons_by_index_gap_skips_large_leading_absolute_numbering(self):
        items = [
            {"ParentIndexNumber": 1, "IndexNumber": 892, "Name": "第 892 集"},
            {"ParentIndexNumber": 1, "IndexNumber": 893, "Name": "第 893 集"},
        ]
        result = _extract_emby_missing_seasons_by_index_gap(items, only_aired=False)
        self.assertEqual(result, {})

    def test_extract_emby_missing_seasons_by_index_gap_ignores_known_future_holes(self):
        now = datetime.datetime.now(datetime.timezone.utc)
        past = (now - datetime.timedelta(days=1)).isoformat().replace("+00:00", "Z")
        future = (now + datetime.timedelta(days=3)).isoformat().replace("+00:00", "Z")
        items = [
            {"ParentIndexNumber": 1, "IndexNumber": 1, "PremiereDate": past},
            {"ParentIndexNumber": 1, "IndexNumber": 2, "PremiereDate": past},
            {"ParentIndexNumber": 1, "IndexNumber": 3, "PremiereDate": future},
            {"ParentIndexNumber": 1, "IndexNumber": 4, "PremiereDate": future},
            {"ParentIndexNumber": 1, "IndexNumber": 5, "PremiereDate": past},
        ]
        result = _extract_emby_missing_seasons_by_index_gap(items, only_aired=True)
        self.assertEqual(result, {})

    def test_extract_emby_missing_seasons_from_season_items_detects_virtual_or_empty_seasons(self):
        now = datetime.datetime.now(datetime.timezone.utc)
        past = (now - datetime.timedelta(days=1)).isoformat().replace("+00:00", "Z")
        future = (now + datetime.timedelta(days=7)).isoformat().replace("+00:00", "Z")
        season_items = [
            {"IndexNumber": 1, "Name": "Season 1", "ChildCount": 10, "LocationType": "FileSystem", "IsMissing": False, "PremiereDate": past},
            {"IndexNumber": 2, "Name": "Season 2", "ChildCount": 0, "LocationType": "FileSystem", "IsMissing": False, "PremiereDate": past},
            {"IndexNumber": 3, "Name": "Season 3", "LocationType": "Virtual", "IsMissing": None, "PremiereDate": past},
            {"IndexNumber": 4, "Name": "Season 4", "ChildCount": 0, "LocationType": "Virtual", "IsMissing": True, "PremiereDate": future},
            {"IndexNumber": 5, "Name": "Season 5", "ChildCount": 0, "LocationType": "Virtual", "IsMissing": True},
        ]
        result = _extract_emby_missing_seasons_from_season_items(season_items, only_aired=True)
        self.assertEqual(result, {2: 1, 3: 1})

    def test_count_emby_present_episodes_by_season_skips_missing_placeholders(self):
        items = [
            {"ParentIndexNumber": 1, "IndexNumber": 1, "IsMissing": False, "LocationType": "FileSystem"},
            {"ParentIndexNumber": 1, "IndexNumber": 2, "IsMissing": True, "LocationType": "Virtual"},
            {"ParentIndexNumber": 1, "IndexNumber": 3, "IsMissing": None, "LocationType": "missing"},
            {"ParentIndexNumber": 1, "IndexNumber": 4, "IsMissing": None, "LocationType": "FileSystem"},
        ]
        result = _count_emby_present_episodes_by_season(items, only_aired=False)
        self.assertEqual(result, {1: 2})

    def test_normalize_emby_gap_fill_config_blank_max_series_means_unlimited(self):
        normalized = _normalize_emby_gap_fill_config({"max_series": ""})
        self.assertEqual(normalized.get("max_series"), 0)

    def test_normalize_emby_gap_fill_config_series_workers_clamped(self):
        normalized_high = _normalize_emby_gap_fill_config({"series_workers": 99})
        normalized_low = _normalize_emby_gap_fill_config({"series_workers": 0})
        self.assertEqual(normalized_high.get("series_workers"), 12)
        self.assertEqual(normalized_low.get("series_workers"), 1)

    def test_normalize_emby_gap_fill_config_allows_zero_cooldown(self):
        normalized = _normalize_emby_gap_fill_config({"request_cooldown_hours": 0})
        self.assertEqual(normalized.get("request_cooldown_hours"), 0)

    def test_normalize_emby_gap_fill_config_keeps_ignore_list(self):
        normalized = _normalize_emby_gap_fill_config({"ignore_list": " series-1:S01 \n示例剧 "})
        self.assertEqual(normalized.get("ignore_list"), "series-1:S01 \n示例剧")

    def test_normalize_emby_gap_fill_config_tmdb_validate_defaults_true(self):
        normalized = _normalize_emby_gap_fill_config({})
        self.assertTrue(bool(normalized.get("tmdb_validate")))

    def test_normalize_emby_gap_fill_config_tmdb_validate_can_be_disabled(self):
        normalized = _normalize_emby_gap_fill_config({"tmdb_validate": "off"})
        self.assertFalse(bool(normalized.get("tmdb_validate")))

    def test_normalize_emby_gap_fill_config_strict_missing_markers_default_false(self):
        normalized = _normalize_emby_gap_fill_config({})
        self.assertFalse(bool(normalized.get("strict_missing_markers_only")))

    def test_normalize_emby_gap_fill_config_strict_missing_markers_can_be_enabled(self):
        normalized = _normalize_emby_gap_fill_config({"strict_missing_markers_only": "on"})
        self.assertTrue(bool(normalized.get("strict_missing_markers_only")))

    def test_gap_fill_pause_checkpoint_blocks_and_resumes(self):
        state_updates = []
        app_module._EMBY_GAP_FILL_PAUSE_EVENT.clear()
        app_module._EMBY_GAP_FILL_PAUSE_EVENT.set()
        try:
            with patch("app.app._set_emby_gap_fill_scheduler_state", side_effect=lambda **kwargs: state_updates.append(kwargs)), \
                 patch("app.app._append_emby_gap_fill_log"):
                worker = threading.Thread(
                    target=app_module._emby_gap_fill_pause_checkpoint,
                    args=("测试断点",),
                    daemon=True,
                )
                worker.start()
                deadline = time.time() + 2
                while time.time() < deadline and not any(update.get("paused") for update in state_updates):
                    time.sleep(0.01)

                self.assertTrue(worker.is_alive())
                self.assertTrue(any(update.get("paused") for update in state_updates))
                app_module._EMBY_GAP_FILL_PAUSE_EVENT.clear()
                worker.join(timeout=2)

            self.assertFalse(worker.is_alive())
            self.assertTrue(any(update.get("last_status") == "running" for update in state_updates))
        finally:
            app_module._EMBY_GAP_FILL_PAUSE_EVENT.clear()

    def test_gap_fill_pause_and_resume_controls(self):
        app_module._EMBY_GAP_FILL_PAUSE_EVENT.clear()
        try:
            with patch("app.app.get_emby_gap_fill_scheduler_state", return_value={"running": True, "paused": False, "task_kind": "preview"}), \
                 patch("app.app._set_emby_gap_fill_scheduler_state") as set_state:
                paused, pause_message = app_module._pause_emby_gap_fill_task()

            self.assertTrue(paused)
            self.assertTrue(app_module._EMBY_GAP_FILL_PAUSE_EVENT.is_set())
            self.assertIn("暂停", pause_message)
            self.assertTrue(set_state.call_args.kwargs.get("pause_requested"))

            with patch("app.app.get_emby_gap_fill_scheduler_state", return_value={"running": True, "paused": True, "task_kind": "preview"}), \
                 patch("app.app._set_emby_gap_fill_scheduler_state") as set_state:
                resumed, resume_message = app_module._resume_emby_gap_fill_task()

            self.assertTrue(resumed)
            self.assertFalse(app_module._EMBY_GAP_FILL_PAUSE_EVENT.is_set())
            self.assertIn("继续", resume_message)
            self.assertFalse(set_state.call_args.kwargs.get("paused"))
        finally:
            app_module._EMBY_GAP_FILL_PAUSE_EVENT.clear()

    def test_tmdb_expected_episode_count_only_aired_uses_episode_air_dates(self):
        season_detail = {
            "air_date": "2026-01-01",
            "episode_count": 10,
            "episodes": [
                {"episode_number": 1, "air_date": "2026-01-01"},
                {"episode_number": 2, "air_date": "2099-01-01"},
                {"episode_number": 3, "air_date": None},
            ],
        }
        result = _tmdb_expected_episode_count_for_season(season_detail, only_aired=True)
        self.assertEqual(result, 1)

    def test_tmdb_expected_episode_count_only_aired_avoids_full_count_without_air_dates(self):
        season_detail = {
            "air_date": "2026-01-01",
            "episode_count": 12,
            "episodes": [
                {"episode_number": 1, "air_date": None},
                {"episode_number": 2, "air_date": ""},
            ],
        }
        result = _tmdb_expected_episode_count_for_season(season_detail, only_aired=True)
        self.assertIsNone(result)

    def test_emby_fetch_series_items_unlimited_uses_pagination(self):
        calls = []

        def _fake_emby_request_json(_base_url, _api_key, _path, params=None, timeout=25):
            params = params or {}
            start_index = int(params.get("StartIndex", "0") or 0)
            calls.append(start_index)
            if start_index == 0:
                return True, {
                    "Items": [
                        {"Id": "s1", "Name": "A"},
                        {"Id": "s2", "Name": "B"},
                    ],
                    "TotalRecordCount": 3,
                }, ""
            if start_index == 2:
                return True, {
                    "Items": [
                        {"Id": "s3", "Name": "C"},
                    ],
                    "TotalRecordCount": 3,
                }, ""
            return True, {"Items": [], "TotalRecordCount": 3}, ""

        with patch("app.app._emby_request_json", side_effect=_fake_emby_request_json):
            items, err = _emby_fetch_series_items(
                base_url="http://127.0.0.1:8096",
                api_key="emby-key",
                user_id="user-1",
                library_ids=[],
                max_series=0,
            )

        self.assertEqual(err, "")
        self.assertEqual(len(items), 3)
        self.assertEqual(calls[:2], [0, 2])

    def test_emby_fetch_series_items_stops_when_pages_repeat(self):
        calls = []
        repeated_items = [{"Id": f"s{i}", "Name": f"Series{i}"} for i in range(1, 201)]

        def _fake_emby_request_json(_base_url, _api_key, _path, params=None, timeout=25):
            params = params or {}
            start_index = int(params.get("StartIndex", "0") or 0)
            calls.append(start_index)
            return True, {
                "Items": repeated_items,
            }, ""

        with patch("app.app._emby_request_json", side_effect=_fake_emby_request_json):
            items, err = _emby_fetch_series_items(
                base_url="http://127.0.0.1:8096",
                api_key="emby-key",
                user_id="user-1",
                library_ids=[],
                max_series=0,
            )

        self.assertEqual(err, "")
        self.assertEqual(len(items), 200)
        self.assertEqual(calls, [0, 200, 400])

    def test_emby_fetch_episode_items_paginates_when_more_than_one_thousand(self):
        calls = []

        def _fake_emby_request_json(_base_url, _api_key, _path, params=None, timeout=25):
            params = params or {}
            start_index = int(params.get("StartIndex", "0") or 0)
            calls.append(start_index)
            if start_index == 0:
                return True, {
                    "Items": [{"Id": f"e{i}", "Name": f"E{i}", "ParentIndexNumber": 1, "IndexNumber": i} for i in range(1, 1001)],
                    "TotalRecordCount": 1050,
                }, ""
            if start_index == 1000:
                return True, {
                    "Items": [{"Id": f"e{i}", "Name": f"E{i}", "ParentIndexNumber": 1, "IndexNumber": i} for i in range(1001, 1051)],
                    "TotalRecordCount": 1050,
                }, ""
            return True, {"Items": [], "TotalRecordCount": 1050}, ""

        with patch("app.app._emby_request_json", side_effect=_fake_emby_request_json):
            items, err = _emby_fetch_episode_items(
                base_url="http://127.0.0.1:8096",
                api_key="emby-key",
                user_id="user-1",
                series_id="series-1",
                is_missing=None,
            )

        self.assertEqual(err, "")
        self.assertEqual(len(items), 1050)
        self.assertEqual(calls[:2], [0, 1000])

    def test_emby_fetch_missing_episode_items_bulk_groups_by_series_and_paginates(self):
        calls = []

        def _fake_emby_request_json(_base_url, _api_key, path, params=None, timeout=25):
            params = params or {}
            calls.append((path, params.get("ParentId"), int(params.get("StartIndex", "0") or 0)))
            self.assertEqual(params.get("IncludeItemTypes"), "Episode")
            self.assertEqual(params.get("IsMissing"), "true")
            start_index = int(params.get("StartIndex", "0") or 0)
            if start_index == 0:
                return True, {
                    "Items": [
                        {"Id": "m1", "SeriesId": "series-1", "IsMissing": True, "ParentIndexNumber": 1, "IndexNumber": 2},
                        {"Id": "ok1", "SeriesId": "series-1", "IsMissing": False, "ParentIndexNumber": 1, "IndexNumber": 1},
                        {"Id": "m2", "SeriesId": "series-2", "LocationType": "Virtual", "ParentIndexNumber": 1, "IndexNumber": 5},
                    ],
                    "TotalRecordCount": 4,
                }, ""
            if start_index == 3:
                return True, {
                    "Items": [
                        {"Id": "m3", "SeriesId": "series-1", "IsMissing": True, "ParentIndexNumber": 1, "IndexNumber": 3},
                    ],
                    "TotalRecordCount": 4,
                }, ""
            return True, {"Items": [], "TotalRecordCount": 4}, ""

        with patch("app.app._emby_request_json", side_effect=_fake_emby_request_json):
            grouped, err = _emby_fetch_missing_episode_items_bulk(
                base_url="http://127.0.0.1:8096",
                api_key="emby-key",
                user_id="user-1",
                library_ids=["lib-1"],
            )

        self.assertEqual(err, "")
        self.assertEqual([call[2] for call in calls], [0, 3])
        self.assertEqual(calls[0][1], "lib-1")
        self.assertEqual(len(grouped.get("series-1") or []), 2)
        self.assertEqual(len(grouped.get("series-2") or []), 1)

    def test_episode_index_gap_combines_internal_gap_and_virtual_row(self):
        result = _extract_emby_missing_episode_numbers_from_index([
            {"Id": "e1", "ParentIndexNumber": 1, "IndexNumber": 1},
            {"Id": "e3", "ParentIndexNumber": 1, "IndexNumber": 3},
            {"Id": "m4", "ParentIndexNumber": 1, "IndexNumber": 4, "IsMissing": True,
             "PremiereDate": "2026-01-01T00:00:00Z"},
        ], only_aired=True)
        self.assertEqual(result, {1: [2, 4]})

    def test_episode_index_gap_excludes_season_zero_specials(self):
        result = _extract_emby_missing_episode_numbers_from_index([
            {"Id": "special", "ParentIndexNumber": 0, "IndexNumber": 190, "Name": "第5季先导片"},
            {"Id": "e1", "ParentIndexNumber": 5, "IndexNumber": 1},
            {"Id": "e2", "ParentIndexNumber": 5, "IndexNumber": 2},
        ], only_aired=True)
        self.assertEqual(result, {})

    def test_episode_index_gap_treats_e10_plus_as_absolute_numbering(self):
        result = _extract_emby_missing_episode_numbers_from_index([
            {"Id": "e10", "ParentIndexNumber": 1, "IndexNumber": 10},
            {"Id": "e12", "ParentIndexNumber": 1, "IndexNumber": 12},
        ], only_aired=True)
        self.assertEqual(result, {1: [11]})

    def test_episode_index_gap_ignores_isolated_high_episode_from_merged_path(self):
        result = _extract_emby_missing_episode_numbers_from_index([
            *[
                {"Id": f"e{number}", "ParentIndexNumber": 1, "IndexNumber": number}
                for number in range(1, 13)
            ],
            {"Id": "other-root-e197", "ParentIndexNumber": 1, "IndexNumber": 197},
        ], only_aired=True)
        self.assertEqual(result, {})

    def test_episode_index_gap_keeps_small_high_end_gap(self):
        result = _extract_emby_missing_episode_numbers_from_index([
            *[
                {"Id": f"e{number}", "ParentIndexNumber": 5, "IndexNumber": number}
                for number in range(1, 195)
            ],
            {"Id": "e203", "ParentIndexNumber": 5, "IndexNumber": 203},
        ], only_aired=True)
        self.assertEqual(result, {5: list(range(195, 203))})

    def test_episode_index_bulk_can_scope_library_without_missing_filter(self):
        calls = []

        def _fake_request(_base_url, _api_key, path, params=None, timeout=25):
            calls.append((path, dict(params or {})))
            return True, {"Items": [
                {"Id": "e1", "SeriesId": "series-1", "ParentIndexNumber": 1, "IndexNumber": 1},
            ], "TotalRecordCount": 1}, ""

        with patch("app.app._emby_request_json", side_effect=_fake_request):
            grouped, err = _emby_fetch_episode_index_bulk(
                "http://127.0.0.1:8096", "emby-key", "user-1", ["tv-lib"]
            )

        self.assertEqual(err, "")
        self.assertEqual(len(grouped.get("series-1") or []), 1)
        self.assertEqual(calls[0][1].get("ParentId"), "tv-lib")
        self.assertNotIn("IsMissing", calls[0][1])

    def test_gap_fill_uses_global_episode_index_after_selected_library_filters_series(self):
        config = self._build_base_config()
        config["drama_calendar"]["emby_gap_fill"]["enabled"] = False
        config["drama_calendar"]["emby_gap_fill"]["gap_fill_library_ids"] = "tv-lib"
        series_items = [{
            "Id": "merged-series",
            "Name": "问心",
            "ProductionYear": 2023,
            "RecursiveItemCount": 40,
        }]
        captured_library_ids = []

        def _fake_bulk(**kwargs):
            captured_library_ids.extend(kwargs.get("library_ids") or [])
            return {"merged-series": [
                {"Id": f"e{number}", "SeriesId": "merged-series", "ParentIndexNumber": 2, "IndexNumber": number}
                for number in list(range(1, 3)) + list(range(4, 6)) + list(range(7, 8)) + list(range(12, 14)) + list(range(19, 41))
            ]}, ""

        complete_items = [
            {"Id": f"all-e{number}", "SeriesId": "merged-series", "ParentIndexNumber": 2, "IndexNumber": number}
            for number in range(1, 41)
        ]

        with patch("app.app._get_self_service_runtime", return_value={"enabled": False}), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")) as fetch_series, \
             patch("app.app._emby_fetch_episode_index_bulk", side_effect=_fake_bulk), \
             patch("app.app._emby_fetch_episode_items", return_value=(complete_items, "")) as fetch_complete, \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"):
            result = _run_emby_gap_fill_once(config, trigger="manual_preview", preview_only=True)

        self.assertEqual(fetch_series.call_args.args[3], ["tv-lib"])
        self.assertEqual(captured_library_ids, [])
        fetch_complete.assert_called_once()
        self.assertEqual(result.get("summary", {}).get("missing"), 0)

    def test_emby_fetch_missing_episode_items_bulk_tries_root_items_when_user_items_empty(self):
        paths = []

        def _fake_emby_request_json(_base_url, _api_key, path, params=None, timeout=25):
            params = params or {}
            paths.append(path)
            if path.startswith("/Users/"):
                return True, {"Items": [], "TotalRecordCount": 0}, ""
            self.assertEqual(path, "/Items")
            self.assertEqual(params.get("UserId"), "user-1")
            return True, {
                "Items": [
                    {"Id": "m1", "SeriesId": "series-9", "IsMissing": True, "ParentIndexNumber": 1, "IndexNumber": 6},
                ],
                "TotalRecordCount": 1,
            }, ""

        with patch("app.app._emby_request_json", side_effect=_fake_emby_request_json):
            grouped, err = _emby_fetch_missing_episode_items_bulk(
                base_url="http://127.0.0.1:8096",
                api_key="emby-key",
                user_id="user-1",
                library_ids=[],
            )

        self.assertEqual(err, "")
        self.assertEqual(paths, ["/Users/user-1/Items", "/Items"])
        self.assertEqual(len(grouped.get("series-9") or []), 1)

    def test_emby_fetch_missing_episode_items_bulk_empty_result_is_valid(self):
        paths = []

        def _fake_emby_request_json(_base_url, _api_key, _path, params=None, timeout=25):
            paths.append(_path)
            return True, {"Items": [], "TotalRecordCount": 0}, ""

        with patch("app.app._emby_request_json", side_effect=_fake_emby_request_json):
            grouped, err = _emby_fetch_missing_episode_items_bulk(
                base_url="http://127.0.0.1:8096",
                api_key="emby-key",
                user_id="user-1",
                library_ids=[],
            )

        self.assertEqual(grouped, {})
        self.assertEqual(err, "")
        self.assertEqual(paths, ["/Users/user-1/Items", "/Items"])

    def test_emby_fetch_missing_episode_items_bulk_unmarked_rows_require_fallback(self):
        def _fake_emby_request_json(_base_url, _api_key, _path, params=None, timeout=25):
            return True, {
                "Items": [
                    {
                        "Id": "e1",
                        "SeriesId": "series-1",
                        "IsMissing": False,
                        "ParentIndexNumber": 1,
                        "IndexNumber": 1,
                    },
                ],
                "TotalRecordCount": 1,
            }, ""

        with patch("app.app._emby_request_json", side_effect=_fake_emby_request_json):
            grouped, err = _emby_fetch_missing_episode_items_bulk(
                base_url="http://127.0.0.1:8096",
                api_key="emby-key",
                user_id="user-1",
                library_ids=[],
            )

        self.assertEqual(grouped, {})
        self.assertIn("回退逐剧扫描", err)

    def test_run_emby_gap_fill_scheduler_submits_all_candidates(self):
        config = self._build_base_config(max_missing_requests=1)
        series_items = [{"Id": "series-1", "Name": "示例剧", "ProductionYear": 2026}]
        missing_items = [
            {"IsMissing": True, "ParentIndexNumber": 1, "IndexNumber": 2, "PremiereDate": "2026-01-01T00:00:00Z"},
            {"IsMissing": True, "ParentIndexNumber": 1, "IndexNumber": 3, "PremiereDate": "2026-01-02T00:00:00Z"},
            {"IsMissing": True, "ParentIndexNumber": 2, "IndexNumber": 1, "PremiereDate": "2026-01-03T00:00:00Z"},
        ]

        with patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_missing_episode_items", return_value=(missing_items, "")), \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._enqueue_message"), \
             patch("app.app._set_self_service_result"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _run_emby_gap_fill_once(config, trigger="scheduler")

        self.assertEqual(result.get("status"), "success")
        self.assertEqual(result.get("summary", {}).get("submitted"), 2)
        self.assertEqual(result.get("summary", {}).get("series_with_missing"), 1)
        self.assertEqual(result.get("summary", {}).get("missing_episodes"), 3)
        self.assertEqual(run_request.call_count, 2)
        submitted_seasons = [call.args[0].get("season") for call in run_request.call_args_list]
        self.assertEqual(submitted_seasons, ["S01", "S02"])
        first_payload = run_request.call_args_list[0].args[0]
        self.assertEqual(first_payload.get("query"), "示例剧 2026 电视剧")
        self.assertNotIn("pansou_query", first_payload)
        self.assertNotIn("S01", first_payload.get("query", ""))
        self.assertEqual(first_payload.get("missing_episode_numbers"), [2, 3])
        self.assertEqual(first_payload.get("missing_episode_label"), "E02-E03")
        self.assertFalse(bool(first_payload.get("advanced_mode")))
        self.assertTrue(bool(first_payload.get("allow_interactive_fallback")))

    def test_run_emby_gap_fill_uses_dedicated_library_scope(self):
        config = self._build_base_config()
        gap_cfg = config["drama_calendar"]["emby_gap_fill"]
        gap_cfg["library_ids"] = "global-lib"
        gap_cfg["gap_fill_library_ids"] = "tv-lib-1,tv-lib-2"

        with patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=([], "")) as fetch_series, \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"):
            _run_emby_gap_fill_once(config, trigger="manual_preview", preview_only=True)

        self.assertEqual(fetch_series.call_args.args[3], ["tv-lib-1", "tv-lib-2"])

    def test_list_gap_fill_saves_selected_library_scope_before_start(self):
        config = self._build_base_config()
        client = app_module.app.test_client()
        with client.session_transaction() as session:
            session["logged_in"] = True

        with patch("app.app.load_config", return_value=config), \
             patch("app.app.save_config") as save_config, \
             patch("app.app._ensure_emby_gap_fill_scheduler_started"), \
             patch("app.app._start_emby_gap_fill_background_task") as start_task:
            response = client.post(
                "/emby_manage",
                data={
                    "action": "update_emby_gap_fill_settings",
                    "gap_fill_submit_action": "list_emby_gap_fill",
                    "drama_emby_gap_fill_form_present": "1",
                    "drama_emby_gap_fill_library_scope_present": "1",
                    "drama_emby_gap_fill_library_id": ["tv-lib-1", "tv-lib-2"],
                    "drama_emby_resource_provider": "self_service",
                    "drama_emby_series_workers": "6",
                    "drama_emby_max_missing_requests": "3",
                    "drama_emby_moviepilot_max_torrent_size_gb": "80",
                    "drama_emby_request_cooldown_hours": "0",
                    "drama_emby_auto_sync_interval_minutes": "360",
                },
                follow_redirects=False,
            )

        self.assertEqual(response.status_code, 302)
        saved_config = save_config.call_args.args[0]
        saved_gap_cfg = saved_config["drama_calendar"]["emby_gap_fill"]
        self.assertEqual(saved_gap_cfg.get("gap_fill_library_ids"), "tv-lib-1,tv-lib-2")
        self.assertEqual(saved_gap_cfg.get("moviepilot_max_torrent_size_gb"), 80)
        start_task.assert_called_once_with(trigger="manual_preview", preview_only=True)

    def test_gap_fill_status_api_returns_live_progress(self):
        client = app_module.app.test_client()
        with client.session_transaction() as session:
            session["logged_in"] = True

        with patch("app.app.get_emby_gap_fill_scheduler_state", return_value={
            "running": True,
            "paused": False,
            "pause_requested": False,
            "last_status": "running",
            "last_message": "正在读取 Episode 索引",
            "last_summary": {
                "scanned": "120",
                "missing": "8",
                "series_with_missing": "6",
                "missing_episodes": "42",
                "pending": "8",
                "submitted": "0",
            },
            "last_missing_items": [{"series_id": "series-1"}],
        }):
            response = client.get("/api/emby/gap_fill/status")

        self.assertEqual(response.status_code, 200)
        payload = response.get_json()
        self.assertTrue(payload.get("running"))
        self.assertEqual(payload.get("summary", {}).get("scanned"), "120")
        self.assertEqual(payload.get("summary", {}).get("series_with_missing"), "6")
        self.assertEqual(payload.get("summary", {}).get("missing_episodes"), "42")
        self.assertEqual(payload.get("missing_item_count"), 1)

    def test_gap_fill_page_renders_polling_state_without_undefined_json(self):
        client = app_module.app.test_client()
        with client.session_transaction() as session:
            session["logged_in"] = True

        with patch("app.app._build_emby_manage_context", return_value={
            "active_tab": "gap_fill",
            "emby_cfg": {},
            "scheduler_state": {"running": True, "last_summary": {}},
            "emby_summary": {},
            "missing_items": [],
            "submitted_items": [],
            "gap_fill_library_ids": [],
            "gap_fill_libraries": [],
        }):
            response = client.get("/emby_manage?tab=gap_fill")

        self.assertEqual(response.status_code, 200)
        body = response.get_data(as_text=True)
        self.assertIn('id="embyManageBootData"', body)
        self.assertIn('"initialRunning": true', body)
        self.assertIn('/static/pages/emby_manage.js', body)
        self.assertNotIn("Object of type Undefined", body)

    def test_run_emby_gap_fill_large_scan_uses_bulk_missing_query(self):
        config = self._build_base_config(max_missing_requests=1, cooldown_hours=24)
        config["drama_calendar"]["emby_gap_fill"]["enabled"] = False
        series_items = [
            {"Id": f"series-{idx}", "Name": f"剧{idx}", "ProductionYear": 2026}
            for idx in range(1, 31)
        ]
        bulk_missing = {
            "series-2": [
                {"Id": "e1", "SeriesId": "series-2", "ParentIndexNumber": 1, "IndexNumber": 1},
                {"Id": "e2", "SeriesId": "series-2", "ParentIndexNumber": 1, "IndexNumber": 2},
                {"Id": "e4", "SeriesId": "series-2", "ParentIndexNumber": 1, "IndexNumber": 4},
            ],
        }

        with patch("app.app._get_self_service_runtime", return_value={"enabled": False}), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_episode_index_bulk", return_value=(bulk_missing, "")) as fetch_bulk, \
             patch("app.app._emby_fetch_episode_items") as fetch_episode_details, \
             patch("app.app._emby_fetch_missing_episode_items") as fetch_per_series, \
             patch("app.app._emby_fetch_season_items") as fetch_seasons, \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _run_emby_gap_fill_once(config, trigger="manual_preview", preview_only=True)

        self.assertEqual(result.get("status"), "success")
        self.assertEqual(result.get("summary", {}).get("missing"), 1)
        self.assertEqual(result.get("summary", {}).get("pending"), 1)
        self.assertEqual(result.get("missing_items", [])[0].get("title"), "剧2")
        fetch_bulk.assert_called_once()
        fetch_episode_details.assert_not_called()
        fetch_per_series.assert_not_called()
        fetch_seasons.assert_not_called()
        run_request.assert_not_called()

    def test_run_emby_gap_fill_merges_same_title_across_series_ids(self):
        config = self._build_base_config()
        config["drama_calendar"]["emby_gap_fill"]["enabled"] = False
        series_items = [
            {"Id": "split-a", "Name": "仙逆", "ProductionYear": 2023},
            {"Id": "split-b", "Name": "仙逆", "ProductionYear": 2023},
        ]
        episode_index = {
            "split-a": [
                {"Id": "e1", "SeriesId": "split-a", "ParentIndexNumber": 1, "IndexNumber": 1},
                {"Id": "e2", "SeriesId": "split-a", "ParentIndexNumber": 1, "IndexNumber": 2},
            ],
            "split-b": [
                {"Id": "e3", "SeriesId": "split-b", "ParentIndexNumber": 1, "IndexNumber": 3},
                {"Id": "e5", "SeriesId": "split-b", "ParentIndexNumber": 1, "IndexNumber": 5},
            ],
        }

        with patch("app.app._get_self_service_runtime", return_value={"enabled": False}), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_episode_index_bulk", return_value=(episode_index, "")), \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"):
            result = _run_emby_gap_fill_once(config, trigger="manual_preview", preview_only=True)

        self.assertEqual(result.get("summary", {}).get("scanned"), 2)
        self.assertEqual(result.get("summary", {}).get("series_with_missing"), 1)
        self.assertEqual(result.get("summary", {}).get("missing_episodes"), 1)
        self.assertEqual(result.get("missing_items", [])[0].get("missing_episode_numbers"), [4])

    def test_run_emby_gap_fill_large_scan_accepts_empty_bulk_result(self):
        config = self._build_base_config(max_missing_requests=1, cooldown_hours=24)
        config["drama_calendar"]["emby_gap_fill"]["enabled"] = False
        series_items = [
            {"Id": f"series-{idx}", "Name": f"剧{idx}", "ProductionYear": 2026}
            for idx in range(1, 31)
        ]

        with patch("app.app._get_self_service_runtime", return_value={"enabled": False}), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_episode_index_bulk", return_value=({}, "")) as fetch_bulk, \
             patch("app.app._emby_fetch_missing_episode_items") as fetch_per_series, \
             patch("app.app._emby_fetch_season_items") as fetch_seasons, \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _run_emby_gap_fill_once(config, trigger="manual_preview", preview_only=True)

        self.assertEqual(result.get("status"), "success")
        self.assertEqual(result.get("summary", {}).get("scanned"), 30)
        self.assertEqual(result.get("summary", {}).get("missing"), 0)
        fetch_bulk.assert_called_once()
        fetch_per_series.assert_not_called()
        fetch_seasons.assert_not_called()
        run_request.assert_not_called()

    def test_run_emby_gap_fill_large_scan_falls_back_when_bulk_missing_fails(self):
        config = self._build_base_config(max_missing_requests=1, cooldown_hours=24)
        config["drama_calendar"]["emby_gap_fill"]["enabled"] = False
        series_items = [
            {"Id": f"series-{idx}", "Name": f"剧{idx}", "ProductionYear": 2026}
            for idx in range(1, 31)
        ]

        def _fake_missing(_base_url, _api_key, _user_id, sid):
            if sid == "series-3":
                return [
                    {
                        "IsMissing": True,
                        "ParentIndexNumber": 1,
                        "IndexNumber": 2,
                        "PremiereDate": "2026-01-01T00:00:00Z",
                    },
                ], ""
            return [], ""

        with patch("app.app._get_self_service_runtime", return_value={"enabled": False}), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_episode_index_bulk", return_value=({}, "HTTP 500")) as fetch_bulk, \
             patch("app.app._emby_fetch_missing_episode_items", side_effect=_fake_missing) as fetch_per_series, \
             patch("app.app._emby_fetch_season_items") as fetch_seasons, \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _run_emby_gap_fill_once(config, trigger="manual_preview", preview_only=True)

        self.assertEqual(result.get("status"), "success")
        self.assertEqual(result.get("summary", {}).get("missing"), 1)
        self.assertEqual(result.get("summary", {}).get("pending"), 1)
        fetch_bulk.assert_called_once()
        self.assertEqual(fetch_per_series.call_count, 30)
        fetch_seasons.assert_not_called()
        run_request.assert_not_called()

    def test_run_emby_gap_fill_large_scan_falls_back_when_bulk_missing_empty(self):
        config = self._build_base_config(max_missing_requests=1, cooldown_hours=24)
        config["drama_calendar"]["emby_gap_fill"]["enabled"] = False
        series_items = [
            {"Id": f"series-{idx}", "Name": f"剧{idx}", "ProductionYear": 2026}
            for idx in range(1, 31)
        ]

        def _fake_missing(_base_url, _api_key, _user_id, sid):
            if sid == "series-5":
                return [
                    {
                        "IsMissing": True,
                        "ParentIndexNumber": 1,
                        "IndexNumber": 7,
                        "PremiereDate": "2026-01-01T00:00:00Z",
                    },
                ], ""
            return [], ""

        with patch("app.app._get_self_service_runtime", return_value={"enabled": False}), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_episode_index_bulk", return_value=({}, "Episode 索引失败")) as fetch_bulk, \
             patch("app.app._emby_fetch_missing_episode_items", side_effect=_fake_missing) as fetch_per_series, \
             patch("app.app._emby_fetch_season_items") as fetch_seasons, \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _run_emby_gap_fill_once(config, trigger="manual_preview", preview_only=True)

        self.assertEqual(result.get("status"), "success")
        self.assertEqual(result.get("summary", {}).get("missing"), 1)
        self.assertEqual(result.get("summary", {}).get("pending"), 1)
        fetch_bulk.assert_called_once()
        self.assertEqual(fetch_per_series.call_count, 30)
        fetch_seasons.assert_not_called()
        run_request.assert_not_called()

    def test_run_emby_gap_fill_manual_submits_all_candidates(self):
        config = self._build_base_config(max_missing_requests=1)
        series_items = [{"Id": "series-1", "Name": "示例剧", "ProductionYear": 2026}]
        missing_items = [
            {"IsMissing": True, "ParentIndexNumber": 1, "PremiereDate": "2026-01-01T00:00:00Z"},
            {"IsMissing": True, "ParentIndexNumber": 2, "PremiereDate": "2026-01-03T00:00:00Z"},
        ]

        with patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_missing_episode_items", return_value=(missing_items, "")), \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._enqueue_message"), \
             patch("app.app._set_self_service_result"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _run_emby_gap_fill_once(config, trigger="manual")

        self.assertEqual(result.get("status"), "success")
        self.assertEqual(result.get("summary", {}).get("submitted"), 2)
        self.assertEqual(run_request.call_count, 2)

    def test_run_emby_gap_fill_automatic_submission_uses_moviepilot(self):
        config = self._build_base_config(max_missing_requests=1)
        config["drama_calendar"]["emby_gap_fill"]["resource_provider"] = "moviepilot"
        config["drama_calendar"]["moviepilot_sync"] = {
            "enabled": True,
            "base_url": "http://moviepilot:3000",
            "api_token": "mp-token",
        }
        series_items = [{"Id": "series-1", "Name": "示例剧", "ProductionYear": 2026}]
        missing_items = [
            {
                "IsMissing": True,
                "ParentIndexNumber": 1,
                "IndexNumber": 4,
                "PremiereDate": "2026-01-01T00:00:00Z",
            },
            {
                "IsMissing": True,
                "ParentIndexNumber": 2,
                "IndexNumber": 7,
                "PremiereDate": "2026-01-01T00:00:00Z",
            },
        ]
        with patch("app.app._get_self_service_runtime", return_value={"enabled": False, "effective_targets": []}), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_missing_episode_items", return_value=(missing_items, "")), \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._enqueue_message"), \
             patch("app.app._moviepilot_search_and_download_missing_episodes", return_value={"ok": True, "downloaded": 1, "message": "已下载"}) as mp_download, \
             patch("app.app._run_self_service_request") as self_service:
            result = _run_emby_gap_fill_once(config, trigger="manual")

        self.assertEqual(result.get("status"), "success")
        self.assertEqual(result.get("summary", {}).get("submitted"), 1)
        self.assertEqual(result.get("summary", {}).get("pending"), 2)
        mp_download.assert_called_once()
        self.assertEqual(mp_download.call_args.kwargs["season"], 1)
        self.assertEqual(mp_download.call_args.kwargs["missing_episode_numbers"], [4])
        self_service.assert_not_called()

    def test_run_emby_gap_fill_apply_publishes_missing_list_during_running(self):
        config = self._build_base_config(max_missing_requests=1)
        series_items = [{"Id": "series-1", "Name": "示例剧", "ProductionYear": 2026}]
        missing_items = [
            {"IsMissing": True, "ParentIndexNumber": 1, "PremiereDate": "2026-01-01T00:00:00Z"},
            {"IsMissing": True, "ParentIndexNumber": 2, "PremiereDate": "2026-01-02T00:00:00Z"},
        ]

        with patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_missing_episode_items", return_value=(missing_items, "")), \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._enqueue_message"), \
             patch("app.app._set_self_service_result"), \
             patch("app.app._set_emby_gap_fill_scheduler_state") as set_state, \
             patch("app.app._run_self_service_request"):
            result = _run_emby_gap_fill_once(config, trigger="manual")

        self.assertEqual(result.get("status"), "success")
        list_publish_calls = [
            call.kwargs for call in set_state.call_args_list
            if isinstance(call.kwargs.get("last_missing_items"), list)
        ]
        self.assertTrue(list_publish_calls)
        latest_list = list_publish_calls[-1]["last_missing_items"]
        self.assertEqual(len(latest_list), 2)
        self.assertEqual(latest_list[0].get("season_label"), "S01")
        self.assertEqual(latest_list[1].get("season_label"), "S02")

    def test_run_emby_gap_fill_scheduler_falls_back_to_season_items_when_missing_episode_list_empty(self):
        config = self._build_base_config(max_missing_requests=1)
        series_items = [{"Id": "series-1", "Name": "示例剧", "ProductionYear": 2026}]
        now = datetime.datetime.now(datetime.timezone.utc)
        past = (now - datetime.timedelta(days=1)).isoformat().replace("+00:00", "Z")
        season_items = [
            {"IndexNumber": 1, "Name": "Season 1", "ChildCount": 12, "LocationType": "FileSystem", "IsMissing": False, "PremiereDate": past},
            {"IndexNumber": 2, "Name": "Season 2", "ChildCount": 0, "LocationType": "Virtual", "IsMissing": True, "PremiereDate": past},
            {"IndexNumber": 3, "Name": "Season 3", "ChildCount": 0, "LocationType": "Virtual", "IsMissing": True, "PremiereDate": past},
        ]

        with patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_missing_episode_items", return_value=([], "")), \
             patch("app.app._emby_fetch_season_items", return_value=(season_items, "")), \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._enqueue_message"), \
             patch("app.app._set_self_service_result"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _run_emby_gap_fill_once(config, trigger="scheduler")

        self.assertEqual(result.get("status"), "success")
        self.assertEqual(result.get("summary", {}).get("missing"), 2)
        self.assertEqual(result.get("summary", {}).get("submitted"), 2)
        submitted_seasons = [call.args[0].get("season") for call in run_request.call_args_list]
        self.assertEqual(submitted_seasons, ["S02", "S03"])

    def test_run_emby_gap_fill_strict_mode_skips_season_level_inference(self):
        config = self._build_base_config(max_missing_requests=1)
        config["drama_calendar"]["emby_gap_fill"]["strict_missing_markers_only"] = True
        series_items = [{"Id": "series-1", "Name": "示例剧", "ProductionYear": 2026}]
        season_items = [
            {"IndexNumber": 2, "Name": "Season 2", "ChildCount": 0, "LocationType": "Virtual", "IsMissing": True},
        ]

        with patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_missing_episode_items", return_value=([], "")), \
             patch("app.app._emby_fetch_season_items", return_value=(season_items, "")) as fetch_seasons, \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._enqueue_message"), \
             patch("app.app._set_self_service_result"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _run_emby_gap_fill_once(config, trigger="scheduler")

        self.assertEqual(result.get("status"), "warning")
        self.assertEqual(result.get("summary", {}).get("missing"), 0)
        self.assertEqual(result.get("summary", {}).get("submitted"), 0)
        fetch_seasons.assert_not_called()
        run_request.assert_not_called()
        # 索引不可用且什么都没扫到时，状态必须降级并写明原因（不再静默显示成功）
        self.assertIn("Episode 索引读取失败", str(result.get("message") or ""))

    def test_run_emby_gap_fill_strict_mode_skips_index_gap_inference(self):
        config = self._build_base_config(max_missing_requests=1)
        config["drama_calendar"]["emby_gap_fill"]["strict_missing_markers_only"] = True
        series_items = [{"Id": "series-1", "Name": "示例剧", "ProductionYear": 2026}]
        missing_items_without_markers = [
            {"Name": "第 1 集", "ParentIndexNumber": 1, "IndexNumber": 1, "PremiereDate": "2026-01-01T00:00:00Z", "IsMissing": None, "LocationType": None},
            {"Name": "第 3 集", "ParentIndexNumber": 1, "IndexNumber": 3, "PremiereDate": "2026-01-02T00:00:00Z", "IsMissing": None, "LocationType": None},
        ]

        with patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_missing_episode_items", return_value=(missing_items_without_markers, "")), \
             patch("app.app._emby_fetch_episode_items") as fetch_all_episodes, \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._enqueue_message"), \
             patch("app.app._set_self_service_result"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _run_emby_gap_fill_once(config, trigger="scheduler")

        self.assertEqual(result.get("status"), "warning")
        self.assertEqual(result.get("summary", {}).get("missing"), 0)
        self.assertEqual(result.get("summary", {}).get("submitted"), 0)
        fetch_all_episodes.assert_not_called()
        run_request.assert_not_called()
        self.assertIn("Episode 索引读取失败", str(result.get("message") or ""))

    def test_run_emby_gap_fill_scheduler_tmdb_conflict_skips_submit(self):
        config = self._build_base_config(max_missing_requests=1)
        config["drama_calendar"]["tmdb_api_key"] = "tmdb-key"
        series_items = [
            {
                "Id": "series-1",
                "Name": "示例剧",
                "ProductionYear": 2026,
                "ProviderIds": {"Tmdb": "12345"},
            }
        ]
        missing_items = [
            {"IsMissing": True, "ParentIndexNumber": 1, "IndexNumber": 2, "PremiereDate": "2026-01-01T00:00:00Z"},
        ]
        present_items = [
            {"ParentIndexNumber": 1, "IndexNumber": 1, "PremiereDate": "2026-01-01T00:00:00Z", "IsMissing": False, "LocationType": "FileSystem"},
            {"ParentIndexNumber": 1, "IndexNumber": 2, "PremiereDate": "2026-01-02T00:00:00Z", "IsMissing": False, "LocationType": "FileSystem"},
        ]
        season_detail = {
            "episodes": [
                {"episode_number": 1, "air_date": "2025-01-01"},
                {"episode_number": 2, "air_date": "2025-01-02"},
            ]
        }

        with patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_missing_episode_items", return_value=(missing_items, "")), \
             patch("app.app._emby_fetch_episode_items", return_value=(present_items, "")), \
             patch("app.app._tmdb_fetch_tv_detail", return_value={"number_of_seasons": 1}), \
             patch("app.app._tmdb_fetch_tv_season_detail", return_value=season_detail), \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._enqueue_message"), \
             patch("app.app._set_self_service_result"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _run_emby_gap_fill_once(config, trigger="scheduler")

        self.assertEqual(result.get("status"), "warning")
        self.assertEqual(result.get("summary", {}).get("missing"), 0)
        self.assertEqual(result.get("summary", {}).get("submitted"), 0)
        self.assertEqual(result.get("summary", {}).get("tmdb_checked_series"), 1)
        self.assertEqual(result.get("summary", {}).get("tmdb_conflicts"), 1)
        run_request.assert_not_called()

    def test_run_emby_gap_fill_scheduler_tmdb_confirmed_missing_submits(self):
        config = self._build_base_config(max_missing_requests=1)
        config["drama_calendar"]["tmdb_api_key"] = "tmdb-key"
        series_items = [
            {
                "Id": "series-1",
                "Name": "示例剧",
                "ProductionYear": 2026,
                "ProviderIds": {"Tmdb": "12345"},
            }
        ]
        missing_items = [
            {"IsMissing": True, "ParentIndexNumber": 1, "IndexNumber": 2, "PremiereDate": "2026-01-01T00:00:00Z"},
        ]
        present_items = [
            {"ParentIndexNumber": 1, "IndexNumber": 1, "PremiereDate": "2026-01-01T00:00:00Z", "IsMissing": False, "LocationType": "FileSystem"},
        ]
        season_detail = {
            "episodes": [
                {"episode_number": 1, "air_date": "2025-01-01"},
                {"episode_number": 2, "air_date": "2025-01-02"},
            ]
        }

        with patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_missing_episode_items", return_value=(missing_items, "")), \
             patch("app.app._emby_fetch_episode_items", return_value=(present_items, "")), \
             patch("app.app._tmdb_fetch_tv_detail", return_value={"number_of_seasons": 1}), \
             patch("app.app._tmdb_fetch_tv_season_detail", return_value=season_detail), \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._enqueue_message"), \
             patch("app.app._set_self_service_result"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _run_emby_gap_fill_once(config, trigger="scheduler")

        self.assertEqual(result.get("status"), "success")
        self.assertEqual(result.get("summary", {}).get("missing"), 1)
        self.assertEqual(result.get("summary", {}).get("submitted"), 1)
        self.assertEqual(result.get("summary", {}).get("tmdb_checked_series"), 1)
        self.assertEqual(result.get("summary", {}).get("tmdb_conflicts"), 0)
        run_request.assert_called_once()

    def test_run_emby_gap_fill_scheduler_tmdb_only_aired_caps_unreleased_missing_count(self):
        config = self._build_base_config(max_missing_requests=1)
        config["drama_calendar"]["tmdb_api_key"] = "tmdb-key"
        series_items = [
            {
                "Id": "series-1",
                "Name": "示例剧",
                "ProductionYear": 2026,
                "ProviderIds": {"Tmdb": "12345"},
            }
        ]
        # Emby may return placeholder missing entries without reliable premiere dates,
        # including unaired episodes.
        missing_items = [
            {"IsMissing": True, "ParentIndexNumber": 1, "IndexNumber": 10},
            {"IsMissing": True, "ParentIndexNumber": 1, "IndexNumber": 11},
            {"IsMissing": True, "ParentIndexNumber": 1, "IndexNumber": 12},
            {"IsMissing": True, "ParentIndexNumber": 1, "IndexNumber": 13},
        ]
        present_items = [
            {"ParentIndexNumber": 1, "IndexNumber": ep, "PremiereDate": "2025-01-01T00:00:00Z", "IsMissing": False, "LocationType": "FileSystem"}
            for ep in range(1, 10)
        ]
        season_detail = {
            "episodes": [
                {"episode_number": ep, "air_date": "2025-01-01"} for ep in range(1, 11)
            ] + [
                {"episode_number": ep, "air_date": "2099-01-01"} for ep in range(11, 14)
            ]
        }

        with patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_missing_episode_items", return_value=(missing_items, "")), \
             patch("app.app._emby_fetch_episode_items", return_value=(present_items, "")), \
             patch("app.app._tmdb_fetch_tv_detail", return_value={"number_of_seasons": 1}), \
             patch("app.app._tmdb_fetch_tv_season_detail", return_value=season_detail), \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._enqueue_message"), \
             patch("app.app._set_self_service_result"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _run_emby_gap_fill_once(config, trigger="scheduler")

        self.assertEqual(result.get("status"), "success")
        self.assertEqual(result.get("summary", {}).get("missing"), 1)
        self.assertEqual(result.get("summary", {}).get("submitted"), 1)
        missing_items_out = result.get("missing_items") or []
        self.assertEqual(len(missing_items_out), 1)
        self.assertEqual(int(missing_items_out[0].get("missing_episodes") or 0), 1)
        self.assertEqual(missing_items_out[0].get("missing_episode_numbers"), [10])
        self.assertEqual(missing_items_out[0].get("missing_episode_label"), "E10")
        submitted_payload = run_request.call_args[0][0]
        self.assertEqual(int(submitted_payload.get("missing_episodes") or 0), 1)
        self.assertEqual(submitted_payload.get("missing_episode_numbers"), [10])
        self.assertEqual(submitted_payload.get("missing_episode_label"), "E10")

    def test_run_emby_gap_fill_scheduler_tmdb_present_compare_uses_unfiltered_episode_list(self):
        config = self._build_base_config(max_missing_requests=1)
        config["drama_calendar"]["tmdb_api_key"] = "tmdb-key"
        series_items = [
            {
                "Id": "series-1",
                "Name": "示例剧",
                "ProductionYear": 2026,
                "ProviderIds": {"Tmdb": "12345"},
            }
        ]
        missing_items = [
            {"IsMissing": True, "ParentIndexNumber": 1, "IndexNumber": 2, "PremiereDate": "2026-01-01T00:00:00Z"},
        ]
        season_detail = {
            "episodes": [
                {"episode_number": 1, "air_date": "2025-01-01"},
                {"episode_number": 2, "air_date": "2025-01-02"},
            ]
        }
        present_calls = []

        def _fake_fetch_episode_items(base_url, api_key, user_id, series_id, *, is_missing=None):
            present_calls.append(is_missing)
            items = [
                {"ParentIndexNumber": 1, "IndexNumber": 1, "PremiereDate": "2026-01-01T00:00:00Z", "IsMissing": False, "LocationType": "FileSystem"},
            ]
            return items, ""

        with patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_missing_episode_items", return_value=(missing_items, "")), \
             patch("app.app._emby_fetch_episode_items", side_effect=_fake_fetch_episode_items), \
             patch("app.app._tmdb_fetch_tv_detail", return_value={"number_of_seasons": 1}), \
             patch("app.app._tmdb_fetch_tv_season_detail", return_value=season_detail), \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._enqueue_message"), \
             patch("app.app._set_self_service_result"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _run_emby_gap_fill_once(config, trigger="scheduler")

        self.assertEqual(result.get("status"), "success")
        self.assertIn(None, present_calls)
        run_request.assert_called_once()

    def test_run_emby_gap_fill_scheduler_skips_tmdb_full_scan_without_emby_candidates(self):
        config = self._build_base_config(max_missing_requests=1)
        config["drama_calendar"]["tmdb_api_key"] = "tmdb-key"
        series_items = [
            {
                "Id": "series-1",
                "Name": "投行风云",
                "ProductionYear": 2026,
                "ProviderIds": {"Tmdb": "12345"},
            }
        ]
        missing_items = []
        season_items = [
            {"IndexNumber": 1, "Name": "Season 1", "ChildCount": 8, "LocationType": "FileSystem", "IsMissing": False},
        ]

        with patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_missing_episode_items", return_value=(missing_items, "")), \
             patch("app.app._emby_fetch_season_items", return_value=(season_items, "")), \
             patch("app.app._emby_fetch_episode_items") as fetch_episode_items, \
             patch("app.app._tmdb_fetch_tv_detail") as fetch_tv_detail, \
             patch("app.app._tmdb_fetch_tv_season_detail") as fetch_tv_season_detail, \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._enqueue_message"), \
             patch("app.app._set_self_service_result"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _run_emby_gap_fill_once(config, trigger="scheduler")

        self.assertEqual(result.get("status"), "warning")
        self.assertEqual(result.get("summary", {}).get("missing"), 0)
        self.assertEqual(result.get("summary", {}).get("submitted"), 0)
        self.assertEqual(result.get("summary", {}).get("tmdb_checked_series"), 0)
        fetch_episode_items.assert_not_called()
        fetch_tv_detail.assert_not_called()
        fetch_tv_season_detail.assert_not_called()
        run_request.assert_not_called()
        self.assertIn("Episode 索引读取失败", str(result.get("message") or ""))

    def test_run_emby_gap_fill_scheduler_skips_ignored_season(self):
        config = self._build_base_config(max_missing_requests=2)
        config["drama_calendar"]["emby_gap_fill"]["ignore_list"] = "series-1:S01"
        series_items = [{"Id": "series-1", "Name": "示例剧", "ProductionYear": 2026}]
        missing_items = [
            {"IsMissing": True, "ParentIndexNumber": 1, "PremiereDate": "2026-01-01T00:00:00Z"},
            {"IsMissing": True, "ParentIndexNumber": 2, "PremiereDate": "2026-01-02T00:00:00Z"},
        ]

        with patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_missing_episode_items", return_value=(missing_items, "")), \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._enqueue_message"), \
             patch("app.app._set_self_service_result"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _run_emby_gap_fill_once(config, trigger="scheduler")

        self.assertEqual(result.get("status"), "success")
        self.assertEqual(result.get("summary", {}).get("ignored"), 1)
        self.assertEqual(result.get("summary", {}).get("submitted"), 1)
        self.assertEqual(run_request.call_count, 1)
        payload = run_request.call_args[0][0]
        self.assertEqual(payload.get("season"), "S02")

    def test_run_emby_gap_fill_scheduler_skips_ignored_series(self):
        config = self._build_base_config(max_missing_requests=2)
        config["drama_calendar"]["emby_gap_fill"]["ignore_list"] = "示例剧"
        series_items = [{"Id": "series-1", "Name": "示例剧", "ProductionYear": 2026}]
        missing_items = [
            {"IsMissing": True, "ParentIndexNumber": 1, "PremiereDate": "2026-01-01T00:00:00Z"},
        ]

        with patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_missing_episode_items", return_value=(missing_items, "")), \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._enqueue_message"), \
             patch("app.app._set_self_service_result"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _run_emby_gap_fill_once(config, trigger="scheduler")

        self.assertEqual(result.get("status"), "success")
        self.assertEqual(result.get("summary", {}).get("missing"), 0)
        self.assertEqual(result.get("summary", {}).get("submitted"), 0)
        run_request.assert_not_called()

    def test_run_emby_gap_fill_respects_cooldown(self):
        config = self._build_base_config(max_missing_requests=2, cooldown_hours=24)
        series_items = [{"Id": "series-1", "Name": "示例剧", "ProductionYear": 2026}]
        missing_items = [
            {"IsMissing": True, "ParentIndexNumber": 1, "PremiereDate": "2026-01-01T00:00:00Z"},
        ]
        state = {
            "requested": {
                "series-1:S01": 99_000,
            },
            "last_run": {},
        }

        with patch("app.app.time.time", return_value=100_000), \
             patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_missing_episode_items", return_value=(missing_items, "")), \
             patch("app.app._load_emby_gap_fill_state_data", return_value=state), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._enqueue_message"), \
             patch("app.app._set_self_service_result"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _run_emby_gap_fill_once(config, trigger="scheduler")

        self.assertEqual(result.get("status"), "success")
        self.assertEqual(result.get("summary", {}).get("submitted"), 0)
        self.assertEqual(result.get("summary", {}).get("cooldown_skipped"), 1)
        run_request.assert_not_called()

    def test_run_emby_gap_fill_cooldown_zero_submits_recent_same_season(self):
        config = self._build_base_config(max_missing_requests=2, cooldown_hours=0)
        series_items = [{"Id": "series-1", "Name": "示例剧", "ProductionYear": 2026}]
        missing_items = [
            {"IsMissing": True, "ParentIndexNumber": 1, "PremiereDate": "2026-01-01T00:00:00Z"},
        ]
        state = {
            "requested": {
                "series-1:S01": 99_900,
            },
            "last_run": {},
        }

        with patch("app.app.time.time", return_value=100_000), \
             patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_missing_episode_items", return_value=(missing_items, "")), \
             patch("app.app._load_emby_gap_fill_state_data", return_value=state), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._enqueue_message"), \
             patch("app.app._set_self_service_result"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _run_emby_gap_fill_once(config, trigger="scheduler")

        self.assertEqual(result.get("status"), "success")
        self.assertEqual(result.get("summary", {}).get("submitted"), 1)
        self.assertEqual(result.get("summary", {}).get("cooldown_skipped"), 0)
        run_request.assert_called_once()

    def test_run_emby_gap_fill_preview_lists_missing_without_submit(self):
        config = self._build_base_config(max_missing_requests=1, cooldown_hours=24)
        config["drama_calendar"]["emby_gap_fill"]["enabled"] = False
        series_items = [{"Id": "series-1", "Name": "示例剧", "ProductionYear": 2026}]
        missing_items = [
            {"IsMissing": True, "ParentIndexNumber": 1, "PremiereDate": "2026-01-01T00:00:00Z"},
            {"IsMissing": True, "ParentIndexNumber": 2, "PremiereDate": "2026-01-02T00:00:00Z"},
        ]
        state = {
            "requested": {
                "series-1:S02": 99_000,
            },
            "last_run": {},
        }

        with patch("app.app.time.time", return_value=100_000), \
             patch("app.app._get_self_service_runtime", return_value={"enabled": False}), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_missing_episode_items", return_value=(missing_items, "")), \
             patch("app.app._load_emby_gap_fill_state_data", return_value=state), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _run_emby_gap_fill_once(config, trigger="manual_preview", preview_only=True)

        self.assertEqual(result.get("status"), "success")
        self.assertEqual(result.get("summary", {}).get("missing"), 2)
        self.assertEqual(result.get("summary", {}).get("submitted"), 0)
        self.assertEqual(result.get("summary", {}).get("pending"), 1)
        self.assertEqual(result.get("summary", {}).get("cooldown_skipped"), 1)
        run_request.assert_not_called()

        missing_list = result.get("missing_items", [])
        self.assertEqual(len(missing_list), 2)
        season_map = {item.get("season_label"): item for item in missing_list}
        self.assertIn("S01", season_map)
        self.assertIn("S02", season_map)
        self.assertFalse(bool(season_map["S01"].get("cooldown_active")))
        self.assertTrue(bool(season_map["S02"].get("cooldown_active")))

    def test_run_emby_gap_fill_preview_fallbacks_to_index_gap_when_missing_marker_unavailable(self):
        config = self._build_base_config(max_missing_requests=1, cooldown_hours=24)
        config["drama_calendar"]["emby_gap_fill"]["enabled"] = False
        series_items = [{"Id": "series-1", "Name": "示例剧", "ProductionYear": 2026}]
        missing_items_without_markers = [
            {
                "Name": "第 1 集",
                "ParentIndexNumber": 1,
                "IndexNumber": 1,
                "PremiereDate": "2026-01-01T00:00:00Z",
                "IsMissing": None,
                "LocationType": None,
            },
            {
                "Name": "第 3 集",
                "ParentIndexNumber": 1,
                "IndexNumber": 3,
                "PremiereDate": "2026-01-02T00:00:00Z",
                "IsMissing": None,
                "LocationType": None,
            },
        ]

        with patch("app.app._get_self_service_runtime", return_value={"enabled": False}), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_missing_episode_items", return_value=(missing_items_without_markers, "")), \
             patch("app.app._emby_fetch_episode_items", return_value=(missing_items_without_markers, "")), \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _run_emby_gap_fill_once(config, trigger="manual_preview", preview_only=True)

        self.assertEqual(result.get("status"), "warning")
        self.assertEqual(result.get("summary", {}).get("missing"), 1)
        self.assertEqual(result.get("summary", {}).get("pending"), 1)
        self.assertEqual(result.get("summary", {}).get("inferred_missing"), 1)
        self.assertTrue(bool(result.get("missing_filter_ignored")))
        self.assertIn("按集号断档推断", result.get("message", ""))
        missing_list = result.get("missing_items", [])
        self.assertEqual(missing_list[0].get("missing_episode_numbers"), [2])
        self.assertEqual(missing_list[0].get("missing_episode_label"), "E02")
        run_request.assert_not_called()

    def test_run_emby_gap_fill_preview_filter_probe_is_per_series(self):
        config = self._build_base_config(max_missing_requests=1, cooldown_hours=24)
        config["drama_calendar"]["emby_gap_fill"]["enabled"] = False
        series_items = [
            {"Id": "series-1", "Name": "第一部剧", "ProductionYear": 2026},
            {"Id": "series-2", "Name": "第二部剧", "ProductionYear": 2026},
        ]
        missing_no_marker_full = [
            {
                "Id": "s1e1",
                "Name": "第 1 集",
                "ParentIndexNumber": 1,
                "IndexNumber": 1,
                "PremiereDate": "2026-01-01T00:00:00Z",
                "IsMissing": None,
                "LocationType": None,
            },
            {
                "Id": "s1e2",
                "Name": "第 2 集",
                "ParentIndexNumber": 1,
                "IndexNumber": 2,
                "PremiereDate": "2026-01-02T00:00:00Z",
                "IsMissing": None,
                "LocationType": None,
            },
        ]
        missing_no_marker_gap = [
            {
                "Id": "s2e1",
                "Name": "第 1 集",
                "ParentIndexNumber": 1,
                "IndexNumber": 1,
                "PremiereDate": "2026-01-01T00:00:00Z",
                "IsMissing": None,
                "LocationType": None,
            },
            {
                "Id": "s2e3",
                "Name": "第 3 集",
                "ParentIndexNumber": 1,
                "IndexNumber": 3,
                "PremiereDate": "2026-01-02T00:00:00Z",
                "IsMissing": None,
                "LocationType": None,
            },
        ]
        present_partial = [dict(missing_no_marker_full[0])]

        def _fake_missing(_base_url, _api_key, _user_id, sid):
            if sid == "series-1":
                return missing_no_marker_full, ""
            return missing_no_marker_gap, ""

        def _fake_fetch_episode(*args, **kwargs):
            sid = str(kwargs.get("series_id") or "")
            if not sid and len(args) >= 4:
                sid = str(args[3] or "")
            is_missing = kwargs.get("is_missing", None)
            if is_missing is False and sid == "series-1":
                return present_partial, ""
            if is_missing is False and sid == "series-2":
                return missing_no_marker_gap, ""
            if sid == "series-1":
                return missing_no_marker_full, ""
            return missing_no_marker_gap, ""

        with patch("app.app._get_self_service_runtime", return_value={"enabled": False}), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_missing_episode_items", side_effect=_fake_missing), \
             patch("app.app._emby_fetch_episode_items", side_effect=_fake_fetch_episode), \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _run_emby_gap_fill_once(config, trigger="manual_preview", preview_only=True)

        self.assertEqual(result.get("status"), "warning")
        self.assertEqual(result.get("summary", {}).get("missing"), 1)
        self.assertEqual(result.get("summary", {}).get("pending"), 1)
        self.assertEqual(result.get("summary", {}).get("inferred_missing"), 1)
        self.assertTrue(bool(result.get("missing_filter_ignored")))
        self.assertEqual(int(result.get("missing_filter_ignored_series") or 0), 1)
        self.assertIn("按集号断档推断", result.get("message", ""))
        missing_list = result.get("missing_items", [])
        self.assertEqual(len(missing_list), 1)
        self.assertEqual(missing_list[0].get("title"), "第二部剧")
        run_request.assert_not_called()

    def test_run_emby_gap_fill_preview_still_runs_when_lock_busy(self):
        config = self._build_base_config(max_missing_requests=1, cooldown_hours=24)
        config["drama_calendar"]["emby_gap_fill"]["enabled"] = False
        series_items = [{"Id": "series-1", "Name": "示例剧", "ProductionYear": 2026}]
        missing_items = [
            {"IsMissing": True, "ParentIndexNumber": 1, "PremiereDate": "2026-01-01T00:00:00Z"},
        ]
        lock = threading.Lock()
        self.assertTrue(lock.acquire(blocking=False))

        with patch("app.app._EMBY_GAP_FILL_RUN_LOCK", lock), \
             patch("app.app._get_self_service_runtime", return_value={"enabled": False}), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_missing_episode_items", return_value=(missing_items, "")), \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data") as save_state, \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _run_emby_gap_fill_once(config, trigger="manual_preview", preview_only=True)

        lock.release()
        self.assertEqual(result.get("status"), "success")
        self.assertEqual(result.get("summary", {}).get("missing"), 1)
        run_request.assert_not_called()
        save_state.assert_not_called()

    def test_submit_emby_gap_item_success(self):
        config = self._build_base_config(max_missing_requests=1, cooldown_hours=24)
        with patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data") as save_state, \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._set_self_service_result"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _submit_emby_gap_item(
                config,
                series_id="series-1",
                title="示例剧",
                season=1,
                missing_episodes=2,
                missing_episode_numbers=[2, 4],
                year="2026",
            )

        self.assertTrue(bool(result.get("ok")))
        self.assertEqual(result.get("status"), "success")
        submitted_item = result.get("submitted_item") if isinstance(result.get("submitted_item"), dict) else {}
        self.assertEqual(submitted_item.get("series_id"), "series-1")
        self.assertEqual(submitted_item.get("season"), 1)
        run_request.assert_called_once()
        payload = run_request.call_args.args[0]
        self.assertEqual(payload.get("query"), "示例剧 2026 电视剧")
        self.assertNotIn("pansou_query", payload)
        self.assertEqual(payload.get("season"), "S01")
        self.assertEqual(payload.get("missing_episode_numbers"), [2, 4])
        self.assertEqual(payload.get("missing_episode_label"), "E02、E04")
        self.assertFalse(bool(payload.get("advanced_mode")))
        self.assertTrue(bool(payload.get("allow_interactive_fallback")))
        self.assertNotIn("S01", payload.get("query", ""))
        save_state.assert_called_once()

    def test_prune_emby_gap_missing_items_filters_submitted(self):
        missing_items = [
            {"series_id": "series-1", "season": 1, "season_label": "S01", "title": "示例剧 A"},
            {"series_id": "series-2", "season": 2, "season_label": "S02", "title": "示例剧 B"},
        ]
        submitted_items = [
            {"series_id": "series-1", "season": 1, "season_label": "S01", "title": "示例剧 A"},
        ]

        pruned, removed = _prune_emby_gap_missing_items(missing_items, submitted_items)
        self.assertEqual(removed, 1)
        self.assertEqual(len(pruned), 1)
        self.assertEqual(pruned[0].get("series_id"), "series-2")

    def test_update_emby_gap_fill_state_from_result_prunes_submitted_missing_items(self):
        result = {
            "status": "success",
            "message": "done",
            "summary": {"scanned": 2, "missing": 2, "submitted": 1, "pending": 1},
            "missing_items": [
                {"series_id": "series-1", "season": 1, "season_label": "S01", "title": "示例剧 A"},
                {"series_id": "series-2", "season": 1, "season_label": "S01", "title": "示例剧 B"},
            ],
            "submitted_items": [
                {"series_id": "series-1", "season": 1, "season_label": "S01", "title": "示例剧 A"},
            ],
        }
        with patch("app.app.get_emby_gap_fill_scheduler_state", return_value={"schedule_mode": "interval", "next_run_at": "未启用", "enabled": True}), \
             patch("app.app._set_emby_gap_fill_scheduler_state") as set_state:
            _update_emby_gap_fill_state_from_result(result)

        kwargs = set_state.call_args.kwargs
        last_missing_items = kwargs.get("last_missing_items") if isinstance(kwargs.get("last_missing_items"), list) else []
        self.assertEqual(len(last_missing_items), 1)
        self.assertEqual(last_missing_items[0].get("series_id"), "series-2")

    def test_update_emby_gap_fill_state_from_result_keeps_previous_list_on_suspicious_empty_scan(self):
        previous_missing_items = [
            {"series_id": "series-1", "season": 1, "season_label": "S01", "title": "示例剧 A"},
        ]
        result = {
            "status": "success",
            "message": "done",
            "summary": {
                "scanned": 488,
                "missing": 0,
                "submitted": 0,
                "pending": 0,
                "ignored": 0,
                "inferred_missing": 0,
                "series_with_missing": 0,
                "cooldown_skipped": 0,
                "api_errors": 0,
                "submit_errors": 0,
                "tmdb_checked_series": 0,
                "tmdb_conflicts": 0,
            },
            "missing_items": [],
            "submitted_items": [],
            "strict_missing_markers_only": False,
            "tmdb_validation_enabled": True,
        }
        with patch(
            "app.app.get_emby_gap_fill_scheduler_state",
            return_value={
                "schedule_mode": "interval",
                "next_run_at": "未启用",
                "enabled": True,
                "last_missing_items": previous_missing_items,
            },
        ), patch("app.app._set_emby_gap_fill_scheduler_state") as set_state, patch("app.app._append_emby_gap_fill_log"):
            status, message = _update_emby_gap_fill_state_from_result(result)

        kwargs = set_state.call_args.kwargs
        last_missing_items = kwargs.get("last_missing_items") if isinstance(kwargs.get("last_missing_items"), list) else []
        self.assertEqual(len(last_missing_items), 1)
        self.assertEqual(last_missing_items[0].get("series_id"), "series-1")
        self.assertEqual(status, "warning")
        self.assertEqual(kwargs.get("last_status"), "warning")
        self.assertIn("已保留上次缺失列表", message)
        self.assertIn("已保留上次缺失列表", str(kwargs.get("last_message") or ""))

    def test_submit_emby_gap_item_respects_cooldown(self):
        config = self._build_base_config(max_missing_requests=1, cooldown_hours=24)
        state = {"requested": {"series-1:S01": 99_500}, "last_run": {}}
        with patch("app.app.time.time", return_value=100_000), \
             patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
             patch("app.app._load_emby_gap_fill_state_data", return_value=state), \
             patch("app.app._save_emby_gap_fill_state_data") as save_state, \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._set_self_service_result"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _submit_emby_gap_item(
                config,
                series_id="series-1",
                title="示例剧",
                season=1,
                missing_episodes=2,
                year="2026",
            )

        self.assertFalse(bool(result.get("ok")))
        self.assertEqual(result.get("status"), "warning")
        self.assertIn("冷却中", result.get("message", ""))
        run_request.assert_not_called()
        save_state.assert_not_called()

    def test_submit_emby_gap_item_respects_ignore_list(self):
        config = self._build_base_config(max_missing_requests=1, cooldown_hours=24)
        config["drama_calendar"]["emby_gap_fill"]["ignore_list"] = "series-1:S01"
        with patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data") as save_state, \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._set_self_service_result"), \
             patch("app.app._run_self_service_request") as run_request:
            result = _submit_emby_gap_item(
                config,
                series_id="series-1",
                title="示例剧",
                season=1,
                missing_episodes=2,
                year="2026",
            )

        self.assertFalse(bool(result.get("ok")))
        self.assertEqual(result.get("status"), "warning")
        self.assertIn("忽略名单", result.get("message", ""))
        run_request.assert_not_called()
        save_state.assert_not_called()

    def test_episode_index_bulk_requests_media_sources(self):
        calls = []

        def _fake_request(_base_url, _api_key, path, params=None, timeout=25):
            calls.append((path, dict(params or {})))
            return True, {"Items": [
                {"Id": "e1", "SeriesId": "series-1", "ParentIndexNumber": 1, "IndexNumber": 1},
            ], "TotalRecordCount": 1}, ""

        with patch("app.app._emby_request_json", side_effect=_fake_request):
            grouped, err = _emby_fetch_episode_index_bulk(
                "http://127.0.0.1:8096", "emby-key", "user-1", []
            )

        self.assertEqual(err, "")
        self.assertEqual(len(grouped.get("series-1") or []), 1)
        fields = str(calls[0][1].get("Fields") or "")
        self.assertIn("MediaSources", fields.split(","))

    def test_gap_fill_preview_detects_other_disk_tail_episodes_via_media_sources(self):
        config = self._build_base_config(max_missing_requests=1, cooldown_hours=24)
        config["drama_calendar"]["emby_gap_fill"]["path_prefixes"] = "/CloudNAS/115open/"
        config["drama_calendar"]["emby_gap_fill"]["tmdb_validate"] = False
        config["drama_calendar"]["emby_gap_fill"]["whole_season_detect"] = False
        series_items = [{"Id": "series-12", "Name": "12 12 12", "ProductionYear": 2026}]
        bulk_index = {
            "series-12": [
                {
                    "Id": f"ep-{n}", "SeriesId": "series-12", "ParentIndexNumber": 1, "IndexNumber": n,
                    "PremiereDate": "2026-01-01T00:00:00Z",
                    "Path": f"/media/电视剧/欧美剧/12 12 12/S01E{n:02d}.strm",
                    "MediaSources": [{"Path": f"/CloudNAS/115open/电视剧/欧美剧/12 12 12/S01E{n:02d}.mkv"}],
                }
                for n in (1, 2)
            ] + [
                {
                    "Id": f"ep-{n}", "SeriesId": "series-12", "ParentIndexNumber": 1, "IndexNumber": n,
                    "PremiereDate": "2026-01-01T00:00:00Z",
                    "Path": f"/media/光鸭/电视剧/欧美剧/12 12 12/S01E{n:02d}.strm",
                    "MediaSources": [{"Path": f"/CloudNAS/光鸭云盘/电视剧/欧美剧/12 12 12/S01E{n:02d}.mkv"}],
                }
                for n in (3, 4, 5, 6, 7)
            ]
        }

        with patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_episode_index_bulk", return_value=(bulk_index, "")), \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._append_emby_gap_fill_log"):
            result = _run_emby_gap_fill_once(config, trigger="manual_preview", preview_only=True)

        self.assertEqual(result.get("status"), "success")
        missing = result.get("missing_items") or []
        self.assertEqual(len(missing), 1)
        self.assertEqual(missing[0]["season"], 1)
        self.assertEqual(missing[0]["missing_episode_numbers"], [3, 4, 5, 6, 7])

    def test_gap_fill_preview_merged_same_name_series_no_false_positive(self):
        config = self._build_base_config(max_missing_requests=1, cooldown_hours=24)
        config["drama_calendar"]["emby_gap_fill"]["path_prefixes"] = "/CloudNAS/115open/"
        config["drama_calendar"]["emby_gap_fill"]["tmdb_validate"] = False
        config["drama_calendar"]["emby_gap_fill"]["whole_season_detect"] = False
        series_items = [
            {"Id": "s-gy", "Name": "独一无二的浪漫", "ProductionYear": 2026},
            {"Id": "s-115", "Name": "独一无二的浪漫", "ProductionYear": 2026},
        ]
        bulk_index = {
            "s-gy": [
                {
                    "Id": f"gy-{n}", "SeriesId": "s-gy", "ParentIndexNumber": 1, "IndexNumber": n,
                    "IsMissing": False, "LocationType": "FileSystem",
                    "PremiereDate": "2026-01-01T00:00:00Z",
                    "Path": f"/media/光鸭/电视剧/韩剧/独一无二的浪漫/S01E{n:02d}.strm",
                    "MediaSources": [{"Path": f"/CloudNAS/光鸭云盘/电视剧/韩剧/独一无二的浪漫/S01E{n:02d}.mkv"}],
                }
                for n in range(1, 11)
            ],
            "s-115": [
                {
                    "Id": f"115-{n}", "SeriesId": "s-115", "ParentIndexNumber": 1, "IndexNumber": n,
                    "IsMissing": False, "LocationType": "FileSystem",
                    "PremiereDate": "2026-01-01T00:00:00Z",
                    "Path": f"/media/电视剧/韩剧/独一无二的浪漫/S01E{n:02d}.strm",
                    "MediaSources": [{"Path": f"/CloudNAS/115open/电视剧/韩剧/独一无二的浪漫/S01E{n:02d}.mkv"}],
                }
                for n in range(1, 11)
            ],
        }

        with patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_episode_index_bulk", return_value=(bulk_index, "")), \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._append_emby_gap_fill_log"):
            result = _run_emby_gap_fill_once(config, trigger="manual_preview", preview_only=True)

        self.assertEqual(result.get("status"), "success")
        self.assertEqual(result.get("missing_items") or [], [])
        self.assertEqual(result.get("summary", {}).get("missing_episodes"), 0)

    def test_episode_index_bulk_parallel_pagination_and_error_propagation(self):
        pages = {
            0: (True, {"Items": [
                {"Id": "e1", "SeriesId": "s1", "ParentIndexNumber": 1, "IndexNumber": 1},
                {"Id": "e2", "SeriesId": "s1", "ParentIndexNumber": 1, "IndexNumber": 2},
            ], "TotalRecordCount": 5}, ""),
            2: (True, {"Items": [
                {"Id": "e2", "SeriesId": "s1", "ParentIndexNumber": 1, "IndexNumber": 2},
                {"Id": "e3", "SeriesId": "s1", "ParentIndexNumber": 1, "IndexNumber": 3},
                {"Id": "e4", "SeriesId": "s1", "ParentIndexNumber": 1, "IndexNumber": 4},
            ], "TotalRecordCount": 5}, ""),
            4: (True, {"Items": [
                {"Id": "e5", "SeriesId": "s1", "ParentIndexNumber": 1, "IndexNumber": 5},
            ], "TotalRecordCount": 5}, ""),
        }

        def _fake_ok(_base_url, _api_key, _path, params=None, timeout=25):
            return pages[int((params or {}).get("StartIndex") or 0)]

        with patch("app.app._emby_request_json", side_effect=_fake_ok):
            grouped, err = _emby_fetch_episode_index_bulk(
                "http://127.0.0.1:8096", "emby-key", "user-1", []
            )
        self.assertEqual(err, "")
        self.assertEqual([x["Id"] for x in grouped.get("s1") or []], ["e1", "e2", "e3", "e4", "e5"])

        def _fake_fail(_base_url, _api_key, _path, params=None, timeout=25):
            offset = int((params or {}).get("StartIndex") or 0)
            if offset == 2:
                return False, None, "HTTP 502"
            return pages[offset]

        with patch("app.app._emby_request_json", side_effect=_fake_fail):
            grouped_err, err_msg = _emby_fetch_episode_index_bulk(
                "http://127.0.0.1:8096", "emby-key", "user-1", []
            )
        self.assertEqual(grouped_err, {})
        self.assertIn("HTTP 502", err_msg)

    def test_tmdb_tv_detail_disk_cache_persists_across_reload(self):
        import os
        import tempfile
        import app.app as app_mod

        orig_cache = dict(app_mod._TMDB_TV_DETAIL_CACHE)
        orig_file = app_mod._TMDB_TV_DETAIL_CACHE_FILE
        orig_loaded = app_mod._TMDB_TV_DETAIL_CACHE_LOADED
        orig_dirty = app_mod._TMDB_TV_DETAIL_CACHE_DIRTY
        orig_last_save = app_mod._TMDB_TV_DETAIL_CACHE_LAST_SAVE
        with tempfile.TemporaryDirectory() as tmpdir:
            cache_path = os.path.join(tmpdir, "tmdb_tv_detail_cache.json")
            try:
                app_mod._TMDB_TV_DETAIL_CACHE.clear()
                app_mod._TMDB_TV_DETAIL_CACHE_FILE = cache_path
                app_mod._TMDB_TV_DETAIL_CACHE_LOADED = False
                app_mod._TMDB_TV_DETAIL_CACHE_DIRTY = False
                app_mod._TMDB_TV_DETAIL_CACHE_LAST_SAVE = 0.0

                def _fake_get(url, params=None, timeout=20, proxy_scope=None):
                    if "/season/" in url:
                        return type("R", (), {
                            "status_code": 200,
                            "json": lambda self: {
                                "id": 999,
                                "season_number": 1,
                                "air_date": "2025-01-01",
                                "episodes": [{"episode_number": 1, "air_date": "2025-01-01"}],
                            },
                        })()
                    return type("R", (), {
                        "status_code": 200,
                        "json": lambda self: {
                            "id": 999,
                            "name": "缓存测试剧",
                            "number_of_seasons": 1,
                            "seasons": [{"season_number": 1, "air_date": "2025-01-01", "episode_count": 1}],
                        },
                    })()

                with patch("app.app._requests_get", side_effect=_fake_get) as req_get:
                    tv = app_mod._tmdb_fetch_tv_detail("k", "999", language="zh-CN")
                    season = app_mod._tmdb_fetch_tv_season_detail("k", "999", 1, language="zh-CN")
                    self.assertEqual(tv["id"], 999)
                    self.assertEqual(season["season_number"], 1)
                    self.assertEqual(req_get.call_count, 2)

                app_mod._save_tmdb_tv_detail_disk_cache(force=True)
                self.assertTrue(os.path.exists(cache_path))

                # 模拟进程重启：清空内存缓存并重置 loaded 标记
                app_mod._TMDB_TV_DETAIL_CACHE.clear()
                app_mod._TMDB_TV_DETAIL_CACHE_LOADED = False

                with patch("app.app._requests_get", side_effect=AssertionError("should hit disk cache")):
                    tv2 = app_mod._tmdb_fetch_tv_detail("k", "999", language="zh-CN")
                    season2 = app_mod._tmdb_fetch_tv_season_detail("k", "999", 1, language="zh-CN")
                    self.assertEqual(tv2["name"], "缓存测试剧")
                    self.assertEqual(len(season2["episodes"]), 1)
            finally:
                app_mod._TMDB_TV_DETAIL_CACHE.clear()
                app_mod._TMDB_TV_DETAIL_CACHE.update(orig_cache)
                app_mod._TMDB_TV_DETAIL_CACHE_FILE = orig_file
                app_mod._TMDB_TV_DETAIL_CACHE_LOADED = orig_loaded
                app_mod._TMDB_TV_DETAIL_CACHE_DIRTY = orig_dirty
                app_mod._TMDB_TV_DETAIL_CACHE_LAST_SAVE = orig_last_save

    def test_gap_fill_bulk_tmdb_validation_reuses_index_and_prefetches_seasons(self):
        import app.app as app_mod

        config = self._build_base_config(max_missing_requests=1, cooldown_hours=24)
        config["drama_calendar"]["tmdb_api_key"] = "tmdb-key"
        config["drama_calendar"]["emby_gap_fill"]["tmdb_validate"] = True
        config["drama_calendar"]["emby_gap_fill"]["whole_season_detect"] = True
        config["drama_calendar"]["emby_gap_fill"]["path_prefixes"] = "/CloudNAS/115open/"
        series_items = [{
            "Id": "s-bulk",
            "Name": "批量校验剧",
            "ProductionYear": 2025,
            "ProviderIds": {"Tmdb": "77777"},
        }]
        bulk_index = {
            "s-bulk": [
                {
                    "Id": "ep-1", "SeriesId": "s-bulk", "ParentIndexNumber": 1, "IndexNumber": 1,
                    "IsMissing": False, "LocationType": "FileSystem",
                    "PremiereDate": "2025-01-01T00:00:00Z",
                    "Path": "/media/电视剧/国产剧/批量校验剧/S01E01.strm",
                    "MediaSources": [{"Path": "/CloudNAS/115open/电视剧/国产剧/批量校验剧/S01E01.mkv"}],
                },
                {
                    "Id": "ep-2", "SeriesId": "s-bulk", "ParentIndexNumber": 1, "IndexNumber": 2,
                    "IsMissing": False, "LocationType": "FileSystem",
                    "PremiereDate": "2025-01-02T00:00:00Z",
                    "Path": "/media/光鸭/电视剧/国产剧/批量校验剧/S01E02.strm",
                    "MediaSources": [{"Path": "/CloudNAS/光鸭云盘/电视剧/国产剧/批量校验剧/S01E02.mkv"}],
                },
            ]
        }
        tv_detail = {
            "id": 77777,
            "number_of_seasons": 2,
            "seasons": [
                {"season_number": 1, "air_date": "2025-01-01", "episode_count": 2},
                {"season_number": 2, "air_date": "2025-06-01", "episode_count": 1},
            ],
        }
        season_details = {
            1: {"id": 1, "season_number": 1, "episodes": [
                {"episode_number": 1, "air_date": "2025-01-01"},
                {"episode_number": 2, "air_date": "2025-01-02"},
            ]},
            2: {"id": 2, "season_number": 2, "episodes": [
                {"episode_number": 1, "air_date": "2025-06-01"},
            ]},
        }
        orig_cache = dict(app_mod._TMDB_TV_DETAIL_CACHE)
        try:
            app_mod._TMDB_TV_DETAIL_CACHE.clear()

            def _fake_tv(api_key, tv_id, language="zh-CN"):
                app_mod._cache_set(
                    app_mod._TMDB_TV_DETAIL_CACHE, app_mod._TMDB_TV_DETAIL_CACHE_LOCK,
                    ("tv", str(tv_id), language), tv_detail, max_items=8192,
                )
                return tv_detail

            season_calls = []

            def _fake_requests_get(url, params=None, timeout=20, proxy_scope=None):
                if "/season/" in url:
                    sn = int(url.rstrip("/").rsplit("/", 1)[-1])
                    season_calls.append(sn)
                    payload = season_details[sn]
                else:
                    payload = tv_detail
                return type("R", (), {"status_code": 200, "json": lambda self, p=payload: p})()

            with patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
                 patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
                 patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
                 patch("app.app._emby_fetch_episode_index_bulk", return_value=(bulk_index, "")), \
                 patch("app.app._emby_fetch_episode_items", side_effect=AssertionError("should reuse bulk index")), \
                 patch("app.app._requests_get", side_effect=_fake_requests_get), \
                 patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
                 patch("app.app._append_emby_gap_fill_log"):
                result = _run_emby_gap_fill_once(config, trigger="scheduler", preview_only=False)

            self.assertEqual(result.get("status"), "success")
            # S01 缺 E02（光鸭独有）+ S02 整季缺 E01
            by_season = {m["season"]: m["missing_episode_numbers"] for m in result.get("missing_items") or []}
            self.assertEqual(by_season, {1: [2], 2: [1]})
            # 两季均在预热阶段各发 1 次网络请求，汇总循环命中缓存不再重复请求
            self.assertEqual(sorted(season_calls), [1, 2])
        finally:
            app_mod._TMDB_TV_DETAIL_CACHE.clear()
            app_mod._TMDB_TV_DETAIL_CACHE.update(orig_cache)

    def test_proxy_helpers_pooled_session_disables_cookies_and_respects_patch(self):
        from app import proxy_helpers

        sess1 = proxy_helpers._get_pooled_http_session()
        sess2 = proxy_helpers._get_pooled_http_session()
        self.assertIs(sess1, sess2)
        policy = sess1.cookies._policy
        self.assertFalse(policy.set_ok(None, None))
        self.assertFalse(policy.return_ok(None, None))

        sentinel = object()
        with patch.object(proxy_helpers.requests, "request", return_value=sentinel) as patched_req:
            out = proxy_helpers.requests_request("GET", "https://example.invalid")
        self.assertIs(out, sentinel)
        patched_req.assert_called_once()

    def test_gap_fill_skips_pure_other_disk_series_when_path_prefixes_set(self):
        import app.app as app_mod

        config = self._build_base_config(max_missing_requests=1, cooldown_hours=24)
        config["drama_calendar"]["tmdb_api_key"] = "tmdb-key"
        config["drama_calendar"]["emby_gap_fill"]["path_prefixes"] = "/CloudNAS/115open/"
        config["drama_calendar"]["emby_gap_fill"]["tmdb_validate"] = True
        config["drama_calendar"]["emby_gap_fill"]["whole_season_detect"] = True
        series_items = [
            {"Id": "s-other", "Name": "Prisionera", "ProductionYear": 2004, "ProviderIds": {"Tmdb": "11111"}},
            {"Id": "s-115", "Name": "12 12 12", "ProductionYear": 2026, "ProviderIds": {"Tmdb": "22222"}},
        ]
        bulk_index = {
            "s-other": [
                {
                    "Id": f"o-{n}", "SeriesId": "s-other", "ParentIndexNumber": 1, "IndexNumber": n,
                    "IsMissing": False, "LocationType": "FileSystem",
                    "PremiereDate": "2004-01-01T00:00:00Z",
                    "Path": f"/media/光鸭/电视剧/欧美剧/Prisionera/S01E{n:02d}.strm",
                    "MediaSources": [{"Path": f"/CloudNAS/光鸭云盘/电视剧/欧美剧/Prisionera/S01E{n:02d}.mkv"}],
                }
                for n in range(1, 6)
            ],
            "s-115": [
                {
                    "Id": f"a-{n}", "SeriesId": "s-115", "ParentIndexNumber": 1, "IndexNumber": n,
                    "IsMissing": False, "LocationType": "FileSystem",
                    "PremiereDate": "2026-01-01T00:00:00Z",
                    "Path": f"/media/电视剧/欧美剧/12 12 12/S01E{n:02d}.strm",
                    "MediaSources": [{"Path": f"/CloudNAS/115open/电视剧/欧美剧/12 12 12/S01E{n:02d}.mkv"}],
                }
                for n in (1, 2)
            ] + [
                {
                    "Id": f"b-{n}", "SeriesId": "s-115", "ParentIndexNumber": 1, "IndexNumber": n,
                    "IsMissing": False, "LocationType": "FileSystem",
                    "PremiereDate": "2026-01-01T00:00:00Z",
                    "Path": f"/media/光鸭/电视剧/欧美剧/12 12 12/S01E{n:02d}.strm",
                    "MediaSources": [{"Path": f"/CloudNAS/光鸭云盘/电视剧/欧美剧/12 12 12/S01E{n:02d}.mkv"}],
                }
                for n in (3, 4, 5)
            ],
        }
        orig_cache = dict(app_mod._TMDB_TV_DETAIL_CACHE)
        try:
            app_mod._TMDB_TV_DETAIL_CACHE.clear()
            tmdb_tv_ids = []

            def _fake_tv(api_key, tv_id, language="zh-CN"):
                tmdb_tv_ids.append(str(tv_id))
                return {"id": int(tv_id), "number_of_seasons": 1,
                        "seasons": [{"season_number": 1, "air_date": "2026-01-01", "episode_count": 5}]}

            season_detail = {"id": 1, "season_number": 1, "episodes": [
                {"episode_number": n, "air_date": "2026-01-01"} for n in range(1, 6)
            ]}
            with patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
                 patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
                 patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
                 patch("app.app._emby_fetch_episode_index_bulk", return_value=(bulk_index, "")), \
                 patch("app.app._tmdb_fetch_tv_detail", side_effect=_fake_tv), \
                 patch("app.app._tmdb_fetch_tv_season_detail", return_value=season_detail), \
                 patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
                 patch("app.app._append_emby_gap_fill_log"):
                result = _run_emby_gap_fill_once(config, trigger="scheduler", preview_only=True)

            self.assertEqual(result.get("status"), "success")
            self.assertEqual(result.get("summary", {}).get("scanned"), 1)
            self.assertNotIn("11111", tmdb_tv_ids)
            missing = result.get("missing_items") or []
            self.assertEqual(len(missing), 1)
            self.assertEqual(missing[0]["title"], "12 12 12")
            self.assertEqual(missing[0]["missing_episode_numbers"], [3, 4, 5])
        finally:
            app_mod._TMDB_TV_DETAIL_CACHE.clear()
            app_mod._TMDB_TV_DETAIL_CACHE.update(orig_cache)

    def test_gap_fill_logical_merge_separates_different_tmdb_remakes(self):
        config = self._build_base_config(max_missing_requests=1, cooldown_hours=24)
        config["drama_calendar"]["emby_gap_fill"]["path_prefixes"] = "/CloudNAS/115open/"
        config["drama_calendar"]["emby_gap_fill"]["tmdb_validate"] = False
        config["drama_calendar"]["emby_gap_fill"]["whole_season_detect"] = False
        series_items = [
            {"Id": "s-1981", "Name": "大侠霍元甲", "ProductionYear": 1981, "ProviderIds": {"Tmdb": "1001"}},
            {"Id": "s-2020", "Name": "大侠霍元甲", "ProductionYear": 2020, "ProviderIds": {"Tmdb": "2002"}},
        ]
        bulk_index = {
            "s-1981": [
                {
                    "Id": f"old-{n}", "SeriesId": "s-1981", "ParentIndexNumber": 1, "IndexNumber": n,
                    "IsMissing": False, "LocationType": "FileSystem",
                    "PremiereDate": "1981-01-01T00:00:00Z",
                    "Path": f"/media/电视剧/港台剧/大侠霍元甲 (1981)/S01E{n:02d}.strm",
                    "MediaSources": [{"Path": f"/CloudNAS/115open/电视剧/港台剧/大侠霍元甲 (1981)/S01E{n:02d}.mkv"}],
                }
                for n in (1, 2)
            ],
            "s-2020": [
                {
                    "Id": f"new-{n}", "SeriesId": "s-2020", "ParentIndexNumber": 1, "IndexNumber": n,
                    "IsMissing": False, "LocationType": "FileSystem",
                    "PremiereDate": "2020-01-01T00:00:00Z",
                    "Path": f"/media/光鸭/电视剧/国产剧/大侠霍元甲 (2020)/S01E{n:02d}.strm",
                    "MediaSources": [{"Path": f"/CloudNAS/光鸭云盘/电视剧/国产剧/大侠霍元甲 (2020)/S01E{n:02d}.mkv"}],
                }
                for n in range(1, 6)
            ],
        }
        with patch("app.app._get_self_service_runtime", return_value=self._runtime()), \
             patch("app.app._emby_resolve_user_id", return_value=("user-1", "")), \
             patch("app.app._emby_fetch_series_items", return_value=(series_items, "")), \
             patch("app.app._emby_fetch_episode_index_bulk", return_value=(bulk_index, "")), \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._append_emby_gap_fill_log"):
            result = _run_emby_gap_fill_once(config, trigger="manual_preview", preview_only=True)

        self.assertEqual(result.get("summary", {}).get("scanned"), 1)
        self.assertEqual(result.get("missing_items") or [], [])
        self.assertEqual(result.get("summary", {}).get("missing_episodes"), 0)


if __name__ == "__main__":
    unittest.main()
