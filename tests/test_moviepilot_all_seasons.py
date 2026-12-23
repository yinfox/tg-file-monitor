import unittest
from unittest.mock import Mock, patch

import requests

from scripts import update_drama_calendar_env as sync


def response(data, status=200):
    return Mock(status_code=status, json=Mock(return_value=data))


class AllSeasonsSyncTests(unittest.TestCase):
    def setUp(self):
        self.identity = {"tmdbid": 283297, "name": "斯特林角", "year": "2026"}
        self.seasons = [{"season_number": 1, "episode_count": 8}]
        self.series = []
        self.episodes = {}
        self.subscriptions = []
        self.kwargs = dict(enabled=True, base_url="http://mp", api_token="mp-secret",
                           tmdb_api_key="tmdb-secret", all_seasons=True,
                           emby_base_url="http://emby", emby_api_key="emby-secret",
                           emby_user_id="a" * 32, emby_library_ids="55,153")
        self.error_url = ""

    def get(self, url, **kwargs):
        if self.error_url and self.error_url in url:
            raise requests.Timeout("credential-bearing URL must not be logged")
        if url.endswith("/subscribe/list"):
            return response(self.subscriptions)
        if url.endswith("/subscribe/history/电视剧"):
            return response(getattr(self, "history", []))
        if url.endswith("/subscribe/history/电影"):
            return response(getattr(self, "movie_history", []))
        if "api.themoviedb.org" in url:
            return response({"id": 283297, "seasons": self.seasons, "status": "Returning Series"})
        if "/Users/" in url or url.endswith("/Items"):
            return response({"Items": self.series, "TotalRecordCount": len(self.series)})
        if "/Shows/" in url:
            items = self.episodes[url.split("/")[-2]]
            return response({"Items": items, "TotalRecordCount": len(items)})
        self.fail(url)

    def library(self, numbers, season=1, series_id="series", tmdbid="283297", path=None):
        if not any(item["Id"] == series_id for item in self.series):
            self.series.append({"Id": series_id, "Name": "斯特林角", "Type": "Series",
                                "Status": "Continuing", "ProviderIds": {"Tmdb": tmdbid}})
        self.episodes.setdefault(series_id, []).extend(
            {"Id": f"{series_id}-{season}-{n}", "ParentIndexNumber": season, "IndexNumber": n,
             **({"Path": path.format(n=n, season=season)} if path else {})}
            for n in numbers
        )

    def seed_unrelated_series(self, series_id="unrelated", tmdbid="1"):
        """An empty Emby inventory now blocks creation, so tests that model
        subscription/history behaviour need at least one unrelated library row."""
        self.series.append({"Id": series_id, "Name": "无关剧集", "Type": "Series",
                            "Status": "Continuing", "ProviderIds": {"Tmdb": tmdbid}})

    def run_sync(self, **kwargs):
        options = {**self.kwargs, **kwargs}
        with (
            patch.object(sync, "_resolve_tmdb_tv_identity_for_sync", return_value=(self.identity, "ok")),
            patch.object(sync.requests, "get", side_effect=self.get) as get,
            patch.object(sync.requests, "post", return_value=response({"success": True})) as post,
        ):
            result = sync._sync_moviepilot_subscriptions(["斯特林角"], **options)
        return result, post, get

    def test_all_formal_seasons_have_explicit_season_numbers(self):
        self.seed_unrelated_series()
        self.seasons = [{"season_number": n, "episode_count": 8} for n in (0, 1, 2, 3)]
        self.seasons.append({"season_number": 4, "episode_count": 0})
        result, post, _ = self.run_sync()
        self.assertEqual([c.kwargs["json"]["season"] for c in post.call_args_list], [1, 2, 3])
        self.assertEqual(result["added"], 3)
        self.assertEqual(result["deferred"], 1)

    def test_complete_s01_does_not_hide_missing_s02(self):
        self.seasons += [{"season_number": 2, "episode_count": 10}]
        self.library(range(1, 9))
        result, post, _ = self.run_sync()
        self.assertEqual(result["library_complete"], 1)
        self.assertEqual(post.call_args.kwargs["json"]["season"], 2)
        self.assertEqual(post.call_count, 1)

    def test_sterling_point_eight_of_eight_continuing_is_complete(self):
        self.library(range(1, 9))
        result, post, _ = self.run_sync()
        self.assertEqual(result["library_complete"], 1)
        post.assert_not_called()

    def test_trailing_missing_episode_without_missing_marker_is_not_complete(self):
        self.library(range(1, 8))
        result, post, _ = self.run_sync()
        self.assertEqual(result["added"], 1)
        self.assertEqual(result["decisions"][0]["in_library"], 7)
        post.assert_called_once()

    def test_first_episode_absent_is_not_complete(self):
        self.library(range(2, 9))
        result, post, _ = self.run_sync()
        self.assertEqual(result["added"], 1)
        post.assert_called_once()

    def test_cang_yuan_tu_87_items_through_96_still_has_nine_gaps(self):
        missing = {8, 31, 37, 45, 50, 54, 56, 57, 58}
        self.seasons = [{"season_number": 1, "episode_count": 101}]
        self.library(n for n in range(1, 97) if n not in missing)
        result, post, _ = self.run_sync()
        self.assertEqual(result["decisions"][0]["in_library"], 87)
        self.assertEqual(result["decisions"][0]["total"], 101)
        post.assert_called_once()

    def test_two_seasons_are_never_counted_together(self):
        self.seasons += [{"season_number": 2, "episode_count": 8}]
        self.library(range(1, 5), season=1)
        self.library(range(5, 9), season=2)
        result, post, _ = self.run_sync()
        self.assertEqual(result["library_complete"], 0)
        self.assertEqual(post.call_count, 2)

    def test_duplicate_versions_union_episode_numbers(self):
        self.library(range(1, 9))
        self.library(range(1, 9), series_id="duplicate")
        result, post, _ = self.run_sync()
        self.assertEqual(result["decisions"][0]["in_library"], 8)
        post.assert_not_called()

    def test_virtual_episode_does_not_qualify_as_in_library(self):
        self.library(range(1, 9))
        self.episodes["series"][-1]["LocationType"] = "Virtual"
        result, post, _ = self.run_sync()
        self.assertEqual(result["decisions"][0]["in_library"], 7)
        post.assert_called_once()

    def test_special_episode_zero_does_not_block_regular_season(self):
        self.library(range(1, 9))
        self.episodes["series"].append({"Id": "series-special", "ParentIndexNumber": 1, "IndexNumber": 0})
        result, post, _ = self.run_sync()
        self.assertEqual(result["library_complete"], 1)
        post.assert_not_called()

    def test_double_episode_file_expands_index_end(self):
        self.library(range(1, 8))
        self.episodes["series"][-1]["IndexNumberEnd"] = 8
        result, post, _ = self.run_sync()
        self.assertEqual(result["library_complete"], 1)
        post.assert_not_called()

    def test_existing_wash_season_is_not_recreated_and_other_season_is_added(self):
        self.seed_unrelated_series()
        self.subscriptions = [{"type": "电视剧", "tmdbid": 283297, "season": 1, "best_version": 1, "state": "R"}]
        self.seasons += [{"season_number": 2, "episode_count": 10}]
        result, post, _ = self.run_sync()
        self.assertEqual(result["existing"], 1)
        self.assertEqual(post.call_args.kwargs["json"]["season"], 2)
        self.assertNotIn("best_version", post.call_args.kwargs["json"])

    def test_existing_complete_non_wash_season_is_removed(self):
        self.library(range(1, 9))
        self.subscriptions = [{"id": 42, "type": "电视剧", "tmdbid": 283297,
                               "season": 1, "best_version": 0, "state": "R"}]
        with patch.object(sync, "_resolve_tmdb_tv_identity_for_sync", return_value=(self.identity, "ok")), \
             patch.object(sync.requests, "get", side_effect=self.get), \
             patch.object(sync.requests, "post", return_value=response({"success": True})) as post, \
             patch.object(sync.requests, "delete", return_value=response({"success": True})) as delete:
            result = sync._sync_moviepilot_subscriptions(["斯特林角"], **self.kwargs)
        self.assertEqual(result["deleted"], 1)
        self.assertEqual(delete.call_args.args[0], "http://mp/api/v1/subscribe/42")
        post.assert_not_called()

    def test_completed_history_does_not_recreate_removed_subscription(self):
        self.seed_unrelated_series()
        self.history = [{"type": "电视剧", "tmdbid": 283297, "season": 1}]
        result, post, _ = self.run_sync()
        self.assertEqual(result["history_complete"], 1)
        post.assert_not_called()

    def test_v3_media_identity_history_does_not_recreate_removed_subscription(self):
        self.seed_unrelated_series()
        self.history = [{"type": "电视剧", "media_source": "themoviedb",
                         "media_id": "283297", "season": 1}]
        result, post, _ = self.run_sync()
        self.assertEqual(result["history_complete"], 1)
        post.assert_not_called()

    def test_v3_media_identity_active_subscription_is_existing(self):
        self.seed_unrelated_series()
        self.subscriptions = [{"type": "电视剧", "media_source": "themoviedb",
                               "media_id": "283297", "season": 1,
                               "best_version": 1, "state": "R"}]
        result, post, _ = self.run_sync()
        self.assertEqual(result["existing"], 1)
        post.assert_not_called()

    def test_metadata_failure_does_not_fall_back_to_s01(self):
        self.error_url = "api.themoviedb.org"
        result, post, _ = self.run_sync()
        self.assertEqual(result["failed"], 1)
        self.assertNotIn("secret", str(result))
        post.assert_not_called()

    def test_emby_partial_read_failure_blocks_creation(self):
        self.library(range(1, 8))
        self.error_url = "/Shows/"
        result, post, _ = self.run_sync()
        self.assertEqual(result["failed"], 1)
        post.assert_not_called()

    def test_missing_emby_credentials_blocks_creation(self):
        result, post, _ = self.run_sync(emby_api_key="")
        self.assertTrue(result["skipped"])
        post.assert_not_called()

    def test_configured_library_ids_are_used_without_unscoped_query(self):
        _, _, get = self.run_sync(emby_library_ids="55,153,")
        parents = [c.kwargs["params"].get("ParentId") for c in get.call_args_list if "/Users/" in c.args[0]]
        self.assertEqual(parents, ["55", "153"])

    def test_conflicting_tmdb_response_does_not_create_wrong_title(self):
        self.library(range(1, 9), tmdbid="123")
        result, post, _ = self.run_sync()
        self.assertEqual(result["failed"], 1)
        post.assert_not_called()

    def test_read_only_preview_never_posts(self):
        self.seed_unrelated_series()
        result, post, _ = self.run_sync(dry_run=True)
        self.assertEqual(result["planned"], 1)
        self.assertEqual(result["added"], 0)
        post.assert_not_called()

    def test_movie_request_never_has_season(self):
        self.seed_unrelated_series()
        self.identity = None
        with (
            patch.object(sync, "_resolve_tmdb_movie_identity_for_sync", return_value=({"tmdbid": 123, "name": "电影", "year": "2023"}, "ok")),
            patch.object(sync, "_resolve_tmdb_tv_identity_for_sync", return_value=(None, "tmdb_no_match")),
            patch.object(sync.requests, "get", side_effect=self.get),
            patch.object(sync.requests, "post", return_value=response({"success": True})) as post,
        ):
            result = sync._sync_moviepilot_subscriptions(["电影"], **self.kwargs)
        self.assertEqual(result["added"], 1)
        self.assertNotIn("season", post.call_args.kwargs["json"])

    def test_no_seasons_defers_instead_of_defaulting_to_first(self):
        self.seasons = []
        result, post, _ = self.run_sync()
        self.assertEqual(result["failed"], 1)
        post.assert_not_called()

    def test_empty_emby_inventory_blocks_creation(self):
        result, post, _ = self.run_sync()
        self.assertTrue(result["skipped"])
        self.assertIn("Emby", result["message"])
        post.assert_not_called()

    def test_duplicate_same_name_library_rows_do_not_recreate_subscription(self):
        # Emby 里存在两条同名条目且 TMDB ID 各不相同，无法唯一确定身份。
        # 此时按“库里没有”处理会在每轮核对里重建同一个订阅。
        self.library(range(1, 9), series_id="dup-a", tmdbid="999")
        self.library(range(1, 9), series_id="dup-b", tmdbid="888")
        result, post, _ = self.run_sync()
        self.assertEqual(result["failed"], 1)
        self.assertIn("同名", result["failures"][0])
        post.assert_not_called()

    def test_history_read_failure_defers_instead_of_recreating(self):
        # 订阅历史不可读时，已完成的季可能被误解为“未订阅”。宁可暂缓，不可重建。
        self.library(range(1, 8))
        self.error_url = "/subscribe/history"
        result, post, _ = self.run_sync()
        self.assertTrue(result["history_error"])
        self.assertEqual(result["history_unavailable"], 1)
        self.assertEqual(result["deferred"], 1)
        post.assert_not_called()

    def test_history_entries_without_identity_defer_instead_of_recreating(self):
        # 历史读到了条目，但条目里没有 tmdbid/media_id（字段结构不兼容），
        # 同样不能当成“没有已完成订阅”，否则每轮核对都会重建。
        self.library(range(1, 8))
        self.history = [{"type": "电视剧", "name": "斯特林角"}]
        result, post, _ = self.run_sync()
        self.assertEqual(result["history_items"], 1)
        self.assertEqual(result["history_keyed"], 0)
        self.assertEqual(result["history_unavailable"], 1)
        self.assertEqual(result["deferred"], 1)
        post.assert_not_called()

    def test_path_prefixes_ignore_episodes_on_other_disks(self):
        """警之光案例：光鸭盘 .strm 把 S04 凑成 6/6，但白名单只认 115 路径时必须判缺。"""
        self.library(range(1, 9), path="/media/光鸭/电视剧/斯特林角/S01E{n}.strm")
        result, post, _ = self.run_sync(emby_path_prefixes="/media/电视剧,/media/电影")
        self.assertEqual(result["library_complete"], 0)
        self.assertEqual(result["added"], 1)
        self.assertEqual(result["decisions"][0]["in_library"], 0)
        self.assertEqual(result["path_prefix_filtered"], 8)
        post.assert_called_once()

    def test_path_prefixes_keep_matching_episodes(self):
        self.library(range(1, 9), path="/media/电视剧/欧美剧/斯特林角/S01E{n}.strm")
        result, post, _ = self.run_sync(emby_path_prefixes="/media/电视剧,/media/电影")
        self.assertEqual(result["library_complete"], 1)
        self.assertEqual(result["path_prefix_filtered"], 0)
        post.assert_not_called()

    def test_path_prefixes_keep_episodes_without_path(self):
        """Path 缺失的条目保守保留，避免误判缺失触发重复下载。"""
        self.library(range(1, 9))
        result, post, _ = self.run_sync(emby_path_prefixes="/media/电视剧")
        self.assertEqual(result["library_complete"], 1)
        self.assertEqual(result["path_prefix_filtered"], 0)
        post.assert_not_called()

    def test_path_prefixes_match_by_last_dir_segment(self):
        """容器挂载根与填写根不同（/CloudNAS/115open vs /media/115open）按目录段匹配。"""
        self.library(range(1, 9), path="/media/115open/电视剧/斯特林角/S01E{n}.strm")
        result, post, _ = self.run_sync(emby_path_prefixes="/CloudNAS/115open/")
        self.assertEqual(result["library_complete"], 1)
        post.assert_not_called()

    def test_path_prefixes_empty_means_no_filter(self):
        self.library(range(1, 9), path="/media/光鸭/电视剧/斯特林角/S01E{n}.strm")
        result, post, _ = self.run_sync()
        self.assertEqual(result["library_complete"], 1)
        post.assert_not_called()

    def test_history_reopened_when_path_whitelist_misses_episodes_on_other_disk(self):
        """115 仅有 E09-E10、光鸭有 E01-E08 与 E11-E12，且历史超过 24h 时必须重开订阅。"""
        import datetime
        old_date = (datetime.datetime.now() - datetime.timedelta(hours=48)).strftime("%Y-%m-%d %H:%M:%S")
        self.seasons = [{"season_number": 1, "episode_count": 12}]
        self.history = [{"type": "电视剧", "media_source": "themoviedb", "media_id": "283297",
                         "season": 1, "date": old_date}]
        self.library([9, 10], path="/media/电视剧/韩剧/斯特林角/S01E{n}.strm")
        self.library([1, 2, 3, 4, 5, 6, 7, 8, 11, 12],
                     path="/media/光鸭/电视剧/韩剧/斯特林角/S01E{n}.strm")
        result, post, _ = self.run_sync(emby_path_prefixes="/CloudNAS/115open/")
        self.assertEqual(result["added"], 1)
        self.assertEqual(result["history_reopened"], 1)
        self.assertEqual(result["history_complete"], 0)
        self.assertEqual(result["decisions"][0]["reason"], "history_reopen_path_whitelist_gap")
        post.assert_called_once()

    def test_history_reopen_respects_cooldown_window(self):
        """历史刚完成不久（24h 冷却期内）不重复建订阅，避免频繁拖包。"""
        import datetime
        recent_date = (datetime.datetime.now() - datetime.timedelta(hours=2)).strftime("%Y-%m-%d %H:%M:%S")
        self.seasons = [{"season_number": 1, "episode_count": 12}]
        self.history = [{"type": "电视剧", "media_source": "themoviedb", "media_id": "283297",
                         "season": 1, "date": recent_date}]
        self.library([9, 10], path="/media/电视剧/韩剧/斯特林角/S01E{n}.strm")
        self.library([1, 2, 3, 4, 5, 6, 7, 8, 11, 12],
                     path="/media/光鸭/电视剧/韩剧/斯特林角/S01E{n}.strm")
        result, post, _ = self.run_sync(emby_path_prefixes="/CloudNAS/115open/")
        self.assertEqual(result["added"], 0)
        self.assertEqual(result["history_reopened"], 0)
        self.assertEqual(result["history_complete"], 1)
        self.assertEqual(result["decisions"][0]["reason"], "history_reopen_cooldown")
        post.assert_not_called()

    def test_history_not_reopened_when_other_disk_has_same_episodes(self):
        """115 与光鸭拥有相同集数时 other_only 为空，不误触发重订。"""
        import datetime
        old_date = (datetime.datetime.now() - datetime.timedelta(hours=48)).strftime("%Y-%m-%d %H:%M:%S")
        self.seasons = [{"season_number": 1, "episode_count": 8}]
        self.history = [{"type": "电视剧", "media_source": "themoviedb", "media_id": "283297",
                         "season": 1, "date": old_date}]
        self.library(range(1, 7), series_id="s-115", path="/media/电视剧/韩剧/斯特林角/S01E{n}.strm")
        self.library(range(1, 7), series_id="s-gy", path="/media/光鸭/电视剧/韩剧/斯特林角/S01E{n}.strm")
        self.episodes["s-115"] = [
            {**ep, "MediaSources": [{"Path": f"/CloudNAS/115open/电视剧/韩剧/斯特林角/S01E{ep['IndexNumber']}.mkv"}]}
            for ep in self.episodes["s-115"]
        ]
        result, post, _ = self.run_sync(emby_path_prefixes="/CloudNAS/115open/")
        self.assertEqual(result["added"], 0)
        self.assertEqual(result["history_reopened"], 0)
        self.assertEqual(result["history_complete"], 1)
        post.assert_not_called()


class PaginationTests(unittest.TestCase):
    def test_running_one_episode_wash_is_never_paused_on_repeated_sync(self):
        with (
            patch.object(sync.requests, "get", return_value=response([
                {"id": 1, "name": "洗版剧", "type": "电视剧", "state": "R",
                 "best_version": 1, "total_episode": 1, "lack_episode": 1},
            ])),
            patch.object(sync.requests, "put") as put,
            patch.object(sync.requests, "delete") as delete,
        ):
            for _ in range(2):
                result = sync._guard_moviepilot_tv_subscription_states(
                    ["洗版剧"], enabled=True, base_url="http://mp", api_token="token")
                self.assertEqual(result["set_pending"], 0)
        put.assert_not_called()
        delete.assert_not_called()

    def test_partial_pagination_failure_cannot_return_success(self):
        with patch.object(sync.requests, "get", side_effect=[
            response({"Items": [{"Id": "one"}], "TotalRecordCount": 2}),
            response({}, status=503),
        ]):
            with self.assertRaises(ValueError):
                sync._sync_emby_items("http://emby", "key", "/Items", {})

    def test_two_pages_are_merged(self):
        with patch.object(sync.requests, "get", side_effect=[
            response({"Items": [{"Id": "one"}], "TotalRecordCount": 2}),
            response({"Items": [{"Id": "two"}], "TotalRecordCount": 2}),
        ]) as get:
            rows = sync._sync_emby_items("http://emby", "key", "/Items", {})
        self.assertEqual(len(rows), 2)
        self.assertEqual(get.call_args.kwargs["params"]["StartIndex"], 1)


class MovieHistoryGuardTests(unittest.TestCase):
    """电影已完成订阅被 MP 移出活跃列表后转入 history/电影；不读电影历史会每轮重建。"""

    def setUp(self):
        self.subscriptions = []
        self.movie_history = []
        self.series = [{"Id": "unrelated", "Name": "无关剧集", "Type": "Series",
                        "Status": "Continuing", "ProviderIds": {"Tmdb": "1"}}]
        self.error_url = ""
        self.kwargs = dict(enabled=True, base_url="http://mp", api_token="mp-secret",
                           tmdb_api_key="tmdb-secret", all_seasons=True,
                           emby_base_url="http://emby", emby_api_key="emby-secret",
                           emby_user_id="a" * 32, emby_library_ids="55")

    def get(self, url, **kwargs):
        if self.error_url and self.error_url in url:
            raise requests.Timeout("credential-bearing URL must not be logged")
        if url.endswith("/subscribe/list"):
            return response(self.subscriptions)
        if url.endswith("/subscribe/history/电视剧"):
            return response([])
        if url.endswith("/subscribe/history/电影"):
            return response(self.movie_history)
        if "/Users/" in url or url.endswith("/Items"):
            return response({"Items": self.series, "TotalRecordCount": len(self.series)})
        self.fail(url)

    def run_sync(self, title="复仇者联盟5", **extra_kwargs):
        movie_identity = {"tmdbid": 1003298, "name": title, "year": "2026"}
        with (
            patch.object(sync, "_resolve_tmdb_tv_identity_for_sync",
                         return_value=(None, "tmdb_no_match")),
            patch.object(sync, "_resolve_tmdb_movie_identity_for_sync",
                         return_value=(movie_identity, "ok")),
            patch.object(sync.requests, "get", side_effect=self.get),
            patch.object(sync.requests, "post",
                         return_value=response({"success": True})) as post,
        ):
            result = sync._sync_moviepilot_subscriptions([title], **{**self.kwargs, **extra_kwargs})
        return result, post

    def test_completed_movie_in_history_not_readded(self):
        self.movie_history = [{"type": "电影", "tmdbid": 1003298, "name": "复仇者联盟5",
                               "season": 0}]
        result, post = self.run_sync()
        self.assertEqual(result["added"], 0)
        self.assertEqual(result["history_complete"], 1)
        self.assertEqual(post.call_count, 0)

    def test_movie_not_in_history_still_added(self):
        result, post = self.run_sync()
        self.assertEqual(result["added"], 1)
        self.assertEqual(post.call_count, 1)
        self.assertEqual(post.call_args.kwargs["json"]["type"], "电影")

    def test_movie_history_fetch_failure_defers_library_match(self):
        self.error_url = "/subscribe/history/电影"
        self.series.append({"Id": "movie-1", "Name": "复仇者联盟5", "Type": "Movie",
                            "ProductionYear": 2026, "ProviderIds": {"Tmdb": "1003298"}})
        result, post = self.run_sync()
        self.assertEqual(result["added"], 0)
        self.assertEqual(result["deferred"], 1)
        self.assertEqual(post.call_count, 0)
        self.assertTrue(result["movie_history_error"])

    def test_tv_history_failure_does_not_defer_movies(self):
        """电视剧历史挂了不该连坐电影：电影历史正常时电影仍可判重/新增。"""
        self.error_url = "/subscribe/history/电视剧"
        self.movie_history = [{"type": "电影", "tmdbid": 1003298, "name": "复仇者联盟5",
                               "season": 0}]
        result, post = self.run_sync()
        self.assertEqual(result["history_complete"], 1)
        self.assertEqual(post.call_count, 0)

    def test_active_subscription_without_tmdbid_matches_by_name_year(self):
        """阿姆鲁姆案例：MP 把订阅存成 tmdbid=null（识别未完成），
        按 名称+年份 兜底判 existing，每轮同步不再重复 subscribe/add 刷屏。"""
        self.subscriptions = [{"id": 2402, "name": "复仇者联盟5", "year": "2026",
                               "tmdbid": None, "type": "电影", "season": None, "state": "N"}]
        result, post = self.run_sync()
        self.assertEqual(result["existing"], 1)
        self.assertEqual(result["added"], 0)
        self.assertEqual(post.call_count, 0)

    def test_active_subscription_without_tmdbid_year_mismatch_still_adds(self):
        """无身份订阅年份与名单身份不符 = 同名另一部片，不能误判 existing。"""
        self.subscriptions = [{"id": 2402, "name": "复仇者联盟5", "year": "1998",
                               "tmdbid": None, "type": "电影", "season": None, "state": "N"}]
        result, post = self.run_sync()
        self.assertEqual(result["added"], 1)
        self.assertEqual(post.call_count, 1)

    def test_movie_history_not_reopened_when_missing_from_emby_with_path_prefixes(self):
        """Emby 中完全不存在的电影（如未上映）即使配了路径白名单也不重开历史。"""
        self.movie_history = [{"type": "电影", "tmdbid": 1003298, "name": "复仇者联盟5",
                               "season": 0, "date": "2025-10-16 00:32:37"}]
        result, post = self.run_sync(emby_path_prefixes="/CloudNAS/115open/")
        self.assertEqual(result["added"], 0)
        self.assertEqual(result["history_complete"], 1)
        self.assertEqual(result["history_reopened"], 0)
        post.assert_not_called()

    def test_movie_history_reopened_when_only_on_other_disk(self):
        """电影仅在光鸭盘且历史超 24h 时，配置 115 白名单后绕过历史重开订阅。"""
        import datetime
        old_date = (datetime.datetime.now() - datetime.timedelta(hours=48)).strftime("%Y-%m-%d %H:%M:%S")
        self.movie_history = [{"type": "电影", "tmdbid": 1003298, "name": "复仇者联盟5",
                               "season": 0, "date": old_date}]
        self.series.append({
            "Id": "movie-gy", "Name": "复仇者联盟5", "Type": "Movie",
            "ProductionYear": 2026, "ProviderIds": {"Tmdb": "1003298"},
            "Path": "/media/光鸭/电影/复仇者联盟5.strm",
            "MediaSources": [{"Path": "/CloudNAS/光鸭云盘/电影/复仇者联盟5.mkv"}],
        })
        result, post = self.run_sync(emby_path_prefixes="/CloudNAS/115open/")
        self.assertEqual(result["added"], 1)
        self.assertEqual(result["history_reopened"], 1)
        self.assertEqual(result["history_complete"], 0)
        self.assertEqual(result["decisions"][0]["reason"], "history_reopen_path_whitelist_gap")
        post.assert_called_once()

    def test_movie_only_on_other_disk_without_history_still_adds(self):
        """无历史的电影仅在光鸭盘时，配置 115 白名单不能误判 library_complete。"""
        self.series.append({
            "Id": "movie-gy", "Name": "复仇者联盟5", "Type": "Movie",
            "ProductionYear": 2026, "ProviderIds": {"Tmdb": "1003298"},
            "Path": "/media/光鸭/电影/复仇者联盟5.strm",
            "MediaSources": [{"Path": "/CloudNAS/光鸭云盘/电影/复仇者联盟5.mkv"}],
        })
        result, post = self.run_sync(emby_path_prefixes="/CloudNAS/115open/")
        self.assertEqual(result["library_complete"], 0)
        self.assertEqual(result["added"], 1)
        post.assert_called_once()

    def test_movie_on_whitelisted_media_source_not_readded(self):
        """主 Path 是 /media/电影/... 但 MediaSources 命中 115open 时判已入库不重订。"""
        self.series.append({
            "Id": "movie-115", "Name": "复仇者联盟5", "Type": "Movie",
            "ProductionYear": 2026, "ProviderIds": {"Tmdb": "1003298"},
            "Path": "/media/电影/欧美电影/复仇者联盟5.strm",
            "MediaSources": [{"Path": "/CloudNAS/115open/电影/欧美电影/复仇者联盟5.mkv"}],
        })
        result, post = self.run_sync(emby_path_prefixes="/CloudNAS/115open/")
        self.assertEqual(result["library_complete"], 1)
        self.assertEqual(result["added"], 0)
        post.assert_not_called()
        # 有历史记录时同样不重订
        self.movie_history = [{"type": "电影", "tmdbid": 1003298, "name": "复仇者联盟5",
                               "season": 0, "date": "2025-10-16 00:32:37"}]
        result_hist, post_hist = self.run_sync(emby_path_prefixes="/CloudNAS/115open/")
        self.assertEqual(result_hist["history_complete"], 1)
        self.assertEqual(result_hist["history_reopened"], 0)
        self.assertEqual(result_hist["added"], 0)
        post_hist.assert_not_called()
