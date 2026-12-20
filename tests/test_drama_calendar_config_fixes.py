# -*- coding: utf-8 -*-
"""Regression tests for drama calendar configuration fixes & optimizations."""

import copy
import threading
import unittest
from unittest.mock import Mock, patch

import app.app as app_module
from app import drama_library
from app.routes import drama_routes
from app.services import scheduler_loops_service


class DramaCalendarConfigFixesTest(unittest.TestCase):
    def setUp(self):
        self.client = app_module.app.test_client()
        with self.client.session_transaction() as sess:
            sess["logged_in"] = True
        app_module._DRAMA_SUBSCRIPTIONS_CACHE.clear()
        app_module._DRAMA_MISC_CACHE.clear()
        app_module._set_drama_scheduler_state(
            enabled=False,
            running=False,
            next_run_at="未启用",
            last_run_at="",
            last_status="",
            last_message="",
            last_summary={"extract": "", "removed": "", "result": ""},
        )

    def tearDown(self):
        app_module._set_drama_scheduler_state(enabled=False, running=False)

    def test_save_preserves_hidden_legacy_fields_and_allows_unchecking_short_drama(self):
        base = {
            "source": ["calendar"],
            "managed_scope_source_only": True,
            "backup_before_write": True,
            "maoyan_top_n": 20,
            "include_maoyan_web_heat": True,
            "douban_domestic_top_n": 15,
            "remove_movie_premiere_after_days": 180,
            "remove_web_movie_after_days": 90,
            "env_files": "/path/user.env",
            "env_key": "MY_REGEX",
            "exclude_short_drama": True,
            "append_to_whitelist": True,
        }
        form_data = {
            "drama_form_present": "1",
            "drama_exclude_short_drama_present": "1",
            "drama_source": "calendar",
            "drama_home_url": "https://example.com/",
            "drama_remove_finished_after_days": "0",
            "drama_movie_finish_after_days": "0",
            "drama_stale_finished_days": "0",
            "drama_tmdb_year_tolerance": "0",
            "drama_auto_sync_interval_minutes": "30",
        }
        with app_module.app.test_request_context("/drama_calendar", method="POST", data=form_data):
            updated = drama_routes._drama_cfg_from_form(app_module, base)

        self.assertTrue(updated["managed_scope_source_only"])
        self.assertTrue(updated["backup_before_write"])
        self.assertEqual(updated["maoyan_top_n"], 20)
        self.assertTrue(updated["include_maoyan_web_heat"])
        self.assertEqual(updated["douban_domestic_top_n"], 15)
        self.assertEqual(updated["remove_movie_premiere_after_days"], 180)
        self.assertEqual(updated["remove_web_movie_after_days"], 90)
        self.assertEqual(updated["env_files"], "/path/user.env")
        self.assertEqual(updated["env_key"], "MY_REGEX")
        # 取消勾选短剧过滤后必须保存为 False
        self.assertFalse(updated["exclude_short_drama"])
        # 显式填写的 0 必须保留，不被 or 默认值覆盖
        self.assertEqual(updated["remove_finished_after_days"], 0)
        self.assertEqual(updated["movie_finish_after_days"], 0)
        self.assertEqual(updated["stale_finished_days"], 0)
        self.assertEqual(updated["tmdb_year_tolerance"], 0)
        self.assertEqual(updated["auto_sync_interval_minutes"], 30)

    def test_drama_cfg_int_preserves_zero(self):
        cfg = {
            "remove_finished_after_days": 0,
            "stale_finished_days": "0",
            "tmdb_year_tolerance": 0,
            "movie_finish_after_days": 0,
            "empty_key": "",
        }
        self.assertEqual(app_module._drama_cfg_int(cfg, "remove_finished_after_days", -1), 0)
        self.assertEqual(app_module._drama_cfg_int(cfg, "stale_finished_days", 14, min_value=0), 0)
        self.assertEqual(app_module._drama_cfg_int(cfg, "tmdb_year_tolerance", 2, min_value=0), 0)
        self.assertEqual(app_module._drama_cfg_int(cfg, "movie_finish_after_days", 14, min_value=0), 0)
        self.assertEqual(app_module._drama_cfg_int(cfg, "empty_key", 14), 14)
        self.assertEqual(app_module._drama_cfg_int(cfg, "missing_key", -1), -1)

    def test_preview_does_not_save_config_and_runs_async(self):
        cfg = {"drama_calendar": {"source": ["calendar"], "home_url": "https://old.example/"}}
        started = []

        def fake_spawn(target, args=(), kwargs=None, *, name="drama-bg"):
            started.append({"target": target, "args": args, "kwargs": kwargs or {}, "name": name})

        with patch.object(app_module, "load_config", return_value=copy.deepcopy(cfg)), \
             patch.object(app_module, "save_config") as save_mock, \
             patch.object(drama_routes, "_spawn_drama_background_thread", side_effect=fake_spawn):
            resp = self.client.post(
                "/drama_calendar",
                data={
                    "action": "run_drama_calendar",
                    "run_mode": "preview",
                    "drama_form_present": "1",
                    "drama_source": "mp_ranking",
                    "drama_home_url": "https://new.example/",
                },
                follow_redirects=False,
            )
        self.assertEqual(resp.status_code, 302)
        save_mock.assert_not_called()
        self.assertEqual(len(started), 1)
        self.assertTrue(started[0]["kwargs"]["dry_run"])
        self.assertEqual(started[0]["args"][1]["source"], ["mp_ranking"])
        self.assertEqual(started[0]["args"][1]["home_url"], "https://new.example/")
        self.assertTrue(app_module.get_drama_scheduler_state()["running"])

    def test_apply_saves_config_and_rejects_when_busy(self):
        cfg = {"drama_calendar": {"source": ["calendar"], "home_url": "https://old.example/"}}
        started = []

        def fake_spawn(target, args=(), kwargs=None, *, name="drama-bg"):
            started.append({"target": target, "args": args, "kwargs": kwargs or {}, "name": name})

        with patch.object(app_module, "load_config", return_value=copy.deepcopy(cfg)), \
             patch.object(app_module, "save_config") as save_mock, \
             patch.object(drama_routes, "_spawn_drama_background_thread", side_effect=fake_spawn):
            resp = self.client.post(
                "/drama_calendar",
                data={
                    "action": "run_drama_calendar",
                    "run_mode": "apply",
                    "drama_form_present": "1",
                    "drama_source": "mp_ranking",
                },
                follow_redirects=False,
            )
        self.assertEqual(resp.status_code, 302)
        save_mock.assert_called_once()
        self.assertEqual(len(started), 1)
        self.assertFalse(started[0]["kwargs"]["dry_run"])

        # running=True 时再次点击必须被拦截，不再起第二个线程
        with patch.object(app_module, "load_config", return_value=copy.deepcopy(cfg)), \
             patch.object(app_module, "save_config"), \
             patch.object(drama_routes, "_spawn_drama_background_thread", side_effect=fake_spawn):
            resp2 = self.client.post(
                "/drama_calendar",
                data={
                    "action": "run_drama_calendar",
                    "run_mode": "preview",
                    "drama_form_present": "1",
                    "drama_source": "calendar",
                },
                follow_redirects=False,
            )
        self.assertEqual(resp2.status_code, 302)
        self.assertEqual(len(started), 1)

    def test_run_drama_calendar_update_does_not_wipe_log(self):
        class FakeProc:
            returncode = 0

            def __init__(self):
                self.stdout = Mock()
                self.stdout.readline = Mock(side_effect=[b"[INFO] ok\n", b""])
                self.stderr = Mock()
                self.stderr.readline = Mock(side_effect=[b""])

            def wait(self, timeout=None):
                return 0

        with patch.object(app_module, "_reset_drama_calendar_log") as reset_mock, \
             patch.object(app_module, "_append_drama_calendar_log"), \
             patch.object(app_module.os.path, "exists", return_value=True), \
             patch.object(app_module.subprocess, "Popen", return_value=FakeProc()):
            ok, _out, _err = app_module._run_drama_calendar_update(
                {"source": ["calendar"], "remove_finished_after_days": 0, "stale_finished_days": 0, "tmdb_year_tolerance": 0},
                dry_run=True,
                trigger="manual",
            )
        self.assertTrue(ok)
        reset_mock.assert_not_called()

    def test_source_map_passes_mp_ranking_and_moviepilot_args(self):
        captured = {}

        def fake_run(cmd, **kwargs):
            captured["cmd"] = list(cmd)
            return Mock(returncode=0, stdout=b"", stderr=b"")

        drama_cfg = {
            "source": ["mp_ranking"],
            "mp_ranking_min_year": 2024,
            "mp_ranking_categories": "tv,animation",
            "mp_ranking_regions": "大陆,日韩",
            "mp_ranking_air_statuses": "airing",
            "mp_ranking_ended_grace_days": 0,
            "remove_finished_after_days": 0,
            "stale_finished_days": 0,
            "tmdb_year_tolerance": 0,
            "moviepilot_sync": {
                "enabled": False,
                "base_url": "http://mp.local:3000",
                "api_token": "tok123",
                "timeout_seconds": 25,
            },
        }
        with patch.object(app_module.os.path, "exists", return_value=True), \
             patch.object(app_module.subprocess, "run", side_effect=fake_run):
            app_module._run_drama_calendar_source_map(drama_cfg)

        cmd = captured["cmd"]
        self.assertIn("--mp-ranking-min-year", cmd)
        self.assertEqual(cmd[cmd.index("--mp-ranking-min-year") + 1], "2024")
        self.assertEqual(cmd[cmd.index("--mp-ranking-categories") + 1], "tv,animation")
        self.assertEqual(cmd[cmd.index("--mp-ranking-ended-grace-days") + 1], "0")
        self.assertEqual(cmd[cmd.index("--remove-finished-after-days") + 1], "0")
        self.assertEqual(cmd[cmd.index("--stale-finished-days") + 1], "0")
        self.assertEqual(cmd[cmd.index("--tmdb-year-tolerance") + 1], "0")
        self.assertEqual(cmd[cmd.index("--moviepilot-url") + 1], "http://mp.local:3000")
        self.assertEqual(cmd[cmd.index("--moviepilot-token") + 1], "tok123")
        self.assertEqual(cmd[cmd.index("--moviepilot-timeout") + 1], "25")

    def test_prune_respects_zero_days_skips_manual_and_protects_same_named_movie(self):
        lib = {
            "version": 1,
            "items": [
                {"title": "同名作品", "media_type": "tv", "category": "tv", "sources": ["calendar"], "aliases": []},
                {"title": "同名作品", "media_type": "movie", "category": "movie", "sources": ["calendar"], "aliases": []},
                {"title": "手动老剧", "media_type": "tv", "category": "tv", "sources": ["manual"], "aliases": []},
            ],
            "blacklist": [],
        }
        captured = {}

        def fake_remove(titles, **kwargs):
            captured["titles"] = list(titles)
            captured["kwargs"] = dict(kwargs)
            return [], [("同名作品", 1)], False, {"同名作品": "2026-10-01"}

        with patch.object(app_module.drama_library, "load_library", return_value=lib), \
             patch.object(app_module.drama_library, "save_library", return_value=True), \
             patch.object(app_module, "_append_drama_calendar_log"), \
             patch.object(app_module, "_sync_removed_titles_to_moviepilot"), \
             patch("scripts.update_drama_calendar_env._load_tmdb_cache", return_value={}), \
             patch("scripts.update_drama_calendar_env._remove_finished_titles_by_tmdb", side_effect=fake_remove):
            res = app_module._prune_tv_filters_finished_titles(
                {
                    "remove_finished_after_days": 0,
                    "stale_finished_days": 0,
                    "tmdb_year_tolerance": 0,
                    "finish_detect_mode": "hybrid",
                    "tmdb_api_key": "k",
                },
                trigger="manual",
                dry_run=False,
            )

        self.assertEqual(res["status"], "updated")
        self.assertEqual(captured["titles"], ["同名作品"])
        self.assertEqual(captured["kwargs"]["remove_days"], 0)
        self.assertEqual(captured["kwargs"]["tmdb_stale_finished_days"], 0)
        self.assertEqual(captured["kwargs"]["tmdb_year_tolerance"], 0)
        # 仅删除剧集《同名作品》，电影《同名作品》和手动条目《手动老剧》必须保留
        remaining = [(it["title"], it["media_type"]) for it in lib["items"]]
        self.assertEqual(remaining, [("同名作品", "movie"), ("手动老剧", "tv")])

    def test_summary_parses_drama_library_output_markers(self):
        apply_lines = [
            "[INFO] 提取剧名数: 12",
            "[INFO] 已写入追剧总名单: config/drama_library.json（新增 3，移除 1，总计 42）",
        ]
        summary = app_module._build_drama_summary_items(apply_lines, [], ok=True, dry_run=False)
        self.assertEqual(summary["extract"], "12")
        self.assertEqual(summary["result"], "已写入总名单（新增 3 / 移除 1 / 共 42）")

        preview_lines = [
            "[INFO] 提取剧名数: 5",
            "[DRY-RUN] 将写入追剧总名单: config/drama_library.json",
        ]
        preview_summary = app_module._build_drama_summary_items(preview_lines, [], ok=True, dry_run=True)
        self.assertEqual(preview_summary["result"], "预览完成（未写入）")

        compact = app_module._summarize_drama_output_lines(apply_lines, prefer_write=True, max_parts=2)
        self.assertIn("已写入追剧总名单", compact)

    def test_scheduler_cron_change_does_not_fire_in_five_seconds(self):
        stop_event = threading.Event()
        wait_calls = []
        observed_next = []

        def fake_wait(secs):
            wait_calls.append(secs)
            observed_next.append(app_module._DRAMA_SCHEDULER_STATE["next_run_at"])
            stop_event.set()
            return True

        stop_event.wait = fake_wait
        cfg = {
            "drama_calendar": {
                "auto_sync_enabled": True,
                "auto_sync_cron_expr": "0 4 * * *",
                "auto_sync_interval_minutes": 60,
                "source": ["calendar"],
            }
        }
        now_ts = 1000.0
        expected_next = 5000.0
        with patch.object(app_module, "_DRAMA_SCHEDULER_STOP_EVENT", stop_event), \
             patch.object(app_module, "load_config", return_value=cfg), \
             patch.object(app_module, "_cron_expr_valid", return_value=True), \
             patch.object(app_module, "_next_run_by_cron", return_value=expected_next) as cron_mock, \
             patch.object(app_module.time, "time", return_value=now_ts), \
             patch.object(app_module, "_run_drama_calendar_update") as run_mock:
            scheduler_loops_service._drama_scheduler_loop()

        cron_mock.assert_called_once_with("0 4 * * *", now_ts)
        run_mock.assert_not_called()
        self.assertEqual(observed_next, [app_module._format_scheduler_ts(expected_next)])
        self.assertTrue(wait_calls)

    def test_run_status_and_refresh_emby_badges_endpoints(self):
        anon = app_module.app.test_client()
        self.assertEqual(anon.get("/api/drama_calendar/run_status").status_code, 302)
        self.assertEqual(anon.post("/api/drama_calendar/refresh_emby_badges").status_code, 302)

        resp = self.client.get("/api/drama_calendar/run_status")
        self.assertEqual(resp.status_code, 200)
        self.assertTrue(resp.get_json()["success"])
        self.assertIn("running", resp.get_json()["state"])

        with patch.object(app_module, "load_config", return_value={"drama_calendar": {}}):
            bad = self.client.post("/api/drama_calendar/refresh_emby_badges")
        self.assertEqual(bad.status_code, 400)
        self.assertFalse(bad.get_json()["success"])

        cfg = {"drama_calendar": {"emby_gap_fill": {"base_url": "http://emby", "api_key": "k"}}}
        with patch.object(app_module, "load_config", return_value=cfg), \
             patch.object(app_module, "_queue_emby_badge_refresh_all", return_value=12) as refresh_mock:
            ok = self.client.post("/api/drama_calendar/refresh_emby_badges")
        self.assertEqual(ok.status_code, 200)
        self.assertEqual(ok.get_json()["queued"], 12)
        refresh_mock.assert_called_once_with(force=True)

    def test_manual_add_saves_valid_poster_and_enqueues_single_emby_refresh(self):
        lib = {"version": 1, "updated_at": "", "items": [], "blacklist": []}
        cfg = {
            "drama_calendar": {
                "tmdb_api_key": "tmdb-k",
                "tmdb_language": "zh-CN",
                "emby_gap_fill": {"base_url": "http://emby", "api_key": "emby-k"},
            }
        }
        with patch.object(app_module, "load_config", return_value=cfg), \
             patch.object(app_module.drama_library, "load_library", return_value=lib), \
             patch.object(app_module.drama_library, "save_library", return_value=True), \
             patch.object(app_module, "_append_drama_calendar_log"), \
             patch.object(app_module, "_sync_added_titles_to_moviepilot"), \
             patch.object(app_module, "_queue_emby_status_prefetch", return_value=True) as prefetch_mock:
            resp = self.client.post(
                "/api/drama_calendar/manual_add",
                json={
                    "title": "新剧",
                    "tmdb_id": 777,
                    "media_type": "tv",
                    "year": "2026",
                    "poster": "https://image.tmdb.org/t/p/w500/abc.jpg",
                },
            )
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(lib["items"][0]["poster"], "https://image.tmdb.org/t/p/w342/abc.jpg")
        prefetch_mock.assert_called_once()
        entries = prefetch_mock.call_args.args[3]
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0][1], "tv:777:0")

    def test_drama_calendar_page_renders_new_filters_and_running_badge(self):
        app_module._set_drama_scheduler_state(enabled=False, running=True)
        resp = self.client.get("/drama_calendar")
        self.assertEqual(resp.status_code, 200)
        html = resp.get_data(as_text=True)
        self.assertIn('data-subscription-filter="animation"', html)
        self.assertIn('data-subscription-filter="variety"', html)
        self.assertIn('id="dramaSubscriptionsRefreshBadges"', html)
        self.assertIn('id="drama_cal_cat_animation"', html)
        self.assertIn('id="drama_cal_cat_variety"', html)
        self.assertIn('id="drama_mp_cat_animation"', html)
        self.assertIn('id="drama_mp_cat_variety"', html)
        self.assertIn('name="drama_form_present" value="1"', html)
        self.assertIn('name="drama_exclude_short_drama_present" value="1"', html)
        # enabled=False 但 running=True 时仍必须显示「执行中」
        self.assertIn('class="drama-status-pill running" data-drama-status-pill>执行中</span>', html)

    def test_ensure_drama_scheduler_started_preserves_running_when_disabled(self):
        app_module._set_drama_scheduler_state(enabled=False, running=True)
        with patch.object(app_module, "load_config", return_value={"drama_calendar": {"auto_sync_enabled": False}}), \
             patch.object(app_module, "_DRAMA_SCHEDULER_THREAD", None):
            app_module._ensure_drama_scheduler_started()
        self.assertTrue(app_module._DRAMA_SCHEDULER_STATE["running"])

    def test_emby_multi_version_path_allowed_and_filtered_count(self):
        from app import drama_subscriptions as subs

        series = [{"Id": "s1", "Type": "Series", "Name": "白色黑手党", "ProviderIds": {"tmdb": "888"}}]
        episodes = [
            # 主路径在光鸭，但 MediaSources 含 115open，必须放行
            {
                "Id": "e1",
                "ParentIndexNumber": 1,
                "IndexNumber": 1,
                "Path": "/media/光鸭/白色黑手党/S01E01.strm",
                "MediaSources": [{"Path": "/media/115open/白色黑手党/S01E01.strm"}],
            },
            # ParentIndexNumber=None 视为第 1 季，不能误丢
            {
                "Id": "e2",
                "ParentIndexNumber": None,
                "IndexNumber": 2,
                "Path": "/media/115open/白色黑手党/S01E02.strm",
            },
            # 特别篇 (0) 仍跳过，不计入也不计入 filtered_by_path
            {
                "Id": "e0",
                "ParentIndexNumber": 0,
                "IndexNumber": 1,
                "Path": "/media/光鸭/白色黑手党/S00E01.strm",
            },
            # 所有路径均不在白名单 -> filtered_by_path=1
            {
                "Id": "e3",
                "ParentIndexNumber": 1,
                "IndexNumber": 3,
                "Path": "/media/光鸭/白色黑手党/S01E03.strm",
                "MediaSources": [{"Path": "/media/other/白色黑手党/S01E03.strm"}],
            },
        ]

        def fake_request(base, key, path, params=None, timeout=15):
            if path == "/Items":
                return True, {"Items": series, "TotalRecordCount": 1}, ""
            if path == "/Shows/s1/Episodes":
                return True, {"Items": episodes, "TotalRecordCount": len(episodes)}, ""
            raise AssertionError(path)

        item = {"media_type": "tv", "tmdb_id": 888, "season": 0, "total_episode": 3, "title": "白色黑手党"}
        states = subs.emby_library_status_bulk(
            fake_request, "http://emby", "k", "", [item], path_prefixes=["/media/115open"]
        )
        st = states["tv:888:0"]
        self.assertEqual(st["count"], 2)
        self.assertEqual(st["episodes"], ["S01E01", "S01E02"])
        self.assertEqual(st["filtered_by_path"], 1)

    def test_emby_match_entry_case_insensitive_tmdb_and_missing_id_fallback(self):
        from app import drama_subscriptions as subs

        self.assertTrue(
            subs._emby_match_entry(
                {"Type": "Series", "Name": "Other", "ProviderIds": {"tmdb": "42"}},
                "Series", 42, "目标剧",
            )
        )
        # 无 TMDB ID 的同名/别名副本允许兜底匹配
        self.assertTrue(
            subs._emby_match_entry(
                {"Type": "Series", "Name": "Doc X", "ProviderIds": {}},
                "Series", 42, "目标剧", alias_norms=["docx"],
            )
        )
        # 冲突 TMDB ID 严禁匹配
        self.assertFalse(
            subs._emby_match_entry(
                {"Type": "Series", "Name": "目标剧", "ProviderIds": {"tmdb": "99"}},
                "Series", 42, "目标剧",
            )
        )

    def test_queue_emby_status_prefetch_force_does_not_drop_other_keys(self):
        app_module._EMBY_STATUS_PREFETCH_PENDING.clear()
        orig_started = app_module._EMBY_STATUS_PREFETCH_STARTED
        orig_queue = app_module._EMBY_STATUS_PREFETCH_QUEUE
        import queue as _q

        test_queue = _q.Queue()
        try:
            app_module._EMBY_STATUS_PREFETCH_PENDING.add(("emby-library", "sig", "tv:1:0"))
            app_module._EMBY_STATUS_PREFETCH_STARTED = True
            app_module._EMBY_STATUS_PREFETCH_QUEUE = test_queue
            entries = [
                ({"title": "A"}, "tv:1:0", ("emby-library", "sig", "tv:1:0")),
                ({"title": "B"}, "tv:2:0", ("emby-library", "sig", "tv:2:0")),
            ]
            queued = app_module._queue_emby_status_prefetch("http://emby", "k", "", entries, force=True)
            self.assertTrue(queued)
            job = test_queue.get_nowait()
            self.assertEqual([e[1] for e in job[3]], ["tv:2:0"])
        finally:
            app_module._EMBY_STATUS_PREFETCH_PENDING.clear()
            app_module._EMBY_STATUS_PREFETCH_STARTED = orig_started
            app_module._EMBY_STATUS_PREFETCH_QUEUE = orig_queue

    def test_emby_status_worker_ttl_and_force_disk_save(self):
        import queue as _q

        class _StopWorker(BaseException):
            pass

        ck_partial = ("emby-library", "sig", "tv:10:0")
        ck_complete = ("emby-library", "sig", "tv:20:0")
        legacy_key = ("emby-library", "sig", "tv:0:0:部分入库剧")
        app_module._DRAMA_SUBSCRIPTIONS_CACHE[legacy_key] = {"ts": 1.0, "ttl": 3600, "value": {"count": 1}}
        entries = [
            ({"media_type": "tv", "tmdb_id": 10, "season": 0, "title": "部分入库剧"}, "tv:10:0", ck_partial),
            ({"media_type": "tv", "tmdb_id": 20, "season": 0, "title": "已齐剧"}, "tv:20:0", ck_complete),
        ]
        fake_q = _q.Queue()
        fake_q.put(("http://emby", "k", "", entries, True, "", "zh-CN"))
        orig_get = fake_q.get

        calls = [0]

        def limited_get():
            calls[0] += 1
            if calls[0] > 1:
                raise _StopWorker()
            return orig_get()

        fake_q.get = limited_get
        statuses = {
            "tv:10:0": {"state": "partial", "label": "Emby 2/10 集", "episodes": ["S01E01", "S01E02"], "count": 2, "total": 10},
            "tv:20:0": {"state": "complete", "label": "Emby 10/10 集 · 已齐", "episodes": [], "count": 10, "total": 10},
        }
        with patch.object(app_module, "_EMBY_STATUS_PREFETCH_QUEUE", fake_q), \
             patch.object(app_module, "load_config", return_value={"drama_calendar": {}}), \
             patch.object(app_module.drama_subscriptions, "emby_library_status_bulk", return_value=statuses), \
             patch.object(app_module, "_save_drama_poster_disk_cache") as save_mock, \
             patch.object(app_module, "_append_drama_calendar_log"):
            with self.assertRaises(_StopWorker):
                app_module._emby_status_prefetch_worker()

        self.assertEqual(app_module._DRAMA_SUBSCRIPTIONS_CACHE[ck_partial]["ttl"], 6 * 3600)
        self.assertEqual(app_module._DRAMA_SUBSCRIPTIONS_CACHE[ck_complete]["ttl"], 7 * 24 * 3600)
        self.assertNotIn(legacy_key, app_module._DRAMA_SUBSCRIPTIONS_CACHE)
        save_mock.assert_any_call(force=True)

    def test_invalidation_maps_episode_via_series_meta_resolver(self):
        lib = {"version": 1, "items": []}
        drama_library.upsert_item(lib, "白色黑手党时代", source="manual", media_type="tv", tmdbid=1234)
        with patch.object(app_module.drama_library, "load_library", return_value=lib):
            keys = app_module._drama_library_keys_for_emby_items(
                [{"Type": "Episode", "SeriesName": "Doc X Mafia", "SeriesId": "ser-1", "ProviderIds": {"Tmdb": "999"}}],
                series_meta_resolver=lambda sids: {
                    "ser-1": {"Id": "ser-1", "Name": "Doc X Mafia", "ProviderIds": {"tmdb": "1234"}}
                },
            )
        self.assertEqual(keys, {"tv:1234:0"})

    def test_library_status_falls_back_to_title_key_without_triggering_prefetch(self):
        app_module._DRAMA_POSTER_CACHE_LOADED = True
        cfg = {"drama_calendar": {"emby_gap_fill": {"base_url": "http://emby", "api_key": "k"}}}
        sig = app_module.hashlib.sha256(
            app_module.json.dumps(["http://emby", "k", None, ""]).encode()
        ).hexdigest()
        app_module._cache_set(
            app_module._DRAMA_SUBSCRIPTIONS_CACHE,
            app_module._DRAMA_SUBSCRIPTIONS_CACHE_LOCK,
            ("emby-library", sig, "tv:0:0:白色黑手党"),
            {"state": "complete", "label": "Emby 10/10 集 · 已齐", "episodes": [], "count": 10, "total": 10},
            ttl=7 * 24 * 3600,
        )
        with patch.object(app_module, "load_config", return_value=cfg), \
             patch.object(app_module, "_queue_emby_status_prefetch") as prefetch_mock:
            resp = self.client.post(
                "/api/drama_calendar/library_status",
                json={"items": [{"media_type": "tv", "tmdb_id": 888, "season": 0, "title": "白色黑手党"}]},
            )
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.get_json()["states"]["tv:888:0"]["count"], 10)
        prefetch_mock.assert_not_called()

    def test_cron_helpers_exported_and_validate_five_field_expressions(self):
        self.assertTrue(app_module._cron_expr_valid("0 4 * * *"))
        self.assertFalse(app_module._cron_expr_valid("not a cron"))
        self.assertFalse(app_module._cron_expr_valid("0 0 4 * * *"))
        nxt = app_module._next_run_by_cron("0 * * * *", 1000.0)
        self.assertGreater(nxt, 1000.0)
        self.assertLessEqual(nxt - 1000.0, 3600.0)

    def test_emby_path_scope_api_switches_drives_and_refreshes_badges(self):
        anon = app_module.app.test_client()
        self.assertEqual(anon.post("/api/drama_calendar/emby_path_scope", json={"mode": "all"}).status_code, 302)

        cfg = {
            "drama_calendar": {
                "emby_gap_fill": {
                    "base_url": "http://emby",
                    "api_key": "k",
                    "path_prefixes": "",
                    "duplicate_source_rules": [
                        {"label": "115", "path": "/CloudNAS/115open/"},
                        {"label": "123", "path": "/CloudNAS/123云盘/"},
                        {"label": "光鸭", "path": "/CloudNAS/guangya/"},
                    ],
                }
            }
        }
        with patch.object(app_module, "load_config", side_effect=lambda: cfg), \
             patch.object(app_module, "save_config") as save_mock, \
             patch.object(app_module, "_append_drama_calendar_log"), \
             patch.object(app_module, "_queue_emby_badge_refresh_all", return_value=20) as refresh_mock:
            # 切到仅 115
            r1 = self.client.post("/api/drama_calendar/emby_path_scope", json={"mode": "preset", "label": "115"})
            self.assertEqual(r1.status_code, 200)
            d1 = r1.get_json()
            self.assertTrue(d1["success"])
            self.assertEqual(d1["path_prefixes"], "/CloudNAS/115open/")
            self.assertEqual(d1["scope"]["mode"], "preset")
            self.assertEqual(d1["scope"]["matched_label"], "115")
            self.assertEqual(d1["scope"]["active_label"], "仅 115")
            self.assertEqual(d1["queued"], 20)
            self.assertEqual(cfg["drama_calendar"]["emby_gap_fill"]["path_prefixes"], "/CloudNAS/115open/")
            refresh_mock.assert_called_with(force=True)
            save_mock.assert_called()

            # 切到自定义路径
            r2 = self.client.post("/api/drama_calendar/emby_path_scope", json={"mode": "custom", "path_prefixes": "/media/115open/tv/"})
            self.assertEqual(r2.status_code, 200)
            d2 = r2.get_json()
            self.assertEqual(d2["scope"]["mode"], "custom")
            self.assertEqual(cfg["drama_calendar"]["emby_gap_fill"]["path_prefixes"], "/media/115open/tv/")

            # 切回全部网盘
            r3 = self.client.post("/api/drama_calendar/emby_path_scope", json={"mode": "all"})
            self.assertEqual(r3.status_code, 200)
            d3 = r3.get_json()
            self.assertEqual(d3["path_prefixes"], "")
            self.assertEqual(d3["scope"]["mode"], "all")
            self.assertEqual(d3["scope"]["active_label"], "全部网盘")

            # 不存在的网盘返回 400
            r4 = self.client.post("/api/drama_calendar/emby_path_scope", json={"mode": "preset", "label": "不存在"})
            self.assertEqual(r4.status_code, 400)
            self.assertFalse(r4.get_json()["success"])

            # 多选网盘：同时选中 115 和 123
            r5 = self.client.post(
                "/api/drama_calendar/emby_path_scope",
                json={"mode": "preset", "labels": ["115", "123"]},
            )
            self.assertEqual(r5.status_code, 200)
            d5 = r5.get_json()
            self.assertTrue(d5["success"])
            self.assertEqual(d5["scope"]["mode"], "preset")
            self.assertEqual(d5["scope"]["selected_labels"], ["115", "123"])
            self.assertEqual(d5["scope"]["active_label"], "仅 115 + 123")
            self.assertIn("/CloudNAS/115open/", d5["path_prefixes"])
            self.assertIn("/CloudNAS/123", d5["path_prefixes"])

            # 多选传空数组 -> 自动回到全部网盘
            r6 = self.client.post(
                "/api/drama_calendar/emby_path_scope",
                json={"mode": "preset", "labels": []},
            )
            self.assertEqual(r6.status_code, 200)
            d6 = r6.get_json()
            self.assertEqual(d6["scope"]["mode"], "all")
            self.assertEqual(d6["scope"]["selected_labels"], [])
            self.assertEqual(d6["path_prefixes"], "")

            # 多选包含非法网盘名返回 400
            r7 = self.client.post(
                "/api/drama_calendar/emby_path_scope",
                json={"mode": "preset", "labels": ["115", "不存在"]},
            )
            self.assertEqual(r7.status_code, 400)
            self.assertFalse(r7.get_json()["success"])

    def test_update_settings_saves_emby_path_prefixes_and_triggers_badge_refresh(self):
        cfg = {
            "drama_calendar": {
                "source": ["calendar"],
                "emby_gap_fill": {
                    "base_url": "http://emby",
                    "api_key": "k",
                    "path_prefixes": "",
                },
            }
        }
        with patch.object(app_module, "load_config", return_value=cfg), \
             patch.object(app_module, "save_config") as save_mock, \
             patch.object(app_module, "_ensure_drama_scheduler_started"), \
             patch.object(app_module, "_ensure_emby_gap_fill_scheduler_started"), \
             patch.object(app_module, "_queue_emby_badge_refresh_all", return_value=5) as refresh_mock:
            resp = self.client.post(
                "/drama_calendar",
                data={
                    "action": "update_drama_calendar_settings",
                    "drama_form_present": "1",
                    "drama_source": "calendar",
                    "drama_emby_path_prefixes_present": "1",
                    "drama_emby_path_prefixes": "/CloudNAS/115open/",
                },
                follow_redirects=False,
            )
        self.assertEqual(resp.status_code, 302)
        save_mock.assert_called_once()
        self.assertEqual(cfg["drama_calendar"]["emby_gap_fill"]["path_prefixes"], "/CloudNAS/115open/")
        refresh_mock.assert_called_once_with(force=True)

    def test_drama_calendar_page_renders_drive_scope_selector(self):
        cfg = {
            "drama_calendar": {
                "source": ["calendar"],
                "emby_gap_fill": {
                    "base_url": "http://emby",
                    "api_key": "k",
                    "path_prefixes": "/CloudNAS/115open/, /CloudNAS/123/",
                    "duplicate_source_rules": [
                        {"label": "115", "path": "/CloudNAS/115open/"},
                        {"label": "123", "path": "/CloudNAS/123/"},
                        {"label": "光鸭", "path": "/CloudNAS/guangya/"},
                    ],
                },
            }
        }
        with patch.object(app_module, "load_config", return_value=cfg):
            resp = self.client.get("/drama_calendar")
        self.assertEqual(resp.status_code, 200)
        html = resp.get_data(as_text=True)
        self.assertIn('id="dramaDriveScopeBar"', html)
        self.assertIn("统计网盘（可多选）", html)
        self.assertIn('data-drive-label="115"', html)
        self.assertIn('data-drive-label="123"', html)
        self.assertIn("仅 115 + 123", html)
        self.assertIn("全部网盘", html)
        self.assertIn("data-drama-drive-chip", html)
        self.assertIn('name="drama_emby_path_prefixes"', html)

    def test_sync_script_path_allowed_checks_media_sources(self):
        from scripts import update_drama_calendar_env as drama_env

        # 主路径在光鸭，但 MediaSources 里含 115open -> 放行
        ep_ok = {
            "Path": "/media/光鸭/白色黑手党/S01E01.strm",
            "MediaSources": [{"Path": "/media/115open/白色黑手党/S01E01.strm"}],
        }
        # 全部路径均不在 115 -> 拦截
        ep_other = {
            "Path": "/media/光鸭/白色黑手党/S01E02.strm",
            "MediaSources": [{"Path": "/media/123云盘/白色黑手党/S01E02.strm"}],
        }
        self.assertTrue(drama_env._sync_emby_path_allowed(ep_ok, ["/CloudNAS/115open/"]))
        self.assertFalse(drama_env._sync_emby_path_allowed(ep_other, ["/CloudNAS/115open/"]))


if __name__ == "__main__":
    unittest.main()
