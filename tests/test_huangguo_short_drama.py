import json
import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import app.app as app_module
import downloader_module
from app.huangguo_module import (
    HuangguoSeries,
    normalize_category_url,
    parse_category_page,
    parse_detail_cover_url,
    parse_detail_episodes,
    parse_next_page,
    decrypt_cover_bytes,
)


class HuangguoShortDramaParserTestCase(unittest.TestCase):
    def test_huangguo_templates_strip_id_only_for_ai_duanju(self):
        episode = type("Episode", (), {"series_title": "示例剧", "episode_number": 2})()
        clean = app_module._huangguo_output_template("/tmp", episode, strip_site_id=True)
        self.assertTrue(clean.endswith("示例剧 - 第02集.%(ext)s"))
        movie = app_module._huangguo_output_template(
            "/tmp", episode, strip_site_id=True, include_episode=False
        )
        self.assertTrue(movie.endswith("示例剧.%(ext)s"))

    def test_tvshow_nfo_is_created_without_overwriting_existing_metadata(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir)
            created = app_module._ensure_huangguo_tvshow_nfo(str(path), "禁忌 & 召唤")
            self.assertTrue(created)
            nfo = path / "tvshow.nfo"
            self.assertIn("禁忌 &amp; 召唤", nfo.read_text(encoding="utf-8"))
            nfo.write_text("custom", encoding="utf-8")
            app_module._ensure_huangguo_tvshow_nfo(str(path), "其他标题")
            self.assertEqual(nfo.read_text(encoding="utf-8"), "custom")

    def test_tvshow_nfo_is_never_created_at_category_root(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            self.assertEqual(
                app_module._ensure_huangguo_tvshow_nfo(
                    tmpdir,
                    "示例剧",
                    root_save_path=tmpdir,
                ),
                "",
            )
            self.assertFalse((Path(tmpdir) / "tvshow.nfo").exists())

    def test_emby_presence_compares_episode_number_and_movie_title(self):
        series_episode = type("Episode", (), {
            "series_title": "示例剧", "episode_number": 3,
            "category_url": "https://example.test/ai-duanju/",
        })()
        movie = type("Episode", (), {
            "series_title": "AI漫剧 示例", "episode_number": 1,
            "category_url": "https://example.test/ai-manju/",
        })()
        inventory = {
            "enabled": True,
            "available": True,
            "titles": {
                app_module._normalize_title_for_match("示例剧"): {
                    "status": "present", "episodes": {1, 2, 3},
                },
                app_module._normalize_title_for_match("AI漫剧 示例"): {
                    "status": "present", "movie": True,
                },
            },
        }
        self.assertEqual(app_module._huangguo_emby_presence(inventory, series_episode), "present")
        series_episode.episode_number = 4
        self.assertEqual(app_module._huangguo_emby_presence(inventory, series_episode), "missing")
        self.assertEqual(app_module._huangguo_emby_presence(inventory, movie), "present")

    def test_emby_inventory_queries_library_and_records_missing_titles(self):
        episodes = [
            type("Episode", (), {
                "series_title": "示例剧", "episode_number": 1,
                "category_url": "https://example.test/ai-duanju/",
            })(),
            type("Episode", (), {
                "series_title": "缺失剧", "episode_number": 1,
                "category_url": "https://example.test/ai-duanju/",
            })(),
        ]
        config = {"drama_calendar": {"emby_gap_fill": {
            "base_url": "https://emby.example", "api_key": "token",
            "user_id": "admin", "library_ids": "lib1",
        }}}
        cfg = {"emby_compare_enabled": True, "emby_library_ids": "lib1"}

        def fake_request(_base, _token, _path, *, params=None, **_kwargs):
            title = str((params or {}).get("SearchTerm") or "")
            if title == "示例剧":
                return True, {"Items": [{"Type": "Series", "Id": "series-1", "Name": "示例剧"}]}, ""
            return True, {"Items": []}, ""

        with patch.object(app_module, "_emby_resolve_user_id", return_value=("user-1", "")), \
             patch.object(app_module, "_emby_request_json", side_effect=fake_request), \
             patch.object(app_module, "_emby_fetch_episode_items", return_value=([
                 {"Type": "Episode", "IndexNumber": 1, "IsMissing": False, "LocationType": "FileSystem"},
             ], "")):
            inventory = app_module._huangguo_fetch_emby_inventory(config, cfg, episodes)

        self.assertEqual(
            app_module._huangguo_emby_presence(inventory, episodes[0]),
            "present",
        )
        self.assertEqual(
            app_module._huangguo_emby_presence(inventory, episodes[1]),
            "missing",
        )

    def test_huangguo_uses_only_its_own_emby_library_ids(self):
        episodes = [type("Episode", (), {
            "series_title": "独立库短剧", "episode_number": 1,
            "category_url": "https://example.test/ai-duanju/",
        })()]
        config = {"drama_calendar": {"emby_gap_fill": {
            "base_url": "https://emby.example", "api_key": "token",
            "user_id": "admin", "gap_fill_library_ids": "wrong-library",
        }}}
        cfg = {"emby_compare_enabled": True, "emby_library_ids": "hg-library-1,hg-library-2"}
        calls = []

        def fake_request(_base, _token, _path, *, params=None, **_kwargs):
            calls.append(dict(params or {}))
            return True, {"Items": []}, ""

        with patch.object(app_module, "_emby_resolve_user_id", return_value=("user-1", "")), \
             patch.object(app_module, "_emby_request_json", side_effect=fake_request):
            inventory = app_module._huangguo_fetch_emby_inventory(config, cfg, episodes)

        self.assertEqual(inventory["titles"][app_module._normalize_title_for_match("独立库短剧")]["status"], "missing")
        self.assertEqual({item.get("ParentId") for item in calls}, {"hg-library-1", "hg-library-2"})
        self.assertNotIn("wrong-library", {item.get("ParentId") for item in calls})

    def test_huangguo_does_not_fallback_to_general_emby_library(self):
        config = {"drama_calendar": {"emby_gap_fill": {
            "base_url": "https://emby.example", "api_key": "token",
            "user_id": "admin", "gap_fill_library_ids": "general-library",
        }}}
        cfg = {"emby_compare_enabled": True, "emby_library_ids": ""}
        with patch.object(app_module, "_emby_resolve_user_id") as resolve_user:
            settings = app_module._huangguo_emby_compare_config(config, cfg)
        self.assertFalse(settings.get("enabled"))
        self.assertIn("独立", settings.get("reason", ""))
        resolve_user.assert_not_called()

    def test_full_emby_inventory_is_loaded_before_source_comparison(self):
        config = {"drama_calendar": {"emby_gap_fill": {
            "base_url": "https://emby.example", "api_key": "token", "user_id": "admin",
        }}}
        cfg = {"emby_compare_enabled": True, "emby_library_ids": "hg-one,hg-two"}
        calls = []

        def fake_request(_base, _token, path, *, params=None, **_kwargs):
            params = dict(params or {})
            self.assertEqual(path, "/Items")
            calls.append(params)
            rows = []
            if params.get("ParentId") == "hg-one":
                rows = [
                    {"Id": "episode-1", "Type": "Episode", "Name": "第1集", "SeriesName": "神瞳觉醒", "IndexNumber": 1},
                    {"Id": "movie-1", "Type": "Movie", "Name": "美女外妇"},
                    {"Id": "movie-2", "Type": "Movie", "Name": "文件命名短剧 - 第02集"},
                ]
            return True, {"Items": rows, "TotalRecordCount": len(rows)}, ""

        with patch.object(app_module, "_emby_resolve_user_id", return_value=("user-1", "")), \
             patch.object(app_module, "_emby_request_json", side_effect=fake_request):
            inventory = app_module._huangguo_fetch_emby_inventory(config, cfg, None)

        self.assertTrue(inventory["complete"])
        self.assertEqual({call.get("ParentId") for call in calls}, {"hg-one", "hg-two"})
        self.assertTrue(all("SearchTerm" not in call for call in calls))
        series_episode = type("Episode", (), {
            "series_title": "神瞳觉醒", "episode_number": 1,
            "category_url": "https://example.test/ai-duanju/",
        })()
        movie = type("Episode", (), {
            "series_title": "美女外妇", "episode_number": 1,
            "category_url": "https://example.test/ai-manju/",
        })()
        renamed_series = type("Episode", (), {
            "series_title": "文件命名短剧", "episode_number": 2,
            "category_url": "https://example.test/ai-duanju/",
        })()
        self.assertEqual(app_module._huangguo_emby_presence(inventory, series_episode), "present")
        self.assertEqual(app_module._huangguo_emby_presence(inventory, movie), "present")
        self.assertEqual(app_module._huangguo_emby_presence(inventory, renamed_series), "present")

    def test_incomplete_full_emby_inventory_does_not_claim_missing(self):
        config = {"drama_calendar": {"emby_gap_fill": {
            "base_url": "https://emby.example", "api_key": "token", "user_id": "admin",
        }}}
        cfg = {"emby_compare_enabled": True, "emby_library_ids": "working,broken"}

        def fake_request(_base, _token, _path, *, params=None, **_kwargs):
            if (params or {}).get("ParentId") == "broken":
                return False, None, "timeout"
            return True, {"Items": [
                {"Id": "movie-1", "Type": "Movie", "Name": "已存在影片"},
            ], "TotalRecordCount": 1}, ""

        with patch.object(app_module, "_emby_resolve_user_id", return_value=("user-1", "")), \
             patch.object(app_module, "_emby_request_json", side_effect=fake_request):
            inventory = app_module._huangguo_fetch_emby_inventory(config, cfg, None)

        self.assertFalse(inventory["complete"])
        present = type("Episode", (), {
            "series_title": "已存在影片", "episode_number": 1,
            "category_url": "https://example.test/ai-manju/",
        })()
        absent = type("Episode", (), {
            "series_title": "无法确认影片", "episode_number": 1,
            "category_url": "https://example.test/ai-manju/",
        })()
        self.assertEqual(app_module._huangguo_emby_presence(inventory, present), "present")
        self.assertEqual(app_module._huangguo_emby_presence(inventory, absent), "unknown")

    def test_scheduler_reads_emby_before_huangguo_source(self):
        events = []

        def fake_inventory(*_args, **_kwargs):
            events.append("emby")
            return {"enabled": False, "available": False, "titles": {}}

        def fake_fetch(*_args, **_kwargs):
            events.append("source")
            return [], 0, 0, ""

        config = {"huangguo_short_drama": {"enabled": True, "max_episodes": 20}}
        with tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(app_module, "HUANGGUO_SHORT_DRAMA_STATE_FILE", str(Path(tmpdir) / "state.json")), \
             patch.object(app_module, "_huangguo_fetch_emby_inventory", side_effect=fake_inventory), \
             patch.object(app_module, "_fetch_huangguo_short_drama_episodes", side_effect=fake_fetch):
            result = app_module._run_huangguo_short_drama_once(config)

        self.assertEqual(events, ["emby", "source"])
        self.assertEqual(result["downloaded"], 0)

    def test_scheduler_uses_emby_as_authority_over_local_state(self):
        episode = type("Episode", (), {
            "series_id": "12", "series_title": "神瞳觉醒", "episode_number": 1,
            "url": "https://example.test/video/12/", "title": "神瞳觉醒 第1集",
        })()
        config = {"huangguo_short_drama": {"enabled": True, "max_episodes": 20, "retry_count": 0}}
        inventory_missing = {
            "enabled": True, "available": True,
            "titles": {app_module._normalize_title_for_match("神瞳觉醒"): {
                "status": "missing", "episodes": set(),
            }},
        }
        inventory_present = {
            "enabled": True, "available": True,
            "titles": {app_module._normalize_title_for_match("神瞳觉醒"): {
                "status": "present", "episodes": {1},
            }},
        }
        with tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(app_module, "HUANGGUO_SHORT_DRAMA_STATE_FILE", str(Path(tmpdir) / "state.json")), \
             patch.object(app_module, "_fetch_huangguo_short_drama_episodes", return_value=([episode], 1, 1, "")), \
             patch.object(app_module, "_resolve_huangguo_save_path", return_value=tmpdir), \
             patch.object(app_module, "_huangguo_fetch_emby_inventory", return_value=inventory_missing), \
             patch.object(downloader_module.Downloader, "download_video", return_value=str(Path(tmpdir) / "retry.mp4")) as download_mock:
            Path(tmpdir, "retry.mp4").write_bytes(b"ok")
            Path(tmpdir, "state.json").write_text(json.dumps({"downloaded": {
                episode.url: {"path": str(Path(tmpdir) / "old.mp4")}
            }}), encoding="utf-8")
            result = app_module._run_huangguo_short_drama_once(config)
            self.assertEqual(result["downloaded"], 1)
            download_mock.assert_called_once()

        # Emby reports the episode as present, but the recorded local path no
        # longer exists (e.g. the file was removed from the 115 mount).  The
        # missing file must win over the stale Emby row and trigger a re-download.
        with tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(app_module, "HUANGGUO_SHORT_DRAMA_STATE_FILE", str(Path(tmpdir) / "state.json")), \
             patch.object(app_module, "_fetch_huangguo_short_drama_episodes", return_value=([episode], 1, 1, "")), \
             patch.object(app_module, "_resolve_huangguo_save_path", return_value=tmpdir), \
             patch.object(app_module, "_huangguo_fetch_emby_inventory", return_value=inventory_present), \
             patch.object(downloader_module.Downloader, "download_video") as download_mock:
            def _fake_download(*args, **kwargs):
                out = Path(tmpdir) / "retry.mp4"
                out.write_bytes(b"ok")
                return str(out)
            download_mock.side_effect = _fake_download
            Path(tmpdir, "state.json").write_text(json.dumps({"downloaded": {
                episode.url: {"path": str(Path(tmpdir) / "old.mp4")}
            }}), encoding="utf-8")
            result = app_module._run_huangguo_short_drama_once(config)
            self.assertEqual(result["downloaded"], 1)
            self.assertEqual(result["skipped"], 0)
            download_mock.assert_called_once()

        # When the recorded path still exists, Emby remains authoritative and
        # the episode is skipped without re-downloading.
        with tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(app_module, "HUANGGUO_SHORT_DRAMA_STATE_FILE", str(Path(tmpdir) / "state.json")), \
             patch.object(app_module, "_fetch_huangguo_short_drama_episodes", return_value=([episode], 1, 1, "")), \
             patch.object(app_module, "_resolve_huangguo_save_path", return_value=tmpdir), \
             patch.object(app_module, "_huangguo_fetch_emby_inventory", return_value=inventory_present), \
             patch.object(downloader_module.Downloader, "download_video") as download_mock:
            existing = Path(tmpdir) / "still-there.mp4"
            existing.write_bytes(b"present")
            Path(tmpdir, "state.json").write_text(json.dumps({"downloaded": {
                episode.url: {"path": str(existing)}
            }}), encoding="utf-8")
            result = app_module._run_huangguo_short_drama_once(config)
            self.assertEqual(result["downloaded"], 0)
            self.assertEqual(result["skipped"], 1)
            download_mock.assert_not_called()

    def test_scheduler_keeps_local_file_when_emby_indexing_lags(self):
        episode = type("Episode", (), {
            "series_id": "13", "series_title": "同步中的剧", "episode_number": 1,
            "url": "https://example.test/video/13/", "title": "同步中的剧 第1集",
        })()
        config = {"huangguo_short_drama": {"enabled": True, "max_episodes": 20, "retry_count": 0}}
        inventory_missing = {
            "enabled": True,
            "available": True,
            "titles": {app_module._normalize_title_for_match("同步中的剧"): {
                "status": "missing", "episodes": set(),
            }},
        }
        with tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(app_module, "HUANGGUO_SHORT_DRAMA_STATE_FILE", str(Path(tmpdir) / "state.json")), \
             patch.object(app_module, "_fetch_huangguo_short_drama_episodes", return_value=([episode], 1, 1, "")), \
             patch.object(app_module, "_resolve_huangguo_save_path", return_value=tmpdir), \
             patch.object(app_module, "_huangguo_fetch_emby_inventory", return_value=inventory_missing), \
             patch.object(downloader_module.Downloader, "download_video") as download_mock:
            existing = Path(tmpdir) / "同步中的剧 第01集.mp4"
            existing.write_bytes(b"already downloaded")
            Path(tmpdir, "state.json").write_text(json.dumps({"downloaded": {
                episode.url: {"path": str(existing)}
            }}), encoding="utf-8")
            result = app_module._run_huangguo_short_drama_once(config)

        self.assertEqual(result["downloaded"], 0)
        self.assertEqual(result["skipped"], 1)
        download_mock.assert_not_called()

    def test_category_parser_uses_latest_card_order_and_deduplicates(self):
        body = '''
        <div class="hg-drama-card" data-track-id="3555" data-track-title="第一部"><a href="/detail/3555/">A</a></div>
        <div class="hg-drama-card" data-track-id="3524" data-track-title="第二部"><a href="/detail/3524/">B</a></div>
        <div class="hg-drama-card" data-track-id="3555" data-track-title="重复"><a href="/detail/3555/">A</a></div>
        '''
        entries = parse_category_page(body, "https://example.test/ai-duanju/")
        self.assertEqual([(item.series_id, item.title) for item in entries], [
            ("3555", "第一部"), ("3524", "第二部")
        ])
        self.assertEqual(entries[0].detail_url, "https://example.test/detail/3555/")

    def test_detail_parser_extracts_and_sorts_all_episodes(self):
        series = HuangguoSeries("12", "神瞳觉醒", "https://example.test/detail/12/")
        body = '''
        <title>神瞳觉醒 第一季</title>
        <div data-episode-panel>
          <a href="/video/12/ep-2/" data-ep-id="2">02</a>
          <a href="/video/12/" data-ep-id="1">01</a>
          <a href="/video/12/ep-2/" data-ep-id="2">重复</a>
        </div>
        '''
        episodes = parse_detail_episodes(body, series.detail_url, series)
        self.assertEqual([episode.episode_number for episode in episodes], [1, 2])
        self.assertEqual(episodes[1].url, "https://example.test/video/12/ep-2/")
        self.assertEqual(episodes[1].title, "神瞳觉醒 第2集")

    def test_detail_parser_accepts_ep_id_before_href_attribute_order(self):
        # 2026-12 site markup: <a class="hg-web-play__ep" data-ep-id="2" href="...">
        series = HuangguoSeries("9870", "黄豆高中", "https://example.test/detail/9870/")
        body = '''
        <a class="hg-web-play__ep is-active" data-ep-id="1" href="/video/9870/">1</a>
        <a class="hg-web-play__ep" data-ep-id="2" href="/video/9870/ep-2/">2</a>
        <a class="hg-web-play__ep" data-ep-id="3" href="/video/9870/ep-3/">3</a>
        '''
        episodes = parse_detail_episodes(body, series.detail_url, series)
        self.assertEqual([episode.episode_number for episode in episodes], [1, 2, 3])
        self.assertEqual(episodes[2].url, "https://example.test/video/9870/ep-3/")

    def test_category_parser_reads_episode_badge_without_data_ep_base(self):
        # 2026-12 site markup: badge text only, no data-ep-base attribute.
        body = '''
        <div class="hg-drama-card" data-track-id="9870" data-track-title="黄豆高中">
          <span class="hg-drama-card__episode">更新至8集</span>
        </div>
        <div class="hg-drama-card" data-track-id="8813" data-track-title="别有用心的姐夫">
          <span class="hg-drama-card__episode">全21集</span>
        </div>
        '''
        entries = parse_category_page(body, "https://example.test/ai-duanju/")
        self.assertEqual([item.latest_episode for item in entries], [8, 21])

    def test_detail_parser_treats_ai_huanlian_video_as_single_episode(self):
        series = HuangguoSeries(
            "3564",
            "AI换脸 示例视频",
            "https://example.test/detail/3564/",
        )
        body = '''
        <title>AI换脸 示例视频 - 短剧视频在线观看</title>
        <a class="hg-web-detail__play" href="/video/3564/">立即播放</a>
        <a href="/video/985/?from=3564">相关视频</a>
        '''
        episodes = parse_detail_episodes(body, series.detail_url, series)
        self.assertEqual(len(episodes), 1)
        self.assertEqual(episodes[0].episode_number, 1)
        self.assertEqual(episodes[0].url, "https://example.test/video/3564/")
        self.assertEqual(episodes[0].title, "AI换脸 示例视频")

    def test_detail_cover_parser_prefers_title_matching_lazy_image(self):
        body = '''
        <meta property="og:image" content="https://expose.example/empty.jpg">
        <img src="/static/web/images/cover-placeholder.png" data-src="https://pic.example/wrong.jpg" alt="其他剧" width="374" height="420">
        <img src="/static/web/images/cover-placeholder.png" data-src="https://pic.example/right.jpg?auth_key=abc" alt="神瞳觉醒" width="190" height="285">
        '''
        self.assertEqual(
            parse_detail_cover_url(body, "https://example.test/detail/12/", "神瞳觉醒"),
            "https://pic.example/right.jpg?auth_key=abc",
        )

    def test_invalid_category_url_is_rejected(self):
        with self.assertRaises(ValueError):
            normalize_category_url("ftp://example.test/ai-duanju/")

    def test_alias_host_links_are_rewritten_to_canonical(self):
        # The site's own category pages link details/pagination through an
        # alias host (huangguodrama.io) that resolves to a slower edge and
        # intermittently fails DNS.  Every URL derived via _absolute must be
        # rewritten to the canonical host.
        self.assertEqual(
            parse_next_page(
                '<link rel="next" href="https://huangguodrama.io/ai-duanju/2/"/>',
                "https://huangguoai.io/ai-duanju/",
            ),
            "https://huangguoai.io/ai-duanju/2/",
        )
        cards = parse_category_page(
            '<a data-track-id="5931" data-track-title="示例剧"></a>',
            "https://huangguodrama.io/ai-duanju/2/",
        )
        self.assertEqual(cards[0].detail_url, "https://huangguoai.io/detail/5931/")

    def test_decrypt_cover_bytes_handles_plain_and_cdn_encrypted_jpeg(self):
        from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
        from app.huangguo_module import _COVER_AES_IV, _COVER_AES_KEY

        plain = b"\xff\xd8\xff" + b"jpeg-data"
        self.assertEqual(decrypt_cover_bytes(plain), plain)
        padded = plain + bytes([4]) * 4
        encryptor = Cipher(algorithms.AES(_COVER_AES_KEY), modes.CBC(_COVER_AES_IV)).encryptor()
        encrypted = encryptor.update(padded) + encryptor.finalize()
        self.assertEqual(decrypt_cover_bytes(encrypted), plain)


class HuangguoShortDramaSchedulerTestCase(unittest.TestCase):
    def setUp(self):
        # Keep scheduler tests isolated from the application's persistent log.
        self._log_tmpdir = tempfile.TemporaryDirectory()
        self._log_patch = patch.object(
            app_module,
            "HUANGGUO_SHORT_DRAMA_LOG_FILE",
            str(Path(self._log_tmpdir.name) / "huangguo_short_drama.log"),
        )
        self._log_patch.start()
        self.addCleanup(self._log_patch.stop)
        self.addCleanup(self._log_tmpdir.cleanup)

    def test_extension_config_saves_huangguo_settings(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            config_path = Path(tmpdir) / "config.json"
            config_path.write_text(json.dumps({"telegram": {}, "drama_calendar": {}}), encoding="utf-8")
            client = app_module.app.test_client()
            with client.session_transaction() as session:
                session["logged_in"] = True
            with patch.object(app_module, "CONFIG_FILE", str(config_path)), \
                 patch.object(app_module, "_ensure_huangguo_short_drama_scheduler_started"):
                response = client.post("/extension_config", data={
                    "action": "update_huangguo_short_drama",
                    "huangguo_short_drama_enabled": "on",
                    "huangguo_short_drama_category_url": "https://example.test/ai-duanju",
                    "huangguo_short_drama_interval_minutes": "15",
                    "huangguo_short_drama_max_pages": "2",
                    "huangguo_short_drama_max_series": "8",
                    "huangguo_short_drama_max_episodes": "12",
                    "huangguo_short_drama_save_path": "/downloads/huangguo",
                    "huangguo_short_drama_quality_mode": "fast_compatible",
                    "huangguo_short_drama_timeout_seconds": "30",
                    "huangguo_short_drama_retry_count": "1",
                    "huangguo_short_drama_incremental_only": "on",
                })
            self.assertEqual(response.status_code, 302)
            saved = json.loads(config_path.read_text(encoding="utf-8"))
            cfg = saved["huangguo_short_drama"]
            self.assertTrue(cfg["enabled"])
            self.assertEqual(cfg["category_url"], "https://example.test/ai-duanju/")
            self.assertEqual(cfg["interval_minutes"], 15)
            self.assertEqual(cfg["max_pages"], 2)
            self.assertEqual(cfg["max_episodes"], 12)
            self.assertEqual(cfg["quality_mode"], "fast_compatible")
            self.assertTrue(cfg["incremental_only"])

    def test_unified_huangguo_config_defaults_to_active_two_categories(self):
        cfg = app_module._normalize_huangguo_short_drama_config({})
        self.assertEqual(
            cfg["category_urls"],
            [
                "https://huangguoai.io/ai-duanju/",
                "https://huangguoai.io/ai-manju/",
            ],
        )
        self.assertEqual(list(cfg["enabled_categories"]), ["duanju", "manju"])
        self.assertNotIn("huanlian", cfg["category_save_paths"])
        self.assertNotIn("mogai", cfg["category_save_paths"])

    def test_retired_huanlian_and_mogai_urls_are_stripped_on_normalize(self):
        cfg = app_module._normalize_huangguo_short_drama_config({
            "enabled_categories": ["duanju", "huanlian", "mogai", "manju"],
            "category_urls": [
                "https://huangguoai.io/ai-duanju/",
                "https://huangguoai.io/ai-huanlian/",
                "https://huangguoai.io/ai-mogai/",
                "https://huangguoai.io/ai-manju/",
            ],
        })
        self.assertEqual(list(cfg["enabled_categories"]), ["duanju", "manju"])
        self.assertEqual(
            cfg["category_urls"],
            [
                "https://huangguoai.io/ai-duanju/",
                "https://huangguoai.io/ai-manju/",
            ],
        )

    def test_legacy_frmdvopen_host_is_migrated_to_current_domain(self):
        cfg = app_module._normalize_huangguo_short_drama_config({
            "enabled_categories": ["duanju"],
            "category_urls": ["https://db6sgy.frmdvopen.cc/ai-duanju/"],
        })
        self.assertEqual(cfg["category_urls"], ["https://huangguoai.io/ai-duanju/"])
        self.assertEqual(cfg["category_url"], "https://huangguoai.io/ai-duanju/")

    def test_manju_is_a_builtin_category(self):
        self.assertIn("manju", app_module.HUANGGUO_CATEGORY_KEYS)
        self.assertEqual(app_module.HUANGGUO_CATEGORY_LABELS["manju"], "AI 成人漫剧")
        self.assertEqual(
            app_module.HUANGGUO_BUILTIN_CATEGORY_URLS["manju"],
            "https://huangguoai.io/ai-manju/",
        )
        self.assertEqual(
            app_module._huangguo_category_key("https://huangguoai.io/ai-manju/"),
            "manju",
        )
        self.assertEqual(
            app_module._huangguo_category_label("https://huangguoai.io/ai-manju/"),
            "黄果AI成人漫剧",
        )

    def test_extension_config_saves_unified_huangguo_category_urls(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            config_path = Path(tmpdir) / "config.json"
            config_path.write_text(json.dumps({"telegram": {}, "drama_calendar": {}}), encoding="utf-8")
            client = app_module.app.test_client()
            with client.session_transaction() as session:
                session["logged_in"] = True
            with patch.object(app_module, "CONFIG_FILE", str(config_path)), \
                 patch.object(app_module, "_ensure_huangguo_short_drama_scheduler_started"):
                response = client.post("/extension_config", data={
                    "action": "update_huangguo_short_drama",
                    "huangguo_short_drama_enabled": "on",
                    "huangguo_short_drama_category_urls": "https://example.test/ai-manju\nhttps://example.test/ai-huanlian\nhttps://example.test/ai-mogai",
                    "huangguo_short_drama_interval_minutes": "60",
                    "huangguo_short_drama_max_pages": "1",
                    "huangguo_short_drama_max_series": "4",
                    "huangguo_short_drama_max_episodes": "4",
                    "huangguo_short_drama_save_path": "/downloads/huangguo",
                    "huangguo_short_drama_quality_mode": "balanced_hd",
                    "huangguo_short_drama_timeout_seconds": "25",
                    "huangguo_short_drama_retry_count": "1",
                })
            self.assertEqual(response.status_code, 302)
            saved = json.loads(config_path.read_text(encoding="utf-8"))
            self.assertEqual(
                saved["huangguo_short_drama"]["category_urls"],
                [
                    "https://example.test/ai-manju/",
                    # Both active columns are selected by default, so missing
                    # duanju is healed on the same custom domain while retired
                    # ai-huanlian / ai-mogai URLs are stripped.
                    "https://example.test/ai-duanju/",
                ],
            )
            self.assertEqual(saved["huangguo_short_drama"]["category_url"], "https://example.test/ai-manju/")

    def test_extension_config_saves_independent_category_save_paths(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            config_path = Path(tmpdir) / "config.json"
            config_path.write_text(json.dumps({"telegram": {}, "drama_calendar": {}}), encoding="utf-8")
            client = app_module.app.test_client()
            with client.session_transaction() as session:
                session["logged_in"] = True
            with patch.object(app_module, "CONFIG_FILE", str(config_path)), \
                 patch.object(app_module, "_ensure_huangguo_short_drama_scheduler_started"):
                response = client.post("/extension_config", data={
                    "action": "update_huangguo_short_drama",
                    "huangguo_short_drama_enabled": "on",
                    "huangguo_short_drama_category_urls": "https://example.test/ai-duanju\nhttps://example.test/ai-manju",
                    "huangguo_short_drama_save_path": "/downloads/huangguo",
                    "huangguo_short_drama_save_path_duanju": "/downloads/duanju",
                })
            self.assertEqual(response.status_code, 302)
            saved = json.loads(config_path.read_text(encoding="utf-8"))
            self.assertEqual(saved["huangguo_short_drama"]["category_save_paths"], {
                "duanju": "/downloads/duanju",
                # 未提交的栏目回退到默认保存目录
                "manju": "/downloads/huangguo",
            })

    def test_huangguo_episode_save_path_uses_category_specific_directory(self):
        cfg = app_module._normalize_huangguo_short_drama_config({
            "save_path": "/downloads/all",
            "category_save_paths": {
                "duanju": "/downloads/duanju",
                "manju": "/downloads/manju",
            },
        })
        episode = type("Episode", (), {
            "category_url": "https://huangguoai.io/ai-manju/",
        })()
        with patch.object(app_module, "_resolve_huangguo_save_path", side_effect=lambda value: value["save_path"]):
            self.assertEqual(app_module._resolve_huangguo_episode_save_path(cfg, episode), "/downloads/manju")

    def test_unified_fetch_interleaves_all_huangguo_categories(self):
        cfg = app_module._normalize_huangguo_short_drama_config({"max_pages": 1, "max_series": 1})
        category_data = {
            "ai-duanju": ("101", "短剧示例"),
            "ai-manju": ("404", "漫剧示例"),
        }

        def fake_get(url, **_kwargs):
            if "/detail/" in url:
                series_id = next(
                    value[0] for value in category_data.values() if f"/detail/{value[0]}/" in url
                )
                title = next(value[1] for value in category_data.values() if value[0] == series_id)
                body = f'<title>{title}</title><a href="/video/{series_id}/">立即播放</a>'
                return type("Response", (), {"status_code": 200, "text": body})()
            for slug, (series_id, title) in category_data.items():
                if f"/{slug}/" in url:
                    body = f'<div data-track-id="{series_id}" data-track-title="{title}"><a href="/detail/{series_id}/">x</a></div>'
                    return type("Response", (), {"status_code": 200, "text": body})()
            raise AssertionError(f"unexpected URL: {url}")

        with patch.object(app_module, "_requests_get", side_effect=fake_get):
            episodes, pages, series_count, error = app_module._fetch_huangguo_short_drama_episodes(
                {}, cfg
            )
        self.assertEqual((pages, series_count, error), (2, 2, ""))
        self.assertEqual([episode.series_id for episode in episodes], ["101", "404"])

    def test_scheduler_downloads_only_new_episodes_and_persists_state(self):
        episode = type("Episode", (), {
            "series_id": "12", "series_title": "神瞳觉醒", "episode_number": 1,
            "url": "https://example.test/video/12/", "title": "神瞳觉醒 第1集",
        })()
        config = {
            "huangguo_short_drama": {
                "enabled": True,
                "category_url": "https://example.test/ai-duanju/",
                "max_pages": 1,
                "max_series": 20,
                "max_episodes": 20,
                "save_path": "downloads/test-huangguo",
                "retry_count": 0,
            }
        }
        with tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(app_module, "HUANGGUO_SHORT_DRAMA_STATE_FILE", str(Path(tmpdir) / "state.json")), \
             patch.object(app_module, "_fetch_huangguo_short_drama_episodes", return_value=([episode], 1, 1, "")), \
             patch.object(app_module, "_resolve_huangguo_save_path", return_value=tmpdir), \
             patch.object(downloader_module.Downloader, "download_video", return_value=str(Path(tmpdir) / "episode.mp4")) as download_mock:
            Path(tmpdir, "episode.mp4").write_bytes(b"ok")
            stale_marker = Path(tmpdir) / "神瞳觉醒" / ".huangguo-video-missing"
            stale_marker.parent.mkdir(parents=True, exist_ok=True)
            stale_marker.touch()
            result = app_module._run_huangguo_short_drama_once(config)
            self.assertEqual(result["downloaded"], 1)
            self.assertEqual(result["failed"], 0)
            self.assertEqual(download_mock.call_count, 1)
            self.assertEqual(download_mock.call_args.kwargs["http_headers"]["Referer"], episode.url)
            self.assertIn("神瞳觉醒 - 第01集", download_mock.call_args.kwargs["outtmpl_override"])
            self.assertTrue(download_mock.call_args.args[1].endswith("神瞳觉醒"))
            self.assertFalse((Path(tmpdir) / "神瞳觉醒" / ".huangguo-downloading.part").exists())
            self.assertFalse(stale_marker.exists())
            saved = json.loads(Path(tmpdir, "state.json").read_text(encoding="utf-8"))
            self.assertIn("video/12", saved["downloaded"])
            self.assertEqual(saved["downloaded"]["video/12"]["url"], episode.url)

            second = app_module._run_huangguo_short_drama_once(config)
            self.assertEqual(second["downloaded"], 0)
            self.assertEqual(second["skipped"], 1)
            self.assertEqual(download_mock.call_count, 1)

    def test_scheduler_publishes_progress_and_logs_download_start(self):
        episode = type("Episode", (), {
            "series_id": "12", "series_title": "神瞳觉醒", "episode_number": 1,
            "url": "https://example.test/video/12/", "title": "神瞳觉醒 第1集",
        })()
        config = {"huangguo_short_drama": {
            "enabled": True, "category_url": "https://example.test/ai-duanju/",
            "max_episodes": 20, "save_path": "downloads/test-huangguo", "retry_count": 0,
        }}

        def fake_download(*_args, **kwargs):
            callback = kwargs["progress_callback"]
            callback({"status": "downloading", "_percent_str": "42.0%", "downloaded_bytes": 42, "total_bytes": 100, "_speed_str": "1MiB/s", "_eta_str": "00:01"})
            output = Path(tmpdir) / "episode.mp4"
            output.write_bytes(b"ok")
            callback({"status": "finished", "_percent_str": "100%"})
            return str(output)

        with tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(app_module, "HUANGGUO_SHORT_DRAMA_STATE_FILE", str(Path(tmpdir) / "state.json")), \
             patch.object(app_module, "_fetch_huangguo_short_drama_episodes", return_value=([episode], 1, 1, "")), \
             patch.object(app_module, "_resolve_huangguo_save_path", return_value=tmpdir), \
             patch.object(downloader_module.Downloader, "download_video", side_effect=fake_download):
            result = app_module._run_huangguo_short_drama_once(config)

        self.assertEqual(result["downloaded"], 1)
        state = app_module.get_huangguo_short_drama_state()
        self.assertEqual(state["progress"]["phase"], "completed")
        self.assertEqual(state["progress"]["processed"], 1)
        self.assertEqual(state["progress"]["completed"], 1)
        self.assertEqual(state["progress"]["current_percent"], 100.0)
        log_text = Path(self._log_tmpdir.name, "huangguo_short_drama.log").read_text(encoding="utf-8")
        self.assertIn("黄果短剧开始下载", log_text)
        self.assertIn("黄果短剧下载进度", log_text)

    def test_cleanup_stale_empty_markers_keeps_recent_and_partial(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            old_empty = root / "old-empty"
            recent = root / "recent"
            partial = root / "partial"
            for path in (old_empty, recent, partial):
                path.mkdir()
                (path / ".huangguo-downloading.part").touch()
            (partial / "video.mp4.part").write_bytes(b"partial")
            import os, time
            old_ts = time.time() - 3600
            os.utime(old_empty / ".huangguo-downloading.part", (old_ts, old_ts))
            removed = app_module._cleanup_stale_huangguo_markers(
                {"save_path": tmpdir, "category_save_paths": {}}, max_age_seconds=600
            )
            self.assertEqual(removed, 1)
            self.assertFalse((old_empty / ".huangguo-downloading.part").exists())
            self.assertTrue((recent / ".huangguo-downloading.part").exists())
            self.assertTrue((partial / ".huangguo-downloading.part").exists())

    def test_scheduler_downloads_series_cover_as_poster_jpg(self):
        from PIL import Image

        image_buffer = io.BytesIO()
        Image.new("RGB", (190, 285), (20, 40, 80)).save(image_buffer, format="JPEG")
        episode = type("Episode", (), {
            "series_id": "12", "series_title": "神瞳觉醒", "episode_number": 1,
            "url": "https://example.test/video/12/", "title": "神瞳觉醒 第1集",
            "cover_url": "https://pic.example/cover.jpg?auth_key=abc",
        })()
        config = {"huangguo_short_drama": {"enabled": True, "max_episodes": 20}}
        fake_response = type("Response", (), {"status_code": 200, "content": image_buffer.getvalue()})()
        with tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(app_module, "HUANGGUO_SHORT_DRAMA_STATE_FILE", str(Path(tmpdir) / "state.json")), \
             patch.object(app_module, "_fetch_huangguo_short_drama_episodes", return_value=([episode], 1, 1, "")), \
             patch.object(app_module, "_resolve_huangguo_save_path", return_value=tmpdir), \
             patch.object(app_module, "_requests_get", return_value=fake_response), \
             patch.object(downloader_module.Downloader, "download_video", return_value=""):
            result = app_module._run_huangguo_short_drama_once(config)
            poster = Path(tmpdir) / "神瞳觉醒" / "poster.jpg"
            self.assertEqual(result["covers_downloaded"], 1)
            self.assertTrue(poster.is_file())
            self.assertTrue((poster.parent / "tvshow.nfo").is_file())
            # A failed attempt is retryable through the state/index, but the
            # active-run marker must not remain after the task has finished;
            # the persistent video-missing marker keeps this poster out of
            # file synchronization until a retry produces the video.
            self.assertFalse((poster.parent / ".huangguo-downloading.part").exists())
            self.assertTrue((poster.parent / ".huangguo-video-missing").exists())
            with Image.open(poster) as image:
                self.assertEqual(image.size, (190, 285))

    def test_scheduler_does_not_write_tvshow_nfo_when_series_path_is_root(self):
        episode = type("Episode", (), {
            "series_id": "12", "series_title": "神瞳觉醒", "episode_number": 1,
            "url": "https://example.test/video/12/", "title": "神瞳觉醒 第1集",
        })()
        config = {"huangguo_short_drama": {"enabled": True, "max_episodes": 20, "retry_count": 0}}
        with tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(app_module, "HUANGGUO_SHORT_DRAMA_STATE_FILE", str(Path(tmpdir) / "state.json")), \
             patch.object(app_module, "_fetch_huangguo_short_drama_episodes", return_value=([episode], 1, 1, "")), \
             patch.object(app_module, "_resolve_huangguo_save_path", return_value=tmpdir), \
             patch.object(app_module, "_resolve_huangguo_series_save_path", return_value=tmpdir), \
             patch.object(downloader_module.Downloader, "download_video", return_value=str(Path(tmpdir) / "video.mp4")):
            Path(tmpdir, "video.mp4").write_bytes(b"ok")
            result = app_module._run_huangguo_short_drama_once(config)

            self.assertEqual(result["downloaded"], 1)
            self.assertFalse((Path(tmpdir) / "tvshow.nfo").exists())

    def test_scheduler_migrates_old_numeric_filename_to_series_filename(self):
        episode = type("Episode", (), {
            "series_id": "12", "series_title": "神瞳觉醒", "episode_number": 3,
            "url": "https://example.test/video/12/ep-3/", "title": "神瞳觉醒 第3集",
        })()
        config = {"huangguo_short_drama": {"enabled": True, "max_episodes": 20}}
        with tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(app_module, "HUANGGUO_SHORT_DRAMA_STATE_FILE", str(Path(tmpdir) / "state.json")), \
             patch.object(app_module, "_fetch_huangguo_short_drama_episodes", return_value=([episode], 1, 1, "")), \
             patch.object(app_module, "_resolve_huangguo_save_path", return_value=tmpdir), \
             patch.object(downloader_module.Downloader, "download_video") as download_mock:
            old_path = Path(tmpdir) / "3 [ep-3].mp4"
            old_path.write_bytes(b"ok")
            Path(tmpdir, "state.json").write_text(json.dumps({"downloaded": {
                episode.url: {"path": str(old_path)}
            }}), encoding="utf-8")
            result = app_module._run_huangguo_short_drama_once(config)
            self.assertEqual(result["skipped"], 1)
            self.assertFalse(old_path.exists())
            target = Path(tmpdir) / "神瞳觉醒" / "神瞳觉醒 - 第03集.mp4"
            self.assertTrue(target.exists())
            saved = json.loads(Path(tmpdir, "state.json").read_text(encoding="utf-8"))
            self.assertEqual(saved["downloaded"]["video/12/ep-3"]["path"], str(target))
            download_mock.assert_not_called()

    def test_incremental_only_retries_recorded_episode_when_file_is_missing(self):
        episode = type("Episode", (), {
            "series_id": "12", "series_title": "神瞳觉醒", "episode_number": 4,
            "url": "https://example.test/video/12/ep-4/", "title": "神瞳觉醒 第4集",
        })()
        config = {"huangguo_short_drama": {"enabled": True, "max_episodes": 20, "incremental_only": True}}
        with tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(app_module, "HUANGGUO_SHORT_DRAMA_STATE_FILE", str(Path(tmpdir) / "state.json")), \
             patch.object(app_module, "_fetch_huangguo_short_drama_episodes", return_value=([episode], 1, 1, "")), \
             patch.object(app_module, "_resolve_huangguo_save_path", return_value=tmpdir), \
             patch.object(downloader_module.Downloader, "download_video", return_value=str(Path(tmpdir) / "retry.mp4")) as download_mock:
            missing_path = Path(tmpdir) / "神瞳觉醒" / "神瞳觉醒 - 第04集 [ep-4].mp4"
            Path(tmpdir, "state.json").write_text(json.dumps({"downloaded": {
                episode.url: {"path": str(missing_path), "finished_at": "2026-08-31 12:00:00"}
            }}), encoding="utf-8")
            Path(tmpdir, "retry.mp4").write_bytes(b"ok")
            result = app_module._run_huangguo_short_drama_once(config)

            self.assertEqual(result["downloaded"], 1)
            self.assertEqual(result["skipped"], 0)
            download_mock.assert_called_once()
            saved = json.loads(Path(tmpdir, "state.json").read_text(encoding="utf-8"))
            self.assertEqual(saved["downloaded"]["video/12/ep-4"]["path"], str(Path(tmpdir) / "retry.mp4"))

    def test_downloaded_records_migrate_to_host_independent_keys(self):
        episode = type("Episode", (), {
            "series_id": "12", "series_title": "神瞳觉醒", "episode_number": 4,
            "url": "https://new-host.example/video/12/ep-4/", "title": "神瞳觉醒 第4集",
        })()
        config = {"huangguo_short_drama": {"enabled": True, "max_episodes": 20, "incremental_only": True}}
        with tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(app_module, "HUANGGUO_SHORT_DRAMA_STATE_FILE", str(Path(tmpdir) / "state.json")), \
             patch.object(app_module, "_fetch_huangguo_short_drama_episodes", return_value=([episode], 1, 1, "")), \
             patch.object(app_module, "_resolve_huangguo_save_path", return_value=tmpdir), \
             patch.object(downloader_module.Downloader, "download_video") as download_mock:
            existing_path = Path(tmpdir) / "神瞳觉醒" / "神瞳觉醒 - 第04集.mp4"
            existing_path.parent.mkdir(parents=True, exist_ok=True)
            existing_path.write_bytes(b"ok")
            Path(tmpdir, "state.json").write_text(json.dumps({"downloaded": {
                "https://old-host-a.example/video/12/ep-4/": {
                    "path": "/gone/missing.mp4", "finished_at": "2026-08-31 12:00:00"
                },
                "https://old-host-b.example/video/12/ep-4/": {
                    "path": str(existing_path), "finished_at": "2026-08-30 12:00:00"
                },
            }}), encoding="utf-8")
            result = app_module._run_huangguo_short_drama_once(config)

            self.assertEqual(result["downloaded"], 0)
            self.assertEqual(result["skipped"], 1)
            download_mock.assert_not_called()
            saved = json.loads(Path(tmpdir, "state.json").read_text(encoding="utf-8"))
            self.assertEqual(list(saved["downloaded"].keys()), ["video/12/ep-4"])
            self.assertEqual(saved["downloaded"]["video/12/ep-4"]["path"], str(existing_path))

    def _emby_inventory_with_path(self, title: str, number: int, path: str):
        return {
            "enabled": True, "available": True, "complete": True,
            "titles": {
                app_module._normalize_title_for_match(title): {
                    "status": "present", "episodes": {number},
                    "episode_paths": {number: path}, "movie": False, "movie_path": "",
                    "error": "",
                }
            },
        }

    def test_emby_present_with_library_file_on_disk_skips_redownload(self):
        episode = type("Episode", (), {
            "series_id": "12", "series_title": "神瞳觉醒", "episode_number": 1,
            "url": "https://example.test/video/12/", "title": "神瞳觉醒 第1集",
            "cover_url": "", "category_url": "",
        })()
        config = {"huangguo_short_drama": {"enabled": True, "max_episodes": 20, "retry_count": 0}}
        with tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(app_module, "HUANGGUO_SHORT_DRAMA_STATE_FILE", str(Path(tmpdir) / "state.json")), \
             patch.object(app_module, "_fetch_huangguo_short_drama_episodes", return_value=([episode], 1, 1, "")), \
             patch.object(app_module, "_resolve_huangguo_save_path", return_value=tmpdir), \
             patch.object(downloader_module.Downloader, "download_video") as download_mock:
            library_file = Path(tmpdir) / "emby-lib" / "神瞳觉醒 - 第01集.strm"
            library_file.parent.mkdir(parents=True, exist_ok=True)
            library_file.write_text("stream", encoding="utf-8")
            staging_file = Path(tmpdir) / "staging.mp4"
            Path(tmpdir, "state.json").write_text(json.dumps({"downloaded": {
                episode.url: {"path": str(staging_file), "finished_at": "2026-08-31 12:00:00"}
            }}), encoding="utf-8")
            inventory = self._emby_inventory_with_path("神瞳觉醒", 1, str(library_file))
            with patch.object(app_module, "_huangguo_fetch_emby_inventory", return_value=inventory):
                result = app_module._run_huangguo_short_drama_once(config)

            self.assertEqual(result["downloaded"], 0)
            self.assertEqual(result["skipped"], 1)
            download_mock.assert_not_called()

    def test_emby_present_with_library_file_gone_redownloads(self):
        episode = type("Episode", (), {
            "series_id": "12", "series_title": "神瞳觉醒", "episode_number": 1,
            "url": "https://example.test/video/12/", "title": "神瞳觉醒 第1集",
            "cover_url": "", "category_url": "",
        })()
        config = {"huangguo_short_drama": {"enabled": True, "max_episodes": 20, "retry_count": 0}}
        with tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(app_module, "HUANGGUO_SHORT_DRAMA_STATE_FILE", str(Path(tmpdir) / "state.json")), \
             patch.object(app_module, "_fetch_huangguo_short_drama_episodes", return_value=([episode], 1, 1, "")), \
             patch.object(app_module, "_resolve_huangguo_save_path", return_value=tmpdir), \
             patch.object(downloader_module.Downloader, "download_video", return_value=str(Path(tmpdir) / "video.mp4")) as download_mock:
            Path(tmpdir, "video.mp4").write_bytes(b"ok")
            staging_file = Path(tmpdir) / "staging.mp4"
            Path(tmpdir, "state.json").write_text(json.dumps({"downloaded": {
                episode.url: {"path": str(staging_file), "finished_at": "2026-08-31 12:00:00"}
            }}), encoding="utf-8")
            gone_path = str(Path(tmpdir) / "emby-lib" / "神瞳觉醒 - 第01集.strm")
            inventory = self._emby_inventory_with_path("神瞳觉醒", 1, gone_path)
            with patch.object(app_module, "_huangguo_fetch_emby_inventory", return_value=inventory):
                result = app_module._run_huangguo_short_drama_once(config)

            self.assertEqual(result["downloaded"], 1)
            download_mock.assert_called_once()

    def test_huangguo_log_is_available_from_the_unified_log_center(self):
        log_path = Path(self._log_tmpdir.name) / "huangguo_short_drama.log"
        log_path.write_text(
            "[2026-09-01 12:00:00] [INFO] 黄果短剧任务开始 category_url=https://example.test/ai-duanju/\n"
            "[2026-09-01 12:00:01] [WARN] 短剧下载失败 title=示例剧 第1集 err=下载器未返回文件\n",
            encoding="utf-8",
        )
        client = app_module.app.test_client()
        with client.session_transaction() as sess:
            sess["logged_in"] = True

        hub_response = client.get("/logs")
        log_response = client.get("/huangguo_short_drama_log")
        data_response = client.get("/huangguo_short_drama_log_data")
        self.assertEqual(log_response.status_code, 200)
        self.assertIn("黄果内容日志", hub_response.get_data(as_text=True))
        self.assertIn("示例剧 第1集", log_response.get_data(as_text=True))
        self.assertTrue(data_response.is_json)
        payload = data_response.get_json()
        self.assertIn("短剧下载失败", payload["log_output"])

        unchanged = client.get(
            "/huangguo_short_drama_log_data",
            query_string={"last_key": payload["key"]},
        )
        self.assertFalse(unchanged.get_json()["changed"])

        download_response = client.get("/download_huangguo_short_drama_log")
        self.assertEqual(download_response.status_code, 200)
        self.assertIn("短剧下载失败", download_response.get_data(as_text=True))

        clear_response = client.post("/clear_huangguo_short_drama_log")
        self.assertEqual(clear_response.status_code, 302)
        self.assertEqual(log_path.read_text(encoding="utf-8"), "")

    def test_clear_download_records_by_category_preserves_other_categories(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            state_path = Path(tmpdir) / "state.json"
            log_path = Path(tmpdir) / "huangguo.log"
            state_path.write_text(json.dumps({"downloaded": {
                "https://example.test/video/duanju": {"category_key": "duanju", "path": "/a.mp4"},
                "https://example.test/video/manju": {"category_key": "manju", "path": "/b.mp4"},
                "https://example.test/video/unknown": {"path": "/legacy.mp4"},
            }}), encoding="utf-8")
            config = {"huangguo_short_drama": {
                "category_save_paths": {
                    "duanju": "/downloads/duanju",
                    "manju": "/downloads/manju",
                }
            }}
            with patch.object(app_module, "HUANGGUO_SHORT_DRAMA_STATE_FILE", str(state_path)), \
                 patch.object(app_module, "HUANGGUO_SHORT_DRAMA_LOG_FILE", str(log_path)):
                removed = app_module._clear_huangguo_download_records("manju", config)
                self.assertEqual(removed, 1)
                saved = json.loads(state_path.read_text(encoding="utf-8"))
                self.assertIn("https://example.test/video/duanju", saved["downloaded"])
                self.assertIn("https://example.test/video/unknown", saved["downloaded"])
                self.assertNotIn("https://example.test/video/manju", saved["downloaded"])

    def test_clear_download_records_route_uses_category_and_keeps_files(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            state_path = Path(tmpdir) / "state.json"
            video_path = Path(tmpdir) / "existing.mp4"
            video_path.write_bytes(b"keep")
            state_path.write_text(json.dumps({"downloaded": {
                "https://example.test/video/1": {"category_key": "duanju", "path": str(video_path)},
                "https://example.test/video/2": {"category_key": "manju", "path": "/other.mp4"},
            }}), encoding="utf-8")
            client = app_module.app.test_client()
            with client.session_transaction() as session:
                session["logged_in"] = True
            with patch.object(app_module, "HUANGGUO_SHORT_DRAMA_STATE_FILE", str(state_path)), \
                 patch.object(app_module, "HUANGGUO_SHORT_DRAMA_LOG_FILE", str(Path(tmpdir) / "log.txt")):
                response = client.post("/clear_huangguo_download_records", data={"category": "duanju"})
            self.assertEqual(response.status_code, 302)
            self.assertTrue(video_path.exists())
            saved = json.loads(state_path.read_text(encoding="utf-8"))
            self.assertNotIn("https://example.test/video/1", saved["downloaded"])
            self.assertIn("https://example.test/video/2", saved["downloaded"])


class HuangguoCategorySelectionTestCase(unittest.TestCase):
    """The unified task must only download the columns the user ticked."""

    def setUp(self):
        self._log_tmpdir = tempfile.TemporaryDirectory()
        self._log_patch = patch.object(
            app_module,
            "HUANGGUO_SHORT_DRAMA_LOG_FILE",
            str(Path(self._log_tmpdir.name) / "huangguo_short_drama.log"),
        )
        self._log_patch.start()
        self.addCleanup(self._log_patch.stop)
        self.addCleanup(self._log_tmpdir.cleanup)

    def test_missing_selection_keeps_all_active_columns(self):
        cfg = app_module._normalize_huangguo_short_drama_config({})
        self.assertEqual(list(cfg["enabled_categories"]), ["duanju", "manju"])
        self.assertEqual(len(cfg["category_urls"]), 2)

    def test_empty_selection_falls_back_to_all_active_columns(self):
        cfg = app_module._normalize_huangguo_short_drama_config({"enabled_categories": []})
        self.assertEqual(list(cfg["enabled_categories"]), ["duanju", "manju"])
        self.assertEqual(len(cfg["category_urls"]), 2)

    def test_selection_drops_unchecked_columns(self):
        cfg = app_module._normalize_huangguo_short_drama_config({
            "enabled_categories": ["manju"],
        })
        self.assertEqual(list(cfg["enabled_categories"]), ["manju"])
        self.assertEqual(cfg["category_urls"], ["https://huangguoai.io/ai-manju/"])
        self.assertEqual(cfg["category_url"], "https://huangguoai.io/ai-manju/")

    def test_selection_keeps_custom_category_urls(self):
        cfg = app_module._normalize_huangguo_short_drama_config({
            "enabled_categories": ["manju"],
            "category_urls": [
                "https://huangguoai.io/ai-duanju/",
                "https://huangguoai.io/ai-manju/",
                "https://example.test/custom-channel/",
            ],
        })
        self.assertEqual(cfg["category_urls"], [
            "https://huangguoai.io/ai-manju/",
            "https://example.test/custom-channel/",
        ])

    def test_selection_restores_builtin_url_of_selected_column(self):
        cfg = app_module._normalize_huangguo_short_drama_config({
            "enabled_categories": ["duanju", "manju"],
            "category_urls": ["https://example.test/custom-channel/"],
        })
        self.assertEqual(cfg["category_urls"], [
            "https://example.test/custom-channel/",
            "https://huangguoai.io/ai-duanju/",
            "https://huangguoai.io/ai-manju/",
        ])

    def test_legacy_retired_columns_are_dropped_on_config_load(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            config_path = Path(tmpdir) / "config.json"
            config_path.write_text(json.dumps({
                "telegram": {},
                "huangguo_short_drama": {
                    "enabled_categories": ["duanju", "huanlian", "mogai"],
                    "category_urls": [
                        "https://huangguoai.io/ai-duanju/",
                        "https://huangguoai.io/ai-huanlian/",
                        "https://huangguoai.io/ai-mogai/",
                    ],
                },
                "huangguo_ai_huanlian": {"enabled": True},
                "huangguo_ai_mogai": {"enabled": True},
            }), encoding="utf-8")
            with patch.object(app_module, "CONFIG_FILE", str(config_path)):
                loaded = app_module.load_config()
            self.assertNotIn("huangguo_ai_huanlian", loaded)
            self.assertNotIn("huangguo_ai_mogai", loaded)
            hg = loaded["huangguo_short_drama"]
            self.assertEqual(list(hg["enabled_categories"]), ["duanju"])
            self.assertEqual(hg["category_urls"], ["https://huangguoai.io/ai-duanju/"])

    def test_extension_config_persists_column_selection(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            config_path = Path(tmpdir) / "config.json"
            config_path.write_text(json.dumps({"telegram": {}, "drama_calendar": {}}), encoding="utf-8")
            client = app_module.app.test_client()
            with client.session_transaction() as session:
                session["logged_in"] = True
            with patch.object(app_module, "CONFIG_FILE", str(config_path)), \
                 patch.object(app_module, "_ensure_huangguo_short_drama_scheduler_started"):
                response = client.post("/extension_config", data={
                    "action": "update_huangguo_short_drama",
                    "huangguo_short_drama_enabled": "on",
                    "huangguo_short_drama_category_duanju": "on",
                    "huangguo_short_drama_category_manju": "on",
                })
            self.assertEqual(response.status_code, 302)
            saved = json.loads(config_path.read_text(encoding="utf-8"))["huangguo_short_drama"]
            self.assertEqual(list(saved["enabled_categories"]), ["duanju", "manju"])
            self.assertEqual(saved["category_urls"], [
                "https://huangguoai.io/ai-duanju/",
                "https://huangguoai.io/ai-manju/",
            ])

    def test_unified_run_only_fetches_selected_columns(self):
        captured = {}

        def fake_fetch(config, cfg, *, log_file=None, task_label=None, known_series_lookup=None):
            captured["category_urls"] = list(cfg.get("category_urls") or [])
            captured["columns"] = list(cfg.get("enabled_categories") or [])
            return [], 0, 0, ""

        config = {"huangguo_short_drama": {
            "enabled": True,
            "enabled_categories": ["manju"],
            "save_path": "/unused",
        }}
        with tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(app_module, "HUANGGUO_SHORT_DRAMA_STATE_FILE", str(Path(tmpdir) / "state.json")), \
             patch.object(app_module, "HUANGGUO_SHORT_DRAMA_LOG_FILE", str(Path(tmpdir) / "short.log")), \
             patch.object(app_module, "_huangguo_fetch_emby_inventory", return_value={"media_items": 0, "titles": {}}), \
             patch.object(app_module, "_fetch_huangguo_short_drama_episodes", side_effect=fake_fetch):
            app_module._run_huangguo_short_drama_once(config)

        self.assertEqual(captured["category_urls"], ["https://huangguoai.io/ai-manju/"])
        self.assertEqual(captured["columns"], ["manju"])


class HuangguoFullCrawlTestCase(unittest.TestCase):
    def test_normalize_zero_limits_mean_unlimited(self):
        cfg = app_module._normalize_huangguo_short_drama_config(
            {"max_pages": 0, "max_series": 0, "max_episodes": 0}
        )
        self.assertEqual(cfg["max_pages"], 0)
        self.assertEqual(cfg["max_series"], 0)
        self.assertEqual(cfg["max_episodes"], 0)

    def test_unlimited_fetch_follows_rel_next_until_catalog_end(self):
        base = "https://example.test/ai-manju/"
        page1 = (
            '<div data-track-id="101" data-track-title="第一部"></div>'
            '<link rel="next" href="/ai-manju/2/">'
        )
        page2 = '<div data-track-id="102" data-track-title="第二部"></div>'

        def fake_get(url, **kwargs):
            class Resp:
                status_code = 200
                text = ""
            resp = Resp()
            if url == base:
                resp.text = page1
            elif url == "https://example.test/ai-manju/2/":
                resp.text = page2
            elif url.endswith("/detail/101/"):
                resp.text = '<a href="/video/101/" data-ep-id="1">x</a>'
            elif url.endswith("/detail/102/"):
                resp.text = '<a href="/video/102/" data-ep-id="1">x</a>'
            else:
                resp.status_code = 404
            return resp

        cfg = app_module._normalize_huangguo_short_drama_config({
            "category_urls": [base],
            "enabled_categories": ["manju"],
            "max_pages": 0,
            "max_series": 0,
        })
        with patch.object(app_module, "_requests_get", side_effect=fake_get):
            episodes, pages, series_count, fetch_err = app_module._fetch_huangguo_short_drama_episodes(
                {}, cfg, task_label="黄果AI成人漫剧",
            )
        self.assertEqual(fetch_err, "")
        self.assertEqual(pages, 2)
        self.assertEqual(series_count, 2)
        self.assertEqual(len(episodes), 2)


class HuangguoIncrementalEarlyStopTestCase(unittest.TestCase):
    base = "https://example.test/ai-manju/"

    def _card(self, series_id):
        return f'<div data-track-id="{series_id}" data-track-title="剧{series_id}"></div>'

    def _fake_get(self, requested):
        base = self.base
        page1 = "".join(self._card(2000 + i) for i in range(25)) + '<link rel="next" href="/ai-manju/2/">'
        page2 = "".join(self._card(3000 + i) for i in range(5))

        def fake_get(url, **kwargs):
            requested.append(url)

            class Resp:
                status_code = 200
                text = ""
            resp = Resp()
            if url == base:
                resp.text = page1
            elif url == "https://example.test/ai-manju/2/":
                resp.text = page2
            elif "/detail/" in url:
                series_id = url.rstrip("/").rsplit("/", 1)[-1]
                resp.text = f'<a href="/video/{series_id}/" data-ep-id="1">x</a>'
            else:
                resp.status_code = 404
            return resp

        return fake_get

    def _cfg(self, **overrides):
        data = {
            "category_urls": [self.base],
            "enabled_categories": ["manju"],
            "max_pages": 0,
            "max_series": 0,
            "incremental_only": True,
            "incremental_stop_after": 5,
        }
        data.update(overrides)
        return app_module._normalize_huangguo_short_drama_config(data)

    def test_incremental_mode_stops_after_consecutive_known_series(self):
        requested = []
        cfg = self._cfg()
        with patch.object(app_module, "_requests_get", side_effect=self._fake_get(requested)):
            episodes, pages, _series_count, fetch_err = app_module._fetch_huangguo_short_drama_episodes(
                {}, cfg, task_label="黄果AI成人漫剧", known_series_lookup=lambda series, category_url="": True,
            )
        self.assertEqual(fetch_err, "")
        self.assertEqual(pages, 1)
        self.assertNotIn("https://example.test/ai-manju/2/", requested)
        # Complete items are not re-read either, so no detail requests at all.
        self.assertFalse([url for url in requested if "/detail/" in url])
        self.assertEqual(len(episodes), 0)

    def test_full_mode_keeps_paging_through_all_pages(self):
        requested = []
        cfg = self._cfg(incremental_only=False)
        with patch.object(app_module, "_requests_get", side_effect=self._fake_get(requested)):
            episodes, pages, _series_count, fetch_err = app_module._fetch_huangguo_short_drama_episodes(
                {}, cfg, task_label="黄果AI成人漫剧", known_series_lookup=lambda series, category_url="": True,
            )
        self.assertEqual(fetch_err, "")
        self.assertEqual(pages, 2)
        self.assertIn("https://example.test/ai-manju/2/", requested)
        self.assertEqual(len(episodes), 30)

    def test_early_stop_disabled_when_threshold_zero(self):
        requested = []
        cfg = self._cfg(incremental_stop_after=0)
        with patch.object(app_module, "_requests_get", side_effect=self._fake_get(requested)):
            _episodes, pages, _series_count, _err = app_module._fetch_huangguo_short_drama_episodes(
                {}, cfg, task_label="黄果AI成人漫剧", known_series_lookup=lambda series, category_url="": True,
            )
        self.assertEqual(pages, 2)

    def test_unknown_series_resets_the_known_streak(self):
        base = self.base
        requested = []

        def fake_get(url, **kwargs):
            requested.append(url)

            class Resp:
                status_code = 200
                text = ""
            resp = Resp()
            if url == base:
                # 4 known, then one unknown, then more known: the streak resets,
                # so paging must continue to page 2.
                cards = [self._card(2000 + i) for i in range(4)]
                cards.append(self._card(9001))
                cards.extend(self._card(2000 + i) for i in range(4, 8))
                resp.text = "".join(cards) + '<link rel="next" href="/ai-manju/2/">'
            elif url == "https://example.test/ai-manju/2/":
                resp.text = self._card(3000)
            elif "/detail/" in url:
                series_id = url.rstrip("/").rsplit("/", 1)[-1]
                resp.text = f'<a href="/video/{series_id}/" data-ep-id="1">x</a>'
            else:
                resp.status_code = 404
            return resp

        cfg = self._cfg()
        with patch.object(app_module, "_requests_get", side_effect=fake_get):
            _episodes, pages, _series_count, _err = app_module._fetch_huangguo_short_drama_episodes(
                {}, cfg, task_label="黄果AI成人漫剧",
                known_series_lookup=lambda series, category_url="": series.series_id != "9001",
            )
        self.assertEqual(pages, 2)


class HuangguoCompleteItemDetectionTestCase(unittest.TestCase):
    """The incremental early stop must never hide new episodes of a drama."""

    def _lookup(self, state_records, emby_titles=None, tmpdir=None):
        captured = {}

        def fake_inventory(*_args, **_kwargs):
            return {"enabled": True, "available": True, "titles": emby_titles or {}}

        def fake_fetch(config, cfg, *, log_file=None, task_label=None, known_series_lookup=None):
            captured["lookup"] = known_series_lookup
            return [], 0, 0, ""

        state_path = Path(tmpdir) / "state.json"
        state_path.write_text(json.dumps({"downloaded": state_records}), encoding="utf-8")
        config = {"huangguo_short_drama": {"enabled": True, "max_episodes": 20, "retry_count": 0}}
        with patch.object(app_module, "_huangguo_fetch_emby_inventory", side_effect=fake_inventory), \
             patch.object(app_module, "_fetch_huangguo_short_drama_episodes", side_effect=fake_fetch):
            app_module._run_huangguo_short_drama_once(config, state_file=str(state_path))
        return captured["lookup"]

    def test_drama_with_new_episodes_is_not_treated_as_complete(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            local_file = Path(tmpdir) / "ep1.mp4"
            local_file.write_bytes(b"x")
            records = {
                f"https://example.test/video/501/ep-{number}/": {
                    "path": str(local_file), "series_id": "501", "episode_number": number,
                    "title": f"剧A 第{number}集",
                }
                for number in (1, 2, 3)
            }
            lookup = self._lookup(records, tmpdir=tmpdir)

            complete = HuangguoSeries("501", "剧A", "https://example.test/detail/501/", 3)
            self.assertTrue(lookup(complete, "https://example.test/ai-duanju/"))
            # The site now advertises 5 episodes: still incomplete.
            updated = HuangguoSeries("501", "剧A", "https://example.test/detail/501/", 5)
            self.assertFalse(lookup(updated, "https://example.test/ai-duanju/"))
            # Unknown episode count must stay unknown as well.
            unknown = HuangguoSeries("501", "剧A", "https://example.test/detail/501/", 0)
            self.assertFalse(lookup(unknown, "https://example.test/ai-duanju/"))

    def test_single_clip_category_is_complete_after_one_record(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            local_file = Path(tmpdir) / "clip.mp4"
            local_file.write_bytes(b"x")
            records = {
                "https://example.test/video/601/": {
                    "path": str(local_file), "series_id": "601", "episode_number": 1,
                    "title": "AI漫剧 示例",
                }
            }
            lookup = self._lookup(records, tmpdir=tmpdir)
            clip = HuangguoSeries("601", "AI漫剧 示例", "https://example.test/detail/601/", 0)
            self.assertTrue(lookup(clip, "https://example.test/ai-manju/"))
            self.assertFalse(lookup(
                HuangguoSeries("602", "AI漫剧 新片", "https://example.test/detail/602/", 0),
                "https://example.test/ai-manju/",
            ))

    def test_emby_episodes_also_satisfy_the_advertised_count(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            emby_titles = {
                app_module._normalize_title_for_match("剧C"): {"status": "present", "episodes": {1, 2, 3}},
            }
            lookup = self._lookup({}, emby_titles=emby_titles, tmpdir=tmpdir)
            self.assertTrue(lookup(
                HuangguoSeries("701", "剧C", "https://example.test/detail/701/", 3),
                "https://example.test/ai-duanju/",
            ))
            self.assertFalse(lookup(
                HuangguoSeries("701", "剧C", "https://example.test/detail/701/", 4),
                "https://example.test/ai-duanju/",
            ))


    def test_manual_stop_cancels_queued_episodes_without_marking_failed(self):
        episodes = [
            type("Episode", (), {
                "series_id": str(100 + i), "series_title": f"剧集{i}", "episode_number": 1,
                "url": f"https://example.test/video/{1000 + i}/", "title": f"剧集{i} 第1集",
                "category_url": "https://example.test/ai-duanju/",
            })()
            for i in range(3)
        ]
        config = {"huangguo_short_drama": {
            "enabled": True, "category_url": "https://example.test/ai-duanju/",
            "max_episodes": 20, "save_path": "downloads/test-huangguo", "retry_count": 0,
            "download_workers": 2,
        }}
        with tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(app_module, "HUANGGUO_SHORT_DRAMA_STATE_FILE", str(Path(tmpdir) / "state.json")), \
             patch.object(app_module, "_fetch_huangguo_short_drama_episodes", return_value=(episodes, 1, 1, "")), \
             patch.object(app_module, "_resolve_huangguo_save_path", return_value=tmpdir), \
             patch.object(downloader_module.Downloader, "download_video", return_value=str(Path(tmpdir) / "x.mp4")) as download_mock:
            app_module._set_huangguo_download_control("huangguo_short_drama", "stopped")
            # Run-start resets control to running; stop again via a hooking
            # patch so the flag lands after the reset.
            original_reset = app_module._set_huangguo_download_control
            calls = {"n": 0}

            def stop_after_reset(key, value):
                calls["n"] += 1
                return original_reset(key, "stopped" if value == "running" else value)

            with patch.object(app_module, "_set_huangguo_download_control", side_effect=stop_after_reset):
                result = app_module._run_huangguo_short_drama_once(config)
            self.assertEqual(download_mock.call_count, 0)
            self.assertEqual(result["downloaded"], 0)
            self.assertEqual(result["failed"], 0)
            self.assertEqual(result["cancelled"], 3)
            self.assertTrue(result["stopped"])
            saved = json.loads(Path(tmpdir, "state.json").read_text(encoding="utf-8"))
            self.assertEqual(saved["downloaded"], {})
            app_module._set_huangguo_download_control("huangguo_short_drama", "running")

    def test_manual_stop_aborts_inflight_download_via_progress_hook(self):
        episode = type("Episode", (), {
            "series_id": "12", "series_title": "神瞳觉醒", "episode_number": 1,
            "url": "https://example.test/video/12/", "title": "神瞳觉醒 第1集",
            "category_url": "https://example.test/ai-duanju/",
        })()
        config = {"huangguo_short_drama": {
            "enabled": True, "category_url": "https://example.test/ai-duanju/",
            "max_episodes": 20, "save_path": "downloads/test-huangguo", "retry_count": 2,
            "download_workers": 1,
        }}

        def fake_download(*_args, **kwargs):
            app_module._set_huangguo_download_control("huangguo_short_drama", "stopped")
            kwargs["progress_callback"]({"status": "downloading", "_percent_str": "10.0%"})
            return ""

        with tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(app_module, "HUANGGUO_SHORT_DRAMA_STATE_FILE", str(Path(tmpdir) / "state.json")), \
             patch.object(app_module, "_fetch_huangguo_short_drama_episodes", return_value=([episode], 1, 1, "")), \
             patch.object(app_module, "_resolve_huangguo_save_path", return_value=tmpdir), \
             patch.object(downloader_module.Downloader, "download_video", side_effect=fake_download) as download_mock:
            result = app_module._run_huangguo_short_drama_once(config)
            # Abort raised inside the progress hook, no retry storm.
            self.assertEqual(download_mock.call_count, 1)
            self.assertEqual(result["downloaded"], 0)
            self.assertEqual(result["failed"], 0)
            self.assertEqual(result["cancelled"], 1)
            self.assertTrue(result["stopped"])
            saved = json.loads(Path(tmpdir, "state.json").read_text(encoding="utf-8"))
            self.assertEqual(saved["downloaded"], {})
            app_module._set_huangguo_download_control("huangguo_short_drama", "running")


class HuangguoCardEpisodeParsingTestCase(unittest.TestCase):
    def test_card_episode_badge_is_parsed(self):
        from app.huangguo_module import parse_category_page

        html = (
            '<div class="hg-drama-card" data-track-id="8756" data-track-title="连载剧">'
            '<span class="hg-drama-card__episode" data-ep-at="1792032826" data-ep-base="更新至7集">更新至7集</span>'
            '</div>'
            '<div class="hg-drama-card" data-track-id="8757" data-track-title="完结剧">'
            '<span class="hg-drama-card__episode" data-ep-at="1792032827" data-ep-base="全21集">全21集</span>'
            '</div>'
            '<div class="hg-drama-card" data-track-id="8758" data-track-title="单集">'
            '</div>'
        )
        series = parse_category_page(html, "https://example.test/ai-duanju/")
        self.assertEqual([item.latest_episode for item in series], [7, 21, 0])


if __name__ == "__main__":
    unittest.main()
