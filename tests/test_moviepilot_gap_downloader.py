"""补缺提交下载器选择：避免被种子自带的站点下载器接管。

真实案例：MoviePilot 的 search/title 返回的每个种子都带
`site_downloader`（生产实测 69 条里 66 条为「qb订阅专用下载器」），
而 MP 的提交逻辑是 `downloader = 调用方传入的 downloader or site_downloader`。
补缺不传 downloader，于是下载落到了站点下载器，而不是 MP 默认下载器。
"""
import unittest
from unittest.mock import Mock, patch

import app.app as app_module
from app.app import (
    MOVIEPILOT_DOWNLOADER_DEFAULT,
    _moviepilot_search_and_download_missing_episodes,
    _normalize_emby_gap_fill_config,
    _submit_emby_gap_item,
)


DRAMA_CFG = {
    "emby_gap_fill": {},
    "moviepilot_sync": {
        "enabled": True,
        "base_url": "http://moviepilot:3000",
        "api_token": "mp-token",
    },
}


def search_response(items):
    response = Mock()
    response.raise_for_status.return_value = None
    response.json.return_value = {"success": True, "data": items}
    return response


def download_response():
    response = Mock()
    response.status_code = 200
    response.raise_for_status.return_value = None
    response.json.return_value = {"success": True, "data": {"download_id": "dl-1"}}
    return response


def heroes_item(site_downloader="qb订阅专用下载器"):
    torrent = {
        "title": "Heroes.S04E02.1080p",
        "enclosure": "https://site/download/heroes.torrent",
        "seeders": 20,
        "size": 2 * 1024 * 1024 * 1024,
        "site_downloader": site_downloader,
    }
    return {"torrent_info": torrent, "meta_info": {"name": "Heroes", "year": "2006"}}


class GapFillDownloaderSelectionTestCase(unittest.TestCase):
    def run_sync(self, downloader=""):
        with patch("app.app.requests.get", return_value=search_response([heroes_item()])), \
             patch("app.app.requests.post", return_value=download_response()) as download_post:
            result = _moviepilot_search_and_download_missing_episodes(
                DRAMA_CFG, title="英雄", year="2006", season=4,
                missing_episode_numbers=[2], tmdb_id="1639", original_title="Heroes",
                downloader=downloader,
            )
            return result, download_post

    def test_unset_keeps_moviepilot_own_behaviour(self):
        # 留空：不干预，payload 仍带站点下载器，也不额外传 downloader。
        result, download_post = self.run_sync(downloader="")
        self.assertTrue(result.get("ok"))
        payload = download_post.call_args.kwargs["json"]
        self.assertNotIn("downloader", payload)
        self.assertEqual(payload["torrent_in"]["site_downloader"], "qb订阅专用下载器")

    def test_default_keyword_strips_site_downloader(self):
        # 选「跟随 MP 默认下载器」：剥掉 site_downloader，让 MP 用默认下载器。
        result, download_post = self.run_sync(downloader=MOVIEPILOT_DOWNLOADER_DEFAULT)
        self.assertTrue(result.get("ok"))
        payload = download_post.call_args.kwargs["json"]
        self.assertNotIn("site_downloader", payload["torrent_in"])
        self.assertNotIn("downloader", payload)

    def test_explicit_downloader_is_sent(self):
        result, download_post = self.run_sync(downloader="PT订阅-本地")
        self.assertTrue(result.get("ok"))
        payload = download_post.call_args.kwargs["json"]
        self.assertEqual(payload["downloader"], "PT订阅-本地")

    def test_site_cookie_is_preserved(self):
        # 站点 Cookie 用于 MP 拉取种子文件，任何情况下都不能被剥掉。
        item = heroes_item()
        item["torrent_info"]["site_cookie"] = "cookie=1"
        with patch("app.app.requests.get", return_value=search_response([item])), \
             patch("app.app.requests.post", return_value=download_response()) as download_post:
            result = _moviepilot_search_and_download_missing_episodes(
                DRAMA_CFG, title="英雄", year="2006", season=4,
                missing_episode_numbers=[2], tmdb_id="1639", original_title="Heroes",
                downloader=MOVIEPILOT_DOWNLOADER_DEFAULT,
            )
        self.assertTrue(result.get("ok"))
        self.assertEqual(download_post.call_args.kwargs["json"]["torrent_in"]["site_cookie"], "cookie=1")


class GapFillDownloaderConfigTestCase(unittest.TestCase):
    def test_config_keeps_downloader_value(self):
        cfg = _normalize_emby_gap_fill_config({"moviepilot_downloader": "  PT订阅-本地  "})
        self.assertEqual(cfg["moviepilot_downloader"], "PT订阅-本地")

    def test_config_defaults_to_empty(self):
        self.assertEqual(_normalize_emby_gap_fill_config({})["moviepilot_downloader"], "")

    def test_single_item_submit_passes_configured_downloader(self):
        config = {
            "drama_calendar": {
                "emby_gap_fill": {
                    "enabled": True,
                    "base_url": "http://emby:8096",
                    "api_key": "emby-key",
                    "user_id": "",
                    "resource_provider": "moviepilot",
                    "request_cooldown_hours": 24,
                    "moviepilot_downloader": "PT订阅-本地",
                },
                "moviepilot_sync": {
                    "enabled": True,
                    "base_url": "http://moviepilot:3000",
                    "api_token": "mp-token",
                },
            },
        }
        runtime = {"enabled": False, "effective_targets": []}
        identity = {"tmdb_id": "1639", "original_title": "Heroes", "name": "英雄", "year": "2006"}
        with patch("app.app._get_self_service_runtime", return_value=runtime), \
             patch("app.app._load_emby_gap_fill_state_data", return_value={"requested": {}, "last_run": {}}), \
             patch("app.app._save_emby_gap_fill_state_data"), \
             patch("app.app._append_emby_gap_fill_log"), \
             patch("app.app._emby_fetch_series_identity", return_value=identity), \
             patch("app.app._moviepilot_search_and_download_missing_episodes",
                   return_value={"ok": True, "downloaded": 1, "message": "已下载"}) as mp_download:
            result = _submit_emby_gap_item(
                config, series_id="591381", title="英雄", season=4,
                missing_episode_numbers=[2], year="2006",
            )

        self.assertTrue(result.get("ok"))
        self.assertEqual(mp_download.call_args.kwargs.get("downloader"), "PT订阅-本地")


class GapFillDownloaderEndpointTestCase(unittest.TestCase):
    """前端下拉用的下载器列表接口。"""

    def test_endpoint_lists_downloaders_and_marks_default(self):
        config = {
            "drama_calendar": {
                "moviepilot_sync": {
                    "enabled": True,
                    "base_url": "http://moviepilot:3000",
                    "api_token": "mp-token",
                },
                "emby_gap_fill": {"moviepilot_downloader": "PT订阅-本地"},
            },
        }
        clients = Mock()
        clients.raise_for_status.return_value = None
        clients.json.return_value = {"success": True, "data": [
            {"name": "qb订阅专用下载器", "type": "qbittorrent"},
            {"name": "PT订阅-本地", "type": "qbittorrent"},
            {"name": "qb订阅专用下载器", "type": "qbittorrent"},
        ]}
        settings = Mock()
        settings.json.return_value = {"success": True, "data": {"value": [
            {"name": "qb订阅专用下载器", "default": False},
            {"name": "PT订阅-本地", "default": True},
        ]}}

        def fake_get(url, **kwargs):
            return clients if url.endswith("/api/v1/download/clients") else settings

        client = app_module.app.test_client()
        with patch.object(app_module, "load_config", return_value=config), \
             patch("app.app._requests_get", side_effect=fake_get):
            with client.session_transaction() as sess:
                sess["logged_in"] = True
            response = client.get("/api/emby/gap_fill/moviepilot_downloaders")

        data = response.get_json()
        self.assertTrue(data.get("ok"))
        self.assertEqual(data.get("downloaders"), ["qb订阅专用下载器", "PT订阅-本地"])
        self.assertEqual(data.get("default"), "PT订阅-本地")
        self.assertEqual(data.get("saved"), "PT订阅-本地")


if __name__ == "__main__":
    unittest.main()
