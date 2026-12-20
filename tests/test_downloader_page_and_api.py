import asyncio
import io
import os
import tempfile
import threading
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

import app.app as app_module
from app.downloader_module import Downloader


class DownloaderPageAndApiTestCase(unittest.TestCase):
    def setUp(self):
        self.client = app_module.app.test_client()
        with self.client.session_transaction() as session:
            session["logged_in"] = True

    def test_downloader_page_streamlined_and_external_js(self):
        cfg = {
            "downloader": {"default_path": "/tmp/dl", "quality_mode": "super_fast_720p"},
            "allowed_browse_path": "/tmp",
            "proxy": {"downloader": {"addr": "127.0.0.1", "port": "7890"}},
        }
        with patch.object(app_module, "load_config", return_value=cfg):
            resp = self.client.get("/downloader")
        body = resp.get_data(as_text=True)

        self.assertEqual(resp.status_code, 200)
        self.assertIn("pages/downloader.js", body)
        self.assertIn("super_fast_720p", body)
        self.assertIn("cookiesAdvanced", body)
        self.assertIn("downloaderFeedback", body)
        self.assertIn("下载代理 已配置", body)
        self.assertNotIn("本地文件管理", body)
        self.assertNotIn("使用提醒", body)
        self.assertNotIn("alert(", body)

    def test_api_download_extracts_share_url_rejects_bad_scheme_and_passes_quality(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            bad_resp = self.client.post(
                "/api/download",
                data={"url": "file:///etc/passwd", "output_dir": tmpdir},
            )
            self.assertEqual(bad_resp.status_code, 400)
            self.assertIn("http/https", bad_resp.get_json()["error"])

            scheduled = []

            def _capture_task(coro):
                scheduled.append(coro)
                return MagicMock()

            with patch.object(app_module, "load_config", return_value={"downloader": {}}), \
                 patch.object(app_module, "save_config"), \
                 patch.object(app_module.asyncio, "create_task", side_effect=_capture_task), \
                 patch.object(app_module.downloader, "download_task", new_callable=AsyncMock) as dl_task:
                resp = self.client.post(
                    "/api/download",
                    data={
                        "url": "快来看看【标题】 https://www.bilibili.com/video/BV1xx411c7mD/）",
                        "output_dir": tmpdir,
                        "quality_mode": "super_fast_720p",
                    },
                )
                self.assertEqual(resp.status_code, 200)
                self.assertEqual(resp.get_json()["url"], "https://www.bilibili.com/video/BV1xx411c7mD/")
                self.assertEqual(len(scheduled), 1)
                asyncio.run(scheduled[0])

            dl_task.assert_called_once()
            self.assertEqual(dl_task.call_args.args[0], "https://www.bilibili.com/video/BV1xx411c7mD/")
            self.assertEqual(dl_task.call_args.kwargs.get("quality_mode_override"), "super_fast_720p")

    def test_api_download_rejects_oversized_cookie_and_runs_in_thread_with_cleanup(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            oversized = io.BytesIO(b"a" * (2 * 1024 * 1024 + 10))
            too_big_resp = self.client.post(
                "/api/download",
                data={
                    "url": "https://example.com/v",
                    "output_dir": tmpdir,
                    "cookie_file": (oversized, "cookies.txt"),
                },
                content_type="multipart/form-data",
            )
            self.assertEqual(too_big_resp.status_code, 400)
            self.assertIn("2MB", too_big_resp.get_json()["error"])

            seen_cookie_path = {}
            done = threading.Event()

            async def _fake_download_task(url, output_dir, cookie_path, browser, proxy, quality_mode_override=None):
                seen_cookie_path["path"] = cookie_path
                seen_cookie_path["exists_during"] = bool(cookie_path and os.path.exists(cookie_path))
                seen_cookie_path["quality"] = quality_mode_override
                done.set()

            with patch.object(app_module, "load_config", return_value={"downloader": {}}), \
                 patch.object(app_module, "save_config"), \
                 patch.object(app_module.downloader, "download_task", side_effect=_fake_download_task):
                resp = self.client.post(
                    "/api/download",
                    data={
                        "url": "https://example.com/v",
                        "output_dir": tmpdir,
                        "quality_mode": "fast_compatible",
                        "cookie_file": (io.BytesIO(b".example.com\tTRUE\t/\tFALSE\t0\ta\tb\n"), "cookies.txt"),
                    },
                    content_type="multipart/form-data",
                )
            self.assertEqual(resp.status_code, 200)
            self.assertTrue(done.wait(timeout=5))
            # Give finally block a brief moment to unlink temp cookie file.
            import time as _time
            deadline = _time.time() + 2
            while seen_cookie_path.get("path") and os.path.exists(seen_cookie_path["path"]) and _time.time() < deadline:
                _time.sleep(0.02)
            self.assertTrue(seen_cookie_path.get("exists_during"))
            self.assertEqual(seen_cookie_path.get("quality"), "fast_compatible")
            self.assertFalse(os.path.exists(seen_cookie_path["path"]))

    def test_default_path_endpoint_preserves_super_fast_720p(self):
        with tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(app_module, "load_config", return_value={"downloader": {}}), \
             patch.object(app_module, "save_config"):
            resp = self.client.post(
                "/api/downloader/default_path",
                json={"output_dir": tmpdir, "quality_mode": "super_fast_720p"},
            )
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.get_json()["quality_mode"], "super_fast_720p")
        self.assertEqual(resp.get_json()["default_path"], os.path.abspath(tmpdir))

    def test_browse_dir_blocks_prefix_escape_and_supports_sorted_include_files(self):
        with tempfile.TemporaryDirectory() as parent:
            allowed = os.path.join(parent, "base")
            sibling = os.path.join(parent, "base2")
            os.makedirs(os.path.join(allowed, "b_dir"))
            os.makedirs(os.path.join(allowed, "A_dir"))
            os.makedirs(sibling)
            file_path = os.path.join(allowed, "clip.mp4")
            with open(file_path, "wb") as handle:
                handle.write(b"12345")

            with patch.object(app_module, "load_config", return_value={"allowed_browse_path": allowed}):
                escape_resp = self.client.post("/api/browse_dir", json={"path": sibling})
                self.assertEqual(escape_resp.status_code, 403)

                dirs_only = self.client.post("/api/browse_dir", json={"path": allowed})
                self.assertEqual(dirs_only.status_code, 200)
                self.assertEqual([i["name"] for i in dirs_only.get_json()["items"]], ["A_dir", "b_dir"])

                with_files = self.client.post("/api/browse_dir", json={"path": allowed, "include_files": True})
                self.assertEqual(with_files.status_code, 200)
                items = with_files.get_json()["items"]
                self.assertEqual([i["name"] for i in items], ["A_dir", "b_dir", "clip.mp4"])
                self.assertEqual(items[2]["type"], "file")
                self.assertEqual(items[2]["size"], 5)

                empty_body = self.client.post("/api/browse_dir", data="", content_type="application/json")
                self.assertEqual(empty_body.status_code, 200)

    def test_downloader_log_seq_status_and_threads_proxy(self):
        dl = Downloader()
        seq0 = dl.get_status_snapshot()["log_seq"]
        dl.log("line 1", "info")
        self.assertEqual(dl.get_status_snapshot()["log_seq"], seq0 + 1)

        with patch.object(app_module, "downloader", dl), \
             patch.object(app_module, "load_config", return_value={}):
            resp1 = self.client.get("/downloader/log_data")
            data1 = resp1.get_json()
            self.assertTrue(data1["changed"])
            self.assertFalse(data1["running"])
            self.assertEqual(data1["active_tasks"], 0)
            resp2 = self.client.get(f"/downloader/log_data?last_key={data1['key']}")
            self.assertFalse(resp2.get_json()["changed"])

        fake_resp = MagicMock()
        fake_resp.status_code = 200
        fake_resp.text = 'https://cdn.example.com/v.mp4'
        with patch("app.downloader_module.requests.get", return_value=fake_resp) as req_get:
            mp4, _ = dl._extract_threads_mp4_url("https://www.threads.net/t/abc", proxy="http://127.0.0.1:7890")
        self.assertEqual(mp4, "https://cdn.example.com/v.mp4")
        self.assertEqual(
            req_get.call_args.kwargs.get("proxies"),
            {"http": "http://127.0.0.1:7890", "https": "http://127.0.0.1:7890"},
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            stream_ctx = MagicMock()
            stream_resp = MagicMock()
            stream_resp.headers = {"content-length": "4"}
            stream_resp.iter_content.return_value = [b"data"]
            stream_ctx.__enter__.return_value = stream_resp
            with patch("app.downloader_module.requests.get", return_value=stream_ctx) as direct_get:
                out = dl._download_direct_file("https://cdn.example.com/v.mp4", tmpdir, "demo", proxy="http://127.0.0.1:7890")
            self.assertTrue(os.path.isfile(out))
            self.assertEqual(
                direct_get.call_args.kwargs.get("proxies"),
                {"http": "http://127.0.0.1:7890", "https": "http://127.0.0.1:7890"},
            )


if __name__ == "__main__":
    unittest.main()
