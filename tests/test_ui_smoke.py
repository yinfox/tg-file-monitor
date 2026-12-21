import unittest
import time
import tempfile
from pathlib import Path
from unittest.mock import patch

import app.app as app_module
from app.app import app


class UISmokeTestCase(unittest.TestCase):
    def setUp(self):
        self.client = app.test_client()

    def _login(self):
        with self.client.session_transaction() as sess:
            sess["logged_in"] = True

    def test_public_pages_render(self):
        self._login()
        checks = [
            ("/login", 200, ("Telegram 登录 / 认证",)),
            ("/web_login", 200, ("Web 管理登录", "设置管理员密码")),
            ("/self_service_public", 200, ("自助观影公共提交",)),
        ]

        for path, expected_status, markers in checks:
            with self.subTest(path=path):
                response = self.client.get(path, follow_redirects=False)
                body = response.get_data(as_text=True)
                self.assertEqual(response.status_code, expected_status)
                self.assertTrue(any(m in body for m in markers), f"None of {markers} found in {path}")

    def test_local_rename_direct_character_preview_and_apply(self):
        self._login()
        with tempfile.TemporaryDirectory() as tmpdir:
            directory = Path(tmpdir)
            (directory / "2048.cc-2048-A.mp4").write_bytes(b"a")
            (directory / "2048.cc-2048-B.mp4").write_bytes(b"b")

            response = self.client.post(
                "/extension_config",
                data={
                    "action": "rename_local_preview",
                    "rename_directory": str(directory),
                    "rename_mode": "literal",
                    "rename_pattern": "2048.cc-2048",
                    "rename_replacement": "",
                },
            )
            self.assertEqual(response.status_code, 200)
            payload = response.get_json()
            self.assertTrue(payload["success"])
            self.assertEqual(
                [item["target"] for item in payload["items"]],
                ["-A.mp4", "-B.mp4"],
            )

            response = self.client.post(
                "/extension_config",
                data={
                    "action": "rename_local_files",
                    "rename_directory": str(directory),
                    "rename_mode": "literal",
                    "rename_pattern": "2048.cc-2048",
                    "rename_replacement": "",
                },
                follow_redirects=False,
            )
            self.assertEqual(response.status_code, 200)
            self.assertTrue((directory / "-A.mp4").exists())
            self.assertTrue((directory / "-B.mp4").exists())

    def test_local_rename_empty_find_text_scans_all_files(self):
        self._login()
        with tempfile.TemporaryDirectory() as tmpdir:
            directory = Path(tmpdir)
            (directory / "one.mp4").write_bytes(b"1")
            (directory / "two.jpg").write_bytes(b"2")
            response = self.client.post(
                "/extension_config",
                data={
                    "action": "rename_local_preview",
                    "rename_directory": str(directory),
                    "rename_mode": "literal",
                    "rename_pattern": "",
                    "rename_replacement": "",
                },
            )
            self.assertEqual(response.status_code, 200)
            payload = response.get_json()
            self.assertTrue(payload["success"])
            self.assertEqual([item["source"] for item in payload["items"]], ["one.mp4", "two.jpg"])
            self.assertEqual([item["target"] for item in payload["items"]], ["one.mp4", "two.jpg"])

    def test_local_rename_literal_reports_existing_target_without_looping(self):
        self._login()
        with tempfile.TemporaryDirectory() as tmpdir:
            directory = Path(tmpdir)
            (directory / "prefix-movie.mp4").write_bytes(b"source")
            (directory / "movie.mp4").write_bytes(b"target")
            response = self.client.post(
                "/extension_config",
                data={
                    "action": "rename_local_preview",
                    "rename_directory": str(directory),
                    "rename_mode": "literal",
                    "rename_pattern": "prefix-",
                    "rename_replacement": "",
                },
            )

            self.assertEqual(response.status_code, 200)
            item = response.get_json()["items"][0]
            self.assertEqual(item["target"], "movie.mp4")
            self.assertTrue(item["conflict"])

    def test_theme_assets_and_controls_render(self):
        self._login()
        private_body = self.client.get("/", follow_redirects=False).get_data(as_text=True)
        login_body = self.client.get("/web_login", follow_redirects=False).get_data(as_text=True)

        self.assertIn("home-theme-toggle", private_body)

        for body in (private_body, login_body):
            self.assertIn("moviepilot-theme.css", body)
            self.assertIn("theme.js", body)
            self.assertIn("data-theme-toggle", body)

        extension_body = self.client.get("/extension_config", follow_redirects=False).get_data(as_text=True)
        for section_id in (
            "section-startup",
            "section-hdhive",
            "section-self-service",
            "section-drama-linkage",
            "section-huangguo-short-drama",
            "section-bot",
            "section-guangya",
            "section-proxy",
            "section-storage",
            "section-risk",
        ):
            self.assertIn(f'id="{section_id}"', extension_body)
        self.assertIn('name="rename_mode"', extension_body)
        self.assertIn("直接字符替换", extension_body)
        self.assertIn("黄果短剧", extension_body)
        self.assertIn('name="huangguo_short_drama_category_urls"', extension_body)
        self.assertIn('name="huangguo_short_drama_save_path_duanju"', extension_body)
        self.assertNotIn('name="huangguo_short_drama_save_path_huanlian"', extension_body)
        self.assertNotIn('name="huangguo_short_drama_save_path_mogai"', extension_body)
        self.assertIn('name="huangguo_short_drama_save_path_manju"', extension_body)
        self.assertIn('name="huangguo_short_drama_category_manju"', extension_body)
        self.assertIn('name="category" value="duanju"', extension_body)
        self.assertIn('name="category" value="manju"', extension_body)
        self.assertNotIn('name="category" value="huanlian"', extension_body)
        self.assertNotIn('name="category" value="mogai"', extension_body)
        self.assertIn('name="huangguo_short_drama_incremental_only"', extension_body)
        self.assertNotIn('id="section-huangguo-ai-huanlian"', extension_body)
        self.assertNotIn('id="section-huangguo-ai-mogai"', extension_body)

        tokens_css = self.client.get("/static/ui-tokens.css").get_data(as_text=True)
        theme_css = self.client.get("/static/moviepilot-theme.css").get_data(as_text=True)
        self.assertIn(
            ':root[data-theme="dark"] .extension-workbench .extension-fold',
            theme_css,
        )
        self.assertIn(
            ':root[data-theme="dark"] .extension-workbench .extension-form-card .form-label',
            theme_css,
        )
        self.assertIn('--mp-font-family:', tokens_css)
        self.assertIn('font-size: 16px', theme_css)
        self.assertNotIn('fonts.googleapis.com', private_body)
        self.assertNotIn('cdn.jsdelivr.net', private_body)

    def test_public_page_has_emby_login_fields(self):
        response = self.client.get("/self_service_public", follow_redirects=False)
        body = response.get_data(as_text=True)
        self.assertEqual(response.status_code, 200)
        self.assertIn('name="emby_username"', body)
        self.assertIn('name="emby_password"', body)
        self.assertIn("Emby 账户", body)
        self.assertIn("Emby 登录", body)

    def test_self_service_result_modal_present(self):
        self._login()
        private_resp = self.client.get("/self_service", follow_redirects=False)
        private_body = private_resp.get_data(as_text=True)
        self.assertEqual(private_resp.status_code, 200)
        self.assertIn('id="selfServiceResultModal"', private_body)
        self.assertIn('id="selfServiceOpenResultBtn"', private_body)

        public_resp = self.client.get("/self_service_public", follow_redirects=False)
        public_body = public_resp.get_data(as_text=True)
        self.assertEqual(public_resp.status_code, 200)
        self.assertIn('id="selfServiceResultModal"', public_body)

    def test_public_submit_requires_emby_login(self):
        cfg = {
            "self_service_public_enabled": True,
            "self_service_public_access_key": "",
            "self_service_public_rate_limit": {"enabled": False, "window_seconds": 60, "max_requests": 5},
        }
        runtime = {
            "enabled": True,
            "targets": ["@admin"],
            "notify_targets": ["@admin"],
            "effective_targets": ["@admin"],
            "max_results": 5,
            "hdhive_api_key": "api-key",
            "use_open_api": True,
            "allow_open_api_direct": False,
            "storage_mode": "any",
            "base_url": "https://hdhive.com",
            "tmdb_api_key": "",
        }
        with patch("app.app.load_config", return_value=cfg), \
             patch("app.app._get_self_service_runtime", return_value=runtime), \
             patch("app.app._check_public_rate_limit", return_value=(True, 0)), \
             patch("app.app._submit_self_service_request") as submit_mock:
            response = self.client.post(
                "/self_service_public",
                data={"title": "示例片名", "type": "电影"},
                follow_redirects=True,
            )
        body = response.get_data(as_text=True)
        self.assertEqual(response.status_code, 200)
        self.assertIn("请先使用 Emby 账号登录", body)
        submit_mock.assert_not_called()

    def test_public_submit_after_emby_login_calls_submit(self):
        cfg = {
            "self_service_public_enabled": True,
            "self_service_public_access_key": "",
            "self_service_public_rate_limit": {"enabled": False, "window_seconds": 60, "max_requests": 5},
            "drama_calendar": {
                "emby_gap_fill": {
                    "enabled": True,
                    "base_url": "http://127.0.0.1:8096",
                    "api_key": "emby-key",
                }
            },
        }
        runtime = {
            "enabled": True,
            "targets": ["@admin"],
            "notify_targets": ["@admin"],
            "effective_targets": ["@admin"],
            "max_results": 5,
            "hdhive_api_key": "api-key",
            "use_open_api": True,
            "allow_open_api_direct": False,
            "storage_mode": "any",
            "base_url": "https://hdhive.com",
            "tmdb_api_key": "",
        }
        binding = {"account": "tester", "name": "tester", "id": "user-1", "verified": True}

        with patch("app.app.load_config", return_value=cfg), \
             patch("app.app._get_self_service_runtime", return_value=runtime), \
             patch("app.app._emby_authenticate_public_user", return_value=(binding, "")):
            login_resp = self.client.post(
                "/self_service_public",
                data={"action": "public_login", "emby_username": "tester", "emby_password": "secret"},
                follow_redirects=True,
            )
        self.assertEqual(login_resp.status_code, 200)

        with patch("app.app.load_config", return_value=cfg), \
             patch("app.app._get_self_service_runtime", return_value=runtime), \
             patch("app.app._check_public_rate_limit", return_value=(True, 0)), \
             patch("app.app._submit_self_service_request", return_value=app.response_class("ok", status=200)) as submit_mock:
            submit_resp = self.client.post(
                "/self_service_public",
                data={"action": "submit", "title": "示例片名", "type": "电影"},
                follow_redirects=False,
            )

        self.assertEqual(submit_resp.status_code, 200)
        submit_mock.assert_called_once()
        kwargs = submit_mock.call_args.kwargs
        self.assertEqual(kwargs.get("source_label"), "公共入口")
        self.assertIsInstance(kwargs.get("requester_binding_override"), dict)
        self.assertEqual(kwargs.get("requester_binding_override", {}).get("account"), "tester")

    def test_public_page_shows_current_user_recent_records(self):
        cfg = {
            "self_service_public_enabled": True,
            "self_service_public_access_key": "",
            "self_service_public_rate_limit": {"enabled": False, "window_seconds": 60, "max_requests": 5},
            "drama_calendar": {
                "emby_gap_fill": {
                    "enabled": True,
                    "base_url": "http://127.0.0.1:8096",
                    "api_key": "emby-key",
                }
            },
        }
        runtime = {
            "enabled": True,
            "targets": ["@admin"],
            "notify_targets": ["@admin"],
            "effective_targets": ["@admin"],
            "max_results": 5,
            "hdhive_api_key": "api-key",
            "use_open_api": True,
            "allow_open_api_direct": False,
            "storage_mode": "any",
            "base_url": "https://hdhive.com",
            "tmdb_api_key": "",
        }
        with self.client.session_transaction() as sess:
            sess["self_service_public_emby_auth"] = {
                "account": "tester",
                "name": "tester",
                "id": "user-1",
                "verified": True,
                "at": time.time(),
            }

        recent = [{
            "request_id": "rid-1",
            "status": "success",
            "message": "✅ 资源已入库，请等待3-5分钟后进入服务器观看。",
            "detail": "片名: 示例片名",
            "updated_at": time.time(),
            "updated_at_str": "2026-04-21 00:00:00",
        }]
        with patch("app.app.load_config", return_value=cfg), \
             patch("app.app._get_self_service_runtime", return_value=runtime), \
             patch("app.app._list_self_service_results_for_binding", return_value=recent):
            response = self.client.get("/self_service_public", follow_redirects=False)
        body = response.get_data(as_text=True)
        self.assertEqual(response.status_code, 200)
        self.assertIn("我的申请记录", body)
        self.assertIn("示例片名", body)
        self.assertIn('data-self-service-open-rid="rid-1"', body)

    def test_public_delete_success_record(self):
        with self.client.session_transaction() as sess:
            sess["self_service_public_emby_auth"] = {
                "account": "tester",
                "name": "tester",
                "id": "user-1",
                "verified": True,
                "at": time.time(),
            }
        delete_payload = {
            "ok": True,
            "item_id": "item-1",
            "item_name": "示例片名",
            "item_year": "2024",
            "title": "示例片名",
            "year": "2024",
            "type": "电影",
        }
        with patch("app.app.load_config", return_value={}), \
             patch("app.app._get_self_service_result_for_context", return_value={"status": "success", "requester_account": "tester"}), \
             patch("app.app._emby_delete_media_for_result", return_value=delete_payload) as delete_mock, \
             patch("app.app._set_self_service_result") as set_result_mock:
            response = self.client.post("/self_service_public_delete", data={"rid": "rid-success"}, follow_redirects=False)
        self.assertEqual(response.status_code, 302)
        delete_mock.assert_called_once()
        set_result_mock.assert_called_once()

    def test_public_delete_non_success_record_rejected(self):
        with self.client.session_transaction() as sess:
            sess["self_service_public_emby_auth"] = {
                "account": "tester",
                "name": "tester",
                "id": "user-1",
                "verified": True,
                "at": time.time(),
            }
        with patch("app.app._get_self_service_result_for_context", return_value={"status": "processing"}), \
             patch("app.app._emby_delete_media_for_result") as delete_mock:
            response = self.client.post("/self_service_public_delete", data={"rid": "rid-running"}, follow_redirects=True)
        body = response.get_data(as_text=True)
        self.assertEqual(response.status_code, 200)
        self.assertIn("仅可删除申请成功的资源记录", body)
        delete_mock.assert_not_called()

    def test_verify_code_redirects_without_auth_flow(self):
        self._login()
        response = self.client.get("/verify_code", follow_redirects=False)
        self.assertEqual(response.status_code, 302)
        self.assertTrue(response.headers.get("Location", "").endswith("/login"))

    def test_private_pages_render_when_logged_in(self):
        self._login()
        checks = [
            ("/", "控制台"),
            ("/config", "Telegram 配置中心"),
            ("/config/rules", "Telegram 规则"),
            ("/extension_config", "扩展配置"),
            ("/file_config", "文件同步配置中心"),
            ("/file_config/global", "文件同步全局"),
            ("/drama_calendar", "追剧配置中心"),
            ("/watch_calendar", "追剧日历"),
            ("/logs", "Emby 管理日志"),
            ("/monitor_log", "Telegram 日志中心"),
            ("/emby_manage_log", "Emby 管理日志"),
            ("/file_monitor_log", "文件同步日志中心"),
            ("/drama_calendar_log", "追剧日志中心"),
            ("/avdb_log", "AVDB 自动下载日志"),
            ("/huangguo_short_drama_log", "黄果内容日志"),
            ("/downloader", "万能下载工具"),
            ("/self_service", "自助观影中心"),
        ]

        for path, marker in checks:
            with self.subTest(path=path):
                response = self.client.get(path, follow_redirects=False)
                body = response.get_data(as_text=True)
                self.assertEqual(response.status_code, 200)
                self.assertIn(marker, body)

    def test_file_monitor_log_filters_result_lines_by_default(self):
        self._login()
        sample_lines = [
            "[2026-12-03 10:00:00] [INFO] ⏳ 等待云端上传完成，暂不交给整理程序: a.mkv",
            "[2026-12-03 10:00:01] [INFO] ⏭️ 文件未变化且已同步，跳过重复上传: b.mkv",
            "[2026-12-03 10:00:02] [INFO] ✅ 115 已确认大小和 SHA1，已移入待整理目录: c.mkv",
            "[2026-12-03 10:00:03] [ERROR] ❌ 文件复制失败: d.mkv",
            "[2026-12-03 10:00:04] [ERROR] ⚠️ 115 秒传失败，保留源文件: e.mkv",
        ]
        with patch.object(
            app_module.file_monitor_mgr,
            "get_full_log_lines",
            return_value=list(sample_lines),
        ):
            # 默认：仅成功/失败行
            response = self.client.get("/file_monitor_log_data")
            self.assertEqual(response.status_code, 200)
            output = response.get_json()["log_output"]
            self.assertIn("c.mkv", output)
            self.assertIn("d.mkv", output)
            self.assertIn("e.mkv", output)
            self.assertNotIn("a.mkv", output)
            self.assertNotIn("b.mkv", output)

            # show_all=1：过程日志也展示
            response_all = self.client.get("/file_monitor_log_data?show_all=1")
            self.assertEqual(response_all.status_code, 200)
            output_all = response_all.get_json()["log_output"]
            self.assertIn("a.mkv", output_all)
            self.assertIn("b.mkv", output_all)
            self.assertIn("c.mkv", output_all)

            # last_key 兼容：同模式下 last_key 命中返回 changed=False
            key = response.get_json()["key"]
            response_cached = self.client.get(f"/file_monitor_log_data?last_key={key}")
            self.assertEqual(response_cached.status_code, 200)
            self.assertFalse(response_cached.get_json()["changed"])

    def test_logged_in_json_endpoints_return_success(self):
        self._login()

        get_checks = [
            "/monitor_log_data",
            "/emby_manage_log_data",
            "/file_monitor_log_data",
            "/drama_calendar_log_data",
            "/avdb_log_data",
            "/huangguo_short_drama_log_data",
            "/api/huangguo-short-drama/status",
            "/downloader/log_data",
            "/self_service_result",
        ]
        for path in get_checks:
            with self.subTest(path=path):
                response = self.client.get(path)
                self.assertEqual(response.status_code, 200)
                self.assertTrue(response.is_json)

        response = self.client.post("/api/browse_dir", json={"path": "."})
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.is_json)
        payload = response.get_json()
        self.assertIsInstance(payload, dict)
        self.assertIn("items", payload)

    def test_emby_delete_item_exception_returns_json(self):
        self._login()
        cfg = {
            "drama_calendar": {
                "emby_gap_fill": {
                    "base_url": "http://emby",
                    "api_key": "key",
                }
            }
        }
        with patch("app.app.load_config", return_value=cfg), \
             patch("app.app._delete_emby_version_via_emby", side_effect=RuntimeError("boom")):
            response = self.client.post(
                "/emby",
                data={"action": "delete_emby_item", "item_id": "item-1", "item_name": "示例片名"},
                headers={"X-Requested-With": "XMLHttpRequest", "Accept": "application/json"},
            )

        self.assertEqual(response.status_code, 500)
        self.assertTrue(response.is_json)
        payload = response.get_json()
        self.assertFalse(payload.get("success"))
        self.assertIn("删除请求异常", payload.get("message", ""))
        self.assertIn("boom", payload.get("message", ""))
        self.assertEqual(payload.get("item_id"), "item-1")

    def test_emby_reporting_media_rows_resolve_primary_image(self):
        rows = [{
            "label": "示例电影",
            "kind": "电影",
            "count": 10,
            "item_id": "",
            "image_tag": "",
            "year": "",
        }]
        payload = {
            "Items": [{
                "Id": "movie-1",
                "Name": "示例电影",
                "OriginalTitle": "Example Movie",
                "Type": "Movie",
                "ProductionYear": 2026,
                "ImageTags": {"Primary": "poster-tag"},
            }]
        }
        with patch.object(app_module, "_emby_request_json_cached", return_value=(True, payload, "")):
            app_module._emby_reporting_enrich_media_rows(
                "http://emby",
                "api-key",
                "user-1",
                rows,
            )

        self.assertEqual(rows[0]["item_id"], "movie-1")
        self.assertEqual(rows[0]["image_tag"], "poster-tag")
        self.assertEqual(rows[0]["year"], "2026")

    def test_emby_primary_image_proxy_returns_image(self):
        self._login()
        cfg = {
            "drama_calendar": {
                "emby_gap_fill": {
                    "base_url": "http://emby",
                    "api_key": "api-key",
                }
            }
        }

        class FakeImageResponse:
            status_code = 200
            content = b"fake-jpeg"
            headers = {"Content-Type": "image/jpeg"}

        with patch("app.app.load_config", return_value=cfg), \
             patch("app.app._requests_get", return_value=FakeImageResponse()) as image_get:
            response = self.client.get("/api/emby/item/movie-1/primary-image?h=420&tag=poster-tag")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data, b"fake-jpeg")
        self.assertEqual(response.mimetype, "image/jpeg")
        self.assertIn("max-age=300", response.headers.get("Cache-Control", ""))
        image_get.assert_called_once()

    def test_emby_bulk_delete_exception_returns_json(self):
        self._login()
        cfg = {
            "drama_calendar": {
                "emby_gap_fill": {
                    "base_url": "http://emby",
                    "api_key": "key",
                }
            }
        }
        selected = '{"action":"item","item_id":"item-1","label":"示例片名"}'
        with patch("app.app.load_config", return_value=cfg), \
             patch("app.app._emby_delete_selected_versions", side_effect=RuntimeError("bulk boom")):
            response = self.client.post(
                "/emby",
                data={"action": "bulk_delete_emby_versions", "selected_version": selected},
                headers={"X-Requested-With": "XMLHttpRequest", "Accept": "application/json"},
            )

        self.assertEqual(response.status_code, 500)
        self.assertTrue(response.is_json)
        payload = response.get_json()
        self.assertFalse(payload.get("success"))
        self.assertIn("bulk boom", payload.get("message", ""))

    def test_emby_delete_version_logging_does_not_conflict_with_action_field(self):
        cfg = {
            "drama_calendar": {
                "emby_gap_fill": {
                    "base_url": "http://emby",
                    "api_key": "key",
                    "user_id": "user-1",
                }
            }
        }
        with patch.object(app_module, "_append_emby_gap_fill_log"), \
             patch.object(app_module, "_append_emby_manage_log") as manage_log_mock, \
             patch.object(app_module, "_emby_delete_item", return_value=(True, "")) as delete_mock:
            ok, err = app_module._delete_emby_version_via_emby(
                cfg,
                action="item",
                item_id="item-1",
            )

        self.assertTrue(ok)
        self.assertEqual(err, "")
        delete_mock.assert_called_once()
        manage_log_mock.assert_called_once()
        self.assertIn("delete_action=item", manage_log_mock.call_args.args[0][0])

    def test_three_ui_skins_assets_and_controls_present(self):
        self._login()
        index_html = self.client.get("/").get_data(as_text=True)
        self.assertIn("ui-skins.css", index_html)
        self.assertIn('data-skin-option="minimal"', index_html)
        self.assertIn('data-skin-option="cinema"', index_html)
        self.assertIn('data-skin-option="bento"', index_html)
        self.assertIn("data-skin-cycle", index_html)

        skins_css = self.client.get("/static/ui-skins.css").get_data(as_text=True)
        for skin in ("minimal", "cinema", "bento"):
            self.assertIn(f':root[data-skin="{skin}"]', skins_css)
            self.assertIn(f':root[data-skin="{skin}"][data-theme="dark"]', skins_css)

        theme_js = self.client.get("/static/theme.js").get_data(as_text=True)
        self.assertIn("tfm-ui-skin", theme_js)
        self.assertIn("TFMTheme", theme_js)

    def test_same_origin_csrf_guard_blocks_cross_origin_post(self):
        self._login()
        # Cross-origin POST is rejected with 403
        res_bad = self.client.post(
            "/api/play_proxy/save",
            json={},
            headers={"Origin": "https://evil.example.com"},
        )
        self.assertEqual(res_bad.status_code, 403)

        # Null origin POST is rejected with 403
        res_null = self.client.post(
            "/api/play_proxy/save",
            json={},
            headers={"Origin": "null"},
        )
        self.assertEqual(res_null.status_code, 403)

        # Same-origin via X-Forwarded-Host passes CSRF guard (not 403)
        res_ok = self.client.post(
            "/web_login",
            data={"password": "wrong"},
            headers={
                "Origin": "https://panel.example.com",
                "X-Forwarded-Host": "panel.example.com",
            },
        )
        self.assertNotEqual(res_ok.status_code, 403)

        # Reverse proxy rewriting Host to internal IP without X-Forwarded-Host:
        # modern browsers send Sec-Fetch-Site: same-origin, which must pass.
        res_proxy_fetch_meta = self.client.post(
            "/web_login",
            data={"password": "wrong"},
            headers={
                "Origin": "https://netcup.example.com:8443",
                "Sec-Fetch-Site": "same-origin",
            },
        )
        self.assertNotEqual(res_proxy_fetch_meta.status_code, 403)

        # Browser-asserted cross-site request must always be rejected
        res_cross_meta = self.client.post(
            "/web_login",
            data={"password": "wrong"},
            headers={
                "Origin": "https://evil.example.com",
                "Sec-Fetch-Site": "cross-site",
            },
        )
        self.assertEqual(res_cross_meta.status_code, 403)

        # Reverse proxy with external port in Origin + X-Forwarded-Host without port passes
        res_proxy_port = self.client.post(
            "/web_login",
            data={"password": "wrong"},
            headers={
                "Origin": "https://netcup.example.com:8443",
                "X-Forwarded-Host": "netcup.example.com",
                "X-Forwarded-Proto": "https",
            },
        )
        self.assertNotEqual(res_proxy_port.status_code, 403)

    def test_config_and_file_config_escape_single_quotes_in_data_attrs(self):
        self._login()
        base_cfg = app_module.load_config()
        fake_cfg = dict(base_cfg)
        fake_cfg["group_order"] = ["默认分组"]
        fake_cfg["restricted_channels"] = [
            {
                "channel_id": -1001,
                "channel_name": "Don't Break <script>",
                "group_name": "默认分组",
                "enabled": True,
            }
        ]
        fake_cfg["file_monitoring_tasks"] = [
            {
                "source_dir": "/src/Don't",
                "destination_dir": '/dst/"a"',
                "target_dir": "/dst/a",
                "action": "copy",
                "enabled": True,
            }
        ]
        with patch("app.app.load_config", return_value=fake_cfg):
            cfg_html = self.client.get("/config").get_data(as_text=True)
            fc_html = self.client.get("/file_config").get_data(as_text=True)
        self.assertIn('data-entry="', cfg_html)
        self.assertNotIn("data-entry='", cfg_html)
        self.assertNotIn("Don't Break <script>", cfg_html)
        self.assertIn('data-task="', fc_html)
        self.assertNotIn("data-task='", fc_html)

        import json as _json
        from html.parser import HTMLParser as _HTMLParser

        class _AttrExtractor(_HTMLParser):
            def __init__(self, attr_name):
                super().__init__()
                self.attr_name = attr_name
                self.values = []

            def handle_starttag(self, tag, attrs):
                for key, value in attrs:
                    if key == self.attr_name:
                        self.values.append(value)

        entry_parser = _AttrExtractor("data-entry")
        entry_parser.feed(cfg_html)
        self.assertEqual(len(entry_parser.values), 1)
        parsed_entry = _json.loads(entry_parser.values[0])
        self.assertEqual(parsed_entry["channel_name"], "Don't Break <script>")

        task_parser = _AttrExtractor("data-task")
        task_parser.feed(fc_html)
        self.assertEqual(len(task_parser.values), 1)
        parsed_task = _json.loads(task_parser.values[0])
        self.assertEqual(parsed_task["source_dir"], "/src/Don't")
        self.assertEqual(parsed_task["destination_dir"], '/dst/"a"')
        self.assertEqual(parsed_task["action"], "copy")

    def test_responses_include_baseline_security_headers(self):
        response = self.client.get("/web-login")
        self.assertEqual(response.headers.get("X-Content-Type-Options"), "nosniff")
        self.assertEqual(response.headers.get("X-Frame-Options"), "SAMEORIGIN")
        self.assertEqual(response.headers.get("Referrer-Policy"), "same-origin")

    def test_frontend_perf_optimizations_and_lazy_endpoints(self):
        import gzip as _gzip
        import re as _re
        from pathlib import Path as _Path

        self._login()

        # 1. 首页与追剧页 HTML 体积显著下降（不再内联全部历史版本 / 大名单条目）
        home_resp = self.client.get("/")
        self.assertEqual(home_resp.status_code, 200)
        home_raw = home_resp.get_data()
        self.assertLess(len(home_raw), 60 * 1024)
        self.assertIn(b"releaseNotesExtraContainer", home_raw)

        with patch.object(
            app_module,
            "_build_drama_library_merged_view",
            return_value={"items": [{"title": "示例剧集", "category": "tv", "sources": ["calendar"], "source_labels": ["日历"], "status": "ongoing"}], "source_tags": []},
        ):
            drama_resp = self.client.get("/drama_calendar")
        self.assertEqual(drama_resp.status_code, 200)
        drama_raw = drama_resp.get_data()
        self.assertLess(len(drama_raw), 120 * 1024)
        self.assertIn(b"data-items-url=", drama_raw)
        self.assertNotIn("示例剧集".encode("utf-8"), drama_raw)

        # 2. 惰性加载接口返回预期结构
        rel_resp = self.client.get("/api/release_history")
        self.assertEqual(rel_resp.status_code, 200)
        rel_json = rel_resp.get_json()
        self.assertTrue(rel_json.get("success"))
        self.assertEqual(rel_json.get("total"), len(app_module.RELEASE_HISTORY))
        self.assertEqual(len(rel_json.get("items") or []), max(0, len(app_module.RELEASE_HISTORY) - 5))

        lib_resp = self.client.get("/api/drama_calendar/library_items")
        self.assertEqual(lib_resp.status_code, 200)
        lib_json = lib_resp.get_json()
        self.assertTrue(lib_json.get("success"))
        self.assertIsInstance(lib_json.get("items"), list)
        self.assertIsInstance(lib_json.get("source_tags"), list)

        # 3. Gzip 压缩协商（带 Accept-Encoding: gzip 返回压缩体，不带返回明文）
        gz_resp = self.client.get("/", headers={"Accept-Encoding": "gzip"})
        self.assertEqual(gz_resp.headers.get("Content-Encoding"), "gzip")
        self.assertIn("Accept-Encoding", gz_resp.headers.get("Vary") or "")
        gz_body = gz_resp.get_data()
        self.assertLess(len(gz_body), len(home_raw))
        self.assertEqual(_gzip.decompress(gz_body), home_raw)
        self.assertIsNone(home_resp.headers.get("Content-Encoding"))

        # 4. 所有模板中的 .css / .js 静态链接均含 v= 版本指纹
        tpl_dir = _Path(__file__).resolve().parent.parent / "app" / "templates"
        static_re = _re.compile(r"url_for\(\s*['\"]static['\"]\s*,\s*filename=['\"][^'\"]+\.(?:css|js)['\"]([^)]*)\)")
        for tpl_path in sorted(tpl_dir.glob("*.html")):
            text = tpl_path.read_text(encoding="utf-8")
            for match in static_re.finditer(text):
                self.assertIn("v=", match.group(1), f"{tpl_path.name} missing v= in {match.group(0)}")

        # 5. 主题 CSS 不再含重型全屏模糊动画与 background-attachment: fixed
        for css_name in ("ui-theme.css", "ui-skins.css"):
            css_text = self.client.get(f"/static/{css_name}").get_data(as_text=True)
            self.assertNotIn("background-attachment: fixed", css_text, css_name)
            self.assertNotIn("animation: aurora-drift", css_text, css_name)
            self.assertNotIn("animation: aurora-glow-pulse", css_text, css_name)
            self.assertNotIn("filter: blur(30px)", css_text, css_name)
            self.assertNotIn("filter: blur(48px)", css_text, css_name)

    def test_homepage_renders_playback_proxy_hero_and_banner_cards(self):
        self._login()

        # 1. 未启用态：同时渲染顶部 302 小卡片和独立长条卡片，且总体积 < 60KB
        disabled_summary = {
            "enabled": False,
            "state_label": "未启用",
            "state_tone": "warning",
            "servers": [],
            "servers_ok": 0,
            "servers_total": 0,
            "accounts": [],
            "accounts_ok": 0,
            "accounts_total": 0,
            "accounts_cooldown": 0,
            "active_plays": 0,
            "cache_alive": 0,
            "cache_entries": 0,
            "play_copies_count": 0,
            "redirect_24h": 0,
            "blocked_24h": 0,
            "other_24h": 0,
            "total_24h": 0,
            "last_access": None,
        }
        with patch("app.play_proxy.get_dashboard_summary", return_value=disabled_summary):
            resp_off = self.client.get("/", follow_redirects=False)
        raw_off = resp_off.get_data()
        body_off = raw_off.decode("utf-8")
        self.assertEqual(resp_off.status_code, 200)
        self.assertLess(len(raw_off), 60 * 1024)
        self.assertIn('id="heroProxyMetric"', body_off)
        self.assertIn('id="homeProxyBanner"', body_off)
        self.assertIn('data-enabled="0"', body_off)
        self.assertIn("302 播放代理", body_off)
        self.assertIn("前往配置", body_off)
        self.assertNotIn(">实时<", body_off)

        # 2. 启用态：渲染入口端口、账号胶囊、活跃播放路数、24h 直链和最近播放
        enabled_summary = {
            "enabled": True,
            "state_label": "运行中",
            "state_tone": "ok",
            "servers": [
                {"name": "emby主号", "proxy_port": 9500, "mounted_path": "/playproxy/emby主号", "switch": True, "running": True, "ok": True},
                {"name": "emby小号", "proxy_port": 9501, "mounted_path": "/playproxy/emby小号", "switch": True, "running": True, "ok": True},
            ],
            "servers_ok": 2,
            "servers_total": 2,
            "accounts": [
                {"name": "主号", "cloud": "115", "available": True, "init_error": "", "risk_cooldown_remaining": 0, "risk_reason": "", "active_plays": 1},
                {"name": "小号", "cloud": "115", "available": True, "init_error": "", "risk_cooldown_remaining": 0, "risk_reason": "", "active_plays": 0},
            ],
            "accounts_ok": 2,
            "accounts_total": 2,
            "accounts_cooldown": 0,
            "active_plays": 1,
            "cache_alive": 4,
            "cache_entries": 5,
            "play_copies_count": 2,
            "redirect_24h": 18,
            "blocked_24h": 1,
            "other_24h": 0,
            "total_24h": 19,
            "last_access": {
                "time": "17:20",
                "entry": "emby主号",
                "user": "alice",
                "item_name": "测试影片",
                "action": "302直链",
                "account": "主号",
            },
        }
        with patch("app.play_proxy.get_dashboard_summary", return_value=enabled_summary):
            resp_on = self.client.get("/", follow_redirects=False)
        raw_on = resp_on.get_data()
        body_on = raw_on.decode("utf-8")
        self.assertEqual(resp_on.status_code, 200)
        self.assertLess(len(raw_on), 60 * 1024)
        self.assertIn('data-enabled="1"', body_on)
        self.assertIn("在播 1 路", body_on)
        self.assertIn(":9500", body_on)
        self.assertIn(":9501", body_on)
        self.assertIn("emby主号", body_on)
        self.assertIn("▶1", body_on)
        self.assertIn("17:20 · 主号 · 测试影片", body_on)
        self.assertNotIn(">实时<", body_on)


if __name__ == "__main__":
    unittest.main()
