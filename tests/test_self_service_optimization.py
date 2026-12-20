import json
import os
import re
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import app.app as app_module


def _ready_runtime(**overrides):
    data = {
        "enabled": True,
        "targets": ["@admin"],
        "notify_targets": ["@admin"],
        "effective_targets": ["@admin"],
        "max_results": 5,
        "hdhive_api_key": "api-key",
        "hdhive_open_api_access_token": "tok",
        "hdhive_open_api_direct_ready": True,
        "hdhive_open_api_relay_ready": False,
        "hdhive_symedia_bridge_ready": False,
        "use_open_api": True,
        "resource_provider": "hdhive",
        "allow_open_api_direct": False,
        "storage_mode": "115",
        "base_url": "https://hdhive.com",
        "tmdb_api_key": "",
    }
    data.update(overrides)
    return data


class SelfServiceOptimizationTestCase(unittest.TestCase):
    def setUp(self):
        app_module._PUBLIC_RATE_LIMIT_CACHE.clear()

    def test_submit_normalizes_valid_year_and_rejects_invalid_year(self):
        cfg = {"self_service_enabled": True}
        runtime = _ready_runtime()
        with app_module.app.test_request_context(
            "/self_service",
            method="POST",
            data={"title": "沙丘2", "type": "电影", "year": "2024年"},
        ), patch.object(app_module, "_set_self_service_result") as set_result, \
             patch.object(app_module, "_self_service_notify_submit"), \
             patch("app.services.self_service_service.threading.Thread") as mock_thread:
            mock_thread.return_value.start.return_value = None
            resp = app_module._submit_self_service_request(
                cfg,
                runtime,
                source_label="登录入口",
                endpoint="self_service_request",
                disabled_message="disabled",
                missing_targets_message="missing",
            )
            self.assertEqual(resp.status_code, 302)
            mock_thread.assert_called_once()
            payload = mock_thread.call_args.kwargs["args"][0]
            self.assertEqual(payload["year"], "2024")
            self.assertEqual(set_result.call_args.kwargs["extras"]["request_year"], "2024")

        with app_module.app.test_request_context(
            "/self_service",
            method="POST",
            data={"title": "沙丘2", "type": "电影", "year": "abcd"},
        ), patch.object(app_module, "_set_self_service_result") as set_result, \
             patch("app.services.self_service_service.threading.Thread") as mock_thread:
            resp = app_module._submit_self_service_request(
                cfg,
                runtime,
                source_label="登录入口",
                endpoint="self_service_request",
                disabled_message="disabled",
                missing_targets_message="missing",
            )
            self.assertEqual(resp.status_code, 302)
            mock_thread.assert_not_called()
            set_result.assert_not_called()

    def test_emby_auth_stops_on_401_and_falls_back_on_404(self):
        resp_401 = Mock(status_code=401, text="unauthorized")
        resp_401.json.return_value = {"Message": "bad creds"}
        with patch.object(app_module.requests, "post", return_value=resp_401) as mock_post:
            binding, err = app_module._emby_authenticate_public_user("http://emby:8096", "alice", "wrong")
        self.assertEqual(binding, {})
        self.assertEqual(err, "Emby 用户名或密码错误。")
        self.assertEqual(mock_post.call_count, 1)

        resp_404 = Mock(status_code=404, text="not found")
        resp_404.json.return_value = {}
        resp_200 = Mock(status_code=200, text="{}")
        resp_200.json.return_value = {"User": {"Id": "u1", "Name": "alice"}, "AccessToken": "tok"}
        with patch.object(app_module.requests, "post", side_effect=[resp_404, resp_200]) as mock_post:
            binding, err = app_module._emby_authenticate_public_user("http://emby:8096", "alice", "ok")
        self.assertEqual(err, "")
        self.assertEqual(binding["id"], "u1")
        self.assertEqual(mock_post.call_count, 2)
        self.assertTrue(mock_post.call_args_list[1].args[0].endswith("/emby/Users/AuthenticateByName"))

    def test_public_login_rate_limit_isolated_and_constant_time_compare(self):
        cfg = {
            "self_service_public_enabled": True,
            "self_service_public_access_key": "secret-pass",
            "self_service_public_rate_limit": {"enabled": True, "window_seconds": 60, "max_requests": 1},
            "drama_calendar": {"emby_gap_fill": {"enabled": True, "base_url": "http://emby:8096", "api_key": "k"}},
        }
        client = app_module.app.test_client()
        with patch("app.app.load_config", return_value=cfg), \
             patch("app.app._get_self_service_runtime", return_value=_ready_runtime()), \
             patch("app.app._emby_authenticate_public_user") as auth_mock, \
             patch("app.routes.self_service_routes.hmac.compare_digest", wraps=__import__("hmac").compare_digest) as cmp_mock:
            # max_requests=1 => login_max = max(5, min(3, 20)) = 5
            for _ in range(5):
                resp = client.post(
                    "/self_service_public",
                    data={"action": "public_login", "access_key": "wrong", "emby_username": "u", "emby_password": "p"},
                    follow_redirects=False,
                )
                self.assertEqual(resp.status_code, 302)
            key_calls = [c for c in cmp_mock.call_args_list if c.args == ("wrong", "secret-pass")]
            self.assertEqual(len(key_calls), 5)
            auth_mock.assert_not_called()

            # 第 6 次应触发独立 login: 限流
            blocked = client.post(
                "/self_service_public",
                data={"action": "public_login", "access_key": "secret-pass", "emby_username": "u", "emby_password": "p"},
                follow_redirects=True,
            )
            self.assertIn("登录尝试过于频繁", blocked.get_data(as_text=True))
            auth_mock.assert_not_called()

        # 确认 login: 前缀不会污染提交配额桶
        self.assertTrue(any(k.startswith("login:") for k in app_module._PUBLIC_RATE_LIMIT_CACHE))
        self.assertFalse(any(not k.startswith("login:") for k in app_module._PUBLIC_RATE_LIMIT_CACHE))

    def test_save_self_service_results_is_atomic_without_leftover_tmp(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            target = os.path.join(tmpdir, "self_service_results.json")
            with patch.object(app_module, "SELF_SERVICE_RESULT_FILE", target):
                app_module._save_self_service_results({"rid-1": {"status": "success", "message": "ok"}})
            files = sorted(os.listdir(tmpdir))
            self.assertEqual(files, ["self_service_results.json"])
            loaded = json.loads(Path(target).read_text(encoding="utf-8"))
            self.assertEqual(loaded["rid-1"]["status"], "success")

    def test_templates_contracts_and_xss_safe_request_id(self):
        client = app_module.app.test_client()
        with client.session_transaction() as sess:
            sess["logged_in"] = True

        evil_rid = 'x" onload="alert(1)'
        with patch("app.app.load_config", return_value={"self_service_public_enabled": True}), \
             patch("app.app._get_self_service_runtime", return_value=_ready_runtime()), \
             patch("app.app._list_self_service_results", return_value=[]):
            priv_html = client.get("/self_service", query_string={"rid": evil_rid}).get_data(as_text=True)

        self.assertIn("pages/self_service.js", priv_html)
        self.assertIn("/extension_config#section-self-service", priv_html)
        self.assertNotIn("服务摘要", priv_html)
        self.assertNotIn('onclick="return confirm', priv_html)
        self.assertNotIn("#1f2937", priv_html)
        self.assertNotIn('onload="alert(1)', priv_html)
        self.assertIn("data-request-id=", priv_html)
        self.assertTrue("&#34;" in priv_html or "&quot;" in priv_html)

        with patch("app.app.load_config", return_value={"self_service_public_enabled": True}), \
             patch("app.app._get_self_service_runtime", return_value=_ready_runtime()):
            pub_html = client.get("/self_service_public").get_data(as_text=True)

        self.assertIn("pages/self_service.js", pub_html)
        self.assertNotIn('onclick="return confirm', pub_html)
        self.assertNotIn("#1f2937", pub_html)

        for html_doc in (priv_html, pub_html):
            inline_js = [
                m.group(0)
                for m in re.finditer(r"<script\b([^>]*)>(.*?)</script>", html_doc, flags=re.IGNORECASE | re.DOTALL)
                if "src=" not in m.group(1).lower()
                and 'type="application/json"' not in m.group(1).lower()
                and m.group(2).strip()
            ]
            self.assertTrue(all("selfServiceResultModal" not in s and "manualTransfer" not in s for s in inline_js))


if __name__ == "__main__":
    unittest.main()
