# -*- coding: utf-8 -*-
"""影巢监控自动解锁积分上限（hdhive_auto_unlock_max_points）测试。

约定：
- 上限 0 = 不限制，不在解锁请求里携带 max_score；
- 上限 >0 时，监控自动解锁的三个通道（Open API 直连 / Open API 中转 /
  Symedia 桥接）都要在请求体里带上 max_score，由服务端封顶；
- 自助解析（app.py）不受影响。
"""
import os
import unittest
from unittest.mock import Mock, patch

import telegram_monitor as tm


def _config_with(points):
    return {"hdhive_auto_unlock_max_points": points}


class TestHdhiveAutoUnlockMaxPoints(unittest.TestCase):
    def test_normalize_points(self):
        self.assertEqual(tm._normalize_hdhive_auto_unlock_max_points(None), 0)
        self.assertEqual(tm._normalize_hdhive_auto_unlock_max_points(""), 0)
        self.assertEqual(tm._normalize_hdhive_auto_unlock_max_points("6"), 6)
        self.assertEqual(tm._normalize_hdhive_auto_unlock_max_points(3), 3)
        self.assertEqual(tm._normalize_hdhive_auto_unlock_max_points(-5), 0)
        self.assertEqual(tm._normalize_hdhive_auto_unlock_max_points("abc"), 0)

    def test_getter_reads_runtime_config(self):
        with patch.object(tm, "_get_hdhive_runtime_config", return_value=_config_with(8)):
            self.assertEqual(tm._get_hdhive_auto_unlock_max_points(), 8)
        with patch.object(tm, "_get_hdhive_runtime_config", return_value=_config_with(0)):
            self.assertEqual(tm._get_hdhive_auto_unlock_max_points(), 0)

    def test_open_api_unlock_omits_max_score_when_unlimited(self):
        with patch.object(tm, "_hdhive_open_api_request", return_value={"success": True}) as req:
            tm._hdhive_open_api_unlock("https://re0.me", "key", "slug123", max_score=0)
        body = req.call_args.kwargs.get("json_body")
        self.assertIsNotNone(body)
        self.assertNotIn("max_score", body)

    def test_open_api_unlock_carries_max_score_when_capped(self):
        with patch.object(tm, "_hdhive_open_api_request", return_value={"success": True}) as req:
            tm._hdhive_open_api_unlock("https://re0.me", "key", "slug123", max_score=6)
        body = req.call_args.kwargs.get("json_body")
        self.assertEqual(body.get("max_score"), 6)

    def test_relay_unlock_carries_max_score_when_capped(self):
        with patch.object(tm, "_hdhive_open_api_relay_request", return_value={"success": True}) as req:
            tm._hdhive_open_api_relay_unlock(
                "https://relay.example", "token", "ABCDEFGHIJKLMNOP", max_score=4
            )
        body = req.call_args.kwargs.get("json_body")
        self.assertEqual(body.get("max_score"), 4)

    def test_relay_unlock_omits_max_score_when_unlimited(self):
        with patch.object(tm, "_hdhive_open_api_relay_request", return_value={"success": True}) as req:
            tm._hdhive_open_api_relay_unlock("https://relay.example", "token", "ABCDEFGHIJKLMNOP")
        body = req.call_args.kwargs.get("json_body")
        self.assertIsNotNone(body)
        self.assertNotIn("max_score", body)

    def test_symedia_bridge_resolve_carries_max_score_when_capped(self):
        bridge = {
            "enabled": True,
            "direct_enabled": True,
            "base_url": "https://symedia.example",
            "api_base": "https://symedia.example/api/v1",
            "username": "u",
            "password": "p",
            "direct_auth_ready": True,
            "relay_ready": False,
            "auth_ready": True,
            "ready": True,
            "cloud_type": "channel_115",
            "storage": "115",
            "share_resolve_path": "",
        }
        captured = []

        def fake_request(_bridge, method, path, *, json_body=None, timeout=20):
            captured.append(json_body)
            return {"success": True, "data": {"full_url": "https://115.com/s/xyz?password=abcd"}}

        cfg = {"hdhive_auto_unlock_max_points": 9, "hdhive_base_url": "https://re0.me"}
        with patch.object(tm, "_get_hdhive_symedia_bridge_config", return_value=bridge), \
             patch.object(tm, "_hdhive_symedia_bridge_request", side_effect=fake_request):
            resp = tm._hdhive_symedia_bridge_resolve_115_share_url(
                "https://re0.me/resource/115/ABCDEFGHIJKLMNOP",
                config_obj=cfg,
                max_score=9,
            )
        self.assertTrue(resp.get("success"))
        self.assertEqual(captured[0].get("max_score"), 9)


if __name__ == "__main__":
    unittest.main()


class TestHdhiveRelayServerMaxScoreCap(unittest.TestCase):
    """中转服务端：app 端解锁透传 max_score + 服务端强制封顶解析。"""

    @classmethod
    def setUpClass(cls):
        import app.app as app_module
        cls.app_module = app_module

    def test_app_unlock_carries_max_score_when_capped(self):
        m = self.app_module
        with patch.object(m, "_hdhive_open_api_request", return_value={"success": True}) as req, \
             patch.object(m, "_hdhive_unlock_response_once", side_effect=lambda _b, _s, fn: fn()):
            m._hdhive_open_api_unlock("https://re0.me", "key", "slug123", max_score=7)
        body = req.call_args.kwargs.get("json_body")
        self.assertEqual(body.get("max_score"), 7)

    def test_app_unlock_omits_max_score_when_unlimited(self):
        m = self.app_module
        with patch.object(m, "_hdhive_open_api_request", return_value={"success": True}) as req, \
             patch.object(m, "_hdhive_unlock_response_once", side_effect=lambda _b, _s, fn: fn()):
            m._hdhive_open_api_unlock("https://re0.me", "key", "slug123")
        body = req.call_args.kwargs.get("json_body")
        self.assertIsNotNone(body)
        self.assertNotIn("max_score", body)

    def test_relay_effective_max_score_no_cap_passthrough(self):
        m = self.app_module
        self.assertEqual(m._resolve_hdhive_relay_effective_max_score({"max_score": 5}, {}), 5)
        self.assertEqual(m._resolve_hdhive_relay_effective_max_score({}, {}), 0)

    def test_relay_effective_max_score_cap_applies_when_client_silent(self):
        m = self.app_module
        cfg = {"hdhive_open_api_relay_max_score_cap": 10}
        self.assertEqual(m._resolve_hdhive_relay_effective_max_score({}, cfg), 10)

    def test_relay_effective_max_score_takes_smaller(self):
        m = self.app_module
        cfg = {"hdhive_open_api_relay_max_score_cap": 10}
        self.assertEqual(m._resolve_hdhive_relay_effective_max_score({"max_score": 4}, cfg), 4)
        self.assertEqual(m._resolve_hdhive_relay_effective_max_score({"max_score": 30}, cfg), 10)


class TestSymediaBridgeServerCap(unittest.TestCase):
    """Symedia 桥接补丁里的服务端封顶（hdhive_max_score_cap）逻辑静态校验。"""

    PATCH_PATH = os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        "docs", "patches", "symedia_hdhive_sitecustomize.py",
    )

    def test_patch_contains_server_side_cap(self):
        with open(self.PATCH_PATH, "r", encoding="utf-8") as fh:
            src = fh.read()
        self.assertIn("hdhive_max_score_cap", src)
        self.assertIn("min(highest_score, max_score_cap)", src)

    def test_patch_contains_unlock_precheck(self):
        with open(self.PATCH_PATH, "r", encoding="utf-8") as fh:
            src = fh.read()
        # 解锁前本地预检 + 查不到积分可拒绝，防止 handler/签名客户端通道绕过封顶
        self.assertIn("_hdhive_precheck_score", src)
        self.assertIn("hdhive_refuse_when_score_unknown", src)
        # 预检在分发到各通道之前执行
        self.assertLess(src.index("_hdhive_precheck_score(\n"), src.index("_resolve_hdhive_share_sync"))


class TestRelayAllowUncappedFlag(unittest.TestCase):
    """自助解析豁免标记：客户端 allow_uncapped 随请求体透传。"""

    @classmethod
    def setUpClass(cls):
        import app.app as app_module
        cls.app_module = app_module

    def test_relay_unlock_carries_allow_uncapped(self):
        m = self.app_module
        with patch.object(m, "_hdhive_open_api_relay_client_request", return_value={"success": True}) as req, \
             patch.object(m, "_hdhive_unlock_response_once", side_effect=lambda _b, _s, fn: fn()):
            m._hdhive_open_api_relay_unlock("https://relay.example", "token", "ABCDEFGHIJKLMNOP", allow_uncapped=True)
        body = req.call_args.kwargs.get("json_body")
        self.assertTrue(body.get("allow_uncapped"))

    def test_relay_unlock_omits_allow_uncapped_by_default(self):
        m = self.app_module
        with patch.object(m, "_hdhive_open_api_relay_client_request", return_value={"success": True}) as req, \
             patch.object(m, "_hdhive_unlock_response_once", side_effect=lambda _b, _s, fn: fn()):
            m._hdhive_open_api_relay_unlock("https://relay.example", "token", "ABCDEFGHIJKLMNOP")
        body = req.call_args.kwargs.get("json_body")
        self.assertIsNotNone(body)
        self.assertNotIn("allow_uncapped", body)


class TestScoreCapRefusalDetection(unittest.TestCase):
    """监控端识别「积分超封顶」拒绝并终止回退链。"""

    def test_detects_symedia_precheck_message(self):
        self.assertTrue(tm._hdhive_is_score_cap_refusal(
            {"success": False, "message": "resource score 6 exceeds max_score 4"}
        ))

    def test_detects_error_code(self):
        self.assertTrue(tm._hdhive_is_score_cap_refusal(
            {"success": False, "code": "MAX_SCORE_EXCEEDED"}
        ))

    def test_detects_chinese_message(self):
        self.assertTrue(tm._hdhive_is_score_cap_refusal(
            {"success": False, "message": "所需积分超过积分上限"}
        ))

    def test_ignores_other_failures(self):
        self.assertFalse(tm._hdhive_is_score_cap_refusal(
            {"success": False, "code": "402", "message": "积分不足"}
        ))
        self.assertFalse(tm._hdhive_is_score_cap_refusal(
            {"success": False, "message": "网络错误"}
        ))
        self.assertFalse(tm._hdhive_is_score_cap_refusal(None))
        self.assertFalse(tm._hdhive_is_score_cap_refusal({"success": True}))


class TestSymediaRelayMaxScoreCap(unittest.TestCase):
    """Symedia 桥接网关（5.7 中转站）封顶 + 自助豁免。"""

    @classmethod
    def setUpClass(cls):
        import app.app as app_module
        cls.app_module = app_module

    def test_no_cap_no_flag_passthrough(self):
        m = self.app_module
        self.assertEqual(m._resolve_hdhive_symedia_relay_effective_max_score({"max_score": 5}, {}), 5)
        self.assertEqual(m._resolve_hdhive_symedia_relay_effective_max_score({}, {}), 0)

    def test_cap_applies_when_client_silent(self):
        m = self.app_module
        self.assertEqual(m._resolve_hdhive_symedia_relay_effective_max_score({}, {"hdhive_symedia_bridge_relay_max_score_cap": 4}), 4)

    def test_cap_takes_smaller(self):
        m = self.app_module
        cfg = {"hdhive_symedia_bridge_relay_max_score_cap": 4}
        self.assertEqual(m._resolve_hdhive_symedia_relay_effective_max_score({"max_score": 2}, cfg), 2)
        self.assertEqual(m._resolve_hdhive_symedia_relay_effective_max_score({"max_score": 9}, cfg), 4)

    def test_allow_uncapped_bypasses_cap(self):
        m = self.app_module
        cfg = {"hdhive_symedia_bridge_relay_max_score_cap": 4}
        self.assertEqual(m._resolve_hdhive_symedia_relay_effective_max_score({"max_score": 9, "allow_uncapped": True}, cfg), 0)
        self.assertEqual(m._resolve_hdhive_symedia_relay_effective_max_score({"allow_uncapped": True}, cfg), 0)

    def test_relay_precheck_blocks_over_cap_and_allows_owned(self):
        from app.routes import hdhive_relay_routes as routes_mod

        m = self.app_module
        cfg = {
            "hdhive_symedia_bridge_relay_max_score_cap": 4,
            "drama_calendar": {"tmdb_api_key": "fake-key"},
        }
        search_resp_blocked = {
            "success": True,
            "data": [
                {"slug": "dd31aa29501547ae9187c0bdfccae134", "unlock_points": 8, "already_owned": False},
            ],
        }
        with patch.object(m, "_get_hdhive_cached_unlocked_url", return_value=""), \
             patch.object(m, "_tmdb_search_ids", return_value=[1284046]), \
             patch.object(m, "_symedia_bridge_search_resources", return_value=search_resp_blocked):
            blocked = routes_mod._precheck_symedia_relay_resource_score(
                m,
                cfg,
                slug="dd31aa29501547ae9187c0bdfccae134",
                request_title="猛攻 (2026) - ed2k 链接",
                max_score=4,
            )
        self.assertIsNotNone(blocked)
        self.assertEqual(blocked.get("code"), "MAX_SCORE_EXCEEDED")
        self.assertEqual(blocked.get("unlock_points"), 8)
        self.assertTrue(tm._hdhive_is_score_cap_refusal(blocked))

        search_resp_owned = {
            "success": True,
            "data": [
                {"slug": "dd31aa29501547ae9187c0bdfccae134", "unlock_points": 8, "already_owned": True},
            ],
        }
        with patch.object(m, "_get_hdhive_cached_unlocked_url", return_value=""), \
             patch.object(m, "_tmdb_search_ids", return_value=[1284046]), \
             patch.object(m, "_symedia_bridge_search_resources", return_value=search_resp_owned):
            allowed = routes_mod._precheck_symedia_relay_resource_score(
                m,
                cfg,
                slug="dd31aa29501547ae9187c0bdfccae134",
                request_title="猛攻 (2026) - ed2k 链接",
                max_score=4,
            )
        self.assertIsNone(allowed)


class TestTelegramMessagePointsPrecheck(unittest.TestCase):
    """TG 消息正文标注积分超上限时，本地直接拒绝，不发中转解锁请求。"""

    def test_extract_points_from_message_text(self):
        from app.services.telegram_hdhive_service import _extract_hdhive_message_unlock_points

        self.assertEqual(_extract_hdhive_message_unlock_points("猛攻 (2026)\n所需积分：8\nhttps://re0.me/resource/abc"), 8)
        self.assertEqual(_extract_hdhive_message_unlock_points("消耗 10 积分 解锁"), 10)
        self.assertEqual(_extract_hdhive_message_unlock_points("积分: 0"), 0)
        self.assertIsNone(_extract_hdhive_message_unlock_points("猛攻 (2026) 2160p REMUX"))

