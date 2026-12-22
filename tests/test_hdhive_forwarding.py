import asyncio
import json
import sys
import tempfile
import threading
import types
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch


def _install_telegram_monitor_import_stubs():
    try:
        import telethon  # noqa: F401
    except ModuleNotFoundError:
        telethon = types.ModuleType("telethon")
        telethon.sync = types.ModuleType("telethon.sync")
        telethon.sync.TelegramClient = object
        telethon.events = types.ModuleType("telethon.events")
        telethon.events.NewMessage = lambda *args, **kwargs: None
        telethon.functions = types.ModuleType("telethon.functions")
        telethon.errors = types.ModuleType("telethon.errors")

        class FloodWaitError(Exception):
            def __init__(self, seconds=0):
                super().__init__(f"Flood wait: {seconds}")
                self.seconds = seconds

        telethon.errors.FloodWaitError = FloodWaitError
        telethon.tl = types.ModuleType("telethon.tl")
        telethon.tl.types = types.ModuleType("telethon.tl.types")

        class MessageMediaPhoto:
            pass

        class MessageMediaDocument:
            pass

        class MessageMediaWebPage:
            pass

        telethon.tl.types.MessageMediaPhoto = MessageMediaPhoto
        telethon.tl.types.MessageMediaDocument = MessageMediaDocument
        telethon.tl.types.MessageMediaWebPage = MessageMediaWebPage
        sys.modules["telethon"] = telethon
        sys.modules["telethon.sync"] = telethon.sync
        sys.modules["telethon.events"] = telethon.events
        sys.modules["telethon.functions"] = telethon.functions
        sys.modules["telethon.errors"] = telethon.errors
        sys.modules["telethon.tl"] = telethon.tl
        sys.modules["telethon.tl.types"] = telethon.tl.types

    try:
        import dotenv  # noqa: F401
    except ModuleNotFoundError:
        dotenv = types.ModuleType("dotenv")
        dotenv.load_dotenv = lambda *args, **kwargs: False
        sys.modules["dotenv"] = dotenv


_install_telegram_monitor_import_stubs()

import telegram_monitor
import app.app as app_module

from telegram_monitor import _should_send_copy_instead_of_forward


class HDHiveForwardingDecisionTestCase(unittest.TestCase):
    def setUp(self):
        try:
            telegram_monitor._HDHIVE_OPEN_API_RATE_LIMIT_CACHE.clear()
        except Exception:
            pass
        try:
            telegram_monitor._HDHIVE_OPEN_API_BACKOFF_CACHE.clear()
        except Exception:
            pass
        try:
            telegram_monitor._HDHIVE_UNLOCK_EPISODE_STATE_CACHE = {}
        except Exception:
            pass
        try:
            telegram_monitor._hdhive_resolve_cache.clear()
        except Exception:
            pass
        try:
            telegram_monitor._HDHIVE_SYMEDIA_BRIDGE_TOKEN_CACHE.clear()
        except Exception:
            pass
        try:
            telegram_monitor._HDHIVE_UNLOCK_INFLIGHT.clear()
        except Exception:
            pass
        self._persist_state_patcher = patch(
            "telegram_monitor._persist_hdhive_unlock_episode_state",
            return_value=None,
        )
        self._persist_state_patcher.start()
        self._title_fetch_patcher = patch(
            "telegram_monitor._fetch_hdhive_resource_title_sync",
            return_value="",
        )
        self._title_fetch_patcher.start()

    def tearDown(self):
        try:
            self._persist_state_patcher.stop()
        except Exception:
            pass
        try:
            self._title_fetch_patcher.stop()
        except Exception:
            pass
        try:
            telegram_monitor._HDHIVE_OPEN_API_BACKOFF_CACHE.clear()
        except Exception:
            pass

    def test_hdhive_hit_always_uses_rewritten_copy(self):
        self.assertTrue(
            _should_send_copy_instead_of_forward(
                media_type_detected="video",
                convert_hdhive_enabled=False,
                has_hdhive=True,
            )
        )

    def test_filename_sanitizer_removes_new_and_legacy_telegram_short_domains(self):
        with patch.object(telegram_monitor, "current_config", {"filename_blacklist": []}, create=True):
            self.assertEqual(telegram_monitor.sanitize_filename("示例 telegram.me/channel"), "示例")
            self.assertEqual(telegram_monitor.sanitize_filename("示例 t.me/channel"), "示例")
            self.assertEqual(telegram_monitor.sanitize_filename("示例 telegram.dog/channel"), "示例")

    def test_convert_hdhive_without_hit_keeps_original_forward_for_media(self):
        self.assertFalse(
            _should_send_copy_instead_of_forward(
                media_type_detected="video",
                convert_hdhive_enabled=True,
                has_hdhive=False,
            )
        )

    def test_convert_hdhive_without_hit_keeps_original_forward_for_text(self):
        self.assertFalse(
            _should_send_copy_instead_of_forward(
                media_type_detected="text",
                convert_hdhive_enabled=True,
                has_hdhive=False,
            )
        )

    def test_plain_text_without_conversion_still_uses_send_message(self):
        self.assertTrue(
            _should_send_copy_instead_of_forward(
                media_type_detected="text",
                convert_hdhive_enabled=False,
                has_hdhive=False,
            )
        )

    def test_copy_text_button_is_appended_before_monitor_copy(self):
        link = "https://www.guangyapan.com/s/1953361879728111616_agMSfNdDtEib4eC5"
        msg = SimpleNamespace(
            message="【资源更新】\n名称：雷霆令",
            reply_markup=SimpleNamespace(rows=[SimpleNamespace(buttons=[
                SimpleNamespace(text="光鸭", url=None,
                                 button=SimpleNamespace(type=SimpleNamespace(copy_text=link)))
            ])]),
            buttons=None,
        )
        text, found = telegram_monitor._append_message_button_links(msg, msg.message)
        self.assertTrue(found)
        self.assertIn(f"光鸭：{link}", text)
        self.assertTrue(
            _should_send_copy_instead_of_forward("text", False, False, has_button_links=found)
        )

    def test_photo_copy_button_reaches_bot_in_caption(self):
        link = "https://www.guangyapan.com/s/share_test"
        button = SimpleNamespace(text="光鸭", type=SimpleNamespace(copy_text=link))
        bold = SimpleNamespace(offset=0, length=6)
        msg = SimpleNamespace(
            id=34251, message="【资源更新】\n雷霆令", grouped_id=None,
            photo=True, video=None, audio=None, voice=None, media=object(),
            entities=[bold], reply_markup=SimpleNamespace(rows=[SimpleNamespace(buttons=[button])]),
            buttons=[[SimpleNamespace(button=button)]],
        )
        event = SimpleNamespace(message=msg, chat_id=-100123,
                                chat=SimpleNamespace(title="测试频道"))
        fake_client = SimpleNamespace(get_entity=AsyncMock(return_value="bot"),
                                      send_file=AsyncMock(), forward_messages=AsyncMock())
        cfg = {"restricted_channels": [{"channel_id": -100123, "channel_name": "测试频道",
               "monitor_types": ["all"], "forward_only": True, "target_user_ids": ["bot"],
               "use_drama_library": False}]}
        with patch.object(telegram_monitor, "current_config", cfg), \
             patch.object(telegram_monitor, "client", fake_client), \
             patch.object(telegram_monitor, "convert_message_hdhive_links",
                          new=AsyncMock(return_value=(False, msg.message))), \
             patch.object(telegram_monitor, "log_message"):
            asyncio.run(telegram_monitor.new_message_handler(event))
        fake_client.send_file.assert_awaited_once()
        sent = fake_client.send_file.call_args.kwargs
        self.assertEqual(sent["caption"].count(link), 1)
        self.assertEqual(sent["formatting_entities"], [bold])
        fake_client.forward_messages.assert_not_awaited()

    def test_callback_button_data_is_not_treated_as_a_link(self):
        msg = SimpleNamespace(reply_markup=SimpleNamespace(rows=[SimpleNamespace(buttons=[
            SimpleNamespace(text="领取", data=b"https://example.com/not-a-link")
        ])]))
        self.assertEqual(telegram_monitor._append_message_button_links(msg, "原文"), ("原文", False))

    def test_resolved_hdhive_button_does_not_reintroduce_original_link(self):
        msg = SimpleNamespace(reply_markup=SimpleNamespace(rows=[SimpleNamespace(buttons=[
            SimpleNamespace(text="影巢", url="https://re0.me/resource/ABCDEFGHIJKLMNOP")
        ])]))
        text, found = telegram_monitor._append_message_button_links(msg, "解析结果", resolved_hdhive=True)
        self.assertEqual(text, "解析结果")
        self.assertFalse(found)

    def test_plain_media_without_conversion_keeps_forward(self):
        self.assertFalse(
            _should_send_copy_instead_of_forward(
                media_type_detected="video",
                convert_hdhive_enabled=False,
                has_hdhive=False,
            )
        )

    def test_unchanged_text_copy_preserves_hidden_web_link_entities(self):
        hidden_link = SimpleNamespace(
            offset=20,
            length=4,
            url="https://www.guangyapan.com/s/share_abc",
        )
        text = "📺 剧名：是王者啊？\n⬇️ 地址：网页链接"
        msg = SimpleNamespace(message=text, entities=[hidden_link])

        entities = telegram_monitor._formatting_entities_for_unchanged_text_copy(msg, text, 1)

        self.assertEqual(entities, [hidden_link])

    def test_rewritten_or_split_text_does_not_reuse_stale_entity_offsets(self):
        hidden_link = SimpleNamespace(offset=0, length=4, url="https://example.com")
        msg = SimpleNamespace(message="网页链接", entities=[hidden_link])

        self.assertIsNone(
            telegram_monitor._formatting_entities_for_unchanged_text_copy(msg, "改写后的网页链接", 1)
        )
        self.assertIsNone(
            telegram_monitor._formatting_entities_for_unchanged_text_copy(msg, "网页", 2)
        )

    def test_extract_hdhive_urls_matches_new_resource_format(self):
        url = "https://hdhive.com/resource/ABCDEFGHIJKLMNOP"
        self.assertEqual(
            telegram_monitor._extract_hdhive_urls_from_text(f"资源链接：{url}"),
            [url],
        )

    def test_extract_hdhive_urls_still_matches_legacy_resource_format(self):
        url = "https://hdhive.com/resource/115/ABCDEFGHIJKLMNOP"
        self.assertEqual(
            telegram_monitor._extract_hdhive_urls_from_text(f"资源链接：{url}"),
            [url],
        )

    def test_convert_hdhive_new_resource_format_rewrites_message(self):
        source_url = "https://hdhive.com/resource/ABCDEFGHIJKLMNOP"
        real_url = "https://115.com/s/example?password=abcd"
        msg = SimpleNamespace(message=f"资源链接：{source_url}", entities=[], media=None, reply_markup=None)

        with patch(
            "telegram_monitor.resolve_hdhive_115_url_with_note",
            new=AsyncMock(return_value=(real_url, "解析成功")),
        ) as resolver:
            changed, new_text = asyncio.run(telegram_monitor.convert_message_hdhive_links(msg))

        self.assertTrue(changed)
        resolver.assert_awaited_once_with(
            source_url,
            episode_hint_text=f"资源链接：{source_url}",
        )
        self.assertIn(real_url, new_text)
        self.assertNotIn(source_url, new_text)

    def test_split_media_caption_and_followups_keeps_short_text_intact(self):
        caption, followups = telegram_monitor._split_media_caption_and_followups(
            "短说明",
            caption_limit=20,
            message_limit=50,
        )
        self.assertEqual(caption, "短说明")
        self.assertEqual(followups, [])

    def test_split_media_caption_and_followups_preserves_all_ed2k_links(self):
        links = [
            f"ed2k://|file|Example.S01E{i:02d}.mkv|123456|ABCDEF1234567890ABCDEF12345678{i:02d}|/"
            for i in range(1, 9)
        ]
        text = "资源合集\n" + "\n".join(links)
        caption, followups = telegram_monitor._split_media_caption_and_followups(
            text,
            caption_limit=120,
            message_limit=160,
        )

        self.assertLessEqual(len(caption), 120)
        self.assertTrue(followups)
        self.assertTrue(all(len(chunk) <= 160 for chunk in followups))

        merged = "\n".join([caption] + followups)
        for link in links:
            self.assertIn(link, merged)

    def test_split_media_caption_marks_hdhive_followups_for_bot_ignore(self):
        text = "标题\n【HDHive解析】\n" + "\n".join(
            f"ed2k://|file|Example.S01E{i:02d}.mkv|123456|ABCDEF1234567890ABCDEF12345678{i:02d}|/"
            for i in range(1, 9)
        )
        caption, followups = telegram_monitor._split_media_caption_and_followups(
            text,
            caption_limit=120,
            message_limit=160,
        )

        self.assertIn("【HDHive解析】", caption)
        self.assertTrue(followups)
        self.assertTrue(all(chunk.startswith("【HDHive解析续】\n") for chunk in followups))
        self.assertTrue(all(len(chunk) <= 160 for chunk in followups))

    def test_split_text_for_telegram_messages_hard_splits_long_token(self):
        long_token = "ed2k://|file|" + ("A" * 300) + "|123456|HASHVALUE|/"
        chunks = telegram_monitor._split_text_for_telegram_messages(long_token, max_length=80)
        self.assertTrue(chunks)
        self.assertTrue(all(len(chunk) <= 80 for chunk in chunks))
        self.assertEqual("".join(chunks), long_token)

    def test_resolve_with_note_returns_public_resource_url_without_unlock(self):
        source_url = "https://hdhive.com/resource/115/ABCDEFGHIJKLMNOP"
        real_url = "https://115cdn.com/s/example?password=abcd"

        with patch.object(telegram_monitor, "current_config", {}, create=True), \
             patch("telegram_monitor._get_hdhive_open_api_key", return_value=""), \
             patch("telegram_monitor._resolve_hdhive_115_url_sync", return_value=real_url), \
             patch("telegram_monitor._hdhive_open_api_unlock") as unlock:
            resolved, note = telegram_monitor._resolve_hdhive_115_url_with_note_sync(source_url)

        self.assertEqual(resolved, real_url)
        self.assertEqual(note, "115 链接解析成功")
        unlock.assert_not_called()

    def test_resolve_with_note_does_not_use_open_api_unlock_when_direct_unlock_disabled(self):
        source_url = "https://hdhive.com/resource/115/ABCDEFGHIJKLMNOP"

        with patch.object(
            telegram_monitor,
            "current_config",
            {"hdhive_open_api_direct_unlock": False, "hdhive_auto_unlock_points_threshold": 0},
            create=True,
        ), \
             patch("telegram_monitor._get_hdhive_open_api_key", return_value="api-key"), \
             patch("telegram_monitor._resolve_hdhive_115_url_sync", return_value=None), \
             patch("telegram_monitor._hdhive_open_api_unlock") as open_api_unlock:
            resolved, note = telegram_monitor._resolve_hdhive_115_url_with_note_sync(source_url)

        self.assertIsNone(resolved)
        self.assertIn("未解析到公开直链", note)
        self.assertIn("Open API 直链解锁已关闭", note)
        open_api_unlock.assert_not_called()

    def test_open_api_request_surfaces_cloudflare_html_error(self):
        fake_response = Mock()
        fake_response.status_code = 403
        fake_response.headers = {"Content-Type": "text/html; charset=UTF-8"}
        fake_response.text = "<html><title>Attention Required! | Cloudflare</title></html>"
        fake_response.json.side_effect = ValueError("not json")

        with patch("telegram_monitor._requests_request", return_value=fake_response):
            result = telegram_monitor._hdhive_open_api_request(
                "GET",
                "https://hdhive.com/api/open/ping",
                "api-key",
            )

        self.assertFalse(result["success"])
        self.assertEqual(result["code"], "403")
        self.assertEqual(result["message"], "Cloudflare challenge blocked request")

    def test_build_hdhive_full_url_supports_ed2k(self):
        ed2k_url = "ed2k://|file|Example.S01E01.mkv|123456|ABCDEF1234567890ABCDEF1234567890|/"
        self.assertEqual(
            telegram_monitor._build_hdhive_full_url({"full_url": ed2k_url}),
            ed2k_url,
        )
        self.assertEqual(
            telegram_monitor._build_hdhive_full_url({"url": ed2k_url, "access_code": "ignored"}),
            ed2k_url,
        )

    def test_hdhive_ed2k_regex_accepts_apostrophe_in_filename(self):
        ed2k_url = "ed2k://|file|Yiran's.Silver.Linings.S01E01.mp4|123456|ABCDEF1234567890ABCDEF1234567890|/"

        match = telegram_monitor.ED2K_URL_RE.search(ed2k_url)

        self.assertIsNotNone(match)
        self.assertEqual(match.group(0), ed2k_url)

    def test_resolve_with_note_uses_open_api_unlock_for_ed2k_when_direct_unlock_enabled(self):
        source_url = "https://hdhive.com/resource/115/ABCDEFGHIJKLMNOP"
        ed2k_url = "ed2k://|file|Example.S01E01.mkv|123456|ABCDEF1234567890ABCDEF1234567890|/"
        unlock_resp = {
            "success": True,
            "message": "免费资源",
            "data": {
                "url": ed2k_url,
                "already_owned": False,
            }
        }

        with patch.object(
            telegram_monitor,
            "current_config",
            {"hdhive_open_api_direct_unlock": True, "hdhive_auto_unlock_points_threshold": 0},
            create=True,
        ), \
             patch("telegram_monitor._get_hdhive_open_api_key", return_value="api-key"), \
             patch("telegram_monitor._resolve_hdhive_115_url_sync", return_value=None), \
             patch("telegram_monitor._hdhive_open_api_unlock", return_value=unlock_resp) as open_api_unlock:
            resolved, note = telegram_monitor._resolve_hdhive_115_url_with_note_sync(source_url)

        self.assertEqual(resolved, ed2k_url)
        self.assertIn("Open API：免费资源", note)
        open_api_unlock.assert_called_once_with("https://hdhive.com", "api-key", "ABCDEFGHIJKLMNOP", max_score=0)

    def test_resolve_with_note_coalesces_concurrent_unlock_for_same_slug(self):
        source_url = "https://hdhive.com/resource/115/ABCDEFGHIJKLMNOP"
        real_url = "https://115cdn.com/s/open-api-unlock?password=abcd"
        unlock_resp = {
            "success": True,
            "message": "免费资源",
            "data": {
                "url": real_url,
                "full_url": real_url,
                "already_owned": False,
            },
        }
        entered_unlock = threading.Event()
        release_unlock = threading.Event()

        def _unlock_once(*args, **kwargs):
            entered_unlock.set()
            release_unlock.wait(2)
            return unlock_resp

        with patch.object(
            telegram_monitor,
            "current_config",
            {"hdhive_open_api_direct_unlock": True},
            create=True,
        ), \
             patch("telegram_monitor._get_hdhive_open_api_key", return_value="api-key"), \
             patch("telegram_monitor._hdhive_open_api_unlock", side_effect=_unlock_once) as open_api_unlock, \
             patch("telegram_monitor._resolve_hdhive_115_url_sync", return_value=None):
            with ThreadPoolExecutor(max_workers=2) as pool:
                first = pool.submit(telegram_monitor._resolve_hdhive_115_url_with_note_sync, source_url)
                self.assertTrue(entered_unlock.wait(1))
                second = pool.submit(telegram_monitor._resolve_hdhive_115_url_with_note_sync, source_url)
                release_unlock.set()
                first_result = first.result(timeout=3)
                second_result = second.result(timeout=3)

        self.assertEqual(first_result[0], real_url)
        self.assertEqual(second_result[0], real_url)
        open_api_unlock.assert_called_once_with("https://hdhive.com", "api-key", "ABCDEFGHIJKLMNOP", max_score=0)

    def test_resolve_with_note_uses_public_ed2k_before_unlock_fallback(self):
        source_url = "https://hdhive.com/resource/115/ABCDEFGHIJKLMNOP"
        ed2k_url = "ed2k://|file|Example.S01E01.mkv|123456|ABCDEF1234567890ABCDEF1234567890|/"

        with patch.object(
            telegram_monitor,
            "current_config",
            {
                "hdhive_open_api_direct_unlock": True,
                "hdhive_symedia_bridge_relay_enabled": True,
                "hdhive_symedia_bridge_relay_base_url": "https://symedia-relay.example",
                "hdhive_symedia_bridge_relay_token": "hsr-token",
            },
            create=True,
        ), \
             patch("telegram_monitor._get_hdhive_open_api_key", return_value="api-key"), \
             patch("telegram_monitor._resolve_hdhive_115_url_sync", return_value=ed2k_url) as public_resolve, \
             patch("telegram_monitor._hdhive_open_api_unlock") as open_api_unlock, \
             patch("telegram_monitor._hdhive_symedia_bridge_resolve_115_share_url") as bridge_resolve:
            resolved, note = telegram_monitor._resolve_hdhive_115_url_with_note_sync(source_url)

        self.assertEqual(resolved, ed2k_url)
        self.assertIn("ED2K 链接解析成功", note)
        public_resolve.assert_called_once_with(source_url)
        open_api_unlock.assert_not_called()
        bridge_resolve.assert_not_called()

    def test_resolve_with_note_episode_unchanged_reuses_cached_url(self):
        source_url = "https://hdhive.com/resource/115/ABCDEFGHIJKLMNOP"
        cached_url = "https://115cdn.com/s/cached?password=abcd"
        telegram_monitor._set_hdhive_unlock_episode_entry(
            "ABCDEFGHIJKLMNOP",
            episode_marker="s01e008",
            title="示例剧 S01E08",
            resolved_url=cached_url,
        )

        with patch("telegram_monitor._fetch_hdhive_resource_title_sync", return_value="示例剧 S01E08"), \
             patch("telegram_monitor._get_hdhive_open_api_key", return_value="api-key"), \
             patch("telegram_monitor._resolve_hdhive_115_url_sync") as public_resolve, \
             patch("telegram_monitor._hdhive_open_api_unlock") as open_api_unlock:
            resolved, note = telegram_monitor._resolve_hdhive_115_url_with_note_sync(source_url)

        self.assertEqual(resolved, cached_url)
        self.assertIn("标题集数未更新", note)
        self.assertIn("复用已保存链接", note)
        public_resolve.assert_not_called()
        open_api_unlock.assert_not_called()

    def test_plain_hdhive_resolver_does_not_reuse_positive_cache(self):
        source_url = "https://hdhive.com/resource/115/ABCDEFGHIJKLMNOP"
        stale_real_url = "https://115cdn.com/s/stale?password=abcd"
        current_real_url = "https://115cdn.com/s/current?password=abcd"
        telegram_monitor._hdhive_resolve_cache[source_url] = (telegram_monitor.time.time(), stale_real_url)

        session = Mock()
        session.get.return_value = Mock()

        with patch("telegram_monitor.requests.Session", return_value=session), \
             patch("telegram_monitor._pick_real_url_from_response", return_value=current_real_url):
            resolved = telegram_monitor._resolve_hdhive_115_url_sync(source_url)

        self.assertEqual(resolved, current_real_url)
        session.get.assert_called_once()
        self.assertNotIn(source_url, telegram_monitor._hdhive_resolve_cache)

    def test_open_api_rate_limit_allows_three_requests_per_minute(self):
        url = "https://hdhive.com/api/open/ping"
        api_key = "api-key"

        wait1 = telegram_monitor._reserve_hdhive_open_api_slot(url, api_key, now_ts=100.0)
        wait2 = telegram_monitor._reserve_hdhive_open_api_slot(url, api_key, now_ts=110.0)
        wait3 = telegram_monitor._reserve_hdhive_open_api_slot(url, api_key, now_ts=120.0)
        wait4 = telegram_monitor._reserve_hdhive_open_api_slot(url, api_key, now_ts=130.0)
        wait5 = telegram_monitor._reserve_hdhive_open_api_slot(url, api_key, now_ts=161.0)

        self.assertEqual(wait1, 0.0)
        self.assertEqual(wait2, 0.0)
        self.assertEqual(wait3, 0.0)
        self.assertGreater(wait4, 0.0)
        self.assertEqual(wait5, 0.0)

    def test_open_api_request_retries_once_when_429(self):
        too_many = Mock()
        too_many.status_code = 429
        too_many.headers = {"Retry-After": "2"}
        too_many.text = '{"success": false, "message": "too many requests"}'
        too_many.json.return_value = {"success": False, "code": "429", "message": "too many requests"}

        success = Mock()
        success.status_code = 200
        success.headers = {"Content-Type": "application/json"}
        success.text = '{"success": true}'
        success.json.return_value = {"success": True, "data": {"ok": True}}

        with patch("telegram_monitor._wait_for_hdhive_open_api_slot"), \
             patch("telegram_monitor.time.sleep") as sleep_mock, \
             patch("telegram_monitor._requests_request", side_effect=[too_many, success]) as req_mock:
            result = telegram_monitor._hdhive_open_api_request(
                "GET",
                "https://hdhive.com/api/open/ping",
                "api-key",
            )

        self.assertTrue(bool(result.get("success")))
        self.assertEqual(req_mock.call_count, 2)
        sleep_mock.assert_called_once_with(2)

    def test_open_api_request_retries_named_rate_limit_code(self):
        too_many = Mock()
        too_many.status_code = 200
        too_many.headers = {"Content-Type": "application/json"}
        too_many.text = '{"success": false, "code": "OPENAPI_COOLDOWN"}'
        too_many.json.return_value = {
            "success": False,
            "code": "OPENAPI_COOLDOWN",
            "message": "cooldown",
            "retry_after_seconds": 1,
        }
        success = Mock()
        success.status_code = 200
        success.headers = {"Content-Type": "application/json"}
        success.text = '{"success": true}'
        success.json.return_value = {"success": True, "data": {"ok": True}}

        with patch("telegram_monitor._wait_for_hdhive_open_api_slot"), \
             patch("telegram_monitor.time.sleep") as sleep_mock, \
             patch("telegram_monitor._requests_request", side_effect=[too_many, success]) as req_mock:
            result = telegram_monitor._hdhive_open_api_request(
                "GET",
                "https://hdhive.com/api/open/ping",
                "api-key",
            )

        self.assertTrue(bool(result.get("success")))
        self.assertEqual(req_mock.call_count, 2)
        sleep_mock.assert_called_once_with(1)

    def test_open_api_request_refreshes_bearer_token_once(self):
        expired = Mock()
        expired.status_code = 401
        expired.headers = {"Content-Type": "application/json"}
        expired.text = '{"success": false, "code": "OPENAPI_REFRESH_REQUIRED"}'
        expired.json.return_value = {
            "success": False,
            "code": "OPENAPI_REFRESH_REQUIRED",
            "message": "expired",
        }
        refreshed = Mock()
        refreshed.status_code = 200
        refreshed.headers = {"Content-Type": "application/json"}
        refreshed.text = '{"success": true}'
        refreshed.json.return_value = {
            "success": True,
            "data": {
                "access_token": "fresh-access",
                "refresh_token": "fresh-refresh",
            },
        }
        success = Mock()
        success.status_code = 200
        success.headers = {"Content-Type": "application/json"}
        success.text = '{"success": true}'
        success.json.return_value = {"success": True, "data": {"ok": True}}

        with patch("telegram_monitor._wait_for_hdhive_open_api_slot"), \
             patch("telegram_monitor._persist_hdhive_open_api_tokens") as token_updater, \
             patch("telegram_monitor._requests_request", side_effect=[expired, refreshed, success]) as req_mock:
            result = telegram_monitor._hdhive_open_api_request(
                "GET",
                "https://hdhive.com/api/open/quota",
                "api-key",
                access_token="expired-access",
                refresh_token="old-refresh",
            )

        self.assertTrue(result.get("success"))
        self.assertEqual(req_mock.call_count, 3)
        self.assertEqual(req_mock.call_args_list[0].kwargs["headers"].get("Authorization"), "Bearer expired-access")
        self.assertEqual(req_mock.call_args_list[1].args[1], "https://hdhive.com/api/public/openapi/oauth/refresh")
        self.assertNotIn("Authorization", req_mock.call_args_list[1].kwargs["headers"])
        self.assertEqual(req_mock.call_args_list[2].kwargs["headers"].get("Authorization"), "Bearer fresh-access")
        token_updater.assert_called_once_with("fresh-access", "fresh-refresh")

    def test_open_api_business_request_requires_oauth_token(self):
        with patch("telegram_monitor._requests_request") as req_mock:
            result = telegram_monitor._hdhive_open_api_request(
                "GET",
                "https://hdhive.com/api/open/resources/movie/550",
                "api-key",
            )

        self.assertFalse(result.get("success"))
        self.assertEqual(result.get("code"), "OPENAPI_USER_REQUIRED")
        req_mock.assert_not_called()

    def test_open_api_business_request_refreshes_before_call_when_access_missing(self):
        refreshed = Mock()
        refreshed.status_code = 200
        refreshed.headers = {"Content-Type": "application/json"}
        refreshed.text = '{"success": true}'
        refreshed.json.return_value = {
            "success": True,
            "data": {
                "access_token": "fresh-access",
                "refresh_token": "fresh-refresh",
            },
        }
        success = Mock()
        success.status_code = 200
        success.headers = {"Content-Type": "application/json"}
        success.text = '{"success": true}'
        success.json.return_value = {"success": True, "data": {"ok": True}}

        with patch("telegram_monitor._wait_for_hdhive_open_api_slot"), \
             patch("telegram_monitor._persist_hdhive_open_api_tokens") as token_updater, \
             patch("telegram_monitor._requests_request", side_effect=[refreshed, success]) as req_mock:
            result = telegram_monitor._hdhive_open_api_request(
                "GET",
                "https://hdhive.com/api/open/resources/movie/550",
                "api-key",
                refresh_token="old-refresh",
            )

        self.assertTrue(result.get("success"))
        self.assertEqual(req_mock.call_count, 2)
        self.assertEqual(req_mock.call_args_list[0].args[1], "https://hdhive.com/api/public/openapi/oauth/refresh")
        self.assertNotIn("Authorization", req_mock.call_args_list[0].kwargs["headers"])
        self.assertEqual(req_mock.call_args_list[1].kwargs["headers"].get("Authorization"), "Bearer fresh-access")
        token_updater.assert_called_once_with("fresh-access", "fresh-refresh")

    def test_resolve_with_note_uses_open_api_unlock_when_public_link_missing_and_direct_unlock_enabled(self):
        source_url = "https://hdhive.com/resource/115/ABCDEFGHIJKLMNOP"
        unlock_resp = {
            "success": True,
            "message": "免费资源",
            "data": {
                "url": "https://115cdn.com/s/open-api-unlock?password=abcd",
                "full_url": "https://115cdn.com/s/open-api-unlock?password=abcd",
                "access_code": "",
                "already_owned": False,
            },
        }

        with patch.object(
            telegram_monitor,
            "current_config",
            {"hdhive_open_api_direct_unlock": True},
            create=True,
        ), \
             patch("telegram_monitor._get_hdhive_open_api_key", return_value="api-key"), \
             patch("telegram_monitor._hdhive_open_api_unlock", return_value=unlock_resp) as open_api_unlock, \
             patch("telegram_monitor._resolve_hdhive_115_url_sync", return_value=None):
            resolved, note = telegram_monitor._resolve_hdhive_115_url_with_note_sync(source_url)

        self.assertEqual(resolved, "https://115cdn.com/s/open-api-unlock?password=abcd")
        self.assertNotIn("未解析到公开直链", note)
        self.assertIn("Open API：免费资源", note)
        open_api_unlock.assert_called_once_with("https://hdhive.com", "api-key", "ABCDEFGHIJKLMNOP", max_score=0)

    def test_resolve_with_note_uses_open_api_relay_when_public_link_missing(self):
        source_url = "https://hdhive.com/resource/115/ABCDEFGHIJKLMNOP"
        unlock_resp = {
            "success": True,
            "message": "免费资源",
            "data": {
                "full_url": "https://115cdn.com/s/relay-unlock?password=abcd",
                "url": "https://115cdn.com/s/relay-unlock?password=abcd",
                "already_owned": False,
            },
        }

        with patch.object(
            telegram_monitor,
            "current_config",
            {
                "hdhive_open_api_direct_unlock": True,
                "hdhive_open_api_relay_enabled": True,
                "hdhive_open_api_relay_base_url": "https://relay.example",
                "hdhive_open_api_relay_token": "relay-token",
            },
            create=True,
        ), \
             patch("telegram_monitor._get_hdhive_open_api_key", return_value=""), \
             patch("telegram_monitor._hdhive_open_api_relay_unlock", return_value=unlock_resp) as relay_unlock, \
             patch("telegram_monitor._hdhive_open_api_unlock") as direct_unlock, \
             patch("telegram_monitor._resolve_hdhive_115_url_sync", return_value=None):
            resolved, note = telegram_monitor._resolve_hdhive_115_url_with_note_sync(source_url)

        self.assertEqual(resolved, "https://115cdn.com/s/relay-unlock?password=abcd")
        self.assertIn("Open API 中转", note)
        relay_unlock.assert_called_once_with("https://relay.example", "relay-token", "ABCDEFGHIJKLMNOP", max_score=0)
        direct_unlock.assert_not_called()

    def test_resolve_with_note_uses_symedia_bridge_when_public_link_missing(self):
        source_url = "https://hdhive.com/resource/115/ABCDEFGHIJKLMNOP"
        bridge_resp = {
            "success": True,
            "message": "解析成功",
            "data": {
                "full_url": "https://115.com/s/symedia-demo?password=abcd",
                "url": "https://115.com/s/symedia-demo?password=abcd",
                "unlock_points": 115,
            },
        }

        with patch.object(
            telegram_monitor,
            "current_config",
            {
                "hdhive_open_api_direct_unlock": True,
                "hdhive_symedia_bridge_relay_enabled": True,
                "hdhive_symedia_bridge_relay_base_url": "https://symedia-relay.example",
                "hdhive_symedia_bridge_relay_token": "hsr-token",
                "hdhive_symedia_bridge_cloud_type": "channel_115",
            },
            create=True,
        ), \
             patch("telegram_monitor._get_hdhive_open_api_key", return_value=""), \
             patch("telegram_monitor._hdhive_symedia_bridge_resolve_115_share_url", return_value=bridge_resp) as bridge_resolve, \
             patch("telegram_monitor._hdhive_open_api_unlock") as direct_unlock, \
             patch("telegram_monitor._resolve_hdhive_115_url_sync", return_value=None):
            resolved, note = telegram_monitor._resolve_hdhive_115_url_with_note_sync(source_url)

        self.assertEqual(resolved, "https://115.com/s/symedia-demo?password=abcd")
        self.assertIn("Symedia 桥接", note)
        self.assertIn("解锁积分: 115", note)
        self.assertNotIn("未解析到公开直链", note)
        bridge_resolve.assert_called_once()
        direct_unlock.assert_not_called()

    def test_resolve_with_note_cached_result_keeps_unlock_points_feedback(self):
        source_url = "https://hdhive.com/resource/115/ABCDEFGHIJKLMNOP"
        bridge_resp = {
            "success": True,
            "message": "解析成功",
            "data": {
                "full_url": "https://115.com/s/symedia-demo?password=abcd",
                "unlock_points": 115,
            },
        }

        with patch.object(
            telegram_monitor,
            "current_config",
            {
                "hdhive_open_api_direct_unlock": True,
                "hdhive_symedia_bridge_relay_enabled": True,
                "hdhive_symedia_bridge_relay_base_url": "https://symedia-relay.example",
                "hdhive_symedia_bridge_relay_token": "hsr-token",
            },
            create=True,
        ), \
             patch("telegram_monitor._get_hdhive_open_api_key", return_value=""), \
             patch("telegram_monitor._resolve_hdhive_115_url_sync", return_value=None), \
             patch("telegram_monitor._hdhive_symedia_bridge_resolve_115_share_url", return_value=bridge_resp) as bridge_resolve:
            first_url, first_note = telegram_monitor._resolve_hdhive_115_url_with_note_sync(source_url)
            second_url, second_note = telegram_monitor._resolve_hdhive_115_url_with_note_sync(source_url)

        self.assertEqual(first_url, second_url)
        self.assertIn("解锁积分: 115", first_note)
        self.assertIn("复用近期已解锁链接", second_note)
        self.assertIn("解锁积分: 115", second_note)
        bridge_resolve.assert_called_once()

    def test_resolve_with_note_does_not_use_relay_when_direct_unlock_disabled(self):
        source_url = "https://hdhive.com/resource/115/ABCDEFGHIJKLMNOP"

        with patch.object(
            telegram_monitor,
            "current_config",
            {
                "hdhive_open_api_direct_unlock": False,
                "hdhive_open_api_relay_enabled": True,
                "hdhive_open_api_relay_base_url": "https://relay.example",
                "hdhive_open_api_relay_token": "relay-token",
            },
            create=True,
        ), \
             patch("telegram_monitor._get_hdhive_open_api_key", return_value=""), \
             patch("telegram_monitor._hdhive_open_api_relay_unlock") as relay_unlock, \
             patch("telegram_monitor._resolve_hdhive_115_url_sync", return_value=None):
            resolved, note = telegram_monitor._resolve_hdhive_115_url_with_note_sync(source_url)

        self.assertIsNone(resolved)
        self.assertIn("Open API 直链解锁已关闭", note)
        relay_unlock.assert_not_called()

    def test_open_api_relay_unlock_posts_to_relay_endpoint(self):
        fake_response = Mock()
        fake_response.status_code = 200
        fake_response.text = "{}"
        fake_response.json.return_value = {
            "success": True,
            "data": {
                "full_url": "https://115cdn.com/s/relay-helper?password=abcd",
            },
        }

        with tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(telegram_monitor, "LOG_DIR", tmpdir), \
             patch.object(telegram_monitor, "HDHIVE_RELAY_BRIDGE_LOG_FILE", str(Path(tmpdir) / "relay.log")), \
             patch("telegram_monitor._requests_request", return_value=fake_response) as request_mock:
            result = telegram_monitor._hdhive_open_api_relay_unlock(
                "https://relay.example",
                "relay-token",
                "ABCDEFGHIJKLMNOP",
            )

        self.assertTrue(result.get("success"))
        self.assertEqual(
            request_mock.call_args.args[:2],
            ("POST", "https://relay.example/api/hdhive/relay/unlock"),
        )
        self.assertEqual(request_mock.call_args.kwargs["json"], {"slug": "ABCDEFGHIJKLMNOP"})
        self.assertEqual(request_mock.call_args.kwargs["headers"].get("Authorization"), "Bearer relay-token")

    def test_open_api_relay_unlock_writes_client_bridge_log(self):
        fake_response = Mock()
        fake_response.status_code = 200
        fake_response.text = "{}"
        fake_response.json.return_value = {
            "success": True,
            "data": {"full_url": "https://115cdn.com/s/relay-helper?password=abcd"},
        }

        with tempfile.TemporaryDirectory() as tmpdir:
            log_path = Path(tmpdir) / "relay.log"
            with patch.object(telegram_monitor, "LOG_DIR", tmpdir), \
                 patch.object(telegram_monitor, "HDHIVE_RELAY_BRIDGE_LOG_FILE", str(log_path)), \
                 patch("telegram_monitor._requests_request", return_value=fake_response):
                result = telegram_monitor._hdhive_open_api_relay_unlock(
                    "https://relay.example",
                    "relay-token",
                    "ABCDEFGHIJKLMNOP",
                )

            log_text = log_path.read_text(encoding="utf-8")

        self.assertTrue(result.get("success"))
        self.assertIn("[RELAY-BRIDGE] openapi unlock", log_text)
        self.assertIn("direction=client", log_text)
        self.assertIn("path=/unlock", log_text)
        self.assertIn("status=200", log_text)
        self.assertIn("ok=1", log_text)
        self.assertNotIn("relay-token", log_text)

    def test_open_api_relay_unlock_log_includes_nested_unlock_points(self):
        fake_response = Mock()
        fake_response.status_code = 200
        fake_response.text = "{}"
        fake_response.json.return_value = {
            "success": True,
            "data": {
                "full_url": "https://115cdn.com/s/relay-helper?password=abcd",
                "raw": {"points": 8},
            },
        }

        with tempfile.TemporaryDirectory() as tmpdir:
            log_path = Path(tmpdir) / "relay.log"
            with patch.object(telegram_monitor, "LOG_DIR", tmpdir), \
                 patch.object(telegram_monitor, "HDHIVE_RELAY_BRIDGE_LOG_FILE", str(log_path)), \
                 patch("telegram_monitor._requests_request", return_value=fake_response):
                telegram_monitor._hdhive_open_api_relay_unlock(
                    "https://relay.example",
                    "relay-token",
                    "ABCDEFGHIJKLMNOP",
                )

            log_text = log_path.read_text(encoding="utf-8")

        self.assertIn("slug=ABCDEFGHIJKLMNOP", log_text)
        self.assertIn("unlock_points=8", log_text)
        self.assertIn("share_url=https://115cdn.com/s/relay-helper?password=abcd", log_text)

    def test_unlock_response_persistent_cache_keeps_points_and_note(self):
        response = {
            "success": True,
            "message": "解锁成功，扣除 8 积分",
            "data": {
                "full_url": "https://115cdn.com/s/relay-helper?password=abcd",
                "deducted_points": -8,
            },
        }

        with patch("app.app._remember_hdhive_cached_unlocked_url") as remember:
            app_module._remember_hdhive_unlock_response(
                ("https://hdhive.com", "ABCDEFGHIJKLMNOP"),
                "ABCDEFGHIJKLMNOP",
                response,
            )

        remember.assert_called_once_with(
            "ABCDEFGHIJKLMNOP",
            "https://115cdn.com/s/relay-helper?password=abcd",
            unlock_points=8,
            resolve_note="解锁成功，扣除 8 积分",
        )

    def test_symedia_bridge_relay_resolve_extracts_115_share_url(self):
        fake_response = Mock()
        fake_response.status_code = 200
        fake_response.text = "{}"
        fake_response.json.return_value = {
            "success": True,
            "data": {
                "share_url": "https://115.com/s/symedia-helper?password=abcd",
            },
        }

        with patch.object(
            telegram_monitor,
            "current_config",
            {
                "hdhive_base_url": "https://hdhive.com",
                "hdhive_symedia_bridge_relay_enabled": True,
                "hdhive_symedia_bridge_relay_base_url": "https://symedia-relay.example",
                "hdhive_symedia_bridge_relay_token": "hsr-token",
                "hdhive_symedia_bridge_cloud_type": "channel_115",
            },
            create=True,
        ), tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(telegram_monitor, "LOG_DIR", tmpdir), \
             patch.object(telegram_monitor, "HDHIVE_RELAY_BRIDGE_LOG_FILE", str(Path(tmpdir) / "relay.log")), \
             patch("telegram_monitor._requests_request", return_value=fake_response) as request_mock:
            result = telegram_monitor._hdhive_symedia_bridge_resolve_115_share_url(
                "https://hdhive.com/resource/115/ABCDEFGHIJKLMNOP",
            )

        self.assertTrue(result.get("success"))
        self.assertEqual(result.get("data", {}).get("full_url"), "https://115.com/s/symedia-helper?password=abcd")
        self.assertEqual(
            request_mock.call_args.args[:2],
            ("POST", "https://symedia-relay.example/api/hdhive/symedia-relay/discover/hdhive/share/resolve"),
        )
        self.assertEqual(request_mock.call_args.kwargs["headers"].get("Authorization"), "Bearer hsr-token")

    def test_symedia_bridge_relay_resolve_preserves_ed2k_result(self):
        ed2k_url = "ed2k://|file|example.iso|123|ABCDEF|/"
        fake_response = Mock()
        fake_response.status_code = 200
        fake_response.text = "{}"
        fake_response.json.return_value = {
            "success": True,
            "data": {"url": ed2k_url, "full_url": ed2k_url},
        }

        with patch.object(
            telegram_monitor,
            "current_config",
            {
                "hdhive_base_url": "https://hdhive.com",
                "hdhive_symedia_bridge_relay_enabled": True,
                "hdhive_symedia_bridge_relay_base_url": "https://symedia-relay.example",
                "hdhive_symedia_bridge_relay_token": "hsr-token",
                "hdhive_symedia_bridge_cloud_type": "channel_115",
            },
            create=True,
        ), patch("telegram_monitor._requests_request", return_value=fake_response) as request_mock:
            result = telegram_monitor._hdhive_symedia_bridge_resolve_115_share_url(
                "https://hdhive.com/resource/115/ABCDEFGHIJKLMNOP",
            )

        self.assertTrue(result.get("success"))
        self.assertEqual(result.get("data", {}).get("full_url"), ed2k_url)
        self.assertEqual(request_mock.call_count, 1)
        self.assertEqual(request_mock.call_args.kwargs.get("timeout"), 55)

    def test_hdhive_page_title_ignores_generic_site_titles(self):
        self.assertEqual(telegram_monitor._extract_hdhive_page_title("<html><title>HDHive</title></html>"), "")
        self.assertEqual(
            telegram_monitor._extract_hdhive_page_title("<html><title>Attention Required! | Cloudflare</title></html>"),
            "",
        )
        self.assertEqual(
            telegram_monitor._extract_hdhive_page_title("<html><title>剧集| 完美婚姻的定式 (2023) - HDHive</title></html>"),
            "剧集| 完美婚姻的定式 (2023)",
        )

    def test_symedia_bridge_relay_resolve_sends_title(self):
        fake_response = Mock()
        fake_response.status_code = 200
        fake_response.text = "{}"
        fake_response.json.return_value = {
            "success": True,
            "data": {
                "share_url": "https://115.com/s/symedia-helper?password=abcd",
            },
        }

        with patch.object(
            telegram_monitor,
            "current_config",
            {
                "hdhive_base_url": "https://hdhive.com",
                "hdhive_symedia_bridge_relay_enabled": True,
                "hdhive_symedia_bridge_relay_base_url": "https://symedia-relay.example",
                "hdhive_symedia_bridge_relay_token": "hsr-token",
                "hdhive_symedia_bridge_cloud_type": "channel_115",
            },
            create=True,
        ), tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(telegram_monitor, "LOG_DIR", tmpdir), \
             patch.object(telegram_monitor, "HDHIVE_RELAY_BRIDGE_LOG_FILE", str(Path(tmpdir) / "relay.log")), \
             patch("telegram_monitor._requests_request", return_value=fake_response) as request_mock:
            result = telegram_monitor._hdhive_symedia_bridge_resolve_115_share_url(
                "https://hdhive.com/resource/115/ABCDEFGHIJKLMNOP",
                title="剧集| 完美婚姻的定式 (2023)**",
            )

        self.assertTrue(result.get("success"))
        sent_body = request_mock.call_args.kwargs["json"]
        self.assertEqual(sent_body.get("title"), "剧集| 完美婚姻的定式 (2023)**")
        self.assertEqual(sent_body.get("request_title"), "剧集| 完美婚姻的定式 (2023)**")

    def test_symedia_bridge_relay_resolve_does_not_send_generic_hdhive_title(self):
        fake_response = Mock()
        fake_response.status_code = 200
        fake_response.text = "{}"
        fake_response.json.return_value = {
            "success": True,
            "data": {
                "share_url": "https://115.com/s/symedia-helper?password=abcd",
            },
        }

        with patch.object(
            telegram_monitor,
            "current_config",
            {
                "hdhive_base_url": "https://hdhive.com",
                "hdhive_symedia_bridge_relay_enabled": True,
                "hdhive_symedia_bridge_relay_base_url": "https://symedia-relay.example",
                "hdhive_symedia_bridge_relay_token": "hsr-token",
                "hdhive_symedia_bridge_cloud_type": "channel_115",
            },
            create=True,
        ), tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(telegram_monitor, "LOG_DIR", tmpdir), \
             patch.object(telegram_monitor, "HDHIVE_RELAY_BRIDGE_LOG_FILE", str(Path(tmpdir) / "relay.log")), \
             patch("telegram_monitor._requests_request", return_value=fake_response) as request_mock:
            result = telegram_monitor._hdhive_symedia_bridge_resolve_115_share_url(
                "https://hdhive.com/resource/115/ABCDEFGHIJKLMNOP",
                title="HDHIVE",
            )

        self.assertTrue(result.get("success"))
        sent_body = request_mock.call_args.kwargs["json"]
        self.assertNotIn("title", sent_body)
        self.assertNotIn("request_title", sent_body)

    def test_symedia_bridge_relay_resolve_extracts_nested_unlock_points(self):
        fake_response = Mock()
        fake_response.status_code = 200
        fake_response.text = "{}"
        fake_response.json.return_value = {
            "success": True,
            "data": {
                "share_url": "https://115.com/s/symedia-helper?password=abcd",
                "raw": {
                    "mode": "signed_openapi",
                    "points": 115,
                },
            },
        }

        with patch.object(
            telegram_monitor,
            "current_config",
            {
                "hdhive_base_url": "https://hdhive.com",
                "hdhive_symedia_bridge_relay_enabled": True,
                "hdhive_symedia_bridge_relay_base_url": "https://symedia-relay.example",
                "hdhive_symedia_bridge_relay_token": "hsr-token",
                "hdhive_symedia_bridge_cloud_type": "channel_115",
            },
            create=True,
        ), tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(telegram_monitor, "LOG_DIR", tmpdir), \
             patch.object(telegram_monitor, "HDHIVE_RELAY_BRIDGE_LOG_FILE", str(Path(tmpdir) / "relay.log")), \
             patch("telegram_monitor._requests_request", return_value=fake_response):
            result = telegram_monitor._hdhive_symedia_bridge_resolve_115_share_url(
                "https://hdhive.com/resource/115/ABCDEFGHIJKLMNOP",
            )

        self.assertTrue(result.get("success"))
        self.assertEqual(result.get("data", {}).get("unlock_points"), 115)

    def test_symedia_bridge_relay_resolve_writes_client_bridge_log(self):
        fake_response = Mock()
        fake_response.status_code = 200
        fake_response.text = "{}"
        fake_response.json.return_value = {
            "success": True,
            "data": {"share_url": "https://115.com/s/symedia-helper?password=abcd"},
        }

        with tempfile.TemporaryDirectory() as tmpdir:
            log_path = Path(tmpdir) / "relay.log"
            with patch.object(
                telegram_monitor,
                "current_config",
                {
                    "hdhive_base_url": "https://hdhive.com",
                    "hdhive_symedia_bridge_relay_enabled": True,
                    "hdhive_symedia_bridge_relay_base_url": "https://symedia-relay.example",
                    "hdhive_symedia_bridge_relay_token": "hsr-token",
                    "hdhive_symedia_bridge_cloud_type": "channel_115",
                },
                create=True,
            ), patch.object(telegram_monitor, "LOG_DIR", tmpdir), \
                 patch.object(telegram_monitor, "HDHIVE_RELAY_BRIDGE_LOG_FILE", str(log_path)), \
                 patch("telegram_monitor._requests_request", return_value=fake_response):
                result = telegram_monitor._hdhive_symedia_bridge_resolve_115_share_url(
                    "https://hdhive.com/resource/115/ABCDEFGHIJKLMNOP",
                )

            log_text = log_path.read_text(encoding="utf-8")

        self.assertTrue(result.get("success"))
        self.assertIn("[RELAY-BRIDGE] symedia resolve", log_text)
        self.assertIn("direction=client", log_text)
        self.assertIn("path=/discover/hdhive/share/resolve", log_text)
        self.assertIn("status=200", log_text)
        self.assertIn("ok=1", log_text)
        self.assertNotIn("hsr-token", log_text)

    def test_symedia_bridge_relay_resolve_log_includes_unlock_points(self):
        fake_response = Mock()
        fake_response.status_code = 200
        fake_response.text = "{}"
        fake_response.json.return_value = {
            "success": True,
            "data": {
                "share_url": "https://115.com/s/symedia-helper?password=abcd",
                "raw": {"mode": "signed_openapi", "points": 115},
            },
        }

        with tempfile.TemporaryDirectory() as tmpdir:
            log_path = Path(tmpdir) / "relay.log"
            with patch.object(
                telegram_monitor,
                "current_config",
                {
                    "hdhive_base_url": "https://hdhive.com",
                    "hdhive_symedia_bridge_relay_enabled": True,
                    "hdhive_symedia_bridge_relay_base_url": "https://symedia-relay.example",
                    "hdhive_symedia_bridge_relay_token": "hsr-token",
                    "hdhive_symedia_bridge_cloud_type": "channel_115",
                },
                create=True,
            ), patch.object(telegram_monitor, "LOG_DIR", tmpdir), \
                 patch.object(telegram_monitor, "HDHIVE_RELAY_BRIDGE_LOG_FILE", str(log_path)), \
                 patch("telegram_monitor._requests_request", return_value=fake_response):
                telegram_monitor._hdhive_symedia_bridge_resolve_115_share_url(
                    "https://hdhive.com/resource/115/ABCDEFGHIJKLMNOP",
                    title="示例电影",
                )

            log_text = log_path.read_text(encoding="utf-8")

        self.assertIn("slug=ABCDEFGHIJKLMNOP", log_text)
        self.assertIn("title=示例电影", log_text)
        self.assertIn("unlock_points=115", log_text)

    def test_coerce_telegram_entity_target_and_parse_notify_targets(self):
        cases = [
            (123456, 123456, int),
            ("123456", 123456, int),
            ("-1001234567890", -1001234567890, int),
            (" -10099 ", -10099, int),
            ("+8613800138000", "+8613800138000", str),
            ("@bot", "@bot", str),
            ("me", "me", str),
            (True, "True", str),
        ]
        for raw, expected, expected_type in cases:
            actual = telegram_monitor._coerce_telegram_entity_target(raw)
            self.assertEqual(actual, expected)
            self.assertIs(type(actual), expected_type)

        parsed = telegram_monitor._parse_notify_targets("123456, -1001234567890\n+8613800138000,@bot,me")
        self.assertEqual(parsed, [123456, -1001234567890, "+8613800138000", "@bot", "me"])
        self.assertIs(type(parsed[0]), int)
        self.assertIs(type(parsed[1]), int)
        self.assertIs(type(parsed[2]), str)
        self.assertIs(type(parsed[3]), str)
        self.assertIs(type(parsed[4]), str)

    def test_force_forward_all_with_type_mismatch_no_unbound_error_and_coerces_numeric_target(self):
        msg = SimpleNamespace(
            id=101,
            message="纯文本测试消息",
            media=None,
            photo=None,
            audio=None,
            voice=None,
            noforwards=False,
            entities=None,
            buttons=None,
            reply_markup=None,
        )
        event = SimpleNamespace(
            chat_id=-100555,
            chat=SimpleNamespace(title="测试频道"),
            message=msg,
        )
        fake_client = SimpleNamespace(
            get_entity=AsyncMock(return_value=SimpleNamespace(id=1)),
            send_message=AsyncMock(),
            forward_messages=AsyncMock(),
        )
        cfg = {
            "global_blacklist_keywords": [],
            "restricted_channels": [
                {
                    "channel_id": -100555,
                    "channel_name": "测试频道",
                    "enabled": True,
                    "force_forward_all": True,
                    "monitor_types": ["video"],
                    "target_user_ids": ["123456", "-1009876543210", "@bot"],
                }
            ],
        }
        with patch.object(telegram_monitor, "current_config", cfg, create=True), \
             patch.object(telegram_monitor, "client", fake_client, create=True), \
             patch.object(telegram_monitor, "_extract_message_text_for_filter", AsyncMock(return_value="纯文本测试消息")), \
             patch.object(telegram_monitor, "_extract_hdhive_hits_from_message", return_value=[]), \
             patch.object(telegram_monitor, "convert_message_hdhive_links", AsyncMock(return_value=(False, "纯文本测试消息"))), \
             patch.object(telegram_monitor, "reliable_action", AsyncMock(return_value=None)), \
             patch.object(telegram_monitor, "save_config"), \
             patch.object(telegram_monitor, "log_message"), \
             patch.object(telegram_monitor, "debug_log"), \
             patch.object(telegram_monitor, "trace_log"):
            asyncio.run(telegram_monitor.new_message_handler(event))

        resolved_args = [call.args[0] for call in fake_client.get_entity.await_args_list]
        self.assertEqual(resolved_args, [123456, -1009876543210, "@bot"])
        self.assertIs(type(resolved_args[0]), int)
        self.assertIs(type(resolved_args[1]), int)
        self.assertIs(type(resolved_args[2]), str)

    def test_hdhive_retry_notify_coerces_numeric_target_ids(self):
        from app.services import telegram_hdhive_service

        fake_client = SimpleNamespace(
            get_entity=AsyncMock(return_value=SimpleNamespace(id=1)),
            send_message=AsyncMock(),
        )
        entry = {
            "target_user_ids": ["123456", "-1009876543210", "@bot"],
            "hdhive_url": "https://hdhive.com/resource/115/ABCDEFGHIJKLMNOP",
        }
        with patch.object(telegram_monitor, "client", fake_client, create=True), \
             patch.object(telegram_monitor, "log_message"):
            asyncio.run(
                telegram_hdhive_service._notify_hdhive_retry_result(
                    entry,
                    success=True,
                    real_url="https://115.com/s/test?password=abcd",
                    note="ok",
                    attempts_done=1,
                )
            )

        resolved_args = [call.args[0] for call in fake_client.get_entity.await_args_list]
        self.assertEqual(resolved_args, [123456, -1009876543210, "@bot"])
        self.assertIs(type(resolved_args[0]), int)
        self.assertIs(type(resolved_args[1]), int)
        self.assertIs(type(resolved_args[2]), str)


if __name__ == "__main__":
    unittest.main()
