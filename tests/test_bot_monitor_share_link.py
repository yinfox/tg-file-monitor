import unittest
import asyncio
import json
import os
import tempfile
import requests
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from app import bot_monitor
from app.api_guangya import ClientGuangya, GuangyaAuthError


class BotMonitorShareLinkTestCase(unittest.TestCase):
    class _FakeResponse:
        def __init__(self, status_code=200, payload=None):
            self.status_code = status_code
            self._payload = payload or {}

        def raise_for_status(self):
            if self.status_code >= 400:
                raise requests.HTTPError(response=self)

        def json(self):
            return self._payload

    def test_non_115_url_with_hyphenated_query_is_not_detected_as_115_share_code(self):
        text = "https://youtu.be/dQw4w9WgXcQ?si=abcdefgh-ijkl"
        self.assertEqual(bot_monitor._extract_115_share_link(text), "")

    def test_115_channel_card_passes_separate_code_to_list_and_receive(self):
        text = (
            "[剧集]: 示例剧 (2026)\nS01E09\n4K HDR 10 HEVC AAC 2.0\n"
            "文件：15 个 | 大小：49.16 GiB\n🍿 TMDB ID：123456\n\n"
            "🔗 链接：https://115cdn.com/s/swexample01\n🔑 提取码：0123\ncid=456"
        )
        event = SimpleNamespace(message=SimpleNamespace(message=text), reply=AsyncMock())
        client = bot_monitor.Client115.__new__(bot_monitor.Client115)
        client.p115_client = Mock()
        client.p115_client.share_snap.return_value = {"data": {"list": [{"fid": "123"}]}}
        client.p115_client.share_receive.return_value = {"state": True}
        with patch.object(bot_monitor, "get_115_client", return_value=(client, "")), \
             patch.object(bot_monitor, "_log_bot_share_transfer_result"):
            handled = asyncio.run(bot_monitor._bot_message_service.handle_115_share_flow(
                bot_monitor, event, text, {}, 42,
            ))

        self.assertTrue(handled)
        for method in (client.p115_client.share_snap, client.p115_client.share_receive):
            method.assert_called_once()
            payload = method.call_args.args[0]
            self.assertEqual(payload["share_code"], "swexample01")
            self.assertEqual(payload["receive_code"], "0123")
        self.assertEqual(client.p115_client.share_receive.call_args.args[0]["cid"], "456")

    def test_115_separate_code_is_bound_to_the_selected_link(self):
        url = "https://115.com/s/swexample01"
        other = "https://share.115.com/swexample02"
        self.assertEqual(bot_monitor._extract_115_share_link(
            f"{url} 提取码: aB09\n{other}\n🔑 提取码：9999"
        ), f"{url}?password=aB09")
        self.assertEqual(bot_monitor._extract_115_share_link(
            f"{other}\r\n🔑 提取码：\u00a00123"
        ), f"{other}?password=0123")
        for suffix in (
            "\n🍿 TMDB ID：123456\ncid=456",
            f"\n{other}\n🔑 提取码：9999",
            "\n光鸭：https://www.guangyapan.com/s/example\n提取码：9999",
            "\n🔑 提取码：\ncid=456",
            "\n🔑 提取码：123456789012345",
        ):
            with self.subTest(suffix=suffix):
                self.assertEqual(bot_monitor._extract_115_share_link(url + suffix), url)

    def test_115_separate_code_does_not_replace_embedded_codes(self):
        for link in (
            "https://115cdn.com/s/swexample01?password=ab12#",
            "https://www.115.com/s/swexample01?pwd=ab12",
            "https://share.115.com/swexample01-ab12",
            "swexample01-ab12",
        ):
            with self.subTest(link=link):
                self.assertEqual(bot_monitor._extract_115_share_link(f"{link}\n🔑 提取码：9999"), link)

    def test_monitor_hdhive_relay_is_ignored_by_bot_message_flow(self):
        self.assertTrue(bot_monitor._is_monitor_relay_message("标题\n【HDHive解析】\ned2k://|file|a.mkv|1|HASH|/"))
        self.assertTrue(bot_monitor._is_monitor_relay_message("【HDHive解析续】\ned2k://|file|b.mkv|1|HASH|/"))
        self.assertFalse(bot_monitor._is_monitor_relay_message("ed2k://|file|a.mkv|1|HASH|/"))

    def test_monitor_resource_card_with_share_button_is_ignored(self):
        msg = SimpleNamespace(
            reply_markup=SimpleNamespace(rows=[SimpleNamespace(buttons=[
                SimpleNamespace(text="点击获取影片云盘资源分享链接", url="https://example.com/resource")
            ])]),
            buttons=None,
        )
        text = "一战再战（2025）\n类型：电影\nTMDB ID：\n画质：2160p | DV\n大小：17.74 GB"
        self.assertTrue(bot_monitor._is_monitor_resource_card_message(msg, text))
        self.assertFalse(bot_monitor._is_monitor_resource_card_message(
            SimpleNamespace(reply_markup=None, buttons=None), text
        ))

    def test_monitor_resource_card_preserves_implicit_guangya_button_link(self):
        share_url = "https://www.guangyapan.com/s/1893155134174773347_adzhLI8EdLN_2AxM"
        msg = SimpleNamespace(
            message="一战再战（2025）\n类型：电影\n画质：2160p | DV",
            entities=[],
            media=None,
            reply_markup=SimpleNamespace(rows=[SimpleNamespace(buttons=[
                SimpleNamespace(text="点击获取光鸭云盘资源分享链接", url=share_url)
            ])]),
            buttons=None,
        )
        self.assertTrue(bot_monitor._is_monitor_resource_card_message(msg, msg.message))
        self.assertEqual(bot_monitor._extract_guangya_share_link_from_message(msg), share_url)

    def test_monitor_resource_card_reads_copy_text_guangya_button(self):
        share_url = "https://www.guangyapan.com/s/1953361879728111616_agMSfNdDtEib4eC5"
        msg = SimpleNamespace(
            message="【资源更新】\n名称：雷霆令",
            entities=[], media=None,
            reply_markup=SimpleNamespace(rows=[SimpleNamespace(buttons=[
                SimpleNamespace(text="光鸭", url=None,
                                 button=SimpleNamespace(type=SimpleNamespace(copy_text=share_url)))
            ])]),
            buttons=None,
        )
        self.assertEqual(bot_monitor._extract_guangya_share_link_from_message(msg), share_url)

        # Actual new-layer raw buttons store the URL on type.copy_text.
        raw = SimpleNamespace(text="光鸭", type=SimpleNamespace(copy_text=share_url))
        msg.reply_markup.rows[0].buttons = [raw]
        self.assertEqual(bot_monitor._extract_guangya_share_link_from_message(msg), share_url)
        msg.reply_markup = None
        msg.buttons = [[SimpleNamespace(button=raw)]]
        self.assertEqual(bot_monitor._extract_guangya_share_link_from_message(msg), share_url)

        # Older Telethon exposes a copy button's text directly.
        msg.buttons = [[SimpleNamespace(text="光鸭", copy_text=share_url)]]
        self.assertEqual(bot_monitor._extract_guangya_share_link_from_message(msg), share_url)

    def test_monitor_resource_card_preserves_resolved_115_link(self):
        share_url = "https://115cdn.com/s/swsod4e3np7?password=vwe"
        msg = SimpleNamespace(
            message=(
                "[剧集] 乘风破浪的姐姐 (2020)\n"
                "分享：百可乐\nTMDB: 104716\n大小：302.38GB\n"
                "【HDHive解析】\n✅ 真实链接 (Symedia 桥接：解析成功)：\n"
                f"{share_url}"
            ),
            entities=[],
            media=None,
            reply_markup=SimpleNamespace(rows=[SimpleNamespace(buttons=[
                SimpleNamespace(text="点击获取影片云盘资源分享链接", url="https://example.com/resource")
            ])]),
            buttons=None,
        )

        self.assertTrue(bot_monitor._is_monitor_resource_card_message(msg, msg.message))
        self.assertEqual(bot_monitor._extract_115_share_link_from_message(msg), share_url)
        self.assertEqual(
            [
                link for link in bot_monitor._extract_direct_resource_links_from_text(msg.message)
                if bot_monitor._resource_link_type(link) in ('ed2k', 'magnet')
            ],
            [],
        )

    def test_telegram_url_detector_accepts_new_and_legacy_short_domains(self):
        self.assertTrue(bot_monitor._is_telegram_url("https://telegram.me/example"))
        self.assertTrue(bot_monitor._is_telegram_url("https://t.me/example"))
        self.assertTrue(bot_monitor._is_telegram_url("https://telegram.dog/example"))

    def test_lsp115_detector_accepts_new_telegram_short_domain(self):
        self.assertTrue(bot_monitor._is_lsp115_detail_url("https://telegram.me/Lsp115/12345"))
        self.assertTrue(bot_monitor._is_lsp115_detail_url("https://t.me/Lsp115/12345"))

    def test_parsed_media_card_exposes_hidden_web_link_as_resource_detail(self):
        text = (
            "📺 剧名：二龙湖·村暖花开(2024)第3季(含前2季)\n"
            "📦 文件：更至20集\n"
            "🎞️ 质量：4K WEB-DL HQ 60fps\n"
            "⬇️ 地址：网页链接\n"
            "🍿 TMDB ID: 270845\n"
            "🍀 豆瓣：网页链接\n"
            "🎭 类型：剧情和喜剧\n"
            "📝 简介：测试"
        )
        resource_url = "https://example.com/resource/detail/270845"
        msg = SimpleNamespace(
            message=text,
            entities=[SimpleNamespace(url=resource_url, offset=0, length=0)],
            media=None,
            reply_markup=None,
        )

        self.assertTrue(bot_monitor._message_looks_like_hidden_resource_card(text))
        self.assertEqual(bot_monitor._extract_lsp115_detail_urls_from_message(msg), [resource_url])

    def test_plain_hidden_web_link_is_not_treated_as_resource_detail(self):
        msg = SimpleNamespace(
            message="看看这个网页链接",
            entities=[SimpleNamespace(url="https://example.com/video", offset=3, length=4)],
            media=None,
            reply_markup=None,
        )

        self.assertEqual(bot_monitor._extract_lsp115_detail_urls_from_message(msg), [])

    def test_instagram_cookies_required_reply_is_not_youtube_specific(self):
        self.assertEqual(
            bot_monitor._download_platform_from_url("https://www.instagram.com/reel/DYu3_Z_sl9C/"),
            "instagram",
        )

        reply = bot_monitor._format_cookies_required_download_reply("instagram")

        self.assertIn("Instagram 需要登录态", reply)
        self.assertIn("含 Instagram 登录态", reply)
        self.assertNotIn("YouTube", reply)

    def test_instagram_restricted_content_reply_is_specific(self):
        reply = bot_monitor._format_restricted_content_download_reply("instagram")

        self.assertIn("Instagram 内容受限", reply)
        self.assertIn("敏感/不适合部分受众", reply)
        self.assertIn("确认可以观看", reply)
        self.assertNotIn("YouTube", reply)

    def test_full_range_video_is_not_streaming_compatible(self):
        self.assertFalse(bot_monitor.is_streaming_compatible_media({
            "video_stream": {},
            "vcodec": "h264",
            "pix_fmt": "yuv420p",
            "color_range": "pc",
            "rotation": 0,
            "sar": "1:1",
        }))
        self.assertFalse(bot_monitor.is_streaming_compatible_media({
            "video_stream": {},
            "vcodec": "h264",
            "pix_fmt": "yuvj420p",
            "color_range": "pc",
            "rotation": 0,
            "sar": "1:1",
        }))

    def test_merge_cookies_preserves_httponly_instagram_session(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            existing_path = os.path.join(tmpdir, "cookies.txt")
            new_path = os.path.join(tmpdir, "new_cookies.txt")
            with open(existing_path, "w", encoding="utf-8") as f:
                f.write("# Netscape HTTP Cookie File\n")
                f.write(".youtube.com\tTRUE\t/\tTRUE\t1815479847\tSID\tyoutube-value\n")
                f.write("#HttpOnly_.instagram.com\tTRUE\t/\tTRUE\t1815487215\tsessionid\told-session\n")
                f.write(".instagram.com\tTRUE\t/\tTRUE\t1781532067\tds_user_id\told-user\n")
            with open(new_path, "w", encoding="utf-8") as f:
                f.write("# Netscape HTTP Cookie File\n")
                f.write("#HttpOnly_.instagram.com\tTRUE\t/\tTRUE\t1815487215\tsessionid\tnew-session\n")
                f.write(".instagram.com\tTRUE\t/\tTRUE\t1815487215\tcsrftoken\tnew-csrf\n")

            success, msg = bot_monitor.merge_cookies_logic(existing_path, new_path)

            self.assertTrue(success, msg)
            with open(existing_path, "r", encoding="utf-8") as f:
                merged = f.read()
            self.assertIn(".youtube.com\tTRUE\t/\tTRUE\t1815479847\tSID\tyoutube-value", merged)
            self.assertIn("#HttpOnly_.instagram.com\tTRUE\t/\tTRUE\t1815487215\tsessionid\tnew-session", merged)
            self.assertIn(".instagram.com\tTRUE\t/\tTRUE\t1815487215\tcsrftoken\tnew-csrf", merged)
            self.assertNotIn("old-session", merged)
            self.assertNotIn("old-user", merged)

    def test_guangya_share_link_is_detected_without_confusing_115(self):
        text = "光鸭 https://www.guangyapan.com/s/1893155134174773347_adzhLI8EdLN_2AxM cid=123"
        self.assertEqual(
            bot_monitor._extract_guangya_share_link(text),
            "https://www.guangyapan.com/s/1893155134174773347_adzhLI8EdLN_2AxM",
        )
        self.assertEqual(bot_monitor._extract_115_share_link(text), "")

    def test_hdhive_note_sanitizer_keeps_bridge_result_and_points(self):
        note = "会话未绑定当前用户，请重新登录；Symedia 桥接：解析成功；解锁积分: 115"

        cleaned = bot_monitor._sanitize_hdhive_resolve_note(note)

        self.assertEqual(cleaned, "Symedia 桥接：解析成功；解锁积分: 115")
        self.assertNotIn("登录态失效", cleaned)
        self.assertNotIn("重新登录", cleaned)

    def test_hdhive_unlock_points_parser_accepts_nested_and_negative_cost(self):
        points = bot_monitor._extract_hdhive_unlock_points({
            "data": {"billing": {"deducted_points": -8}},
        })

        self.assertEqual(points, 8)

    def test_hdhive_note_sanitizer_does_not_drop_points_with_login_noise(self):
        cleaned = bot_monitor._sanitize_hdhive_resolve_note(
            "会话未绑定当前用户，请重新登录，Symedia 已解析，解锁积分: 8"
        )

        self.assertEqual(cleaned, "解锁积分: 8")

    def test_hdhive_selection_feedback_restores_unlock_points(self):
        lines = bot_monitor._append_hdhive_unlock_points_feedback(
            ["✅ 转存完成"],
            "Symedia 桥接：解析成功；解锁积分: 8",
        )

        self.assertEqual(lines, ["✅ 转存完成", "解锁积分: 8"])

    def test_bot_share_transfer_result_writes_transfer_log(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            log_path = os.path.join(tmpdir, "transfer_records.jsonl")
            with patch.object(bot_monitor, "TRANSFER_LOG_FILE", log_path):
                bot_monitor._log_bot_share_transfer_result(
                    {"success": True, "items": [{"id": "file-1", "name": "Example.mkv"}]},
                    "https://115.com/s/example?password=abcd",
                    target_cid="cid-1",
                    fallback_content="Example",
                    source="telegram_bot_hdhive",
                    source_label="Telegram Bot 影巢转存",
                    source_detail="Symedia 桥接：解析成功；解锁积分: 8",
                    cloud="115",
                )

            with open(log_path, "r", encoding="utf-8") as f:
                lines = f.readlines()

        self.assertEqual(len(lines), 1)
        record = json.loads(lines[0])
        self.assertEqual(record.get("status"), "success")
        self.assertEqual(record.get("source"), "telegram_bot_hdhive")
        self.assertEqual(record.get("target_cid"), "cid-1")
        self.assertEqual(record.get("link"), "https://115.com/s/example?password=abcd")
        self.assertIn("Example.mkv", record.get("content", ""))
        self.assertEqual(record.get("unlock_points"), 8)
        self.assertEqual((record.get("extra") or {}).get("unlock_points"), 8)

    def test_transfer_log_title_from_message_text_removes_link_noise(self):
        text = (
            "片名：The Heart 2023 S02\n"
            "https://115.com/s/example?password=abcd\n"
            "提取码：abcd\n"
            "cid=123456"
        )

        title = bot_monitor._transfer_log_title_from_message_text(
            text,
            "https://115.com/s/example?password=abcd",
        )

        self.assertEqual(title, "The Heart 2023 S02")

    def test_bot_share_transfer_result_prefers_movie_title_over_file_name(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            log_path = os.path.join(tmpdir, "transfer_records.jsonl")
            with patch.object(bot_monitor, "TRANSFER_LOG_FILE", log_path):
                bot_monitor._log_bot_share_transfer_result(
                    {"success": True, "items": [{"id": "file-1", "name": "The.Heart.2023.S02.2160p.WEB-DL.H.265-HiveWeb"}]},
                    "https://115.com/s/example?password=abcd",
                    target_cid="cid-1",
                    fallback_content="115 分享转存",
                    source="telegram_bot_115",
                    source_label="Telegram Bot 115 转存",
                    cloud="115",
                    movie_title="The Heart 2023 S02",
                )

            with open(log_path, "r", encoding="utf-8") as f:
                record = json.loads(f.readline())

        self.assertEqual(record.get("title"), "The Heart 2023 S02")
        self.assertIn("The.Heart.2023.S02.2160p", record.get("content", ""))

    def test_bot_share_transfer_result_ignores_html_fallback_and_review_title(self):
        noisy_title = (
            '<!--[if gt IE 8]><!--><html class="no-js" lang="en-US"> '
            'HTTP 502; OpenAPI fallback: 未配置 HDHive OpenAPI 中转或 OAuth Token；'
            '资源正在被115审核；已尝试: /discover/hdhive/share/resolve'
        )
        release_name = "Agent.Kim.Reactivated.S01E07.2026.1080p.NF.WEB-DL.H.264-HiveWeb.mkv"
        with tempfile.TemporaryDirectory() as tmpdir:
            log_path = os.path.join(tmpdir, "transfer_records.jsonl")
            with patch.object(bot_monitor, "TRANSFER_LOG_FILE", log_path):
                bot_monitor._log_bot_share_transfer_result(
                    {"success": True, "items": [{"id": "file-1", "name": release_name}]},
                    "https://115cdn.com/s/example?password=abcd",
                    fallback_content="影巢转存",
                    source="telegram_bot_hdhive",
                    source_label="Telegram Bot 影巢转存",
                    source_detail="Symedia 桥接：解析成功",
                    movie_title=noisy_title,
                )

            with open(log_path, "r", encoding="utf-8") as f:
                record = json.loads(f.readline())

        self.assertIn("Agent Kim Reactivated", record.get("title", ""))
        self.assertNotIn("HTTP 502", record.get("title", ""))
        self.assertNotIn("审核", record.get("title", ""))
        self.assertEqual(record.get("content"), release_name)

    def test_safe_delete_message_returns_true_on_success(self):
        class FakeMessage:
            def __init__(self):
                self.deleted = False

            async def delete(self):
                self.deleted = True

        msg = FakeMessage()
        deleted = asyncio.run(bot_monitor._safe_delete_message(msg))

        self.assertTrue(deleted)
        self.assertTrue(msg.deleted)

    def test_safe_delete_message_ignores_delete_failures(self):
        class FakeMessage:
            async def delete(self):
                raise RuntimeError("cannot delete")

        deleted = asyncio.run(bot_monitor._safe_delete_message(FakeMessage()))

        self.assertFalse(deleted)

    def test_reply_and_delete_progress_removes_intermediate_message(self):
        class FakeEvent:
            def __init__(self):
                self.replies = []

            async def reply(self, text):
                self.replies.append(text)
                return SimpleNamespace(message=text)

        class FakeProgress:
            def __init__(self):
                self.deleted = False

            async def delete(self):
                self.deleted = True

        event = FakeEvent()
        progress = FakeProgress()
        reply = asyncio.run(bot_monitor._reply_and_delete_progress(event, "最终消息", progress))

        self.assertEqual(event.replies, ["最终消息"])
        self.assertEqual(reply.message, "最终消息")
        self.assertTrue(progress.deleted)

    def test_guangya_url_is_classified_before_generic_downloader(self):
        self.assertTrue(bot_monitor._is_guangya_url("https://www.guangyapan.com/s/1898927247726780509_aeWVVxu726g3waa-"))
        self.assertFalse(bot_monitor._is_guangya_url("https://example.com/s/1898927247726780509_aeWVVxu726g3waa-"))

    def test_guangya_share_link_is_detected_from_inline_button(self):
        share_url = "https://www.guangyapan.com/s/1893155134174773347_adzhLI8EdLN_2AxM"
        msg = SimpleNamespace(
            message="牧神记 (2024)\n点击底部按钮获取资源",
            entities=[],
            media=None,
            reply_markup=SimpleNamespace(rows=[
                SimpleNamespace(buttons=[
                    SimpleNamespace(text="点击获取光鸭云盘资源", url=share_url)
                ])
            ]),
        )

        self.assertEqual(bot_monitor._extract_guangya_share_link_from_message(msg), share_url)

    def test_telegram_gif_document_detection(self):
        animated_attr = type("DocumentAttributeAnimated", (), {})()

        self.assertTrue(bot_monitor._is_telegram_gif_document(
            SimpleNamespace(mime_type="video/mp4", attributes=[animated_attr])
        ))
        self.assertTrue(bot_monitor._is_telegram_gif_document(
            SimpleNamespace(mime_type="image/gif", attributes=[])
        ))
        self.assertTrue(bot_monitor._is_telegram_gif_document(
            SimpleNamespace(mime_type="application/octet-stream", attributes=[SimpleNamespace(file_name="clip.gif")])
        ))
        self.assertFalse(bot_monitor._is_telegram_gif_document(
            SimpleNamespace(mime_type="video/mp4", attributes=[])
        ))

    def test_telegram_gif_handler_sends_downloadable_gif_document(self):
        animated_attr = type("DocumentAttributeAnimated", (), {})()
        document = SimpleNamespace(mime_type="video/mp4", attributes=[animated_attr])
        media = SimpleNamespace(document=document)

        class FakeStatus:
            def __init__(self):
                self.edits = []

            async def edit(self, text):
                self.edits.append(text)

        class FakeEvent:
            sender_id = 42
            chat_id = 99

            def __init__(self):
                self.status = FakeStatus()
                self.message = SimpleNamespace(media=media, gif=True)

            async def reply(self, text):
                self.reply_text = text
                return self.status

        class FakeClient:
            def __init__(self):
                self.sent = []

            async def download_media(self, media_obj, file):
                with open(file, "wb") as f:
                    f.write(b"fake mp4")
                return file

            async def send_file(self, chat_id, path, caption=None, force_document=False):
                self.sent.append({
                    "chat_id": chat_id,
                    "path": path,
                    "exists": os.path.exists(path),
                    "caption": caption,
                    "force_document": force_document,
                })

        def fake_convert(input_path, output_path):
            with open(output_path, "wb") as f:
                f.write(b"GIF89a")

        event = FakeEvent()
        client = FakeClient()
        with tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(bot_monitor, "BOT_EMOJI_GIF_DIR", tmpdir), \
             patch.object(bot_monitor, "_convert_telegram_emoji_to_gif", side_effect=fake_convert):
            handled = asyncio.run(bot_monitor._handle_telegram_gif_to_gif_file_request(client, event))

        self.assertTrue(handled)
        self.assertEqual(len(client.sent), 1)
        self.assertTrue(client.sent[0]["exists"])
        self.assertTrue(client.sent[0]["force_document"])
        self.assertEqual(client.sent[0]["caption"], "telegram_gif.gif")
        self.assertTrue(event.status.edits)
        self.assertIn("已生成 GIF 动图文件", event.status.edits[-1])

    def test_guangya_target_cid_accepts_dedicated_or_cid_alias(self):
        config = {"guangya_target_cid": "default"}
        self.assertEqual(bot_monitor._extract_guangya_target_cid("gy=abc_123", config), "abc_123")
        self.assertEqual(bot_monitor._extract_guangya_target_cid("cid=456", config), "456")
        self.assertEqual(bot_monitor._extract_guangya_target_cid("", config), "default")

    def test_guangya_target_path_can_be_used_instead_of_cid(self):
        config = {"guangya_target_path": "影视/电视剧"}
        self.assertEqual(bot_monitor._extract_guangya_target_path("gypath=电影/华语", {}), "电影/华语")
        self.assertEqual(bot_monitor._extract_guangya_target_path("", config), "影视/电视剧")

    def test_guangya_flash_json_text_accepts_object_with_target_suffix(self):
        entries = bot_monitor._extract_guangya_flash_json_from_text(
            '{"path":"剧集/东游记/E01.mkv","size":"2477729178","gcid":"abc123"}\n'
            'gy=target-dir'
        )
        self.assertEqual(entries, [{
            "path": "剧集/东游记/E01.mkv",
            "size": "2477729178",
            "gcid": "abc123",
        }])

    def test_guangya_flash_json_text_rejects_unrelated_json(self):
        self.assertIsNone(bot_monitor._extract_guangya_flash_json_from_text('{"hello":"world"}'))

    def test_guangya_flash_json_text_accepts_object_sequence_without_brackets(self):
        entries = bot_monitor._extract_guangya_flash_json_from_text(
            '{"path":"A.mkv","size":"100","gcid":"g1"},\n'
            '{"path":"B.mkv","size":"200","gcid":"g2"}'
        )
        self.assertEqual(len(entries), 2)
        self.assertEqual(entries[1]["gcid"], "g2")

    def test_guangya_flash_json_bot_handler_imports_entries(self):
        class FakeEvent:
            file = None

            def __init__(self):
                self.replies = []

            async def reply(self, text):
                self.replies.append(text)

        event = FakeEvent()
        client = unittest.mock.Mock()
        client.import_flash_json.return_value = {
            "success": True,
            "imported": 1,
            "not_found": 0,
            "failed": 0,
        }
        text = '[{"path":"剧集/东游记/E01.mkv","size":"100","gcid":"abc"}] gy=dir-1'
        with patch.object(bot_monitor, "get_guangya_client", return_value=(client, "")), \
             patch.object(bot_monitor, "_sync_guangya_tokens_to_config"):
            handled = asyncio.run(bot_monitor._handle_guangya_flash_json_import(event, text, {}))

        self.assertTrue(handled)
        client.import_flash_json.assert_called_once_with(
            [{"path": "剧集/东游记/E01.mkv", "size": "100", "gcid": "abc"}],
            target_cid="dir-1",
        )
        self.assertIn("成功：1", event.replies[-1])

    def test_guangya_resolves_folder_path_by_walking_directories(self):
        client = ClientGuangya(access_token="token")

        def fake_fs_files(parent_id="", page=0, page_size=100):
            if parent_id == "":
                return {"msg": "success", "data": {"list": [
                    {"fileId": "dir-movie", "fileName": "电影", "resType": 2},
                ]}}
            if parent_id == "dir-movie":
                return {"msg": "success", "data": {"list": [
                    {"fileId": "dir-cn", "fileName": "华语", "resType": 2},
                ]}}
            return {"msg": "success", "data": {"list": []}}

        with patch.object(client, "fs_files", side_effect=fake_fs_files):
            folder_id, err = client.resolve_folder_path("电影/华语")

        self.assertEqual(folder_id, "dir-cn")
        self.assertEqual(err, "")

    def test_guangya_resolves_system_folder_aliases(self):
        client = ClientGuangya(access_token="token")

        def fake_fs_files(parent_id="", page=0, page_size=100):
            return {"msg": "success", "data": {"list": [
                {"fileId": "dir-share", "fileName": "来自：分享", "resType": 2},
            ]}}

        with patch.object(client, "fs_files", side_effect=fake_fs_files):
            folder_id, err = client.resolve_folder_path("分享")

        self.assertEqual(folder_id, "dir-share")
        self.assertEqual(err, "")

    def test_guangya_file_list_uses_current_userres_endpoint(self):
        client = ClientGuangya(access_token="token")
        with patch.object(
            client.session,
            "post",
            return_value=self._FakeResponse(payload={"msg": "success", "data": {"list": []}}),
        ) as post_mock:
            data = client.fs_files(parent_id="dir")

        self.assertEqual(data.get("msg"), "success")
        self.assertEqual(
            post_mock.call_args.args[0],
            "https://api.guangyapan.com/userres/v1/file/get_file_list",
        )

    def test_guangya_file_list_falls_back_when_current_endpoint_404s(self):
        client = ClientGuangya(access_token="token")
        with patch.object(
            client.session,
            "post",
            side_effect=[
                self._FakeResponse(status_code=404),
                self._FakeResponse(payload={"msg": "success", "data": {"records": [
                    {"fileId": "dir-cn", "fileName": "华语", "resType": 2},
                ]}}),
            ],
        ) as post_mock:
            data = client.fs_files()

        self.assertEqual(len(post_mock.call_args_list), 2)
        self.assertEqual(
            post_mock.call_args_list[1].args[0],
            "https://api.guangyapan.com/nd.bizuserres.s/v1/file/fs_files",
        )
        self.assertEqual(ClientGuangya._extract_items(data)[0]["fileId"], "dir-cn")

    def test_guangya_auth_401_refreshes_access_token_and_retries(self):
        client = ClientGuangya(access_token="old-token", refresh_token="refresh-token")
        with patch.object(
            client.session,
            "post",
            side_effect=[
                self._FakeResponse(status_code=401),
                self._FakeResponse(payload={"msg": "success", "data": {"list": []}}),
            ],
        ) as post_mock, patch(
            "app.api_guangya.requests.post",
            return_value=self._FakeResponse(payload={
                "data": {
                    "access_token": "new-token",
                    "refresh_token": "new-refresh",
                }
            }),
        ) as refresh_mock:
            data = client.fs_files()

        self.assertEqual(data.get("msg"), "success")
        self.assertEqual(len(post_mock.call_args_list), 2)
        refresh_mock.assert_called_once()
        self.assertEqual(client.access_token, "new-token")
        self.assertEqual(client.refresh_token_value, "new-refresh")
        self.assertEqual(client.session.headers.get("authorization"), "Bearer new-token")

    def test_guangya_auth_401_without_refresh_token_has_friendly_error(self):
        client = ClientGuangya(access_token="old-token")
        with patch.object(
            client.session,
            "post",
            return_value=self._FakeResponse(status_code=401),
        ):
            with self.assertRaises(GuangyaAuthError) as ctx:
                client.fs_files()

        self.assertIn("Access Token 已失效", str(ctx.exception))

    def test_guangya_folder_auth_error_is_not_reported_as_path_parse_error(self):
        class FakeClient:
            def resolve_folder_path(self, folder_path):
                raise GuangyaAuthError("光鸭 Access Token 已失效")

        folder_id, err = bot_monitor._resolve_guangya_target_cid(
            FakeClient(),
            "",
            {"guangya_target_path": "分享"},
        )

        self.assertEqual(folder_id, "")
        self.assertEqual(err, "光鸭 Access Token 已失效")
        self.assertNotIn("解析光鸭目录路径失败", err)

    def test_guangya_client_parses_share_id_from_share_url(self):
        share_id, code = ClientGuangya.parse_share_link(
            "https://www.guangyapan.com/s/1893155134174773347_adzhLI8EdLN_2AxM"
        )
        self.assertEqual(share_id, "1893155134174773347_adzhLI8EdLN_2AxM")
        self.assertEqual(code, "")

    def test_guangya_receive_share_needs_selection_for_multi_items(self):
        client = ClientGuangya(access_token="token")
        with patch.object(client, "_share_access_token", return_value=("access", "")), \
             patch.object(client, "_share_files_list", return_value=([
                 {"id": "file-1", "name": "A.mkv", "size": 1, "is_dir": False},
                 {"id": "file-2", "name": "B.mkv", "size": 2, "is_dir": False},
             ], "")):
            result = client.receive_share_link(
                "https://www.guangyapan.com/s/share_abc",
                target_cid="target",
            )
        self.assertTrue(result.get("need_select"))
        self.assertEqual([item["id"] for item in result.get("items")], ["file-1", "file-2"])

    def test_guangya_receive_share_restores_selected_files(self):
        client = ClientGuangya(access_token="token")
        with patch.object(client, "_share_access_token", return_value=("access", "")), \
             patch.object(client, "_post", return_value={"msg": "success"}) as post_mock:
            result = client.receive_share_link(
                "https://www.guangyapan.com/s/share_abc",
                target_cid="target",
                file_ids=["file-2"],
            )
        self.assertTrue(result.get("success"))
        post_mock.assert_called_once_with(
            "/userres/v1/restore_share",
            {"accessToken": "access", "fileIds": ["file-2"], "parentId": "target"},
        )

    def test_115_share_auto_all_retries_all_items_when_selection_is_returned(self):
        class FakeClient:
            def __init__(self):
                self.calls = []

            def receive_share_link(self, link, **kwargs):
                self.calls.append({"link": link, "kwargs": dict(kwargs)})
                if len(self.calls) == 1:
                    return {
                        "success": False,
                        "need_select": True,
                        "items": [
                            {"id": "file-1", "name": "A.mkv"},
                            {"id": "file-2", "name": "B.mkv"},
                        ],
                    }
                return {"success": True, "file_ids": kwargs.get("file_ids")}

        client = FakeClient()
        result = asyncio.run(bot_monitor._receive_115_share_link_auto_all(
            client,
            {"115_transfer_timeout_seconds": 20},
            "https://115.com/s/share?password=abcd",
            target_cid="target",
        ))

        self.assertTrue(result.get("success"))
        self.assertEqual(len(client.calls), 2)
        self.assertTrue(client.calls[0]["kwargs"].get("accept_all"))
        self.assertEqual(client.calls[0]["kwargs"].get("api_timeout_seconds"), 10)
        self.assertEqual(client.calls[1]["kwargs"].get("file_ids"), ["file-1", "file-2"])
        self.assertFalse(client.calls[1]["kwargs"].get("accept_all"))
        self.assertEqual(client.calls[1]["kwargs"].get("api_timeout_seconds"), 10)

    def test_115_transfer_timeout_keeps_short_default_and_clamps_config(self):
        self.assertEqual(bot_monitor._get_115_transfer_timeout({}), 90)
        self.assertEqual(bot_monitor._get_115_transfer_timeout({"115_transfer_timeout_seconds": 1200}), 300)
        self.assertEqual(bot_monitor._get_115_share_api_timeout({}, 90), 30)

    def test_115_timeout_result_resets_cached_client(self):
        class FakeClient:
            def receive_share_link(self, link, **kwargs):
                return {
                    "success": False,
                    "message": "转存接口超时（10秒）",
                    "error": "SHARE_RECEIVE_TIMEOUT",
                }

        client = FakeClient()
        previous_client = bot_monitor.CLIENT_115
        previous_cookie = bot_monitor.CLIENT_115_COOKIE
        bot_monitor.CLIENT_115 = client
        bot_monitor.CLIENT_115_COOKIE = "cookie"
        try:
            result = asyncio.run(bot_monitor._receive_115_share_link_with_timeout(
                client,
                {"115_transfer_timeout_seconds": 20, "115_transfer_process_isolation": "0"},
                "https://115.com/s/share?password=abcd",
                target_cid="target",
            ))
        finally:
            cached_after = bot_monitor.CLIENT_115
            cookie_after = bot_monitor.CLIENT_115_COOKIE
            bot_monitor.CLIENT_115 = previous_client
            bot_monitor.CLIENT_115_COOKIE = previous_cookie

        self.assertFalse(result.get("success"))
        self.assertEqual(result.get("error"), "SHARE_RECEIVE_TIMEOUT")
        self.assertIsNone(cached_after)
        self.assertIsNone(cookie_after)

    def test_hdhive_ed2k_result_uses_115_offline_instead_of_share_receive(self):
        ed2k_url = "ed2k://|file|Example.mkv|123456|ABCDEF1234567890ABCDEF1234567890|/"
        offline_result = {"success": True, "message": "✅ 离线任务已添加"}

        with patch.object(
            bot_monitor,
            "_receive_115_offline_link_with_timeout",
            new=AsyncMock(return_value=offline_result),
        ) as offline_receive, patch.object(
            bot_monitor,
            "_receive_115_share_link_auto_all",
            new=AsyncMock(side_effect=AssertionError("ed2k must not use share receive")),
        ) as share_receive:
            result = asyncio.run(bot_monitor._receive_hdhive_resolved_link(
                object(),
                {"115_transfer_timeout_seconds": 90},
                ed2k_url,
                target_cid="U_1_123456",
            ))

        self.assertTrue(result.get("success"))
        offline_receive.assert_awaited_once_with(
            unittest.mock.ANY,
            {"115_transfer_timeout_seconds": 90},
            ed2k_url,
            target_cid="U_1_123456",
        )
        share_receive.assert_not_awaited()

    def test_115_offline_batch_reply_treats_existing_tasks_as_non_failures(self):
        links = [
            "ed2k://|file|Episode01.mkv|1|HASH01|/",
            "ed2k://|file|Episode02.mkv|2|HASH02|/",
        ]
        event = SimpleNamespace(text="cid=123", reply=AsyncMock())
        duplicate = {
            "success": False,
            "message": "任务已存在，请勿输入重复的链接地址",
            "error_code": 10008,
            "response": {"errorcode": 10008},
        }

        with patch.object(bot_monitor, "get_115_client", return_value=(object(), "")), patch.object(
            bot_monitor,
            "_receive_115_offline_link_with_timeout",
            new=AsyncMock(side_effect=[{"success": True}, duplicate]),
        ):
            handled = asyncio.run(bot_monitor._add_115_offline_links_reply(event, {}, links))

        self.assertTrue(handled)
        final_reply = event.reply.await_args_list[-1].args[0]
        self.assertIn("✅ 新增：1 条", final_reply)
        self.assertIn("↩️ 已存在：1 条（无需重复添加）", final_reply)
        self.assertNotIn("添加失败", final_reply)
        self.assertNotIn("ed2k://", final_reply)
        self.assertNotIn("errorcode", final_reply)

    def test_115_offline_batch_reply_shows_clean_reason_and_resource_name(self):
        link = "ed2k://|file|Episode%2003.mkv|3|HASH03|/"
        event = SimpleNamespace(text="cid=123", reply=AsyncMock())
        failure = {
            "success": False,
            "message": "离线任务添加失败: {'data': {'error_msg': '账号操作频繁'}}",
            "response": {"data": {"error_msg": "账号操作频繁"}},
        }

        with patch.object(bot_monitor, "get_115_client", return_value=(object(), "")), patch.object(
            bot_monitor,
            "_receive_115_offline_link_with_timeout",
            new=AsyncMock(return_value=failure),
        ):
            asyncio.run(bot_monitor._add_115_offline_links_reply(event, {}, [link]))

        final_reply = event.reply.await_args_list[-1].args[0]
        self.assertIn("❌ 添加失败：1 条", final_reply)
        self.assertIn("• 账号操作频繁", final_reply)
        self.assertIn("涉及资源：Episode 03.mkv", final_reply)
        self.assertNotIn("ed2k://", final_reply)
        self.assertNotIn("{'data'", final_reply)

    def test_115_offline_batch_processes_every_link_beyond_previous_limit(self):
        links = [
            f"ed2k://|file|Episode{index:02d}.mkv|{index}|HASH{index:02d}|/"
            for index in range(1, 27)
        ]
        event = SimpleNamespace(text="cid=123", reply=AsyncMock())
        receive = AsyncMock(return_value={"success": True})

        with patch.object(bot_monitor, "get_115_client", return_value=(object(), "")), patch.object(
            bot_monitor,
            "_receive_115_offline_link_with_timeout",
            new=receive,
        ):
            handled = asyncio.run(bot_monitor._add_115_offline_links_reply(event, {}, links))

        self.assertTrue(handled)
        self.assertEqual(receive.await_count, 26)
        self.assertEqual(event.reply.await_args_list[-1].args[0], "✅ 115 离线任务已添加：26 条")
        self.assertNotIn("未处理", event.reply.await_args_list[-1].args[0])

    def test_115_offline_batch_retries_timeouts_and_continues_every_link(self):
        links = [
            f"ed2k://|file|Episode{index:02d}.mkv|{index}|HASH{index:02d}|/"
            for index in range(1, 15)
        ]
        event = SimpleNamespace(text="cid=123", reply=AsyncMock())
        receive = AsyncMock(return_value={
            "success": False,
            "message": "115 离线任务添加超时（30秒），请稍后重试或手动添加。",
            "error": "OFFLINE_TIMEOUT",
        })

        with patch.object(bot_monitor, "get_115_client", return_value=(object(), "")), patch.object(
            bot_monitor,
            "_receive_115_offline_link_with_timeout",
            new=receive,
        ), patch.object(bot_monitor.asyncio, "sleep", new=AsyncMock()):
            handled = asyncio.run(bot_monitor._add_115_offline_links_reply(event, {}, links))

        self.assertTrue(handled)
        self.assertEqual(receive.await_count, 42)
        final_reply = event.reply.await_args_list[-1].args[0]
        self.assertIn("❌ 添加失败：14 条", final_reply)
        self.assertIn("🔁 自动重试：28 次", final_reply)
        self.assertNotIn("未继续提交", final_reply)

    def test_115_offline_batch_retries_transient_failure_then_succeeds(self):
        link = "ed2k://|file|Episode01.mkv|1|HASH01|/"
        event = SimpleNamespace(text="cid=123", reply=AsyncMock())
        receive = AsyncMock(side_effect=[
            {"success": False, "message": "账号操作频繁，请稍后重试", "error": "OFFLINE_ADD_FAILED"},
            {"success": True},
        ])

        with patch.object(bot_monitor, "get_115_client", return_value=(object(), "")), patch.object(
            bot_monitor,
            "_receive_115_offline_link_with_timeout",
            new=receive,
        ), patch.object(bot_monitor.asyncio, "sleep", new=AsyncMock()):
            handled = asyncio.run(bot_monitor._add_115_offline_links_reply(event, {}, [link]))

        self.assertTrue(handled)
        self.assertEqual(receive.await_count, 2)
        self.assertEqual(event.reply.await_args_list[-1].args[0], "✅ 115 离线任务已添加：1 条")

    def test_115_offline_batch_ignores_immediate_duplicate_from_same_sender(self):
        link = "ed2k://|file|Episode01.mkv|1|HASH01|/"
        first = SimpleNamespace(text="cid=123", sender_id=9988, reply=AsyncMock())
        duplicate = SimpleNamespace(text="cid=123", sender_id=9988, reply=AsyncMock())
        receive = AsyncMock(return_value={"success": True})
        bot_monitor._OFFLINE_BATCH_RECENT.clear()

        with patch.object(bot_monitor, "get_115_client", return_value=(object(), "")), patch.object(
            bot_monitor,
            "_receive_115_offline_link_with_timeout",
            new=receive,
        ):
            self.assertTrue(asyncio.run(bot_monitor._add_115_offline_links_reply(first, {}, [link])))
            self.assertTrue(asyncio.run(bot_monitor._add_115_offline_links_reply(duplicate, {}, [link])))

        self.assertEqual(receive.await_count, 1)
        duplicate.reply.assert_not_awaited()
        bot_monitor._OFFLINE_BATCH_RECENT.clear()

    def test_hdhive_multi_ed2k_duplicate_feedback_is_compact(self):
        links = "\n".join([
            "ed2k://|file|Episode01.mkv|1|HASH01|/",
            "ed2k://|file|Episode02.mkv|2|HASH02|/",
            "ed2k://|file|Episode03.mkv|3|HASH03|/",
        ])
        result = {
            "success": False,
            "message": "任务已存在，请勿输入重复的链接地址",
            "error_code": 10008,
        }

        feedback = bot_monitor._format_hdhive_transfer_result_feedback(result, links, "ed2k")

        self.assertIn("↩️ 115 离线任务已存在，无需重复添加", feedback)
        self.assertIn("资源：3 条离线链接", feedback)
        self.assertIn("文件：Episode01.mkv、Episode02.mkv 等", feedback)
        self.assertNotIn("ed2k://", feedback)
        self.assertLess(len(feedback), 120)

    def test_hdhive_multi_ed2k_success_feedback_is_compact(self):
        links = "\n".join([
            "ed2k://|file|Episode01.mkv|1|HASH01|/",
            "ed2k://|file|Episode02.mkv|2|HASH02|/",
        ])

        feedback = bot_monitor._format_hdhive_transfer_result_feedback(
            {"success": True},
            links,
            "ed2k",
            "Symedia 桥接：解析成功；解锁积分: 8",
        )

        self.assertIn("✅ 115 离线任务已添加", feedback)
        self.assertIn("资源：2 条离线链接", feedback)
        self.assertIn("解锁积分: 8", feedback)
        self.assertNotIn("ed2k://", feedback)
        self.assertNotIn("解析说明", feedback)

    def test_115_client_init_connection_failure_retries_and_caches_success(self):
        client = object()
        with patch.object(bot_monitor, "CLIENT_115", None), patch.object(
            bot_monitor, "CLIENT_115_COOKIE", None
        ), patch.object(
            bot_monitor, "Client115", side_effect=[BrokenPipeError(32, "Broken pipe"), client]
        ) as factory:
            result, error = bot_monitor.get_115_client({"115_cookie": "UID=1"})
            cached, cached_error = bot_monitor.get_115_client({"115_cookie": "UID=1"})
            self.assertIs(bot_monitor.CLIENT_115, client)
            self.assertEqual(bot_monitor.CLIENT_115_COOKIE, "UID=1")

        self.assertIs(result, client)
        self.assertIs(cached, client)
        self.assertEqual((error, cached_error), ("", ""))
        self.assertEqual(factory.call_count, 2)
        self.assertTrue(all(call.kwargs == {"cookie": "UID=1"} for call in factory.call_args_list))

    def test_115_client_init_persistent_connection_failure_is_sanitized(self):
        with patch.object(bot_monitor, "CLIENT_115", None), patch.object(
            bot_monitor, "CLIENT_115_COOKIE", None
        ), patch.object(
            bot_monitor, "Client115", side_effect=BrokenPipeError(32, "Broken pipe")
        ) as factory:
            client, error = bot_monitor.get_115_client({"115_cookie": "UID=1"})
            self.assertIsNone(bot_monitor.CLIENT_115)
            self.assertIsNone(bot_monitor.CLIENT_115_COOKIE)

        self.assertIsNone(client)
        self.assertEqual(factory.call_count, 2)
        self.assertIn("自动重试仍失败", error)
        self.assertNotIn("Broken pipe", error)
        self.assertNotIn("Errno", error)

    def test_115_client_init_non_connection_failure_is_not_retried(self):
        with patch.object(bot_monitor, "CLIENT_115", None), patch.object(
            bot_monitor, "CLIENT_115_COOKIE", None
        ), patch.object(bot_monitor, "Client115", side_effect=ValueError("invalid cookie")) as factory:
            client, error = bot_monitor.get_115_client({"115_cookie": "UID=1"})

        self.assertIsNone(client)
        factory.assert_called_once_with(cookie="UID=1")
        self.assertIn("invalid cookie", error)

    def test_115_client_init_failed_cookie_change_does_not_return_old_account(self):
        old_client = object()
        with patch.object(bot_monitor, "CLIENT_115", old_client), patch.object(
            bot_monitor, "CLIENT_115_COOKIE", "UID=old"
        ), patch.object(
            bot_monitor, "Client115", side_effect=BrokenPipeError(32, "Broken pipe")
        ) as factory:
            client, error = bot_monitor.get_115_client({"115_cookie": "UID=new"})
            self.assertEqual(bot_monitor.CLIENT_115_COOKIE, "UID=old")

        self.assertIsNone(client)
        self.assertTrue(error)
        self.assertEqual(factory.call_count, 2)
        self.assertTrue(all(call.kwargs == {"cookie": "UID=new"} for call in factory.call_args_list))

    def test_115_share_405_rebuilds_cached_client_and_retries_once(self):
        class FakeClient:
            def __init__(self, name):
                self.name = name
                self.closed = False
                self.calls = []

            def receive_share_link(self, link, **kwargs):
                self.calls.append((link, dict(kwargs)))
                if self.name == "old":
                    return {
                        "success": False,
                        "message": "读取分享列表失败: HTTP Error 405: Method Not Allowed for url: https://webapi.115.com/share/snap",
                        "error": "SHARE_SNAP_FAILED",
                    }
                return {"success": True, "message": "ok"}

            def close(self):
                self.closed = True

        old_client = FakeClient("old")
        new_client = FakeClient("new")
        previous_client = bot_monitor.CLIENT_115
        previous_cookie = bot_monitor.CLIENT_115_COOKIE
        bot_monitor.CLIENT_115 = old_client
        bot_monitor.CLIENT_115_COOKIE = "UID=1"

        def fake_client_factory(cookie):
            self.assertEqual(cookie, "UID=1")
            return new_client

        try:
            with patch.object(bot_monitor, "Client115", side_effect=fake_client_factory):
                result = asyncio.run(bot_monitor._receive_115_share_link_with_timeout(
                    old_client,
                    {
                        "115_cookie": "UID=1",
                        "115_transfer_timeout_seconds": 20,
                        "115_transfer_process_isolation": "0",
                    },
                    "https://115.com/s/share?password=abcd",
                    target_cid="target",
                ))
        finally:
            cached_after = bot_monitor.CLIENT_115
            cookie_after = bot_monitor.CLIENT_115_COOKIE
            bot_monitor.CLIENT_115 = previous_client
            bot_monitor.CLIENT_115_COOKIE = previous_cookie

        self.assertTrue(result.get("success"))
        self.assertTrue(old_client.closed)
        self.assertIs(cached_after, new_client)
        self.assertEqual(cookie_after, "UID=1")
        self.assertEqual(len(old_client.calls), 1)
        self.assertEqual(len(new_client.calls), 1)

    def test_115_share_broken_pipe_rebuilds_cached_client_and_hides_socket_error(self):
        class FakeClient:
            def __init__(self, name):
                self.name = name
                self.closed = False
                self.calls = []

            def receive_share_link(self, link, **kwargs):
                self.calls.append((link, dict(kwargs)))
                if self.name == "old":
                    return {
                        "success": False,
                        "message": "转存失败: 115 转存异常: BrokenPipeError: [Errno 32] Broken pipe",
                        "error": "SHARE_RECEIVE_EXCEPTION",
                    }
                return {"success": True, "message": "ok"}

            def close(self):
                self.closed = True

        old_client = FakeClient("old")
        new_client = FakeClient("new")
        previous_client = bot_monitor.CLIENT_115
        previous_cookie = bot_monitor.CLIENT_115_COOKIE
        bot_monitor.CLIENT_115 = old_client
        bot_monitor.CLIENT_115_COOKIE = "UID=1"

        def fake_client_factory(cookie):
            self.assertEqual(cookie, "UID=1")
            return new_client

        try:
            with patch.object(bot_monitor, "Client115", side_effect=fake_client_factory):
                result = asyncio.run(bot_monitor._receive_115_share_link_with_timeout(
                    old_client,
                    {
                        "115_cookie": "UID=1",
                        "115_transfer_timeout_seconds": 20,
                        "115_transfer_process_isolation": "0",
                    },
                    "https://115.com/s/share?password=abcd",
                    target_cid="target",
                ))
        finally:
            bot_monitor.CLIENT_115 = previous_client
            bot_monitor.CLIENT_115_COOKIE = previous_cookie

        self.assertTrue(result.get("success"))
        self.assertTrue(old_client.closed)
        self.assertEqual(len(old_client.calls), 1)
        self.assertEqual(len(new_client.calls), 1)

    def test_115_share_broken_pipe_failure_is_sanitized_after_retry(self):
        class FakeClient:
            def __init__(self):
                self.closed = False

            def receive_share_link(self, link, **kwargs):
                return {
                    "success": False,
                    "message": "115 转存异常: BrokenPipeError: [Errno 32] Broken pipe",
                    "error": "TRANSFER_EXCEPTION",
                }

            def close(self):
                self.closed = True

        old_client = FakeClient()
        new_client = FakeClient()
        previous_client = bot_monitor.CLIENT_115
        previous_cookie = bot_monitor.CLIENT_115_COOKIE
        bot_monitor.CLIENT_115 = old_client
        bot_monitor.CLIENT_115_COOKIE = "UID=1"
        try:
            with patch.object(bot_monitor, "Client115", return_value=new_client):
                result = asyncio.run(bot_monitor._receive_115_share_link_with_timeout(
                    old_client,
                    {
                        "115_cookie": "UID=1",
                        "115_transfer_timeout_seconds": 20,
                        "115_transfer_process_isolation": "0",
                    },
                    "https://115.com/s/share?password=abcd",
                    target_cid="target",
                ))
        finally:
            bot_monitor.CLIENT_115 = previous_client
            bot_monitor.CLIENT_115_COOKIE = previous_cookie

        self.assertFalse(result.get("success"))
        self.assertEqual(result.get("error"), "TRANSFER_EXCEPTION")
        self.assertIn("网络连接暂时中断", result.get("message", ""))
        self.assertNotIn("BrokenPipeError", result.get("message", ""))

    def test_115_share_broken_pipe_exception_retries_with_new_client(self):
        class OldClient:
            def close(self):
                pass

            def receive_share_link(self, link, **kwargs):
                raise BrokenPipeError(32, "Broken pipe")

        class NewClient:
            def receive_share_link(self, link, **kwargs):
                return {"success": True}

        old_client = OldClient()
        previous_client = bot_monitor.CLIENT_115
        previous_cookie = bot_monitor.CLIENT_115_COOKIE
        bot_monitor.CLIENT_115 = old_client
        bot_monitor.CLIENT_115_COOKIE = "UID=1"
        try:
            with patch.object(bot_monitor, "Client115", return_value=NewClient()):
                result = asyncio.run(bot_monitor._receive_115_share_link_with_timeout(
                    old_client,
                    {
                        "115_cookie": "UID=1",
                        "115_transfer_timeout_seconds": 20,
                        "115_transfer_process_isolation": "0",
                    },
                    "https://115.com/s/share?password=abcd",
                    target_cid="target",
                ))
        finally:
            bot_monitor.CLIENT_115 = previous_client
            bot_monitor.CLIENT_115_COOKIE = previous_cookie

        self.assertTrue(result.get("success"))

    def test_115_real_client_uses_process_isolation_when_fork_is_available(self):
        if not bot_monitor.Client115:
            self.skipTest("Client115 unavailable")

        client = bot_monitor.Client115(cookie="UID=1")
        with patch.object(bot_monitor.multiprocessing, "get_all_start_methods", return_value=["fork"]):
            self.assertTrue(bot_monitor._should_process_isolate_115_share(
                client,
                {"115_cookie": "UID=1"},
            ))
            self.assertFalse(bot_monitor._should_process_isolate_115_share(
                client,
                {"115_cookie": "UID=1", "115_transfer_process_isolation": "0"},
            ))

    def test_bare_115_share_code_is_still_supported(self):
        text = "115分享码 abcdefgh-ijkl"
        self.assertEqual(bot_monitor._extract_115_share_link(text), "abcdefgh-ijkl")

    def test_lsp115_resource_button_is_detected(self):
        msg = SimpleNamespace(
            message="飞驰人生3 (2026)",
            entities=[],
            media=None,
            reply_markup=SimpleNamespace(rows=[
                SimpleNamespace(buttons=[
                    SimpleNamespace(text="查看资源", url="https://telegra.ph/飞驰人生3-2026-04-29")
                ])
            ]),
        )

        self.assertEqual(
            bot_monitor._extract_lsp115_detail_urls_from_message(msg),
            ["https://telegra.ph/飞驰人生3-2026-04-29"],
        )

    def test_lsp115_resource_button_allows_non_telegra_detail_domain(self):
        detail_url = "https://hongxingyun6.vip/web/#/login?code=kMgDVA1x"
        msg = SimpleNamespace(
            message="啄木鸟 俄罗斯美科学院 合集",
            entities=[],
            media=None,
            reply_markup=SimpleNamespace(rows=[
                SimpleNamespace(buttons=[
                    SimpleNamespace(text="查看资源", url=detail_url)
                ])
            ]),
        )

        self.assertEqual(
            bot_monitor._extract_lsp115_detail_urls_from_message(msg),
            [detail_url],
        )

    def test_lsp115_context_forces_text_detail_url_detection(self):
        detail_url = "https://hongxingyun6.vip/web/#/login?code=kMgDVA1x"
        msg = SimpleNamespace(
            message=(
                "啄木鸟 俄罗斯美科学院 合集\n"
                "频道: @Lsp115\n"
                f"查看资源: {detail_url}"
            ),
            entities=[],
            media=None,
            reply_markup=None,
        )

        self.assertEqual(
            bot_monitor._extract_lsp115_detail_urls_from_message(msg),
            [detail_url],
        )

    def test_plain_view_resource_text_does_not_force_arbitrary_url(self):
        msg = SimpleNamespace(
            message="查看资源: https://example.com/video",
            entities=[],
            media=None,
            reply_markup=None,
        )

        self.assertEqual(bot_monitor._extract_lsp115_detail_urls_from_message(msg), [])

    def test_direct_ed2k_text_with_spaces_is_extracted_whole(self):
        ed2k = "ed2k://|file|[Dorcel] Russian Institute 5 XXX (2005) (HD HEVC).mp4|1712179555|F5978C1A09E7924029CDEEED464B79BE|/"
        self.assertEqual(bot_monitor._extract_direct_resource_links_from_text(ed2k), [ed2k])

    def test_direct_ed2k_filename_with_apostrophe_is_extracted_whole(self):
        ed2k = "ed2k://|file|Yiran's.Silver.Linings.2026.S01E06.2160p.WEB-DL.mp4|4860549890|C9FDFB5AFF629C4E02C98BCA0093755|/"
        relay = f"【HDHive解析续】\n{ed2k}"

        self.assertEqual(bot_monitor._extract_direct_resource_links_from_text(relay), [ed2k])

    def test_lsp115_detail_uses_self_service_nested_115_resolver(self):
        msg = SimpleNamespace(
            message="https://telegra.ph/飞驰人生3-2026-04-29",
            entities=[],
            media=None,
            reply_markup=None,
        )
        web_app = SimpleNamespace(
            _resolve_nested_115_urls=lambda url, expected_title="": [
                "https://115cdn.com/s/right?password=o190#"
            ]
        )

        with patch("app.bot_monitor._load_hdhive_app_helpers", return_value=web_app):
            link, source = asyncio.run(bot_monitor._resolve_lsp115_115_link_from_message(msg))

        self.assertEqual(link, "https://115cdn.com/s/right?password=o190#")
        self.assertEqual(source, "https://telegra.ph/飞驰人生3-2026-04-29")

    def test_lsp115_detail_resolves_ed2k_for_115_offline(self):
        ed2k = "ed2k://|file|Example.mkv|123456|ABCDEF1234567890ABCDEF1234567890|/"
        msg = SimpleNamespace(
            message="https://telegra.ph/example-ed2k",
            entities=[],
            media=None,
            reply_markup=None,
        )
        resp = SimpleNamespace(ok=True, url="https://telegra.ph/example-ed2k", text=f"<a href=\"{ed2k}\">查看链接</a>")
        web_app = SimpleNamespace(
            _resolve_nested_115_urls=lambda url, expected_title="": [],
            _requests_get=lambda *args, **kwargs: resp,
            _extract_detail_page_candidates=lambda base_url, html_text: [ed2k],
        )

        with patch("app.bot_monitor._load_hdhive_app_helpers", return_value=web_app):
            link, source, link_type = asyncio.run(bot_monitor._resolve_lsp115_resource_link_from_message(msg))

        self.assertEqual(link, ed2k)
        self.assertEqual(source, "https://telegra.ph/example-ed2k")
        self.assertEqual(link_type, "ed2k")

    def test_lsp115_non_telegra_detail_resolves_multiple_ed2k_links(self):
        detail_url = "https://hongxingyun6.vip/web/#/login?code=kMgDVA1x"
        ed2k_1 = "ed2k://|file|Russian Institute 5 XXX (2005).mp4|1712179555|F5978C1A09E7924029CDEEED464B79BE|/"
        ed2k_2 = "ed2k://|file|Russian Institute 6 XXX (2005).mp4|1478403610|140F81396B70C6E45D2295DC3BAE60EC|/"
        msg = SimpleNamespace(
            message="啄木鸟 俄罗斯美科学院 合集",
            entities=[],
            media=None,
            reply_markup=SimpleNamespace(rows=[
                SimpleNamespace(buttons=[
                    SimpleNamespace(text="查看资源", url=detail_url)
                ])
            ]),
        )
        resp = SimpleNamespace(ok=True, url=detail_url, text=f"{ed2k_1}\n{ed2k_2}")
        web_app = SimpleNamespace(
            _resolve_nested_115_urls=lambda url, expected_title="": [],
            _requests_get=lambda *args, **kwargs: resp,
            _extract_detail_page_candidates=lambda base_url, html_text: [],
        )

        with patch("app.bot_monitor._load_hdhive_app_helpers", return_value=web_app):
            resources = asyncio.run(bot_monitor._resolve_lsp115_resource_links_from_message(msg))

        self.assertEqual(resources, [
            (ed2k_1, detail_url, "ed2k"),
            (ed2k_2, detail_url, "ed2k"),
        ])


    def test_lsp115_forward_fallback_fetches_origin_channel_message(self):
        # Forwarded posts lose inline URL buttons; the helper must re-read the
        # original channel message via fwd_from (username path preferred).
        fwd_header = SimpleNamespace(channel_post=54896, from_id=SimpleNamespace(channel_id=1948821))
        forward = SimpleNamespace(chat=SimpleNamespace(username="lsp115"))
        msg = SimpleNamespace(fwd_from=fwd_header, forward=forward)
        origin = SimpleNamespace(message="原帖", reply_markup=SimpleNamespace(rows=[]))

        class FakeClient:
            def __init__(self):
                self.calls = []

            async def get_messages(self, target, ids=None):
                self.calls.append((target, ids))
                return origin if target == "lsp115" else None

        client = FakeClient()
        result = asyncio.run(bot_monitor._fetch_lsp115_forward_origin_message(client, msg))
        self.assertIs(result, origin)
        self.assertEqual(client.calls, [("lsp115", 54896)])

    def test_lsp115_forward_fallback_returns_none_without_forward(self):
        msg = SimpleNamespace(fwd_from=None, forward=None)
        result = asyncio.run(bot_monitor._fetch_lsp115_forward_origin_message(object(), msg))
        self.assertIsNone(result)

    def test_lsp115_extract_reads_new_keyboard_inline_button_type_url(self):
        # Telegram's new `keyboardInlineButton` constructor nests the URL under
        # `button.type.url` (InlineButtonTypeUrl); `button.url` is None.
        btn = SimpleNamespace(
            text="📎 查看资源",
            url=None,
            type=SimpleNamespace(url="https://telegra.ph/火柴盒大电影-2026-10-15"),
        )
        msg = SimpleNamespace(
            message="火柴盒大电影 (2026)",
            entities=[],
            media=None,
            reply_markup=SimpleNamespace(rows=[SimpleNamespace(buttons=[btn])]),
        )
        urls = bot_monitor._extract_lsp115_detail_urls_from_message(msg)
        self.assertIn("https://telegra.ph/火柴盒大电影-2026-10-15", urls)


if __name__ == "__main__":
    unittest.main()
